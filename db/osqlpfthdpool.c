/*
   Copyright 2020, Bloomberg Finance L.P.

   Licensed under the Apache License, Version 2.0 (the "License");
   you may not use this file except in compliance with the License.
   You may obtain a copy of the License at

       http://www.apache.org/licenses/LICENSE-2.0

   Unless required by applicable law or agreed to in writing, software
   distributed under the License is distributed on an "AS IS" BASIS,
   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
   See the License for the specific language governing permissions and
   limitations under the License.
 */

#include "comdb2.h"
#include "comdb2_atomic.h"
#include "sc_util.h"
#include "bdb_fetch.h"
#include "thread_stats.h"

extern const char *get_tablename_from_rpl(int is_uuid, const uint8_t *rpl, int rpllen, int *tableversion);

struct thdpool *gbl_osqlpfault_thdpool = NULL;

osqlpf_step *gbl_osqlpf_step = NULL;

queue_type *gbl_osqlpf_stepq = NULL;

pthread_mutex_t osqlpf_mutex = PTHREAD_MUTEX_INITIALIZER;

typedef struct osqlpf_rq {
    short type;
    struct dbtable *db;
    unsigned long long genid;
    int index;
    unsigned char key[MAXKEYLEN + 1];
    void *record;
    unsigned short len; /* if its a key, the len of the key.  if its a dta rec,
                           the len of the record */
    int i;
    unsigned long long seq;
    /* the table as it was when the request was queued: a schema change can
       drop it or replace its handle before a worker runs the request */
    char tablename[MAXTABLELEN];
    void *handle;
    unsigned long long tableversion;
    unsigned gen; /* the slot's generation when the request was queued */
    /* block processor row: its records (in the request's allocation) and its
       number in the transaction */
    char *oldrec;
    char *newrec;
    unsigned long long bprow;
} osqlpf_rq_t;

extern uint64_t gbl_prefault_lock_giveups;

/* Totals since start, printed by `stat prefault`, to tell whether osql
 * prefault does useful work or drops everything */
static uint64_t pf_slots, pf_noslot, pf_drop_txn, pf_drop_applied, pf_drop_sc, pf_lookups, pf_bpk_rows, pf_bpk_busy,
    pf_bpk_lookahead, pf_bpk_pending, pf_bpk_lookahead_seq, pf_bpr_queued, pf_bpr_changed, pf_bpk_warm;

/* Key prefetch pays off only when its lookups read pages from disk. The
 * workers count their key lookups and those that read a page; every
 * osqlpf_bp_keys_auto_window lookups, key prefetch turns off if fewer than
 * osqlpf_bp_keys_auto_off_pct percent of them read a page, and back on above
 * osqlpf_bp_keys_auto_on_pct. While it is off the block processor still
 * sends one row in OSQLPF_AUTO_PROBE, so that a cache turning cold is seen
 * even when the lookahead looks up no keys. berkdb counts the page reads of
 * a thread only with thread stats and a read alarm: without them, key
 * prefetch stays on. */
int gbl_osqlpf_bp_keys_auto = 1;
int gbl_osqlpf_bp_keys_auto_window = 1024;
double gbl_osqlpf_bp_keys_auto_off_pct = 1;
double gbl_osqlpf_bp_keys_auto_on_pct = 3;
extern int __berkdb_read_alarm_ms;
#define OSQLPF_AUTO_BATCH 16 /* lookups a worker counts before it adds them to the window */
#define OSQLPF_AUTO_PROBE 16
static uint32_t auto_warm;   /* 1: the cache is warm, key prefetch is off */
static uint64_t auto_window; /* lookups << 32 | of which read a page */
static uint64_t auto_flips;
static uint32_t auto_last; /* the last window's share of lookups that read a page, in 1/100 % */

/* berkdb counts the page reads of a thread (on by default) */
static int osqlpf_reads_counted(void)
{
    return gbl_bb_berkdb_enable_thread_stats && __berkdb_read_alarm_ms;
}

static int osqlpf_auto_armed(void)
{
    return gbl_osqlpf_bp_keys_auto && osqlpf_reads_counted();
}

/* a worker's key lookup is done: count it, and whether it read a page */
static void osqlpf_auto_count(int read)
{
    static __thread unsigned n, r;
    uint64_t w, nw, win = gbl_osqlpf_bp_keys_auto_window > 0 ? gbl_osqlpf_bp_keys_auto_window : 1;
    double pct;
    int warm;

    n++;
    r += read;
    if (n < OSQLPF_AUTO_BATCH)
        return;
    w = ATOMIC_ADD64(auto_window, (uint64_t)n << 32 | r);
    n = r = 0;
    if ((w >> 32) < win)
        return;
    /* the window is full: the thread that empties it decides */
    w = XCHANGE64(auto_window, 0);
    nw = w >> 32;
    if (nw < win) { /* another thread emptied it first: give the counts back */
        ATOMIC_ADD64(auto_window, w);
        return;
    }
    pct = 100.0 * (w & 0xffffffff) / nw;
    XCHANGE32(auto_last, (uint32_t)(pct * 100));
    warm = ATOMIC_LOAD32(auto_warm);
    if (warm ? pct > gbl_osqlpf_bp_keys_auto_on_pct : pct < gbl_osqlpf_bp_keys_auto_off_pct) {
        XCHANGE32(auto_warm, !warm);
        ATOMIC_ADD64(auto_flips, 1);
        logmsg(LOGMSG_USER, "osqlpf key prefetch %s: %.2f%% of the last %llu key lookups read a page\n",
               warm ? "on" : "off", pct, (unsigned long long)nw);
    }
}

/* osqlpf_skip_cached_ix: an index whose last OSQLPF_IX_CACHED prefault
 * lookups all found their pages cached gains nothing from them: its lookups
 * are skipped, but for one in OSQLPF_IX_PROBE, until one reads a page. The
 * count is per index of the table (db->osqlpf_ix_cached): below
 * OSQLPF_IX_CACHED, the lookups in a row that read no page; from there on it
 * also counts the skips, to pick the probes. Only workers that hold the
 * schema lock and checked the table's version use it; a schema change that
 * changes the table replaces it with a new one, counts at 0. Without the
 * page read counts nothing is skipped. */
int gbl_osqlpf_skip_cached_ix = 0;
#define OSQLPF_IX_CACHED 64
#define OSQLPF_IX_PROBE 16
static uint64_t pf_ix_skipped, pf_ix_probes, pf_ix_cold;

static int osqlpf_ix_counted(void)
{
    return gbl_osqlpf_skip_cached_ix && osqlpf_reads_counted();
}

/* a lookup of index ix was done: count it, and whether it read a page */
static void osqlpf_ix_count(struct dbtable *db, int ix, int read)
{
    uint32_t *c = &db->osqlpf_ix_cached[ix];
    uint32_t n = ATOMIC_LOAD32(*c);

    if (read) {
        if (n >= OSQLPF_IX_CACHED)
            ATOMIC_ADD64(pf_ix_cold, 1);
        if (n)
            XCHANGE32(*c, 0);
    } else if (n < OSQLPF_IX_CACHED) {
        ATOMIC_ADD32(*c, 1);
    }
}

/* skip a lookup of index ix: its pages were cached the last times */
static int osqlpf_ix_skip(struct dbtable *db, int ix)
{
    uint32_t *c = &db->osqlpf_ix_cached[ix];

    if (!osqlpf_ix_counted() || ATOMIC_LOAD32(*c) < OSQLPF_IX_CACHED)
        return 0;
    if (ATOMIC_ADD32(*c, 1) % OSQLPF_IX_PROBE == 0) { /* a probe */
        ATOMIC_ADD64(pf_ix_probes, 1);
        return 0;
    }
    ATOMIC_ADD64(pf_ix_skipped, 1);
    return 1;
}

#define PF_LOAD(x) ((unsigned long long)ATOMIC_LOAD64(x))

void osqlpf_stats(void)
{
    logmsg(LOGMSG_USER, "osqlpf transactions with a slot %llu, without (all slots in use) %llu\n", PF_LOAD(pf_slots),
           PF_LOAD(pf_noslot));
    logmsg(LOGMSG_USER, "osqlpf requests dropped: transaction gone %llu, already applied %llu, schema change %llu\n",
           PF_LOAD(pf_drop_txn), PF_LOAD(pf_drop_applied), PF_LOAD(pf_drop_sc));
    logmsg(LOGMSG_USER, "osqlpf lookups done %llu, given up on a lock in use %llu\n", PF_LOAD(pf_lookups),
           PF_LOAD(gbl_prefault_lock_giveups));
    logmsg(LOGMSG_USER,
           "osqlpf block processor rows prefetched %llu, skipped: previous lookups running %llu, pool busy %llu, "
           "lookahead done %llu\n",
           PF_LOAD(pf_bpk_rows), PF_LOAD(pf_bpk_pending), PF_LOAD(pf_bpk_busy), PF_LOAD(pf_bpk_lookahead));
    logmsg(LOGMSG_USER, "osqlpf block processor rows skipped: lookahead done through their op %llu\n",
           PF_LOAD(pf_bpk_lookahead_seq));
    logmsg(LOGMSG_USER, "osqlpf block processor row requests queued %llu, dropped: table changed %llu\n",
           PF_LOAD(pf_bpr_queued), PF_LOAD(pf_bpr_changed));
    logmsg(LOGMSG_USER,
           "osqlpf key prefetch switch %s, key prefetch %s, last window %.2f%% of key lookups read a page, flips "
           "%llu, rows skipped: cache warm %llu\n",
           osqlpf_auto_armed() ? "armed" : "not armed", osqlpf_auto_armed() && ATOMIC_LOAD32(auto_warm) ? "off" : "on",
           ATOMIC_LOAD32(auto_last) / 100.0, PF_LOAD(auto_flips), PF_LOAD(pf_bpk_warm));
    logmsg(LOGMSG_USER,
           "osqlpf skip cached indexes %s, lookups skipped: index cached %llu, probes of a cached index %llu, "
           "cached indexes that read a page again %llu\n",
           osqlpf_ix_counted() ? "on" : "off", PF_LOAD(pf_ix_skipped), PF_LOAD(pf_ix_probes), PF_LOAD(pf_ix_cold));
    bdb_prefault_nolock_stats();
}

static void osqlpf_set_table(osqlpf_rq_t *req, struct dbtable *db)
{
    req->db = db;
    strncpy0(req->tablename, db->tablename, sizeof(req->tablename));
    req->handle = db->handle;
    req->tableversion = db->tableversion;
}

/* From the osql reader thread, which holds no schema lock: only the name and
 * version the replica sent; the worker looks the table up under the lock */
static void osqlpf_set_table_name(osqlpf_rq_t *req, const struct osqlpf_tbl *tbl)
{
    req->db = NULL;
    strncpy0(req->tablename, tbl->name, sizeof(req->tablename));
    req->handle = NULL;
    req->tableversion = tbl->version;
}

/* osql request io prefault, code stolen from prefault.c */

/* The key of an index on expressions is computed by an internal SQL query
 * (indexes_expressions_data): far too costly for a prefetch, skip it */
static int ix_has_expr(struct dbtable *db, int ix)
{
    struct schema *sc;
    int i;

    if (!db->ix_expr || !db->ixschema || !(sc = db->ixschema[ix]))
        return 0;
    for (i = 0; i < sc->nmembers; i++)
        if (sc->member[i].isExpr)
            return 1;
    return 0;
}

/* Process exit closes the environment while workers may still run: stopping
 * the pool does not wait for them, and queued requests still run. A worker
 * uses the environment (its lookups, and the free of its locker) only while
 * it counts in env_users; osqlpfthdpool_env_closing refuses new users and
 * waits for the counted ones before the environment is closed */
static pthread_mutex_t env_lk = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t env_cd = PTHREAD_COND_INITIALIZER;
static int env_users;
static int env_closing;

static int osqlpf_env_enter(void)
{
    int ok;
    Pthread_mutex_lock(&env_lk);
    ok = !env_closing;
    if (ok)
        env_users++;
    Pthread_mutex_unlock(&env_lk);
    return ok;
}

static void osqlpf_env_leave(void)
{
    Pthread_mutex_lock(&env_lk);
    if (--env_users == 0 && env_closing)
        Pthread_cond_signal(&env_cd);
    Pthread_mutex_unlock(&env_lk);
}

/* before the environment is closed */
void osqlpfthdpool_env_closing(void)
{
    Pthread_mutex_lock(&env_lk);
    env_closing = 1;
    while (env_users > 0)
        Pthread_cond_wait(&env_cd, &env_lk);
    Pthread_mutex_unlock(&env_lk);
}

/* A worker keeps a locker for its lookups (see bdb_fetch_prefault_int):
 * free it when the thread ends, unless the environment is closing */
static void osqlpfault_thd_end(struct thdpool *pool, void *thddata)
{
    if (osqlpf_env_enter()) {
        bdb_prefault_locker_free();
        osqlpf_env_leave();
    }
}

int osqlpfthdpool_init(void)
{
    int i = 0;
    gbl_osqlpfault_thdpool = thdpool_create("osqlpfaultpool", 0);
    thdpool_set_delt_fn(gbl_osqlpfault_thdpool, osqlpfault_thd_end);

    if (!gbl_exit_on_pthread_create_fail)
        thdpool_unset_exit(gbl_osqlpfault_thdpool);

    thdpool_set_minthds(gbl_osqlpfault_thdpool, 0);
    thdpool_set_maxthds(gbl_osqlpfault_thdpool, gbl_osqlpfault_threads);
    thdpool_set_maxqueue(gbl_osqlpfault_thdpool, 1000);
    thdpool_set_linger(gbl_osqlpfault_thdpool, 10);
    thdpool_set_longwaitms(gbl_osqlpfault_thdpool, 10000);

    gbl_osqlpf_step = (osqlpf_step *)calloc(1000, sizeof(osqlpf_step));
    if (gbl_osqlpf_step == NULL)
        return 1;
    gbl_osqlpf_stepq = queue_new();
    if (gbl_osqlpf_stepq == NULL)
        return 1;
    for (i = 0; i < 1000; i++) {
        int *ii = (int *)malloc(sizeof(int));
        *ii = i;
        gbl_osqlpf_step[i].rqid = 0;
        gbl_osqlpf_step[i].applying = 0;
        queue_add(gbl_osqlpf_stepq, ii);
    }
    return 0;
}

static int is_bad_rc(int rc)
{
    if (rc == 0)
        return 0;
    if (rc == 1)
        return 0;

    return 1;
}

static void osqlpfault_do_work_pp(struct thdpool *pool, void *work,
                                  void *thddata, int op);

/* Lookahead progress of a transaction, in its slot: lookahead counts its
 * requests queued or running; lookahead_drop is the lowest seq of a request
 * dropped before doing its work (or not built, or of an op whose lookahead
 * could not be queued). Some request counted, none pending and none dropped:
 * the lookahead has read every key of the transaction, so the block processor
 * need not prefetch them again.
 * Per op: the osql reader counts the request of an op before the request of
 * the next op (higher seq), and a request counts its key requests before it
 * ends. So when the count drops to 0, every request of every op up to the
 * highest seq counted (read before the decrement) has ended:
 * lookahead_done. Below lookahead_drop, such an op is fully read.
 * The words carry the slot's generation, which the osql reader bumps when it
 * takes the slot, and change by compare-and-swap only while the generation is
 * the request's: a request of a previous owner cannot change the next
 * owner's, and nothing waits for it. */
enum { LA_ADD, LA_MIN, LA_MAX };
#define LA_GEN(w) ((unsigned)((w) >> 32))
#define LA_VAL(w) ((unsigned)(w))
#define LA_WORD(g, v) ((uint64_t)(g) << 32 | (unsigned)(v))

/* the request belongs to the current transaction of the slot. rqid is read
 * first: it is 0 once the slot is returned, and the next owner sets the
 * generation before its rqid */
static int osqlpf_slot_mine(osqlpf_rq_t *req, int slot)
{
    osqlpf_step *s = &gbl_osqlpf_step[slot];
    return ATOMIC_LOAD64(s->rqid) != 0 && ATOMIC_LOAD32(s->lookahead_gen) == req->gen;
}

/* add v to, or lower (0 is none) or raise to v, the value of generation g:
 * the new value, or -1 if the slot moved on */
static long long osqlpf_la_update(uint64_t *p, unsigned g, unsigned v, int op)
{
    uint64_t w, n;
    do {
        unsigned o;
        w = ATOMIC_LOAD64(*p);
        o = LA_VAL(w);
        if (LA_GEN(w) != g)
            return -1;
        if ((op == LA_MIN && o && o <= v) || (op == LA_MAX && o >= v))
            return o;
        n = LA_WORD(g, op == LA_ADD ? o + v : v);
    } while (!CAS64(*p, w, n));
    return LA_VAL(n);
}

static void osqlpf_la_begin(osqlpf_rq_t *req)
{
    osqlpf_step *s = &gbl_osqlpf_step[req->i];
    if (osqlpf_la_update(&s->lookahead, req->gen, 1, LA_ADD) >= 0 &&
        req->type != OSQLPFRQ_KEY) /* an op's request, from the osql reader: after the count */
        XCHANGE32(s->lookahead_enq_seq, (unsigned)req->seq);
}

static void osqlpf_la_end(osqlpf_rq_t *req, int dropped)
{
    osqlpf_step *s;
    unsigned enq;
    if (req->i < 0)
        return;
    s = &gbl_osqlpf_step[req->i];
    if (dropped) /* before the decrement: whoever sees the count drop sees this */
        osqlpf_la_update(&s->lookahead_drop, req->gen, (unsigned)req->seq, LA_MIN);
    enq = ATOMIC_LOAD32(s->lookahead_enq_seq); /* before the decrement */
    if (osqlpf_la_update(&s->lookahead, req->gen, -1, LA_ADD) == 0)
        osqlpf_la_update(&s->lookahead_done, req->gen, enq, LA_MAX);
}

/* a request that could not be built, or an op whose lookahead cannot be
   queued: the lookahead is incomplete from this op on */
static int osqlpf_la_drop(int i, unsigned gen, unsigned long long seq)
{
    if (i >= 0)
        osqlpf_la_update(&gbl_osqlpf_step[i].lookahead_drop, gen, (unsigned)seq, LA_MIN);
    return -1;
}

static int osqlpf_enqueue(osqlpf_rq_t *req)
{
    int rc;
    if (req->i >= 0)
        osqlpf_la_begin(req);
    rc = thdpool_enqueue(gbl_osqlpfault_thdpool, osqlpfault_do_work_pp, req, 0, NULL, 0);
    if (rc != 0)
        osqlpf_la_end(req, 1);
    return rc;
}

/* Queue a copy of *tmpl, with a copy of rec (reclen bytes) if not NULL.
 * Advisory: a request that cannot be built or queued is dropped. */
static int osqlpf_submit(const osqlpf_rq_t *tmpl, const void *rec, int reclen)
{
    osqlpf_rq_t *req;
    if (rec && reclen > 0xffff) /* longer than any record: req->len cannot hold it */
        return osqlpf_la_drop(tmpl->i, tmpl->gen, tmpl->seq);
    if ((req = malloc(sizeof(osqlpf_rq_t))) == NULL)
        return osqlpf_la_drop(tmpl->i, tmpl->gen, tmpl->seq);
    *req = *tmpl;
    req->record = NULL;
    if (rec) {
        if ((req->record = malloc(reclen)) == NULL) {
            free(req);
            return osqlpf_la_drop(tmpl->i, tmpl->gen, tmpl->seq);
        }
        memcpy(req->record, rec, reclen);
        req->len = reclen;
    }
    if (osqlpf_enqueue(req) == 0)
        return 0;
    free(req->record);
    free(req);
    return -1;
}

/* the key the worker of a block processor row looks up itself */
struct osqlpf_key {
    int ix;
    int len; /* 0: none yet */
    char key[MAXKEYLEN + 1];
};

/* Queue a lookup of key k->key of index k->index; a block processor request
 * counts it in its slot's bp_pending, in its generation, until it is done.
 * With keep, the first key goes there instead, for the caller. 1 if queued. */
static int osqlpf_submit_key(const osqlpf_rq_t *k, struct osqlpf_key *keep)
{
    uint64_t *pending = k->i <= -2 ? &gbl_osqlpf_step[-2 - k->i].bp_pending : NULL;
    int counted;

    if (keep && keep->len == 0) {
        keep->ix = k->index;
        keep->len = k->len;
        memcpy(keep->key, k->key, k->len);
        return 0;
    }
    counted = pending && osqlpf_la_update(pending, k->gen, 1, LA_ADD) >= 0;
    if (osqlpf_submit(k, NULL, 0) == 0)
        return 1;
    if (counted)
        osqlpf_la_update(pending, k->gen, -1, LA_ADD);
    return 0;
}

/* Queue a lookup of the old and the new key of each index from first_ix on,
 * formed from the ondisk rows oldrec and newrec (either can be NULL); a new
 * key equal to the old one is looked up once. *k gives the table, slot and
 * session of the requests. Returns the number of lookups queued. */
static int osqlpf_queue_keys(osqlpf_rq_t *k, int first_ix, const void *oldrec, const void *newrec,
                             struct osqlpf_key *keep)
{
    char kn[MAXKEYLEN + 1];
    struct dbtable *db = k->db;
    int ix, ksz, o, n, nq = 0;

    k->type = OSQLPFRQ_KEY;
    k->genid = -1;
    k->record = NULL;
    k->oldrec = k->newrec = NULL;
    for (ix = first_ix; ix < db->nix; ix++) {
        if (ix_has_expr(db, ix))
            continue;
        ksz = getkeysize(db, ix);
        if (ksz <= 0 || ksz > MAXKEYLEN)
            continue;
        k->index = ix;
        k->len = ksz;
        o = oldrec && stag_ondisk_to_ix(db, ix, (char *)oldrec, (char *)k->key) != -1;
        n = newrec && stag_ondisk_to_ix(db, ix, (char *)newrec, kn) != -1;
        if (n && o && memcmp(k->key, kn, ksz) == 0)
            n = 0; /* looked up once */
        if (o && !osqlpf_ix_skip(db, ix))
            nq += osqlpf_submit_key(k, keep);
        if (n && !osqlpf_ix_skip(db, ix)) {
            memcpy(k->key, kn, ksz);
            nq += osqlpf_submit_key(k, keep);
        }
    }
    return nq;
}

/* The lookahead, from the osql reader thread: queue the work of one row op of
 * the table the replica named. genid != -1: read the old row, then look up
 * its keys; rec: look up the keys of the new row (unless equal to the old). */
static void osqlpf_queue_op(int type, const struct osqlpf_tbl *tbl, unsigned long long genid, const void *rec,
                            int reclen, int i, unsigned long long seq)
{
    osqlpf_rq_t t = {.type = type, .genid = genid, .index = -1, .i = i, .seq = seq};
    t.gen = ATOMIC_LOAD32(gbl_osqlpf_step[i].lookahead_gen); /* the osql reader owns slot i */
    osqlpf_set_table_name(&t, tbl);
    osqlpf_submit(&t, rec, reclen);
}

/* Key lookups only bring the key's leaf into the buffer pool, without page
 * locks; a lookup that gives up on a page it reads is done with locks */
int gbl_osqlpf_nolock_walk = 0;

/* a worker's key lookup; with the switch armed or osqlpf_skip_cached_ix,
   count whether it read a page */
static int osqlpf_key_lookup(struct ireq *iq, int ix, void *key, int len)
{
    int fndrrn = 0, armed = osqlpf_auto_armed(), ixc = osqlpf_ix_counted(), rc, read;
    char fndkey[MAXKEYLEN + 1];
    unsigned long long genid = 0;
    unsigned reads = armed || ixc ? bdb_get_thread_stats()->n_preads : 0;

    ATOMIC_ADD64(pf_lookups, 1);
    rc = gbl_osqlpf_nolock_walk ? bdb_prefault_nolock_ix(iq->usedb->handle, ix, key, len) : 1;
    if (rc > 0) /* not tried, or gave up on a page it read: look it up with page locks */
        rc = ix_find_prefault(iq, ix, key, len, fndkey, &fndrrn, &genid, NULL, NULL, 0);
    else /* the leaf was read, or the table lock was refused */
        rc = rc == 0 ? IX_FND : ERR_INTERNAL;
    if ((armed || ixc) && is_good_ix_find_rc(rc)) { /* not a lookup that gave up on a lock */
        read = bdb_get_thread_stats()->n_preads != reads;
        if (armed)
            osqlpf_auto_count(read);
        if (ixc)
            osqlpf_ix_count(iq->usedb, ix, read);
    }
    return rc;
}

static void osqlpfault_do_work(struct thdpool *pool, void *work, void *thddata)
{
    int rc = 0;
    struct ireq iq;
    osqlpf_rq_t *req = (osqlpf_rq_t *)work;
    unsigned char *oldrow = NULL;
    int schema_locked = 0;
    /* the request did its lookup (and queued its key requests) */
    int done_ok = 0;
    int slot = req->i >= 0 ? req->i : -2 - req->i; /* i <= -2: block processor (osqlpf_bp_keys) */
    /* the process is exiting: the environment may be closed */
    if (!osqlpf_env_enter()) {
        osqlpf_la_end(req, 1);
        return;
    }
    init_fake_ireq(thedb, &iq);
    bdb_thread_event(thedb->bdb_env, BDBTHR_EVENT_START);
    if (gbl_prefault_udp)
        send_prefault_udp = 2;

    if (!gbl_osqlpfault_threads)
        goto done;

    /* the slot fields are read without a lock while their owner writes them (atomics); a request
       that is stale by the time it runs only costs one lookup */
    if (slot >= 0 && !osqlpf_slot_mine(req, slot)) {
        ATOMIC_ADD64(pf_drop_txn, 1);
        goto done;
    }
    /* the block processor started applying the transaction: too late */
    if (req->i >= 0 && ATOMIC_LOAD32(gbl_osqlpf_step[req->i].applying)) {
        ATOMIC_ADD64(pf_drop_applied, 1);
        goto done;
    }

    /* A schema change closes or replaces table handles under the schema
       write lock: skip the work while one runs, and use the table only if it
       is still the one the request was queued for */
    if (get_schema_change_in_progress(__func__, __LINE__) || tryrdlock_schema_lk() != 0) {
        ATOMIC_ADD64(pf_drop_sc, 1);
        goto done;
    }
    schema_locked = 1;
    struct dbtable *db = get_dbtable_by_name(req->tablename);
    if (db == NULL || db->tableversion != req->tableversion ||
        (req->db && (db != req->db || db->handle != req->handle))) {
        if (req->type == OSQLPFRQ_BPROW) /* its records may have the old format */
            ATOMIC_ADD64(pf_bpr_changed, 1);
        else
            ATOMIC_ADD64(pf_drop_sc, 1);
        goto done;
    }
    iq.usedb = db;

    if (req->type == OSQLPFRQ_KEY) {
        rc = osqlpf_key_lookup(&iq, req->index, req->key, req->len);
        done_ok = is_good_ix_find_rc(rc); /* a lookup that failed or gave up on a lock may have read nothing */
        goto done;
    }

    osqlpf_rq_t k = *req;
    osqlpf_set_table(&k, db);

    if (req->type == OSQLPFRQ_BPROW) {
        struct osqlpf_key own;
        uint64_t last;
        int nq;

        /* queue all keys but one, so that their leaves are read in parallel,
           then look that one up here */
        own.len = 0;
        nq = osqlpf_queue_keys(&k, 1, req->oldrec, req->newrec, &own);
        /* count them as the block processor's last row's, if it still is (see osqlpf_bp_keys) */
        last = req->bprow << 32 | 1;
        if (nq > 0)
            CAS64(gbl_osqlpf_step[slot].bp_last, last, last + nq);
        if (own.len > 0)
            osqlpf_key_lookup(&iq, own.ix, own.key, own.len);
        done_ok = 1;
        goto done;
    }

    /* a row op: read the old row (update, delete), then queue its keys */
    if (req->genid != -1) {
        int fndlen = 0;
        int od_len = getdatsize(db);
        if (od_len <= 0 || (oldrow = malloc(od_len)) == NULL)
            goto done;
        ATOMIC_ADD64(pf_lookups, 1);
        rc = ix_find_by_rrn_and_genid_prefault(&iq, 2, req->genid, oldrow, &fndlen, od_len);
        if (is_bad_rc(rc) || fndlen != od_len)
            goto done;
    }
    /* the new row is read with the table's layout: it must be that long */
    if (req->record && req->len < getdatsize(db))
        goto done;
    osqlpf_queue_keys(&k, 0, oldrow, req->record, NULL);
    /* the master fills sequence columns of a new row: its keys may differ */
    struct schema *ondisk = get_schema(db, -1);
    done_ok = !(req->record && ondisk && ondisk->has_nextseq);

done:
    /* after the key requests were queued (they hold the count up) */
    osqlpf_la_end(req, !done_ok);
    if (schema_locked)
        unlock_schema_lk();
    free(oldrow);
    bdb_thread_event(thedb->bdb_env, BDBTHR_EVENT_DONE);
    send_prefault_udp = 0;
    osqlpf_env_leave();
}

static void osqlpfault_do_work_pp(struct thdpool *pool, void *work,
                                  void *thddata, int op)
{
    osqlpf_rq_t *req = (osqlpf_rq_t *)work;
    switch (op) {
    case THD_RUN:
        osqlpfault_do_work(pool, work, thddata);
        break;
    default:
        osqlpf_la_end(req, 1); /* never ran */
        break;
    }
    if (req->i <= -2) /* a block processor request of slot -2 - i is done */
        osqlpf_la_update(&gbl_osqlpf_step[-2 - req->i].bp_pending, req->gen, -1, LA_ADD);
    free(req->record);
    free(req);
}

int osql_page_prefault(char *rpl, int rplen, struct osqlpf_tbl *tbl, int **iq_step_ix, unsigned long long rqid,
                       unsigned long long seq)
{
    int last_step_idex;
    int *ii;
    unsigned g;
    osql_rpl_t rpl_op;
    uint8_t *p_buf = (uint8_t *)rpl;
    uint8_t *p_buf_end = p_buf + rplen;
    osqlcomm_rpl_type_get(&rpl_op, p_buf, p_buf_end);

    /* prefault is off, or its pool is stopped and refuses (and logs) every
       request: queue nothing, and the lookahead misses this op */
    if (!gbl_osqlpfault_threads || thdpool_get_status(gbl_osqlpfault_thdpool)) {
        if (*iq_step_ix)
            osqlpf_la_drop(**iq_step_ix, ATOMIC_LOAD32(gbl_osqlpf_step[**iq_step_ix].lookahead_gen), seq);
        return 0;
    }

    if (*iq_step_ix == NULL) {
        Pthread_mutex_lock(&osqlpf_mutex);
        ii = queue_next(gbl_osqlpf_stepq);
        Pthread_mutex_unlock(&osqlpf_mutex);
        if (ii == NULL) { /* all slots in use: no prefault for this transaction */
            ATOMIC_ADD64(pf_noslot, 1);
            return 0;
        }
        ATOMIC_ADD64(pf_slots, 1);
        XCHANGE32(gbl_osqlpf_step[*ii].applying, 0);
        /* no lookup counted; the row numbers go on, so that the
           compare-and-swap of a previous owner's worker cannot match */
        XCHANGE64(gbl_osqlpf_step[*ii].bp_last, ATOMIC_LOAD64(gbl_osqlpf_step[*ii].bp_last) & ~0xffffffffULL);
        g = ATOMIC_LOAD32(gbl_osqlpf_step[*ii].lookahead_gen) + 1; /* only the slot's owner changes it */
        XCHANGE64(gbl_osqlpf_step[*ii].bp_pending, LA_WORD(g, 0));
        XCHANGE32(gbl_osqlpf_step[*ii].lookahead_enq_seq, 0);
        XCHANGE64(gbl_osqlpf_step[*ii].lookahead, LA_WORD(g, 0));
        XCHANGE64(gbl_osqlpf_step[*ii].lookahead_done, LA_WORD(g, 0));
        /* ops before this one (seq 1) were missed: no slot was free, or prefault was off */
        XCHANGE64(gbl_osqlpf_step[*ii].lookahead_drop, LA_WORD(g, seq > 1 ? 1 : 0));
        XCHANGE32(gbl_osqlpf_step[*ii].lookahead_gen, g);
        XCHANGE64(gbl_osqlpf_step[*ii].rqid, rqid); /* last: the slot is owned once its rqid is set */
        *iq_step_ix = ii;
    }
    last_step_idex = **iq_step_ix;

    /* payload follows the rqid or the (larger) uuid header, as in the block processor */
    uint8_t *p_dt = (uint8_t *)rpl + (rqid == OSQL_RQID_USE_UUID ? sizeof(osql_uuid_rpl_t) : sizeof(osql_rpl_t));

    switch (rpl_op.type) {
    case OSQL_USEDB: {
        int version = 0;
        const char *tablename = get_tablename_from_rpl(rqid == OSQL_RQID_USE_UUID, (uint8_t *)rpl, rplen, &version);

        /* the ops that follow are for this table; a queue or a bad name: none */
        tbl->name[0] = '\0';
        if (tablename && strlen(tablename) < sizeof(tbl->name) && !is_tablename_queue(tablename)) {
            strcpy(tbl->name, tablename);
            tbl->version = version;
        }
    } break;
    case OSQL_DELREC:
    case OSQL_DELETE: {
        osql_del_t dt = {0};
        p_buf = p_dt;
        p_buf = (uint8_t *)osqlcomm_del_type_get(&dt, p_buf, p_buf_end,
                                                 rpl_op.type == OSQL_DELETE);
        if (p_buf == NULL || tbl->name[0] == '\0') {
            osqlpf_la_drop(last_step_idex, ATOMIC_LOAD32(gbl_osqlpf_step[last_step_idex].lookahead_gen), seq);
            break;
        }
        osqlpf_queue_op(OSQLPFRQ_OLDDATA_OLDKEYS, tbl, dt.genid, NULL, 0, last_step_idex, seq);
    } break;
    case OSQL_INSREC:
    case OSQL_INSERT: {
        osql_ins_t dt;
        unsigned char *pData = NULL;
        uint8_t *p_buf = p_dt;
        pData = (uint8_t *)osqlcomm_ins_type_get(&dt, p_buf, p_buf_end,
                                                 rpl_op.type == OSQL_INSREC);
        if (pData == NULL || tbl->name[0] == '\0' || dt.nData <= 0 || dt.nData > p_buf_end - pData) {
            osqlpf_la_drop(last_step_idex, ATOMIC_LOAD32(gbl_osqlpf_step[last_step_idex].lookahead_gen), seq);
            break;
        }
        osqlpf_queue_op(OSQLPFRQ_NEWDATA_NEWKEYS, tbl, -1, pData, dt.nData, last_step_idex, seq);
    } break;
    case OSQL_UPDREC:
    case OSQL_UPDATE: {
        osql_upd_t dt;
        uint8_t *p_buf = p_dt;
        unsigned char *pData;
        pData = (uint8_t *)osqlcomm_upd_type_get(&dt, p_buf, p_buf_end,
                                                 rpl_op.type == OSQL_UPDATE);
        if (pData == NULL || tbl->name[0] == '\0' || dt.nData <= 0 || dt.nData > p_buf_end - pData) {
            osqlpf_la_drop(last_step_idex, ATOMIC_LOAD32(gbl_osqlpf_step[last_step_idex].lookahead_gen), seq);
            break;
        }
        osqlpf_queue_op(OSQLPFRQ_OLDDATA_OLDKEYS_NEWKEYS, tbl, dt.genid, pData, dt.nData, last_step_idex, seq);
    } break;
    default:
        return 0;
    }
    return 0;
}

/* Block processor (tunable osqlpf_bp_keys): before it changes a row's index
 * entries one after another, have the prefault pool look up its old and new
 * keys so that their leaf pages are read in parallel.  The block processor
 * only copies the row into one request; a worker forms the keys.  Index 0 is
 * left out: the block processor works on it first. Only for osql
 * transactions that hold a slot: the slot counts the lookups. */
int gbl_osqlpf_bp_keys = 1;
void osqlpf_bp_keys(struct ireq *iq, const void *oldrec, const void *newrec)
{
    static __thread unsigned probe;
    struct dbtable *db = iq->usedb;
    int *slot = iq->osql_step_ix;
    osqlpf_step *s;
    uint64_t last;
    unsigned seq = iq->osqlpf_seq, drop;
    osqlpf_rq_t *req;
    char *p;
    int len;

    iq->osqlpf_seq = 0; /* the lookahead covered the op's first row only (not an upsert's update) */

    /* db->nix <= 1: no index past index 0, nothing to look up */
    if (!gbl_osqlpf_bp_keys || !gbl_osqlpfault_threads || !gbl_osqlpfault_thdpool || !db || db->nix <= 1 || !slot ||
        thdpool_get_status(gbl_osqlpfault_thdpool))
        return;
    s = &gbl_osqlpf_step[*slot];
    /* A lookup of a page this transaction already changed waits for its
       commit. While lookups queued before the previous row still run, queue
       no more (in a large transaction they would hold every worker until the
       commit). bp_last is read first: a worker raises bp_pending before it
       raises bp_last, so a race can only skip a row. */
    last = ATOMIC_LOAD64(s->bp_last);
    if (LA_VAL(ATOMIC_LOAD64(s->bp_pending)) > (last & 0xffffffff)) {
        ATOMIC_ADD64(pf_bpk_pending, 1);
        return;
    }
    /* the transaction's lookahead already read these keys (count first: see
       osqlpf_la_end); only for an op's row: the lookahead never saw the
       others (an upsert's update, a cascade) */
    if (seq && LA_VAL(ATOMIC_LOAD64(s->lookahead)) == 0 && ATOMIC_LOAD32(s->lookahead_enq_seq) &&
        LA_VAL(ATOMIC_LOAD64(s->lookahead_drop)) == 0) {
        ATOMIC_ADD64(pf_bpk_lookahead, 1);
        return;
    }
    /* or every lookahead request of this row's op ended (done first: see osqlpf_la_end) */
    if (seq && seq <= LA_VAL(ATOMIC_LOAD64(s->lookahead_done)) &&
        ((drop = LA_VAL(ATOMIC_LOAD64(s->lookahead_drop))) == 0 || seq < drop)) {
        ATOMIC_ADD64(pf_bpk_lookahead_seq, 1);
        return;
    }
    /* only with spare capacity: behind a backlog the lookups would come after the block processor's own reads */
    if (thdpool_get_queue_depth(gbl_osqlpfault_thdpool) > 0) {
        ATOMIC_ADD64(pf_bpk_busy, 1);
        return;
    }
    /* the cache is warm (see osqlpf_auto_count): skip, but for one row in
       OSQLPF_AUTO_PROBE, whose lookups tell when the cache turns cold */
    if (ATOMIC_LOAD32(auto_warm)) {
        if (!osqlpf_auto_armed()) { /* not counting: armed again, start from "on" */
            XCHANGE32(auto_warm, 0);
            XCHANGE64(auto_window, 0);
        } else if (++probe % OSQLPF_AUTO_PROBE != 0) {
            ATOMIC_ADD64(pf_bpk_warm, 1);
            return;
        }
    }
    ATOMIC_ADD64(pf_bpk_rows, 1);

    /* one request with a copy of the records; advisory: give up on any failure */
    len = getdatsize(db);
    req = calloc(1, sizeof(osqlpf_rq_t) + (oldrec ? len : 0) + (newrec ? len : 0));
    if (req == NULL)
        return;
    req->type = OSQLPFRQ_BPROW;
    req->index = -1;
    osqlpf_set_table(req, db);
    req->genid = -1;
    req->i = -2 - *slot; /* request index < 0: issued by the block processor */
    p = (char *)(req + 1);
    if (oldrec) {
        req->oldrec = memcpy(p, oldrec, len);
        p += len;
    }
    if (newrec)
        req->newrec = memcpy(p, newrec, len);
    /* the slot's transaction: its lookups count in bp_pending, in its
       generation; bp_last holds the row's number and its lookups, 1 until
       the worker queues its keys */
    req->gen = ATOMIC_LOAD32(s->lookahead_gen);
    req->bprow = (last >> 32) + 1;
    XCHANGE64(s->bp_last, req->bprow << 32 | 1);
    osqlpf_la_update(&s->bp_pending, req->gen, 1, LA_ADD);
    if (osqlpf_enqueue(req) != 0) {
        osqlpf_la_update(&s->bp_pending, req->gen, -1, LA_ADD);
        XCHANGE64(s->bp_last, last);
        free(req);
        return;
    }
    ATOMIC_ADD64(pf_bpr_queued, 1);
}
