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

static osqlpf_step *gbl_osqlpf_step = NULL;

static queue_type *gbl_osqlpf_stepq = NULL;

static pthread_mutex_t osqlpf_mutex = PTHREAD_MUTEX_INITIALIZER;

typedef struct osqlpf_rq {
    short type;
    struct dbtable *db;
    unsigned long long genid;
    int index;
    unsigned char key[MAXKEYLEN + 1];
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
    int probe;    /* a block processor row of a table whose indexes all count as cached: skip none */
    /* the old and the new row, in the request's allocation */
    char *oldrec;
    char *newrec;
} osqlpf_rq_t;

extern uint64_t gbl_prefault_lock_giveups;

/* Totals since start, printed by `stat prefault`, to tell whether osql
 * prefault does useful work or drops everything */
static uint64_t pf_slots, pf_noslot, pf_drop_txn, pf_drop_applied, pf_drop_sc, pf_lookups, pf_bpk_rows, pf_bpk_busy,
    pf_bpk_lookahead, pf_bpr_queued, pf_bpr_changed, pf_bpk_warm, pf_stop_op;

/* osqlpf_skip_cached_ix: an index whose last OSQLPF_IX_CACHED prefault
 * lookups all found their pages cached gains nothing from them: its lookups
 * are skipped, but for one row in OSQLPF_IX_PROBE, until one reads a page.
 * The count is per index of the table (db->osqlpf_ix_cached): below
 * OSQLPF_IX_CACHED, the lookups in a row that read no page; from there on it
 * also counts the skipped rows, to pick the probes. Only workers that hold
 * the schema lock and checked the table's version, and block processors,
 * use it; a schema change that changes the table replaces its content, with
 * counts at 0. berkdb counts the page reads of a thread only with thread
 * stats and a read alarm (on by default): without them nothing is skipped.
 * The counts of a table start again from 0 when the counting turns back on
 * (ix_epoch): the cache may have changed while nothing was counted. */
int gbl_osqlpf_skip_cached_ix = 1;
#define OSQLPF_IX_CACHED 64
#define OSQLPF_IX_PROBE 16
static uint64_t pf_ix_skipped, pf_ix_probes, pf_ix_cold;
static uint32_t ix_on, ix_epoch; /* ix_epoch: times the counting turned on */

extern int __berkdb_read_alarm_ms;

static int osqlpf_ix_counted(void)
{
    uint32_t on = gbl_osqlpf_skip_cached_ix && gbl_bb_berkdb_enable_thread_stats && __berkdb_read_alarm_ms;

    if (on != ATOMIC_LOAD32(ix_on) && XCHANGE32(ix_on, on) != on && on)
        ATOMIC_ADD32(ix_epoch, 1);
    return on;
}

/* db's counts, at 0 if they were counted before the counting last turned on */
static uint32_t *osqlpf_ix_counts(struct dbtable *db)
{
    uint32_t e = ATOMIC_LOAD32(ix_epoch);
    int ix;

    if (ATOMIC_LOAD32(db->osqlpf_ix_epoch) != e) {
        for (ix = 0; ix < MAXINDEX; ix++)
            XCHANGE32(db->osqlpf_ix_cached[ix], 0);
        XCHANGE32(db->osqlpf_ix_epoch, e);
    }
    return db->osqlpf_ix_cached;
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

/* skip the nlookups lookups of a row in index ix: its pages were cached the
   last times; with probe, the row is a probe already */
static int osqlpf_ix_skip(struct dbtable *db, int ix, int nlookups, int probe)
{
    uint32_t *c;

    if (!osqlpf_ix_counted())
        return 0;
    c = &osqlpf_ix_counts(db)[ix];
    if (ATOMIC_LOAD32(*c) < OSQLPF_IX_CACHED)
        return 0;
    if (probe || ATOMIC_ADD32(*c, 1) % OSQLPF_IX_PROBE == 0) { /* a probe */
        ATOMIC_ADD64(pf_ix_probes, 1);
        return 0;
    }
    ATOMIC_ADD64(pf_ix_skipped, nlookups);
    return 1;
}

#define PF_LOAD(x) ((unsigned long long)ATOMIC_LOAD64(x))

void osqlpf_stats(void)
{
    logmsg(LOGMSG_USER, "osqlpf transactions with a slot %llu, without (all slots in use) %llu\n", PF_LOAD(pf_slots),
           PF_LOAD(pf_noslot));
    logmsg(LOGMSG_USER,
           "osqlpf requests dropped: transaction gone %llu, already applied %llu, schema change %llu; batched ops "
           "stopped part way %llu\n",
           PF_LOAD(pf_drop_txn), PF_LOAD(pf_drop_applied), PF_LOAD(pf_drop_sc), PF_LOAD(pf_stop_op));
    logmsg(LOGMSG_USER, "osqlpf lookups done %llu, given up on a lock in use %llu\n", PF_LOAD(pf_lookups),
           PF_LOAD(gbl_prefault_lock_giveups));
    logmsg(LOGMSG_USER, "osqlpf block processor rows prefetched %llu, skipped: pool busy %llu, lookahead done %llu\n",
           PF_LOAD(pf_bpk_rows), PF_LOAD(pf_bpk_busy), PF_LOAD(pf_bpk_lookahead));
    logmsg(LOGMSG_USER, "osqlpf block processor row requests queued %llu, dropped: table changed %llu\n",
           PF_LOAD(pf_bpr_queued), PF_LOAD(pf_bpr_changed));
    logmsg(LOGMSG_USER, "osqlpf block processor rows skipped: cache warm (every index cached) %llu\n",
           PF_LOAD(pf_bpk_warm));
    logmsg(LOGMSG_USER,
           "osqlpf skip cached indexes %s, lookups skipped: index cached %llu, probes of a cached index %llu, "
           "cached indexes that read a page again %llu\n",
           osqlpf_ix_counted() ? "on" : "off", PF_LOAD(pf_ix_skipped), PF_LOAD(pf_ix_probes), PF_LOAD(pf_ix_cold));
    bdb_prefault_nolock_stats();
    bdb_prefetch_leaves_stats();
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

/* the key size of index ix, if prefault looks its keys up, else 0 */
static int ix_prefault_keysize(struct dbtable *db, int ix)
{
    int ksz = getkeysize(db, ix);
    return ix_has_expr(db, ix) || ksz <= 0 || ksz > MAXKEYLEN ? 0 : ksz;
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

static void osqlpf_batch_free(void);

/* A worker keeps a locker for its lookups (see bdb_fetch_prefault_int):
 * free it when the thread ends, unless the environment is closing. Its
 * batch and io_uring ring (osqlpf_async_io) do not use the environment:
 * always freed */
static void osqlpfault_thd_end(struct thdpool *pool, void *thddata)
{
    if (osqlpf_env_enter()) {
        bdb_prefault_locker_free();
        osqlpf_env_leave();
    }
    osqlpf_batch_free();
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
 * could not be queued).
 * The osql reader counts the request of an op before the request of
 * the next op (higher seq), and a request counts its key requests before it
 * ends. So when the count drops to 0, every request of every op up to the
 * highest seq counted (read before the decrement) has ended:
 * lookahead_done. Below lookahead_drop, such an op is fully read, and the
 * block processor need not prefetch its keys again.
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

/* The request is stale: the transaction of its slot (if any) is gone (counted
 * in *gone), or, for a lookahead request, the block processor started
 * applying it (counted in *applied): too late, its lookups would only be
 * refused locks and pages the block processor reads itself. The owner is
 * checked first: a returned slot keeps "applying" until its next owner
 * clears it */
static int osqlpf_stale(osqlpf_rq_t *req, int slot, uint64_t *gone, uint64_t *applied)
{
    if (slot >= 0 && !osqlpf_slot_mine(req, slot)) {
        ATOMIC_ADD64(*gone, 1);
        return 1;
    }
    if (req->i >= 0 && ATOMIC_LOAD32(gbl_osqlpf_step[req->i].applying)) {
        ATOMIC_ADD64(*applied, 1);
        return 1;
    }
    return 0;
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

/* Queue a copy of *tmpl, with copies of the rows oldrec and newrec (len
 * bytes each) that are not NULL, in the same allocation.
 * Advisory: a request that cannot be built or queued is dropped. */
static int osqlpf_submit(const osqlpf_rq_t *tmpl, const void *oldrec, const void *newrec, int len)
{
    osqlpf_rq_t *req;
    char *p;
    /* a lookahead row: its worker checks its length (req->len); a block
       processor row needs none */
    int rowlen = (oldrec || newrec) && tmpl->type != OSQLPFRQ_BPROW;
    if ((rowlen && len > 0xffff) || /* longer than any record: req->len cannot hold it */
        (req = malloc(sizeof(osqlpf_rq_t) + (oldrec ? len : 0) + (newrec ? len : 0))) == NULL)
        return osqlpf_la_drop(tmpl->i, tmpl->gen, tmpl->seq);
    *req = *tmpl;
    p = (char *)(req + 1);
    req->oldrec = oldrec ? memcpy(p, oldrec, len) : NULL;
    req->newrec = newrec ? memcpy(p + (oldrec ? len : 0), newrec, len) : NULL;
    if (rowlen)
        req->len = len;
    if (osqlpf_enqueue(req) == 0)
        return 0;
    free(req);
    return -1;
}

/* the key the worker of a block processor row looks up itself */
struct osqlpf_key {
    int ix;
    int len; /* 0: none yet */
    char key[MAXKEYLEN + 1];
};

/* Queue a lookup of key k->key of index k->index. With keep, the first key
 * goes there instead, for the caller. */
static void osqlpf_submit_key(const osqlpf_rq_t *k, struct osqlpf_key *keep)
{
    if (keep && keep->len == 0) {
        keep->ix = k->index;
        keep->len = k->len;
        memcpy(keep->key, k->key, k->len);
    } else {
        osqlpf_submit(k, NULL, NULL, 0);
    }
}

/* Queue a lookup of the old and the new key of each index from first_ix on,
 * formed from the ondisk rows oldrec and newrec (either can be NULL); a new
 * key equal to the old one is looked up once. *k gives the table, slot and
 * session of the requests. */
static void osqlpf_queue_keys(osqlpf_rq_t *k, int first_ix, const void *oldrec, const void *newrec,
                              struct osqlpf_key *keep)
{
    char kn[MAXKEYLEN + 1];
    struct dbtable *db = k->db;
    int ix, ksz, o, n;

    k->type = OSQLPFRQ_KEY;
    k->genid = -1;
    for (ix = first_ix; ix < db->nix; ix++) {
        if ((ksz = ix_prefault_keysize(db, ix)) == 0)
            continue;
        k->index = ix;
        k->len = ksz;
        o = oldrec && stag_ondisk_to_ix(db, ix, (char *)oldrec, (char *)k->key) != -1;
        n = newrec && stag_ondisk_to_ix(db, ix, (char *)newrec, kn) != -1;
        if (n && o && memcmp(k->key, kn, ksz) == 0)
            n = 0; /* looked up once */
        if ((o || n) && osqlpf_ix_skip(db, ix, o + n, k->probe))
            continue;
        if (o)
            osqlpf_submit_key(k, keep);
        if (n) {
            memcpy(k->key, kn, ksz);
            osqlpf_submit_key(k, keep);
        }
    }
}

/* Key lookups only bring the key's leaf into the buffer pool, without page
 * locks; a lookup that gives up on a page it reads is done with locks */
int gbl_osqlpf_nolock_walk = 1;

/* a worker's key lookup; with osqlpf_skip_cached_ix, count whether it read a
   page */
static int osqlpf_key_lookup(struct ireq *iq, int ix, void *key, int len)
{
    int fndrrn = 0, ixc = osqlpf_ix_counted(), rc;
    char fndkey[MAXKEYLEN + 1];
    unsigned long long genid = 0;
    unsigned reads = ixc ? bdb_get_thread_stats()->n_preads : 0;

    ATOMIC_ADD64(pf_lookups, 1);
    rc = gbl_osqlpf_nolock_walk ? bdb_prefault_nolock_ix(iq->usedb->handle, ix, key, len) : 1;
    if (rc > 0) /* not tried, or gave up on a page it read: look it up with page locks */
        rc = ix_find_prefault(iq, ix, key, len, fndkey, &fndrrn, &genid, NULL, NULL, 0);
    else /* the leaf was read, or the table lock was refused */
        rc = rc == 0 ? IX_FND : ERR_INTERNAL;
    if (ixc && is_good_ix_find_rc(rc)) /* not a lookup that gave up on a lock */
        osqlpf_ix_count(iq->usedb, ix, bdb_get_thread_stats()->n_preads != reads);
    return rc;
}

/* Tunable osqlpf_async_io (default off): a worker forms the keys of its
 * request (and for an op, adds its old row), looks them all up at once with
 * bdb_prefetch_leaves, which reads the leaves not cached in one batch of
 * asynchronous reads, then queues as before the keys the batch could not
 * look up. The keys, and the indexes skipped (osqlpf_skip_cached_ix), are
 * those of osqlpf_queue_keys. Off: each key is a request of its own, as
 * before. */
int gbl_osqlpf_async_io; /* 1: io_uring in use when set; the tunable shows it live */

struct osqlpf_batch {
    int n;
    int dropped; /* a lookup failed or gave up on a lock */
    unsigned long long genid;
    /* indexes whose skip was decided for the request, and those skipped */
    uint64_t ix_seen, ix_skip;
    struct bdb_pfleaf k[BDB_PFLEAF_MAX];
    struct osqlpf_key key[BDB_PFLEAF_MAX];
};
typedef char osqlpf_batch_ix_mask[MAXINDEX <= 64 ? 1 : -1];
static __thread struct osqlpf_batch *osqlpf_batch_buf;

/* the worker's empty batch for a request of table db, or NULL if
 * osqlpf_async_io is off or cannot run on this thread now; the batch finds
 * its leaves without page locks, so it is off with osqlpf_nolock_walk */
static struct osqlpf_batch *osqlpf_batch_get(struct dbtable *db)
{
    struct osqlpf_batch *b;
    if (!gbl_osqlpf_nolock_walk || !bdb_prefetch_leaves_ready())
        return NULL;
    if ((b = osqlpf_batch_buf) == NULL && (b = osqlpf_batch_buf = malloc(sizeof(*b))) == NULL)
        return NULL;
    b->n = 0;
    b->dropped = 0;
    b->ix_seen = b->ix_skip = 0;
    return b;
}

static void osqlpf_batch_free(void)
{
    bdb_prefetch_leaves_thread_end();
    free(osqlpf_batch_buf);
    osqlpf_batch_buf = NULL;
}

/* add the row of genid to an empty batch */
static void osqlpf_batch_row(struct osqlpf_batch *b, unsigned long long genid)
{
    b->genid = genid;
    b->k[0].ixnum = -1;
    b->k[0].key = &b->genid;
    b->k[0].keylen = sizeof(b->genid);
    b->n = 1;
}

/* osqlpf_ix_skip for nlookups lookups of index ix: decided once per index of
 * the request, as osqlpf_queue_keys decides it once per row, though the
 * request adds the old and the new key of an index in two calls */
static int osqlpf_batch_skip(const osqlpf_rq_t *k, struct osqlpf_batch *b, int ix, int nlookups)
{
    uint64_t bit = 1ULL << ix;

    if (!(b->ix_seen & bit)) {
        b->ix_seen |= bit;
        if (osqlpf_ix_skip(k->db, ix, nlookups, k->probe))
            b->ix_skip |= bit;
    } else if (b->ix_skip & bit) {
        ATOMIC_ADD64(pf_ix_skipped, nlookups);
    }
    return (b->ix_skip & bit) != 0;
}

/* Add to b the key of each index from first_ix on formed from the ondisk row
 * rec, but a key equal to the one formed from the row other (if not NULL).
 * With oldrec, newrec, the calls (oldrec, NULL) then (newrec, oldrec), or
 * (newrec, NULL) then (oldrec, newrec), add the keys osqlpf_queue_keys
 * queues. A key b has no room for is queued. */
static void osqlpf_batch_keys(osqlpf_rq_t *k, struct osqlpf_batch *b, int first_ix, const void *rec, const void *other)
{
    char ko[MAXKEYLEN + 1];
    struct dbtable *db = k->db;
    struct osqlpf_key *e;
    int ix, ksz;

    if (rec == NULL)
        return;
    k->type = OSQLPFRQ_KEY;
    k->genid = -1;
    for (ix = first_ix; ix < db->nix; ix++) {
        if ((ksz = ix_prefault_keysize(db, ix)) == 0)
            continue;
        if (stag_ondisk_to_ix(db, ix, (char *)rec, (char *)k->key) == -1)
            continue;
        if (other && stag_ondisk_to_ix(db, ix, (char *)other, ko) != -1 && memcmp(k->key, ko, ksz) == 0)
            continue;
        if (osqlpf_batch_skip(k, b, ix, 1))
            continue;
        k->index = ix;
        k->len = ksz;
        if (b->n >= BDB_PFLEAF_MAX) {
            osqlpf_submit(k, NULL, NULL, 0);
            continue;
        }
        e = &b->key[b->n];
        e->ix = ix;
        e->len = ksz;
        memcpy(e->key, k->key, ksz);
        b->k[b->n].ixnum = ix;
        b->k[b->n].key = e->key;
        b->k[b->n].keylen = ksz;
        b->n++;
    }
}

/* Look up the batch of the worker's request k at once, and empty it. A key
 * the batch did not look up is queued as before (the caller reads the row
 * itself). A key looked up counts for osqlpf_skip_cached_ix as the lookup
 * of a key request does: whether it read a page (its leaf) */
static void osqlpf_batch_run(struct ireq *iq, osqlpf_rq_t *k, struct osqlpf_batch *b)
{
    struct bdb_pfleaf *e;
    int i, ixc = osqlpf_ix_counted();

    if (b->n == 0)
        return;
    bdb_prefetch_leaves(iq->usedb->handle, b->k, b->n);
    for (i = 0; i < b->n; i++) {
        e = &b->k[i];
        if (e->ixnum < 0)
            continue;
        switch (e->status) {
        case BDB_PFLEAF_SYNC:
        case BDB_PFLEAF_INTERIOR:
            k->type = OSQLPFRQ_KEY;
            k->genid = -1;
            k->index = e->ixnum;
            k->len = e->keylen;
            memcpy(k->key, e->key, e->keylen);
            osqlpf_submit(k, NULL, NULL, 0);
            break;
        case BDB_PFLEAF_FAILED:
        case BDB_PFLEAF_LOCKED:
            ATOMIC_ADD64(pf_lookups, 1);
            b->dropped = 1;
            break;
        default:
            ATOMIC_ADD64(pf_lookups, 1);
            if (ixc)
                osqlpf_ix_count(iq->usedb, e->ixnum, e->status == BDB_PFLEAF_READ);
            break;
        }
    }
    b->n = 0;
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
       that turns stale after a check only costs its work up to the next check: one lookup, or one
       step of a batched op (osqlpf_async_io) */
    if (osqlpf_stale(req, slot, &pf_drop_txn, &pf_drop_applied))
        goto done;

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

    struct osqlpf_batch *b = osqlpf_batch_get(db);

    if (req->type == OSQLPFRQ_BPROW) {
        struct osqlpf_key own;

        if (b) { /* look all its keys up here, at once */
            osqlpf_batch_keys(&k, b, 1, req->oldrec, NULL);
            osqlpf_batch_keys(&k, b, 1, req->newrec, req->oldrec);
            osqlpf_batch_run(&iq, &k, b);
            done_ok = 1;
            goto done;
        }

        /* queue all keys but one, so that their leaves are read in parallel,
           then look that one up here */
        own.len = 0;
        osqlpf_queue_keys(&k, 1, req->oldrec, req->newrec, &own);
        if (own.len > 0)
            osqlpf_key_lookup(&iq, own.ix, own.key, own.len);
        done_ok = 1;
        goto done;
    }

    /* a row op: read the old row (update, delete), then queue its keys */
    if (b) { /* first the leaves of the old row and of the new row's keys, at once */
        if (req->newrec && req->len < getdatsize(db))
            goto done;
        if (req->genid != -1)
            osqlpf_batch_row(b, req->genid);
        osqlpf_batch_keys(&k, b, 0, req->newrec, NULL);
        osqlpf_batch_run(&iq, &k, b);
        /* one request does the whole op here: stop if the block processor
           started meanwhile, as its queued key requests would be dropped */
        if (osqlpf_stale(req, slot, &pf_stop_op, &pf_stop_op))
            goto done;
    }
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
    if (req->newrec && req->len < getdatsize(db))
        goto done;
    if (b) { /* then those of the old row's keys that differ */
        if (osqlpf_stale(req, slot, &pf_stop_op, &pf_stop_op))
            goto done;
        osqlpf_batch_keys(&k, b, 0, oldrow, req->newrec);
        osqlpf_batch_run(&iq, &k, b);
    } else
        osqlpf_queue_keys(&k, 0, oldrow, req->newrec, NULL);
    /* the master fills sequence columns of a new row: its keys may differ */
    struct schema *ondisk = get_schema(db, -1);
    done_ok = !(b && b->dropped) && !(req->newrec && ondisk && ondisk->has_nextseq);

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
    free(req);
}

/* The slot of a new transaction, in the generation after its last; NULL if
 * all are in use. seq: the transaction's first op seen by the lookahead */
static int *osqlpf_slot_get(unsigned long long rqid, unsigned long long seq)
{
    osqlpf_step *s;
    unsigned g;
    int *ii;

    Pthread_mutex_lock(&osqlpf_mutex);
    ii = queue_next(gbl_osqlpf_stepq);
    Pthread_mutex_unlock(&osqlpf_mutex);
    if (ii == NULL) { /* all slots in use: no prefault for this transaction */
        ATOMIC_ADD64(pf_noslot, 1);
        return NULL;
    }
    ATOMIC_ADD64(pf_slots, 1);
    s = &gbl_osqlpf_step[*ii];
    XCHANGE32(s->applying, 0);
    g = ATOMIC_LOAD32(s->lookahead_gen) + 1; /* only the slot's owner changes it */
    XCHANGE32(s->lookahead_enq_seq, 0);
    XCHANGE64(s->lookahead, LA_WORD(g, 0));
    XCHANGE64(s->lookahead_done, LA_WORD(g, 0));
    /* ops before this one (seq 1) were missed: no slot was free, or prefault was off */
    XCHANGE64(s->lookahead_drop, LA_WORD(g, seq > 1 ? 1 : 0));
    XCHANGE32(s->lookahead_gen, g);
    XCHANGE64(s->rqid, rqid); /* last: the slot is owned once its rqid is set */
    return ii;
}

/* the block processor started applying the slot's transaction */
void osqlpf_slot_applying(int *slot)
{
    XCHANGE32(gbl_osqlpf_step[*slot].applying, 1);
}

/* the transaction is gone (osql_bplog_close): return its slot; the requests
   still queued for it see it is no longer theirs */
void osqlpf_slot_put(int *slot)
{
    XCHANGE64(gbl_osqlpf_step[*slot].rqid, 0);
    Pthread_mutex_lock(&osqlpf_mutex);
    queue_add(gbl_osqlpf_stepq, slot);
    Pthread_mutex_unlock(&osqlpf_mutex);
}

/* The lookahead, from the osql reader thread: queue the work of one row op of
 * the table the replica named. genid != -1: read the old row, then look up
 * its keys; a new row: look up its keys (unless equal to the old). */
int osql_page_prefault(char *rpl, int rplen, struct osqlpf_tbl *tbl, int **iq_step_ix, unsigned long long rqid,
                       unsigned long long seq)
{
    osql_rpl_t rpl_op;
    uint8_t *p_buf_end = (uint8_t *)rpl + rplen;
    /* payload follows the rqid or the (larger) uuid header, as in the block processor */
    uint8_t *p_dt = (uint8_t *)rpl + (rqid == OSQL_RQID_USE_UUID ? sizeof(osql_uuid_rpl_t) : sizeof(osql_rpl_t));
    osql_del_t del = {0};
    osql_ins_t ins = {0};
    osql_upd_t upd = {0};
    const uint8_t *p, *rec = NULL;
    unsigned long long genid = -1;
    int type, reclen = 0, i;
    unsigned g;

    osqlcomm_rpl_type_get(&rpl_op, (uint8_t *)rpl, p_buf_end);

    /* prefault is off, or its pool is stopped and refuses (and logs) every
       request: queue nothing, and the lookahead misses this op */
    if (!gbl_osqlpfault_threads || thdpool_get_status(gbl_osqlpfault_thdpool)) {
        if (*iq_step_ix)
            osqlpf_la_drop(**iq_step_ix, ATOMIC_LOAD32(gbl_osqlpf_step[**iq_step_ix].lookahead_gen), seq);
        return 0;
    }
    if (*iq_step_ix == NULL && (*iq_step_ix = osqlpf_slot_get(rqid, seq)) == NULL)
        return 0;
    i = **iq_step_ix;
    g = ATOMIC_LOAD32(gbl_osqlpf_step[i].lookahead_gen); /* the osql reader owns the slot */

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
        return 0;
    }
    case OSQL_DELREC:
    case OSQL_DELETE:
        p = osqlcomm_del_type_get(&del, p_dt, p_buf_end, rpl_op.type == OSQL_DELETE);
        type = OSQLPFRQ_OLDDATA_OLDKEYS;
        genid = del.genid;
        break;
    case OSQL_INSREC:
    case OSQL_INSERT:
        p = rec = osqlcomm_ins_type_get(&ins, p_dt, p_buf_end, rpl_op.type == OSQL_INSREC);
        type = OSQLPFRQ_NEWDATA_NEWKEYS;
        reclen = ins.nData;
        break;
    case OSQL_UPDREC:
    case OSQL_UPDATE:
        p = rec = osqlcomm_upd_type_get(&upd, p_dt, p_buf_end, rpl_op.type == OSQL_UPDATE);
        type = OSQLPFRQ_OLDDATA_OLDKEYS_NEWKEYS;
        genid = upd.genid;
        reclen = upd.nData;
        break;
    default:
        return 0;
    }
    if (p == NULL || tbl->name[0] == '\0' || (rec && (reclen <= 0 || reclen > p_buf_end - rec))) {
        osqlpf_la_drop(i, g, seq);
        return 0;
    }
    osqlpf_rq_t t = {.type = type, .genid = genid, .index = -1, .i = i, .seq = seq, .gen = g};
    osqlpf_set_table_name(&t, tbl);
    osqlpf_submit(&t, NULL, rec, reclen);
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
    struct dbtable *db = iq->usedb;
    int *slot = iq->osql_step_ix;
    osqlpf_step *s;
    unsigned seq = iq->osqlpf_seq, drop;
    int ix, all_cached = 0;

    iq->osqlpf_seq = 0; /* the lookahead covered the op's first row only (not an upsert's update) */

    /* db->nix <= 1: no index past index 0, nothing to look up */
    if (!gbl_osqlpf_bp_keys || !gbl_osqlpfault_threads || !gbl_osqlpfault_thdpool || !db || db->nix <= 1 || !slot ||
        thdpool_get_status(gbl_osqlpfault_thdpool))
        return;
    s = &gbl_osqlpf_step[*slot];
    /* every lookahead request of this row's op ended (done first: see
       osqlpf_la_end); only for an op's row: the lookahead never saw the
       others (an upsert's update, a cascade) */
    if (seq && seq <= LA_VAL(ATOMIC_LOAD64(s->lookahead_done)) &&
        ((drop = LA_VAL(ATOMIC_LOAD64(s->lookahead_drop))) == 0 || seq < drop)) {
        ATOMIC_ADD64(pf_bpk_lookahead, 1);
        return;
    }
    /* only with spare capacity: behind a backlog the lookups would come after the block processor's own reads.
       This also bounds what a transaction queues: a row only into an empty queue, and its lookups never wait
       for the transaction's page locks (the prefault locker does not wait), so they do not hold the workers */
    if (thdpool_get_queue_depth(gbl_osqlpfault_thdpool) > 0) {
        ATOMIC_ADD64(pf_bpk_busy, 1);
        return;
    }
    /* every index counts as cached (osqlpf_skip_cached_ix): skip the row
       without a copy or a worker, but for one in OSQLPF_IX_PROBE, a probe
       whose worker looks up every index, to tell when one turns cold */
    if (osqlpf_ix_counted()) {
        uint32_t *c = osqlpf_ix_counts(db);
        for (ix = 1; ix < db->nix; ix++)
            if (ix_prefault_keysize(db, ix) && ATOMIC_LOAD32(c[ix]) < OSQLPF_IX_CACHED)
                break;
        if ((all_cached = ix == db->nix) && ATOMIC_ADD32(db->osqlpf_bp_probe, 1) % OSQLPF_IX_PROBE != 0) {
            ATOMIC_ADD64(pf_bpk_warm, 1);
            return;
        }
    }
    ATOMIC_ADD64(pf_bpk_rows, 1);

    /* one request with a copy of the records, for the slot's transaction
       (request index < 0: issued by the block processor); advisory: give up
       on any failure */
    osqlpf_rq_t t = {.type = OSQLPFRQ_BPROW,
                     .genid = -1,
                     .index = -1,
                     .i = -2 - *slot,
                     .gen = ATOMIC_LOAD32(s->lookahead_gen),
                     .probe = all_cached};
    osqlpf_set_table(&t, db);
    if (osqlpf_submit(&t, oldrec, newrec, getdatsize(db)) == 0)
        ATOMIC_ADD64(pf_bpr_queued, 1);
}
