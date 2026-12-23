/*
   Copyright 2015, 2017, Bloomberg Finance L.P.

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

#include <unistd.h>
#include <ctrace.h>
#include <views.h>

#include "schemachange.h"
#include "sc_global.h"
#include "logmsg.h"
#include "sc_callbacks.h"
#include "bbinc/cheapstack.h"
#include "crc32c.h"
#include "comdb2_atomic.h"
#include <assert.h>

#include <plhash_glue.h>

pthread_mutex_t schema_change_in_progress_mutex = PTHREAD_MUTEX_INITIALIZER;
pthread_mutex_t fastinit_in_progress_mutex = PTHREAD_MUTEX_INITIALIZER;
pthread_mutex_t schema_change_sbuf2_lock = PTHREAD_MUTEX_INITIALIZER;
pthread_mutex_t csc2_subsystem_mtx = PTHREAD_MUTEX_INITIALIZER;
static int gbl_schema_change_in_progress = 0;
volatile int gbl_lua_version = 0;
int gbl_default_livesc = 1;
int gbl_default_plannedsc = 1;
int gbl_default_sc_scanmode = SCAN_PARALLEL;
static hash_t *sc_tables = NULL;

pthread_mutex_t ongoing_alter_mtx = PTHREAD_MUTEX_INITIALIZER;
hash_t *ongoing_alters = NULL;

int gbl_abort_during_downgrade_if_scs_dont_stop = 0;

/* test only: fail reopening a shard while resuming a retroactive time
 * partition, so that the resume fails with schema changes already started
 */
int gbl_debug_retro_resume_fail_shard = 0;

/* test only: fail reading the sc seed when cancelling an interrupted schema
 * change, see cancel_resume_schemachange() */
int gbl_debug_sc_seed_read_error = 0;

/* new schema changes fail while .scabort cancels the interrupted ones, see
 * scabort_cancel_thd() */
volatile int gbl_scabort_cancelling = 0;

/* test only: the scabort cancel thread waits this long before cancelling */
int gbl_debug_scabort_cancel_delay_ms = 0;

/* monitor queue latency on master during alter schema changes */
int gbl_altersc_latency = 1; /* enable alter sc latency check and delay */
int gbl_altersc_delay_usec = 0; /* wait this many useconds if threshold reached */
int gbl_altersc_latency_thr = 5; /* threshold, default latency +1msec/sec */
int gbl_altersc_sampling_sec = 5; /* every "sec" seconds we get the average of queue time */
int gbl_altersc_latency_inc = 1000; /* increment for latency, 1 msec */
static struct time_metric* latency;

pthread_mutex_t sc_resuming_mtx = PTHREAD_MUTEX_INITIALIZER;
struct schema_change_type *sc_resuming = NULL;

/* async ddl sc */
pthread_mutex_t sc_async_mtx = PTHREAD_MUTEX_INITIALIZER;
pthread_cond_t sc_async_cond = PTHREAD_COND_INITIALIZER;
volatile int sc_async_threads = 0;

/* Throttle settings, which you can change with message traps.  Note that if
 * you have gbl_sc_usleep=0, the important live writer threads never get to
 * run. */
int gbl_sc_usleep = 1000;
int gbl_sc_wrusleep = 0;

/* When the last write came in.  Live schema change thread needn't sleep
 * if the database is idle. */
int gbl_sc_last_writer_time = 0;

/* updates/deletes done behind the cursor since schema change started */
pthread_mutex_t gbl_sc_lock = PTHREAD_MUTEX_INITIALIZER;
int gbl_sc_report_freq = 15; /* seconds between reports */
int gbl_sc_abort = 0;
int gbl_timepart_sc_abort_gen = 0;
/* number of schema changes that have yet to resume */
volatile uint32_t gbl_sc_resume_start = 0;
/* see sc_del_unused_files() and sc_del_unused_files_check_progress() */
int sc_del_unused_files_start_ms = 0;
int gbl_sc_del_unused_files_threshold_ms = 30000;

int gbl_sc_commit_count = 0; /* number of schema change commits - these can
                                render a backup unusable */

int gbl_pushlogs_after_sc = 1;

int rep_sync_save;
int log_sync_save;
int log_sync_time_save;

static int stopsc = 0; /* stop schemachange, so it can resume */

inline int is_dta_being_rebuilt(struct scplan *plan)
{
    if (!plan) return 1;
    if (!gbl_use_plan) return 1;
    if (plan->dta_plan) return 1;

    return 0;
}

int gbl_verbose_set_sc_in_progress = 0;
static pthread_mutex_t gbl_sc_progress_lk = PTHREAD_MUTEX_INITIALIZER;

int get_stopsc(const char *func, int line)
{
    int ret;
    Pthread_mutex_lock(&gbl_sc_progress_lk);
    ret = stopsc;
    Pthread_mutex_unlock(&gbl_sc_progress_lk);
    if (gbl_verbose_set_sc_in_progress) {
        static int once = -1;
        if (once != ret) {
            logmsg(LOGMSG_USER, "%s line %d %s returning %d\n", func, line,
                   __func__, ret);
            once = ret;
        }
    }
    return ret;
}

void comdb2_cheapstack_sym(FILE *f, char *fmt, ...);
static int increment_schema_change_in_progress(const char *func, int line)
{
    int val = 0, didit = 0;
    Pthread_mutex_lock(&gbl_sc_progress_lk);
    if (stopsc) {
        logmsg(LOGMSG_ERROR, "%s line %d ignoring in-progress\n", func, line);
    } else {
        val = (++gbl_schema_change_in_progress);
        didit = 1;
    }
    Pthread_mutex_unlock(&gbl_sc_progress_lk);
    if (gbl_verbose_set_sc_in_progress) {
        if (didit) {
            comdb2_cheapstack_sym(stderr, "Incrementing sc");
            logmsg(LOGMSG_USER, "%s line %d %s incremented to %d\n", func, line,
                   __func__, val);
        } else {
            logmsg(LOGMSG_USER, "%s line %d %s stopsc ignored increment (%d)\n",
                   func, line, __func__, val);
        }
    }
    return (didit == 0);
}

static int decrement_schema_change_in_progress(const char *func, int line)
{
    int val;
    Pthread_mutex_lock(&gbl_sc_progress_lk);
    val = (--gbl_schema_change_in_progress);
    if (gbl_schema_change_in_progress < 0) {
        logmsg(LOGMSG_FATAL, "%s:%d gbl_sc_ip is %d\n", func, line,
               gbl_schema_change_in_progress);
        abort();
    }
    Pthread_mutex_unlock(&gbl_sc_progress_lk);
    if (gbl_verbose_set_sc_in_progress) {
        comdb2_cheapstack_sym(stderr, "Decremented sc");
        logmsg(LOGMSG_USER, "%s line %d %s decremented to %d\n", func, line,
               __func__, val);
    }
    return 0;
}

int get_schema_change_in_progress(const char *func, int line)
{
    int val, stopped = 0;
    Pthread_mutex_lock(&gbl_sc_progress_lk);
    stopped = stopsc;
    val = gbl_schema_change_in_progress;
    if (gbl_schema_change_in_progress < 0) {
        logmsg(LOGMSG_FATAL, "%s:%d negative sc_in_progress\n", func, line);
        abort();
    }
    Pthread_mutex_unlock(&gbl_sc_progress_lk);
    if (gbl_verbose_set_sc_in_progress) {
        static int once = -1;
        if (once != val) {
            logmsg(LOGMSG_USER, "%s line %d %s returning %d stopsc is %d\n", func,
                   line, __func__, val, stopped);
            once = val;
        }
    }
    return val;
}

const char *get_sc_to_name(const char *name)
{
    static char pref[256] = {0};
    static int preflen = 0;

    if (!pref[0]) {
        int bdberr;

        bdb_get_new_prefix(pref, sizeof(pref), &bdberr);
        preflen = strlen(pref);
    }

    if (get_schema_change_in_progress(__func__, __LINE__)) {
        if (strncasecmp(name, pref, preflen) == 0) return name + preflen;
    }
    return NULL;
}

void wait_for_sc_to_stop(const char *operation, const char *func, int line)
{
    Pthread_mutex_lock(&gbl_sc_progress_lk);
    if (stopsc) {
        logmsg(LOGMSG_INFO, "%s:%d stopsc already set for %s\n", func, line,
               operation);
    } else {
        logmsg(LOGMSG_INFO, "%s:%d set stopsc for %s\n", func, line, operation);
        stopsc = 1;
    }
    Pthread_mutex_unlock(&gbl_sc_progress_lk);
    logmsg(LOGMSG_INFO, "%s: set stopsc for %s\n", __func__, operation);
    int waited = 0;
    while (get_schema_change_in_progress(func, line)) {
        if (waited == 0) {
            logmsg(LOGMSG_INFO, "giving schemachange time to stop\n");
        }
        sleep(1);
        waited++;
        if (waited == 10 && !gbl_abort_during_downgrade_if_scs_dont_stop) {
            logmsg(LOGMSG_WARN,
                   "%s: waiting schema changes to stop for: %ds. "
                   "Going to continue without waiting for them\n",
                   operation, waited);
            break;
        }
        if (waited > 10)
            logmsg(LOGMSG_ERROR,
                   "%s: waiting schema changes to stop for: %ds\n", operation,
                   waited);
        if (waited > 60) {
            logmsg(LOGMSG_FATAL,
                   "schema changes take too long to stop, waited %ds\n",
                   waited);
            abort();
        }
    }
    logmsg(LOGMSG_INFO, "proceeding with %s (waited for: %ds)\n", operation,
           waited);
    extern int gbl_test_sc_resume_race;
    if (gbl_test_sc_resume_race) {
        logmsg(LOGMSG_INFO, "%s: sleeping 5s to test\n", __func__);
        sleep(5);
    }
}

void allow_sc_to_run(void)
{
    stopsc = 0;
    logmsg(LOGMSG_INFO, "%s: allow sc to run\n", __func__);
}

typedef struct {
    char *tablename;
    uint64_t seed;
    uint32_t host; /* crc32 of machine name */
    time_t time;
    uint32_t logical_lwm;
    int timepart;
    char mem[1];
} sc_table_t;

static int freesc(void *obj, void *arg)
{
    sc_table_t *sctbl = (sc_table_t *)obj;
    free(sctbl);
    return 0;
}

/* Atomically set or reset the schema change running status
 * 
 * NOTE: this only affects in memory list of schema changed tables,
 * while the llmeta is updated somewhere else
 *
 */
/* time partition schema changes are the only ones views_cron_restart may abort;
 * a merge is one only when its table is a shard, plain table merges are not */
static int sc_is_timepart(struct schema_change_type *s, const char *table)
{
    if (s->timepartition_name || s->views_locked)
        return 1;
    switch (s->partition.type) {
    case PARTITION_REMOVE:
    case PARTITION_RETENTION:
    case PARTITION_ADD_TIMED:
    case PARTITION_ADD_MANUAL:
    case PARTITION_ADD_TIMED_RETRO:
        return 1;
    case PARTITION_MERGE: {
        struct dbtable *db = s->db ? s->db : get_dbtable_by_name(table);
        return db && db->timepartition_name;
    }
    default:
        return 0;
    }
}

int sc_set_running(struct ireq *iq, struct schema_change_type *s, char *table,
                   int running, const char *host, time_t time,
                   const char *func, int line)
{
    sc_table_t *sctbl = NULL;
    printf("%s: table %s : %d from %s:%d\n", __func__, table, running, func, line);
    int rc = 0;

    assert(running >= 0);
    assert(table);

    /* before the mutex: the shard lookup takes thedb_lock */
    int timepart = running && s && sc_is_timepart(s, table);

    Pthread_mutex_lock(&schema_change_in_progress_mutex);
    if (sc_tables == NULL) {
        sc_tables = hash_init_strcaseptr(offsetof(sc_table_t, tablename));
    }
    assert(sc_tables);

    if (running && (sctbl = hash_find_readonly(sc_tables, &table)) != NULL) {
        if (!s || s->kind != SC_DEFAULTSP) {
            logmsg(LOGMSG_ERROR, "%s sc already running against table %s\n", __func__, table);
            rc = -1;
            goto done;
        }
    }
    if (running) {
        if (s && s->kind != SC_DEFAULTSP) {
            /* We are master and already found it. */
            assert(!sctbl);
        }
        /* These two (increment and add to hash) should stay in lockstep */
        if (increment_schema_change_in_progress(func, line)) {
            logmsg(LOGMSG_INFO, "%s:%d aborting sc because stopsc is set\n", __func__, __LINE__);
            rc = -1;
            goto done;
        }
        sctbl = calloc(1, offsetof(sc_table_t, mem) + strlen(table) + 1);
        assert(sctbl);
        strcpy(sctbl->mem, table);
        sctbl->tablename = sctbl->mem;
        sctbl->seed = s ? s->seed : 0;

        sctbl->host = host ? crc32c((uint8_t *)host, strlen(host)) : 0;
        sctbl->time = time;
        sctbl->timepart = timepart;
        if (s) {
            s->is_timepart = sctbl->timepart;
            s->timepart_abort_gen = ATOMIC_LOAD32(gbl_timepart_sc_abort_gen);
        }
        hash_add(sc_tables, sctbl);
        if (iq)
            iq->sc_running++;
        if (s) {
            assert(s->set_running == 0);
            s->set_running = 1;
        }
    } else { /* not running */
        if ((sctbl = hash_find_readonly(sc_tables, &table)) != NULL) {
            hash_del(sc_tables, sctbl);
            free(sctbl);
            decrement_schema_change_in_progress(func, line);
            if (iq) {
                iq->sc_running--;
                assert(iq->sc_running >= 0);
            }
            if (s) {
                assert(s->set_running == 1);
                s->set_running = 0;
            }
        } else {
            logmsg(LOGMSG_FATAL, "%s:%d unfound table %s\n", func, line, table);
            abort();
        }
    }
    rc = 0;

done:
    ctrace("%s(table=%s running=%d): gbl_schema_change_in_progress %d"
           " from %s:%d rc=%d\n", __func__, table, running,
           get_schema_change_in_progress(__func__, __LINE__),
           func, line, rc);

    /* I think there's a place that decrements this without waiting for
     * the async sc thread to complete (which is wrong) */
    logmsg(LOGMSG_INFO,
           "%s(table=%s running=%d): from %s:%d rc=%d\n",
           __func__, table, running, func, line, rc);

    Pthread_mutex_unlock(&schema_change_in_progress_mutex);

    if (!running && rc == 0 && gbl_test_sc_delay_after_unset_running) {
        logmsg(LOGMSG_INFO, "%s: sleeping %ds after clearing sc_running for %s\n", __func__,
               gbl_test_sc_delay_after_unset_running, table);
        sleep(gbl_test_sc_delay_after_unset_running);
    }

    return rc;
}

/* Abort the running time partition schema changes, leaving the others alone.
 * Returns how many were running. */
int sc_abort_timepart(void)
{
    unsigned int bkt;
    void *ent;
    sc_table_t *sctbl;
    int n = 0;

    Pthread_mutex_lock(&schema_change_in_progress_mutex);
    for (sctbl = sc_tables ? hash_first(sc_tables, &ent, &bkt) : NULL; sctbl; sctbl = hash_next(sc_tables, &ent, &bkt))
        n += sctbl->timepart;
    if (n)
        ATOMIC_ADD32(gbl_timepart_sc_abort_gen, 1);
    Pthread_mutex_unlock(&schema_change_in_progress_mutex);

    return n;
}

void sc_assert_clear(const char *func, int line)
{
    Pthread_mutex_lock(&schema_change_in_progress_mutex);
    if (gbl_schema_change_in_progress != 0) {
        logmsg(LOGMSG_FATAL, "%s:%d downgrading with outstanding sc\n", func,
               line);
        abort();
    }
    Pthread_mutex_unlock(&schema_change_in_progress_mutex);
}

void sc_status(struct dbenv *dbenv)
{
    unsigned int bkt;
    void *ent;
    sc_table_t *sctbl = NULL;
    Pthread_mutex_lock(&schema_change_in_progress_mutex);
    if (sc_tables)
        sctbl = hash_first(sc_tables, &ent, &bkt);
    while (gbl_schema_change_in_progress && sctbl) {
        const char *mach = get_hostname_with_crc32(thedb->bdb_env, sctbl->host);
        time_t timet = sctbl->time;
        struct tm tm;
        localtime_r(&timet, &tm);

        logmsg(LOGMSG_USER, "-------------------------\n");
        logmsg(LOGMSG_USER,
               "Schema change in progress for table %s "
               "with seed %0#16" PRIx64 "\n",
               sctbl->tablename, flibc_htonll(sctbl->seed));
        logmsg(LOGMSG_USER,
               "(Started on node %s at %04d-%02d-%02d %02d:%02d:%02d)\n",
               mach ? mach : "(unknown)", tm.tm_year + 1900, tm.tm_mon + 1,
               tm.tm_mday, tm.tm_hour, tm.tm_min, tm.tm_sec);
        struct dbtable *db = get_dbtable_by_name(sctbl->tablename);

        if (db && db->doing_conversion)
            logmsg(LOGMSG_USER,
                   "Conversion phase running %" PRId64 " converted\n",
                   db->sc_nrecs);
        else if (db && db->doing_upgrade)
            logmsg(LOGMSG_USER, "Upgrade phase running %" PRId64 " upgraded\n",
                   db->sc_nrecs);

        logmsg(LOGMSG_USER, "-------------------------\n");
        sctbl = hash_next(sc_tables, &ent, &bkt);
    }
    if (!gbl_schema_change_in_progress) {
        logmsg(LOGMSG_USER, "schema change running   NO\n");
    }
    Pthread_mutex_unlock(&schema_change_in_progress_mutex);
}

void reset_sc_stat()
{
    gbl_sc_abort = 0;
}
/* Turn off live schema change.  This HAS to be done while holding the exclusive
 * lock, and it has to be done BEFORE we try to recover from a failed schema
 * change (removing temp tables etc). */
void live_sc_off(struct dbtable *db)
{
#ifdef DEBUG
    logmsg(LOGMSG_INFO, "live_sc_off()\n");
#endif
    Pthread_rwlock_wrlock(db->sc_live_lk);
    db->sc_to = NULL;
    db->sc_from = NULL;
    db->sharding_func = NULL;
    /* retroactive partitioning attached this in _process_partitioning_retro;
     * we hold the write lock, so no router can be looking at it
     */
    timepart_retro_free(&db->sharding_arg);
    db->sc_abort = 0;
    db->sc_downgrading = 0;
    db->sc_adds = 0;
    db->sc_updates = 0;
    db->sc_deletes = 0;
    db->sc_nrecs = 0;
    db->sc_prev_nrecs = 0;
    db->doing_conversion = 0;
    Pthread_rwlock_unlock(db->sc_live_lk);
}

void sc_set_downgrading(struct schema_change_type *s)
{
    struct ireq iq = {0};
    tran_type *tran = NULL;
    init_fake_ireq(thedb, &iq);
    iq.usedb = s->db;
    trans_start(&iq, NULL, &tran);
    if (tran == NULL) {
        logmsg(LOGMSG_FATAL, "%s: failed to start tran\n", __func__);
        abort();
    }

    /* make sure no one writes to the table */
    bdb_lock_table_write(s->db->handle, tran);

    Pthread_rwlock_wrlock(s->db->sc_live_lk);
    /* live_sc_post* code will look at this and return errors properly */
    s->db->sc_downgrading = 1;
    s->db->sc_to = NULL;
    s->db->sc_from = NULL;
    s->db->sc_abort = 0;
    s->db->doing_conversion = 0;
    Pthread_rwlock_unlock(s->db->sc_live_lk);

    if (s->db->sc_live_logical) {
        int rc =
            bdb_clear_logical_live_sc(s->db->handle, 0 /* already locked */);
        if (rc) {
            logmsg(LOGMSG_ERROR, "%s: failed to clear logical live sc\n",
                   __func__);
        }
    }

    trans_abort(&iq, tran);
}

int is_table_in_schema_change(const char *tbname, tran_type *tran)
{
    int bdberr;
    void *packed_sc_data = NULL;
    size_t packed_sc_data_len;
    int rc = 0;
    rc = bdb_get_in_schema_change(tran, tbname, &packed_sc_data,
                                  &packed_sc_data_len, &bdberr);
    if (rc || bdberr != BDBERR_NOERROR) {
        logmsg(LOGMSG_ERROR, "%s: failed to read llmeta\n", __func__);
        return -1;
    }
    if (packed_sc_data) {
        struct schema_change_type *s = new_schemachange_type();
        if (s == NULL) {
            logmsg(LOGMSG_ERROR, "%s: out of memory\n", __func__);
            return -1;
        }
        rc = unpack_schema_change_type(s, packed_sc_data, packed_sc_data_len);
        if (rc) {
            logmsg(LOGMSG_ERROR, "%s: failed to unpack schema change\n",
                   __func__);
            return -1;
        }
        rc = (strcasecmp(tbname, s->tablename) == 0);
        free(packed_sc_data);
        free_schema_change_type(s);
        return rc;
    }
    return 0;
}

void sc_set_logical_redo_lwm(char *table, unsigned int file)
{
    sc_table_t *sctbl = NULL;
    Pthread_mutex_lock(&schema_change_in_progress_mutex);
    assert(sc_tables);
    sctbl = hash_find_readonly(sc_tables, &table);
    assert(sctbl);
    sctbl->logical_lwm = file;
    Pthread_mutex_unlock(&schema_change_in_progress_mutex);
}

unsigned int sc_get_logical_redo_lwm()
{
    unsigned int bkt;
    void *ent;
    sc_table_t *sctbl = NULL;
    unsigned int lwm = 0;
    if (!gbl_logical_live_sc)
        return 0;
    Pthread_mutex_lock(&schema_change_in_progress_mutex);
    if (sc_tables)
        sctbl = hash_first(sc_tables, &ent, &bkt);
    while (gbl_schema_change_in_progress && sctbl) {
        if (lwm == 0 || sctbl->logical_lwm < lwm)
            lwm = sctbl->logical_lwm;
        sctbl = hash_next(sc_tables, &ent, &bkt);
    }
    Pthread_mutex_unlock(&schema_change_in_progress_mutex);
    return lwm - 1;
}

unsigned int sc_get_logical_redo_lwm_table(char *table)
{
    sc_table_t *sctbl = NULL;
    unsigned int lwm = 0;
    if (!gbl_logical_live_sc)
        return 0;
    Pthread_mutex_lock(&schema_change_in_progress_mutex);
    assert(sc_tables);
    sctbl = hash_find_readonly(sc_tables, &table);
    if (sctbl)
        lwm = sctbl->logical_lwm;
    Pthread_mutex_unlock(&schema_change_in_progress_mutex);
    return lwm;
}

uint64_t sc_get_seed_table(char *table)
{
    sc_table_t *sctbl = NULL;
    uint64_t seed = 0;
    Pthread_mutex_lock(&schema_change_in_progress_mutex);
    if (sc_tables) {
        sctbl = hash_find_readonly(sc_tables, &table);
        if (sctbl)
            seed = sctbl->seed;
    }
    Pthread_mutex_unlock(&schema_change_in_progress_mutex);
    return seed;
}

void add_ongoing_alter(struct schema_change_type *sc)
{
    assert(IS_ALTERTABLE(sc));
    Pthread_mutex_lock(&ongoing_alter_mtx);
    if (ongoing_alters == NULL) {
        ongoing_alters =
            hash_init_strcase(offsetof(struct schema_change_type, tablename));
        latency = time_metric_new("alter_latency");
    }
    hash_add(ongoing_alters, sc);
    Pthread_mutex_unlock(&ongoing_alter_mtx);
}

void remove_ongoing_alter(struct schema_change_type *sc)
{
    assert(IS_ALTERTABLE(sc));
    Pthread_mutex_lock(&ongoing_alter_mtx);
    if (ongoing_alters != NULL) {
        hash_del(ongoing_alters, sc);
    }
    Pthread_mutex_unlock(&ongoing_alter_mtx);
}

struct schema_change_type *find_ongoing_alter(char *table)
{
    struct schema_change_type *s = NULL;
    Pthread_mutex_lock(&ongoing_alter_mtx);
    if (ongoing_alters != NULL) {
        s = hash_find_readonly(ongoing_alters, table);
    }
    Pthread_mutex_unlock(&ongoing_alter_mtx);
    return s;
}

struct schema_change_type *preempt_ongoing_alter(char *table, int action)
{
    struct schema_change_type *s = NULL;
    Pthread_mutex_lock(&ongoing_alter_mtx);
    if (ongoing_alters != NULL) {
        s = hash_find_readonly(ongoing_alters, table);
        if (s) {
            int ok = 0;
            switch (action) {
            default:
                break;
            case SC_ACTION_PAUSE:
                if (s->preempted != SC_ACTION_PAUSE)
                    ok = 1;
                if (s->kind == SC_ALTERTABLE_PENDING)
                    s->kind = SC_ALTERTABLE;
                break;
            case SC_ACTION_RESUME:
                if (s->preempted == SC_ACTION_PAUSE)
                    ok = 1;
                break;
            case SC_ACTION_COMMIT:
                if (s->preempted == SC_ACTION_PAUSE ||
                    s->preempted == SC_ACTION_RESUME)
                    ok = 1;
                else if (s->kind == SC_ALTERTABLE_PENDING) {
                    s->kind = SC_ALTERTABLE;
                    ok = 1;
                }
                break;
            case SC_ACTION_ABORT:
                ok = 1;
                if (s->kind == SC_ALTERTABLE_PENDING)
                    s->kind = SC_ALTERTABLE;
                break;
            }
            if (ok) {
                s->preempted = action;
                hash_del(ongoing_alters, s);
            } else {
                s = NULL;
            }
        }
    }
    Pthread_mutex_unlock(&ongoing_alter_mtx);
    return s;
}

void clear_ongoing_alter()
{
    Pthread_mutex_lock(&ongoing_alter_mtx);
    if (ongoing_alters != NULL) {
        hash_clear(ongoing_alters);
    }
    Pthread_mutex_unlock(&ongoing_alter_mtx);
}

void sc_alter_latency(int counter)
{
    int doit = 0;
    void *ent;
    unsigned int bkt;

    if (!gbl_altersc_latency)
        return;

    Pthread_mutex_lock(&ongoing_alter_mtx);
    if (ongoing_alters && hash_first(ongoing_alters, &ent, &bkt))
        doit = 1;
    Pthread_mutex_unlock(&ongoing_alter_mtx);

    if (doit) {
        if (counter % gbl_altersc_sampling_sec == 0) {
            /* add the average of master queue time */
            time_metric_add(latency, time_metric_average(thedb->handle_buf_queue_time));
            if (time_metric_delta_average(latency) > gbl_altersc_latency_thr) {
                /* if queue latency increases too much, add a delay */
                gbl_altersc_delay_usec += gbl_altersc_latency_inc;
                logmsg(LOGMSG_WARN, "%s: slowing down record conversion by %dus\n", __func__, gbl_altersc_delay_usec);
            } else if (gbl_altersc_delay_usec != 0) {
                /* if queue time is acceptable, do not throttle */
                gbl_altersc_delay_usec = 0;
                logmsg(LOGMSG_WARN, "%s: no longer slowing down record conversion\n", __func__);
            }
        }
    } else {
        /* no alters, if there are old latency points, clear them */
        if (latency && time_metric_depth(latency) > 0) {
            time_metric_clear(latency);
            gbl_altersc_delay_usec = 0;
        }
    }
}

int list_running_schema_changes(struct running_sc_info **info, int *num_running_sc)
{
    unsigned int bucket;
    void *entry;
    sc_table_t *sc_table = NULL;
    *num_running_sc = 0;

    Pthread_mutex_lock(&schema_change_in_progress_mutex);

    if (!sc_tables) {
        Pthread_mutex_unlock(&schema_change_in_progress_mutex);
        return 1;
    }

    /* preallocate outparam */
    int unused;
    int num_entries = 0;
    hash_info(sc_tables, &unused, &unused, &unused, &unused, &num_entries, &unused, &unused);
    *info = malloc(sizeof(struct running_sc_info) * num_entries);

    for (sc_table = hash_first(sc_tables, &entry, &bucket); sc_table;
         sc_table = hash_next(sc_tables, &entry, &bucket)) {

        /* get_dbtable_by_name looks at thedb->db_hash, so caller must
         * hold the schema lock */
        struct dbtable *db = get_dbtable_by_name(sc_table->tablename);

        if (!db)
            continue;

        Pthread_rwlock_rdlock(db->sc_live_lk);

        if (db->doing_conversion || db->doing_upgrade) {
            struct running_sc_info *sc_info = &((*info)[*num_running_sc]);
            sc_info->table_name = strdup(sc_table->tablename);
            sc_info->nrecs = db->sc_nrecs;
            sc_info->adds = db->sc_adds;
            sc_info->updates = db->sc_updates;
            sc_info->deletes = db->sc_deletes;
            ++(*num_running_sc);
        }

        Pthread_rwlock_unlock(db->sc_live_lk);
    }

    Pthread_mutex_unlock(&schema_change_in_progress_mutex);
    return 0;
}

/* Time partitions that have schema changes running, or a rollout in progress.
 *
 * A schema change transaction registers each time partition it touches,
 * through its sc_tran_ctx, before it starts working on any shard; it is
 * unregistered when the ctx is freed, i.e. once every schema change of the
 * transaction has finalized or backed out.
 *
 * Like a table, a partition is schema changed by one transaction at a time:
 * a schema change of another transaction is refused while it is registered.
 *
 * A rollout owns the partition while it runs: it refuses new registrations,
 * aborts the registered transactions and waits for them to go away before it
 * touches any shard.  The rollout wins because clients depend on the rollout
 * timing for their data distribution, and a schema change can be retried.
 */
typedef struct tpt_busy {
    struct tpt_busy *next;
    int rollout; /* a rollout owns the partition */
    pthread_t rollout_thd;
    struct sc_tran_ctx *ctx; /* the transaction with schema changes on it */
    char name[1];
} tpt_busy_t;

static pthread_mutex_t tpt_busy_lk = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t tpt_busy_cd = PTHREAD_COND_INITIALIZER;
static tpt_busy_t *tpt_busy_list;

static tpt_busy_t *_tpt_find(const char *name)
{
    tpt_busy_t *e;
    for (e = tpt_busy_list; e; e = e->next) {
        if (strcasecmp(e->name, name) == 0)
            return e;
    }
    return NULL;
}

static tpt_busy_t *_tpt_get(const char *name)
{
    tpt_busy_t *e = _tpt_find(name);
    if (e)
        return e;
    e = calloc(1, offsetof(tpt_busy_t, name) + strlen(name) + 1);
    if (!e)
        return NULL;
    strcpy(e->name, name);
    e->next = tpt_busy_list;
    tpt_busy_list = e;
    return e;
}

static void _tpt_free_if_idle(tpt_busy_t *e)
{
    tpt_busy_t **pe;

    if (e->rollout || e->ctx)
        return;
    for (pe = &tpt_busy_list; *pe; pe = &(*pe)->next) {
        if (*pe == e) {
            *pe = e->next;
            break;
        }
    }
    free(e);
}

/* returns 0 if registered, -1 on malloc failure, 1 if the partition is in a
 * rollout, 2 if another transaction is schema changing it */
int sc_timepart_register(struct sc_tran_ctx *ctx, const char *tpt)
{
    tpt_busy_t *e;
    int rc = 0;

    Pthread_mutex_lock(&tpt_busy_lk);
    e = _tpt_get(tpt);
    if (!e) {
        rc = -1;
        goto done;
    }
    if (e->rollout) {
        logmsg(LOGMSG_WARN, "%s: time partition %s is in a rollout, refusing schema change\n", __func__, tpt);
        rc = 1;
        goto done;
    }
    if (e->ctx && e->ctx != ctx) {
        logmsg(LOGMSG_WARN, "%s: time partition %s is in a schema change, refusing schema change\n", __func__, tpt);
        rc = 2;
        goto done;
    }
    e->ctx = ctx; /* or another schema change of the same transaction */
done:
    Pthread_mutex_unlock(&tpt_busy_lk);
    return rc;
}

/* the ctx is going away: all its schema changes are done */
void sc_timepart_unregister_ctx(struct sc_tran_ctx *ctx)
{
    tpt_busy_t *e, *next;
    int found = 0;

    Pthread_mutex_lock(&tpt_busy_lk);
    for (e = tpt_busy_list; e; e = next) {
        next = e->next;
        if (e->ctx == ctx) {
            e->ctx = NULL;
            found = 1;
            _tpt_free_if_idle(e);
        }
    }
    if (found)
        Pthread_cond_broadcast(&tpt_busy_cd);
    Pthread_mutex_unlock(&tpt_busy_lk);
}

static void _tpt_abort_ctx(struct sc_tran_ctx *ctx, const char *tpt)
{
    /* the client gets this error, unless a schema change failed already */
    Pthread_mutex_lock(&ctx->lk);
    if (!errstat_get_rc(&ctx->errstat)) {
        errstat_set_rc(&ctx->errstat, ERR_SC);
        errstat_set_strf(&ctx->errstat, "Schema change aborted by time partition %s rollout", tpt);
    }
    Pthread_mutex_unlock(&ctx->lk);
    ATOMIC_STORE32_REL(ctx->aborted, 1);
}

/* Take ownership of the partition for a rollout: abort the schema changes
 * touching it, and wait until they have backed out; gives up, returning -1,
 * if the db starts exiting meanwhile, then the rollout must not run.
 * Must be called without holding the schema lock, the bdb lock or views_lk,
 * which the aborted schema changes need to back out.
 */
static int _tpt_db_exiting(void)
{
    return gbl_exit || db_is_exiting();
}

static void _tpt_wait_1s(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    ts.tv_sec += 1;
    pthread_cond_timedwait(&tpt_busy_cd, &tpt_busy_lk, &ts);
}

int sc_timepart_rollout_begin(const char *tpt)
{
    pthread_t self = pthread_self();
    tpt_busy_t *e;
    int start = comdb2_time_epoch();
    int last_log = 0;

    Pthread_mutex_lock(&tpt_busy_lk);
    while ((e = _tpt_get(tpt)) == NULL) {
        /* cannot run the rollout unprotected */
        Pthread_mutex_unlock(&tpt_busy_lk);
        if (_tpt_db_exiting())
            return -1;
        logmsg(LOGMSG_ERROR, "%s: malloc failed for %s, retrying\n", __func__, tpt);
        sleep(1);
        Pthread_mutex_lock(&tpt_busy_lk);
    }
    while (e->rollout && !pthread_equal(e->rollout_thd, self)) {
        if (_tpt_db_exiting()) {
            Pthread_mutex_unlock(&tpt_busy_lk);
            return -1;
        }
        _tpt_wait_1s();
    }
    e->rollout = 1;
    e->rollout_thd = self;

    while (e->ctx) {
        /* nothing can wait out an exit: a schema change that does not back
         * out (or a leaked registration) must not hang it */
        if (_tpt_db_exiting()) {
            logmsg(LOGMSG_WARN, "Time partition %s rollout: db exiting, not rolling out\n", tpt);
            e->rollout = 0;
            Pthread_cond_broadcast(&tpt_busy_cd);
            Pthread_mutex_unlock(&tpt_busy_lk);
            return -1;
        }
        int now = comdb2_time_epoch();
        if (now - last_log >= 10) {
            logmsg(LOGMSG_WARN, "Time partition %s rollout: aborting its schema change, waiting %ds\n", tpt,
                   now - start);
            last_log = now;
        }
        _tpt_abort_ctx(e->ctx, tpt);
        _tpt_wait_1s();
    }
    if (last_log)
        logmsg(LOGMSG_WARN, "Time partition %s rollout: schema changes aborted after %ds\n", tpt,
               comdb2_time_epoch() - start);
    Pthread_mutex_unlock(&tpt_busy_lk);
    return 0;
}

void sc_timepart_rollout_end(const char *tpt)
{
    tpt_busy_t *e;

    Pthread_mutex_lock(&tpt_busy_lk);
    e = _tpt_find(tpt);
    if (e && e->rollout && pthread_equal(e->rollout_thd, pthread_self())) {
        e->rollout = 0;
        _tpt_free_if_idle(e);
        Pthread_cond_broadcast(&tpt_busy_cd);
    }
    Pthread_mutex_unlock(&tpt_busy_lk);
}
