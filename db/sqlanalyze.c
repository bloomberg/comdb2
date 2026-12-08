/*
   Copyright 2015 Bloomberg Finance L.P.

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

#include <comdb2.h>
#include <strings.h>
#include <assert.h>
#include <limits.h>
#include <sys/types.h>
#include <netinet/in.h>
#include <inttypes.h>
#include <pthread.h>
#include <unistd.h>
#include <epochlib.h>
#include "analyze.h"
#include "sql.h"
#include <sqliteInt.h>
#include "block_internal.h"
#include <autoanalyze.h>
#include <bdb_schemachange.h>
#include <sqlstat1.h>
#include <sqloffload.h>
#include <comdb2_atomic.h>
#include <ctrace.h>
#include <logmsg.h>
#include "str0.h"
#include "sc_util.h"
#include "debug_switches.h"

#include "views.h"
#include "sqlanalyze.h"

extern int gbl_is_physical_replicant;

void reset_aa_counter(char *tblname);

/* global is-running flag */
uint32_t analyze_running_flag = 0;
static int analyze_abort_requested = 0;

/* global enable / disable switch */
static int sampled_tables_enabled = 1;

/* sampling threshold defaults to 100 Mb */
long long sampling_threshold = 104857600;

/* hard-maximum number of analyze-table threads */
static int analyze_hard_max_table_threads = 15;

/* maximum number of analyze-table threads */
int analyze_max_table_threads = 5;

/* current number of analyze-sampling threads */
static int analyze_cur_table_threads = 0;

/* maximum number of analyze-sampling threads */
static int analyze_hard_max_comp_threads = 40;

/* maximum number of analyze-sampling threads */
int analyze_max_comp_threads = 10;

/* current number of analyze-sampling threads */
static int analyze_cur_comp_threads = 0;

/* table-thread mutex */
static pthread_mutex_t table_thd_mutex = PTHREAD_MUTEX_INITIALIZER;

/* table-thread cond */
static pthread_cond_t table_thd_cond = PTHREAD_COND_INITIALIZER;

/* comp-thread mutex */
static pthread_mutex_t comp_thd_mutex = PTHREAD_MUTEX_INITIALIZER;

/* comp-thread cond */
static pthread_cond_t comp_thd_cond = PTHREAD_COND_INITIALIZER;

/* comp-state enum */
enum {
    SAMPLING_NOTINITED = 0,
    SAMPLING_STARTUP = 1,
    SAMPLING_RUNNING = 2,
    SAMPLING_COMPLETE = 3,
    SAMPLING_ERROR = 4
};

/* table-state enum */
enum {
    TABLE_NOTINITED = 0,
    TABLE_STARTUP = 1,
    TABLE_RUNNING = 2,
    TABLE_COMPLETE = 3,
    TABLE_FAILED = 4,
    TABLE_SKIPPED = 5
};

/* index-descriptor */
typedef struct index_descriptor {
    pthread_t thread_id;
    int comp_state;
    sampled_idx_t *s_ix;
    struct dbtable *tbl;
    int ix;
    struct dbtable *src_tbl; /* where to read the index from; usually tbl */
    int src_ix;              /* index number in src_tbl */
    int sampling_pct;
    int sc_analyze; /* schema change analyzing the table it just built */
} index_descriptor_t;

/* table-descriptor */
struct table_descriptor {
    pthread_t thread_id;
    int table_state;
    char table[MAXTABLELEN];
    COMDB2BUF *sb;
    int scale;
    int override_llmeta;
    int sc_analyze;          /* schema change analyzing the table it just built */
    struct dbtable *src_tbl; /* see sample_indexes(); NULL reads every index */
    const int *src_ix;       /* from the table being analyzed.  If set, src_tbl
                              * also sizes the table for the sampling threshold */
    index_descriptor_t index[MAXINDEX];
    struct user current_user;
    void *appdata;
    void *get_authdata;
    void *free_authdata;
    const char *trigger;
};

/* loadStat4 (analyze.c) will ignore all stat entries
 * which have "tbl like 'cdb2.%' */
int backout_stats_frm_tbl(struct sqlclntstate *clnt, const char *table,
                          int stattbl)
{
    char *sql = NULL;
    sql = sqlite3_mprintf(
        "delete from sqlite_stat%d where tbl='%q' and exists (select tbl from "
        "sqlite_stat%d where tbl='cdb2.%q.sav')",
        stattbl, table, stattbl, table);
    assert(sql != NULL);
    int rc = run_internal_sql_clnt(clnt, sql);
    sqlite3_free(sql);
    sql = NULL;
    if (rc)
        return rc;
    sql = sqlite3_mprintf(
             "update sqlite_stat%d set tbl='%q' where tbl='cdb2.%q.sav'",
             stattbl, table, table);
    assert(sql != NULL);
    rc = run_internal_sql_clnt(clnt, sql);
    sqlite3_free(sql);
    sql = NULL;
    return rc;
}

/* Create an sql machine & run an analyze command. */
static int run_sql_part_trans(sqlite3 *sqldb, struct sqlclntstate *client,
                              char *sql, int *changes)
{
    int rc;
    char *msg;

    /* set sql and analyze flavor */
    client->sql = sql;

    /* set thread info */
    struct sql_thread *thd = pthread_getspecific(query_info_key);
    sql_get_query_id(thd);

    /* run sql */
    rc = sqlite3_exec(sqldb, sql, NULL, NULL, &msg);
    if (rc) {
        logmsg(LOGMSG_ERROR, "Analyze failure rc %d: %s\n", rc,
               msg ? msg : "<unknown error>");
        return rc;
    }
    if (changes != NULL)
        *changes = sqlite3_changes(sqldb);

    return rc;
}

static int check_stat1_and_flag(COMDB2BUF *sb)
{
    /* verify sqlite_stat1 */
    if (NULL == get_dbtable_by_name("sqlite_stat1")) {
        cdb2buf_printf(sb, "?%s: analyze requires sqlite_stat1 to run\n",
                    __func__);
        cdb2buf_printf(sb, "FAILED\n");
        logmsg(LOGMSG_ERROR, "%s: analyze requires sqlite_stat1 to run\n", __func__);
        return -1;
    }

    /* check if its already running */
    if (analyze_running_flag) {
        cdb2buf_printf(sb, "?%s: analyze is already running\n", __func__);
        cdb2buf_printf(sb, "FAILED\n");
        logmsg(LOGMSG_ERROR, "%s: analyze is already running\n", __func__);
        return -1;
    }

    return 0;
}

void cleanup_stats(COMDB2BUF *sb, struct sqlclntstate *caller)
{
    if (!get_dbtable_by_name("sqlite_stat1")) return;
    char *final = "rollback";
    char *stat1_clean =
        "delete from sqlite_stat1 where tbl not in"
        "("
            "select name from sqlite_master where type='table' group by name "
            "union "
            "select 'cdb2.'||name||'.sav' from sqlite_master where type='table' group by name"
        ")";
    char *stat4_clean =
        "delete from sqlite_stat4 where tbl not in"
        "("
            "select name from sqlite_master where type='table' group by name "
            "union "
            "select 'cdb2.'||name||'.sav' from sqlite_master where type='table' group by name"
        ")";
    struct sqlclntstate clnt;
    start_internal_sql_clnt_named(&clnt, 0, "internal_analyze_cleanup");
    clnt.dbtran.mode = TRANLEVEL_RECOM;
    /* same as the per-table analyze writes */
    clnt.admin = 1;
    if (caller) { /* check as the ANALYZE caller, like the per-table writes */
        clnt.current_user = caller->current_user;
        clnt.appdata = caller->appdata;
        clnt.plugin.get_authdata = caller->plugin.get_authdata;
        clnt.plugin.free_authdata = caller->plugin.free_authdata;
    }
    if (run_internal_sql_clnt(&clnt, "begin") != 0) goto end;
    if (run_internal_sql_clnt(&clnt, "delete from sqlite_stat1 where idx is null") != 0) goto end;
    if (run_internal_sql_clnt(&clnt, stat1_clean) != 0) goto end;
    if (get_dbtable_by_name("sqlite_stat4")) {
        if (run_internal_sql_clnt(&clnt, stat4_clean) != 0) goto end;
    }
    final = "commit";
end:
    run_internal_sql_clnt(&clnt, final);
    end_internal_sql_clnt(&clnt);
}

/* returns the index or NULL */
/* NOTE: the clnt stores samples using tablename, not sqlaliasname */
static sampled_idx_t *find_sampled_index(struct sqlclntstate *client,
                                         char *table, int ix)
{
    int i;

    /* punt if this wasn't sampled */
    if (NULL == client->sampled_idx_tbl || client->n_cmp_idx <= 0) {
        return NULL;
    }

    /* search for table / index */
    for (i = 0; i < client->n_cmp_idx; i++) {
        sampled_idx_t *s_ix = &(client->sampled_idx_tbl[i]);
        if (!strcmp(table, s_ix->name) && ix == s_ix->ixnum) {
            return &client->sampled_idx_tbl[i];
        }
    }
    return NULL;
}

/* sample (previously misnamed compress) this index */
static int sample_index_int(index_descriptor_t *ix_des)
{
    sampled_idx_t *s_ix = ix_des->s_ix;
    struct dbtable *tbl = ix_des->tbl;
    int sampling_pct = ix_des->sampling_pct;
    int ix = ix_des->ix;
    int rc;
    int bdberr;
    unsigned long long n_recs;
    unsigned long long n_sampled_recs;
    sampler_t *sampler = NULL;

    /* cache the tablename for sqlglue; access is based on tablename, not sqlaliasname */
    strncpy0(s_ix->name, tbl->tablename, sizeof(s_ix->name));

    /* ask bdb to put a summary of this into a temp-table */
    rc = bdb_summarize_table(ix_des->src_tbl->handle, ix_des->src_ix, sampling_pct, &sampler, &n_sampled_recs, &n_recs,
                             ix_des->sc_analyze, &bdberr);

    /* failed */
    if (rc) {
        logmsg(LOGMSG_ERROR, "%s: failed to sample table '%s' idx %d\n",
               __func__, tbl->tablename, ix);
        return -1;
    }

    /* fill in structure */
    s_ix->ixnum = ix;
    s_ix->sampler = sampler;
    s_ix->sampling_pct = sampling_pct;
    s_ix->n_recs = n_recs;
    s_ix->n_sampled_recs = n_sampled_recs;

    return 0;
}

/* spawn a thread to sample an index */
static void *sampling_thread(void *arg)
{
    comdb2_name_thread(__func__);
    int rc;
    index_descriptor_t *ix_des = (index_descriptor_t *)arg;

    /* register thread */
    thrman_register(THRTYPE_ANALYZE);
    backend_thread_event(thedb, COMDB2_THR_EVENT_START);

    /* update state */
    ix_des->comp_state = SAMPLING_RUNNING;

    /* sample the index */
    rc = sample_index_int(ix_des);

    /* mark the return */
    if (0 == rc) {
        ix_des->comp_state = SAMPLING_COMPLETE;
    } else {
        ix_des->comp_state = SAMPLING_ERROR;
    }

    /* release the thread */
    Pthread_mutex_lock(&comp_thd_mutex);
    analyze_cur_comp_threads--;
    Pthread_cond_broadcast(&comp_thd_cond);
    Pthread_mutex_unlock(&comp_thd_mutex);

    /* cleanup */
    backend_thread_event(thedb, COMDB2_THR_EVENT_DONE);

    return NULL;
}

/* dispatch a thread to sample this index */
static void dispatch_sample_index_thread(index_descriptor_t *ix_des)
{
    /* grab lock */
    Pthread_mutex_lock(&comp_thd_mutex);

    /* wait for sampling thread availability */
    while (analyze_cur_comp_threads >= analyze_max_comp_threads) {
        Pthread_cond_wait(&comp_thd_cond, &comp_thd_mutex);
    }

    /* grab sampling thread */
    analyze_cur_comp_threads++;

    /* release */
    Pthread_mutex_unlock(&comp_thd_mutex);

    /* dispatch */
    Pthread_create(&ix_des->thread_id, &gbl_pthread_attr_detached,
                        sampling_thread, ix_des);
}

/* wait for an index to complete */
static int wait_for_index(index_descriptor_t *ix_des)
{
    /* lock index mutex */
    Pthread_mutex_lock(&comp_thd_mutex);

    /* wait for the state to change */
    while (ix_des->comp_state == SAMPLING_STARTUP ||
           ix_des->comp_state == SAMPLING_RUNNING) {
        Pthread_cond_wait(&comp_thd_cond, &comp_thd_mutex);
    }

    /* release */
    Pthread_mutex_unlock(&comp_thd_mutex);

    return 0;
}

/* sample all indexes in this table */
/* src_ix, when non-NULL, has tbl->nix entries: -1 reads index i of tbl, any
 * other value reads that index of src_tbl instead.  The sample is still filed
 * under tbl's index i, which is where analyze looks it up. */
static int sample_indexes(index_descriptor_t *indexes, struct sqlclntstate *client, struct dbtable *tbl,
                          int sampling_pct, COMDB2BUF *sb, int sc_analyze, struct dbtable *src_tbl, const int *src_ix)
{
    int i;
    int err = 0;
    index_descriptor_t *ix_des;

    /* allocate cmp_idx */
    client->sampled_idx_tbl = calloc(tbl->nix, sizeof(sampled_idx_t));
    if (!client->sampled_idx_tbl) {
        logmsg(LOGMSG_ERROR, "%s: out of memory\n", __func__);
        return -1;
    }

    /* set # sampled ixs */
    client->n_cmp_idx = tbl->nix;

    /* sample indicies */
    for (i = 0; i < client->n_cmp_idx; i++) {
        /* prepare index descriptor */
        ix_des = &indexes[i];
        ix_des->comp_state = SAMPLING_STARTUP;
        ix_des->s_ix = &client->sampled_idx_tbl[i];
        ix_des->tbl = tbl;
        ix_des->ix = i;
        if (src_ix && src_ix[i] >= 0) {
            ix_des->src_tbl = src_tbl;
            ix_des->src_ix = src_ix[i];
        } else {
            ix_des->src_tbl = tbl;
            ix_des->src_ix = i;
        }
        ix_des->sampling_pct = sampling_pct;
        ix_des->sc_analyze = sc_analyze;

        /* start an index sampling thread */
        dispatch_sample_index_thread(ix_des);
    }

    /* wait for them to complete */
    for (i = 0; i < client->n_cmp_idx; i++) {
        wait_for_index(&indexes[i]);
        if (SAMPLING_COMPLETE != indexes[i].comp_state)
            err = 1;
    }

    return err;
}

/* clean up */
static int cleanup_sampled_indices(struct sqlclntstate *client)
{
    int i;

    /* delete sampled temptables */
    for (i = 0; i < client->n_cmp_idx; i++) {
        sampled_idx_t *s_ix = &client->sampled_idx_tbl[i];
        if (!s_ix)
            continue;
        if (s_ix->sampler) {
            sampler_close(s_ix->sampler);
            s_ix->sampler = NULL;
        }
    }

    /* free & zero struct */
    free(client->sampled_idx_tbl);
    client->sampled_idx_tbl = NULL;
    return 0;
}

/* Return the requested sampler */
sampler_t *analyze_get_sampler(struct sqlclntstate *client, char *table,
                               int idx)
{
    sampled_idx_t *s_ix;

    s_ix = find_sampled_index(client, table, idx);
    if (!s_ix)
        return NULL;
    return s_ix->sampler;
}

/* Called from sqlite.  Return the number of records for a sampled table */
int64_t analyze_get_nrecs(int iTable)
{
    struct sql_thread *thd;
    struct sqlclntstate *client;
    struct dbtable *db;
    sampled_idx_t *s_ix;
    int ixnum;
    unsigned long long n_recs;

    /* get client structures */
    thd = pthread_getspecific(query_info_key);
    client = thd->clnt;

    /* comdb2-ize table-num and ixnum */
    db = get_sqlite_db(thd, iTable, &ixnum);

    assert(db);

    /* grab sampled table descriptor */
    s_ix = find_sampled_index(client, db->tablename, ixnum);

    /* return -1 if not sampled.  Sqlite will use the value it calculated. */
    if (!s_ix) {
        return -1;
    }

    /* grab actual number of records */
    n_recs = s_ix->n_recs;

    /* boundry check return code */
    assert( n_recs>=0 );
    assert( n_recs<=LLONG_MAX );

    /* return actual number of records */
    return (int64_t)n_recs;
}

/* Return the number of records sampled for an index */
int64_t analyze_get_sampled_nrecs(const char *dbname, int ixnum)
{
    struct sql_thread *thd;
    struct sqlclntstate *client;
    unsigned long long n_sampled_recs;

    /* get client structures */
    thd = pthread_getspecific(query_info_key);
    client = thd->clnt;

    /* Punt if this wasn't sampled. */
    if (NULL == client->sampled_idx_tbl || client->n_cmp_idx <= 0) {
        return -1;
    }

    assert(0 <= ixnum && ixnum < client->n_cmp_idx);

    /* grab actual number of sampled records */
    n_sampled_recs = client->sampled_idx_tbl[ixnum].n_sampled_recs;

    /* boundry check return code */
    assert( n_sampled_recs>=0 );
    assert( n_sampled_recs<=LLONG_MAX );

    /* return actual number of sampled records */
    return (int64_t)n_sampled_recs;
}

/* Return 1 if we have this sampled index, 0 otherwise */
int analyze_is_sampled(struct sqlclntstate *client, char *table, int idx)
{
    sampled_idx_t *s_ix;

    s_ix = find_sampled_index(client, table, idx);
    return (NULL != s_ix);
}

static int local_replicate_write_analyze(char *table)
{
    int rc;
    tran_type *trans = NULL;
    long long seqno;
    int nretries = 0;
    struct ireq iq;
    int arc;
    struct block_state blkstate = {0};

    /* skip if not needed */
    if (gbl_replicate_local == 0 || get_dbtable_by_name("comdb2_oplog") == NULL)
        return 0;

    init_fake_ireq(thedb, &iq);

    iq.blkstate = &blkstate;
again:
    nretries++;
    if (trans) {
        arc = trans_abort(&iq, trans);
        if (arc) {
            logmsg(LOGMSG_ERROR, "Analyze: trans_abort rc %d\n", arc);
            trans = NULL;
            goto done;
        }
        trans = NULL;
    }
    if (nretries > gbl_maxretries)
        return RC_INTERNAL_RETRY;
    rc = trans_start(&iq, NULL, &trans);
    if (rc) {
        logmsg(LOGMSG_ERROR, "analyze: trans_start rc %d\n", rc);
        goto done;
    }

    if (gbl_replicate_local_concurrent) {
        unsigned long long useqno;
        useqno = bdb_get_timestamp(thedb->bdb_env);
        memcpy(&seqno, &useqno, sizeof(seqno));
    } else
        rc = get_next_seqno(trans, NULL, &seqno);
    if (rc) {
        if (rc != RC_INTERNAL_RETRY) {
            logmsg(LOGMSG_ERROR, "get_next_seqno unexpected rc %d\n", rc);
            goto done;
        } else
            goto again;
    }
    iq.blkstate->seqno = seqno;
    iq.blkstate->pos = 0;
    rc = add_oplog_entry(&iq, trans, LCL_OP_ANALYZE, table, strlen(table));
    if (rc == RC_INTERNAL_RETRY)
        goto again;
    if (rc) {
        logmsg(LOGMSG_ERROR, "analyze: add_oplog_entry(analyze) rc %d\n", rc);
        goto done;
    }
    iq.blkstate->seqno = seqno;
    iq.blkstate->pos = 1;
    rc = add_oplog_entry(&iq, trans, LCL_OP_COMMIT, NULL, 0);
    if (rc == RC_INTERNAL_RETRY)
        goto again;
    if (rc) {
        logmsg(LOGMSG_ERROR, "analyze: add_oplog_entry(commit) rc %d\n", rc);
        goto done;
    }
    rc = trans_commit(&iq, trans, gbl_myhostname);
    trans = NULL;
    if (rc) {
        logmsg(LOGMSG_ERROR, "analyze: commit rc %d\n", rc);
        goto done;
    }

done:
    if (trans) {
        arc = trans_abort(&iq, trans);
        if (arc)
            logmsg(LOGMSG_ERROR, "analyze: trans_abort rc %d\n", arc);
    }
    return rc;
}

/* get tbl sampling threshold, if NOT -1 set it
 */
static void get_sampling_threshold(const char *table, long long *sampling_thresh)
{
    int bdberr = 0;
    long long threshold = 0;
    bdb_get_analyzethreshold_table(NULL, table, &threshold, &bdberr);

#ifdef DEBUG
    printf("retrieving from llmeta saved threshold for table '%s': %lld\n",
           table, threshold);
#endif

    if (threshold > 0) {
        *sampling_thresh = threshold;
#ifdef DEBUG
        printf("Using llmetasaved threshold %lld\n", *sampling_thresh);
    }
    else {
        printf("Using default threshold %lld\n", *sampling_thresh);
#endif
    }
}

/* get coverage value saved in llmeta for table
 * if value is not saved in llmeta, will not modify scale
 */
void get_saved_scale(char *table, int *scale)
{
    int bdberr = 0;
    int coveragevalue = 0;
    bdb_get_analyzecoverage_table(NULL, table, &coveragevalue, &bdberr);

#ifdef DEBUG
    printf("retrieving from llmeta saved coverage for table '%s': %d\n", table,
           coveragevalue);
#endif

    if (coveragevalue >= 0 && coveragevalue <= 100) {
        *scale = coveragevalue;
    }
}

static int analyze_rename_table_for_backup_stats(const char *sqltblname,
                                                 struct sqlclntstate *clnt, 
                                                 struct errstat *err)
{
    char *sql = NULL;
    sql = sqlite3_mprintf(
             "delete from sqlite_stat1 where tbl='cdb2.%q.sav'", sqltblname);
    assert(sql != NULL);
    int rc = run_internal_sql_clnt(clnt, sql);
    if (rc)
        errstat_set_rcstrf(err, rc, "Error: '%s'", sql);
    sqlite3_free(sql);
    sql = NULL;

    if (rc)
        goto error;

    sql = sqlite3_mprintf(
             "update sqlite_stat1 set tbl='cdb2.%q.sav' where tbl='%q'",
             sqltblname, sqltblname);
    assert(sql != NULL);
    rc = run_internal_sql_clnt(clnt, sql);
    if (rc)
        errstat_set_rcstrf(err, rc, "Error: '%s'", sql);
    sqlite3_free(sql);
    sql = NULL;

    if (rc)
        goto error;

    if (get_dbtable_by_name("sqlite_stat4")) {
        sql = sqlite3_mprintf(
                 "delete from sqlite_stat4 where tbl='cdb2.%q.sav'", sqltblname);
        assert(sql != NULL);
        rc = run_internal_sql_clnt(clnt, sql);
        if (rc)
            errstat_set_rcstrf(err, rc, "Error: '%s'", sql);
        sqlite3_free(sql);
        sql = NULL;

        if (rc)
            goto error;

        sql = sqlite3_mprintf(
                 "update sqlite_stat4 set tbl='cdb2.%q.sav' where tbl='%q'",
                 sqltblname, sqltblname);
        assert(sql != NULL);
        rc = run_internal_sql_clnt(clnt, sql);
        if (rc)
            errstat_set_rcstrf(err, rc, "Error: '%s'", sql);
        sqlite3_free(sql);
        sql = NULL;

        if (rc)
            goto error;
    }
error:
    return rc;
}

#ifdef COMDB2_TEST
extern __thread int have_views_lk;
extern int gbl_debug_sleep_in_rollout;
#endif

/* NOTE: this is part of a transaction that caller should set by calling begin
 *
 * 'table' is passed explicitly rather than looked up so that the schema-change
 * inline analyze can run against a pre-commit newdb, which is not yet in
 * thedb->db_hash. */
int analyze_table_dbtable(struct dbtable *table, const char *tablename, table_descriptor_t *td,
                          struct sqlclntstate *clnt, struct errstat *err)
{
    int rc = 0;
    int sampled_table = 0;
    char sqltablename[MAXTABLELEN];

    /* an sqlite engine will always use sqlalias name */
    if (table->sqlaliasname)
        strncpy0(sqltablename, table->sqlaliasname, sizeof(sqltablename));
    else
        strncpy0(sqltablename, tablename, sizeof(sqltablename));

#ifdef COMDB2_TEST
    if (have_views_lk && gbl_debug_sleep_in_rollout) {
        /* do a 'try-readlk' until that fails .. */
        int rdlkrc = tryrdlock_schema_lk();
        int cnt = 0;
        while (rdlkrc == 0) {
            unlock_schema_lk();
            logmsg(LOGMSG_USER, "analyze_regular_table: sleeping until cannot acquire schemalk\n");
            sleep(1);
            rdlkrc = tryrdlock_schema_lk();
            cnt++;
        }
        logmsg(LOGMSG_USER, "analyze_regular_table: slept %d seconds until cannot acquire schemalk\n", cnt);
    }
#endif
    rc = analyze_rename_table_for_backup_stats(sqltablename, clnt, err);
    if (rc) 
        goto err;

    /* grab the size of the table.  During a schema change, table is the
     * pre-commit newdb, which only holds what was rebuilt until finalize swaps
     * the reused files in; size the live table (src_tbl) instead, or a large
     * table would look small and be read in full. */
    int64_t totsiz = calc_table_size(td->src_tbl ? td->src_tbl : table, 1);

    if (sampled_tables_enabled)
        get_sampling_threshold(sqltablename, &sampling_threshold);
    if (!sampled_tables_enabled) {
        /* it is possible this was aliased, so look for original table too */
        get_sampling_threshold(tablename, &sampling_threshold);
    }

    /* sample if enabled */
    if (sampled_tables_enabled) {
        if (totsiz <= sampling_threshold) {
            td->scale = 100;
        }
        logmsg(LOGMSG_INFO, "Sampling table '%s' at %d%% coverage\n", sqltablename, td->scale);
        sampled_table = 1;
        rc = sample_indexes(td->index, clnt, table, td->scale, td->sb, td->sc_analyze, td->src_tbl, td->src_ix);
        if (rc) {
            errstat_set_rcstrf(err, rc, "Sampling table '%s'", sqltablename);
            goto err;
        }
    }

    clnt->is_analyze = 1;

    /* run analyze as sql query */
    char *sql = sqlite3_mprintf("analyzesqlite main.\"%w\"", sqltablename);
    assert(sql != NULL);
    rc = run_internal_sql_clnt(clnt, sql);
    if (rc) {
        errstat_set_rcstrf(err, rc, "Error: '%s'", sql);
    }
    sqlite3_free(sql);
    sql = NULL;
    clnt->is_analyze = 0;

    if (rc)
        goto err;

    if (debug_switch_test_delay_analyze_commit())
        sleep(10);
err:
    if (sampled_table) {
        cleanup_sampled_indices(clnt);
    }
    return rc;
}

int analyze_regular_table(const char *tablename, table_descriptor_t *td, struct sqlclntstate *clnt, struct errstat *err)
{
    struct dbtable *table = get_dbtable_by_name(tablename);
    if (!table) {
        cdb2buf_printf(td->sb, "?Cannot find table '%s'\n", tablename);
        return -1;
    }
    return analyze_table_dbtable(table, tablename, td, clnt, err);
}

int analyze_partition(table_descriptor_t *td, struct sqlclntstate *clnt,
                      struct errstat *err)
{
    int rc;
    char tbl[MAXTABLELEN];
    strncpy0(tbl, td->table, sizeof(tbl));

    /* override llmeta so analyze thread doesn't try to fetch
     * coverage percent for individual shards*/
    td->override_llmeta = 1;

    rc = timepart_analyze_partition(tbl, td, clnt, err);

    return rc;
}

static int analyze_thread_int(table_descriptor_t *td, struct thr_handle *thr_self)
{
    struct sqlclntstate clnt;
    struct errstat err = {0};

    start_internal_sql_clnt_named(&clnt, 0, "internal_analyze");
    clnt.dbtran.mode = TRANLEVEL_RECOM;
    clnt.osql_max_trans = 0; // allow large transactions
    clnt.admin = 1; // allow analyze to bypass sql thdpool

    clnt.current_user = td->current_user;
    if (td->appdata != NULL)
        clnt.appdata = td->appdata;
    if (td->get_authdata != NULL)
        clnt.plugin.get_authdata = td->get_authdata;
    if (td->free_authdata != NULL)
        clnt.plugin.free_authdata = td->free_authdata;
    int isPartition = timepart_is_partition(td->table);
    if (!isPartition) {
        struct dbtable *tbl = get_dbtable_by_name(td->table);
        if (!tbl) {
            cdb2buf_printf(td->sb, "?Cannot find table or partition '%s'\n", td->table);
            return -1;
        }
    }

    if (td->override_llmeta == 0) // user did not specify override parameter
        get_saved_scale(td->table, &td->scale);

    if (td->scale == 0) {
        cdb2buf_printf(td->sb, "?Coverage for table '%s' is 0, skipping analyze\n", td->table);
        logmsg(LOGMSG_INFO, "coverage for table '%s' is 0, skipping analyze\n", td->table);
        return TABLE_SKIPPED;
    }

    int rc = run_internal_sql_clnt(&clnt, "BEGIN");
    if (rc) {
        errstat_set_rcstrf(&err, rc, "analyze '%s' failed BEGIN", td->table);
        goto cleanup;
    }

    const char *trigger = td->trigger ? td->trigger : "unknown";
    if (isPartition) { /* partitioned table */
        logmsg(LOGMSG_INFO, "Analyze thread starting, partition %s (%d%%) trigger=%s\n", td->table, td->scale, trigger);
        rc = analyze_partition(td, &clnt, &err);
    } else { /* regular table */
        logmsg(LOGMSG_INFO, "Analyze thread starting, table %s (%d%%) trigger=%s\n", td->table, td->scale, trigger);
        rc = analyze_regular_table(td->table, td, &clnt, &err);
    }
    if (rc) {
        goto error;
    }

    rc = run_internal_sql_clnt(&clnt, "COMMIT /* from analyzesqlite main.... */");
    if (rc) {
        /*
        ** Manually unregister the client from the checkboard,
        ** if COMMIT or ROLLBACK fails.
        */
        osql_unregister_sqlthr(&clnt);
        errstat_set_rcstrf(&err, rc, "analyze '%s' failed COMMIT", td->table);
    }

cleanup:
    if (rc) { // send error to client
        cdb2buf_printf(td->sb, "?Analyze table %s. Error occurred with rc %d %s\n",
                    td->table, err.errval, err.errstr);
    } else {
        cdb2buf_printf(td->sb, "?Analyze completed table %s\n", td->table);
        logmsg(LOGMSG_INFO, "Analyze completed, table %s trigger=%s\n", td->table, trigger);
    }


    end_internal_sql_clnt(&clnt);

    return rc;

error:
    if (run_internal_sql_clnt(&clnt, "ROLLBACK /* from analyzesqlite main.... */") != 0)
        osql_unregister_sqlthr(&clnt);
    goto cleanup;
}

/* spawn thread to analyze a table */
static void *analyze_thread(void *arg)
{
    comdb2_name_thread(__func__);
    int rc;
    table_descriptor_t *td = (table_descriptor_t *)arg;
    struct thr_handle *thd_self;

    /* register thread */
    thd_self = thrman_register(THRTYPE_ANALYZE);
    backend_thread_event(thedb, COMDB2_THR_EVENT_START);

    stat4dump(1, td->table, 1); /* dump stats in trc file */

    sql_mem_init(NULL);

    /* update state */
    td->table_state = TABLE_RUNNING;

    /* analyze the table */
    rc = analyze_thread_int(td, thd_self);

    ctrace("analyze_thread_int: Table %s, rc = %d\n", td->table, rc);
    /* mark the return */
    if (0 == rc) {
        if (thedb->master == gbl_myhostname) { // reset directly
            ctrace("analyze: Analyzed Table %s, reseting counter to 0\n", td->table);
            reset_aa_counter(td->table);
        } else {
            ctrace("analyze: Analyzed Table %s, msg to master to reset counter to 0\n", td->table);
            bdb_send_analysed_table_to_master(thedb->bdb_env, td->table);
        }
        td->table_state = TABLE_COMPLETE;
    } else if (TABLE_SKIPPED == rc) {
        td->table_state = TABLE_SKIPPED;
    } else {
        td->table_state = TABLE_FAILED;
    }

    /* release thread */
    Pthread_mutex_lock(&table_thd_mutex);
    analyze_cur_table_threads--;
    Pthread_cond_broadcast(&table_thd_cond);
    Pthread_mutex_unlock(&table_thd_mutex);
    backend_thread_event(thedb, COMDB2_THR_EVENT_DONE);

    sql_mem_shutdown(NULL);

    return NULL;
}

/* dispatch a table thread when we're allowed to */
static void dispatch_table_thread(table_descriptor_t *td)
{
    int rc;
    struct timespec timeout;
    /* grab lock */
    Pthread_mutex_lock(&table_thd_mutex);

    /* wait for thread availability */
    while (analyze_cur_table_threads >= analyze_max_table_threads) {
        clock_gettime(CLOCK_REALTIME, &timeout);
        ++timeout.tv_sec; // 1 second timeout
        rc = pthread_cond_timedwait(&table_thd_cond, &table_thd_mutex, &timeout);
        if (rc == ETIMEDOUT) {
            if (pthread_getspecific(query_info_key) && bdb_lock_desired(thedb->bdb_env)) {
                rc = recover_deadlock_simple(thedb->bdb_env);
                if (rc) {
                    logmsg(LOGMSG_WARN, "%s: recover_deadlock rc=%d\n", __func__, rc);
                }
            }
        } else if (rc) {
            logmsg(LOGMSG_FATAL, "pthread_cond_timedwait:%d rc:%d (%s) thd:%p\n", __LINE__, rc, strerror(rc),
                   (void *)pthread_self());
            abort();
        }
    }

    /* grab table thread */
    analyze_cur_table_threads++;

    /* release */
    Pthread_mutex_unlock(&table_thd_mutex);

    /* dispatch */
    Pthread_create(&td->thread_id, &gbl_pthread_attr_detached,
                   analyze_thread, td);
}

/* wait for table to complete */
static int wait_for_table(table_descriptor_t *td)
{
    int rc;
    struct timespec timeout;
    /* lock table mutex */
    Pthread_mutex_lock(&table_thd_mutex);

    /* wait for the state to change */
    while (td->table_state == TABLE_STARTUP ||
           td->table_state == TABLE_RUNNING) {
        clock_gettime(CLOCK_REALTIME, &timeout);
        ++timeout.tv_sec; // 1 second timeout
        rc = pthread_cond_timedwait(&table_thd_cond, &table_thd_mutex, &timeout);
        if (rc == ETIMEDOUT) {
            if (pthread_getspecific(query_info_key) && bdb_lock_desired(thedb->bdb_env)) {
                rc = recover_deadlock_simple(thedb->bdb_env);
                if (rc) {
                    logmsg(LOGMSG_WARN, "%s: recover_deadlock rc=%d\n", __func__, rc);
                }
            }
        } else if (rc) {
            logmsg(LOGMSG_FATAL, "pthread_cond_timedwait:%d rc:%d (%s) thd:%p\n", __LINE__, rc, strerror(rc),
                   (void *)pthread_self());
            abort();
        }
    }

    /* release */
    Pthread_mutex_unlock(&table_thd_mutex);

    rc = 0;
    if (TABLE_COMPLETE == td->table_state) {
        cdb2buf_printf(td->sb, ">Analyze table '%s' is complete\n", td->table);
    } else if (TABLE_SKIPPED == td->table_state) {
        cdb2buf_printf(td->sb, ">Analyze table '%s' skipped\n", td->table);
    } else {
        cdb2buf_printf(td->sb, ">Analyze table '%s' failed\n", td->table);
        rc = -1;
    }

    return rc;
}

/* check for existence of stat1 table -- make sure it exists
 * because without stat1 it is pointless to run analyze.
 */
static inline int check_stat1(COMDB2BUF *sb)
{
    /* verify sqlite_stat1 */
    if (NULL == get_dbtable_by_name("sqlite_stat1")) {
        cdb2buf_printf(sb, ">%s: analyze requires sqlite_stat1 to run\n",
                    __func__);
        cdb2buf_printf(sb, "FAILED\n");
        logmsg(LOGMSG_ERROR, "%s: analyze requires sqlite_stat1 to run\n", __func__);
        return -1;
    }

    return 0;
}

/* set analyze running with atomic ops
 * this makes sure two analyze requests don't race past
 * each-other both setting the flag.
 */
static inline int set_analyze_running(COMDB2BUF *sb)
{
    analyze_abort_requested = 0; 
    uint32_t old = XCHANGE32(analyze_running_flag, 1); // set analyze_running_flag
    if (1 == old) // analyze_running_flag was already 1, so bail out
    {
        cdb2buf_printf(sb, ">%s: analyze is already running\n", __func__);
        cdb2buf_printf(sb, "FAILED\n");
        logmsg(LOGMSG_ERROR, "%s: analyze is already running\n", __func__);
        return -1;
    }
    return 0;
}

void set_analyze_abort_requested()
{
    if (!analyze_running_flag)
        return;

    analyze_abort_requested = 1; 

    return;
}

int get_analyze_abort_requested()
{
    return analyze_abort_requested;
}

int analyze_table(char *table, COMDB2BUF *sb, int scale, int override_llmeta, int bypass_auth, const char *trigger)
{

    if (set_analyze_running(sb))
        return SQLITE_ANALYZE_ALREADY_RUNNING;

    table_descriptor_t td = {0};
    td.table_state = TABLE_STARTUP;
    td.sb = sb;
    td.scale = scale;
    td.override_llmeta = override_llmeta;
    td.trigger = trigger;
    strncpy0(td.table, table, sizeof(td.table));

    struct sql_thread *thd = pthread_getspecific(query_info_key);
    struct sqlclntstate *clnt = (thd) ? thd->clnt : NULL;

    if (clnt) {
        td.current_user = clnt->current_user;
        td.appdata      = clnt->appdata;
        td.get_authdata = clnt->plugin.get_authdata;
        td.free_authdata = clnt->plugin.free_authdata;
    }
    td.current_user.bypass_auth = bypass_auth;

    if (sampled_tables_enabled) {
        flush_db();
    }

    /* dispatch */
    dispatch_table_thread(&td);

    /* block waiting for analyze to complete */
    int rc = wait_for_table(&td);

    if (rc == 0)
        cdb2buf_printf(sb, "SUCCESS\n");
    else
        cdb2buf_printf(sb, "FAILED\n");

    /* clear before flush: client can act on the response as soon as it's sent */
    analyze_running_flag = 0;
    cdb2buf_flush(sb);
    return rc;
}

/* Analyze all tables in this database */
int analyze_database(COMDB2BUF *sb, int scale, int override_llmeta, const char *trigger)
{
    int rc = 0;
    int i;
    int idx = 0;
    int failed = 0;
    table_descriptor_t *td;

    if (set_analyze_running(sb))
        return SQLITE_ANALYZE_ALREADY_RUNNING;

    /* allocate descriptor */
    td = calloc(thedb->num_dbs, sizeof(table_descriptor_t));

    struct sql_thread *thd = pthread_getspecific(query_info_key);
    struct sqlclntstate *clnt = (thd) ? thd->clnt : NULL;

    if (sampled_tables_enabled) {
        flush_db();
    }

    /* start analyzing each table */
    for (i = 0; i < thedb->num_dbs; i++) {
        /* skip sqlite_stat */
        if (is_sqlite_stat(thedb->dbs[i]->tablename)) {
            continue;
        }

        /* initialize table-descriptor */
        td[idx].table_state = TABLE_STARTUP;
        td[idx].sb = sb;
        td[idx].scale = scale;
        td[idx].override_llmeta = override_llmeta;
        td[idx].trigger = trigger;
        if (thedb->dbs[i]->sqlaliasname)
            strncpy0(td[idx].table, thedb->dbs[i]->sqlaliasname,
                     sizeof(td[idx].table));
        else
            strncpy0(td[idx].table, thedb->dbs[i]->tablename,
                    sizeof(td[idx].table));

        if (clnt) {
            td[idx].current_user = clnt->current_user;
            td[idx].appdata      = clnt->appdata;
            td[idx].get_authdata = clnt->plugin.get_authdata;
            td[idx].free_authdata = clnt->plugin.free_authdata;
        }

        /* dispatch analyze table thread */
        dispatch_table_thread(&td[idx]);
        idx++;
    }

    /* wait for this to complete */
    for (i = 0; i < idx; i++) {
        int lrc = wait_for_table(&td[i]);
        if (lrc)
            failed = 1;
    }

    /* tell comdb2sc the results */
    if (failed) {
        cdb2buf_printf(sb, "FAILED\n");
        rc = -1;
    } else {
        cdb2buf_printf(sb, "SUCCESS\n");
        cleanup_stats(sb, clnt);
    }

    /* reset running flag before flush: client can act on the response as soon as it's sent */
    analyze_running_flag = 0;
    cdb2buf_flush(sb);

    /* free descriptor */
    free(td);

    return rc;
}

/* dump some analyze stats */
int analyze_dump_stats(void)
{
    logmsg(LOGMSG_USER, "Sampled tables:                     %s\n",
           sampled_tables_enabled ? "Enabled" : "Disabled");
    logmsg(LOGMSG_USER, "Sampling threshold:                 %lld bytes\n",
           sampling_threshold);
    logmsg(LOGMSG_USER, "Max Analyze table-threads:             %d threads\n",
           analyze_max_table_threads);
    logmsg(LOGMSG_USER, "Current Analyze table-threads:         %d threads\n",
           analyze_cur_table_threads);
    logmsg(LOGMSG_USER, "Max Analyze sampling-threads:       %d threads\n",
           analyze_max_comp_threads);
    logmsg(LOGMSG_USER, "Current Analyze sampling-threads:   %d threads\n",
           analyze_cur_comp_threads);
    logmsg(LOGMSG_USER, "Current Analyze counter:               %d \n", gbl_analyze_gen);
    return 0;
}

/* enabled sampled indicies */
void analyze_enable_sampled_indicies(void) { sampled_tables_enabled = 1; }

/* disable sampled indicies */
void analyze_disable_sampled_indicies(void) { sampled_tables_enabled = 0; }

/* set sampling threshold */
int analyze_set_sampling_threshold(void *context, void *thresh)
{
    long long _thresh = *(int *)thresh;

    if (_thresh < 0) {
        logmsg(LOGMSG_ERROR, "%s: Invalid value for sampling threshold\n",
               __func__);
        return 1;
    }
    sampling_threshold = _thresh;
    return 0;
}

/* get sampling threshold */
long long analyze_get_sampling_threshold(void)
{
    return sampling_threshold;
}

/* set maximum analyze compression threads */
int analyze_set_max_comp_threads( int maxthd )
{
    /* must have at least 1 */
    if( maxthd < 1 )
    {
        printf( "%s: invalid value for maxthd\n", __func__ );
        return -1;
    }
    /* can have no more than hard-max */
    if( maxthd > analyze_hard_max_comp_threads )
    {
        printf( "%s: hard-maximum is %d\n", __func__, 
                analyze_hard_max_comp_threads );
        return -1;
    }
    analyze_max_comp_threads = maxthd;
    return 0;
}



/* set maximum analyze threads */
int analyze_set_max_table_threads(void *context, void *maxthd)
{
    int _maxthd = *(int *)maxthd;

    /* must have at least 1 */
    if (_maxthd < 1) {
        logmsg(LOGMSG_ERROR, "%s: invalid value for maxthd\n", __func__);
        return 1;
    }
    /* can have no more than hard-max */
    if (_maxthd > analyze_hard_max_table_threads) {
        logmsg(LOGMSG_ERROR, "%s: hard-maximum is %d\n", __func__,
               analyze_hard_max_table_threads);
        return 1;
    }
    analyze_max_table_threads = _maxthd;
    return 0;
}

/* Set maximum analyze sampling threads */
int analyze_set_max_sampling_threads(void *context, void *maxthd)
{
    int _maxthd = *(int *)maxthd;

    /* must have at least 1 */
    if (_maxthd < 1) {
        logmsg(LOGMSG_ERROR, "%s: invalid value for maxthd\n", __func__);
        return 1;
    }
    /* can have no more than hard-max */
    if (_maxthd > analyze_hard_max_comp_threads) {
        logmsg(LOGMSG_ERROR, "%s: hard-maximum is %d\n", __func__,
               analyze_hard_max_comp_threads);
        return 1;
    }
    analyze_max_comp_threads = _maxthd;
    return 0;
}

/* return a 1 if analyze is running, 0 otherwise */
int analyze_is_running(void) { return analyze_running_flag; }

/* analyze message-trap thread */
void *message_trap_td(void *args)
{
    COMDB2BUF *sb = NULL;

    /* open an sbuf pointed at stdout */
    sb = cdb2buf_open(1, 0);

    /* analyze the database */
    analyze_database(sb, bdb_attr_get(thedb->bdb_attr, BDB_ATTR_DEFAULT_ANALYZE_PERCENT),
                     0, // override llmeta scale 0 (false)
                     "msgtrap");

    /* flush sbuf */
    cdb2buf_flush(sb);

    /* free sbuf */
    cdb2buf_free(sb);

    return NULL;
}

/* Backout to previous analyze stats */
static inline int analyze_backout_table(struct sqlclntstate *clnt, char *table)
{
    if (is_sqlite_stat(table))
        return 0;
    int rc = run_internal_sql_clnt(clnt, "BEGIN");
    if (rc)
        return rc;

    rc = backout_stats_frm_tbl(clnt, table, 1);
    if (rc)
        goto error;

    if (get_dbtable_by_name("sqlite_stat4")) {
        rc = backout_stats_frm_tbl(clnt, table, 4);
        if (rc)
            goto error;
    }
    rc = run_internal_sql_clnt(clnt, "COMMIT /* from analyze backout stats */");
    return rc;

error:
    logmsg(LOGMSG_ERROR, "backout error, rolling back transaction\n");
    run_internal_sql_clnt(clnt, "ROLLBACK /* from analyze backout stats */");
    return rc;
}

void handle_backout(COMDB2BUF *sb, char *table)
{
    if (check_stat1_and_flag(sb))
        return;

    int rc = 0;
    struct sqlclntstate clnt;
    start_internal_sql_clnt_named(&clnt, 1, "internal_analyze_backout");

    rdlock_schema_lk();

    if (table) {
        rc = analyze_backout_table(&clnt, table);
    } else {
        int i = 0;
        while (i < thedb->num_dbs && rc == 0) {
            rc = analyze_backout_table(&clnt, thedb->dbs[i]->tablename);
            i++;
        }
    }
    unlock_schema_lk();

    if (rc == 0)
        cdb2buf_printf(sb, "SUCCESS\n");
    else {
        cdb2buf_printf(sb, "?Error occured with query: '%s'\n", clnt.sql);
        cdb2buf_printf(sb, "FAILED\n");
    }

    cdb2buf_flush(sb);
    end_internal_sql_clnt(&clnt);
}

/* Add stats for indices of table newname by copying from
 * entries for table oldname. Used when renaming a table.
 */
void add_idx_stats(const char *tbl, const char *oldname, const char *newname)
{
    char *sql = NULL;

    if (NULL == get_dbtable_by_name("sqlite_stat1"))
        return; // stat1 does not exist, nothing to do

    sql = sqlite3_mprintf("INSERT INTO sqlite_stat1 select tbl, '%q' as "
                          "idx, stat FROM sqlite_stat1 WHERE tbl='%q' and "
                          "idx='%q' \n",
             newname, tbl, oldname);
    assert(sql != NULL);
    run_internal_sql(sql, 1, "internal_sc_idx_stats");
    sqlite3_free(sql);
    sql = NULL;

    if (get_dbtable_by_name("sqlite_stat4")) {
        sql = sqlite3_mprintf("INSERT INTO sqlite_stat4 select tbl, '%q' "
                              "as idx, neq, nlt, ndlt, sample FROM "
                              "sqlite_stat4 WHERE tbl='%q' and idx='%q' \n",
                 newname, tbl, oldname);
        assert(sql != NULL);
        run_internal_sql(sql, 1, "internal_sc_idx_stats");
        sqlite3_free(sql);
        sql = NULL;
    }
}

/* Collect statistics for a table whose schema change built an index, before
 * the schema change commits.
 *
 * A newly built index starts with default statistics, so the planner can pick
 * bad plans until some later ANALYZE runs.  Analyzing here -- and committing
 * before finalize -- means the stats transaction replicates ahead of the
 * schema change, so no node ever sees the new index without them.
 */
int gbl_analyze_new_indexes = 1;
int gbl_sc_analyze_threads = 2;
int gbl_sc_analyze_required = 0;

#define SC_ANALYZE_POOL "scanalyze"

/* Returns 0 if the stats were committed or analyze is deliberately off for
 * this table (tunable off, physical replicant, coverage 0).  Otherwise returns
 * non-zero and sets *why to the reason it failed or could not run.
 *
 * Analyze every index of newdb, so the table's statistics are consistent
 * rather than fresh for the new indexes and missing or stale for the rest.
 *
 * ix_plan has newdb->nix entries, from the schema-change plan: -1 marks an
 * index this schema change built, which is read from newdb; any other value is
 * the olddb index it reuses.  A reused index holds no data in newdb yet (its
 * file is adopted by pointer swap at finalize), so it is sampled from olddb
 * instead.  That only works because analyze reads every index through its
 * sample, so sampling must be enabled. */
int analyze_new_indexes(struct dbtable *newdb, struct dbtable *olddb, const int *ix_plan, const char **why)
{
    struct sqlclntstate clnt;
    table_descriptor_t td = {0};
    master_entry_t *ents = NULL;
    struct dbtable *dbs[3];
    struct dbtable *stat1, *stat4;
    struct thdpool *pool;
    COMDB2BUF *sb = NULL;
    int nents = 0, ndbs = 0, scale, rc = 0;
    int clnt_started = 0, in_tran = 0;
    struct errstat err = {0};

    *why = NULL;

    if (!gbl_analyze_new_indexes || gbl_is_physical_replicant) {
        ctrace("%s: skip (tunable=%d physrep=%d)\n", __func__, gbl_analyze_new_indexes, gbl_is_physical_replicant);
        return 0;
    }

    if (!newdb || !olddb || !ix_plan)
        return 0;

    /* Reused indexes can only be read through their samples (see above). */
    if (!sampled_tables_enabled) {
        logmsg(LOGMSG_INFO, "%s: sampling disabled, skipping analyze of %s\n", __func__, newdb->tablename);
        ctrace("%s: skip %s (sampling disabled)\n", __func__, newdb->tablename);
        *why = "sampling is disabled";
        return -1;
    }

    /* The schema change already occupies a block-processor thread, and the
     * stats commit below needs a second one to apply its bplog.  With a single
     * writer thread that commit would wait forever. */
    if (gbl_maxwthreads <= 1) {
        logmsg(LOGMSG_WARN, "%s: maxwt is %d, skipping analyze of %s\n", __func__, gbl_maxwthreads, newdb->tablename);
        ctrace("%s: skip %s (maxwt %d)\n", __func__, newdb->tablename, gbl_maxwthreads);
        *why = "the stats commit needs more than one writer thread (maxwt)";
        return -1;
    }

    /* stat1 is required; stat4 is optional */
    stat1 = get_dbtable_by_name("sqlite_stat1");
    if (!stat1) {
        logmsg(LOGMSG_INFO, "%s: no sqlite_stat1, skipping analyze of new indexes on %s\n", __func__, newdb->tablename);
        ctrace("%s: skip %s (no sqlite_stat1)\n", __func__, newdb->tablename);
        *why = "sqlite_stat1 does not exist";
        return -1;
    }
    stat4 = get_dbtable_by_name("sqlite_stat4");

    /* Analyze is globally serialized (shared sampling_threshold, abort flag,
     * thread budgets).  If another analyze holds it, skip rather than fail the
     * schema change -- stats are an optimization, the SC is not. */
    if (XCHANGE32(analyze_running_flag, 1) == 1) {
        logmsg(LOGMSG_WARN,
               "%s: analyze already running, skipping stats for new indexes "
               "on %s\n",
               __func__, newdb->tablename);
        ctrace("%s: skip %s (analyze already running)\n", __func__, newdb->tablename);
        *why = "another analyze is running";
        return -1;
    }
    /* We own the analyze now.  Clear any abort left over from an earlier
     * "analyze abort", as set_analyze_running() does, or it would stop us. */
    analyze_abort_requested = 0;

    /* Coverage: whatever this table is configured for, else the default. */
    scale = bdb_attr_get(thedb->bdb_attr, BDB_ATTR_DEFAULT_ANALYZE_PERCENT);
    get_saved_scale(newdb->tablename, &scale);
    if (scale <= 0) {
        logmsg(LOGMSG_INFO, "%s: coverage 0 for %s, skipping\n", __func__, newdb->tablename);
        ctrace("%s: skip %s (coverage 0)\n", __func__, newdb->tablename);
        goto done;
    }

    /* Run on a dedicated pool so no client-facing thread is ever loaded with
     * our rootpages.  If it cannot be created, skip: falling back to the
     * shared pool would put the custom view on threads that serve clients. */
    pool = get_named_sql_pool(SC_ANALYZE_POOL, 1, gbl_sc_analyze_threads);
    if (!pool) {
        logmsg(LOGMSG_ERROR, "%s: cannot create pool %s, skipping analyze of new indexes on %s\n", __func__,
               SC_ANALYZE_POOL, newdb->tablename);
        ctrace("%s: skip %s (no %s pool)\n", __func__, newdb->tablename, SC_ANALYZE_POOL);
        *why = "cannot create the " SC_ANALYZE_POOL " pool";
        rc = -1;
        goto done;
    }

    /* newdb has no sqlite_master record yet unless sql_syntax_check happened
     * to run for it, so build one.  Name its indexes the way they will be
     * named once the schema change commits (no ".NEW." prefix), so the stats
     * we write are keyed the way the planner will look them up.  Renaming
     * afterwards is not an option: the rows would be updated inside the same
     * osql transaction that inserted them, which osql cannot do. */
    if (create_sqlmaster_record_flags(newdb, NULL, 1 /* strip_new_prefix */)) {
        logmsg(LOGMSG_ERROR, "%s: create_sqlmaster_record failed for %s\n", __func__, newdb->tablename);
        *why = "cannot build the sqlite schema for the new table";
        rc = -1;
        goto done;
    }

    /* Exactly the tables this transaction touches: newdb (scanned) and the
     * stat tables (written).  No views -- they may reference tables outside
     * this set. */
    dbs[ndbs++] = newdb;
    dbs[ndbs++] = stat1;
    if (stat4)
        dbs[ndbs++] = stat4;

    ents = create_master_entry_array(dbs, ndbs, NULL, &nents);
    if (!ents) {
        logmsg(LOGMSG_ERROR, "%s: create_master_entry_array failed for %s\n", __func__, newdb->tablename);
        *why = "cannot build the sqlite schema for the new table";
        rc = -1;
        goto done;
    }

    /* Sampling reads the index files directly off disk, so pages the schema
     * change just wrote have to be flushed first -- otherwise we sample an
     * empty index and produce empty stats.  Same reason analyze_table() does
     * this before dispatching. */
    flush_db();

    sb = cdb2buf_open(fileno(stdout), 0);

    start_internal_sql_clnt_named(&clnt, 1 /* bypass_auth */, "internal_sc_analyze");
    clnt_started = 1;
    clnt.dbtran.mode = TRANLEVEL_RECOM;
    clnt.osql_max_trans = 0; /* allow large transactions */
    clnt.admin = 1;
    clnt.current_user.bypass_auth = 1;
    clnt.sc_analyze = 1; /* exempt from the abort-analyze-during-SC guards */

    clnt.pPool = pool;

    /* Rootpages give sqlite newdb's schema; custom_dbtable makes cursors
     * resolve to newdb's storage instead of the live table. */
    clnt.custom_rootpages = ents;
    clnt.custom_rootpage_nentries = nents;
    clnt.custom_rootpages_id = next_custom_rootpages_id();
    clnt.custom_dbtable = newdb;

    td.sb = sb;
    td.scale = scale;
    td.override_llmeta = 1; /* scale already resolved above */
    td.sc_analyze = 1;
    td.trigger = "schemachange";
    strncpy0(td.table, newdb->tablename, sizeof(td.table));

    logmsg(LOGMSG_INFO, "%s: analyzing %s\n", __func__, newdb->tablename);

    rc = run_internal_sql_clnt(&clnt, "BEGIN");
    if (rc) {
        logmsg(LOGMSG_ERROR, "%s: BEGIN failed for %s rc %d\n", __func__, newdb->tablename, rc);
        *why = "cannot start the stats transaction";
        goto done;
    }
    in_tran = 1;

    /* The same steps as a full ANALYZE: move the table's rows aside to
     * cdb2.<tbl>.sav, sample every index (reused ones from olddb), and write
     * fresh rows from the samples. */
    td.src_tbl = olddb;
    td.src_ix = ix_plan;
    rc = analyze_table_dbtable(newdb, newdb->tablename, &td, &clnt, &err);
    if (rc) {
        logmsg(LOGMSG_ERROR, "%s: analyze of %s failed rc %d: %s\n", __func__, newdb->tablename, rc, err.errstr);
        *why = "analyze failed";
        goto done;
    }

    rc = run_internal_sql_clnt(&clnt, "COMMIT");
    in_tran = 0;
    if (rc) {
        osql_unregister_sqlthr(&clnt);
        logmsg(LOGMSG_ERROR, "%s: COMMIT failed for %s rc %d\n", __func__, newdb->tablename, rc);
        *why = "cannot commit the stats";
        goto done;
    }

    logmsg(LOGMSG_INFO, "%s: stats committed for %d index(es) on %s\n", __func__, newdb->nix, newdb->tablename);
    ctrace("%s: committed stats for %d index(es) on %s\n", __func__, newdb->nix, newdb->tablename);

done:
    if (in_tran) {
        if (run_internal_sql_clnt(&clnt, "ROLLBACK"))
            osql_unregister_sqlthr(&clnt);
    }
    if (clnt_started) {
        /* Drop the custom view before teardown so nothing can reload it, and
         * before the entries themselves are freed. */
        clnt.custom_rootpages = NULL;
        clnt.custom_rootpage_nentries = 0;
        clnt.custom_dbtable = NULL;
        end_internal_sql_clnt(&clnt);
    }
    if (ents)
        destroy_sqlite_master(ents, nents);
    if (sb) {
        cdb2buf_flush(sb);
        cdb2buf_free(sb);
    }
    analyze_running_flag = 0;

    /* Whether this fails the schema change is the caller's decision
     * (sc_analyze_required). */
    if (rc)
        ctrace("%s: %s finished with rc %d (no fresh stats)\n", __func__, newdb->tablename, rc);
    return rc;
}

int do_analyze(char *tbl, int percent, const char *trigger)
{
    COMDB2BUF *sb2 = cdb2buf_open(fileno(stdout), 0);

    if (gbl_is_physical_replicant) {
        logmsg(LOGMSG_ERROR, "%s: Analyze invalid on physical replicant\n", __func__);
        return -1;
    }

    if (check_stat1(sb2))
        return -1;

    if (get_schema_change_in_progress(__func__, __LINE__)) {
        logmsg(LOGMSG_ERROR, "%s: Aborting Analyze because schema_change_in_progress\n", __func__);
        return -1;
    }

    int overwrite_llmeta = 1;
    if (percent == 0) {
        overwrite_llmeta = 0;
        percent = bdb_attr_get(thedb->bdb_attr, 
                               BDB_ATTR_DEFAULT_ANALYZE_PERCENT);
    }

    int rc;
    if (tbl == NULL)
        rc = analyze_database(sb2, percent, overwrite_llmeta, trigger);
    else
        rc = analyze_table(tbl, sb2, percent, overwrite_llmeta, 0, trigger);
    cdb2buf_flush(sb2);
    cdb2buf_free(sb2);
    return rc;
}
