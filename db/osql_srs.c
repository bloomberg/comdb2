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

#include <list.h>
#include <event2/event.h>
#include "comdb2.h"
#include "sql.h"
#include "osql_srs.h"
#include "sqloffload.h"
#include "comdb2uuid.h"
#include "net_appsock.h"

#include "debug_switches.h"
#include "fdb_fend.h"

extern int gbl_osql_verify_retries_max;
extern int gbl_notimeouts;
extern int blockproc2sql_error(int rc, const char *func, int line);

typedef struct srs_tran_query {
    int iscommit; /* statement is 'COMMIT' or equivalent */
    void *stmt;
    LINKC_T(struct srs_tran_query) lnk; /* next query */
} srs_tran_query_t;

static void *save_stmt(struct sqlclntstate *clnt)
{
    return clnt->plugin.save_stmt(clnt, NULL);
}

static void restore_stmt(struct sqlclntstate *clnt, srs_tran_query_t *item)
{
    clnt->plugin.restore_stmt(clnt, item->stmt); /* newsql_restore_stmt */
}

static void destroy_stmt(struct sqlclntstate *clnt, srs_tran_query_t *item)
{
    clnt->plugin.destroy_stmt(clnt, item->stmt); /* newsql_destroy_stmt_evbuffer */
}

static char *print_stmt(struct sqlclntstate *clnt, srs_tran_query_t *item)
{
    return clnt->plugin.print_stmt(clnt, item->stmt);
}

typedef struct srs_tran {
    LISTC_T(struct srs_tran_query) lst; /* list of queries up to this point */
} srs_tran_t;

/**
 * Free a statement entry.
 */
static void srs_free_tran_entry(struct sqlclntstate *clnt,
                                srs_tran_query_t *item)
{
    if (item == NULL)
        return;
    destroy_stmt(clnt, item);
    free(item);
}

void srs_tran_print_history(struct sqlclntstate *clnt, int indent)
{
    srs_tran_query_t *item = NULL;
    srs_tran_t *history = clnt->osql.history;
    if (history == NULL)
        return;
    int num = 0;
    LISTC_FOR_EACH(&history->lst, item, lnk) {
        logmsg(LOGMSG_WARN, "%*c %3d) %s\n", indent, ' ', num++, print_stmt(clnt, item));
    }
}

/**
 * Create a history of sql for this transaction
 * that will allow replay in the case of verify errors
 */
int srs_tran_create(struct sqlclntstate *clnt)
{
    osqlstate_t *osql = &clnt->osql;
    int rc = 0;

    if (osql->history) {
        logmsg(LOGMSG_ERROR, "%s: the history should be empty!\n", __func__);
        cheap_stack_trace();
        rc = srs_tran_destroy(clnt);
        if (rc)
            return rc;
    }

    osql->history = (srs_tran_t *)calloc(1, sizeof(srs_tran_t));
    if (!osql->history) {
        logmsg(LOGMSG_ERROR, "malloc %zu\n", sizeof(srs_tran_t));
        return -1;
    }
#if 0
   printf ("%d Creating history %p\n", pthread_self(), osql->history);
#endif

    listc_init(&osql->history->lst, offsetof(struct srs_tran_query, lnk));
    osql->remote_committed = 0; /* a new transaction */
    osql->remote_commit_failed = 0;

    return 0;
}

/* set replay status
 * at the end of it all, we may replay the entire list
 * of statements in a transaction from srs_tran_replay,
 * depending on the replay status
 */
void osql_set_replay(const char *file, int line, struct sqlclntstate *clnt,
                     int replay)
{
    osqlstate_t *osql = &clnt->osql;

    osql->replay_file = (char *)file;
    osql->replay_line = line;
    osql->last_replay = osql->replay;
    /*
    logmsg(LOGMSG_ERROR, "Replay set from %s:%d clnt %p from %d to %d\n", file,
    line, clnt, osql->replay, replay);
            */
    osql->replay = replay;
}

/**
 * Destroy the sql transaction history
 *
 */
int srs_tran_destroy(struct sqlclntstate *clnt)
{
    osqlstate_t *osql = &clnt->osql;

#if 0
   printf ("%d Destroying history %p \n", pthread_self(), osql->history);
#endif
    if (clnt->dist_txnid) {
        free(clnt->dist_txnid);
        clnt->dist_txnid = NULL;
    }
    clnt->dist_timestamp = 0;
    osql->remote_committed = 0;
    osql->remote_commit_failed = 0;

    if (!osql->history)
        goto done;

    srs_tran_empty(clnt);
    free(osql->history);
    osql->history = NULL;

done:
    if (osql->replay != OSQL_RETRY_NONE) {
        logmsg(LOGMSG_ERROR,
               "%s: cleaned history but state is wrong %d, fixing\n", __func__,
               osql->replay);
        cheap_stack_trace();
        osql_set_replay(__FILE__, __LINE__, clnt, OSQL_RETRY_NONE);
    }

    return 0;
}

int srs_tran_del_last_query(struct sqlclntstate *clnt)
{
    if (clnt->osql.history == NULL)
        return 0;
    srs_tran_query_t *item = NULL;
    item = listc_rbl(&clnt->osql.history->lst);
    srs_free_tran_entry(clnt, item);
    return 0;
}

static inline int srs_tran_do_not_retry(struct sqlclntstate *clnt)
{
    return (clnt->verifyretry_off || clnt->isselect || clnt->dbtran.trans_has_sp || clnt->has_recording);
}

/**
 * Add a new query to the transaction
 *
 */
int srs_tran_add_query(struct sqlclntstate *clnt)
{
    osqlstate_t *osql = &clnt->osql;
    srs_tran_query_t *item = NULL;

    if (srs_tran_do_not_retry(clnt))
        return 0;

    /* If we are actively retrying the transaction, the query should already be
     * in the history - do not add it. */
    if (osql->replay != OSQL_RETRY_NONE) {
        if (!osql->history) {
            logmsg(LOGMSG_ERROR, "%s: state is %d but no history???\n",
                   __func__, osql->replay);
            cheap_stack_trace();

            return -1;
        }
        return 0;
    }

    if (!osql->history) {
        if (srs_tran_create(clnt))
            return -1;
    }

    item = malloc(sizeof(srs_tran_query_t));
    item->stmt = save_stmt(clnt);
    item->iscommit = strcasecmp("commit", clnt->sql) == 0;
    listc_abl(&osql->history->lst, item);
    clnt->added_to_hist = 1;

    /* if previous item is a 'commit', abort for debugging */
    item = item->lnk.prev;
    if (item && item->iscommit) {
        abort();
    }

    return 0;
}

/**
 * Empty the context of the transaction
 *
 */
int srs_tran_empty(struct sqlclntstate *clnt)
{
    osqlstate_t *osql = &clnt->osql;
    srs_tran_query_t *item = NULL, *tmp = NULL;

    if (!srs_tran_do_not_retry(clnt)) {
        Pthread_mutex_lock(&clnt->sql_lk);
        /* clnt->sql points into a buffer in clnt->appdata->query.
         * ensure that it's set to NULL before we free the memory */
        clnt->sql = NULL;
        Pthread_mutex_unlock(&clnt->sql_lk);
    }

    LISTC_FOR_EACH_SAFE(&osql->history->lst, item, tmp, lnk)
    {
        listc_rfl(&osql->history->lst, item);
        srs_free_tran_entry(clnt, item);
    }
    return 0;
}

long long gbl_verify_tran_replays = 0;
int gbl_disttxn_random_retry_poll = 500;
/* Set to 0 to retry right away with no pause. */
int gbl_verify_retry_backoff_ms = 50;
int gbl_verify_retry_count_before_backoff = 3;
int gbl_debug_fail_verify_requeue = 0;

/* A COMMIT that fails with a retryable error holds its error back so the retry
   can answer instead.  When the retry can't be queued, nobody else will answer,
   and the client would hear nothing until its read timeout.  A ruleset rejection
   (dispatch_rc) has already answered, so a second error would confuse the client.
   A client that has left has nobody to answer. */
static void srs_tran_send_error(struct sqlclntstate *clnt, int dispatch_rc)
{
    if (dispatch_rc == ERR_QUERY_REJECTED || dispatch_rc == CDB2ERR_REJECTED || peer_dropped_connection(clnt))
        return;
    osqlstate_t *osql = &clnt->osql;
    int rc = osql->xerr.errval ? blockproc2sql_error(osql->xerr.errval, __func__, __LINE__) : CDB2ERR_VERIFY_ERROR;
    logmsg(LOGMSG_WARN,
           "%s: stopping retries of transaction from pid %d on origin host %s after %d replays, failing it\n", __func__,
           clnt->last_pid, clnt->origin, clnt->verify_retries);
    send_run_error(clnt, osql->xerr.errstr[0] ? osql->xerr.errstr : "verify error", rc);
}

/* Put a retry back in the queue.  debug.fail_verify_requeue makes it fail as a
   full queue would, so tests don't have to race real load to get there. */
static int srs_tran_requeue(struct sqlclntstate *clnt)
{
    if (gbl_debug_fail_verify_requeue)
        return -1;
    return dispatch_sql_query_no_wait(clnt);
}

static int srs_tran_redispatch(struct sqlclntstate *clnt);

int srs_tran_replay_prepare(struct sqlclntstate *clnt)
{
    if (!clnt->osql.history) {
        logmsg(LOGMSG_ERROR, "Trying to replay, but no history?\n");
        cheap_stack_trace();
        return -1;
    }

    clnt->save_cb = clnt->done_cb;
    clnt->done_cb = NULL;
    clnt->verify_retries = 0;

    /* A cancel by statement id, cnonce or cancel('running') that hit the client's own COMMIT:
       COMMIT never looks at it, and the first retry's worker would clear it.  The flag was reset
       when this COMMIT started, and signal_clnt_as_done has detached the thread, so it can only
       be a cancel aimed at this COMMIT. */
    if (clnt->thd && replay_cancelled(clnt, clnt->thd->sqlthd))
        clnt->discard_this = 1;

    /* Distributed txns pause before every replay, the first one included. */
    int rc = (clnt->dist_timestamp > 0) ? srs_tran_redispatch(clnt) : srs_tran_requeue(clnt);
    if (rc == 0) {
        return RC_INTERNAL_RETRY;
    }

    // Dispatch failed - restore done_cb
    clnt->done_cb = clnt->save_cb;
    clnt->save_cb = NULL;
    /* No retry will run: a cancel left pending for it must not stop the next statement */
    clnt->discard_this = 0;

    if (!clnt->query_rc) {
        clnt->query_rc = clnt->osql.xerr.errval ? clnt->osql.xerr.errval : CDB2ERR_VERIFY_ERROR;
    }
    srs_tran_send_error(clnt, rc);

    return rc;
}

static int srs_tran_replay_once(struct sqlclntstate *clnt, int(dispatch_fn)(struct sqlclntstate *), int *cancelled)
{
    osqlstate_t *osql = &clnt->osql;
    srs_tran_query_t *item = 0;
    int rc = 0;
    osql->num_queries = 0;

    /* resending writes do not repeat reads, preserve num_selected */
    reset_query_effects(clnt, 0, 1); /* Reset it for each retry*/
    if (!osql->history) {
        logmsg(LOGMSG_ERROR, "Trying to replay, but no history?\n");
        abort();
    }

    /* every replay is a new distributed txn: drop the last attempt's remote trans and dist_txnid */
    if (clnt->dbtran.dtran) {
        logmsg(LOGMSG_ERROR, "%s: rolling back remote trans left by the last attempt\n", __func__);
        fdb_trans_rollback(clnt);
    }
    free(clnt->dist_txnid);
    clnt->dist_txnid = NULL;
    /* the last attempt's remote commit failure was already used to decide this retry */
    osql->remote_commit_failed = 0;

    clnt->verify_retries++;
    gbl_verify_tran_replays++;
    /* Replays for SERIAL or SNAPISOL will never have select or selectv */
    if (clnt->dbtran.mode == TRANLEVEL_RECOM /* not for modsnap */) {
        /* we need to free all the shadows but selectv table (recgenid) */
        rc = osql_shadtbl_reset_for_selectv(clnt);
        if (rc) {
            logmsg(LOGMSG_ERROR, "Failed to reset selectv in read committed\n");
            abort();
            cheap_stack_trace();
            return -1;
        }
    } else {
        osql_shadtbl_close(clnt);
    }

    if (clnt->verify_retries == gbl_osql_verify_retries_max + 1) {
        osql_set_replay(__FILE__, __LINE__, clnt, OSQL_RETRY_LAST);
    }

    clnt->start_gen = bdb_get_rep_gen(thedb->bdb_env);
    LISTC_FOR_EACH(&osql->history->lst, item, lnk)
    {
        /* this attempt already failed (e.g. a replayed push write): skip to its commit, which aborts it */
        if (clnt->early_retry && item != LISTC_BOT(&osql->history->lst))
            continue;
        clnt->done = 0; /* reset done flag */
        restore_stmt(clnt, item);
        if ((rc = dispatch_fn(clnt)) != 0)
            return rc;
        if (!osql->history)
            return 0; // normal completion - inner commit consumed history
        /* A cancel or a client that left stopped this statement, or came after it ended.  A stopped
           statement reports no error, so this replay would go on and commit only what ran.  Skip to
           the COMMIT, which aborts, and end the retries.  A cancel that comes later still is caught
           by the COMMIT itself (do_commitrollback). */
        if (replay_cancelled(clnt, clnt->thd->sqlthd)) {
            *cancelled = 1;
            if (!clnt->early_retry && item != LISTC_BOT(&osql->history->lst))
                clnt->early_retry = EARLY_ERR_CANCELLED;
        }
        osql->num_queries++;
    }

    // Notice that this won't be updated upon a successful replay
    // the history is cleared in `handle_sql_commitrollback` and
    // the current function returns early.
    osql->total_queries = osql->num_queries;

    return rc;
}

static int run_sql_query(struct sqlclntstate *clnt)
{
    clnt->osql.in_replay_nested = 1;
    sqlengine_work_appsock(clnt->thd, clnt);
    clnt->osql.in_replay_nested = 0;
    return 0;
}

static void srs_tran_replay_end(struct sqlclntstate *clnt, int rc, int dispatch_rc);

/* The parked txn's wait is over: put it back in the queue. */
static void srs_tran_redispatch_cb(int fd, short what, void *arg)
{
    struct sqlclntstate *clnt = arg;
    int rc = srs_tran_requeue(clnt);
    if (rc == 0)
        return;
    /* No worker owns the clnt any more, so finish it here as one would. The
       worker it last ran on has moved on; don't let signal_clnt_as_done touch it. */
    clnt_set_thd(clnt, NULL);
    srs_tran_replay_end(clnt, 0, rc);
    sqlengine_appsock_done(clnt);
}

/* Without a pause, every loser of a verify race retries at the same moment and
   collides again; a random pause spreads them out.  A one-off race is won on the
   next try or two, so the first gbl_verify_retry_count_before_backoff replays go
   straight back in the queue.  After that the txn is parked on a timer rather
   than sleeping on its worker, so the pool keeps serving other clients while
   it waits. */
static int srs_tran_redispatch(struct sqlclntstate *clnt)
{
    int max_ms = gbl_verify_retry_backoff_ms;
    int count_before = gbl_verify_retry_count_before_backoff;
    if (clnt->dist_timestamp > 0 && gbl_disttxn_random_retry_poll > 1) {
        /* Distributed txns wait 0 .. disttxn_random_retry_poll-1 ms before every
           replay, the first one included.  Setting the poll to 0 or 1 turns this
           off, and they back off like any other txn. */
        max_ms = gbl_disttxn_random_retry_poll - 1;
        count_before = 0;
    }
    if (max_ms <= 0 || clnt->verify_retries < count_before)
        return srs_tran_requeue(clnt);
    int ms = rand() % (max_ms + 1);
    struct timeval tv = {.tv_sec = ms / 1000, .tv_usec = (ms % 1000) * 1000};
    clnt_change_state(clnt, CONNECTION_RETRY_WAIT);
    /* the worker may age out while we wait; don't leave clnt pointing at its stack */
    struct sqlthdstate *thd = clnt->thd;
    clnt_set_thd(clnt, NULL);
    int rc = event_base_once(get_dispatch_event_base(), -1, EV_TIMEOUT, srs_tran_redispatch_cb, clnt, &tv);
    if (rc)
        clnt_set_thd(clnt, thd); /* not parked: this worker still finishes it */
    return rc;
}

int srs_tran_replay(struct sqlclntstate *clnt)
{
    osqlstate_t *osql = &clnt->osql;
    int rc = 0;

    /* The client left while this retry waited: nobody is left to hear the answer.
       notimeout keeps statements running after their client leaves, so retries keep going too. */
    if (!gbl_notimeouts && !osql->remote_committed && peer_dropped_connection(clnt)) {
        srs_tran_replay_end(clnt, 0, 0);
        return 0;
    }

    /* Cancelled while it waited.  The worker turned the cancel into stop_this_statement,
       but the replayed statements below would reset it, so honour it here. */
    if (replay_cancelled(clnt, clnt->thd->sqlthd)) {
        errstat_set_rcstrf(&osql->xerr, ERR_BLOCK_FAILED + ERR_VERIFY, "transaction cancelled during verify retries");
        srs_tran_replay_end(clnt, 0, 0);
        return 0;
    }

    // replay all the stmts
    int cancelled = 0;
    rc = srs_tran_replay_once(clnt, run_sql_query, &cancelled);
    /* Retries left over: tell the client the cancel ended them, not the last verify error.  This
       also covers a single statement with no COMMIT, which a cancel rolls back. */
    if (cancelled && osql->replay == OSQL_RETRY_DO)
        errstat_set_rcstrf(&osql->xerr, ERR_BLOCK_FAILED + ERR_VERIFY, "transaction cancelled during verify retries");

    /* A cancel during this replay ends the retries now, without waiting out the backoff.
       (A ucancel that came during the COMMIT is still pending in discard_this.) */
    int more = (rc == 0 && osql->replay == OSQL_RETRY_DO && clnt->verify_retries <= gbl_osql_verify_retries_max &&
                !cancelled && (!clnt->discard_this || osql->remote_committed));

    int dispatch_rc = 0;
    if (more) {
        dispatch_rc = srs_tran_redispatch(clnt);
        if (dispatch_rc == 0)
            return RC_INTERNAL_RETRY;
    }

    srs_tran_replay_end(clnt, rc, dispatch_rc);
    return rc;
}

static void srs_tran_replay_end(struct sqlclntstate *clnt, int rc, int dispatch_rc)
{
    osqlstate_t *osql = &clnt->osql;
    int replay_succeeded = (osql->replay == OSQL_RETRY_NONE && rc == 0);

    // Replay succeeded or there's an error and we need to stop replay

    if (clnt->verify_retries >= gbl_osql_verify_retries_max && osql->xerr.errval) {
        // Exhausted all retries
        logmsg(LOGMSG_ERROR, "transaction from pid %d on origin host %s failed %d times with verify errors\n",
               clnt->last_pid, clnt->origin, clnt->verify_retries);
    }
    if (rc && clnt->verify_retries < gbl_osql_verify_retries_max) {
        logmsg(LOGMSG_ERROR,
               "Uncommittable transaction %d retried %d times,  "
               "rc=%d [global retr=%lld] nq=%d tnq=%d\n",
               clnt->queryid, clnt->verify_retries, rc, gbl_verify_tran_replays, osql->num_queries,
               osql->total_queries);
    }

    /* Single point to surface a failure code to the client. */
    if (!replay_succeeded && !clnt->query_rc) {
        clnt->query_rc = osql->xerr.errval ? osql->xerr.errval : CDB2ERR_VERIFY_ERROR;
    }
    /* Still RETRY_DO means another retry was due but never ran. */
    if (osql->replay == OSQL_RETRY_DO)
        srs_tran_send_error(clnt, dispatch_rc);

    osql_set_replay(__FILE__, __LINE__, clnt, OSQL_RETRY_NONE);

    /* replayed, free the session */
    if (srs_tran_destroy(clnt)) {
        logmsg(LOGMSG_ERROR, "%s Fail to destroy transaction replay session\n", __func__);
    }

    clnt->done_cb = clnt->save_cb;
    clnt->save_cb = NULL;
    clnt->verify_retries = 0;
    /* The retries are over: a cancel left pending for them must not stop the next statement */
    clnt->discard_this = 0;
}
