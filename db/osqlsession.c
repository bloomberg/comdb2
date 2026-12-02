/*
   Copyright 2020 Bloomberg Finance L.P.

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

#include <strings.h>
#include <poll.h>
#include <util.h>
#include <ctrace.h>
#include <netinet/in.h>
#include "osqlsession.h"
#include "osqlcomm.h"
#include "osqlblockproc.h"
#include "osqlrepository.h"
#include "osqlcheckboard.h"
#include "comdb2uuid.h"
#include <net_types.h>

#include "debug_switches.h"
#include "comdb2_atomic.h"
#include "intern_strings.h"
#include "schemachange.h"

#include <uuid/uuid.h>
#include "str0.h"
#include "reqlog.h"

#include <disttxn.h>
#include <crc32c.h>

int gbl_max_sc_lists = 10000;

extern const char *get_tablename_from_rpl(int is_uuid, const char *rpl, int rpllen, int *tableversion);
extern const char *get_identity_from_rpl(int is_uuid, const char *rpl, int rpllen);

struct sess_impl {
    int clients; /* number of threads using the session */

    unsigned dispatched : 1; /* Set when session is dispatched to handle_buf */
    unsigned terminate : 1;  /* Set when this session is about to be terminated */

    pthread_mutex_t mtx; /* dispatched/terminate/clients protection */

    /* per (table, opcode) counts of what this transaction will apply, for
     * comdb2_transaction_ops; written by the reader and the block processor,
     * read by the systable collector. ops_table and last_op belong to the
     * reader alone, which receives the session's ops one at a time */
    pthread_mutex_t ops_lk;
    hash_t *op_counts;             /* osql_sess_op_count_t, keyed by table+opcode */
    const char *ops_table;         /* interned; table of the last OSQL_USEDB */
    osql_sess_op_count_t *last_op; /* count of the last op saved; never a fk one */
    char *identity;                /* from OSQL_IDENTITY; NULL if none arrived */
};

static void _destroy_session(osql_sess_t **psess);
static int handle_buf_sorese(osql_sess_t *psess);
static osql_sess_t *_osql_sess_create(osql_sess_t *sess, char *tzname, int type, unsigned long long rqid, uuid_t uuid,
                                      const char *host, int is_reorder_on, int is_final);

/**
 * Creates an sock osql session
 * Runs on master host when an initial sorese message is received
 * Returns created object if success, NULL otherwise
 *
 */
osql_sess_t *osql_sess_create(const char *sql, int sqlen, char *tzname, int type, unsigned long long rqid, uuid_t uuid,
                              const char *host, int is_reorder_on, int is_final)
{
    osql_sess_t *sess = NULL;

    /* alloc object */
    sess = (osql_sess_t *)calloc(
        sizeof(osql_sess_t) + sizeof(sess_impl_t) + sqlen + 1, 1);
    if (!sess) {
        logmsg(LOGMSG_ERROR, "%s:unable to allocate %zu bytes\n", __func__,
               sizeof(*sess));
        return NULL;
    }
    sess->impl = (sess_impl_t *)(sess + 1);
    sess->sql = (char *)(sess->impl + 1);
    strncpy0((char *)sess->sql, sql, sqlen + 1);

    return _osql_sess_create(sess, tzname, type, rqid, uuid, host, is_reorder_on, is_final);
}

/**
 * Terminates an in-use osql session (for which we could potentially
 * receive message from sql thread).
 * Returns 0 if success
 *
 * This function will remove from osql_repository_rem() if is_linked is set,
 * then wait till there are no more clients using this sess and only then
 * destroy obj
 *
 * NOTE:
 * - it is possible to inline clean a request on master bounce,
 *   which starts by unlinking the session first, and freeing bplog afterwards
 *
 * - if caller has already removed sess from osql repository, they should
 *   call this function with is_linked = 0; THIS IS DONE IF THE CALLER OWNS
 *   THE REPO LOCK ALREADY, TO PREVENT REPO_REM FROM LOCKING
 *
 */
int osql_sess_close(osql_sess_t **psess, int is_linked)
{
    osql_sess_t *sess = *psess;

    if (is_linked) {
        /* unlink the request so no more messages are received */
        int rc = osql_repository_rem(sess);
        if (rc) {
            logmsg(LOGMSG_USER,
                   "%s: %p failed to delete from repository, already cleanedup ex. osql_sess_try_terminate\n",
                   __func__, sess);
            return rc;
        }
    }

    while (ATOMIC_LOAD32(sess->impl->clients) > 0) {
        poll(NULL, 0, 10);
    }

    if (sess->tran)
        osql_bplog_close(&sess->tran);

    _destroy_session(psess);

    return 0;
}


static void _free_participants(osql_sess_t *sess)
{
    struct participant *p = NULL;
    while ((p = listc_rtl(&sess->participants))) {
        free(p->participant_name);
        free(p->participant_tier);
        free(p);
    }
}

/*
 * The 32-bit id comdb2_locks.client_id carries, so a lock joins back to the
 * session that took it. A hash, so the join is diagnostic, not exact.
 */
uint32_t osql_sess_client_id(unsigned long long rqid, uuid_t uuid)
{
    uint32_t id;

    if (rqid == OSQL_RQID_USE_UUID)
        id = crc32c((const uint8_t *)uuid, sizeof(uuid_t));
    else
        id = crc32c((const uint8_t *)&rqid, sizeof(rqid));
    return id ? id : 1; /* 0 means unknown on the lock */
}

/* Latch who is driving this write. Set-once: the collector reads it without the
 * session lock, so the pointer must not be replaced while the session lives. */
void osql_sess_set_clientinfo(osql_sess_t *sess, const char *taskname, int pid)
{
    if (taskname != NULL && sess->clnt_taskname == NULL)
        sess->clnt_taskname = strdup(taskname);
    sess->clnt_pid = pid;
}

/* Latch the statement being applied. Tracks the most recent, so a concurrent
 * collector can read a mix of two -- benign, the column is diagnostic. */
void osql_sess_set_fingerprint(osql_sess_t *sess, const unsigned char *fingerprint)
{
    memcpy(sess->fingerprint, fingerprint, sizeof(sess->fingerprint));
    sess->have_fingerprint = 1;
}

static void _destroy_schema_changes(osql_sess_t *sess);

static int _free_op_count(void *obj, void *arg)
{
    free(obj);
    return 0;
}

/* Called under ops_lk. Counts are bumped atomically: the reader also bumps
 * its last op's count without the lock. */
static osql_sess_op_count_t *_count_op(sess_impl_t *impl, const char *table, const char *opcode, int fk)
{
    osql_sess_op_count_t key = {.table = table, .opcode = opcode};
    osql_sess_op_count_t *c;

    if (!impl->op_counts)
        impl->op_counts = hash_init_o(offsetof(osql_sess_op_count_t, table), 2 * sizeof(const char *));
    c = hash_find(impl->op_counts, &key);
    if (!c) {
        c = calloc(1, sizeof(*c));
        c->table = table;
        c->opcode = opcode;
        c->fk = fk;
        hash_add(impl->op_counts, c);
    }
    ATOMIC_ADD64(c->count, 1);
    return c;
}

/* Count an op saved to the bplog, against the table of the last OSQL_USEDB */
static void _count_saved_op(osql_sess_t *sess, int type, void *data, int datalen)
{
    sess_impl_t *impl = sess->impl;
    const char *opcode = osql_reqtype_str(type);
    osql_sess_op_count_t *c = impl->last_op;

    /* A run of the same op skips the lock: the hash does not change, and a
     * count that is not a fk one lives as long as the session */
    if (c && c->table == impl->ops_table && c->opcode == opcode && type != OSQL_USEDB && type != OSQL_IDENTITY) {
        ATOMIC_ADD64(c->count, 1);
        return;
    }

    Pthread_mutex_lock(&impl->ops_lk);
    if (type == OSQL_USEDB) {
        const char *tblname =
            get_tablename_from_rpl(sess->rqid == OSQL_RQID_USE_UUID, data, datalen, NULL);
        impl->ops_table = tblname ? intern(tblname) : NULL;
    } else if (type == OSQL_IDENTITY) {
        const char *identity = get_identity_from_rpl(sess->rqid == OSQL_RQID_USE_UUID, data, datalen);
        if (identity) {
            free(impl->identity);
            impl->identity = strdup(identity);
        }
    }
    impl->last_op = _count_op(impl, impl->ops_table, opcode, 0);
    Pthread_mutex_unlock(&impl->ops_lk);
}

void osql_sess_count_fk_op(osql_sess_t *sess, const char *table, const char *opcode)
{
    if (!sess)
        return;
    const char *tbl = intern(table);
    Pthread_mutex_lock(&sess->impl->ops_lk);
    _count_op(sess->impl, tbl, opcode, 1);
    Pthread_mutex_unlock(&sess->impl->ops_lk);
}

static int _clear_fk_op_count(void *obj, void *arg)
{
    osql_sess_op_count_t *c = obj;
    if (c->fk) {
        hash_del(arg, c);
        free(c);
    }
    return 0;
}

void osql_sess_clear_fk_ops(osql_sess_t *sess)
{
    if (!sess)
        return;
    Pthread_mutex_lock(&sess->impl->ops_lk);
    if (sess->impl->op_counts)
        hash_for(sess->impl->op_counts, _clear_fk_op_count, sess->impl->op_counts);
    Pthread_mutex_unlock(&sess->impl->ops_lk);
}

char *osql_sess_identity_dup(osql_sess_t *sess)
{
    char *identity;
    Pthread_mutex_lock(&sess->impl->ops_lk);
    identity = sess->impl->identity ? strdup(sess->impl->identity) : NULL;
    Pthread_mutex_unlock(&sess->impl->ops_lk);
    return identity;
}

struct op_count_arg {
    osql_sess_t *sess;
    void *arg;
    int (*func)(osql_sess_t *, const char *, const osql_sess_op_count_t *, void *);
};

static int _op_count_cb(void *obj, void *arg)
{
    struct op_count_arg *a = arg;
    osql_sess_op_count_t *c = obj;
    /* the reader may be bumping the count without the lock */
    osql_sess_op_count_t snap = {.table = c->table, .opcode = c->opcode, .count = ATOMIC_LOAD64(c->count), .fk = c->fk};
    return a->func(a->sess, a->sess->impl->identity, &snap, a->arg);
}

void osql_sess_for_each_op_count(osql_sess_t *sess, void *arg,
                                 int (*func)(osql_sess_t *, const char *, const osql_sess_op_count_t *, void *))
{
    struct op_count_arg a = {.sess = sess, .arg = arg, .func = func};
    Pthread_mutex_lock(&sess->impl->ops_lk);
    if (sess->impl->op_counts)
        hash_for(sess->impl->op_counts, _op_count_cb, &a);
    Pthread_mutex_unlock(&sess->impl->ops_lk);
}

static void _destroy_session(osql_sess_t **psess)
{
    osql_sess_t *sess = *psess;

    _destroy_schema_changes(sess);

    free(sess->snap_info);

    Pthread_mutex_destroy(&sess->impl->mtx);
    Pthread_mutex_destroy(&sess->participant_lk);
    if (sess->impl->op_counts) {
        hash_for(sess->impl->op_counts, _free_op_count, NULL);
        hash_free(sess->impl->op_counts);
    }
    free(sess->impl->identity);
    Pthread_mutex_destroy(&sess->impl->ops_lk);
    if (sess->coordinator_dbname) {
        free(sess->coordinator_dbname);
        sess->coordinator_dbname = NULL;
    }
    if (sess->coordinator_tier) {
        free(sess->coordinator_tier);
        sess->coordinator_tier = NULL;
    }
    if (sess->coordinator_master) {
        free(sess->coordinator_master);
        sess->coordinator_master = NULL;
    }
    _free_participants(sess);
    if (sess->dist_txnid) {
        free(sess->dist_txnid);
        sess->dist_txnid = NULL;
    }
    if (sess->clnt_taskname) {
        free(sess->clnt_taskname);
        sess->clnt_taskname = NULL;
    }
#ifndef NDEBUG
      memset(sess, 0xdb, sizeof(osql_sess_t) + sizeof(sess_impl_t));
#endif
    free(sess); // sess->impl is freed thru this free

    *psess = NULL;
}

/**
 * Mark that the reader thread is working on this session
 *
 * Return error if session is dispatched; it is silently
 * ignored in implementations when redundant packets can
 * arrive
 */
int osql_sess_addclient(osql_sess_t *psess)
{
    sess_impl_t *sess = psess->impl;
    int rc = 0;

    Pthread_mutex_lock(&sess->mtx);
    if (sess->dispatched) {
        rc = -1;
    } else
        sess->clients += 1;
    Pthread_mutex_unlock(&sess->mtx);

    return rc;
}

/**
 * The reader_thread is done with updating the bplog
 * Return:
 *   0 if no emergency action needs to be taken
 *   1 if the session is marked terminated / caller might have to free
 *     the session
 *
 * NOTE: CALLING THIS UNDER REPOSITORY LOCK
 *
 * Since no termination can race (because of the lock), we can
 * check if the session is terminated.  If the session is terminated
 * the terminating thread skipped the session (since reader was working
 * on it).  The reader thread needs to free this session
 * If the session is not terminated, it can be dispatched if all bplog
 * was received, so we lit the flag (this will prevent any terminating
 * thread from touching it).
 *
 */
int osql_sess_remclient(osql_sess_t *psess)
{
    sess_impl_t *sess = psess->impl;
    int rc = 0;

    Pthread_mutex_lock(&sess->mtx);
    assert(sess->clients > 0);
    sess->clients -= 1;
    if (sess->terminate) {
        rc = 1;
    }
    Pthread_mutex_unlock(&sess->mtx);

    return rc;
}

/**
 * Return malloc-ed string:
 * sess_type rqid uuid local/remote host
 *
 */
char *osql_sess_info(osql_sess_t *sess)
{
    uuidstr_t us;
    char *ret = malloc(OSQL_SESS_INFO_LEN);

    if (ret) {
        snprintf(ret, OSQL_SESS_INFO_LEN, "%s, %llx %s %s%s",
                 osql_sorese_type_to_str(sess->type), sess->rqid,
                 comdb2uuidstr(sess->uuid, us),
                 sess->target_host == gbl_myhostname ? "REMOTE " : "LOCAL ",
                 sess->target_host);
    }
    return ret;
}

/**
 * Log query to the reqlog
 */
void osql_sess_reqlogquery(osql_sess_t *sess, struct reqlogger *reqlog)
{
    char *info = osql_sess_info(sess);
    reqlog_logf(
        reqlog, REQL_INFO,
        "%s time %dms queuetime=%dms \"%s\"\n",
        (info) ? info : "unknown", U2M(sess->sess_endus - sess->sess_startus),
        U2M(reqlog_get_queue_time(reqlog)), sess->sql ? sess->sql : "()");
    if (info)
        free(info);
}

extern int gbl_debug_disttxn_trace;

/* If the participant cluster keeps changing masters then its possible
 * that the coordinator signal will preceed the osql-stream.  We'll
 * fail this for now: the system will recover.  */
int osql_prepare(const char *dist_txnid, const char *coordinator_dbname, const char *coordinator_tier,
                 const char *coordinator_master)
{
    int dispatch = 0, rc;
    unsigned long long rqid;
    uuid_t uuid;

    if ((rc = osql_sanction_disttxn(dist_txnid, &rqid, &uuid, coordinator_dbname, coordinator_tier,
                                    coordinator_master)) == 0) {
        logmsg(LOGMSG_INFO, "%s: coordinator beat participant prepare dist-txn %s\n", __func__, dist_txnid);
        return 0;
    }
    if (rc < 0) {
        return -1;
    }

    osql_sess_t *sess = osql_repository_get(uuid);
    if (!sess) {
        uuidstr_t us;
        comdb2uuidstr(uuid, us);
        logmsg(LOGMSG_ERROR, "%s couldn't find session %llx %s\n", __func__, rqid, us);
        return -1;
    }
    Pthread_mutex_lock(&sess->participant_lk);
    if (coordinator_master == NULL) {
        abort();
    }
    sess->coordinator_dbname = strdup(coordinator_dbname);
    sess->coordinator_tier = strdup(coordinator_tier);
    sess->coordinator_master = strdup(coordinator_master);
    if (sess->is_participant && sess->is_done) {
        if (gbl_debug_disttxn_trace) {
            uuidstr_t us;
            logmsg(LOGMSG_USER, "%s dispatching %s uuid %s\n", __func__, dist_txnid, comdb2uuidstr(uuid, us));
        }
        dispatch = 1;
    } else {
        if (gbl_debug_disttxn_trace) {
            uuidstr_t us;
            logmsg(LOGMSG_USER, "%s sanctioning %s uuid %s\n", __func__, dist_txnid, comdb2uuidstr(uuid, us));
        }
        sess->is_sanctioned = 1;
    }
    Pthread_mutex_unlock(&sess->participant_lk);
    if (!dispatch) {
        int rc = osql_repository_put(sess);
        if (rc == 1) {
            /* session was marked terminated and not finished*/
            osql_sess_close(&sess, 1);
            return -1;
        }
        return 0;
    }
    return handle_buf_sorese(sess);
}

/* Coordinator asked participant to discard this session */
int osql_discard(const char *dist_txnid)
{
    int close = 0, rc;
    unsigned long long rqid;
    uuid_t uuid;

    if ((rc = osql_cancel_disttxn(dist_txnid, &rqid, &uuid)) == 0) {
        logmsg(LOGMSG_INFO, "%s: coordinator beat participant prepare dist-txn %s\n", __func__, dist_txnid);
        return 0;
    }

    osql_sess_t *sess = osql_repository_get(uuid);

    if (!sess) {
        uuidstr_t us;
        comdb2uuidstr(uuid, us);
        logmsg(LOGMSG_ERROR, "%s couldn't find session %llx %s\n", __func__, rqid, us);
        return -1;
    }
    Pthread_mutex_lock(&sess->participant_lk);
    if (sess->is_participant && sess->is_done) {
        close = 1;
    } else {
        sess->is_sanctioned = -1;
    }
    Pthread_mutex_unlock(&sess->participant_lk);
    rc = osql_repository_put(sess);
    if (close || rc == 1) {
        osql_sess_close(&sess, 1);
    }
    return 0;
}

// int osql_abort_prepared(unsigned long long rqid, uuid_t uuid)

/**
 * Handles a new op received for session "uuid"
 * It saves the packet in the local bplog
 * Return 0 if success
 * Set found if the session is found or not
 *
 */
int osql_sess_rcvop(uuid_t uuid, int type, void *data, int datalen, int *found)
{
    int rc = 0;
    int is_msg_done = 0;
    struct errstat *perr = NULL;


    /* get the session; dispatched sessions are ignored */
    osql_sess_t *sess = osql_repository_get(uuid);
    if (!sess) {
        /* in the current implementation we tolerate redundant ops from session
         * that have been already terminated--discard the packet in that case */
        *found = 0;
        return 0;
    }

    is_msg_done =
        osql_comm_is_done(sess, type, data, datalen, &perr, NULL) != 0;

    /* we have received an OSQL_XERR; replicant wants to abort the transaction;
       discard the session and be done */
    if (is_msg_done && perr) {
        if (debug_switch_test_sync_osql_cancel()) {
            /* We need a scenario where requests arrive faster than they're
               cancelled. This usually means the master is a lot busier than its
               replicants. It's hard to archieve in our docker environment, for
               all instances share resources of the physical host. Let's just
               add an artificial sleep here. */
            poll(NULL, 0, 1000);
        }
        goto failed_stream;
    }

    *found = 1;

    /* save op */
    rc = osql_bplog_saveop(sess, sess->tran, data, datalen, type);
    if (rc) {
        /* failed to save into bplog; discard and be done */
        goto failed_stream;
    }
    _count_saved_op(sess, type, data, datalen);
    int dispatch = 0;
    int cancel = 0;
    if (is_msg_done) {
        Pthread_mutex_lock(&sess->participant_lk);
        if (sess->is_participant && sess->is_sanctioned == 1) {
            if (gbl_debug_disttxn_trace) {
                logmsg(LOGMSG_USER, "%s setting dispatch to 1 on sanctioned participant\n", __func__);
            }
            dispatch = 1;
        } else if (sess->is_participant && sess->is_sanctioned == -1) {
            cancel = 1;
        } else {
            sess->is_done = 1;
        }
        Pthread_mutex_unlock(&sess->participant_lk);
    }

    /* release the session */
    if (!is_msg_done || (sess->is_participant && !dispatch)) {
        rc = osql_repository_put(sess);
        if (rc == 1 || cancel) {
            /* session was marked terminated and not finished*/
            osql_sess_close(&sess, 1);
        }
        return 0;
    }

    /* Handle 2pc protocol */
    if (sess->is_coordinator) {
        extern int gbl_debug_disttxn_trace;
        if (gbl_debug_disttxn_trace) {
            uuidstr_t us;
            logmsg(LOGMSG_USER, "DISTTXN %s %s collect_participants uuid=%s\n", __func__, sess->dist_txnid,
                   comdb2uuidstr(sess->uuid, us));
        }
        rc = collect_participants(sess->dist_txnid, &sess->participants, sess->scs.count > 0);
        if (rc) {
            rc = osql_repository_put(sess);
            goto failed_stream;
        }
    }

    /* IT WAS A DONE MESSAGE
       HERE IS THE DISPATCH */
    return handle_buf_sorese(sess);

failed_stream:
    if (is_msg_done && perr)
        osql_comm_signal_sqlthr_rc(sess->target_host, OSQL_RQID_USE_UUID, uuid, 0, &sess->xerr, NULL, 0);

    /* release the session */
    osql_repository_put(sess);

    logmsg(LOGMSG_DEBUG, "%s: cancelled transaction\n", __func__);
    osql_sess_close(&sess, 1);

    return rc;
}

int osql_sess_queryid(osql_sess_t *sess)
{
    return sess->queryid;
}

/**
 * Terminate a session if the session is not yet completed/dispatched
 * Return
 *    0 if session can be terminated by caller
 *    1 otherwise (if session was already dispatched)
 *
 * NOTE: this should be called under osql repository lock
 */
int osql_sess_try_terminate(osql_sess_t *psess, const char *host)
{
    sess_impl_t *sess = psess->impl;
    int keep_sess = 0;
    uuidstr_t us;

    if (host && host != psess->target_host)
        return 1;

    Pthread_mutex_lock(&sess->mtx);

    if (sess->dispatched) {
        keep_sess = 1;
        goto done;
    }

    sess->terminate = 1;

    /* NOTE: if there is at least a client, it will check the status
    before taking decrementing the client, and if "terminate" is lit
    it will free the session safely; otherwise, we have to free the
    session here, since there is no-one to free it afterwards */
    keep_sess = (sess->clients > 0);

done:
    logmsg(LOGMSG_INFO, "%s: rqid=%llx, uuid=%s %s\n", __func__, psess->rqid,
           comdb2uuidstr(psess->uuid, us),
           keep_sess ? "was already dispatched" : "can be cancelled");
    Pthread_mutex_unlock(&sess->mtx);

    return keep_sess;
}

/**
 * Dispatch the query
 * At this point the session has one client (this running reader_thread)
 * and it is unlocked; it cannot be closed.
 * Any thread trying to close this session will wait for client counter to
 * go to zero. Here we are locking the session and mark it dispatched,
 * before decrementing the client counter.  This way, any thread trying to close
 * it will get out of the busy loop, but skip the session because it is marked
 * dispatched
 *
 * Note:
 *   If the sesssion dispatch fails (queue full?), we need to send back retry
 *   error code to the source replicant
 *
 */
static int handle_buf_sorese(osql_sess_t *psess)
{
    sess_impl_t *sess = psess->impl;
    int debug;
    int rc = 0;
    uint8_t *p_buf = NULL;
    const uint8_t *p_buf_end = NULL;

    debug = debug_this_request(gbl_debug_until);
    if (gbl_who > 0 && gbl_debug) {
        debug = 1;
    }

    /* Disable heartbeats until we have been dispatched to a writer thread */
    if (psess->is_participant) {
        disable_heartbeats_before_dispatch(psess->dist_txnid);
    }

    Pthread_mutex_lock(&sess->mtx);
    /* NOTE: the session here has one client at least, so it will not be
    close; it might be terminanted but we allow to dispatch */
    sess->dispatched = 1;
    psess->sess_endus = comdb2_time_epochus();
    bzero(&psess->xerr, sizeof(psess->xerr));
    Pthread_mutex_unlock(&sess->mtx);

    /* session marked dispatched, any potential closer waiting on the client
    counter to go to zero will skip it;  we need to decrement client counter
    here so that block processor can close the session */

    osql_repository_put(psess);

    /* create the buffer now */
    /* construct a block transaction */
    if (osql_bplog_build_sorese_req(&p_buf, &p_buf_end, psess->sql,
                                    strlen(psess->sql) + 1, psess->tzname,
                                    psess->type, psess->rqid, psess->uuid)) {
        logmsg(LOGMSG_ERROR, "bug in code %s:%d", __func__, __LINE__);
        return rc;
    }

    rc = handle_buf_main(thedb, NULL, p_buf, p_buf_end, debug,
                         (char *)psess->target_host, 0, NULL, psess,
                         REQ_OFFLOAD, NULL, 0, 0, NULL);

    if (rc) {
        signal_replicant_error(psess->target_host, psess->rqid, psess->uuid,
                               ERR_NOMASTER, "failed tp dispatch, queue full");
        osql_sess_close(&psess, 1);
    }
    return rc;
}

static osql_sess_t *_osql_sess_create(osql_sess_t *sess, char *tzname, int type, unsigned long long rqid, uuid_t uuid,
                                      const char *host, int is_reorder_on, int is_final)
{
#ifdef TEST_QSQL_REQ
    uuidstr_t us;
    logmsg(LOGMSG_INFO, "%s: Opening request %llu %s\n", __func__, rqid,
           comdb2uuidstr(uuid, us));
#endif

#if DEBUG_REORDER
    uuidstr_t us;
    comdb2uuidstr(uuid, us);
    logmsg(LOGMSG_DEBUG, "%s:processing sql=%s sess=%p, uuid=%s\n", __func__,
           sql, sess, us);
#endif

    /* init sync fields */
    Pthread_mutex_init(&sess->impl->mtx, NULL);

    /* init participant mutex */
    Pthread_mutex_init(&sess->participant_lk, NULL);

    Pthread_mutex_init(&sess->impl->ops_lk, NULL);

    sess->rqid = rqid;
    comdb2uuidcpy(sess->uuid, uuid);
    sess->client_id = osql_sess_client_id(rqid, uuid);
    sess->type = type;
    sess->target_host = intern(host);
    sess->sess_startus = comdb2_time_epochus();
    // hi! when using bit-fields make sure assigned value is not out of range
    sess->is_reorder_on = !!is_reorder_on; // Convert non-zero -> 1
    sess->is_final = !!is_final;
    if (tzname)
        strncpy0(sess->tzname, tzname, sizeof(sess->tzname));

    listc_init(&sess->participants, offsetof(struct participant, linkv));
    sess->impl->clients = 1;

    /* create bplog so we can collect ops from sql thread */
    sess->tran = osql_bplog_create(sess->rqid == OSQL_RQID_USE_UUID, sess->is_reorder_on);
    if (!sess->tran) {
        logmsg(LOGMSG_ERROR, "%s Unable to create new bplog\n", __func__);
        _destroy_session(&sess);
    }

    return sess;
}

#include "schemachange.h"
int osql_sess_save_sc(osql_sess_t *sess, char *rpl, int rplen)
{
    struct schema_change_type *sc;

    if (!sess->scs.count)
        listc_init(&sess->scs, offsetof(struct schema_change_type, scs_lnk));

    sc = osqlcomm_get_schemachange(rpl, rplen);
    if (!sc) {
        logmsg(LOGMSG_ERROR, "%s:%d failed to read schema change object\n",
                __func__, __LINE__);
        return -1;
    }

    logmsg(LOGMSG_DEBUG, "saving schema change for '%s' kind %s tableversion %d\n",
           sc->tablename, schema_change_kind(sc), sc->usedbtablevers);

    listc_abl(&sess->scs, sc);

    return 0;
}

static void _destroy_schema_changes(osql_sess_t *sess)
{
    struct schema_change_type *sc = NULL, *tmp = NULL;

    LISTC_FOR_EACH_SAFE(&sess->scs, sc, tmp, scs_lnk) {
        listc_rfl(&sess->scs, sc);
        free_schema_change_type(sc);
    }
}

static int _write_sc_list(sc_list_t *scl)
{
    int rc = 0;
    int payload_len = scl->offsets[0] + scl->ser_scs_len + osqlcomm_scl_2pc_size(scl);
    char *payload = malloc(payload_len);
    if (!payload) {
        logmsg(LOGMSG_ERROR, "%s oom\n", __func__);
        rc = -1;
        goto done;
    }

    uint8_t *p_buf = (uint8_t*)payload;
    uint8_t *p_buf_end = p_buf + payload_len;

    p_buf = osqlcomm_scl_put(scl, p_buf, p_buf_end);
    if (!p_buf) {
        logmsg(LOGMSG_ERROR, "%s failed to serialize sc list\n", __func__);
        rc = -1;
        goto done;
    }

    uint8_t key[sizeof(int) + sizeof(scl->uuid)];

    osqlcomm_scl_put_key(scl, key, key + sizeof(key));

    int bdberr = 0;
    rc = bdb_llmeta_set_schema_change_list(NULL, (char*)key, sizeof(key),
                                           payload, payload_len, &bdberr);
    if (rc) {
        logmsg(LOGMSG_ERROR, "%s failed to write sc list rc %d bdberr %d\n",
               __func__, rc, bdberr);
        rc = -1;
    }
done:
    free(payload);
    return rc;
}

int osql_delete_sc_list_int(uuid_t uuid, tran_type *trans, const char *c, int l)
{
    sc_list_t scl = {0};

    comdb2uuidcpy(scl.uuid, uuid);

    uuidstr_t us;
    comdb2uuidstr(uuid, us);

    logmsg(LOGMSG_INFO, "%s deleting sclist uuid %s %s:%d\n", __func__, us, c, l);

    int rc = 0;
    uint8_t key[sizeof(int) + sizeof(uuid_t)];

    osqlcomm_scl_put_key(&scl, key, key + sizeof(key));

    int bdberr = 0;
    rc = bdb_llmeta_set_schema_change_list(trans, (char*)key, sizeof(key),
                                           NULL, 0, &bdberr);
    if (rc) {
        logmsg(LOGMSG_ERROR, "%s uuid %s failed to delete sc list rc %d bdberr %d\n",
               __func__, us, rc, bdberr);
        rc = -1;
    }
    return rc;
}

int osql_sess_save_sc_list(osql_sess_t *sess)
{
    sc_list_t scl = {0};
    int rc = 0;

    if (sess->scs.count == 0)
        return 0;

    /* always save a 2pc schema change, for its resume */
    int dist = sess->dist_txnid && (sess->is_coordinator || sess->is_participant);

    if (!gbl_multitable_ddl && !dist)
        return 0;

    rc = sc_list_create(&scl, &sess->scs, sess->uuid);
    if (rc) {
        logmsg(LOGMSG_ERROR, "%s: failed to create sc_list\n",
               __func__);
        goto done;
    }

    /* a resumed coordinator needs no participant list: it aborts, and participants ask it */
    if (dist && sc_list_2pc_create(&scl, sess->is_coordinator, sess->dist_txnid, sess->coordinator_dbname,
                                   sess->coordinator_tier)) {
        errstat_set_rcstrf(&sess->xerr, rc = ERR_SC, "failed to save 2pc schema change %s", sess->dist_txnid);
        logmsg(LOGMSG_ERROR, "%s: failed to add 2pc configuration for %s\n", __func__, sess->dist_txnid);
        goto done;
    }

    /* check if too many scl-s */
    int bdberr = 0;
    int num_scl = bdb_llmeta_get_num_sc_lists(NULL, &bdberr);
    if (num_scl < 0 || bdberr) {
        errstat_set_rcstrf(&sess->xerr, rc = ERR_SC, "failed to count scl %d", bdberr);
        logmsg(LOGMSG_ERROR, "%s: failed to count sc_lists rc %d bdberr %d\n", __func__, rc, bdberr);
        goto done;
    }
    if (num_scl >= gbl_max_sc_lists) {
        errstat_set_rcstrf(&sess->xerr, rc = ERR_SC, "too many sc lists objects %d >= %d", num_scl, gbl_max_sc_lists);
        logmsg(LOGMSG_ERROR, "%s: too many sc lists objects %d >= %d\n", __func__, num_scl, gbl_max_sc_lists);
        goto done;
    }

    rc = _write_sc_list(&scl);

done:
    sc_list_free(&scl);
    return rc;
}

/* mark the 2pc sc_list of uuid may_vote (and voted); no prepared txn may hold the sc_list */
int osql_sc_list_mark(uuid_t uuid, int voted)
{
    sc_list_t scl = {0};
    int rc = sc_list_2pc_get(uuid, NULL, &scl);
    if (rc == 0) {
        scl.dist->may_vote = 1;
        if (voted)
            scl.dist->voted = 1;
        rc = _write_sc_list(&scl);
    }
    sc_list_free(&scl);
    if (rc) {
        uuidstr_t us;
        logmsg(LOGMSG_ERROR, "%s: failed to mark 2pc sc list %s%s\n", __func__, comdb2uuidstr(uuid, us),
               voted ? " voted" : "");
    }
    return rc;
}
