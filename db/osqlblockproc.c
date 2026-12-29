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

/**
 *
 * Osql Interface with Block Processor
 *
 * Each sql transaction creates a logical list of writes, a.k.a. bplog,
 * that is send and accumulated on the master in a session
 * Once the last bplog message is received, the bplog can be passed to
 * a block processor that runs the actual transaction
 *
 */
#include <stdio.h>
#include <sys/types.h>
#include <sys/stat.h>
#include <fcntl.h>
#include <pthread.h>
#include <limits.h>
#include <strings.h>
#include <poll.h>
#include <str0.h>
#include <epochlib.h>
#include <plhash_glue.h>
#include <assert.h>
#include <unistd.h>
#include <uuid/uuid.h>

#include "comdb2.h"
#include "osqlblockproc.h"
#include "block_internal.h"
#include "osqlsession.h"
#include "osqlcomm.h"
#include "sqloffload.h"
#include "comdb2uuid.h"
#include "logmsg.h"
#include "reqlog.h"
#include "time_accounting.h"
#include "ctrace.h"
#include "intern_strings.h"
#include "sc_global.h"
#include "sc_logic.h"
#include "sc_schema.h"
#include "gettimeofday_ms.h"
#include "eventlog.h"
#include <disttxn.h>
#include "memory_sync.h"

extern int gbl_reorder_idx_writes;
extern uint32_t gbl_max_time_per_txn_ms;

struct blocksql_tran {
    pthread_mutex_t store_mtx; /* mutex for db access - those are non-env dbs */
    struct temp_table *db_ins; /* keeps the list of INSERT ops for a session */
    struct temp_table *db;     /* keeps the list of all OTHER ops */

    pthread_mutex_t mtx;

    int seq; /* counting ops saved */
    int is_uuid;

    /* selectv caches */
    int is_selectv_wl_upd;
    hash_t *selectv_genids;
    int tableversion;

    /* reorder */
    int is_reorder_on;
    char *tablename; /* remember tablename in saveop for reordering */
    uint16_t tbl_idx;
    unsigned long long last_genid; /* remember updrec/insrec genid for qblobs */
    unsigned long long
        ins_seq;      /* remember key seq for inserts into ins tmptbl */
    int last_is_ins; /* 1 if processing INSERT, 0 for any other oql type */

    /* prefetch */
    struct dbtable *last_db;
};

typedef struct oplog_key {
    uint16_t tbl_idx;
    uint8_t stripe;
    unsigned long long genid;
    uint8_t is_rec; // 1 for record because it needs to go after blobs
    uint32_t seq;   // record and blob will share the same seq
} oplog_key_t;

typedef struct {
    char *tablename;
    unsigned long long genid;
    int tableversion;
    int get_writelock;
} selectv_genid_t;

int gbl_selectv_writelock_on_update = 1;

static int apply_changes(struct ireq *iq, blocksql_tran_t *tran, void *iq_tran,
                         int *nops, struct block_err *err,
                         int (*func)(struct ireq *, uuid_t, void *, char **,
                                     int, int *, int **,
                                     blob_buffer_t blobs[MAXBLOBS], int,
                                     struct block_err *, int *));
static int req2blockop(int reqtype);
extern const char *get_tablename_from_rpl(int is_uuid, const char *rpl,
                                          int rpllen, int *tableversion);

void get_dist_txnid_from_dist_txn_rpl(int is_uuid, char *rpl, int rplen, char **dist_txnid, int64_t *timestamp);
void get_dist_txnid_from_prepare_rpl(int is_uuid, char *rpl, int rplen, char **dist_txnid, int64_t *timestamp);

void get_participant_from_rpl(int is_uuid, char *rpl, int rplen, char **participant_name, char **participant_tier);

extern void live_sc_off(struct dbtable *db);

#define CMP_KEY_MEMBER(k1, k2, var)                                            \
    if (k1->var < k2->var) {                                                   \
        return -1;                                                             \
    }                                                                          \
    if (k1->var > k2->var) {                                                   \
        return 1;                                                              \
    }

/**
 * The bplog key-compare function - required because memcmp changes
 * the order of temp_table_next on little-endian machines.
 *
 * key will compare by rqid, uuid, table, stripe, genid, is_rec, then sequence
 */
int osql_bplog_key_cmp(void *usermem, int key1len, const void *key1,
                       int key2len, const void *key2)
{
    assert(sizeof(oplog_key_t) == key1len);
    assert(sizeof(oplog_key_t) == key2len);

#ifdef _SUN_SOURCE
    oplog_key_t t1, t2;
    memcpy(&t1, key1, key1len);
    memcpy(&t2, key2, key2len);
    oplog_key_t *k1 = &t1;
    oplog_key_t *k2 = &t2;
#else
    oplog_key_t *k1 = (oplog_key_t *)key1;
    oplog_key_t *k2 = (oplog_key_t *)key2;
#endif

    CMP_KEY_MEMBER(k1, k2, tbl_idx);
    CMP_KEY_MEMBER(k1, k2, stripe);

    // need to sort by genid correctly
    int cmp = bdb_cmp_genids(k1->genid, k2->genid);
    if (cmp)
        return cmp;

    CMP_KEY_MEMBER(k1, k2, is_rec);
    CMP_KEY_MEMBER(k1, k2, seq);

    return 0;
}

static int osql_bplog_instbl_key_cmp(void *usermem, int key1len,
                                     const void *key1, int key2len,
                                     const void *key2)
{
    assert(sizeof(oplog_key_t) == key1len);
    assert(sizeof(oplog_key_t) == key2len);

#ifdef _SUN_SOURCE
    oplog_key_t t1, t2;
    memcpy(&t1, key1, key1len);
    memcpy(&t2, key2, key2len);
    oplog_key_t *k1 = &t1;
    oplog_key_t *k2 = &t2;
#else
    oplog_key_t *k1 = (oplog_key_t *)key1;
    oplog_key_t *k2 = (oplog_key_t *)key2;
#endif

    CMP_KEY_MEMBER(k1, k2, tbl_idx);
    CMP_KEY_MEMBER(k1, k2, stripe);
    CMP_KEY_MEMBER(k1, k2, genid); // in this case genid is just a counter
    CMP_KEY_MEMBER(k1, k2, is_rec);
    CMP_KEY_MEMBER(k1, k2, seq);
    return 0;
}

/**
 * Adds the current session
 * If there is no bplog created, it creates one.
 * Returns 0 if success.
 *
 */
blocksql_tran_t *osql_bplog_create(int is_uuid, int is_reorder)
{

    blocksql_tran_t *tran = NULL;
    int bdberr = 0;

    tran = calloc(sizeof(blocksql_tran_t), 1);
    if (!tran) {
        logmsg(LOGMSG_ERROR, "%s: error allocating %zu bytes\n", __func__,
               sizeof(blocksql_tran_t));
        return NULL;
    }

    tran->is_uuid = is_uuid;
    Pthread_mutex_init(&tran->store_mtx, NULL);
    tran->tbl_idx = USHRT_MAX; /* Mark as uninitialized until USEDB */

    /* init temporary table and cursor */
    tran->db = bdb_temp_array_create(thedb->bdb_env, &bdberr);
    if (!tran->db || bdberr) {
        logmsg(LOGMSG_ERROR, "%s: failed to create temp table bdberr=%d\n",
               __func__, bdberr);
        free(tran);
        return NULL;
    }

    bdb_temp_table_set_cmp_func(tran->db, osql_bplog_key_cmp);

    tran->is_reorder_on = is_reorder;
    if (tran->is_reorder_on) {
        tran->db_ins = bdb_temp_array_create(thedb->bdb_env, &bdberr);
        if (!tran->db_ins) {
            // We can stll work without a INS table
            logmsg(LOGMSG_ERROR,
                   "%s: failed to create temp table for INS bdberr=%d\n",
                   __func__, bdberr);
        } else
            bdb_temp_table_set_cmp_func(tran->db_ins,
                                        osql_bplog_instbl_key_cmp);
    }

    tran->is_selectv_wl_upd = gbl_selectv_writelock_on_update;
    if (tran->is_selectv_wl_upd)
        tran->selectv_genids =
            hash_init(offsetof(selectv_genid_t, get_writelock));

    return tran;
}

typedef struct {
    struct ireq *iq;
    void *trans;
    struct block_err *err;
} ckgenid_state_t;

static int pselectv_callback(void *arg, const char *tablename, int tableversion,
                             unsigned long long genid)
{
    ckgenid_state_t *cgstate = (ckgenid_state_t *)arg;
    struct ireq *iq = cgstate->iq;
    void *trans = cgstate->trans;
    struct block_err *err = cgstate->err;
    int rc, bdberr = 0;

    if ((rc = bdb_lock_tablename_read(thedb->bdb_env, tablename, trans)) != 0) {
        if (rc == BDBERR_DEADLOCK) {
            if (iq->debug)
                reqprintf(iq, "LOCK TABLE READ DEADLOCK");
            return RC_INTERNAL_RETRY;
        } else if (rc) {
            if (iq->debug)
                reqprintf(iq, "LOCK TABLE READ ERROR: %d", rc);
            return ERR_INTERNAL;
        }
    }

    if ((rc = osql_set_usedb(iq, tablename, tableversion, 0, err)) != 0) {
        return rc;
    }

    if ((rc = ix_check_genid_wl(iq, trans, genid, &bdberr)) != 0) {
        if (rc != 1) {
            unsigned long long lclgenid = bdb_genid_to_host_order(genid);
            if ((bdberr == 0 && rc == 0) || (bdberr == IX_PASTEOF && rc == -1) || (bdberr == IX_EMPTY && rc == -1)) {
                err->ixnum = -1;
                err->errcode = ERR_CONSTR;
                ctrace("constraints error, no genid %llx (%llu)\n", lclgenid,
                       lclgenid);
                reqerrstr(iq, COMDB2_CSTRT_RC_INVL_REC,
                          "constraints error, no genid");
                return ERR_CONSTR;
            }

            if (bdberr != RC_INTERNAL_RETRY) {
                reqerrstr(iq, COMDB2_DEL_RC_INVL_KEY,
                          "unable to find genid =%llx rc=%d", lclgenid, bdberr);
            }

            return bdberr;
        }
    }
    return 0;
}

typedef struct {
    int (*wr_sv)(void *, const char *tablename, int tableversion,
                 unsigned long long genid);
    void *arg;
} sv_hf_args;

static int process_selectv(void *obj, void *arg)
{
    sv_hf_args *hf_args = (sv_hf_args *)arg;
    selectv_genid_t *sgenid = (selectv_genid_t *)obj;
    if (sgenid->get_writelock) {
        return (*hf_args->wr_sv)(hf_args->arg, sgenid->tablename,
                                 sgenid->tableversion, sgenid->genid);
    }
    return 0;
}

static int osql_process_selectv(blocksql_tran_t *tran,
                                int (*wr_sv)(void *arg, const char *tablename,
                                             int tableversion,
                                             unsigned long long genid),
                                void *wr_selv_arg)
{
    sv_hf_args hf_args = {.wr_sv = wr_sv, .arg = wr_selv_arg};
    if (!tran->is_selectv_wl_upd)
        return 0;
    return hash_for(tran->selectv_genids, process_selectv, &hf_args);
}

/**
 * Wait for all pending osql sessions of this transaction to finish
 * Once all finished ok, we apply all the changes
 */
int osql_bplog_commit(struct ireq *iq, void *iq_trans, int *nops,
                      struct block_err *err)
{
    blocksql_tran_t *tran = iq->sorese->tran;
    ckgenid_state_t cgstate = {.iq = iq, .trans = iq_trans, .err = err};
    int rc;

    /* Pre-process selectv's, getting a writelock on rows that are later updated
     */
    if ((rc = osql_process_selectv(tran, pselectv_callback, &cgstate)) != 0) {
        iq->timings.req_applied = osql_log_time();
        return rc;
    }

    /* apply changes */
    rc = apply_changes(iq, tran, iq_trans, nops, err, osql_process_packet);

    iq->timings.req_applied = osql_log_time();

    return rc;
}

char *osql_sorese_type_to_str(int stype)
{
    char *rtn = "UNKNOWN";

    switch (stype) {
    case 0:
        rtn = "BLOCKSQL";
        break;
    case OSQL_SOCK_REQ:
        rtn = "SOCKSQL";
        break;
    case OSQL_RECOM_REQ:
        rtn = "RECOM";
        break;
    case OSQL_SNAPISOL_REQ:
        rtn = "SNAPISOL";
        break;
    case OSQL_SERIAL_REQ:
        rtn = "SERIAL";
        break;
    }

    return rtn;
}

static int free_selectv_genids(void *obj, void *arg)
{
    free(obj);
    return 0;
}

/**
 * Free the bplog
 */
void osql_bplog_close(blocksql_tran_t **ptran)
{
    blocksql_tran_t *tran = *ptran;
    int rc = 0;
    int bdberr = 0;

    *ptran = NULL;

    /* code ensures that only one thread will run this code
    (reader 1, terminator 2, or blockproc 3)*/
    if (tran->is_selectv_wl_upd) {
        hash_for(tran->selectv_genids, free_selectv_genids, NULL);
        hash_clear(tran->selectv_genids);
        hash_free(tran->selectv_genids);
    }

    Pthread_mutex_destroy(&tran->store_mtx);

    rc = bdb_temp_table_close(thedb->bdb_env, tran->db, &bdberr);
    if (rc != 0) {
        logmsg(LOGMSG_ERROR, "%s: failed close table rc=%d bdberr=%d\n",
               __func__, rc, bdberr);
    }

    if (tran->db_ins) {
        rc = bdb_temp_table_close(thedb->bdb_env, tran->db_ins, &bdberr);
        if (rc != 0) {
            logmsg(LOGMSG_ERROR, "%s: failed close ins table rc=%d bdberr=%d\n",
                   __func__, rc, bdberr);
        }
    }

    free(tran);
}

static int setup_reorder_key(blocksql_tran_t *tran, int type, osql_sess_t *sess, unsigned long long rqid, char *rpl,
                             int rpllen, oplog_key_t *key)
{
    char *tablename = tran->tablename;

    /* Validate that USEDB has been called before row operations */
    switch (type) {
    case OSQL_RECGENID:
    case OSQL_UPDATE:
    case OSQL_DELETE:
    case OSQL_UPDREC:
    case OSQL_DELREC:
    case OSQL_INSERT:
    case OSQL_INSREC:
    case OSQL_QBLOB:
    case OSQL_DELIDX:
    case OSQL_INSIDX:
    case OSQL_UPDCOLS:
        if (tran->tbl_idx == USHRT_MAX) {
            logmsg(LOGMSG_ERROR, "%s: row operation %d (%s) received before OSQL_USEDB\n", __func__, type,
                   osql_reqtype_str(type));
            return -1;
        }
        break;
    default:
        break;
    }

    key->tbl_idx = USHRT_MAX;
    switch (type) {
    case OSQL_USEDB: {
        /* usedb is always called prior to any other osql event */
        if (tablename && !is_tablename_queue(tablename)) {
            tran->tbl_idx = get_dbtable_idx_by_name(tablename) + 1;
            key->tbl_idx = tran->tbl_idx;

#if DEBUG_REORDER
            logmsg(LOGMSG_DEBUG, "REORDER: tablename='%s' idx=%d\n",
                   sess->tablename, tran->tbl_idx);
#endif
        }
        break;
    }
    case OSQL_RECGENID:
    case OSQL_UPDATE:
    case OSQL_DELETE:
    case OSQL_UPDREC:
    case OSQL_DELREC:
    case OSQL_INSERT:
    case OSQL_INSREC: {
        unsigned long long genid = 0;
        if (type == OSQL_INSERT || type == OSQL_INSREC) {
            genid = ++tran->ins_seq;
#if DEBUG_REORDER
            logmsg(LOGMSG_DEBUG, "REORDER: INS genid (seq) 0x%llx\n", genid);
#endif
        } else {
            const char *p_buf = rpl + OSQLCOMM_UUID_RPL_TYPE_LEN;
            if (!buf_no_net_get(&genid, sizeof(genid), p_buf, rpl + rpllen)) {
                logmsg(LOGMSG_ERROR, "%s: truncated type %d, rpllen %d\n", __func__, type, rpllen);
                return ERR_BADREQ;
            }
#if DEBUG_REORDER
            logmsg(LOGMSG_DEBUG, "REORDER: Received genid 0x%llx\n", genid);
#endif
        }
        tran->last_genid = genid;
        key->is_rec = 1;
    } /* FALL THROUGH TO NEXT CASE */
    case OSQL_QBLOB:
    case OSQL_DELIDX:
    case OSQL_INSIDX:
    case OSQL_UPDCOLS: {
        key->tbl_idx = tran->tbl_idx;
        key->genid = tran->last_genid;
        /* NB: this stripe is only used for ordering, NOT for inserting */
        key->stripe = get_dtafile_from_genid(key->genid);
        assert(key->stripe >= 0);
        break;
    }
    /* This doesn't touch btrees and should be processed first */
    case OSQL_SERIAL:
    case OSQL_SELECTV:
        key->tbl_idx = 0;
        key->genid = 0;
        key->stripe = 0;
        key->is_rec = 0;
        break;
    default:
        break;
    }

    switch (type) {
    case OSQL_QBLOB:
    case OSQL_DELIDX:
    case OSQL_INSIDX:
    case OSQL_UPDCOLS:
        break; /* keep last_is_ins as is */
    case OSQL_UPDATE:
    case OSQL_DELETE:
    case OSQL_UPDREC:
    case OSQL_DELREC:
        tran->last_is_ins = 0;
        sess->tran_rows++;
        break;
    case OSQL_INSERT:
    case OSQL_INSREC:
        tran->last_is_ins = 1;
        sess->tran_rows++;
        break;
    default:
        tran->last_is_ins = 0;
        break;
    }
    return 0;
}

static void osql_cache_selectv(blocksql_tran_t *tran, char *rpl, int rpllen, int type);

static void sess_save_participant(osql_sess_t *sess, int is_uuid, char *rpl, int rplen)
{
    struct participant *p = calloc(sizeof(*p), 1), *chk;
    get_participant_from_rpl(is_uuid, rpl, rplen, &p->participant_name, &p->participant_tier);

    LISTC_FOR_EACH(&sess->participants, chk, linkv)
    {
        if (!strcmp(chk->participant_name, p->participant_name) &&
            !strcmp(chk->participant_tier, p->participant_tier)) {
            logmsg(LOGMSG_FATAL, "%s/%s participant %s already on list??\n", __func__, p->participant_name,
                   p->participant_tier);
            abort();
        }
    }
    listc_atl(&sess->participants, p);
}

static int _pre_process_saveop(osql_sess_t *sess, blocksql_tran_t *tran,
                                char *rpl, int rplen, int type)
{
    int rc = 0;
    switch (type) {
    case OSQL_SCHEMACHANGE:
        rc = osql_sess_save_sc(sess, rpl, rplen);
        break;
    case OSQL_USEDB:
        if (tran->is_selectv_wl_upd || tran->is_reorder_on) {
            int tableversion = 0;
            const char *tblname = get_tablename_from_rpl(tran->is_uuid, rpl, rplen, &tableversion);
            if (!tblname) { // table or queue name
                logmsg(LOGMSG_ERROR, "%s: malformed OSQL_USEDB, rplen %d\n", __func__, rplen);
                return ERR_BADREQ;
            }
            tran->tablename = intern(tblname);
            tran->tableversion = tableversion;
        }
        break;
    case OSQL_BPFUNC:
        if (need_views_lock(rpl, rplen, tran->is_uuid) == 1) {
            sess->is_tptlock = 1;
        }
        break;
    case OSQL_PREPARE:
        get_dist_txnid_from_prepare_rpl(tran->is_uuid, rpl, rplen, &sess->dist_txnid, &sess->dist_timestamp);
        assert(sess->dist_timestamp > 0);
        Pthread_mutex_lock(&sess->participant_lk);
        sess->is_participant = 1;
        sess->is_sanctioned = osql_register_disttxn(sess->dist_txnid, sess->rqid, sess->uuid, &sess->coordinator_dbname,
                                                    &sess->coordinator_tier, &sess->coordinator_master);
        Pthread_mutex_unlock(&sess->participant_lk);
        break;
    case OSQL_DIST_TXNID:
        get_dist_txnid_from_dist_txn_rpl(tran->is_uuid, rpl, rplen, &sess->dist_txnid, &sess->dist_timestamp);
        assert(sess->dist_timestamp > 0);
        sess->is_coordinator = 1;
        extern int gbl_debug_disttxn_trace;
        if (gbl_debug_disttxn_trace) {
            uuidstr_t us;
            logmsg(LOGMSG_USER, "DISTTXN %s %s new coordinator from %s uuid=%s\n", __func__, sess->dist_txnid,
                   sess->target_host ? sess->target_host : "(nohost)", comdb2uuidstr(sess->uuid, us));
        }
        break;
    case OSQL_PARTICIPANT:
        sess_save_participant(sess, tran->is_uuid, rpl, rplen);
        break;
    }

    if (tran->is_selectv_wl_upd) {
        /* osql_cache_selectv accesses tran->tablename; guard against row ops
         * arriving before OSQL_USEDB has set it. */
        switch (type) {
        case OSQL_UPDATE:
        case OSQL_DELETE:
        case OSQL_UPDREC:
        case OSQL_DELREC:
        case OSQL_RECGENID:
            if (tran->tablename == NULL) {
                logmsg(LOGMSG_ERROR, "%s: row operation %d (%s) received before OSQL_USEDB\n", __func__, type,
                       osql_reqtype_str(type));
                return -1;
            }
            break;
        default:
            break;
        }
        osql_cache_selectv(tran, rpl, rplen, type);
    }
    return rc;
}

#if DEBUG_REORDER
#define DEBUG_PRINT_TMPBL_SAVING()                                             \
    uuidstr_t mus;                                                             \
    comdb2uuidstr(uuid, mus);                                                  \
    logmsg(                                                                    \
        LOGMSG_DEBUG,                                                          \
        "%p:%s: rqid=%llx uuid=%s REORDER: SAVING %s tp=%d(%s), tbl_idx=%d,"   \
        "stripe=%d, genid=0x%llx, seq=%d, is_rec=%d\n",                        \
        (void *)pthread_self(), __func__, rqid, mus,                           \
        (tmptbl == tran->db_ins ? "(INS) " : " "), type,                       \
        osql_reqtype_str(type), key.tbl_idx, key.stripe, key.genid, key.seq,   \
        key.is_rec);

#else
#define DEBUG_PRINT_TMPBL_SAVING()
#endif

/**
 * Inserts the op in the iq oplog
 * If sql processing is local, this is called by sqlthread
 * If sql processing is remote, this is called by reader_thread for the offload
 *node
 * Returns 0 if success
 *
 */
int osql_bplog_saveop(osql_sess_t *sess, blocksql_tran_t *tran, char *rpl,
                      int rplen, int type)
{
    int rc = 0;
    oplog_key_t key = {0};
    int bdberr;

#if DEBUG_REORDER
    logmsg(LOGMSG_DEBUG, "REORDER: saving for sess %p\n", sess);
    uuidstr_t us;
    comdb2uuidstr(sess->uuid, us);
    DEBUGMSG("uuid=%s type=%d (%s) seq=%lld\n", us, type, osql_reqtype_str(type), tran->seq);
#endif

    rc = _pre_process_saveop(sess, tran, rpl, rplen, type);
    if (rc) {
        logmsg(LOGMSG_ERROR, "%s: fail to preprocess oplog seq=%u rc=%d\n",
               __func__, tran->seq, rc);
        return rc;
    }

    key.seq = tran->seq;

    /* add the op into the temporary table */
    Pthread_mutex_lock(&tran->store_mtx);

    struct temp_table *tmptbl = tran->db;
    if (tran->is_reorder_on) {
        rc = setup_reorder_key(tran, type, sess, sess->rqid, rpl, rplen, &key);
        if (rc != 0) {
            Pthread_mutex_unlock(&tran->store_mtx);
            logmsg(LOGMSG_ERROR, "%s: setup_reorder_key failed for type=%d (%s) seq=%u\n", __func__, type,
                   osql_reqtype_str(type), tran->seq);
            return rc;
        }
        if (tran->last_is_ins && tran->db_ins) { // insert into ins temp table
            tmptbl = tran->db_ins;
        }
    }

    DEBUG_PRINT_TMPBL_SAVING();

    ACCUMULATE_TIMING(CHR_TMPSVOP,
                      rc = bdb_temp_table_put(thedb->bdb_env, tmptbl, &key,
                                              sizeof(key), rpl, rplen, NULL,
                                              &bdberr););

    if (rc) {
        logmsg(LOGMSG_ERROR, "%s: fail to put oplog seq=%u rc=%d bdberr=%d\n",
               __func__, tran->seq, rc, bdberr);
    } else {
        tran->seq++;
        if (gbl_osqlpfault_threads) {
            osql_page_prefault(rpl, rplen, &(tran->last_db),
                               &sess->iq->osql_step_ix, sess->rqid, sess->uuid,
                               tran->seq);
        }
    }

    Pthread_mutex_unlock(&tran->store_mtx);

    return rc;
}

/**
 * Set proper blkseq from session to iq
 * NOTE: We don't need to create buffers _SEQ, _SEQV2 for it
 *
 */
void osql_bplog_set_blkseq(osql_sess_t *sess, struct ireq *iq)
{
    iq->have_blkseq = 1;
    if (sess->rqid == OSQL_RQID_USE_UUID) {
        memcpy(iq->seq, sess->uuid, sizeof(uuid_t));
        iq->seqlen = sizeof(uuid_t);
    } else {
        struct packedreq_seq seq;
        int *p_rqid = (int *)&sess->rqid;
        int seed;
        seq.seq1 = p_rqid[0];
        seq.seq2 = p_rqid[1];
        seed = seq.seq1 ^ seq.seq2;
        seq.seq3 = rand_r((unsigned int *)&seed);

        memcpy(iq->seq, &seq, 3 * sizeof(int));
        iq->seqlen = 3 * sizeof(int);
    }
}

/**
 * Construct a blockprocessor transaction buffer containing
 * a sock sql /recom /snapisol /serial transaction
 *
 * Note: sqlqret is the location where we saved the query
 *       This will allow let us point directly to the buffer
 *
 */
int osql_bplog_build_sorese_req(uint8_t **pp_buf_start,
                                const uint8_t **pp_buf_end, const char *sqlq,
                                int sqlqlen, const char *tzname, int reqtype,
                                unsigned long long rqid, uuid_t uuid)
{
    struct req_hdr req_hdr;
    struct block_req req;
    struct packedreq_hdr op_hdr;
    struct packedreq_sql sql;

    uint8_t *p_buf;

    uint8_t *p_buf_req_start;
    const uint8_t *p_buf_req_end;

    uint8_t *p_buf_op_hdr_start;
    const uint8_t *p_buf_op_hdr_end;

    /* FORMAT:
       op_block + req_flags + block2_sorese */
    int buflen = REQ_HDR_LEN /* op_block */ + BLOCK_REQ_LEN +
                 3 /* req flags */ + PACKEDREQ_HDR_LEN + 3 + PACKEDREQ_SQL_LEN +
                 sqlqlen + 3;

    *pp_buf_start = calloc(1, buflen);
    if (!(*pp_buf_start))
        return -1;
    p_buf = *pp_buf_start;
    *pp_buf_end = (*pp_buf_start) + buflen;

    /*
     * req hdr (prccom hdr)
     * we need this to dispatch to mark this as a write transaction
     * and to arrive in toblock()
     */

    /* build prccom header */
    bzero(&req_hdr, sizeof(req_hdr));
    req_hdr.opcode = OP_BLOCK;

    /* pack prccom header */
    if (!(p_buf = req_hdr_put(&req_hdr, p_buf, *pp_buf_end)))
        return -1;

    /*
     * req
     */
    /* save room in the buffer for req, until we have the overall offset */
    if (BLOCK_REQ_LEN > (*pp_buf_end - p_buf))
        return -1;
    p_buf_req_start = p_buf;
    p_buf += BLOCK_REQ_LEN;
    p_buf_req_end = p_buf;

    /*
     * sql
     */

    /* save room for sql op header */
    if (PACKEDREQ_HDR_LEN > (*pp_buf_end - p_buf))
        return -1;
    p_buf_op_hdr_start = p_buf;
    p_buf += PACKEDREQ_HDR_LEN;
    p_buf_op_hdr_end = p_buf;

    /* bulid sql */
    sql.sqlqlen = sqlqlen;
    /* include all sql if requested for longreq logging */
    if (sqlqlen > 256 && !gbl_enable_osql_longreq_logging)
        sql.sqlqlen = 256;
    /* must make sure the packed sqlq is NUL terminated later on */

    /* pack sql */
    if (!(p_buf = packedreq_sql_put(&sql, p_buf, *pp_buf_end)))
        return -1;
    if (!(p_buf = buf_no_net_put(sqlq, sql.sqlqlen, p_buf, *pp_buf_end)))
        return -1;

    /* build sql op hdr */
    op_hdr.opcode = req2blockop(reqtype);
    op_hdr.nxt = one_based_word_offset_from_ptr(*pp_buf_start, p_buf);

    /* pad to the next word */
    if (!(p_buf = buf_zero_put(
              ptr_from_one_based_word_offset(*pp_buf_start, op_hdr.nxt) - p_buf,
              p_buf, *pp_buf_end)))
        return -1;

    /* pack sql op hdr in the space we saved */
    if (packedreq_hdr_put(&op_hdr, p_buf_op_hdr_start, p_buf_op_hdr_end) !=
        p_buf_op_hdr_end)
        return -1;

    /*
     * req, written in the original saved space (after OP_BLOCK header)
     */

    /* build req */
    req.flags = BLKF_ERRSTAT; /* we want error stat */
    req.num_reqs = 1;
    req.offset = op_hdr.nxt;  /* overall offset = next offset of last op */

    /* pack req in the space we saved at the start */
    if (block_req_put(&req, p_buf_req_start, p_buf_req_end) != p_buf_req_end)
        return -1;

    *pp_buf_end = p_buf;
    return 0;
}

/************************* INTERNALS ****************************************/

/* initialize the ins tmp table pointer to the first item if any
 */
static inline int init_ins_tbl(struct reqlogger *reqlogger,
                               struct temp_cursor *dbc_ins,
                               oplog_key_t **opkey_ins, uint8_t *add_stripe_p,
                               int *bdberr)
{
    if (!dbc_ins)
        return 0;

    int rc_ins = bdb_temp_table_first(thedb->bdb_env, dbc_ins, bdberr);
    if (rc_ins && rc_ins != IX_EMPTY && rc_ins != IX_NOTFND) {
        reqlog_set_error(reqlogger, "bdb_temp_table_first failed", rc_ins);
        logmsg(LOGMSG_ERROR,
               "%s: bdb_temp_table_first failed rc_ins=%d bdberr=%d\n",
               __func__, rc_ins, *bdberr);
        return rc_ins;
    }
    if (rc_ins == 0)
        *opkey_ins = (oplog_key_t *)bdb_temp_table_key(dbc_ins);

    // active stripe is set from toblock_outer, that's where the adds will go
    if (bdb_attr_get(thedb->bdb_attr, BDB_ATTR_ROUND_ROBIN_STRIPES))
        *add_stripe_p = bdb_attr_get(
            thedb->bdb_attr, BDB_ATTR_DTASTRIPE); // add after last stripe
    else
        *add_stripe_p = bdb_get_active_stripe(thedb->bdb_env);

    return 0;
}

/* Fetch the data from the appropriate temp table
 * based on drain_adds variable which is initally set to 0
 */
static inline void get_tmptbl_data_and_len(struct temp_cursor *dbc,
                                           struct temp_cursor *dbc_ins,
                                           int drain_adds, char **data_p,
                                           int *datalen_p)
{
    if (drain_adds) {
        *data_p = bdb_temp_table_data(dbc_ins);
        *datalen_p = bdb_temp_table_datasize(dbc_ins);
    } else {
        *data_p = bdb_temp_table_data(dbc);
        *datalen_p = bdb_temp_table_datasize(dbc);
    }
}

/* utility function to determine if row from ins tmp tbl sorts less than
 * row from normal temp tbl:
 * if key_ins tbl_idx < key tbl_idx return true
 * if tbl_idx is same, return true if add_stripe < opkey->stripe
 * return false otherwise
 */
static inline int ins_is_less(oplog_key_t *opkey_ins, oplog_key_t *opkey,
                               int add_stripe)
{
    if (!opkey_ins)
        return 0;

    return opkey_ins->tbl_idx < opkey->tbl_idx ||
           (opkey_ins->tbl_idx == opkey->tbl_idx && add_stripe < opkey->stripe);
}

/* Get the next record from either the ins tmp table or from the
 * generic one, depending on from where we read previous record,
 * and on which entry is smaller (ins tmp tbl, or normal tmp tbl).
 * Drain adds in add_stripe only after doing the upd/dels for that stripe
 */
static inline int
get_next_merge_tmps(struct temp_cursor *dbc, struct temp_cursor *dbc_ins,
                    oplog_key_t **opkey, oplog_key_t **opkey_ins,
                    int *drain_adds_p, int *bdberr, int add_stripe)
{
    if (*drain_adds_p) {
        int rc = bdb_temp_table_next(thedb->bdb_env, dbc_ins, bdberr);
        if (rc != 0) { // ins tbl contains no more records
            *drain_adds_p = 0;
            *opkey_ins = NULL;
            return 0;
        }

        *opkey_ins = (oplog_key_t *)bdb_temp_table_key(dbc_ins);
        if (!ins_is_less(*opkey_ins, *opkey, add_stripe))
            *drain_adds_p = 0;
    } else {
        int rc = bdb_temp_table_next(thedb->bdb_env, dbc, bdberr);
        if (rc)
            return rc;

        *opkey = (oplog_key_t *)bdb_temp_table_key(dbc);
        /* if cursor valid for dbc_ins, and if we changed table/stripe and
         * prev table/strip match dbc_ins table/stripe then process adds */
        if (ins_is_less(*opkey_ins, *opkey, add_stripe))
            *drain_adds_p = 1;
    }
    return 0;
}

#if DEBUG_REORDER
#define DEBUG_PRINT_TMPBL_READ()                                               \
    uuidstr_t mus;                                                             \
    comdb2uuidstr(uuid, mus);                                                  \
    uint8_t *p_buf = (uint8_t *)data;                                          \
    int type = 0;                                                              \
    buf_get(&type, sizeof(type), p_buf, p_buf + sizeof(type));                 \
    oplog_key_t *k_ptr = opkey;                                                \
    if (drain_adds) {                                                          \
        k_ptr = opkey_ins;                                                     \
    }                                                                          \
    logmsg(LOGMSG_DEBUG,                                                       \
           "%p:%s: rqid=%llx uuid=%s REORDER: READ %s tp=%d(%s), tbl_idx=%d, " \
           "stripe=%d, "                                                       \
           "genid=0x%llx, seq=%d, is_rec=%d\n",                                \
           (void *)pthread_self(), __func__, rqid, mus,                        \
           (k_ptr == opkey_ins ? "(ins)" : " "), type, osql_reqtype_str(type), \
           k_ptr->tbl_idx, k_ptr->stripe, k_ptr->genid, k_ptr->seq,            \
           k_ptr->is_rec);

#else
#define DEBUG_PRINT_TMPBL_READ()
#endif

static int process_this_session(
    struct ireq *iq, void *iq_tran, osql_sess_t *sess, int *bdberr, int *nops,
    struct block_err *err, struct temp_cursor *dbc, struct temp_cursor *dbc_ins,
    int (*func)(struct ireq *, uuid_t, void *, char **, int, int *, int **,
                blob_buffer_t blobs[MAXBLOBS], int, struct block_err *, int *))
{
    int countops = 0;
    int lastrcv = 0;
    int rc = 0, rc_out = 0;
    int *updCols = NULL;

    /* session info */
    blob_buffer_t blobs[MAXBLOBS] = {{0}};
    int step = 0;
    int receivedrows = 0;
    int flags = 0;

    iq->queryid = osql_sess_queryid(sess);
    if (gbl_max_time_per_txn_ms)
        iq->txn_ttl_ms = gettimeofday_ms() + gbl_max_time_per_txn_ms;

    if (sess->rqid != OSQL_RQID_USE_UUID)
        reqlog_set_rqid(iq->reqlogger, &sess->rqid, sizeof(unsigned long long));
    else
        reqlog_set_rqid(iq->reqlogger, sess->uuid, sizeof(sess->uuid));
    reqlog_set_event(iq->reqlogger, EV_TXN);

#if DEBUG_REORDER
    logmsg(LOGMSG_DEBUG, "OSQL ");
    // if needed to check content of socksql temp table, dump with:
    void bdb_temp_table_debug_dump(bdb_state_type * bdb_state,
                                   tmpcursor_t * cur, int);
    bdb_temp_table_debug_dump(thedb->bdb_env, dbc, LOGMSG_DEBUG);
    if (dbc_ins) {
        logmsg(LOGMSG_DEBUG, "INS ");
        bdb_temp_table_debug_dump(thedb->bdb_env, dbc_ins, LOGMSG_DEBUG);
    }
#endif

    /* go through each record */
    rc = bdb_temp_table_first(thedb->bdb_env, dbc, bdberr);
    if (rc && rc != IX_EMPTY && rc != IX_NOTFND) {
        reqlog_set_error(iq->reqlogger, "bdb_temp_table_first failed", rc);
        logmsg(LOGMSG_ERROR, "%s: bdb_temp_table_first failed rc=%d bdberr=%d\n",
                __func__, rc, *bdberr);
        return rc;
    }

    if (rc == IX_NOTFND) {
        uuidstr_t us;
        comdb2uuidstr(sess->uuid, us);
        logmsg(LOGMSG_ERROR, "%s: session %llx %s has no update rows?\n",
               __func__, sess->rqid, us);
    }

    oplog_key_t *opkey = (oplog_key_t *)bdb_temp_table_key(dbc);
    oplog_key_t *opkey_ins = NULL;
    uint8_t add_stripe = 0;
    int drain_adds = 0; // we always start by reading normal tmp tbl
    rc = init_ins_tbl(iq->reqlogger, dbc_ins, &opkey_ins, &add_stripe, bdberr);
    if (rc)
        return rc;

    /* only reorder indices if more than one row add/upd/dels
     * NB: the idea is that single row transactions can not deadlock but
     * update can have a del/ins index component and can deadlock -- in future
     * consider reordering for single upd stmts (only if performance
     * improves so this requires a solid test). */
    if (sess->tran_rows > 1 && gbl_reorder_idx_writes)
        iq->osql_flags |= OSQL_FLAGS_REORDER_IDX_ON;

    while (!rc && !rc_out) {
        char *data = NULL;
        int datalen = 0;
        // fetch the data from the appropriate temp table -- based on drain_adds
        get_tmptbl_data_and_len(dbc, dbc_ins, drain_adds, &data, &datalen);
        /* Reset temp cursor data - it will be freed after the callback. */
        bdb_temp_table_reset_datapointers(drain_adds ? dbc_ins : dbc);
        DEBUG_PRINT_TMPBL_READ();

        if (bdb_lock_desired(thedb->bdb_env)) {
            logmsg(LOGMSG_ERROR, "%p %s:%d blocksql session closing early\n", (void *)pthread_self(), __FILE__,
                   __LINE__);
            err->blockop_num = 0;
            err->errcode = ERR_NOMASTER;
            err->ixnum = 0;
            reqlog_set_error(iq->reqlogger, "ERR_NOMASTER", ERR_NOMASTER);
            return ERR_NOMASTER /*OSQL_FAILDISPATCH*/;
        }

        lastrcv = receivedrows;

        /* This call locks pages:func is osql_process_packet */
        rc_out = func(iq, sess->uuid, iq_tran, &data, datalen,
                      &flags, &updCols, blobs, step, err, &receivedrows);
        free(data);

        EVENTLOG_DEBUG(
            if (rc_out != 0 && rc_out != OSQL_RC_DONE) {
                uuidstr_t uuid;
                comdb2uuidstr(sess->uuid, uuid);
                eventlog_debug("osql_process_packet: rc_out %d", rc_out);
            }
        );

        if (rc_out != 0 && rc_out != OSQL_RC_DONE) {
            reqlog_set_error(iq->reqlogger, "Error processing", rc_out);
            /* error processing, can be a verify error or deadlock */
            break;
        }

        if (lastrcv != receivedrows && is_rowlocks_transaction(iq_tran)) {
            rowlocks_check_commit_physical(thedb->bdb_env, iq_tran, ++countops);
        }

        step++;
        rc = get_next_merge_tmps(dbc, dbc_ins, &opkey, &opkey_ins, &drain_adds,
                                 bdberr, add_stripe);
    }

    if (iq->osql_step_ix)
        gbl_osqlpf_step[*(iq->osql_step_ix)].step = opkey->seq << 7;

    /* if for some reason the session has not completed correctly,
       this will free the eventually allocated buffers */
    free_blob_buffers(blobs, MAXBLOBS);

    if (updCols)
        free(updCols);

    // should never have both of them set
    assert(rc == 0 || rc_out == 0 || rc_out == OSQL_RC_DONE);

    if (rc != 0 && rc != IX_PASTEOF && rc != IX_EMPTY) {
        reqlog_set_error(iq->reqlogger, "Internal Error", rc);
        logmsg(LOGMSG_ERROR, "%s:%d bdb_temp_table_next failed rc=%d bdberr=%d\n",
                __func__, __LINE__, rc, *bdberr);
        rc_out = ERR_INTERNAL;
        /* fall-through */
    }

    if (rc_out == OSQL_RC_DONE) {
        *nops += receivedrows;
        rc_out = 0;
    }

    return rc_out;
}

static int apply_changes(struct ireq *iq, blocksql_tran_t *tran, void *iq_tran,
                         int *nops, struct block_err *err,
                         int (*func)(struct ireq *, uuid_t, void *, char **,
                                     int, int *, int **,
                                     blob_buffer_t blobs[MAXBLOBS], int,
                                     struct block_err *, int *))
{
    int rc = 0;
    int out_rc = 0;
    int bdberr = 0;
    struct temp_cursor *dbc = NULL;
    struct temp_cursor *dbc_ins = NULL;

    /* lock the table (it should get no more access anway) */
    Pthread_mutex_lock(&tran->store_mtx);

    *nops = 0;

    /* if we've already had a few verify-failures, add extended checking now */
    if (iq->sorese->verify_retries >= gbl_osql_verify_ext_chk) {
        if (!iq->vfy_genid_track) {
            iq->vfy_genid_track = 1;
            iq->vfy_genid_hash = hash_init(sizeof(unsigned long long));
            iq->vfy_genid_pool =
                pool_setalloc_init(sizeof(unsigned long long), 0, malloc, free);
        }
        if (!iq->vfy_idx_track) {
            iq->vfy_idx_track = 1;
            iq->dup_key_insert = 0;

            iq->vfy_idx_hash = hash_init(sizeof(int) + sizeof(int) + MAXKEYLEN);
        }
    }

    /* clear everything- we are under store_mtx */
    if (iq->vfy_genid_track) {
        hash_clear(iq->vfy_genid_hash);
        pool_clear(iq->vfy_genid_pool);

    }

    if (iq->vfy_idx_track) {
        hash_clear(iq->vfy_idx_hash);
        iq->dup_key_insert = 0;
    }

    /* create a cursor */
    dbc = bdb_temp_table_cursor(thedb->bdb_env, tran->db, NULL, &bdberr);
    if (!dbc || bdberr) {
        Pthread_mutex_unlock(&tran->store_mtx);
        logmsg(LOGMSG_ERROR, "%s: failed to create cursor bdberr = %d\n", __func__,
                bdberr);
        return ERR_INTERNAL;
    }

    if (tran->db_ins) {
        dbc_ins =
            bdb_temp_table_cursor(thedb->bdb_env, tran->db_ins, NULL, &bdberr);
        if (!dbc_ins || bdberr) {
            Pthread_mutex_unlock(&tran->store_mtx);
            logmsg(LOGMSG_ERROR, "%s: failed to create cursor bdberr = %d\n",
                   __func__, bdberr);
            return ERR_INTERNAL;
        }
    }

    listc_init(&iq->bpfunc_lst, offsetof(bpfunc_lstnode_t, linkct));

    /* Unconditional: show role 'W' even when osql_send_fingerprint is off and
     * no OSQL_FINGERPRINT arrives to name the statement. */
    bdb_fingerprint_rtstats_set_role(BDB_FP_ROLE_WRITE);
    /* A 'W' lock's client is the session -- joins comdb2_active_osqls. */
    if (iq->sorese)
        bdb_fingerprint_rtstats_set_client_id(iq->sorese->client_id);

    /* go through the complete list and apply all the changes */
    out_rc = process_this_session(iq, iq_tran, iq->sorese, &bdberr, nops, err,
                                  dbc, dbc_ins, func);

    /* Disarm: this pooled thread must not bill later work to the session's
     * fingerprint. */
    bdb_fingerprint_rtstats_clear();

    Pthread_mutex_unlock(&tran->store_mtx);

    /* close the cursor */
    rc = bdb_temp_table_close_cursor(thedb->bdb_env, dbc, &bdberr);
    if (rc != 0) {
        logmsg(LOGMSG_ERROR, "%s: failed close cursor rc=%d bdberr=%d\n",
               __func__, rc, bdberr);
    }

    if (dbc_ins) {
        rc = bdb_temp_table_close_cursor(thedb->bdb_env, dbc_ins, &bdberr);
        if (rc != 0) {
            logmsg(LOGMSG_ERROR, "%s: failed close cursor rc=%d bdberr=%d\n",
                   __func__, rc, bdberr);
        }
    }

    return out_rc;
}

static int req2blockop(int reqtype)
{
    switch (reqtype) {
    case OSQL_SOCK_REQ:
        return BLOCK2_SOCK_SQL;

    case OSQL_RECOM_REQ:
        return BLOCK2_RECOM;

    case OSQL_SNAPISOL_REQ:
        return BLOCK2_SNAPISOL;

    case OSQL_SERIAL_REQ:
        return BLOCK2_SERIAL;
    }

    logmsg(LOGMSG_ERROR, "%s: unknown request type %d\n", __func__, reqtype);
    {
        int once = 0;
        if (!once) {
            cheap_stack_trace();
            once = 1;
        }
    }

    return OSQL_REQINV;
}

void osql_bplog_time_done(osql_bp_timings_t *tms)
{
    char msg[4096];

    if (tms->req_sentrc == 0)
        tms->req_sentrc = tms->req_applied;

    snprintf0(
        msg, sizeof(msg),
        "Total %llu (sql=%llu upd=%llu repl=%llu signal=%llu retries=%u) [",
        tms->req_finished - tms->req_received, /* total time */
        tms->req_alldone -
            tms->req_received, /* time to get sql processing done */
        tms->req_applied - tms->req_alldone,    /* time to apply updates */
        tms->req_sentrc - tms->replication_end, /* time to sent rc back to
                                                   sql (non-relevant for
                                                   blocksql*/
        tms->replication_end - tms->replication_start, /* time to replicate */
        tms->retries - 1); /* how many time bplog was retried */
    logmsg(LOGMSG_USER, "%s]\n", msg);
}

static void osql_cache_selectv(blocksql_tran_t *tran, char *rpl, int rpllen, int type)
{
    char *p_buf;
    selectv_genid_t *sgenid, fnd = {0};
    switch (type) {
    case OSQL_UPDATE:
    case OSQL_DELETE:
    case OSQL_UPDREC:
    case OSQL_DELREC:
        p_buf = rpl + (tran->is_uuid ? OSQLCOMM_UUID_RPL_TYPE_LEN
                                     : OSQLCOMM_RPL_TYPE_LEN);
        if (!buf_no_net_get(&fnd.genid, sizeof(fnd.genid), p_buf, rpl + rpllen))
            return;
        assert(tran->tablename);
        fnd.tablename = tran->tablename;
        fnd.tableversion = tran->tableversion;
        if ((sgenid = hash_find(tran->selectv_genids, &fnd)) != NULL)
            sgenid->get_writelock = 1;
        break;
    case OSQL_RECGENID:
        p_buf = rpl + (tran->is_uuid ? OSQLCOMM_UUID_RPL_TYPE_LEN
                                     : OSQLCOMM_RPL_TYPE_LEN);
        if (!buf_no_net_get(&fnd.genid, sizeof(fnd.genid), p_buf, rpl + rpllen))
            return;
        assert(tran->tablename);
        fnd.tablename = tran->tablename;
        fnd.tableversion = tran->tableversion;
        if (hash_find(tran->selectv_genids, &fnd) == NULL) {
            sgenid = (selectv_genid_t *)calloc(sizeof(*sgenid), 1);
            sgenid->genid = fnd.genid;
            sgenid->tablename = tran->tablename;
            sgenid->tableversion = tran->tableversion;
            sgenid->get_writelock = 0;
            hash_add(tran->selectv_genids, sgenid);
        }
        break;
    }
}

static schema_change_status *_create_sc_status(struct ireq *iq, struct schema_change_type *sc)
{
    schema_change_status *ret = calloc(1, sizeof(schema_change_status));
    if (!ret)
        return NULL;
    Pthread_mutex_init(&ret->mtx, NULL);
    Pthread_cond_init(&ret->cond, NULL);
    /* copy now, while sc is guaranteed live: by the time an error is signalled,
     * start_schema_change_tran() may already have freed sc */
    strncpy0(ret->tablename, sc->tablename, sizeof(ret->tablename));
    listc_abl(&iq->scs_status, ret);
    MEMORY_SYNC;

    return ret;
}

static void _destroy_sc_status(struct ireq *iq, struct schema_change_status *status)
{
    listc_rfl(&iq->scs_status, status);
    Pthread_mutex_destroy(&status->mtx);
    Pthread_cond_destroy(&status->cond);
    free(status);
}

void init_ireq_sc_state(struct ireq *iq)
{
    listc_init(&iq->scs_status, offsetof(struct schema_change_status, lnk));
    Pthread_mutex_init(&iq->sc_pending_mtx, NULL);
    iq->sc_state_inited = IREQ_SC_STATE_INITED;
}

void init_ireq_sc_state_once(struct ireq *iq)
{
    if (iq->sc_state_inited == IREQ_SC_STATE_INITED)
        return;
    init_ireq_sc_state(iq);
}

void check_ireq_sc_state_clean(struct ireq *iq)
{
    struct schema_change_status *status, *tmp;
    int locked;

    /* this ireq was never used for a schema change */
    if (iq->sc_state_inited != IREQ_SC_STATE_INITED)
        return;

    /* sample the mutex; if we got it, we know nobody else holds it */
    locked = (pthread_mutex_trylock(&iq->sc_pending_mtx) != 0);
    if (!locked)
        Pthread_mutex_unlock(&iq->sc_pending_mtx);

    if (iq->scs_status.count == 0 && !locked)
        return;

    logmsg(LOGMSG_ERROR, "%s: dirty ireq %p opcode %d: scs_status.count=%d mtx_locked=%d\n", __func__, iq, iq->opcode,
           iq->scs_status.count, locked);
    if (gbl_abort_on_dirty_ireq_release)
        abort();

    /* repair, so that whoever gets this ireq next starts clean */
    LISTC_FOR_EACH_SAFE(&iq->scs_status, status, tmp, lnk)
    {
        _destroy_sc_status(iq, status);
    }

    /* we cannot unlock a mutex this thread does not own, so retire it instead:
     * clearing the flag makes the next init_ireq_sc_state_once() build a new one
     */
    if (locked)
        iq->sc_state_inited = 0;
}

/**
 * Run the first part of the schema change (do_XX)
 * NOTE:
 *  - during normal run, pscs contains the list of schema change objects sent by replicant and stored in osqlsession
 * object
 *  - during resume run, pscs contains a malloced list (there is no osqlsession) of schema changes recovered from the
 * persistent sclist
 */
static int bplog_schemachange_run(struct ireq *iq, uuid_t uuid, void *pscs, struct sc_tran_ctx *ctx)
{
    LISTC_T(struct schema_change_type) *scs = pscs;
    struct schema_change_type *sc, *tmp;
    schema_change_status *status;
    int rc = 0;

    /* save this in iq for early sc aborts */
    comdb2uuidcpy(iq->scs_uuid, uuid);

    /* Decide up front - before anything can be dispatched - whether this ireq
     * can end up with more than one writer of iq->sc / iq->sc_pending.  A
     * resumed partition merge runs in its own thread, so with two or more
     * schema changes in the transaction one can still be running while the next
     * is processed.  With a single schema change that cannot happen and
     * sc_pending_mtx is not needed.  Computed here, never from inside the loop,
     * so a thread already dispatched can never observe a stale value. */
    iq->sc_shared = (scs->count > 1);

    /* the schema changes of this transaction share ctx */
    if (ctx) {
        LISTC_FOR_EACH(scs, sc, scs_lnk)
        {
            sc_tran_ctx_attach(sc, ctx);
        }
    }

    /* run the asynchronous (do_XX) part of the schema changes;
     * this will have the successfully started linked in iq->sc_pending;
     * if an error is encounted, the unstarted sc-s are freed here, while
     * the sc_pending liked ones are cleared by backout process in the caller
     */
    LISTC_FOR_EACH_SAFE(scs, sc, tmp, scs_lnk) {
        listc_rfl(scs, sc); /* take ownership of sc */
        if (!rc) {
            sc->status = status = _create_sc_status(iq, sc);
            if (!sc->status) {
                logmsg(LOGMSG_ERROR, "Failed to create sc status %s\n", sc->tablename);
                errstat_set_rcstrf(&iq->errstat, rc = ERR_SC, "Failed to create sc status %s", sc->tablename);
                free_schema_change_type(sc);
                continue;
            }
            iq->sc = sc;
            iq->sc->iq = iq;
            char tablename[MAXTABLELEN];
            strncpy0(tablename, sc->tablename, sizeof(tablename));
            /* following this call, sc is either in sc_pending or freed */
            rc = osql_process_schemachange(sc, uuid);
            if (rc) {
                logmsg(LOGMSG_ERROR, "%s ERR_SC %s\n", tablename, status->xerr.errstr);
                errstat_set_rcstrf(&iq->errstat, rc = ERR_SC, "ERR_SC %s", status->xerr.errstr);
                continue;
            }
        } else {
            /* if we had an error, and we have schema changes not submitted,
             * free them here;
             * the others, they are either freed early on or queued in
             * iq->sc_pending, where will be cleaned by backup followup
             */
            free_schema_change_type(sc);
        }
    }

    return rc;
}

/* returns 1 if every schema change handed off has signaled its status, i.e.
 * no thread (a resumed partition merge) can still be using iq
 */
static int _sc_statuses_done(struct ireq *iq)
{
    struct schema_change_status *status;
    int done = 1;

    LISTC_FOR_EACH(&iq->scs_status, status, lnk)
    {
        Pthread_mutex_lock(&status->mtx);
        done = status->async_done;
        Pthread_mutex_unlock(&status->mtx);
        if (!done)
            break;
    }
    return done;
}

/* stop live schema change writes to the new table */
static void _sc_live_off(struct schema_change_type *sc)
{
    live_sc_off(sc->db);
    while (sc->logical_livesc) {
        usleep(200);
    }
    if (sc->db->sc_live_logical) {
        bdb_clear_logical_live_sc(sc->db->handle, 1);
        sc->db->sc_live_logical = 0;
    }
}

/* a master downgrade caught this schema change: release the in-memory state
 * and free the sc, but leave persistent and replicated changes (llmeta, new
 * btree-s) so that the new master can resume it
 */
static void _sc_release_on_downgrade(struct ireq *iq, struct schema_change_type *sc)
{
    /* this can happen for multiddl, if one table finished do_ddl
     * while the second table was caught by downgrade
     */
    if (sc->newdb && sc->newdb->handle) {
        int bdberr = 0;
        _sc_live_off(sc);
        sc_set_downgrading(sc);
        if (!sc->newdb_borrowed) {
            bdb_close_only(sc->newdb->handle, &bdberr);
            freedb(sc->newdb);
        }
        sc->newdb = NULL;
    }
    /*
     * This can happen if
     * 1. a table is caught by downgrade during do_ddl
     *      (in which case newdb will have been cleaned in do_schema_change_tran_int())
     * 2. a table finished do_ddl and another got caught by a downgrade
     *      (in which case newdb was freed in the block above)
     */
    sc_set_running(iq, sc, sc->tablename, 0, gbl_myhostname, time(NULL), __func__, __LINE__);
    free_schema_change_type(sc);
}

/* keep the sc_list for a resume: without SCDONE the abort callback frees nothing */
void osql_sc_release_for_resume(struct ireq *iq)
{
    struct schema_change_type *sc = iq->sc_pending, *next;
    iq->osql_flags &= ~OSQL_FLAGS_SCDONE;
    iq->sc_pending = NULL;
    iq->sc = NULL;
    while (sc != NULL) {
        next = sc->sc_next;
        /* a redo creates the table anew: remove this create's btrees, as scdone_abort_cleanup does */
        if (sc->kind == SC_ADDTABLE && sc->newdb && sc->newdb->handle && !sc->newdb_borrowed &&
            get_dbtable_by_name(sc->tablename) != sc->newdb) {
            iq->sc = sc;
            delete_temp_table(iq, sc->newdb);
            cleanup_newdb(sc->newdb);
            sc->newdb = NULL;
            iq->sc = NULL;
        }
        _sc_release_on_downgrade(iq, sc);
        sc = next;
    }
}

/* Take the schema lock to finalize a 2pc schema change: 0 holding it, or ERR_SC with the dist-txn failed */
static int bplog_2pc_schemachange_lock(struct ireq *iq)
{
    const char *dist_txnid = iq->sorese->dist_txnid;
    int timeoutms = gbl_disttxn_ddl_timeout_ms;

    /* participants sleep twice as long, so that coordinators lock first */
    if (gbl_debug_sleep_ddl_before_lock_ms > 0) {
        int ms = gbl_debug_sleep_ddl_before_lock_ms * (iq->sorese->is_participant ? 2 : 1);
        logmsg(LOGMSG_USER, "%s sleeping %d ms before taking the schema lock on debug tunable\n", __func__, ms);
        poll(NULL, 0, ms);
    }

    /* only the pagelock commit path prepares and votes a 2pc schema change */
    if (gbl_rowlocks) {
        errstat_set_rcstrf(&iq->errstat, ERR_SC, "distributed schema change is not supported with rowlocks");
        goto fail;
    }

    /* collect votes before locking, so the db is not stopped meanwhile */
    if (iq->sorese->is_coordinator) {
        int rcode = 0, outrc = 0;
        char errmsg[ERRSTAT_STR_SZ] = {0};
        if (coordinator_wait_ddl(dist_txnid, &rcode, &outrc, errmsg, sizeof(errmsg)) != ALL_PREPARED) {
            errstat_set_rcstrf(&iq->errstat, ERR_SC, "%s", errmsg[0] ? errmsg : "distributed schema change aborted");
            /* the wait resolved the dist-txn and told the participants */
            iq->disttxn_failed = 1;
            goto fail;
        }
    }

    /* bounded wait for the schema lock, with no prepared schema change holding the sc_list pages */
    int64_t deadline = timeoutms > 0 ? comdb2_time_epochus() / 1000 + timeoutms : 0;
    for (;;) {
        int wrc = disttxn_ddl_wait_none_pending(deadline, iq->sorese->is_coordinator ? dist_txnid : NULL);
        if (wrc == EDEADLK) {
            errstat_set_rcstrf(
                &iq->errstat, ERR_SC,
                "distributed schema change aborted: a prepared distributed schema change may wait for it");
            goto fail;
        } else if (wrc) {
            errstat_set_rcstrf(&iq->errstat, ERR_SC,
                               "distributed schema change timed out after %d ms waiting for a prepared distributed "
                               "schema change",
                               timeoutms);
            goto fail;
        }
        int64_t left = deadline ? deadline - comdb2_time_epochus() / 1000 : 0;
        if (!deadline) {
            wrlock_schema_lk();
        } else if (left <= 0 || wrlock_schema_timed_lk((int)left)) {
            errstat_set_rcstrf(&iq->errstat, ERR_SC,
                               "distributed schema change timed out after %d ms waiting for the schema lock",
                               timeoutms);
            goto fail;
        }
        /* one prepared while this waited for the lock */
        if (!disttxn_ddl_any_pending())
            break;
        unlock_schema_lk();
    }

    /* mark the sc_list before finalizing: unmarked, it never voted yes */
    if (iq->sorese->is_participant && osql_sc_list_mark_may_vote(iq->scs_uuid)) {
        /* fail as a lock timeout does: back out without the lock */
        unlock_schema_lk();
        errstat_set_rcstrf(&iq->errstat, ERR_SC, "failed to save distributed schema change");
        goto fail;
    }
    return 0;

fail:
    logmsg(LOGMSG_ERROR, "%s: %s %s\n", __func__, dist_txnid, iq->errstat.errstr);
    abort_disttxn(iq, ERR_DIST_ABORT, ERR_BLOCK_FAILED);
    return ERR_SC;
}

/* wait for all schema changes to finish;
 * at this point any running schema change is linked in iq->sc_pending
 */
int bplog_schemachange_wait(struct ireq *iq, int rc)
{
    struct schema_change_type *sc;
    struct schema_change_status *status, *tmp;

    /* lets free the status here, if any */
    LISTC_FOR_EACH_SAFE(&iq->scs_status, status, tmp, lnk)
    {
        Pthread_mutex_lock(&status->mtx);
        if (!status->async_done) {
            /* Not expected on this path: every osql_process_schemachange()
             * sub-path signals its status before returning.  The one that
             * dispatches a thread instead - the partition merge resume - is
             * waited on by resume_sc_multiddl_txn_finalize_thd(), not here.
             *
             * Wait rather than assert.  asserts are compiled out of the default
             * RelWithDebInfo build (-DNDEBUG), so an unsignalled status would
             * silently be destroyed here while the thread that owns it still
             * holds sc->status and is going to call _signal_sc_done() on it -
             * a write to a freed mutex.  Blocking keeps that safe, and the
             * warning makes the situation visible instead of silent.
             */
            logmsg(LOGMSG_WARN, "%s: waiting for async schema change on table %s to finish\n", __func__,
                   status->tablename);
            do {
                Pthread_cond_wait(&status->cond, &status->mtx);
            } while (!status->async_done);
        }
        Pthread_mutex_unlock(&status->mtx);
        _destroy_sc_status(iq, status);
    }

    iq->sc = sc = iq->sc_pending;
    iq->sc_pending = NULL;
    while (sc != NULL) {
        Pthread_mutex_lock(&sc->mtx);
        sc->nothrevent = 1;
        iq->sc = sc->sc_next;
        if (sc->sc_rc == SC_OK) {
            sc->sc_next = iq->sc_pending;
            iq->sc_pending = sc;
        } else if (sc->sc_rc == SC_MASTER_DOWNGRADE) {
            sc->sc_next = iq->sc_pending;
            iq->sc_pending = sc;
            rc = ERR_NOMASTER;
        } else if (sc->sc_rc == SC_PAUSED) {
            sc->sc_rc = SC_DETACHED;
        } else if (sc->sc_rc == SC_PREEMPTED) {
            sc->sc_rc = SC_DETACHED;
            rc = ERR_SC;
        } else if (sc->sc_rc != SC_DETACHED) {
            sc->sc_next = iq->sc_pending;
            iq->sc_pending = sc;
            if (sc->sc_rc) {
                rc = ERR_SC;
            }
        }
        Pthread_mutex_unlock(&sc->mtx);
        sc = iq->sc;
    }

    int transfer_master = 0;
    if (rc == 0) {
        int crc = sc_commit_map_barrier(iq, iq->sc_pending);
        if (crc == SC_TRANSFER_MASTER) {
            crc = sc_transfer_master_rc(iq->sc_pending);
            transfer_master = crc == SC_MASTER_DOWNGRADE;
        }
        if (crc == SC_MASTER_DOWNGRADE)
            rc = ERR_NOMASTER;
        else if (crc)
            rc = ERR_SC;
    }

    int locked = 0;
    if (!rc && iq->sorese && iq->sorese->dist_txnid)
        locked = !(rc = bplog_2pc_schemachange_lock(iq));

    if (rc) {
        /* IFF the schema changes are NOT aborted, clean in-mem structures but
         * leave persistent and replicated changes (llmeta, new btree-s) so
         * that a new master/resume will pick it up later
         * NOTE: this clears iq->sc_pending, obviously (sc-s are freed), so
         * the rest of schema change code -finalize, callback hooks- do NOT
         * trigger anymore (they should not, they will do it when future resume
         * finishes)
         * NOTE2: if sc_should_abort is set, the bplog writer will call
         * backout_schema_change and sc_abort callback, which they will
         * clear any persistent and in-mem structures
         */
        csc2_free_all();
        struct schema_change_type *next;
        sc = iq->sc_pending;
        while (sc != NULL) {
            next = sc->sc_next;
            if (rc == ERR_NOMASTER)
                _sc_release_on_downgrade(iq, sc);
            else if (sc->newdb && sc->newdb->handle)
                _sc_live_off(sc);
            sc = next;
        }
        if (rc == ERR_NOMASTER) {
            iq->sc_pending = NULL;
            /* The new master resumes these: the abort callback must not
             * remove the sc_list it resumes them from, as the start paths
             * also ensure for SC_MASTER_DOWNGRADE */
            iq->osql_flags &= ~OSQL_FLAGS_SCDONE;
        }
    }
    /* released; the block processor transfers once this request is done, when
     * nothing it does can need this node to be the master any more */
    iq->sc_transfer_master = transfer_master;
    logmsg(LOGMSG_INFO, ">>> DDL SCHEMA CHANGE RC %d <<<\n", rc);

    assert(!iq->sc_locked);
    iq->sc_locked = 1;
    if (!locked)
        wrlock_schema_lk();

    return rc;
}

/**
 * Wrapper on bplog_schemachange_run, extracting the sc list from
 * osql_session (this is run in a block processor thread)
 *
 */
int bplog_schemachange(struct ireq *iq)
{
    int rc = 0;

    iq->sc_pending = NULL;
    iq->sc_seed = 0;
    iq->sc_host = 0;
    iq->sc_locked = 0;
    iq->sc_should_abort = 0;

    extern volatile int gbl_scabort_cancelling;
    if (gbl_scabort_cancelling) {
        reqerrstr(iq, ERR_SC, "schema changes are blocked while .scabort cancels the interrupted ones, retry later");
        return ERR_SC;
    }

    /* save the SCHEMA_CHANGES object in LLMETA to be able to resume */
    rc = osql_sess_save_sc_list(iq->sorese);
    if (rc) {
        logmsg(LOGMSG_ERROR, "%s failed to save sc list rc %d %s\n", __func__, rc, iq->sorese->xerr.errstr);
        reqerrstr(iq, ERR_SC, "%s", iq->sorese->xerr.errstr);
        return ERR_SC;
    }

    struct sc_tran_ctx *ctx = sc_tran_ctx_new();

    rc = bplog_schemachange_run(iq, iq->sorese->uuid, &iq->sorese->scs, ctx);

    /* this will handle the schema changes that were submitted and
     * are now hanging in iq->sc_pending
     */

    /* TODO: review rc and replace that with iq->errstat */
    rc = bplog_schemachange_wait(iq, rc);

    /* all the schema change threads are done, publish their results */
    if (ctx) {
        sc_tran_ctx_publish(ctx, iq);
        sc_tran_ctx_put(ctx);
    }

    return rc;
}

int get_schema_change_txns(struct ireq *iq, tran_type **logi,
                           tran_type **ptran, tran_type **tran)
{
    if (trans_start_logical_sc_with_force(iq, logi))
        return -__LINE__;

    if (gbl_rowlocks) {
        if ((*ptran = bdb_get_sc_parent_tran(*logi)) == NULL)
            return -__LINE__;

        if (trans_start_sc(iq, *ptran, tran))
            return -__LINE__;

    } else {
        if ((*ptran = bdb_get_physical_tran(*logi)) == NULL)
            return -__LINE__;

        if (trans_start(iq, *ptran, tran))
            return -__LINE__;
    }

    return 0;
}

/* Retry a failed 2pc sc_list resume while master, with a growing wait */
struct resume_2pc_retry {
    uuid_t uuid;
    int secs;
};

static void *resume_2pc_retry_thd(void *arg)
{
    struct resume_2pc_retry *r = arg;
    uuidstr_t us;
    comdb2_name_thread(__func__);
    backend_thread_event(thedb, COMDB2_THR_EVENT_START);
    sleep(r->secs);
    if (!bdb_amimaster(thedb->bdb_env)) {
        /* the new master resolves it; release our reservations */
        logmsg(LOGMSG_INFO, "%s: not master, leaving 2pc sc list %s to the master\n", __func__,
               comdb2uuidstr(r->uuid, us));
        sc_2pc_resume_done(r->uuid);
    } else if (bdb_lock_desired(thedb->bdb_env)) {
        /* still master: try again later */
        osql_resume_2pc_retry(r->uuid);
    } else {
        resume_2pc_sc_list(r->uuid);
    }
    free(r);
    backend_thread_event(thedb, COMDB2_THR_EVENT_DONE);
    return NULL;
}

/* retry the resume of the 2pc sc_list of uuid later */
void osql_resume_2pc_retry(uuid_t uuid)
{
    uuidstr_t us;
    struct resume_2pc_retry *r = malloc(sizeof(struct resume_2pc_retry));
    if (!r) {
        logmsg(LOGMSG_ERROR, "%s oom\n", __func__);
        return;
    }
    comdb2uuidcpy(r->uuid, uuid);
    r->secs = sc_2pc_resume_retry_secs(uuid);
    logmsg(LOGMSG_ERROR, "%s: retrying 2pc sc list %s in %ds\n", __func__, comdb2uuidstr(uuid, us), r->secs);
    pthread_t tid;
    Pthread_create(&tid, &gbl_pthread_attr_detached, resume_2pc_retry_thd, r);
}

/* downgraded is set by the caller if a schema change already reported a master
 * downgrade through its status */
static int _resume_sc_multiddl_txn_finalize(struct ireq *iq, int downgraded)
{
    int transfer_master = 0; /* read after abort_sc */
    struct schema_change_type *sc, *next;
    tran_type *parent_trans = NULL;
    int error = 0;
    uuid_t uuid;
    int rc = 0;

    comdb2uuidcpy(uuid, iq->scs_uuid);

    iq->sc = sc = iq->sc_pending;
    iq->sc_pending = NULL;
    while (sc != NULL) {
        /* this will block until the asynchronous part finishes */
        Pthread_mutex_lock(&sc->mtx);
        sc->nothrevent = 1;
        Pthread_mutex_unlock(&sc->mtx);
        iq->sc = sc->sc_next;
        if (sc->sc_rc == SC_OK) {
            sc->sc_next = iq->sc_pending;
            iq->sc_pending = sc;
        } else if (sc->sc_rc == SC_MASTER_DOWNGRADE) {
            logmsg(LOGMSG_ERROR, "%s: shard '%s' caught by master downgrade\n", __func__, sc->tablename);
            _sc_release_on_downgrade(iq, sc);
            downgraded = 1;
        } else {
            logmsg(LOGMSG_ERROR, "%s: shard '%s', rc %d\n", __func__,
                   sc->tablename, sc->sc_rc);
            if (sc->set_running)
                sc_set_running(iq, sc, sc->tablename, 0, NULL, 0, __func__,
                               __LINE__);
            free_schema_change_type(sc);
            error = 1;
        }
        sc = iq->sc;
    }
    iq->sc_locked = 0;
    iq->sc_tran = NULL;
    iq->sc_logical_tran = NULL;

    if (!downgraded && !error && !iq->errstat.errval) {
        int crc = sc_commit_map_barrier(iq, iq->sc_pending);
        if (crc == SC_TRANSFER_MASTER) {
            crc = sc_transfer_master_rc(iq->sc_pending);
            transfer_master = crc == SC_MASTER_DOWNGRADE;
        }
        if (crc == SC_MASTER_DOWNGRADE)
            downgraded = 1;
        else if (crc)
            error = 1;
    }

    if (downgraded) {
        /* a downgrade is resumable: release the rest like bplog_schemachange_wait
         * does for ERR_NOMASTER, before backout touches them, and abort without
         * SCDONE so the abort callback keeps the sc list for the new master
         */
        logmsg(LOGMSG_ERROR, "%s: master downgrade, leaving schema change to the new master\n", __func__);
        sc = iq->sc_pending;
        iq->sc_pending = NULL;
        while (sc != NULL) {
            next = sc->sc_next;
            _sc_release_on_downgrade(iq, sc);
            sc = next;
        }
        iq->osql_flags &= ~OSQL_FLAGS_SCDONE;
        rc = ERR_NOMASTER;
        goto abort_sc;
    }
    iq->osql_flags |= OSQL_FLAGS_SCDONE;

    /* resume_sc_multiddl_txn aborts a resumed coordinator without redoing it */
    assert(!iq->sc_resume_2pc || !iq->sc_resume_2pc->is_coordinator);

    /* early error takes precedence here, i.e. not being able to submit all schema changes;
     * we detect that by setting iq->errstat.errval
     * if that is 0, it means all the schema changes were submitted; in that case, we check
     * their global rc determined above to see if we failed or not
     */
    if (iq->errstat.errval) {
        logmsg(LOGMSG_ERROR, "%s: Aborting schema change because of errors\n",
               __func__);
        /* TODO: do we need to use iq->errstat.errstr here? */
        rc = iq->errstat.errval;
        goto abort_sc;
    } else if (error) {
        logmsg(LOGMSG_ERROR, "%s: Aborting schema change because of errors\n", __func__);
        rc = ERR_SC;
        goto abort_sc;
    }

    if ((rc = get_schema_change_txns(iq, &iq->sc_logical_tran, &parent_trans,
                                     &iq->sc_tran))) {
        logmsg(LOGMSG_ERROR, "%s:%d failed to start schema change transaction\n", __func__, rc);
        rc = ERR_SC;
        goto abort_sc;
    }

    if (iq->sc_resume_2pc && gbl_debug_fail_2pc_redo_finalize > 0) {
        gbl_debug_fail_2pc_redo_finalize--;
        logmsg(LOGMSG_USER, "%s failing finalize of 2pc redo %s on debug tunable\n", __func__,
               iq->sc_resume_2pc->dist_txnid);
        rc = ERR_SC;
        goto abort_sc;
    }

    rc = osql_finalize_scs(iq, iq->sc_tran);
    if (rc)
        goto abort_sc;

    if (trans_commit(iq, iq->sc_tran, gbl_myhostname)) {
        logmsg(LOGMSG_FATAL, "%s:%d failed to commit schema change\n", __func__,
               __LINE__);
        abort();
    }
    iq->sc_tran = NULL;

    /* a participant redoes only what its coordinator committed */
    if (iq->sc_resume_2pc) {
        assert(iq->sc_resume_2pc->coordinator_committed);
        logmsg(LOGMSG_WARN, "%s: committing resumed 2pc schema change %s as participant\n", __func__,
               iq->sc_resume_2pc->dist_txnid);
    }

    unlock_schema_lk();
    iq->sc_locked = 0;

    rc = trans_commit_logical(iq, iq->sc_logical_tran, gbl_myhostname, 0, 1,
                            NULL, 0, NULL, 0);
    if (replication_only_error_code(rc)) {
        logmsg(LOGMSG_WARN, "%s: trans_commit_logical failed to replicate\n", __func__);
    } else if (rc) {
        logmsg(LOGMSG_FATAL, "%s:%d failed to commit schema change\n", __func__,
               __LINE__);
        abort();
    }
    iq->sc_logical_tran = NULL;

    /* Clear sc_running after trans_commit_logical so that replicants have
     * the new schema visible before stat shows SC as done */
    osql_clear_sc_running(iq);

    osql_postcommit_handle(iq);

    /* the callback above freed every schema change and cleared sc_pending,
     * so nothing refers to this fake ireq anymore.  The caller (either
     * resume_sc_multiddl_txn_finalize_thd or resume_sc_tpt_finalize_thd) does
     * its own backend_thread_event(COMDB2_THR_EVENT_DONE) around this call,
     * so it is not repeated here. */
    if (iq->sc_resume_2pc)
        sc_2pc_resume_done(iq->scs_uuid);
    sc_list_2pc_free(iq->sc_resume_2pc);
    free(iq);
    return 0;

abort_sc:
    logmsg(LOGMSG_ERROR, "%s: aborting schema change\n", __func__);
    if (iq->sc_tran) {
        trans_abort(iq, iq->sc_tran);
        iq->sc_tran = NULL;
    }
    backout_schema_changes(iq, parent_trans);
    if (iq->sc_locked) {
        unlock_schema_lk();
        iq->sc_locked = 0;
    }
    /* trans_abort_logical aborts parent_trans too */
    if (parent_trans && !iq->sc_logical_tran)
        trans_abort(iq, parent_trans);
    if (iq->sc_logical_tran) {
        trans_abort_logical(iq, iq->sc_logical_tran, NULL, 0, NULL, 0);
        iq->sc_logical_tran = NULL;
    }

    /* the coordinator committed: keep the sc_list for a retry */
    if (iq->sc_resume_2pc) {
        logmsg(LOGMSG_ERROR, "%s: redo of committed 2pc schema change %s failed\n", __func__,
               iq->sc_resume_2pc->dist_txnid);
        osql_sc_release_for_resume(iq);
        osql_resume_2pc_retry(iq->scs_uuid);
    }
    osql_postabort_handle(iq);
    sc_list_2pc_free(iq->sc_resume_2pc);
    free(iq);
    /* after the abort above, which still writes */
    if (transfer_master)
        sc_transfer_master();
    return rc;
}

/* Finalize thread for the non-multitable_ddl timepart ALTER TABLE resume path.
 * SCs were started by start_schema_change() in verify_sc_resumed_for_all_shards(),
 * not by bplog_schemachange_run(), so no scs_status entries exist.
 * Go directly to _resume_sc_multiddl_txn_finalize which uses nothrevent to sync. */
void *resume_sc_tpt_finalize_thd(void *arg)
{
    struct ireq *iq = (struct ireq *)arg;

    comdb2_name_thread(__func__);
    backend_thread_event(thedb, COMDB2_THR_EVENT_START);

    int rc = _resume_sc_multiddl_txn_finalize(iq, 0);
    if (rc) {
        logmsg(LOGMSG_ERROR, "%s failed to finalize rc %d\n", __func__, rc);
    }

    backend_thread_event(thedb, COMDB2_THR_EVENT_DONE);
    return NULL;
}

void *resume_sc_multiddl_txn_finalize_thd(void *arg)
{
    struct ireq *iq = (struct ireq *)arg;
    struct errstat xerr = {0};
    int downgraded = 0;

    if (iq->scs_status.count == 0) {
        if (iq->errstat.errval == 0) {
            logmsg(LOGMSG_ERROR, "%s NULL sc status list?\n", __func__);
        } else {
            /* failed to dispatch any sc object */
            logmsg(LOGMSG_ERROR, "Resuming sc failed with rc %d str \"%s\"\n", iq->errstat.errval, iq->errstat.errstr);
        }
        sc_list_2pc_free(iq->sc_resume_2pc);
        free(iq);
        return NULL;
    }

    comdb2_name_thread(__func__);
    backend_thread_event(thedb, COMDB2_THR_EVENT_START);

    /* we have submitted some schema changes;
     * wait for the async threads to finish here
     * NOTE: because the resume delegates most processing for a partition merge
     * to a thread that runs before iq->sc_pending even gets a change to be populated,
     * we first need to make sure we have that ran first and have the sc_pending updated
     * before trying to again wait for the actual completion in _resume_sc_multiddl_txn_finalize
     *
     * TODO: could signal them to stop early if iq->errstat.errval is set
     */
    struct schema_change_status *status, *tmp;
    LISTC_FOR_EACH_SAFE(&iq->scs_status, status, tmp, lnk)
    {
        /* wait for this sc to finish */
        Pthread_mutex_lock(&status->mtx);
        while (!status->async_done) {
            Pthread_cond_wait(&status->cond, &status->mtx);
        }
        Pthread_mutex_unlock(&status->mtx);
        if (!xerr.errval) {
            /* retrieve the first error */
            xerr = status->xerr;
        }
        if (status->xerr.errval == SC_MASTER_DOWNGRADE)
            downgraded = 1;
        _destroy_sc_status(iq, status);
    }

    if (xerr.errval) {
        logmsg(LOGMSG_ERROR, "%s failed to resume schema change, error %d %s\n", __func__, xerr.errval, xerr.errstr);
        /* Record the failure and still run the finalize routine: it checks
         * iq->errstat.errval and takes its abort_sc path, which is what backs
         * out the schema changes, clears sc_running and calls
         * osql_postabort_handle().  Returning early here instead would leak the
         * still-running state - the tables stay marked "schema change running"
         * forever and any merge thread already dispatched keeps going orphaned.
         * Keep any earlier error (bplog_schemachange_run may have set one).
         */
        if (!iq->errstat.errval)
            iq->errstat = xerr;
    }

    /* at this point, the schema changes have ran and are linked in sc_pending;
     * run the regular finalize routine; this waits for schema changes to finish
     */
    int rc = _resume_sc_multiddl_txn_finalize(iq, downgraded);
    if (rc) {
        logmsg(LOGMSG_ERROR, "%s failed to finalize rc %d\n", __func__, rc);
    }

    /* _resume_sc_multiddl_txn_finalize() frees iq on every return path (both
     * its commit and abort_sc labels), so iq must not be dereferenced or
     * freed again here. */
    backend_thread_event(thedb, COMDB2_THR_EVENT_DONE);

    return NULL;
}

/* Cancel sc's table's schema change if uuid's; returns -1 if it failed, so the sc_list must be kept */
static int _sc_mark_over_if_ours(struct schema_change_type *sc, uuid_t uuid, const char *us, const char *reason)
{
    void *packed = NULL;
    size_t packed_len = 0;
    int bdberr = 0;
    int rc = -1;

    if (sc_set_running(NULL, sc, sc->tablename, 1, gbl_myhostname, time(NULL), __func__, __LINE__)) {
        logmsg(LOGMSG_WARN, "%s uuid %s: table %s has a schema change running, leaving it\n", __func__, us,
               sc->tablename);
        return 0;
    }
    if (bdb_get_in_schema_change(NULL, sc->tablename, &packed, &packed_len, &bdberr) || bdberr != BDBERR_NOERROR) {
        logmsg(LOGMSG_ERROR, "%s uuid %s: failed to read schema change record of %s, bdberr %d\n", __func__, us,
               sc->tablename, bdberr);
        goto done;
    }
    if (packed) {
        struct schema_change_type *rec = new_schemachange_type();
        int ours = rec && !unpack_schema_change_type(rec, packed, packed_len) && !comdb2uuidcmp(rec->uuid, uuid);
        free_schema_change_type(rec);
        free(packed);
        if (!ours) {
            logmsg(LOGMSG_WARN, "%s uuid %s: schema change record of %s is another schema change's, leaving it\n",
                   __func__, us, sc->tablename);
            rc = 0;
            goto done;
        }
    }
    if (cancel_resume_schemachange(sc->tablename, reason) < 0) {
        logmsg(LOGMSG_ERROR, "%s uuid %s: failed to cancel schema change for %s\n", __func__, us, sc->tablename);
        goto done;
    }
    rc = 0;
done:
    sc_set_running(NULL, sc, sc->tablename, 0, gbl_myhostname, time(NULL), __func__, __LINE__);
    return rc;
}

/* Clear what do_ddl persisted for a cancelled sc_list, so no per-table resume
 * redoes it; returns -1 if any table failed, so the sc_list must be kept */
int _sc_list_mark_over(sc_list_t *scl, const char *reason)
{
    uuidstr_t us;
    int rc = 0;
    comdb2uuidstr(scl->uuid, us);
    for (int i = 0; i < scl->count; i++) {
        int size = (i < scl->count - 1) ? scl->offsets[i + 1] - scl->offsets[i]
                                        : scl->ser_scs_len - (scl->offsets[i] - scl->offsets[0]);
        uint8_t *p_buf = (uint8_t *)&scl->ser_scs[scl->offsets[i] - scl->offsets[0]];
        struct schema_change_type *sc = new_schemachange_type();
        if (!sc) {
            logmsg(LOGMSG_ERROR, "%s oom %d\n", __func__, __LINE__);
            return -1;
        }
        if (!buf_get_schemachange(sc, p_buf, p_buf + size)) {
            logmsg(LOGMSG_ERROR, "%s uuid %s failed to retrieve sc %d\n", __func__, us, i);
            rc = -1;
        } else if (sc_kind_runs_do_ddl(sc->kind) && _sc_mark_over_if_ours(sc, scl->uuid, us, reason)) {
            rc = -1;
        }
        free_schema_change_type(sc);
    }
    return rc;
}

/* Resumed participant: drop the sc_list or redo it, per the coordinator */
static void *resume_2pc_participant_thd(void *arg)
{
    sc_list_t *scl = arg;
    sc_list_2pc_t *dist = scl->dist;
    uuidstr_t us;

    comdb2_name_thread(__func__);
    backend_thread_event(thedb, COMDB2_THR_EVENT_START);
    comdb2uuidstr(scl->uuid, us);

    int rc;
    /* lost mastership since the resume started: leave it to the new master, through the retry */
    if (!bdb_amimaster(thedb->bdb_env) || bdb_lock_desired(thedb->bdb_env)) {
        rc = LOCK_DESIRED;
        goto done;
    }
    if (!dist->may_vote) {
        /* never voted, so the coordinator cannot have committed */
        logmsg(LOGMSG_WARN, "%s: 2pc schema change %s never voted, aborting it\n", __func__, dist->dist_txnid);
        disttxn_ddl_resume_aborted(dist);
        rc = HAS_ABORTED;
    } else {
        /* it may have voted yes, but has no prepared transaction left: the coordinator keeps a counted yes, and
         * aborts if it never counted one */
        logmsg(LOGMSG_WARN, "%s: 2pc schema change %s may have voted, resolving it with %s\n", __func__,
               dist->dist_txnid, dist->coordinator_dbname);
        rc = participant_wait_resumed_ddl(dist->dist_txnid, dist->coordinator_dbname, dist->coordinator_tier);
    }
    if (rc == HAS_COMMITTED) {
        /* the redo takes dist; a failure keeps the sc_list */
        dist->coordinator_committed = 1;
        if (resume_sc_multiddl_txn(scl, NULL))
            logmsg(LOGMSG_ERROR, "%s uuid %s: failed to redo committed 2pc schema change\n", __func__, us);
    } else if (rc == HAS_ABORTED) {
        logmsg(LOGMSG_WARN, "%s: aborting resumed 2pc schema change %s as participant\n", __func__, dist->dist_txnid);
        /* before deleting the sc_list, so a crash asks again */
        _sc_list_mark_over(scl, SC_DIST_ABORT_REASON);
        if (osql_delete_sc_list(scl->uuid, NULL))
            logmsg(LOGMSG_ERROR, "%s uuid %s failed to remove sc list\n", __func__, us);
        sc_2pc_resume_done(scl->uuid);
    } else {
        logmsg(LOGMSG_WARN, "%s uuid %s: lock desired or no longer master, retrying 2pc schema change %s\n", __func__,
               us, dist->dist_txnid);
    }

done:;
    int retry = (rc != HAS_COMMITTED && rc != HAS_ABORTED);
    sc_list_free(scl);
    /* lock-desired need not mean a new master: retry */
    if (retry)
        osql_resume_2pc_retry(scl->uuid);
    free(scl);
    backend_thread_event(thedb, COMDB2_THR_EVENT_DONE);
    return NULL;
}

/* Delete a cancelled sc_list in a transaction that waits for the replicants */
static int _delete_sc_list_replicated(uuid_t uuid)
{
    struct ireq iq;
    tran_type *tran = NULL;
    init_fake_ireq(thedb, &iq);
    int rc = trans_start_sc(&iq, NULL, &tran);
    if (rc)
        return rc;
    if ((rc = osql_delete_sc_list(uuid, tran)) != 0) {
        trans_abort(&iq, tran);
        return rc;
    }
    return trans_commit(&iq, tran, gbl_myhostname);
}

struct coordinator_abort {
    sc_list_t scl;
    int answering; /* it added the in-memory abort the participants are answered from */
};

/* Resumed coordinator: abort the sc_list after the upgrade, durably, and tell the participants */
static void *resume_2pc_coordinator_abort_thd(void *arg)
{
    struct coordinator_abort *ca = arg;
    sc_list_t *scl = &ca->scl;
    sc_list_2pc_t *dist = scl->dist;
    uuidstr_t us;
    int retry = 0;

    comdb2_name_thread(__func__);
    backend_thread_event(thedb, COMDB2_THR_EVENT_START);
    comdb2uuidstr(scl->uuid, us);

    /* first, so the participants back out without waiting for the commits below */
    disttxn_ddl_resume_aborted(dist);

    /* the commits wait for the upgrade to release the bdb lock, then for the replicants; in this order: a crash
     * in between repeats the abort */
    int rc = _sc_list_mark_over(scl, SC_DIST_ABORT_REASON);
    if (rc == 0)
        rc = _delete_sc_list_replicated(scl->uuid);
    if (rc == BDBERR_NOT_DURABLE) {
        /* committed here, not yet on a majority: the wait below covers it */
        rc = 0;
    }
    if (rc) {
        logmsg(LOGMSG_ERROR, "%s uuid %s: failed to abort 2pc schema change %s rc %d\n", __func__, us, dist->dist_txnid,
               rc);
        retry = bdb_amimaster(thedb->bdb_env);
        if (!retry)
            sc_2pc_resume_done(scl->uuid);
        goto done;
    }
    logmsg(LOGMSG_WARN, "%s uuid %s: aborted resumed 2pc schema change %s as coordinator\n", __func__, us,
           dist->dist_txnid);
    /* the participants are answered from memory until the slow path can tell them the abort */
    if (ca->answering && disttxn_wait_generation_durable())
        logmsg(LOGMSG_INFO, "%s uuid %s: lost mastership before 2pc schema change %s abort was durable\n", __func__, us,
               dist->dist_txnid);
    sc_2pc_resume_done(scl->uuid);

done:
    if (ca->answering)
        disttxn_ddl_resume_abort_end(dist->dist_txnid);
    sc_list_free(scl);
    if (retry)
        osql_resume_2pc_retry(scl->uuid);
    free(ca);
    backend_thread_event(thedb, COMDB2_THR_EVENT_DONE);
    return NULL;
}

/**
 * Resume schema change
 *
 */
int resume_sc_multiddl_txn(sc_list_t *scl, hash_t *tables)
{
    LISTC_T(struct schema_change_type) scs;
    struct schema_change_type *sc, *tmp;
    int i, size;
    uuidstr_t us;
    int rc = 0;
    int resume = bdb_attr_get(thedb->bdb_attr, BDB_ATTR_SC_RESUME_AUTOCOMMIT) ?
        SC_RESUME : SC_NEW_MASTER_RESUME;

    comdb2uuidstr(scl->uuid, us);
    listc_init(&scs, offsetof(struct schema_change_type, scs_lnk));

    for (i = 0; i < scl->count; i++) {
        size =  (i < scl->count - 1) ? scl->offsets[i+1] - scl->offsets[i] :
            scl->ser_scs_len - (scl->offsets[i] - scl->offsets[0]);
        uint8_t *p_buf = (uint8_t*)&scl->ser_scs[scl->offsets[i] - scl->offsets[0]];
        uint8_t *p_buf_end = p_buf + size;

        sc = new_schemachange_type();
        if (!sc) {
            logmsg(LOGMSG_ERROR, "%s oom %d\n", __func__, __LINE__);
            goto early_error;
        }
        listc_abl(&scs, sc);
        if (!buf_get_schemachange(sc, p_buf, p_buf_end)) {
            logmsg(LOGMSG_ERROR, "%s uuid %s failed to retrieve sc\n",
                   __func__, us);
            goto early_error;
        }
        /* the caller must not also resume this table on its own */
        if (tables && !hash_find_readonly(tables, sc->tablename)) {
            char *name = strdup(sc->tablename);
            if (name)
                hash_add(tables, name);
        }
        /* only schema changes going through do_ddl() persist state to pick up
         * (sc seed, in-schema-change record); the rest (sp, trigger, lua func)
         * have nothing to resume from and must start as new
         */
        if (sc_kind_runs_do_ddl(sc->kind))
            sc->resume = resume;
    }

    /* one resume of a 2pc sc_list at a time */
    if (scl->dist && !scl->dist->resuming && !sc_2pc_resume_begin(scl->dist, scl->uuid)) {
        logmsg(LOGMSG_INFO, "%s uuid %s: 2pc schema change %s is being resumed already\n", __func__, us,
               scl->dist->dist_txnid);
        goto free_scs;
    }

    /* still prepared (the upgrade's abort failed): the coordinator decides */
    if (scl->dist && !scl->dist->is_coordinator && disttxn_is_prepared(scl->dist->dist_txnid)) {
        logmsg(LOGMSG_WARN, "%s uuid %s: 2pc schema change %s is prepared, leaving it to coordinator %s\n", __func__,
               us, scl->dist->dist_txnid, scl->dist->coordinator_dbname);
        goto free_scs;
    }

    /* a resumed coordinator never decided: abort it, in its own thread, as this may run in the upgrade */
    if (scl->dist && scl->dist->is_coordinator) {
        logmsg(LOGMSG_WARN, "%s uuid %s: aborting resumed 2pc schema change %s as coordinator\n", __func__, us,
               scl->dist->dist_txnid);
        struct coordinator_abort *ca = calloc(1, sizeof(struct coordinator_abort));
        if (!ca) {
            logmsg(LOGMSG_ERROR, "%s oom %d\n", __func__, __LINE__);
            osql_resume_2pc_retry(scl->uuid);
            rc = ERR_SC;
            goto free_scs;
        }
        /* participants asking this master are told before the abort commits */
        ca->answering = !disttxn_ddl_resume_abort_begin(scl->dist->dist_txnid);
        ca->scl = *scl;
        scl->offsets = NULL;
        scl->ser_scs = NULL;
        scl->dist = NULL;
        pthread_t tid;
        Pthread_create(&tid, &gbl_pthread_attr_detached, resume_2pc_coordinator_abort_thd, ca);
        goto free_scs;
    }

    /* a participant asks its coordinator first, in its own thread */
    if (scl->dist && !scl->dist->is_coordinator && !scl->dist->coordinator_committed) {
        /* reserved until the outcome is known (sc_2pc_resume_done) */
        LISTC_FOR_EACH(&scs, sc, scs_lnk)
        {
            sc_2pc_reserve_sc(scl->uuid, sc);
        }
        sc_list_t *own = malloc(sizeof(sc_list_t));
        if (!own) {
            logmsg(LOGMSG_ERROR, "%s oom %d\n", __func__, __LINE__);
            osql_resume_2pc_retry(scl->uuid);
            rc = ERR_SC;
            goto free_scs;
        }
        *own = *scl;
        scl->offsets = NULL;
        scl->ser_scs = NULL;
        scl->dist = NULL;
        pthread_t tid;
        Pthread_create(&tid, &gbl_pthread_attr_detached, resume_2pc_participant_thd, own);
        goto free_scs;
    }

    /* this is freed in the finalizing thread resume_sc_multiddl_txn_finalize_thd */
    struct ireq *iq = calloc(1, sizeof(struct ireq));
    if (!iq) {
        logmsg(LOGMSG_ERROR, "%s oom %d\n", __func__, __LINE__);
        goto early_error;
    }
    init_fake_ireq(thedb, iq);
    /* iq owns it from here */
    iq->sc_resume_2pc = scl->dist;
    scl->dist = NULL;

    /* this starts schema changes;
     * - the async phase is done here, though alter and merge operations
     *   are executed in a parallel thread, spawn after we set sc_genids
     *   for source database
     * - yet another thread will finalize all sc-s in one transaction after
     *   waiting for them to finish (by means of scs_status)
     *
     */
    struct sc_tran_ctx *ctx = sc_tran_ctx_new();
    rc = bplog_schemachange_run(iq, scl->uuid, &scs, ctx);
    if (ctx)
        sc_tran_ctx_put(ctx); /* no client to publish to; the schema changes hold it */
    /* iq->sc_pending alone is not a reliable "nothing started" test: a resumed
     * partition merge returns after dispatching a thread that links into
     * sc_pending later, and still uses iq until it signals its status
     */
    if (rc && _sc_statuses_done(iq) && !iq->sc_pending) {
        /* nothing got started, there is nothing to unwind */
        logmsg(LOGMSG_ERROR, "%s uuid %s failed to start, rc %d\n", __func__, us, rc);
        struct schema_change_status *status, *tmp;
        LISTC_FOR_EACH_SAFE(&iq->scs_status, status, tmp, lnk)
        {
            _destroy_sc_status(iq, status);
        }
        /* SCDONE marks a failure that is not resumable (anything but a master
         * downgrade); remove the sc list, otherwise every new master would
         * try, and fail, to resume it again
         */
        /* the coordinator committed: keep it */
        if (iq->sc_resume_2pc) {
            logmsg(LOGMSG_ERROR, "%s uuid %s: redo of committed 2pc schema change %s failed to start\n", __func__, us,
                   iq->sc_resume_2pc->dist_txnid);
            osql_resume_2pc_retry(scl->uuid);
        } else if (iq->osql_flags & OSQL_FLAGS_SCDONE) {
            if (osql_delete_sc_list(scl->uuid, NULL))
                logmsg(LOGMSG_ERROR, "%s uuid %s failed to remove sc list\n", __func__, us);
            else
                logmsg(LOGMSG_INFO, "%s uuid %s removed sc list that cannot be resumed\n", __func__, us);
        }
        sc_list_2pc_free(iq->sc_resume_2pc);
        free(iq);
        return -1;
    }
    if (rc) {
        logmsg(LOGMSG_ERROR, "%s uuid %s failed to run sc\n", __func__, us);
        /* make sure we have an error code */
        if (iq->errstat.errval == 0) {
            errstat_set_rcstrf(&iq->errstat, rc = ERR_SC, "generic schema change error");
        }
        /* bplog_schemachange_run freed any sc that was not submitted successfully
         * for the rest, we still need run finalize thread to sync with the async
         * threads and backout any async phase artifacts before freeing the sc objects as well
         * FALL-THROUGH HERE
         */
    }
    /* if some of them did start, the finalize thread has to run: it checks
     * sc_rc for each schema change and backs the whole set out.  Return 0 so
     * that the remaining sc lists still get resumed.
     */

    pthread_t tid;
    Pthread_create(&tid, &gbl_pthread_attr_detached, resume_sc_multiddl_txn_finalize_thd, iq);
    return rc;

early_error:
    rc = ERR_SC;
    /* retry the sc_list; its tables are not resumed one by one */
    if (scl->dist) {
        logmsg(LOGMSG_ERROR, "%s uuid %s: 2pc schema change %s failed to resume\n", __func__, us,
               scl->dist->dist_txnid);
        osql_resume_2pc_retry(scl->uuid);
    }
free_scs:
    /* free sc objects there if we fail early */
    LISTC_FOR_EACH_SAFE(&scs, sc, tmp, scs_lnk)
    {
        listc_rfl(&scs, sc);
        free_schema_change_type(sc);
    }
    return rc;
}
