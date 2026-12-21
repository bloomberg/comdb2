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

#include <unistd.h>
#include <poll.h>

#include <memory_sync.h>
#include <str0.h>
#include <views.h>

#include "schemachange.h"
#include "sc_global.h"
#include "sc_logic.h"
#include "sc_util.h"
#include "sc_struct.h"
#include "sc_queues.h"
#include "sc_schema.h"
#include "sc_lua.h"
#include "sc_add_table.h"
#include "sc_alter_table.h"
#include "sc_fastinit_table.h"
#include "sc_stripes.h"
#include "sc_drop_table.h"
#include "sc_rename_table.h"
#include "sc_view.h"
#include "sc_import.h"
#include "logmsg.h"
#include "comdb2_atomic.h"
#include "sc_callbacks.h"
#include "views.h"
#include "bdb_int.h"
#include "disttxn.h"
#include <debug_switches.h>

void comdb2_cheapstack_sym(FILE *f, char *fmt, ...);

extern int gbl_is_physical_replicant;

int gbl_multitable_ddl = 0;

/**** Utility functions */

static enum thrtype prepare_sc_thread(struct schema_change_type *s)
{
    struct thr_handle *thr_self = thrman_self();
    enum thrtype oldtype = THRTYPE_UNKNOWN;

    if (s->kind != SC_PARTIALUPRECS)
        logmsg(LOGMSG_DEBUG, "Starting a schemachange thread\n");

    if (!s->nothrevent) {
        if (thr_self) {
            thread_started("schema change");
            oldtype = thrman_get_type(thr_self);
            thrman_change_type(thr_self, THRTYPE_SCHEMACHANGE);
        } else
            thr_self = thrman_register(THRTYPE_SCHEMACHANGE);
        if (!s->nothrevent) {
            backend_thread_event(thedb, COMDB2_THR_EVENT_START);
            logmsg(LOGMSG_INFO, "Preparing schema change read write thread\n");
        }
    }
    return oldtype;
}

static void reset_sc_thread(enum thrtype oldtype, struct schema_change_type *s)
{
    struct thr_handle *thr_self = thrman_self();
    if (!s->nothrevent) {
        backend_thread_event(thedb, COMDB2_THR_EVENT_DONE);

        /* restore our  thread type to what it was before */
        if (oldtype != THRTYPE_UNKNOWN) thrman_change_type(thr_self, oldtype);
    }
}

/* if we're using the low level meta table and we are doing a normal change,
 * mark the table as being in a schema change so that if we are interrupted
 * the new master knows to resume
 * We mark schemachange over in mark_schemachange_over()
 */
static int mark_sc_in_llmeta_tran(struct schema_change_type *s, void *trans)
{
    int bdberr;
    int rc = SC_OK;
    void *packed_sc_data = NULL;
    size_t packed_sc_data_len;
    uuidstr_t us;
    comdb2uuidstr(s->uuid, us);
    logmsg(LOGMSG_INFO, "%s: table '%s' rqid [%llx %s]\n", __func__,
           s->tablename, s->rqid, us);
    if (pack_schema_change_type(s, &packed_sc_data, &packed_sc_data_len)) {
        sc_errf(s, "could not pack the schema change data for storage in "
                   "low level meta table\n");
        return SC_LLMETA_ERR;
    } else {
        unsigned retries;
        unsigned max_retries = 10;

        /* mark the schema change in progress in the low level meta table,
         * retry several times */
        for (retries = 0;
             retries < max_retries &&
             (bdb_set_in_schema_change(trans, s->tablename, packed_sc_data,
                                       packed_sc_data_len, &bdberr) ||
              bdb_set_schema_change_status(
                  trans, s->tablename, s->iq->sc_seed, 0, packed_sc_data,
                  packed_sc_data_len, BDB_SC_RUNNING, NULL, &bdberr) ||
              bdberr != BDBERR_NOERROR);
             ++retries) {
            sc_errf(s, "could not mark schema change in progress in the "
                       "low level meta table, retrying ...\n");
            sleep(1);
        }
        if (retries >= max_retries) {
            sc_errf(s, "could not mark schema change in progress in the "
                       "low level meta table, giving up after %u retries\n",
                    retries);
            rc = SC_LLMETA_ERR;
            if (s->resume) {
                sc_errf(s, "failed to resume schema change, downgrading to "
                           "give another master a shot\n");
                bdb_transfermaster(thedb->static_table.handle);
            }
        }
    }

    free(packed_sc_data);
    return rc;
}

static int mark_sc_in_llmeta(struct schema_change_type *s)
{
    return mark_sc_in_llmeta_tran(s, NULL);
}

static int propose_sc(struct schema_change_type *s)
{
    /* Check that all nodes are ready to do this schema change. */
    int rc = broadcast_sc_start(s->tablename, s->iq->sc_seed, s->iq->sc_host,
                                time(NULL));
    if (rc != 0) {
        rc = SC_PROPOSE_FAIL;
        sc_errf(s, "unable to gain agreement from all nodes to do schema "
                   "change\n");
        sc_errf(s, "check that all nodes are connected ('send bdb "
                   "cluster')\n");
    } else {
        /* if we're not actually changing the schema then everything is fully
         * replicated so we don't actually need all the replicants online to
         * do this safely.  this helps save fastinit. */
        if (!s->same_schema) {
            if (check_sc_ok(s) != 0) {
                rc = SC_PROPOSE_FAIL;
            } else {
                rc = broadcast_sc_ok();
                if (rc != 0) {
                    sc_errf(s, "cannot perform schema change; not all nodes "
                               "acknowledged readiness\n");
                    rc = SC_PROPOSE_FAIL;
                }
            }
        }

        if (s->force) {
            sc_printf(s, "Performing schema change regardless in force "
                         "mode\n");
            rc = SC_OK;
        }
    }
    return rc;
}

/* downgraded: the schema change returned SC_MASTER_DOWNGRADE (a downgrade it
 * started itself has already let schema changes run again, see
 * sc_transfer_master()) */
static int master_downgrading(struct schema_change_type *s, int downgraded)
{
    if (downgraded || get_stopsc(__func__, __LINE__)) {
        if (!s->nothrevent)
            backend_thread_event(thedb, COMDB2_THR_EVENT_DONE);
        if (s->sb) {
            cdb2buf_printf(s->sb, "!Master node downgrading - new master will "
                               "resume schemachange\n");
            cdb2buf_close(s->sb);
            s->sb = NULL;
        }
        logmsg(
            LOGMSG_WARN,
            "Master node downgrading - new master will resume schemachange\n");
        return SC_MASTER_DOWNGRADE;
    }
    return SC_OK;
}

static void free_sc(struct schema_change_type *s)
{
    int views_locked = s->views_locked;

    free_schema_change_type(s);
    /* free any memory csc2 allocated when parsing schema */

    /* Bail out if we're in a time partition rollout otherwise
       we may deadlock with a regular schema change. The time partition
       rollout will invoke csc2_free_all() without holding views_lk. */
    if (views_locked)
        return;

    csc2_free_all();
}

static void stop_and_free_sc(struct ireq *iq, int rc,
                             struct schema_change_type *s, int do_free)
{
    if (s->kind != SC_PARTIALUPRECS) {
        if (rc != 0) {
            logmsg(LOGMSG_INFO, "Schema change returning FAILED\n");
            cdb2buf_printf(s->sb, "FAILED\n");
        } else {

            /* stop_and_free_sc is called by:
             *    queuedb_cron_event (which holds schema-lk)
             *    comdb2sc.tsk (does not hold schema-lk here)
             */
            if (s->is_comdb2sc) {
                assert_no_schema_lk();
                trans_wait_for_last_seqnum(iq, gbl_myhostname);
            }

            logmsg(LOGMSG_INFO, "Schema change returning SUCCESS\n");
            cdb2buf_printf(s->sb, "SUCCESS\n");
        }
    }
    if (rc && iq->sc->kind == SC_ADDTABLE && rc != SC_TABLE_ALREADY_EXIST) {
        if (iq->sc->db) {
            delete_temp_table(iq, iq->sc->db);
        }
        if (iq->sc->already_finalized) {
            rem_dbtable_from_thedb_dbs(iq->sc->db);
        }
    }

    if (do_free) {
        /* this is for non-bplog schema changes; if we free, mark this done too */
        sc_set_running(iq, s, s->tablename, 0, NULL, 0, __func__, __LINE__);
        free_sc(s);
    }
}

static int set_original_tablename(struct schema_change_type *s)
{
    struct dbtable *db = get_dbtable_by_name(s->tablename);
    if (db) {
        strncpy0(s->tablename, db->tablename, sizeof(s->tablename));
        return 0;
    }
    return 1;
}

int do_upgrade_table(struct schema_change_type *s, struct ireq *unused)
{
    int rc;

    set_original_tablename(s);

    if (!s->resume) set_sc_flgs(s);
    if ((rc = mark_sc_in_llmeta(s))) return rc;

    if (rc == SC_OK) rc = do_upgrade_table_int(s);

    if (rc) {
        mark_schemachange_over(s->tablename);
    } else if (s->finalize) {
        rc = finalize_upgrade_table(s);
    } else {
        rc = SC_COMMIT_PENDING;
    }

    return rc;
}

int replication_only_error_code(int rc)
{
    switch (rc) {
    case -1:
    case BDBERR_NOT_DURABLE:
        return 1;
    }
    return 0;
}

int llog_scdone_rename_wrapper(bdb_state_type *bdb_state,
                               struct schema_change_type *s, tran_type *tran,
                               int *bdberr)
{
    int rc;
    char *mashup = NULL;
    int oldlen = 0;
    int newlen = 0;

    if (s->db) {
        mashup = s->tablename;
        oldlen = strlen(s->tablename) + 1;

        /* embed new name after old name if rename */
        if (s->done_type == rename_table || s->done_type == alias_table) {
            char *dst;
            if (s->done_type == alias_table && s->db->sqlaliasname) {
                dst = s->db->sqlaliasname;
            } else {
                dst = s->db->tablename;
            }
            newlen = strlen(dst) + 1;
            mashup = alloca(oldlen + newlen);
            memcpy(mashup, s->tablename, oldlen); /* old */
            memcpy(mashup + oldlen, dst, newlen); /* new */
        } else if (s->done_type == add && s->partition.type == PARTITION_ADD_GENSHARD) {
            char *key = "dbnames";
            newlen = strlen(key) + 1;
            mashup = alloca(oldlen + newlen);
            memcpy(mashup, s->tablename, oldlen);
            memcpy(mashup + oldlen, key, newlen);
        }
    }
    if (!tran)
        rc = bdb_llog_scdone(bdb_state, s->done_type, mashup, oldlen + newlen,
                             1, bdberr);
    else
        rc = bdb_llog_scdone_tran(bdb_state, s->done_type, tran, mashup,
                                  oldlen + newlen, bdberr);

    return rc;
}

/*
** Start transaction if not passed in (comdb2sc.tsk)
** If started transaction, then
**   1. also commit it
**   2. log scdone here
*/
static int do_finalize(ddl_t func, struct ireq *iq,
                       struct schema_change_type *s, tran_type *input_tran)
{
    int rc, bdberr = 0;
    tran_type *tran = input_tran;
    tran_type *ltran, *ptran;

    if (input_tran == NULL) {
        rc = get_schema_change_txns(iq, &ltran, &ptran, &tran);
        if (rc) {
            sc_errf(s, "Failed to start finalize transaction %d\n", -rc);
            return -1;
        }
    }
    uint64_t sc_nrecs = 0;
    if (s->db)
        sc_nrecs = s->db->sc_nrecs; // take a copy, func will clear to 0

    rc = func(iq, s, tran);

    if (rc) {
        if (input_tran == NULL)
            goto abort;
        return rc;
    }

    if ((rc = mark_schemachange_over_tran(s->tablename, tran))) {
        if (input_tran == NULL)
            goto abort;
        return rc;
    }

    if (bdb_set_schema_change_status(tran, s->tablename, iq->sc_seed, sc_nrecs,
                                     NULL, 0, BDB_SC_COMMITTED, NULL,
                                     &bdberr) ||
        bdberr != BDBERR_NOERROR) {
        logmsg(LOGMSG_ERROR,
               "%s: failed to set bdb schema change status, bdberr %d\n",
               __func__, bdberr);
    }

    if (input_tran == NULL) {
        if (debug_switch_fake_sc_replication_timeout()) {
            logmsg(LOGMSG_USER,
                   "Forcing replication error table %s '%s' for tran %p\n",
                   bdb_get_scdone_str(s->done_type), s->tablename, tran);
        }

        rc = llog_scdone_rename_wrapper(thedb->bdb_env, s, tran, &bdberr);
        if (rc || bdberr != BDBERR_NOERROR) {
            sc_errf(s, "Failed to send scdone rc=%d bdberr=%d\n", rc, bdberr);
            rc = -1;
            goto abort;
        }

        if (s->keep_locked) {
            rc = trans_commit(iq, tran, gbl_myhostname);
        } else {
            rc = trans_commit_adaptive(iq, tran, gbl_myhostname);
        }
        if (debug_switch_fake_sc_replication_timeout())
            rc = -1;
        if (rc && !replication_only_error_code(rc)) {
            sc_errf(s, "Failed to commit finalize transaction\n");
            trans_abort_logical(iq, ltran, NULL, 0, NULL, 0);
            return rc;
        }

        rc = trans_commit_logical(iq, ltran, gbl_myhostname, 0, 1, NULL, 0, NULL, 0);
        if (replication_only_error_code(rc)) {
            logmsg(LOGMSG_WARN, "%s: trans_commit_logical failed to replicate\n", __func__);
        } else if (rc) {
            logmsg(LOGMSG_FATAL, "%s: trans_commit_logical failed with rc %d\n", __func__, rc);
            abort();
        }

        sc_del_unused_files(s->db);
    } else {
        int bdberr = 0;
        rc = llog_scdone_rename_wrapper(thedb->bdb_env, s, tran, &bdberr);
        if (rc || bdberr != BDBERR_NOERROR) {
            sc_errf(s, "Failed to send scdone rc=%d bdberr=%d\n", rc, bdberr);
            return -1;
        }
    }
    return rc;
abort:
    trans_abort(iq, tran);
    trans_abort_logical(iq, ltran, NULL, 0, NULL, 0);
    mark_schemachange_over(s->tablename);
    sc_del_unused_files(s->db);
    return rc;
}

static int check_table_version(struct ireq *iq, struct schema_change_type *sc)
{
    if (sc->kind == SC_ADDTABLE || sc->resume || sc->fix_tp_badvers)
        return 0;
    int rc, bdberr;
    unsigned long long version;
    rc = bdb_table_version_select(sc->tablename, NULL, &version, &bdberr);
    if (rc != 0) {
        errstat_set_strf(&iq->errstat,
                         "failed to get version for table:%s rc:%d",
                         sc->tablename, rc);
        iq->errstat.errval = ERR_SC;
        return SC_INTERNAL_ERROR;
    }
    if (sc->usedbtablevers != version) {
        errstat_set_strf(&iq->errstat,
                         "stale version for table:%s master:%llu replicant:%d",
                         sc->tablename, version, sc->usedbtablevers);
        iq->errstat.errval = ERR_SC;
        return SC_INTERNAL_ERROR;
    }
    return 0;
}

int gbl_sc_commit_map_checkpoint_timeout_ms = 10 * 60 * 1000;
int gbl_debug_sc_commit_map_checkpoint_hold = 0;
int gbl_debug_sc_commit_map_checkpoint_fail = 0;

static int sc_commit_map_barrier_stop(void *p)
{
    struct schema_change_type *sc;
    if (get_stopsc(__func__, __LINE__))
        return SC_MASTER_DOWNGRADE;
    if (gbl_sc_abort)
        return SC_ABORTED;
    for (sc = p; sc; sc = sc->sc_next) {
        if ((sc->db && sc->db->sc_abort) || sc_is_aborting(sc))
            return SC_ABORTED;
    }
    return 0;
}

/* The converters that skipped the commit LSN map have all finished when this
 * runs, so their commits are all below the current LSN, M.  Before the schema
 * changes that are finalized together (iq->sc_pending, or one schema change
 * finalized on its own) publish anything, take one checkpoint whose recovery LSN
 * is past M, so no snapshot that can read a replacement needs those commits.
 * Not under the schema lock: the transactions holding the checkpoint back may
 * need it.  If one still does after sc_commit_map_checkpoint_timeout_ms, ask the
 * caller for a new master (SC_TRANSFER_MASTER, see sc_transfer_master()): the
 * downgrade aborts it, and the next master resumes the schema changes and takes
 * its own checkpoint.  Fail instead when a prepared transaction holds it back:
 * the next master would recover it and be held back the same way.  On failure
 * the callers back the schema changes out as after a failed conversion.
 * Every failure releases the schema changes or backs them out, and either waits
 * for their logical redo threads, which nothing has stopped (a real downgrade
 * does, through stopsc).  Stop them as a failed converter does: once the
 * converters are done nothing else reads sc_thd_failed, so it backs nothing out
 * and leaves llmeta for the next master to resume from.
 * Returns 0, SC_TRANSFER_MASTER, SC_MASTER_DOWNGRADE (the next master resumes),
 * SC_ABORTED, or -1. */
int sc_commit_map_barrier(struct ireq *iq, struct schema_change_type *list)
{
    struct schema_change_type *sc, *s = NULL;
    unsigned int file, offset;
    int rc;

    for (sc = list; sc && !s; sc = sc->sc_next) {
        if (sc->sc_skip_commit_map)
            s = sc;
    }
    if (!s)
        return 0;

    if (iq->sc_locked) {
        sc_errf(s, "Cannot wait for the commit LSN map checkpoint under the schema lock\n");
        rc = -1;
        goto out;
    }

    if (gbl_debug_sc_commit_map_checkpoint_hold)
        sc_printf(s, "[%s] holding before the commit LSN map checkpoint\n", s->tablename);
    while (gbl_debug_sc_commit_map_checkpoint_hold && sc_commit_map_barrier_stop(list) == 0)
        poll(NULL, 0, 100);

    bdb_get_current_lsn(thedb->bdb_env, &file, &offset);
    rc = bdb_checkpoint_past_lsn(thedb->bdb_env, file, offset, gbl_sc_commit_map_checkpoint_timeout_ms,
                                 sc_commit_map_barrier_stop, list);
    if (rc == -2) {
        sc_errf(s, "Commit LSN map checkpoint blocked for %d ms, transferring mastership\n",
                gbl_sc_commit_map_checkpoint_timeout_ms);
        rc = SC_TRANSFER_MASTER;
        goto out;
    } else if (rc == -3) {
        sc_errf(s,
                "A prepared transaction holds the commit LSN map checkpoint back after %d ms; a new master "
                "would recover it, so mastership stays here\n",
                gbl_sc_commit_map_checkpoint_timeout_ms);
        rc = -1;
    }
    if (rc == 0 && gbl_debug_sc_commit_map_checkpoint_fail)
        rc = -1;

    if (rc == SC_MASTER_DOWNGRADE)
        sc_errf(s, "Master downgrading before the commit LSN map checkpoint\n");
    else if (rc == SC_ABORTED)
        sc_errf(s, "Schema change aborted before the commit LSN map checkpoint\n");
    else if (rc)
        sc_errf(s, "Failed to checkpoint past the converter commits\n");
    else
        sc_printf(s, "[%s] checkpoint is past the converter commits at %u:%u\n", s->tablename, file, offset);

out:
    for (sc = list; rc && sc; sc = sc->sc_next)
        sc->sc_thd_failed = -1;
    return rc;
}

/* For SC_TRANSFER_MASTER from the commit LSN map checkpoint: can mastership be
 * handed over?  Not without another node, nor with
 * abort_during_downgrade_if_scs_dont_stop.  If it can, the caller releases the
 * schema changes as for any downgrade, while this node can still write, and then
 * calls sc_transfer_master(); the next master resumes them.
 * Returns SC_MASTER_DOWNGRADE, or -1 to back them out. */
extern int gbl_abort_during_downgrade_if_scs_dont_stop;
int sc_transfer_master_rc(struct schema_change_type *s)
{
    if (bdb_is_an_unconnected_master(thedb->bdb_env)) {
        sc_errf(s, "No node to hand mastership to\n");
        return -1;
    }
    if (gbl_abort_during_downgrade_if_scs_dont_stop) {
        sc_errf(s, "Not transferring mastership with abort_during_downgrade_if_scs_dont_stop on\n");
        return -1;
    }
    return SC_MASTER_DOWNGRADE;
}

/* After sc_transfer_master_rc() and the release of the schema changes */
void sc_transfer_master(void)
{
    bdb_transfermaster(thedb->bdb_env);
    if (bdb_iam_master(thedb->bdb_env) && thedb->master == gbl_myhostname)
        logmsg(LOGMSG_ERROR, "%s: mastership was not transferred; the schema change resumes on the next master\n",
               __func__);
}

/* from a schema change thread, released for the transfer: master_downgrading()
 * has ended its bdb thread registration */
static void sc_thread_transfer_master(void)
{
    backend_thread_event(thedb, COMDB2_THR_EVENT_START);
    sc_transfer_master();
    backend_thread_event(thedb, COMDB2_THR_EVENT_DONE);
}

static int do_ddl(ddl_t pre, ddl_t post, struct ireq *iq,
                  struct schema_change_type *s, tran_type *tran)
{
    int rc, bdberr = 0;

    if (s->resume == SC_OSQL_RESUME) {
        return s->sc_rc;
    }
    if (s->done_type != user_view) {
        set_original_tablename(s);
        if ((rc = check_table_version(iq, s)) != 0) { // non-tran ??
            goto end;
        }
    }
    if (!s->resume) {
        set_sc_flgs(s);

        rc = trim_sc_history_entries(NULL, s->tablename);
        if (rc)
            logmsg(LOGMSG_ERROR,
                   "Cant cleanup comdb2_sc_history and keep last entries\n");
    }
    if ((rc = mark_sc_in_llmeta_tran(s, NULL))) // non-tran ??
        goto end;

    if (!s->resume && s->done_type == alter &&
        bdb_attr_get(thedb->bdb_attr, BDB_ATTR_SC_DETACHED)) {
        sc_printf(s, "Starting Schema Change with seed 0x%llx\n",
                  flibc_htonll(iq->sc_seed));
        cdb2buf_printf(s->sb, "SUCCESS\n");
        s->sc_rc = SC_DETACHED;
    }

    rc = pre(iq, s, NULL);                            // non-tran ??
    if (s->done_type == alter && master_downgrading(s, rc == SC_MASTER_DOWNGRADE)) {
        s->sc_rc = SC_MASTER_DOWNGRADE;
        errstat_set_strf(
            &iq->errstat,
            "Master node downgrading - new master will resume schemachange\n");
        return SC_MASTER_DOWNGRADE;
    }
    if (rc == SC_PAUSED) {
        errstat_set_strf(&iq->errstat, "Schema change was paused");
        if (bdb_set_schema_change_status(NULL, s->tablename, iq->sc_seed, 0,
                                         NULL, 0, BDB_SC_PAUSED, NULL,
                                         &bdberr) ||
            bdberr != BDBERR_NOERROR) {
            logmsg(LOGMSG_ERROR,
                   "%s: failed to set bdb schema change status, bdberr %d\n",
                   __func__, bdberr);
        }
        return rc;
    } else if (rc == SC_PREEMPTED) {
        errstat_set_strf(&iq->errstat, "Schema change was preempted");
        return rc;
    } else if (rc) {
        if (rc == SC_ABORTED)
            errstat_set_strf(&iq->errstat, "Schema change was aborted");
        mark_schemachange_over_tran(s->tablename, NULL); // non-tran ??
        if (bdb_set_schema_change_status(
                NULL, s->tablename, iq->sc_seed, 0, NULL, 0, BDB_SC_ABORTED,
                errstat_get_str(&iq->errstat), &bdberr) ||
            bdberr != BDBERR_NOERROR) {
            logmsg(LOGMSG_ERROR,
                   "%s: failed to set bdb schema change status, bdberr %d\n",
                   __func__, bdberr);
        }
    } else if (s->preempted == SC_ACTION_RESUME ||
               s->kind == SC_ALTERTABLE_PENDING) {
        s->finalize = 0;
        rc = SC_COMMIT_PENDING;
    } else if (s->finalize) {
        int local_lock = 0;
        if (!iq->sc_locked) {
            wrlock_schema_lk();
            local_lock = 1;
        }
        rc = do_finalize(post, iq, s, tran);
        if (!rc && !s->is_osql) {
            create_sqlmaster_records(tran);
            create_sqlite_master();
        }
        if (local_lock)
            unlock_schema_lk();
        if (s->done_type == fastinit && gbl_replicate_local)
            local_replicant_write_clear(iq, tran, s->db);
    } else {
        rc = SC_COMMIT_PENDING;
    }
end:
    s->sc_rc = rc;
    return rc;
}

int do_alter_queues(struct schema_change_type *s, struct ireq *unused)
{
    int rc;

    set_original_tablename(s);

    if (!s->resume) set_sc_flgs(s);

    rc = propose_sc(s);

    if (rc == SC_OK) rc = do_alter_queues_int(s);

    if (master_downgrading(s, 0))
        return SC_MASTER_DOWNGRADE;

    if (gbl_pushlogs_after_sc)
        push_next_log();

    return rc;
}

int do_alter_stripes(struct schema_change_type *s, struct ireq *unused)
{
    int rc;

    set_original_tablename(s);

    if (!s->resume) set_sc_flgs(s);

    rc = do_alter_stripes_int(s);

    if (master_downgrading(s, 0))
        return SC_MASTER_DOWNGRADE;

    if (gbl_pushlogs_after_sc)
        push_next_log();

    s->finalize = 1;
    return rc;
}

char *get_ddl_type_str(struct schema_change_type *s)
{
    char *sc_labels[] = {
        "UNKNOWN",    "ALTER QUEUE",   "ALTER STRIPE", "QUEUE_DB",
        "QUEUE_DB",   "VIEW",          "VIEW",         "ADDSP",
        "DELSP",      "DEFAULTSP",     "SHOWSP",       "IS_TRIGGER",
        "IS_TRIGGER", "IS_SFUNC",      "IS_SFUNC",     "IS_AFUNC",
        "IS_AFUNC",   "UPGRADE",       "UPGRADE",      "DROP",
        "TRUNCATE",   "CREATE",        "RENAME",       "ALIAS",
        "ALTER",      "ALTER_PENDING", "REBUILD",      "ALTER_INDEX",
        "DROP_INDEX", "REBUILD_INDEX"};

    return sc_labels[s->kind];
}

char *get_ddl_csc2(struct schema_change_type *s)
{
    return s->newcsc2 ? s->newcsc2 : "";
}
int do_add_view(struct ireq *iq, struct schema_change_type *s, tran_type *tran);
int do_drop_view(struct ireq *iq, struct schema_change_type *s,
                 tran_type *tran);

/* in sync with enum schema_change_kind ! */
struct {
    int run_do_ddl;
    scdone_t type;
    ddl_t pre;
    ddl_t post;
    int (*non_std_pre)(struct schema_change_type *, struct ireq *);
    int (*non_std_post)(struct schema_change_type *);
} do_schema_change_if[] = {
    {0, 0, NULL, NULL, NULL, NULL},
    {0, 0, NULL, NULL, do_alter_queues, NULL},
    {0, 0, NULL, NULL, do_alter_stripes, NULL},
    {1, add_queue_file, do_add_qdb_file, finalize_add_qdb_file, NULL, NULL},
    {1, del_queue_file, do_del_qdb_file, finalize_del_qdb_file, NULL, NULL},
    {1, user_view, do_add_view, finalize_add_view, NULL, NULL},
    {1, user_view, do_drop_view, finalize_drop_view, NULL, NULL},
    {0, 0, NULL, NULL, do_add_sp, finalize_add_sp},
    {0, 0, NULL, NULL, do_del_sp, finalize_del_sp},
    {0, 0, NULL, NULL, do_default_sp, finalize_default_sp},
    {0, 0, NULL, NULL, do_show_sp, NULL},
    {0, 0, NULL, NULL, perform_trigger_update, finalize_trigger},
    {0, 0, NULL, NULL, perform_trigger_update, finalize_trigger},
    {0, 0, NULL, NULL, do_lua_sfunc, finalize_lua_sfunc},
    {0, 0, NULL, NULL, do_lua_sfunc, finalize_lua_sfunc},
    {0, 0, NULL, NULL, do_lua_afunc, finalize_lua_afunc},
    {0, 0, NULL, NULL, do_lua_afunc, finalize_lua_afunc},
    {0, 0, NULL, NULL, do_upgrade_table, finalize_upgrade_table},
    {0, 0, NULL, NULL, do_upgrade_table, finalize_upgrade_table},
    {1, drop, do_drop_table, finalize_drop_table, NULL, NULL},
    {1, fastinit, do_fastinit, finalize_fastinit_table, NULL, NULL},
    {1, add, do_add_table, finalize_add_table, NULL, NULL},
    {1, rename_table, do_rename_table, finalize_rename_table, NULL, NULL},
    {1, alias_table, do_rename_table, finalize_alias_table, NULL, NULL},
    {1, alter, do_alter_table, finalize_alter_table, NULL, NULL},
    {1, alter, do_alter_table, finalize_alter_table, NULL, NULL},
    {1, alter, do_alter_table, finalize_alter_table, NULL, NULL},
    {1, alter, do_alter_table, finalize_alter_table, NULL, NULL},
    {1, alter, do_alter_table, finalize_alter_table, NULL, NULL},
    {1, alter, do_alter_table, finalize_alter_table, NULL, NULL},
    {1, bulkimport, do_import, finalize_import, NULL, NULL},
    {0, 0, NULL, NULL, do_default_cons, finalize_default_cons},
};

int sc_kind_runs_do_ddl(int kind)
{
    if (kind <= SC_INVALID || kind >= SC_LAST)
        return 0;
    return do_schema_change_if[kind].run_do_ddl;
}

/* schema changes that operate on an already existing table */
int sc_kind_uses_existing_table(int kind)
{
    switch (kind) {
    case SC_FULLUPRECS:
    case SC_PARTIALUPRECS:
    case SC_DROPTABLE:
    case SC_TRUNCATETABLE:
    case SC_RENAMETABLE:
    case SC_ALIASTABLE:
    case SC_ALTERTABLE:
    case SC_ALTERTABLE_PENDING:
    case SC_REBUILDTABLE:
    case SC_ALTERTABLE_INDEX:
    case SC_DROPTABLE_INDEX:
    case SC_REBUILDTABLE_INDEX:
    case SC_BULK_IMPORT:
        return 1;
    default:
        return 0;
    }
}

static int do_schema_change_tran_int(sc_arg_t *arg)
{
    struct ireq *iq = arg->iq;
    int transfer_master = 0;
    tran_type *trans = arg->trans;
    int rc = SC_OK;
    struct schema_change_type *s = arg->sc;
    free(arg);

    if (iq == NULL) {
        abort();
    }

    Pthread_mutex_lock(&s->mtx);
    Pthread_mutex_lock(&s->mtxStart);
    s->started = 1;
    Pthread_cond_signal(&s->condStart);
    Pthread_mutex_unlock(&s->mtxStart);

    int detached = 0;

    if (!bdb_iam_master(thedb->bdb_env) || thedb->master != gbl_myhostname) {
        logmsg(LOGMSG_INFO, "%s downgraded master\n", __func__);
        rc = SC_MASTER_DOWNGRADE;
        goto downgraded;
    }

    s->iq = iq;
    /* schema changes started outside a block processor transaction
     * get a private context */
    if (!s->ctx)
        s->ctx = sc_tran_ctx_new();

    if (s->kind == SC_ALTERTABLE_PENDING || s->preempted == SC_ACTION_RESUME)
        detached = 1;
    if (s->resume && IS_ALTERTABLE(s) && s->preempted == SC_ACTION_PAUSE)
        detached = 1;

    /* initialize the scdone callback type here;
     * we can updated it dynamically if needed
     */
    s->done_type = do_schema_change_if[s->kind].type;

    if (do_schema_change_if[s->kind].run_do_ddl) {
        rc = do_ddl(do_schema_change_if[s->kind].pre,
                    do_schema_change_if[s->kind].post, iq, s, trans);
    } else {
        rc = do_schema_change_if[s->kind].non_std_pre(s, iq);
    }

downgraded:
    /* not a downgrade under way: the commit LSN map checkpoint asked for one
     * (do_alter_table()); release first, transfer on the way out */
    transfer_master = rc == SC_MASTER_DOWNGRADE && s->sc_transfer_master;
    if (rc == SC_MASTER_DOWNGRADE) {
        while (s->logical_livesc) {
            poll(NULL, 0, 100);
        }
        if (s && s->newdb && s->newdb->handle) {
            int bdberr;

            if (!trans)
                backend_thread_event(thedb, COMDB2_THR_EVENT_START);

            /* return NOMASTER for live schemachange writes.  NOTE: this only
             * clears s->db; for a merge every other shard was pointed at the
             * target too, which is why that case goes through
             * cleanup_merge_resume_newdb() below. */
            sc_set_downgrading(s);
            if (s->partition.type == PARTITION_MERGE && s->partition.newdb == s->newdb) {
                /* takes the shards off the target first, and keeps the temp
                 * btree on disk so the new master can resume this merge */
                cleanup_merge_resume_newdb(iq, s, 1 /*downgrade*/);
            } else if (!s->newdb_borrowed) {
                bdb_close_only(s->newdb->handle, &bdberr);
                unlink_reverse_constraints(s->newdb);
                freedb(s->newdb);
            }
            s->newdb = NULL;

            if (!trans)
                backend_thread_event(thedb, COMDB2_THR_EVENT_DONE);
        }
    }
    if (rc && rc != SC_COMMIT_PENDING && s->preempted != SC_ACTION_RESUME) {
        logmsg(LOGMSG_ERROR, ">>> SCHEMA CHANGE ERROR: TABLE %s, RC %d\n",
               s->tablename, rc);
        sc_set_should_abort(s); /* stop the siblings too */
    }
    /* osql schema changes can run on their own threads; the block processor
     * owning the ireq publishes them, once they are all done */
    if (!s->is_osql)
        sc_tran_ctx_publish(s->ctx, iq);
    if (detached || rc == SC_PREEMPTED)
        s->sc_rc = SC_DETACHED;
    else if (rc == SC_COMMIT_PENDING)
        s->sc_rc = SC_OK;
    else
        s->sc_rc = rc;

    if (!s->nothrevent) {
        Pthread_mutex_lock(&sc_async_mtx);
        sc_async_threads--;
        Pthread_cond_broadcast(&sc_async_cond);
        Pthread_mutex_unlock(&sc_async_mtx);
    }
    if (rc == SC_COMMIT_PENDING && (s->preempted == SC_ACTION_RESUME ||
                                    s->kind == SC_ALTERTABLE_PENDING)) {
        int bdberr = 0;
        add_ongoing_alter(s);
        if (bdb_set_schema_change_status(NULL, s->tablename, iq->sc_seed, 0,
                                         NULL, 0, BDB_SC_COMMIT_PENDING, NULL,
                                         &bdberr) ||
            bdberr != BDBERR_NOERROR) {
            logmsg(LOGMSG_ERROR,
                   "%s: failed to set bdb schema change status, bdberr %d\n",
                   __func__, bdberr);
        }
        Pthread_mutex_unlock(&s->mtx);
        return 0;
    } else if (s->resume == SC_NEW_MASTER_RESUME || rc == SC_COMMIT_PENDING ||
               rc == SC_PREEMPTED || rc == SC_PAUSED ||
               (!s->nothrevent && !s->finalize)) {
        Pthread_mutex_unlock(&s->mtx);
        if (transfer_master)
            sc_thread_transfer_master();
        return rc;
    }
    Pthread_mutex_unlock(&s->mtx);
    if (!s->is_osql) {
        if (rc == SC_MASTER_DOWNGRADE) {
            sc_set_running(iq, s, s->tablename, 0, NULL, 0, __func__,
                           __LINE__);
            free_sc(s);
        } else {
            stop_and_free_sc(iq, rc, s, 1);
        }
    }
    if (transfer_master)
        sc_thread_transfer_master();
    return rc;
}

int do_schema_change_tran(sc_arg_t *arg)
{
    struct schema_change_type *s = arg->sc;
    enum thrtype oldtype = prepare_sc_thread(s);
    int rc;

    rc = do_schema_change_tran_int(arg);

    reset_sc_thread(oldtype, s);

    return rc;
}

int do_schema_change_tran_thd(sc_arg_t *arg)
{
    comdb2_name_thread(__func__);
    int rc;
    bdb_state_type *bdb_state = thedb->bdb_env;
    thread_started("schema_change");
    bdb_thread_event(bdb_state, BDBTHR_EVENT_START);
    rc = do_schema_change_tran_int(arg);
    bdb_thread_event(bdb_state, BDBTHR_EVENT_DONE);
    if (rc == SC_COMMIT_PENDING) {
       rc = SC_OK; 
    }
    return rc;
}

int do_schema_change_locked(struct schema_change_type *s, void *tran)
{
    comdb2_name_thread(__func__);
    int rc = 0;
    struct ireq *iq = NULL;
    iq = (struct ireq *)calloc(1, sizeof(*iq));
    if (iq == NULL) {
        logmsg(LOGMSG_ERROR, "%s: failed to malloc ireq\n", __func__);
        return -1;
    }
    init_fake_ireq(thedb, iq);
    iq->sc = s;
    if (s->db == NULL) {
        s->db = get_dbtable_by_name(s->tablename);
    }
    iq->usedb = s->db;
    iq->sc_running = (s->set_running ? 1 : 0);
    s->usedbtablevers = s->db ? s->db->tableversion : 0;
    sc_arg_t *arg = malloc(sizeof(sc_arg_t));
    arg->iq = iq;
    arg->sc = s;
    arg->trans = tran;
    /* the only callers are lightweight timepartition events,
       which already have schema lock */
    arg->iq->sc_locked = 1;
    rc = do_schema_change_tran(arg);
    free(iq);
    return rc;
}

int finalize_schema_change(struct ireq *iq, tran_type *trans)
{
    if (iq == NULL || iq->sc == NULL) abort();
    assert(iq->sc->tran == NULL || iq->sc->tran == trans);
    struct schema_change_type *s = iq->sc;
    Pthread_mutex_lock(&s->mtx);
    enum thrtype oldtype = prepare_sc_thread(s);
    int rc = SC_OK;

    if (gbl_test_scindex_deadlock) {
        logmsg(LOGMSG_INFO, "%s: sleeping for 30s\n", __func__);
        sleep(30);
        logmsg(LOGMSG_INFO, "%s: slept 30s\n", __func__);
    }

    if (do_schema_change_if[s->kind].run_do_ddl) {
        rc = do_finalize(do_schema_change_if[s->kind].post, iq, s, trans);
    } else {
        rc = do_schema_change_if[s->kind].non_std_post(s);
    }

    reset_sc_thread(oldtype, s);
    Pthread_mutex_unlock(&s->mtx);

    if (!s->is_osql)
        stop_and_free_sc(iq, rc, s, 0 /*free_sc*/);
    return rc;
}

void *sc_resuming_watchdog(void *p)
{
    comdb2_name_thread(__func__);
    struct ireq iq;
    struct schema_change_type *stored_sc = NULL;
    int time = bdb_attr_get(thedb->bdb_attr, BDB_ATTR_SC_RESUME_WATCHDOG_TIMER);
    logmsg(LOGMSG_INFO, "%s: started, sleeping %d seconds\n", __func__, time);
    sleep(time);
    logmsg(LOGMSG_INFO, "%s: waking up\n", __func__);
    bdb_thread_event(thedb->bdb_env, BDBTHR_EVENT_START);
    init_fake_ireq(thedb, &iq);
    Pthread_mutex_lock(&sc_resuming_mtx);
    stored_sc = sc_resuming;
    while (stored_sc) {
        iq.sc = stored_sc;
        if (iq.sc->db)
            iq.sc->db->sc_abort = 1;
        Pthread_mutex_lock(&(iq.sc->mtx));
        stored_sc = stored_sc->sc_next;
        logmsg(LOGMSG_INFO, "%s: aborting schema change of table '%s'\n",
               __func__, iq.sc->tablename);
        mark_schemachange_over(iq.sc->tablename);
        if (iq.sc->kind == SC_ADDTABLE) {
            delete_temp_table(&iq, iq.sc->db);
            if (iq.sc->already_finalized) {
                rem_dbtable_from_thedb_dbs(iq.sc->db);
            }
        }
        /* TODO: (NC) Also delete view? */
        sc_del_unused_files(iq.sc->db);
        Pthread_mutex_unlock(&(iq.sc->mtx));
        free_schema_change_type(iq.sc);
        iq.sc = NULL;
    }
    sc_resuming = NULL;
    logmsg(LOGMSG_INFO, "%s: existing\n", __func__);
    bdb_thread_event(thedb->bdb_env, BDBTHR_EVENT_DONE);
    Pthread_mutex_unlock(&sc_resuming_mtx);
    return NULL;
}

struct timepart_sc_resuming {
    char *viewname;
    struct schema_change_type *s;
    int nshards;
};

void *resume_sc_tpt_finalize_thd(void *p);
static int process_tpt_sc_hash(void *obj, void *arg)
{
    struct timepart_sc_resuming *tpt_sc = (struct timepart_sc_resuming *)obj;
    pthread_t tid;
    logmsg(LOGMSG_INFO, "%s: processing view '%s'\n", __func__,
           tpt_sc->viewname);
    struct ireq *iq = calloc(1, sizeof(struct ireq));
    init_fake_ireq(thedb, iq);
    iq->sc_pending = tpt_sc->s;
    free(tpt_sc);
    iq->tranddl = 1;

    struct schema_change_type *s = iq->sc_pending;
    while (s) {
        if (s->set_running)
            iq->sc_running++;
        s = s->sc_next;
    }

    Pthread_create(&tid, &gbl_pthread_attr_detached, resume_sc_tpt_finalize_thd, iq);
    return 0;
}

static int verify_sc_resumed_for_shard(const char *shardname,
                                       timepart_view_t **pview,
                                       timepart_sc_arg_t *arg)
{
    struct schema_change_type *sc = NULL;
    int rc;
    assert(arg->s);
    sc = arg->s;
    /*shardname can be an alias*/
    struct dbtable *db = get_dbtable_by_name(shardname);
    if (db->sqlaliasname)
        shardname = db->tablename; /* use the actual table name */
    while (sc) {
        /* already resumed */
        if (strcasecmp(shardname, sc->tablename) == 0)
            return 0;
        sc = sc->sc_next;
    }

    /* start a new sc for shard that was not already resumed */
    struct schema_change_type *new_sc = clone_schemachange_type(arg->s);
    strncpy0(new_sc->tablename, shardname, sizeof(new_sc->tablename));
    new_sc->iq = NULL;
    new_sc->tran = NULL;
    new_sc->resume = 0;
    new_sc->must_resume = 1; /* this is a shard, we cannot complete partition sc without it */
    new_sc->nothrevent = 0;
    new_sc->finalize = 0;

    /* put new_sc to linked list */
    new_sc->sc_next = arg->s;
    arg->s = new_sc;

    logmsg(LOGMSG_USER, "Restarting schema change for view '%s' shard '%s'\n",
           arg->part_name, new_sc->tablename);
    rc = start_schema_change(new_sc);
    if (rc != SC_OK) {
        logmsg(LOGMSG_ERROR, "%s: failed to restart shard '%s', rc %d\n",
               __func__, shardname, rc);
        /* _resume_sc_multiddl_txn_finalize will check rc */
        new_sc->sc_rc = rc;
    }
    return 0;
}

static int verify_sc_resumed_for_all_shards(void *obj, void *arg)
{
    struct timepart_sc_resuming *tpt_sc = (struct timepart_sc_resuming *)obj;
    int rc = 0;

    /* corner case, shard merging: all shard schema changes need
     * to share the same destination table newdb;
     * at this point we will block resuming a shard merging, give
     * the complexity of the changes involved
     */
    struct schema_change_type *sc =  tpt_sc->s;
    while (sc) {
        if (sc->partition.type == PARTITION_MERGE) {
            break;
        }
        sc = sc->sc_next;
    }
    if (sc) {
        /* merge operation, resume not supported */
        logmsg(LOGMSG_ERROR, "%s partition merging detected %s, aborting\n", __func__,
               tpt_sc->s->tablename);
        sc = tpt_sc->s;
        while (sc) {
            cancel_resume_schemachange(sc->tablename, "Partition merge cannot be resumed");
            sc->sc_rc = SC_ABORTED;
            sc = sc->sc_next;
        }
        return 0;
    }

    /* we need to start all the shards already in progress */
    sc = tpt_sc->s;
    while (sc) {
        rc = start_schema_change(sc);
        if (rc != SC_OK && rc != SC_ASYNC) {
            logmsg(LOGMSG_ERROR,
                   "%s: failed to resume schema change for table '%s' rc %d\n",
                   __func__, sc->tablename, rc);
            sc->sc_rc = SC_ABORTED;
            return -1;
        }
        sc = sc->sc_next;
    }

    /* are all shards resumed, including the next shard if any */
    if (tpt_sc->nshards > timepart_get_num_shards(tpt_sc->viewname))
        return 0;

    /* start new sc for shards that were not resumed */
    timepart_sc_arg_t sc_arg = {0};
    sc_arg.s = tpt_sc->s;
    sc_arg.check_extra_shard = 1;
    sc_arg.lockless = 1;
    sc_arg.part_name = tpt_sc->viewname;
    timepart_foreach_shard(verify_sc_resumed_for_shard, &sc_arg);
    tpt_sc->s = sc_arg.s;
    return 0;
}

extern const uint8_t *osqlcomm_scl_get_key(struct sc_list *scl,
        const uint8_t *p_buf, const uint8_t *p_buf_end);
extern const uint8_t *osqlcomm_scl_get(struct sc_list *scl,
        const uint8_t *p_buf, const uint8_t *p_buf_end);
/* osqlblockproc.h/osqlsession.h pull in sqliteInt.h, which schemachange can't include */
extern int resume_sc_multiddl_txn(sc_list_t *scl, hash_t *tables);
extern int _sc_list_mark_over(sc_list_t *scl, const char *reason);
extern void osql_resume_2pc_retry(uuid_t uuid);
extern int osql_delete_sc_list_int(uuid_t uuid, tran_type *trans, const char *f, int l);

/* resume_sc_multiddl()'s scabort phases */
#define SCABORT_RESUME_PREPARED 1 /* resume the prepared 2pc participants, before the cancel thread */
#define SCABORT_CANCEL 2          /* cancel the rest, in the cancel thread */
/* in 'tables': the uuid of an sc list resumed by SCABORT_RESUME_PREPARED */
#define SCABORT_RESUMED_PREFIX "@"

/* the scabort cancel thread gives up, leaving the marker to the next master,
 * once it is not the master any more, or a downgrade or an upgrade waits for
 * the bdb lock it holds */
static int scabort_should_stop(void)
{
    return thedb->master != gbl_myhostname || bdb_lock_desired(thedb->bdb_env);
}

/* scabort: cancel every interrupted schema change instead of resuming it;
 * the sc lists alone are not enough: a partition sc is stored once under the
 * partition name and only expanded into per shard sc-s when it runs.
 * Tables in 'tables' belong to prepared 2pc schema changes, left to their
 * coordinators.  Returns -1 if any cancel failed */
static int cancel_resume_all_tables(hash_t *tables)
{
    int rc = 0;
    for (int i = 0; i < thedb->num_dbs; ++i) {
        if (scabort_should_stop())
            return -1;
        if (hash_find_readonly(tables, thedb->dbs[i]->tablename))
            continue;
        if (cancel_resume_schemachange(thedb->dbs[i]->tablename, SC_ABORT_MARKER_REASON) < 0)
            rc = -1;
    }
    return rc;
}

/* .scabort drops a pending sc_list; a prepared 2pc participant is left to its
 * coordinator.  SCABORT_RESUME_PREPARED resumes the prepared participants only,
 * SCABORT_CANCEL cancels everything else */
static int abort_sc_list(sc_list_t *scl, hash_t *tables, int scabort)
{
    uuidstr_t us;
    comdb2uuidstr(scl->uuid, us);
    int prepared = scl->dist && !scl->dist->is_coordinator && disttxn_is_prepared(scl->dist->dist_txnid);
    char resumed[sizeof(SCABORT_RESUMED_PREFIX) + sizeof(us)];
    snprintf(resumed, sizeof(resumed), "%s%s", SCABORT_RESUMED_PREFIX, us);
    if (scabort == SCABORT_RESUME_PREPARED) {
        if (!prepared)
            return 0;
        logmsg(LOGMSG_WARN, "%s: not cancelling prepared 2pc schema change %s, its coordinator %s decides\n", __func__,
               us, scl->dist->coordinator_dbname);
        if (!hash_find_readonly(tables, resumed)) {
            char *name = strdup(resumed);
            if (name)
                hash_add(tables, name);
        }
        return resume_sc_multiddl_txn(scl, tables);
    }
    /* resumed before the cancel thread started, maybe not prepared any more */
    if (prepared || hash_find_readonly(tables, resumed))
        return 0;
    if (scl->dist) {
        if (!scl->dist->is_coordinator) {
            /* without a prepare record it may still have voted: an operator's last resort */
            if (scl->dist->may_vote) {
                logmsg(LOGMSG_ERROR,
                       "%s: .scabort cancels 2pc schema change %s (dist-txn %s) without the outcome from its "
                       "coordinator %s/%s.  If the coordinator committed it, this shard now differs from the other "
                       "shards: check the coordinator's comdb2_distributed_transactions for %s\n",
                       __func__, us, scl->dist->dist_txnid, scl->dist->coordinator_dbname, scl->dist->coordinator_tier,
                       scl->dist->dist_txnid);
            } else {
                logmsg(LOGMSG_WARN,
                       "%s: cancelling 2pc schema change %s, which never voted, without its coordinator %s\n", __func__,
                       us, scl->dist->coordinator_dbname);
            }
        }
    }
    /* clear its per-table records first; on failure keep the sc_list, so the next master retries */
    if (_sc_list_mark_over(scl, SC_ABORT_MARKER_REASON)) {
        logmsg(LOGMSG_ERROR, "%s: failed to cancel schema change %s, keeping it\n", __func__, us);
        return -1;
    }
    /* tell a coordinator still collecting votes; past the votes it keeps its decision */
    if (scl->dist)
        disttxn_ddl_resume_aborted(scl->dist);
    logmsg(LOGMSG_WARN, "%s: cancelling %sschema change %s\n", __func__, scl->dist ? "2pc " : "", us);
    return osql_delete_sc_list_int(scl->uuid, NULL, __func__, __LINE__);
}

/**
 * The resume searches for existing sc_list llmeta objects, instead
 * of checking each existing table.  This allows us to naturally
 * cluster together sc-s that are part of the same txn
 *
 * only_2pc: resume only 2pc sc_lists, adding their tables to 'tables'
 */
#define SC_2PC_ALL_TABLES "*" /* in 'tables': a 2pc sc_list was unreadable */

static int resume_sc_multiddl(int scabort, int only_2pc, hash_t *tables)
{
    sc_list_t scl = {0};
    int rc;
    void **dtas = NULL, **keys = NULL;
    int *dtalens = NULL;
    int keylen = 0;
    int i, num = 0;
    int bdberr = 0;
    uint8_t *p_buf, *p_buf_end, *p_buf_key, *p_buf_key_end;

    rc = bdb_llmeta_get_all_sc_lists(NULL, &dtas, &dtalens, &keys, &keylen,
                                     &num, &bdberr);
    if (rc) {
        logmsg(LOGMSG_ERROR,
               "Failed to retrieve pending schema changes rc %d bdberr %d\n",
               rc, bdberr);
        return -1;
    }

    logmsg(LOGMSG_DEBUG, "%s: found %d scl objects\n", __func__, num);

    for (i = 0; i < num; i++) {
        if (scabort == SCABORT_CANCEL && scabort_should_stop()) {
            rc = -1;
            break;
        }
        p_buf_key = keys[i];
        p_buf_key_end = p_buf_key + keylen;
        if (!osqlcomm_scl_get_key(&scl, p_buf_key, p_buf_key_end)) {
            /* .scabort drops it by its raw key */
            if (scabort == SCABORT_RESUME_PREPARED)
                continue;
            if (scabort) {
                int bdberr = 0;
                if (!bdb_llmeta_set_schema_change_list(NULL, (char *)p_buf_key, keylen, NULL, 0, &bdberr))
                    continue;
                logmsg(LOGMSG_ERROR, "%s: failed to drop unreadable sc list, bdberr %d\n", __func__, bdberr);
            }
            rc = -1;
            if (only_2pc || scabort)
                continue;
            goto freetime;
        }

        p_buf = dtas[i];
        p_buf_end = p_buf + dtalens[i];
        scl.version = 0; /* not the previous list's if unreadable */
        if (!osqlcomm_scl_get(&scl, p_buf, p_buf_end)) {
            sc_list_free(&scl);
            /* an unparsable 2pc sc_list: resume no table on its own */
            if (only_2pc && !scabort && scl.version == SESS_SC_LIST_2PC_VER &&
                !hash_find_readonly(tables, SC_2PC_ALL_TABLES)) {
                char *all = strdup(SC_2PC_ALL_TABLES);
                if (all)
                    hash_add(tables, all);
            }
            /* .scabort drops it all the same */
            if (scabort == SCABORT_RESUME_PREPARED)
                continue;
            if (scabort && !osql_delete_sc_list_int(scl.uuid, NULL, __func__, __LINE__))
                continue;
            rc = -1;
            if (only_2pc)
                continue;
            goto freetime;
        }

        if (scabort) {
            int arc = abort_sc_list(&scl, tables, scabort);
            sc_list_free(&scl);
            if (arc)
                rc = arc;
            continue;
        }

        if (only_2pc && !scl.dist) {
            sc_list_free(&scl);
            continue;
        }

        uuidstr_t us;
        logmsg(LOGMSG_INFO, "%s Resuming %sschema change %s\n", __func__, scl.dist ? "2pc " : "",
               comdb2uuidstr(scl.uuid, us));

        int rrc = resume_sc_multiddl_txn(&scl, tables);
        if (rrc) {
            logmsg(LOGMSG_ERROR, "%s failed to resume scl %d\n", __func__, rrc);
            rc = rrc;
        }

        sc_list_free(&scl);

        if (rrc && !only_2pc)
            goto freetime;
    }

freetime:
    for (i = 0; i < num; i++) {
        free(dtas[i]);
        free(keys[i]);
    }
    free(dtalens);
    return rc;
}

int sc_list_2pc_get(uuid_t uuid, const char *dist_txnid, sc_list_t *scl)
{
    void **dtas = NULL, **keys = NULL;
    int *dtalens = NULL;
    int keylen = 0, num = 0, bdberr = 0, rc = 1;

    if (bdb_llmeta_get_all_sc_lists(NULL, &dtas, &dtalens, &keys, &keylen, &num, &bdberr)) {
        logmsg(LOGMSG_ERROR, "%s: failed to retrieve sc lists, bdberr %d\n", __func__, bdberr);
        return -1;
    }
    for (int i = 0; i < num && rc == 1; i++) {
        if (!osqlcomm_scl_get_key(scl, keys[i], (uint8_t *)keys[i] + keylen) ||
            (!dist_txnid && comdb2uuidcmp(scl->uuid, uuid)))
            continue;
        if (osqlcomm_scl_get(scl, dtas[i], (uint8_t *)dtas[i] + dtalens[i]) && scl->dist &&
            (!dist_txnid || !strcmp(scl->dist->dist_txnid, dist_txnid))) {
            rc = 0;
            break;
        }
        sc_list_free(scl);
        if (!dist_txnid)
            rc = -1;
    }
    for (int i = 0; i < num; i++) {
        free(dtas[i]);
        free(keys[i]);
    }
    free(dtas);
    free(keys);
    free(dtalens);
    return rc;
}

/* Resume the kept 2pc sc_list of a participant that gave up */
int resume_2pc_sc_list(uuid_t uuid)
{
    sc_list_t scl = {0};
    int rc = sc_list_2pc_get(uuid, NULL, &scl);
    if (rc == 0)
        rc = resume_sc_multiddl_txn(&scl, NULL);
    else if (rc < 0)
        /* unreadable for now: retry, its tables stay reserved meanwhile */
        osql_resume_2pc_retry(uuid);
    sc_list_free(&scl);
    /* no sc_list left: release its tables */
    if (rc == 1)
        sc_2pc_resume_done(uuid);
    if (rc) {
        uuidstr_t us;
        logmsg(LOGMSG_ERROR, "%s: could not resume 2pc sc list %s\n", __func__, comdb2uuidstr(uuid, us));
    }
    return rc;
}

/* Resume the sc_list restored by aborting a prepared 2pc schema change */
void resume_2pc_sc_list_aborted(const char *dist_txnid)
{
    uuid_t none = {0};
    sc_list_t scl = {0};
    int rc = sc_list_2pc_get(none, dist_txnid, &scl);
    if (rc == 0)
        rc = resume_sc_multiddl_txn(&scl, NULL);
    sc_list_free(&scl);
    if (rc == 0)
        logmsg(LOGMSG_INFO, "%s: resumed 2pc schema change %s after its prepare was aborted\n", __func__, dist_txnid);
    else if (rc != 1)
        logmsg(LOGMSG_ERROR, "%s: could not resume 2pc schema change %s, rc %d\n", __func__, dist_txnid, rc);
}

/* the marker applies to the schema changes interrupted so far, not future ones */
static void remove_scabort_marker(const char *abort_filename)
{
    logmsg(LOGMSG_WARN, "Cancelled interrupted schema changes, removing %s\n", abort_filename);
    if (unlink(abort_filename))
        logmsg(LOGMSG_ERROR, "Can't delete abort marker file %s - future sc may abort\n", abort_filename);
}

static int free_sc_2pc_table(void *obj, void *arg)
{
    free(obj);
    return 0;
}

struct scabort_cancel_arg {
    hash_t *tables; /* of the prepared 2pc participants, left resuming */
    char *abort_filename;
};

/* Cancels the interrupted schema changes for .scabort.  It holds the bdb lock
 * throughout: a downgrade, or the upgrade of a re-election, waits for it, so
 * there is never more than one; it gives up as soon as either wants the lock,
 * keeping the marker for the next master.  New schema changes fail until it
 * is done (gbl_scabort_cancelling) */
static void *scabort_cancel_thd(void *p)
{
    struct scabort_cancel_arg *arg = p;
    int rc;

    comdb2_name_thread(__func__);
    backend_thread_event(thedb, COMDB2_THR_EVENT_START);
    bdb_get_readlock(thedb->bdb_env, 0, "scabort_cancel", __func__, __LINE__);
    logmsg(LOGMSG_WARN, "%s: cancelling the schema changes interrupted with %s\n", __func__, arg->abort_filename);

    for (int ms = 0; ms < gbl_debug_scabort_cancel_delay_ms && !scabort_should_stop(); ms += 100)
        poll(NULL, 0, 100);

    if (scabort_should_stop()) {
        rc = -1;
    } else {
        rc = resume_sc_multiddl(SCABORT_CANCEL, 0, arg->tables);
        /* shards of partition sc-s, and anything an unreadable sc list missed */
        if (cancel_resume_all_tables(arg->tables))
            rc = -1;
    }
    if (rc == 0)
        remove_scabort_marker(arg->abort_filename);
    else
        logmsg(LOGMSG_ERROR, "%s: failed to cancel some schema changes, keeping %s for the next master\n", __func__,
               arg->abort_filename);

    /* before the bdb lock goes: a re-elected master sets it again */
    XCHANGE32(gbl_scabort_cancelling, 0);
    bdb_rellock(thedb->bdb_env, __func__, __LINE__);
    backend_thread_event(thedb, COMDB2_THR_EVENT_DONE);

    hash_for(arg->tables, free_sc_2pc_table, NULL);
    hash_free(arg->tables);
    free(arg->abort_filename);
    free(arg);
    return NULL;
}

/* .scabort: resume the prepared 2pc participants, whose coordinators decide,
 * then leave cancelling everything else to scabort_cancel_thd(); this runs
 * under the bdb write lock of the upgrade, which cannot take the schema lock
 * that cancelling a create table needs */
static int resume_sc_aborted(char *abort_filename)
{
    for (int i = 0; i < thedb->num_dbs; ++i)
        thedb->dbs[i]->sc_downgrading = 0;

    struct scabort_cancel_arg *arg = calloc(1, sizeof(*arg));
    if (!arg || !(arg->tables = hash_init_strcase(0))) {
        logmsg(LOGMSG_FATAL, "%s: ran out of memory\n", __func__);
        abort();
    }
    arg->abort_filename = abort_filename;

    if (resume_sc_multiddl(SCABORT_RESUME_PREPARED, 0, arg->tables))
        logmsg(LOGMSG_ERROR, "%s: failed to resume prepared 2pc schema changes\n", __func__);

    XCHANGE32(gbl_scabort_cancelling, 1);
    pthread_t tid;
    Pthread_create(&tid, &gbl_pthread_attr_detached, scabort_cancel_thd, arg);
    return 0;
}

int resume_schema_change(void)
{
    int i;
    int rc;
    int scabort = 0;
    char *abort_filename = NULL;

    /* if we're not the master node/phys replicant then we can't do schema
     * change! */
    if (gbl_is_physical_replicant) {
        return 0;
    }
    if (thedb->master != gbl_myhostname) {
        logmsg(LOGMSG_WARN,
               "resume_schema_change: not the master, cannot resume a"
               " schema change\n");
        return -1;
    }

    /* if a schema change is currently running don't try to resume one */
    clear_ongoing_alter();

    /* Give operators a chance to prevent a schema change from resuming. */
    abort_filename = comdb2_location("marker", "%s.scabort", thedb->envname);
    if (access(abort_filename, F_OK) == 0) {
        scabort = 1;
        logmsg(LOGMSG_INFO, "%s: found '%s'\n", __func__, abort_filename);
    }

    if (scabort)
        return resume_sc_aborted(abort_filename);
    free(abort_filename);

    /* this path is able to handle multi table ddl in a single transaction */
    if (gbl_multitable_ddl)
        return resume_sc_multiddl(0, 0, NULL);

    /* 2pc sc_lists are saved without multitable_ddl too: resume them first */
    hash_t *sc_2pc_tables = hash_init_strcase(0);
    if (!sc_2pc_tables) {
        logmsg(LOGMSG_FATAL, "%s: ran out of memory\n", __func__);
        abort();
    }
    if (resume_sc_multiddl(0, 1, sc_2pc_tables))
        logmsg(LOGMSG_ERROR, "%s: failed to resume 2pc schema changes\n", __func__);

    hash_t *tpt_sc_hash = hash_init_strcaseptr(offsetof(struct timepart_sc_resuming, viewname));
    if (!tpt_sc_hash) {
        logmsg(LOGMSG_FATAL, "%s: ran out of memory\n", __func__);
        abort();
    }

    Pthread_mutex_lock(&sc_resuming_mtx);
    sc_resuming = NULL;
    for (i = 0; i < thedb->num_dbs; ++i) {
        int bdberr;
        void *packed_sc_data = NULL;
        size_t packed_sc_data_len;

        // unset downgrading flag
        thedb->dbs[i]->sc_downgrading = 0;

        /* resumed above, with its 2pc schema change */
        if (hash_find_readonly(sc_2pc_tables, thedb->dbs[i]->tablename))
            continue;

        if (bdb_get_in_schema_change(NULL /*tran*/, thedb->dbs[i]->tablename,
                                     &packed_sc_data, &packed_sc_data_len,
                                     &bdberr) ||
            bdberr != BDBERR_NOERROR) {
            logmsg(LOGMSG_WARN,
                   "resume_schema_change: failed to discover "
                   "whether table: %s is in the middle of a schema change\n",
                   thedb->dbs[i]->tablename);
            continue;
        }

        /* if we got some data back, that means we were in a schema change */
        if (packed_sc_data && hash_find_readonly(sc_2pc_tables, SC_2PC_ALL_TABLES)) {
            logmsg(LOGMSG_ERROR, "%s: not resuming %s: a 2pc sc_list could not be read\n", __func__,
                   thedb->dbs[i]->tablename);
            free(packed_sc_data);
            continue;
        }
        if (packed_sc_data) {
            struct schema_change_type *s;
            if (!thedb->dbs[i]->timepartition_name) {
                logmsg(LOGMSG_WARN,
                       "resume_schema_change: table: %s is in the middle of a "
                       "schema change, resuming...\n",
                       thedb->dbs[i]->tablename);
            } else {
                logmsg(
                    LOGMSG_WARN,
                    "resume_schema_change: shard: %s for partition: %s is in "
                    "the middle of a schema change, resuming...\n",
                    thedb->dbs[i]->tablename,
                    thedb->dbs[i]->timepartition_name);
            }

            s = new_schemachange_type();
            if (!s) {
                logmsg(LOGMSG_FATAL, "%s: ran out of memory\n", __func__);
                abort();
            }

            if (unpack_schema_change_type(s, packed_sc_data,
                                          packed_sc_data_len)) {
                sc_errf(s, "could not unpack the schema change data retrieved "
                           "from the low level meta table\n");
                free(packed_sc_data);
                free_schema_change_type(s);
                continue;
            }

            free(packed_sc_data);

            if (s->kind == SC_BULK_IMPORT) {
                logmsg(LOGMSG_WARN, "%s: Cancelling resume of schema change because it is a bulk import.\n", __func__);
                cancel_resume_schemachange(thedb->dbs[i]->tablename, "Bulk import cannot be resumed");
                free_schema_change_type(s);
                continue; /* unmark all ongoing schema changes */
            }

            if (s->partition.type == PARTITION_ADD_TIMED_RETRO) {
                /* retroactive partitioning distributes the rows of the existing
                 * table into the past shards; the shard routing is rebuilt by
                 * _process_partitioning_retro(), which only runs on the
                 * multiddl resume path.  Without it there is no way to know
                 * where the rows go, so cancel the schema change instead of
                 * restarting an alter that would collapse the partition back
                 * into a single table.
                 */
                logmsg(LOGMSG_ERROR,
                       "%s: Cancelling resume of retroactive partitioning of "
                       "'%s', multitable_ddl is not set\n",
                       __func__, thedb->dbs[i]->tablename);
                cancel_resume_schemachange(thedb->dbs[i]->tablename,
                                           "Retroactive partitioning cannot be resumed without multitable_ddl");
                free_schema_change_type(s);
                continue;
            }

            if (IS_UPRECS(s)) {
                logmsg(LOGMSG_DEBUG,
                       "%s: This was a table upgrade. Skipping...\n", __func__);
                free_schema_change_type(s);
                continue;
            }
            if (!IS_SC_DBTYPE_TAGGED_TABLE(s)) { /* see do_schema_change_thd()*/
                logmsg(LOGMSG_ERROR,
                       "%s: only type DBTYPE_TAGGED_TABLE can resume\n",
                       __func__);
                free_schema_change_type(s);
                continue;
            }

            s->nothrevent = 0;
            /* we are trying to resume this sc */

            uuidstr_t us;
            comdb2uuidstr(s->uuid, us);

            s->timepartition_name = thedb->dbs[i]->timepartition_name;

            logmsg(LOGMSG_INFO,
                   "%s: resuming schema change: rqid [%llx %s] "
                   "table %s, add %d, drop %d, fastinit %d, alter %d%s%s\n",
                   __func__, s->rqid, us, s->tablename, s->kind == SC_ADDTABLE,
                   s->kind == SC_DROPTABLE, IS_FASTINIT(s), IS_ALTERTABLE(s),
                   s->timepartition_name ? " timepartition " : "",
                   s->timepartition_name ? s->timepartition_name : "");

            if (bdb_attr_get(thedb->bdb_attr, BDB_ATTR_SC_RESUME_AUTOCOMMIT)) {
                s->resume = SC_RESUME;
                if (s->timepartition_name) {
                    logmsg(LOGMSG_INFO,
                           "Resuming schema change for view '%s' shard '%s'\n",
                           s->timepartition_name, s->tablename);
                    s->finalize = 0;
                } else {
                    s->finalize = 1; /* finalize at the end of resume */
                }
            } else {
                s->resume = SC_NEW_MASTER_RESUME;
                s->finalize = 0; /* wait for resubmit of bplog */
            }

            MEMORY_SYNC;

            if (s->timepartition_name) {
                struct timepart_sc_resuming *tpt_sc = NULL;
                tpt_sc = hash_find(tpt_sc_hash, &s->timepartition_name);
                if (tpt_sc == NULL) {
                    /* not found */
                    tpt_sc = calloc(1, sizeof(struct timepart_sc_resuming));
                    if (!tpt_sc) {
                        logmsg(LOGMSG_FATAL, "%s: ran out of memory\n",
                               __func__);
                        abort();
                    }
                    tpt_sc->viewname = (char *)s->timepartition_name;
                    tpt_sc->s = s;
                    tpt_sc->nshards = 1;
                    hash_add(tpt_sc_hash, tpt_sc);
                } else {
                    /* linked list of all shards for the same view */
                    s->sc_next = tpt_sc->s;
                    tpt_sc->s = s;
                    tpt_sc->nshards++;
                }
            } else {
                /* start the schema change back up */
                rc = start_schema_change(s);
                if (rc != SC_OK) {
                    logmsg(
                            LOGMSG_ERROR,
                            "%s: failed to resume schema change for table '%s' rc %d\n",
                            __func__, s->tablename, rc);
                    /* start_schema_change will free if this fails */
                    /*
                       free_schema_change_type(s);
                       */
                    continue;
                } else if (s->finalize == 0 && s->kind != SC_ALTERTABLE_PENDING) {
                    s->sc_next = sc_resuming;
                    sc_resuming = s;
                }
            }
        }
    }

    if (sc_resuming) {
        pthread_t tid;
        Pthread_create(&tid, &gbl_pthread_attr_detached,
                            sc_resuming_watchdog, NULL);
    }
    Pthread_mutex_unlock(&sc_resuming_mtx);

    hash_for(tpt_sc_hash, verify_sc_resumed_for_all_shards, NULL);
    hash_for(tpt_sc_hash, process_tpt_sc_hash, NULL);
    hash_free(tpt_sc_hash);

    hash_for(sc_2pc_tables, free_sc_2pc_table, NULL);
    hash_free(sc_2pc_tables);

    return 0;
}

/****************** Table functions ***********************************/
/****************** Functions down here will likely be moved elsewhere *****/

char *get_prefixed_tablename(const char *tablename)
{
    char *tmpname;
    char prefix[32];
    int bdberr;
    int nbytes;

    bdb_get_new_prefix(prefix, sizeof(prefix), &bdberr);

    nbytes = snprintf(NULL, 0, "%s%s", prefix, tablename);
    if (nbytes <= 0) nbytes = 2;
    nbytes++;

    tmpname = malloc(nbytes);
    snprintf(tmpname, nbytes, "%s%s", prefix, tablename);

    return tmpname;
}

int open_temp_newdb_resume(struct dbtable *db, int resume, int *created_fresh)
{
    char *tblname = get_prefixed_tablename(db->tablename);
    int rc;

    rc = open_temp_db_resume(db, tblname, resume, created_fresh);

    free(tblname);

    return rc;
}

void *open_temp_db_resume_early(struct dbtable *db, char *tablename)
{
    int bdberr;
    void *handle;

    handle = bdb_open_more(tablename, db->dbenv->basedir, db->lrl, db->nix, (short *)db->ix_keylen, db->ix_dupes,
                           db->ix_recnums, db->ix_datacopy, db->ix_datacopylen, db->ix_collattr, db->ix_nullsallowed,
                           db->numblobs + 1, /* one main record + the blobs blobs */
                           db->dbenv->bdb_env, &bdberr);
    if (!handle) {
        logmsg(LOGMSG_ERROR, "%s: failed to open temp file bdberr %d\n", __func__, bdberr);
    }
    return handle;
}

/* Open the temp btree for a schema change.
 *
 * When 'resume' is set we first try to reopen the temp left behind by the
 * schema change we are resuming.  If there isn't one, we create a fresh one
 * and start the conversion from the beginning rather than failing: a schema
 * change can legitimately be recorded as in-progress without ever having
 * created its temp, e.g. the second and later statements of a transactional
 * multi-DDL (BEGIN; ALTER t5 ...; ALTER t6 ...; COMMIT) when the master dies
 * while the first one is still converting.
 *
 * 'created_fresh' (optional) is set to 1 when we had to create the temp
 * instead of reopening one.  A resuming caller must then reset any sc_genids
 * recorded for the table - see reset_stale_sc_genids() - because they describe
 * progress into a btree that no longer exists.
 */
int open_temp_db_resume(struct dbtable *db, char *tablename, int resume, int *created_fresh)
{
    int bdberr;

    db->handle = NULL;
    if (created_fresh)
        *created_fresh = 0;

    /* open existing temp db if it's there (ie we're resuming after a master switch) */
    if (resume) {
        db->handle = open_temp_db_resume_early(db, tablename);
        if (db->handle)
            logmsg(LOGMSG_INFO,
                   "Found existing tempdb: %s, attempting to resume an in "
                   "progress schema change\n",
                   tablename);
        else {
            logmsg(LOGMSG_WARN,
                   "Didn't find existing tempdb: %s, creating a new one and "
                   "restarting the conversion from the beginning\n",
                   tablename);
            if (created_fresh)
                *created_fresh = 1;
        }
    }

    if (!db->handle) /* did not/could not open existing one, creating new one */
    {
        int rc;
        tran_type *tran;
        seqnum_type seqnum;
    retry:
        tran = bdb_tran_begin(thedb->bdb_env, NULL, &bdberr);
        if (!tran)
            return ERR_INTERNAL;

        db->handle = bdb_create_tran(tablename, db->dbenv->basedir, db->lrl, db->nix, (short *)db->ix_keylen,
                                     db->ix_dupes, db->ix_recnums, db->ix_datacopy, db->ix_datacopylen, db->ix_collattr,
                                     db->ix_nullsallowed, db->numblobs + 1, /* one main record + the blobs blobs */
                                     db->dbenv->bdb_env, 0, &bdberr, tran);
        if (db->handle == NULL) {
            int create_err = bdberr;
            int abort_err;
            bdb_tran_abort(thedb->bdb_env, tran, &abort_err);
            tran = NULL;
            if (create_err == BDBERR_DEADLOCK) {
                logmsg(LOGMSG_WARN, "%s: retrying on BDBERR_DEADLOCK\n", __func__);
                goto retry;
            }

            logmsg(LOGMSG_ERROR, "%s: failed to open %s, rcode %d\n", __func__, tablename, create_err);

            return create_err;
        }

        bdb_trans_set_nowait(tran);
        rc = bdb_tran_commit_with_seqnum_size(thedb->bdb_env, tran, &seqnum, NULL, &bdberr);
        if (rc)
            return -1;
    }

    /* clone the blobstripe genid.  this will definately be needed in the
     * future when we don't change genids on schema change, but right now
     * isn't really needed. */
    bdb_set_blobstripe_genid(db->handle, db->blobstripe_genid);
    return 0;
}

/**
 * Verify a new schema change temporary db.  A newly created/resumed db should
 * have file versions that are all strictly greater than all of the original
 * db's file versions.
 * Schema change didn't used to delete new.tablename file versions from llmeta.
 * If a schema change failed before a newdb was created, the new master would
 * try to resume the sc and it could 'reopen' the temp db using old/stale
 * new.tablename file versions causing horrifying bugs.
 * @return returns 0 on success; !0 otherwise
 */
int verify_new_temp_sc_db(struct dbtable *p_db, struct dbtable *p_newdb, tran_type *tran)
{
    int i;
    int bdberr;
    unsigned long long db_max_file_version;
    unsigned long long newdb_min_file_version;

    /* find the db's smallest file version */

    db_max_file_version = 0;

    for (i = 0; i < (1 /*dta*/ + p_db->numblobs); ++i) {
        unsigned long long file_version;

        if (bdb_get_file_version_data(p_db->handle, tran, i, &file_version,
                                      &bdberr) ||
            bdberr != BDBERR_NOERROR) {
            logmsg(LOGMSG_ERROR, "%s: bdb_get_file_version_data failed for db "
                                 "data %d\n",
                   __func__, i);
            return -1;
        }

        if (sc_cmp_fileids(file_version, db_max_file_version) > 0)
            db_max_file_version = file_version;
    }

    for (i = 0; i < p_db->nix; ++i) {
        unsigned long long file_version;

        if (bdb_get_file_version_index(p_db->handle, tran, i, &file_version,
                                       &bdberr) ||
            bdberr != BDBERR_NOERROR) {
            logmsg(LOGMSG_ERROR, "%s: bdb_get_file_version_index failed for db "
                                 "index %d\n",
                   __func__, i);
            return -1;
        }

        if (sc_cmp_fileids(file_version, db_max_file_version) > 0)
            db_max_file_version = file_version;
    }

    /* find the newdb's smallest file version */

    newdb_min_file_version = ULLONG_MAX;

    for (i = 0; i < (1 /*dta*/ + p_newdb->numblobs); ++i) {
        unsigned long long file_version;

        if (bdb_get_file_version_data(p_newdb->handle, tran, i, &file_version,
                                      &bdberr) ||
            bdberr != BDBERR_NOERROR) {
            logmsg(LOGMSG_ERROR,
                   "%s: bdb_get_file_version_data failed for newdb "
                   "data %d\n",
                   __func__, i);
            return -1;
        }

        if (sc_cmp_fileids(file_version, newdb_min_file_version) < 0)
            newdb_min_file_version = file_version;
    }

    for (i = 0; i < p_newdb->nix; ++i) {
        unsigned long long file_version;

        if (bdb_get_file_version_index(p_newdb->handle, tran, i, &file_version,
                                       &bdberr) ||
            bdberr != BDBERR_NOERROR) {
            logmsg(LOGMSG_ERROR,
                   "%s: bdb_get_file_version_index failed for newdb "
                   "index %d\n",
                   __func__, i);
            return -1;
        }

        if (sc_cmp_fileids(file_version, newdb_min_file_version) < 0)
            newdb_min_file_version = file_version;
    }

    /* if the db has any file version >= any of newdb's file versions there has
     * been an error */
    if (sc_cmp_fileids(db_max_file_version, newdb_min_file_version) >= 0) {
        logmsg(LOGMSG_ERROR,
               "%s: db's max file version %#16llx >= newdb's min file "
               "version %#16llx\n",
               __func__, db_max_file_version, newdb_min_file_version);
        return -1;
    }

    return 0;
}

/* close and remove the temp table after a failed schema change. */
int delete_temp_table(struct ireq *iq, struct dbtable *newdb)
{
    struct schema_change_type *s = iq->sc;
    tran_type *tran = NULL;
    int i, rc, bdberr;
    struct dbtable *usedb_sav;

    usedb_sav = iq->usedb;
    iq->usedb = NULL;
    rc = trans_start(iq, NULL, &tran);
    if (rc) {
        sc_errf(s, "%d: trans_start rc %d\n", __LINE__, rc);
        iq->usedb = usedb_sav;
        return -1;
    }

    rc = bdb_close_only_sc(newdb->handle, tran, &bdberr);
    if (rc) {
        sc_errf(s, "bdb_close_only rc %d bdberr %d\n", rc, bdberr);
        return -1;
    }

    for (i = 0; i < 1000; i++) {
        if (!s->retry_bad_genids)
            sc_printf(s, "removing temp table for <%s>\n", newdb->tablename);
        if ((rc = bdb_del(newdb->handle, tran, &bdberr)) ||
            bdberr != BDBERR_NOERROR) {
            rc = -1;
            sc_errf(s, "%s: bdb_del failed with rc: %d bdberr: %d\n", __func__,
                    rc, bdberr);
        } else if ((rc = bdb_del_file_versions(newdb->handle, tran, &bdberr)) ||
                   bdberr != BDBERR_NOERROR) {
            rc = -1;
            sc_errf(s, "%s: bdb_del_file_versions failed with rc: %d bdberr: "
                       "%d\n",
                    __func__, rc, bdberr);
        }

        if (rc != 0) {
            trans_abort(iq, tran);
            poll(NULL, 0, rand() % 100 + 1);
            rc = trans_start(iq, NULL, &tran);
            if (rc) {
                sc_errf(s, "%d: trans_start rc %d\n", __LINE__, rc);
                iq->usedb = usedb_sav;
                return -1;
            }
            rc = bdb_close_only_sc(newdb->handle, tran, &bdberr);
            if (rc) {
                sc_errf(s, "bdb_close_only rc %d bdberr %d\n", rc, bdberr);
                return -1;
            }
        } else
            break;
    }
    if (rc != 0) {
        sc_errf(s, "Still failed to delete temp table for %s.  I am giving up "
                   "and going home.",
                newdb->tablename);
        iq->usedb = usedb_sav;
        return -1;
    }

    rc = trans_commit(iq, tran, gbl_myhostname);
    if (rc) {
        sc_errf(s, "%d: trans_commit rc %d\n", __LINE__, rc);
        iq->usedb = usedb_sav;
        return -1;
    }

    iq->usedb = usedb_sav;
    return 0;
}

int do_setcompr(struct ireq *iq, const char *rec, const char *blob)
{
    int rc;
    tran_type *tran = NULL;
    if ((rc = trans_start(iq, NULL, &tran)) != 0) {
        cdb2buf_printf(iq->sb, ">%s -- trans_start rc:%d\n", __func__, rc);
        return rc;
    }
    tran->no_distributed_commit = 1;
    struct dbtable *db = iq->usedb;
    bdb_lock_table_write(db->handle, tran);
    int ra, ba;
    if ((rc = get_db_compress(db, &ra)) != 0) goto out;
    if ((rc = get_db_compress_blobs(db, &ba)) != 0) goto out;

    if (rec) ra = bdb_compr2algo(rec);
    if (blob) ba = bdb_compr2algo(blob);
    bdb_set_odh_options(db->handle, db->odh, ra, ba);
    if ((rc = put_db_compress(db, tran, ra)) != 0) goto out;
    if ((rc = put_db_compress_blobs(db, tran, ba)) != 0) goto out;
    if ((rc = trans_commit(iq, tran, gbl_myhostname)) == 0) {
        logmsg(LOGMSG_USER, "%s -- TABLE:%s  REC COMP:%s  BLOB COMP:%s\n",
               __func__, db->tablename, bdb_algo2compr(ra), bdb_algo2compr(ba));
    } else {
        cdb2buf_printf(iq->sb, ">%s -- trans_commit rc:%d\n", __func__, rc);
    }
    tran = NULL;

    int bdberr = 0;
    if ((rc = bdb_llog_scdone(thedb->bdb_env, setcompr, db->tablename, strlen(db->tablename) + 1, 0, &bdberr)) != 0) {
        logmsg(LOGMSG_ERROR, "%s -- bdb_llog_scdone rc:%d bdberr:%d\n", __func__, rc, bdberr);
    }

out:
    if (tran) {
        trans_abort(iq, tran);
    }
    return rc;
}

int dryrun_int(struct schema_change_type *s, struct dbtable *db, struct dbtable *newdb,
               struct scinfo *scinfo)
{
    int changed;
    struct scplan plan;

    if (s->headers != db->odh)
        s->header_change = s->force_dta_rebuild = s->force_blob_rebuild = 1;

    if (scinfo->olddb_inplace_updates && !s->ip_updates && !s->force_rebuild) {
        cdb2buf_printf(s->sb,
                    ">Cannot remove inplace updates without rebuilding.\n");
        return -1;
    }

    if (scinfo->olddb_instant_sc && !s->instant_sc) {
        cdb2buf_printf(
            s->sb,
            ">Cannot remove instant schema-change without rebuilding.\n");
        return -1;
    }

    if (s->force_rebuild) {
        cdb2buf_printf(s->sb, ">Forcing table rebuild\n");
        goto out;
    }

    if (s->force_dta_rebuild) {
        cdb2buf_printf(s->sb, ">Forcing data file rebuild\n");
    }

    if (s->force_blob_rebuild) {
        cdb2buf_printf(s->sb, ">Forcing blob file rebuild\n");
    }

    if (verify_constraints_exist(NULL, newdb, newdb, s)) {
        return -1;
    }

    if (s->compress != scinfo->olddb_compress) {
        s->force_dta_rebuild = 1;
    }

    if (s->compress_blobs != scinfo->olddb_compress_blobs) {
        s->force_blob_rebuild = 1;
    }

    changed = ondisk_schema_changed(db->tablename, newdb, NULL, s);
    if (changed < 0) {
        if (changed == SC_BAD_NEW_FIELD) {
            sc_client_error(s, ">Cannot add new field without dbstore or null");
            return -1;
        } else if (changed == SC_BAD_INDEX_CHANGE) {
            sc_client_error(s, ">Cannot change index referenced by other tables\n");
            return -1;
        } else if (changed == SC_BAD_DBPAD) {
            sc_client_error(s, ">Cannot change size of byte array without dbpad\n");
            return -1;
        } else if (changed == SC_BAD_DBSTORE_FUNC_NOT_NULL) {
            sc_client_error(s, ">Column must be nullable to use a function as its default value");
            return -1;
        } else if (changed == SC_BAD_DECIMAL_LEN) {
            sc_client_error(s, ">Cannot change size of decimal field");
            return -1;
        } else {
            sc_client_error(s, ">Failed to process schema!\n");
            return -1;
        }
    }

    if (create_schema_change_plan(s, db, newdb, &plan) != 0) {
        cdb2buf_printf(s->sb, ">Error in plan module.\n");
        cdb2buf_printf(s->sb, ">Will need to rebuild table\n");
        return 0;
    }

    if (changed == SC_NO_CHANGE) {
        if (db->n_constraints && newdb->n_constraints == 0) {
            cdb2buf_printf(s->sb, ">All table constraints will be dropped\n");
        } else {
            cdb2buf_printf(s->sb, ">There is no change in the schema\n");
        }
    } else if (db->schema_version >= MAXVER && newdb->instant_schema_change) {
        cdb2buf_printf(s->sb, ">Table is at version: %d MAXVER: %d\n",
                    db->schema_version, MAXVER);
        cdb2buf_printf(s->sb, ">Will need to rebuild table\n");
    }

out:
    print_schemachange_info(s, db, newdb);
    return 0;
}

int backout_schema_changes(struct ireq *iq, tran_type *tran)
{
    struct schema_change_type *s = NULL;
    comdb2_cheapstack_sym(stderr, "%s iq %p", __func__, iq);

    if (iq->sc_pending && !iq->sc_locked) {
        wrlock_schema_lk();
        iq->sc_locked = 1;
    }
    iq->sc_should_abort = 1;
    /* stop the logical redo threads waited for below */
    for (s = iq->sc_pending; s != NULL; s = s->sc_next)
        sc_set_should_abort(s);
    s = iq->sc = iq->sc_pending;
    while (s != NULL) {
        while (s->logical_livesc) {
            poll(NULL, 0, 100);
        }
        if (s->kind == SC_ADDTABLE) {
            /* drop the new table's reverse constraints before abort cleanup frees it */
            if (s->newdb)
                unlink_reverse_constraints(s->newdb);
            if (s->already_finalized) {
                rem_dbtable_from_thedb_dbs(s->db);
            }
            if (s->newdb) {
                backout_schemas(s->newdb->tablename);
            }
        } else if (s->db) {
            if (s->already_finalized)
                reload_db_tran(s->db, tran);
            else if (s->newdb) {
                backout_constraint_pointers(s->newdb, s->db);
            }
            change_schemas_recover(s->db->tablename);
            if (s->db->sc_genids) {
                free(s->db->sc_genids);
                s->db->sc_genids = NULL;
            }
        }
        /* TODO: (NC) Also delete view? */
        /* a retention change carries a reconfigured view that publish would
         * have handed to the views list; since we are backing out (publish did
         * not run, or it cleared newpartition on success), free it here */
        if (s->partition.type == PARTITION_RETENTION && s->newpartition) {
            timepart_free_view(s->newpartition);
            s->newpartition = NULL;
        }
        sc_del_unused_files_tran(s->db, tran);
        s = iq->sc = s->sc_next;
    }
    if (iq->sc_pending) {
        // createmastertbls only once
        create_sqlmaster_records(NULL);
        create_sqlite_master();
    }
    return 0;
}

int scdone_abort_cleanup(struct ireq *iq)
{
    int bdberr = 0, rc;
    struct schema_change_type *s = iq->sc;
    mark_schemachange_over(s->tablename);
    if (s->set_running)
        sc_set_running(iq, s, s->tablename, 0, gbl_myhostname, time(NULL),
                       __func__, __LINE__);
    if (s->kind == SC_ADDTABLE) {
        /* Only remove the table this schema change created.  If the add
         * failed early (e.g. table already exists), s->newdb is not set and
         * s->db may point to a pre-existing live table, which must not be
         * touched.  Backout has already removed newdb from thedb->dbs, so a
         * table still registered under this name belongs to someone else.
         */
        struct dbtable *newdb = s->newdb;
        if (newdb && newdb->handle && get_dbtable_by_name(s->tablename) != newdb) {
            delete_temp_table(iq, newdb);
            cleanup_newdb(newdb);
        }
    } else if (s->db && s->db->handle) {
        tran_type *lock_trans = NULL;
        if ((rc = trans_start(iq, NULL, &lock_trans)) == 0) {
            dbtable *db = NULL;
            bdb_lock_tablename_read(thedb->bdb_env, s->tablename, lock_trans);
            if (is_tablename_queue(s->tablename)) {
                db = getqueuebyname(s->tablename);
            } else {
                db = get_dbtable_by_name(s->tablename);
            }
            if (db)
                sc_del_unused_files(db);
            trans_abort(iq, lock_trans);
        }
    }
    if (bdb_set_schema_change_status(NULL, s->tablename, iq->sc_seed, 0, NULL,
                                     0, BDB_SC_ABORTED,
                                     errstat_get_str(&iq->errstat), &bdberr) ||
        bdberr != BDBERR_NOERROR) {
        logmsg(LOGMSG_ERROR,
               "%s: failed to set bdb schema change status, bdberr %d\n",
               __func__, bdberr);
    }
    return 0;
}
