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
#include <ctrace.h>
#include <views.h>
#include <memory_sync.h>

#include <str0.h>
#include <logmsg.h>

#include "schemachange.h"
#include "sc_global.h"
#include "sc_logic.h"
#include "sc_struct.h"
#include "sc_queues.h"
#include "sc_lua.h"
#include "sc_add_table.h"
#include "sc_callbacks.h"
#include "sc_util.h"
#include "sc_schema.h"
#include "crc32c.h"
#include "comdb2_atomic.h"
#include "bdb_api.h"
#include "macc_glue.h"

const char *get_hostname_with_crc32(bdb_state_type *bdb_state,
                                    unsigned int hash);

extern int gbl_test_sc_resume_race;
extern int gbl_retro_tpt_verbose;

/* If this is successful, it increments
 *
 * OWNERSHIP CONTRACT: on failure this may or may not have freed iq->sc, and the
 * return code cannot tell the two apart (SC_MASTER_DOWNGRADE, for instance, is
 * returned both from the early exit below and from do_alter_table()).  So every
 * path that frees iq->sc also sets it to NULL, which makes the caller's test:
 *
 *   iq->sc == NULL  <=>  the schema change was freed here
 *
 * A freed sc was always released before sc_set_running() succeeded, so it never
 * registered as running, never wrote an sc seed and never opened a temp btree:
 * there is nothing to back out and nothing to release.  A surviving sc, failed
 * or not, still owns its running mark, so the caller must either link it into
 * iq->sc_pending (whose walkers release the mark) or release it itself.
 * Callers must therefore check iq->sc before dereferencing it.
 *
 * NOTE: the iq->sc == NULL equivalence above holds for the OSQL callers, which
 * are the ones that test it.  It does not hold for s->is_osql == 0: an inline
 * non-OSQL schema change is freed by stop_and_free_sc() inside
 * do_schema_change_tran_int(), which releases the running mark but leaves
 * iq->sc dangling.  Only start_schema_change() takes that path, with an ireq it
 * discards immediately, so nothing dereferences it.
 *
 * Only an inline (nothrevent) schema change can return an error with the sc
 * still alive: rc is last assigned by sc_set_running() below, a non-zero there
 * returns straight away, and the asynchronous branch never touches rc.  So a
 * caller seeing rc != SC_OK with iq->sc != NULL is always looking at a schema
 * change that ran to completion inline and failed.
 *
 * NOTE: iq->sc, iq->sc_seed and iq->usedb are single-slot, so one ireq cannot
 * carry two schema changes at once.  Callers that share an ireq between merge
 * threads must therefore serialise on iq->sc_pending_mtx - see
 * sc_pending_lock() in osqlcomm.c.
 */
int start_schema_change_tran(struct ireq *iq, tran_type *trans)
{
    struct schema_change_type *s = iq->sc;
    int maxcancelretry = 10;
    int rc;

    if (!bdb_iam_master(thedb->bdb_env)) {
        sc_errf(s, "I am not master\n");
        free_schema_change_type(s);
        iq->sc = NULL;
        return SC_NOT_MASTER;
    }

    /* if we're not the master node then we can't do schema change! */
    if (thedb->master != gbl_myhostname) {
        sc_errf(s, "I am not master; master is %s\n", thedb->master);
        free_schema_change_type(s);
        iq->sc = NULL;
        return SC_NOT_MASTER;
    }

    if (!s->resume && s->preempted) {
        sc_errf(s, "Preempt table %s option %d\n", s->tablename, s->preempted);
        int nwait = 0;
        struct schema_change_type *alter =
            preempt_ongoing_alter(s->tablename, s->preempted);
        if (!alter) {
            errstat_set_strf(&iq->errstat, "Invalid option");
            free_schema_change_type(s);
            iq->sc = NULL;
            return SC_INVALID_OPTIONS;
        }
        free_schema_change_type(s);
        iq->sc = s = alter;
        /* TODO: preempted is probably broken; when fixed, remember to replace this is scs list too */
        /* wait for previous schemachange thread to exit */
        while (1) {
            Pthread_mutex_lock(&s->mtx);
            if (s->sc_rc == SC_DETACHED)
                break;
            Pthread_mutex_unlock(&s->mtx);
            sleep(1);
            nwait++;
            if (nwait > 30) {
                /* BUG */
                logmsg(LOGMSG_FATAL,
                       "%s:%d failed to wait for schemachange thread to exit\n",
                       __func__, __LINE__);
                abort();
            }
        }
        s->sc_rc = 0;
        s->resume = SC_PREEMPT_RESUME;
        s->nothrevent = 0;
        s->finalize = 0;
        /* stopping the previous run marked its transaction context as
         * aborted; the resumed run gets a fresh one */
        sc_tran_ctx_detach(s);
        Pthread_mutex_unlock(&s->mtx);
    }
    if (s->kind == SC_ALTERTABLE_PENDING) {
        s->nothrevent = 0;
        s->finalize = 0;
    }

    /* This section looks for resumed / resuming schema changes:
     * if there is one, then we attach to it here
     * NOTE: resuming a partition can create new schema changes
     * for shards that did not get a chance to start, but alas,
     * it is still a resume in which iq->sorese == NULL
     */
    if (!s->resume && iq->sorese &&
        (s->kind == SC_ADDTABLE || IS_FASTINIT(s) || IS_ALTERTABLE(s))) {
        struct schema_change_type *last_sc = NULL;
        struct schema_change_type *stored_sc = NULL;

        Pthread_mutex_lock(&sc_resuming_mtx);
        stored_sc = sc_resuming;
        /* Reconnect a resuming sc with a block processor. */
        while (stored_sc) {
            if (strcasecmp(stored_sc->tablename, s->tablename) == 0) {
                uuidstr_t us;
                comdb2uuidstr(stored_sc->uuid, us);
                logmsg(LOGMSG_INFO,
                       "Found ongoing schema change: uuid %s table %s kind %s\n",
                       us, stored_sc->tablename,
                       schema_change_kind(stored_sc));
                if (comdb2uuidcmp(stored_sc->uuid, iq->sorese->uuid) == 0) {
                    if (last_sc)
                        last_sc->sc_next = stored_sc->sc_next;
                    else
                        sc_resuming = sc_resuming->sc_next;
                    stored_sc->sc_next = NULL;
                } else {
                    /* TODO: found an ongoing sc with different uuid
                     * should we fail this one or override the old one?
                     *
                     * For now, I am failing this one.
                     */
                    sc_errf(s, "schema change already in progress\n");
                    free_schema_change_type(s);
                    iq->sc = NULL;
                    Pthread_mutex_unlock(&sc_resuming_mtx);
                    return SC_CANT_SET_RUNNING;
                }
                break;
            }

            last_sc = stored_sc;
            stored_sc = stored_sc->sc_next;
        }
        Pthread_mutex_unlock(&sc_resuming_mtx);
        if (stored_sc) {
            stored_sc->tran = trans;
            stored_sc->iq = iq;
            free_schema_change_type(s);
            /* TODO: this should not retry, see osql_sock_commit running_ddl flag; if we fixed that,
             * make sure we replace sc in scs list too
             */
            s = stored_sc;
            iq->sc = s;
            Pthread_mutex_lock(&s->mtx);
            s->nothrevent = 1;
            s->resume = SC_OSQL_RESUME;
            Pthread_mutex_unlock(&s->mtx);
            uuidstr_t us;
            comdb2uuidstr(s->uuid, us);
            logmsg(LOGMSG_INFO,
                   "Resuming schema change: uuid %s table %s"
                   " kind %s resume %d\n",
                   us, s->tablename, schema_change_kind(s), s->resume);

        } else {
            int bdberr;
            void *packed_sc_data = NULL;
            size_t packed_sc_data_len;
            if (bdb_get_in_schema_change(trans, s->tablename, &packed_sc_data,
                                         &packed_sc_data_len, &bdberr) ||
                bdberr != BDBERR_NOERROR) {
                logmsg(LOGMSG_WARN,
                       "%s: failed to discover whether table: "
                       "%s is in the middle of a schema change\n",
                       __func__, s->tablename);
            }
            if (packed_sc_data) {
                stored_sc = new_schemachange_type();
                if (!stored_sc) {
                    logmsg(LOGMSG_ERROR, "%s: ran out of memory\n", __func__);
                    free(packed_sc_data);
                    free_schema_change_type(s);
                    iq->sc = NULL;
                    return -1;
                }
                if (unpack_schema_change_type(stored_sc, packed_sc_data,
                                              packed_sc_data_len)) {
                    logmsg(LOGMSG_ERROR, "%s: failed to unpack sc\n", __func__);
                    free(packed_sc_data);
                    free_schema_change_type(stored_sc);
                    free_schema_change_type(s);
                    iq->sc = NULL;
                    return -1;
                }
                free(packed_sc_data);
                packed_sc_data = NULL;
            }
            if (stored_sc && !IS_UPRECS(stored_sc) &&
                IS_SC_DBTYPE_TAGGED_TABLE(stored_sc)) {
                if (comdb2uuidcmp(stored_sc->uuid, iq->sorese->uuid) == 0) {
                    s->rqid = stored_sc->rqid;
                    comdb2uuidcpy(s->uuid, stored_sc->uuid);
                    s->resume = 1;
                    uuidstr_t us;
                    comdb2uuidstr(s->uuid, us);
                    logmsg(LOGMSG_INFO,
                           "Resuming schema change: uuid %s table %s kind %s\n",
                           us, s->tablename, schema_change_kind(s));
                }
                free_schema_change_type(stored_sc);
            }
        }
    }

    unsigned long long seed = 0;
    const char *node = gbl_myhostname;
    if (s->tran == trans && iq->sc_seed) {
        seed = iq->sc_seed;
        logmsg(LOGMSG_WARN, "Starting schema change: table %s kind %s "
                            "transactionally reuse seed 0x%llx\n",
               s->tablename, schema_change_kind(s), seed);
    } else if (s->resume) {
        unsigned int host = 0;
        logmsg(LOGMSG_INFO, "Resuming schema change: fetching seed\n");
        if ((rc = fetch_sc_seed(s->tablename, thedb, &seed, &host))) {
            logmsg(LOGMSG_ERROR, "FAILED to fetch schema change seed\n");
            free_schema_change_type(s);
            iq->sc = NULL;
            return rc;
        }
        if (seed == 0 && host == 0) {
            logmsg(LOGMSG_ERROR, "Failed to determine host and seed!\n");
            free_schema_change_type(s);
            iq->sc = NULL;
            return SC_INTERNAL_ERROR; // SC_INVALID_OPTIONS?
        }
        logmsg(LOGMSG_INFO, "stored seed %016llx, stored host %u\n",
               seed, host);
        logmsg(
            LOGMSG_WARN,
            "Resuming previously restarted schema change, disabling plan.\n");

        node = get_hostname_with_crc32(thedb->bdb_env, host);
        logmsg(
            LOGMSG_INFO,
            "Resuming schema change: fetched seed 0x%llx, original node %s\n",
            seed, node ? node : "(unknown)");
        if (get_stopsc(__func__, __LINE__)) {
            errstat_set_strf(&iq->errstat, "Master node downgrading - new "
                                           "master will resume schemachange");
            free_schema_change_type(s);
            iq->sc = NULL;
            return SC_MASTER_DOWNGRADE;
        }
    } else {
        seed = bdb_get_a_genid(thedb->bdb_env);
        logmsg(LOGMSG_WARN, 
               "Starting schema change: table %s kind %s new seed 0x%llx\n",
               s->tablename, schema_change_kind(s), seed);
    }
    uuidstr_t us;
    comdb2uuidstr(s->uuid, us);
    s->seed = seed;
    /* tables reserved by a pending 2pc schema change */
    if (!s->resume && sc_2pc_table_reserved(s->tablename)) {
        errstat_set_strf(&iq->errstat, "Table %s is reserved by a pending distributed schema change", s->tablename);
        /* the client sees the status's error */
        if (s->status) {
            Pthread_mutex_lock(&s->status->mtx);
            if (!s->status->xerr.errval)
                errstat_set_rcstrf(&s->status->xerr, SC_CANT_SET_RUNNING,
                                   "Table %s is reserved by a pending distributed schema change", s->tablename);
            Pthread_mutex_unlock(&s->status->mtx);
        }
        free_schema_change_type(s);
        iq->sc = NULL;
        return SC_CANT_SET_RUNNING;
    }
    rc = sc_set_running(iq, s, s->tablename, s->preempted ? 2 : 1, node,
                        time(NULL), __func__, __LINE__);
    if (rc != 0) {
        logmsg(LOGMSG_INFO, "Failed sc_set_running %s rc %d\n", us, rc);
        if (IS_UPRECS(s) || !s->db || !s->db->doing_upgrade) {
            errstat_set_strf(&iq->errstat, "Schema change already in progress");
        } else {
            // upgrade can be preempted by other "real" schemachanges
            logmsg(LOGMSG_WARN, "Cancelling table upgrade threads. "
                                "Will start schemachange in a moment.\n");

            gbl_sc_abort = 1;
            MEMORY_SYNC;

            // give time to let upgrade threads exit
            while (maxcancelretry-- > 0) {
                sleep(1);
                if (s->db && !s->db->doing_upgrade)
                    break;
            }

            if (s->db && s->db->doing_upgrade) {
                sc_errf(s, "failed to cancel table upgrade threads\n");
            }
        }
        free_schema_change_type(s);
        iq->sc = NULL;
        return SC_CANT_SET_RUNNING;
    }

    logmsg(LOGMSG_INFO, "sc_set_running schemachange %s\n", us);

    iq->sc_host = node ? crc32c((uint8_t *)node, strlen(node)) : 0;
    /* we prevent a table from being schema changed multiple times in the same
     * transaction in replicant code; we do need here one seed per for every
     * table schema changed in this transaction, even though they share the same
     * sc_seed value
     * NOTE: only schema changes going through do_ddl() ever call
     * mark_schemachange_over_tran(), which is what removes this llmeta object;
     * persisting a seed for any other kind (sp, trigger, lua func) leaks it
     */
    if (thedb->master == gbl_myhostname && !s->resume && sc_kind_runs_do_ddl(s->kind)) {
        logmsg(LOGMSG_INFO, "Calling bdb_set_disable_plan_genid 0x%llx\n", seed);
        int bdberr;
        int rc = bdb_set_sc_seed(thedb->bdb_env, NULL, s->tablename, seed,
                                 iq->sc_host, &bdberr);
        if (rc) {
            logmsg(LOGMSG_ERROR, "%s Couldn't save schema change seed %llx (%llu) rc %d bdberr %d\n", s->tablename,
                   seed, seed, rc, bdberr);
        }
    }
    iq->sc_seed = seed;

    sc_arg_t *arg = malloc(sizeof(sc_arg_t));
    arg->trans = trans;
    arg->iq = iq;
    arg->sc = iq->sc;
    s->started = 0;

    if (s->resume && s->resume != SC_OSQL_RESUME && IS_ALTERTABLE(s)) {
        if (gbl_test_sc_resume_race) {
            logmsg(LOGMSG_INFO, "%s:%d sleeping 5s for sc_resume test\n",
                   __func__, __LINE__);
            sleep(5);
        }
        ATOMIC_ADD32(gbl_sc_resume_start, 1);
    }
    /*
    ** if s->kind == SC_PARTIALUPRECS, we're going radio silent from this point
    *forward
    ** in order to produce minimal spew
    */
    if (s->nothrevent) {
        if (s->kind != SC_PARTIALUPRECS)
            logmsg(LOGMSG_INFO, "Executing SYNCHRONOUSLY\n");
        rc = do_schema_change_tran(arg);
    } else {
        int max_threads =
            bdb_attr_get(thedb->bdb_attr, BDB_ATTR_SC_ASYNC_MAXTHREADS);
        Pthread_mutex_lock(&sc_async_mtx);
        while (!s->must_resume && !s->resume && max_threads > 0 &&
               sc_async_threads >= max_threads) {
            logmsg(LOGMSG_INFO, "Waiting for avaiable schema change threads\n");
            Pthread_cond_wait(&sc_async_cond, &sc_async_mtx);
        }
        sc_async_threads++;
        Pthread_mutex_unlock(&sc_async_mtx);

        if (s->kind != SC_PARTIALUPRECS)
            logmsg(LOGMSG_INFO, "Executing ASYNCHRONOUSLY\n");
        pthread_t tid;

        if (s->kind == SC_ALTERTABLE_PENDING ||
            s->preempted == SC_ACTION_RESUME) {
            free(arg);
            arg = NULL;
            Pthread_create(&tid, &gbl_pthread_attr_detached, (void *(*)(void *))do_schema_change_locked, s);
        } else {
            Pthread_mutex_lock(&s->mtxStart);
            Pthread_create(&tid, &gbl_pthread_attr_detached,
                                (void *(*)(void *))do_schema_change_tran_thd,
                                arg);
            while (!s->started) {
                Pthread_cond_wait(&s->condStart, &s->mtxStart);
            }
            Pthread_mutex_unlock(&s->mtxStart);
        }
    }
    /* SC_COMMIT_PENDING is SC_OK for the upper layers */
    if (rc == SC_COMMIT_PENDING) {
        rc = s->sc_rc = SC_OK;
    }

    return rc;
}

int start_schema_change(struct schema_change_type *s)
{
    struct ireq *iq = NULL;
    if (!s->resume && ATOMIC_LOAD32(gbl_scabort_cancelling)) {
        sc_errf(s, "schema changes are blocked while .scabort cancels the interrupted ones\n");
        free_schema_change_type(s);
        return SC_CANT_SET_RUNNING;
    }
    iq = (struct ireq *)calloc(1, sizeof(*iq));
    if (iq == NULL) {
        logmsg(LOGMSG_ERROR, "%s: failed to malloc ireq\n", __func__);
        return -1;
    }
    init_fake_ireq(thedb, iq);
    if (s->already_locked) iq->sc_locked = 1;
    iq->sc = s;
    s->iq = iq;
    if (s->db == NULL) {
        s->db = get_dbtable_by_name(s->tablename);
    }
    iq->usedb = s->db;
    s->usedbtablevers = s->db ? s->db->tableversion : 0;
    return start_schema_change_tran(iq, NULL);
}

void delay_if_sc_resuming(struct ireq *iq)
{
    if (gbl_sc_resume_start <= 0)
        return;

    int diff;
    int printerr = 0;
    int start_time = comdb2_time_epochms();
    while (gbl_sc_resume_start > 0) {
        if ((diff = comdb2_time_epochms() - start_time) > 300 && !printerr) {
            logmsg(LOGMSG_WARN, "Delaying since gbl_sc_resume_start has not "
                                "been reset to 0 for %dms\n",
                   diff);
            printerr = 1; // avoid spew
        }
        usleep(10000); // 10ms
    }
}

/* -99 if schema change already in progress */
int change_schema(char *table, char *fname, int odh, int compress,
                  int compress_blobs)
{
    struct schema_change_type *s = new_schemachange_type();
    if (!s) {
        logmsg(LOGMSG_ERROR, "%s: malloc failed\n", __func__);
        return -1;
    }
    strncpy0(s->tablename, table, sizeof(s->tablename));
    strncpy0(s->fname, fname, sizeof(s->fname));

    s->headers = odh;
    s->compress = compress;
    s->compress_blobs = compress_blobs;

    return start_schema_change(s);
}

int morestripe(struct dbenv *dbenvin, int newstripe, int blobstripe)
{
    struct schema_change_type *s = new_schemachange_type();
    if (!s) {
        logmsg(LOGMSG_ERROR, "%s: malloc failed\n", __func__);
        return -1;
    }
    s->kind = SC_LEGACY_MORESTRIPE;
    s->newdtastripe = newstripe;
    s->blobstripe = blobstripe;

    return start_schema_change(s);
}

int create_queue(struct dbenv *dbenvin, char *queuename, int avgitem,
                 int pagesize)
{
    struct schema_change_type *s = new_schemachange_type();
    if (!s) {
        logmsg(LOGMSG_ERROR, "%s: malloc failed\n", __func__);
        return -1;
    }
    s->kind = SC_LEGACY_QUEUE;
    strncpy0(s->tablename, queuename, sizeof(s->tablename));
    s->avgitemsz = avgitem;
    s->pagesize = pagesize;
    s->nothrevent = 1;

    return start_schema_change(s);
}

int fastinit_table(struct dbenv *dbenvin, char *table)
{
    struct schema_change_type *s;
    struct dbtable *db;

    db = get_dbtable_by_name(table);
    if (db == NULL) {
        logmsg(LOGMSG_ERROR, "%s: invalid table %s\n", __func__, table);
        return -1;
    }

    s = new_schemachange_type();
    if (!s) {
        logmsg(LOGMSG_ERROR, "%s: malloc failed\n", __func__);
        return -1;
    }
    strncpy0(s->tablename, db->tablename, sizeof(s->tablename));

    if (get_csc2_file(db->tablename, -1 /*highest csc2_version*/, &s->newcsc2,
                      NULL /*csc2len*/)) {
        logmsg(LOGMSG_ERROR, "%s: could not get schema for table: %s\n",
               __func__, db->tablename);
        return -1;
    }

    s->nothrevent = 1;
    s->finalize = 1;
    s->kind = SC_TRUNCATETABLE;
    s->same_schema = 1;
    s->headers = -1;
    s->compress = -1;
    s->compress_blobs = -1;
    s->ip_updates = -1;
    s->instant_sc = -1;

    if (start_schema_change(s) != SC_OK)
        return -1;
    return local_replicant_write_clear(NULL, NULL, get_dbtable_by_name(table));
}

int do_dryrun(struct schema_change_type *s)
{
    int rc = 0;
    struct dbtable *db = NULL;
    struct dbtable *newdb = NULL;
    struct scinfo scinfo = {0};

    // not sure if useful to print: sc_printf(s, "starting dryrun\n");
    db = get_dbtable_by_name(s->tablename);
    if (db == NULL && IS_ALTERTABLE(s)) {
        /* a partition created in one step has no table carrying its name;
           the shards share a schema, so plan against the first one */
        char *firstshard = timepart_shard_name(s->tablename, 0, 0, NULL);
        if (firstshard) {
            db = get_dbtable_by_name(firstshard);
            free(firstshard);
        }
    }
    if (db == NULL) {
        if (IS_ALTERTABLE(s) || IS_FASTINIT(s)) {
            sc_client_error(s, "Table %s does not exist", s->tablename);
            rc = -1;
            goto done;
        }
    } else {
        if (s->kind == SC_ADDTABLE) {
            cdb2buf_printf(s->sb, ">Table %s already exists\n", s->tablename);
            rc = -1;
            goto done;
        } else if (IS_FASTINIT(s)) {
            cdb2buf_printf(s->sb, ">Table %s will be truncated\n", s->tablename);
            goto done;
        } else if (s->kind == SC_DROPTABLE) {
            if (db->n_rev_constraints > 0 && !self_referenced_only(db)) {
                sc_client_error(s, "Can't drop a table referenced by a foreign key");
                rc = -1;
            } else {
                cdb2buf_printf(s->sb, ">Table %s will be dropped\n", s->tablename);
            }
            goto done;
        }
    }

    struct errstat err = {0};
    newdb = create_new_dbtable(thedb, db ? db->tablename : s->tablename, s->newcsc2, 0, 1, s->same_schema, 0, &err);
    if (!newdb) {
        sc_client_error(s, "%s", err.errstr);
        rc = SQLITE_ABORT;
        goto done;
    }

    if (sc_check_index_sizes(s, newdb)) {
        rc = SQLITE_ABORT;
        goto done;
    }

    if (db == NULL && newdb) {
        cdb2buf_printf(s->sb, ">Table %s will be added.\n", s->tablename);
        goto done;
    }
    set_schemachange_options(s, db, &scinfo);
    set_sc_flgs(s);

    newdb->odh = s->headers;
    newdb->instant_schema_change = newdb->odh && s->instant_sc;
    newdb->iq = s->iq;

    if (dryrun_int(s, db, newdb, &scinfo)) {
        rc = SQLITE_ABORT;
        goto done;
    }

done:
    if (rc == 0) {
        cdb2buf_printf(s->sb, "SUCCESS\n");
    } else {
        cdb2buf_printf(s->sb, "FAILED\n");
    }
    if (newdb) {
        backout_schemas(newdb->tablename);
        newdb->schema = NULL;
        freedb(newdb);
    }
    return rc;
}

int live_sc_post_delete_int(struct ireq *iq, void *trans,
                            unsigned long long genid, const void *old_dta,
                            unsigned long long del_keys,
                            blob_buffer_t *oldblobs)
{
    if (iq->usedb->sc_downgrading) {
        return ERR_NOMASTER;
    }

    if (iq->usedb->sc_from != iq->usedb) {
        return 0;
    }

    if (iq->usedb->sc_live_logical) {
        return 0;
    }

    if (is_genid_right_of_stripe_pointer(iq->usedb->handle, genid, iq->usedb->sc_from->sc_genids)) {
        return 0;
    }

    /* genid is older than schema change position - a delete from new
     * table will be required. */

    return live_sc_post_del_record(iq, trans, genid, old_dta, del_keys,
                                   oldblobs);
}

int live_sc_post_delete(struct ireq *iq, void *trans, unsigned long long genid,
                        const void *old_dta, unsigned long long del_keys,
                        blob_buffer_t *oldblobs)
{
    int rc = 0;
    Pthread_rwlock_rdlock(iq->usedb->sc_live_lk);

    rc = live_sc_post_delete_int(iq, trans, genid, old_dta, del_keys, oldblobs);

    Pthread_rwlock_unlock(iq->usedb->sc_live_lk);
    return rc;
}

/* If the schema change is to 1) remove ODH, 2) change the compression
   algorithm, 3) or alter a field from or to vutf8, unpack the blobs. */
static int unodhfy_if_necessary(struct ireq *iq, blob_buffer_t *blobs,
                                int maxblobs)
{
    int i, rc, oldodh, newodh, reccompr, oldcompr, newcompr, fromidx, blobidx;
    struct schema *from, *to;

    bdb_get_compr_flags(iq->usedb->sc_from->handle, &oldodh, &reccompr,
                        &oldcompr);
    bdb_get_compr_flags(iq->usedb->sc_to->handle, &newodh, &reccompr,
                        &newcompr);
    (void)reccompr;

    /* If we're removing the ODH, or changing the compression algorithm,
       unpack the blobs. */
    if ((oldodh && !newodh) || oldcompr != newcompr) {
        for (i = 0, rc = 0; i != maxblobs; ++i) {
            rc = unodhfy_blob_buffer(iq->usedb->sc_to, blobs + i, i);
            if (rc != 0)
                return rc;
        }
    }

    /* Check if we need to unpack vutf8. */
    assert(iq->usedb->sc_from != NULL && iq->usedb->sc_to != NULL);

    from = find_tag_schema(iq->usedb->sc_from, ".ONDISK");
    to = find_tag_schema(iq->usedb->sc_to, ".NEW..ONDISK");

    for (rc = 0, i = 0; i != to->nmembers; ++i) {
        /* If the field in the new schema is new, do nothing. */
        fromidx = find_field_idx_in_tag(from, to->member[i].name);
        if (fromidx < 0)
            continue;
        /* We only care about vutf8. So if neither the old
           nor new type is vutf8, continue. */
        if (to->member[i].type != SERVER_VUTF8 &&
            from->member[fromidx].type != SERVER_VUTF8)
            continue;
        /* Inline vutf8 data isn't preprocessed. Continue. */
        blobidx = from->member[fromidx].blob_index;
        if (blobidx < 0)
            continue;
        /* We have a preprocessed blob which is vutf8 or to be converted to
           vutf8, unpack it as we need to validate the utf8 content. */
        rc = unodhfy_blob_buffer(iq->usedb->sc_to, blobs + blobidx, blobidx);
        if (rc)
            break;
    }

    return rc;
}

int live_sc_post_add_int(struct ireq *iq, void *trans, unsigned long long genid,
                         uint8_t *od_dta, unsigned long long ins_keys,
                         blob_buffer_t *blobs, size_t maxblobs, int origflags,
                         int *rrn)
{
    int rc;

    if (iq->usedb->sc_downgrading) {
        return ERR_NOMASTER;
    }

    if (iq->usedb->sc_from != iq->usedb) {
        return 0;
    }

    if (iq->usedb->sc_live_logical) {
        return 0;
    }

    if (is_genid_right_of_stripe_pointer(iq->usedb->handle, genid, iq->usedb->sc_from->sc_genids)) {
        return 0;
    }

    if ((rc = unodhfy_if_necessary(iq, blobs, maxblobs)) != 0)
        return rc;

    return live_sc_post_add_record(iq, trans, genid, od_dta, ins_keys, blobs,
                                   maxblobs, origflags, rrn);
}

int live_sc_post_add(struct ireq *iq, void *trans, unsigned long long genid,
                     uint8_t *od_dta, unsigned long long ins_keys,
                     blob_buffer_t *blobs, size_t maxblobs, int origflags,
                     int *rrn)
{
    int rc;

    if (gbl_test_scindex_deadlock) {
        logmsg(LOGMSG_INFO, "%s: sleeping for 30s\n", __func__);
        sleep(30);
        logmsg(LOGMSG_INFO, "%s: slept 30s\n", __func__);
    }

    Pthread_rwlock_rdlock(iq->usedb->sc_live_lk);

    rc = live_sc_post_add_int(iq, trans, genid, od_dta, ins_keys, blobs,
                              maxblobs, origflags, rrn);

    Pthread_rwlock_unlock(iq->usedb->sc_live_lk);
    return rc;
}

/* should be really called live_sc_post_update_delayed_key_adds() */
int live_sc_delayed_key_adds(struct ireq *iq, void *trans,
                             unsigned long long newgenid, const void *od_dta,
                             unsigned long long ins_keys, int od_len)
{
    int rc = 0;
    Pthread_rwlock_rdlock(iq->usedb->sc_live_lk);

    rc = live_sc_post_update_delayed_key_adds(iq, trans, newgenid, od_dta, ins_keys, od_len);

    Pthread_rwlock_unlock(iq->usedb->sc_live_lk);
    return rc;
}

/* Updating of a record when schemachange is going means we have to check
       the schemachange pointer and depending on its location wrt. oldgenid and
   newgenid
       we need to perform one of the following actions:
    1) ...........oldgenid and newgenid
         ^__SC ptr
       nothing to do.

    2) oldgenid  ......  newgenid
                   ^__SC ptr
       post_delete(oldgenid)

    3) newgenid  ......  oldgenid
                   ^__SC ptr
       post_add(newgenid)

    4) newgenid and oldgenid  ......
                               ^__SC ptr
       actually_update(oldgen to newgenid)
*/
int live_sc_post_update_int(struct ireq *iq, void *trans,
                            unsigned long long oldgenid, const void *old_dta,
                            unsigned long long newgenid, const void *new_dta,
                            unsigned long long ins_keys,
                            unsigned long long del_keys, int od_len,
                            int *updCols, blob_buffer_t *blobs, size_t maxblobs,
                            int origflags, int rrn, int deferredAdd,
                            blob_buffer_t *oldblobs, blob_buffer_t *newblobs)
{
    if (iq->usedb->sc_downgrading) {
        return ERR_NOMASTER;
    }

    if (iq->usedb->sc_from != iq->usedb) {
        return 0;
    }

    if (iq->usedb->sc_live_logical) {
        return 0;
    }

    unsigned long long *sc_genids = iq->usedb->sc_from->sc_genids;
    if (iq->debug) {
        reqpushprefixf(iq, "live_sc_post_update: ");
    }

    int is_oldgen_gt_scptr = is_genid_right_of_stripe_pointer(
        iq->usedb->handle, oldgenid, sc_genids);
    int is_newgen_gt_scptr = is_genid_right_of_stripe_pointer(
        iq->usedb->handle, newgenid, sc_genids);
    int rc = 0;

    // spelling this out for legibility, various situations:
    if (is_newgen_gt_scptr &&
        is_oldgen_gt_scptr) // case 1) ..^........oldgenid and newgenid
    {
        if (iq->debug)
            reqprintf(iq,
                      "C1: scptr 0x%llx ... oldgenid 0x%llx newgenid 0x%llx ",
                      get_genid_stripe_pointer(oldgenid, sc_genids), oldgenid,
                      newgenid);
    } else if (is_newgen_gt_scptr &&
               !is_oldgen_gt_scptr) // case 2) oldgenid  .^....  newgenid
    {
        if (iq->debug)
            reqprintf(
                iq, "C2: oldgenid 0x%llx ... scptr 0x%llx ... newgenid 0x%llx ",
                oldgenid, get_genid_stripe_pointer(oldgenid, sc_genids),
                newgenid);
        rc = live_sc_post_del_record(iq, trans, oldgenid, old_dta, del_keys,
                                     oldblobs);
    } else if (!is_newgen_gt_scptr &&
               is_oldgen_gt_scptr) // case 3) newgenid  ..^...  oldgenid
    {
        if (iq->debug)
            reqprintf(
                iq, "C3: newgenid 0x%llx ...scptr 0x%llx ... oldgenid 0x%llx ",
                newgenid, get_genid_stripe_pointer(oldgenid, sc_genids),
                oldgenid);
        rc = unodhfy_if_necessary(iq, blobs, maxblobs);
        if (rc == 0)
            rc = live_sc_post_add_record(iq, trans, newgenid, new_dta, ins_keys,
                                         blobs, maxblobs, origflags, &rrn);
    } else if (!is_newgen_gt_scptr &&
               !is_oldgen_gt_scptr) // case 4) newgenid and oldgenid  ...^..
    {
        if (iq->debug)
            reqprintf(iq,
                      "C4: oldgenid 0x%llx newgenid 0x%llx ... scptr 0x%llx",
                      oldgenid, newgenid,
                      get_genid_stripe_pointer(oldgenid, sc_genids));
        rc = unodhfy_if_necessary(iq, blobs, maxblobs);
        if (rc == 0) {
            /* A retro-partitioned table can route oldgenid and newgenid to
             * different shards.  An in-place update would then leave the row
             * in the wrong shard (or, with a deferred index add, split the
             * row from its own keys, since the add would be routed
             * separately by newgenid).  Do a genuine delete from the old
             * destination plus add to the new one instead -- this is what a
             * not-yet-converted row gets anyway once the forward scan
             * reaches it, so placement stays consistent regardless of scan
             * timing.
             */
            struct dbtable *dest_old = _distribute_rows(iq->usedb, iq->usedb->sc_to, oldgenid);
            struct dbtable *dest_new = _distribute_rows(iq->usedb, iq->usedb->sc_to, newgenid);
            if (dest_old && dest_new && dest_old != dest_new) {
                if (gbl_retro_tpt_verbose)
                    logmsg(LOGMSG_DEBUG,
                           "%s: routing update across shard boundary, oldgenid 0x%llx dest %s, newgenid 0x%llx dest "
                           "%s\n",
                           __func__, oldgenid, dest_old->tablename, newgenid, dest_new->tablename);
                rc = live_sc_post_del_record(iq, trans, oldgenid, old_dta, del_keys, oldblobs);
                if (rc == 0) {
                    int fabricated_rrn = 2;
                    rc = live_sc_post_add_record(iq, trans, newgenid, new_dta, ins_keys, blobs, maxblobs, origflags,
                                                 &fabricated_rrn);
                }
            } else {
                rc = live_sc_post_upd_record(iq, trans, oldgenid, old_dta, newgenid, new_dta, ins_keys, del_keys,
                                             od_len, updCols, blobs, deferredAdd, oldblobs, newblobs);
            }
        }
    }

    if (iq->debug) reqpopprefixes(iq, 1);

    return rc;
}

int live_sc_post_update(struct ireq *iq, void *trans,
                        unsigned long long oldgenid, const void *old_dta,
                        unsigned long long newgenid, const void *new_dta,
                        unsigned long long ins_keys,
                        unsigned long long del_keys, int od_len, int *updCols,
                        blob_buffer_t *blobs, size_t maxblobs, int origflags,
                        int rrn, int deferredAdd, blob_buffer_t *oldblobs,
                        blob_buffer_t *newblobs)
{
    int rc;

    Pthread_rwlock_rdlock(iq->usedb->sc_live_lk);

    rc = live_sc_post_update_int(iq, trans, oldgenid, old_dta, newgenid,
                                 new_dta, ins_keys, del_keys, od_len, updCols,
                                 blobs, maxblobs, origflags, rrn, deferredAdd,
                                 oldblobs, newblobs);

    Pthread_rwlock_unlock(iq->usedb->sc_live_lk);
    return rc;
}

int live_sc_disable_inplace_blobs(struct ireq *iq)
{
    int rc = 0;
    Pthread_rwlock_rdlock(iq->usedb->sc_live_lk);
    if (iq->usedb->sc_from == iq->usedb && iq->usedb->sc_live_logical &&
        iq->usedb->sc_to->ix_blob)
        rc = 1;
    Pthread_rwlock_unlock(iq->usedb->sc_live_lk);
    return rc;
}

int live_sc_delay_key_add(struct ireq *iq)
{
    int rc = 0;
    Pthread_rwlock_rdlock(iq->usedb->sc_live_lk);
    if (iq->usedb->sc_from == iq->usedb && !iq->usedb->sc_live_logical &&
        iq->usedb->sc_to->n_constraints)
        rc = 1;
    Pthread_rwlock_unlock(iq->usedb->sc_live_lk);
    return rc;
}

/**********************************************************************/
/* I ORIGINALLY REMOVED THIS, THEN MERGING I SAW IT BACK IN COMDB2.C
    I AM LEAVING IT IN HERE FOR NOW (GOTTA ASK MARK)               */

static int add_table_for_recovery(struct ireq *iq, struct schema_change_type *s)
{
    struct dbtable *db;
    struct dbtable *newdb;
    int rc;

    db = get_dbtable_by_name(s->tablename);
    if (db == NULL) {
        wrlock_schema_lk();
        s->timepartition_name =
            timepart_is_next_shard(s->tablename, &s->timepartition_version);
        rc = do_add_table(iq, s, NULL);
        unlock_schema_lk();
        return rc;
    }

    /* Shouldn't get here */
    if (s->kind == SC_ADDTABLE) {
        logmsg(LOGMSG_FATAL, "table '%s' already exists\n", s->tablename);
        abort();
        return -1;
    }

    if (s->headers != db->odh) {
        s->header_change = s->force_dta_rebuild = s->force_blob_rebuild = 1;
    }

    struct errstat err = {0};
    newdb = create_new_dbtable(thedb, s->tablename, s->newcsc2,
                               (s->dbnum != -1) ? s->dbnum : 0, 1, 1, 0, &err);
    if (!newdb) {
        logmsg(LOGMSG_FATAL, "Shouldn't happen in this piece of code %s:%d.\n",
               __FILE__, __LINE__);
        sc_client_error(s, "%s", err.errstr);
        backout_schemas(newdb->tablename);
        abort();
    }
    db->sc_to = newdb;

    newdb->odh = s->headers;
    /* Don't lose precious flags like this */
    newdb->inplace_updates = s->headers && s->ip_updates;
    newdb->instant_schema_change = s->headers && s->instant_sc;
    newdb->schema_version = get_csc2_version(newdb->tablename);

    if (verify_constraints_exist(NULL, newdb, newdb, s) != 0) {
        backout_schemas(newdb->tablename);
        abort();
    }

    rc = open_temp_newdb_resume(newdb, 1, NULL);
    if (rc) {
        backout_schemas(newdb->tablename);
        abort();
    }

    return 0;
}

/* Make sure that logical recovery has tables to work with */
int add_schema_change_tables()
{
    int rc;
    int scabort = 0;

    /* if a schema change is currently running don't try to resume one */
    Pthread_mutex_lock(&schema_change_in_progress_mutex);
    if (get_schema_change_in_progress(__func__, __LINE__)) {
        Pthread_mutex_unlock(&schema_change_in_progress_mutex);
        return 0;
    }
    Pthread_mutex_unlock(&schema_change_in_progress_mutex);
    struct ireq iq;
    init_fake_ireq(thedb, &iq);

    for (int i = 0; i < thedb->num_dbs; ++i) {
        int bdberr;
        void *packed_sc_data = NULL;
        size_t packed_sc_data_len = 0;
        if (bdb_get_in_schema_change(NULL /*tran*/, thedb->dbs[i]->tablename,
                                     &packed_sc_data, &packed_sc_data_len,
                                     &bdberr) ||
            bdberr != BDBERR_NOERROR) {
            logmsg(LOGMSG_ERROR,
                   "%s: failed to discover "
                   "whether table: %s is in the middle of a schema change\n",
                   __func__, thedb->dbs[i]->tablename);
            continue;
        }

        /* if we got some data back, that means we were in a schema change */
        if (packed_sc_data) {
            struct schema_change_type *s;
            logmsg(LOGMSG_WARN, "%s: table: %s is in the middle of a "
                                "schema change, adding table...\n",
                   __func__, thedb->dbs[i]->tablename);

            s = new_schemachange_type();
            if (!s) {
                logmsg(LOGMSG_ERROR, "%s: ran out of memory\n", __func__);
                free(packed_sc_data);
                return -1;
            }

            if (unpack_schema_change_type(s, packed_sc_data,
                                          packed_sc_data_len)) {
                sc_errf(s, "could not unpack the schema change data retrieved "
                           "from the low level meta table\n");
                free(packed_sc_data);
                free_schema_change_type(s);
                return -1;
            }

            /* Give operators a chance to prevent a schema change from resuming:
             * do not open its new btrees.  The cancellation itself is left to
             * resume_schema_change(), which runs on the master only and also
             * removes the marker file.
             */
            char *abort_filename =
                comdb2_location("marker", "%s.scabort", thedb->envname);
            if (access(abort_filename, F_OK) == 0) {
                logmsg(LOGMSG_WARN, "%s: found '%s', not adding tables of %s\n", __func__, abort_filename,
                       thedb->dbs[i]->tablename);
                scabort = 1;
            }

            free(abort_filename);
            free(packed_sc_data);

            if (scabort) {
                free_schema_change_type(s);
                return 0;
            }

            MEMORY_SYNC;

            if (IS_FASTINIT(s) || !IS_SC_DBTYPE_TAGGED_TABLE(s)) {
                free_schema_change_type(s);
                return 0;
            }

            iq.sc = s;
            rc = add_table_for_recovery(&iq, s);
            iq.sc = NULL;

            free_schema_change_type(s);
            return rc;
        }
    }

    return 0;
}

int sc_timepart_add_table(const char *existingTableName,
                          const char *newTableName, struct errstat *xerr)
{
    struct schema_change_type sc = {0};
    char *schemabuf = NULL;
    struct dbtable *db;

    init_schemachange_type(&sc);
    /* prepare sc */
    sc.onstack = 1;
    sc.views_locked = 1;

    snprintf(sc.tablename, sizeof(sc.tablename), "%s", newTableName);
    sc.tablename[sizeof(sc.tablename) - 1] = '\0';

    sc.scanmode = gbl_default_sc_scanmode;

    sc.live = 1;
    sc.use_plan = 1;

    /* this is a table add */
    sc.kind = SC_ADDTABLE;
    sc.finalize = 1;

    sc.keep_locked = 1;

    /* get new schema */
    db = get_dbtable_by_name(existingTableName);
    if (db == NULL) {
        xerr->errval = SC_VIEW_ERR_BUG;
        snprintf(xerr->errstr, sizeof(xerr->errstr), "table '%s' not found\n",
                 existingTableName);
        goto error;
    }
    if (get_csc2_file(db->tablename, -1 /*highest csc2_version*/, &schemabuf,
                      NULL /*csc2len*/)) {
        xerr->errval = SC_VIEW_ERR_BUG;
        snprintf(xerr->errstr, sizeof(xerr->errstr),
                 "could not get schema for table '%s'\n", existingTableName);
        goto error;
    }
    sc.newcsc2 = schemabuf;

    /* make table odh, compression, ipu, instantsc the same for the new table */
    if (db->odh) sc.headers = 1;
    if (get_db_compress(db, &sc.compress)) {
        xerr->errval = SC_VIEW_ERR_BUG;
        snprintf(xerr->errstr, sizeof(xerr->errstr),
                 "could not get compression for table '%s'\n",
                 existingTableName);
        goto error;
    }
    if (get_db_compress_blobs(db, &sc.compress_blobs)) {
        xerr->errval = SC_VIEW_ERR_BUG;
        snprintf(xerr->errstr, sizeof(xerr->errstr),
                 "could not get blob compression for table '%s'\n",
                 existingTableName);
        goto error;
    }
    if (get_db_inplace_updates(db, &sc.ip_updates)) {
        xerr->errval = SC_VIEW_ERR_BUG;
        snprintf(xerr->errstr, sizeof(xerr->errstr),
                 "could not get ipu for table '%s'\n", existingTableName);
        goto error;
    }
    if (db->instant_schema_change) sc.instant_sc = 1;

    /* still one schema change at a time */
    if (thedb->master != gbl_myhostname) {
        xerr->errval = SC_VIEW_ERR_EXIST;
        snprintf(xerr->errstr, sizeof(xerr->errstr),
                 "I am not master; master is %s\n", thedb->master);
        goto error;
    }

    if (sc_set_running(NULL, &sc, sc.tablename, 1, gbl_myhostname, time(NULL),
                       __func__, __LINE__) != 0) {
        xerr->errval = SC_VIEW_ERR_EXIST;
        snprintf(xerr->errstr, sizeof(xerr->errstr), "schema change running");
        goto error;
    }

    /* do the dance */
    sc.nothrevent = 1;

    /* save timepartition name here */
    sc.timepartition_name = db->timepartition_name;
    /* the new shard inherits the version of the newest shard, as phase 2
     * will set it; creating it with 0 leaves replicant sqlite engines
     * caching a stale version once the shard joins the partition */
    sc.timepartition_version = db->tableversion;

    int rc = do_schema_change_locked(&sc, NULL);
    if (rc) {
        xerr->errval = SC_VIEW_ERR_SC;
        snprintf(xerr->errstr, sizeof(xerr->errstr), "failed to add table");
    } else
        xerr->errval = SC_VIEW_NOERR;

    create_sqlmaster_records(NULL);
    create_sqlite_master();

    unlock_schema_lk();

    return xerr->errval;

error:
    free_schema_change_type(&sc);
    return xerr->errval;
}

int sc_timepart_drop_table(const char *tableName, struct errstat *xerr)
{
    struct schema_change_type sc = {0};
    struct dbtable *db;
    char *schemabuf = NULL;
    int rc;

    init_schemachange_type(&sc);
    /* prepare sc */
    sc.onstack = 1;

    snprintf(sc.tablename, sizeof(sc.tablename), "%s", tableName);
    sc.tablename[sizeof(sc.tablename) - 1] = '\0';

    sc.scanmode = gbl_default_sc_scanmode;

    sc.live = 1;
    sc.use_plan = 1;

    /* this is a table add */
    sc.kind = SC_DROPTABLE;
    sc.finalize = 1;

    sc.keep_locked = 1;

    /* get new schema */
    db = get_dbtable_by_name(tableName);
    if (db == NULL) {
        xerr->errval = SC_VIEW_ERR_BUG;
        snprintf(xerr->errstr, sizeof(xerr->errstr), "table '%s' not found\n",
                 tableName);
        goto error;
    }

    /* still one schema change at a time */
    if (thedb->master != gbl_myhostname) {
        xerr->errval = SC_VIEW_ERR_EXIST;
        snprintf(xerr->errstr, sizeof(xerr->errstr),
                 "I am not master; master is %s\n", thedb->master);
        goto error;
    }

    if (sc_set_running(NULL, &sc, sc.tablename, 1, gbl_myhostname, time(NULL),
                       __func__, __LINE__) != 0) {
        xerr->errval = SC_VIEW_ERR_EXIST;
        snprintf(xerr->errstr, sizeof(xerr->errstr), "schema change running");
        goto error;
    }

    /* do the dance */
    sc.nothrevent = 1;

    /* dropping the table is another monumental piece of 5 minute dump...
       creates a new temp table and than deletes it... need schema here */
    /*do_crap*/
    {
        /* Find the existing table and use its current schema */
        if (get_csc2_file(db->tablename, -1 /*highest csc2_version*/,
                          &schemabuf, NULL /*csc2len*/)) {
            xerr->errval = SC_VIEW_ERR_BUG;
            snprintf(xerr->errstr, sizeof(xerr->errstr),
                     "%s: could not get schema for table: %s\n", __func__,
                     db->tablename);
            cleanup_strptr(&schemabuf);
            goto error;
        }

        sc.same_schema = 1;
        sc.newcsc2 = schemabuf;
    }

    rc = do_schema_change_locked(&sc, NULL);
    if (rc) {
        xerr->errval = SC_VIEW_ERR_SC;
        snprintf(xerr->errstr, sizeof(xerr->errstr), "failed to drop table");
    } else
        xerr->errval = SC_VIEW_NOERR;

    create_sqlmaster_records(NULL);
    create_sqlite_master();

    unlock_schema_lk();

    return xerr->errval;

error:
    free_schema_change_type(&sc);
    return xerr->errval;
}

int sc_timepart_truncate_table(const char *tableName, struct errstat *xerr,
                               void *partition)
{
    struct schema_change_type sc = {0};
    int rc;

    init_schemachange_type(&sc);
    sc.onstack = 1;
    sc.kind = SC_TRUNCATETABLE;
    sc.nothrevent = 1;
    sc.same_schema = 1;
    sc.finalize = 1;
    sc.is_osql = 1;
    sc.newpartition = partition;

    sc.keep_locked = 1;

    /* use real table name, not the sql alias */
    struct dbtable *table = get_dbtable_by_name(tableName);
    if (!table) {
        logmsg(LOGMSG_ERROR, "%s: table not found: %s\n", __func__,
               tableName);
        errstat_set_rcstrf(xerr, SC_CSC2_ERROR,
                           "Table %s not found", tableName);
        return xerr->errval;
    }
    strncpy0(sc.tablename, table->tablename, MAXTABLELEN);

    /* note: we need to read csc2 non-transactionally, otherwise we
     * self-deadlock with the do_ddl
     */
    rc = get_csc2_file_tran(sc.tablename, -1, &sc.newcsc2, NULL, NULL);
    if (rc) {
        logmsg(LOGMSG_ERROR, "%s: table schema not found: %s\n", __func__,
               sc.tablename);
        errstat_set_rcstrf(xerr, SC_CSC2_ERROR,
                           "Table %s schema cannot be found", tableName);
        return xerr->errval;
    }

    rc = do_schema_change_locked(&sc, NULL);
    if (rc) {
        errstat_set_rcstrf(xerr, SC_VIEW_ERR_SC, "failed to truncate table");
        return xerr->errval;
    }

    create_sqlmaster_records(NULL);
    create_sqlite_master();

    unlock_schema_lk();

    bzero(xerr, sizeof(*xerr));
    return 0;
}

/* shortcut for running table upgrade in a schemachange shell */
int start_table_upgrade(struct dbenv *dbenv, const char *tbl,
                        unsigned long long genid, int full, int partial,
                        int sync)
{
    struct schema_change_type *sc =
        calloc(1, sizeof(struct schema_change_type));
    if (sc == NULL) return ENOMEM;

    if ((full == 0 && partial == 0) || (full != 0 && partial != 0)) {
        free(sc);
        return EINVAL;
    }

    sc->live = 1;
    sc->finalize = 1;
    sc->scanmode = gbl_default_sc_scanmode;
    sc->headers = -1;
    sc->ip_updates = 1;
    sc->instant_sc = 1;
    sc->nothrevent = sync;
    strncpy0(sc->tablename, tbl, sizeof(sc->tablename));
    sc->kind = full ? SC_FULLUPRECS : SC_PARTIALUPRECS;
    sc->partialuprecs = partial;
    sc->start_genid = genid;

    return start_schema_change(sc);
}

static const char *delims = " \n\r\t";
int gbl_commit_sleep;
int gbl_convert_sleep;

void handle_setcompr(COMDB2BUF *sb)
{
    int rc;
    struct dbtable *db;
    struct ireq iq;
    char line[256];
    char *tok, *saveptr;
    const char *tbl = NULL, *rec = NULL, *blob = NULL;

    if ((rc = cdb2buf_gets(line, sizeof(line), sb)) < 0) {
        fprintf(stderr, "%s -- cdb2buf_gets rc: %d\n", __func__, rc);
        return;
    }
    if ((tok = strtok_r(line, delims, &saveptr)) == NULL) {
        cdb2buf_printf(sb, ">Bad arguments\n");
        goto out;
    }
    do {
        if (strcmp(tok, "tbl") == 0)
            tbl = strtok_r(NULL, delims, &saveptr);
        else if (strcmp(tok, "rec") == 0)
            rec = strtok_r(NULL, delims, &saveptr);
        else if (strcmp(tok, "blob") == 0)
            blob = strtok_r(NULL, delims, &saveptr);
        else {
            cdb2buf_printf(sb, ">Bad arguments\n");
            goto out;
        }
    } while ((tok = strtok_r(NULL, delims, &saveptr)) != NULL);

    if (rec == NULL && blob == NULL) {
        cdb2buf_printf(sb, ">No compression operation specified\n");
        goto out;
    }
    if ((db = get_dbtable_by_name(tbl)) == NULL) {
        cdb2buf_printf(sb, ">Table not found: %s\n", tbl);
        goto out;
    }
    if (!db->odh) {
        cdb2buf_printf(sb, ">Table isn't ODH\n");
        goto out;
    }

    init_fake_ireq(thedb, &iq);
    iq.usedb = db;
    iq.sb = sb;

    wrlock_schema_lk();
    rc = do_setcompr(&iq, rec, blob);
    unlock_schema_lk();

    if (rc == 0)
        cdb2buf_printf(sb, "SUCCESS\n");
    else
    out:
    cdb2buf_printf(sb, "FAILED\n");

    cdb2buf_flush(sb);
}

void vsb_printf(loglvl lvl, COMDB2BUF *sb, const char *sb_prefix,
                const char *prefix, const char *fmt, va_list args)
{
    char line[1024];
    char *s;
    char *next;

    vsnprintf(line, sizeof(line), fmt, args);
    s = line;
    while ((next = strchr(s, '\n'))) {
        *next = 0;

        if (sb) {
            cdb2buf_printf(sb, "%s%s\n", sb_prefix, s);
            cdb2buf_flush(sb);
        }
        logmsg(lvl, "%s%s\n", prefix, s);
        ctrace("%s%s\n", prefix, s);

        s = next + 1;
    }
    if (*s) {
        if (sb) {
            cdb2buf_printf(sb, "%s%s", sb_prefix, s);
            cdb2buf_flush(sb);
        }

        printf("%s%s\n", prefix, s);
        ctrace("%s%s\n", prefix, s);
    }
}

void sb_printf(COMDB2BUF *sb, const char *fmt, ...)
{
    va_list args;
    va_start(args, fmt);

    vsb_printf(LOGMSG_INFO, sb, "?", "", fmt, args);

    va_end(args);
}

void sb_errf(COMDB2BUF *sb, const char *fmt, ...)
{
    va_list args;
    va_start(args, fmt);

    vsb_printf(LOGMSG_ERROR, sb, "!", "", fmt, args);

    va_end(args);
}

void sc_printf(struct schema_change_type *s, const char *fmt, ...)
{
    va_list args;
    va_start(args, fmt);

    if (s && s->kind == SC_PARTIALUPRECS) {
        va_end(args);
        return;
    }

    if (s && s->sb)
        Pthread_mutex_lock(&schema_change_sbuf2_lock);

    vsb_printf(LOGMSG_INFO, (s) ? s->sb : NULL, "?", "Schema change info: ",
               fmt, args);

    if (s && s->sb)
        Pthread_mutex_unlock(&schema_change_sbuf2_lock);

    va_end(args);
}

void sc_errf(struct schema_change_type *s, const char *fmt, ...)
{
    va_list args;
    va_start(args, fmt);

    if (s && s->kind == SC_PARTIALUPRECS) {
        va_end(args);
        return;
    }

    if (s && s->sb)
        Pthread_mutex_lock(&schema_change_sbuf2_lock);

    vsb_printf(LOGMSG_ERROR, (s) ? s->sb : NULL, "!", "Schema change error: ",
               fmt, args);

    if (s && s->sb)
        Pthread_mutex_unlock(&schema_change_sbuf2_lock);

    va_end(args);
}

const char *schema_change_kind(struct schema_change_type *s)
{
    switch(s->kind) {
    case SC_LEGACY_QUEUE: return "SC_LEGACY_QUEUE";
    case SC_LEGACY_MORESTRIPE: return "SC_LEGACY_MORESTRIPE";
    case SC_ADD_QDB_FILE: return "SC_ADD_QDB_FILE";
    case SC_DEL_QDB_FILE: return "SC_DEL_QDB_FILE";
    case SC_ADD_VIEW: return "SC_ADD_VIEW";
    case SC_DROP_VIEW: return "SC_DROP_VIEW";
    case SC_ADDSP: return "SC_ADDSP";
    case SC_DELSP: return "SC_DELSP";
    case SC_DEFAULTSP: return "SC_DEFAULTSP";
    case SC_SHOWSP: return "SC_SHOWSP";
    case SC_DEFAULTCONS: return "SC_DEFAULTCONS";
    case SC_ADD_TRIGGER: return "SC_ADD_TRIGGER";
    case SC_DEL_TRIGGER: return "SC_DEL_TRIGGER";
    case SC_ADD_SFUNC: return "SC_ADD_SFUNC";
    case SC_DEL_SFUNC: return "SC_DEL_SFUNC";
    case SC_ADD_AFUNC: return "SC_ADD_AFUNC";
    case SC_DEL_AFUNC: return "SC_DEL_AFUNC";
    case SC_FULLUPRECS: return "SC_FULLUPRECS";
    case SC_PARTIALUPRECS: return "SC_PARTIALUPRECS";
    case SC_DROPTABLE: return "SC_DROPTABLE";
    case SC_TRUNCATETABLE: return "SC_TRUNCATETABLE";
    case SC_ADDTABLE: return "SC_ADDTABLE";
    case SC_RENAMETABLE: return "SC_RENAMETABLE";
    case SC_ALIASTABLE: return "SC_ALIASTABLE";
    case SC_ALTERTABLE: return "SC_ALTERTABLE";
    case SC_ALTERTABLE_PENDING: return "SC_ALTERTABLE_PENDING";
    case SC_REBUILDTABLE: return "SC_REBUILDTABLE";
    case SC_ALTERTABLE_INDEX: return "SC_ALTERTABLE_INDEX";
    case SC_DROPTABLE_INDEX: return "SC_DROPTABLE_INDEX";
    case SC_REBUILDTABLE_INDEX: return "SC_REBUILDTABLE_INDEX";
    case SC_BULK_IMPORT: return "SC_BULK_IMPORT";
    }
    return "UNKNOWN";
}

/* 2pc sc_lists being resumed or waiting for a retry */
struct sc_2pc_resume {
    uuid_t uuid;
    int active;  /* being resumed */
    int retries; /* failed resumes since it last committed or aborted */
    /* reserved tables */
    int ntables;
    char **tables;
    struct sc_2pc_resume *next;
};
static struct sc_2pc_resume *sc_2pc_resumes = NULL;
static pthread_mutex_t sc_2pc_resume_lk = PTHREAD_MUTEX_INITIALIZER;

#define SC_2PC_RESUME_RETRY_SECS 10
#define SC_2PC_RESUME_RETRY_MAX_SECS 300

/* call with sc_2pc_resume_lk */
static struct sc_2pc_resume **sc_2pc_resume_find_lk(uuid_t uuid)
{
    struct sc_2pc_resume **pr = &sc_2pc_resumes;
    while (*pr && comdb2uuidcmp((*pr)->uuid, uuid))
        pr = &(*pr)->next;
    return pr;
}

/* call with sc_2pc_resume_lk: find or add uuid's entry; NULL on oom */
static struct sc_2pc_resume *sc_2pc_resume_get_lk(uuid_t uuid)
{
    struct sc_2pc_resume **pr = sc_2pc_resume_find_lk(uuid);
    if (!*pr && (*pr = calloc(1, sizeof(struct sc_2pc_resume))))
        comdb2uuidcpy((*pr)->uuid, uuid);
    return *pr;
}

/* call with sc_2pc_resume_lk: drop r once unused */
static void sc_2pc_resume_prune_lk(struct sc_2pc_resume **pr)
{
    struct sc_2pc_resume *r = *pr;
    if (r && !r->active && !r->retries && !r->ntables) {
        *pr = r->next;
        free(r);
    }
}

int sc_2pc_resume_begin(sc_list_2pc_t *dist, uuid_t uuid)
{
    int rc = 1;
    Pthread_mutex_lock(&sc_2pc_resume_lk);
    struct sc_2pc_resume *r = sc_2pc_resume_get_lk(uuid);
    /* out of memory: resume it untracked */
    if (r && r->active)
        rc = 0;
    else if (r)
        r->active = 1;
    Pthread_mutex_unlock(&sc_2pc_resume_lk);
    if (rc) {
        dist->resuming = 1;
        comdb2uuidcpy(dist->uuid, uuid);
    }
    return rc;
}

static void sc_2pc_resume_end(uuid_t uuid)
{
    Pthread_mutex_lock(&sc_2pc_resume_lk);
    struct sc_2pc_resume **pr = sc_2pc_resume_find_lk(uuid);
    if (*pr) {
        (*pr)->active = 0;
        sc_2pc_resume_prune_lk(pr);
    }
    Pthread_mutex_unlock(&sc_2pc_resume_lk);
}

int sc_2pc_resume_retry_secs(uuid_t uuid)
{
    int retries = 1;
    Pthread_mutex_lock(&sc_2pc_resume_lk);
    struct sc_2pc_resume *r = sc_2pc_resume_get_lk(uuid);
    if (r)
        retries = ++r->retries;
    Pthread_mutex_unlock(&sc_2pc_resume_lk);
    int secs = SC_2PC_RESUME_RETRY_SECS;
    while (--retries > 0 && secs < SC_2PC_RESUME_RETRY_MAX_SECS)
        secs *= 2;
    return secs < SC_2PC_RESUME_RETRY_MAX_SECS ? secs : SC_2PC_RESUME_RETRY_MAX_SECS;
}

static void sc_2pc_reserve_table(uuid_t uuid, const char *table)
{
    Pthread_mutex_lock(&sc_2pc_resume_lk);
    struct sc_2pc_resume *r = sc_2pc_resume_get_lk(uuid);
    /* every retry of its resume reserves the same tables again */
    for (int i = 0; r && i < r->ntables; i++) {
        if (!strcasecmp(r->tables[i], table)) {
            Pthread_mutex_unlock(&sc_2pc_resume_lk);
            return;
        }
    }
    char **tables = r ? realloc(r->tables, (r->ntables + 1) * sizeof(char *)) : NULL;
    if (tables) {
        r->tables = tables;
        if ((tables[r->ntables] = strdup(table)) != NULL)
            r->ntables++;
    }
    Pthread_mutex_unlock(&sc_2pc_resume_lk);
}

void sc_2pc_reserve_sc(uuid_t uuid, struct schema_change_type *sc)
{
    sc_2pc_reserve_table(uuid, sc->tablename);
    /* a generic shard is named by its partition too */
    if ((sc->partition.type == PARTITION_ADD_GENSHARD || sc->partition.type == PARTITION_REM_GENSHARD) &&
        sc->partition.u.genshard.tablename[0])
        sc_2pc_reserve_table(uuid, sc->partition.u.genshard.tablename);
}

int sc_2pc_table_reserved(const char *table)
{
    int reserved = 0;
    Pthread_mutex_lock(&sc_2pc_resume_lk);
    for (struct sc_2pc_resume *r = sc_2pc_resumes; r && !reserved; r = r->next)
        for (int i = 0; i < r->ntables && !reserved; i++)
            reserved = !strcasecmp(r->tables[i], table);
    Pthread_mutex_unlock(&sc_2pc_resume_lk);
    return reserved;
}

void sc_2pc_resume_done(uuid_t uuid)
{
    Pthread_mutex_lock(&sc_2pc_resume_lk);
    struct sc_2pc_resume **pr = sc_2pc_resume_find_lk(uuid);
    if (*pr) {
        (*pr)->retries = 0;
        for (int i = 0; i < (*pr)->ntables; i++)
            free((*pr)->tables[i]);
        free((*pr)->tables);
        (*pr)->tables = NULL;
        (*pr)->ntables = 0;
        sc_2pc_resume_prune_lk(pr);
    }
    Pthread_mutex_unlock(&sc_2pc_resume_lk);
}

void sc_list_2pc_free(sc_list_2pc_t *dist)
{
    if (!dist)
        return;
    if (dist->resuming)
        sc_2pc_resume_end(dist->uuid);
    free(dist->dist_txnid);
    free(dist->coordinator_dbname);
    free(dist->coordinator_tier);
    for (int i = 0; i < dist->nparticipants; i++) {
        free(dist->participant_names[i]);
        free(dist->participant_tiers[i]);
    }
    free(dist->participant_names);
    free(dist->participant_tiers);
    free(dist);
}

int sc_list_2pc_add_participant(sc_list_2pc_t *dist, const char *name, const char *tier)
{
    char **names = realloc(dist->participant_names, (dist->nparticipants + 1) * sizeof(char *));
    if (!names)
        return -1;
    dist->participant_names = names;
    char **tiers = realloc(dist->participant_tiers, (dist->nparticipants + 1) * sizeof(char *));
    if (!tiers)
        return -1;
    dist->participant_tiers = tiers;
    names[dist->nparticipants] = strdup(name);
    tiers[dist->nparticipants] = strdup(tier);
    if (!names[dist->nparticipants] || !tiers[dist->nparticipants]) {
        free(names[dist->nparticipants]);
        free(tiers[dist->nparticipants]);
        return -1;
    }
    dist->nparticipants++;
    return 0;
}

int sc_list_2pc_create(sc_list_t *scl, int is_coordinator, const char *dist_txnid, const char *coordinator_dbname,
                       const char *coordinator_tier)
{
    sc_list_2pc_t *dist = scl->dist = calloc(1, sizeof(sc_list_2pc_t));
    if (!dist)
        return -1;
    scl->version = SESS_SC_LIST_2PC_VER;
    dist->is_coordinator = is_coordinator;
    dist->dist_txnid = strdup(dist_txnid);
    if (!is_coordinator) {
        dist->coordinator_dbname = coordinator_dbname ? strdup(coordinator_dbname) : NULL;
        dist->coordinator_tier = coordinator_tier ? strdup(coordinator_tier) : NULL;
        if (!dist->coordinator_dbname || !dist->coordinator_tier)
            return -1;
    }
    return dist->dist_txnid ? 0 : -1;
}

/* keep the lock in *lk for an early bdb_put_kept_tablename_lock; free(*lk) if tran ends first */

static int sc_is_2pc_participant(struct ireq *iq)
{
    return iq && iq->sorese && iq->sorese->dist_txnid && iq->sorese->is_participant;
}

int sc_lock_comdb2_tables_finalize(struct ireq *iq, bdb_state_type *handle, tran_type *tran)
{
    if (!sc_is_2pc_participant(iq))
        return bdb_lock_tablename_write(handle, "comdb2_tables", tran);
    /* held by tran already */
    if (iq->disttxn_systable_lock)
        return 0;
    return bdb_lock_tablename_write_keep(handle, "comdb2_tables", tran, &iq->disttxn_systable_lock);
}

void sc_comdb2_tables_release_prepared(struct ireq *iq)
{
    bdb_put_kept_tablename_lock(thedb->bdb_env, iq->disttxn_systable_lock);
    iq->disttxn_systable_lock = NULL;
}

tran_type *sc_comdb2_tables_lock_tran(struct ireq *iq, tran_type *tran)
{
    /* a coordinator's backout too runs after its finalize txn released comdb2_tables */
    if (!iq || !iq->sorese || !iq->sorese->dist_txnid)
        return tran;
    if (!iq->disttxn_systable_tran) {
        tran_type *systran = NULL;
        if (trans_start(iq, NULL, &systran) != 0)
            return NULL;
        iq->disttxn_systable_tran = systran;
    }
    return iq->disttxn_systable_tran;
}

void sc_comdb2_tables_unlock(struct ireq *iq)
{
    /* the finalize transaction holding it ended, or ends without it */
    free(iq->disttxn_systable_lock);
    iq->disttxn_systable_lock = NULL;
    if (iq->disttxn_systable_tran) {
        trans_abort(iq, iq->disttxn_systable_tran);
        iq->disttxn_systable_tran = NULL;
    }
}

void sc_list_free(sc_list_t *scl)
{
    free(scl->offsets);
    scl->offsets = NULL;
    free(scl->ser_scs);
    scl->ser_scs = NULL;
    sc_list_2pc_free(scl->dist);
    scl->dist = NULL;
}

/* all scs part of the same txn -> in a sc_list object;
 * pointer fields are malloced
 */
int sc_list_create(sc_list_t *scl, void *vscs, uuid_t uuid)
{
    LISTC_T(struct schema_change_type) *scs = vscs;

    scl->version = SESS_SC_LIST_VER;
    comdb2uuidcpy(scl->uuid, uuid);
    scl->count = scs->count;

    size_t sizes[scl->count];
    void *packed_scs[scl->count];
    struct schema_change_type *sc;
    int i = 0;

    LISTC_FOR_EACH(scs, sc, scs_lnk) {
        int rc = pack_schema_change_protobuf(sc, &packed_scs[i], &sizes[i]);
        if (rc) {
            return -1;
        }
        scl->ser_scs_len += sizes[i];
        i++;
    }

    scl->offsets = calloc(scl->count, sizeof(int));
    if (!scl->offsets) {
        return -1;
    }
    scl->ser_scs = malloc(scl->ser_scs_len);
    if (!scl->ser_scs) {
        return -1;
    }

    /* offset first schema is past <version, count, scs total len, count X offsets> */
    int offset = sizeof(int) + sizeof(int) + sizeof(int) + scl->count * sizeof(int);
    uint8_t *p_buf = (uint8_t*)scl->ser_scs;
    uint8_t *p_buf_end = p_buf + sizes[0];
    i = 0;
    LISTC_FOR_EACH(scs, sc, scs_lnk) {
        /* save offset */
        scl->offsets[i] = offset;
        /* save schema change */
        p_buf = buf_no_net_put(packed_scs[i], sizes[i], p_buf, p_buf_end);
        free(packed_scs[i]);
        if (!p_buf) {
            return -1;
        }
        offset += sizes[i];
        i++;
        p_buf_end = p_buf + sizes[i]; /* after increment */
    }

    return 0;
}
