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
#include <crc32c.h>
#include <memory_sync.h>
#include "schemachange.h"
#include "sc_alter_table.h"
#include "logmsg.h"
#include "sc_global.h"
#include "sc_schema.h"
#include "sc_struct.h"
#include "sc_csc2.h"
#include "sc_util.h"
#include "sc_logic.h"
#include "sc_records.h"
#include "analyze.h"
#include "comdb2_atomic.h"
#include "views.h"
#include "macc_glue.h"

static int prepare_sc_plan(struct schema_change_type *s, int old_changed,
                           struct dbtable *db, struct dbtable *newdb,
                           struct scplan *theplan)
{
    int changed = old_changed;
    /* don't create schema change plan if we're not going to use it */
    if (s->force_rebuild) {
        s->use_plan = gbl_use_plan = 0;
    } else {
        int rc = create_schema_change_plan(s, db, newdb, theplan);
        if (rc != 0) {
            sc_printf(s, "not using plan.  error in plan module.\n");
            changed = SC_TAG_CHANGE;
        } else if (!s->use_plan || s->force_rebuild || s->use_old_blobs_on_rebuild) {
            sc_printf(s, "not using plan.  full rebuild\n");
            s->use_plan = gbl_use_plan = 0;
            changed = SC_TAG_CHANGE;
        } else {
            sc_printf(s, "Using plan.\n");
            newdb->plan = theplan;
            if (newdb->plan->dta_plan) changed = SC_TAG_CHANGE;
        }
        s->retry_bad_genids = 0;
    }

    return changed;
}

static int prepare_changes(struct schema_change_type *s, struct dbtable *db,
                           struct dbtable *newdb, struct scplan *theplan,
                           struct scinfo *scinfo)
{
    int changed = ondisk_schema_changed(s->tablename, newdb, stderr, s);

    if (DBPAD_OR_DBSTORE_ERR(changed)) {
        /* we want to capture cases when "alter" is used
           to add a field to a table that has no dbstore or
           isnull specified,
           or change the size of a byte array with no dbpad specified
           It is still possible to do so by using "fastinit"
           with the new schema instead of "alter"
         */
        if (IS_FASTINIT(s)) {
            changed = SC_TAG_CHANGE;
        }
    }
    if (changed < 0) {
        /* some errors during constraint verifications */
        backout_schemas(newdb->tablename);
        resume_threads(thedb); /* can now restart stopped threads */

        /* these checks should be present in dryrun_int as well */
        if (changed == SC_BAD_NEW_FIELD) {
            sc_client_error(s, "cannot add new field without dbstore or null");
        } else if (changed == SC_BAD_INDEX_CHANGE) {
            sc_client_error(s, "cannot change index referenced by other tables");
        } else if (changed == SC_BAD_DBPAD) {
            sc_client_error(s, "cannot change size of byte array without dbpad");
        } else if (changed == SC_BAD_DBSTORE_FUNC_NOT_NULL) {
            sc_client_error(s, "column must be nullable to use a function as its default value");
        } else if (changed == SC_BAD_DECIMAL_LEN) {
            sc_client_error(s, "cannot change size of decimal field");
        }
        sc_errf(s, "Failed to process schema!\n");
        return -1;
    }

    /* force change if we need to add/remove headers (or anything else which
     * rebuilds) */
    if (db->odh != s->headers) {
        changed = SC_TAG_CHANGE;
    }

    /* bump the version for inplace-updates. */
    if (!scinfo->olddb_inplace_updates && s->ip_updates) {
        changed = SC_TAG_CHANGE;
    }

    if (s->compress != scinfo->olddb_compress) {
        s->force_dta_rebuild = 1;
    }
    if (s->compress_blobs != scinfo->olddb_compress_blobs) {
        s->force_blob_rebuild = 1;
    }

    /* force a change if instant schema-change is being enabled.  reset version
     * to 0. */
    if (!scinfo->olddb_instant_sc && s->instant_sc) {
        changed = SC_TAG_CHANGE;
    }

    /* force a change if requested.  reset version to 0. */
    if (s->force_rebuild) {
        changed = SC_TAG_CHANGE;
    }

    /* rebuild if ran out of version numbers */
    if (newdb->schema_version >= MAXVER && newdb->instant_schema_change) {
        sc_printf(s, "exhausted versions. forcing rebuild at %d\n",
                  newdb->schema_version);
        if (s->dryrun)
            cdb2buf_printf(s->sb, ">table version: %d. will have to rebuild.\n",
                        newdb->schema_version);
        s->force_rebuild = 1;
        changed = SC_TAG_CHANGE;
    }
    return changed;
}

static void adjust_version(int changed, struct scinfo *scinfo,
                           struct schema_change_type *s, struct dbtable *db,
                           struct dbtable *newdb)
{
    /* if we don't want to merely bump the version, reset it to 0. */
    if (changed == SC_TAG_CHANGE && newdb->instant_schema_change) {
        newdb->schema_version = 0;
    }
    /* if we're disabling instant sc, reset the version to 0. */
    else if (db->instant_schema_change && !newdb->instant_schema_change) {
        /* instant schema change is being removed */
        newdb->schema_version = 0;
    }
    /* if we are enabling instant sc, set the version to 1. */
    else if (db->odh && !db->instant_schema_change &&
             newdb->instant_schema_change && !IS_FASTINIT(s)) {
        /* old db had odh but not instant schema change.
         * the physical records will have version 0 &
         * will correspond to the latest csc2 version. start
         * instant version at 2 and treat physical version 0
         * as version 1 */
        newdb->schema_version = 1;
    }

    /* if only index or constraints have changed don't bump version */
    int ondisk_changed = compare_tag(s->tablename, ".ondisk", NULL);
    if (ondisk_changed != SC_NO_CHANGE /* something changed in .ondisk */
        || IS_FASTINIT(s)              /* fastinit */
        || !s->use_plan                /* full rebuild due to some prob */
        || s->force_rebuild            /* full rebuild requested */
        || (!scinfo->olddb_instant_sc &&
            s->instant_sc) /* bump version if enabled instant sc */
    ) {
        ++newdb->schema_version;
    } else if (ondisk_changed == SC_NO_CHANGE /* nothing changed ondisk */
               && changed == SC_TAG_CHANGE    /* plan says it did change */
               && newdb->schema_version == 0 && newdb->plan &&
               newdb->plan->dta_plan == -1 && newdb->plan->plan_convert == 1) {
        ++newdb->schema_version;
    }
}

static int prepare_version_for_dbs_without_instant_sc(tran_type *tran,
                                                      struct dbtable *db,
                                                      struct dbtable *newdb)
{
    int rc;

    if (db->odh && !db->instant_schema_change && newdb->instant_schema_change &&
        newdb->schema_version == 2) {
        /* Old db had ODH but not instant schema change.
         * The physical records will have version 0 &
         * will correspond to the latest csc2 version. Start
         * instant version at 2 and treat physical version 0
         * as version 1 */

        struct schema *ver_one;
        if ((rc = prepare_table_version_one(tran, db, &ver_one))) return rc;
        replace_tag_schema(newdb, ver_one);
    }

    return SC_OK;
}

static int switch_versions_with_plan(void *tran, struct dbtable *db,
                                     struct dbtable *newdb)
{
    int rc, bdberr;
    int blobno, ixnum;
    unsigned long long file_versions[MAXINDEX];

    if (newdb->plan->dta_plan == -1) {
        /*set main data metapointer to new data file*/
        rc = bdb_commit_temp_file_version_data(newdb->handle, tran,
                                               0 /*dtanum*/, &bdberr);
        if (rc) return SC_BDB_ERROR;
    } else {
        /* no changes to dta. stick with the old data version */
        bdb_replace_cached_data_version(newdb->handle, db->handle);
    }

    /* get all out old file versions */
    bzero(file_versions, sizeof(file_versions));
    for (blobno = 0; blobno < MAXBLOBS + 1; blobno++) {
        bdb_get_file_version_data(db->handle, tran, blobno,
                                  file_versions + blobno, &bdberr);
    }

    for (blobno = 0; blobno < newdb->numblobs; blobno++) {
        if (newdb->plan->blob_plan[blobno] == blobno) {
            /* no changes to this blob. stick with the old blob version */
            bdb_replace_cached_blob_version(newdb->handle, blobno, db->handle, blobno);
        } else if (newdb->plan->blob_plan[blobno] >= 0) {
            logmsg(LOGMSG_INFO, "bdb_file_version_change_dtanum:"
                                " %d -> %d : data %d now points to %016llx\n",
                   newdb->plan->blob_plan[blobno] + 1, blobno + 1, blobno + 1,
                   file_versions[newdb->plan->blob_plan[blobno] + 1]);

            rc = bdb_new_file_version_data(
                db->handle, tran, blobno + 1,
                file_versions[newdb->plan->blob_plan[blobno] + 1], &bdberr);

            /* we're reusing the old blob */
            if (rc) return SC_BDB_ERROR;
            bdb_replace_cached_blob_version(newdb->handle, blobno, db->handle, newdb->plan->blob_plan[blobno]);
        } else if (newdb->plan->blob_plan[blobno] == -1) {
            /* we made a new blob */
            rc = bdb_commit_temp_file_version_data(newdb->handle, tran,
                                                   blobno + 1, &bdberr);
            if (rc) return SC_BDB_ERROR;
        }
    }

    /* get all out old file versions */
    bzero(file_versions, sizeof(file_versions));
    for (ixnum = 0; ixnum < MAXINDEX; ixnum++) {
        rc = bdb_get_file_version_index(db->handle, tran, ixnum,
                                        file_versions + ixnum, &bdberr);
    }

    for (ixnum = 0; ixnum < newdb->nix; ixnum++) {
        if (newdb->plan->ix_plan[ixnum] == ixnum) {
            logmsg(LOGMSG_INFO, "ix %d being left alone\n", ixnum);

            /* no changes to this index. stick with the old index version */
            bdb_replace_cached_index_version(newdb->handle, ixnum, db->handle, ixnum);
        } else if (newdb->plan->ix_plan[ixnum] >= 0) {
            logmsg(LOGMSG_INFO, "bdb_file_version_change_ixnum:"
                                " %d -> %d : ix %d now points to %016llx\n",
                   newdb->plan->ix_plan[ixnum], ixnum, ixnum,
                   file_versions[newdb->plan->ix_plan[ixnum]]);

            rc = bdb_new_file_version_index(
                db->handle, tran, ixnum,
                file_versions[newdb->plan->ix_plan[ixnum]], &bdberr);

            /* we're re-using the old index */
            if (rc) return SC_BDB_ERROR;
            bdb_replace_cached_index_version(newdb->handle, ixnum, db->handle, newdb->plan->ix_plan[ixnum]);
        } else if (newdb->plan->ix_plan[ixnum] == -1) {
            /* we rebuilt this index */
            rc = bdb_commit_temp_file_version_index(newdb->handle, tran, ixnum,
                                                    &bdberr);
            if (rc) return SC_BDB_ERROR;
        }
    }

    return SC_OK;
}

static void backout(struct dbtable *db)
{
    backout_schemas(db->tablename);
    live_sc_off(db);
}

extern int gbl_sc_commit_map_skip;
extern int gbl_disable_ckp;

/* fastinit and a plan that rebuilds nothing do not run convert_all_records */
static int sc_converts_records(struct dbtable *newdb, int changed)
{
    return !newdb->plan || newdb->plan->plan_convert || changed == SC_CONSTRAINT_CHANGE;
}

/* Converter commits can stay out of the commit LSN map only while they write
 * this schema change's own replacement, which no reader can see before it is
 * published, and only if there is a map and a converter at all.  A table
 * merged into it (the other shards of a partition collapse, the table of an
 * "alter ... merge") takes this decision, see
 * start_schema_change_tran_wrapper_merge().  Retroactive partitioning routes
 * rows into future shards, new tables added by the same transaction and marked
 * the same way until published (do_add_table()).
 * A resumed conversion may follow converter commits that an earlier master left
 * out (and flagged for replicants), so it skips, and checkpoints before
 * publishing, whatever this node's sc_commit_map_skip (and fails there if
 * checkpoints are disabled; a new one does not skip then).  Decided, and the
 * replacement marked, under the schema lock that opened it: a snapshot that
 * caches the replacement's version afterwards finds the mark. */
static void set_sc_commit_map_skip(struct schema_change_type *s, struct dbtable *newdb, int changed)
{
    s->sc_skip_commit_map = ((gbl_sc_commit_map_skip && !gbl_disable_ckp) || s->resume) && bdb_commit_map_enabled() &&
                            sc_converts_records(newdb, changed) && get_dbtable_by_name(newdb->tablename) != newdb;
    if (s->sc_skip_commit_map)
        bdb_set_sc_commit_map_skip(newdb->handle, 1);
}

static inline int wait_to_resume(struct schema_change_type *s)
{
    if (s->resume) {
        int stm = BDB_ATTR_GET(thedb->bdb_attr, SC_RESTART_SEC);
        if (stm <= 0)
            return 0;

        logmsg(LOGMSG_WARN, "%s: Schema change will resume in %d seconds\n",
               __func__, stm);
        while (stm) {
            sleep(1);
            stm--;
            /* give a chance for sc to stop */
            if (get_stopsc(__func__, __LINE__)) {
                sc_errf(s, "master downgrading\n");
                return SC_MASTER_DOWNGRADE;
            }
        }
        logmsg(LOGMSG_WARN, "%s: Schema change resuming.\n", __func__);
    }
    return 0;
}

int gbl_test_scindex_deadlock = 0;
int gbl_test_sc_resume_race = 0;
int gbl_test_sc_delay_after_unset_running = 0;
int gbl_readonly_sc = 0;

/*********** Outer Business logic for schemachanges ************************/

static void check_for_idx_rename(struct dbtable *newdb, struct dbtable *olddb)
{
    if (!newdb || !newdb->plan)
        return;

    for (int ixnum = 0; ixnum < newdb->nix; ixnum++) {
        struct schema *newixs = newdb->ixschema[ixnum];

        int oldixnum = newdb->plan->ix_plan[ixnum];
        if (oldixnum < 0 || oldixnum >= olddb->nix)
            continue;

        struct schema *oldixs = olddb->ixschema[oldixnum];
        if (!oldixs)
            continue;

        int offset = get_offset_of_keyname(newixs->csctag);
        if (get_offset_of_keyname(oldixs->csctag) > 0) {
            logmsg(LOGMSG_USER, "WARN: Oldix has .NEW. in idx name: %s\n",
                   oldixs->csctag);
            return;
        }
        if (newdb->plan->ix_plan[ixnum] >= 0 &&
            strcmp(newixs->csctag + offset, oldixs->csctag) != 0) {
            char namebuf1[128];
            char namebuf2[128];
            form_new_style_name(namebuf1, sizeof(namebuf1), newixs,
                                newixs->csctag + offset, newdb->tablename);
            form_new_style_name(namebuf2, sizeof(namebuf2), oldixs,
                                oldixs->csctag, olddb->tablename);
            logmsg(LOGMSG_INFO,
                   "ix %d changing name so INSERTING into sqlite_stat* "
                   "idx='%s' where tbl='%s' and idx='%s' \n",
                   ixnum, newixs->csctag + offset, newdb->tablename,
                   oldixs->csctag);
            add_idx_stats(newdb->tablename, namebuf2, namebuf1);
        }
    }
}

static int do_merge_table(struct ireq *iq, struct schema_change_type *s,
                          tran_type *tran);
static int optionsChanged(struct schema_change_type *sc, struct scinfo *scinfo){
    if(sc->headers != scinfo->olddb_odh || 
        sc->ip_updates != scinfo->olddb_inplace_updates ||
        sc->instant_sc != scinfo->olddb_instant_sc ||
        sc->compress_blobs != scinfo->olddb_compress_blobs ||
        sc->compress != scinfo->olddb_compress) {
            return 1;
    }
    return 0;
}

static void decrement_sc_yet_to_resume_counter()
{
    uint32_t oldval, newval = 0, swapped;
    oldval = ATOMIC_LOAD32(gbl_sc_resume_start);

    /* keep performing compare-and-swap until it succeeds. also ensure that we do not go negative */
    for (swapped = 0; oldval > 0 && !swapped; oldval = ATOMIC_LOAD32(gbl_sc_resume_start)) {
        newval = oldval - 1;
        swapped = CAS32(gbl_sc_resume_start, oldval, newval);
    }
}

void dbtable_set_alter_fields(struct dbtable *db, struct dbtable *newdb)
{
    Pthread_rwlock_wrlock(db->sc_live_lk);
    db->sc_to = newdb;
    db->sc_from = db;
    db->sc_abort = 0;
    db->sc_downgrading = 0;
    db->doing_conversion = 1; /* live_sc_off will unset it */
    Pthread_rwlock_unlock(db->sc_live_lk);
}
struct dbtable *do_alter_table_newdb(const char *tablename, const char *csc2, int dbnum, struct schema_change_type *s,
                                     struct ireq *iq)
{
    struct dbtable *newdb;
    int rc;

    struct errstat err = {0};
    newdb = create_new_dbtable(thedb, tablename, (char *)csc2, dbnum, 1 /* sc_alt_name */, (s->same_schema) ? 1 : 0, 0,
                               &err);
    if (!newdb) {
        sc_client_error(s, "%s", err.errstr);
        return NULL;
    }

    if (sc_check_index_sizes(s, newdb)) {
        backout(newdb);
        cleanup_newdb(newdb);
        return NULL;
    }

    newdb->odh = s->headers;
    /* don't lose precious flags like this */
    newdb->instant_schema_change = s->headers && s->instant_sc;
    newdb->inplace_updates = s->headers && s->ip_updates;
    newdb->iq = iq;

    newdb->schema_version = get_csc2_version(newdb->tablename);

    if ((rc = sql_syntax_check(iq, newdb))) {
        sc_errf(s, "Sqlite syntax check failed\n");
        backout(newdb);
        cleanup_newdb(newdb);
        return NULL;
    } else {
        sc_printf(s, "Sqlite syntax check succeeded\n");
    }
    newdb->ix_blob = newdb->schema->ix_blob;
    return newdb;
}

/* Use newdb->plan (not db->plan) to match the same plan used by usellmeta in
 * convert_record(). After a prior ALTER TABLE completes, db->plan is set to
 * NULL (sc_alter_table.c:1116), so using db->plan here would always give
 * false, forcing bdb_get_high_genid() on resume even when the SC is actually
 * rebuilding the data files and storing genids in the new btree. */
#define USE_NEWDB_FOR_SC_GENIDS (is_dta_being_rebuilt(newdb->plan) && s->partition.type != PARTITION_MERGE)

int do_alter_table(struct ireq *iq, struct schema_change_type *s,
                   tran_type *tran)
{
    struct dbtable *db;
    int rc;
    int bdberr = 0;
    struct dbtable *newdb = NULL;
    int datacopy_odh = 0;
    int changed;
    int i;
    struct scinfo scinfo;
    /* Set below only on the non-SC_PREEMPT_RESUME path; initialized here so it
     * is well-defined on the "goto convert_records" path too, which skips that
     * assignment entirely. */
    int newdb_borrowed_from_partition = 0;

    db = get_dbtable_by_name(s->tablename);
    if (db == NULL) {
        sc_errf(s, "Table not found:%s\n", s->tablename);
        rc = SC_TABLE_DOESNOT_EXIST;
        goto earlyfail;
    }


    /* note for a partition merge, if we reuse the first shard (i.e. it is aliased),
     * we need to alter it here instead of running do_merge_table
     */
    if (s->partition.type == PARTITION_MERGE && !db->sqlaliasname)
        return do_merge_table(iq, s, tran);

#ifdef DEBUG_SC
    logmsg(LOGMSG_INFO, "do_alter_table() %s\n", s->resume ? "resuming" : "");
#endif

    gbl_use_plan = 1;
    gbl_sc_last_writer_time = 0;

    if (s->resume == SC_PREEMPT_RESUME) {
        /* the same schema change: its commit LSN map decision stands */
        newdb = db->sc_to;
        changed = s->schema_change;
        goto convert_records;
    }

    set_schemachange_options_tran(s, db, &scinfo, tran);
    if (optionsChanged(s,&scinfo)) {
        sc_printf(s, "table option(s) have changed. Forcing a rebuild\n");
        sc_printf(s," new options -> \n");
        sc_printf(s," headers: %d\n", s->headers);
        sc_printf(s," ip_updates: %d\n", s->ip_updates);
        sc_printf(s," instant_sc: %d\n", s->instant_sc);
        sc_printf(s," compress: %d\n", s->compress);
        sc_printf(s," compress_blobs: %d\n", s->compress_blobs);
        sc_printf(s," --------------------------------------------------\n"); 
        sc_printf(s," old options -> \n");
        sc_printf(s," headers: %d\n", scinfo.olddb_odh);
        sc_printf(s," ip_updates: %d\n", scinfo.olddb_inplace_updates);
        sc_printf(s," instant_sc: %d\n", scinfo.olddb_instant_sc);
        sc_printf(s," compress: %d\n", scinfo.olddb_compress);
        sc_printf(s," compress_blobs: %d\n", scinfo.olddb_compress_blobs);
        s->force_rebuild = 1;
    }

    if ((rc = check_option_coherency(s, db, &scinfo))) {
        goto earlyfail;
    }

    sc_printf(s, "starting schema update with seed %0#16llx\n",
              flibc_ntohll(iq->sc_seed));

    int local_lock = 0;
    if (!iq->sc_locked) {
        wrlock_schema_lk();
        local_lock = 1;
    }

    /* A merge resume hands us a target it already built and pointed every shard
     * at.  We only borrow it: tearing it down here would leave those shards'
     * sc_to dangling, so every failure path below leaves it alone and
     * cleanup_merge_resume_newdb() disposes of it once, in the caller. */
    if (s->resume && s->partition.type == PARTITION_MERGE) {
        newdb = s->partition.newdb;
        newdb_borrowed_from_partition = (newdb != NULL);
    }
    if (!newdb) {
        Pthread_mutex_lock(&csc2_subsystem_mtx);
        newdb = do_alter_table_newdb(s->tablename, s->newcsc2, db->dbnum, s, iq);
        Pthread_mutex_unlock(&csc2_subsystem_mtx);

        if (!newdb) {
            if (local_lock)
                unlock_schema_lk();
            rc = SC_CSC2_ERROR;
            goto earlyfail;
        }
    }

    if ((iq == NULL || iq->tranddl <= 1) &&
        verify_constraints_exist(NULL, newdb, newdb, s) != 0) {
        if (local_lock)
            unlock_schema_lk();
        backout(newdb);
        if (!newdb_borrowed_from_partition)
            cleanup_newdb(newdb);
        sc_errf(s, "Failed to process schema!\n");
        rc = ERR_SC;
        goto earlyfail;
    }

    s->schema_change = changed =
        prepare_changes(s, db, newdb, &s->plan, &scinfo);
    if (changed == SC_UNKNOWN_ERROR) {
        backout(newdb);
        if (local_lock)
            unlock_schema_lk();
        if (!newdb_borrowed_from_partition)
            cleanup_newdb(newdb);
        sc_errf(s, "Internal error");
        rc = SC_INTERNAL_ERROR;
        goto earlyfail;
    }

    adjust_version(changed, &scinfo, s, db, newdb);
    s->schema_change = changed =
        prepare_sc_plan(s, changed, db, newdb, &s->plan);
    print_schemachange_info(s, db, newdb);

    /*************** open  tables ********************************************/
    int newdb_created_fresh = 0;
    if (!newdb->handle) {
        rc = open_temp_newdb_resume(newdb, s->resume, &newdb_created_fresh);
    } else
        rc = 0;
    if (rc) {
        if (rc == BDBERR_EXCEEDED_BLOBS) {
            sc_errf(s, "Maximum number of vutf8/blob fields exceeded\n");
            reqerrstr(iq, ERR_SC, "Maximum number of vutf8/blob fields exceeded\n");
            rc = SC_BDB_ERROR;
        } else if (rc == BDBERR_EXCEEDED_INDEXES) {
            sc_errf(s, "Maximum number of indexes exceeded\n");
            reqerrstr(iq, ERR_SC, "Maximum number of indexes exceeded\n");
            rc = SC_BDB_ERROR;
        } else {
            sc_errf(s, "failed opening new db\n");
            reqerrstr(iq, ERR_SC, "failed opening new db\n");
            rc = -1;
        }
        /* todo: clean up db */
        change_schemas_recover(s->tablename);
        if (local_lock)
            unlock_schema_lk();
        goto earlyfail;
    }

    if (verify_new_temp_sc_db(db, newdb, tran)) {
        sc_errf(s, "some of the newdb's file versions are the same or less "
                   "than some of db's.\n"
                   "we will delete the newdb's file version entries from "
                   "llmeta and quit.\n"
                   "the new master should be able to resume this sc starting "
                   "over with a fresh newdb\n");

        if ((rc = bdb_del_file_versions(newdb->handle, tran, &bdberr)) ||
            bdberr != BDBERR_NOERROR) {
            sc_errf(s, "failed to clear newdb's file versions, hopefully "
                       "the new master can sort it out\n");
        }

        if (local_lock)
            unlock_schema_lk();
        clean_exit();
    }

    set_sc_commit_map_skip(s, newdb, changed);

    if (local_lock)
        unlock_schema_lk();

    /* we can resume sql threads at this point */

    /* must do this before rebuilding, otherwise we'll have the wrong
     * blobstripe_genid. */
    transfer_db_settings(db, newdb);

    get_db_datacopy_odh_tran(db, &datacopy_odh, tran);
    if (s->force_rebuild ||           /* we're first to set */
        newdb->instant_schema_change) /* we're doing instant sc*/
    {
        datacopy_odh = 1;
    }

    /* Rewriting the data follows init_with_odh2 (upgrade/downgrade); a plan keeping it keeps its format */
    newdb->odh2 = (!newdb->plan || newdb->plan->dta_plan == -1) ? gbl_init_with_odh2 : db->odh2;
    if (!s->headers)
        newdb->odh2 = 0;

    /* we set compression /odh options in bdb only here.
       for full operation they also need to be set in the meta tables.
       however the new db gets its meta table assigned further down,
       so we can't set meta options until we're there. */
    set_bdb_option_flags(newdb, s->headers, s->ip_updates, newdb->instant_schema_change, newdb->schema_version,
                         s->compress, s->compress_blobs, datacopy_odh, newdb->odh2);

    /* We are resuming, but there was no temp btree to reopen and we created a
     * fresh one.  Nothing was ever converted into it, so any sc_genids still
     * recorded for this table are stale: resuming from them would skip every
     * row at or below the mark.  Reset them and start from the beginning. */
    if (s->resume && newdb_created_fresh && reset_stale_sc_genids(s, db->tablename, db->dtastripe)) {
        sc_errf(s, "failed resetting stale sc_genids\n");
        delete_temp_table(iq, newdb);
        change_schemas_recover(s->tablename);
        rc = SC_INTERNAL_ERROR;
        goto earlyfail;
    }

    /* set sc_genids, 0 them if we are starting a new schema change, or
     * restore them to their previous values if we are resuming */
    if (init_sc_genids(s, db->tablename, db->dtastripe, USE_NEWDB_FOR_SC_GENIDS ? newdb->handle : NULL,
                       &db->sc_genids)) {
        sc_errf(s, "failed initilizing sc_genids\n");
        if (!newdb_borrowed_from_partition)
            delete_temp_table(iq, newdb);
        change_schemas_recover(s->tablename);
        rc = SC_INTERNAL_ERROR;
        goto earlyfail;
    }

    if (s->resume && s->partition.type == PARTITION_ADD_TIMED_RETRO) {
        /* we have more shards here where we put data,
         * update db->sc_genids with the max of all shard stripes
         */
        if (!db->sharding_arg || !db->sharding_func) {
            /* the shard routing is built by _process_partitioning_retro(),
             * which only runs on the multiddl resume path; without it we
             * would rebuild the table instead of partitioning it
             */
            sc_errf(s,
                    "Cannot resume retroactive partitioning of %s, shard "
                    "routing is missing (multitable_ddl not set?)\n",
                    s->tablename);
            logmsg(LOGMSG_ERROR,
                   "%s: no shard routing to resume retroactive partitioning "
                   "of %s, multitable_ddl not set?\n",
                   __func__, s->tablename);
            delete_temp_table(iq, newdb);
            change_schemas_recover(s->tablename);
            decrement_sc_yet_to_resume_counter();
            return -1;
        }
        for (i = 0; i < newdb->dtastripe; i++) {
            for (int shard = 0; shard < db->sharding_arg->n - 1; shard++) {
                /* genid order, not integer order */
                if (bdb_cmp_genids(db->sc_genids[i], db->sharding_arg->cs[shard].resume_genids[i]) < 0) {
                    logmsg(LOGMSG_INFO, "%s updating %s stripe %d sc_genid from %llx (%lld) to %llx (%lld) using %s\n",
                           __func__, s->tablename, i, db->sc_genids[i], db->sc_genids[i],
                           db->sharding_arg->cs[shard].resume_genids[i], db->sharding_arg->cs[shard].resume_genids[i],
                           db->sharding_arg->ss[shard]->tablename);
                    db->sc_genids[i] = db->sharding_arg->cs[shard].resume_genids[i];
                }
            }
        }
    }
    for (i = 0; i < newdb->dtastripe; i++) {
        logmsg(LOGMSG_INFO, "%s: %s stripe %d result resume genid %llx (%lld)\n", __func__, s->tablename, i,
               db->sc_genids[i], db->sc_genids[i]);
    }

    /* The temp btree was created from scratch, so it holds no converted rows
     * and every stripe must start at 0.  This catches a non-zero mark from
     * either source - llmeta or the newdb handle - since a surviving mark would
     * make convert_all_records skip every row at or below it. */
    if (s->resume && newdb_created_fresh) {
        for (i = 0; i < db->dtastripe; i++) {
            if (db->sc_genids[i] != 0ULL) {
                logmsg(LOGMSG_ERROR, "%s: %s stripe %d resumed at 0x%016llx but its temp btree was just created\n",
                       __func__, db->tablename, i, db->sc_genids[i]);
                sc_errf(s, "stripe %2d resume genid 0x%016llx with a freshly created temp\n", i, db->sc_genids[i]);
                delete_temp_table(iq, newdb);
                change_schemas_recover(s->tablename);
                rc = SC_INTERNAL_ERROR;
                goto earlyfail;
            }
        }
        logmsg(LOGMSG_INFO, "%s: %s starting conversion from 0 on all %d stripes (temp created fresh)\n", __func__,
               db->tablename, db->dtastripe);
    }

    s->newdb = newdb;
    s->db = db;
    dbtable_set_alter_fields(s->db, s->newdb);

convert_records:
    assert(db->sc_from == db && s->db == db);
    assert(db->sc_to == newdb && s->newdb == newdb);
    assert(db->doing_conversion == 1);
    if (s->resume && IS_ALTERTABLE(s)) {
        if (gbl_test_sc_resume_race && !get_stopsc(__func__, __LINE__)) {
            logmsg(LOGMSG_INFO, "%s:%d sleeping 5s for sc_resume test\n",
                   __func__, __LINE__);
            sleep(5);
        }
        decrement_sc_yet_to_resume_counter();
    }
    MEMORY_SYNC;

    /* give a chance for sc to stop */
    if (get_stopsc(__func__, __LINE__)) {
        sc_errf(s, "master downgrading\n");
        change_schemas_recover(s->tablename);
        return SC_MASTER_DOWNGRADE;
    }
    reset_sc_stat();
    rc = wait_to_resume(s);
    if (rc || get_stopsc(__func__, __LINE__)) {
        sc_errf(s, "master downgrading\n");
        return SC_MASTER_DOWNGRADE;
    }

    int prev_preempted = s->preempted;

    if (s->preempted == SC_ACTION_PAUSE) {
        sc_client_error(s, "SCHEMACHANGE PAUSED");
        add_ongoing_alter(s);
        return SC_PAUSED;
    } else if (s->preempted == SC_ACTION_ABORT) {
        sc_client_error(s, "SCHEMACHANGE ABORTED");
        rc = SC_ABORTED;
        goto errout;
    }

    add_ongoing_alter(s);

    /* skip converting records for fastinit and planned schema change
     * that doesn't require rebuilding anything. */
    if (sc_converts_records(newdb, changed)) {
        if (!s->live)
            gbl_readonly_sc = 1;
        rc = convert_all_records(db, newdb, db->sc_genids, s);
        if (rc == 1) rc = 0;
    } else
        rc = 0;

    remove_ongoing_alter(s);

    if (s->preempted != prev_preempted || rc == SC_PREEMPTED) {
        sc_client_error(s, "SCHEMACHANGE PREEMPTED");
        return SC_PREEMPTED;
    } else if (get_stopsc(__func__, __LINE__) || rc == SC_MASTER_DOWNGRADE)
        rc = SC_MASTER_DOWNGRADE;
    else if (rc)
        rc = SC_CONVERSION_FAILED;

    if (gbl_test_scindex_deadlock) {
        logmsg(LOGMSG_INFO, "%s: sleeping for 30s\n", __func__);
        sleep(30);
        logmsg(LOGMSG_INFO, "%s: slept 30s\n", __func__);
    }

    if (s->convert_sleep > 0) {
        sc_printf(s, "[%s] Sleeping after conversion for %d...\n",
                  db->tablename, s->convert_sleep);
        logmsg(LOGMSG_INFO, "Sleeping after conversion for %d...\n",
               s->convert_sleep);
        sleep(s->convert_sleep);
        sc_printf(s, "[%s] ...slept for %d\n", db->tablename, s->convert_sleep);
    }

    /* finalized on its own: checkpoint past the converter commits before
     * publishing (schema changes finalized together do it in one go, see
     * sc_commit_map_barrier()).  A failure backs out as below. */
    if (rc == 0 && s->finalize && s->preempted != SC_ACTION_RESUME && s->kind != SC_ALTERTABLE_PENDING) {
        rc = sc_commit_map_barrier(iq, s);
        if (rc == SC_TRANSFER_MASTER) {
            rc = sc_transfer_master_rc(s);
            if (rc == SC_MASTER_DOWNGRADE) {
                /* no stopsc tells do_ddl() not to finalize: release it as for
                 * a downgrade, and the thread transfers once it is released */
                s->sc_transfer_master = 1;
                return rc;
            }
        }
    }

errout:
    if (rc && rc != SC_MASTER_DOWNGRADE) {
        /* For live schema change, MUST do this before trying to remove
         * the .new tables or you get crashes */
        if (gbl_sc_abort || db->sc_abort || iq->sc_should_abort || sc_is_aborting(s) || rc == SC_ABORTED) {
            sc_errf(s, "convert_all_records aborted\n");
        } else {
            sc_errf(s, "convert_all_records failed\n");
        }

        live_sc_off(db);

        for (i = 0; i < gbl_dtastripe; i++) {
            sc_errf(s, "  > [%s] stripe %2d was at 0x%016llx\n", s->tablename, i, db->sc_genids[i]);
        }

        while (s->logical_livesc) {
            usleep(200);
        }

        if (db->sc_live_logical) {
            bdb_clear_logical_live_sc(db->handle, 1 /* lock table */);
            db->sc_live_logical = 0;
        }

        backout_constraint_pointers(newdb, db);
        if (!newdb_borrowed_from_partition)
            delete_temp_table(iq, newdb);
        change_schemas_recover(s->tablename);
        return rc;
    }
    newdb->iq = NULL;

    /* check for rename outside of taking schema lock */
    /* handle renaming sqlite_stat1 entries for idx */
    check_for_idx_rename(s->newdb, s->db);

    return SC_OK;

earlyfail:
    if (s->resume && IS_ALTERTABLE(s)) {
        decrement_sc_yet_to_resume_counter();
    }
    return rc;
}

static int do_merge_table(struct ireq *iq, struct schema_change_type *s,
                          tran_type *tran)
{
    struct dbtable *db;
    struct dbtable *newdb;
    int i;
    int rc;
    struct scinfo scinfo;

#ifdef DEBUG_SC
    logmsg(LOGMSG_INFO, "do_alter_table() %s\n", s->resume ? "resuming" : "");
#endif

    gbl_sc_last_writer_time = 0;

    db = get_dbtable_by_name(s->tablename);
    if (db == NULL) {
        sc_errf(s, "Table not found:%s\n", s->tablename);
        rc = SC_TABLE_DOESNOT_EXIST;
        goto earlyfail;
    }


    if (s->resume == SC_PREEMPT_RESUME) {
        newdb = db->sc_to;
        goto convert_records;
    }

    newdb = s->newdb;

    set_schemachange_options_tran(s, db, &scinfo, tran);

    if ((rc = check_option_coherency(s, db, &scinfo))) return rc;

    sc_printf(s, "starting table merge with seed %0#16llx\n",
              flibc_ntohll(iq->sc_seed));

    if ((iq == NULL || iq->tranddl <= 1) && db->n_rev_constraints > 0 &&
        !self_referenced_only(db)) {
        sc_client_error(s, "Cannot drop a table referenced by a foreign key");
        rc = ERR_SC;
        goto earlyfail;
    }

    print_schemachange_info(s, db, newdb);

    /* ban old settings */
    if (db->dbnum) {
        sc_client_error(s, "Cannot comdbg tables");
        rc = ERR_SC;
        goto earlyfail;
    }

    /* set sc_genids, 0 them if we are starting a new schema change, or
     * restore them to their previous values if we are resuming */
    if (init_sc_genids(s, db->tablename, db->dtastripe, USE_NEWDB_FOR_SC_GENIDS ? newdb->handle : NULL,
                       &db->sc_genids)) {
        sc_client_error(s, "Failed to initialize sc_genids");
        rc = SC_INTERNAL_ERROR;
        goto earlyfail;
    }

    Pthread_rwlock_wrlock(db->sc_live_lk);
    db->sc_from = s->db = db;
    db->sc_to = s->newdb = newdb;
    db->sc_abort = 0;
    db->sc_downgrading = 0;
    db->doing_conversion = 1; /* live_sc_off will unset it */
    Pthread_rwlock_unlock(db->sc_live_lk);

convert_records:
    assert(db->sc_from == db && s->db == db);
    assert(db->sc_to == newdb && s->newdb == newdb);
    assert(db->doing_conversion == 1);
    if (s->resume && IS_ALTERTABLE(s)) {
        decrement_sc_yet_to_resume_counter();
    }
    MEMORY_SYNC;

    if (get_stopsc(__func__, __LINE__)) {
        sc_errf(s, "master downgrading\n");
        return SC_MASTER_DOWNGRADE;
    }
    rc = wait_to_resume(s);
    if (rc || get_stopsc(__func__, __LINE__)) {
        sc_errf(s, "master downgrading\n");
        return SC_MASTER_DOWNGRADE;
    }

    /* Merging two scenarios:
     *- alter merge: in this case the schema is already populated with NEW tags
     *- create merge: we need to populate schema with NEW tags
     */
    struct schema *tag = find_tag_schema(newdb, ".NEW..ONDISK");
    if (!tag) {
        struct errstat err = {0};
        rc =
            populate_db_with_alt_schema(thedb, newdb, newdb->csc2_schema, &err);
        if (rc) {
            logmsg(LOGMSG_ERROR, "%s\ncsc2: \"%s\"\n", err.errstr,
                   newdb->csc2_schema);
            sc_client_error(s, "%s", err.errstr);
            return -1;
        }
    }

    add_ongoing_alter(s);

    /* skip converting records for fastinit and planned schema change
     * that doesn't require rebuilding anything. */
    rc = convert_all_records(db, newdb, db->sc_genids, s);
    if (rc == 1) rc = 0;

    remove_ongoing_alter(s);

    if (!tag) {
        /* remote the alt_schema we added to support alter on top of the newly added table */
        char tmptagname[MAXTAGLEN] = {0};
        snprintf(tmptagname, sizeof(tmptagname), ".NEW.%s", newdb->tablename);
        backout_schemas(tmptagname);
    }

    if (rc == SC_PREEMPTED) {
        sc_client_error(s, "SCHEMACHANGE PREEMPTED");
        return SC_PREEMPTED;
    } else if (get_stopsc(__func__, __LINE__) || rc == SC_MASTER_DOWNGRADE)
        rc = SC_MASTER_DOWNGRADE;
    else if (rc)
        rc = SC_CONVERSION_FAILED;

    if (s->convert_sleep > 0) {
        sc_printf(s, "[%s] Sleeping after conversion for %d...\n",
                  db->tablename, s->convert_sleep);
        logmsg(LOGMSG_INFO, "Sleeping after conversion for %d...\n",
               s->convert_sleep);
        sleep(s->convert_sleep);
        sc_printf(s, "[%s] ...slept for %d\n", db->tablename, s->convert_sleep);
    }

    if (rc && rc != SC_MASTER_DOWNGRADE) {
        /* For live schema change, MUST do this before trying to remove
         * the .new tables or you get crashes */
        if (gbl_sc_abort || db->sc_abort || iq->sc_should_abort || sc_is_aborting(s) || rc == SC_ABORTED) {
            sc_errf(s, "convert_all_records aborted\n");
        } else {
            sc_errf(s, "convert_all_records failed\n");
        }

        live_sc_off(db);

        for (i = 0; i < gbl_dtastripe; i++) {
            sc_errf(s, "  > [%s] stripe %2d was at 0x%016llx\n", s->tablename, i, db->sc_genids[i]);
        }

        while (s->logical_livesc) {
            usleep(200);
        }

        if (db->sc_live_logical) {
            bdb_clear_logical_live_sc(db->handle, 1 /* lock table */);
            db->sc_live_logical = 0;
        }
        return rc;
    }
    newdb->iq = NULL;

    /* check for rename outside of taking schema lock */
    /* handle renaming sqlite_stat1 entries for idx */
    check_for_idx_rename(s->newdb, s->db);

    return SC_OK;
earlyfail:
    if (s->resume && IS_ALTERTABLE(s)) {
        decrement_sc_yet_to_resume_counter();
    }
    return rc;
}

static int finalize_merge_table(struct ireq *iq, struct schema_change_type *s,
                                tran_type *transac);
#define BACKOUT                                                                \
    do {                                                                       \
        sc_errf(s, "%s:%d backing out\n", __func__, __LINE__);                 \
        goto backout;                                                          \
    } while (0);

int finalize_alter_table(struct ireq *iq, struct schema_change_type *s,
                         tran_type *transac)
{
    int rc, bdberr;
    struct dbtable *db = s->db;
    struct dbtable *newdb = s->newdb;
    void *old_bdb_handle, *new_bdb_handle;
    int olddb_bthashsz;

    if (s->partition.type == PARTITION_MERGE)
        return finalize_merge_table(iq, s, transac);

    iq->usedb = db;

    new_bdb_handle = newdb->handle;
    old_bdb_handle = db->handle;

    if ((rc = bdb_lock_tablename_write(db->handle, "comdb2_tables", transac)) != 0) {
        sc_errf(s, "Error getting comdb2_tables lock: %d\n", rc);
        BACKOUT;
    }

    if ((rc = bdb_lock_table_write(db->handle, transac)) != 0) {
        sc_errf(s, "Error getting tablelock: %d\n", rc);
        BACKOUT;
    }

    if (iq && iq->tranddl > 1 &&
        verify_constraints_exist(NULL, newdb, newdb, s) != 0) {
        sc_errf(s, "error verifying constraints\n");
        BACKOUT;
    }

    if (get_db_bthash_tran(db, &olddb_bthashsz, transac) != 0)
        olddb_bthashsz = 0;

    sc_printf(s, "[%s] Got table write lock OK\n", s->tablename);

    s->got_tablelock = 1;

    /* wait for logical redo thread to stop */
    while (s->logical_livesc) {
        usleep(200);
    }

    db->sc_to = newdb;

    if (db->sc_live_logical)
        bdb_clear_logical_live_sc(db->handle, 0 /* already locked */);

    if (gbl_sc_abort || db->sc_abort || iq->sc_should_abort || sc_is_aborting(s)) {
        /* logical redo runs past convert_all_records, pick up its errors */
        sc_tran_ctx_publish(s->ctx, iq);
        sc_errf(s, "Aborting schema change %s\n", s->tablename);
        sc_errf(s, "gbl_sc_abort=%d db->sc_abort=%d iq->sc_should_abort=%d sc_is_aborting=%d\n", gbl_sc_abort,
                db->sc_abort, iq->sc_should_abort, sc_is_aborting(s));
        BACKOUT;
    }

    /* All records converted ok.  Whether this is live schema change or
     * not, the db is readonly at this point so we can reset the live
     * schema change flag. */

    sc_printf(s, "[%s] --- All records copied --- \n", s->tablename);

    /* Before this handle is closed, lets wait for all the db reads to
     * finish*/

    /* No insert transactions should happen after this
       so lock the table. */
    rc = restore_constraint_pointers(db, newdb);
    if (rc != 0) {
        sc_errf(s, "Error restoring constraing pointers!\n");
        BACKOUT;
    }

    /* from this point on failures should goto either backout if recoverable
     * or failure if unrecoverable */

    newdb->meta = db->meta;

    /* TODO: at this point if a backup is going on, it will be bad */
    gbl_sc_commit_count++;

    /*begin updating things*/
    if (newdb->schema_version == 1) {
        /* newdb's version has been reset */
        bdberr =
            bdb_reset_csc2_version(transac, db->tablename, db->schema_version, 1);
        if (bdberr != BDBERR_NOERROR)
            BACKOUT;
    }

    if ((rc = alter_table_sequences(iq, transac, db, newdb))) {
        sc_errf(s, "Failed alter_table_sequences: %d\n", rc);
        BACKOUT;
    }

    rc = create_datacopy_array(newdb);
    if (rc) {
        sc_errf(s, "error initializing datacopy array\n");
        return -1;
    }

    if ((rc = prepare_version_for_dbs_without_instant_sc(transac, db, newdb)))
        BACKOUT;

    /* load new csc2 data */
    rc = load_new_table_schema_tran(thedb, transac,
                                    /*s->tablename*/ db->tablename, s->newcsc2);
    if (rc != 0) {
        sc_errf(s, "Error loading new schema into meta tables, "
                   "trying again\n");
        BACKOUT;
    }

    if ((rc = set_header_and_properties(transac, newdb, s, 1, olddb_bthashsz)))
        BACKOUT;

    /*update necessary versions and delete unnecessary files from newdb*/
    if (gbl_use_plan && newdb->plan) {
        logmsg(LOGMSG_INFO, " Updating versions with plan\n");
        rc = switch_versions_with_plan(transac, db, newdb);
    } else {
        logmsg(LOGMSG_INFO, " Updating versions without plan\n");
        /*set all metapointers to new files*/;
        rc = bdb_commit_temp_file_version_all(newdb->handle, transac, &bdberr);
    }

    if (rc)
        BACKOUT;

    /* delete any new file versions this table has */
    if (bdb_del_file_versions(newdb->handle, transac, &bdberr) ||
        bdberr != BDBERR_NOERROR) {
        sc_errf(s, "%s: bdb_del_file_versions failed\n", __func__);
        BACKOUT;
    }

    s->already_finalized = 1;

    /* remove the new.NUM. prefix */
    bdb_remove_prefix(newdb->handle);
    bdb_set_sc_commit_map_skip(newdb->handle, 0); /* published: see set_sc_commit_map_skip() */

    /* TODO: need to free db handle - right now we just leak some memory */
    /* replace the old db definition with a new one */

    newdb->plan = NULL;
    db->schema = clone_schema(newdb->schema);

    free_db_and_replace(db, newdb);
    fix_constraint_pointers(db, newdb);

    /* do we have a piggybacked rename */
    if (!strncasecmp(s->tablename, s->newtable, strlen(s->tablename))) {
        rc = bdb_set_table_sqlalias(s->tablename, transac, NULL);
        if (rc) {
            sc_errf(s, "bdb_set_table_sqlalias failed rc %d\n", rc);
            BACKOUT;
        }
        hash_del(thedb->sqlalias_hash, db);
        free(db->sqlaliasname);
        db->sqlaliasname = NULL;
    }

    /* update tags in memory */
    commit_schemas(/*s->tablename*/ db->tablename);
    update_dbstore(db); // update needs to occur after refresh of hashtbl

    MEMORY_SYNC;

    if (!have_all_schemas()) sc_errf(s, "Missing schemas (internal error)\n");

    live_sc_off(db);

    /* artificial sleep to aid testing */
    if (s->commit_sleep) {
        sc_printf(s, "artificially sleeping for %d...\n", s->commit_sleep);
        logmsg(LOGMSG_INFO, "artificially sleeping for %d...\n",
               s->commit_sleep);
        sleep(s->commit_sleep);
        sc_printf(s, "...slept for %d\n", s->commit_sleep);
    }

    if (!gbl_create_mode) {
        logmsg(LOGMSG_INFO, "Table %s is at version: %d\n", newdb->tablename,
               newdb->schema_version);
    }

    llmeta_dump_mapping_table_tran(transac, thedb, db->tablename, 1);

    sc_printf(s, "Schema change ok\n");

    rc = bdb_close_only_sc(old_bdb_handle, NULL, &bdberr);
    if (rc) {
        sc_errf(s, "Failed closing old db, bdberr %d\n", bdberr);
        goto failed;
    }
    sc_printf(s, "Close old db ok\n");

    bdb_handle_reset_tran(new_bdb_handle, transac, iq->sc_close_tran);
    iq->sc_closed_files = 1;

    if (!s->same_schema) {
        /* reliable per table versioning */
        if (gbl_disable_tpsc_tblvers && s->fix_tp_badvers) {
            rc = table_version_set(transac, db->tablename,
                                   s->usedbtablevers + 1);
            db->tableversion = s->usedbtablevers + 1;
        } else
            rc = table_version_upsert(db, transac, &bdberr);
        if (rc) {
            sc_errf(s, "Failed updating table version bdberr %d\n", bdberr);
            goto failed;
        }
    } else {
        if (gbl_disable_tpsc_tblvers && s->fix_tp_badvers) {
            rc = table_version_set(transac, db->tablename, s->usedbtablevers);
            db->tableversion = s->usedbtablevers;
        } else
            db->tableversion = table_version_select(db, transac);
        sc_printf(s, "Reusing version %llu for same schema\n", db->tableversion);
    }

    set_odh_options_tran(db, transac);

    if (olddb_bthashsz) {
        logmsg(LOGMSG_INFO,
               "Rebuilding bthash for table %s, size %dkb per stripe\n",
               db->tablename, olddb_bthashsz);
        bdb_handle_dbp_add_hash(db->handle, olddb_bthashsz);
    }

    /* swap the handle in place */
    rc = bdb_free_and_replace(old_bdb_handle, new_bdb_handle, &bdberr);
    if (rc) {
        sc_errf(s, "Failed freeing old db, bdberr %d\n", bdberr);
        goto failed;
    } else
        sc_printf(s, "bdb free ok\n");

    db->handle = old_bdb_handle;

    /* if this is an alter to partition an existing table */
    if ((s->partition.type == PARTITION_ADD_TIMED || s->partition.type == PARTITION_ADD_TIMED_RETRO ||
         s->partition.type == PARTITION_ADD_MANUAL) &&
        s->publish) {
        struct errstat err = {0};
        assert(s->newpartition);
        rc = partition_llmeta_write(transac, s->newpartition, 0, &err);
        if (rc) {
            logmsg(LOGMSG_ERROR, "Failed to partition table %s rc %d \"%s\"\n",
                   s->tablename, rc, err.errstr);
            sc_errf(s, "partition_llmeta_write failed \"alter\"\n");
            return -1;
        }

        /* make the in-memory alias */
        timepart_alias_table(s->newpartition, db);
    } else if (s->partition.type == PARTITION_REMOVE && s->publish) {
        /* if this is a shard, remove the llmeta partition entry */
        if (!db->timepartition_name) {
            sc_errf(s,
                    "Drop partitioned table failed, shard %s not registered\n",
                    db->tablename);
            return SC_INTERNAL_ERROR;
        }
        struct errstat err = {0};
        rc = partition_llmeta_delete(transac, s->timepartition_name, &err);
        if (rc) {
            sc_errf(s, "Failed to remove partition llmeta %d\n", err.errval);
            return SC_INTERNAL_ERROR;
        }
        db->timepartition_name = NULL;
    }

    /* deletion of btree files we don't need is handled in
     * osql_scdone_commit_callback and osql_scdone_abort_callback */
    memset(newdb, 0xff, sizeof(struct dbtable));
    free(newdb);
    free(new_bdb_handle);

    sc_printf(s, "Schema change finished, seed %0#16llx\n",
              flibc_ntohll(iq->sc_seed));
    return 0;

backout:
    live_sc_off(db);
    backout_constraint_pointers(newdb, db);
    change_schemas_recover(/*s->tablename*/ db->tablename);
    bdb_close_only_sc(new_bdb_handle, NULL, &bdberr);

    logmsg(LOGMSG_WARN,
           "##### BACKOUT #####   %s v: %d sc:%d lrl: %d odh:%d bdb:%p\n",
           db->tablename, db->schema_version, db->instant_schema_change,
           db->lrl, db->odh, db->handle);

    return -1;

failed:
    /* TODO why do we do this stuff if we're just going to clean_exit()? */
    live_sc_off(db);

    sc_errf(s, "Fatal error during schema change.  Exiting\n");
    /* from exit msgtrap */
    clean_exit();
    return -1;
}

extern int finalize_drop_table(struct ireq *iq, struct schema_change_type *s,
                               tran_type *tran);

static int finalize_merge_table(struct ireq *iq, struct schema_change_type *s,
                                tran_type *transac)
{
    s->newdb = NULL; /* we not really own it*/
    s->done_type = drop; /* we need to drop the merged table */
    return finalize_drop_table(iq, s, transac);
}

int do_upgrade_table_int(struct schema_change_type *s)
{
    int rc = SC_OK;
    int i;

    struct dbtable *db;
    struct scinfo scinfo;

    db = get_dbtable_by_name(s->tablename);
    if (db == NULL) return SC_TABLE_DOESNOT_EXIST;

    s->db = db;

    if (s->start_genid != 0) s->scanmode = SCAN_DUMP;

    // check whether table is ready for upgrade
    set_schemachange_options(s, db, &scinfo);
    if ((rc = check_option_coherency(s, db, &scinfo))) return rc;

    if (s->kind == SC_FULLUPRECS) {
        print_schemachange_info(s, db, db);
        sc_printf(s, "Starting FULL table upgrade.\n");
    }

    if (init_sc_genids(s, db->tablename, db->dtastripe, NULL, &db->sc_genids)) {
        sc_errf(s, "failed initilizing sc_genids\n");
        return SC_LLMETA_ERR;
    }

    live_sc_off(db);
    MEMORY_SYNC;

    reset_sc_stat();

    db->doing_upgrade = 1;
    rc = upgrade_all_records(db, db->sc_genids, s);
    db->doing_upgrade = 0;

    if (get_stopsc(__func__, __LINE__))
        rc = SC_MASTER_DOWNGRADE;
    else if (rc) {
        rc = SC_CONVERSION_FAILED;
        if (gbl_sc_abort || db->sc_abort || sc_is_aborting(s))
            sc_errf(s, "upgrade_all_records aborted\n");
        else
            sc_errf(s, "upgrade_all_records failed\n");

        for (i = 0; i < gbl_dtastripe; i++) {
            sc_errf(s, "  > stripe %2d was at 0x%016llx\n", i,
                    db->sc_genids[i]);
        }
    }

    return rc;
}

int finalize_upgrade_table(struct schema_change_type *s)
{
    int rc;
    int nretries;
    tran_type *tran = NULL;

    struct ireq iq;
    init_fake_ireq(thedb, &iq);
    iq.usedb = s->db;

    for (nretries = 0, rc = 1; rc != 0 && nretries++ <= gbl_maxretries;) {
        if (tran != NULL) {
            trans_abort(&iq, tran);
            tran = NULL;
        }

        rc = trans_start_sc(&iq, NULL, &tran);
        if (rc != 0) continue;

        rc = mark_schemachange_over_tran(s->db->tablename, tran);
        if (rc != 0) continue;

        rc = trans_commit(&iq, tran, gbl_myhostname);
        tran = NULL;
    }

    return rc;
}
