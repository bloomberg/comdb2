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

#include <translistener.h>

#include "sc_global.h"
#include "schemachange.h"
#include "sc_add_table.h"
#include "logmsg.h"
#include "sc_schema.h"
#include "sc_util.h"
#include "sc_logic.h"
#include "sc_csc2.h"
#include "views.h"
#include "macc_glue.h"
#include "gen_shard.h"
#include "disttxn.h"
extern int gbl_is_physical_replicant;

static inline int get_db_handle(struct dbtable *newdb, void *trans)
{
    int bdberr;
    if (newdb->dbenv->master == gbl_myhostname && !gbl_is_physical_replicant) {
        /* I am master: create new db */
        newdb->handle = bdb_create_tran(
            newdb->tablename, thedb->basedir, newdb->lrl, newdb->nix,
            (short *)newdb->ix_keylen, newdb->ix_dupes, newdb->ix_recnums,
            newdb->ix_datacopy, newdb->ix_datacopylen, newdb->ix_collattr, newdb->ix_nullsallowed,
            newdb->numblobs + 1, thedb->bdb_env, 0, &bdberr, trans);
        open_auxdbs(newdb, 1);
    } else {
        /* I am NOT master: open replicated db */
        newdb->handle = bdb_open_more_tran(
            newdb->tablename, thedb->basedir, newdb->lrl, newdb->nix,
            (short *)newdb->ix_keylen, newdb->ix_dupes, newdb->ix_recnums,
            newdb->ix_datacopy, newdb->ix_datacopylen, newdb->ix_collattr, newdb->ix_nullsallowed,
            newdb->numblobs + 1, thedb->bdb_env, trans, 0, &bdberr);
        open_auxdbs(newdb, 0);
    }

    if (newdb->handle == NULL) {
        logmsg(LOGMSG_ERROR, "bdb_open:failed to open table %s/%s, rcode %d\n",
               thedb->basedir, newdb->tablename, bdberr);
        return bdberr;
    }

    return SC_OK;
}

static inline int init_bthashsize_tran(struct dbtable *newdb, tran_type *tran)
{
    int bthashsz;

    if (get_db_bthash_tran(newdb, &bthashsz, tran) != 0) bthashsz = 0;

    if (bthashsz) {
        logmsg(LOGMSG_INFO, "Init with bthash size %dkb per stripe\n",
               bthashsz);
        bdb_handle_dbp_add_hash(newdb->handle, bthashsz);
    }

    return SC_OK;
}

/* Add a new table.  Assume new table has no db number.
 * If csc2 is provided then a filename is chosen, the lrl updated and
 * the file written with the csc2. */
int add_table_to_environment(char *table, const char *csc2,
                             struct schema_change_type *s, struct ireq *iq,
                             tran_type *trans, const char *timepartition_name,
                             struct dbtable **pnewdb)
{
    int rc;
    struct dbtable *newdb;

    if (s)
        s->newdb = newdb = NULL;

    /* do we already have newdb created by resuming code ? */
    /* If so we only borrow it: the merge resume already pointed every shard's
     * sc_to at it, so freeing it here would leave those dangling.  The err path
     * below leaves it alone and cleanup_merge_resume_newdb() disposes of it. */
    int newdb_borrowed_from_partition = 0;
    if (s && s->resume && s->partition.type == PARTITION_MERGE && s->partition.newdb) {
        newdb = s->partition.newdb;
        newdb_borrowed_from_partition = 1;
        assert(newdb->handle);
    } else {
        newdb = do_add_table_newdb(table, csc2, s, iq, timepartition_name);
        if (!newdb)
            return SC_CSC2_ERROR;
    }

    if ((iq == NULL || iq->tranddl <= 1) && verify_constraints_exist(newdb, NULL, NULL, s) != 0) {
        logmsg(LOGMSG_ERROR, "%s: failed to verify constraints\n", __func__);
        rc = -1;
        goto err;
    }
    if ((iq == NULL || iq->tranddl <= 1) && populate_reverse_constraints(newdb)) {
        logmsg(LOGMSG_ERROR, "%s: failed to populate reverse constraints\n", __func__);
        rc = -1;
        goto err;
    }

    if (!sc_via_ddl_only() && validate_ix_names(newdb)) {
        rc = -1;
        goto err;
    }

    if (!newdb->handle) {
        if (s && s->resume && s->partition.type == PARTITION_ADD_TIMED_RETRO) {
            /* this is adding a shard, we need to try to open an existing shard, which may have data */
            if (gbl_debug_retro_resume_fail_shard) {
                logmsg(LOGMSG_WARN, "%s: failing shard %s, debug_retro_resume_fail_shard is set\n", __func__,
                       newdb->tablename);
                rc = -1;
            } else {
                rc = open_temp_db_resume(newdb, newdb->tablename, 1, NULL);
            }
            if (rc) {
                sc_errf(s, "Failed to open shard %s\n", newdb->tablename);
                reqerrstr(iq, ERR_SC, "Failed to open shard %s\n", newdb->tablename);
            }
        } else if ((rc = get_db_handle(newdb, trans))) {
            if (rc == BDBERR_EXCEEDED_BLOBS) {
                sc_errf(s, "Maximum number of vutf8/blob fields exceeded\n");
                reqerrstr(iq, ERR_SC, "Maximum number of vutf8/blob fields exceeded\n");
            } else if (rc == BDBERR_EXCEEDED_INDEXES) {
                sc_errf(s, "Maximum number of indexes exceeded\n");
                reqerrstr(iq, ERR_SC, "Maximum number of indexes exceeded\n");
            }
        }
        if (rc) {
            rc = SC_BDB_ERROR;
            goto err;
        }
    }

    if (newdb->dbenv->master == gbl_myhostname) {
        if ((rc = sql_syntax_check(iq, newdb)))
            return SC_CSC2_ERROR;
    }

    if (rc) {
        if (rc == SC_CSC2_ERROR)
            sc_errf(s, "Failed to check syntax\n");
        goto err;
    }
    newdb->ix_blob = newdb->schema->ix_blob;

    /*
    ** if ((rc = write_csc2_file(newdb, csc2))) {
    **     rc = SC_INTERNAL_ERROR;
    **     goto err;
    ** }
    */

    newdb->iq = NULL;
    init_bthashsize_tran(newdb, trans);

    if (s)
        s->newdb = newdb;
    
    if (pnewdb)
        *pnewdb = newdb;

    return SC_OK;

err:
    newdb->iq = NULL;
    backout_schemas(newdb->tablename);
    if (!newdb_borrowed_from_partition)
        cleanup_newdb(newdb);
    return rc;
}

/* create a new dbtable to be added as a new table */
struct dbtable *do_add_table_newdb(const char *table, const char *csc2, struct schema_change_type *s, struct ireq *iq,
                                   const char *timepartition_name)
{
    struct dbtable *newdb;

    if (!csc2) {
        logmsg(LOGMSG_ERROR, "%s: no filename or csc2!\n", __func__);
        return NULL;
    }

    struct errstat err = {0};
    newdb = create_new_dbtable(thedb, table, (char *)csc2, 0 /*dbnum*/, 0 /*no altname*/,
                               timepartition_name ? 1 : 0 /* allow null if tpt rollout */, 0 /* side effects */, &err);
    if (!newdb) {
        sc_client_error(s, "%s", err.errstr);
        sc_errf(s, "error adding new table locally\n");
        logmsg(LOGMSG_INFO, "Failed to load schema for table %s\n", table);
        logmsg(LOGMSG_INFO, "Dumping schema for reference: '%s'\n", csc2);

        return NULL;
    }

    if (sc_check_index_sizes(s, newdb)) {
        backout_schemas(newdb->tablename);
        cleanup_newdb(newdb);
        return NULL;
    }

    newdb->dtastripe = gbl_dtastripe;
    newdb->iq = iq;
    newdb->timepartition_name = timepartition_name;

    return newdb;
}

static inline void set_empty_options(struct schema_change_type *s)
{
    if (s->headers == -1) s->headers = gbl_init_with_odh;
    if (s->compress == -1) s->compress = gbl_init_with_compr;
    if (s->compress_blobs == -1) s->compress_blobs = gbl_init_with_compr_blobs;
    if (s->ip_updates == -1) s->ip_updates = gbl_init_with_ipu;
    if (s->instant_sc == -1) s->instant_sc = gbl_init_with_instant_sc;
}

extern int gbl_sc_commit_map_skip;
extern int gbl_disable_ckp;

int do_add_table(struct ireq *iq, struct schema_change_type *s,
                 tran_type *trans)
{
    int rc = SC_OK;
    struct dbtable *db;
    set_empty_options(s);

    if ((rc = check_option_coherency(s, NULL, NULL))) {
        return rc;
    }
    if (is_tablename_queue(s->tablename)) {
        sc_errf(s, "bad tablename:%s\n", s->tablename);
        return SC_INVALID_OPTIONS;
    }

    if ((db = get_dbtable_by_name(s->tablename))) {
        sc_errf(s, "Table %s already exists\n", s->tablename);
        return SC_TABLE_ALREADY_EXIST;
    }
    int local_lock = 0;
    if (!iq->sc_locked) {
        wrlock_schema_lk();
        local_lock = 1;
    }
    Pthread_mutex_lock(&csc2_subsystem_mtx);
    rc = add_table_to_environment(s->tablename, s->newcsc2, s, iq, trans,
                                  s->timepartition_name, &db);

    Pthread_mutex_unlock(&csc2_subsystem_mtx);
    if (rc) {
        sc_errf(s, "error adding new table locally\n");
        if (local_lock)
            unlock_schema_lk();
        return rc;
    }

    iq->usedb = s->db = db = s->newdb;
    db->sc_to = db;
    db->odh = s->headers;
    db->inplace_updates = s->ip_updates;
    /* odh2 requires the ondisk header; new tables inherit the global default
     * (there is no per-table odh2 schema option yet). */
    db->odh2 = s->headers ? gbl_init_with_odh2 : 0;
    db->schema_version = 1;
    /* a future shard of a retroactive partition: its converter skips the commit
     * LSN map too (set_sc_commit_map_skip()), so mark it like a replacement, under
     * the schema lock that opened it, until finalize_add_table() publishes it */
    if (s->partition.type == PARTITION_ADD_TIMED_RETRO && bdb_commit_map_enabled() &&
        ((gbl_sc_commit_map_skip && !gbl_disable_ckp) || s->resume))
        bdb_set_sc_commit_map_skip(db->handle, 1);
    if (local_lock)
        unlock_schema_lk();

    /* compression algorithms set to 0 for new table - this
       will have to be changed manually by the operator */
    set_bdb_option_flags(db, s->headers, s->ip_updates, s->instant_sc, db->schema_version, s->compress,
                         s->compress_blobs, 1, db->odh2);

    return 0;
}

int finalize_add_table(struct ireq *iq, struct schema_change_type *s,
                       tran_type *tran)
{
    int rc, bdberr;
    struct dbtable *db = s->db;

    if ((rc = sc_lock_comdb2_tables_finalize(iq, db->handle, tran)) != 0) {
        sc_errf(s, "failed to lock comdb2_tables (%s:%d)\n", __func__, __LINE__);
        logmsg(LOGMSG_ERROR, "failed to lock comdb2_tables (%s:%d)\n", __func__, __LINE__);
        return -1;
    }
    if (gbl_debug_fail_ddl_prepare == DDL_2PC_FAULT_FAIL_FINALIZE && iq && iq->sorese && iq->sorese->dist_txnid) {
        sc_errf(s, "failing finalize of 2pc schema change on debug tunable\n");
        return -1;
    }
    if (iq && iq->tranddl > 1 && verify_constraints_exist(db, NULL, NULL, s) != 0) {
        sc_errf(s, "error verifying constraints\n");
        return -1;
    }
    if (iq && iq->tranddl > 1 && populate_reverse_constraints(db)) {
        sc_errf(s, "error populating reverse constraints\n");
        return -1;
    }
    if (thedb->num_dbs >= MAX_NUM_TABLES) {
        sc_client_error(s, "error too many tables");
        logmsg(LOGMSG_ERROR, "error too many tables");
        return -1;
    }

    sc_printf(s, "Start add table transaction ok\n");
    rc = load_new_table_schema_tran(thedb, tran, s->tablename, s->newcsc2);
    if (rc != 0) {
        sc_errf(s, "error recording new table schema\n");
        logmsg(LOGMSG_ERROR, "error recording new table schema\n");
        return rc;
    }

    rc = init_table_sequences(iq, tran, db);
    if (rc) {
        sc_errf(s, "error initializing table sequences\n");
        logmsg(LOGMSG_ERROR, "error initializing table sequences\n");
        return -1;
    }

    rc = create_datacopy_array(db);
    if (rc) {
        sc_errf(s, "error initializing datacopy array\n");
        logmsg(LOGMSG_ERROR, "error initializing datacopy array\n");
        return -1;
    }

    /* Set instant schema-change */
    db->instant_schema_change = db->odh && s->instant_sc;

    bdb_set_sc_commit_map_skip(db->handle, 0); /* see do_add_table() */
    rc = add_dbtable_to_thedb_dbs(db);
    if (rc) {
        sc_errf(s, "Failed to add db to thedb->dbs, rc %d\n", rc);
        logmsg(LOGMSG_ERROR, "Failed to add db to thedb->dbs, rc %d\n", rc);
        return rc;
    }
    s->already_finalized = 1; /* done adding to thedb->dbs */

    if ((rc = set_header_and_properties(tran, db, s, 0, gbl_init_with_bthash))) {
        sc_errf(s, "Failed to set header rc %d\n", rc);
        logmsg(LOGMSG_ERROR, "Failed to set header rc %d\n", rc);
        return rc;
    }

    if ((rc = llmeta_set_tables(tran, thedb))) {
        sc_errf(s, "Failed to set table names in low level meta\n");
        logmsg(LOGMSG_ERROR, "Failed to set table names in low level meta\n");
        return rc;
    }

    /* Update table permissions for this new shard. */
    if (s->timepartition_name) {
        rc = timepart_clone_access_version(tran, s->timepartition_name,
                                           s->tablename,
                                           s->timepartition_version);
        if (rc) {
            sc_errf(s, "Failed to clone access rights for time partition %s\n", s->timepartition_name);
            logmsg(LOGMSG_ERROR, "Failed to clone access rights for time partition %s\n", s->timepartition_name);
            return rc;
        }
    }
    rc = bdb_table_version_select(db->tablename, tran, &db->tableversion,
                                  &bdberr);
    if (rc) {
        sc_errf(s, "Failed fetching table version bdberr %d\n", bdberr);
        logmsg(LOGMSG_ERROR, "Failed fetching table version bdberr %d\n", bdberr);
        return rc;
    }

    /* Save .ONDISK as schema version 1 if instant_sc is enabled. */
    if (db->odh && db->instant_schema_change) {
        struct schema *ver_one;
        if ((rc = prepare_table_version_one(tran, db, &ver_one))) return rc;
        add_tag_schema(db->tablename, ver_one);
    }

    gbl_sc_commit_count++;

    db->sc_to = NULL;
    update_dbstore(db);
    sc_printf(s, "Add table ok\n");

    if (gbl_init_with_bthash) {
        logmsg(LOGMSG_INFO, "Init table with bthash size %dkb per stripe\n",
               gbl_init_with_bthash);
        if (put_db_bthash(db, tran, gbl_init_with_bthash) != 0) {
            logmsg(LOGMSG_ERROR, "Failed to write bthash to meta table\n");
            return -1;
        }
        bdb_handle_dbp_add_hash(db->handle, gbl_init_with_bthash);
    }
     

    /*
     * if this is the original request for a partition table add,
     * create partition here
     */
    if ((s->partition.type == PARTITION_ADD_TIMED ||
         s->partition.type == PARTITION_ADD_MANUAL) && s->publish) {
        struct errstat err = {0};
        assert(s->newpartition);
        rc = partition_llmeta_write(tran, s->newpartition, 0, &err);
        if (rc) {
            logmsg(LOGMSG_ERROR, "Failed to create partition %s rc %d \"%s\"\n",
                   s->timepartition_name, rc, err.errstr);
            sc_errf(s, "partition_llmeta_write failed \"add\"\n");
            return -1;
        }
        /* drop partition llmeta, if we remove the partition (i.e. instead
         * of merging another table in, in which case tablename is provided)
         * Done only from one shard, the one that will publish results
         */
    } else if (s->partition.type == PARTITION_RETENTION && s->publish) {
        /* increasing retention: persist the reconfigured (larger) ring after
         * the last new empty shard has been created */
        struct errstat err = {0};
        assert(s->newpartition);
        /* we hold the schema lock here; revalidate so a partition dropped
         * since the alter started fails cleanly rather than having its llmeta
         * entry recreated by the upsert below */
        rc = timepart_validate_retention_change(s->timepartition_name, s->partition.u.tpt.retention,
                                                s->partition.u.tpt.period == VIEW_PARTITION_MANUAL, &err);
        if (rc) {
            logmsg(LOGMSG_ERROR, "Cannot change retention for %s rc %d \"%s\"\n", s->timepartition_name, rc,
                   err.errstr);
            sc_errf(s, "%s\n", err.errstr);
            return -1;
        }
        rc = partition_llmeta_write(tran, s->newpartition, 1, &err);
        if (rc) {
            logmsg(LOGMSG_ERROR, "Failed to update partition %s retention rc %d \"%s\"\n", s->timepartition_name, rc,
                   err.errstr);
            sc_errf(s, "partition_llmeta_write failed \"retention\"\n");
            return -1;
        }
    } else if (s->partition.type == PARTITION_MERGE && s->partition.u.mergetable.tablename[0] == '\0') {
        struct errstat err = {0};
        if (partition_llmeta_delete(tran, s->timepartition_name, &err)) {
            sc_errf(s, "Failed to remove partition llmeta %d\n", err.errval);
            logmsg(LOGMSG_ERROR, "Failed to remove partition llmeta %d\n", err.errval);
            return SC_INTERNAL_ERROR;
        }
    } else if (s->partition.type == PARTITION_ADD_GENSHARD) {
        /* NOTE: for the purpose of this test stub, we create an sql alias; the actual
         * sharding will have a view created here 
         */
        hash_sqlalias_db(db, s->partition.u.genshard.tablename);
        rc = bdb_set_table_sqlalias(db->tablename, tran, db->sqlaliasname);
        if (rc) {
            hash_sqlalias_db(db, NULL);
            logmsg(LOGMSG_ERROR, "Failed to alias genshard table");
            return -1;
        }
        db->numdbs = s->partition.u.genshard.numdbs;
        db->dbnames = (char **)malloc(sizeof(char*) * db->numdbs);
        for (int i = 0; i < db->numdbs; i++) {
            db->dbnames[i] = strdup(s->partition.u.genshard.dbnames[i]);
        }

        db->numcols = s->partition.u.genshard.numcols;
        db->columns = (char **)malloc(sizeof(char*) * db->numcols);
        for (int i = 0; i < db->numcols; i++) {
            db->columns[i] = strdup(s->partition.u.genshard.columns[i]);
        }

        db->shardnames = (char **)malloc(sizeof(char*) * db->numdbs);
        for (int i = 0; i < db->numdbs; i++) {
            db->shardnames[i] = strdup(s->partition.u.genshard.shardnames[i]);
        }
        /*write to llmeta*/
        struct errstat err = {0};
        if (gen_shard_llmeta_add(tran, s->partition.u.genshard.tablename, s->partition.u.genshard.numdbs, 
                    s->partition.u.genshard.dbnames, s->partition.u.genshard.numcols, s->partition.u.genshard.columns,
                    s->partition.u.genshard.shardnames, &err)) {
            sc_errf(s, "failed to write shard info to llmeta for shard %s. rc: %d, err: %s\n", s->partition.u.genshard.tablename, rc, err.errstr);
            logmsg(LOGMSG_ERROR, "failed to write shard info to llmeta for shard %s. rc: %d, err: %s\n",
                   s->partition.u.genshard.tablename, rc, err.errstr);
            hash_sqlalias_db(db, NULL);
            return -1;
        }
    }

    sc_printf(s, "Schema change ok\n");
    return 0;
}
