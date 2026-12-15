#include <dbinc/db.h>
#include <strings.h>
#include <logmsg.h>
#include <string.h>

#include "bdb_int.h"
#include <dbinc/db_swap.h>
#include <dbinc/db_int.h>
#include <dbinc/txn.h>
#include <dbinc_auto/txn_auto.h>
#include <dbinc_auto/txn_ext.h>
#include "phys_rep_lsn.h"
#include "tranlog.h"
#include "logrecord.h"
#include <cdb2api.h>
#include <parse_lsn.h>
#include "locks.h"
#include <lockmacros.h>
#include <tohex.h>

#define physrep_logmsg(lvl, ...)                                               \
    do {                                                                       \
        logmsg(lvl, "physrep: " __VA_ARGS__);                                  \
    } while (0)

int matchable_log_type(DB_ENV *dbenv, int rectype);

/*
 * A chained record is a safe anchor: its checksum covers the log back
 * through every chained predecessor, so a byte-for-byte match at the same
 * LSN implies matching history.  An unchained source falls back to the
 * commit-only test; DB___txn_ckp_recovery stays excluded either way.
 */
static int physrep_matchable_log_type(DB_ENV *dbenv, u_int32_t rectype)
{
    u_int32_t base;

    (void)__rectype_tags(rectype, &base);
    if (base == DB___txn_ckp_recovery)
        return 0;
    if (DB_RECTYPE_HAS_CKSUM_PREV(rectype))
        return 1;
    return matchable_log_type(dbenv, base);
}

extern int should_ignore_btree(const char *filename, int (*should_ignore_table)(const char *), int should_ignore_queues,
                               int should_ignore_legacy_queues, int name_boundary_exists);
extern int gbl_import_mode;
extern int gbl_physrep_debug;
int gbl_physrep_exit_on_invalid_logstream = 0;
int gbl_physrep_ignore_queues = 1;
int gbl_physrep_ignore_legacy_queues = 1;

int compare_log(DBT *logrec, void *blob, unsigned int blob_len)
{
    int rc;

    if (logrec->size != blob_len) {
        rc = 1;
    } else {
        rc = memcmp(blob, logrec->data, blob_len);
    }

    return rc;
}

int find_log_timestamp(bdb_state_type *bdb_state, time_t time,
                       unsigned int *file, unsigned int *offset)
{
    int rc;
    u_int64_t my_time;

    /* get db internals */
    DB_LOGC *logc;
    DBT logrec;
    DB_LSN rec_lsn;
    u_int32_t rectype;

    /* get last record then iterate */
    rc = bdb_state->dbenv->log_cursor(bdb_state->dbenv, &logc, 0);
    if (rc) {
        physrep_logmsg(LOGMSG_ERROR, "%s: Can't get log cursor rc %d\n", __func__, rc);
        return 1;
    }

    bzero(&logrec, sizeof(DBT));
    logrec.flags = DB_DBT_REALLOC;

    do {
        do {
            rc = logc->get(logc, &rec_lsn, &logrec, DB_PREV);
            if (rc) {
                physrep_logmsg(LOGMSG_ERROR, "%s: Can't get log record rc %d\n",
                               __func__, rc);
                logc->close(logc, 0);
                if (logrec.data)
                    free(logrec.data);
                return 1;
            }

            LOGCOPY_32(&rectype, logrec.data);
            normalize_rectype(&rectype);

        } while (!matchable_log_type(bdb_state->dbenv, rectype));

        my_time = logrecord_timestamp_matchable(logrec.data);
        if (gbl_physrep_debug) {
            physrep_logmsg(LOGMSG_USER, "%s my ts is %"PRIu64", {%u:%u}\n", __func__,
                           my_time, rec_lsn.file, rec_lsn.offset);
        }

    } while (time < my_time);

    if (logrec.data) {
        free(logrec.data);
        logrec.data = NULL;
    }

    if (gbl_physrep_debug) {
        physrep_logmsg(LOGMSG_USER, "%s ts is %"PRIu64", {%u:%u}\n", __func__, my_time,
                       rec_lsn.file, rec_lsn.offset);
    }

    *file = rec_lsn.file;
    *offset = rec_lsn.offset;
    logc->close(logc, 0);

    return 0;
}

static int in_parent_range(DB_LSN *matchable_lsn, DB_LSN *parent_highest, DB_LSN *parent_lowest)
{
    if (!parent_highest || !parent_lowest) {
        return 1;
    }

    return log_compare(matchable_lsn, parent_highest) <= 0 && log_compare(matchable_lsn, parent_lowest) >= 0;
}

static int get_next_matchable(DB_LOGC *logc, LOG_INFO *info, int check_current, DBT *logrec, DB_LSN *parent_highest,
                              DB_LSN *parent_lowest)
{
    int rc;
    u_int32_t rectype;

    /* get db internals */
    DB_LSN match_lsn;
    LOG_INFO log_info;
    log_info.file = log_info.offset = log_info.size = 0;

    match_lsn.file = info->file;
    match_lsn.offset = info->offset;

    if (check_current) {
        if ((rc = logc->get(logc, &match_lsn, logrec, DB_SET)) != 0) {
            physrep_logmsg(LOGMSG_ERROR, "%s: Can't find log record {%d:%d}, rc %d\n",
                           __func__, info->file, info->offset, rc);
            return 1;
        }

        /* Punt if there's no possibility of matching */
        if (parent_lowest && log_compare(&match_lsn, parent_lowest) < 0) {
            if (gbl_physrep_debug) {
                physrep_logmsg(LOGMSG_USER, "%s: initial lsn {%u:%u} is below parent_lowest {%u:%u}\n", __func__,
                               match_lsn.file, match_lsn.offset, parent_lowest->file, parent_lowest->offset);
            }
            return 1;
        }

        LOGCOPY_32(&rectype, logrec->data);

        if (physrep_matchable_log_type(logc->dbenv, rectype) &&
            in_parent_range(&match_lsn, parent_highest, parent_lowest)) {
            if (gbl_physrep_debug) {
                physrep_logmsg(LOGMSG_USER, "%s: Initial rec {%u:%u} is matchable\n",
                               __func__, info->file, info->offset);
            }
            assert(info->file == match_lsn.file);
            assert(info->offset == match_lsn.offset);
            info->size = logrec->size;
            return 0;
        }
    }

    int matchable = 0;
    do {
        rc = logc->get(logc, &match_lsn, logrec, DB_PREV);
        if (rc) {
            physrep_logmsg(LOGMSG_ERROR, "%s: Can't get prev log record for {%d:%d} rc: %d\n",
                           __func__, match_lsn.file, match_lsn.offset, rc);
            free(logrec->data);
            logrec->data = NULL;
            return 1;
        }

        /* Punt if there's no possibility of matching */
        if (parent_lowest && log_compare(&match_lsn, parent_lowest) < 0) {
            if (gbl_physrep_debug) {
                physrep_logmsg(LOGMSG_USER, "%s: lsn {%u:%u} is below parent_lowest {%u:%u}\n", __func__,
                               match_lsn.file, match_lsn.offset, parent_lowest->file, parent_lowest->offset);
            }
            return 1;
        }

        LOGCOPY_32(&rectype, logrec->data);
        matchable = (physrep_matchable_log_type(logc->dbenv, rectype) &&
                     in_parent_range(&match_lsn, parent_highest, parent_lowest));
    } while (!matchable);

    info->file = match_lsn.file;
    info->offset = match_lsn.offset;
    info->size = logrec->size;

    if (gbl_physrep_debug) {
        physrep_logmsg(LOGMSG_USER, "%s: Found matchable {%u:%u}\n", __func__,
                       info->file, info->offset);
    }

    return rc;
}

/* generator code */

int apply_log(bdb_state_type *bdb_state, unsigned int file, unsigned int offset, int64_t rectype, void *blob,
              int blob_len)
{
    BDB_READLOCK("apply_log");
    int rc = bdb_state->dbenv->apply_log(bdb_state->dbenv, file, offset, rectype, blob, blob_len);
    BDB_RELLOCK();
    return rc;
}

int truncate_log_lock(bdb_state_type *bdb_state, unsigned int file, unsigned int offset, uint32_t flags)
{
    extern int gbl_online_recovery;
    char *msg = "truncate log";
    int online = gbl_online_recovery;

    if (flags && bdb_state->repinfo->master_host != bdb_state->repinfo->myhost) {
        return send_truncate_to_master(bdb_state, file, offset);
    }

    bdb_state->dbenv->trigger_pause_all(bdb_state->dbenv);
    if (online) {
        BDB_READLOCK(msg);
    } else {
        BDB_WRITELOCK(msg);
    }
    bdb_state->dbenv->rep_verify_match(bdb_state->dbenv, file, offset, online);

    /* have to get lock for recovery */
    BDB_RELLOCK();
    bdb_state->dbenv->trigger_unpause_all(bdb_state->dbenv);

    return 0;
}

/* Limit how much a physical replicant will unwind */
int gbl_physrep_max_rollback = 0;

static inline int have_overlap(DB_LSN *parent_low, DB_LSN *parent_high, DB_LSN *my_low, DB_LSN *my_high)
{
    if (parent_low->file > my_high->file || parent_high->file < my_low->file) {
        return 0;
    }

    /* Technically 'correct', but parent_low shouldn't be mid-logfile */
    if (parent_low->file == my_high->file && parent_low->offset > my_high->offset) {
        return 0;
    }

    if (parent_high->file == my_low->file && parent_high->offset < my_low->offset) {
        return 0;
    }

    int max_rollback = gbl_physrep_max_rollback;
    /* my_high->file/parent_high->file are unsigned; only compare the gap when we
     * are actually ahead of the source, else the subtraction underflows and
     * wrongly rejects a source that is ahead of us (the normal healthy case). */
    if (max_rollback > 0 && my_high->file > parent_high->file && my_high->file - parent_high->file > max_rollback) {
        return 0;
    }

    return 1;
}

/* Exposed to process-message for testcase */
void have_overlap_check(const char *inplow, const char *inphigh, const char *inmylow, const char *inmyhigh)
{
    DB_LSN plow = {0}, phigh = {0}, mylow = {0}, myhigh = {0};
    int rc;

    if ((rc = char_to_lsn(inplow, &plow.file, &plow.offset)) != 0) {
        physrep_logmsg(LOGMSG_ERROR, "%s error parsing parent-low lsn: %s\n", __func__, inplow);
        return;
    }

    if ((rc = char_to_lsn(inphigh, &phigh.file, &phigh.offset)) != 0) {
        physrep_logmsg(LOGMSG_ERROR, "%s error parsing parent-high lsn: %s\n", __func__, inphigh);
        return;
    }

    if ((rc = char_to_lsn(inmylow, &mylow.file, &mylow.offset)) != 0) {
        physrep_logmsg(LOGMSG_ERROR, "%s error parsing my-low lsn: %s\n", __func__, inmylow);
        return;
    }

    if ((rc = char_to_lsn(inmyhigh, &myhigh.file, &myhigh.offset)) != 0) {
        physrep_logmsg(LOGMSG_ERROR, "%s error parsing my-high lsn: %s\n", __func__, inmyhigh);
        return;
    }

    rc = have_overlap(&plow, &phigh, &mylow, &myhigh);
    logmsg(LOGMSG_USER, "%s overlap source=%s/%s mine=%s/%s result=%d\n", __func__, inplow, inphigh, inmylow, inmyhigh,
           rc);
}

static inline int find_my_range(DB_LOGC *logc, DB_LSN *lowest, DB_LSN *highest)
{
    int rc;
    DB_LSN rec_lsn;
    DBT logrec;

    bzero(&logrec, sizeof(DBT));
    logrec.flags = DB_DBT_REALLOC;

    rc = logc->get(logc, &rec_lsn, &logrec, DB_FIRST);
    if (rc) {
        physrep_logmsg(LOGMSG_ERROR, "%s: Can't get first log record rc %d\n", __func__, rc);
        return 0;
    }

    lowest->file = rec_lsn.file;
    lowest->offset = rec_lsn.offset;

    rc = logc->get(logc, &rec_lsn, &logrec, DB_LAST);
    if (rc) {
        physrep_logmsg(LOGMSG_ERROR, "%s: Can't get last log record rc %d\n", __func__, rc);
        free(logrec.data);
        return 0;
    }

    highest->file = rec_lsn.file;
    highest->offset = rec_lsn.offset;

    free(logrec.data);
    return 1;
}

static inline int find_parent_range(cdb2_hndl_tp *repl_db, DB_LSN *lowest, DB_LSN *highest)
{
    /* builtin ruleset rule 5 matches this text to route it to physrepsqlpool */
    char *sql_cmd = "select * from "
                    "(select lsn from comdb2_transaction_logs('{0:0}','{0:0}', 0x0) limit 1),"
                    "(select lsn from comdb2_transaction_logs('{0:0}','{0:0}', 0x4) limit 1)";

    int rc;

    if ((rc = cdb2_run_statement(repl_db, sql_cmd)) == 0) {
        if ((rc = cdb2_next_record(repl_db)) == CDB2_OK) {
            char *lowest_lsn = (char *)cdb2_column_value(repl_db, 0);
            char *highest_lsn = (char *)cdb2_column_value(repl_db, 1);

            if ((rc = char_to_lsn(lowest_lsn, &lowest->file, &lowest->offset)) != 0) {
                physrep_logmsg(LOGMSG_ERROR, "%s error parsing lsn: %s\n", __func__, lowest_lsn);
                return 0;
            }
            if ((rc = char_to_lsn(highest_lsn, &highest->file, &highest->offset)) != 0) {
                physrep_logmsg(LOGMSG_ERROR, "%s error parsing lsn: %s\n", __func__, highest_lsn);
                return 0;
            }
            return 1;
        }
    }
    return 0;
}

/*
 * Best-effort pre-connect viability probe used by find_new_repl_db(): does this
 * candidate source's live log range cover our current log range?
 *    1 = overlap (the source can serve us)
 *    0 = no overlap (the source's logs don't cover us -- skip it)
 *   -1 = unknown (couldn't determine one of the ranges; caller should NOT
 *        exclude the source over a transient failure)
 *
 * This reuses the same primitives as find_match_lsn() but avoids walking log
 * records or computing a truncation point, so it is cheap enough to run against
 * every candidate before committing to it.
 */
int physrep_source_covers_me(void *in_bdb_state, cdb2_hndl_tp *repl_db)
{
    bdb_state_type *bdb_state = (bdb_state_type *)in_bdb_state;
    DB_LSN parent_lowest = {0}, parent_highest = {0};
    DB_LSN my_lowest = {0}, my_highest = {0};
    DB_LOGC *logc;
    int rc;

    if (!find_parent_range(repl_db, &parent_lowest, &parent_highest)) {
        return -1;
    }

    rc = bdb_state->dbenv->log_cursor(bdb_state->dbenv, &logc, 0);
    if (rc) {
        physrep_logmsg(LOGMSG_ERROR, "%s: Can't get log cursor rc %d\n", __func__, rc);
        return -1;
    }

    int have_my_range = find_my_range(logc, &my_lowest, &my_highest);
    logc->close(logc, 0);

    if (!have_my_range) {
        return -1;
    }

    rc = have_overlap(&parent_lowest, &parent_highest, &my_lowest, &my_highest);

    if (gbl_physrep_debug) {
        physrep_logmsg(LOGMSG_USER, "%s: parent-range {%d:%d}-{%d:%d}, my-range {%d:%d}-{%d:%d}, covers=%d\n", __func__,
                       parent_lowest.file, parent_lowest.offset, parent_highest.file, parent_highest.offset,
                       my_lowest.file, my_lowest.offset, my_highest.file, my_highest.offset, rc);
    }

    return rc;
}

/*
 * Generation in effect at {file:offset} on the source: walk back to the
 * most recent generation-bearing record.  Returns 0 and sets *gen.
 */
static int physrep_source_generation(cdb2_hndl_tp *repl_db, unsigned int file, unsigned int offset, int64_t *gen)
{
    char sql_cmd[320];
    int rc, notfound = 1;

    /*
     * Descending scan seeked to the match point; maxlsn must be given or
     * the vtab starts from the end of the log instead.  Skip recovery
     * checkpoints: recovering a copy emits one above the cluster's
     * generation.  The base-rectype compare survives future format tags.
     */
    /* builtin ruleset rule 5 matches this text to route it to physrepsqlpool */
    snprintf(sql_cmd, sizeof(sql_cmd),
             "select generation from comdb2_transaction_logs('{%u:%u}', '{%u:%u}', 4) "
             "where generation is not null and rectype %% 1000 != %d limit 1",
             file, offset, file, offset, DB___txn_ckp_recovery);

    if ((rc = cdb2_run_statement(repl_db, sql_cmd)) != 0) {
        physrep_logmsg(LOGMSG_ERROR, "%s: %s returns %d, '%s'\n", __func__, sql_cmd, rc, cdb2_errstr(repl_db));
        return 1;
    }

    if (cdb2_next_record(repl_db) == CDB2_OK) {
        int64_t *g = (int64_t *)cdb2_column_value(repl_db, 0);

        if (g != NULL) {
            *gen = *g;
            notfound = 0;
        }
    }
    while (cdb2_next_record(repl_db) == CDB2_OK)
        ;
    return notfound;
}

LOG_INFO find_match_lsn(void *in_bdb_state, cdb2_hndl_tp *repl_db, LOG_INFO start_info)
{
    int rc;
    char sql_cmd[128];
    bdb_state_type *bdb_state = (bdb_state_type *)in_bdb_state;
    void *blob;
    char *lsn;
    int blob_len;
    int match_current = 1;
    unsigned int match_file, match_offset;
    LOG_INFO info = {0};
    DB_LOGC *logc;
    DBT logrec = {0};
    DB_LSN parent_lowest = {0}, parent_highest = {0};
    int have_parent_range = find_parent_range(repl_db, &parent_lowest, &parent_highest);

    rc = bdb_state->dbenv->log_cursor(bdb_state->dbenv, &logc, 0);
    if (rc) {
        physrep_logmsg(LOGMSG_ERROR, "%s: Can't get log cursor rc %d\n", __func__, rc);
        return info;
    }

    logrec.flags = DB_DBT_REALLOC;

    DB_LSN my_lowest = {0}, my_highest = {0};
    int have_my_range = find_my_range(logc, &my_lowest, &my_highest);

    if (gbl_physrep_debug) {
        logmsg(LOGMSG_INFO, "%s: parent-range: %d:%d - %d:%d, my-range: %d:%d - %d:%d\n", __func__, parent_lowest.file,
               parent_lowest.offset, parent_highest.file, parent_highest.offset, my_lowest.file, my_lowest.offset,
               my_highest.file, my_highest.offset);
    }

    if (have_my_range && have_parent_range && !have_overlap(&parent_lowest, &parent_highest, &my_lowest, &my_highest)) {
        physrep_logmsg(LOGMSG_WARN,
                       "%s: No overlap: parent_lowest {%d:%d}, "
                       "parent_highest {%d:%d}, my_lowest {%d:%d}, my_highest {%d:%d}\n",
                       __func__, parent_lowest.file, parent_lowest.offset, parent_highest.file, parent_highest.offset,
                       my_lowest.file, my_lowest.offset, my_highest.file, my_highest.offset);

        logc->close(logc, 0);
        return info;
    }

    while (!(rc = get_next_matchable(logc, &start_info, match_current, &logrec,
                                     have_parent_range ? &parent_highest : NULL, &parent_lowest))) {
        if (have_parent_range && (start_info.file < parent_lowest.file)) {
            if (gbl_physrep_debug) {
                physrep_logmsg(LOGMSG_USER, "%s: {%d:%d} is below parent_lowest {%d:%d}\n", __func__, start_info.file,
                               start_info.offset, parent_lowest.file, parent_lowest.offset);
            }

            physrep_logmsg(LOGMSG_WARN, "Parent logs of range: %d:%d - %d:%d, matchable = %d:%d\n", parent_lowest.file,
                           parent_lowest.offset, parent_highest.file, parent_highest.offset, start_info.file,
                           start_info.offset);
            logc->close(logc, 0);
            if (logrec.data) {
                free(logrec.data);
                logrec.data = NULL;
            }
            return info;
        }

        match_current = 0;
        /* builtin ruleset rule 5 matches this text to route it to physrepsqlpool */
        snprintf(sql_cmd, sizeof(sql_cmd), "select * from comdb2_transaction_logs('{%d:%d}','{%d:%d}', 0)",
                 start_info.file, start_info.offset, start_info.file, start_info.offset);

        if ((rc = cdb2_run_statement(repl_db, sql_cmd)) == 0) {
            if ((rc = cdb2_next_record(repl_db)) == CDB2_OK) {
                lsn = (char *)cdb2_column_value(repl_db, 0);
                if (!lsn) {
                    if (gbl_physrep_debug) {
                        physrep_logmsg(LOGMSG_ERROR, "%s: null lsn for probe of {%d:%d}."
                                             " going to next record\n",
                               __func__, start_info.file, start_info.offset);
                    }
                    continue;
                }

                if ((rc = char_to_lsn(lsn, &match_file, &match_offset)) != 0) {
                    physrep_logmsg(LOGMSG_ERROR, "Could not parse lsn? %s\n", lsn);
                    continue;
                }

                /* check if lsns match, if not, then get next matchable */
                if (match_file != start_info.file ||
                    match_offset != start_info.offset) {
                    physrep_logmsg(LOGMSG_ERROR,
                           "%s not same lsn{%u:%u} vs "
                           "{%u:%u}??? \n",
                           __func__, start_info.file, start_info.offset,
                           match_file, match_offset);
                    continue;
                }

                /* here lsns match, thus we can now compare them */
                blob = cdb2_column_value(repl_db, 4);
                blob_len = cdb2_column_size(repl_db, 4);

                if ((rc = compare_log(&logrec, blob, blob_len)) == 0) {
                    info.file = match_file;
                    info.offset = match_offset;
                    info.size = blob_len;
                    int64_t *gen = (int64_t *)cdb2_column_value(repl_db, 2);
                    if (gen != NULL) {
                        info.gen = *gen;
                    } else {
                        /* A commit-type anchor should have carried one:
                         * keep the old hard-fail.  A chained anchor
                         * legitimately has none: ask the source (this
                         * consumes the current result set). */
                        int64_t srcgen = 0;
                        u_int32_t mtype, mbase;

                        info.gen = 0;
                        LOGCOPY_32(&mtype, logrec.data);
                        (void)__rectype_tags(mtype, &mbase);
                        if (matchable_log_type(logc->dbenv, mbase)) {
                            if (gbl_physrep_exit_on_invalid_logstream) {
                                physrep_logmsg(LOGMSG_FATAL,
                                               "Require elect-highest-committed-gen on source- exiting\n");
                                exit(1);
                            }
                            physrep_logmsg(LOGMSG_ERROR, "Require elect-highest-committed-gen source {%d:%d}\n",
                                           info.file, info.offset);
                        } else if (physrep_source_generation(repl_db, info.file, info.offset, &srcgen) == 0) {
                            info.gen = srcgen;
                        } else if (gbl_physrep_debug) {
                            physrep_logmsg(LOGMSG_USER, "%s: no generation at or before {%u:%u}\n", __func__, info.file,
                                           info.offset);
                        }
                    }
                    logc->close(logc, 0);
                    free(logrec.data);
                    logrec.data = NULL;
                    if (gbl_physrep_debug) {
                        physrep_logmsg(LOGMSG_USER, "%s: Found match at {%d:%d}\n",
                                       __func__, start_info.file, start_info.offset);
                    }
                    return info;
                } else {
                    if (gbl_physrep_debug) {
                        physrep_logmsg(LOGMSG_USER, "%s: memcmp failed for {%d:%d}\n",
                               __func__, start_info.file, start_info.offset);
                    }
                }
            } else {
                /* Didn't find a record: just go to previous */
                if (gbl_physrep_debug) {
                    physrep_logmsg(LOGMSG_USER, "%s: Probe of {%d:%d} failed, going to previous\n",
                                   __func__, start_info.file, start_info.offset);
                }
            }
        } else {
            /* Run statement failure: close cursor and handle & return */
            if (gbl_physrep_debug) {
                physrep_logmsg(LOGMSG_USER, "%s: %s returns %d, '%s': closing connection\n",
                               __func__, sql_cmd, rc, cdb2_errstr(repl_db));
            }
            logc->close(logc, 0);
            if (logrec.data) {
                free(logrec.data);
                logrec.data = NULL;
            }
            return info;
        }
    }

    physrep_logmsg(LOGMSG_WARN, "No matchable lsns in the log\n");
    logc->close(logc, 0);
    if (logrec.data) {
        free(logrec.data);
        logrec.data = NULL;
    }
    return info;
}

/*
 * physrep_logged_gen_ahead --
 *
 * Returns 1 when we have applied commits from a newer source generation than
 * our own cluster is running (rep->log_gen > rep->gen).  Applying a commit
 * from a new source generation lifts only log_gen; rep->gen moves when the
 * rewind's recovery replays the gen record and rep_start broadcasts the new
 * generation to our replicants.  Until that happens we ignore their messages
 * (rep_record.c gen check), so a rewind in this state is not a no-op.
 */
int physrep_logged_gen_ahead(void *in_bdb_state)
{
    bdb_state_type *bdb_state = (bdb_state_type *)in_bdb_state;
    u_int32_t gen = 0, log_gen = 0;

    bdb_state->dbenv->get_rep_gen(bdb_state->dbenv, &gen);
    bdb_state->dbenv->get_rep_log_gen(bdb_state->dbenv, &log_gen);
    return log_gen > gen;
}

/*
 * physrep_find_last_match --
 *
 * Walk forward from find_match_lsn()'s anchor comparing both logs record for
 * record.  Returns 0 if we agree through my_end (nothing to unwind), else 1.
 * *last_match is the newest agreed record -- the furthest we may rewind to.
 */
int physrep_find_last_match(void *in_bdb_state, cdb2_hndl_tp *repl_db, LOG_INFO match_info, LOG_INFO my_end,
                            LOG_INFO *last_match)
{
    bdb_state_type *bdb_state = (bdb_state_type *)in_bdb_state;
    char sql_cmd[128];
    DB_LOGC *logc = NULL;
    DBT logrec = {0};
    DB_LSN lsn;
    int rc, diverged = 1, queried = 0;

    *last_match = match_info;

    /* Anchor is our end-of-log: nothing past it. */
    if (match_info.file == my_end.file && match_info.offset == my_end.offset)
        return 0;

    if ((rc = bdb_state->dbenv->log_cursor(bdb_state->dbenv, &logc, 0)) != 0) {
        physrep_logmsg(LOGMSG_ERROR, "%s: Can't get log cursor rc %d\n", __func__, rc);
        return 1;
    }

    logrec.flags = DB_DBT_REALLOC;
    lsn.file = match_info.file;
    lsn.offset = match_info.offset;

    if ((rc = logc->get(logc, &lsn, &logrec, DB_SET)) != 0) {
        physrep_logmsg(LOGMSG_ERROR, "%s: Can't position at {%u:%u} rc %d\n", __func__, match_info.file,
                       match_info.offset, rc);
        goto done;
    }

    /* builtin ruleset rule 5 matches this text to route it to physrepsqlpool */
    snprintf(sql_cmd, sizeof(sql_cmd), "select * from comdb2_transaction_logs('{%u:%u}','{%u:%u}', 0)", match_info.file,
             match_info.offset, my_end.file, my_end.offset);

    if ((rc = cdb2_run_statement(repl_db, sql_cmd)) != 0) {
        physrep_logmsg(LOGMSG_ERROR, "%s: %s returns %d, '%s'\n", __func__, sql_cmd, rc, cdb2_errstr(repl_db));
        goto done;
    }
    queried = 1;

    /* Anchor was already compared; step the source past it. */
    if ((rc = cdb2_next_record(repl_db)) != CDB2_OK)
        goto done;

    while ((rc = logc->get(logc, &lsn, &logrec, DB_NEXT)) == 0) {
        unsigned int src_file, src_offset;
        char *src_lsn;
        void *blob;
        int blob_len;
        int64_t *gen;

        /* Source ran out: we hold records it does not. */
        if ((rc = cdb2_next_record(repl_db)) != CDB2_OK)
            goto done;

        src_lsn = (char *)cdb2_column_value(repl_db, 0);
        if (!src_lsn || char_to_lsn(src_lsn, &src_file, &src_offset) != 0)
            goto done;

        if (src_file != lsn.file || src_offset != lsn.offset)
            goto done;

        blob = cdb2_column_value(repl_db, 4);
        blob_len = cdb2_column_size(repl_db, 4);
        if (compare_log(&logrec, blob, blob_len) != 0) {
            if (gbl_physrep_debug) {
                physrep_logmsg(LOGMSG_USER, "%s: diverged at {%u:%u}\n", __func__, lsn.file, lsn.offset);
            }
            goto done;
        }

        last_match->file = lsn.file;
        last_match->offset = lsn.offset;
        last_match->size = blob_len;
        /* Only commits carry a gen; keep the newest seen. */
        if ((gen = (int64_t *)cdb2_column_value(repl_db, 2)) != NULL)
            last_match->gen = *gen;

        if (lsn.file == my_end.file && lsn.offset == my_end.offset) {
            diverged = 0;
            goto done;
        }
    }

done:
    /* Drain: cdb2api disconnects rather than auto-consume a long result set. */
    while (queried && cdb2_next_record(repl_db) == CDB2_OK)
        ;
    logc->close(logc, 0);
    if (logrec.data) {
        free(logrec.data);
        logrec.data = NULL;
    }
    return diverged;
}

/* A distributed commit keeps its flags in the prepare record before it, so
 * replicants look the prepare up to decide; do the same */
static int dist_commit_udp_acked(DB_ENV *dbenv, void *data)
{
    __txn_dist_commit_args *commit = NULL;
    __txn_dist_prepare_args *prepare = NULL;
    DB_LOGC *logc = NULL;
    DBT rec = {0};
    u_int32_t rectype;
    int acked = -1;
    if (__txn_dist_commit_read(dbenv, data, &commit) == 0 && dbenv->log_cursor(dbenv, &logc, 0) == 0 &&
        logc->get(logc, &commit->prev_lsn, &rec, DB_SET) == 0) {
        LOGCOPY_32(&rectype, rec.data);
        normalize_rectype(&rectype);
        if ((rectype == DB___txn_dist_prepare || rectype == DB___txn_dist_prepare_endianize) &&
            __txn_dist_prepare_read(dbenv, rec.data, &prepare) == 0)
            acked = !(prepare->lflags & DB_TXN_SCHEMA_LOCK);
    }
    if (logc)
        logc->close(logc, 0);
    if (prepare)
        __os_free(dbenv, prepare);
    if (commit)
        __os_free(dbenv, commit);
    return acked;
}

/* Whether replicants ack this commit record over udp, as decided by the
 * early-ack check in __rep_process_txn: yes, unless it is an earlier step of a
 * multi-step transaction or holds the schema lock.  That check also acks a
 * permanent commit whose message asks for an ack (DB_LOG_REP_ACK), but the flag
 * travels in the message header, and a physical replicant re-sends its source's
 * records without it.  Assumes the default early ack; with other ack settings
 * replicants ack more, so waits are only undercounted.  Only waits on acked
 * commits count toward udp ack misses; a record that can't be read is not
 * counted. */
static int udp_acked_commit(DB_ENV *dbenv, u_int32_t rectype, void *data)
{
    int acked = 1;
    if (rectype == DB___txn_dist_commit) {
        acked = dist_commit_udp_acked(dbenv, data);
    } else if (rectype == DB___txn_regop_rowlocks || rectype == DB___txn_regop_rowlocks_endianize) {
        __txn_regop_rowlocks_args *args = NULL;
        acked = -1;
        if (__txn_regop_rowlocks_read(dbenv, data, &args) == 0) {
            acked = (args->lflags & DB_TXN_LOGICAL_COMMIT) && !(args->lflags & DB_TXN_SCHEMA_LOCK);
            __os_free(dbenv, args);
        }
    }
    if (acked < 0) {
        logmsg(LOGMSG_ERROR, "%s: could not read commit record type %u, not counting its wait toward udp acks\n",
               __func__, rectype);
        acked = 0;
    }
    return acked;
}

/* Commits the source flagged TXN_COMMIT_F_SC_SKIP_MAP (schema-change rebuild writes) don't need cluster acks */
int physrep_commit_skips_map(bdb_state_type *bdb_state, void *data)
{
    DB_ENV *dbenv = bdb_state->dbenv;
    u_int32_t rectype, opcode;

    LOGCOPY_32(&rectype, data);
    normalize_rectype(&rectype);
    switch (rectype) {
    case DB___txn_regop: {
        __txn_regop_args *argp;
        if (__txn_regop_read(dbenv, data, &argp) != 0)
            return 0;
        opcode = argp->opcode;
        free(argp);
        break;
    }
    case DB___txn_regop_gen:
    case DB___txn_regop_gen_endianize: {
        __txn_regop_gen_args *argp;
        if (__txn_regop_gen_read(dbenv, data, &argp) != 0)
            return 0;
        opcode = argp->opcode;
        free(argp);
        break;
    }
    case DB___txn_regop_rowlocks:
    case DB___txn_regop_rowlocks_endianize: {
        __txn_regop_rowlocks_args *argp;
        if (__txn_regop_rowlocks_read(dbenv, data, &argp) != 0)
            return 0;
        opcode = argp->opcode;
        free(argp);
        break;
    }
    default:
        return 0;
    }
    return TXN_COMMIT_SKIPS_MAP(opcode);
}

int physrep_bdb_wait_for_seqnum(bdb_state_type *bdb_state, DB_LSN *lsn, void *data) {
    u_int32_t rectype;

    LOGCOPY_32(&rectype, data);
    normalize_rectype(&rectype);
    if (!matchable_log_type(bdb_state->dbenv, rectype)) {
        return 0;
    }

    /* Standalone physrep has no peers to wait on; skip the durable-lsn bookkeeping in done_wait */
    const char *hosts[REPMAX];
    if (net_get_all_commissioned_nodes(bdb_state->repinfo->netinfo, hosts) == 0) {
        return 0;
    }

    seqnum_type seqnum = {0};
    seqnum.lsn.file = lsn->file;
    seqnum.lsn.offset = lsn->offset;
    bdb_state->dbenv->get_rep_gen(bdb_state->dbenv, &seqnum.generation);
    // seqnum.issue_time = ?
    // seqnum.lease_ms = ?
    // seqnum.commit_generation = ?

    if (udp_acked_commit(bdb_state->dbenv, rectype, data))
        return bdb_wait_for_seqnum_from_all(bdb_state, (seqnum_type *)&seqnum);
    return bdb_wait_for_seqnum_from_all_no_udp_count(bdb_state, (seqnum_type *)&seqnum);
}

/* physrep logic to ignore replication traffic for some tables */
static hash_t *table_hash = NULL;
static pthread_mutex_t ignore_lk = PTHREAD_MUTEX_INITIALIZER;

static hash_t *ignore_table_hash()
{
    if (table_hash == NULL) {
        table_hash = hash_init_str(0);
    }
    return table_hash;
}

int physrep_add_ignore_table(char *tablename)
{
    Pthread_mutex_lock(&ignore_lk);
    hash_t *th = ignore_table_hash();
    if (hash_find(th, tablename) == NULL) {
        hash_add(th, tablename);
    } else {
        free(tablename);
    }
    Pthread_mutex_unlock(&ignore_lk);
    return 0;
}

int physrep_ignore_table(const char *tablename)
{
    int ret = 0;
    Pthread_mutex_lock(&ignore_lk);
    hash_t *th = ignore_table_hash();
    if (hash_find(th, tablename) != NULL) {
        ret = 1;
    }
    Pthread_mutex_unlock(&ignore_lk);
    return ret;
}

static int physrep_print_table(void *obj, void *arg)
{
    char *table = (char *)obj;
    physrep_logmsg(LOGMSG_INFO, "%s\n", table);
    return 0;
}

int physrep_list_ignored_tables(void)
{
    Pthread_mutex_lock(&ignore_lk);
    hash_t *th = ignore_table_hash();
    hash_for(th, physrep_print_table, NULL);
    Pthread_mutex_unlock(&ignore_lk);
    return 0;
}

int physrep_ignore_table_count()
{
    int count = 0;
    Pthread_mutex_lock(&ignore_lk);
    hash_t *th = ignore_table_hash();
    hash_info(th, NULL, NULL, NULL, NULL, &count, NULL, NULL);
    Pthread_mutex_unlock(&ignore_lk);
    return count;
}

int physrep_ignore_btree(const char *filename)
{
    return should_ignore_btree(filename, physrep_ignore_table, gbl_physrep_ignore_queues,
                               gbl_physrep_ignore_legacy_queues, 1);
}
