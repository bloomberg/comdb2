/*
   Copyright 2017 Bloomberg Finance L.P.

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

#include <assert.h>
#include <ctype.h>
#include <errno.h>
#include <sys/resource.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include "comdb2.h"
#include "tunables.h"
#include "logmsg.h"
#include "util.h"
#include "analyze.h"
#include "intern_strings.h"
#include "portmuxapi.h"
#include "config.h"
#include "net.h"
#include "sql.h"
#include "sql_stmt_cache.h"
#include "sc_rename_table.h"
#include <disttxn.h>
#include "views.h"

/* Maximum allowable size of the value of tunable. */
#define MAX_TUNABLE_VALUE_SIZE 512

/* Separator for composite tunable components. */
#define COMPOSITE_TUNABLE_SEP '.'

extern int gbl_sleep_5s_after_caching_table_versions;
extern int gbl_tablesizes_include_timepartitions;
extern int gbl_transactional_drop_plus_rename;
extern int gbl_bulk_import_validation_werror;
extern int gbl_debug_sleep_during_bulk_import;
extern int gbl_enable_bulk_import;
extern int gbl_enable_bulk_import_different_tables;
extern int gbl_debug_stall_in_oplog_seed;
extern int gbl_waitalive_iterations;
extern int gbl_allow_anon_id_for_spmux;
extern int gbl_allow_lua_print;
extern int gbl_allow_pragma;
extern int gbl_allow_shard_truncate;
extern int gbl_archive_on_init;
extern int gbl_pmux_route_enabled;
extern int gbl_allow_user_schema;
extern int gbl_test_badwrite_intvl;
extern int gbl_broken_max_rec_sz;
extern int gbl_broken_num_parser;
extern int gbl_crc32c;
extern int gbl_decom;
extern int gbl_disable_rowlocks;
extern int gbl_disable_rowlocks_logging;
extern int gbl_disable_sql_table_replacement;
extern int gbl_serializable;
extern int gbl_stack_at_lock_get;
extern int gbl_stack_at_page_read;
extern int gbl_stack_at_page_write;
extern int gbl_stack_at_lock_handle;
extern int gbl_stack_at_write_lock;
extern int gbl_stack_at_lock_gen_increment;
extern int gbl_disable_skip_rows;
extern int gbl_enable_berkdb_retry_deadlock_bias;
extern int gbl_enable_cache_internal_nodes;
extern int gbl_partial_indexes;
extern int gbl_fail_to_create_default_cons;
extern int gbl_force_writesql;
extern int gbl_logmsg_epochms;

extern int gbl_2pc;
char *gbl_allowed_coordinators;
extern int gbl_all_waitdie;
extern int gbl_debug_disable_waitdie_deadlock_detection;
extern int gbl_coordinator_sync_on_commit;
extern int gbl_coordinator_wait_propagate;
extern int gbl_coordinator_block_until_durable;
extern int gbl_disttxn_random_retry_poll;
extern int gbl_verify_retry_backoff_ms;
extern int gbl_verify_retry_count_before_backoff;
extern int gbl_disttxn_handle_cache;
extern int gbl_disttxn_handle_linger_time;
extern int gbl_disttxn_async_messages;
extern int gbl_debug_sleep_before_dispatch;
extern int gbl_debug_sleep_in_sqlsession_rc;
extern int gbl_debug_sleep_after_commitrc_timeout;
extern int gbl_debug_exit_participant_after_prepare;
extern int gbl_debug_exit_coordinator_before_commit;
extern int gbl_debug_exit_coordinator_after_commit;
extern int gbl_debug_coordinator_dispatch_failure;
extern int gbl_debug_sleep_coordinator_before_commit;
extern int gbl_debug_sleep_on_set_read_only;
extern int gbl_debug_wait_on_verify_off;
extern int gbl_debug_disttxn_trace;
extern int gbl_debug_locked_internal_sql_delay_ms;
extern int gbl_debug_fail_push_write_on_replay;
extern int gbl_debug_fail_push_write_on_replay_rc;
extern int gbl_debug_fail_push_write_start;
extern int gbl_debug_log_body_read_eof_file;
extern int gbl_debug_log_body_read_eof_offset;
extern int gbl_debug_dist_ddl_sleep_before_mark_ms;
extern int gbl_debug_ddl_stmt_sleep_ms;
extern int gbl_sparse_lockerid_map;
extern int gbl_early;
extern int gbl_exit_alarm_sec;
extern int gbl_fdb_default_ver;
extern int gbl_fdb_track;
extern int gbl_fdb_track_hints;
extern int gbl_fdb_set_cursor_hint_by_from_position;
extern int gbl_fdb_watchdog_secs;
extern int gbl_fdb_watchdog_latency_secs;
extern int gbl_fdb_watchdog_debug;
extern int gbl_fdb_add_stat_delay_ms;
extern int gbl_fdb_watchdog_alerts;
extern int gbl_forbid_ulonglong;
extern int gbl_fdb_resolve_local;
extern char *gbl_fdb_resolve_tier;
extern int gbl_fdb_class_override_spew_limit;
extern int gbl_fdb_push_redirect_foreign;
extern int gbl_fdb_push_remote;
extern int gbl_fdb_push_remote_write;
extern int gbl_fdb_remsql_cdb2api;
extern int gbl_goslow;
extern int gbl_heartbeat_send;
extern int gbl_keycompr;
extern int gbl_llmeta_pagesize;
extern int gbl_largepages;
extern int gbl_loghist;
extern int gbl_loghist_verbose;
extern int gbl_master_retry_poll_ms;
extern int gbl_debug_blkseq_race;
extern int gbl_debug_stat4dump_loop;
extern int gbl_master_swing_osql_verbose;
extern int gbl_master_swing_sock_restart_sleep;
extern int gbl_max_key_size_new;
extern int gbl_max_lua_instructions;
extern int gbl_max_lua_source_len;
extern int gbl_max_sqlcache;
extern int __gbl_max_mpalloc_sleeptime;
extern int gbl_mem_nice;
extern int gbl_notimeouts;
extern int gbl_watchdog_disable_at_start;
extern int gbl_osql_verify_retries_max;
extern int gbl_dump_history_on_too_many_verify_errors;
extern int gbl_page_latches;
extern int gbl_rcache_test_delay_us;
extern int gbl_pb_connectmsg;
extern int gbl_debug_net_rd_max_kb;
extern int gbl_debug_net_resume_read_delay_ms;
extern int gbl_debug_pmux_reg_eagain;
extern int gbl_prefault_udp;
extern int gbl_print_syntax_err;
extern int gbl_lclpooled_buffers;
extern int gbl_reallyearly;
extern int gbl_endianize_locklist;
extern int gbl_debug_lock_get_list_copy_compare;
extern int gbl_rep_mon_threshold;
extern int gbl_repdebug;
extern int gbl_replicant_latches;
extern int gbl_return_long_column_names;
extern int gbl_round_robin_stripes;
extern int skip_clear_queue_extents;
extern int gbl_rep_skip_recovery;
extern int gbl_retrieve_gen_from_ckp;
extern int gbl_emit_gen_commits;
extern int gbl_debug_sleep_before_committed_lsn;
extern int gbl_debug_sleep_before_sc_redo_add;
extern int gbl_debug_sleep_in_reload_schemas;
extern int gbl_recovery_ckp;
extern int gbl_reproduce_ckp_bug;
extern int gbl_sample_queries;
extern int gbl_sample_queries_max_queries;
extern int gbl_slow_rep_process_txn_freq;
extern int gbl_slow_rep_process_txn_minms;
extern int gbl_slow_rep_process_txn_maxms;
extern int gbl_sqlite_sorter_mem;
extern int gbl_sqlite_use_temptable_for_rowset;
extern int gbl_allow_bplog_restarts;
extern int gbl_not_durable_retries;
extern int gbl_sqlite_stat4_scan;
extern int gbl_test_blob_race;
extern int gbl_test_trigger_deadlock;
extern int gbl_test_file_version_deadlock;
extern int gbl_llmeta_deadlock_poll;
extern int gbl_test_scindex_deadlock;
extern int gbl_test_sc_resume_race;
extern int gbl_debug_sc_allow_oversized_index;
extern int gbl_warn_on_check_violation;
extern int gbl_err_on_check_violation;
extern int gbl_test_sc_delay_after_unset_running;
extern int gbl_views_cron_restart_wait_secs;
extern int gbl_test_views_lk_hold_ms;
extern int gbl_test_emit_race_delay;
extern int gbl_track_weighted_queue_metrics_separately;
extern int gbl_typessql;
extern int gbl_typessql_records_max;
extern int gbl_berkdb_track_locks;
extern int gbl_db_lock_maxid_override;
extern int gbl_udp;
extern int gbl_update_delete_limit;
extern int gbl_updategenids;
extern int gbl_use_node_pri;
extern int gbl_watchdog_watch_threshold;
extern int portmux_port;
extern int g_osql_max_trans;
extern int gbl_osql_max_throttle_sec;
extern int gbl_osql_random_restart;
extern int gbl_toblock_random_deadlock_trans;
extern int gbl_toblock_random_verify_error;
extern int diffstat_thresh;
extern int reqltruncate;
extern int analyze_max_comp_threads;
extern int analyze_max_table_threads;
extern int gbl_always_reload_analyze;
extern int gbl_block_set_commit_genid_trace;
extern int gbl_random_prepare_commit;
extern int gbl_all_prepare_commit;
extern int gbl_all_prepare_abort;
extern int gbl_all_prepare_leak;
extern int gbl_flush_on_prepare;
extern int gbl_debug_sleep_before_prepare;
extern int gbl_debug_sleep_on_new_commit_gen;
static char *gbl_debug_default_string_update = "debug_default_string_update_value";
extern int gbl_wait_for_prepare_seqnum;
extern int gbl_flush_replicant_on_prepare;
extern int gbl_slow_rep_log_get_loop;
extern int gbl_abort_during_downgrade_if_scs_dont_stop;
extern int gbl_abort_on_unset_ha_flag;
extern int gbl_abort_on_unfound_txn;
extern int gbl_abort_on_ufid_mismatch;
extern int gbl_write_dummy_trace;
extern int gbl_abort_on_incorrect_upgrade;
extern int gbl_poll_in_pg_free_recover;
extern int gbl_print_deadlock_cycles;
extern int gbl_rep_badgen_trace;
extern char *gbl_rep_elect_test;
extern int gbl_dump_zero_coherency_timestamp;
extern int gbl_allow_incoherent_sql;
extern int gbl_rep_process_msg_print_rc;
extern int gbl_verbose_master_req;
extern int gbl_elect_master_req_ms;
extern int gbl_verbose_send_coherency_lease;
extern int gbl_reset_on_unelectable_cluster;
extern int gbl_rep_verify_always_grab_writelock;
extern int gbl_rep_verify_will_recover_trace;
extern int64_t gbl_warn_wr_logbytes_per_txn;
extern int64_t gbl_max_wr_logbytes_per_txn;
extern uint32_t gbl_written_rows_warn;
extern uint32_t gbl_max_wr_rows_per_txn;
extern uint32_t gbl_max_cascaded_rows_per_txn;
extern uint32_t gbl_max_time_per_txn_ms;
extern int gbl_force_serial_on_writelock;
extern int gbl_processor_thd_poll;
extern int gbl_time_rep_apply;
extern int gbl_incoherent_logput_window;
extern int gbl_dump_net_queue_on_partial_write;
extern int gbl_debug_partial_write;
extern int gbl_debug_sleep_on_verify;
extern int gbl_max_clientstats_cache;
extern int gbl_decoupled_logputs;
extern int gbl_sql_logfill;
extern int gbl_debug_sql_logfill;
extern int gbl_sql_logfill_stats;
extern int gbl_sql_logfill_dedicated_apply_thread;
extern int gbl_sql_logfill_lookahead_records;
extern int gbl_sql_logfill_next_timeout;
extern int gbl_sql_logfill_autodisable_threshold;
extern int gbl_sql_logfill_request_fail_autodisable_threshold;
extern int gbl_sql_logfill_auto_disabled;
extern int gbl_dedup_rep_all_reqs;
extern int gbl_apply_queue_memory;
extern int gbl_inmem_repdb;
extern int gbl_inmem_repdb_maxlog;
extern int gbl_inmem_repdb_memory;
extern int gbl_inmem_repdb_most_recent;
extern int gbl_periodic_rep_report;
extern int gbl_max_apply_dequeue;
extern int gbl_catchup_window_trace;
extern int gbl_early_ack_trace;
extern int gbl_commit_delay_timeout;
extern int gbl_commit_delay_copy_ms;
extern int gbl_test_commit_lsn_map;
extern int gbl_throttle_logput_trace;
extern int gbl_file_copier;
extern int gbl_fills_waitms;
extern int gbl_finish_fill_threshold;
extern int gbl_long_read_threshold;
extern int gbl_always_ack_fills;
extern int gbl_verbose_fills;
extern int gbl_getlock_latencyms;
extern int gbl_set_coherent_state_trace;
extern int gbl_coherency_sanctioned_only;
extern int gbl_incoherent_slow_inactive_timeout;
extern int gbl_max_incoherent_slow;
extern int gbl_dynamic_max_incoherent_slow;
extern int gbl_dynamic_max_incoherent_percent;
extern int gbl_force_incoherent;
extern int gbl_force_incoherent_master;
extern int gbl_ignore_coherency;
extern int gbl_skip_catchup_logic;
extern int gbl_debug_downgrade_cluster_at_open;
extern int gbl_forbid_incoherent_writes;
extern int gbl_durable_set_trace;
extern int gbl_set_seqnum_trace;
extern int gbl_enque_log_more;
extern int gbl_trace_repmore_reqs;
extern int gbl_verbose_repdups;
extern int gbl_apply_thread_pollms;
extern int gbl_warn_queue_latency_threshold;
extern int gbl_req_all_threshold;
extern int gbl_req_all_time_threshold;
extern int gbl_req_delay_count_threshold;
extern int gbl_dbreg_stack_on_null_txn;
extern int gbl_dbreg_abort_on_null_txn;
extern int gbl_debug_dbreg_lazy_id_sleep;
extern int gbl_simulate_dropping_request;
extern int gbl_max_logput_queue;
extern int gbl_blocking_enque;
extern int gbl_master_req_waitms;
extern int gbl_commit_delay_trace;
extern int gbl_elect_priority_bias;
extern int gbl_debug_elect_lose_round;
extern char *gbl_debug_net_drop_from;
extern int gbl_debug_net_drop_secs;
int debug_net_drop_from_update(void *context, void *value);
extern int gbl_debug_unsanctioned_elect;
extern int gbl_abort_on_reconstruct_failure;
extern int gbl_rand_elect_timeout;
extern uint32_t gbl_rand_elect_min_ms;
extern int gbl_rand_elect_max_ms;
extern int gbl_handle_buf_add_latency_ms;
extern int gbl_osql_send_startgen;
extern int gbl_osql_send_fingerprint;
extern int gbl_osql_send_clientinfo;
extern int gbl_log_fingerprint;
extern int gbl_log_clientinfo;
extern int gbl_create_default_user;
extern int gbl_allow_neg_column_size;
extern int gbl_client_heartbeat_ms;
extern int gbl_rep_wait_release_ms;
extern int gbl_debug_sleep_in_cursor_move;
extern int gbl_debug_trace_sorter_rewind;
extern int gbl_sort_release_check_interval;
extern int gbl_sort_release_probe_interval_us;
extern int gbl_debug_sleep_in_cursor_description;
extern int gbl_debug_sleep_before_fingerprint;
extern int gbl_recover_deadlock_sync_dta;
extern int gbl_pagelock_release_interval_ms;
extern int gbl_pagelock_release_max_wait_ms;
extern int gbl_pagelock_split_waiters;
extern int gbl_pagelock_probe_interval_us;
extern int gbl_debug_pagelock_release_trace;
extern int gbl_debug_recover_deadlock_skip_sync_dta;
extern int gbl_blob_cache_shrink;
extern int gbl_blob_cache_shrink_ratio;
extern int gbl_blob_cache_shrink_floor_kb;
extern int gbl_lock_instrumentation;
extern int gbl_lock_instrumentation_sample;
extern int gbl_rep_wait_core_ms;
extern int gbl_random_get_curtran_failures;
extern int gbl_txn_fop_noblock;
extern int gbl_debug_random_block_on_fop;
extern int gbl_random_thdpool_work_timeout;
extern int gbl_thdpool_queue_only;
extern int gbl_random_sql_work_delayed;
extern int gbl_random_sql_work_rejected;
extern int gbl_instrument_dblist;
extern int gbl_snapcur_ovfl_copy_sleep_ms;
extern int gbl_replicated_truncate_timeout;
extern int gbl_match_on_ckp;
extern int gbl_verbose_set_sc_in_progress;
extern int gbl_logdelete_lock_trace;
extern int gbl_log_delete_disabled_since;
extern int gbl_log_delete_disabled_warn_interval;
extern int gbl_debug_block_comdb2ar;
extern int gbl_debug_pause_delete_files;
extern int gbl_online_recovery;
extern int gbl_forbid_remote_admin;
extern int gbl_forbid_remote_repopnewlrl;
extern int gbl_abort_on_dta_lookup_error;
extern int gbl_debug_children_lock;
extern int gbl_serialize_reads_like_writes;
extern int gbl_long_log_truncation_warn_thresh_sec;
extern int gbl_long_log_truncation_abort_thresh_sec;
extern int gbl_snapshot_serial_verify_retry;
extern int gbl_snapcur_early_lock_release;
extern int gbl_use_current_lsn_for_non_snapshot;
extern int gbl_cache_flush_interval;
extern int gbl_load_cache_threads;
extern int gbl_load_cache_max_pages;
extern int gbl_dump_cache_max_pages;
extern int gbl_max_pages_per_cache_thread;
extern int gbl_memp_dump_cache_threshold;
extern int gbl_disable_ckp;
extern int gbl_abort_on_illegal_log_put;
extern int gbl_sc_close_txn;
extern int gbl_sc_current_version;
extern int gbl_create_dba_user;
extern int gbl_enforce_cluster_allow_list;
extern int gbl_lock_dba_user;
extern int gbl_dump_sql_on_repwait_sec;
extern int gbl_client_queued_slow_seconds;
extern int gbl_client_running_slow_seconds;
extern int gbl_client_abort_on_slow;
extern int gbl_max_trigger_threads;
extern int gbl_alternate_normalize;
extern int gbl_sc_logbytes_per_second;
extern int gbl_sc_commit_map_skip;
extern int gbl_sc_commit_map_checkpoint_timeout_ms;
extern int gbl_debug_sc_commit_map_checkpoint_hold;
extern int gbl_debug_sc_commit_map_checkpoint_fail;
extern int gbl_fingerprint_max_queries;
extern int gbl_query_plan_max_plans;
extern double gbl_query_plan_percentage;
extern int gbl_ufid_log;
extern int gbl_utxnid_log;
extern int gbl_snapshot_isolation;
extern int gbl_log_cksum_prev;
extern int gbl_log_cksum_prev_verify;
extern int gbl_debug_corrupt_cksum_prev;
extern int gbl_debug_corrupt_cksum_prev_queued;
extern int gbl_ufid_add_on_collect;
extern int gbl_collect_before_locking;
extern int gbl_rep_retry_keep_collected;
extern int gbl_rep_retry_backoff_after;
extern int gbl_rep_retry_backoff_base_us;
extern int gbl_rep_retry_backoff_max_us;
extern int gbl_rep_retry_trace;
extern int gbl_rep_exclusive_after_retries;
extern int gbl_rep_exclusive_after_ms;
extern int gbl_rep_exclusive_max_wait_ms;
extern unsigned gbl_ddlk;
extern int gbl_abort_on_missing_ufid;
extern int gbl_ufid_dbreg_test;
extern int gbl_debug_add_replication_latency;
extern int gbl_debug_ack_delay_ms;
extern int gbl_javasp_early_release;
extern int gbl_debug_drop_nth_rep_message;
extern int gbl_broadcast_newmaster;
extern int gbl_fdb_emulate_old;

extern long long sampling_threshold;

extern size_t gbl_lk_hash;
extern size_t gbl_lk_parts;
extern size_t gbl_lkr_hash;
extern size_t gbl_lkr_parts;

extern int _non_dedicated_subnet;

extern char *gbl_crypto;
extern char *gbl_spfile_name;
extern char *gbl_user_vers_spfile_name;
extern char *gbl_timepart_file_name;
extern char *gbl_machine_class;
extern int gbl_ref_sync_pollms;
extern int gbl_ref_sync_wait_txnlist;
extern int gbl_ref_sync_iterations;
extern int gbl_sc_pause_at_end;
extern int gbl_sc_is_at_end;
extern int gbl_max_password_cache_size;
extern int gbl_check_constraint_feature;
extern int gbl_verify_default_function;
extern int gbl_default_function_feature;
extern int gbl_on_del_set_null_feature;
extern int gbl_sequence_feature;
extern int gbl_reproduce_sequence_corruption;
extern int gbl_permissive_sequence_sc;
extern int gbl_view_feature;
extern int gbl_eventlog_fullhintsql;

extern int gbl_noleader_retry_duration_ms;
extern int gbl_noleader_retry_poll_ms;

extern char *gbl_iam_dbname;
extern char *gbl_iam_base_bri;
extern char *gbl_iam_metrics_namespace;
extern int gbl_uses_externalauth;

/* util/ctrace.c */
extern int nlogs;
extern unsigned long long rollat;

/* util/thread_util.c */
extern int thread_debug;
extern int dump_resources_on_thread_exit;

/* util/comdb2_walkback.c */
extern int gbl_walkback_enabled;
extern int gbl_warnthresh;

/* bdb/bdb_net.c */
extern int gbl_ack_trace;

/* bdb/bdblock.c */
extern int gbl_bdblock_debug;

extern int gbl_debug_aa;

/* bdb/os_namemangle_46.c */
extern int gbl_namemangle_loglevel;

/* berkdb/rep/rep_record.c */
extern int max_replication_trans_retries;

/* net/net.c */
extern int explicit_flush_trace;

/* bdb/file.c */
extern char *bdb_trans(const char infile[], char outfile[]);

/* bdb/genid.c */
unsigned long long get_genid(bdb_state_type *bdb_state, unsigned int dtafile);
void seed_genid48(bdb_state_type *bdb_state, uint64_t seed);
extern int set_pbkdf2_iterations(int val);

static char *gbl_name = NULL;
static int ctrace_gzip;
extern int gbl_reorder_socksql_no_deadlock;

int gbl_ddl_cascade_drop = 1;
extern int gbl_queuedb_genid_filename;
extern int gbl_queuedb_file_threshold;
extern int gbl_queuedb_file_interval;
extern int gbl_queuedb_timeout_sec;

extern int gbl_timeseries_metrics;
extern int gbl_metric_maxpoints;
extern int gbl_metric_maxage;
extern int gbl_abort_irregular_set_durable_lsn;
extern int gbl_legacy_defaults;
extern int gbl_legacy_schema;
extern int gbl_selectv_writelock_on_update;
extern int gbl_selectv_writelock;
extern int gbl_msgwaittime;
extern int gbl_scwaittime;

extern int gbl_reorder_idx_writes;
extern int gbl_rep_write_hints;
extern int gbl_osqlpf_bp_keys;
extern int gbl_osqlpf_skip_cached_ix;
extern int gbl_osqlpf_nolock_walk;
extern int gbl_osqlpf_async_io;
extern int bdb_prefetch_leaves_set(int on);
extern int bdb_prefetch_leaves_on(void);
extern int gbl_perform_full_clean_exit;
extern int gbl_clean_exit_on_sigterm;
extern int gbl_stack_string_refs;
extern int gbl_abort_on_dangling_stringrefs;
extern int gbl_abort_on_stalled_exit;
extern int gbl_abort_on_dirty_ireq_release;
extern int gbl_debug_alter_sequences_sleep;
extern int gbl_debug_poison_freed_schemas;
extern int gbl_debug_omit_dta_write;
extern int gbl_debug_omit_idx_write;
extern int gbl_debug_ix_addk_nomaster;
extern int gbl_debug_ix_addk_nomaster_skip;
extern int gbl_debug_omit_blob_write;
extern int gbl_tolerate_missing_keys_on_delete;
extern int gbl_debug_pack_fail_size;
extern int gbl_debug_skip_constraintscheck_on_insert;
extern int gbl_debug_pb_connectmsg_dbname_check;
extern int gbl_debug_pb_connectmsg_physrep_check;
extern int gbl_debug_pb_connectmsg_gibberish;
extern int gbl_debug_omit_zap_on_rebuild;
extern int gbl_debug_txn_sleep;
extern int gbl_instrument_consumer_lock;
extern int gbl_reject_mixed_ddl_dml;
extern int gbl_debug_create_master_entry;
extern int eventlog_nkeep;
extern int gbl_async_dist_commit;
extern int gbl_async_dist_commit_max_outstanding_trans;
extern int gbl_debug_systable_locks;
extern int gbl_assert_systable_locks;
extern int gbl_assert_no_schemalk_in_distributed_commit;
extern int gbl_replicant_poll_on_sc;
extern int gbl_track_curtran_gettran_locks;
extern int gbl_permit_small_sequences;
extern int gbl_debug_sleep_in_sql_tick;
extern int gbl_debug_sleep_in_analyze;
extern int gbl_debug_sleep_in_summarize;
extern int gbl_debug_sleep_in_trigger_info;
extern int gbl_replicant_retry_on_not_durable;
extern int gbl_debug_force_non_durable;
extern int gbl_debug_fail_commit_restart;
extern int gbl_debug_query_plan_no_curtran_sleep_ms;
extern int gbl_debug_sc_invalidate_ixschema_sleep_ms;
extern int gbl_ignore_final_non_durable_retry;
extern int gbl_enable_internal_sql_stmt_caching;
extern int gbl_longreq_log_freq_sec;
extern int gbl_disable_seekscan_optimization;
extern int gbl_temptable_recreate_size;
extern int gbl_pgcomp_dryrun;
extern int gbl_pgcomp_dbg_stdout;
extern int gbl_pgcomp_dbg_ctrace;
extern int gbl_warn_on_equiv_type_mismatch;
extern int gbl_warn_on_equiv_types;
extern int gbl_fdb_socket_timeout_ms;
extern int gbl_fdb_incoherence_percentage;
extern int gbl_fdb_io_error_retries;
extern int gbl_fdb_io_error_retries_phase_1;
extern int gbl_fdb_io_error_retries_phase_2_poll;
extern int gbl_fdb_auth_enabled;
extern int gbl_fdb_auth_error;
extern int gbl_debug_invalid_genid;
extern int gbl_debug_fail_verify_requeue;

/* Tranlog */
extern int gbl_tranlog_incoherent_timeout;
extern int gbl_tranlog_default_timeout;
extern int gbl_tranlog_maxpoll;

/* Physical replication */
extern int gbl_blocking_physrep;
extern int gbl_physrep_debug;
extern int gbl_physrep_lag_trace_secs;
extern int gbl_physrep_check_minlog_freq_sec;
extern int gbl_physrep_minlog_keepalive_age_sec;
extern int gbl_physrep_minlog_max_files;
extern int gbl_physrep_wait_cluster_acks;
extern int gbl_physrep_wait_cluster_acks_sc_every;
extern int gbl_physrep_exit_on_invalid_logstream;
extern int gbl_physrep_fanout;
extern int gbl_physrep_hung_replicant_check_freq_sec;
extern int gbl_physrep_hung_replicant_threshold;
extern int gbl_physrep_revconn_check_interval;
extern int gbl_physrep_fake_revconn_populate_error;
extern int gbl_physrep_fake_revconn_populate_error_once;
extern int gbl_debug_fake_rte_failure;
extern int gbl_physrep_update_registry_interval;
extern int gbl_physrep_i_am_metadb;
extern int gbl_physrep_keepalive_v2;
extern int gbl_physrep_keepalive_freq_sec;
extern int gbl_physrep_slow_replicant_check_freq_sec;
extern int gbl_physrep_max_candidates;
extern int gbl_physrep_reconnect_penalty;
extern int gbl_physrep_reconnect_interval;
extern int gbl_physrep_find_new_repl_db_timeout;
extern int gbl_physrep_shuffle_host_list;
extern int gbl_physrep_ignore_queues;
extern int gbl_physrep_ignore_legacy_queues;
extern int gbl_physrep_max_rollback;
extern int gbl_physrep_filter_by_class;
extern int gbl_physrep_pollms;
extern int gbl_physrep_verify_source_range;
extern int gbl_physrep_no_source_alarm_threshold;
extern int gbl_physrep_skip_noop_truncation;

/* source-name / host is from lrl */
extern char *gbl_physrep_source_dbname;
extern int gbl_physrep_source_dbnum;
extern int gbl_query_comdb2db_for_absent_physrep_source_dbnum;
extern char *gbl_physrep_source_host;

/* meta-name / host is from lrl */
extern char *gbl_physrep_metadb_name;
extern char *gbl_physrep_metadb_host;

/* repl-name / host is the active connection */
extern char *gbl_physrep_repl_name;
extern char *gbl_physrep_repl_host;

/* class-mach cache */
extern int gbl_class_machs_refresh;

/* Reversql connection/sql */
extern int gbl_revsql_allow_command_exec;
extern int gbl_revsql_debug;
extern int gbl_revsql_cdb2_debug;
extern int gbl_revsql_host_refresh_freq_sec;
extern int gbl_revsql_connect_freq_sec;
extern int gbl_revsql_force_rte;
extern int gbl_revsql_fake_connect_failure;
extern int gbl_connect_remote_rte;
extern int gbl_reverse_hosts_v2;
extern int gbl_admin_revsql;
extern int gbl_revconn_rdtimeout;

int gbl_debug_tmptbl_corrupt_mem;
int gbl_group_concat_mem_limit; /* 0 implies allow upto SQLITE_MAX_LENGTH,
                                   sqlite's limit */
int gbl_page_order_table_scan;
int gbl_old_column_names = 1;
int gbl_enable_sq_flattening_optimization = 1;
int gbl_mask_internal_tunables = 1;

size_t gbl_cached_output_buffer_max_bytes = 8 * 1024 * 1024; /* 8 MiB */
int gbl_sqlite_sorterpenalty = 5;
int gbl_file_permissions = 0660;

extern int gbl_net_maxconn;
extern int gbl_force_direct_io;
extern int gbl_seekscan_maxsteps;
extern int gbl_wal_osync;
extern uint64_t gbl_sc_headroom;

extern int gbl_unexpected_last_type_warn;
extern int gbl_unexpected_last_type_abort;
extern int gbl_pstack_self;

/* For fdb connections using cdb2api */
extern char *gbl_cdb2api_policy_override;

extern int gbl_timer_warn_interval;
extern int gbl_timer_pstack_threshold;
extern int gbl_timer_pstack_interval;

int gbl_incoherent_clnt_wait = 10;
int gbl_new_leader_duration = 3;
extern int gbl_transaction_grace_period;
extern int gbl_partition_sc_reorder;
extern int gbl_retro_tpt;
extern int gbl_retro_tpt_verbose;
extern int gbl_retro_tpt_start;
extern int gbl_debug_retro_resume_fail_shard;
extern int gbl_debug_sc_seed_read_error;
extern int gbl_debug_scabort_cancel_delay_ms;
extern int gbl_debug_skip_sc_list_delete_on_abort;
extern int gbl_debug_sleep_before_osql_ops_ms;
extern int gbl_test_sc_abort_before_downgrade_ms;
extern int gbl_test_sc_finalize_pause_ms;
extern int gbl_legacy_tpt;
extern int gbl_dohsql_joins;
extern int gbl_altersc_latency;
extern int gbl_altersc_delay_usec;
extern int gbl_altersc_latency_thr;
extern int gbl_altersc_sampling_sec;
extern int gbl_altersc_latency_inc;
extern int gbl_sc_history_max_rows;
extern int gbl_sc_status_max_rows;
extern int gbl_rep_process_warn_time;
extern int gbl_rep_process_pstack_time;
extern int gbl_sql_recover_time;
extern int gbl_legacy_requests_verbose;
extern int gbl_long_request_ms;
extern int gbl_nonodh_queue_scan_limit;
extern int gbl_sql_row_delay_msecs;
extern int gbl_thread_wait_sec;

int64_t gbl_driver_ulimit = 0;

int gbl_test_tunable_nozero = 1;
int gbl_test_tunable_int_limit = INT_MAX;
int gbl_test_tunable_int_signed_limit = INT_MAX;
int64_t gbl_test_tunable_int64_limit = INT64_MAX;
int64_t gbl_test_tunable_int64_signed_limit = INT64_MAX;

int gbl_always_request_log_req = 0;
int gbl_nudge_replication_when_idle = 100;

extern int gbl_new_connection_grace_ms;
extern int gbl_accept_headroom;
extern int gbl_db_track_open;
extern int gbl_clear_ufid_on_db_close;
extern int gbl_get_peer_fqdn;
extern int gbl_rep_verify_peer_hostname;
extern int gbl_rep_verify_peer_hostname_warn;
extern int gbl_hasql_require_snapshot;

int parse_int64(const char *value, int64_t *num);

/*
  =========================================================
  Value/Update/Verify functions for some tunables that need
  special treatment.
  =========================================================
*/

static void *init_with_compr_value(void *context)
{
    comdb2_tunable *tunable = (comdb2_tunable *)context;
    return (void *)bdb_algo2compr(*(int *)tunable->var);
}

static int init_with_compr_update(void *context, void *algo)
{
    gbl_init_with_compr = bdb_compr2algo((char *)algo);
    logmsg(LOGMSG_INFO, "New tables will be compressed: %s\n",
           bdb_algo2compr(gbl_init_with_compr));
    return 0;
}

static int init_with_compr_blobs_update(void *context, void *algo)
{
    gbl_init_with_compr_blobs = bdb_compr2algo((char *)algo);
    logmsg(LOGMSG_INFO, "Blobs in new tables will be compressed: %s\n",
           bdb_algo2compr(gbl_init_with_compr_blobs));
    return 0;
}

static int init_with_queue_compr_update(void *context, void *algo)
{
    gbl_init_with_queue_compr = bdb_compr2algo((char *)algo);
    logmsg(LOGMSG_INFO, "New queues will be compressed: %s\n",
           bdb_algo2compr(gbl_init_with_queue_compr));
    return 0;
}

static int init_with_rowlocks_update(void *context, void *unused)
{
    gbl_init_with_rowlocks = 1;
    return 0;
}

static int init_with_rowlocks_master_only_update(void *context, void *unused)
{
    gbl_init_with_rowlocks = 2;
    return 0;
}

/* A generic function to check if the specified number is >= 0 & <= 100. */
int percent_verify(void *unused, void *percent)
{
    if (*(int *)percent < 0 || *(int *)percent > 100) {
        logmsg(LOGMSG_ERROR,
               "Invalid value for tunable; should be in range [0, 100].\n");
        return 1;
    }
    return 0;
}

struct enable_sql_stmt_caching_st {
    const char *name;
    int code;
} enable_sql_stmt_caching_vals[] = {{"NONE", STMT_CACHE_NONE},
                                    {"PARAM", STMT_CACHE_PARAM},
                                    {"ALL", STMT_CACHE_ALL}};

static int enable_sql_stmt_caching_update(void *context, void *value)
{
    comdb2_tunable *tunable;
    char *tok;
    int st = 0;
    int ltok;
    int len;

    tunable = (comdb2_tunable *)context;
    if ((tunable->flags & EMPTY) != 0) {

        /* Backward compatibility */
        *(int *)tunable->var = STMT_CACHE_PARAM;

    } else {
        len = strlen(value);

        tok = segtok(value, len, &st, &ltok);

        for (int i = 0; i < (sizeof(enable_sql_stmt_caching_vals) /
                             sizeof(struct enable_sql_stmt_caching_st));
             i++) {
            if (tokcmp(tok, ltok, enable_sql_stmt_caching_vals[i].name) == 0) {
                *(int *)tunable->var = enable_sql_stmt_caching_vals[i].code;
                break;
            }
        }
    }

    return 0;
}

static void *enable_sql_stmt_caching_value(void *context)
{
    comdb2_tunable *tunable = (comdb2_tunable *)context;

    for (int i = 0; i < (sizeof(enable_sql_stmt_caching_vals) /
                         sizeof(struct enable_sql_stmt_caching_st));
         i++) {
        if (enable_sql_stmt_caching_vals[i].code == *(int *)tunable->var) {
            return (void *)enable_sql_stmt_caching_vals[i].name;
        }
    }
    return "unknown";
}

struct checkctags_st {
    const char *name;
    int code;
} checkctags_vals[] = {{"OFF", 0}, {"FULL", 1}, {"SOFT", 2}};

/* osqlpf_async_io: off or io_uring. Shows whether io_uring is in use: off where
 * it does not work (bdb_prefetch_leaves_set logs why), or after a failure
 * turned it off */
static int osqlpf_async_io_update(void *context, void *value)
{
    comdb2_tunable *tunable = (comdb2_tunable *)context;
    int st = 0, ltok, len = strlen(value), on;
    char *tok = segtok(value, len, &st, &ltok);

    if (tokcmp(tok, ltok, "io_uring") == 0)
        on = 1;
    else if (tokcmp(tok, ltok, "off") == 0)
        on = 0;
    else
        return 1;
    *(int *)tunable->var = bdb_prefetch_leaves_set(on);
    return 0;
}

static void *osqlpf_async_io_value(void *context)
{
    return bdb_prefetch_leaves_on() ? "io_uring" : "off";
}

static int checkctags_update(void *context, void *value)
{
    comdb2_tunable *tunable;
    char *tok;
    int st = 0;
    int ltok;
    int len;

    tunable = (comdb2_tunable *)context;
    len = strlen(value);

    tok = segtok(value, len, &st, &ltok);

    for (int i = 0;
         i < (sizeof(checkctags_vals) / sizeof(struct checkctags_st)); i++) {
        if (tokcmp(tok, ltok, checkctags_vals[i].name) == 0) {
            *(int *)tunable->var = checkctags_vals[i].code;
            return 0;
        }
    }
    return 1;
}

static void *checkctags_value(void *context)
{
    comdb2_tunable *tunable = (comdb2_tunable *)context;

    for (int i = 0;
         i < (sizeof(checkctags_vals) / sizeof(struct checkctags_st)); i++) {
        if (checkctags_vals[i].code == *(int *)tunable->var) {
            return (void *)checkctags_vals[i].name;
        }
    }
    return "unknown";
}

static void *next_genid_value(void *context)
{
    /*comdb2_tunable *tunable = (comdb2_tunable *)context;*/
    static char genid_str[64];
    unsigned long long flipgenid, genid = get_genid(thedb->bdb_env, 0);

    int *genptr = (int *)&genid, *flipptr = (int *)&flipgenid;

    flipptr[0] = htonl(genptr[1]);
    flipptr[1] = htonl(genptr[0]);

    snprintf(genid_str, sizeof(genid_str), "0x%016llx 0x%016llx %llu", genid,
             flipgenid, genid);

    return (void *)genid_str;
}

static int genid_seed_update(void *context, void *value)
{
    /*comdb2_tunable *tunable = (comdb2_tunable *)context;*/
    char *seedstr = (char *)value;
    unsigned long long seed;
    seed = strtoll(seedstr, 0, 16);
    seed_genid48(thedb->bdb_env, seed);
    return 0;
}

/*
  Enable client side retrys for n seconds. Keep blkseq's around
  for 2 * this time.
*/
static int retry_update(void *context, void *value)
{
    comdb2_tunable *tunable = (comdb2_tunable *)context;
    int val = *(int *)value;

    /*
      For now the proxy will treat the number 180 as meaning "this is
      old comdb2.tsk which defaults to 180 seconds", so we put in this
      HACK!!!! to get around that. Remove this hack when this build of
      comdb2.tsk is everywhere.
    */
    if (val == 180) {
        val = 181;
    }
    *(int *)tunable->var = val;
    return 0;
}

static int maxt_update(void *context, void *value)
{
    comdb2_tunable *tunable = (comdb2_tunable *)context;
    int val = *(int *)value;

    *(int *)tunable->var = val;

    if (gbl_maxwthreads > gbl_maxthreads) {
        logmsg(LOGMSG_INFO,
               "Reducing max number of writer threads in lrl to %d\n", val);
        gbl_maxwthreads = val;
    }

    return 0;
}

static int maxq_update(void *context, void *value)
{
    comdb2_tunable *tunable = (comdb2_tunable *)context;
    int val = *(int *)value;

    /* Can't be more than swapinit! */
    if ((val < 1) || (val > 1000)) {
        logmsg(LOGMSG_ERROR, "Invalid value for tunable '%s'\n", tunable->name);
        return 1;
    }

    *(int *)tunable->var = val;
    return 0;
}

static int file_update(void *context, void *value)
{
    comdb2_tunable *tunable = (comdb2_tunable *)context;
    int len = strlen((char *)value);
    int st = 0;
    int ltok;
    char *tok = segtok(value, len, &st, &ltok);
    char *file_tmp = tokdup(tok, ltok);

    free(*(char **)tunable->var);
    *(char **)tunable->var = getdbrelpath(file_tmp);
    free(file_tmp);

    return 0;
}

static int lk_verify(void *context, void *value)
{
    comdb2_tunable *tunable = (comdb2_tunable *)context;

    if ((*(int *)value <= 0) || (*(int *)value > 2048)) {
        logmsg(LOGMSG_ERROR, "Invalid value for '%s'. (range: 1-2048)\n",
               tunable->name);
        return 1;
    }
    return 0;
}

static int memnice_update(void *context, void *value)
{
    int nicerc;
    nicerc = comdb2ma_nice(*(int *)value);
    if (nicerc != 0) {
        logmsg(LOGMSG_ERROR, "Failed to change mem niceness: rc = %d\n",
               nicerc);
        return 1;
    }
    return 0;
}

int dtastripe_verify(void *context, void *stripes)
{
    int iStripes = *(int *)stripes;
    if ((iStripes < 1) || (iStripes > 16)) {
        return 1;
    }
    return 0;
}

static int maxretries_verify(void *context, void *value)
{
    if (*(int *)value < 2) {
        return 1;
    }
    return 0;
}

static int maxcolumns_verify(void *context, void *value)
{
    if (*(int *)value <= 0 || *(int *)value > MAXCOLUMNS) {
        return 1;
    }
    return 0;
}

static int loghist_update(void *context, void *value)
{
    comdb2_tunable *tunable = (comdb2_tunable *)context;

    if ((tunable->flags & EMPTY) != 0) {
        *(int *)tunable->var = 10000;
    } else {
        *(int *)tunable->var = *(int *)value;
    }

    return 0;
}

static int page_compact_target_ff_update(void *context, void *value)
{
    comdb2_tunable *tunable = (comdb2_tunable *)context;

    if ((tunable->flags & EMPTY) != 0) {
        *(double *)tunable->var = 0.693;
    } else {
        *(double *)tunable->var = *(double *)value / 100.0F;
    }
    return 0;
}

static int page_compact_thresh_ff_update(void *context, void *value)
{
    comdb2_tunable *tunable = (comdb2_tunable *)context;
    double val;

    if ((tunable->flags & EMPTY) != 0) {
        val = 0.346;
    } else {
        val = *(double *)value / 100.0F;
    }

    *(double *)tunable->var = val;
    return 0;
}

/* TODO(Nirbhay) : Test */
static int blob_mem_mb_update(void *context, void *value)
{
    comdb2_tunable *tunable = (comdb2_tunable *)context;
    int val = *(int *)value;

    if (val == -1) {
        *(int *)tunable->var = -1;
    } else {
        *(int *)tunable->var = (1 << 20) * val;
    }
    return 0;
}

/* TODO(Nirbhay) : Test */
static int blobmem_sz_thresh_kb_update(void *context, void *value)
{
    comdb2_tunable *tunable = (comdb2_tunable *)context;
    *(int *)tunable->var = 1024 * (*(int *)value);
    return 0;
}

static int broken_max_rec_sz_update(void *context, void *value)
{
    comdb2_tunable *tunable = (comdb2_tunable *)context;
    int val = *(int *)value;

    if (val >= 1024) {
        *(int *)tunable->var = 512;
    } else {
        *(int *)tunable->var = val;
    }
    logmsg(LOGMSG_INFO, "Allow db to start with max record size of %d\n",
           COMDB2_MAX_RECORD_SIZE + gbl_broken_max_rec_sz);
    return 0;
}

const char *deadlock_policy_str(u_int32_t policy);
int deadlock_policy_max();

static int deadlock_policy_override_update(void *context, void *value)
{
    comdb2_tunable *tunable = (comdb2_tunable *)context;
    int val = *(int *)value;

    if (val > deadlock_policy_max()) {
        return 1;
    }

    *(int *)tunable->var = val;
    logmsg(LOGMSG_INFO, "Set deadlock policy to %s\n",
           deadlock_policy_str(val));
    return 0;
}

extern void clean_exit_sigwrap(int signum);

static int update_clean_exit_on_sigterm(void *context, void *value) {
    int val = *(int *)value;
    if (val)
        signal(SIGTERM, clean_exit_sigwrap);
    else
        signal(SIGTERM, SIG_DFL);

    gbl_clean_exit_on_sigterm = val;

    return 0;
}

static int simulate_rowlock_deadlock_update(void *context, void *value)
{
    comdb2_tunable *tunable = (comdb2_tunable *)context;

    if (*(int *)value == 0) {
        logmsg(LOGMSG_INFO, "Disabling rowlock_deadlock simulator.\n");
    } else if (*(int *)value < 2) {
        logmsg(LOGMSG_ERROR, "Invalid rowlock_deadlock interval.\n");
        return 1;
    } else {
        logmsg(LOGMSG_INFO, "Will throw a rowlock deadlock every %d tries.\n",
               *(int *)value);
    }

    *(int *)tunable->var = *(int *)value;
    return 0;
}

static int log_delete_after_backup_update(void *context, void *unused)
{
    logmsg(LOGMSG_USER, "Will delete log files after backup\n");
    comdb2_tunable *tunable = (comdb2_tunable *)context;
    /* Epoch time of 1; so we won't delete any logfiles until after backup.
       NC: Copied old logic, not exactly sure what this means. */
    *(int *)tunable->var = 1;
    return 0;
}

static int log_delete_before_startup_update(void *context, void *unused)
{
    logmsg(LOGMSG_USER, "Will delete log files predating this startup\n");
    comdb2_tunable *tunable = (comdb2_tunable *)context;
    *(int *)tunable->var = (int)time(NULL);
    return 0;
}

static int log_delete_now_update(void *context, void *unused)
{
    logmsg(LOGMSG_USER, "Will delete log files as soon as possible\n");
    comdb2_tunable *tunable = (comdb2_tunable *)context;
    *(int *)tunable->var = 0;
    return 0;
}

static void *log_delete_disabled_secs_value(void *context)
{
    /* Per thread, so concurrent comdb2_tunables readers don't share it */
    static __thread int val;
    int since = gbl_log_delete_disabled_since;
    val = since ? comdb2_time_epoch() - since : 0;
    return &val;
}

/* There is no variable behind log_delete_disabled_secs, so setting it (from
   the lrl or env tunables, where READONLY isn't enforced) must fail here. */
static int log_delete_disabled_secs_update(void *context, void *value)
{
    logmsg(LOGMSG_ERROR, "log_delete_disabled_secs is read-only\n");
    return 1;
}

static int hostname_update(void *context, void *value)
{
    comdb2_tunable *tunable = (comdb2_tunable *)context;
    *(char **)tunable->var = intern((char *)value);
    return 0;
}

static int fdb_default_ver_update(void *context, void *value)
{
    comdb2_tunable *tunable = (comdb2_tunable *)context;
    int val = *(int*)value;
    if (fdb_default_ver_set(val))
        return -1;
    *(int*)tunable->var = val;
    return 0;
}

static int fdb_push_write_update(void *context, void *value)
{
    comdb2_tunable *tunable = (comdb2_tunable *)context;
    int val = *(int*)value;
    if (fdb_push_write_set(val))
        return -1;
    *(int*)tunable->var = val;
    return 0;
}

static int fdb_push_update(void *context, void *value)
{
    comdb2_tunable *tunable = (comdb2_tunable *)context;
    int val = *(int*)value;
    if (fdb_push_set(val))
        return -1;
    *(int*)tunable->var = val;
    return 0;
}

/* Forward declaration */
int ctrace_set_rollat(void *unused, void *value);

/* Return the value for sql_tranlevel_default. */
static void *sql_tranlevel_default_value(void *context)
{
    return tranlevel_tostr(gbl_sql_tranlevel_default);
}

static int sql_tranlevel_default_update(void *context, void *value)
{
    char *line;
    char *tok;
    int st = 0;
    int llen;
    int ltok;

    line = (char *)value;
    llen = strlen(line);

    tok = segtok(line, llen, &st, &ltok);
    if (tok == NULL) {
        logmsg(LOGMSG_USER, "expected transaction level\n");
        return 1;
    } else if (tokcmp(tok, ltok, "comdb2") == 0 ||
               tokcmp(tok, ltok, "block") == 0 ||
               tokcmp(tok, ltok, "prefer_blocksock") == 0) {
        return 0; /* nop */
    } else if (tokcmp(tok, ltok, "blocksock") == 0) {
        gbl_sql_tranlevel_default = TRANLEVEL_SOSQL;
    } else if (tokcmp(tok, ltok, "recom") == 0) {
        gbl_sql_tranlevel_default = TRANLEVEL_RECOM;
    } else if (tokcmp(tok, ltok, "snapshot") == 0) {
        gbl_sql_tranlevel_default = TRANLEVEL_SNAPISOL;
    } else if (tokcmp(tok, ltok, "serial") == 0) {
        gbl_sql_tranlevel_default = TRANLEVEL_SERIAL;
    } else {
        logmsg(LOGMSG_ERROR, "bad transaction level:%s\n", tok);
        return 1;
    }
    gbl_sql_tranlevel_preserved = gbl_sql_tranlevel_default;
    logmsg(LOGMSG_USER, "default transaction level:%s\n", tranlevel_tostr(gbl_sql_tranlevel_default));
    return 0;
}

static int pbkdf2_iterations_update(void *context, void *value)
{
    (void)context;
    return set_pbkdf2_iterations(*(int *)value);
}

static int page_order_table_scan_update(void *context, void *value)
{
    if ((*(int *)value) == 0) {
        gbl_page_order_table_scan = 0;
    } else {
        gbl_page_order_table_scan = 1;
    }
    bdb_attr_set(thedb->bdb_attr, BDB_ATTR_PAGE_ORDER_TABLESCAN,
                 gbl_page_order_table_scan);
    logmsg(LOGMSG_USER, "Page order table scan set to %s.\n",
           (gbl_page_order_table_scan) ? "on" : "off");
    return 0;
}

static int max_password_cache_size_update(void *context, void *value)
{
    int val = *(int *)value;
    destroy_password_cache();
    if (val <= 0) {
        gbl_max_password_cache_size = 0;
        return 0;
    }
    gbl_max_password_cache_size = val;
    init_password_cache();
    return 0;
}

static void *portmux_bind_path_get(void *dum)
{
    return get_portmux_bind_path();
}

static int portmux_bind_path_set(void *dum, void *path)
{
    return set_portmux_bind_path(path);
}

static int disttxn_allow_coordinator_set(void *context, void *value)
{
    comdb2_tunable *tunable = (comdb2_tunable *)context;
    int len = strlen(value);
    *(char **)tunable->var = process_allow_coordinator(value, len);
    return 0;
}

static int file_copier_update(void *context, void *value)
{
    comdb2_tunable *tunable = (comdb2_tunable *)context;
    *(char **)tunable->var = intern((char *)value);
    return 0;
}

static int iam_metrics_namespace_update(void *context, void *value)
{
    comdb2_tunable *tunable = (comdb2_tunable *)context;
    *(char **)tunable->var = intern((char *)value);
    return 0;
}

static int iam_base_bri_verify(void *context, void *value)
{
    if (gbl_iam_base_bri != NULL) {
        logmsg(LOGMSG_ERROR, "iam_base_bri is already set, cannot change at runtime\n");
        return 1;
    }
    if (gbl_ready && gbl_uses_externalauth) {
        logmsg(LOGMSG_ERROR, "iam_base_bri cannot be set while externalauth is enabled\n");
        return 1;
    }
    return 0;
}

static int iam_base_bri_update(void *context, void *value)
{
    comdb2_tunable *tunable = (comdb2_tunable *)context;
    *(char **)tunable->var = intern((char *)value);
    return 0;
}

static int externalauth_update(void *context, void *value)
{
    comdb2_tunable *tunable = (comdb2_tunable *)context;
    int val = *(int *)value;
    logmsg(LOGMSG_USER, "%s called with value %d\n", __func__, val);
    if (val && gbl_fullrecovery) {
        logmsg(LOGMSG_USER, "External authentication cannot be enabled during full recovery; "
                            "leaving it disabled\n");
        val = 0;
    }
    if (val) {
        logmsg(LOGMSG_USER, "External authentication enabled\n");
    } else {
        logmsg(LOGMSG_USER, "External authentication disabled\n");
    }
    *(int *)tunable->var = val;
    return 0;
}

static void *file_permissions_value(void *context)
{
    static char val[15];
    snprintf(val, sizeof(val), "0%o", gbl_file_permissions);
    return val;
}

static int file_permissions_update(void *context, void *value)
{
    char *in = (char*) value;
    long int val = strtol(in, NULL, 8);
    if (val == LONG_MAX || val == LONG_MIN) {
        return 1;
    }
    gbl_file_permissions = val;
    return 0;
}

/* Routines for the tunable system itself - tunable-specific
 * routines belong above */

static void tunable_tolower(char *str)
{
    char *tmp = str;
    while (*tmp) {
        *tmp = tolower(*tmp);
        tmp++;
    }
}

int set_driver_ulimit()
{
    const char * const ulimit = getenv("COMDB2_DRIVER_ULIMIT");
    if (ulimit) {
        const int rc = parse_int64(ulimit, &gbl_driver_ulimit);
        if (rc) {
            logmsg(LOGMSG_ERROR, "%s:%d Failed to set driver ulimit to %s\n",
                __FILE__, __LINE__, ulimit);
        }
        return rc;
    } else {
        gbl_driver_ulimit = 0;
        return 0;
    }
}

/*
  Initialize global tunables.

  @return
    0           Success
    1           Failure
*/
int init_gbl_tunables()
{
    /* Initialize dbenv::tunables. */
    if (!(gbl_tunables = calloc(1, sizeof(comdb2_tunables)))) {
        logmsg(LOGMSG_ERROR, "%s:%d Out-of-memory\n", __FILE__, __LINE__);
        return 1;
    }

    /* Initialize the tunables hash. */
    gbl_tunables->hash = hash_init_strcaseptr(offsetof(comdb2_tunable, name));
    hash_initsize(gbl_tunables->hash, 1024);
    logmsg(LOGMSG_DEBUG, "Global tunables hash initialized\n");

    Pthread_mutex_init(&gbl_tunables->mu, NULL);
    return 0;
}

/* Free memory acquired by tunable members. */
static inline int free_tunable(comdb2_tunable *tunable)
{
    if (tunable->destroy) tunable->destroy(tunable);
    hash_del(gbl_tunables->hash, tunable);
    free(tunable->name);
    return 0;
}

/* Reclaim memory acquired by global tunables. */
int free_gbl_tunables()
{
    if (gbl_tunables->hash) {
        hash_clear(gbl_tunables->hash);
        hash_free(gbl_tunables->hash);
        gbl_tunables->hash = NULL;
    }
    Pthread_mutex_destroy(&gbl_tunables->mu);
    free(gbl_tunables);
    gbl_tunables = NULL;
    return 0;
}

/*
  Register the tunable.

  @return
    0           Success
    1           Failure
*/
int register_tunable(comdb2_tunable *tunable)
{
    int already_exists = 0;
    comdb2_tunable *t;

    if ((!gbl_tunables) || (gbl_tunables->freeze == 1)) return 0;

    if (!tunable->name) {
        logmsg(LOGMSG_ERROR, "%s: Tunable must have a name.\n", __func__);
        goto err;
    }

    /*
      Check whether a tunable with the same name has already been
      registered.
    */
    if ((t = hash_find_readonly(gbl_tunables->hash, &tunable->name))) {
        /*
          Overwrite & reuse the existing slot.

          Berkdb tunables are registered during the creation of the main bdb
          environment (dbenv_open()). But, right before that, we also create
          blkseq db, which also tries to create env and thus (pre-)register
          same set of berkdb tunables. We tolerate this by simply overwriting
          them when creating the main bdb environment. The subsequent calls
          to db_env_create() has no effect here as gbl_tunables->freeze is set
          and we return above ignoring the request to (re-)register/overwrite
          same tunables all over again.

          (See bdb_open_int() & berkdb/env/env_attr.c)
        */
        already_exists = 1;
    } else if ((t = malloc(sizeof(comdb2_tunable))) == NULL ||
               (t->name = strdup(tunable->name)) == NULL)
        goto oom_err;

    /* Keep tunable names in lower case (to be consistent). */
    tunable_tolower(t->name);

    // Ensure the initial value for tunables without an update function
    // is heap-allocated so the default update handler can safely free() it.
    if ((tunable->type == TUNABLE_STRING || tunable->type == TUNABLE_RAW) && !tunable->update) {
        if (tunable->var && *(char **)tunable->var) {
            *((char **)tunable->var) = strdup(*(char **)tunable->var);
        }
    }

    t->descr = tunable->descr;

    if (tunable->type >= TUNABLE_INVALID) {
        logmsg(LOGMSG_ERROR, "%s: Tunable must have a valid type.\n", __func__);
        goto err;
    }
    t->type = tunable->type;
    if (!tunable->var && !tunable->value &&
        !(tunable->type == TUNABLE_COMPOSITE) &&
        ((tunable->flags & INTERNAL) == 0)) {
        logmsg(LOGMSG_ERROR,
               "%s: A non-composite/non-internal tunable with no var pointer "
               "set, must have its value function defined.\n",
               __func__);
        goto err;
    }
    t->var = tunable->var;

    t->flags = tunable->flags;
    t->value = tunable->value;
    t->verify = tunable->verify;
    t->update = tunable->update;
    t->destroy = tunable->destroy;

    if (!already_exists) {
        gbl_tunables->count++;
        /* Add the tunable to the hash. */
        hash_add(gbl_tunables->hash, t);
    }

    return 0;

err:
    logmsg(LOGMSG_ERROR, "%s: Failed to register tunable (%s).\n", __func__,
           (tunable->name) ? tunable->name : "????");
    return 1;

oom_err:
    logmsg(LOGMSG_FATAL, "%s: Out of memory\n", __func__);
    abort();
}

const char *tunable_type(comdb2_tunable_type type)
{
    switch (type) {
    case TUNABLE_INTEGER: return "INTEGER";
    case TUNABLE_INT64: return "INT64";
    case TUNABLE_DOUBLE: return "DOUBLE";
    case TUNABLE_BOOLEAN: return "BOOLEAN";
    case TUNABLE_STRING: return "STRING";
    case TUNABLE_ENUM: return "ENUM";
    case TUNABLE_COMPOSITE: return "COMPOSITE";
    case TUNABLE_RAW: return "RAW";
    default: assert(0);
    }
    return "???";
}

static int enable_bulk_import_different_tables_update(void *context, void *value)
{
    int val = *(int *)value;
    if (val) {
        gbl_enable_bulk_import = 1;
        gbl_enable_bulk_import_different_tables = 1;
    } else {
        gbl_enable_bulk_import_different_tables = 0;
    }
    return 0;
}

/* Register all db tunables. */
int register_db_tunables(struct dbenv *db)
{
#include "db_tunables.h"
    return 0;
}

/*
  Parse the given buffer for an int64 and store it at the specified
  location.

  @return
    0           Success
    1           Failure
*/
int parse_int64(const char *value, int64_t *num)
{
    char *endptr;

    errno = 0;

    long long parsed_longlong = strtoll(value, &endptr, 10);

    if (errno != 0) {
        logmsg(LOGMSG_DEBUG, "%s: Invalid value '%s'.\n", __func__, value);
        return 1;
    }

    if (value == endptr) {
        logmsg(LOGMSG_DEBUG, "%s: No value supplied.\n", __func__);
        return 1;
    }

    if (*endptr != '\0') {
        logmsg(LOGMSG_DEBUG, "%s: Couldn't fully parse the number.\n", __func__);
        return 1;
    }

    if (parsed_longlong > INT64_MAX || parsed_longlong < INT64_MIN) {
        logmsg(LOGMSG_DEBUG, "%s: Value '%s' not in range\n", __func__, value);
        return 1;
    }

    *num = parsed_longlong;

    return 0;
}

/*
  Parse the given buffer for an integer and store it at the specified
  location.

  @return
    0           Success
    1           Failure
*/
int parse_int(const char *value, int *num)
{
    int64_t parsed_int64;
    if (parse_int64(value, &parsed_int64)) {
        return 1;
    }

    if (parsed_int64 > INT_MAX || parsed_int64 < INT_MIN) {
        logmsg(LOGMSG_DEBUG, "%s: Value '%s' not in range\n", __func__, value);
        return 1;
    }

    *num = parsed_int64;

    return 0;
}

/*
  Parse the given buffer for a double and store it at the specified
  location.

  @return
    0           Success
    1           Failure
*/
int parse_double(const char *value, double *num)
{
    char *endptr;

    errno = 0;

    *num = strtod(value, &endptr);

    if (errno != 0) {
        logmsg(LOGMSG_DEBUG, "%s: Invalid value '%s'.\n", __func__, value);
        return 1;
    }

    if (value == endptr) {
        logmsg(LOGMSG_DEBUG, "%s: No value supplied.\n", __func__);
        return 1;
    }

    if (*endptr != '\0') {
        logmsg(LOGMSG_DEBUG,
               "%s: Couldn't fully parse the number.\n", __func__);
        return 1;
    }

    return 0;
}

/*
  Parse the given buffer for a boolean and store it at the specified
  location.

  @return
    0           Success
    1           Failure
*/
static int parse_bool(const char *value, int *num)
{
    int n;

    if (!(strncasecmp(value, "on", sizeof("on"))) ||
        !(strncasecmp(value, "yes", sizeof("yes")))) {
        *num = 1;
        return 0;
    }

    if (!(strncasecmp(value, "off", sizeof("off"))) ||
        !(strncasecmp(value, "no", sizeof("no")))) {
        *num = 0;
        return 0;
    }

    if (!(parse_int(value, &n)) && (n == 0 || n == 1)) {
        *num = n;
        return 0;
    }
    return 1;
}

/* Parse the next token and store it into a buffer. */
#define PARSE_TOKEN                                                            \
    tok = segtok((char *)value, value_len, &st, &ltok);                        \
    tokcpy0(tok, ltok, buf, MAX_TUNABLE_VALUE_SIZE);

/* Grab the next token and store it into a buffer. */
#define PARSE_RAW                                                              \
    tok = (char*)value;                                                        \
    ltok = strlen(tok) + 1;                                                    \
    tokcpy0(tok, ltok, buf, MAX_TUNABLE_VALUE_SIZE);


/* Use the custom verify function if one's provided. */
#define DO_VERIFY(t, value)                                                    \
    if (t->verify && t->verify(t, (void *)value)) {                            \
        logmsg(LOGMSG_ERROR, "Invalid argument for '%s'.\n", t->name);         \
        return TUNABLE_ERR_INVALID_VALUE; /* Verification failure. */          \
    }

/*
  Use the custom update function if one's provided. Note: Its tunable's
  update() function's responsibility to check for the trailing junk in
  the value.
*/
#define DO_UPDATE(t, value)                                                    \
    ret = t->update(t, (void *)value);                                         \
    if (ret) {                                                                 \
        logmsg(LOGMSG_ERROR, "Failed to update the value of tunable '%s'.\n",  \
               t->name);                                                       \
        return TUNABLE_ERR_INTERNAL;                                           \
    }

static int is_unsigned_tunable_int_range_ok(const comdb2_tunable * const t, const int64_t num)
{
    if (num < 0) {
        return 0;
    } else if ((t->flags & NOZERO) && (num == 0)) {
        return 0;
    } else {
        return 1;
    }
}

static int is_signed_tunable_int_range_ok(const comdb2_tunable * const t, const int64_t num)
{
    if ((t->flags & NOZERO) && (num <= 0)) {
        return 0;
    } else {
        return 1;
    }
}

static int parse_tunable_int64_value(const comdb2_tunable * const t,
    char buf[MAX_TUNABLE_VALUE_SIZE], int64_t * const num)
{
    if ((!(t->flags & SIGNED)) && (buf[0] == '-')) {
        logmsg(LOGMSG_ERROR, "Invalid negative value for '%s'.\n", t->name);
        return TUNABLE_ERR_INVALID_VALUE;
    }

    const int ret = parse_int64(buf, num);
    if (ret) {
        logmsg(LOGMSG_ERROR, "Invalid argument for '%s'.\n", t->name);
        return TUNABLE_ERR_INVALID_VALUE;
    }

    const int is_tunable_range_ok = (t->flags & SIGNED
        ? is_signed_tunable_int_range_ok(t, *num)
        : is_unsigned_tunable_int_range_ok(t, *num));

    if (!is_tunable_range_ok) {
        logmsg(LOGMSG_ERROR,
               "Bad range for '%s'.\n",
               t->name);
        return TUNABLE_ERR_INVALID_VALUE;
    }

    return 0;
}

static int parse_tunable_int_value(const comdb2_tunable * const t,
    char buf[MAX_TUNABLE_VALUE_SIZE], int * const num)
{
    if ((!(t->flags & SIGNED)) && (buf[0] == '-')) {
        logmsg(LOGMSG_ERROR, "Invalid negative value for '%s'.\n", t->name);
        return TUNABLE_ERR_INVALID_VALUE;
    }

    const int ret = parse_int(buf, num);
    if (ret) {
        logmsg(LOGMSG_ERROR, "Invalid argument for '%s'.\n", t->name);
        return TUNABLE_ERR_INVALID_VALUE;
    }

    const int is_tunable_range_ok = (t->flags & SIGNED
        ? is_signed_tunable_int_range_ok(t, *num)
        : is_unsigned_tunable_int_range_ok(t, *num));

    if (!is_tunable_range_ok) {
        logmsg(LOGMSG_ERROR,
               "Bad range for '%s'.\n",
               t->name);
        return TUNABLE_ERR_INVALID_VALUE;
    }

    return 0;
}

/*
  Update the tunable.

  @return
    0           Success
    >0          Failure
*/
static comdb2_tunable_err update_tunable(comdb2_tunable *t, const char *value)
{
    char *tok;
    char buf[MAX_TUNABLE_VALUE_SIZE];
    int ret;
    int ltok;
    int st = 0;
    int value_len = strlen(value);

    assert(t);

    switch (t->type) {
    case TUNABLE_INTEGER: {
        int num;

        if ((t->flags & EMPTY) == 0) {
            PARSE_TOKEN;
            ret = parse_tunable_int_value(t, buf, &num);
            if (ret) {
                logmsg(LOGMSG_ERROR, "%s: Failed to parse tunable\n", __func__);
                return ret;
            }
        } else {
            num = 1;
        }

        /* Inverse the value, if needed. */
        if ((t->flags & INVERSE_VALUE) != 0) {
            num = (num != 0) ? 0 : 1;
        }

        DO_VERIFY(t, &num);

        if (t->update) {
            DO_UPDATE(t, &num);
        } else {
            *(int *)t->var = num;
        }

        logmsg(LOGMSG_DEBUG, "Tunable '%s' set to %d\n", t->name, num);
        break;
    }
    case TUNABLE_INT64: {
        int64_t num;

        if ((t->flags & EMPTY) == 0) {
            PARSE_TOKEN;
            ret = parse_tunable_int64_value(t, buf, &num);
            if (ret) {
                logmsg(LOGMSG_ERROR, "%s: Failed to parse tunable\n", __func__);
                return ret;
            }
        } else {
            num = 1;
        }

        /* Inverse the value, if needed. */
        if ((t->flags & INVERSE_VALUE) != 0) {
            num = (num != 0) ? 0 : 1;
        }

        DO_VERIFY(t, &num);

        if (t->update) {
            DO_UPDATE(t, &num);
        } else {
            *(int64_t *)t->var = num;
        }

        logmsg(LOGMSG_DEBUG, "Tunable '%s' set to %" PRId64 "\n", t->name, num);
        break;
    }
    case TUNABLE_DOUBLE: {
        double num;
        PARSE_TOKEN;

        if ((ret = parse_double(buf, &num))) {
            logmsg(LOGMSG_ERROR, "Invalid argument for '%s'.\n", t->name);
            return TUNABLE_ERR_INVALID_VALUE;
        }

        /*
          Verify the validity of the specified argument. We perform this
          check for all DOUBLE types.
        */
        if ((t->flags & SIGNED) == 0) {
            if (((t->flags & NOZERO) != 0) && (num <= 0)) {
                logmsg(LOGMSG_ERROR,
                       "Invalid argument for '%s' (should be > 0).\n", t->name);
                return TUNABLE_ERR_INVALID_VALUE;
            } else if (num < 0) {
                logmsg(LOGMSG_ERROR,
                       "Invalid argument for '%s' (should be >= 0).\n",
                       t->name);
                return TUNABLE_ERR_INVALID_VALUE;
            }
        }

        /* Perform additional checking if defined. */
        DO_VERIFY(t, &num);

        if (t->update) {
            DO_UPDATE(t, &num);
        } else {
            *(double *)t->var = num;
        }

        logmsg(LOGMSG_DEBUG, "Tunable '%s' set to %f\n", t->name, num);
        break;
    }
    case TUNABLE_BOOLEAN: {
        int num;
        if ((t->flags & EMPTY) == 0) {
            PARSE_TOKEN;

            if ((ret = parse_bool(buf, &num))) {
                logmsg(LOGMSG_ERROR, "Invalid argument for '%s'.\n", t->name);
                return TUNABLE_ERR_INVALID_VALUE;
            }
        } else {
            num = 1;
        }

        /* Inverse the value, if needed. */
        if ((t->flags & INVERSE_VALUE) != 0) {
            num = (num != 0) ? 0 : 1;
        }

        /* Perform checking if defined. */
        DO_VERIFY(t, &num);

        if (t->update) {
            DO_UPDATE(t, &num);
        } else {
            *(int *)t->var = num;
        }

        logmsg(LOGMSG_DEBUG, "Tunable '%s' set to %s\n", t->name,
               (num) ? "ON" : "OFF");
        break;
    }
    case TUNABLE_STRING: /* fall through */
    case TUNABLE_RAW: {
        if (t->type == TUNABLE_RAW) {
            PARSE_RAW;
        } else {
            PARSE_TOKEN;
        }

        DO_VERIFY(t, buf);

        if (t->update) {
            DO_UPDATE(t, buf);
        } else {
            free(*(char **)t->var);
            *((char **)t->var) = strdup(buf);
        }

        logmsg(LOGMSG_DEBUG, "Tunable '%s' set to %s\n", t->name, value);
        break;
    }
    /* ENUM types must have at least value and update functions defined. */
    case TUNABLE_ENUM: {
        /* The following 2 must be set for ENUM tunables. */
        assert(t->update);
        assert(t->value);

        PARSE_TOKEN;
        DO_VERIFY(t, buf);
        DO_UPDATE(t, buf);
        logmsg(LOGMSG_DEBUG, "Tunable '%s' set to %s\n", t->name,
               (const char *)t->value(t));
        break;
    }
    default: assert(0);
    }

    /* Check/warn for unparsed/unexpected junk in the value. */
    tok = segtok((char *)value, value_len, &st, &ltok);
    if (ltok != 0) {
        logmsg(LOGMSG_WARN,
               "Found junk in the value supplied for tunable '%s'\n", t->name);
    }
    return TUNABLE_ERR_OK;
}

/*
  Update the tunable at runtime.

  @return
    0           Success
    >0          Failure
*/
comdb2_tunable_err handle_runtime_tunable(const char *name, const char *value)
{
    comdb2_tunable *t;
    comdb2_tunable_err ret;

    assert(gbl_tunables);

    if (!(t = hash_find_readonly(gbl_tunables->hash, &name))) {
        logmsg(LOGMSG_DEBUG, "Non-registered tunable '%s'.\n", name);
        return TUNABLE_ERR_INVALID_TUNABLE;
    }

    if (t->flags & READONLY) {
        logmsg(LOGMSG_DEBUG, "Attempt to update a READ-ONLY tunable '%s'.\n", name);
        return TUNABLE_ERR_READONLY;
    }

    Pthread_mutex_lock(&gbl_tunables->mu);
    ret = update_tunable(t, value);
    Pthread_mutex_unlock(&gbl_tunables->mu);

    return ret;
}

/*
  Update the tunable read from lrl file or updated at runtime via
  process_command().

  @return
    0           Success
    >0          Failure
*/

comdb2_tunable_err handle_lrl_tunable(char *name, int name_len, char *value,
                                      int value_len, int flags)
{
    comdb2_tunable *t;
    char buf[MAX_TUNABLE_VALUE_SIZE];
    char *tok;
    int st = 0;
    int ltok;
    int len;
    comdb2_tunable_err ret;

    assert(gbl_tunables);

    /* Avoid buffer overrun. */
    len = MIN(name_len, sizeof(buf) - 1);
    memcpy(buf, name, len);
    buf[len] = 0;
    tok = &buf[0];

    if (!(t = hash_find_readonly(gbl_tunables->hash, &tok))) {
        /* Do not warn in READEARLY phase. */
        if ((flags & READEARLY) == 0) {
            logmsg(LOGMSG_WARN, "Non-registered tunable '%s'.\n", tok);
        }
        return TUNABLE_ERR_INVALID_TUNABLE;
    }

    /* Bail out if we were asked to process READEARLY tunables only
     * but the matched tunable is non-READEARLY. */
    if ((flags & READEARLY) && ((t->flags & READEARLY) == 0)) {
        return TUNABLE_ERR_OK;
    }

    if ((flags & DYNAMIC) && ((t->flags & READONLY) != 0)) {
        logmsg(LOGMSG_ERROR, "Attempt to update a READ-ONLY tunable '%s'.\n",
               name);
        return TUNABLE_ERR_READONLY;
    }

    /* Check if we have a value specified after the name. */
    tok = segtok(value, value_len, &st, &ltok);
    if (ltok == 0) {
        /*
          No argument specified. Check if NOARG flag is
          set for the tunable, in which case its ok.
        */
        if (((t->flags & NOARG) != 0)
            && ((t->type == TUNABLE_INTEGER)
             || (t->type == TUNABLE_INT64)
             || (t->type == TUNABLE_BOOLEAN)
             || (t->type == TUNABLE_ENUM))) {
            /* Empty the buffer */
            buf[0] = '\0';
            /*
              Also set the EMPTY flags for lower functions
              to detect that no argument was supplied.
            */
            t->flags |= EMPTY;
        } else {
            logmsg(LOGMSG_ERROR,
                   "An argument must be specified for tunable '%s'\n", t->name);
            return TUNABLE_ERR_INVALID_VALUE; /* Error */
        }
    } else {
        /* Remove leading space(s). */
        char *val = value;
        int len = value_len;
        while (*val && isspace(*val)) {
            val++;
            len--;
        }

        /* Check whether its a composite tunable. */
        if (t->type == TUNABLE_COMPOSITE) {
            /* Prepare the name of the composite tunable. */
            buf[name_len] = COMPOSITE_TUNABLE_SEP;
            memcpy(buf + name_len + 1, tok, ltok);
            /* No need to null-terminate */

            /* Fix new value and its length */
            val = tok + ltok;
            len = len - ltok;
            while (*val && isspace(*val)) {
                val++;
                len--;
            }

            return handle_lrl_tunable(buf, name_len + ltok + 1, val, len,
                                      flags);
        }

        /* Safety check. */
        if (len > sizeof(buf)) {
            logmsg(LOGMSG_ERROR, "Line too long in the lrl file.\n");
            return TUNABLE_ERR_INVALID_VALUE;
        }

        /*
          Copy rest of the value in the buffer to be processed by
          update_tunable().
        */
        memcpy(buf, val, len);
        buf[len] = 0;
    }

    ret = update_tunable(t, buf);

    /* Reset the EMPTY flag. */
    t->flags &= ~EMPTY;

    return ret;
}

const char *tunable_error(comdb2_tunable_err code)
{
    switch (code) {
    case TUNABLE_ERR_INTERNAL: return "Internal error, check server log";
    case TUNABLE_ERR_INVALID_TUNABLE: return "Invalid tunable";
    case TUNABLE_ERR_INVALID_VALUE: return "Invalid tunable value";
    case TUNABLE_ERR_READONLY:
        return "Cannot modify READ-ONLY tunable at runtime";
    }
    return "????";
}
