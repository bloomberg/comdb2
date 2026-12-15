/*
   Copyright 2023 Bloomberg Finance L.P.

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

#include "phys_rep.h"
#include <cdb2api.h>
#include <cdb2api_int.h>
#include <stdio.h>
#include <stdlib.h>
#include <time.h>
#include <string.h>
#include <pthread.h>
#include <stdint.h>
#include <unistd.h>
#include <poll.h>

#include <bdb_int.h>
#include <bdbglue.h>
#include "phys_rep_lsn.h"
#include "dbinc/rep_types.h"

#include "comdb2.h"
#include "truncate_log.h"
#include "reversesql.h"
#include "reverse_conn.h"
#include <rtcpu.h>
#include <machclass.h>

#include <parse_lsn.h>
#include <logmsg.h>
#include <comdb2_atomic.h>

/* internal implementation */
typedef struct DB_Connection {
    char *hostname;
    char *dbname;
    uint32_t seed;
    int is_up; // was the db available for connection. Default non-zero if not
               // connected before
    time_t last_cnct;   // when was the last time we connected
    time_t last_failed; // when was the last time a connection failed
} DB_Connection;

#define physrep_logmsg(lvl, ...)                                               \
    do {                                                                       \
        logmsg(lvl, "physrep: " __VA_ARGS__);                                  \
    } while (0)

int gbl_physrep_debug = 0;
/* Seconds between 'lag' trace lines from the applying physrep; 0 disables */
int gbl_physrep_lag_trace_secs = 300;
/* Lag measured when we last applied a commit/checkpoint (now - its source timestamp), and where/when */
static int64_t lag_secs = -1;
static unsigned int lag_file, lag_offset;
static time_t lag_measured, lag_last_trace;
/* The leader waits for its cluster to ack each applied commit; costs a round trip per commit */
int gbl_physrep_wait_cluster_acks = 0;
/* With the wait on, schema-change rebuild commits wait on only every Nth (a master waits every num_record_converts) */
int gbl_physrep_wait_cluster_acks_sc_every = 100;
static int sc_commits_since_wait = 0;
int gbl_physrep_reconnect_interval = 3600; // force re-registration every hour
int gbl_physrep_reconnect_penalty = 0;
int gbl_blocking_physrep = 1;
int64_t gbl_physrep_metadb_sql_count = 0;
int gbl_physrep_fanout = 8;
int gbl_physrep_max_candidates = 6;
int gbl_physrep_max_pending_replicants = 10;
int gbl_deferred_phys_flag = 0;
int gbl_physrep_slow_replicant_check_freq_sec = 60;
int gbl_physrep_keepalive_freq_sec = 60;
/* Source-side log retention for downstream physreps */
int gbl_physrep_check_minlog_freq_sec = 600;      /* 0 disables */
int gbl_physrep_minlog_keepalive_age_sec = 21600; /* ignore physreps silent for longer */
int gbl_physrep_minlog_max_files = 0;             /* most files a physrep may hold back; 0 = no cap */
static unsigned int physrep_min_logfile;          /* oldest file a live physrep needs; 0 = none */
static time_t physrep_min_logfile_time;           /* when that bound was last confirmed */
static int physrep_minlog_refreshed;              /* first refresh attempted */
int gbl_physrep_hung_replicant_check_freq_sec = 60;
int gbl_physrep_hung_replicant_threshold = 60;
int gbl_physrep_revconn_check_interval = 60;
int gbl_physrep_find_new_repl_db_timeout = 60;
int gbl_physrep_update_registry_interval = 60;
int gbl_physrep_shuffle_host_list = 0;
int gbl_physrep_i_am_metadb = 0;
int gbl_physrep_filter_by_class = 1;
int gbl_started_physrep_threads = 0;

/* Verify a candidate source's live log range covers our LSN before committing
 * to it in find_new_repl_db(), instead of discovering non-coverage later via
 * the slow sentinel/truncation path. ON by default: no compatibility concerns --
 * it is a purely local decision, fails safe (proceeds on any probe error), and
 * the log-range query it runs against the source is already used by the existing
 * find_match_lsn()/truncation path, so every source already supports it. Needs
 * neither the firstfile column nor a uniform fleet. */
int gbl_physrep_verify_source_range = 1;

/* Observable "nobody can serve me" state + how many consecutive no-viable-source
 * registration cycles we tolerate before latching the flag and alarming. */
int gbl_physrep_no_viable_source = 0;
int gbl_physrep_no_source_alarm_threshold = 10;
static int physrep_no_source_streak = 0;

unsigned int gbl_deferred_phys_update;

char *gbl_physrep_source_dbname;
int gbl_physrep_source_dbnum;
int gbl_query_comdb2db_for_absent_physrep_source_dbnum = 1;
char *gbl_physrep_source_host;
char *gbl_physrep_metadb_name;
char *gbl_physrep_metadb_host;

struct metadb gbl_altmetadb[MAX_ALTERNATE_METADBS] = {0};
__thread int altmetadb_index[MAX_ALTERNATE_METADBS] = {0};
int gbl_altmetadb_count = 0;

char *gbl_physrep_repl_name = NULL;
char *gbl_physrep_repl_host = NULL;

static int repl_db_connected = 0;

static pthread_t physrep_worker_thread;
static pthread_t physrep_watcher_thread;

static volatile sig_atomic_t physrep_worker_running;
static volatile sig_atomic_t physrep_watcher_running;

static volatile sig_atomic_t stop_physrep_worker;
static volatile sig_atomic_t stop_physrep_watcher;

static DB_Connection **repl_dbs = NULL;
static size_t repl_dbs_sz;

reverse_conn_handle_tp *rev_conn_hndl = NULL;

static int last_register;
static int repl_db_connect_time;

enum {nodes_list_sz = REPMAX * (255 + 1) + 3};

static int add_replicant_host(char *hostname, char *dbname);
static void dump_replicant_hosts(void);
static void delete_replicant_host(DB_Connection *cnct);

extern struct dbenv *thedb;
extern int gbl_replicant_retry_on_not_durable;
extern char gbl_dbname[];

int sc_ready(void);
int is_commit(u_int32_t rectype);
int physrep_bdb_wait_for_seqnum(bdb_state_type *bdb_state, DB_LSN *lsn, void *data);
int physrep_commit_skips_map(bdb_state_type *bdb_state, void *data);

/* Physrep worker thread only: suppresses repeated seqnum-wait failures */
static int last_waitrc = 0;
static int failed_waits = 0;

static hash_t *physrep_fanout = NULL;
static pthread_mutex_t fanout_lk = PTHREAD_MUTEX_INITIALIZER;

struct fanout_override {
    char *dbname;
    int fanout;
};

void physrep_fanout_override(const char *dbname, int fanout)
{
    Pthread_mutex_lock(&fanout_lk);
    if (!physrep_fanout) {
        physrep_fanout = hash_init_strptr(offsetof(struct fanout_override, dbname));
    }
    struct fanout_override *fo = hash_find(physrep_fanout, &dbname);
    if (!fo) {
        fo = malloc(sizeof(struct fanout_override));
        fo->dbname = strdup(dbname);
        hash_add(physrep_fanout, fo);
    }
    fo->fanout = fanout;
    Pthread_mutex_unlock(&fanout_lk);
}

int physrep_fanout_get(const char *dbname)
{
    int fanout = gbl_physrep_fanout;
    Pthread_mutex_lock(&fanout_lk);
    if (physrep_fanout) {
        struct fanout_override *fo = hash_find(physrep_fanout, &dbname);
        if (fo) {
            fanout = fo->fanout;
        }
    }
    Pthread_mutex_unlock(&fanout_lk);
    return fanout;
}

static int physrep_fanout_print(void *obj, void *arg)
{
    struct fanout_override *fo = (struct fanout_override *)obj;
    physrep_logmsg(LOGMSG_USER, "dbname %s fanout %d\n", fo->dbname, fo->fanout);
    return 0;
}

void physrep_fanout_dump(void)
{
    Pthread_mutex_lock(&fanout_lk);
    if (physrep_fanout) {
        hash_for(physrep_fanout, physrep_fanout_print, NULL);
    } else {
        physrep_logmsg(LOGMSG_USER, "no fanout overrides\n");
    }
    Pthread_mutex_unlock(&fanout_lk);
}

void physrep_alt_metadb_print(void)
{
    physrep_logmsg(LOGMSG_USER, "Alternate metadb count: %d\n", gbl_altmetadb_count);
    for (int i = 0; i < gbl_altmetadb_count; ++i) {
        physrep_logmsg(LOGMSG_USER, "  metadb %d: dbname %s host %s\n", i,
                       gbl_altmetadb[i].dbname ? gbl_altmetadb[i].dbname : "NULL",
                       gbl_altmetadb[i].host ? gbl_altmetadb[i].host : "NULL");
    }
}

extern int get_num_cached_connections_for(const char *dbname);

void physrep_metadb_cached_connections(void)
{
    int total = 0;
    int count = 0;

    /* Check main metadb */
    if (gbl_physrep_metadb_name) {
        count = get_num_cached_connections_for(gbl_physrep_metadb_name);
        physrep_logmsg(LOGMSG_USER, "Cached connections to %s: %d\n", gbl_physrep_metadb_name, count);
        total += count;
    }

    /* Check alternate metadbs */
    for (int i = 0; i < gbl_altmetadb_count; i++) {
        if (gbl_altmetadb[i].dbname) {
            count = get_num_cached_connections_for(gbl_altmetadb[i].dbname);
            physrep_logmsg(LOGMSG_USER, "Cached connections to %s: %d\n", gbl_altmetadb[i].dbname, count);
            total += count;
        }
    }

    physrep_logmsg(LOGMSG_USER, "Total cached metadb connections: %d\n", total);
}

void cleanup_hosts()
{
    DB_Connection *cnct;

    for (int i = 0; i < repl_dbs_sz; i++) {
        cnct = repl_dbs[i];
        delete_replicant_host(cnct);
        repl_dbs[i] = NULL;
    }
    free(repl_dbs);
    repl_dbs = NULL;
    repl_dbs_sz = 0;
}

static void set_repl_db_connected(char *dbname, char *host)
{
    gbl_physrep_repl_name = dbname;
    gbl_physrep_repl_host = intern(host);
    repl_db_connected = 1;
    repl_db_connect_time = comdb2_time_epoch();
    physrep_logmsg(LOGMSG_USER, "Physical replicant is now replicating from %s@%s\n", dbname, host);
}

static void set_repl_db_disconnected()
{
    repl_db_connected = 0;
    gbl_physrep_repl_name = NULL;
    gbl_physrep_repl_host = NULL;
    physrep_logmsg(LOGMSG_USER, "Physical replicant has disconnected\n");
}

static void close_repl_connection(DB_Connection *cnct, cdb2_hndl_tp *repl_db,
                                  const char *func, int line)
{
    cnct->last_failed = time(NULL);
    cnct->is_up = 0;
    set_repl_db_disconnected();
    cdb2_close(repl_db);
    repl_db = NULL;
    if (rev_conn_hndl) {
        // Set the 'done' flag to signal 'reversesql' plugin to perform the
        // cleanup and return
        pthread_mutex_lock(&rev_conn_hndl->mu);
        rev_conn_hndl->done = 1;
        pthread_cond_signal(&rev_conn_hndl->cond);
        pthread_mutex_unlock(&rev_conn_hndl->mu);
        rev_conn_hndl = NULL;
    }
    if (gbl_physrep_debug) {
        physrep_logmsg(LOGMSG_USER, "%s:%d Handle closed (called from %s:%d)\n",
                       __func__, __LINE__, func, line);
    }
}

// Append the list of nodes in the local cluster to the specified buffer.
static int append_quoted_local_hosts(char *buf, int buf_len, const char *separator) {
    const char *nodes[REPMAX];
    bdb_state_type *bdb_state = gbl_bdb_state;
    int bytes_written = 0;

    int num_nodes = net_get_sanctioned_node_list(bdb_state->repinfo->netinfo, REPMAX, nodes);
    for (int i = 0; i < num_nodes; ++i) {
        bytes_written += snprintf(buf+bytes_written, buf_len-bytes_written,
                                  "%s'%s'", (i>0) ? separator : "", nodes[i]);
        if (bytes_written >= buf_len) {
            goto err;
        }
    }

err:
    return bytes_written;
}

/*
  Append the list of nodes in the source cluster to the specified buffer.
  This information would be used by the registrar to tell which source
  node(s) would the replicant be replicating off of.
*/
static int append_quoted_source_hosts(char *buf, int buf_len, int *rc) {
    int bytes_written = 0;

    // Source db plays the role of 'replication metadb', if latter is not
    // explicitly specified.
    assert (gbl_physrep_source_dbname);
    assert (gbl_physrep_source_host);

    *rc = 0;

    // If the source host is not a valid 'tier', we will just use the source host-list
    // specified in the lrl.
    if (!is_valid_mach_class(gbl_physrep_source_host)) {
        int count = 0;
        char *saveptr = NULL;
        char *hosts = gbl_physrep_source_host;

        char *host = strtok_r(hosts, ",", &saveptr);
        while (host != NULL)  {
            if (host[0] == '@') ++host;
            bytes_written += snprintf(buf+bytes_written, buf_len-bytes_written, "%s'%s'", (count == 0) ? "" : ", ", host);
            ++count;

            host = strtok_r(NULL, ",", &saveptr);
        }
        return bytes_written;
    }

    // The specified host is a valid tier. Retrieve the host list from comdb2db.

    cdb2_hndl_tp *comdb2db;
    const char *query = "select m.name from machines as m, clusters as c, databases as d"
                        "  where c.name=@dbname and c.cluster_name=@class and "
                        "        m.cluster=c.cluster_machs and d.name=@dbname";

    static char *comdb2dbclass = NULL;
    static char *comdb2dbname = NULL;

    if (!comdb2dbname) {
        cdb2_get_comdb2db(&comdb2dbname, &comdb2dbclass);
    }

    *rc = cdb2_open(&comdb2db, comdb2dbname, comdb2dbclass, CDB2_DISABLE_LOCAL_CACHE);
    if (*rc) {
        physrep_logmsg(LOGMSG_ERROR, "%s:%d Failed to connect to %s@%s (err: %s rc: %d)\n", __func__, __LINE__,
                       comdb2dbname, comdb2dbclass, cdb2_errstr(comdb2db), *rc);
        goto err;
    }

    *rc = cdb2_bind_param(comdb2db, "dbname", CDB2_CSTRING, gbl_physrep_source_dbname, strlen(gbl_physrep_source_dbname));
    if (*rc) {
        physrep_logmsg(LOGMSG_ERROR, "%s:%d Failed to bind dbname (rc: %d)\n", __func__, __LINE__, *rc);
        goto err;
    }

    *rc = cdb2_bind_param(comdb2db, "class", CDB2_CSTRING, gbl_physrep_source_host,
                          strlen(gbl_physrep_source_host));
    if (*rc) {
        physrep_logmsg(LOGMSG_ERROR, "%s:%d Failed to bind class (rc: %d)\n", __func__, __LINE__, *rc);
        goto err;
    }

    *rc = cdb2_run_statement(comdb2db, query);
    if (*rc) {
        physrep_logmsg(LOGMSG_ERROR, "%s:%d Failed to execute query against %s@%s (err: %s rc: %d)\n",
                       __func__, __LINE__, comdb2dbname, comdb2dbclass,
                       cdb2_errstr(comdb2db), *rc);
        goto err;
    }

    int count = 0;
    while ((*rc = cdb2_next_record(comdb2db)) == CDB2_OK) {
        const char *host = (const char *)cdb2_column_value(comdb2db, 0);
        bytes_written += snprintf(buf+bytes_written, buf_len-bytes_written, "%s'%s'", (count == 0) ? "" : ", ", host);
        ++count;
    }
    if (*rc == CDB2_OK_DONE)
        *rc = 0;

    cdb2_close(comdb2db);
    return bytes_written;

err:
    cdb2_close(comdb2db);
    return -1;
}

static int get_local_hndl(cdb2_hndl_tp **hndl) {
    int rc = cdb2_open(hndl, gbl_dbname, "local", CDB2_DISABLE_LOCAL_CACHE);
    if (rc != 0) {
        physrep_logmsg(LOGMSG_ERROR, "%s:%d Failed to connect to %s@%s (rc: %d)\n",
                       __func__, __LINE__, gbl_dbname, "local", rc);
        cdb2_close(*hndl);
    }
    if (gbl_physrep_debug) {
        physrep_logmsg(LOGMSG_USER, "%s:%d Returning handle for: %s@%s\n",
                       __func__, __LINE__, gbl_dbname, "local");
    }
    return rc;
}

int physrep_add_alternate_metadb(char *dbname, char *host)
{
    if (gbl_altmetadb_count >= MAX_ALTERNATE_METADBS) {
        physrep_logmsg(LOGMSG_ERROR, "%s:%d: Too many alternate metadbs specified (max: %d)\n", __func__, __LINE__,
                       MAX_ALTERNATE_METADBS);
        return 1;
    }
    gbl_altmetadb[gbl_altmetadb_count].dbname = dbname;
    gbl_altmetadb[gbl_altmetadb_count].host = host;
    Pthread_mutex_init(&gbl_altmetadb[gbl_altmetadb_count].lk, 0);
    gbl_altmetadb_count++;
    return 0;
}

static char **physrep_metadb_hosts = NULL;
static int physrep_metadb_host_count = 0;

static int get_metadb_handle_int(cdb2_hndl_tp **hndl, char *dbname, char *host, char ***hosts, int *host_count,
                                 int *host_index, pthread_mutex_t *lk)
{
    if (!is_valid_mach_class(host)) {
        char **host_list = NULL;

        Pthread_mutex_lock(lk);

        if (*hosts == NULL) {
            char *saveptr = NULL;
            char *hst = strtok_r(host, ",", &saveptr);

            *host_count = 0;

            while (hst != NULL)  {
                if (hst[0] == '@') ++hst;
                ++*host_count;
                host_list = realloc(host_list, sizeof(char *) * (*host_count));
                host_list[(*host_count) - 1] = strdup(hst);
                hst = strtok_r(NULL, ",", &saveptr);
            }
            (*hosts) = host_list;
        }

        int max_connect_attempts = 10 * (*host_count);
        for (int i = 0; i < max_connect_attempts; ++i) {
            if (db_is_exiting())
                break;
            char *direct_host = (*hosts)[*host_index];

            // Move to the next host for the next attempt
            *host_index = (*host_index + 1) % *host_count;

            int rc = cdb2_open(hndl, dbname, direct_host, CDB2_DIRECT_CPU | CDB2_DISABLE_LOCAL_CACHE);
            if (rc != 0) {
                physrep_logmsg(LOGMSG_ERROR, "%s:%d Failed to connect to %s@%s (rc: %d, attempt: %d)\n",
                               __func__, __LINE__, dbname, direct_host, rc, i+1);
                cdb2_close(*hndl);

                // Try to connect to other hosts in the list (if any)
                sleep(1);
                continue;
            }

            rc = cdb2_run_statement(*hndl, "select 1");
            if (rc != CDB2_OK) {
                physrep_logmsg(LOGMSG_ERROR, "%s:%d: Couldn't execute 'select 1' against %s@%s (rc: %d error: %s)\n",
                               __func__, __LINE__, dbname, direct_host, rc, cdb2_errstr(*hndl));

                // Try to connect to other hosts in the list (if any)
                sleep(1);
                continue;
            }
            while (cdb2_next_record(*hndl) == CDB2_OK) {}

            if (gbl_physrep_debug) {
                physrep_logmsg(LOGMSG_USER, "%s:%d Returning handle for: %s@%s\n",
                               __func__, __LINE__, dbname, direct_host);
            }
            pthread_mutex_unlock(lk);
            return 0;
        }
        physrep_logmsg(LOGMSG_ERROR, "%s:%d Failed to connect to any host in the list\n",
                       __func__, __LINE__);
        Pthread_mutex_unlock(lk);
        return 1;
    }

    int rc = cdb2_open(hndl, dbname, host, CDB2_DISABLE_LOCAL_CACHE);
    if (rc != 0) {
        physrep_logmsg(LOGMSG_ERROR, "%s:%d Failed to connect to %s@%s (rc: %d)\n",
                       __func__, __LINE__, dbname, host, rc);
        cdb2_close(*hndl);
        return rc;
    }

    if (gbl_physrep_debug) {
        physrep_logmsg(LOGMSG_USER, "%s:%d Returning handle for: %s@%s\n",
                       __func__, __LINE__, dbname, host);
    }
    return 0;
}

static int get_metadb_hndl(cdb2_hndl_tp **hndl)
{
    char *dbname = (gbl_physrep_metadb_name) ? gbl_physrep_metadb_name : gbl_physrep_source_dbname;
    char *host = (gbl_physrep_metadb_host) ? gbl_physrep_metadb_host : gbl_physrep_source_host;

    static pthread_mutex_t physrep_metadb_hosts_mu = PTHREAD_MUTEX_INITIALIZER;
    static __thread int current_physrep_metadb_host = 0;

    return get_metadb_handle_int(hndl, dbname, host, &physrep_metadb_hosts, &physrep_metadb_host_count,
                                 &current_physrep_metadb_host, &physrep_metadb_hosts_mu);
}

int get_alt_metadb_hndl(cdb2_hndl_tp **hndl, int index)
{
    if (index < 0 || index >= gbl_altmetadb_count) {
        physrep_logmsg(LOGMSG_ERROR, "%s:%d: No alternate metadbs specified!\n", __func__, __LINE__);
        return -1;
    }

    struct metadb *metadb = &gbl_altmetadb[index];

    return get_metadb_handle_int(hndl, metadb->dbname, metadb->host, &metadb->hosts, &metadb->host_count,
                                 &altmetadb_index[index], &metadb->lk);
}

int physrep_get_metadb_or_local_hndl(cdb2_hndl_tp **hndl) {
    return (gbl_physrep_metadb_name || gbl_physrep_source_dbname)
      ?  get_metadb_hndl(hndl) : get_local_hndl(hndl);
}

/* sys.physrep.update_registry refused the link: the source is downstream of us */
#define PHYSREP_REGISTRY_REFUSED_CYCLE -202

static int update_registry(cdb2_hndl_tp *repl_metadb, const char *remote_dbname, const char *remote_host)
{
    char cmd[120 + nodes_list_sz];
    int bytes_written = 0;
    int rc;

    char *buf = cmd;
    size_t buf_len = sizeof(cmd);

    bytes_written += snprintf(buf + bytes_written, buf_len - bytes_written,
                              "exec procedure sys.physrep.update_registry"
                              "('%s', '%s', '%s', '%s', \"",
                              gbl_dbname, gbl_myhostname, (remote_dbname) ? remote_dbname : "NULL",
                              (remote_host) ? remote_host : "NULL");
    if (bytes_written >= buf_len) {
        physrep_logmsg(LOGMSG_ERROR, "%s:%d Buffer is not long enough!\n", __func__, __LINE__);
        return 1;
    }

    bytes_written += append_quoted_local_hosts(buf + bytes_written, buf_len - bytes_written, " ");
    if (bytes_written >= buf_len) {
        physrep_logmsg(LOGMSG_ERROR, "%s:%d Buffer is not long enough!\n", __func__, __LINE__);
        return 1;
    }

    bytes_written += snprintf(buf + bytes_written, buf_len - bytes_written, "\")");
    if (bytes_written >= buf_len) {
        physrep_logmsg(LOGMSG_ERROR, "%s:%d Buffer is not long enough!\n", __func__, __LINE__);
        return 1;
    }

    if (gbl_physrep_debug) {
        physrep_logmsg(LOGMSG_USER, "%s:%d Executing: %s\n", __func__, __LINE__, cmd);
    }

    ATOMIC_ADD64(gbl_physrep_metadb_sql_count, 1);
    /* The SP's rcode can come back from either call */
    rc = cdb2_run_statement(repl_metadb, cmd);
    while (rc == CDB2_OK)
        rc = cdb2_next_record(repl_metadb);
    if (rc != CDB2_OK_DONE) {
        physrep_logmsg(LOGMSG_ERROR, "%s:%d sys.physrep.update_registry failed (rc: %d) %s\n", __func__, __LINE__, rc,
                       cdb2_errstr(repl_metadb));
        return rc;
    }
    return 0;
}

static int update_registry_periodic(const char *remote_dbname, const char *remote_host)
{
    cdb2_hndl_tp *repl_metadb = NULL;
    int rc;

    if (gbl_physrep_debug)
        logmsg(LOGMSG_USER, "%s: updating-registry %s/%s\n", __func__, remote_dbname, remote_host);

    if ((rc = physrep_get_metadb_or_local_hndl(&repl_metadb)) != 0) {
        return rc;
    }

    rc = update_registry(repl_metadb, remote_dbname, remote_host);

    cdb2_close(repl_metadb);
    return rc;
}

static int send_reset_nodes_int(cdb2_hndl_tp *hndl, const char *state)
{
    char cmd[120+nodes_list_sz];
    int bytes_written = 0;
    int rc = 0;

    char *buf = cmd;
    size_t buf_len = sizeof(cmd);

    bytes_written += snprintf(buf+bytes_written, buf_len-bytes_written,
                              "exec procedure sys.physrep.reset_nodes('%s', \"", gbl_dbname);
    if (bytes_written >= buf_len) {
        physrep_logmsg(LOGMSG_ERROR, "%s:%d Buffer is not long enough!\n", __func__, __LINE__);
        return 1;
    }

    /* Only master can reset all the nodes in the cluster */
    if (thedb->master != gbl_myhostname) {
        bytes_written += snprintf(buf+bytes_written, buf_len-bytes_written, "'%s'", gbl_myhostname);
    } else {
        bytes_written += append_quoted_local_hosts(buf+bytes_written, buf_len-bytes_written, " ");
    }
    if (bytes_written >= buf_len) {
        physrep_logmsg(LOGMSG_ERROR, "%s:%d Buffer is not long enough!\n", __func__, __LINE__);
        return 1;
    }

    bytes_written += snprintf(buf+bytes_written, buf_len-bytes_written, "\", '%s')", state);
    if (bytes_written >= buf_len) {
        physrep_logmsg(LOGMSG_ERROR, "%s:%d Buffer is not long enough!\n", __func__, __LINE__);
        return 1;
    }

    if (gbl_physrep_debug) {
        physrep_logmsg(LOGMSG_USER, "%s:%d Executing: %s\n", __func__, __LINE__, cmd);
    }

    ATOMIC_ADD64(gbl_physrep_metadb_sql_count, 1);
    if ((rc = cdb2_run_statement(hndl, cmd)) == CDB2_OK) {
        while ((rc = cdb2_next_record(hndl)) == CDB2_OK)
            ;
        if (rc == CDB2_OK_DONE)
            rc = 0;
    } else {
        physrep_logmsg(LOGMSG_ERROR, "%s:%d Failed to execute (rc: %d) %s\n", __func__, __LINE__, rc,
                       cdb2_errstr(hndl));
        rc = -1;
    }

    return rc;
}

static int send_reset_nodes_altmeta(const char *state)
{
    cdb2_hndl_tp *metadb;
    int rc, altcnt = gbl_altmetadb_count, badrc = 0;

    for (int i = 0; i < altcnt; i++) {
        if ((rc = get_alt_metadb_hndl(&metadb, i)) != 0) {
            logmsg(LOGMSG_ERROR, "%s: failed to get alt metadb handle %d rc=%d\n", __func__, i, rc);
            badrc++;
            continue;
        }
        if ((send_reset_nodes_int(metadb, state)) != 0) {
            badrc++;
        }
        cdb2_close(metadb);
    }
    return badrc ? -1 : 0;
}

static int send_reset_nodes(const char *state, int doalt)
{
    cdb2_hndl_tp *metadb;
    int rc, altcnt = gbl_altmetadb_count, badrc = 0;

    if ((rc = physrep_get_metadb_or_local_hndl(&metadb)) != 0) {
        logmsg(LOGMSG_ERROR, "%s: failed to get metadb handle rc=%d\n", __func__, rc);
        badrc++;
    } else {
        if ((send_reset_nodes_int(metadb, state)) != 0) {
            badrc++;
        }
        cdb2_close(metadb);
    }

    if (doalt == 0 || altcnt == 0)
        return badrc ? -1 : 0;

    rc = send_reset_nodes_altmeta(state);
    return (badrc || rc) ? -1 : 0;
}

char *physrep_master_cached = NULL;
int gbl_physrep_force_registration = 0;

int force_registration()
{
    bdb_state_type *bdb_state = gbl_bdb_state;
    int rtn = 0;
    if (gbl_physrep_force_registration) {
        logmsg(LOGMSG_USER, "%s: forcing registration on flag\n", __func__);
        rtn = 1;
        gbl_physrep_force_registration = 0;
    }

    if (!physrep_master_cached || ((strcmp(gbl_myhostname, physrep_master_cached)) != 0)) {
        free(physrep_master_cached);
        physrep_master_cached = strdup(gbl_myhostname);
        rtn = 1;
    }

    if (bdb_state->callback->nodeup_rtn && !bdb_state->callback->nodeup_rtn(bdb_state, gbl_physrep_repl_host)) {
        physrep_logmsg(LOGMSG_INFO, "%s source node '%s' has been rtcpu'd, reconnecting\n", __func__,
                       gbl_physrep_repl_host);
        rtn = 1;
    }

    return rtn;
}

time_t gbl_physrep_last_applied_time;

/* stored procedure functions */
int is_valid_lsn(unsigned int file, unsigned int offset)
{
    LOG_INFO info = get_last_lsn(thedb->bdb_env);

    return file == info.file &&
           offset == get_next_offset(thedb->bdb_env->dbenv, info);
}

extern __thread int physrep_out_of_order;
/* Consecutive refusals of the record at refused_at; at PHYSREP_MAX_REFUSALS drop the source and back off */
#define PHYSREP_MAX_REFUSALS 3
static int physrep_chain_refusals = 0;
static int physrep_chain_refused = 0; /* this out-of-order was a chain refusal */
static LOG_INFO refused_at = {0};
extern int gbl_physrep_exit_on_invalid_logstream;
extern __thread char *rep_apply_caller;

/* Periodically log the lag measured at the last applied commit or checkpoint, and how old that measurement is */
static void physrep_lag_trace(void)
{
    if (gbl_physrep_lag_trace_secs <= 0)
        return;
    time_t now = time(NULL);
    if (now - lag_last_trace < gbl_physrep_lag_trace_secs)
        return;
    lag_last_trace = now;
    if (lag_secs < 0) {
        physrep_logmsg(LOGMSG_USER, "lag: no commit or checkpoint applied yet\n");
        return;
    }
    physrep_logmsg(LOGMSG_USER, "lag: %" PRId64 "s behind source at %u:%u (measured %lds ago)\n", lag_secs, lag_file,
                   lag_offset, (long)(now - lag_measured));
}

static LOG_INFO handle_record(cdb2_hndl_tp *repl_db, LOG_INFO prev_info)
{
    /* vars for 1 record */
    void *blob;
    int blob_len;
    char *lsn;
    int64_t *timestamp;
    int rc;
    unsigned int file, offset;
    int64_t *rectype;
    lsn = (char *)cdb2_column_value(repl_db, 0);
    rectype = (int64_t *)cdb2_column_value(repl_db, 1);
    timestamp = (int64_t *)cdb2_column_value(repl_db, 3);
    blob = cdb2_column_value(repl_db, 4);
    blob_len = cdb2_column_size(repl_db, 4);

    if ((rc = char_to_lsn(lsn, &file, &offset)) != 0) {
        physrep_logmsg(LOGMSG_ERROR, "%s:%d: Could not parse lsn %s\n",
                       __func__, __LINE__, lsn);
    }
    if (file == -1 && offset == -1) {
        if (gbl_physrep_debug) {
            physrep_logmsg(LOGMSG_USER, "%s:%d requested invalid record, force reconnect\n", __func__, __LINE__);
        }
        physrep_out_of_order = 1;
        return prev_info;
    }
    if (gbl_physrep_debug) {
        physrep_logmsg(LOGMSG_USER, "%s:%d: Processing record (lsn %d:%d)\n",
                       __func__, __LINE__, file, offset);
    }

    if (gbl_deferred_phys_flag && timestamp) {
        time_t curr_time = time(NULL);
        /* Change this to sleep only once a second to test the
         * value of tunable */
        while (stop_physrep_worker == 0 && (*timestamp + gbl_deferred_phys_update) > curr_time) {
            sleep(1);
            curr_time = time(NULL);
            if (gbl_physrep_debug) {
                physrep_logmsg(LOGMSG_USER, "%s:%d: Deferring update, commit-ts %" PRId64 ", target %ld\n",
                               __func__, __LINE__, *timestamp, curr_time + gbl_deferred_phys_update);
            }
        }
    }

    if (stop_physrep_worker == 0) {
        /* check if we need to call new file flag */
        if (prev_info.file < file) {
            rep_apply_caller = "physrep-newfile";
            rc = apply_log(thedb->bdb_env, prev_info.file, get_next_offset(thedb->bdb_env->dbenv, prev_info),
                           REP_NEWFILE, NULL, 0);
            rep_apply_caller = NULL;
            if (rc != 0) {
                physrep_logmsg(LOGMSG_FATAL, "%s:%d: Something went wrong with applying the logs (rc: %d)\n",
                               __func__, __LINE__, rc);
                exit(1);
            }
        }

        rep_apply_caller = "physrep-log";
        rc = apply_log(thedb->bdb_env, file, offset, REP_LOG, blob, blob_len);
        rep_apply_caller = NULL;
        if (rc != DB_LOG_CHAIN_MISMATCH) {
            physrep_chain_refusals = 0;
        } else {
            /* Count repeated refusals of one record: the source keeps sending something we can't take */
            if (file != refused_at.file || offset != refused_at.offset) {
                refused_at.file = file;
                refused_at.offset = offset;
                physrep_chain_refusals = 0;
            }
            physrep_chain_refusals++;
            physrep_chain_refused = 1;
            /* Our log didn't take the record: reconnect, and the truncate path finds where we match the source */
            if (gbl_physrep_exit_on_invalid_logstream) {
                physrep_logmsg(LOGMSG_FATAL, "%s:%d: record %u:%u does not chain to my log, exiting\n", __func__,
                               __LINE__, file, offset);
                exit(1);
            }
            physrep_logmsg(LOGMSG_ERROR, "%s:%d: record %u:%u does not chain to my log, reconnecting\n", __func__,
                           __LINE__, file, offset);
            physrep_out_of_order = 1;
            return prev_info;
        }

        /* Commits and checkpoints carry the source's timestamp: measure the lag as we apply them */
        if (rc == 0 && timestamp && *timestamp > 0) {
            lag_measured = time(NULL);
            lag_secs = (int64_t)lag_measured - *timestamp;
            lag_file = file;
            lag_offset = offset;
        }
        physrep_lag_trace();

        /* The systable returns the tagged on-disk rectype; is_commit() wants it bare */
        u_int32_t bare_rectype = (u_int32_t)*rectype;
        normalize_rectype(&bare_rectype);
        int wait_acks = gbl_physrep_wait_cluster_acks && is_commit(bare_rectype);
        /* Rebuild commits (flagged by the source): like a master during a schema change, wait on only every
         * Nth; its ack covers the earlier ones since acks are cumulative */
        if (wait_acks && physrep_commit_skips_map(thedb->bdb_env, blob)) {
            if (++sc_commits_since_wait < gbl_physrep_wait_cluster_acks_sc_every) {
                wait_acks = 0;
                if (gbl_physrep_debug) {
                    physrep_logmsg(LOGMSG_USER,
                                   "%s:%d: Rebuild commit (lsn %d:%d) is flagged sc-skip-map, not waiting\n", __func__,
                                   __LINE__, file, offset);
                }
            } else {
                sc_commits_since_wait = 0;
            }
        }
        if (wait_acks) {
            if (gbl_physrep_debug) {
                physrep_logmsg(LOGMSG_USER, "%s:%d: Got commit record (lsn %d:%d), going to wait for other nodes to ack\n",
                               __func__, __LINE__, file, offset);
            }

            DB_LSN lsn;
            lsn.file = file;
            lsn.offset = offset;
            int start = comdb2_time_epochms();
            int waitrc = physrep_bdb_wait_for_seqnum(thedb->bdb_env, &lsn, blob);
            /* Log when the outcome changes rather than on every commit */
            if (waitrc != last_waitrc) {
                if (waitrc != 0) {
                    physrep_logmsg(LOGMSG_ERROR, "%s:%d bdb_wait_for_seqnum_from_all() failed (rc = %d)\n", __func__,
                                   __LINE__, waitrc);
                } else {
                    physrep_logmsg(LOGMSG_WARN,
                                   "%s:%d bdb_wait_for_seqnum_from_all() recovered after %d failed waits\n", __func__,
                                   __LINE__, failed_waits);
                    failed_waits = 0;
                }
                last_waitrc = waitrc;
            }
            if (waitrc != 0) {
                failed_waits++;
            } else {
                if (gbl_physrep_debug) {
                    physrep_logmsg(LOGMSG_USER, "%s:%d: Got ACKs, (waited: %d ms)\n",
                                   __func__, __LINE__, comdb2_time_epochms()-start);
                }
            }
        }
    } else {
        physrep_logmsg(LOGMSG_WARN, "Been asked to stop, drop lsn (%u:%u)\n", file, offset);
        return prev_info;
    }

    if (rc != 0) {
        physrep_logmsg(LOGMSG_FATAL, "%s:%d: Something went wrong with applying the logs (rc: %d)\n", __func__,
                       __LINE__, rc);
        exit(1);
    }

    LOG_INFO next_info;
    next_info.file = file;
    next_info.offset = offset;
    next_info.size = blob_len;

    return next_info;
}

static enum mach_class normalize_class(enum mach_class class)
{
    if (class == CLASS_UAT)
        return CLASS_BETA;
    if (class == CLASS_FUZZ || class == CLASS_INTEGRATION)
        return CLASS_TEST;
    return class;
}

#ifdef COMDB2_TEST
int test_allowed_class(const char *physrep_host, const char *source_host)
{
    enum mach_class src_class = normalize_class(get_mach_class(source_host));
    enum mach_class phys_class = normalize_class(get_mach_class(physrep_host));
    int rtn = (phys_class <= src_class);
    return rtn;
}
#endif

static int physrep_class_allow_source(const char *hostname)
{
    enum mach_class src_class = normalize_class(get_mach_class(hostname));
    enum mach_class my_class = normalize_class(get_my_mach_class());
    /*
        CLASS_UNKNOWN = 0,
        CLASS_TEST = 1,
        CLASS_ALPHA = 2,
        CLASS_UAT = 3,
        CLASS_BETA = 4,
        CLASS_PROD = 5,
    */
    int rtn = (my_class <= src_class);
    if (!rtn) {
        physrep_logmsg(LOGMSG_INFO, "%s discarding source %s class %s (my class is %s)\n", __func__, hostname,
                       mach_class_class2tier(src_class), mach_class_class2tier(my_class));
    }
    return rtn;
}

/* Same as physrep_allowed_source(), but on rejection also fills 'reason' with a
 * short description of which check rejected the source.  Callers log this: a
 * bare "blocking source" line is not enough to tell a same-cluster node from an
 * rtcpu'd one when a replicant is stuck finding no candidate leaders. */
int physrep_allowed_source_reason(const char *dbname, const char *hostname, char *reason, size_t reason_len)
{
    bdb_state_type *bdb_state = gbl_bdb_state;

    if (reason && reason_len > 0) {
        reason[0] = '\0';
    }

    /* Exclude anything which is part of this cluster */
    if (!strcmp(dbname, gbl_dbname)) {
        struct host_node_info nodes[REPMAX];
        int num_nodes;
        num_nodes = net_get_nodes_info(bdb_state->repinfo->netinfo, REPMAX, nodes);
        for (int i = 0; i < num_nodes; ++i) {
            if (!strcmp(nodes[i].host, hostname)) {
                if (reason) {
                    snprintf(reason, reason_len, "same-cluster node");
                }
                return 0;
            }
        }
    }

    /* Exclude any lower tier */
    if (gbl_physrep_filter_by_class && !physrep_class_allow_source(hostname)) {
        if (reason) {
            enum mach_class src_class = normalize_class(get_mach_class(hostname));
            enum mach_class my_class = normalize_class(get_my_mach_class());
            snprintf(reason, reason_len, "lower-tier source, class %s (my class is %s)",
                     mach_class_class2tier(src_class), mach_class_class2tier(my_class));
        }
        return 0;
    }

    /* Exclude any rtcpu'd node */
    if (bdb_state->callback->nodeup_rtn && !bdb_state->callback->nodeup_rtn(bdb_state, intern(hostname))) {
        if (reason) {
            snprintf(reason, reason_len, "rtcpu'd node");
        }
        return 0;
    }

    return 1;
}

int physrep_allowed_source(const char *dbname, const char *hostname)
{
    return physrep_allowed_source_reason(dbname, hostname, NULL, 0);
}

static int register_self(cdb2_hndl_tp *repl_metadb)
{
    char cmd[120+nodes_list_sz];
    int bytes_written = 0;
    int rc;

    if (gbl_physrep_debug) {
        physrep_logmsg(LOGMSG_USER, "%s:%d Registering self\n", __func__, __LINE__);
    }

    // Reset all the nodes from this physical replication cluster; and mark them
    // 'Inactive'.
    //
    // This is required to ensure that the metadb does not return one the nodes
    // of this cluster as a potential source when one of the nodes tries to
    // re-register as a physical replicant.
    if (gbl_physrep_debug) {
        physrep_logmsg(LOGMSG_USER, "%s:%d Send-reset nodes\n", __func__, __LINE__);
    }
    rc = send_reset_nodes("Inactive", 0);
    if (rc != 0) {
        physrep_logmsg(LOGMSG_ERROR, "%s:%d Failed to reset info in replication metadb tables (rc: %d)\n",
                       __func__, __LINE__, rc);
        return 1;
    }

    char *buf = cmd;
    size_t buf_len = sizeof(cmd);
    LOG_INFO info = get_last_lsn(thedb->bdb_env);

    bytes_written = snprintf(buf+bytes_written, buf_len-bytes_written,
                  "exec procedure sys.physrep.register_replicant('%s', '%s', '%u:%u', '%s', \"",
                  gbl_dbname, gbl_myhostname, info.file, info.offset, gbl_physrep_source_dbname);
    if (bytes_written >= buf_len) {
        physrep_logmsg(LOGMSG_ERROR, "%s:%d Buffer is not long enough!\n", __func__, __LINE__);
        return 1;
    }

    bytes_written += append_quoted_source_hosts(buf+bytes_written, buf_len-bytes_written, &rc);
    if (rc != 0 || bytes_written >= buf_len) {
        if (rc != 0) {
            physrep_logmsg(LOGMSG_ERROR, "%s:%d Failed to append source host(s)!\n", __func__, __LINE__);
            return rc;
        }
        physrep_logmsg(LOGMSG_ERROR, "%s:%d Buffer is not long enough!\n", __func__, __LINE__);
        return 1;
    }

    bytes_written += snprintf(buf+bytes_written, buf_len-bytes_written, "\")");
    if (bytes_written >= buf_len) {
        physrep_logmsg(LOGMSG_ERROR, "%s:%d Buffer is not long enough!\n", __func__, __LINE__);
        return 1;
    }

    // Do a cleanup to get new list of tiered replicants
    cleanup_hosts();

    while (stop_physrep_worker == 0) {
        if (gbl_physrep_debug) {
            physrep_logmsg(LOGMSG_USER, "%s:%d Executing: %s\n", __func__, __LINE__, cmd);
        }

        int candidate_leaders_count = 0;
        ATOMIC_ADD64(gbl_physrep_metadb_sql_count, 1);
        if ((rc = cdb2_run_statement(repl_metadb, cmd)) == CDB2_OK) {
            while ((rc = cdb2_next_record(repl_metadb)) == CDB2_OK) {
                char *dbname = (char *)cdb2_column_value(repl_metadb, 1);
                char *hostname = (char *)cdb2_column_value(repl_metadb, 2);

                char reason[128];
                if (physrep_allowed_source_reason(dbname, hostname, reason, sizeof(reason))) {
                    add_replicant_host(hostname, dbname);
                    ++candidate_leaders_count;
                } else {
                    physrep_logmsg(LOGMSG_USER, "%s:%d blocking source %s/%s: %s\n", __func__, __LINE__, dbname,
                                   hostname, reason);
                }
            }
            last_register = time(NULL);

            if (candidate_leaders_count > 0) {
                if (gbl_physrep_debug) {
                    dump_replicant_hosts();
                }
                return 0;
            }
            physrep_logmsg(LOGMSG_USER, "%s:%d: No candidate leaders! retrying registration in a second\n", __func__,
                           __LINE__);
        } else {
            physrep_logmsg(LOGMSG_ERROR, "%s:%d Query statement returned %d\n", __func__, __LINE__, rc);
            return rc;
        }
        sleep(1);
    }
    physrep_logmsg(LOGMSG_WARN, "Been told to stop replicating\n");
    return 1;
}

static int seedsort(const void *arg1, const void *arg2)
{
    DB_Connection *cnct1 = (DB_Connection *)arg1;
    DB_Connection *cnct2 = (DB_Connection *)arg2;
    if (cnct1->seed > cnct2->seed)
        return 1;
    if (cnct1->seed < cnct2->seed)
        return -1;
    return 0;
}

static DB_Connection *find_new_repl_db(cdb2_hndl_tp *repl_metadb, cdb2_hndl_tp **repl_db) {
    int rc, count = 0;
    DB_Connection *cnct;
    int start_time = time(NULL);

    assert(repl_db_connected == 0);

    while (stop_physrep_worker == 0) {

        /* Set if we reached a source this pass but its logs don't cover us. */
        int saw_noncovering = 0;
        /* Set if some candidate could not be probed this pass (skipped for the
         * reconnect penalty, or failed to open / 'select 1'). If so we cannot
         * conclude "no source covers me" -- a source we never reached might. */
        int saw_unreachable = 0;

        if (gbl_physrep_shuffle_host_list == 1) {
            qsort(repl_dbs, repl_dbs_sz, sizeof(DB_Connection *), seedsort);
        }

        int now;
        for (int i = 0; i < repl_dbs_sz; i++) {
            cnct = repl_dbs[i];

            if (((now = time(NULL)) - cnct->last_failed) <= gbl_physrep_reconnect_penalty) {
                if (gbl_physrep_debug) {
                    physrep_logmsg(LOGMSG_USER, "%s:%d Skipping mach %s@%s last_fail @%ld vs %d\n",
                                   __func__, __LINE__, cnct->hostname, cnct->dbname, cnct->last_failed, now);
                }
                saw_unreachable = 1;
                continue;
            }

            if (gbl_physrep_debug) {
                physrep_logmsg(LOGMSG_USER, "%s:%d Connecting against mach %s db %s\n",
                               __func__, __LINE__, cnct->hostname, cnct->dbname);
            }

            rc = cdb2_open(repl_db, cnct->dbname, cnct->hostname, CDB2_DIRECT_CPU | CDB2_DISABLE_LOCAL_CACHE);
            if (rc != 0) {
                physrep_logmsg(LOGMSG_ERROR, "%s:%d: Couldn't connect to %s@%s (rc: %d error: %s)\n",
                               __func__, __LINE__, cnct->dbname,
                               cnct->hostname, rc, cdb2_errstr(*repl_db));
                cdb2_close(*repl_db);
                cnct->last_failed = time(NULL);
                saw_unreachable = 1;
                continue;
            }

            rc = cdb2_run_statement(*repl_db, "select 1");
            if (rc != CDB2_OK) {
                physrep_logmsg(LOGMSG_ERROR, "%s:%d: Couldn't execute 'select 1' against %s@%s (rc: %d error: %s)\n",
                               __func__, __LINE__, cnct->dbname, cnct->hostname, rc, cdb2_errstr(*repl_db));
                cnct->last_failed = time(NULL);
                saw_unreachable = 1;
                cdb2_close(*repl_db);
                continue;
            }
            while (cdb2_next_record(*repl_db) == CDB2_OK) {
            }

            /* Best-effort: confirm this source's live log range covers our LSN
             * before committing. Skipping a provably non-covering source here
             * avoids the slow sentinel -> truncation -> sleep discovery loop. */
            if (gbl_physrep_verify_source_range) {
                int cov = physrep_source_covers_me(thedb->bdb_env, *repl_db);
                if (cov == 0) {
                    physrep_logmsg(LOGMSG_WARN, "%s:%d source %s@%s does not cover my LSN, skipping\n", __func__,
                                   __LINE__, cnct->dbname, cnct->hostname);
                    saw_noncovering = 1;
                    cnct->last_failed = time(NULL);
                    cdb2_close(*repl_db);
                    continue;
                }
                /* cov == -1 (unknown): fall through; handle_truncation is the backstop. */
            }

            /* Execute sys.physrep.update_registry() on the replication metadb cluster */
            rc = update_registry(repl_metadb, cnct->dbname, cnct->hostname);
            if (rc == PHYSREP_REGISTRY_REFUSED_CYCLE) {
                physrep_logmsg(LOGMSG_ERROR, "%s:%d source %s@%s is downstream of me, skipping\n", __func__, __LINE__,
                               cnct->dbname, cnct->hostname);
                cnct->last_failed = time(NULL);
                cdb2_close(*repl_db);
                continue;
            } else if (rc != 0) {
                physrep_logmsg(LOGMSG_ERROR, "%s:%d Failed to exec sys.physrep.update_registry() on %s:%s\n", __func__,
                               __LINE__, cnct->dbname, cnct->hostname);
            }

            physrep_logmsg(LOGMSG_USER, "Attached to '%s' db '%s' for replication\n", cnct->hostname, cnct->dbname);

            cnct->last_cnct = time(NULL);
            cnct->is_up = 1;
            set_repl_db_connected(cnct->dbname, cnct->hostname);
            /* Found a viable source: clear the no-viable-source alarm state. */
            physrep_no_source_streak = 0;
            gbl_physrep_no_viable_source = 0;
            return cnct;
        }

        /* Every reachable candidate this pass was probed and none covered our
         * LSN. Retrying the same list is pointless -- re-register to get a fresh
         * candidate list (the registry may have newer firstfile data), and count
         * this toward the no-viable-source alarm. If instead some candidate was
         * merely unreachable this pass, we cannot conclude non-coverage: fall
         * through to the normal retry so a transiently-down covering source gets
         * another chance and the alarm does not misfire. */
        if (saw_noncovering && !saw_unreachable) {
            /* Latch + log once on the rising edge only; the caller's
             * sleep_and_retry path already paces re-registration, so re-logging
             * every cycle here would just flood the log at ERROR for as long as
             * the condition persists. The flag stays latched until a viable or
             * reverse connection clears it above. */
            if (++physrep_no_source_streak >= gbl_physrep_no_source_alarm_threshold && !gbl_physrep_no_viable_source) {
                LOG_INFO me = get_last_lsn(thedb->bdb_env);
                gbl_physrep_no_viable_source = 1;
                physrep_logmsg(LOGMSG_ERROR,
                               "PHYSREP NO VIABLE SOURCE: no source retains logs covering my LSN {%u:%u} after %d "
                               "attempts; a full resync may be required\n",
                               me.file, me.offset, physrep_no_source_streak);
            }
            return NULL;
        }

        count++;
        int elapsed = time(NULL) - start_time;
        if (gbl_physrep_find_new_repl_db_timeout > 0 && elapsed >= gbl_physrep_find_new_repl_db_timeout) {
            physrep_logmsg(LOGMSG_USER,
                           "%s:%d: Couldn't connect to source hosts within %d seconds, break to re-register\n",
                           __func__, __LINE__, elapsed);
            return NULL;
        }
        if (count < 10) {
            physrep_logmsg(LOGMSG_USER,
                           "%s:%d: Couldn't connect to any of the replication source hosts, retrying in a second\n",
                           __func__, __LINE__);

            sleep(1);
        } else {
            physrep_logmsg(LOGMSG_USER,
                           "%s:%d: Couldn't connect to any of the replication source hosts, break to re-register\n",
                           __func__, __LINE__);
            return NULL;
        }
    }

    physrep_logmsg(LOGMSG_WARN, "Stopping replication\n");
    return NULL;
}

static void dump_replicant_hosts()
{
    for (int i = 0; i < repl_dbs_sz; i++) {
        DB_Connection *cnct = repl_dbs[i];
        physrep_logmsg(LOGMSG_USER, "%s:%d: %s:%s\n", __func__, __LINE__, cnct->hostname, cnct->dbname);
    }
}

static int add_replicant_host(char *hostname, char *dbname)
{

    /* Don't add same machine multiple times */
    for (int i = 0; i < repl_dbs_sz; i++) {
        DB_Connection *c = repl_dbs[i];
        if ((strcmp(c->hostname, hostname) == 0) && strcmp(c->dbname, dbname) == 0) {
            if (gbl_physrep_debug) {
                physrep_logmsg(LOGMSG_USER, "%s Found %s:%s not adding\n", __func__, hostname, dbname);
            }
            return 0;
        }
    }

    DB_Connection *cnct = malloc(sizeof(DB_Connection));
    cnct->hostname = strdup(hostname);
    cnct->dbname = strdup(dbname);
    cnct->last_cnct = 0;
    cnct->last_failed = 0;
    cnct->is_up = 1;
    cnct->seed = rand();

    repl_dbs = realloc(repl_dbs, (repl_dbs_sz + 1) * sizeof(DB_Connection *));
    repl_dbs[repl_dbs_sz ++] = cnct;

    if (gbl_physrep_debug) {
        physrep_logmsg(LOGMSG_USER, "%s:%d Adding %s:%s\n", __func__, __LINE__, hostname, dbname);
    }

    return 0;
}

static void delete_replicant_host(DB_Connection *cnct)
{
    free(cnct->hostname);
    free(cnct->dbname);
    cnct->hostname = cnct->dbname = NULL;
    free(cnct);
}

/* OFF by default for safe gradual rollout. keepalive_v2 makes the sender invoke
 * sys.physrep.keepalive_v2 on the metadb, and OLDER metadb binaries have a
 * keepalive_v2 SP that unconditionally writes the firstfile column -- which
 * errors if the column has not been added yet. Shipping this off keeps a freshly
 * upgraded node behavior-identical to the old binary (it keeps sending v1
 * keepalive) until an operator enables it fleet-wide, after the comdb2_physreps
 * firstfile column exists. (The NEW keepalive_v2 SP tolerates a missing column.) */
int gbl_physrep_keepalive_v2 = 0;

static int send_keepalive_int(cdb2_hndl_tp *metadb)
{
    int rc = 0, use_v2 = gbl_physrep_keepalive_v2;
    char cmd[600];
    LOG_INFO info;

    info = get_last_lsn(thedb->bdb_env);
    if (use_v2) {
        LOG_INFO first_info;
        first_info = get_first_lsn(thedb->bdb_env);
        rc = snprintf(cmd, sizeof(cmd), "exec procedure sys.physrep.keepalive_v2('%s', '%s', %u, %u, %u)", gbl_dbname,
                      gbl_myhostname, info.file, info.offset, first_info.file);
    } else {
        rc = snprintf(cmd, sizeof(cmd), "exec procedure sys.physrep.keepalive('%s', '%s', %u, %u)", gbl_dbname,
                      gbl_myhostname, info.file, info.offset);
    }
    if (rc < 0 || rc >= sizeof(cmd)) {
        physrep_logmsg(LOGMSG_ERROR, "%s:%d: Buffer is not long enough!\n", __func__, __LINE__);
        return 1;
    }

    if (gbl_physrep_debug)
        physrep_logmsg(LOGMSG_USER, "%s:%d: Executing: %s\n", __func__, __LINE__, cmd);

    ATOMIC_ADD64(gbl_physrep_metadb_sql_count, 1);
    rc = cdb2_run_statement(metadb, cmd);
    if (rc == CDB2_OK) {
        while ((rc = cdb2_next_record(metadb)) == CDB2_OK) {
        }
        if (rc == CDB2_OK_DONE) {
            rc = CDB2_OK;
        } else {
            physrep_logmsg(LOGMSG_ERROR, "%s:%d keepalive failed (rc: %d) %s\n", __func__, __LINE__, rc,
                           cdb2_errstr(metadb));
        }
    } else if (gbl_physrep_debug)
        physrep_logmsg(LOGMSG_USER, "%s:%d Failed to send keepalive\n", __func__, __LINE__);

    return rc;
}

static int send_keepalive(void)
{
    cdb2_hndl_tp *metadb;
    int rc, altcnt = gbl_altmetadb_count;

    if ((rc = physrep_get_metadb_or_local_hndl(&metadb)) != 0) {
        logmsg(LOGMSG_ERROR, "%s: failed to get metadb handle rc=%d\n", __func__, rc);
    } else {
        send_keepalive_int(metadb);
        cdb2_close(metadb);
    }

    for (int i = 0; i < altcnt; i++) {
        if ((rc = get_alt_metadb_hndl(&metadb, i)) != 0) {
            logmsg(LOGMSG_ERROR, "%s: failed to get alt metadb handle %d rc=%d\n", __func__, i, rc);
            continue;
        }
        send_keepalive_int(metadb);
        cdb2_close(metadb);
    }
    return 0;
}

extern int gbl_reverse_hosts_v2;

static int check_for_reverse_conn(cdb2_hndl_tp *hndl) {
    int rc;
    char cmd[400];
    int do_wait = 0;

    if (!gbl_reverse_hosts_v2) {
        rc = snprintf(cmd, sizeof(cmd), "exec procedure sys.physrep.should_wait_for_con('%s', '%s')", gbl_dbname,
                      (gbl_machine_class) ? gbl_machine_class : gbl_myhostname);
    } else {
        rc = snprintf(cmd, sizeof(cmd), "exec procedure sys.physrep.shouldwait_v2('%s', '%s', '%s', '%s')", gbl_dbname,
                      gbl_myhostname, get_my_mach_class_str(), get_my_mach_cluster());
    }

    if (rc < 0 || rc >= sizeof(cmd)) {
        physrep_logmsg(LOGMSG_ERROR, "%s:%d: Buffer is not long enough!\n", __func__, __LINE__);
        return -1;
    }

    if (gbl_physrep_debug)
        physrep_logmsg(LOGMSG_USER, "%s:%d Executing: %s\n", __func__, __LINE__, cmd);

    ATOMIC_ADD64(gbl_physrep_metadb_sql_count, 1);
    if ((rc = cdb2_run_statement(hndl, cmd)) == CDB2_OK) {
        while ((rc = cdb2_next_record(hndl)) == CDB2_OK) {
            int64_t val = *(int64_t *)cdb2_column_value(hndl, 0);
            do_wait = (val != 0) ? 1 : 0;
            if (gbl_physrep_debug) {
                physrep_logmsg(LOGMSG_USER, "%s:%d Will %s for connection from source node(s)\n",
                               __func__, __LINE__, (do_wait) ?  "wait" : "not wait");
            }
        }
        if (rc == CDB2_OK_DONE)
            rc = 0;
    }
    return (rc == 0) ? do_wait : -1;
}

static int slow_replicants_count_int(cdb2_hndl_tp *metadb, unsigned int *count)
{
    char query[400];
    int rc = 0;

    /* tables are already indexed on dbname+host */
    sprintf(query,
            "SELECT COUNT(*) FROM comdb2_physreps p JOIN comdb2_physrep_connections c "
            "ON p.dbname = c.dbname "
            "AND p.host = c.host "
            "WHERE source_dbname = '%s' "
            "AND now() - last_keepalive >= %d",
            gbl_dbname, gbl_physrep_hung_replicant_threshold);

    ATOMIC_ADD64(gbl_physrep_metadb_sql_count, 1);
    rc = cdb2_run_statement(metadb, query);
    if (rc == CDB2_OK) {
        while ((rc = cdb2_next_record(metadb)) == CDB2_OK) {
            int64_t *val = (int64_t *)cdb2_column_value(metadb, 0);
            *count += (unsigned int)*val;
        }
        if (rc == CDB2_OK_DONE)
            rc = 0;
    } else {
        physrep_logmsg(LOGMSG_ERROR, "%s:%d Failed to execute (rc: %d)\n", __func__, __LINE__, rc);
    }

    return rc;
}

static int slow_replicants_count(unsigned int *count)
{
    cdb2_hndl_tp *metadb;
    int rc, altcnt = gbl_altmetadb_count, badrc = 0;

    *count = 0;

    if ((rc = physrep_get_metadb_or_local_hndl(&metadb)) != 0) {
        logmsg(LOGMSG_ERROR, "%s: failed to get metadb handle rc=%d\n", __func__, rc);
        badrc++;
    } else {
        if ((slow_replicants_count_int(metadb, count)) != 0) {
            badrc++;
        }
        cdb2_close(metadb);
    }

    for (int i = 0; i < altcnt; i++) {
        if ((rc = get_alt_metadb_hndl(&metadb, i)) != 0) {
            logmsg(LOGMSG_ERROR, "%s: failed to get alt metadb handle %d rc=%d\n", __func__, i, rc);
            continue;
        }
        if ((slow_replicants_count_int(metadb, count)) != 0) {
            badrc++;
        }
        cdb2_close(metadb);
    }
    return badrc ? -1 : 0;
}

/*
  Check whether we need to wait for a connection from one of the nodes
  in the source db.
*/
static int do_wait_for_reverse_conn(cdb2_hndl_tp *repl_metadb) {
    int do_wait = check_for_reverse_conn(repl_metadb);

    if (do_wait == -1) {
        if (gbl_physrep_debug)
            physrep_logmsg(LOGMSG_ERROR, "%s:%d Failed to check for reverse connection\n",
                           __func__, __LINE__);
        return -1;
    }

    return do_wait;
}

/*
  Physical replication worker thread:

                              ,-------,
                              | Start |
                              `-------'
                                  |
                                  v
                   ,-------------------------------,
        ,--- Y --- | wait for reverse_connection ? | --- N ---,
        |          `-------------------------------'          |
        v                                                     |
        * Wait for a handle from 'source db'                  |
        * Connect to replication metadb                       v
        * Update replication metadata (metadb/local)          |
        |                                                     |
    ,---'                                                     |
    |   ,-------------------------<---------------------------'
    |   |
    |   v
    |   * Connect to replication metadb or sourcedb
    v   * Execute register_replicant()
    |   * Establish a connection to one of the returned potential replicants
    |   * Update replication metadata (via update_registry())
    |   |
    `->-'
        |
        v
        * Source logs (`select .. from .. comdb2_transaction_logs ..`)
        * Apply logs
        |
    ,-------,
    |  End  |
    `-------'

    During regristration, the physical replicant could connect to 2
    different datatbase:

    1. Replication metadb (repl_metadb):
        This is the db that hosts all the comdb2_physrepXXX tables.
        If specified, we first connect to this db to register the physical
        replicant, otherwise, the replicant connects to a node in the source
        database (root) to register.

    2. Replication leader/parent db (repl_db):
       This is the database/node that to replicant connects to retrieve and
       apply physical logs.
*/

static int get_current_lcgen(cdb2_hndl_tp *repl_db, int64_t *lcgen)
{
    char cmd[200];
    int rc;
    /* builtin ruleset rule 5 matches this text to route it to physrepsqlpool */
    rc = snprintf(cmd, sizeof(cmd), "select * from comdb2_transaction_logs limit 1");
    if (rc < 0 || rc >= sizeof(cmd)) {
        physrep_logmsg(LOGMSG_ERROR, "%s:%d: Buffer is not long enough!\n", __func__, __LINE__);
        return 1;
    }

    if (gbl_physrep_debug)
        physrep_logmsg(LOGMSG_USER, "%s:%d Executing: %s\n", __func__, __LINE__, cmd);

    rc = cdb2_run_statement(repl_db, cmd);
    if (rc == CDB2_OK) {
        while ((rc = cdb2_next_record(repl_db)) == CDB2_OK) {
            int numcolumns = cdb2_numcolumns(repl_db);
            if (numcolumns > 7) {
                *lcgen = *(int64_t *)cdb2_column_value(repl_db, 7);
                if (gbl_physrep_debug) {
                    physrep_logmsg(LOGMSG_USER, "%s:%d first lcgen: %" PRId64 "\n", __func__, __LINE__, *lcgen);
                }
            } else {
                *lcgen = -1;
                if (gbl_physrep_debug) {
                    physrep_logmsg(LOGMSG_USER, "%s:%d lcgen column not found, set to -1\n", __func__, __LINE__);
                }
            }
        }
    } else {
        physrep_logmsg(LOGMSG_ERROR, "%s:%d Failed to execute (rc: %d)\n", __func__, __LINE__, rc);
    }

    return 0;
}

int gbl_physrep_pollms = 50;
static void *physrep_worker(void *args)
{
    comdb2_name_thread(__func__);

    volatile int64_t gen, highest_gen = 0;
    int64_t first_lcgen = -1;
    size_t sql_cmd_len = 150;
    char sql_cmd[sql_cmd_len];
    int do_truncate = 0;
    int source_gen_changed = 0;
    int rc;
    int now;
    int is_revconn = -1;
    int last_revconn_check = 0;
    int last_update_registry = 0;
    int pollms;
    unsigned int file, offset;
    LOG_INFO info;
    LOG_INFO prev_info;
    DB_Connection *repl_db_cnct = NULL;

    DB_Connection rev_db_cnct = {0};

    cdb2_hndl_tp *repl_db = NULL;

    stop_physrep_worker = 0;
    physrep_worker_running = 1;

    /* Cannot call get_last_lsn if thedb is not ready */
    while (!sc_ready())
        sleep(1);

    backend_thread_event(thedb, COMDB2_THR_EVENT_START);

    bdb_attr_set(thedb->bdb_attr, BDB_ATTR_ENABLE_SEQNUM_GENERATIONS, 0);
    bdb_attr_set(thedb->bdb_attr, BDB_ATTR_DURABLE_LSNS, 0);
    gbl_replicant_retry_on_not_durable = 0;

repl_loop:
    while (stop_physrep_worker == 0) {
        if (thedb->master != gbl_myhostname) {
            /* Close out a failing run so the next term starts fresh */
            if (last_waitrc != 0) {
                physrep_logmsg(LOGMSG_WARN, "%s:%d stopped being leader after %d failed waits\n", __func__, __LINE__,
                               failed_waits);
                last_waitrc = 0;
                failed_waits = 0;
            }
            if (repl_db_connected) {
                close_repl_connection(repl_db_cnct, repl_db, __func__, __LINE__);
            }
            goto sleep_and_retry;
        }

        /* Every pass, including stalls and reconnects, so a stuck leader shows its measurement aging */
        physrep_lag_trace();

        if (repl_db_connected &&
            (force_registration() || (((now = time(NULL)) - repl_db_connect_time) > gbl_physrep_reconnect_interval))) {
            close_repl_connection(repl_db_cnct, repl_db, __func__, __LINE__);
            if (gbl_physrep_debug) {
                physrep_logmsg(LOGMSG_USER, "%s:%d: Forcing re-registration\n", __func__, __LINE__);
            }
        }

        int revconn_ck = gbl_physrep_revconn_check_interval;
        if (repl_db_connected && revconn_ck > 0 && comdb2_time_epoch() - last_revconn_check > revconn_ck) {
            cdb2_hndl_tp *repl_metadb = NULL;
            if (gbl_physrep_debug) {
                physrep_logmsg(LOGMSG_USER, "%s:%d Re-checking for reverse connection\n", __func__, __LINE__);
            }
            if ((rc = physrep_get_metadb_or_local_hndl(&repl_metadb)) == 0) {
                int do_revconn = do_wait_for_reverse_conn(repl_metadb);
                cdb2_close(repl_metadb);
                if (gbl_physrep_debug) {
                    physrep_logmsg(LOGMSG_USER, "%s:%d Reverse connection check: do-revcon=%d, is-revcon=%d\n",
                                   __func__, __LINE__, do_revconn, is_revconn);
                }

                /* The call might have failed.  That's okay, don't hammer metadb */
                last_revconn_check = comdb2_time_epoch();

                if (do_revconn == -1) {
                    logmsg(LOGMSG_DEBUG, "%s:%d Failed to contact physrep metadb- keeping do_revconn the same: %d\n",
                           __func__, __LINE__, is_revconn);
                } else {

                    if ((do_revconn && !is_revconn) || (!do_revconn && is_revconn)) {
                        logmsg(LOGMSG_USER, "Revconn changed, do_revconn=%d, is_revconn=%d\n", do_revconn, is_revconn);
                        close_repl_connection(repl_db_cnct, repl_db, __func__, __LINE__);
                    }
                }
            }
        }

        if (repl_db_connected == 0) {
            cdb2_hndl_tp *repl_metadb = NULL;

            if ((rc = get_metadb_hndl(&repl_metadb)) != 0) {
                goto sleep_and_retry;
            }

            last_revconn_check = comdb2_time_epoch();
            int do_revconn = do_wait_for_reverse_conn(repl_metadb);
            if (do_revconn == -1) {
                if (is_revconn == 1) {
                    physrep_logmsg(LOGMSG_USER, "%s:%d Metadb unreachable, using cached revconn state\n", __func__,
                                   __LINE__);
                    do_revconn = 1;
                } else {
                    do_revconn = 0;
                }
            }
            if (do_revconn == 1) {
                is_revconn = 1;
                int wait_timeout_sec = 60;

                if (gbl_physrep_debug)
                    physrep_logmsg(LOGMSG_USER, "%s:%d Waiting for a connection from source node(s)\n", __func__, __LINE__);

                /*
                  Get a 'reverse' connection to one of the nodes in source db.

                  In case of cross-tier replication it could be possible that this
                  node (running in lower tier) cannot directly connect to the source
                  db (running in a higher tier), in which case, this node has to wait
                  for a connection to show up from the source db.

                  (See db/reverse_conn.c)
                */
                rev_conn_hndl = wait_for_reverse_conn(wait_timeout_sec);
                if (rev_conn_hndl == NULL || rev_conn_hndl->failed == 1) {
                    physrep_logmsg(LOGMSG_ERROR, "%s:%d Could not get a connection from source node(s) in %d secs\n",
                                   __func__, __LINE__, wait_timeout_sec);
                    cdb2_close(repl_metadb);
                    goto sleep_and_retry;
                }

                if (gbl_physrep_debug)
                    physrep_logmsg(LOGMSG_USER, "%s:%d Got a connection from %s@%s\n", __func__, __LINE__,
                                   rev_conn_hndl->remote_dbname, rev_conn_hndl->remote_host);

                repl_db = rev_conn_hndl->hndl;
                rev_db_cnct.dbname = rev_conn_hndl->remote_dbname;
                rev_db_cnct.hostname = rev_conn_hndl->remote_host;
                repl_db_cnct = &rev_db_cnct;

                rc = update_registry(repl_metadb, rev_conn_hndl->remote_dbname, rev_conn_hndl->remote_host);
                if (rc == PHYSREP_REGISTRY_REFUSED_CYCLE) {
                    physrep_logmsg(LOGMSG_ERROR,
                                   "%s:%d source %s@%s is downstream of me, dropping reverse connection\n", __func__,
                                   __LINE__, rev_conn_hndl->remote_dbname, rev_conn_hndl->remote_host);
                    close_repl_connection(repl_db_cnct, repl_db, __func__, __LINE__);
                    cdb2_close(repl_metadb);
                    goto sleep_and_retry;
                } else if (rc != 0) {
                    physrep_logmsg(LOGMSG_ERROR, "%s:%d Failed to exec sys.physrep.update_registry() (rc: %d)\n",
                                   __func__, __LINE__, rc);
                }

                /* Perform truncation to start fresh */
                do_truncate = 1;

                set_repl_db_connected(rev_conn_hndl->remote_dbname, rev_conn_hndl->remote_host);
                /* Recovered via a reverse connection: clear the
                 * no-viable-source alarm state. */
                physrep_no_source_streak = 0;
                gbl_physrep_no_viable_source = 0;
            } else {
                is_revconn = 0;
                int notfound = 0;
                while (stop_physrep_worker == 0) {
                    if ((rc = register_self(repl_metadb)) == 0)
                        break;

                    int level;
                    notfound++;
                    if (gbl_physrep_debug)
                        level = gbl_physrep_debug;
                    else if (notfound >= 10)
                        level = LOGMSG_ERROR;
                    else
                        level = LOGMSG_DEBUG;

                    physrep_logmsg(level, "%s:%d Failed to register against cluster, attempt %d\n",
                                   __func__, __LINE__, notfound);

                    do {
                        cdb2_close(repl_metadb);
                        repl_metadb = NULL;
                        sleep(1);
                    } while ((rc = get_metadb_hndl(&repl_metadb)) != 0);
                }

                repl_db_cnct = find_new_repl_db(repl_metadb, &repl_db);

                if (repl_db_cnct == NULL) {
                    cdb2_close(repl_metadb);
                    goto sleep_and_retry;
                }

                last_update_registry = comdb2_time_epoch();

                /* Perform truncation to start fresh */
                do_truncate = 1;
            }

            // Close the connection to metadb as we now have a connection to the
            // parent db.
            cdb2_close(repl_metadb);
        }

        if (do_truncate && repl_db) {
            info = get_last_lsn(thedb->bdb_env);
            if (get_current_lcgen(repl_db, &first_lcgen) != 0) {
                close_repl_connection(repl_db_cnct, repl_db, __func__, __LINE__);
                goto sleep_and_retry;
            }
            prev_info = handle_truncation(repl_db, info, source_gen_changed);
            if (prev_info.file == 0) {
                close_repl_connection(repl_db_cnct, repl_db, __func__, __LINE__);
                goto sleep_and_retry;
            }

            gen = prev_info.gen;
            if (gbl_physrep_debug)
                physrep_logmsg(LOGMSG_USER, "%s: gen: %" PRId64 "\n", __func__, gen);
            do_truncate = 0;
            source_gen_changed = 0;
        }

        if (repl_db_connected == 0)
            goto sleep_and_retry;

        info = get_last_lsn(thedb->bdb_env);
        if (info.file <= 0) {
            goto sleep_and_retry;
        }

        prev_info = info;

        /* builtin ruleset rule 5 matches this text to route it to physrepsqlpool */
        rc = snprintf(sql_cmd, sql_cmd_len, "select * from comdb2_transaction_logs('{%u:%u}', NULL%s)", info.file,
                      info.offset, (gbl_blocking_physrep ? ",9" : ",8"));
        if (rc < 0 || rc >= sql_cmd_len)
            physrep_logmsg(LOGMSG_ERROR, "%s:%d Command buffer is not long enough!\n", __func__, __LINE__);
        if (gbl_physrep_debug)
            physrep_logmsg(LOGMSG_USER, "%s:%d: Executing: %s\n", __func__, __LINE__, sql_cmd);
        if ((rc = cdb2_run_statement(repl_db, sql_cmd)) != CDB2_OK) {
            physrep_logmsg(LOGMSG_ERROR, "Couldn't query the database, rcode=%d '%s' retrying\n", rc,
                           cdb2_errstr(repl_db));
            close_repl_connection(repl_db_cnct, repl_db, __func__, __LINE__);
            goto sleep_and_retry;
        }

        if ((rc = cdb2_next_record(repl_db)) != CDB2_OK) {
            if (gbl_physrep_debug) {
                physrep_logmsg(LOGMSG_USER, "%s:%d: Can't find the next record (rc: %d '%s')\n", __func__, __LINE__, rc,
                               cdb2_errstr(repl_db));
            }
            close_repl_connection(repl_db_cnct, repl_db, __func__, __LINE__);
            goto sleep_and_retry;
        }

        /* If this record is a sentinel, close the connection */
        char *lsn = (char *)cdb2_column_value(repl_db, 0);
        if (((rc = char_to_lsn(lsn, &file, &offset)) != 0) || (file == -1 && offset == -1)) {
            if (gbl_physrep_debug) {
                physrep_logmsg(LOGMSG_USER, "%s:%d: Got sentinel record, close connection\n", __func__, __LINE__);
            }
            close_repl_connection(repl_db_cnct, repl_db, __func__, __LINE__);
            do_truncate = 1;
            first_lcgen = -1;
            goto repl_loop;
        }

        /* our log matches, so apply each record log received */
        while (stop_physrep_worker == 0 && thedb->master == gbl_myhostname && !do_truncate &&
               (rc = cdb2_next_record(repl_db)) == CDB2_OK) {
            /* log-cursor-gen tells us if the source has truncated its txnlog */
            int numcolumns = cdb2_numcolumns(repl_db);
            if (numcolumns > 7) {
                int64_t *lcgen = (int64_t *)cdb2_column_value(repl_db, 7);
                if (first_lcgen > -1 && *lcgen != first_lcgen) {
                    if (gbl_physrep_debug) {
                        physrep_logmsg(LOGMSG_USER,
                                       "%s:%d: source logfile has been truncated, close connection and truncate\n",
                                       __func__, __LINE__);
                    }
                    close_repl_connection(repl_db_cnct, repl_db, __func__, __LINE__);
                    do_truncate = 1;
                    first_lcgen = -1;
                    goto repl_loop;
                }
            }

            int64_t *rec_gen = (int64_t *)cdb2_column_value(repl_db, 2);
            if (rec_gen && *rec_gen > highest_gen) {
                int64_t new_gen = *rec_gen;
                if (gbl_physrep_debug) {
                    physrep_logmsg(LOGMSG_USER, "%s:%d: My master changed, set truncate flag\n", __func__, __LINE__);
                    physrep_logmsg(LOGMSG_USER, "%s:%d: gen: %" PRId64 ", rec_gen: %" PRId64 "\n", __func__, __LINE__,
                                   gen, *rec_gen);
                }
                close_repl_connection(repl_db_cnct, repl_db, __func__, __LINE__);
                do_truncate = 1;
                source_gen_changed = 1;
                highest_gen = new_gen;
                goto repl_loop;
            }

            prev_info = handle_record(repl_db, prev_info);
            if (physrep_out_of_order) {
                physrep_out_of_order = 0;
                do_truncate = 1;
                if (physrep_chain_refused && physrep_chain_refusals >= PHYSREP_MAX_REFUSALS) {
                    int backoff = physrep_chain_refusals > 30 ? 30 : physrep_chain_refusals;
                    physrep_logmsg(LOGMSG_ERROR, "%s:%d: %d refusals of %u:%u, re-registering after %ds\n", __func__,
                                   __LINE__, physrep_chain_refusals, refused_at.file, refused_at.offset, backoff);
                    close_repl_connection(repl_db_cnct, repl_db, __func__, __LINE__);
                    for (int i = 0; i < backoff && stop_physrep_worker == 0; i++)
                        sleep(1);
                }
                physrep_chain_refused = 0;
                goto repl_loop;
            }

            gbl_physrep_last_applied_time = time(NULL);
            revconn_ck = gbl_physrep_revconn_check_interval;
            if (revconn_ck > 0 && comdb2_time_epoch() - last_revconn_check > revconn_ck) {
                if (gbl_physrep_debug) {
                    logmsg(LOGMSG_USER, "Checking reverse connection status\n");
                }
                goto repl_loop;
            }

            /* Check reconnect */
            if (force_registration() || ((now = time(NULL)) - repl_db_connect_time) > gbl_physrep_reconnect_interval) {
                close_repl_connection(repl_db_cnct, repl_db, __func__, __LINE__);
                goto repl_loop;
            }

            int update_regck = gbl_physrep_update_registry_interval;
            if (repl_db_connected && update_regck > 0 && (comdb2_time_epoch() - last_update_registry) > update_regck) {
                update_registry_periodic(repl_db_cnct->dbname, repl_db_cnct->hostname);
                last_update_registry = comdb2_time_epoch();
            }
        }

        if (gbl_physrep_debug) {
            logmsg(LOGMSG_USER, "%s:%d: next-record rc = %d, '%s'\n", __func__, __LINE__, rc, cdb2_errstr(repl_db));
        }

        if (thedb->master != gbl_myhostname || rc != CDB2_OK_DONE) {
            close_repl_connection(repl_db_cnct, repl_db, __func__, __LINE__);
            do_truncate = 1;
        }
sleep_and_retry:
        if ((thedb->master != gbl_myhostname) || !repl_db_connected) {
            sleep(1);
        } else {
            pollms = gbl_physrep_pollms;
            if (pollms > 0) {
                poll(0, 0, pollms);
            }
        }
    }

    if (repl_db_connected == 1) {
        close_repl_connection(repl_db_cnct, repl_db, __func__, __LINE__);
    }

    backend_thread_event(thedb, COMDB2_THR_EVENT_DONE);

    physrep_worker_running = 0;

    return NULL;
}

static int stop_physrep_worker_thread() {
    int rc = 0;

    if (physrep_worker_running == 0) {
        return 0;
    }

    stop_physrep_worker = 1;

    // The worker thread could be blocked on cdb2_next() when running in
    // 'blocking' mode. Let's try to kill it.
    pthread_cancel(physrep_worker_thread);

    if ((rc = pthread_join(physrep_worker_thread, NULL)) != 0) {
        logmsg(LOGMSG_ERROR, "physrep worker thread failed to join (rc : %d)\n", rc);
        return 1;
    }
    physrep_logmsg(LOGMSG_USER, "physrep worker thread has stopped\n");

    physrep_worker_running = 0;
    stop_physrep_worker = 0;
    return 0;
}

static int check_and_log_slow_replicants() {
    bdb_state_type *bdb_state = gbl_bdb_state;
    // Perform this check only on the master
    if (bdb_state->repinfo->master_host != bdb_state->repinfo->myhost)
        return 0;

    unsigned int slow_physreps = 0;
    int rc = slow_replicants_count(&slow_physreps);
    if (rc != 0) {
        physrep_logmsg(LOGMSG_ERROR, "%s:%d Failed to retrieve slow replicant count (rc: %d)\n",
                       __func__, __LINE__, rc);
    } else if (slow_physreps > 0) {
        physrep_logmsg(LOGMSG_WARN, "%d replicants are either stuck or unresponsive\n", slow_physreps);
    }

    return 0;
}

/*
   This function checks whether this replicant is potentially hung. It
   does so by comparing it's lsn with that of source node(s).
*/
static void am_i_hung(time_t cur_time) {
    char query[120+nodes_list_sz];
    int bytes_written = 0;
    int rc;

    // Return if gbl_physrep_last_applied_time has never been set, otherwise it will cause
    // inaccurate time difference to be logged in the message below.
    if (gbl_physrep_last_applied_time == 0) {
        gbl_physrep_last_applied_time = cur_time;
        return;
    }

    // No need to compare the LSNs if last applied time is within the threshold.
    if ((cur_time - gbl_physrep_last_applied_time) <= gbl_physrep_hung_replicant_threshold) {
        return;
    }

    char *buf = query;
    size_t buf_len = sizeof(query);

    bytes_written = snprintf(buf+bytes_written, buf_len-bytes_written,
                             "select file, offset from comdb2_physreps where "
                             "dbname='%s' and host in (",
                             gbl_physrep_source_dbname);
    if (bytes_written >= buf_len) {
        physrep_logmsg(LOGMSG_ERROR, "%s:%d Buffer is not long enough!\n", __func__, __LINE__);
        return;
    }

    bytes_written += append_quoted_source_hosts(buf+bytes_written, buf_len-bytes_written, &rc);
    if (rc != 0 || bytes_written >= buf_len) {
        if (rc != 0) {
            physrep_logmsg(LOGMSG_ERROR, "%s:%d Failed to append source host(s)!\n", __func__, __LINE__);
            return;
        }
        physrep_logmsg(LOGMSG_ERROR, "%s:%d Buffer is not long enough!\n", __func__, __LINE__);
        return;
    }

    bytes_written += snprintf(buf+bytes_written, buf_len-bytes_written, ") limit 1");
    if (bytes_written >= buf_len) {
        physrep_logmsg(LOGMSG_ERROR, "%s:%d Buffer is not long enough!\n", __func__, __LINE__);
        return;
    }

    cdb2_hndl_tp *repl_metadb;
    if ((rc = get_metadb_hndl(&repl_metadb)) != 0) {
        return;
    }

    ATOMIC_ADD64(gbl_physrep_metadb_sql_count, 1);
    rc = cdb2_run_statement(repl_metadb, query);
    if (rc == CDB2_OK) {
        while ((rc = cdb2_next_record(repl_metadb)) == CDB2_OK) {
            int64_t *file = (int64_t *)cdb2_column_value(repl_metadb, 0);
            int64_t *offset = (int64_t *)cdb2_column_value(repl_metadb, 1);

            if (!file || !offset) {
                continue;
            }

            LOG_INFO info = get_last_lsn(thedb->bdb_env);

            if (info.file < *file || info.offset < *offset) {
                physrep_logmsg(LOGMSG_WARN,
                               "Physical replicant has been inactive for last %ld seconds "
                               "(my lsn: (%d:%d) source lsn: (%d:%d))\n",
                               cur_time - gbl_physrep_last_applied_time,
                               info.file, info.offset, (int)*file, (int)*offset);
            }
        }
    } else {
        physrep_logmsg(LOGMSG_ERROR, "%s:%d Failed to execute (rc: %d)\n", __func__, __LINE__, rc);
    }

    cdb2_close(repl_metadb);
}

/* Oldest log file a live physrep replicating from us still needs, according to one metadb; 0 if none, -1 on error */
static int min_logfile_from(cdb2_hndl_tp *metadb)
{
    char cmd[512];
    int minfile = 0;
    int rc;

    /* State casing varies across metadbs; a physrep silent past the keepalive age no longer holds logs */
    rc = snprintf(cmd, sizeof(cmd),
                  "SELECT min(p.file) FROM comdb2_physreps p, comdb2_physrep_connections c "
                  "WHERE c.source_dbname = '%s' AND c.dbname = p.dbname AND c.host = p.host AND "
                  "lower(p.state) = 'active' AND p.file > 0 AND p.last_keepalive > now() - cast(%d as second)",
                  gbl_dbname, gbl_physrep_minlog_keepalive_age_sec);
    if (rc < 0 || rc >= sizeof(cmd))
        return -1;
    if (gbl_physrep_debug)
        physrep_logmsg(LOGMSG_USER, "%s:%d Executing: %s\n", __func__, __LINE__, cmd);
    ATOMIC_ADD64(gbl_physrep_metadb_sql_count, 1);
    if ((rc = cdb2_run_statement(metadb, cmd)) != CDB2_OK) {
        physrep_logmsg(LOGMSG_ERROR, "%s:%d Failed to execute (rc: %d) %s\n", __func__, __LINE__, rc,
                       cdb2_errstr(metadb));
        return -1;
    }
    while ((rc = cdb2_next_record(metadb)) == CDB2_OK) {
        int64_t *f = (int64_t *)cdb2_column_value(metadb, 0);
        if (f && *f > 0)
            minfile = (int)*f;
    }
    return rc == CDB2_OK_DONE ? minfile : -1;
}

/* Refresh the oldest file our physreps need: the minimum across the metadb and any alternate metadbs */
static void update_min_logfile(void)
{
    cdb2_hndl_tp *metadb;
    unsigned int minfile = 0;
    int f, failed = 0;

    if (gbl_ready == 0)
        return;
    for (int i = -1; i < gbl_altmetadb_count; i++) {
        if ((i < 0 ? physrep_get_metadb_or_local_hndl(&metadb) : get_alt_metadb_hndl(&metadb, i)) != 0) {
            failed = 1;
            continue;
        }
        f = min_logfile_from(metadb);
        cdb2_close(metadb);
        if (f < 0)
            failed = 1;
        else if (f > 0 && (minfile == 0 || f < minfile))
            minfile = f;
    }
    /* A metadb we couldn't ask may still have a lagging physrep: keep the old bound, not just the answers we got */
    if (failed && physrep_min_logfile > 0) {
        if (minfile == 0 || physrep_min_logfile < minfile)
            minfile = physrep_min_logfile;
    } else {
        physrep_min_logfile_time = time(NULL);
    }
    physrep_min_logfile = minfile;
    physrep_minlog_refreshed = 1;
}

/* 'send physrep_minlog': refresh now (the watcher only starts for sources set up at startup) and print */
void physrep_minlog_refresh(void)
{
    update_min_logfile();
    physrep_logmsg(LOGMSG_USER, "minlog: oldest log file a live physrep needs: %u (0 = none)\n", physrep_min_logfile);
}

/* Log deletion keeps the files a live downstream physrep still needs, up to physrep_minlog_max_files */
void physrep_update_low_file_num(int *lowfilenum, int *local_lowfilenum)
{
    static time_t lastwarn;
    unsigned int minfile = physrep_min_logfile;
    time_t now = time(NULL);

    if (gbl_physrep_check_minlog_freq_sec <= 0)
        return;
    /* A source with a metadb keeps everything until it has asked which logs its physreps need */
    if (!physrep_minlog_refreshed && gbl_physrep_metadb_name) {
        *lowfilenum = *local_lowfilenum = 0;
        return;
    }
    /* Don't trust a bound the watcher hasn't confirmed recently */
    if (now - physrep_min_logfile_time > gbl_physrep_minlog_keepalive_age_sec)
        minfile = 0;
    if (minfile == 0 || (int)minfile - 1 >= *lowfilenum)
        return;
    int keep = (int)minfile - 1, capped = 0;
    if (gbl_physrep_minlog_max_files > 0 && *lowfilenum - keep > gbl_physrep_minlog_max_files) {
        keep = *lowfilenum - gbl_physrep_minlog_max_files;
        capped = 1;
    }
    if (now - lastwarn >= 60) {
        physrep_logmsg(LOGMSG_WARN, "log deletion keeps files after %d for a physrep at log file %u%s\n", keep, minfile,
                       capped ? " (capped by physrep_minlog_max_files)" : "");
        lastwarn = now;
    }
    *lowfilenum = keep;
    if (keep < *local_lowfilenum)
        *local_lowfilenum = keep;
}

static void *physrep_watcher(void *args) {
    static int physrep_slow_replicant_last_checked;
    static int physrep_keepalive_last_sent;
    static int physrep_hung_replicant_last_checked;
    static int physrep_minlog_last_checked;
    /* First minlog query right away (log deletion waits for it), then freq plus up to 10% jitter */
    int minlog_wait = 0;
    physrep_minlog_last_checked = time(NULL);

    while (!gbl_exit && stop_physrep_watcher == 0) {
        sleep(1);

        time_t now = time(NULL);

        if (gbl_physrep_source_dbname == NULL) {
            // Log about slow physical replicants.
            if ((now - physrep_slow_replicant_last_checked) >= gbl_physrep_slow_replicant_check_freq_sec) {
                check_and_log_slow_replicants();
                physrep_slow_replicant_last_checked = now;
            }

        } else {
            // Physical replicants:
            //   1) Check and log hung replicants

            // Log whether this replicant has not been replicating for a while.
            // In a replicated cluster the following check is only logical for
            // the master node.
            if (thedb->master == gbl_myhostname &&
                ((now - physrep_hung_replicant_last_checked) >= gbl_physrep_hung_replicant_check_freq_sec)) {
                am_i_hung(now);
                physrep_hung_replicant_last_checked = now;
            }
        }
        // Common:
        //   1) Send keepalives
        //   2) Update maximum log file number upto which it is safe to delete

        // Periodically send keepalive to report its LSN.
        if ((now - physrep_keepalive_last_sent) >= gbl_physrep_keepalive_freq_sec) {
            send_keepalive();
            physrep_keepalive_last_sent = now;
        }

        if (gbl_physrep_check_minlog_freq_sec > 0 && (now - physrep_minlog_last_checked) >= minlog_wait) {
            update_min_logfile();
            physrep_minlog_last_checked = now;
            int freq = gbl_physrep_check_minlog_freq_sec;
            minlog_wait = freq + (freq >= 10 ? random() % (freq / 10) : 0);
        }
    }
    return NULL;
}

static int stop_physrep_watcher_thread() {
    int rc = 0;

    if (physrep_watcher_running == 0) {
        return 0;
    }

    stop_physrep_watcher = 1;

    /* May be blocked in a cdb2 call to a dead metadb -- don't let the
     * join outlive the exit stall alarm. */
    if (db_is_exiting()) {
        physrep_logmsg(LOGMSG_USER, "Exiting: abandoning the watcher thread\n");
        return 0;
    }

    if ((rc = pthread_join(physrep_watcher_thread, NULL)) != 0) {
        logmsg(LOGMSG_ERROR, "Watcher thread failed to join (rc : %d)\n", rc);
        return 1;
    }
    physrep_logmsg(LOGMSG_USER, "Watcher thread has stopped\n");

    physrep_watcher_running = 0;
    stop_physrep_watcher = 0;
    return 0;
}

int is_a_physrep_source_or_dest()
{
    if (gbl_physrep_i_am_metadb == 1) {                   // Is not a physical replication metadb
        return 0;
    }

    if (gbl_physrep_source_dbname == NULL &&              // Is not a plysical replicant, AND
        gbl_physrep_metadb_name == NULL &&                // Does not connect to a replication metadb, AND
        get_dbtable_by_name("comdb2_physreps") == NULL) { // There's no local 'comdb2_physreps' table, AND
        return 0;
    }
    return 1;
}

/*
  The physical-log based replication is enabled via 3 types of threads.
  1. physrep worker:
         This threads runs on every physical replicant and is responsible
         registering this node with the replication metadb and retrieving
         and applying the physical logs.
  2. physrep watcher:
         This thread performs bookkeeping tasks and runs on both physical
         replicants as well as the physical replication root (source) nodes.
  3. Reverse connections manager:
         This thread runs exclusively on replication source/root nodes to
         enable cross-tier replication. (See db/reverse_conn.c)
*/
int start_physrep_threads() {
    int rc;

    if (!is_a_physrep_source_or_dest()) {
        return 0;
    }

    // Sources are 'Active' or 'Inactive'.  The casing has to match the state
    // that sys.physrep.register_replicant filters on -- see register_self().
    if (gbl_physrep_source_dbname == NULL) {
        rc = send_reset_nodes("Active", 0);
        // Physreps are 'Inactive' until they begin replicating
    } else {
        rc = send_reset_nodes("Inactive", 0);
    }
    if (rc != 0) {
        physrep_logmsg(LOGMSG_ERROR, "%s:%d Failed to reset info in replication metadb tables (rc: %d)\n", __func__,
                       __LINE__, rc);
    }

    // Treat altmeta like a source: physreps which list it as primary meta
    // should only see 'Active' or 'Inactive'
    send_reset_nodes_altmeta("Active");

    // If this is a 'physical replication' source, we would need to actively
    // try and connect to the replicants in the lower tier. (See db/reverse_conn.c)
    // This task is done by 'Reverse connections' manager thread.
    if ((rc = start_reverse_connections_manager()) != 0) {
        physrep_logmsg(LOGMSG_ERROR, "Couldn't start 'reverse connections' manager (rc: %d)\n" ,rc);
        return -1;
    }
    physrep_logmsg(LOGMSG_USER, "'reverse connections' manager thread has started!\n");

    // Start physical replication worker
    if (gbl_physrep_source_dbname != NULL) {
        if (physrep_worker_running == 1) {
            physrep_logmsg(LOGMSG_ERROR, "Worker thread is already running!\n");
        } else {
            Pthread_create(&physrep_worker_thread, NULL, physrep_worker, NULL);
        }
        physrep_logmsg(LOGMSG_USER, "Worker thread has started!\n");
    } else {
        physrep_logmsg(LOGMSG_USER, "Not starting worker thread\n");
    }

    // Start physical replication watcher
    if (gbl_physrep_source_dbname != NULL || gbl_physrep_metadb_name != NULL
        || get_dbtable_by_name("comdb2_physreps") != NULL) {
        if (physrep_watcher_running == 1) {
            physrep_logmsg(LOGMSG_ERROR, "Watcher thread is already running!\n");
        } else {
            Pthread_create(&physrep_watcher_thread, NULL, physrep_watcher, NULL);
            physrep_watcher_running = 1;
            physrep_logmsg(LOGMSG_USER, "Watcher thread has started!\n");
        }
    } else {
        physrep_logmsg(LOGMSG_USER, "Not starting watcher thread\n");
    }

    gbl_started_physrep_threads = 1;
    return 0;
}

int stop_physrep_threads() {
    if (!is_a_physrep_source_or_dest() || !gbl_started_physrep_threads) {
        if (gbl_physrep_debug && !gbl_started_physrep_threads)
            physrep_logmsg(LOGMSG_USER, "%s:%d: This node is neither a physical replication "
                                        "source nor a replicant, nothing to stop here\n",
                                        __func__, __LINE__);
        return 0;
    }

    if (gbl_physrep_debug)
        physrep_logmsg(LOGMSG_USER, "Stopping all physrep threads\n");

    stop_physrep_worker_thread();
    stop_physrep_watcher_thread();
    stop_reverse_connections_manager();
    return 0;
}

void physrep_cleanup() {
    if (!is_a_physrep_source_or_dest()) {
        return;
    }

    int rc = send_reset_nodes("Inactive", 1);
    if (rc != 0) {
        physrep_logmsg(LOGMSG_ERROR, "%s:%d Failed to reset info in replication metadb tables (rc: %d)\n",
                       __func__, __LINE__, rc);
    }
    for (int i = 0; i < physrep_metadb_host_count; ++i) {
        free(physrep_metadb_hosts[i]);
    }
    free(physrep_metadb_hosts);
}

int physrep_exited() {
    return (physrep_worker_running == 1) ? 0 : 1;
}
