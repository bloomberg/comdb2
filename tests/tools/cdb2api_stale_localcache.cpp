/* Verify that stale connections in the local cache are detected and discarded.
 *
 * fail_local_cache_peek simulates recv() returning 0 (EOF from server), which
 * is the same code path as real staleness.  The test verifies that:
 *   - num_stale_cache_rejects increments on each stale detect
 *   - a new TCP connection is made when the cached one is discarded
 *   - normal cache hits resume once the injection is cleared
 */
#undef NDEBUG
#include <assert.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include <cdb2api.h>
#include <cdb2api_test.h>

/* A handle opened on a tier first sends a dbinfo query and caches that
 * connection, so on a cluster the query itself then hits the cache. Querying one
 * host directly keeps the counts the same on one node and on a cluster. */
static char *get_host(const char *dbname)
{
    cdb2_hndl_tp *hndl = NULL;
    int rc = cdb2_open(&hndl, dbname, "default", 0);
    assert(rc == CDB2_OK);
    rc = cdb2_run_statement(hndl, "SELECT comdb2_host()");
    assert(rc == CDB2_OK);
    rc = cdb2_next_record(hndl);
    assert(rc == CDB2_OK);
    char *host = strdup((const char *)cdb2_column_value(hndl, 0));
    while ((rc = cdb2_next_record(hndl)) == CDB2_OK)
        ;
    assert(rc == CDB2_OK_DONE);
    cdb2_close(hndl);
    return host;
}

static void run_query(const char *dbname, const char *host)
{
    cdb2_hndl_tp *hndl = NULL;
    int rc = cdb2_open(&hndl, dbname, host, CDB2_DIRECT_CPU);
    assert(rc == CDB2_OK);
    rc = cdb2_run_statement(hndl, "SELECT 1");
    assert(rc == CDB2_OK);
    while ((rc = cdb2_next_record(hndl)) == CDB2_OK)
        ;
    assert(rc == CDB2_OK_DONE);
    rc = cdb2_close(hndl);
    assert(rc == CDB2_OK);
}

int main(int argc, char **argv)
{
    signal(SIGPIPE, SIG_IGN);
    if (argc < 2) {
        fprintf(stderr, "Usage: %s <dbname>\n", argv[0]);
        return 1;
    }
    const char *dbname = argv[1];
    char *conf = getenv("CDB2_CONFIG");
    if (conf)
        cdb2_set_comdb2db_config(conf);

    /* Keep connections out of the external sockpool. set_fail_sockpool() would
     * also bypass the local cache under test. */
    cdb2_disable_sockpool();

    /* Before enabling the local cache, so the lookup leaves the counts at zero */
    char *host = get_host(dbname);
    set_local_connections_limit(10);

    /* First query: cache miss, connection goes into local cache on close */
    run_query(dbname, host);
    assert(get_num_cache_misses() == 1);
    assert(get_num_cache_hits() == 0);
    assert(get_num_stale_cache_rejects() == 0);

    int connects_before = get_num_tcp_connects();

    /* Simulate a stale cached socket (recv returns 0 = EOF) */
    set_fail_local_cache_peek(1);

    /* This query hits the cache, finds the socket stale, discards it, and
     * opens a fresh TCP connection to the database */
    run_query(dbname, host);
    assert(get_num_stale_cache_rejects() == 1);
    assert(get_num_tcp_connects() > connects_before);

    /* Clear the injection; the fresh connection is now in the cache */
    set_fail_local_cache_peek(0);

    int hits_before = get_num_cache_hits();
    run_query(dbname, host);
    assert(get_num_cache_hits() == hits_before + 1);
    assert(get_num_stale_cache_rejects() == 1); /* no new stale rejects */

    free(host);
    return 0;
}
