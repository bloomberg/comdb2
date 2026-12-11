/*
 * Verify that a CDB2_DIRECT_CPU handle to a single host retries a failed
 * connect up to direct_connect_retries times before failing the statement,
 * for both a "local" handle and one opened by host name, and that handles to
 * several hosts don't: one with the whole cluster, and a literal host list.
 *
 * A direct handle has a single destination, so without the retry a momentary
 * failure to reach it fails the statement outright.
 *
 * Connects are failed with set_fail_tcp(). Pooling is off, so every connect
 * opens a new socket, and the first failed TCP connect fails the whole pass.
 */

#undef NDEBUG
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <signal.h>
#include <sys/time.h>

#include <string>

#include <cdb2api.h>
#include <cdb2api_int.h>
#include <cdb2api_test.h>

static const char *dbname;

static long long now_ms(void)
{
    struct timeval tv;
    gettimeofday(&tv, NULL);
    return (long long)tv.tv_sec * 1000 + tv.tv_usec / 1000;
}

static int run(cdb2_hndl_tp *hndl, const char *sql, std::string *out = NULL)
{
    int rc = cdb2_run_statement(hndl, sql);
    if (rc != CDB2_OK)
        return rc;
    while ((rc = cdb2_next_record(hndl)) == CDB2_OK) {
        if (out)
            *out = (char *)cdb2_column_value(hndl, 0);
    }
    return rc == CDB2_OK_DONE ? CDB2_OK : rc;
}

/* Fail the next nfail connects, then run a query on a new handle. Returns the
   query's rc, and the number of TCP connects and the time it took. */
static int run_failing(const char *type, int flags, int nfail, int *tcp_connects, long long *elapsed_ms)
{
    cdb2_hndl_tp *hndl = NULL;
    int rc = cdb2_open(&hndl, dbname, type, flags);
    if (rc != CDB2_OK) {
        fprintf(stderr, "cdb2_open %s rc %d %s\n", type, rc, cdb2_errstr(hndl));
        cdb2_close(hndl);
        return -1;
    }
    int start_connects = get_num_tcp_connects();
    long long start = now_ms();
    set_fail_tcp(nfail);
    rc = run(hndl, "select 1");
    set_fail_tcp(0);
    if (elapsed_ms)
        *elapsed_ms = now_ms() - start;
    if (tcp_connects)
        *tcp_connects = get_num_tcp_connects() - start_connects;
    printf("%s flags %d nfail %d: rc %d %s\n", type, flags, nfail, rc, rc ? cdb2_errstr(hndl) : "");
    cdb2_close(hndl);
    return rc;
}

static int expect(const char *test, int rc, int want)
{
    if (rc == want)
        return 0;
    fprintf(stderr, "%s: rc %d, expected %d\n", test, rc, want);
    return 1;
}

/* Direct handles retry 3 times by default */
static int test_default(const char *host)
{
    int failed = expect("default retried", run_failing(host, CDB2_DIRECT_CPU, 3, NULL, NULL), CDB2_OK);
    failed |= expect("default exhausted", run_failing(host, CDB2_DIRECT_CPU, 4, NULL, NULL), CDB2ERR_CONNECT_ERROR);
    return failed;
}

/* Fail every connect on a direct handle with the given per-handle settings
   (-1 to leave one alone), and check the rc and number of attempts */
static int test_hndl_settings(const char *test, const char *host, int max_retries, int direct_retries, int want_rc,
                              int want_connects)
{
    cdb2_hndl_tp *hndl = NULL;
    int rc = cdb2_open(&hndl, dbname, host, CDB2_DIRECT_CPU);
    if (rc != CDB2_OK) {
        fprintf(stderr, "cdb2_open %s rc %d %s\n", host, rc, cdb2_errstr(hndl));
        cdb2_close(hndl);
        return 1;
    }
    if (max_retries >= 0)
        cdb2_hndl_set_max_retries(hndl, max_retries);
    if (direct_retries >= 0)
        cdb2_hndl_set_direct_connect_retries(hndl, direct_retries);
    int start_connects = get_num_tcp_connects();
    set_fail_tcp(1000);
    rc = run(hndl, "select 1");
    set_fail_tcp(0);
    int connects = get_num_tcp_connects() - start_connects;
    printf("%s: rc %d %s\n", test, rc, cdb2_errstr(hndl));
    cdb2_close(hndl);

    int failed = expect(test, rc, want_rc);
    if (connects != want_connects) {
        fprintf(stderr, "%s: %d connects, expected %d\n", test, connects, want_connects);
        failed = 1;
    }
    return failed;
}

static int test_hndl(const char *host)
{
    cdb2_set_direct_connect_retries(5);
    /* max_retries still caps the attempts, raised to 3 for a single host */
    int failed = test_hndl_settings("max_retries", host, 1, -1, CDB2ERR_TRAN_IO_ERROR, 3);
    /* The handle's setting wins over the global one. This is how the server's
       sqllogfill connects to the master: a single attempt. */
    failed |= test_hndl_settings("hndl_direct_retries", host, 1, 0, CDB2ERR_CONNECT_ERROR, 1);
    cdb2_set_direct_connect_retries(0);
    return failed;
}

static int test_direct(const char *type, int flags)
{
    const int retries = 3;
    cdb2_set_direct_connect_retries(retries);
    int failed = 0;

    /* Every failed attempt is retried */
    failed |= expect("retried", run_failing(type, flags, retries, NULL, NULL), CDB2_OK);

    /* One more failure than that fails the statement, after retries + 1
       attempts and a sleep of 100ms, 200ms, ... before each retry */
    int connects = 0;
    long long elapsed = 0;
    failed |= expect("exhausted", run_failing(type, flags, retries + 1, &connects, &elapsed), CDB2ERR_CONNECT_ERROR);
    if (connects != retries + 1) {
        fprintf(stderr, "exhausted: %d connects, expected %d\n", connects, retries + 1);
        failed = 1;
    }
    long long min_sleep = 100LL * retries * (retries + 1) / 2;
    if (elapsed < min_sleep) {
        fprintf(stderr, "exhausted: took %lldms, expected at least %lldms\n", elapsed, min_sleep);
        failed = 1;
    }

    /* Each statement gets its own retries, also after one ran out */
    cdb2_hndl_tp *hndl = NULL;
    int rc = cdb2_open(&hndl, dbname, type, flags);
    if (rc == CDB2_OK) {
        set_fail_tcp(retries + 1);
        rc = run(hndl, "select 1");
        set_fail_tcp(0);
        failed |= expect("per_statement first", rc, CDB2ERR_CONNECT_ERROR);
        set_fail_tcp(retries);
        rc = run(hndl, "select 1");
        set_fail_tcp(0);
        failed |= expect("per_statement second", rc, CDB2_OK);
    } else {
        fprintf(stderr, "cdb2_open %s rc %d %s\n", type, rc, cdb2_errstr(hndl));
        failed = 1;
    }
    cdb2_close(hndl);

    cdb2_set_direct_connect_retries(0);
    return failed;
}

/* A handle to several hosts makes the same connects with or without
   direct_connect_retries */
static int test_several_hosts(const char *test, const char *type)
{
    int failed = 0;
    int connects_off = 0, connects_on = 0;
    cdb2_set_direct_connect_retries(0);
    failed |= expect(test, run_failing(type, 0, 1000, &connects_off, NULL), CDB2ERR_CONNECT_ERROR);
    cdb2_set_direct_connect_retries(3);
    failed |= expect(test, run_failing(type, 0, 1000, &connects_on, NULL), CDB2ERR_CONNECT_ERROR);
    cdb2_set_direct_connect_retries(0);
    if (connects_off != connects_on) {
        fprintf(stderr, "%s: %d connects with retries, %d without\n", test, connects_on, connects_off);
        failed = 1;
    }
    return failed;
}

int main(int argc, char **argv)
{
    if (argc < 3) {
        fprintf(stderr, "Usage: %s <dbname> <config>\n", argv[0]);
        return 1;
    }
    dbname = argv[1];
    signal(SIGPIPE, SIG_IGN);
    setenv("COMDB2_CONFIG_MAX_LOCAL_CONNECTION_CACHE_ENTRIES", "0", 1);
    unsetenv("COMDB2_CONFIG_DEFAULT_TYPE");
    cdb2_disable_sockpool();
    cdb2_set_comdb2db_config(argv[2]);

    cdb2_hndl_tp *hndl = NULL;
    std::string host;
    int rc = cdb2_open(&hndl, dbname, "local", 0);
    if (rc == CDB2_OK)
        rc = run(hndl, "select comdb2_host()", &host);
    if (rc != CDB2_OK) {
        fprintf(stderr, "local open/select rc %d %s\n", rc, cdb2_errstr(hndl));
        cdb2_close(hndl);
        return 1;
    }
    cdb2_close(hndl);
    printf("local host %s\n", host.c_str());

    int failed = test_default(host.c_str());
    failed |= test_hndl(host.c_str());
    failed |= test_direct("local", 0);
    failed |= test_direct(host.c_str(), CDB2_DIRECT_CPU);
    /* The config lists the cluster under "testsuite" */
    failed |= test_several_hosts("cluster", "testsuite");
    /* A literal list is CDB2_DIRECT_CPU too. Listing this host twice still
       gives the handle two hosts to go through. */
    std::string list = "@" + host + "," + host;
    failed |= test_several_hosts("host_list", list.c_str());

    if (failed)
        return 1;
    printf("Success\n");
    return 0;
}
