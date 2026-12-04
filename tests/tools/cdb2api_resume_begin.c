#undef NDEBUG
#include <assert.h>
#include <libgen.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include <cdb2api.h>
#include <cdb2api_test.h>

static const char *db;

static cdb2_hndl_tp *open_hndl(void)
{
    cdb2_hndl_tp *hndl = NULL;
    int rc = cdb2_open(&hndl, db, "default", 0);
    assert(rc == 0);
    return hndl;
}

static int run(cdb2_hndl_tp *hndl, const char *sql)
{
    int rc = cdb2_run_statement(hndl, sql);
    if (rc != 0) {
        printf("%s: rc %d (%s)\n", sql, rc, cdb2_errstr(hndl));
        return rc;
    }
    while ((rc = cdb2_next_record(hndl)) == CDB2_OK)
        ;
    if (rc != CDB2_OK_DONE) {
        printf("%s: next_record rc %d (%s)\n", sql, rc, cdb2_errstr(hndl));
        return rc;
    }
    return 0;
}

static long long select_ll(cdb2_hndl_tp *hndl, const char *sql)
{
    int rc = cdb2_run_statement(hndl, sql);
    if (rc != 0) {
        printf("%s: rc %d (%s)\n", sql, rc, cdb2_errstr(hndl));
        return -1;
    }
    long long val = -1;
    while ((rc = cdb2_next_record(hndl)) == CDB2_OK)
        val = *(long long *)cdb2_column_value(hndl, 0);
    if (rc != CDB2_OK_DONE) {
        printf("%s: next_record rc %d (%s)\n", sql, rc, cdb2_errstr(hndl));
        return -1;
    }
    return val;
}

static long long count_id(int id)
{
    char sql[64];
    snprintf(sql, sizeof(sql), "select count(*) from resume_begin where id = %d", id);
    cdb2_hndl_tp *hndl = open_hndl();
    long long cnt = select_ll(hndl, sql);
    cdb2_close(hndl);
    return cnt;
}

/* The connection is lost on the first statement after begin. The transaction
 * is restarted on a new connection and the statement succeeds. */
static int first_stmt_read_fails(void)
{
    int failed = 0;
    cdb2_hndl_tp *hndl = open_hndl();
    assert(run(hndl, "begin") == 0);

    int connects = get_num_sql_connects();
    set_fail_read(1);
    long long val = select_ll(hndl, "select 1");
    int new_connects = get_num_sql_connects() - connects;
    printf("%s: select returned %lld, new connects %d\n", __func__, val, new_connects);
    failed |= val != 1;
    failed |= new_connects < 1;

    failed |= run(hndl, "insert into resume_begin values (1)") != 0;
    failed |= run(hndl, "commit") != 0;
    cdb2_close(hndl);

    long long cnt = count_id(1);
    printf("%s: committed rows %lld\n", __func__, cnt);
    failed |= cnt != 1;
    return failed;
}

static int first_stmt_send_fails(void)
{
    int failed = 0;
    cdb2_hndl_tp *hndl = open_hndl();
    assert(run(hndl, "begin") == 0);

    int connects = get_num_sql_connects();
    set_fail_send(1);
    failed |= run(hndl, "insert into resume_begin values (2)") != 0;
    int new_connects = get_num_sql_connects() - connects;
    printf("%s: new connects %d\n", __func__, new_connects);
    failed |= new_connects < 1;

    failed |= run(hndl, "insert into resume_begin values (3)") != 0;
    failed |= run(hndl, "commit") != 0;
    cdb2_close(hndl);

    long long cnt = count_id(2) + count_id(3);
    printf("%s: committed rows %lld\n", __func__, cnt);
    failed |= cnt != 2;
    return failed;
}

static int commit_send_fails(void)
{
    int failed = 0;
    cdb2_hndl_tp *hndl = open_hndl();
    assert(run(hndl, "begin") == 0);

    int connects = get_num_sql_connects();
    set_fail_send(1);
    int rc = run(hndl, "commit");
    int new_connects = get_num_sql_connects() - connects;
    printf("%s: commit rc %d, new connects %d\n", __func__, rc, new_connects);
    failed |= rc != 0;
    failed |= new_connects < 1;

    /* The handle must be out of the transaction and in sync. */
    failed |= select_ll(hndl, "select 4") != 4;
    cdb2_close(hndl);
    return failed;
}

/* Once a statement has run, losing the connection still fails the
 * transaction: restarting it would drop that statement's work. */
static int later_stmt_fails(void)
{
    int failed = 0;
    cdb2_hndl_tp *hndl = open_hndl();
    assert(run(hndl, "begin") == 0);
    failed |= run(hndl, "insert into resume_begin values (5)") != 0;

    set_fail_read(1);
    int rc = cdb2_run_statement(hndl, "select 1");
    printf("%s: select rc %d (%s)\n", __func__, rc, cdb2_errstr(hndl));
    failed |= rc != CDB2ERR_TRAN_IO_ERROR;

    rc = run(hndl, "commit");
    failed |= rc != CDB2ERR_TRAN_IO_ERROR;
    cdb2_close(hndl);

    long long cnt = count_id(5);
    printf("%s: committed rows %lld\n", __func__, cnt);
    failed |= cnt != 0;
    return failed;
}

int main(int argc, char **argv)
{
    signal(SIGPIPE, SIG_IGN);
    char *conf = getenv("CDB2_CONFIG");
    if (conf)
        cdb2_set_comdb2db_config(conf);

    if (argc < 2) {
        fprintf(stderr, "usage: %s <dbname>\n", argv[0]);
        return 1;
    }
    db = argv[1];

    cdb2_hndl_tp *setup = open_hndl();
    assert(run(setup, "drop table if exists resume_begin") == 0);
    assert(run(setup, "create table resume_begin (id int)") == 0);
    cdb2_close(setup);

    int failed = 0;
    failed |= first_stmt_read_fails();
    failed |= first_stmt_send_fails();
    failed |= commit_send_fails();
    failed |= later_stmt_fails();

    setup = open_hndl();
    assert(run(setup, "drop table resume_begin") == 0);
    cdb2_close(setup);

    printf("%s - %s\n", basename(argv[0]), failed ? "fail" : "pass");
    return failed;
}
