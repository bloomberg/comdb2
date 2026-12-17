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

/*
 * Unit Tests for cdb2api.h/c
 */

#undef NDEBUG

#include <assert.h>
#include <bb_oscompat.h>
#include <stdint.h>
#include <sys/time.h>
#include <time.h>
#include <pthread.h>
#include <sys/poll.h>
#include <sys/socket.h>
#include <sys/select.h>
#include <netdb.h>
#include <openssl/ssl.h>

/* Compile cdb2api.c with a 32-bit struct timespec and a settable clock, so the
 * deadline math runs as it does in a 32-bit client. */
struct cdb2_unit_timespec32 {
    int32_t tv_sec;
    int32_t tv_nsec;
};
static int32_t fake_now_sec; /* 0: use the real clock */
static int cdb2_unit_clock_gettime32(clockid_t clk, struct cdb2_unit_timespec32 *ts)
{
    struct timespec real;
    clock_gettime(clk, &real);
    ts->tv_sec = fake_now_sec ? fake_now_sec : (int32_t)real.tv_sec;
    ts->tv_nsec = (int32_t)real.tv_nsec;
    return 0;
}
#define timespec cdb2_unit_timespec32
#define clock_gettime cdb2_unit_clock_gettime32
#include <cdb2api.c>
#undef clock_gettime
#undef timespec

#include <cdb2api_test.h>
#include <cdb2api_int.h>

void test_is_sql_read()
{
    assert(is_sql_read(NULL) == -1);
    assert(is_sql_read("select blah") == 1);
    assert(is_sql_read("  SELECT blah") == 1);
    assert(is_sql_read("explain blah") == 1);
    assert(is_sql_read("  EXPLAIN blah") == 1);
    assert(is_sql_read("with blah") == 1);
    assert(is_sql_read(" WITH blah") == 1);
    assert(is_sql_read("  get blah") == 1);
    assert(is_sql_read("GET blah") == 1);
    assert(is_sql_read("EXEC blah") == 1);
    assert(is_sql_read("  EXEC blah") == 1);
    assert(is_sql_read("  insert blah") == 0);
    assert(is_sql_read("INSERT blah") == 0);
    assert(is_sql_read("UPDATE blah") == 0);
    assert(is_sql_read(" update blah") == 0);
    assert(is_sql_read(" anything else ") == 0);
}

void test_do_init_once()
{
    assert(log_calls == 0);
    assert(strcmp(CDB2DBCONFIG_NOBBENV, "/opt/bb/etc/cdb2/config/comdb2db.cfg") == 0);
    setenv("CDB2_LOG_CALLS", "1", 1);
    setenv("CDB2_CONFIG_FILE", "abracadabra01234567891234567890123456789012345678912345678901234567890123456789123456789012345678901234567891234567890123456789012345678912345678901234567890123456789123456789012345678901234567891234567890123456789012345678912345678901234567890123456789123456789012345678901234567891234567890123456789012345678912345678901234567890123456789123456789012345678901234567891234567890123456789012345678912345678901234567890123456789123456789012345678901234567891234567890123456789012345678912345678901234567890123456789123456789012345678901234567891234567890123456789", 1);
    do_init_once(1);
    assert(log_calls == 1);
    assert(strcmp(CDB2DBCONFIG_NOBBENV, "abracadabra01234567891234567890123456789012345678912345678901234567890123456789123456789012345678901234567891234567890123456789012345678912345678901234567890123456789123456789012345678901234567891234567890123456789012345678912345678901234567890123456789123456789012345678901234567891234567890123456789012345678912345678901234567890123456789123456789012345678901234567891234567890123456789012345678912345678901234567890123456789123456789012345678901234567891234567890123456789012345678912345678901234567890123456") == 0);
    assert( _PID == getpid() );
    assert( _MACHINE_ID == gethostid() );
}



void test_cdb2_set_max_retries()
{
    cdb2_set_max_retries(20);
    assert(MAX_RETRIES == 20);

    cdb2_set_max_retries(-30);
    assert(MAX_RETRIES == 20);

    cdb2_set_max_retries(0);
    assert(MAX_RETRIES == 20);

    cdb2_set_max_retries(1);
    assert(MAX_RETRIES == 1);
}


void test_cdb2_hndl_set_max_retries()
{
    cdb2_hndl_tp hndl;
    cdb2_hndl_set_max_retries(&hndl, 20);
    assert(hndl.max_retries == 20);

    cdb2_hndl_set_max_retries(&hndl, -30);
    assert(hndl.max_retries == 20);

    cdb2_hndl_set_max_retries(&hndl, 0);
    assert(hndl.max_retries == 20);

    cdb2_hndl_set_max_retries(&hndl, 1);
    assert(hndl.max_retries == 1);
}

void test_cdb2_set_direct_connect_retries()
{
    cdb2_set_direct_connect_retries(20);
    assert(CDB2_DIRECT_CONNECT_RETRIES == 20);

    cdb2_set_direct_connect_retries(-30);
    assert(CDB2_DIRECT_CONNECT_RETRIES == 20);

    /* 0 turns the retries off */
    cdb2_set_direct_connect_retries(0);
    assert(CDB2_DIRECT_CONNECT_RETRIES == 0);

    cdb2_set_direct_connect_retries(3);
    assert(CDB2_DIRECT_CONNECT_RETRIES == 3);
}

void test_cdb2_hndl_set_direct_connect_retries()
{
    cdb2_hndl_tp hndl;
    cdb2_hndl_set_direct_connect_retries(&hndl, 20);
    assert(hndl.direct_connect_retries == 20);

    cdb2_hndl_set_direct_connect_retries(&hndl, -30);
    assert(hndl.direct_connect_retries == 20);

    /* 0 turns the retries off */
    cdb2_hndl_set_direct_connect_retries(&hndl, 0);
    assert(hndl.direct_connect_retries == 0);

    cdb2_hndl_set_direct_connect_retries(&hndl, 1);
    assert(hndl.direct_connect_retries == 1);
}


void test_cdb2_set_comdb2db_config()
{
    cdb2_set_comdb2db_config("anotherconfigfile");
    assert(strcmp(CDB2DBCONFIG_NOBBENV, "anotherconfigfile") == 0);

    cdb2_set_comdb2db_config(NULL);
}



void test_read_comdb2db_cfg()
{
    cdb2_hndl_tp hndl;
    char comdb2db_hosts[10][CDB2HOSTNAME_LEN];
    char db_hosts[10][CDB2HOSTNAME_LEN];
    COMDB2BUF *s = NULL;
    char *comdb2db_name = NULL;
    int num_hosts = 0;
    int comdb2db_num = 0;
    char *dbname = "mydb";
    int num_db_hosts = 0;
    int dbnum = 0;
    char shards[10][DBNAME_LEN];
    int num_shards = 0;
    int dbname_found;
    int comdb2db_found;

    const char *buf = 
"\
    \
    \
";


    read_comdb2db_cfg(&hndl, s, comdb2db_name,
                      buf, comdb2db_hosts,
                      &num_hosts, &comdb2db_num, dbname,
                      db_hosts, &num_db_hosts,
                      &dbnum, &dbname_found,
                      &comdb2db_found, shards, &num_shards);

    assert(num_hosts == 0);
    assert(comdb2db_num == 0);
    assert(num_db_hosts == 0);
    assert(dbnum == 0);
    assert(num_shards == 0);

    const char *buf2 = 
"\n\
  comdb2dbnm:a,b,c:d:e  \n\
  mydb:n1,n2,n3:n4:n5,n6    \n\
  partition mydb:mydb1,mydb2,mydb3,mydb4    \n\
  comdb2_config:default_type:testsuite  \n\
  comdb2_config:portmuxport=12345   \n\
  comdb2_config:direct_connect_retries=7   \n\
  comdb2_config:allow_pmux_route:true   \
";

    read_comdb2db_cfg(&hndl, s, "comdb2dbnm",
                      buf2, comdb2db_hosts,
                      &num_hosts, &comdb2db_num, dbname,
                      db_hosts, &num_db_hosts,
                      &dbnum, &dbname_found,
                      &comdb2db_found, shards, &num_shards);

    assert(num_hosts == 5);
    assert(comdb2db_num == 0);
    assert(strcmp(comdb2db_hosts[0], "a") == 0);
    assert(strcmp(comdb2db_hosts[1], "b") == 0);
    assert(strcmp(comdb2db_hosts[2], "c") == 0);
    assert(strcmp(comdb2db_hosts[3], "d") == 0);
    assert(strcmp(comdb2db_hosts[4], "e") == 0);

    assert(num_db_hosts == 6);
    assert(strcmp(db_hosts[0], "n1") == 0);
    assert(strcmp(db_hosts[1], "n2") == 0);
    assert(strcmp(db_hosts[2], "n3") == 0);
    assert(strcmp(db_hosts[3], "n4") == 0);
    assert(strcmp(db_hosts[4], "n5") == 0);
    assert(strcmp(db_hosts[5], "n6") == 0);

    assert(dbnum == 0);
    assert(12345 == CDB2_PORTMUXPORT);
    assert(7 == CDB2_DIRECT_CONNECT_RETRIES);
    CDB2_DIRECT_CONNECT_RETRIES = 3;

    assert(num_shards == 4);
    assert(strcmp(shards[0], "mydb1") == 0);
    assert(strcmp(shards[1], "mydb2") == 0);
    assert(strcmp(shards[2], "mydb3") == 0);
    assert(strcmp(shards[3], "mydb4") == 0);

    // test with buf3 which provokes buffer overflow in cdb2api
    // make sure cannot use mydb as shard name (will be ignored)
    num_hosts = 0;
    num_db_hosts = 0;
    num_shards = 0;
    const char *buf3 = "\
  comdb2dbnm:test_short_hostname,test_long_hostname_xf00fxf00fxf00fxf00fxf00fxf00fxf00fxf00fxf00f,test_overflow_hostname_extra_text_is_truncatedtest_overflow_hostname_extra_text_is_truncatedtest_overflow_hostname_extra_text_is_truncated   \n\
  mydb:test_short_hostname,test_long_hostname_xf00fxf00fxf00fxf00fxf00fxf00fxf00fxf00fxf00f,test_overflow_hostname_extra_text_is_truncatedtest_overflow_hostname_extra_text_is_truncatedtest_overflow_hostname_extra_text_is_truncated   \n\
  partition mydb:test_short_shard,mydb,test_long_shard_xf00fxf00fxf00f,test_overflow_shard_extra_text_is_truncated    \n\
  comdb2_config:default_type:test_overflow_when_assigning_the_default_type_extra_text_is_truncated   \n\
  comdb2_config:room:test_overflow_when_assigning_the_room_extra_text_is_truncated   \n\
  comdb2_config:comdb2dbname:test_overflow_when_assigning_the_dbname_extra_text_is_truncated   \n\
  comdb2_config:dnssuffix:test_overflow_when_assigning_the_dnssuffix_extra_text_is_truncatedtest_overflow_when_assigning_the_dnssuffix_extra_text_is_truncatedtest_overflow_when_assigning_the_dnssuffix_extra_text_is_truncatedtest_overflow_when_assigning_the_dnssuffix_extra_text_is_truncated  \n\
";
    read_comdb2db_cfg(NULL, s, "comdb2dbnm",
                      buf3, comdb2db_hosts,
                      &num_hosts, &comdb2db_num, dbname,
                      db_hosts, &num_db_hosts,
                      &dbnum, &dbname_found,
                      &comdb2db_found, shards, &num_shards);

    assert(num_db_hosts == 3);
    assert(num_hosts == 3);
    assert(strcmp(comdb2db_hosts[0], "test_short_hostname") == 0);
    assert(strcmp(comdb2db_hosts[1], "test_long_hostname_xf00fxf00fxf00fxf00fxf00fxf00fxf00fxf00fxf00f") == 0);
    assert(strcmp(comdb2db_hosts[2], "test_overflow_hostname_extra_text_is_truncatedtest_overflow_hostname_extra_text_is_truncatedtest_overflow_hostname_extra_text_i") == 0);
    assert(strcmp(db_hosts[0], "test_short_hostname") == 0);
    assert(strcmp(db_hosts[1], "test_long_hostname_xf00fxf00fxf00fxf00fxf00fxf00fxf00fxf00fxf00f") == 0);
    assert(strcmp(db_hosts[2], "test_overflow_hostname_extra_text_is_truncatedtest_overflow_hostname_extra_text_is_truncatedtest_overflow_hostname_extra_text_i") == 0);
    assert(strcmp(cdb2_default_cluster, "test_overflow_when_assigning_the_default_type_extra_text_is_tru") == 0);
    assert(strcmp(cdb2_machine_room, "test_overflow_w") == 0);
    assert(strcmp(cdb2_comdb2dbname, "test_overflow_when_assigning_th") == 0);
    assert(strcmp(cdb2_dnssuffix, "test_overflow_when_assigning_the_dnssuffix_extra_text_is_truncatedtest_overflow_when_assigning_the_dnssuffix_extra_text_is_truncatedtest_overflow_when_assigning_the_dnssuffix_extra_text_is_truncatedtest_overflow_when_assigning_the_dnssuffix_extra_text_is") == 0);

    assert(num_shards == 3);
    assert(strcmp(shards[0], "test_short_shard") == 0);
    assert(strcmp(shards[1], "test_long_shard_xf00fxf00fxf00f") == 0);
    assert(strcmp(shards[2], "test_overflow_shard_extra_text_is_truncated") == 0);
}


void test_get_config_file()
{
    char shortname[16];
    int rc = get_config_file("mydb", shortname, sizeof(shortname), 0);
    assert(rc == -1); //does not fit

    char filename[PATH_MAX];
    rc = get_config_file(NULL, filename, sizeof(filename), 0);
    /* NULL dbname is no longer permitted. */
    assert(rc == -1);

    setenv("COMDB2_ROOT", "myroot", 1);
    rc = get_config_file("mydb", filename, sizeof(filename), 0);
    assert(rc == 0);
    assert(strcmp(filename, "myroot/etc/cdb2/config.d/mydb.cfg") == 0);
}


/* exact-sized copy so asan traps a read past the terminating nul */
static char *heap_copy(const char *s)
{
    size_t n = strlen(s) + 1;
    char *p = malloc(n);
    assert(p != NULL);
    memcpy(p, s, n);
    return p;
}

void test_cdb2_read_line_buf()
{
    char *buf = heap_copy("alpha\nbeta gamma\n\n   delta\n");
    char line[64];
    int chrno = 0;

    assert(cdb2_read_line(line, sizeof(line), NULL, buf, &chrno) == 5);
    assert(strcmp(line, "alpha") == 0);

    assert(cdb2_read_line(line, sizeof(line), NULL, buf, &chrno) == 10);
    assert(strcmp(line, "beta gamma") == 0);

    /* blank lines and leading blanks are skipped */
    assert(cdb2_read_line(line, sizeof(line), NULL, buf, &chrno) == 5);
    assert(strcmp(line, "delta") == 0);

    /* once exhausted chrno stays parked on the nul instead of running off the end */
    int end = chrno;
    assert(buf[end] == '\0');
    for (int i = 0; i < 4; i++) {
        assert(cdb2_read_line(line, sizeof(line), NULL, buf, &chrno) == -1);
        assert(chrno == end);
    }

    free(buf);
}

void test_cdb2_read_line_no_trailing_newline()
{
    char *buf = heap_copy("first\nlast");
    char line[64];
    int chrno = 0;

    assert(cdb2_read_line(line, sizeof(line), NULL, buf, &chrno) == 5);
    assert(strcmp(line, "first") == 0);

    assert(cdb2_read_line(line, sizeof(line), NULL, buf, &chrno) == 4);
    assert(strcmp(line, "last") == 0);

    assert(chrno == (int)strlen("first\nlast"));
    assert(cdb2_read_line(line, sizeof(line), NULL, buf, &chrno) == -1);
    assert(chrno == (int)strlen("first\nlast"));

    free(buf);
}

void test_cdb2_read_line_fits_exactly()
{
    const int maxlen = 8;
    char *buf = heap_copy("0123456\nnext\n");
    char *line = malloc(maxlen); /* exact size: asan traps a write past line[maxlen-1] */
    int chrno = 0;

    assert(cdb2_read_line(line, maxlen, NULL, buf, &chrno) == maxlen - 1);
    assert(strcmp(line, "0123456") == 0);

    assert(cdb2_read_line(line, maxlen, NULL, buf, &chrno) == 4);
    assert(strcmp(line, "next") == 0);

    assert(cdb2_read_line(line, maxlen, NULL, buf, &chrno) == -1);

    free(line);
    free(buf);
}

void test_cdb2_read_line_tiny_maxlen()
{
    char *buf = heap_copy("abc\n");
    char *line = malloc(1);
    int chrno = 0;

    assert(cdb2_read_line(line, 1, NULL, buf, &chrno) == -1);
    assert(cdb2_read_line(line, 0, NULL, buf, &chrno) == -1);
    assert(chrno == 0);

    free(line);
    free(buf);
}

void test_cdb2_read_line_truncates()
{
    const int maxlen = 8;
    char *buf = heap_copy("0123456789abcdef\ntail\n");
    char *line = malloc(maxlen);
    int chrno = 0;

    int rc = cdb2_read_line(line, maxlen, NULL, buf, &chrno);
    assert(rc == maxlen - 1);
    assert((int)strlen(line) == rc); /* truncated lines are still nul terminated */
    assert(strcmp(line, "0123456") == 0);

    /* the remainder comes back on subsequent calls */
    assert(cdb2_read_line(line, maxlen, NULL, buf, &chrno) == 7);
    assert(strcmp(line, "789abcd") == 0);
    assert(cdb2_read_line(line, maxlen, NULL, buf, &chrno) == 2);
    assert(strcmp(line, "ef") == 0);
    assert(cdb2_read_line(line, maxlen, NULL, buf, &chrno) == 4);
    assert(strcmp(line, "tail") == 0);
    assert(cdb2_read_line(line, maxlen, NULL, buf, &chrno) == -1);

    free(line);
    free(buf);
}

void test_cdb2_read_line_guard()
{
    struct {
        char line[8];
        char guard[8];
    } b;
    char *buf = heap_copy("0123456\n0123456789\n");
    int chrno = 0;

    memset(&b, 0x7f, sizeof(b));
    assert(cdb2_read_line(b.line, sizeof(b.line), NULL, buf, &chrno) == 7);
    assert(strcmp(b.line, "0123456") == 0);

    assert(cdb2_read_line(b.line, sizeof(b.line), NULL, buf, &chrno) == 7);
    assert(strcmp(b.line, "0123456") == 0);

    for (size_t i = 0; i < sizeof(b.guard); i++)
        assert(b.guard[i] == (char)0x7f);

    free(buf);
}

void test_cdb2_read_line_stream()
{
    const char *tmpdir = getenv("TMPDIR");
    char path[PATH_MAX];
    snprintf(path, sizeof(path), "%s/cdb2api_read_line_XXXXXX", tmpdir ? tmpdir : "/tmp");

    int fd = mkstemp(path);
    assert(fd >= 0);
    const char *contents = "alpha\n\n  beta\n0123456\nlast";
    assert(write(fd, contents, strlen(contents)) == (ssize_t)strlen(contents));
    close(fd);

    COMDB2BUF *s = cdb2_cdb2buf_openread(path);
    assert(s != NULL);

    int unused = 0;
    char line[64];

    assert(cdb2_read_line(line, sizeof(line), s, NULL, &unused) == 5);
    assert(strcmp(line, "alpha") == 0);

    assert(cdb2_read_line(line, sizeof(line), s, NULL, &unused) == 4);
    assert(strcmp(line, "beta") == 0);

    char *small = malloc(8);
    assert(cdb2_read_line(small, 8, s, NULL, &unused) == 7);
    assert(strcmp(small, "0123456") == 0);
    free(small);

    /* final line has no newline, EOF ends it */
    assert(cdb2_read_line(line, sizeof(line), s, NULL, &unused) == 4);
    assert(strcmp(line, "last") == 0);

    assert(cdb2_read_line(line, sizeof(line), s, NULL, &unused) == -1);
    assert(cdb2_read_line(line, sizeof(line), s, NULL, &unused) == -1);

    cdb2buf_close(s);
    unlink(path);
}

/* a config line that exactly fills read_comdb2db_cfg's line[] must not overflow
   it, and parsing must resume sanely on the following line */
static void read_comdb2db_cfg_with_line_of_len(int len)
{
    cdb2_hndl_tp hndl;
    char comdb2db_hosts[10][CDB2HOSTNAME_LEN];
    char db_hosts[10][CDB2HOSTNAME_LEN];
    char shards[10][DBNAME_LEN];
    int num_hosts = 0, comdb2db_num = 0, num_db_hosts = 0, dbnum = 0;
    int num_shards = 0, dbname_found = 0, comdb2db_found = 0;

    const char *tail = "\nmydb:n1,n2\n";
    char *buf = malloc(len + strlen(tail) + 1);
    assert(buf != NULL);
    memset(buf, 'z', len);
    strcpy(buf + len, tail);

    read_comdb2db_cfg(&hndl, NULL, "comdb2dbnm", buf, comdb2db_hosts, &num_hosts, &comdb2db_num, "mydb", db_hosts,
                      &num_db_hosts, &dbnum, &dbname_found, &comdb2db_found, shards, &num_shards);

    assert(num_hosts == 0);
    assert(num_db_hosts == 2);
    assert(strcmp(db_hosts[0], "n1") == 0);
    assert(strcmp(db_hosts[1], "n2") == 0);

    free(buf);
}

void test_read_comdb2db_cfg_long_line()
{
    const int linesz = PATH_MAX > 2048 ? PATH_MAX : 2048;
    read_comdb2db_cfg_with_line_of_len(linesz - 2);
    read_comdb2db_cfg_with_line_of_len(linesz - 1);
    read_comdb2db_cfg_with_line_of_len(linesz);
    read_comdb2db_cfg_with_line_of_len(linesz + 1);
    read_comdb2db_cfg_with_line_of_len(linesz * 2);
}

void test_cdb2_string_escape()
{
    const char *emptyStr = "";
    char *testEmptyStr = cdb2_string_escape(NULL, emptyStr);
    assert(strcmp(testEmptyStr, "''") == 0);
    free(testEmptyStr);
    
    const char *simpleStr = "Hello world!";
    char *testSimpleStr = cdb2_string_escape(NULL, simpleStr);
    assert(strcmp(testSimpleStr, "'Hello world!'") == 0);
    free(testSimpleStr);
    
    const char* complexStr = "'As quirky joke, chefs won't pay devil magic zebra tax.''";
    char *testComplexStr = cdb2_string_escape(NULL, complexStr);
    assert(strcmp(testComplexStr, "'''As quirky joke, chefs won''t pay devil magic zebra tax.'''''") == 0);
    free(testComplexStr);
}


enum { TZ_DT, TZ_DTUS, TZ_DT_SHORT, TZ_CSTRING, TZ_DT_UTC, TZ_DT_EMPTY, TZ_NCOLS };

static void check_tzname_columns(cdb2_hndl_tp *hndl, uint8_t **bufs)
{
    cdb2_client_datetime_t *dt = cdb2_column_value(hndl, TZ_DT);
    assert((uint8_t *)dt == bufs[TZ_DT]);
    assert(dt->tzname[CDB2_MAX_TZNAME - 1] == '\0');
    assert(strlen(dt->tzname) == CDB2_MAX_TZNAME - 1);

    cdb2_client_datetimeus_t *dtus = cdb2_column_value(hndl, TZ_DTUS);
    assert((uint8_t *)dtus == bufs[TZ_DTUS]);
    assert(dtus->tzname[CDB2_MAX_TZNAME - 1] == '\0');
    assert(strlen(dtus->tzname) == CDB2_MAX_TZNAME - 1);

    /* too short to read as a struct: not returned, and not written to */
    assert(cdb2_column_value(hndl, TZ_DT_SHORT) == NULL);
    for (size_t i = 0; i < sizeof(cdb2_client_datetime_t) - 1; ++i)
        assert(bufs[TZ_DT_SHORT][i] == 'x');

    assert(cdb2_column_value(hndl, TZ_DT_EMPTY) == NULL);

    uint8_t *cstr = cdb2_column_value(hndl, TZ_CSTRING);
    for (size_t i = 0; i < sizeof(cdb2_client_datetime_t); ++i)
        assert(cstr[i] == 'x');

    cdb2_client_datetime_t *utc = cdb2_column_value(hndl, TZ_DT_UTC);
    assert(strcmp(utc->tzname, "UTC") == 0);
    assert(utc->msec == 123);
}

void test_cdb2_column_value_terminates_tzname()
{
    int types[TZ_NCOLS] = {CDB2_DATETIME, CDB2_DATETIMEUS, CDB2_DATETIME, CDB2_CSTRING, CDB2_DATETIME, CDB2_DATETIME};
    size_t lens[TZ_NCOLS] = {sizeof(cdb2_client_datetime_t), sizeof(cdb2_client_datetimeus_t),
                             sizeof(cdb2_client_datetime_t) - 1, sizeof(cdb2_client_datetime_t),
                             sizeof(cdb2_client_datetime_t), 0};
    CDB2SQLRESPONSE__Column hdr[TZ_NCOLS], *hdrp[TZ_NCOLS];
    CDB2SQLRESPONSE__Column col[TZ_NCOLS], *colp[TZ_NCOLS];
    ProtobufCBinaryData flat[TZ_NCOLS];
    protobuf_c_boolean isnulls[TZ_NCOLS] = {0};
    uint8_t *bufs[TZ_NCOLS];

    CDB2SQLRESPONSE first, last;
    cdb2__sqlresponse__init(&first);
    first.n_value = TZ_NCOLS;
    first.value = hdrp;

    cdb2_hndl_tp *hndl = calloc(1, sizeof(*hndl));
    hndl->firstresponse = &first;
    hndl->lastresponse = &last;

    for (int pass = 0; pass < 2; ++pass) {
        for (int i = 0; i < TZ_NCOLS; ++i) {
            bufs[i] = malloc(lens[i]);
            memset(bufs[i], 'x', lens[i]);
            cdb2__sqlresponse__column__init(&hdr[i]);
            hdr[i].has_type = 1;
            hdr[i].type = types[i];
            hdrp[i] = &hdr[i];
            cdb2__sqlresponse__column__init(&col[i]);
            col[i].value.len = lens[i];
            col[i].value.data = bufs[i];
            colp[i] = &col[i];
            flat[i] = col[i].value;
        }
        cdb2_client_datetime_t *utc = (cdb2_client_datetime_t *)bufs[TZ_DT_UTC];
        utc->msec = 123;
        strcpy(utc->tzname, "UTC");

        cdb2__sqlresponse__init(&last);
        if (pass == 0) {
            last.n_value = TZ_NCOLS;
            last.value = colp;
        } else {
            last.has_flat_col_vals = 1;
            last.flat_col_vals = 1;
            last.n_values = last.n_isnulls = TZ_NCOLS;
            last.values = flat;
            last.isnulls = isnulls;
        }
        check_tzname_columns(hndl, bufs);
        for (int i = 0; i < TZ_NCOLS; ++i)
            free(bufs[i]);
    }

    /* no column metadata: value is returned untouched */
    hndl->firstresponse = NULL;
    uint8_t raw[sizeof(cdb2_client_datetime_t)];
    memset(raw, 'x', sizeof(raw));
    cdb2__sqlresponse__init(&last);
    cdb2__sqlresponse__column__init(&col[0]);
    col[0].value.len = sizeof(raw);
    col[0].value.data = raw;
    colp[0] = &col[0];
    last.n_value = 1;
    last.value = colp;
    assert(cdb2_column_value(hndl, 0) == raw);
    assert(raw[sizeof(raw) - 1] == 'x');

    free(hndl);
}

enum { EV_CSTRING, EV_BLOB, EV_NULL_CSTRING, EV_HELLO, EV_NCOLS };

void test_cdb2_column_size_empty_values()
{
    int types[EV_NCOLS] = {CDB2_CSTRING, CDB2_BLOB, CDB2_CSTRING, CDB2_CSTRING};
    CDB2SQLRESPONSE__Column hdr[EV_NCOLS], *hdrp[EV_NCOLS];
    CDB2SQLRESPONSE__Column col[EV_NCOLS], *colp[EV_NCOLS];
    ProtobufCBinaryData flat[EV_NCOLS];
    protobuf_c_boolean isnulls[EV_NCOLS] = {0};
    char hello[] = "hello";

    CDB2SQLRESPONSE first, last;
    cdb2__sqlresponse__init(&first);
    first.n_value = EV_NCOLS;
    first.value = hdrp;
    for (int i = 0; i < EV_NCOLS; ++i) {
        cdb2__sqlresponse__column__init(&hdr[i]);
        hdr[i].has_type = 1;
        hdr[i].type = types[i];
        hdrp[i] = &hdr[i];
        cdb2__sqlresponse__column__init(&col[i]);
        colp[i] = &col[i];
    }
    col[EV_NULL_CSTRING].has_isnull = 1;
    col[EV_NULL_CSTRING].isnull = 1;
    isnulls[EV_NULL_CSTRING] = 1;
    col[EV_HELLO].value.len = sizeof(hello);
    col[EV_HELLO].value.data = (uint8_t *)hello;
    for (int i = 0; i < EV_NCOLS; ++i)
        flat[i] = col[i].value;

    cdb2_hndl_tp *hndl = calloc(1, sizeof(*hndl));
    hndl->firstresponse = &first;
    hndl->lastresponse = &last;

    for (int pass = 0; pass < 2; ++pass) {
        cdb2__sqlresponse__init(&last);
        if (pass == 0) {
            last.n_value = EV_NCOLS;
            last.value = colp;
        } else {
            last.has_flat_col_vals = 1;
            last.flat_col_vals = 1;
            last.n_values = last.n_isnulls = EV_NCOLS;
            last.values = flat;
            last.isnulls = isnulls;
        }

        /* a crafted empty non-null cstring must still look like "" with its NUL */
        assert(strcmp(cdb2_column_value(hndl, EV_CSTRING), "") == 0);
        assert(cdb2_column_size(hndl, EV_CSTRING) == 1);

        assert(cdb2_column_value(hndl, EV_BLOB) != NULL);
        assert(cdb2_column_size(hndl, EV_BLOB) == 0);

        assert(cdb2_column_value(hndl, EV_NULL_CSTRING) == NULL);
        assert(cdb2_column_size(hndl, EV_NULL_CSTRING) == 0);

        assert(strcmp(cdb2_column_value(hndl, EV_HELLO), "hello") == 0);
        assert(cdb2_column_size(hndl, EV_HELLO) == sizeof(hello));
    }

    free(hndl);
}

/* 32-bit clients computed tv_sec * 1000 in 32 bits: within api_call_timeout of
 * 2^31 ms (mod 2^32) the deadline wrapped negative and every call timed out at once. */
void test_api_call_timeout_32bit_wrap()
{
    const int32_t starts[] = {
        1797443700, /* 2026-12-16 17:55:00 UTC, inside the window */
        1801738667, /* 2027-02-04 10:57:47 UTC, next window */
        1797443812, /* 2s before the wrap: the call spans it */
        1797443814, /* just after the wrap */
    };
    cdb2_hndl_tp *hndl = calloc(1, sizeof(*hndl));
    hndl->api_call_timeout = 120000;

    for (size_t i = 0; i < sizeof(starts) / sizeof(starts[0]); i++) {
        fake_now_sec = starts[i];
        set_max_call_time(hndl);
        long long start_ms = (long long)starts[i] * 1000;
        assert(hndl->max_call_time >= start_ms + hndl->api_call_timeout);
        assert(hndl->max_call_time < start_ms + hndl->api_call_timeout + 1000);
        assert(!is_api_call_timedout(hndl));
        assert(get_call_timeout(hndl, 60000) == 60000);

        /* the deadline still expires once api_call_timeout has passed */
        fake_now_sec = starts[i] + 121;
        assert(is_api_call_timedout(hndl));
        assert(get_call_timeout(hndl, 60000) == 1);
    }

    fake_now_sec = 0;
    free(hndl);
}

int main(int argc, char *argv[])
{
    int rc = 0;
    printf("starting unit test\n");
    assert(1 == 1);

    test_is_sql_read();
    test_do_init_once();

    test_cdb2_set_max_retries();

    test_cdb2_hndl_set_max_retries();

    test_cdb2_set_direct_connect_retries();
    test_cdb2_hndl_set_direct_connect_retries();

    test_cdb2_set_comdb2db_config();

    test_read_comdb2db_cfg();

    test_cdb2_read_line_buf();
    test_cdb2_read_line_no_trailing_newline();
    test_cdb2_read_line_fits_exactly();
    test_cdb2_read_line_tiny_maxlen();
    test_cdb2_read_line_truncates();
    test_cdb2_read_line_guard();
    test_cdb2_read_line_stream();
    test_read_comdb2db_cfg_long_line();

    test_get_config_file();

    test_cdb2_string_escape();

    test_cdb2_column_value_terminates_tzname();
    test_cdb2_column_size_empty_values();

    test_api_call_timeout_32bit_wrap();

    printf("finished succesfully\n");
    return rc;
}
