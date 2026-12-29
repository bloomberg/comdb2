#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <ctype.h>
#include <unistd.h>
#include <fcntl.h>

#include <cdb2api.h>

static void *my_simple_hook(cdb2_hndl_tp *hndl, void *user_arg, int argc, void **argv)
{
    puts((char *)user_arg);
    if (argc > 0)
        puts((char *)argv[0]);
    return NULL;
}

static void *my_arg_hook(cdb2_hndl_tp *hndl, void *user_arg, int argc, void **argv)
{
    printf("SQL is %s\n", (char *)argv[0]);
    return NULL;
}

static void *my_rc_hook(cdb2_hndl_tp *hndl, void *user_arg, int argc, void **argv)
{
    printf("RC is %d\n", (int)(intptr_t)argv[0]);
    return NULL;
}

static void *my_overwrite_rc_hook(cdb2_hndl_tp *hndl, void *user_arg, int argc, void **argv)
{
    return (void*)(intptr_t)(-1);
}

static void *my_fp_hook(cdb2_hndl_tp *hndl, void *user_arg, int argc, void **argv)
{
    printf("FP is %s\n", (char *)argv[0]);
    return NULL;
}

static void *my_hostname_hook(cdb2_hndl_tp *hndl, void *user_arg, int argc, void **argv)
{
    /* If there's no hostname, abort */
    if (argv[0] == NULL || ((char *)argv[0])[0] == '\0')
        abort();
    return NULL;
}

static char *resolved_dbtype = NULL;
static void *my_dbtype_hook(cdb2_hndl_tp *hndl, void *user_arg, int argc, void **argv)
{
    char *got = (char *)argv[0];
    if (strcasecmp(got, "default") != 0) {
        free(resolved_dbtype);
        resolved_dbtype = strdup(got);
    }

    if (strcasecmp(got, "default") == 0)
        puts("DBTYPE is unresolved");
    else if (strcasecmp(got, "local") == 0 || strcasecmp(got, "testsuite") == 0)
        puts("DBTYPE is resolved");
    else
        printf("DBTYPE is %s\n", got);
    return NULL;
}

static cdb2_event *init_once_event;

static void register_once(void)
{
    static int inited = 0;

    if (inited)
        return;

    init_once_event = cdb2_register_event(NULL, CDB2_BEFORE_SEND_QUERY, 0, my_simple_hook, "HELLO", 0);

    inited = 1;
}

static int TEST_init_once_registration(const char *db, const char *tier)
{
    extern void (*cdb2_install)(void);
    cdb2_install = register_once;
    return 0;
}

static int TEST_simple_register_unregister(const char *db, const char *tier)
{
    int rc;
    cdb2_event *e1, *e2, *e3, *e4, *e5, *e6, *e7, *e8;
    cdb2_hndl_tp *hndl = NULL;

    cdb2_open(&hndl, db, tier, 0);
    e1 = cdb2_register_event(NULL, CDB2_BEFORE_SEND_QUERY, 0, my_simple_hook, "1", 0);
    e2 = cdb2_register_event(NULL, CDB2_BEFORE_SEND_QUERY, 0, my_simple_hook, "2", 0);
    e3 = cdb2_register_event(NULL, CDB2_BEFORE_SEND_QUERY, 0, my_simple_hook, "3", 0);
    e4 = cdb2_register_event(NULL, CDB2_BEFORE_SEND_QUERY, 0, my_simple_hook, "4", 0);
    e5 = cdb2_register_event(hndl, CDB2_BEFORE_SEND_QUERY, 0, my_simple_hook, "5", 0);
    e6 = cdb2_register_event(hndl, CDB2_BEFORE_SEND_QUERY, 0, my_simple_hook, "6", 0);
    e7 = cdb2_register_event(hndl, CDB2_BEFORE_SEND_QUERY, 0, my_simple_hook, "7", 0);
    e8 = cdb2_register_event(hndl, CDB2_BEFORE_SEND_QUERY, 0, my_simple_hook, "8", 0);

    cdb2_run_statement(hndl, "SELECT 1");
    while ((rc = cdb2_next_record(hndl)) == CDB2_OK);
    if (rc != CDB2_OK_DONE)
        return 1;

    cdb2_unregister_event(NULL, init_once_event);
    puts("------");

    cdb2_unregister_event(NULL, e3);
    cdb2_run_statement(hndl, "SELECT 1");
    while ((rc = cdb2_next_record(hndl)) == CDB2_OK);
    if (rc != CDB2_OK_DONE)
        return 1;

    puts("------");

    cdb2_unregister_event(NULL, e1);
    cdb2_unregister_event(NULL, e2);
    cdb2_unregister_event(NULL, e4);
    cdb2_unregister_event(hndl, e6);
    cdb2_run_statement(hndl, "SELECT 1");
    while ((rc = cdb2_next_record(hndl)) == CDB2_OK);
    if (rc != CDB2_OK_DONE)
        return 1;

    puts("------");

    cdb2_unregister_event(hndl, e5);
    cdb2_unregister_event(hndl, e6);
    cdb2_unregister_event(hndl, e8);
    cdb2_run_statement(hndl, "SELECT 1");
    while ((rc = cdb2_next_record(hndl)) == CDB2_OK);
    if (rc != CDB2_OK_DONE)
        return 1;
    cdb2_unregister_event(hndl, e7);
    cdb2_close(hndl);
    return 0;
}

static int TEST_arg_events(const char *db, const char *tier)
{
    int rc;
    cdb2_event *e;
    cdb2_hndl_tp *hndl = NULL;

    cdb2_open(&hndl, db, tier, 0);
    e = cdb2_register_event(hndl, CDB2_BEFORE_SEND_QUERY, 0, my_arg_hook, NULL, 1, CDB2_SQL);
    cdb2_run_statement(hndl, "SELECT 1");
    while ((rc = cdb2_next_record(hndl)) == CDB2_OK);
    cdb2_unregister_event(hndl, e);
    cdb2_close(hndl);
    if (rc != CDB2_OK_DONE)
        return 1;
    return 0;
}

static int TEST_modify_rc_event(const char *db, const char *tier)
{
    int rc;
    cdb2_event *e;
    cdb2_hndl_tp *hndl = NULL;

    e = cdb2_register_event(NULL, CDB2_BEFORE_SEND_QUERY, CDB2_OVERWRITE_RETURN_VALUE, my_overwrite_rc_hook, NULL, 0, NULL);
    cdb2_open(&hndl, db, tier, 0);
    rc = cdb2_run_statement(hndl, "SELECT 1");
    if (rc == 0)
        return 1;
    puts(cdb2_errstr(hndl));
    cdb2_unregister_event(NULL, e);
    rc = cdb2_run_statement(hndl, "SELECT 1");
    e = cdb2_register_event(hndl, CDB2_AFTER_READ_RECORD, CDB2_OVERWRITE_RETURN_VALUE, my_overwrite_rc_hook, NULL, 0, NULL);
    while ((rc = cdb2_next_record(hndl)) == CDB2_OK);
    if (rc == CDB2_OK_DONE)
        return 1;
    puts(cdb2_errstr(hndl));
    cdb2_unregister_event(hndl, e);
    cdb2_close(hndl);
    return 0;
}

static void *my_overwrite_user_arg_hook(cdb2_hndl_tp *hndl, void *user_arg, int argc, void **argv)
{
    static int cnt = 0;
    if (argc == 0) {
        ++cnt;
        return (void*)(intptr_t)cnt;
    }

    printf("%d, %s\n", (int)(intptr_t)user_arg, argv[0] == NULL ? "nil" : (char *)argv[0]);
    return NULL;
}

static int TEST_modify_user_arg_event(const char *db, const char *tier)
{
    cdb2_event *e1, *e2;
    cdb2_hndl_tp *h1 = NULL, *h2 = NULL;

    e1 = cdb2_register_event(NULL, CDB2_BEFORE_SEND_QUERY, CDB2_AS_HANDLE_SPECIFIC_ARG, my_overwrite_user_arg_hook, NULL, 0, NULL);
    e2 = cdb2_register_event(NULL, CDB2_AFTER_SEND_QUERY, 0, my_overwrite_user_arg_hook, NULL, 1, CDB2_SQL);
    cdb2_open(&h1, db, tier, 0);
    cdb2_run_statement(h1, "SELECT 1");
    cdb2_open(&h2, db, tier, 0);
    cdb2_run_statement(h2, "SELECT 2");
    cdb2_unregister_event(NULL, e1);
    cdb2_unregister_event(NULL, e2);
    cdb2_close(h1);
    cdb2_close(h2);
    return 0;
}

static int TEST_open_close_event(const char *db, const char *tier)
{
    cdb2_hndl_tp *h1, *h2;
    cdb2_event *e1, *e2;
    e1 = cdb2_register_event(NULL, CDB2_AT_OPEN, CDB2_AS_HANDLE_SPECIFIC_ARG, my_overwrite_user_arg_hook, NULL, 0);
    e2 = cdb2_register_event(NULL, CDB2_AT_CLOSE, 0, my_overwrite_user_arg_hook, NULL, 1, CDB2_SQL);
    cdb2_open(&h1, db, tier, 0);
    cdb2_open(&h2, db, tier, 0);
    cdb2_close(h1);
    cdb2_close(h2);
    cdb2_unregister_event(NULL, e1);
    cdb2_unregister_event(NULL, e2);
    return 0;
}

static int TEST_run_stmt_next_record_events(const char *db, const char *tier)
{
    int rc;
    cdb2_hndl_tp *h;
    cdb2_event *e1, *e2, *e3, *e4;
    cdb2_open(&h, db, tier, 0);
    e1 = cdb2_register_event(h, CDB2_AT_EXIT_RUN_STATEMENT, 0, my_arg_hook, NULL, 1, CDB2_SQL);
    e2 = cdb2_register_event(h, CDB2_AT_EXIT_RUN_STATEMENT, 0, my_fp_hook, NULL, 1, CDB2_FINGERPRINT);
    e3 = cdb2_register_event(h, CDB2_AT_EXIT_NEXT_RECORD, 0, my_rc_hook, NULL, 1, CDB2_RETURN_VALUE);
    e4 = cdb2_register_event(h, CDB2_AT_EXIT_RUN_STATEMENT, 0, my_hostname_hook, NULL, 1, CDB2_HOSTNAME);
    cdb2_run_statement(h, "SELECT \"You may say I'm a dreamer, but I'm not the only one.\"");
    while ((rc = cdb2_next_record(h)) == CDB2_OK);
    cdb2_unregister_event(h, e1);
    cdb2_unregister_event(h, e2);
    cdb2_unregister_event(h, e3);
    cdb2_unregister_event(h, e4);
    cdb2_close(h);
    return 0;
}

static int TEST_dbtype_arg(const char *db, const char *tier)
{
    cdb2_hndl_tp *h;
    cdb2_event *e1, *e2;

    e1 = cdb2_register_event(NULL, CDB2_BEFORE_DISCOVERY, 0, my_dbtype_hook, NULL, 1, CDB2_DBTYPE);
    e2 = cdb2_register_event(NULL, CDB2_AT_OPEN, 0, my_dbtype_hook, NULL, 1, CDB2_DBTYPE);

    /* actual */
    cdb2_open(&h, db, tier, 0);
    cdb2_close(h);
    /* actual */
    cdb2_open(&h, db, resolved_dbtype, 0);
    cdb2_close(h);
    /* direct-cpu */
    cdb2_open(&h, db, "example.com", CDB2_DIRECT_CPU);
    cdb2_close(h);

    cdb2_unregister_event(NULL, e1);
    cdb2_unregister_event(NULL, e2);

    return 0;
}

static char *actual_tier = NULL;
static int set_type_rc;

static void *capture_tier_hook(cdb2_hndl_tp *hndl, void *user_arg, int argc, void **argv)
{
    free(actual_tier);
    actual_tier = strdup((char *)argv[0]);
    return NULL;
}

static void *set_type_alloc_hook(cdb2_hndl_tp *hndl, void *user_arg, int argc, void **argv)
{
    const char *got = (const char *)argv[0];
    if (strcmp(got, "default") == 0 || strcmp(got, "bogus_tier") == 0)
        printf("ALLOC tier is %s\n", got);
    else
        puts("ALLOC tier is the caller's tier");
    if (user_arg == NULL)
        return NULL;
    set_type_rc = cdb2_set_property(hndl, CDB2_PROPERTY_TYPE, user_arg);
    printf("cdb2_set_property rc %d\n", set_type_rc);
    return NULL;
}

static void *set_type_open_hook(cdb2_hndl_tp *hndl, void *user_arg, int argc, void **argv)
{
    const char *got = (const char *)argv[0];
    if (actual_tier && strcmp(got, actual_tier) == 0)
        puts("OPEN tier is the actual tier");
    else
        printf("OPEN tier is %s\n", got);
    printf("cdb2_set_property from AT_OPEN rc %d\n", cdb2_set_property(hndl, CDB2_PROPERTY_TYPE, "bogus_tier"));
    return NULL;
}

static int discovery_printed;
static void *discovery_tier_hook(cdb2_hndl_tp *hndl, void *user_arg, int argc, void **argv)
{
    if (!discovery_printed++)
        printf("DISCOVERY tier is %s\n", (char *)argv[0]);
    return NULL;
}

static void set_type_open(const char *db, const char *type, int flags, const char *target)
{
    cdb2_hndl_tp *h = NULL;
    cdb2_event *e1, *e2;
    int rc;

    e1 = cdb2_register_event(NULL, CDB2_AFTER_HNDL_ALLOC, 0, set_type_alloc_hook, (void *)target, 1, CDB2_DBTYPE);
    e2 = cdb2_register_event(NULL, CDB2_AT_OPEN, 0, set_type_open_hook, NULL, 1, CDB2_DBTYPE);
    rc = cdb2_open(&h, db, type, flags);
    printf("cdb2_open rc %d\n", rc);
    cdb2_unregister_event(NULL, e1);
    cdb2_unregister_event(NULL, e2);
    if (rc == 0 && !(flags & (CDB2_DIRECT_CPU | CDB2_ADMIN))) {
        rc = cdb2_run_statement(h, "SELECT 1");
        if (rc == 0)
            rc = cdb2_next_record(h);
        printf("SELECT 1 rc %d value %lld\n", rc, rc == CDB2_OK ? *(long long *)cdb2_column_value(h, 0) : -1LL);
    }
    cdb2_close(h);
}

/* Opens a handle whose tier does not exist: the rc and stderr depend on the host */
static void quiet_open(const char *db, const char *type)
{
    cdb2_hndl_tp *h = NULL;
    int saved_stderr, devnull;

    fflush(stdout);
    fflush(stderr);
    saved_stderr = dup(2);
    devnull = open("/dev/null", O_WRONLY);
    dup2(devnull, 2);
    cdb2_open(&h, db, type, 0);
    cdb2_close(h);
    fflush(stdout);
    dup2(saved_stderr, 2);
    close(devnull);
    close(saved_stderr);
}

static int TEST_redirect_type(const char *db, const char *tier)
{
    cdb2_hndl_tp *h;
    cdb2_event *e, *e2;
    char envname[128];
    char longtier[65];

    e = cdb2_register_event(NULL, CDB2_AT_OPEN, 0, capture_tier_hook, NULL, 1, CDB2_DBTYPE);
    cdb2_open(&h, db, tier, 0);
    cdb2_close(h);
    cdb2_unregister_event(NULL, e);
    if (actual_tier == NULL)
        return -1;

    puts("-- bogus tier redirected to the actual tier");
    set_type_open(db, "bogus_tier", 0, actual_tier);

    puts("-- default is passed unresolved");
    set_type_open(db, "default", 0, actual_tier);

    puts("-- redirect to default resolves the per-db env tier");
    snprintf(envname, sizeof(envname), "COMDB2_CONFIG_DEFAULT_TYPE_%s", db);
    setenv(envname, "env_tier", 1);
    e = cdb2_register_event(NULL, CDB2_AFTER_HNDL_ALLOC, 0, set_type_alloc_hook, "default", 1, CDB2_DBTYPE);
    e2 = cdb2_register_event(NULL, CDB2_BEFORE_DISCOVERY, 0, discovery_tier_hook, NULL, 1, CDB2_DBTYPE);
    discovery_printed = 0;
    quiet_open(db, "bogus_tier");
    cdb2_unregister_event(NULL, e);
    cdb2_unregister_event(NULL, e2);
    unsetenv(envname);

    puts("-- 64-character tier is refused");
    memset(longtier, 'x', 64);
    longtier[64] = '\0';
    set_type_open(db, actual_tier, 0, longtier);

    puts("-- direct-cpu and admin handles are refused");
    set_type_open(db, "example.com", CDB2_DIRECT_CPU, actual_tier);
    set_type_open(db, "example.com", CDB2_ADMIN, actual_tier);

    puts("-- outside a callback is refused");
    cdb2_open(&h, db, tier, 0);
    printf("cdb2_set_property rc %d\n", cdb2_set_property(h, CDB2_PROPERTY_TYPE, "bogus_tier"));
    cdb2_close(h);

    return 0;
}

static const char *test_db;

struct redirect {
    const char *dbname;
    const char *type;
    int invalid;
};

static void *set_dbname_alloc_hook(cdb2_hndl_tp *hndl, void *user_arg, int argc, void **argv)
{
    struct redirect *r = user_arg;
    if (strcmp(cdb2_dbname(hndl), "notadb") != 0)
        return NULL;
    if (r->invalid) {
        printf("unknown property rc %d\n", cdb2_set_property(hndl, (cdb2_property)99, "x"));
        printf("NULL value rc %d\n", cdb2_set_property(hndl, CDB2_PROPERTY_DBNAME, NULL));
    }
    if (r->dbname)
        printf("set dbname rc %d\n", cdb2_set_property(hndl, CDB2_PROPERTY_DBNAME, r->dbname));
    if (r->type)
        printf("set type rc %d\n", cdb2_set_property(hndl, CDB2_PROPERTY_TYPE, r->type));
    if (strcmp(cdb2_dbname(hndl), test_db) == 0)
        puts("dbname is now the test db");
    else
        printf("dbname is now %s\n", cdb2_dbname(hndl));
    return NULL;
}

static void print_connected_db(cdb2_hndl_tp *h, const char *db)
{
    const char *got;
    if (cdb2_run_statement(h, "SELECT comdb2_dbname()") != 0 || cdb2_next_record(h) != CDB2_OK) {
        printf("query failed: %s\n", cdb2_errstr(h));
        return;
    }
    got = (const char *)cdb2_column_value(h, 0);
    if (strcasecmp(got, db) == 0)
        puts("connected to the test db");
    else
        printf("connected to %s\n", got);
    while (cdb2_next_record(h) == CDB2_OK)
        ;
}

static int TEST_redirect_dbname(const char *db)
{
    cdb2_hndl_tp *h = NULL;
    cdb2_event *e, *e2;
    struct redirect r = {0};
    char upper[64], envname[128], longname[65];
    int rc;

    test_db = db;

    puts("-- unknown db redirected to the test db and tier, name is lowercased");
    snprintf(upper, sizeof(upper), "%s", db);
    for (char *p = upper; *p; p++)
        *p = toupper((unsigned char)*p);
    r.dbname = upper;
    r.type = actual_tier;
    e = cdb2_register_event(NULL, CDB2_AFTER_HNDL_ALLOC, 0, set_dbname_alloc_hook, &r, 0);
    rc = cdb2_open(&h, "notadb", "bogus_tier", 0);
    printf("cdb2_open rc %d\n", rc);
    printf("cdb2_dbname is %s\n", strcmp(cdb2_dbname(h), db) == 0 ? "the test db" : cdb2_dbname(h));
    if (rc == 0)
        print_connected_db(h, db);
    cdb2_close(h);
    cdb2_unregister_event(NULL, e);

    puts("-- per-db env tier is looked up under the new name");
    snprintf(envname, sizeof(envname), "COMDB2_CONFIG_DEFAULT_TYPE_%s", db);
    setenv(envname, "env_tier", 1);
    r.dbname = db;
    r.type = NULL;
    e = cdb2_register_event(NULL, CDB2_AFTER_HNDL_ALLOC, 0, set_dbname_alloc_hook, &r, 0);
    e2 = cdb2_register_event(NULL, CDB2_BEFORE_DISCOVERY, 0, discovery_tier_hook, NULL, 1, CDB2_DBTYPE);
    discovery_printed = 0;
    quiet_open("notadb", "default");
    cdb2_unregister_event(NULL, e);
    cdb2_unregister_event(NULL, e2);
    unsetenv(envname);

    puts("-- unknown property and NULL value are refused");
    e = cdb2_register_event(NULL, CDB2_AFTER_HNDL_ALLOC, 0, set_dbname_alloc_hook, &r, 0);
    r.dbname = NULL;
    r.type = NULL;
    r.invalid = 1;
    quiet_open("notadb", "bogus_tier");
    r.invalid = 0;
    cdb2_unregister_event(NULL, e);

    puts("-- empty and 64-character names are refused");
    memset(longname, 'x', 64);
    longname[64] = '\0';
    e = cdb2_register_event(NULL, CDB2_AFTER_HNDL_ALLOC, 0, set_dbname_alloc_hook, &r, 0);
    r.dbname = "";
    r.type = NULL;
    quiet_open("notadb", "bogus_tier");
    r.dbname = longname;
    quiet_open("notadb", "bogus_tier");
    cdb2_unregister_event(NULL, e);

    puts("-- outside a callback is refused");
    cdb2_open(&h, db, actual_tier, 0);
    printf("cdb2_set_property rc %d\n", cdb2_set_property(h, CDB2_PROPERTY_DBNAME, "notadb"));
    printf("cdb2_dbname is %s\n", strcmp(cdb2_dbname(h), db) == 0 ? "the test db" : cdb2_dbname(h));
    cdb2_close(h);

    return 0;
}

int main(int argc, char **argv)
{
    char *conf = getenv("CDB2_CONFIG");
    char *tier = "local";
    int rc;
    char *db = argv[1];

    puts("====== INIT ONCE REGISTRATION ======");
    rc = TEST_init_once_registration(db, tier);
    if (rc != 0)
        return rc;

    if (conf != NULL) {
        cdb2_set_comdb2db_config(conf);
        tier = "default";
    }

    if (argc >= 3)
        tier = argv[2];

    puts("====== SIMPLE REGISTRATION AND UNREGISTRATION ======");
    rc = TEST_simple_register_unregister(db, tier);
    if (rc != 0)
        return rc;

    puts("====== EVENT WITH ADDITIONAL INFORMATION ======");
    rc = TEST_arg_events(db, tier);
    if (rc != 0)
        return rc;

    puts("====== EVENT THAT INTERCEPTS AND OVERWRITES THE RETURN VALUE ======");
    rc = TEST_modify_rc_event(db, tier);
    if (rc != 0)
        return rc;

    puts("====== EVENT THAT OVERWRITES ITS USER ARG ======");
    rc = TEST_modify_user_arg_event(db, tier);
    if (rc != 0)
        return rc;

    puts("====== OPEN/CLOSE ======");
    rc = TEST_open_close_event(db, tier);
    if (rc != 0)
        return rc;

    puts("====== RUN STATEMENT/NEXT RECORD ======");
    rc = TEST_run_stmt_next_record_events(db, tier);
    if (rc != 0)
        return rc;

    puts("====== VERIFYING DBTYPE ARG ======");
    rc = TEST_dbtype_arg(db, tier);
    if (rc != 0)
        return rc;

    puts("====== OVERRIDE TIER AFTER HNDL ALLOC ======");
    rc = TEST_redirect_type(db, tier);
    if (rc != 0)
        return rc;

    puts("====== OVERRIDE DBNAME AFTER HNDL ALLOC ======");
    rc = TEST_redirect_dbname(db);
    if (rc != 0)
        return rc;

    return 0;
}
