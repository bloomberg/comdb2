/*
 * simpleauth_test - run SQL queries with a given principal identity
 *
 * Usage: simpleauth_test <dbname> <principal> <sql> [sql2] [sql3] ...
 *
 * Constructs a dummy IdentityBlob with the given principal string,
 * sets it on the cdb2api handle, and runs the queries. When multiple
 * SQL statements are provided, they all run on the same connection
 * handle, exercising auth reuse (allow_old_authn). Prints results
 * to stdout; exits 0 on success, 1 on failure. A principal ending in
 * ":exp:<epoch>" sends "exp:<epoch>" as the identity data instead.
 * An argument "@id=<principal>" switches the identity for later statements;
 * "@noid" sends later statements without an identity.
 */
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <csignal>

extern "C" {
#include <cdb2api.h>
#include <cdb2api_hndl.h>
}

static CDB2SQLQUERY__IdentityBlob *make_id(const char *principal)
{
    auto *id = static_cast<CDB2SQLQUERY__IdentityBlob *>(calloc(1, sizeof(CDB2SQLQUERY__IdentityBlob)));
    cdb2__sqlquery__identity_blob__init(id);
    id->principal = strdup(principal);
    id->majorversion = 1;
    id->minorversion = 0;
    char *exp = strstr(id->principal, ":exp:");
    if (exp)
        *exp++ = '\0';
    id->data.data = reinterpret_cast<uint8_t *>(strdup(exp ? exp : "dummy"));
    id->data.len = strlen(reinterpret_cast<char *>(id->data.data));
    return id;
}

static void free_id(CDB2SQLQUERY__IdentityBlob *id)
{
    free(id->principal);
    free(id->data.data);
    free(id);
}

static int run_query(cdb2_hndl_tp *hndl, const char *sql)
{
    int rc = cdb2_run_statement(hndl, sql);
    if (rc) {
        fprintf(stderr, "[%s] failed with rc %d %s\n", sql, rc, cdb2_errstr(hndl));
        return 1;
    }

    int ncols = cdb2_numcolumns(hndl);
    while ((rc = cdb2_next_record(hndl)) == CDB2_OK) {
        printf("(");
        for (int i = 0; i < ncols; i++) {
            if (i > 0)
                printf(", ");
            const char *name = cdb2_column_name(hndl, i);
            void *val = cdb2_column_value(hndl, i);
            int type = cdb2_column_type(hndl, i);
            if (val == nullptr) {
                printf("%s=NULL", name);
            } else if (type == CDB2_INTEGER) {
                printf("%s=%lld", name, *static_cast<long long *>(val));
            } else if (type == CDB2_REAL) {
                printf("%s=%f", name, *static_cast<double *>(val));
            } else if (type == CDB2_CSTRING) {
                printf("%s='%s'", name, static_cast<char *>(val));
            } else {
                printf("%s=<binary>", name);
            }
        }
        printf(")\n");
    }

    if (rc != CDB2_OK_DONE) {
        fprintf(stderr, "[%s] failed with rc %d %s\n", sql, rc, cdb2_errstr(hndl));
        return 1;
    }
    return 0;
}

int main(int argc, char **argv)
{
    signal(SIGPIPE, SIG_IGN);

    if (argc < 4) {
        fprintf(stderr, "Usage: %s <dbname> <principal> <sql> [sql2] ...\n", argv[0]);
        return 1;
    }

    const char *dbname = argv[1];
    const char *principal = argv[2];

    char *conf = getenv("CDB2_CONFIG");
    if (conf)
        cdb2_set_comdb2db_config(conf);

    cdb2_hndl_tp *hndl = nullptr;
    int rc = cdb2_open(&hndl, dbname, "default", 0);
    if (rc) {
        fprintf(stderr, "cdb2_open failed: %s\n", cdb2_errstr(hndl));
        return 1;
    }

    /* Build a dummy IdentityBlob with the given principal */
    CDB2SQLQUERY__IdentityBlob *id = make_id(principal);
    hndl->id_blob = id;

    int failed = 0;
    for (int i = 3; i < argc; i++) {
        if (strncmp(argv[i], "@id=", 4) == 0) {
            free_id(id);
            hndl->id_blob = id = make_id(argv[i] + 4);
            continue;
        }
        if (strcmp(argv[i], "@noid") == 0) {
            hndl->id_blob = nullptr;
            continue;
        }
        if (run_query(hndl, argv[i])) {
            failed = 1;
            break;
        }
    }

    free_id(id);
    hndl->id_blob = nullptr;
    cdb2_close(hndl);
    return failed;
}
