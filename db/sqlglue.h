#ifndef SQLGLUE_H
#define SQLGLUE_H

#include <list.h>
#include <stdint.h>
#include <blob_buffer.h>

struct sqlthdstate;
struct sqlclntstate;
struct sqlite3_context;
struct sqlite3_value;
struct sqlite3;
struct dbtable;
struct dbenv;
struct field;
struct bias_info;

struct schema_mem {
    struct schema *sc;
    Mem *min;
    Mem *mout;
    int old_col0_overwrite; /* copy each result's type onto min[0], as builds before the CHECK fix did */
};

struct mem_info {
    struct schema *s;
    Mem *m;
    int null;
    int *nblobs;
    struct field_conv_opts_tz *convopts;
    const char *tzname;
    blob_buffer_t *outblob;
    int maxblobs;
    struct convert_failure *fail_reason;
    int fldidx;
    /* Per-table maximum blob/vutf8 length, checked against the *uncompressed*
     * sqlite value in mem_to_ondisk() before it is packed/compressed.  0 means
     * "unknown" -- fall back to the coarse MAXBLOBLENGTH2 upper bound. */
    unsigned int max_blob_length;
};

typedef struct {
    struct sqlthdstate *thd;
    char *name;
} lua_func_arg_t;

struct lua_func_t {
    char *name;
    int flags;
    LINKC_T(struct lua_func_t) lnk;
};
int lua_func_list_free(void * list);

void get_sfuncs(listc_t* funcs);
void get_afuncs(listc_t* funcs);
 
int find_lua_sfunc(const char *);
int find_lua_afunc(const char *);

void lua_func(struct sqlite3_context *, int, struct sqlite3_value **);

void lua_step(struct sqlite3_context *, int, struct sqlite3_value **);
void lua_final(struct sqlite3_context *);

int osql_delrec_qdb(struct sqlclntstate *, char *, uint64_t);
int lua_sfunc_used(const char *func, char**tbl);

int resolve_sfuncs_for_table(struct sqlite3 *db, struct dbtable *tbl);
int resolve_sfuncs_for_db(struct dbenv* thedb);

void start_stat4dump_thread(void);

int mem_to_ondisk(void *outbuf, const struct field *f, struct mem_info *info, struct bias_info *bias_info);

#endif
