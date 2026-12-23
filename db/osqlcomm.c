/*
   Copyright 2015, 2017, Bloomberg Finance L.P.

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

#include <strings.h>
#include <errno.h>
#include <poll.h>
#include <util.h>
#include "osqlcomm.h"
#include "osqlsession.h"
#include "osqlsqlthr.h"
#include "sqloffload.h"
#include "osqlcheckboard.h"
#include "osqlrepository.h"
#include "intern_strings.h"
#include "osqlblockproc.h"
#include <compile_time_assert.h>
#include <netinet/in.h>
#include <endian_core.h>
#include <alloca.h>
#include "comdb2.h"
#include "net.h"
#include "sqlstat1.h"
#include <ctrace.h>
#include "comdb2uuid.h"
#include "socket_interfaces.h"
#include "debug_switches.h"
#include <schemachange.h>
#include <genid.h>
#include <flibc.h>
#include <net_types.h>
#include <errstat.h>
#include "cron.h"
#include <bpfunc.h>
#include <strbuf.h>
#include "logmsg.h"
#include "reqlog.h"
#include "views.h"
#include "str0.h"
#include "sc_struct.h"
#include <compat.h>
#include <unistd.h>
#include "osqlsqlnet.h"
#include "sc_global.h"
#include "logical_cron.h"
#include "sqlinterfaces.h"
#include "sc_logic.h"
#include "eventlog.h"
#include <disttxn.h>
#include "fingerprint.h"
#include "sc_records.h"
#include <openssl/rand.h>

#define MAX_CLUSTER REPMAX

/**
 * NOTE: the assumption here is that there are no more comm users
 * when g_osql_ready is reset.  This is done by closing all possible
 * sqlthread and appsock threads before disabling g_osql_ready.
 *
 */
extern __thread int send_prefault_udp;
extern int gbl_prefault_udp;
extern int g_osql_ready;
extern int gbl_goslow;
extern int gbl_partial_indexes;

int gbl_toblock_random_deadlock_trans;
int gbl_toblock_random_verify_error;
int gbl_selectv_writelock = 0;
int gbl_test_sc_finalize_pause_ms = 0;
int gbl_debug_invalid_genid;
int gbl_partition_sc_reorder = 1;

extern int db_is_exiting();
extern int upsert_collision_should_force_verify_error(int flags, int ixnum);

static int osql_net_type_to_net_uuid_type(int type);
static void osql_extract_snap_info(osql_sess_t *sess, void *rpl, int rpllen);


#ifdef XMACRO_OSQL_RPL_TYPES
#   undef XMACRO_OSQL_RPL_TYPES
#endif
#define XMACRO_OSQL_RPL_TYPES(a, b, c) case a: osql_rpl_type_to_str = c; break;
#define OSQL_RPL_TYPE_TO_STR(type)                                             \
({                                                                             \
    char *osql_rpl_type_to_str  = "UNKNOWN";                                   \
    switch (type) {                                                            \
    OSQL_RPL_TYPES                                                             \
    }                                                                          \
    osql_rpl_type_to_str;                                                      \
})


const char *osql_reqtype_str(int type)
{   
    assert(0 <= type && type < MAX_OSQL_TYPES);
    return OSQL_RPL_TYPE_TO_STR(type);
}

typedef struct osql_blknds {
    char *nds[MAX_CLUSTER];        /* list of nodes to blackout in offloading */
    time_t times[MAX_CLUSTER];     /* time of blacking out */
    int n;                         /* 0..n-1 nodes valid in blknds */
    time_t delta;                  /* blackout window in seconds */
    time_t heartbeat[MAX_CLUSTER]; /* the last heartbeat received; used to
                                      select active nodes only */
    time_t delta_hbeat; /* heartbeat timestamp cannot be older than delta_hbeat
                           seconds */
} osql_blknds_t;

typedef struct osql_comm {
    void *
        handle_sibling; /* pointer to netinfo structure supporting offloading */
} osql_comm_t;

typedef struct osql_poke {
    unsigned long long rqid; /* look for this session id */
    int tstamp;              /* when this was sent */
    short from;              /* who sent this (i.e. the master) */
    short to;                /* intended offloading node */
} osql_poke_t;

typedef struct osql_poke_uuid {
    uuid_t uuid; /* look for this session id */
    int tstamp;  /* when this was sent */
} osql_poke_uuid_t;

enum { OSQLCOMM_POKE_TYPE_LEN = 8 + 4 + 2 + 2 };

enum { OSQLCOMM_POKE_UUID_TYPE_LEN = 16 + 4 };

BB_COMPILE_TIME_ASSERT(osqlcomm_poke_type_len,
                       sizeof(osql_poke_t) == OSQLCOMM_POKE_TYPE_LEN);

BB_COMPILE_TIME_ASSERT(osqlcomm_poke_uuid_type_len,
                       sizeof(osql_poke_uuid_t) == OSQLCOMM_POKE_UUID_TYPE_LEN);

static uint8_t *osqlcomm_poke_type_put(const osql_poke_t *p_poke_type,
                                       uint8_t *p_buf, const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf || OSQLCOMM_POKE_TYPE_LEN > (p_buf_end - p_buf))
        return NULL;

    p_buf = buf_put(&(p_poke_type->rqid), sizeof(p_poke_type->rqid), p_buf,
                    p_buf_end);
    p_buf = buf_put(&(p_poke_type->tstamp), sizeof(p_poke_type->tstamp), p_buf,
                    p_buf_end);
    p_buf = buf_put(&(p_poke_type->from), sizeof(p_poke_type->from), p_buf,
                    p_buf_end);
    p_buf =
        buf_put(&(p_poke_type->to), sizeof(p_poke_type->to), p_buf, p_buf_end);

    return p_buf;
}

static const uint8_t *osqlcomm_poke_type_get(osql_poke_t *p_poke_type,
                                             const uint8_t *p_buf,
                                             const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf || OSQLCOMM_POKE_TYPE_LEN > (p_buf_end - p_buf))
        return NULL;

    p_buf = buf_get(&(p_poke_type->rqid), sizeof(p_poke_type->rqid), p_buf,
                    p_buf_end);
    p_buf = buf_get(&(p_poke_type->tstamp), sizeof(p_poke_type->tstamp), p_buf,
                    p_buf_end);
    p_buf = buf_get(&(p_poke_type->from), sizeof(p_poke_type->from), p_buf,
                    p_buf_end);
    p_buf =
        buf_get(&(p_poke_type->to), sizeof(p_poke_type->to), p_buf, p_buf_end);

    return p_buf;
}

static uint8_t *osqlcomm_poke_uuid_type_put(const osql_poke_uuid_t *p_poke_type,
                                            uint8_t *p_buf,
                                            const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf || OSQLCOMM_POKE_TYPE_LEN > (p_buf_end - p_buf))
        return NULL;

    p_buf = buf_no_net_put(p_poke_type->uuid, sizeof(p_poke_type->uuid), p_buf,
                           p_buf_end);
    p_buf = buf_put(&(p_poke_type->tstamp), sizeof(p_poke_type->tstamp), p_buf,
                    p_buf_end);

    return p_buf;
}

static const uint8_t *osqlcomm_poke_uuid_type_get(osql_poke_uuid_t *p_poke_type,
                                                  const uint8_t *p_buf,
                                                  const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf || OSQLCOMM_POKE_TYPE_LEN > (p_buf_end - p_buf))
        return NULL;

    p_buf = buf_no_net_get(p_poke_type->uuid, sizeof(p_poke_type->uuid), p_buf,
                           p_buf_end);
    p_buf = buf_get(&(p_poke_type->tstamp), sizeof(p_poke_type->tstamp), p_buf,
                    p_buf_end);

    return p_buf;
}

typedef struct osql_echo {
    int nonce;
    int idx;
    unsigned long long snt;
    unsigned long long rcv;
} osql_echo_t;

enum { OSQLCOMM_ECHO_TYPE_LEN = 4 + 4 + 8 + 8 };

BB_COMPILE_TIME_ASSERT(osqlcomm_echo_type_len,
                       sizeof(osql_echo_t) == OSQLCOMM_ECHO_TYPE_LEN);

static uint8_t *osqlcomm_echo_type_put(const osql_echo_t *p_echo_type,
                                       uint8_t *p_buf, const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf || OSQLCOMM_ECHO_TYPE_LEN > (p_buf_end - p_buf))
        return NULL;

    p_buf = buf_put(&(p_echo_type->nonce), sizeof(p_echo_type->nonce), p_buf,
                    p_buf_end);
    p_buf = buf_put(&(p_echo_type->idx), sizeof(p_echo_type->idx), p_buf,
                    p_buf_end);
    p_buf = buf_put(&(p_echo_type->snt), sizeof(p_echo_type->snt), p_buf,
                    p_buf_end);
    p_buf = buf_put(&(p_echo_type->rcv), sizeof(p_echo_type->rcv), p_buf,
                    p_buf_end);

    return p_buf;
}

static const uint8_t *osqlcomm_echo_type_get(osql_echo_t *p_echo_type,
                                             const uint8_t *p_buf,
                                             const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf || OSQLCOMM_ECHO_TYPE_LEN > (p_buf_end - p_buf))
        return NULL;

    p_buf = buf_get(&(p_echo_type->nonce), sizeof(p_echo_type->nonce), p_buf,
                    p_buf_end);
    p_buf = buf_get(&(p_echo_type->idx), sizeof(p_echo_type->idx), p_buf,
                    p_buf_end);
    p_buf = buf_get(&(p_echo_type->snt), sizeof(p_echo_type->snt), p_buf,
                    p_buf_end);
    p_buf = buf_get(&(p_echo_type->rcv), sizeof(p_echo_type->rcv), p_buf,
                    p_buf_end);

    return p_buf;
}

/* messages */
struct osql_req {
    enum OSQL_REQ_TYPE type;
    int rqlen;
    int sqlqlen;
    int padding;
    unsigned long long rqid; /* fastseed */
    char tzname[DB_MAX_TZNAMEDB];
    unsigned char unused;
    unsigned char flags;
    char pad[1];
    char sqlq[1];
};
enum { OSQLCOMM_REQ_TYPE_LEN = 8 + 4 + 4 + 8 + DB_MAX_TZNAMEDB + 3 + 1 };
BB_COMPILE_TIME_ASSERT(osqlcomm_req_type_len,
                       sizeof(struct osql_req) == OSQLCOMM_REQ_TYPE_LEN);

static uint8_t *osqlcomm_req_type_put(const struct osql_req *p_osql_req,
                                      uint8_t *p_buf, const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf || OSQLCOMM_REQ_TYPE_LEN > (p_buf_end - p_buf))
        return NULL;

#if 0
    p_buf = buf_no_net_put(&(p_osql_req->pad), sizeof(p_osql_req->pad), p_buf,
            p_buf_end);
#endif

    p_buf =
        buf_put(&p_osql_req->type, sizeof(p_osql_req->type), p_buf, p_buf_end);
    p_buf = buf_put(&p_osql_req->rqlen, sizeof(p_osql_req->rqlen), p_buf,
                    p_buf_end);
    p_buf = buf_put(&p_osql_req->sqlqlen, sizeof(p_osql_req->sqlqlen), p_buf,
                    p_buf_end);
    p_buf = buf_put(&p_osql_req->padding, sizeof(p_osql_req->padding), p_buf,
                    p_buf_end);
    p_buf =
        buf_put(&p_osql_req->rqid, sizeof(p_osql_req->rqid), p_buf, p_buf_end);
    p_buf = buf_put(&p_osql_req->tzname, sizeof(p_osql_req->tzname), p_buf,
                    p_buf_end);
    p_buf = buf_put(&p_osql_req->unused, sizeof(p_osql_req->unused), p_buf,
                    p_buf_end);
    p_buf = buf_put(&p_osql_req->flags, sizeof(p_osql_req->flags), p_buf,
                    p_buf_end);
    p_buf =
        buf_put(&p_osql_req->pad, sizeof(p_osql_req->pad), p_buf, p_buf_end);

    return p_buf;
}

static const uint8_t *osqlcomm_req_type_get(struct osql_req *p_osql_req,
                                            const uint8_t *p_buf,
                                            const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf || OSQLCOMM_REQ_TYPE_LEN > (p_buf_end - p_buf))
        return NULL;

    p_buf = buf_get(&(p_osql_req->type), sizeof(p_osql_req->type), p_buf,
                    p_buf_end);
    p_buf = buf_get(&p_osql_req->rqlen, sizeof(p_osql_req->rqlen), p_buf,
                    p_buf_end);
    p_buf = buf_get(&p_osql_req->sqlqlen, sizeof(p_osql_req->sqlqlen), p_buf,
                    p_buf_end);
    p_buf = buf_get(&p_osql_req->padding, sizeof(p_osql_req->padding), p_buf,
                    p_buf_end);
    p_buf =
        buf_get(&p_osql_req->rqid, sizeof(p_osql_req->rqid), p_buf, p_buf_end);
    p_buf = buf_get(&p_osql_req->tzname, sizeof(p_osql_req->tzname), p_buf,
                    p_buf_end);
    p_buf = buf_get(&p_osql_req->unused, sizeof(p_osql_req->unused), p_buf,
                    p_buf_end);
    p_buf = buf_get(&p_osql_req->flags, sizeof(p_osql_req->flags), p_buf,
                    p_buf_end);
    p_buf =
        buf_get(&p_osql_req->pad, sizeof(p_osql_req->pad), p_buf, p_buf_end);

    return (const uint8_t *)p_buf;
}

struct osql_uuid_req {
    enum OSQL_REQ_TYPE type;
    int rqlen;
    int sqlqlen;
    int flags;
    uuid_t uuid;
    char tzname[DB_MAX_TZNAMEDB];
    unsigned char unused;
    char pad[2];
    char sqlq[1];
};
enum { OSQLCOMM_REQ_UUID_TYPE_LEN = 8 + 4 + 4 + 16 + DB_MAX_TZNAMEDB + 3 + 1 };
BB_COMPILE_TIME_ASSERT(osqlcomm_req_uuid_type_len,
                       sizeof(struct osql_req) == OSQLCOMM_REQ_TYPE_LEN);

static uint8_t *
osqlcomm_req_uuid_type_put(const struct osql_uuid_req *p_osql_req,
                           uint8_t *p_buf, const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf || OSQLCOMM_REQ_UUID_TYPE_LEN > (p_buf_end - p_buf))
        return NULL;

    p_buf =
        buf_put(&p_osql_req->type, sizeof(p_osql_req->type), p_buf, p_buf_end);
    p_buf = buf_put(&p_osql_req->rqlen, sizeof(p_osql_req->rqlen), p_buf,
                    p_buf_end);
    p_buf = buf_put(&p_osql_req->sqlqlen, sizeof(p_osql_req->sqlqlen), p_buf,
                    p_buf_end);
    p_buf = buf_put(&p_osql_req->flags, sizeof(p_osql_req->flags), p_buf,
                    p_buf_end);
    p_buf = buf_no_net_put(&p_osql_req->uuid, sizeof(p_osql_req->uuid), p_buf,
                           p_buf_end);
    p_buf = buf_put(&p_osql_req->tzname, sizeof(p_osql_req->tzname), p_buf,
                    p_buf_end);
    p_buf = buf_put(&p_osql_req->unused, sizeof(p_osql_req->unused), p_buf,
                    p_buf_end);
    p_buf =
        buf_put(&p_osql_req->pad, sizeof(p_osql_req->pad), p_buf, p_buf_end);

    return p_buf;
}

static const uint8_t *
osqlcomm_req_uuid_type_get(struct osql_uuid_req *p_osql_req,
                           const uint8_t *p_buf, const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf || OSQLCOMM_REQ_UUID_TYPE_LEN > (p_buf_end - p_buf))
        return NULL;

    p_buf = buf_get(&(p_osql_req->type), sizeof(p_osql_req->type), p_buf,
                    p_buf_end);
    p_buf = buf_get(&p_osql_req->rqlen, sizeof(p_osql_req->rqlen), p_buf,
                    p_buf_end);
    p_buf = buf_get(&p_osql_req->sqlqlen, sizeof(p_osql_req->sqlqlen), p_buf,
                    p_buf_end);
    p_buf = buf_get(&p_osql_req->flags, sizeof(p_osql_req->flags), p_buf,
                    p_buf_end);
    p_buf =
        buf_get(&p_osql_req->uuid, sizeof(p_osql_req->uuid), p_buf, p_buf_end);
    p_buf = buf_get(&p_osql_req->tzname, sizeof(p_osql_req->tzname), p_buf,
                    p_buf_end);
    p_buf = buf_get(&p_osql_req->unused, sizeof(p_osql_req->unused), p_buf,
                    p_buf_end);
    p_buf =
        buf_get(&p_osql_req->pad, sizeof(p_osql_req->pad), p_buf, p_buf_end);

    return (const uint8_t *)p_buf;
}

typedef struct osql_rpl {
    /* keep this header aligned head and tail! */
    enum OSQL_RPL_TYPE type;
    int padding;
    unsigned long long sid; /* concurrent access */
} osql_rpl_t;

BB_COMPILE_TIME_ASSERT(osqlcomm_rpl_type_len,
                       sizeof(osql_rpl_t) == OSQLCOMM_RPL_TYPE_LEN);

static uint8_t *osqlcomm_rpl_type_put(const osql_rpl_t *p_osql_rpl,
                                      uint8_t *p_buf, const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf || OSQLCOMM_RPL_TYPE_LEN > (p_buf_end - p_buf))
        return NULL;

    p_buf = buf_put(&(p_osql_rpl->type), sizeof(p_osql_rpl->type), p_buf,
                    p_buf_end);
    p_buf = buf_no_net_put(&(p_osql_rpl->padding), sizeof(p_osql_rpl->padding),
                           p_buf, p_buf_end);
    if (p_osql_rpl->sid == 0)
        abort();
    p_buf =
        buf_put(&(p_osql_rpl->sid), sizeof(p_osql_rpl->sid), p_buf, p_buf_end);

    return p_buf;
}

/*static const uint8_t *osqlcomm_rpl_type_get(osql_rpl_t *p_osql_rpl, const
 * uint8_t */
const uint8_t *osqlcomm_rpl_type_get(osql_rpl_t *p_osql_rpl,
                                     const uint8_t *p_buf,
                                     const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf || OSQLCOMM_RPL_TYPE_LEN > (p_buf_end - p_buf))
        return NULL;

    p_buf = buf_get(&(p_osql_rpl->type), sizeof(p_osql_rpl->type), p_buf,
                    p_buf_end);
    p_buf = buf_no_net_get(&(p_osql_rpl->padding), sizeof(p_osql_rpl->padding),
                           p_buf, p_buf_end);
    p_buf =
        buf_get(&(p_osql_rpl->sid), sizeof(p_osql_rpl->sid), p_buf, p_buf_end);

    return p_buf;
}

typedef struct osql_rpl_uuid {
    enum OSQL_RPL_TYPE type;
    int padding;
    uuid_t uuid;
} osql_uuid_rpl_t;

BB_COMPILE_TIME_ASSERT(osqlcomm_rpl_uuid_type_len,
                       sizeof(osql_uuid_rpl_t) == OSQLCOMM_UUID_RPL_TYPE_LEN);

uuid_t zero_uuid = {0};

static uint8_t *osqlcomm_uuid_rpl_type_put(const osql_uuid_rpl_t *p_osql_rpl,
                                           uint8_t *p_buf,
                                           const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf || OSQLCOMM_UUID_RPL_TYPE_LEN > (p_buf_end - p_buf))
        return NULL;

    if (!memcmp(&p_osql_rpl->uuid, &zero_uuid, sizeof(uuid_t)))
        abort();

    p_buf = buf_put(&(p_osql_rpl->type), sizeof(p_osql_rpl->type), p_buf,
                    p_buf_end);
    p_buf = buf_no_net_put(&(p_osql_rpl->padding), sizeof(p_osql_rpl->padding),
                           p_buf, p_buf_end);
    p_buf = buf_no_net_put(&(p_osql_rpl->uuid), sizeof(p_osql_rpl->uuid), p_buf,
                           p_buf_end);

    return p_buf;
}

/*static const uint8_t *osqlcomm_rpl_type_get(osql_rpl_t *p_osql_rpl, const
 * uint8_t */
const uint8_t *osqlcomm_uuid_rpl_type_get(osql_uuid_rpl_t *p_osql_rpl,
                                          const uint8_t *p_buf,
                                          const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf || OSQLCOMM_UUID_RPL_TYPE_LEN > (p_buf_end - p_buf))
        return NULL;

    p_buf = buf_get(&(p_osql_rpl->type), sizeof(p_osql_rpl->type), p_buf,
                    p_buf_end);
    p_buf = buf_no_net_get(&(p_osql_rpl->padding), sizeof(p_osql_rpl->padding),
                           p_buf, p_buf_end);
    p_buf = buf_get(&(p_osql_rpl->uuid), sizeof(p_osql_rpl->uuid), p_buf,
                    p_buf_end);

    return p_buf;
}
typedef struct osql_del {
    unsigned long long genid;
    unsigned long long dk; /* flag to indicate which keys to modify */
} osql_del_t;

enum { OSQLCOMM_DEL_TYPE_LEN = 8 + 8 };

BB_COMPILE_TIME_ASSERT(osqlcomm_del_type_len,
                       sizeof(osql_del_t) == OSQLCOMM_DEL_TYPE_LEN);

static uint8_t *osqlcomm_del_type_put(const osql_del_t *p_osql_del,
                                      uint8_t *p_buf, const uint8_t *p_buf_end,
                                      int send_dk)
{
    if (p_buf_end < p_buf ||
        (send_dk ? OSQLCOMM_DEL_TYPE_LEN
                 : OSQLCOMM_DEL_TYPE_LEN - sizeof(unsigned long long)) >
            (p_buf_end - p_buf))
        return NULL;

    p_buf = buf_no_net_put(&(p_osql_del->genid), sizeof(p_osql_del->genid),
                           p_buf, p_buf_end);
    if (send_dk)
        p_buf = buf_no_net_put(&(p_osql_del->dk), sizeof(p_osql_del->dk), p_buf,
                               p_buf_end);

    return p_buf;
}

static const uint8_t *osqlcomm_del_type_get(osql_del_t *p_osql_del,
                                            const uint8_t *p_buf,
                                            const uint8_t *p_buf_end,
                                            int recv_dk)
{
    if (p_buf_end < p_buf ||
        (recv_dk ? OSQLCOMM_DEL_TYPE_LEN
                 : OSQLCOMM_DEL_TYPE_LEN - sizeof(unsigned long long)) >
            (p_buf_end - p_buf))
        return NULL;

    p_buf = buf_no_net_get(&(p_osql_del->genid), sizeof(p_osql_del->genid),
                           p_buf, p_buf_end);
    if (recv_dk)
        p_buf = buf_no_net_get(&(p_osql_del->dk), sizeof(p_osql_del->dk), p_buf,
                               p_buf_end);

    return p_buf;
}

typedef struct {
    osql_uuid_rpl_t hd;
    genid_t genid;
} osql_dbq_consume_uuid_t;

typedef struct {
    osql_rpl_t hd;
    genid_t genid;
} osql_dbq_consume_t;

typedef struct osql_del_rpl {
    osql_rpl_t hd;
    osql_del_t dt;
} osql_del_rpl_t;

enum {
    OSQLCOMM_OSQL_DEL_RPL_TYPE_LEN =
        OSQLCOMM_RPL_TYPE_LEN + OSQLCOMM_DEL_TYPE_LEN
};

BB_COMPILE_TIME_ASSERT(osqlcomm_del_rpl_type_len,
                       sizeof(osql_del_rpl_t) ==
                           OSQLCOMM_OSQL_DEL_RPL_TYPE_LEN);

static uint8_t *osqlcomm_del_rpl_type_put(osql_del_rpl_t *p_del_rpl,
                                          uint8_t *p_buf, uint8_t *p_buf_end,
                                          int send_dk)
{
    if (p_buf_end < p_buf ||
        (send_dk ? OSQLCOMM_OSQL_DEL_RPL_TYPE_LEN
                 : OSQLCOMM_OSQL_DEL_RPL_TYPE_LEN -
                       sizeof(unsigned long long)) > (p_buf_end - p_buf))
        return NULL;

    p_buf = osqlcomm_rpl_type_put(&(p_del_rpl->hd), p_buf, p_buf_end);
    p_buf = osqlcomm_del_type_put(&(p_del_rpl->dt), p_buf, p_buf_end, send_dk);

    return p_buf;
}

/* startgen */
typedef struct osql_startgen {
    unsigned int start_gen;
    int padding;
} osql_startgen_t;

enum { OSQLCOMM_STARTGEN_TYPE_LEN = 8 };

BB_COMPILE_TIME_ASSERT(osqlcomm_startgen_type_len,
                       sizeof(osql_startgen_t) == OSQLCOMM_STARTGEN_TYPE_LEN);

static uint8_t *
osqlcomm_startgen_type_put(const osql_startgen_t *p_osql_startgen,
                           uint8_t *p_buf, const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf || OSQLCOMM_STARTGEN_TYPE_LEN > (p_buf_end - p_buf))
        return NULL;
    p_buf = buf_put(&(p_osql_startgen->start_gen),
                    sizeof(p_osql_startgen->start_gen), p_buf, p_buf_end);
    p_buf = buf_put(&(p_osql_startgen->padding),
                    sizeof(p_osql_startgen->padding), p_buf, p_buf_end);
    return p_buf;
}

const uint8_t *osqlcomm_startgen_type_get(osql_startgen_t *p_osql_startgen,
                                          const uint8_t *p_buf,
                                          const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf || OSQLCOMM_STARTGEN_TYPE_LEN > (p_buf_end - p_buf))
        return NULL;
    p_buf = buf_get(&(p_osql_startgen->start_gen),
                    sizeof(p_osql_startgen->start_gen), p_buf, p_buf_end);
    return p_buf;
}

typedef struct osql_startgen_rpl {
    osql_rpl_t hd;
    osql_startgen_t dt;
} osql_startgen_rpl_t;

enum {
    OSQLCOMM_STARTGEN_RPL_LEN =
        OSQLCOMM_RPL_TYPE_LEN + OSQLCOMM_STARTGEN_TYPE_LEN
};

BB_COMPILE_TIME_ASSERT(osqlcomm_startgen_rpl_len,
                       sizeof(osql_startgen_rpl_t) ==
                           OSQLCOMM_STARTGEN_RPL_LEN);

static uint8_t *
osqlcomm_startgen_rpl_type_put(const osql_startgen_rpl_t *p_startgen_rpl,
                               uint8_t *p_buf, uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf || OSQLCOMM_STARTGEN_RPL_LEN > (p_buf_end - p_buf))
        return NULL;
    p_buf = osqlcomm_rpl_type_put(&(p_startgen_rpl->hd), p_buf, p_buf_end);
    p_buf = osqlcomm_startgen_type_put(&(p_startgen_rpl->dt), p_buf, p_buf_end);
    return p_buf;
}

static const uint8_t *
osqlcomm_startgen_rpl_type_get(osql_startgen_rpl_t *p_startgen_rpl,
                               const uint8_t *p_buf, const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf || OSQLCOMM_STARTGEN_RPL_LEN > (p_buf_end - p_buf))
        return NULL;
    p_buf = osqlcomm_rpl_type_get(&(p_startgen_rpl->hd), p_buf, p_buf_end);
    p_buf = osqlcomm_startgen_type_get(&(p_startgen_rpl->dt), p_buf, p_buf_end);
    return p_buf;
}

typedef struct osql_startgen_uuid_rpl {
    osql_uuid_rpl_t hd;
    osql_startgen_t dt;
} osql_startgen_uuid_rpl_t;

enum {
    OSQLCOMM_STARTGEN_UUID_RPL_LEN =
        OSQLCOMM_UUID_RPL_TYPE_LEN + OSQLCOMM_STARTGEN_TYPE_LEN
};

BB_COMPILE_TIME_ASSERT(osqlcomm_startgen_uuid_type_len,
                       sizeof(osql_startgen_uuid_rpl_t) ==
                           OSQLCOMM_STARTGEN_UUID_RPL_LEN);

static uint8_t *osqlcomm_startgen_uuid_rpl_type_put(
    const osql_startgen_uuid_rpl_t *p_startgen_rpl, uint8_t *p_buf,
    uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf ||
        OSQLCOMM_STARTGEN_UUID_RPL_LEN > (p_buf_end - p_buf))
        return NULL;
    p_buf = osqlcomm_uuid_rpl_type_put(&(p_startgen_rpl->hd), p_buf, p_buf_end);
    p_buf = osqlcomm_startgen_type_put(&(p_startgen_rpl->dt), p_buf, p_buf_end);
    return p_buf;
}

static const uint8_t *
osqlcomm_startgen_uuid_rpl_type_get(osql_startgen_uuid_rpl_t *p_startgen_rpl,
                                    const uint8_t *p_buf,
                                    const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf ||
        OSQLCOMM_STARTGEN_UUID_RPL_LEN > (p_buf_end - p_buf))
        return NULL;
    p_buf = osqlcomm_uuid_rpl_type_get(&(p_startgen_rpl->hd), p_buf, p_buf_end);
    p_buf = osqlcomm_startgen_type_get(&(p_startgen_rpl->dt), p_buf, p_buf_end);
    return p_buf;
}

/********* OSQL BPLOG FUNC   *****************/

typedef struct osql_bpfunc {
    int32_t data_len;
    uint8_t data[];
} osql_bpfunc_t;

enum { OSQLCOMM_BPFUNC_TYPE_LEN = 4 };

BB_COMPILE_TIME_ASSERT(osqlcomm_bpfunc_type_len,
                       sizeof(osql_bpfunc_t) == OSQLCOMM_BPFUNC_TYPE_LEN);

static uint8_t *osqlcomm_bpfunc_type_put(const osql_bpfunc_t *p_osql_bpfunc,
                                         uint8_t *p_buf,
                                         const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf ||
        OSQLCOMM_BPFUNC_TYPE_LEN + p_osql_bpfunc->data_len >
            (p_buf_end - p_buf))
        return NULL;

    p_buf = buf_put(&p_osql_bpfunc->data_len, sizeof(p_osql_bpfunc->data_len),
                    p_buf, p_buf_end);
    p_buf = buf_no_net_put(&p_osql_bpfunc->data, p_osql_bpfunc->data_len, p_buf,
                           p_buf_end);

    return p_buf;
}

static const uint8_t *osqlcomm_bpfunc_type_get(osql_bpfunc_t **p_osql_bpfunc,
                                               const uint8_t *p_buf,
                                               const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf || OSQLCOMM_BPFUNC_TYPE_LEN > (p_buf_end - p_buf))
        return NULL;
    int32_t data_len = 0;

    p_buf = buf_get(&data_len, sizeof(data_len), p_buf, p_buf_end);

    if (data_len < 0 || data_len > (p_buf_end - p_buf))
        return NULL;

    *p_osql_bpfunc = malloc(sizeof(osql_bpfunc_t) + data_len);

    if (!*p_osql_bpfunc)
        return p_buf;

    (*p_osql_bpfunc)->data_len = data_len;

    if (data_len > 0) {
        p_buf = buf_no_net_get(&((*p_osql_bpfunc)->data), data_len, p_buf,
                               p_buf_end);
    }

    return p_buf;
}

static uint8_t *osqlcomm_bpfunc_rpl_type_put(osql_rpl_t *hd, osql_bpfunc_t *dt,
                                             uint8_t *p_buf, uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf ||
        OSQLCOMM_RPL_TYPE_LEN + OSQLCOMM_BPFUNC_TYPE_LEN + dt->data_len >
            (p_buf_end - p_buf))
        return NULL;

    p_buf = osqlcomm_rpl_type_put(hd, p_buf, p_buf_end);
    p_buf = osqlcomm_bpfunc_type_put(dt, p_buf, p_buf_end);

    return p_buf;
}

static uint8_t *osqlcomm_bpfunc_uuid_rpl_type_put(osql_uuid_rpl_t *hd,
                                                  osql_bpfunc_t *dt,
                                                  uint8_t *p_buf,
                                                  uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf ||
        OSQLCOMM_RPL_TYPE_LEN + OSQLCOMM_BPFUNC_TYPE_LEN + dt->data_len >
            (p_buf_end - p_buf))
        return NULL;

    p_buf = osqlcomm_uuid_rpl_type_put(hd, p_buf, p_buf_end);
    p_buf = osqlcomm_bpfunc_type_put(dt, p_buf, p_buf_end);

    return p_buf;
}

/********* OSQL_SCHEMACHANGE *****************/

static uint8_t *osqlcomm_schemachange_type_get(struct schema_change_type *sc,
                                               const uint8_t *p_buf,
                                               const uint8_t *p_buf_end)
{
    uint8_t *tmp_buf =
        buf_get_schemachange(sc, (void *)p_buf, (void *)p_buf_end);

    if (sc->tablename_len == -1 || sc->fname_len == -1 || sc->aname_len == -1)
        return NULL;

    return tmp_buf;
}

static uint8_t *osqlcomm_packed_schemachange_rpl_type_put(osql_rpl_t *hd, void *packed_sc, size_t sc_len,
                                                          uint8_t *p_buf, uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf || OSQLCOMM_RPL_TYPE_LEN + sc_len > (p_buf_end - p_buf))
        return NULL;

    p_buf = osqlcomm_rpl_type_put(hd, p_buf, p_buf_end);
    p_buf = buf_no_net_put(packed_sc, sc_len, p_buf, p_buf_end);

    return p_buf;
}

static uint8_t *osqlcomm_packed_schemachange_uuid_rpl_type_put(osql_uuid_rpl_t *hd, void *packed_sc, size_t sc_len,
                                                               uint8_t *p_buf, uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf || OSQLCOMM_UUID_RPL_TYPE_LEN + sc_len > (p_buf_end - p_buf))
        return NULL;

    p_buf = osqlcomm_uuid_rpl_type_put(hd, p_buf, p_buf_end);
    p_buf = buf_no_net_put(packed_sc, sc_len, p_buf, p_buf_end);

    return p_buf;
}
/***************************************************************************/

typedef struct osql_serial {
    // ranges info
    int buf_size;
    int arr_size;
    unsigned int file;
    unsigned int offset;
} osql_serial_t;

typedef struct osql_del_uuid_rpl {
    osql_uuid_rpl_t hd;
    osql_del_t dt;
} osql_del_uuid_rpl_t;

enum {
    OSQLCOMM_OSQL_DEL_UUID_RPL_TYPE_LEN =
        OSQLCOMM_UUID_RPL_TYPE_LEN + OSQLCOMM_DEL_TYPE_LEN
};

BB_COMPILE_TIME_ASSERT(osqlcomm_del_uuid_rpl_type_len,
                       sizeof(osql_del_uuid_rpl_t) ==
                           OSQLCOMM_OSQL_DEL_UUID_RPL_TYPE_LEN);

static uint8_t *osqlcomm_del_uuid_rpl_type_put(osql_del_uuid_rpl_t *p_del_rpl,
                                               uint8_t *p_buf,
                                               uint8_t *p_buf_end, int send_dk)
{
    if (p_buf_end < p_buf ||
        (send_dk ? OSQLCOMM_OSQL_DEL_UUID_RPL_TYPE_LEN
                 : OSQLCOMM_OSQL_DEL_UUID_RPL_TYPE_LEN -
                       sizeof(unsigned long long)) > (p_buf_end - p_buf))
        return NULL;

    p_buf = osqlcomm_uuid_rpl_type_put(&(p_del_rpl->hd), p_buf, p_buf_end);
    p_buf = osqlcomm_del_type_put(&(p_del_rpl->dt), p_buf, p_buf_end, send_dk);

    return p_buf;
}

enum { OSQLCOMM_SERIAL_TYPE_LEN = 4 + 4 + 4 + 4 };

BB_COMPILE_TIME_ASSERT(osqlcomm_serial_type_len,
                       sizeof(osql_serial_t) == OSQLCOMM_SERIAL_TYPE_LEN);

static uint8_t *osqlcomm_serial_type_put(const osql_serial_t *p_osql_serial,
                                         uint8_t *p_buf,
                                         const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf || OSQLCOMM_SERIAL_TYPE_LEN > (p_buf_end - p_buf))
        return NULL;

    p_buf = buf_put(&(p_osql_serial->buf_size), sizeof(p_osql_serial->buf_size),
                    p_buf, p_buf_end);
    p_buf = buf_put(&(p_osql_serial->arr_size), sizeof(p_osql_serial->arr_size),
                    p_buf, p_buf_end);
    p_buf = buf_put(&(p_osql_serial->file), sizeof(p_osql_serial->file), p_buf,
                    p_buf_end);
    p_buf = buf_put(&(p_osql_serial->offset), sizeof(p_osql_serial->offset),
                    p_buf, p_buf_end);

    return p_buf;
}
static const uint8_t *osqlcomm_serial_type_get(osql_serial_t *p_osql_serial,
                                               const uint8_t *p_buf,
                                               const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf || OSQLCOMM_SERIAL_TYPE_LEN > (p_buf_end - p_buf))
        return NULL;

    p_buf = buf_get(&(p_osql_serial->buf_size), sizeof(p_osql_serial->buf_size),
                    p_buf, p_buf_end);
    p_buf = buf_get(&(p_osql_serial->arr_size), sizeof(p_osql_serial->arr_size),
                    p_buf, p_buf_end);
    p_buf = buf_get(&(p_osql_serial->file), sizeof(p_osql_serial->file), p_buf,
                    p_buf_end);
    p_buf = buf_get(&(p_osql_serial->offset), sizeof(p_osql_serial->offset),
                    p_buf, p_buf_end);

    return p_buf;
}

typedef struct osql_serial_rpl {
    osql_rpl_t hd;
    osql_serial_t dt;
} osql_serial_rpl_t;

enum {
    OSQLCOMM_SERIAL_RPL_LEN = OSQLCOMM_RPL_TYPE_LEN + OSQLCOMM_SERIAL_TYPE_LEN
};

typedef struct osql_serial_uuid_rpl {
    osql_uuid_rpl_t hd;
    osql_serial_t dt;
} osql_serial_uuid_rpl_t;

enum {
    OSQLCOMM_SERIAL_UUID_RPL_LEN =
        OSQLCOMM_UUID_RPL_TYPE_LEN + OSQLCOMM_SERIAL_TYPE_LEN
};

BB_COMPILE_TIME_ASSERT(osqlcomm_serial_uuid_rpl_len,
                       sizeof(osql_serial_uuid_rpl_t) ==
                           OSQLCOMM_SERIAL_UUID_RPL_LEN);

static uint8_t *
osqlcomm_serial_rpl_put(const osql_serial_rpl_t *p_osql_serial_rpl,
                        uint8_t *p_buf, const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf || OSQLCOMM_SERIAL_RPL_LEN > (p_buf_end - p_buf))
        return NULL;

    p_buf = osqlcomm_rpl_type_put(&(p_osql_serial_rpl->hd), p_buf, p_buf_end);
    p_buf =
        osqlcomm_serial_type_put(&(p_osql_serial_rpl->dt), p_buf, p_buf_end);

    return p_buf;
}

static const uint8_t *
osqlcomm_serial_rpl_get(osql_serial_rpl_t *p_osql_serial_rpl,
                        const uint8_t *p_buf, const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf || OSQLCOMM_SERIAL_RPL_LEN > (p_buf_end - p_buf))
        return NULL;

    p_buf = osqlcomm_rpl_type_get(&(p_osql_serial_rpl->hd), p_buf, p_buf_end);
    p_buf =
        osqlcomm_serial_type_get(&(p_osql_serial_rpl->dt), p_buf, p_buf_end);

    return p_buf;
}

static uint8_t *
osqlcomm_serial_uuid_rpl_put(const osql_serial_uuid_rpl_t *p_osql_serial_rpl,
                             uint8_t *p_buf, const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf || OSQLCOMM_SERIAL_UUID_RPL_LEN > (p_buf_end - p_buf))
        return NULL;

    p_buf =
        osqlcomm_uuid_rpl_type_put(&(p_osql_serial_rpl->hd), p_buf, p_buf_end);
    p_buf =
        osqlcomm_serial_type_put(&(p_osql_serial_rpl->dt), p_buf, p_buf_end);

    return p_buf;
}

static const uint8_t *
osqlcomm_serial_uuid_rpl_get(osql_serial_uuid_rpl_t *p_osql_serial_rpl,
                             const uint8_t *p_buf, const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf || OSQLCOMM_SERIAL_UUID_RPL_LEN > (p_buf_end - p_buf))
        return NULL;

    p_buf =
        osqlcomm_uuid_rpl_type_get(&(p_osql_serial_rpl->hd), p_buf, p_buf_end);
    p_buf =
        osqlcomm_serial_type_get(&(p_osql_serial_rpl->dt), p_buf, p_buf_end);

    return p_buf;
}

static uint8_t *serial_readset_put(const CurRangeArr *arr, int buf_size,
                                   uint8_t *p_buf, const uint8_t *p_buf_end)
{
    int i;
    int tmp;
    CurRange *cr;
    if (p_buf_end < p_buf || buf_size > (p_buf_end - p_buf))
        return NULL;
    for (i = 0; i < arr->size; i++) {
        cr = arr->ranges[i];

        tmp = strlen(cr->tbname) + 1;
        p_buf = buf_put(&tmp, sizeof(tmp), p_buf, p_buf_end);
        p_buf = buf_put(cr->tbname, tmp, p_buf, p_buf_end);

        p_buf =
            buf_put(&(cr->islocked), sizeof(cr->islocked), p_buf, p_buf_end);

        if (!cr->islocked) {
            p_buf =
                buf_put(&(cr->idxnum), sizeof(cr->idxnum), p_buf, p_buf_end);
            p_buf = buf_put(&(cr->lflag), sizeof(cr->lflag), p_buf, p_buf_end);
            if (!cr->lflag) {
                int keylen = cr->lkey ? cr->lkeylen : 0;
                p_buf = buf_put(&keylen, sizeof(keylen), p_buf, p_buf_end);
                if (keylen)
                    p_buf = buf_put(cr->lkey, keylen, p_buf, p_buf_end);
            }

            p_buf = buf_put(&(cr->rflag), sizeof(cr->rflag), p_buf, p_buf_end);
            if (!cr->rflag) {
                int keylen = cr->rkey ? cr->rkeylen : 0;
                p_buf = buf_put(&keylen, sizeof(keylen), p_buf, p_buf_end);
                if (keylen)
                    p_buf = buf_put(cr->rkey, keylen, p_buf, p_buf_end);
            }
        }
    }
    return p_buf;
}

/* Read one {keylen, key} pair as written by serial_readset_put().  The key is
 * allocated even when empty: currangearr_merge_neighbor() asserts that a range
 * with a clear flag has a key. */
static const uint8_t *serial_readset_key_get(void **key, int *keylen,
                                             const uint8_t *p_buf,
                                             const uint8_t *p_buf_end)
{
    p_buf = buf_get(keylen, sizeof(*keylen), p_buf, p_buf_end);
    if (!p_buf || *keylen < 0 || *keylen > (p_buf_end - p_buf))
        return NULL;
    if ((*key = malloc(*keylen ? *keylen : 1)) == NULL)
        return NULL;
    return buf_get(*key, *keylen, p_buf, p_buf_end);
}

static const uint8_t *serial_readset_get(CurRangeArr *arr, int buf_size,
                                         int arr_size, const uint8_t *p_buf,
                                         const uint8_t *p_buf_end)
{
    CurRange *cr = NULL;

    if (p_buf_end < p_buf || buf_size > (p_buf_end - p_buf))
        return NULL;

    for (int i = 0; i < arr_size; i++) {
        int tmp;

        cr = currange_new();

        /* buf_get() returns NULL if handed a NULL buffer, so a failed get
         * short-circuits the ones after it; only check before acting on a
         * value we just decoded. */
        p_buf = buf_get(&tmp, sizeof(tmp), p_buf, p_buf_end);
        if (!p_buf || tmp < 1 || tmp > (p_buf_end - p_buf))
            goto err;

        if ((cr->tbname = malloc(tmp)) == NULL)
            goto err;

        p_buf = buf_get(cr->tbname, tmp, p_buf, p_buf_end);
        p_buf = buf_get(&(cr->islocked), sizeof(cr->islocked), p_buf, p_buf_end);
        if (!p_buf || cr->tbname[tmp - 1] != '\0')
            goto err;

        if (cr->islocked) {
            cr->lflag = 1;
            cr->rflag = 1;
            currangearr_append(arr, cr);
            continue;
        }

        p_buf = buf_get(&(cr->idxnum), sizeof(cr->idxnum), p_buf, p_buf_end);
        p_buf = buf_get(&(cr->lflag), sizeof(cr->lflag), p_buf, p_buf_end);
        if (!p_buf)
            goto err;

        if (!cr->lflag &&
            !(p_buf = serial_readset_key_get(&cr->lkey, &cr->lkeylen, p_buf,
                                             p_buf_end)))
            goto err;

        p_buf = buf_get(&(cr->rflag), sizeof(cr->rflag), p_buf, p_buf_end);
        if (!p_buf)
            goto err;

        if (!cr->rflag &&
            !(p_buf = serial_readset_key_get(&cr->rkey, &cr->rkeylen, p_buf,
                                             p_buf_end)))
            goto err;

        currangearr_append(arr, cr);
    }
    return p_buf;

err:
    currange_free(cr);
    return NULL;
}

enum { OSQLCOMM_QUERY_EFFECTS_LEN = sizeof(struct query_effects) };

uint8_t *osqlcomm_query_effects_put(const struct query_effects *effects,
                                    uint8_t *p_buf, const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf || OSQLCOMM_QUERY_EFFECTS_LEN > (p_buf_end - p_buf))
        return NULL;

    p_buf = buf_put(&(effects->num_affected), sizeof(effects->num_affected),
                    p_buf, p_buf_end);
    p_buf = buf_put(&(effects->num_selected), sizeof(effects->num_selected),
                    p_buf, p_buf_end);
    p_buf = buf_put(&(effects->num_updated), sizeof(effects->num_updated),
                    p_buf, p_buf_end);
    p_buf = buf_put(&(effects->num_deleted), sizeof(effects->num_deleted),
                    p_buf, p_buf_end);
    p_buf = buf_put(&(effects->num_inserted), sizeof(effects->num_inserted),
                    p_buf, p_buf_end);

    return p_buf;
}

const uint8_t *osqlcomm_query_effects_get(struct query_effects *effects,
                                          const uint8_t *p_buf,
                                          const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf || OSQLCOMM_QUERY_EFFECTS_LEN > (p_buf_end - p_buf))
        return NULL;

    p_buf = buf_get(&(effects->num_affected), sizeof(effects->num_affected),
                    p_buf, p_buf_end);
    p_buf = buf_get(&(effects->num_selected), sizeof(effects->num_selected),
                    p_buf, p_buf_end);
    p_buf = buf_get(&(effects->num_updated), sizeof(effects->num_updated),
                    p_buf, p_buf_end);
    p_buf = buf_get(&(effects->num_deleted), sizeof(effects->num_deleted),
                    p_buf, p_buf_end);
    p_buf = buf_get(&(effects->num_inserted), sizeof(effects->num_inserted),
                    p_buf, p_buf_end);

    return p_buf;
}

typedef struct osql_done {
    int rc;
    int nops;
} osql_done_t;

enum {
    OSQLCOMM_DONE_TYPE_LEN = 4 + 4,
};

BB_COMPILE_TIME_ASSERT(osqlcomm_done_type_len,
                       sizeof(osql_done_t) == OSQLCOMM_DONE_TYPE_LEN);

static uint8_t *osqlcomm_done_type_put(const osql_done_t *p_osql_done,
                                       uint8_t *p_buf, const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf || OSQLCOMM_DONE_TYPE_LEN > (p_buf_end - p_buf))
        return NULL;

    p_buf =
        buf_put(&(p_osql_done->rc), sizeof(p_osql_done->rc), p_buf, p_buf_end);
    p_buf = buf_put(&(p_osql_done->nops), sizeof(p_osql_done->nops), p_buf,
                    p_buf_end);

    return p_buf;
}

static const uint8_t *osqlcomm_done_type_get(osql_done_t *p_osql_done,
                                             const uint8_t *p_buf,
                                             const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf || OSQLCOMM_DONE_TYPE_LEN > (p_buf_end - p_buf))
        return NULL;

    p_buf =
        buf_get(&(p_osql_done->rc), sizeof(p_osql_done->rc), p_buf, p_buf_end);
    p_buf = buf_get(&(p_osql_done->nops), sizeof(p_osql_done->nops), p_buf,
                    p_buf_end);

    return p_buf;
}

typedef struct osql_done_rpl {
    osql_rpl_t hd;
    osql_done_t dt;
} osql_done_rpl_t;

enum { OSQLCOMM_DONE_RPL_LEN = OSQLCOMM_RPL_TYPE_LEN + OSQLCOMM_DONE_TYPE_LEN };

BB_COMPILE_TIME_ASSERT(osqlcomm_done_rpl_len,
                       sizeof(osql_done_rpl_t) == OSQLCOMM_DONE_RPL_LEN);

static uint8_t *osqlcomm_done_rpl_put(const osql_done_rpl_t *p_osql_done_rpl,
                                      uint8_t *p_buf, const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf || OSQLCOMM_DONE_RPL_LEN > (p_buf_end - p_buf))
        return NULL;

    p_buf = osqlcomm_rpl_type_put(&(p_osql_done_rpl->hd), p_buf, p_buf_end);
    p_buf = osqlcomm_done_type_put(&(p_osql_done_rpl->dt), p_buf, p_buf_end);

    return p_buf;
}

typedef struct osql_done_uuid_rpl {
    osql_uuid_rpl_t hd;
    osql_done_t dt;
    struct query_effects effects;
    struct query_effects fk_effects;
} osql_done_uuid_rpl_t;

enum {
    OSQLCOMM_DONE_UUID_RPL_v1_LEN =
        OSQLCOMM_UUID_RPL_TYPE_LEN + OSQLCOMM_DONE_TYPE_LEN,
    OSQLCOMM_DONE_UUID_RPL_v2_LEN =
        OSQLCOMM_DONE_UUID_RPL_v1_LEN + (2 * sizeof(struct query_effects)),
};

#if 0
BB_COMPILE_TIME_ASSERT(osqlcomm_done_uuid_rpl_len,
                       sizeof(osql_done_uuid_rpl_t) ==
                           OSQLCOMM_DONE_UUID_RPL_LEN);
#endif

static uint8_t *
osqlcomm_done_uuid_rpl_put(const osql_done_uuid_rpl_t *p_osql_done_uuid_rpl,
                           uint8_t *p_buf, const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf ||
        OSQLCOMM_DONE_UUID_RPL_v1_LEN > (p_buf_end - p_buf))
        return NULL;

    p_buf = osqlcomm_uuid_rpl_type_put(&(p_osql_done_uuid_rpl->hd), p_buf,
                                       p_buf_end);
    p_buf =
        osqlcomm_done_type_put(&(p_osql_done_uuid_rpl->dt), p_buf, p_buf_end);

    return p_buf;
}

typedef struct osql_done_rpl_stats {
    osql_rpl_t hd;
    osql_done_t dt;
    // TODO: (NC) what is this??
    struct client_query_stats stats;
} osql_done_rpl_stats_t;

enum {
    OSQLCOMM_DONE_RPL_STATS_LEN =
        OSQLCOMM_RPL_TYPE_LEN + OSQLCOMM_DONE_TYPE_LEN + CLIENT_QUERY_STATS_LEN
};

BB_COMPILE_TIME_ASSERT(osqlcomm_done_rpl_stats_len,
                       sizeof(osql_done_rpl_stats_t) ==
                           OSQLCOMM_DONE_RPL_STATS_LEN);

/* getter for path_component */
static const uint8_t *
client_query_path_component_get(struct client_query_path_component *p_path,
                                const uint8_t *p_buf, const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf ||
        CLIENT_QUERY_PATH_COMPONENT_LEN > (p_buf_end - p_buf))
        return NULL;

    p_buf = buf_get(&(p_path->nfind), sizeof(p_path->nfind), p_buf, p_buf_end);
    p_buf = buf_get(&(p_path->nnext), sizeof(p_path->nnext), p_buf, p_buf_end);
    p_buf =
        buf_get(&(p_path->nwrite), sizeof(p_path->nwrite), p_buf, p_buf_end);
    p_buf = buf_no_net_get(&(p_path->table), sizeof(p_path->table), p_buf,
                           p_buf_end);
    p_buf = buf_get(&(p_path->ix), sizeof(p_path->ix), p_buf, p_buf_end);

    return p_buf;
}

/* setter for path_component */
static uint8_t *client_query_path_component_put(
    const struct client_query_path_component *p_path, uint8_t *p_buf,
    const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf ||
        CLIENT_QUERY_PATH_COMPONENT_LEN > (p_buf_end - p_buf))
        return NULL;

    p_buf = buf_put(&(p_path->nfind), sizeof(p_path->nfind), p_buf, p_buf_end);
    p_buf = buf_put(&(p_path->nnext), sizeof(p_path->nnext), p_buf, p_buf_end);
    p_buf =
        buf_put(&(p_path->nwrite), sizeof(p_path->nwrite), p_buf, p_buf_end);
    p_buf = buf_no_net_put(&(p_path->table), sizeof(p_path->table), p_buf,
                           p_buf_end);
    p_buf = buf_put(&(p_path->ix), sizeof(p_path->ix), p_buf, p_buf_end);

    return p_buf;
}

/* getter for client_query_stats - up to the path_component */
static const uint8_t *
client_query_stats_nopath_get(struct client_query_stats *p_stats,
                              const uint8_t *p_buf, const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf ||
        CLIENT_QUERY_STATS_PATH_OFFSET > (p_buf_end - p_buf))
        return NULL;

    p_buf = buf_get(&(p_stats->queryid), sizeof(p_stats->queryid), p_buf,
                    p_buf_end);
    p_buf =
        buf_get(&(p_stats->nlocks), sizeof(p_stats->nlocks), p_buf, p_buf_end);
    p_buf = buf_get(&(p_stats->n_write_ios), sizeof(p_stats->n_write_ios),
                    p_buf, p_buf_end);
    p_buf = buf_get(&(p_stats->n_read_ios), sizeof(p_stats->n_read_ios), p_buf,
                    p_buf_end);
    p_buf = buf_no_net_get(&(p_stats->reserved), sizeof(p_stats->reserved),
                           p_buf, p_buf_end);
    p_buf =
        buf_get(&(p_stats->n_rows), sizeof(p_stats->n_rows), p_buf, p_buf_end);
    p_buf = buf_get(&(p_stats->n_components), sizeof(p_stats->n_components),
                    p_buf, p_buf_end);
    p_buf = buf_get(&(p_stats->cost), sizeof(p_stats->cost), p_buf, p_buf_end);

    return p_buf;
}

static const uint8_t *snap_uid_put(const snap_uid_t *snap_info, uint8_t *p_buf,
                                   const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf || SNAP_UID_LENGTH > (p_buf_end - p_buf))
        return NULL;

    p_buf = buf_no_net_put(snap_info->uuid, sizeof(snap_info->uuid), p_buf,
                           p_buf_end);
    p_buf = buf_put(&(snap_info->rqtype), sizeof(snap_info->rqtype), p_buf,
                    p_buf_end);
    p_buf = osqlcomm_query_effects_put(&(snap_info->effects), p_buf, p_buf_end);
    p_buf = buf_put(&(snap_info->unused), sizeof(snap_info->unused), p_buf,
                    p_buf_end);
    p_buf = buf_put(&(snap_info->replicant_is_able_to_retry),
                    sizeof(snap_info->replicant_is_able_to_retry), p_buf,
                    p_buf_end);
    p_buf = buf_put(&(snap_info->keylen), sizeof(snap_info->keylen), p_buf,
                    p_buf_end);
    p_buf = buf_no_net_put(&(snap_info->key), sizeof(snap_info->key), p_buf,
                           p_buf_end);

    return p_buf;
}

static const uint8_t *snap_uid_get(snap_uid_t *snap_info, const uint8_t *p_buf,
                                   const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf || SNAP_UID_LENGTH > (p_buf_end - p_buf))
        return NULL;

    p_buf = buf_no_net_get(snap_info->uuid, sizeof(snap_info->uuid), p_buf,
                           p_buf_end);
    p_buf = buf_get(&(snap_info->rqtype), sizeof(snap_info->rqtype), p_buf,
                    p_buf_end);
    p_buf = osqlcomm_query_effects_get(&(snap_info->effects), p_buf, p_buf_end);
    p_buf = buf_get(&(snap_info->unused), sizeof(snap_info->unused), p_buf,
                    p_buf_end);
    p_buf = buf_get(&(snap_info->replicant_is_able_to_retry),
                    sizeof(snap_info->replicant_is_able_to_retry), p_buf,
                    p_buf_end);
    p_buf = buf_get(&(snap_info->keylen), sizeof(snap_info->keylen), p_buf,
                    p_buf_end);
    p_buf = buf_no_net_get(&(snap_info->key), sizeof(snap_info->key), p_buf,
                           p_buf_end);

    return p_buf;
}

/* getter for client_query_stats */
static const uint8_t *client_query_stats_get(struct client_query_stats *p_stats,
                                             const uint8_t *p_buf,
                                             const uint8_t *p_buf_end)
{
    int ii;
    if (p_buf_end < p_buf ||
        CLIENT_QUERY_STATS_PATH_OFFSET > (p_buf_end - p_buf))
        return NULL;

    p_buf = buf_get(&(p_stats->queryid), sizeof(p_stats->queryid), p_buf,
                    p_buf_end);
    p_buf =
        buf_get(&(p_stats->nlocks), sizeof(p_stats->nlocks), p_buf, p_buf_end);
    p_buf = buf_get(&(p_stats->n_write_ios), sizeof(p_stats->n_write_ios),
                    p_buf, p_buf_end);
    p_buf = buf_get(&(p_stats->n_read_ios), sizeof(p_stats->n_read_ios), p_buf,
                    p_buf_end);
    p_buf = buf_no_net_get(&(p_stats->reserved), sizeof(p_stats->reserved),
                           p_buf, p_buf_end);
    p_buf =
        buf_get(&(p_stats->n_rows), sizeof(p_stats->n_rows), p_buf, p_buf_end);
    p_buf = buf_get(&(p_stats->n_components), sizeof(p_stats->n_components),
                    p_buf, p_buf_end);
    p_buf = buf_get(&(p_stats->cost), sizeof(p_stats->cost), p_buf, p_buf_end);

    if ((p_stats->n_components * CLIENT_QUERY_PATH_COMPONENT_LEN) >
        (p_buf_end - p_buf))
        return NULL;

    for (ii = 0; ii < p_stats->n_components; ii++) {
        p_buf = client_query_path_component_get(&(p_stats->path_stats[ii]),
                                                p_buf, p_buf_end);
    }

    return p_buf;
}

/**
 * Copy and pack the host-ordered client_query_stats type into big-endian
 * format.  This routine only packs up to the path_stats component:  use
 * client_query_path_commponent_put to pack each of the path_stats
 *
 */
uint8_t *client_query_stats_put(const struct client_query_stats *p_stats,
                                uint8_t *p_buf, const uint8_t *p_buf_end)
{
    int ii;
    if (p_buf_end < p_buf ||
        CLIENT_QUERY_STATS_PATH_OFFSET > (p_buf_end - p_buf))
        return NULL;

    p_buf = buf_put(&(p_stats->queryid), sizeof(p_stats->queryid), p_buf,
                    p_buf_end);
    p_buf =
        buf_put(&(p_stats->nlocks), sizeof(p_stats->nlocks), p_buf, p_buf_end);
    p_buf = buf_put(&(p_stats->n_write_ios), sizeof(p_stats->n_write_ios),
                    p_buf, p_buf_end);
    p_buf = buf_put(&(p_stats->n_read_ios), sizeof(p_stats->n_read_ios), p_buf,
                    p_buf_end);
    p_buf = buf_no_net_put(&(p_stats->reserved), sizeof(p_stats->reserved),
                           p_buf, p_buf_end);
    p_buf =
        buf_put(&(p_stats->n_rows), sizeof(p_stats->n_rows), p_buf, p_buf_end);
    p_buf = buf_put(&(p_stats->n_components), sizeof(p_stats->n_components),
                    p_buf, p_buf_end);
    p_buf = buf_put(&(p_stats->cost), sizeof(p_stats->cost), p_buf, p_buf_end);

    if ((p_stats->n_components * CLIENT_QUERY_PATH_COMPONENT_LEN) >
        (p_buf_end - p_buf))
        return NULL;

    for (ii = 0; ii < p_stats->n_components; ii++) {
        p_buf = client_query_path_component_put(&(p_stats->path_stats[ii]),
                                                p_buf, p_buf_end);
    }

    return p_buf;
}

typedef struct osql_done_xerr {
    osql_rpl_t hd;
    struct errstat dt;
} osql_done_xerr_t;

enum { OSQLCOMM_DONE_XERR_RPL_LEN = OSQLCOMM_RPL_TYPE_LEN + ERRSTAT_LEN };

BB_COMPILE_TIME_ASSERT(osqlcomm_done_xerr_type_len,
                       sizeof(osql_done_xerr_t) == OSQLCOMM_DONE_XERR_RPL_LEN);

uint8_t *osqlcomm_errstat_type_put(const errstat_t *p_errstat_type,
                                   uint8_t *p_buf, const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf || ERRSTAT_LEN > (p_buf_end - p_buf))
        return NULL;

    p_buf = buf_put(&(p_errstat_type->errval), sizeof(p_errstat_type->errval),
                    p_buf, p_buf_end);
    p_buf = buf_put(&(p_errstat_type->errhdrlen),
                    sizeof(p_errstat_type->errhdrlen), p_buf, p_buf_end);
    p_buf = buf_no_net_put(&(p_errstat_type->reserved),
                           sizeof(p_errstat_type->reserved), p_buf, p_buf_end);
    p_buf = buf_no_net_put(&(p_errstat_type->errstr),
                           sizeof(p_errstat_type->errstr), p_buf, p_buf_end);

    return p_buf;
}

/* used in osqlsession */
const uint8_t *osqlcomm_errstat_type_get(errstat_t *p_errstat_type,
                                         const uint8_t *p_buf,
                                         const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf || ERRSTAT_LEN > (p_buf_end - p_buf))
        return NULL;

    p_buf = buf_get(&(p_errstat_type->errval), sizeof(p_errstat_type->errval),
                    p_buf, p_buf_end);
    p_buf = buf_get(&(p_errstat_type->errhdrlen),
                    sizeof(p_errstat_type->errhdrlen), p_buf, p_buf_end);
    p_buf = buf_no_net_get(&(p_errstat_type->reserved),
                           sizeof(p_errstat_type->reserved), p_buf, p_buf_end);
    p_buf = buf_no_net_get(&(p_errstat_type->errstr),
                           sizeof(p_errstat_type->errstr), p_buf, p_buf_end);

    return p_buf;
}

static uint8_t *
osqlcomm_done_xerr_type_put(const osql_done_xerr_t *p_osql_done_xerr,
                            uint8_t *p_buf, const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf || OSQLCOMM_DONE_XERR_RPL_LEN > (p_buf_end - p_buf))
        return NULL;

    p_buf = osqlcomm_rpl_type_put(&(p_osql_done_xerr->hd), p_buf, p_buf_end);
    p_buf =
        osqlcomm_errstat_type_put(&(p_osql_done_xerr->dt), p_buf, p_buf_end);

    return p_buf;
}

static const uint8_t *
osqlcomm_done_xerr_type_get(osql_done_xerr_t *p_osql_done_xerr,
                            const uint8_t *p_buf, const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf || OSQLCOMM_DONE_XERR_RPL_LEN > (p_buf_end - p_buf))
        return NULL;

    p_buf = osqlcomm_rpl_type_get(&(p_osql_done_xerr->hd), p_buf, p_buf_end);
    p_buf =
        osqlcomm_errstat_type_get(&(p_osql_done_xerr->dt), p_buf, p_buf_end);

    return p_buf;
}

typedef struct osql_done_uuid_xerr {
    osql_uuid_rpl_t hd;
    struct errstat dt;
} osql_done_xerr_uuid_t;

enum {
    OSQLCOMM_DONE_XERR_UUID_RPL_LEN = OSQLCOMM_UUID_RPL_TYPE_LEN + ERRSTAT_LEN
};

BB_COMPILE_TIME_ASSERT(osqlcomm_done_xerr_uuid_type_len,
                       sizeof(osql_done_xerr_uuid_t) ==
                           OSQLCOMM_DONE_XERR_UUID_RPL_LEN);

static uint8_t *osqlcomm_done_xerr_uuid_type_put(
    const osql_done_xerr_uuid_t *p_osql_done_xerr_uuid, uint8_t *p_buf,
    const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf ||
        OSQLCOMM_DONE_XERR_UUID_RPL_LEN > (p_buf_end - p_buf))
        return NULL;

    p_buf = osqlcomm_uuid_rpl_type_put(&(p_osql_done_xerr_uuid->hd), p_buf,
                                       p_buf_end);
    p_buf = osqlcomm_errstat_type_put(&(p_osql_done_xerr_uuid->dt), p_buf,
                                      p_buf_end);

    return p_buf;
}

static const uint8_t *
osqlcomm_done_xerr_uuid_type_get(osql_done_xerr_uuid_t *p_osql_done_xerr_uuid,
                                 const uint8_t *p_buf, const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf ||
        OSQLCOMM_DONE_XERR_UUID_RPL_LEN > (p_buf_end - p_buf))
        return NULL;

    p_buf = osqlcomm_uuid_rpl_type_get(&(p_osql_done_xerr_uuid->hd), p_buf,
                                       p_buf_end);
    p_buf = osqlcomm_errstat_type_get(&(p_osql_done_xerr_uuid->dt), p_buf,
                                      p_buf_end);

    return p_buf;
}
typedef struct osql_usedb {
    unsigned short tableversion;
    unsigned short tablenamelen;
    char tablename[4]; /* alignment !*/
} osql_usedb_t;

enum {
    OSQLCOMM_USEDB_TBLNAME_OFFSET = 4,
    OSQLCOMM_USEDB_TYPE_LEN = OSQLCOMM_USEDB_TBLNAME_OFFSET + 4
};

BB_COMPILE_TIME_ASSERT(osqlcomm_usedb_type_len,
                       sizeof(osql_usedb_t) == OSQLCOMM_USEDB_TYPE_LEN);

static uint8_t *osqlcomm_usedb_type_put(const osql_usedb_t *p_osql_usedb,
                                        uint8_t *p_buf,
                                        const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf || OSQLCOMM_USEDB_TYPE_LEN > p_buf_end - p_buf)
        return NULL;

    p_buf = buf_put(&(p_osql_usedb->tableversion),
                    sizeof(p_osql_usedb->tableversion), p_buf, p_buf_end);
    p_buf = buf_put(&(p_osql_usedb->tablenamelen),
                    sizeof(p_osql_usedb->tablenamelen), p_buf, p_buf_end);
    p_buf = buf_no_net_put(&(p_osql_usedb->tablename),
                           sizeof(p_osql_usedb->tablename), p_buf, p_buf_end);

    return p_buf;
}

static const uint8_t *osqlcomm_usedb_type_get(osql_usedb_t *p_osql_usedb,
                                              const uint8_t *p_buf,
                                              const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf || OSQLCOMM_USEDB_TYPE_LEN > p_buf_end - p_buf)
        return NULL;

    p_buf = buf_get(&(p_osql_usedb->tableversion),
                    sizeof(p_osql_usedb->tableversion), p_buf, p_buf_end);
    p_buf = buf_get(&(p_osql_usedb->tablenamelen),
                    sizeof(p_osql_usedb->tablenamelen), p_buf, p_buf_end);
    /* only retrieve up to the tablename */

    return p_buf;
}

typedef struct osql_usedb_rpl {
    osql_rpl_t hd;
    osql_usedb_t dt;
} osql_usedb_rpl_t;

enum {
    OSQLCOMM_USEDB_RPL_TYPE_LEN =
        OSQLCOMM_RPL_TYPE_LEN + OSQLCOMM_USEDB_TYPE_LEN
};

BB_COMPILE_TIME_ASSERT(osqlcomm_usedb_rpl_type_len,
                       sizeof(osql_usedb_rpl_t) == OSQLCOMM_USEDB_RPL_TYPE_LEN);

static uint8_t *
osqlcomm_usedb_rpl_type_put(const osql_usedb_rpl_t *p_osql_usedb_rpl,
                            uint8_t *p_buf, uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf || OSQLCOMM_USEDB_RPL_TYPE_LEN > (p_buf_end - p_buf))
        return NULL;

    p_buf = osqlcomm_rpl_type_put(&(p_osql_usedb_rpl->hd), p_buf, p_buf_end);
    p_buf = osqlcomm_usedb_type_put(&(p_osql_usedb_rpl->dt), p_buf, p_buf_end);

    return p_buf;
}

static const uint8_t *
osqlcomm_usedb_rpl_type_get(osql_usedb_rpl_t *p_osql_usedb_rpl,
                            const uint8_t *p_buf, const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf || OSQLCOMM_USEDB_RPL_TYPE_LEN > (p_buf_end - p_buf))
        return NULL;

    p_buf = osqlcomm_rpl_type_get(&(p_osql_usedb_rpl->hd), p_buf, p_buf_end);
    p_buf = osqlcomm_usedb_type_get(&(p_osql_usedb_rpl->dt), p_buf, p_buf_end);

    return p_buf;
}

typedef struct osql_usedb_rpl_uuid {
    osql_uuid_rpl_t hd;
    osql_usedb_t dt;
} osql_usedb_rpl_uuid_t;

enum {
    OSQLCOMM_USEDB_RPL_UUID_TYPE_LEN =
        OSQLCOMM_UUID_RPL_TYPE_LEN + OSQLCOMM_USEDB_TYPE_LEN
};

BB_COMPILE_TIME_ASSERT(osqlcomm_usedb_rpl_uuid_type_len,
                       sizeof(osql_usedb_rpl_uuid_t) ==
                           OSQLCOMM_USEDB_RPL_UUID_TYPE_LEN);

static uint8_t *osqlcomm_usedb_uuid_rpl_type_put(
    const osql_usedb_rpl_uuid_t *p_osql_usedb_uuid_rpl, uint8_t *p_buf,
    uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf ||
        OSQLCOMM_USEDB_RPL_UUID_TYPE_LEN > (p_buf_end - p_buf))
        return NULL;

    p_buf = osqlcomm_uuid_rpl_type_put(&(p_osql_usedb_uuid_rpl->hd), p_buf,
                                       p_buf_end);
    p_buf =
        osqlcomm_usedb_type_put(&(p_osql_usedb_uuid_rpl->dt), p_buf, p_buf_end);

    return p_buf;
}

static const uint8_t *
osqlcomm_usedb_rpl_uuid_type_get(osql_usedb_rpl_uuid_t *p_osql_usedb_uuid_rpl,
                                 const uint8_t *p_buf, const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf ||
        OSQLCOMM_USEDB_RPL_UUID_TYPE_LEN > (p_buf_end - p_buf))
        return NULL;

    p_buf = osqlcomm_uuid_rpl_type_get(&(p_osql_usedb_uuid_rpl->hd), p_buf,
                                       p_buf_end);
    p_buf =
        osqlcomm_usedb_type_get(&(p_osql_usedb_uuid_rpl->dt), p_buf, p_buf_end);

    return p_buf;
}

/* OSQL_CHECKS: bit i set = the next row op's row passes CHECK constraint i (see check_constraints_replica_bits()) */
typedef struct osql_checks {
    uint64_t bits;
} osql_checks_t;

enum { OSQLCOMM_CHECKS_TYPE_LEN = 8 };

BB_COMPILE_TIME_ASSERT(osqlcomm_checks_type_len, sizeof(osql_checks_t) == OSQLCOMM_CHECKS_TYPE_LEN);

enum { OSQLCOMM_CHECKS_RPL_TYPE_LEN = OSQLCOMM_RPL_TYPE_LEN + OSQLCOMM_CHECKS_TYPE_LEN };

enum { OSQLCOMM_CHECKS_RPL_UUID_TYPE_LEN = OSQLCOMM_UUID_RPL_TYPE_LEN + OSQLCOMM_CHECKS_TYPE_LEN };

typedef struct osql_fingerprint {
    unsigned char fingerprint[FINGERPRINTSZ]; /* MD5 of normalized SQL */
} osql_fingerprint_t;

enum { OSQLCOMM_FINGERPRINT_TYPE_LEN = FINGERPRINTSZ };

BB_COMPILE_TIME_ASSERT(osqlcomm_fingerprint_type_len, sizeof(osql_fingerprint_t) == OSQLCOMM_FINGERPRINT_TYPE_LEN);

static uint8_t *osqlcomm_fingerprint_type_put(const osql_fingerprint_t *p_osql_fingerprint, uint8_t *p_buf,
                                              const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf || OSQLCOMM_FINGERPRINT_TYPE_LEN > p_buf_end - p_buf)
        return NULL;

    /* raw opaque bytes, no byte-swap (like a uuid) */
    p_buf =
        buf_no_net_put(&(p_osql_fingerprint->fingerprint), sizeof(p_osql_fingerprint->fingerprint), p_buf, p_buf_end);

    return p_buf;
}

static const uint8_t *osqlcomm_fingerprint_type_get(osql_fingerprint_t *p_osql_fingerprint, const uint8_t *p_buf,
                                                    const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf || OSQLCOMM_FINGERPRINT_TYPE_LEN > p_buf_end - p_buf)
        return NULL;

    p_buf =
        buf_no_net_get(&(p_osql_fingerprint->fingerprint), sizeof(p_osql_fingerprint->fingerprint), p_buf, p_buf_end);

    return p_buf;
}

typedef struct osql_fingerprint_rpl {
    osql_rpl_t hd;
    osql_fingerprint_t dt;
} osql_fingerprint_rpl_t;

enum { OSQLCOMM_FINGERPRINT_RPL_TYPE_LEN = OSQLCOMM_RPL_TYPE_LEN + OSQLCOMM_FINGERPRINT_TYPE_LEN };

BB_COMPILE_TIME_ASSERT(osqlcomm_fingerprint_rpl_type_len,
                       sizeof(osql_fingerprint_rpl_t) == OSQLCOMM_FINGERPRINT_RPL_TYPE_LEN);

static uint8_t *osqlcomm_fingerprint_rpl_type_put(const osql_fingerprint_rpl_t *p_fingerprint_rpl, uint8_t *p_buf,
                                                  uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf || OSQLCOMM_FINGERPRINT_RPL_TYPE_LEN > (p_buf_end - p_buf))
        return NULL;

    p_buf = osqlcomm_rpl_type_put(&(p_fingerprint_rpl->hd), p_buf, p_buf_end);
    p_buf = osqlcomm_fingerprint_type_put(&(p_fingerprint_rpl->dt), p_buf, p_buf_end);

    return p_buf;
}

typedef struct osql_fingerprint_rpl_uuid {
    osql_uuid_rpl_t hd;
    osql_fingerprint_t dt;
} osql_fingerprint_rpl_uuid_t;

enum { OSQLCOMM_FINGERPRINT_RPL_UUID_TYPE_LEN = OSQLCOMM_UUID_RPL_TYPE_LEN + OSQLCOMM_FINGERPRINT_TYPE_LEN };

BB_COMPILE_TIME_ASSERT(osqlcomm_fingerprint_rpl_uuid_type_len,
                       sizeof(osql_fingerprint_rpl_uuid_t) == OSQLCOMM_FINGERPRINT_RPL_UUID_TYPE_LEN);

static uint8_t *osqlcomm_fingerprint_uuid_rpl_type_put(const osql_fingerprint_rpl_uuid_t *p_fingerprint_uuid_rpl,
                                                       uint8_t *p_buf, uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf || OSQLCOMM_FINGERPRINT_RPL_UUID_TYPE_LEN > (p_buf_end - p_buf))
        return NULL;

    p_buf = osqlcomm_uuid_rpl_type_put(&(p_fingerprint_uuid_rpl->hd), p_buf, p_buf_end);
    p_buf = osqlcomm_fingerprint_type_put(&(p_fingerprint_uuid_rpl->dt), p_buf, p_buf_end);

    return p_buf;
}

/* Who is driving this transaction, for comdb2_active_osqls on the master. The
 * taskname is not null-terminated here; the rest follows the message (OSQL_USEDB). */
typedef struct osql_clientinfo {
    int pid;
    int tasknamelen;  /* including trailing 0 */
    char taskname[8]; /* alignment: keeps the rpl types a multiple of 8 */
} osql_clientinfo_t;

enum { OSQLCOMM_CLIENTINFO_TYPE_LEN = 4 + 4 + 8 };

BB_COMPILE_TIME_ASSERT(osqlcomm_clientinfo_type_len, sizeof(osql_clientinfo_t) == OSQLCOMM_CLIENTINFO_TYPE_LEN);

static uint8_t *osqlcomm_clientinfo_type_put(const osql_clientinfo_t *p_osql_clientinfo, uint8_t *p_buf,
                                             const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf || OSQLCOMM_CLIENTINFO_TYPE_LEN > p_buf_end - p_buf)
        return NULL;

    p_buf = buf_put(&(p_osql_clientinfo->pid), sizeof(p_osql_clientinfo->pid), p_buf, p_buf_end);
    p_buf = buf_put(&(p_osql_clientinfo->tasknamelen), sizeof(p_osql_clientinfo->tasknamelen), p_buf, p_buf_end);
    p_buf = buf_no_net_put(&(p_osql_clientinfo->taskname), sizeof(p_osql_clientinfo->taskname), p_buf, p_buf_end);

    return p_buf;
}

static const uint8_t *osqlcomm_clientinfo_type_get(osql_clientinfo_t *p_osql_clientinfo, const uint8_t *p_buf,
                                                   const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf || OSQLCOMM_CLIENTINFO_TYPE_LEN > p_buf_end - p_buf)
        return NULL;

    p_buf = buf_get(&(p_osql_clientinfo->pid), sizeof(p_osql_clientinfo->pid), p_buf, p_buf_end);
    p_buf = buf_get(&(p_osql_clientinfo->tasknamelen), sizeof(p_osql_clientinfo->tasknamelen), p_buf, p_buf_end);
    /* stop before the taskname and return it in place, as usedb does */

    return p_buf;
}

typedef struct osql_clientinfo_rpl {
    osql_rpl_t hd;
    osql_clientinfo_t dt;
} osql_clientinfo_rpl_t;

enum { OSQLCOMM_CLIENTINFO_RPL_TYPE_LEN = OSQLCOMM_RPL_TYPE_LEN + OSQLCOMM_CLIENTINFO_TYPE_LEN };

BB_COMPILE_TIME_ASSERT(osqlcomm_clientinfo_rpl_type_len,
                       sizeof(osql_clientinfo_rpl_t) == OSQLCOMM_CLIENTINFO_RPL_TYPE_LEN);

static uint8_t *osqlcomm_clientinfo_rpl_type_put(const osql_clientinfo_rpl_t *p_clientinfo_rpl, uint8_t *p_buf,
                                                 uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf || OSQLCOMM_CLIENTINFO_RPL_TYPE_LEN > (p_buf_end - p_buf))
        return NULL;

    p_buf = osqlcomm_rpl_type_put(&(p_clientinfo_rpl->hd), p_buf, p_buf_end);
    p_buf = osqlcomm_clientinfo_type_put(&(p_clientinfo_rpl->dt), p_buf, p_buf_end);

    return p_buf;
}

typedef struct osql_clientinfo_rpl_uuid {
    osql_uuid_rpl_t hd;
    osql_clientinfo_t dt;
} osql_clientinfo_rpl_uuid_t;

enum { OSQLCOMM_CLIENTINFO_RPL_UUID_TYPE_LEN = OSQLCOMM_UUID_RPL_TYPE_LEN + OSQLCOMM_CLIENTINFO_TYPE_LEN };

BB_COMPILE_TIME_ASSERT(osqlcomm_clientinfo_rpl_uuid_type_len,
                       sizeof(osql_clientinfo_rpl_uuid_t) == OSQLCOMM_CLIENTINFO_RPL_UUID_TYPE_LEN);

static uint8_t *osqlcomm_clientinfo_uuid_rpl_type_put(const osql_clientinfo_rpl_uuid_t *p_clientinfo_uuid_rpl,
                                                      uint8_t *p_buf, uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf || OSQLCOMM_CLIENTINFO_RPL_UUID_TYPE_LEN > (p_buf_end - p_buf))
        return NULL;

    p_buf = osqlcomm_uuid_rpl_type_put(&(p_clientinfo_uuid_rpl->hd), p_buf, p_buf_end);
    p_buf = osqlcomm_clientinfo_type_put(&(p_clientinfo_uuid_rpl->dt), p_buf, p_buf_end);

    return p_buf;
}

typedef struct osql_index {
    unsigned long long seq;
    int ixnum;
    int nData;
} osql_index_t;

enum { OSQLCOMM_INDEX_TYPE_LEN = 8 + 4 + 4 };

BB_COMPILE_TIME_ASSERT(osqlcomm_index_type_len,
                       sizeof(osql_index_t) == OSQLCOMM_INDEX_TYPE_LEN);

static uint8_t *osqlcomm_index_type_put(const osql_index_t *p_osql_index,
                                        uint8_t *p_buf,
                                        const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf || OSQLCOMM_INDEX_TYPE_LEN > (p_buf_end - p_buf))
        return NULL;

    p_buf = buf_no_net_put(&(p_osql_index->seq), sizeof(p_osql_index->seq),
                           p_buf, p_buf_end);
    p_buf = buf_put(&(p_osql_index->ixnum), sizeof(p_osql_index->ixnum), p_buf,
                    p_buf_end);
    p_buf = buf_put(&(p_osql_index->nData), sizeof(p_osql_index->nData), p_buf,
                    p_buf_end);

    return p_buf;
}

static const uint8_t *osqlcomm_index_type_get(osql_index_t *p_osql_index,
                                              const uint8_t *p_buf,
                                              const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf || OSQLCOMM_INDEX_TYPE_LEN > (p_buf_end - p_buf))
        return NULL;

    p_buf = buf_no_net_get(&(p_osql_index->seq), sizeof(p_osql_index->seq),
                           p_buf, p_buf_end);
    p_buf = buf_get(&(p_osql_index->ixnum), sizeof(p_osql_index->ixnum), p_buf,
                    p_buf_end);
    p_buf = buf_get(&(p_osql_index->nData), sizeof(p_osql_index->nData), p_buf,
                    p_buf_end);

    return p_buf;
}

typedef struct osql_index_rpl {
    osql_rpl_t hd;
    osql_index_t dt;
} osql_index_rpl_t;

enum {
    OSQLCOMM_INDEX_RPL_TYPE_LEN =
        OSQLCOMM_RPL_TYPE_LEN + OSQLCOMM_INDEX_TYPE_LEN
};

BB_COMPILE_TIME_ASSERT(osqlcomm_index_rpl_type_len,
                       sizeof(osql_index_rpl_t) == OSQLCOMM_INDEX_RPL_TYPE_LEN);

static uint8_t *
osqlcomm_index_rpl_type_put(const osql_index_rpl_t *p_osql_index_rpl,
                            uint8_t *p_buf, const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf || OSQLCOMM_INDEX_RPL_TYPE_LEN > (p_buf_end - p_buf))
        return NULL;

    p_buf = osqlcomm_rpl_type_put(&(p_osql_index_rpl->hd), p_buf, p_buf_end);
    p_buf = osqlcomm_index_type_put(&(p_osql_index_rpl->dt), p_buf, p_buf_end);

    return p_buf;
}

static const uint8_t *
osqlcomm_index_rpl_type_get(osql_index_rpl_t *p_osql_index_rpl,
                            const uint8_t *p_buf, const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf || OSQLCOMM_INDEX_RPL_TYPE_LEN > (p_buf_end - p_buf))
        return NULL;

    p_buf = osqlcomm_rpl_type_get(&(p_osql_index_rpl->hd), p_buf, p_buf_end);
    p_buf = osqlcomm_index_type_get(&(p_osql_index_rpl->dt), p_buf, p_buf_end);

    return p_buf;
}

typedef struct osql_index_uuid_rpl {
    osql_uuid_rpl_t hd;
    osql_index_t dt;
} osql_index_uuid_rpl_t;

enum {
    OSQLCOMM_INDEX_UUID_RPL_TYPE_LEN =
        OSQLCOMM_UUID_RPL_TYPE_LEN + OSQLCOMM_INDEX_TYPE_LEN
};

BB_COMPILE_TIME_ASSERT(osqlcomm_index_rpl_uuid_type_len,
                       sizeof(osql_index_uuid_rpl_t) ==
                           OSQLCOMM_INDEX_UUID_RPL_TYPE_LEN);

static uint8_t *osqlcomm_index_uuid_rpl_type_put(
    const osql_index_uuid_rpl_t *p_osql_index_uuid_rpl, uint8_t *p_buf,
    const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf ||
        OSQLCOMM_INDEX_UUID_RPL_TYPE_LEN > (p_buf_end - p_buf))
        return NULL;

    p_buf = osqlcomm_uuid_rpl_type_put(&(p_osql_index_uuid_rpl->hd), p_buf,
                                       p_buf_end);
    p_buf =
        osqlcomm_index_type_put(&(p_osql_index_uuid_rpl->dt), p_buf, p_buf_end);

    return p_buf;
}

static const uint8_t *
osqlcomm_index_uuid_rpl_type_get(osql_index_uuid_rpl_t *p_osql_index_uuid_rpl,
                                 const uint8_t *p_buf, const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf ||
        OSQLCOMM_INDEX_UUID_RPL_TYPE_LEN > (p_buf_end - p_buf))
        return NULL;

    p_buf = osqlcomm_uuid_rpl_type_get(&(p_osql_index_uuid_rpl->hd), p_buf,
                                       p_buf_end);
    p_buf =
        osqlcomm_index_type_get(&(p_osql_index_uuid_rpl->dt), p_buf, p_buf_end);

    return p_buf;
}

typedef struct osql_ins {
    unsigned long long seq;
    int flags; /* feature flags */
    int upsert_flags;
    unsigned long long dk; /* flag to indicate which keys to modify */
    int nData;
    char pData[4]; /* alignment! - pass some useful data instead of padding */
} osql_ins_t;

enum { OSQLCOMM_INS_TYPE_LEN = 8 + 4 + 4 + 8 + 4 + 4 };
enum { OSQLCOMM_INS_LEGACY_TYPE_LEN = 8 + 4 + 4 }; /* seq + nData + pData */

BB_COMPILE_TIME_ASSERT(osqlcomm_ins_type_len,
                       sizeof(osql_ins_t) == OSQLCOMM_INS_TYPE_LEN);

/* Flags that attach with OSQL_INSERT. */
enum osql_insert_flags {
    OSQL_INSERT_UPSERT = 1 << 0,
    OSQL_INSERT_SEND_DK = 1 << 1,
};

static uint8_t *osqlcomm_ins_type_put(const osql_ins_t *p_osql_ins,
                                      uint8_t *p_buf, const uint8_t *p_buf_end,
                                      int is_legacy)
{
    int expected_len;
    int flags = p_osql_ins->flags;
    if (!is_legacy) {
        expected_len = OSQLCOMM_INS_TYPE_LEN;
        if ((flags & OSQL_INSERT_UPSERT) == 0)
            expected_len -= sizeof(int);
        if ((flags & OSQL_INSERT_SEND_DK) == 0)
            expected_len -= sizeof(unsigned long long);
    } else {
        expected_len = OSQLCOMM_INS_LEGACY_TYPE_LEN;
    }

    if (p_buf_end < p_buf || expected_len > (p_buf_end - p_buf))
        return NULL;

    p_buf = buf_no_net_put(&(p_osql_ins->seq), sizeof(p_osql_ins->seq), p_buf,
                           p_buf_end);
    if (!is_legacy)
        p_buf = buf_no_net_put(&(p_osql_ins->flags), sizeof(p_osql_ins->flags),
                               p_buf, p_buf_end);
    if (!is_legacy && (flags & OSQL_INSERT_UPSERT))
        p_buf =
            buf_no_net_put(&(p_osql_ins->upsert_flags),
                           sizeof(p_osql_ins->upsert_flags), p_buf, p_buf_end);
    if (!is_legacy && (flags & OSQL_INSERT_SEND_DK))
        p_buf = buf_no_net_put(&(p_osql_ins->dk), sizeof(p_osql_ins->dk), p_buf,
                               p_buf_end);
    p_buf = buf_put(&(p_osql_ins->nData), sizeof(p_osql_ins->nData), p_buf,
                    p_buf_end);
    /* leave p_buf pointing at pData */

    return p_buf;
}

static const uint8_t *osqlcomm_ins_type_get(osql_ins_t *p_osql_ins,
                                            const uint8_t *p_buf,
                                            const uint8_t *p_buf_end,
                                            int is_legacy)
{
    if (p_buf_end < p_buf || OSQLCOMM_INS_LEGACY_TYPE_LEN > (p_buf_end - p_buf))
        return NULL;

    p_buf = buf_no_net_get(&(p_osql_ins->seq), sizeof(p_osql_ins->seq), p_buf,
                           p_buf_end);
    p_osql_ins->dk = -1ULL;
    p_osql_ins->upsert_flags = 0;
    if (!is_legacy) {
        int expected_len = sizeof(p_osql_ins->nData);
        p_buf = buf_no_net_get(&(p_osql_ins->flags), sizeof(p_osql_ins->flags),
                               p_buf, p_buf_end);
        if (p_osql_ins->flags & OSQL_INSERT_UPSERT)
            expected_len += sizeof(p_osql_ins->upsert_flags);
        if (p_osql_ins->flags & OSQL_INSERT_SEND_DK)
            expected_len += sizeof(p_osql_ins->dk);
        if (expected_len > (p_buf_end - p_buf))
            return NULL;
        if (p_osql_ins->flags & OSQL_INSERT_UPSERT)
            p_buf = buf_no_net_get(&(p_osql_ins->upsert_flags),
                                   sizeof(p_osql_ins->upsert_flags), p_buf,
                                   p_buf_end);
        if (p_osql_ins->flags & OSQL_INSERT_SEND_DK)
            p_buf = buf_no_net_get(&(p_osql_ins->dk), sizeof(p_osql_ins->dk),
                                   p_buf, p_buf_end);
    }
    p_buf = buf_get(&(p_osql_ins->nData), sizeof(p_osql_ins->nData), p_buf,
                    p_buf_end);
    /* leave p_buf pointing at pData */

    return p_buf;
}

typedef struct osql_ins_rpl {
    osql_rpl_t hd;
    osql_ins_t dt;
} osql_ins_rpl_t;

enum {
    OSQLCOMM_INS_RPL_TYPE_LEN =
        OSQLCOMM_RPL_TYPE_LEN + OSQLCOMM_INS_LEGACY_TYPE_LEN
};

static uint8_t *osqlcomm_ins_rpl_type_put(const osql_ins_rpl_t *p_osql_ins_rpl,
                                          uint8_t *p_buf,
                                          const uint8_t *p_buf_end)
{
    p_buf = osqlcomm_rpl_type_put(&(p_osql_ins_rpl->hd), p_buf, p_buf_end);
    p_buf = osqlcomm_ins_type_put(&(p_osql_ins_rpl->dt), p_buf, p_buf_end, 1);

    return p_buf;
}

typedef struct osql_ins_uuid_rpl {
    osql_uuid_rpl_t hd;
    osql_ins_t dt;
} osql_ins_uuid_rpl_t;

enum {
    OSQLCOMM_INS_UUID_RPL_TYPE_LEN =
        OSQLCOMM_UUID_RPL_TYPE_LEN + OSQLCOMM_INS_TYPE_LEN
};

BB_COMPILE_TIME_ASSERT(osqlcomm_ins_rpl_uuid_type_len,
                       sizeof(osql_ins_uuid_rpl_t) ==
                           OSQLCOMM_INS_UUID_RPL_TYPE_LEN);

static uint8_t *
osqlcomm_ins_uuid_rpl_type_put(const osql_ins_uuid_rpl_t *p_osql_ins_uuid_rpl,
                               uint8_t *p_buf, const uint8_t *p_buf_end)
{
    p_buf = osqlcomm_uuid_rpl_type_put(&(p_osql_ins_uuid_rpl->hd), p_buf,
                                       p_buf_end);
    p_buf =
        osqlcomm_ins_type_put(&(p_osql_ins_uuid_rpl->dt), p_buf, p_buf_end, 0);
    return p_buf;
}

typedef struct osql_updstat {
    unsigned long long seq;
    int padding1;
    int nStat; /* 1 => stat1 or 2 => stat2 */
    int nData;
    char pData[4];
} osql_updstat_t;

enum { OSQLCOMM_UPDSTAT_TYPE_LEN = 8 + 4 + 4 + 4 + 4 };

BB_COMPILE_TIME_ASSERT(osqlcomm_updstat_len,
                       sizeof(osql_updstat_t) == OSQLCOMM_UPDSTAT_TYPE_LEN);

static const uint8_t *osqlcomm_updstat_type_get(osql_updstat_t *p_osql_updstat,
                                                const uint8_t *p_buf,
                                                const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf || OSQLCOMM_UPDSTAT_TYPE_LEN > (p_buf_end - p_buf))
        return NULL;

    p_buf = buf_no_net_get(&(p_osql_updstat->seq), sizeof(p_osql_updstat->seq),
                           p_buf, p_buf_end);
    p_buf = buf_no_net_get(&(p_osql_updstat->padding1),
                           sizeof(p_osql_updstat->padding1), p_buf, p_buf_end);
    p_buf = buf_get(&(p_osql_updstat->nStat), sizeof(p_osql_updstat->nStat),
                    p_buf, p_buf_end);
    p_buf = buf_get(&(p_osql_updstat->nData), sizeof(p_osql_updstat->nData),
                    p_buf, p_buf_end);

    /* leave p_buf pointing at pData */
    return p_buf;
}

static uint8_t *osqlcomm_updstat_type_put(const osql_updstat_t *p_osql_updstat,
                                          uint8_t *p_buf,
                                          const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf || OSQLCOMM_UPDSTAT_TYPE_LEN > (p_buf_end - p_buf))
        return NULL;

    p_buf = buf_no_net_put(&(p_osql_updstat->seq), sizeof(p_osql_updstat->seq),
                           p_buf, p_buf_end);
    p_buf = buf_no_net_put(&(p_osql_updstat->padding1),
                           sizeof(p_osql_updstat->padding1), p_buf, p_buf_end);
    p_buf = buf_put(&(p_osql_updstat->nStat), sizeof(p_osql_updstat->nStat),
                    p_buf, p_buf_end);
    p_buf = buf_put(&(p_osql_updstat->nData), sizeof(p_osql_updstat->nData),
                    p_buf, p_buf_end);

    /* leave p_buf pointing at pData */
    return p_buf;
}

typedef struct osql_updstat_rpl {
    osql_rpl_t hd;
    osql_updstat_t dt;
} osql_updstat_rpl_t;

enum {
    OSQLCOMM_UPDSTAT_RPL_TYPE_LEN =
        OSQLCOMM_RPL_TYPE_LEN + OSQLCOMM_UPDSTAT_TYPE_LEN
};

static uint8_t *
osqlcomm_updstat_rpl_type_put(const osql_updstat_rpl_t *p_osql_updstat_rpl,
                              uint8_t *p_buf, const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf ||
        OSQLCOMM_UPDSTAT_RPL_TYPE_LEN > (p_buf_end - p_buf))
        return NULL;

    p_buf = osqlcomm_rpl_type_put(&(p_osql_updstat_rpl->hd), p_buf, p_buf_end);
    p_buf =
        osqlcomm_updstat_type_put(&(p_osql_updstat_rpl->dt), p_buf, p_buf_end);

    return p_buf;
}

static const uint8_t *
osqlcomm_updstat_rpl_type_get(osql_updstat_rpl_t *p_osql_updstat_rpl,
                              const uint8_t *p_buf, const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf ||
        OSQLCOMM_UPDSTAT_RPL_TYPE_LEN > (p_buf_end - p_buf))
        return NULL;

    p_buf = osqlcomm_rpl_type_get(&(p_osql_updstat_rpl->hd), p_buf, p_buf_end);
    p_buf =
        osqlcomm_updstat_type_get(&(p_osql_updstat_rpl->dt), p_buf, p_buf_end);

    return p_buf;
}

typedef struct osql_updstat_uuid_rpl {
    osql_uuid_rpl_t hd;
    osql_updstat_t dt;
} osql_updstat_uuid_rpl_t;

enum {
    OSQLCOMM_UPDSTAT_UUID_RPL_TYPE_LEN =
        OSQLCOMM_UUID_RPL_TYPE_LEN + OSQLCOMM_UPDSTAT_TYPE_LEN
};

static uint8_t *osqlcomm_updstat_uuid_rpl_type_put(
    const osql_updstat_uuid_rpl_t *p_osql_updstat_rpl, uint8_t *p_buf,
    const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf ||
        OSQLCOMM_UPDSTAT_UUID_RPL_TYPE_LEN > (p_buf_end - p_buf))
        return NULL;

    p_buf =
        osqlcomm_uuid_rpl_type_put(&(p_osql_updstat_rpl->hd), p_buf, p_buf_end);
    p_buf =
        osqlcomm_updstat_type_put(&(p_osql_updstat_rpl->dt), p_buf, p_buf_end);

    return p_buf;
}

static const uint8_t *
osqlcomm_updstat_uuid_rpl_type_get(osql_updstat_uuid_rpl_t *p_osql_updstat_rpl,
                                   const uint8_t *p_buf,
                                   const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf ||
        OSQLCOMM_UPDSTAT_UUID_RPL_TYPE_LEN > (p_buf_end - p_buf))
        return NULL;

    p_buf =
        osqlcomm_uuid_rpl_type_get(&(p_osql_updstat_rpl->hd), p_buf, p_buf_end);
    p_buf =
        osqlcomm_updstat_type_get(&(p_osql_updstat_rpl->dt), p_buf, p_buf_end);

    return p_buf;
}

typedef struct osql_upd {
    unsigned long long genid;
    unsigned long long ins_keys;
    unsigned long long del_keys;
    int nData;
    char pData[4]; /* alignment! - pass some useful data instead of padding */
} osql_upd_t;

enum { OSQLCOMM_UPD_TYPE_LEN = 8 + 8 + 8 + 4 + 4 };

BB_COMPILE_TIME_ASSERT(osqlcomm_upd_type_len,
                       sizeof(osql_upd_t) == OSQLCOMM_UPD_TYPE_LEN);

static uint8_t *osqlcomm_upd_type_put(const osql_upd_t *p_osql_upd,
                                      uint8_t *p_buf, const uint8_t *p_buf_end,
                                      int send_dk)
{
    if (p_buf_end < p_buf ||
        (send_dk ? OSQLCOMM_UPD_TYPE_LEN
                 : OSQLCOMM_UPD_TYPE_LEN - sizeof(unsigned long long) -
                       sizeof(unsigned long long)) > (p_buf_end - p_buf))
        return NULL;

    p_buf = buf_no_net_put(&(p_osql_upd->genid), sizeof(p_osql_upd->genid),
                           p_buf, p_buf_end);
    if (send_dk) {
        p_buf = buf_no_net_put(&(p_osql_upd->ins_keys),
                               sizeof(p_osql_upd->ins_keys), p_buf, p_buf_end);
        p_buf = buf_no_net_put(&(p_osql_upd->del_keys),
                               sizeof(p_osql_upd->del_keys), p_buf, p_buf_end);
    }
    p_buf = buf_put(&(p_osql_upd->nData), sizeof(p_osql_upd->nData), p_buf,
                    p_buf_end);
    /* don't copy any of the pData */

    return p_buf;
}

static const uint8_t *osqlcomm_upd_type_get(osql_upd_t *p_osql_upd,
                                            const uint8_t *p_buf,
                                            const uint8_t *p_buf_end,
                                            int recv_dk)
{
    if (p_buf_end < p_buf ||
        (recv_dk ? OSQLCOMM_UPD_TYPE_LEN
                 : OSQLCOMM_UPD_TYPE_LEN - sizeof(unsigned long long) -
                       sizeof(unsigned long long)) > (p_buf_end - p_buf))
        return NULL;

    p_buf = buf_no_net_get(&(p_osql_upd->genid), sizeof(p_osql_upd->genid),
                           p_buf, p_buf_end);
    if (recv_dk) {
        p_buf = buf_no_net_get(&(p_osql_upd->ins_keys),
                               sizeof(p_osql_upd->ins_keys), p_buf, p_buf_end);
        p_buf = buf_no_net_get(&(p_osql_upd->del_keys),
                               sizeof(p_osql_upd->del_keys), p_buf, p_buf_end);
    }
    p_buf = buf_get(&(p_osql_upd->nData), sizeof(p_osql_upd->nData), p_buf,
                    p_buf_end);
    /* don't copy any of the pData */

    return p_buf;
}

typedef struct osql_upd_rpl {
    osql_rpl_t hd;
    osql_upd_t dt;
} osql_upd_rpl_t;

enum {
    OSQLCOMM_UPD_RPL_TYPE_LEN = OSQLCOMM_RPL_TYPE_LEN + OSQLCOMM_UPD_TYPE_LEN
};

BB_COMPILE_TIME_ASSERT(osqlcomm_upd_rpl_type_len,
                       sizeof(osql_upd_rpl_t) == OSQLCOMM_UPD_RPL_TYPE_LEN);

static uint8_t *osqlcomm_upd_rpl_type_put(const osql_upd_rpl_t *p_osql_upd_rpl,
                                          uint8_t *p_buf,
                                          const uint8_t *p_buf_end, int send_dk)
{
    if (p_buf_end < p_buf ||
        (send_dk ? OSQLCOMM_UPD_RPL_TYPE_LEN
                 : OSQLCOMM_UPD_RPL_TYPE_LEN - sizeof(unsigned long long) -
                       sizeof(unsigned long long)) > (p_buf_end - p_buf))
        return NULL;

    p_buf = osqlcomm_rpl_type_put(&(p_osql_upd_rpl->hd), p_buf, p_buf_end);
    p_buf =
        osqlcomm_upd_type_put(&(p_osql_upd_rpl->dt), p_buf, p_buf_end, send_dk);

    return p_buf;
}

static const uint8_t *osqlcomm_upd_rpl_type_get(osql_upd_rpl_t *p_osql_upd_rpl,
                                                const uint8_t *p_buf,
                                                const uint8_t *p_buf_end,
                                                int recv_dk)
{
    if (p_buf_end < p_buf ||
        (recv_dk ? OSQLCOMM_UPD_RPL_TYPE_LEN
                 : OSQLCOMM_UPD_RPL_TYPE_LEN - sizeof(unsigned long long) -
                       sizeof(unsigned long long)) > (p_buf_end - p_buf))
        return NULL;

    p_buf = osqlcomm_rpl_type_get(&(p_osql_upd_rpl->hd), p_buf, p_buf_end);
    p_buf =
        osqlcomm_upd_type_get(&(p_osql_upd_rpl->dt), p_buf, p_buf_end, recv_dk);

    return p_buf;
}

typedef struct osql_upd_uuid_rpl {
    osql_uuid_rpl_t hd;
    osql_upd_t dt;
} osql_upd_uuid_rpl_t;

enum {
    OSQLCOMM_UPD_UUID_RPL_TYPE_LEN =
        OSQLCOMM_UUID_RPL_TYPE_LEN + OSQLCOMM_UPD_TYPE_LEN
};

BB_COMPILE_TIME_ASSERT(osqlcomm_upd_uuid_rpl_type_len,
                       sizeof(osql_upd_uuid_rpl_t) ==
                           OSQLCOMM_UPD_UUID_RPL_TYPE_LEN);

static uint8_t *
osqlcomm_upd_uuid_rpl_type_put(const osql_upd_uuid_rpl_t *p_osql_upd_rpl,
                               uint8_t *p_buf, const uint8_t *p_buf_end,
                               int send_dk)
{
    if (p_buf_end < p_buf ||
        (send_dk ? OSQLCOMM_UPD_UUID_RPL_TYPE_LEN
                 : OSQLCOMM_UPD_UUID_RPL_TYPE_LEN - sizeof(unsigned long long) -
                       sizeof(unsigned long long)) > (p_buf_end - p_buf))
        return NULL;

    p_buf = osqlcomm_uuid_rpl_type_put(&(p_osql_upd_rpl->hd), p_buf, p_buf_end);
    p_buf =
        osqlcomm_upd_type_put(&(p_osql_upd_rpl->dt), p_buf, p_buf_end, send_dk);

    return p_buf;
}

static const uint8_t *
osqlcomm_upd_uuid_rpl_type_get(osql_upd_uuid_rpl_t *p_osql_upd_rpl,
                               const uint8_t *p_buf, const uint8_t *p_buf_end,
                               int recv_dk)
{
    if (p_buf_end < p_buf ||
        (recv_dk ? OSQLCOMM_UPD_UUID_RPL_TYPE_LEN
                 : OSQLCOMM_UPD_UUID_RPL_TYPE_LEN - sizeof(unsigned long long) -
                       sizeof(unsigned long long)) > (p_buf_end - p_buf))
        return NULL;

    p_buf = osqlcomm_uuid_rpl_type_get(&(p_osql_upd_rpl->hd), p_buf, p_buf_end);
    p_buf =
        osqlcomm_upd_type_get(&(p_osql_upd_rpl->dt), p_buf, p_buf_end, recv_dk);

    return p_buf;
}

typedef struct osql_clrtbl_rpl {
    osql_rpl_t
        hd; /* there is no reply specific data, usedb contains the table name */
} osql_clrtbl_rpl_t;

typedef struct osql_qblob {
    unsigned long long seq;
    int id;
    int bloblen;
    char blob[8];
} osql_qblob_t;

enum { OSQLCOMM_QBLOB_TYPE_LEN = 8 + 4 + 4 + 8 };

BB_COMPILE_TIME_ASSERT(osqlcomm_qblob_type_len,
                       sizeof(osql_qblob_t) == OSQLCOMM_QBLOB_TYPE_LEN);

static uint8_t *osqlcomm_qblob_type_put(const osql_qblob_t *p_qblob,
                                        uint8_t *p_buf,
                                        const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf || OSQLCOMM_QBLOB_TYPE_LEN > (p_buf_end - p_buf))
        return NULL;

    p_buf = buf_put(&(p_qblob->seq), sizeof(p_qblob->seq), p_buf, p_buf_end);
    p_buf = buf_put(&(p_qblob->id), sizeof(p_qblob->id), p_buf, p_buf_end);
    p_buf = buf_put(&(p_qblob->bloblen), sizeof(p_qblob->bloblen), p_buf,
                    p_buf_end);
    /* this only writes up to the blob */

    return p_buf;
}

static const uint8_t *osqlcomm_qblob_type_get(osql_qblob_t *p_qblob,
                                              const uint8_t *p_buf,
                                              const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf || OSQLCOMM_QBLOB_TYPE_LEN > (p_buf_end - p_buf))
        return NULL;

    p_buf = buf_get(&(p_qblob->seq), sizeof(p_qblob->seq), p_buf, p_buf_end);
    p_buf = buf_get(&(p_qblob->id), sizeof(p_qblob->id), p_buf, p_buf_end);
    p_buf = buf_get(&(p_qblob->bloblen), sizeof(p_qblob->bloblen), p_buf,
                    p_buf_end);
    /* this only reads up to the blob */

    return p_buf;
}

typedef struct osql_qblob_rpl {
    osql_rpl_t hd;
    osql_qblob_t dt;
} osql_qblob_rpl_t;

enum {
    OSQLCOMM_QBLOB_RPL_TYPE_LEN =
        OSQLCOMM_RPL_TYPE_LEN + OSQLCOMM_QBLOB_TYPE_LEN
};

BB_COMPILE_TIME_ASSERT(osqlcomm_qblob_rpl_type_len,
                       sizeof(osql_qblob_rpl_t) == OSQLCOMM_QBLOB_RPL_TYPE_LEN);

static uint8_t *osqlcomm_qblob_rpl_type_put(const osql_qblob_rpl_t *p_qblob,
                                            uint8_t *p_buf,
                                            const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf || OSQLCOMM_QBLOB_RPL_TYPE_LEN > (p_buf_end - p_buf))
        return NULL;

    p_buf = osqlcomm_rpl_type_put(&(p_qblob->hd), p_buf, p_buf_end);
    p_buf = osqlcomm_qblob_type_put(&(p_qblob->dt), p_buf, p_buf_end);

    return p_buf;
}

static const uint8_t *osqlcomm_qblob_rpl_type_get(osql_qblob_rpl_t *p_qblob,
                                                  const uint8_t *p_buf,
                                                  const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf || OSQLCOMM_QBLOB_RPL_TYPE_LEN > (p_buf_end - p_buf))
        return NULL;

    p_buf = osqlcomm_rpl_type_get(&(p_qblob->hd), p_buf, p_buf_end);
    p_buf = osqlcomm_qblob_type_get(&(p_qblob->dt), p_buf, p_buf_end);

    return p_buf;
}

typedef struct osql_qblob_uuid_rpl {
    osql_uuid_rpl_t hd;
    osql_qblob_t dt;
} osql_qblob_uuid_rpl_t;

enum {
    OSQLCOMM_QBLOB_UUID_RPL_TYPE_LEN =
        OSQLCOMM_UUID_RPL_TYPE_LEN + OSQLCOMM_QBLOB_TYPE_LEN
};

BB_COMPILE_TIME_ASSERT(osqlcomm_qblob_uuid_rpl_type_len,
                       sizeof(osql_qblob_uuid_rpl_t) ==
                           OSQLCOMM_QBLOB_UUID_RPL_TYPE_LEN);

static uint8_t *
osqlcomm_qblob_uuid_rpl_type_put(const osql_qblob_uuid_rpl_t *p_qblob,
                                 uint8_t *p_buf, const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf ||
        OSQLCOMM_QBLOB_UUID_RPL_TYPE_LEN > (p_buf_end - p_buf))
        return NULL;

    p_buf = osqlcomm_uuid_rpl_type_put(&(p_qblob->hd), p_buf, p_buf_end);
    p_buf = osqlcomm_qblob_type_put(&(p_qblob->dt), p_buf, p_buf_end);

    return p_buf;
}

static const uint8_t *
osqlcomm_qblob_uuid_rpl_type_get(osql_qblob_uuid_rpl_t *p_qblob,
                                 const uint8_t *p_buf, const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf ||
        OSQLCOMM_QBLOB_UUID_RPL_TYPE_LEN > (p_buf_end - p_buf))
        return NULL;

    p_buf = osqlcomm_uuid_rpl_type_get(&(p_qblob->hd), p_buf, p_buf_end);
    p_buf = osqlcomm_qblob_type_get(&(p_qblob->dt), p_buf, p_buf_end);

    return p_buf;
}

typedef struct osql_updcols {
    unsigned long long seq;
    int ncols;
    int padding;
    int clist[2];
} osql_updcols_t;

enum { OSQLCOMM_UPDCOLS_TYPE_LEN = 8 + 4 + 4 + 8 };

BB_COMPILE_TIME_ASSERT(osqlcomm_updcols_type_len,
                       sizeof(osql_updcols_t) == OSQLCOMM_UPDCOLS_TYPE_LEN);

static uint8_t *osqlcomm_updcols_type_put(const osql_updcols_t *p_updcols,
                                          uint8_t *p_buf,
                                          const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf || OSQLCOMM_UPDCOLS_TYPE_LEN > (p_buf_end - p_buf))
        return NULL;

    p_buf =
        buf_put(&(p_updcols->seq), sizeof(p_updcols->seq), p_buf, p_buf_end);
    p_buf = buf_put(&(p_updcols->ncols), sizeof(p_updcols->ncols), p_buf,
                    p_buf_end);
    /*  don't pack the column list- it's done manually */

    return p_buf;
}

static const uint8_t *osqlcomm_updcols_type_get(osql_updcols_t *p_updcols,
                                                const uint8_t *p_buf,
                                                const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf || OSQLCOMM_UPDCOLS_TYPE_LEN > (p_buf_end - p_buf))
        return NULL;

    p_buf =
        buf_get(&(p_updcols->seq), sizeof(p_updcols->seq), p_buf, p_buf_end);
    p_buf = buf_get(&(p_updcols->ncols), sizeof(p_updcols->ncols), p_buf,
                    p_buf_end);
    /*  don't pack the column list- it's done manually later */

    return p_buf;
}

typedef struct osql_updcols_rpl {
    osql_rpl_t hd;
    osql_updcols_t dt;
} osql_updcols_rpl_t;

enum {
    OSQLCOMM_UPDCOLS_RPL_TYPE_LEN =
        OSQLCOMM_RPL_TYPE_LEN + OSQLCOMM_UPDCOLS_TYPE_LEN
};

BB_COMPILE_TIME_ASSERT(osqlcomm_updcols_rpl_type_len,
                       sizeof(osql_updcols_rpl_t) ==
                           OSQLCOMM_UPDCOLS_RPL_TYPE_LEN);

static uint8_t *
osqlcomm_updcols_rpl_type_put(const osql_updcols_rpl_t *p_updcols_rpl,
                              uint8_t *p_buf, const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf ||
        OSQLCOMM_UPDCOLS_RPL_TYPE_LEN > (p_buf_end - p_buf))
        return NULL;

    p_buf = osqlcomm_rpl_type_put(&(p_updcols_rpl->hd), p_buf, p_buf_end);
    p_buf = osqlcomm_updcols_type_put(&(p_updcols_rpl->dt), p_buf, p_buf_end);

    return p_buf;
}

static const uint8_t *
osqlcomm_updcols_rpl_type_get(osql_updcols_rpl_t *p_updcols_rpl,
                              const uint8_t *p_buf, const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf ||
        OSQLCOMM_UPDCOLS_RPL_TYPE_LEN > (p_buf_end - p_buf))
        return NULL;

    p_buf = osqlcomm_rpl_type_get(&(p_updcols_rpl->hd), p_buf, p_buf_end);
    p_buf = osqlcomm_updcols_type_get(&(p_updcols_rpl->dt), p_buf, p_buf_end);

    return p_buf;
}

typedef struct osql_updcols_uuid_rpl {
    osql_uuid_rpl_t hd;
    osql_updcols_t dt;
} osql_updcols_uuid_rpl_t;

enum {
    OSQLCOMM_UPDCOLS_UUID_RPL_TYPE_LEN =
        OSQLCOMM_UUID_RPL_TYPE_LEN + OSQLCOMM_UPDCOLS_TYPE_LEN
};

BB_COMPILE_TIME_ASSERT(osqlcomm_updcols_uuid_rpl_type_len,
                       sizeof(osql_updcols_uuid_rpl_t) ==
                           OSQLCOMM_UPDCOLS_UUID_RPL_TYPE_LEN);

static uint8_t *
osqlcomm_updcols_uuid_rpl_type_put(const osql_updcols_uuid_rpl_t *p_updcols_rpl,
                                   uint8_t *p_buf, const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf ||
        OSQLCOMM_UPDCOLS_UUID_RPL_TYPE_LEN > (p_buf_end - p_buf))
        return NULL;

    p_buf = osqlcomm_uuid_rpl_type_put(&(p_updcols_rpl->hd), p_buf, p_buf_end);
    p_buf = osqlcomm_updcols_type_put(&(p_updcols_rpl->dt), p_buf, p_buf_end);

    return p_buf;
}

static const uint8_t *
osqlcomm_updcols_uuid_rpl_type_get(osql_updcols_uuid_rpl_t *p_updcols_rpl,
                                   const uint8_t *p_buf,
                                   const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf ||
        OSQLCOMM_UPDCOLS_UUID_RPL_TYPE_LEN > (p_buf_end - p_buf))
        return NULL;

    p_buf = osqlcomm_uuid_rpl_type_get(&(p_updcols_rpl->hd), p_buf, p_buf_end);
    p_buf = osqlcomm_updcols_type_get(&(p_updcols_rpl->dt), p_buf, p_buf_end);

    return p_buf;
}

typedef struct osql_exists {
    int status;
    int timestamp;
} osql_exists_t;

enum { OSQLCOMM_EXISTS_TYPE_LEN = 4 + 4 };

BB_COMPILE_TIME_ASSERT(osqlcomm_exists_type_len,
                       sizeof(osql_exists_t) == OSQLCOMM_EXISTS_TYPE_LEN);

static uint8_t *osqlcomm_exists_type_put(const osql_exists_t *p_exists,
                                         uint8_t *p_buf,
                                         const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf || OSQLCOMM_EXISTS_TYPE_LEN > (p_buf_end - p_buf))
        return NULL;

    p_buf = buf_put(&(p_exists->status), sizeof(p_exists->status), p_buf,
                    p_buf_end);
    p_buf = buf_put(&(p_exists->timestamp), sizeof(p_exists->timestamp), p_buf,
                    p_buf_end);

    return p_buf;
}

static const uint8_t *osqlcomm_exists_type_get(osql_exists_t *p_exists,
                                               const uint8_t *p_buf,
                                               const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf || OSQLCOMM_EXISTS_TYPE_LEN > (p_buf_end - p_buf))
        return NULL;

    p_buf = buf_get(&(p_exists->status), sizeof(p_exists->status), p_buf,
                    p_buf_end);
    p_buf = buf_get(&(p_exists->timestamp), sizeof(p_exists->timestamp), p_buf,
                    p_buf_end);

    return p_buf;
}

typedef struct osql_exists_rpl {
    osql_rpl_t hd;
    osql_exists_t dt;
} osql_exists_rpl_t;

enum {
    OSQLCOMM_EXISTS_RPL_TYPE_LEN =
        OSQLCOMM_RPL_TYPE_LEN + OSQLCOMM_EXISTS_TYPE_LEN
};

typedef struct osql_exists_uuid_rpl {
    osql_uuid_rpl_t hd;
    osql_exists_t dt;
} osql_exists_uuid_rpl_t;

enum {
    OSQLCOMM_EXISTS_UUID_RPL_TYPE_LEN =
        OSQLCOMM_UUID_RPL_TYPE_LEN + OSQLCOMM_EXISTS_TYPE_LEN
};

BB_COMPILE_TIME_ASSERT(osqlcomm_exists_rpl_type_len,
                       sizeof(osql_exists_rpl_t) ==
                           OSQLCOMM_EXISTS_RPL_TYPE_LEN);

static uint8_t *
osqlcomm_exists_rpl_type_put(const osql_exists_rpl_t *p_exists_rpl,
                             uint8_t *p_buf, const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf || OSQLCOMM_EXISTS_RPL_TYPE_LEN > (p_buf_end - p_buf))
        return NULL;

    p_buf = osqlcomm_rpl_type_put(&(p_exists_rpl->hd), p_buf, p_buf_end);
    p_buf = osqlcomm_exists_type_put(&(p_exists_rpl->dt), p_buf, p_buf_end);

    return p_buf;
}

static const uint8_t *
osqlcomm_exists_rpl_type_get(osql_exists_rpl_t *p_exists_rpl,
                             const uint8_t *p_buf, const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf || OSQLCOMM_EXISTS_RPL_TYPE_LEN > (p_buf_end - p_buf))
        return NULL;

    p_buf = osqlcomm_rpl_type_get(&(p_exists_rpl->hd), p_buf, p_buf_end);
    p_buf = osqlcomm_exists_type_get(&(p_exists_rpl->dt), p_buf, p_buf_end);

    return p_buf;
}

static uint8_t *
osqlcomm_exists_uuid_rpl_type_put(const osql_exists_uuid_rpl_t *p_exists_rpl,
                                  uint8_t *p_buf, const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf || OSQLCOMM_EXISTS_RPL_TYPE_LEN > (p_buf_end - p_buf))
        return NULL;

    p_buf = osqlcomm_uuid_rpl_type_put(&(p_exists_rpl->hd), p_buf, p_buf_end);
    p_buf = osqlcomm_exists_type_put(&(p_exists_rpl->dt), p_buf, p_buf_end);

    return p_buf;
}

static const uint8_t *
osqlcomm_exists_uuid_rpl_type_get(osql_exists_uuid_rpl_t *p_exists_rpl,
                                  const uint8_t *p_buf,
                                  const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf || OSQLCOMM_EXISTS_RPL_TYPE_LEN > (p_buf_end - p_buf))
        return NULL;

    p_buf = osqlcomm_uuid_rpl_type_get(&(p_exists_rpl->hd), p_buf, p_buf_end);
    p_buf = osqlcomm_exists_type_get(&(p_exists_rpl->dt), p_buf, p_buf_end);

    return p_buf;
}

/* net messages stats */
typedef struct osql_stats {
    long int snd;
    long int snd_failed;
    long int rcv;
    long int rcv_failed;
    long int rcv_rdndt;
} osql_stats_t;

typedef struct osql_dbglog {
    int opcode;
    int padding;
    unsigned long long rqid;
    unsigned long long dbglog_cookie;
    int queryid;
    int padding2;
} osql_dbglog_t;

enum { OSQLCOMM_DBGLOG_TYPE_LEN = 4 + 4 + 8 + 8 + 4 + 4 };

BB_COMPILE_TIME_ASSERT(osql_dbglog_type_len,
                       sizeof(osql_dbglog_t) == OSQLCOMM_DBGLOG_TYPE_LEN);

static uint8_t *osqlcomm_dbglog_type_put(const osql_dbglog_t *p_dbglog,
                                         uint8_t *p_buf,
                                         const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf || OSQLCOMM_DBGLOG_TYPE_LEN > (p_buf_end - p_buf))
        return NULL;

    p_buf = buf_put(&(p_dbglog->opcode), sizeof(p_dbglog->opcode), p_buf,
                    p_buf_end);
    p_buf = buf_no_net_put(&(p_dbglog->padding), sizeof(p_dbglog->padding),
                           p_buf, p_buf_end);
    p_buf =
        buf_put(&(p_dbglog->rqid), sizeof(p_dbglog->rqid), p_buf, p_buf_end);
    p_buf = buf_put(&(p_dbglog->dbglog_cookie), sizeof(p_dbglog->dbglog_cookie),
                    p_buf, p_buf_end);
    p_buf = buf_put(&(p_dbglog->queryid), sizeof(p_dbglog->queryid), p_buf,
                    p_buf_end);
    p_buf = buf_no_net_put(&(p_dbglog->padding2), sizeof(p_dbglog->padding2),
                           p_buf, p_buf_end);
    return p_buf;
}

static const uint8_t *osqlcomm_dbglog_type_get(osql_dbglog_t *p_dbglog,
                                               const uint8_t *p_buf,
                                               const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf || OSQLCOMM_DBGLOG_TYPE_LEN > (p_buf_end - p_buf))
        return NULL;

    p_buf = buf_get(&(p_dbglog->opcode), sizeof(p_dbglog->opcode), p_buf,
                    p_buf_end);
    p_buf = buf_no_net_get(&(p_dbglog->padding), sizeof(p_dbglog->padding),
                           p_buf, p_buf_end);
    p_buf =
        buf_get(&(p_dbglog->rqid), sizeof(p_dbglog->rqid), p_buf, p_buf_end);
    p_buf = buf_get(&(p_dbglog->dbglog_cookie), sizeof(p_dbglog->dbglog_cookie),
                    p_buf, p_buf_end);
    p_buf = buf_get(&(p_dbglog->queryid), sizeof(p_dbglog->queryid), p_buf,
                    p_buf_end);
    p_buf = buf_no_net_get(&(p_dbglog->padding2), sizeof(p_dbglog->padding2),
                           p_buf, p_buf_end);

    return p_buf;
}

typedef struct osql_recgenid {
    unsigned long long genid;
} osql_recgenid_t;

enum { OSQLCOMM_RECGENID_TYPE_LEN = 8 };

BB_COMPILE_TIME_ASSERT(osqlcomm_recgenid_type_len,
                       sizeof(osql_recgenid_t) == OSQLCOMM_RECGENID_TYPE_LEN);

static uint8_t *osqlcomm_recgenid_type_put(const osql_recgenid_t *p_recgenid,
                                           uint8_t *p_buf,
                                           const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf || OSQLCOMM_RECGENID_TYPE_LEN > (p_buf_end - p_buf))
        return NULL;

    p_buf = buf_no_net_put(&(p_recgenid->genid), sizeof(p_recgenid->genid),
                           p_buf, p_buf_end);

    return p_buf;
}

static const uint8_t *osqlcomm_recgenid_type_get(osql_recgenid_t *p_recgenid,
                                                 const uint8_t *p_buf,
                                                 const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf || OSQLCOMM_RECGENID_TYPE_LEN > (p_buf_end - p_buf))
        return NULL;

    p_buf = buf_no_net_get(&(p_recgenid->genid), sizeof(p_recgenid->genid),
                           p_buf, p_buf_end);

    return p_buf;
}

typedef struct osql_recgenid_rpl {
    osql_rpl_t hd;
    osql_recgenid_t dt;
} osql_recgenid_rpl_t;

enum {
    OSQLCOMM_RECGENID_RPL_TYPE_LEN =
        OSQLCOMM_RPL_TYPE_LEN + OSQLCOMM_RECGENID_TYPE_LEN
};

BB_COMPILE_TIME_ASSERT(osqlcomm_recgenid_rpl_type_len,
                       sizeof(osql_recgenid_rpl_t) ==
                           OSQLCOMM_RECGENID_RPL_TYPE_LEN);

static uint8_t *
osqlcomm_recgenid_rpl_type_put(const osql_recgenid_rpl_t *p_recgenid,
                               uint8_t *p_buf, const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf ||
        OSQLCOMM_RECGENID_RPL_TYPE_LEN > (p_buf_end - p_buf))
        return NULL;

    p_buf = osqlcomm_rpl_type_put(&(p_recgenid->hd), p_buf, p_buf_end);
    p_buf = osqlcomm_recgenid_type_put(&(p_recgenid->dt), p_buf, p_buf_end);

    return p_buf;
}

static const uint8_t *
osqlcomm_recgenid_rpl_type_get(osql_recgenid_rpl_t *p_recgenid,
                               const uint8_t *p_buf, const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf ||
        OSQLCOMM_RECGENID_RPL_TYPE_LEN > (p_buf_end - p_buf))
        return NULL;

    p_buf = osqlcomm_rpl_type_get(&(p_recgenid->hd), p_buf, p_buf_end);
    p_buf = osqlcomm_recgenid_type_get(&(p_recgenid->dt), p_buf, p_buf_end);

    return p_buf;
}

typedef struct osql_recgenid_uuid_rpl {
    osql_uuid_rpl_t hd;
    osql_recgenid_t dt;
} osql_recgenid_uuid_rpl_t;

enum {
    OSQLCOMM_RECGENID_UUID_RPL_TYPE_LEN =
        OSQLCOMM_UUID_RPL_TYPE_LEN + OSQLCOMM_RECGENID_TYPE_LEN
};

static uint8_t *
osqlcomm_recgenid_uuid_rpl_type_put(const osql_recgenid_uuid_rpl_t *p_recgenid,
                                    uint8_t *p_buf, const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf ||
        OSQLCOMM_RECGENID_UUID_RPL_TYPE_LEN > (p_buf_end - p_buf))
        return NULL;

    p_buf = osqlcomm_uuid_rpl_type_put(&(p_recgenid->hd), p_buf, p_buf_end);
    p_buf = osqlcomm_recgenid_type_put(&(p_recgenid->dt), p_buf, p_buf_end);

    return p_buf;
}

static const uint8_t *
osqlcomm_recgenid_uuid_rpl_type_get(osql_recgenid_uuid_rpl_t *p_recgenid,
                                    const uint8_t *p_buf,
                                    const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf ||
        OSQLCOMM_RECGENID_UUID_RPL_TYPE_LEN > (p_buf_end - p_buf))
        return NULL;

    p_buf = osqlcomm_uuid_rpl_type_get(&(p_recgenid->hd), p_buf, p_buf_end);
    p_buf = osqlcomm_recgenid_type_get(&(p_recgenid->dt), p_buf, p_buf_end);

    return p_buf;
}

typedef struct osql_prepare {
    int64_t timestamp;
    unsigned short dist_txnid_len;
    unsigned short coordinator_dbname_len;
    unsigned short coordinator_tier_len;
    unsigned short ignore;
    char names[8];
} osql_prepare_t;

enum { OSQLCOMM_PREPARE_NAMES_OFFSET = 16, OSQLCOMM_PREPARE_TYPE_LEN = OSQLCOMM_PREPARE_NAMES_OFFSET + 8 };

BB_COMPILE_TIME_ASSERT(osqlcomm_prepare_type_len, sizeof(osql_prepare_t) == OSQLCOMM_PREPARE_TYPE_LEN);

static uint8_t *osqlcomm_prepare_type_put(const char *dist_txnid, const char *coordinator_dbname,
                                          const char *coordinator_tier, int64_t timestamp, uint8_t *p_buf,
                                          const uint8_t *p_buf_end)
{
    unsigned short dist_txnid_len = strlen(dist_txnid) + 1;
    unsigned short coordinator_dbname_len = strlen(coordinator_dbname) + 1;
    unsigned short coordinator_tier_len = strlen(coordinator_tier) + 1;
    int stringslen = dist_txnid_len + coordinator_dbname_len + coordinator_tier_len;

    if (p_buf_end < p_buf || (OSQLCOMM_PREPARE_NAMES_OFFSET + stringslen) > p_buf_end - p_buf)
        return NULL;

    p_buf = buf_put(&(timestamp), sizeof(timestamp), p_buf, p_buf_end);
    p_buf = buf_put(&(dist_txnid_len), sizeof(dist_txnid_len), p_buf, p_buf_end);
    p_buf = buf_put(&(coordinator_dbname_len), sizeof(coordinator_dbname_len), p_buf, p_buf_end);
    p_buf = buf_put(&(coordinator_tier_len), sizeof(coordinator_tier_len), p_buf, p_buf_end);
    p_buf = buf_no_net_put(dist_txnid, dist_txnid_len, p_buf, p_buf_end);
    p_buf = buf_no_net_put(coordinator_dbname, coordinator_dbname_len, p_buf, p_buf_end);
    p_buf = buf_no_net_put(coordinator_tier, coordinator_tier_len, p_buf, p_buf_end);

    return p_buf;
}

static const uint8_t *osqlcomm_prepare_type_get(char **dist_txnid, char **coordinator_dbname, char **coordinator_tier,
                                                int64_t *timestamp, const uint8_t *p_buf, const uint8_t *p_buf_end)
{
    unsigned short dist_txnid_len;
    unsigned short coordinator_dbname_len;
    unsigned short coordinator_tier_len;
    const uint8_t *p_buf_orig = p_buf;

    if (p_buf_end < p_buf || OSQLCOMM_PREPARE_NAMES_OFFSET > p_buf_end - p_buf)
        return NULL;

    p_buf = buf_get(timestamp, sizeof(*timestamp), p_buf, p_buf_end);
    p_buf = buf_get(&(dist_txnid_len), sizeof(dist_txnid_len), p_buf, p_buf_end);
    p_buf = buf_get(&(coordinator_dbname_len), sizeof(coordinator_dbname_len), p_buf, p_buf_end);
    p_buf = buf_get(&(coordinator_tier_len), sizeof(coordinator_tier_len), p_buf, p_buf_end);

    if ((OSQLCOMM_PREPARE_NAMES_OFFSET + dist_txnid_len + coordinator_dbname_len + coordinator_tier_len) >
        p_buf_end - p_buf_orig)
        return NULL;

    (*dist_txnid) = malloc(dist_txnid_len);
    (*coordinator_dbname) = malloc(coordinator_dbname_len);
    (*coordinator_tier) = malloc(coordinator_tier_len);

    p_buf = buf_no_net_get((*dist_txnid), dist_txnid_len, p_buf, p_buf_end);
    p_buf = buf_no_net_get((*coordinator_dbname), coordinator_dbname_len, p_buf, p_buf_end);
    p_buf = buf_no_net_get((*coordinator_tier), coordinator_tier_len, p_buf, p_buf_end);

    return p_buf;
}

/* Extract dist_txnid from prepare */
static const uint8_t *osqlcomm_prepare_type_get_dist_txnid(char **dist_txnid, int64_t *timestamp, const uint8_t *p_buf,
                                                           const uint8_t *p_buf_end)
{
    unsigned short dist_txnid_len = 0;
    unsigned short coordinator_dbname_len = 0;
    unsigned short coordinator_tier_len = 0;
    const uint8_t *p_buf_orig = p_buf;

    if (p_buf_end < p_buf || OSQLCOMM_PREPARE_NAMES_OFFSET > p_buf_end - p_buf)
        return NULL;

    p_buf = buf_get(timestamp, sizeof(*timestamp), p_buf, p_buf_end);
    p_buf = buf_get(&(dist_txnid_len), sizeof(dist_txnid_len), p_buf, p_buf_end);
    p_buf = buf_get(&(coordinator_dbname_len), sizeof(coordinator_dbname_len), p_buf, p_buf_end);
    p_buf = buf_get(&(coordinator_tier_len), sizeof(coordinator_tier_len), p_buf, p_buf_end);

    if ((OSQLCOMM_PREPARE_NAMES_OFFSET + dist_txnid_len + coordinator_dbname_len + coordinator_tier_len) >
        p_buf_end - p_buf_orig)
        return NULL;

    (*dist_txnid) = malloc(dist_txnid_len);
    p_buf = buf_no_net_get((*dist_txnid), dist_txnid_len, p_buf, p_buf_end);

    return p_buf;
}

typedef struct osql_prepare_rpl {
    osql_rpl_t hd;
    osql_prepare_t dt;
} osql_prepare_rpl_t;

enum {
    OSQLCOMM_PREPARE_RPL_TYPE_LEN = OSQLCOMM_RPL_TYPE_LEN + OSQLCOMM_PREPARE_TYPE_LEN,
    OSQLCOMM_PREPARE_RPL_NAMES_OFFSET = OSQLCOMM_RPL_TYPE_LEN + OSQLCOMM_PREPARE_NAMES_OFFSET
};

BB_COMPILE_TIME_ASSERT(osqlcomm_prepare_rpl_type_len, sizeof(osql_prepare_rpl_t) == OSQLCOMM_PREPARE_RPL_TYPE_LEN);

static uint8_t *osqlcomm_prepare_rpl_type_put(const char *dist_txnid, const char *coordinator_dbname,
                                              const char *coordinator_tier, int64_t timestamp,
                                              const osql_rpl_t *p_osql_rpl, uint8_t *p_buf, uint8_t *p_buf_end)
{
    int stringslen = strlen(dist_txnid) + strlen(coordinator_dbname) + strlen(coordinator_tier) + 3;
    if (p_buf_end < p_buf || (OSQLCOMM_PREPARE_RPL_NAMES_OFFSET + stringslen) > (p_buf_end - p_buf))
        return NULL;

    p_buf = osqlcomm_rpl_type_put(p_osql_rpl, p_buf, p_buf_end);
    p_buf = osqlcomm_prepare_type_put(dist_txnid, coordinator_dbname, coordinator_tier, timestamp, p_buf, p_buf_end);

    return p_buf;
}

static const uint8_t *osqlcomm_prepare_rpl_type_get(char **dist_txnid, char **coordinator_dbname,
                                                    char **coordinator_tier, int64_t *timestamp, osql_rpl_t *p_osql_rpl,
                                                    const uint8_t *p_buf, const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf || OSQLCOMM_PREPARE_RPL_NAMES_OFFSET > p_buf_end - p_buf)
        return NULL;

    p_buf = osqlcomm_rpl_type_get(p_osql_rpl, p_buf, p_buf_end);
    p_buf = osqlcomm_prepare_type_get(dist_txnid, coordinator_dbname, coordinator_tier, timestamp, p_buf, p_buf_end);

    return p_buf;
}

typedef struct osql_prepare_rpl_uuid {
    osql_uuid_rpl_t hd;
    osql_prepare_t dt;
} osql_prepare_rpl_uuid_t;

enum {
    OSQLCOMM_PREPARE_RPL_UUID_TYPE_LEN = OSQLCOMM_UUID_RPL_TYPE_LEN + OSQLCOMM_PREPARE_TYPE_LEN,
    OSQLCOMM_PREPARE_RPL_UUID_NAMES_OFFSET = OSQLCOMM_PREPARE_RPL_UUID_TYPE_LEN + OSQLCOMM_PREPARE_NAMES_OFFSET
};

static uint8_t *osqlcomm_prepare_uuid_rpl_type_put(const char *dist_txnid, const char *coordinator_dbname,
                                                   const char *coordinator_tier, int64_t timestamp,
                                                   const osql_uuid_rpl_t *p_osql_uuid_rpl, uint8_t *p_buf,
                                                   uint8_t *p_buf_end)
{
    int stringslen = strlen(dist_txnid) + strlen(coordinator_dbname) + strlen(coordinator_tier) + 3;
    if (p_buf_end < p_buf || (OSQLCOMM_PREPARE_RPL_UUID_NAMES_OFFSET + stringslen) > p_buf_end - p_buf)
        return NULL;

    p_buf = osqlcomm_uuid_rpl_type_put(p_osql_uuid_rpl, p_buf, p_buf_end);
    p_buf = osqlcomm_prepare_type_put(dist_txnid, coordinator_dbname, coordinator_tier, timestamp, p_buf, p_buf_end);

    return p_buf;
}

static const uint8_t *osqlcomm_prepare_uuid_rpl_type_get(char **dist_txnid, char **coordinator_dbname,
                                                         char **coordinator_tier, int64_t *timestamp,
                                                         osql_uuid_rpl_t *p_osql_uuid_rpl, const uint8_t *p_buf,
                                                         const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf || OSQLCOMM_PREPARE_RPL_UUID_NAMES_OFFSET > p_buf_end - p_buf)
        return NULL;

    p_buf = osqlcomm_uuid_rpl_type_get(p_osql_uuid_rpl, p_buf, p_buf_end);
    p_buf = osqlcomm_prepare_type_get(dist_txnid, coordinator_dbname, coordinator_tier, timestamp, p_buf, p_buf_end);

    return p_buf;
}

typedef struct osql_participant {
    unsigned short participant_dbname_len;
    unsigned short participant_tier_len;
    char names[4];
} osql_participant_t;

enum { OSQLCOMM_PARTICIPANT_NAMES_OFFSET = 4, OSQLCOMM_PARTICIPANT_TYPE_LEN = OSQLCOMM_PARTICIPANT_NAMES_OFFSET + 4 };

BB_COMPILE_TIME_ASSERT(osqlcomm_participant_type_len, sizeof(osql_participant_t) == OSQLCOMM_PARTICIPANT_TYPE_LEN);

static uint8_t *osqlcomm_participant_type_put(const char *participant_dbname, const char *participant_tier,
                                              uint8_t *p_buf, const uint8_t *p_buf_end)
{
    unsigned short participant_dbname_len = strlen(participant_dbname) + 1;
    unsigned short participant_tier_len = strlen(participant_tier) + 1;
    int stringslen = participant_dbname_len + participant_tier_len;

    if (p_buf_end < p_buf || (OSQLCOMM_PARTICIPANT_NAMES_OFFSET + stringslen) > p_buf_end - p_buf)
        return NULL;

    p_buf = buf_put(&(participant_dbname_len), sizeof(participant_dbname_len), p_buf, p_buf_end);
    p_buf = buf_put(&(participant_tier_len), sizeof(participant_tier_len), p_buf, p_buf_end);
    p_buf = buf_no_net_put(participant_dbname, participant_dbname_len, p_buf, p_buf_end);
    p_buf = buf_no_net_put(participant_tier, participant_tier_len, p_buf, p_buf_end);

    return p_buf;
}

static const uint8_t *osqlcomm_participant_type_get(char **participant_dbname, char **participant_tier,
                                                    const uint8_t *p_buf, const uint8_t *p_buf_end)
{
    unsigned short participant_dbname_len = 0;
    unsigned short participant_tier_len = 0;
    const uint8_t *p_buf_orig = p_buf;

    if (p_buf_end < p_buf || OSQLCOMM_PARTICIPANT_NAMES_OFFSET > p_buf_end - p_buf)
        return NULL;

    p_buf = buf_get(&(participant_dbname_len), sizeof(participant_dbname_len), p_buf, p_buf_end);
    p_buf = buf_get(&(participant_tier_len), sizeof(participant_tier_len), p_buf, p_buf_end);

    if ((OSQLCOMM_PARTICIPANT_NAMES_OFFSET + participant_dbname_len + participant_tier_len) > p_buf_end - p_buf_orig)
        return NULL;

    (*participant_dbname) = malloc(participant_dbname_len);
    (*participant_tier) = malloc(participant_tier_len);

    p_buf = buf_no_net_get((*participant_dbname), participant_dbname_len, p_buf, p_buf_end);
    p_buf = buf_no_net_get((*participant_tier), participant_tier_len, p_buf, p_buf_end);

    return p_buf;
}

typedef struct osql_participant_rpl {
    osql_rpl_t hd;
    osql_participant_t dt;
} osql_participant_rpl_t;

enum {
    OSQLCOMM_PARTICIPANT_RPL_TYPE_LEN = OSQLCOMM_RPL_TYPE_LEN + OSQLCOMM_PARTICIPANT_TYPE_LEN,
    OSQLCOMM_PARTICIPANT_RPL_NAMES_OFFSET = OSQLCOMM_RPL_TYPE_LEN + OSQLCOMM_PARTICIPANT_NAMES_OFFSET
};

BB_COMPILE_TIME_ASSERT(osqlcomm_participant_rpl_type_len,
                       sizeof(osql_participant_rpl_t) == OSQLCOMM_PARTICIPANT_RPL_TYPE_LEN);

static uint8_t *osqlcomm_participant_rpl_type_put(const char *participant_dbname, const char *participant_tier,
                                                  const osql_rpl_t *p_osql_rpl, uint8_t *p_buf, uint8_t *p_buf_end)
{
    int stringslen = strlen(participant_dbname) + strlen(participant_tier) + 2;

    if (p_buf_end < p_buf || (OSQLCOMM_PARTICIPANT_RPL_NAMES_OFFSET + stringslen) > (p_buf_end - p_buf))
        return NULL;

    p_buf = osqlcomm_rpl_type_put(p_osql_rpl, p_buf, p_buf_end);
    p_buf = osqlcomm_participant_type_put(participant_dbname, participant_tier, p_buf, p_buf_end);

    return p_buf;
}

static const uint8_t *osqlcomm_participant_rpl_type_get(char **participant_dbname, char **participant_tier,
                                                        osql_rpl_t *p_osql_rpl, const uint8_t *p_buf,
                                                        const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf || OSQLCOMM_PARTICIPANT_RPL_NAMES_OFFSET > p_buf_end - p_buf)
        return NULL;

    p_buf = osqlcomm_rpl_type_get(p_osql_rpl, p_buf, p_buf_end);
    p_buf = osqlcomm_participant_type_get(participant_dbname, participant_tier, p_buf, p_buf_end);

    return p_buf;
}

typedef struct osql_participant_rpl_uuid {
    osql_uuid_rpl_t hd;
    osql_participant_t dt;
} osql_participant_rpl_uuid_t;

enum {
    OSQLCOMM_PARTICIPANT_RPL_UUID_TYPE_LEN = OSQLCOMM_UUID_RPL_TYPE_LEN + OSQLCOMM_PARTICIPANT_TYPE_LEN,
    OSQLCOMM_PARTICIPANT_RPL_UUID_NAMES_OFFSET =
        OSQLCOMM_PARTICIPANT_RPL_UUID_TYPE_LEN + OSQLCOMM_PARTICIPANT_NAMES_OFFSET
};

static uint8_t *osqlcomm_participant_uuid_type_put(const char *participant_dbname, const char *participant_tier,
                                                   const osql_uuid_rpl_t *p_osql_uuid_rpl, uint8_t *p_buf,
                                                   uint8_t *p_buf_end)
{
    int stringslen = strlen(participant_dbname) + strlen(participant_tier) + 2;

    if (p_buf_end < p_buf || (OSQLCOMM_PARTICIPANT_RPL_UUID_NAMES_OFFSET + stringslen) > p_buf_end - p_buf)
        return NULL;

    p_buf = osqlcomm_uuid_rpl_type_put(p_osql_uuid_rpl, p_buf, p_buf_end);
    p_buf = osqlcomm_participant_type_put(participant_dbname, participant_tier, p_buf, p_buf_end);

    return p_buf;
}

static const uint8_t *osqlcomm_participant_uuid_rpl_type_get(char **participant_dbname, char **participant_tier,
                                                             osql_uuid_rpl_t *p_osql_uuid_rpl, const uint8_t *p_buf,
                                                             const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf || OSQLCOMM_PARTICIPANT_RPL_UUID_NAMES_OFFSET > p_buf_end - p_buf)
        return NULL;

    p_buf = osqlcomm_uuid_rpl_type_get(p_osql_uuid_rpl, p_buf, p_buf_end);
    p_buf = osqlcomm_participant_type_get(participant_dbname, participant_tier, p_buf, p_buf_end);

    return p_buf;
}

typedef struct osql_dist_txnid {
    int64_t timestamp;
    unsigned short dist_txnid_len;
    unsigned short padding;
    char names[4];
} osql_dist_txnid_t;

enum { OSQLCOMM_DIST_TXNID_NAMES_OFFSET = 12, OSQLCOMM_DIST_TXNID_TYPE_LEN = OSQLCOMM_DIST_TXNID_NAMES_OFFSET + 4 };

BB_COMPILE_TIME_ASSERT(osqlcomm_dist_txnid_type_len, sizeof(osql_dist_txnid_t) == OSQLCOMM_DIST_TXNID_TYPE_LEN);

static uint8_t *osqlcomm_dist_txnid_type_put(const char *dist_txnid, int64_t timestamp, uint8_t *p_buf,
                                             const uint8_t *p_buf_end)
{
    unsigned short dist_txnid_len = strlen(dist_txnid) + 1;

    if (p_buf_end < p_buf || (OSQLCOMM_DIST_TXNID_NAMES_OFFSET + dist_txnid_len) > p_buf_end - p_buf)
        return NULL;

    p_buf = buf_put(&(timestamp), sizeof(timestamp), p_buf, p_buf_end);
    p_buf = buf_put(&(dist_txnid_len), sizeof(dist_txnid_len), p_buf, p_buf_end);
    p_buf = buf_no_net_put(dist_txnid, dist_txnid_len, p_buf, p_buf_end);

    return p_buf;
}

static const uint8_t *osqlcomm_dist_txnid_type_get(char **dist_txnid, int64_t *timestamp, const uint8_t *p_buf,
                                                   const uint8_t *p_buf_end)
{
    unsigned short dist_txnid_len = 0;
    const uint8_t *p_buf_orig = p_buf;

    if (p_buf_end < p_buf || OSQLCOMM_DIST_TXNID_NAMES_OFFSET > p_buf_end - p_buf)
        return NULL;

    p_buf = buf_get(timestamp, sizeof(*timestamp), p_buf, p_buf_end);
    p_buf = buf_get(&(dist_txnid_len), sizeof(dist_txnid_len), p_buf, p_buf_end);

    if ((OSQLCOMM_DIST_TXNID_NAMES_OFFSET + dist_txnid_len) > p_buf_end - p_buf_orig)
        return NULL;

    (*dist_txnid) = malloc(dist_txnid_len);

    p_buf = buf_no_net_get((*dist_txnid), dist_txnid_len, p_buf, p_buf_end);

    return p_buf;
}

typedef struct osql_dist_txnid_rpl {
    osql_rpl_t hd;
    osql_dist_txnid_t dt;
} osql_dist_txnid_rpl_t;

enum {
    OSQLCOMM_DIST_TXNID_RPL_TYPE_LEN = OSQLCOMM_RPL_TYPE_LEN + OSQLCOMM_DIST_TXNID_TYPE_LEN,
    OSQLCOMM_DIST_TXNID_RPL_NAMES_OFFSET = OSQLCOMM_RPL_TYPE_LEN + OSQLCOMM_DIST_TXNID_NAMES_OFFSET
};

BB_COMPILE_TIME_ASSERT(osqlcomm_dist_txnid_rpl_type_len,
                       sizeof(osql_dist_txnid_rpl_t) == OSQLCOMM_DIST_TXNID_RPL_TYPE_LEN);

static uint8_t *osqlcomm_dist_txnid_rpl_type_put(const char *dist_txnid, int64_t timestamp,
                                                 const osql_rpl_t *p_osql_rpl, uint8_t *p_buf, uint8_t *p_buf_end)
{
    int stringslen = strlen(dist_txnid) + 1;

    if (p_buf_end < p_buf || (OSQLCOMM_DIST_TXNID_RPL_NAMES_OFFSET + stringslen) > (p_buf_end - p_buf))
        return NULL;

    p_buf = osqlcomm_rpl_type_put(p_osql_rpl, p_buf, p_buf_end);
    p_buf = osqlcomm_dist_txnid_type_put(dist_txnid, timestamp, p_buf, p_buf_end);

    return p_buf;
}

static const uint8_t *osqlcomm_dist_txnid_rpl_type_get(char **dist_txnid, int64_t *timestamp, osql_rpl_t *p_osql_rpl,
                                                       const uint8_t *p_buf, const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf || OSQLCOMM_DIST_TXNID_RPL_NAMES_OFFSET > p_buf_end - p_buf)
        return NULL;

    p_buf = osqlcomm_rpl_type_get(p_osql_rpl, p_buf, p_buf_end);
    p_buf = osqlcomm_dist_txnid_type_get(dist_txnid, timestamp, p_buf, p_buf_end);

    return p_buf;
}

typedef struct osql_dist_txnid_rpl_uuid {
    osql_uuid_rpl_t hd;
    osql_dist_txnid_t dt;
} osql_dist_txnid_rpl_uuid_t;

enum {
    OSQLCOMM_DIST_TXNID_RPL_UUID_TYPE_LEN = OSQLCOMM_UUID_RPL_TYPE_LEN + OSQLCOMM_DIST_TXNID_TYPE_LEN,
    OSQLCOMM_DIST_TXNID_RPL_UUID_NAMES_OFFSET = OSQLCOMM_DIST_TXNID_RPL_UUID_TYPE_LEN + OSQLCOMM_DIST_TXNID_NAMES_OFFSET
};

BB_COMPILE_TIME_ASSERT(osqlcomm_dist_txnid_rpl_uuid_type_len,
                       sizeof(osql_dist_txnid_rpl_uuid_t) == OSQLCOMM_DIST_TXNID_RPL_UUID_TYPE_LEN);

static uint8_t *osqlcomm_dist_txnid_uuid_type_put(const char *dist_txnid, int64_t timestamp,
                                                  const osql_uuid_rpl_t *p_osql_uuid_rpl, uint8_t *p_buf,
                                                  uint8_t *p_buf_end)
{
    int stringslen = strlen(dist_txnid) + 1;

    if (p_buf_end < p_buf || (OSQLCOMM_DIST_TXNID_RPL_UUID_NAMES_OFFSET + stringslen) > p_buf_end - p_buf)
        return NULL;

    p_buf = osqlcomm_uuid_rpl_type_put(p_osql_uuid_rpl, p_buf, p_buf_end);
    p_buf = osqlcomm_dist_txnid_type_put(dist_txnid, timestamp, p_buf, p_buf_end);

    return p_buf;
}

static const uint8_t *osqlcomm_dist_txnid_uuid_rpl_type_get(char **dist_txnid, int64_t *timestamp,
                                                            osql_uuid_rpl_t *p_osql_uuid_rpl, const uint8_t *p_buf,
                                                            const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf || OSQLCOMM_DIST_TXNID_RPL_UUID_NAMES_OFFSET > p_buf_end - p_buf)
        return NULL;

    p_buf = osqlcomm_uuid_rpl_type_get(p_osql_uuid_rpl, p_buf, p_buf_end);
    p_buf = osqlcomm_dist_txnid_type_get(dist_txnid, timestamp, p_buf, p_buf_end);

    return p_buf;
}

static inline int osql_nettype_is_uuid(int type)
{
    return type >= NET_OSQL_UUID_REQUEST_MIN && type < NET_OSQL_UUID_REQUEST_MAX;
}

static osql_stats_t stats[OSQL_MAX_REQ] = {{0}};

/* echo service */
#define MAX_ECHOES 256
#define MAX_LATENCY 1000
osql_echo_t msgs[MAX_ECHOES];
pthread_mutex_t msgs_mtx = PTHREAD_MUTEX_INITIALIZER;

static osql_comm_t *thecomm_obj = NULL;

static osql_comm_t *get_thecomm(void)
{
    return thecomm_obj;
}

static int net_osql_rpl(void *hndl, void *uptr, char *fromnode, struct interned_string *frominterned,
                        int usertype, void *dtap, int dtalen, uint8_t is_tcp);
static int net_osql_rpl_tail(void *hndl, void *uptr, char *fromnode,
                             int usertype, void *dtap, int dtalen, void *tail,
                             int tailen);

static void net_sosql_req(void *hndl, void *uptr, char *fromnode,
                          struct interned_string *frominterned, int usertype,
                          void *dtap, int dtalen, uint8_t is_tcp);
static void net_recom_req(void *hndl, void *uptr, char *fromnode,
                          struct interned_string *frominterned, int usertype,
                          void *dtap, int dtalen, uint8_t is_tcp);
static void net_snapisol_req(void *hndl, void *uptr, char *fromnode,
                             struct interned_string *frominterned,int usertype, void *dtap, int dtalen,
                             uint8_t is_tcp);
static void net_serial_req(void *hndl, void *uptr, char *fromnode,
                           struct interned_string *frominterned, int usertype,
                           void *dtap, int dtalen, uint8_t is_tcp);

static int net_osql_nodedwn(netinfo_type *netinfo_ptr, struct interned_string *node);
static void net_osql_master_check(void *hndl, void *uptr, char *fromnode,
                                  struct interned_string *frominterned,
                                  int usertype, void *dtap, int dtalen,
                                  uint8_t is_tcp);
static void net_osql_master_checked(void *hndl, void *uptr, char *fromnode,
                                    struct interned_string *frominterned,
                                    int usertype, void *dtap, int dtalen,
                                    uint8_t is_tcp);
static void net_sorese_signal(void *hndl, void *uptr, char *fromnode,
                              struct interned_string *frominterned,
                              int usertype, void *dtap, int dtalen,
                              uint8_t is_tcp);
static void net_osql_cancel(void *hndl, void *uptr, char *fromhost, struct interned_string *frominterned, int usertype,
                            void *dtap, int dtalen, uint8_t is_tcp);

static void net_startthread_rtn(void *arg);
static void net_stopthread_rtn(void *arg);

static void signal_rtoff(void);

static int check_master(const char *host);
static int sorese_rcvreq(char *fromhost, void *dtap, int dtalen, int type,
                         int nettype);
static int netrpl2req(int netrpltype);

static void net_osql_rcv_echo_ping(void *hndl, void *uptr, char *fromnode,
                                   struct interned_string *frominterned,
                                   int usertype, void *dtap, int dtalen,
                                   uint8_t is_tcp);

static void net_osql_rcv_echo_pong(void *hndl, void *uptr, char *fromnode,
                                   struct interned_string *fromintern, int usertype,
                                   void *dtap, int dtalen,
                                   uint8_t is_tcp);
static void net_block_req(void *hndl, void *uptr, char *fromhost,
                          struct interned_string *fromintern, int usertype,
                          void *dtap, int dtalen, uint8_t is_tcp);
static void net_block_reply(void *hndl, void *uptr, char *fromhost,
                            struct interned_string *frominterned,
                            int usertype, void *dtap, int dtalen,
                            uint8_t is_tcp);
static void net_block_table_init(void);

static void net_snap_uid_req(void *hndl, void *uptr, char *fromhost,
                             struct interned_string *frominterned,
                             int usertype, void *dtap, int dtalen,
                             uint8_t is_tcp);
static void net_snap_uid_rpl(void *hndl, void *uptr, char *fromhost,
                             struct interned_string *frominterned,
                             int usertype, void *dtap, int dtalen,
                             uint8_t is_tcp);

static void net_osql_heartbeat(void *hndl, void *uptr, char *fromnode,
                               struct interned_string *frominterned, int usertype, void *dtap,
                               int dtalen, uint8_t is_tcp)
{
    /* NOP here, but needed for compat with 7.0 which will still send these */
}

/**
 * Initializes this node for osql communication
 * Creates the offload net.
 * Returns 0 if success.
 *
 */
int osql_comm_init(struct dbenv *dbenv)
{
    osql_comm_t *tmp = NULL;
    int ii = 0;
    void *rcv = NULL;
    int rc = 0;

    /* allocate comm */
    tmp = (osql_comm_t *)calloc(sizeof(osql_comm_t), 1);
    if (!tmp) {
        logmsg(LOGMSG_ERROR, "%s: unable to allocate %zu bytes\n", __func__,
               sizeof(osql_comm_t));
        return 0;
    }

    /* start our net infrastructure */
    tmp->handle_sibling = dbenv->handle_sibling_offload;

    net_register_allow(tmp->handle_sibling, net_allow_node);

    /* add peers */
    for (ii = 1; ii < dbenv->nsiblings; ii++) {

        rcv = (void *)add_to_netinfo(tmp->handle_sibling,
                                     dbenv->sibling_hostname[ii],
                                     dbenv->sibling_port[ii][NET_SQL]);
        if (rcv == 0) {
            logmsg(LOGMSG_ERROR, "%s: failed add_to_netinfo host %s port %d\n",
                    __func__, dbenv->sibling_hostname[ii],
                    dbenv->sibling_port[ii][NET_SQL]);
            free(tmp);
            return -1;
        }
    }

    /* sqloffload handler */
    net_register_handler(tmp->handle_sibling, NET_OSQL_SOCK_REQ,
                         "osql_sock_req", net_sosql_req);
    net_register_handler(tmp->handle_sibling, NET_OSQL_SOCK_RPL,
                         "osql_sock_rpl",
                         (void (*)(void*,void*,char*,struct interned_string*,int,void*,int,uint8_t))net_osql_rpl);
    net_register_handler(tmp->handle_sibling, NET_OSQL_SIGNAL, "osql_signal",
                         net_sorese_signal);

    net_register_handler(tmp->handle_sibling, NET_OSQL_SNAPISOL_REQ, "osql_snapisol_req", net_snapisol_req);
    net_register_handler(
        tmp->handle_sibling, NET_OSQL_SNAPISOL_RPL, "osql_snapisol_rpl",
        (void (*)(void *, void *, char *, struct interned_string *, int, void *, int, uint8_t))net_osql_rpl);

    net_register_handler(tmp->handle_sibling, NET_OSQL_RECOM_REQ,
                         "osql_recom_req", net_recom_req);
    net_register_handler(tmp->handle_sibling, NET_OSQL_RECOM_RPL,
                         "osql_recom_rpl",
                         (void (*)(void*,void*,char*,struct interned_string*,int,void*,int,uint8_t))net_osql_rpl);

    net_register_handler(tmp->handle_sibling, NET_HBEAT_SQL,
                         "hbeat_sql", net_osql_heartbeat);

    net_register_handler(tmp->handle_sibling, NET_OSQL_SERIAL_REQ,
                         "osql_serial_req", net_serial_req);
    net_register_handler(tmp->handle_sibling, NET_OSQL_SERIAL_RPL,
                         "osql_serial_rpl",
                         (void (*)(void*,void*,char*,struct interned_string*,int,void*,int,uint8_t))net_osql_rpl);

    net_register_handler(tmp->handle_sibling, NET_OSQL_MASTER_CHECK,
                         "osql_master_check", net_osql_master_check);
    net_register_handler(tmp->handle_sibling, NET_OSQL_MASTER_CHECKED,
                         "osql_master_checked", net_osql_master_checked);
    /* register echo service handler */
    net_register_handler(tmp->handle_sibling, NET_OSQL_ECHO_PING,
                         "osql_echo_ping", net_osql_rcv_echo_ping);
    net_register_handler(tmp->handle_sibling, NET_OSQL_ECHO_PONG,
                         "osql_echo_pong", net_osql_rcv_echo_pong);

    /* register the uuid clones */
    net_register_handler(tmp->handle_sibling, NET_OSQL_SOCK_REQ_UUID,
                         "osql_sock_req_uuid", net_sosql_req);
    net_register_handler(tmp->handle_sibling, NET_OSQL_SOCK_RPL_UUID,
                         "osql_sock_rpl_uuid",
                         (void (*)(void*,void*,char*,struct interned_string*,int,void*,int,uint8_t))net_osql_rpl);
    net_register_handler(tmp->handle_sibling, NET_OSQL_SIGNAL_UUID,
                         "osql_signal_uuid", net_sorese_signal);

    net_register_handler(tmp->handle_sibling, NET_OSQL_SNAPISOL_REQ_UUID,
                         "osql_snapisol_req_uuid", net_snapisol_req);
    net_register_handler(tmp->handle_sibling, NET_OSQL_SNAPISOL_RPL_UUID,
                         "osql_snapisol_rpl_uuid",
                         (void (*)(void*,void*,char*,struct interned_string*,int,void*,int,uint8_t))net_osql_rpl);

    net_register_handler(tmp->handle_sibling, NET_OSQL_RECOM_REQ_UUID, "osql_recom_req_uuid", net_recom_req);
    net_register_handler(
        tmp->handle_sibling, NET_OSQL_RECOM_RPL_UUID, "osql_recom_rpl_uuid",
        (void (*)(void *, void *, char *, struct interned_string *, int, void *, int, uint8_t))net_osql_rpl);

    net_register_handler(tmp->handle_sibling, NET_OSQL_SERIAL_REQ_UUID,
                         "osql_serial_req_uuid", net_serial_req);
    net_register_handler(tmp->handle_sibling, NET_OSQL_SERIAL_RPL_UUID,
                         "osql_serial_rpl_uuid",
                         (void (*)(void*,void*,char*,struct interned_string*,int,void*,int,uint8_t))net_osql_rpl);

    net_register_handler(tmp->handle_sibling, NET_OSQL_MASTER_CHECK_UUID,
                         "osql_master_check_uuid", net_osql_master_check);
    net_register_handler(tmp->handle_sibling, NET_OSQL_MASTER_CHECKED_UUID,
                         "osql_master_checked_uuid", net_osql_master_checked);

    /* Always accept it; replicants send it only with osql_cancel_abandoned */
    net_register_handler(tmp->handle_sibling, NET_OSQL_CANCEL_UUID, "osql_cancel_uuid", net_osql_cancel);

    /* this guy will terminate pending requests */
    net_register_hostdown(tmp->handle_sibling, net_osql_nodedwn);

    /* register the routine that will be called when a new thread
       starts that might call into bdb lib */
    net_register_start_thread_callback(tmp->handle_sibling,
                                       net_startthread_rtn);

    /* register the routine that will be called when a new thread
       starts that might call into bdb lib */
    net_register_stop_thread_callback(tmp->handle_sibling, net_stopthread_rtn);

    /* set the callback data so we get our bdb_state pointer from these
     * calls. */
    net_set_callback_data(tmp->handle_sibling, dbenv->bdb_env);

    /* remote blocksql request handler. */
    net_block_table_init();
    net_register_handler(tmp->handle_sibling, NET_BLOCK_REQ, "block_req",
                         net_block_req);
    net_register_handler(tmp->handle_sibling, NET_BLOCK_REPLY, "block_reply",
                         net_block_reply);

    /* remote snap uid requests */
    net_register_handler(tmp->handle_sibling, NET_OSQL_SNAP_UID_REQ,
                         "osql_snap_uid_req", net_snap_uid_req);
    net_register_handler(tmp->handle_sibling, NET_OSQL_SNAP_UID_RPL,
                         "osql_snap_uid_rpl", net_snap_uid_rpl);

    /* kick the guy */
    rc = net_init(tmp->handle_sibling);
    if (rc) {
        logmsg(LOGMSG_ERROR, 
            "You're on your own buddy, no peers (net_init failed w/ rc = %d)\n",
            rc);
        tmp->handle_sibling = NULL;
        free(tmp);
        return -1;
    }

    thecomm_obj = tmp;

    bdb_register_rtoff_callback(dbenv->bdb_env, signal_rtoff);

    return 0;
}

/**
 * Destroy osql endpoint.
 * No communication is possible after this.
 *
 */
void osql_comm_destroy(void)
{
    if (g_osql_ready)
        logmsg(LOGMSG_ERROR, "Osql module was not disabled yet!\n");
    thecomm_obj = NULL;
}

typedef struct net_block_msg {
    unsigned long long rqid; /* fastseed */
    int datalen;
    int rc;
    char data[1];
} net_block_msg_t;

typedef struct net_block_ent {
    unsigned long long handle; /* key */
    struct buf_lock_t *slock;  /* value */
    const char *host;          /* node we sent to; interned, never freed */
} net_block_ent_t;

/* Outstanding forwarded block requests, keyed by the random handle we put on
   the wire in place of the buf_lock_t address we used to send.  A reply is
   accepted only if it matches a request we sent, and comes from the node we
   sent it to.

   Entries are removed on reply, or when the send fails.  If no reply ever
   comes the entry leaks, as the buf_lock_t already did before this. */
static hash_t *net_block_rqs;
static pthread_mutex_t net_block_mtx = PTHREAD_MUTEX_INITIALIZER;

static void net_block_table_init(void)
{
    net_block_rqs = hash_init_o(offsetof(net_block_ent_t, handle), sizeof(unsigned long long));
    if (!net_block_rqs) {
        logmsg(LOGMSG_FATAL, "%s: error init hash\n", __func__);
        abort();
    }
}

/* Returns the handle to send on the wire, or 0 on failure. */
static unsigned long long net_block_table_insert(void *slock, const char *host)
{
    net_block_ent_t *ent = calloc(1, sizeof(*ent));
    if (!ent) {
        logmsg(LOGMSG_ERROR, "%s: calloc error\n", __func__);
        return 0;
    }
    ent->slock = slock;
    ent->host = host;

    if (RAND_bytes((unsigned char *)&ent->handle, sizeof(ent->handle)) != 1) {
        logmsg(LOGMSG_ERROR, "%s: RAND_bytes failed\n", __func__);
        free(ent);
        return 0;
    }

    Pthread_mutex_lock(&net_block_mtx);
    /* handle 0 is reserved so a zero-filled message can never match */
    if (ent->handle == 0 || hash_find_readonly(net_block_rqs, &ent->handle) != NULL) {
        Pthread_mutex_unlock(&net_block_mtx);
        logmsg(LOGMSG_ERROR, "%s: unusable handle %llu\n", __func__, ent->handle);
        free(ent);
        return 0;
    }
    hash_add(net_block_rqs, ent);
    Pthread_mutex_unlock(&net_block_mtx);

    return ent->handle;
}

/* find and retire in a single critical section; second caller gets NULL.
   A non-NULL host must match the node the request was sent to; on mismatch
   the entry stays, so a stray message cannot cancel a real request. */
static struct buf_lock_t *net_block_table_find_and_remove(unsigned long long handle, const char *host)
{
    struct buf_lock_t *slock = NULL;
    Pthread_mutex_lock(&net_block_mtx);
    net_block_ent_t *ent = hash_find(net_block_rqs, &handle);
    if (ent && (!host || strcmp(host, ent->host) == 0)) {
        hash_del(net_block_rqs, ent);
        slock = ent->slock;
        free(ent);
    }
    Pthread_mutex_unlock(&net_block_mtx);
    return slock;
}

int offload_comm_send_blockreq(char *host, void *slock, void *buf, int buflen)
{
    int rc = 0;
    int len = buflen + sizeof(net_block_msg_t);
    net_block_msg_t *net_msg = malloc(len);
    if (!net_msg)
        return -1;
    unsigned long long handle = net_block_table_insert(slock, host);
    if (handle == 0) {
        free(net_msg);
        return -1;
    }
    net_msg->rqid = handle;
    net_msg->datalen = buflen;
    memcpy(net_msg->data, buf, buflen);
    rc = offload_net_send(host, NET_BLOCK_REQ, net_msg, len, 1, NULL, 0);
    free(net_msg);
    /* No reply will arrive for a request we failed to send; retire the entry
       so it does not sit in the table forever. */
    if (rc != 0)
        (void)net_block_table_find_and_remove(handle, NULL);
    return rc;
}

static void net_block_req(void *hndl, void *uptr, char *fromhost,
                          struct interned_string *frominterned, int usertype,
                          void *dtap, int dtalen, uint8_t is_tcp)
{
    const size_t header_len = offsetof(net_block_msg_t, data);

    if (dtap == NULL || dtalen < 0 || (size_t)dtalen < header_len) {
        logmsg(LOGMSG_ERROR, "%s: invalid block request message length %d\n", __func__, dtalen);
        return;
    }

    net_block_msg_t *net_msg = dtap;
    int datalen = net_msg->datalen;
    size_t available = (size_t)dtalen - header_len;

    if (datalen < 0 || (size_t)datalen > available || (size_t)datalen > MAX_BUFFER_SIZE) {
        logmsg(LOGMSG_ERROR, "%s: invalid block request payload length %d\n", __func__, datalen);
        return;
    }

    handle_buf_block_offload(thedb, (uint8_t *)net_msg->data, (uint8_t *)net_msg->data + datalen, 0, fromhost,
                             net_msg->rqid);
}

int offload_comm_send_blockreply(char *host, unsigned long long rqid, void *buf,
                                 int buflen, int return_code)
{
    int rc = 0;
    int len = buflen + sizeof(net_block_msg_t);
    net_block_msg_t *net_msg = malloc(len);
    net_msg->rqid = rqid;
    net_msg->rc = return_code;
    net_msg->datalen = buflen;
    memcpy(net_msg->data, buf, buflen);
    rc = offload_net_send(host, NET_BLOCK_REPLY, net_msg, len, 1, NULL, 0);
    free(net_msg);
    return rc;
}

static void net_block_reply(void *hndl, void *uptr, char *fromhost,
                            struct interned_string *frominterned,
                            int usertype, void *dtap, int dtalen,
                            uint8_t is_tcp)
{
    const size_t header_len = offsetof(net_block_msg_t, data);

    if (dtap == NULL || dtalen < 0 || (size_t)dtalen < header_len) {
        logmsg(LOGMSG_ERROR, "%s: invalid block reply message length %d\n", __func__, dtalen);
        return;
    }

    net_block_msg_t *net_msg = dtap;
    int datalen = net_msg->datalen;
    size_t available = (size_t)dtalen - header_len;

    /* MAX_BUFFER_SIZE bounds the memcpy into p_slock->bigbuf below, which is a
       pool block of exactly that size. */
    if (datalen < 0 || (size_t)datalen > available || (size_t)datalen > MAX_BUFFER_SIZE) {
        logmsg(LOGMSG_ERROR, "%s: invalid block reply payload length %d\n", __func__, datalen);
        return;
    }

    /* The rqid is an opaque handle issued by net_block_table_insert(); it is
       valid only if we have an outstanding request under it to this sender.
       Anything else is unsolicited or a replay of a reply we already consumed. */
    struct buf_lock_t *p_slock = NULL;
    if (fromhost)
        p_slock = net_block_table_find_and_remove(net_msg->rqid, fromhost);
    if (!p_slock) {
        logmsg(LOGMSG_ERROR, "%s: no outstanding request for rqid %llu from %s\n", __func__, net_msg->rqid,
               fromhost ? fromhost : "localhost");
        return;
    }
    {
        Pthread_mutex_lock(&p_slock->req_lock);
        if (p_slock->reply_state == REPLY_STATE_DISCARD) {
            /* The tag request is handled by master. However by the time
               (1000+ seconds) the replicant receives the reply from master,
               the tag request is already discarded. */
            Pthread_mutex_unlock(&p_slock->req_lock);
            cleanup_lock_buffer(p_slock);
        } else {
            p_slock->rc = net_msg->rc;
            p_slock->len = net_msg->datalen;
            if (p_slock->sb)
                sndbak_open_socket(p_slock->sb, (u_char *)net_msg->data,
                        net_msg->datalen, net_msg->rc);
            else if (p_slock->bigbuf) {
                memcpy(p_slock->bigbuf, net_msg->data, net_msg->datalen);
            }

            /* Signal to allow the appsock thread
               to take new request from client. */
            signal_buflock(p_slock);
            Pthread_mutex_unlock(&p_slock->req_lock);
        }
    }
}

static void net_snap_uid_req(void *hndl, void *uptr, char *fromhost,
                             struct interned_string *frominterned,
                             int usertype, void *dtap, int dtalen,
                             uint8_t is_tcp)
{
    int rc = 0;

    snap_uid_t snap_info, *snap_in = dtap;

    snap_uid_get(&snap_info, (uint8_t *)snap_in,
                 (uint8_t *)snap_in + sizeof(snap_uid_t));

    snap_uid_t snap_send, *snap_out = NULL;
    uint8_t *p_buf, *p_buf_start, *p_buf_end;
    p_buf_start = p_buf = (uint8_t *)&snap_send;
    p_buf_end = p_buf + sizeof(snap_uid_t);

    rc = bdb_blkseq_find(thedb->bdb_env, NULL, snap_info.key, snap_info.keylen,
                         (void **)&snap_out, NULL);

    if (rc == IX_FND) {
        comdb2uuidcpy(snap_out->uuid, snap_info.uuid);
        snap_out->rqtype = OSQL_NET_SNAP_FOUND_UID;
        snap_uid_put(snap_out, p_buf, p_buf_end);
        free(snap_out);
    } else if (rc == IX_NOTFND) {
        snap_info.rqtype = OSQL_NET_SNAP_NOT_FOUND_UID;
        snap_uid_put(&snap_info, p_buf, p_buf_end);
    } else {
        snap_info.rqtype = OSQL_NET_SNAP_ERROR;
        snap_uid_put(&snap_info, p_buf, p_buf_end);
    }

    offload_net_send(fromhost, NET_OSQL_SNAP_UID_RPL, p_buf_start,
                     sizeof(snap_uid_t), 1, NULL, 0);
}

void log_snap_info_key(snap_uid_t *snap_info)
{
    if (snap_info)
        logmsg(LOGMSG_USER, "%*s", snap_info->keylen - 3, snap_info->key);
    else
        logmsg(LOGMSG_USER, "NO_CNONCE"); // ex. SC
}

static void net_snap_uid_rpl(void *hndl, void *uptr, char *fromhost,
                             struct interned_string *frominterned,
                             int usertype, void *dtap, int dtalen,
                             uint8_t is_tcp)
{
    snap_uid_t snap_info;
    snap_uid_get(&snap_info, dtap, (uint8_t *)dtap + dtalen);
    osql_chkboard_sqlsession_rc(OSQL_RQID_USE_UUID, snap_info.uuid, 0, &snap_info, NULL, &snap_info.effects, fromhost);
}

int gbl_disable_cnonce_blkseq;

/**
 * If "rpl" is a done packet, set xerr to error if any and return 1
 * If "rpl" is a recognizable packet, returns the length of the data type is
 *recognized,
 * or -1 otherwise
 *
 */
int osql_comm_is_done(osql_sess_t *sess, int type, char *rpl, int rpllen,
                      struct errstat **xerr, struct query_effects *effects)
{
    int rc = 0;
    switch (type) {
    case OSQL_USEDB:
    case OSQL_INSREC:
    case OSQL_INSERT:
    case OSQL_INSIDX:
    case OSQL_DELIDX:
    case OSQL_QBLOB:
    case OSQL_CHECKS:
    case OSQL_STARTGEN:
    /* Diagnostic only: must not mark the session delayed, or every insert
     * loses the no-constraints fast path in osql_process_packet. */
    case OSQL_FINGERPRINT:
    case OSQL_CLIENTINFO:
        break;
    case OSQL_DONE_SNAP:
        osql_extract_snap_info(sess, rpl, rpllen);
        /* fall-through */
    case OSQL_DONE:
        if (xerr)
            *xerr = NULL;
        rc = 1;
        break;
    case OSQL_DONE_WITH_EFFECTS:
        if (effects) {
            const uint8_t *p_buf =
                (uint8_t *)rpl + sizeof(osql_done_t) + sizeof(osql_uuid_rpl_t);

            const uint8_t *p_buf_end = (const uint8_t *)rpl + rpllen;
            if ((p_buf = osqlcomm_query_effects_get(effects, p_buf,
                                                    p_buf_end)) == NULL) {
                abort();
            }
            // TODO: (NC) also read fk_effects
        }
        if (xerr)
            *xerr = NULL;
        rc = 1;
        break;
    case OSQL_XERR:
        /* keep this un-endianized.  the code will swap what it needs to */
        if (xerr) {
            *xerr = &((osql_done_xerr_uuid_t *)rpl)->dt;
        }
        rc = 1;
        break;
    default:
        if (sess)
            sess->is_delayed = 1;
        break;
    }
    return rc;
}

/**
 * Send a "POKE" message to "tohost" inquering about session "rqid"
 *
 */
int osql_comm_send_poke(const char *tohost, unsigned long long rqid,
                        uuid_t uuid, int type)
{
    int rc = 0;

    if (rqid == OSQL_RQID_USE_UUID) {
        uint8_t buf[OSQLCOMM_POKE_UUID_TYPE_LEN];
        uint8_t *p_buf = buf, *p_buf_end = p_buf + OSQLCOMM_POKE_UUID_TYPE_LEN;
        osql_poke_uuid_t poke = {{0}};

        poke.tstamp = comdb2_time_epoch();
        comdb2uuidcpy(poke.uuid, uuid);

        if (!(p_buf = osqlcomm_poke_uuid_type_put(&poke, p_buf, p_buf_end))) {
            logmsg(LOGMSG_ERROR, "%s:%s returned NULL\n", __func__,
                    "osqlcomm_poke_uuid_type_put");
            return -1;
        }

        type = osql_net_type_to_net_uuid_type(type);
        rc = offload_net_send(tohost, type, &buf, sizeof(buf), 1, NULL, 0);
    } else {
        osql_poke_t poke = {0};
        uint8_t buf[OSQLCOMM_POKE_TYPE_LEN],
            *p_buf = buf, *p_buf_end = buf + OSQLCOMM_POKE_TYPE_LEN;

        poke.tstamp = comdb2_time_epoch();

        poke.from = gbl_mynodeid;
        poke.to = nodenum((char *)tohost);
        poke.rqid = rqid;

        if (!(p_buf = osqlcomm_poke_type_put(&poke, p_buf, p_buf_end))) {
            logmsg(LOGMSG_ERROR, "%s:%s returns NULL\n", __func__,
                    "osqlcomm_poke_type_put");
            return -1;
        }
        rc = offload_net_send(tohost, type, &buf, sizeof(buf), 1, NULL, 0);
    }

    return rc;
}

/**
 * Tell "tohost" (the master) that we stopped waiting for session "uuid", so it
 * drops the session if no writer thread has started it.
 *
 */
int osql_comm_send_cancel(const char *tohost, uuid_t uuid)
{
    if (tohost == gbl_myhostname) {
        osql_repository_cancel(uuid, gbl_myhostname);
        return 0;
    }

    uint8_t buf[OSQLCOMM_POKE_UUID_TYPE_LEN];
    uint8_t *p_buf = buf, *p_buf_end = p_buf + OSQLCOMM_POKE_UUID_TYPE_LEN;
    osql_poke_uuid_t poke = {{0}};

    poke.tstamp = comdb2_time_epoch();
    comdb2uuidcpy(poke.uuid, uuid);

    if (!osqlcomm_poke_uuid_type_put(&poke, p_buf, p_buf_end)) {
        logmsg(LOGMSG_ERROR, "%s:%s returned NULL\n", __func__, "osqlcomm_poke_uuid_type_put");
        return -1;
    }

    /* Try once: the cancel is only an optimization, and the client is still
       waiting for its error.  If the master stopped reading and the offload
       queue filled, offload_net_send would retry for minutes; drop it instead. */
    osql_comm_t *comm = get_thecomm();
    if (!comm)
        return -1;
    return net_send_tail(comm->handle_sibling, tohost, NET_OSQL_CANCEL_UUID, buf, sizeof(buf), 1, NULL, 0);
}

static void net_osql_cancel(void *hndl, void *uptr, char *fromhost, struct interned_string *frominterned, int usertype,
                            void *dtap, int dtalen, uint8_t is_tcp)
{
    uint8_t *p_buf = dtap;
    uint8_t *p_buf_end = p_buf + dtalen;
    osql_poke_uuid_t poke;

    if (dtap == NULL || dtalen != OSQLCOMM_POKE_UUID_TYPE_LEN) {
        logmsg(LOGMSG_ERROR, "%s:%d invalid data length %d from %s\n", __func__, __LINE__, dtalen, fromhost);
        return;
    }

    if (db_is_exiting())
        return;

    if (!osqlcomm_poke_uuid_type_get(&poke, p_buf, p_buf_end)) {
        logmsg(LOGMSG_ERROR, "%s:%d invalid data length %d from %s\n", __func__, __LINE__, dtalen, fromhost);
        return;
    }
    osql_repository_cancel(poke.uuid, intern(fromhost));
}

static int osql_net_type_to_net_uuid_type(int type)
{
    switch (type) {
    case NET_OSQL_SOCK_REQ:
        return NET_OSQL_SOCK_REQ_UUID;
    case NET_OSQL_SOCK_RPL:
        return NET_OSQL_SOCK_RPL_UUID;
    case NET_OSQL_SIGNAL:
        return NET_OSQL_SIGNAL_UUID;
    case NET_OSQL_RECOM_REQ:
        return NET_OSQL_RECOM_REQ_UUID;
    case NET_OSQL_SNAPISOL_REQ:
        return NET_OSQL_SNAPISOL_REQ_UUID;
    case NET_OSQL_SNAPISOL_RPL:
        return NET_OSQL_SNAPISOL_RPL_UUID;
    case NET_OSQL_RECOM_RPL:
        return NET_OSQL_RECOM_RPL_UUID;
    case NET_OSQL_SERIAL_REQ:
        return NET_OSQL_SERIAL_REQ_UUID;
    case NET_OSQL_SERIAL_RPL:
        return NET_OSQL_SERIAL_RPL_UUID;
    case NET_OSQL_MASTER_CHECK:
        return NET_OSQL_MASTER_CHECK_UUID;
    case NET_OSQL_MASTER_CHECKED:
        return NET_OSQL_MASTER_CHECKED_UUID;
    default:
        return type;
    }
}

int is_tablename_queue(const char *name)
{
    /* See also, __db_open @ /berkdb/db/db_open.c for register_qdb */
    return strncmp(name, Q_TAG, 3) == 0;
}

int osql_send_prepare(const char *host, unsigned long long rqid, uuid_t uuid, const char *dist_txnid,
                      const char *coordinator_dbname, const char *coordinator_tier, int64_t timestamp, int type)
{

    int rc, msglen;
    uint8_t *buf, *p_buf, *p_buf_end;

    if (check_master(host))
        return OSQL_SEND_ERROR_WRONGMASTER;

    msglen = strlen(dist_txnid) + strlen(coordinator_dbname) + strlen(coordinator_tier) + 3;
    msglen += (rqid == OSQL_RQID_USE_UUID) ? OSQLCOMM_PREPARE_RPL_UUID_NAMES_OFFSET : OSQLCOMM_PREPARE_RPL_NAMES_OFFSET;

    p_buf = buf = (uint8_t *)alloca(msglen);
    p_buf_end = (p_buf + msglen);

    if (rqid == OSQL_RQID_USE_UUID) {
        osql_uuid_rpl_t uuid_rpl = {0};
        uuid_rpl.type = OSQL_PREPARE;
        comdb2uuidcpy(uuid_rpl.uuid, uuid);
        if (!(p_buf = osqlcomm_prepare_uuid_rpl_type_put(dist_txnid, coordinator_dbname, coordinator_tier, timestamp,
                                                         &uuid_rpl, p_buf, p_buf_end))) {
            logmsg(LOGMSG_ERROR, "%s:%s returns NULL\n", __func__, "osqlcomm_prepare_uuid_rpl_type_put");
            return -1;
        }
        type = osql_net_type_to_net_uuid_type(NET_OSQL_SOCK_RPL);
    } else {
        osql_rpl_t rpl = {0};
        rpl.type = OSQL_PREPARE;
        rpl.sid = rqid;
        if (!(p_buf = osqlcomm_prepare_rpl_type_put(dist_txnid, coordinator_dbname, coordinator_tier, timestamp, &rpl,
                                                    p_buf, p_buf_end))) {
            logmsg(LOGMSG_ERROR, "%s:%s returns NULL\n", __func__, "osqlcomm_prepare_rpl_type_put");
            return -1;
        }
    }

    if (gbl_enable_osql_logging) {
        uuidstr_t us;
        logmsg(LOGMSG_DEBUG, "[%llu %s] send OSQL_PREPARE %s %s %s %" PRId64 "\n", rqid, comdb2uuidstr(uuid, us),
               dist_txnid, coordinator_dbname, coordinator_tier, timestamp);
    }

    rc = offload_net_send(host, type, buf, msglen, 0, NULL, 0);

    if (rc)
        logmsg(LOGMSG_ERROR, "%s offload_net_send returns rc=%d\n", __func__, rc);

    return rc;
}

int osql_send_dist_txnid(const char *host, unsigned long long rqid, uuid_t uuid, const char *dist_txnid,
                         int64_t timestamp, int type)
{
    int rc, msglen;
    uint8_t *buf, *p_buf, *p_buf_end;

    if (check_master(host))
        return OSQL_SEND_ERROR_WRONGMASTER;

    msglen = strlen(dist_txnid) + 1;
    msglen +=
        (rqid == OSQL_RQID_USE_UUID) ? OSQLCOMM_DIST_TXNID_RPL_UUID_NAMES_OFFSET : OSQLCOMM_DIST_TXNID_RPL_NAMES_OFFSET;

    p_buf = buf = (uint8_t *)alloca(msglen);
    p_buf_end = (p_buf + msglen);

    if (rqid == OSQL_RQID_USE_UUID) {
        osql_uuid_rpl_t uuid_rpl = {0};
        uuid_rpl.type = OSQL_DIST_TXNID;
        comdb2uuidcpy(uuid_rpl.uuid, uuid);
        if (!(p_buf = osqlcomm_dist_txnid_uuid_type_put(dist_txnid, timestamp, &uuid_rpl, p_buf, p_buf_end))) {
            logmsg(LOGMSG_ERROR, "%s:%s returns NULL\n", __func__, "osqlcomm_dist_txnid_uuid_type_put");
            return -1;
        }
        type = osql_net_type_to_net_uuid_type(NET_OSQL_SOCK_RPL);
    } else {
        osql_rpl_t rpl = {0};
        rpl.type = OSQL_DIST_TXNID;
        rpl.sid = rqid;
        if (!(p_buf = osqlcomm_dist_txnid_rpl_type_put(dist_txnid, timestamp, &rpl, p_buf, p_buf_end))) {
            logmsg(LOGMSG_ERROR, "%s:%s returns NULL\n", __func__, "osqlcomm_dist_txnid_rpl_type_put");
            return -1;
        }
    }
    if (gbl_enable_osql_logging) {
        uuidstr_t us;
        logmsg(LOGMSG_DEBUG, "[%llu %s] send OSQL_DIST_TXNID %s\n", rqid, comdb2uuidstr(uuid, us), dist_txnid);
    }

    rc = offload_net_send(host, type, buf, msglen, 0, NULL, 0);

    if (rc)
        logmsg(LOGMSG_ERROR, "%s offload_net_send returns rc=%d\n", __func__, rc);

    return rc;
}

int osql_send_participant(const char *host, unsigned long long rqid, uuid_t uuid, const char *participant_dbname,
                          const char *participant_tier, int type)
{
    int rc, msglen;
    uint8_t *buf, *p_buf, *p_buf_end;

    if (check_master(host))
        return OSQL_SEND_ERROR_WRONGMASTER;

    msglen = strlen(participant_dbname) + strlen(participant_tier) + 2;
    msglen += (rqid == OSQL_RQID_USE_UUID) ? OSQLCOMM_PARTICIPANT_RPL_UUID_NAMES_OFFSET
                                           : OSQLCOMM_PARTICIPANT_RPL_NAMES_OFFSET;

    p_buf = buf = (uint8_t *)alloca(msglen);
    p_buf_end = (p_buf + msglen);

    if (rqid == OSQL_RQID_USE_UUID) {
        osql_uuid_rpl_t uuid_rpl = {0};
        uuid_rpl.type = OSQL_PARTICIPANT;
        comdb2uuidcpy(uuid_rpl.uuid, uuid);
        if (!(p_buf = osqlcomm_participant_uuid_type_put(participant_dbname, participant_tier, &uuid_rpl, p_buf,
                                                         p_buf_end))) {
            logmsg(LOGMSG_ERROR, "%s:%s returns NULL\n", __func__, "osqlcomm_participant_uuid_type_put");
            return -1;
        }
        type = osql_net_type_to_net_uuid_type(NET_OSQL_SOCK_RPL);
    } else {
        osql_rpl_t rpl = {0};
        rpl.type = OSQL_PARTICIPANT;
        rpl.sid = rqid;
        if (!(p_buf =
                  osqlcomm_participant_rpl_type_put(participant_dbname, participant_tier, &rpl, p_buf, p_buf_end))) {
            logmsg(LOGMSG_ERROR, "%s:%s returns NULL\n", __func__, "osqlcomm_participant_rpl_type_put");
            return -1;
        }
    }

    if (gbl_enable_osql_logging) {
        uuidstr_t us;
        logmsg(LOGMSG_DEBUG, "[%llu %s] send OSQL_PARTICIPANT %s %s\n", rqid, comdb2uuidstr(uuid, us),
               participant_dbname, participant_tier);
    }

    rc = offload_net_send(host, type, buf, msglen, 0, NULL, 0);

    if (rc)
        logmsg(LOGMSG_ERROR, "%s offload_net_send returns rc=%d\n", __func__, rc);

    return rc;
}

int osql_send_startgen(const char *host, unsigned long long rqid, uuid_t uuid, uint32_t start_gen, int type)
{
    uint8_t buf[(int)OSQLCOMM_STARTGEN_UUID_RPL_LEN > (int)OSQLCOMM_STARTGEN_RPL_LEN ? OSQLCOMM_STARTGEN_UUID_RPL_LEN
                                                                                     : OSQLCOMM_STARTGEN_RPL_LEN];
    int msglen;
    int rc;

    if (check_master(host))
        return OSQL_SEND_ERROR_WRONGMASTER;

    if (rqid == OSQL_RQID_USE_UUID) {
        osql_startgen_uuid_rpl_t startgen_uuid_rpl = {{0}};
        uint8_t *p_buf = buf;
        uint8_t *p_buf_end = (p_buf + OSQLCOMM_STARTGEN_UUID_RPL_LEN);
        msglen = OSQLCOMM_STARTGEN_UUID_RPL_LEN;
        startgen_uuid_rpl.hd.type = OSQL_STARTGEN;
        comdb2uuidcpy(startgen_uuid_rpl.hd.uuid, uuid);
        startgen_uuid_rpl.dt.start_gen = start_gen;

        if (!(p_buf = osqlcomm_startgen_uuid_rpl_type_put(&startgen_uuid_rpl,
                                                          p_buf, p_buf_end))) {
            logmsg(LOGMSG_ERROR, "%s:%s returns NULL\n", __func__,
                   "osqlcomm_startgen_uuid_rpl_type_put");
            return -1;
        }
        type = osql_net_type_to_net_uuid_type(NET_OSQL_SOCK_RPL);

    } else {
        osql_startgen_rpl_t startgen_rpl = {{0}};
        uint8_t *p_buf = buf;
        uint8_t *p_buf_end = (p_buf + OSQLCOMM_STARTGEN_RPL_LEN);
        msglen = OSQLCOMM_STARTGEN_RPL_LEN;
        startgen_rpl.hd.type = OSQL_STARTGEN;
        startgen_rpl.hd.sid = rqid;
        startgen_rpl.dt.start_gen = start_gen;

        if (!(p_buf = osqlcomm_startgen_rpl_type_put(&startgen_rpl, p_buf,
                                                     p_buf_end))) {
            logmsg(LOGMSG_ERROR, "%s:%s returns NULL\n", __func__,
                   "osqlcomm_startgen_rpl_type_put");
            return -1;
        }
    }

    if (gbl_enable_osql_logging) {
        uuidstr_t us;
        logmsg(LOGMSG_DEBUG, "[%llu %s] send OSQL_STARTGEN %u\n", rqid,
               comdb2uuidstr(uuid, us), start_gen);
    }

    rc = offload_net_send(host, type, &buf, msglen, 0, NULL, 0);

    if (rc)
        logmsg(LOGMSG_ERROR, "%s offload_net_send returns rc=%d\n", __func__, rc);

    return rc;
}

/**
 * Send USEDB op
 * It handles remote/local connectivity
 *
 */
int osql_send_usedb(const char *host, unsigned long long rqid, uuid_t uuid,
                    char *tablename, int type, unsigned long long tableversion)
{
    unsigned short tablenamelen = strlen(tablename) + 1; /*including trailing 0*/
    int msglen;
    int rc = 0;
    int sent;

    uint8_t buf[(int)OSQLCOMM_USEDB_RPL_UUID_TYPE_LEN >
                        (int)OSQLCOMM_USEDB_RPL_TYPE_LEN
                    ? OSQLCOMM_USEDB_RPL_UUID_TYPE_LEN
                    : OSQLCOMM_USEDB_RPL_TYPE_LEN];

    if (check_master(host))
        return OSQL_SEND_ERROR_WRONGMASTER;

    if (rqid == OSQL_RQID_USE_UUID) {
        osql_usedb_rpl_uuid_t usedb_uuid_rpl = {{0}};
        uint8_t *p_buf = buf;
        uint8_t *p_buf_end = (p_buf + OSQLCOMM_USEDB_RPL_UUID_TYPE_LEN);

        sent = sizeof(usedb_uuid_rpl.dt.tablename);
        msglen = OSQLCOMM_USEDB_RPL_UUID_TYPE_LEN;

        usedb_uuid_rpl.hd.type = OSQL_USEDB;
        comdb2uuidcpy(usedb_uuid_rpl.hd.uuid, uuid);
        usedb_uuid_rpl.dt.tablenamelen = tablenamelen;
        usedb_uuid_rpl.dt.tableversion = tableversion;
        /* tablename field needs to be NOT null-terminated if > than 4 chars */
        strncpy(usedb_uuid_rpl.dt.tablename, tablename,
                sizeof(usedb_uuid_rpl.dt.tablename));

        if (!(p_buf = osqlcomm_usedb_uuid_rpl_type_put(&usedb_uuid_rpl, p_buf,
                                                       p_buf_end))) {
            logmsg(LOGMSG_ERROR, "%s:%s returns NULL\n", __func__,
                    "osqlcomm_usedb_uuid_rpl_type_put");
            return -1;
        }
        type = osql_net_type_to_net_uuid_type(NET_OSQL_SOCK_RPL);
    } else {
        osql_usedb_rpl_t usedb_rpl = {{0}};
        uint8_t *p_buf = buf;
        uint8_t *p_buf_end = (p_buf + OSQLCOMM_USEDB_RPL_TYPE_LEN);

        /* allocate and set reply */
        sent = sizeof(usedb_rpl.dt.tablename);
        msglen = OSQLCOMM_USEDB_RPL_TYPE_LEN;

        usedb_rpl.hd.type = OSQL_USEDB;
        usedb_rpl.hd.sid = rqid;
        usedb_rpl.dt.tablenamelen = tablenamelen;
        usedb_rpl.dt.tableversion = tableversion;
        /* tablename field needs to be NOT null-terminated if > than 4 chars */
        strncpy(usedb_rpl.dt.tablename, tablename,
                sizeof(usedb_rpl.dt.tablename));

        if (!(p_buf =
                  osqlcomm_usedb_rpl_type_put(&usedb_rpl, p_buf, p_buf_end))) {
            logmsg(LOGMSG_ERROR, "%s:%s returns NULL\n", __func__,
                    "osqlcomm_usedb_rpl_type_put");
            return -1;
        }
    }

    if (gbl_enable_osql_logging) {
        uuidstr_t us;
        logmsg(LOGMSG_DEBUG, "[%llu %s] send OSQL_USEDB %.*s\n", rqid,
               comdb2uuidstr(uuid, us), tablenamelen, tablename);
    }

    /* tablename field is not null-terminated -- send rest of tablename */
    rc = offload_net_send(host, type, &buf, msglen, 0,
                          (tablenamelen > sent) ? tablename + sent : NULL,
                          (tablenamelen > sent) ? tablenamelen - sent : 0);

    if (rc)
        logmsg(LOGMSG_ERROR, "%s offload_net_send returns rc=%d\n", __func__, rc);

    int d_ms = BDB_ATTR_GET(thedb->bdb_attr, DELAY_AFTER_SAVEOP_USEDB);
    if (d_ms) {
        logmsg(LOGMSG_DEBUG, "Sleeping for DELAY_AFTER_SAVEOP_USEDB (%dms)\n",
               d_ms);
        usleep(1000 * d_ms);
    }

    return rc;
}

/**
 * Send OSQL_CHECKS op: which CHECK constraints the next row op's row passes.
 */
int osql_send_checks(const char *host, unsigned long long rqid, uuid_t uuid, uint64_t bits, int type)
{
    uint8_t buf[OSQLCOMM_CHECKS_RPL_UUID_TYPE_LEN > OSQLCOMM_CHECKS_RPL_TYPE_LEN ? OSQLCOMM_CHECKS_RPL_UUID_TYPE_LEN
                                                                                 : OSQLCOMM_CHECKS_RPL_TYPE_LEN];
    uint8_t *p_buf = buf;
    int msglen;

    if (check_master(host))
        return OSQL_SEND_ERROR_WRONGMASTER;

    if (rqid == OSQL_RQID_USE_UUID) {
        osql_uuid_rpl_t hd = {0};
        hd.type = OSQL_CHECKS;
        comdb2uuidcpy(hd.uuid, uuid);
        msglen = OSQLCOMM_CHECKS_RPL_UUID_TYPE_LEN;
        p_buf = osqlcomm_uuid_rpl_type_put(&hd, p_buf, buf + msglen);
        type = osql_net_type_to_net_uuid_type(type);
    } else {
        osql_rpl_t hd = {0};
        hd.type = OSQL_CHECKS;
        hd.sid = rqid;
        msglen = OSQLCOMM_CHECKS_RPL_TYPE_LEN;
        p_buf = osqlcomm_rpl_type_put(&hd, p_buf, buf + msglen);
    }
    if (!p_buf || !buf_put(&bits, sizeof(bits), p_buf, buf + msglen)) {
        logmsg(LOGMSG_ERROR, "%s: failed to pack OSQL_CHECKS\n", __func__);
        return -1;
    }

    int rc = offload_net_send(host, type, &buf, msglen, 0, NULL, 0);
    if (rc)
        logmsg(LOGMSG_ERROR, "%s offload_net_send returns rc=%d\n", __func__, rc);
    return rc;
}

/**
 * Send OSQL_FINGERPRINT op: tells the master which statement the following
 * write ops belong to. Fixed 16-byte payload, so no trailing send.
 */
int osql_send_fingerprint(const char *host, unsigned long long rqid, uuid_t uuid, const unsigned char *fingerprint,
                          int type)
{
    int msglen;
    int rc = 0;

    uint8_t buf[(int)OSQLCOMM_FINGERPRINT_RPL_UUID_TYPE_LEN > (int)OSQLCOMM_FINGERPRINT_RPL_TYPE_LEN
                    ? OSQLCOMM_FINGERPRINT_RPL_UUID_TYPE_LEN
                    : OSQLCOMM_FINGERPRINT_RPL_TYPE_LEN];

    if (check_master(host))
        return OSQL_SEND_ERROR_WRONGMASTER;

    if (rqid == OSQL_RQID_USE_UUID) {
        osql_fingerprint_rpl_uuid_t fp_uuid_rpl = {{0}};
        uint8_t *p_buf = buf;
        uint8_t *p_buf_end = (p_buf + OSQLCOMM_FINGERPRINT_RPL_UUID_TYPE_LEN);

        msglen = OSQLCOMM_FINGERPRINT_RPL_UUID_TYPE_LEN;

        fp_uuid_rpl.hd.type = OSQL_FINGERPRINT;
        comdb2uuidcpy(fp_uuid_rpl.hd.uuid, uuid);
        memcpy(fp_uuid_rpl.dt.fingerprint, fingerprint, FINGERPRINTSZ);

        if (!(p_buf = osqlcomm_fingerprint_uuid_rpl_type_put(&fp_uuid_rpl, p_buf, p_buf_end))) {
            logmsg(LOGMSG_ERROR, "%s:%s returns NULL\n", __func__, "osqlcomm_fingerprint_uuid_rpl_type_put");
            return -1;
        }
        type = osql_net_type_to_net_uuid_type(NET_OSQL_SOCK_RPL);
    } else {
        osql_fingerprint_rpl_t fp_rpl = {{0}};
        uint8_t *p_buf = buf;
        uint8_t *p_buf_end = (p_buf + OSQLCOMM_FINGERPRINT_RPL_TYPE_LEN);

        msglen = OSQLCOMM_FINGERPRINT_RPL_TYPE_LEN;

        fp_rpl.hd.type = OSQL_FINGERPRINT;
        fp_rpl.hd.sid = rqid;
        memcpy(fp_rpl.dt.fingerprint, fingerprint, FINGERPRINTSZ);

        if (!(p_buf = osqlcomm_fingerprint_rpl_type_put(&fp_rpl, p_buf, p_buf_end))) {
            logmsg(LOGMSG_ERROR, "%s:%s returns NULL\n", __func__, "osqlcomm_fingerprint_rpl_type_put");
            return -1;
        }
    }

    rc = offload_net_send(host, type, &buf, msglen, 0, NULL, 0);

    if (rc)
        logmsg(LOGMSG_ERROR, "%s offload_net_send returns rc=%d\n", __func__, rc);

    return rc;
}

/**
 * Send OSQL_CLIENTINFO op: names the client driving this transaction, so
 * comdb2_active_osqls can report it on the master. Sent once per transaction.
 */
int osql_send_clientinfo(const char *host, unsigned long long rqid, uuid_t uuid, const char *taskname, int pid,
                         int type)
{
    int tasknamelen = strlen(taskname) + 1; /* including trailing 0 */
    int msglen;
    int sent;
    int rc = 0;

    uint8_t buf[(int)OSQLCOMM_CLIENTINFO_RPL_UUID_TYPE_LEN > (int)OSQLCOMM_CLIENTINFO_RPL_TYPE_LEN
                    ? OSQLCOMM_CLIENTINFO_RPL_UUID_TYPE_LEN
                    : OSQLCOMM_CLIENTINFO_RPL_TYPE_LEN];

    if (check_master(host))
        return OSQL_SEND_ERROR_WRONGMASTER;

    if (rqid == OSQL_RQID_USE_UUID) {
        osql_clientinfo_rpl_uuid_t ci_uuid_rpl = {{0}};
        uint8_t *p_buf = buf;
        uint8_t *p_buf_end = (p_buf + OSQLCOMM_CLIENTINFO_RPL_UUID_TYPE_LEN);

        sent = sizeof(ci_uuid_rpl.dt.taskname);
        msglen = OSQLCOMM_CLIENTINFO_RPL_UUID_TYPE_LEN;

        ci_uuid_rpl.hd.type = OSQL_CLIENTINFO;
        comdb2uuidcpy(ci_uuid_rpl.hd.uuid, uuid);
        ci_uuid_rpl.dt.pid = pid;
        ci_uuid_rpl.dt.tasknamelen = tasknamelen;
        /* taskname field needs to be NOT null-terminated if > than 8 chars */
        strncpy(ci_uuid_rpl.dt.taskname, taskname, sizeof(ci_uuid_rpl.dt.taskname));

        if (!(p_buf = osqlcomm_clientinfo_uuid_rpl_type_put(&ci_uuid_rpl, p_buf, p_buf_end))) {
            logmsg(LOGMSG_ERROR, "%s:%s returns NULL\n", __func__, "osqlcomm_clientinfo_uuid_rpl_type_put");
            return -1;
        }
        type = osql_net_type_to_net_uuid_type(NET_OSQL_SOCK_RPL);
    } else {
        osql_clientinfo_rpl_t ci_rpl = {{0}};
        uint8_t *p_buf = buf;
        uint8_t *p_buf_end = (p_buf + OSQLCOMM_CLIENTINFO_RPL_TYPE_LEN);

        sent = sizeof(ci_rpl.dt.taskname);
        msglen = OSQLCOMM_CLIENTINFO_RPL_TYPE_LEN;

        ci_rpl.hd.type = OSQL_CLIENTINFO;
        ci_rpl.hd.sid = rqid;
        ci_rpl.dt.pid = pid;
        ci_rpl.dt.tasknamelen = tasknamelen;
        /* taskname field needs to be NOT null-terminated if > than 8 chars */
        strncpy(ci_rpl.dt.taskname, taskname, sizeof(ci_rpl.dt.taskname));

        if (!(p_buf = osqlcomm_clientinfo_rpl_type_put(&ci_rpl, p_buf, p_buf_end))) {
            logmsg(LOGMSG_ERROR, "%s:%s returns NULL\n", __func__, "osqlcomm_clientinfo_rpl_type_put");
            return -1;
        }
    }

    /* taskname field is not null-terminated -- send rest of taskname */
    rc = offload_net_send(host, type, &buf, msglen, 0, (tasknamelen > sent) ? (char *)taskname + sent : NULL,
                          (tasknamelen > sent) ? tasknamelen - sent : 0);

    if (rc)
        logmsg(LOGMSG_ERROR, "%s offload_net_send returns rc=%d\n", __func__, rc);

    return rc;
}

/**
 * Send UPDCOLS op
 * It handles remote/local connectivity
 *
 */
int osql_send_updcols(const char *host, unsigned long long rqid,
                      uuid_t uuid, unsigned long long seq, int type,
                      int *colList, int ncols)
{
    int rc = 0;
    int didmalloc = 0;
    int i;
    int datalen = sizeof(int) * ncols;
    int totlen;
    uint8_t *buf;
    uint8_t *p_buf;
    uint8_t *p_buf_end;

    if (check_master(host))
        return OSQL_SEND_ERROR_WRONGMASTER;

    if (ncols <= 0)
        return -2;
    totlen = datalen;
    if (rqid == OSQL_RQID_USE_UUID)
        totlen += OSQLCOMM_UPDCOLS_UUID_RPL_TYPE_LEN;
    else
        totlen += OSQLCOMM_UPDCOLS_RPL_TYPE_LEN;

    if (totlen > 4096) {
        buf = malloc(totlen);
        didmalloc = 1;
    } else {
        buf = alloca(totlen);
    }

    p_buf = buf;
    p_buf_end = (p_buf + totlen);
    if (rqid == OSQL_RQID_USE_UUID) {
        osql_updcols_uuid_rpl_t rpl = {{0}};

        rpl.hd.type = OSQL_UPDCOLS;
        comdb2uuidcpy(rpl.hd.uuid, uuid);
        rpl.dt.seq = seq;
        rpl.dt.ncols = ncols;

        if (!(p_buf =
                  osqlcomm_updcols_uuid_rpl_type_put(&rpl, p_buf, p_buf_end))) {
            logmsg(LOGMSG_ERROR, "%s:%s returns NULL\n", __func__,
                    "osqlcomm_updcols_uuid_rpl_type_put");
            if (didmalloc)
                free(buf);
            return -1;
        }

        type = osql_net_type_to_net_uuid_type(type);
    } else {
        osql_updcols_rpl_t rpl = {{0}};
        rpl.hd.type = OSQL_UPDCOLS;
        rpl.hd.sid = rqid;
        rpl.dt.seq = seq;
        rpl.dt.ncols = ncols;

        if (!(p_buf = osqlcomm_updcols_rpl_type_put(&rpl, p_buf, p_buf_end))) {
            logmsg(LOGMSG_ERROR, "%s:%s returns NULL\n", __func__,
                    "osqlcomm_updcols_rpl_type_put");
            if (didmalloc)
                free(buf);
            return -1;
        }
    }

    for (i = 0; i < ncols; i++) {
        p_buf = buf_put(&colList[i], sizeof(int), p_buf, p_buf_end);
    }

    if (gbl_enable_osql_logging) {
        logmsg(LOGMSG_DEBUG, "[%llu] send OSQL_UPDCOLS %d\n", rqid, ncols);
    }

    rc = offload_net_send(host, type, buf, totlen, 0, NULL, 0);

    if (didmalloc)
        free(buf);

    return rc;
}

/**
 * Send INDEX op
 * It handles remote/local connectivity
 *
 */
int osql_send_index(const char *host, unsigned long long rqid, uuid_t uuid,
                    unsigned long long genid, int isDelete, int ixnum,
                    char *pData, int nData, int type)
{
    int msglen;
    uint8_t buf[(int)OSQLCOMM_INDEX_RPL_TYPE_LEN >
                        (int)OSQLCOMM_INDEX_UUID_RPL_TYPE_LEN
                    ? OSQLCOMM_INDEX_RPL_TYPE_LEN
                    : OSQLCOMM_INDEX_UUID_RPL_TYPE_LEN];
    uint8_t *p_buf = buf;
    uint8_t *p_buf_end = NULL;

    if (check_master(host))
        return OSQL_SEND_ERROR_WRONGMASTER;

    if (rqid == OSQL_RQID_USE_UUID) {
        osql_index_uuid_rpl_t index_uuid_rpl = {{0}};

        index_uuid_rpl.hd.type = isDelete ? OSQL_DELIDX : OSQL_INSIDX;
        comdb2uuidcpy(index_uuid_rpl.hd.uuid, uuid);
        index_uuid_rpl.dt.seq = genid;
        index_uuid_rpl.dt.ixnum = ixnum;
        index_uuid_rpl.dt.nData = nData;

        p_buf_end = p_buf + OSQLCOMM_INDEX_UUID_RPL_TYPE_LEN;

        if (!(p_buf = osqlcomm_index_uuid_rpl_type_put(&index_uuid_rpl, p_buf,
                                                       p_buf_end))) {
            logmsg(LOGMSG_ERROR, "%s:%s returns NULL\n", __func__,
                    "osqlcomm_index_rpl_type_put");
            return -1;
        }
        msglen = sizeof(index_uuid_rpl);

        /* override message type */
        type = osql_net_type_to_net_uuid_type(NET_OSQL_SOCK_RPL);
    } else {
        osql_index_rpl_t index_rpl = {{0}};

        index_rpl.hd.type = isDelete ? OSQL_DELIDX : OSQL_INSIDX;
        index_rpl.hd.sid = rqid;
        index_rpl.dt.seq = genid;
        index_rpl.dt.ixnum = ixnum;
        index_rpl.dt.nData = nData;

        p_buf_end = p_buf + OSQLCOMM_INDEX_RPL_TYPE_LEN;

        if (!(p_buf =
                  osqlcomm_index_rpl_type_put(&index_rpl, p_buf, p_buf_end))) {
            logmsg(LOGMSG_ERROR, "%s:%s returns NULL\n", __func__,
                    "osqlcomm_index_rpl_type_put");
            return -1;
        }
        msglen = sizeof(index_rpl);
    }

    if (gbl_enable_osql_logging) {
        unsigned long long lclgenid = bdb_genid_to_host_order(genid);
        uuidstr_t us;
        logmsg(LOGMSG_DEBUG, "[%llx %s] send %s %llx (%lld)\n", rqid,
               comdb2uuidstr(uuid, us),
               isDelete ? "OSQL_DELIDX" : "OSQL_INSIDX", lclgenid, lclgenid);
    }

    return offload_net_send(host, type, buf, msglen, 0,
                            (nData > 0) ? pData : NULL, (nData > 0) ? nData : 0);
}

/**
 * Send QBLOB op
 * It handles remote/local connectivity
 *
 */
int osql_send_qblob(const char *host, unsigned long long rqid, uuid_t uuid,
                    int blobid, unsigned long long seq, int type, char *data,
                    int datalen)
{
    int sent;
    uint8_t buf[(int)OSQLCOMM_QBLOB_UUID_RPL_TYPE_LEN >
                        (int)OSQLCOMM_QBLOB_RPL_TYPE_LEN
                    ? OSQLCOMM_QBLOB_UUID_RPL_TYPE_LEN
                    : OSQLCOMM_QBLOB_RPL_TYPE_LEN];
    uint8_t *p_buf = buf;
    uint8_t *p_buf_end;
    int msgsz = 0;
    osql_qblob_rpl_t rpl = {{0}};

    if (check_master(host))
        return OSQL_SEND_ERROR_WRONGMASTER;

    if (rqid == OSQL_RQID_USE_UUID) {
        osql_qblob_uuid_rpl_t rpl_uuid = {{0}};
        p_buf_end = p_buf + OSQLCOMM_QBLOB_UUID_RPL_TYPE_LEN;

        rpl_uuid.hd.type = OSQL_QBLOB;
        comdb2uuidcpy(rpl_uuid.hd.uuid, uuid);
        rpl_uuid.dt.id = blobid;
        rpl_uuid.dt.seq = seq;
        rpl_uuid.dt.bloblen = datalen;

        if (!(p_buf = osqlcomm_qblob_uuid_rpl_type_put(&rpl_uuid, p_buf,
                                                       p_buf_end))) {
            logmsg(LOGMSG_ERROR, "%s:%s returns NULL\n", __func__,
                    "osqlcomm_qblob_rpl_type_put");
            return -1;
        }

        type = osql_net_type_to_net_uuid_type(type);
        msgsz = OSQLCOMM_QBLOB_UUID_RPL_TYPE_LEN;
        sent = ((signed)sizeof(rpl_uuid.dt.blob) < datalen)
                   ? sizeof(rpl_uuid.dt.blob)
                   : datalen;
    } else {
        p_buf_end = p_buf + OSQLCOMM_QBLOB_RPL_TYPE_LEN;
        rpl.hd.type = OSQL_QBLOB;
        rpl.hd.sid = rqid;
        rpl.dt.id = blobid;
        rpl.dt.seq = seq;
        rpl.dt.bloblen = datalen;

        if (!(p_buf = osqlcomm_qblob_rpl_type_put(&rpl, p_buf, p_buf_end))) {
            logmsg(LOGMSG_ERROR, "%s:%s returns NULL\n", __func__,
                    "osqlcomm_qblob_rpl_type_put");
            return -1;
        }
        msgsz = OSQLCOMM_QBLOB_RPL_TYPE_LEN;
        sent = ((signed)sizeof(rpl.dt.blob) < datalen) ? sizeof(rpl.dt.blob)
                                                       : datalen;
    }

    /*
     * the protocol is that we always send 8 bytes of blob data, even if the
     * bloblen is less than 8.  The first 8 bytes of blob data will be sent as
     * part of the qblob structure, the rest will be the tail.
     *
     * p_buf is pointing at the blob-data offset in the qblob structure.  Zero
     * this out to handle the cases where the bloblen is less than 8 bytes.
     */

    memset(p_buf, 0, sizeof(rpl.dt.blob));

    /*
     * If there is any blob-data at all, copy up to the 8th byte into the rpl
     * buffer.
     */
    if (datalen > 0)
        p_buf = buf_no_net_put(data, sent, p_buf, p_buf_end);

    if (gbl_enable_osql_logging) {
        uuidstr_t us;
        logmsg(LOGMSG_DEBUG, "[%llx %s] send OSQL_QBLOB %d %d\n", rqid,
               comdb2uuidstr(uuid, us), blobid, datalen);
    }

#if DEBUG_REORDER
    logmsg(
        LOGMSG_DEBUG,
        "REORDER: putting blob id=%d, seq=%lld, bloblen(datalen)=%d, sent=%d\n",
        blobid, seq, datalen, sent);
    if (datalen > 0) {
        char *tmpstr;
        void hexdumpbuf(char *key, int keylen, char **buf);
        hexdumpbuf(data, datalen, &tmpstr);
        logmsg(LOGMSG_DEBUG, "REORDER: hexdump datalen=%d blob='%s'\n", datalen,
               tmpstr);
    }
#endif

    return offload_net_send(host, type, buf, msgsz, 0,
                            (datalen > sent) ? data + sent : NULL,
                            (datalen > sent) ? datalen - sent : 0);
}

/**
 * Send UPDREC op
 * It handles remote/local connectivity
 *
 */
int osql_send_updrec(const char *host, unsigned long long rqid,
                     uuid_t uuid, unsigned long long genid,
                     unsigned long long ins_keys, unsigned long long del_keys,
                     char *pData, int nData, int type)
{
    uint8_t
        buf[(int)OSQLCOMM_UPD_UUID_RPL_TYPE_LEN > (int)OSQLCOMM_UPD_RPL_TYPE_LEN
                ? OSQLCOMM_UPD_UUID_RPL_TYPE_LEN
                : OSQLCOMM_UPD_RPL_TYPE_LEN];
    uint8_t *p_buf = buf;
    uint8_t *p_buf_end;
    int sent;
    int msgsz;
    osql_upd_rpl_t upd_rpl = {{0}};
    int send_dk = 0;

    if (gbl_partial_indexes && ins_keys != -1ULL && del_keys != -1ULL)
        send_dk = 1;

    if (check_master(host))
        return OSQL_SEND_ERROR_WRONGMASTER;

    if (rqid == OSQL_RQID_USE_UUID) {
        osql_upd_uuid_rpl_t upd_uuid_rpl = {{0}};

        if (send_dk) {
            p_buf_end = buf + OSQLCOMM_UPD_UUID_RPL_TYPE_LEN;
            msgsz = OSQLCOMM_UPD_UUID_RPL_TYPE_LEN;
        } else {
            p_buf_end = buf + OSQLCOMM_UPD_UUID_RPL_TYPE_LEN -
                        sizeof(ins_keys) - sizeof(del_keys);
            msgsz = OSQLCOMM_UPD_UUID_RPL_TYPE_LEN - sizeof(ins_keys) -
                    sizeof(del_keys);
        }
        upd_uuid_rpl.hd.type = send_dk ? OSQL_UPDATE : OSQL_UPDREC;
        comdb2uuidcpy(upd_uuid_rpl.hd.uuid, uuid);
        upd_uuid_rpl.dt.genid = genid;
        upd_uuid_rpl.dt.ins_keys = ins_keys;
        upd_uuid_rpl.dt.del_keys = del_keys;
        upd_uuid_rpl.dt.nData = nData;
        sent = sizeof(upd_uuid_rpl.dt.pData);
        if (!(p_buf = osqlcomm_upd_uuid_rpl_type_put(&upd_uuid_rpl, p_buf,
                                                     p_buf_end, send_dk))) {
            logmsg(LOGMSG_ERROR, "%s:%s returns NULL\n", __func__,
                    "osqlcomm_upd_uuid_rpl_type_put");
            return -1;
        }

        type = osql_net_type_to_net_uuid_type(type);
    } else {
        if (send_dk) {
            p_buf_end = buf + OSQLCOMM_UPD_RPL_TYPE_LEN;
            msgsz = OSQLCOMM_UPD_RPL_TYPE_LEN;
        } else {
            p_buf_end = buf + OSQLCOMM_UPD_RPL_TYPE_LEN - sizeof(ins_keys) -
                        sizeof(del_keys);
            msgsz =
                OSQLCOMM_UPD_RPL_TYPE_LEN - sizeof(ins_keys) - sizeof(del_keys);
        }
        upd_rpl.hd.type = send_dk ? OSQL_UPDATE : OSQL_UPDREC;
        upd_rpl.hd.sid = rqid;
        upd_rpl.dt.genid = genid;
        upd_rpl.dt.ins_keys = ins_keys;
        upd_rpl.dt.del_keys = del_keys;
        upd_rpl.dt.nData = nData;
        sent = sizeof(upd_rpl.dt.pData);

        if (!(p_buf = osqlcomm_upd_rpl_type_put(&upd_rpl, p_buf, p_buf_end,
                                                send_dk))) {
            logmsg(LOGMSG_ERROR, "%s:%s returns NULL\n", __func__,
                    "osqlcomm_upd_rpl_type_put");
            return -1;
        }
    }

    /*
     * p_buf is pointing at the beginning of the pData section of upd_rpl.  Zero
     * this for the case where the length is less than 8
     */
    memset(p_buf, 0, sizeof(upd_rpl.dt.pData));

    if (nData > 0) {
        p_buf = buf_no_net_put(pData, nData < sent ? nData : sent, p_buf,
                               p_buf_end);
    }

    if (gbl_enable_osql_logging) {
        unsigned long long lclgenid = bdb_genid_to_host_order(genid);
        logmsg(LOGMSG_DEBUG, "[%llu] send OSQL_UPDREC %llx (%lld)\n", rqid,
               lclgenid, lclgenid);
    }

    return offload_net_send(host, type, &buf, msgsz, 0,
                            (nData > sent) ? pData + sent : NULL,
                            (nData > sent) ? nData - sent : 0);
}

void osql_decom_node(char *decom_node)
{
    logmsg(LOGMSG_INFO, "osql_decom_node %s\n", decom_node);

    netinfo_type *netinfo_ptr;

    osql_comm_t *comm = get_thecomm();
    if (!comm) {
        logmsg(LOGMSG_ERROR, "osql_decom_node: no comm object?\n");
        return;
    }
    netinfo_ptr = (netinfo_type *)comm->handle_sibling;

    if (netinfo_ptr == NULL) {
        /* why is this happening?  not sure, cant reproduce yet.  stop
           the crashing though. */
        logmsg(LOGMSG_ERROR, "osql_decom_node: null netinfo\n");
        return;
    }

    net_decom_node(comm->handle_sibling, decom_node);
}

/* Send dbglog op */
int osql_send_dbglog(const char *host, unsigned long long rqid,
                     uuid_t uuid, unsigned long long dbglog_cookie, int queryid,
                     int type)
{
    osql_dbglog_t req = {0};
    uint8_t buf[OSQLCOMM_DBGLOG_TYPE_LEN];
    uint8_t *p_buf = buf;
    uint8_t *p_buf_end = p_buf + OSQLCOMM_DBGLOG_TYPE_LEN;

    if (check_master(host))
        return OSQL_SEND_ERROR_WRONGMASTER;

    req.opcode = OSQL_DBGLOG;
    req.rqid = rqid;
    req.dbglog_cookie = dbglog_cookie;
    req.queryid = queryid;

    if (!(osqlcomm_dbglog_type_put(&req, p_buf, p_buf_end))) {
        logmsg(LOGMSG_ERROR, "%s:%s return NULL\n", __func__,
                "osqlcomm_dbglog_type_put");
        return -1;
    }

    return offload_net_send(host, type, &buf, sizeof(osql_dbglog_t), 0, NULL, 0);
}

/**
 * Send UPDSTAT op
 * It handles remote/local connectivity
 *
 */
int osql_send_updstat(osqlstate_t *osql)
{
    const char *host = osql->target_host;
    if (check_master(host)) return OSQL_SEND_ERROR_WRONGMASTER;

    uint8_t p_buf[OSQLCOMM_UPDSTAT_UUID_RPL_TYPE_LEN];
    uint8_t *p_buf_end = p_buf + sizeof(p_buf);


    osql_updstat_uuid_rpl_t updstat_rpl_uuid = {{0}};
    updstat_rpl_uuid.hd.type = OSQL_UPDSTAT;
    comdb2uuidcpy(updstat_rpl_uuid.hd.uuid, osql->uuid);

    if (osqlcomm_updstat_uuid_rpl_type_put(&updstat_rpl_uuid, p_buf, p_buf_end) == NULL) {
        logmsg(LOGMSG_ERROR, "%s: osqlcomm_updstat_uuid_rpl_type_put failed\n", __func__);
        return -1;
    }
    int type = osql_net_type_to_net_uuid_type(NET_OSQL_SOCK_RPL);
    return offload_net_send(host, type, p_buf, sizeof(updstat_rpl_uuid), 0, NULL, 0);
}

/**
 * Send INSREC op
 * It handles remote/local connectivity
 *
 */
int osql_send_insrec(const char *host, unsigned long long rqid,
                     uuid_t uuid, unsigned long long genid,
                     unsigned long long dirty_keys, char *pData, int nData,
                     int type, int upsert_flags)
{
    int msglen;
    uint8_t
        buf[(int)OSQLCOMM_INS_RPL_TYPE_LEN > (int)OSQLCOMM_INS_UUID_RPL_TYPE_LEN
                ? OSQLCOMM_INS_RPL_TYPE_LEN
                : OSQLCOMM_INS_UUID_RPL_TYPE_LEN];
    int sent;
    uint8_t *p_buf = buf;
    uint8_t *p_buf_end = NULL;
    int send_dk = 0;

    if (gbl_partial_indexes && dirty_keys != -1ULL)
        send_dk = 1;

    if (check_master(host))
        return OSQL_SEND_ERROR_WRONGMASTER;

    if (rqid == OSQL_RQID_USE_UUID) {
        int len = OSQLCOMM_INS_UUID_RPL_TYPE_LEN;
        int flags = 0;
        osql_ins_uuid_rpl_t ins_uuid_rpl = {{0}};

        ins_uuid_rpl.hd.type = OSQL_INSERT;
        comdb2uuidcpy(ins_uuid_rpl.hd.uuid, uuid);
        ins_uuid_rpl.dt.seq = genid;
        if (upsert_flags) {
            flags |= OSQL_INSERT_UPSERT;
            ins_uuid_rpl.dt.upsert_flags = upsert_flags;
        } else {
            len -= sizeof(ins_uuid_rpl.dt.upsert_flags);
        }
        if (send_dk) {
            flags |= OSQL_INSERT_SEND_DK;
            ins_uuid_rpl.dt.dk = dirty_keys;
        } else {
            len -= sizeof(ins_uuid_rpl.dt.dk);
        }
        ins_uuid_rpl.dt.flags = flags;
        ins_uuid_rpl.dt.nData = nData;

        p_buf_end = p_buf + len;

        if (!(p_buf = osqlcomm_ins_uuid_rpl_type_put(&ins_uuid_rpl, p_buf,
                                                     p_buf_end))) {
            logmsg(LOGMSG_ERROR, "%s:%s returns NULL\n", __func__,
                   "osqlcomm_ins_uuid_rpl_type_put");
            return -1;
        }
        msglen = len;
        sent = sizeof(ins_uuid_rpl.dt.pData);

        /*
         * p_buf is pointing at the beginning of the pData section of ins_rpl.
         * Zero
         * this for the case where the length is less than 8.
         */
        memset(p_buf, 0, sizeof(ins_uuid_rpl.dt.pData));
        /* override message type */
        type = osql_net_type_to_net_uuid_type(NET_OSQL_SOCK_RPL);
    } else {
        osql_ins_rpl_t ins_rpl = {{0}};

        if (send_dk || upsert_flags) {
            logmsg(LOGMSG_ERROR,
                   "%s: partial index/upsert not supported in legacy mode\n",
                   __func__);
            return -1;
        }

        ins_rpl.hd.type = OSQL_INSREC;
        ins_rpl.hd.sid = rqid;
        ins_rpl.dt.seq = genid;
        ins_rpl.dt.nData = nData;

        p_buf_end = p_buf + OSQLCOMM_INS_RPL_TYPE_LEN;

        if (!(p_buf = osqlcomm_ins_rpl_type_put(&ins_rpl, p_buf, p_buf_end))) {
            logmsg(LOGMSG_ERROR, "%s:%s returns NULL\n", __func__,
                    "osqlcomm_ins_rpl_type_put");
            return -1;
        }
        msglen = OSQLCOMM_INS_RPL_TYPE_LEN;
        sent = sizeof(ins_rpl.dt.pData);
        memset(p_buf, 0, sizeof(ins_rpl.dt.pData));
    }

    if (nData > 0) {
        p_buf = buf_no_net_put(pData, nData < sent ? nData : sent, p_buf,
                               p_buf_end);
    }

    if (gbl_enable_osql_logging) {
        unsigned long long lclgenid = bdb_genid_to_host_order(genid);
        uuidstr_t us;
        logmsg(LOGMSG_DEBUG, "[%llx %s] send %s %llx (%lld)\n", rqid,
               comdb2uuidstr(uuid, us),
               rqid == OSQL_RQID_USE_UUID ? "OSQL_INSERT" : "OSQL_INSREC",
               lclgenid, lclgenid);
    }

    return offload_net_send(host, type, buf, msglen, 0,
                            (nData > sent) ? pData + sent : NULL,
                            (nData > sent) ? nData - sent : 0);
}

int osql_send_dbq_consume(const char *host, unsigned long long rqid,
                          uuid_t uuid, genid_t genid, int type)
{
    union {
        osql_dbq_consume_uuid_t uuid;
        osql_dbq_consume_t rqid;
    } rpl = {{{0}}};
    if (check_master(host))
        return OSQL_SEND_ERROR_WRONGMASTER;
    if (gbl_enable_osql_logging) {
        genid_t lclgenid = bdb_genid_to_host_order(genid);
        uuidstr_t us;
        logmsg(LOGMSG_DEBUG, "[%llx %s] send OSQL_DBQ_CONSUME %llx (%lld)\n",
               rqid, comdb2uuidstr(uuid, us), (long long unsigned)lclgenid,
               (long long unsigned)lclgenid);
    }
    size_t sz;
    if (rqid == OSQL_RQID_USE_UUID) {
        rpl.uuid.hd.type = htonl(OSQL_DBQ_CONSUME);
        comdb2uuidcpy(rpl.uuid.hd.uuid, uuid);
        rpl.uuid.genid = genid;
        sz = sizeof(rpl.uuid);
        type = osql_net_type_to_net_uuid_type(type);
    } else {
        rpl.rqid.hd.type = htonl(OSQL_DBQ_CONSUME);
        rpl.rqid.hd.sid = flibc_htonll(rqid);
        rpl.rqid.genid = genid;
        sz = sizeof(rpl.rqid);
    }
    return offload_net_send(host, type, &rpl, sz, 0, NULL, 0);
}


/**
 * Send DELREC op
 * It handles remote/local connectivity
 *
 */
int osql_send_delrec(const char *host, unsigned long long rqid,
                     uuid_t uuid, unsigned long long genid,
                     unsigned long long dirty_keys, int type)
{
    uint8_t buf[(int)OSQLCOMM_OSQL_DEL_RPL_TYPE_LEN >
                        (int)OSQLCOMM_OSQL_DEL_UUID_RPL_TYPE_LEN
                    ? OSQLCOMM_OSQL_DEL_RPL_TYPE_LEN
                    : OSQLCOMM_OSQL_DEL_UUID_RPL_TYPE_LEN];
    uint8_t *p_buf = buf;
    uint8_t *p_buf_end;
    int msgsz;
    int send_dk = 0;

    if (gbl_partial_indexes && dirty_keys != -1ULL)
        send_dk = 1;

    if (check_master(host))
        return OSQL_SEND_ERROR_WRONGMASTER;
    if (rqid == OSQL_RQID_USE_UUID) {
        osql_del_uuid_rpl_t del_uuid_rpl = {{0}};
        if (send_dk) {
            p_buf_end = p_buf + OSQLCOMM_OSQL_DEL_UUID_RPL_TYPE_LEN;
            msgsz = OSQLCOMM_OSQL_DEL_UUID_RPL_TYPE_LEN;
        } else {
            p_buf_end = p_buf + OSQLCOMM_OSQL_DEL_UUID_RPL_TYPE_LEN -
                        sizeof(dirty_keys);
            msgsz = OSQLCOMM_OSQL_DEL_UUID_RPL_TYPE_LEN - sizeof(dirty_keys);
        }

        del_uuid_rpl.hd.type = send_dk ? OSQL_DELETE : OSQL_DELREC;
        comdb2uuidcpy(del_uuid_rpl.hd.uuid, uuid);
        del_uuid_rpl.dt.genid = genid;
        del_uuid_rpl.dt.dk = dirty_keys;

        if (!(p_buf = osqlcomm_del_uuid_rpl_type_put(&del_uuid_rpl, p_buf,
                                                     p_buf_end, send_dk))) {
            logmsg(LOGMSG_ERROR, "%s:%s returns NULL\n", __func__,
                    "osqlcomm_del_uuid_rpl_type_put");
            return -1;
        }
        type = osql_net_type_to_net_uuid_type(type);
    } else {
        osql_del_rpl_t del_rpl = {{0}};
        if (send_dk) {
            p_buf_end = p_buf + OSQLCOMM_OSQL_DEL_RPL_TYPE_LEN;
            msgsz = OSQLCOMM_OSQL_DEL_RPL_TYPE_LEN;
        } else {
            p_buf_end =
                p_buf + OSQLCOMM_OSQL_DEL_RPL_TYPE_LEN - sizeof(dirty_keys);
            msgsz = OSQLCOMM_OSQL_DEL_RPL_TYPE_LEN - sizeof(dirty_keys);
        }

        del_rpl.hd.type = send_dk ? OSQL_DELETE : OSQL_DELREC;
        del_rpl.hd.sid = rqid;
        del_rpl.dt.genid = genid;
        del_rpl.dt.dk = dirty_keys;

        if (!(p_buf = osqlcomm_del_rpl_type_put(&del_rpl, p_buf, p_buf_end,
                                                send_dk))) {
            logmsg(LOGMSG_ERROR, "%s:%s returns NULL\n", __func__,
                    "osqlcomm_del_rpl_type_put");
            return -1;
        }
    }

    if (gbl_enable_osql_logging) {
        unsigned long long lclgenid = bdb_genid_to_host_order(genid);
        uuidstr_t us;
        logmsg(LOGMSG_DEBUG, "[%llx %s] send %s %llx (%lld)\n", rqid,
               comdb2uuidstr(uuid, us), send_dk ? "OSQL_DELETE" : "OSQL_DELREC",
               lclgenid, lclgenid);
    }

    return offload_net_send(host, type, &buf, msgsz, 0, NULL, 0);
}

/**
 * Send SERIAL READ SET
 *
 */
int osql_send_serial(const char *host, unsigned long long rqid,
                     uuid_t uuid, CurRangeArr *arr, unsigned int file,
                     unsigned int offset, int type)
{
    int used_malloc = 0;
    uint8_t *buf = NULL;
    uint8_t *p_buf;
    uint8_t *p_buf_end;
    int i;
    int b_sz;
    int cr_sz = 0;
    CurRange *cr;

    if (check_master(host))
        return OSQL_SEND_ERROR_WRONGMASTER;

    if (arr) {
        for (i = 0; i < arr->size; i++) {
            cr = arr->ranges[i];
            if (cr->tbname) {
                cr_sz += sizeof(char) * (strlen(cr->tbname) + 1) + sizeof(int);
            }
            cr_sz += sizeof(cr->islocked);
            if (!cr->islocked) {
                assert(!cr->lflag || !cr->rflag);
                cr_sz += sizeof(cr->idxnum);
                cr_sz += sizeof(cr->lflag);
                if (!cr->lflag) {
                    cr_sz += sizeof(cr->lkeylen);
                    if (cr->lkey)
                        cr_sz += cr->lkeylen;
                }
                cr_sz += sizeof(cr->rflag);
                if (!cr->rflag) {
                    cr_sz += sizeof(cr->rkeylen);
                    if (cr->rkey)
                        cr_sz += cr->rkeylen;
                }
            }
        }
    }

    if (rqid == OSQL_RQID_USE_UUID)
        b_sz = sizeof(osql_serial_uuid_rpl_t);
    else
        b_sz = sizeof(osql_serial_rpl_t);

    b_sz += cr_sz;

    /* only use malloc if we have to */
    if (b_sz > 4096) {
        buf = malloc(b_sz);
        used_malloc = 1;
    } else {
        buf = alloca(b_sz);
    }
    /* frame output buffer */
    p_buf = buf;
    p_buf_end = (p_buf + b_sz);

    if (rqid == OSQL_RQID_USE_UUID) {
        osql_serial_uuid_rpl_t serial_rpl = {{0}};

        serial_rpl.hd.type =
            (type == NET_OSQL_SERIAL_RPL || 
             type == NET_OSQL_SERIAL_RPL_UUID) ? OSQL_SERIAL : OSQL_SELECTV;
        comdb2uuidcpy(serial_rpl.hd.uuid, uuid);
        serial_rpl.dt.buf_size = cr_sz;
        serial_rpl.dt.arr_size = (arr) ? arr->size : 0;
        serial_rpl.dt.file = file;

        serial_rpl.dt.offset = offset;
        serial_rpl.dt.buf_size = cr_sz;
        serial_rpl.dt.arr_size = (arr) ? arr->size : 0;
        serial_rpl.dt.file = file;
        serial_rpl.dt.offset = offset;

        if (gbl_enable_osql_logging) {
            uuidstr_t us;
            logmsg(LOGMSG_DEBUG, "[%s] send OSQL_SERIAL type=%d %d %d\n",
                   comdb2uuidstr(uuid, us), type, cr_sz, arr->size);
        }

        if (!(p_buf = osqlcomm_serial_uuid_rpl_put(&serial_rpl, p_buf,
                                                   p_buf_end))) {
            logmsg(LOGMSG_ERROR, "%s:%s returns NULL\n", __func__,
                    "osqlcomm_serial_rpl_put");
            if (used_malloc)
                free(buf);
            return -1;
        }

        if (arr) {
            p_buf = serial_readset_put(arr, cr_sz, p_buf, p_buf_end);
        }

    } else {
        osql_serial_rpl_t serial_rpl = {{0}};

        serial_rpl.hd.type =
            (type == NET_OSQL_SERIAL_RPL ||
             type == NET_OSQL_SERIAL_RPL_UUID) ? OSQL_SERIAL : OSQL_SELECTV;
        serial_rpl.hd.sid = rqid;
        serial_rpl.dt.buf_size = cr_sz;
        serial_rpl.dt.arr_size = (arr) ? arr->size : 0;
        serial_rpl.dt.file = file;
        serial_rpl.dt.offset = offset;

        if (gbl_enable_osql_logging) {
            logmsg(LOGMSG_DEBUG, "[%llu] send OSQL_SERIAL %d %d\n", rqid, cr_sz,
                   arr->size);
        }

#if 0
       printf("Sending rqid=%llu tmp=%llu\n", rqid, osql_log_time());
#endif

        if (!(p_buf = osqlcomm_serial_rpl_put(&serial_rpl, p_buf, p_buf_end))) {
            logmsg(LOGMSG_ERROR, "%s:%s returns NULL\n", __func__,
                    "osqlcomm_serial_rpl_put");
            if (used_malloc)
                free(buf);
            return -1;
        }

        if (arr) {
            p_buf = serial_readset_put(arr, cr_sz, p_buf, p_buf_end);
        }
    }

    return offload_net_send(host, type, buf, b_sz, 1, NULL, 0);
}

int type_to_uuid_type(int type)
{
    switch (type) {
    case NET_OSQL_SOCK_RPL:
        return NET_OSQL_SOCK_RPL_UUID;
    default:
        logmsg(LOGMSG_FATAL, "type_to_uuid_type: unhandled type %d\n", type);
        abort();
    }
}

/**
 * Send DONE or DONE_XERR op
 * It handles remote/local connectivity
 *
 */
int osql_send_commit(const char *host, uuid_t uuid, int nops,
                     struct errstat *xerr, int type,
                     struct client_query_stats *query_stats,
                     snap_uid_t *snap_info)
{
    osql_done_uuid_rpl_t rpl_ok = {{0}};
    osql_done_xerr_uuid_t rpl_xerr = {{0}};
    int b_sz;
    int used_malloc = 0;
    int snap_info_length = 0;
    uint8_t *buf = NULL;
    uint8_t *p_buf;
    uint8_t *p_buf_end;
    int rc = xerr->errval;

    /* Master does not read query_stats, since R5 maybe.  Do not send them
    unless we decide to fix it first */
    query_stats = NULL;

    type = osql_net_type_to_net_uuid_type(type);

    /* Always 'commit' to release starthrottle.  Failure if master has swung. */
    if (check_master(host))
        return OSQL_SEND_ERROR_WRONGMASTER;

    /* we're also sending stats - calculate the total buffer size */
    if (rc != SQLITE_OK) {
        b_sz = sizeof(rpl_xerr);
    } else {
        if (snap_info) {
            snap_info_length = sizeof(snap_uid_t);
        }

        if (!query_stats) {
            b_sz = sizeof(rpl_ok) + snap_info_length;
        } else {
            int qs_sz = offsetof(struct client_query_stats, path_stats);
            qs_sz += query_stats->n_components *
                     sizeof(struct client_query_path_component);
            b_sz = sizeof(osql_done_uuid_rpl_t) + snap_info_length + qs_sz;
        }
    }

    /* only use malloc if we have to */
    if (b_sz > 4096) {
        buf = malloc(b_sz);
        used_malloc = 1;
    } else {
        buf = alloca(b_sz);
    }
    bzero(buf, b_sz);

    /* frame output buffer */
    p_buf = buf;
    p_buf_end = (p_buf + b_sz);

    if (rc == SQLITE_OK) {
        if (snap_info) {
            rpl_ok.hd.type = OSQL_DONE_SNAP;
        } else {
            rpl_ok.hd.type = OSQL_DONE;
        }
        comdb2uuidcpy(rpl_ok.hd.uuid, uuid);
        rpl_ok.dt.rc = rc;
        /* hack to help old code interpret the results correctly
           convert SQLITE_OK to SQLITE_DONE
         */
        if (!rpl_ok.dt.rc)
            rpl_ok.dt.rc = SQLITE_DONE;
        rpl_ok.dt.nops = nops;

        uuidstr_t us;
        if (gbl_enable_osql_logging) {
            logmsg(LOGMSG_DEBUG, "[%s] send %s %d %d\n",
                   comdb2uuidstr(uuid, us), osql_reqtype_str(rpl_ok.hd.type),
                   rc, nops);
        }

#if DEBUG_REORDER
        DEBUGMSG("uuid=%s send %s rc = %d, nops = %d\n",
                 comdb2uuidstr(uuid, us), osql_reqtype_str(rpl_ok.hd.type), rc,
                 nops);
#endif

        if (!(p_buf = osqlcomm_done_uuid_rpl_put(&rpl_ok, p_buf, p_buf_end))) {
            logmsg(LOGMSG_ERROR, "%s:%s returns NULL\n", __func__,
                   "osqlcomm_done_uuid_rpl_put");
            if (used_malloc)
                free(buf);
            return -1;
        }

        if (snap_info) {
            p_buf = (uint8_t *)snap_uid_put(snap_info, p_buf, p_buf_end);
        }

        if (query_stats) {
            if (!(p_buf =
                      client_query_stats_put(query_stats, p_buf, p_buf_end))) {
                logmsg(LOGMSG_ERROR, "%s line %d:%s returns NULL\n", __func__,
                       __LINE__, "client_query_stats_put");
                if (used_malloc)
                    free(buf);
                return -1;
            }
        }
        rc = offload_net_send(host, type, buf, b_sz, 1, NULL, 0);

    } else {

        rpl_xerr.hd.type = OSQL_XERR;
        comdb2uuidcpy(rpl_xerr.hd.uuid, uuid);

        memcpy(&rpl_xerr.dt, xerr, sizeof(rpl_xerr.dt));

#if DEBUG_REORDER
        uuidstr_t us;
        DEBUGMSG("uuid=%s send %s rc = %d, nops = %d\n",
                 comdb2uuidstr(uuid, us), osql_reqtype_str(rpl_xerr.hd.type),
                 rc, nops);
#endif
        if (!osqlcomm_done_xerr_uuid_type_put(&rpl_xerr, p_buf, p_buf_end)) {
            logmsg(LOGMSG_ERROR, "%s:%s returns NULL\n", __func__,
                   "osqlcomm_done_xerr_type_put");
            if (used_malloc)
                free(buf);
            return -1;
        }
        rc = offload_net_send(host, type, buf, sizeof(rpl_xerr), 1, NULL, 0);
    }
    if (used_malloc)
        free(buf);

    return rc;
}

/**
 * Send decomission for osql net
 *
 */
int osql_process_message_decom(char *host)
{
    osql_comm_t *comm = get_thecomm();
    if (comm) {
        net_send_decom_all(comm->handle_sibling, host);
    }

    return 0;
}

/**
 * Constructs a reusable osql request
 *
 * This creates either a osql_req_t or a osql_req_uuid_t, as needed.
 *
 */
static void *osql_create_request(const char *sql, int sqlen, int type,
                                 unsigned long long rqid, uuid_t uuid,
                                 char *tzname, int *prqlen, int flags)
{
    int rqlen = 0;
    uint8_t *p_buf, *p_buf_end;
    osql_req_t req = {0};
    osql_uuid_req_t req_uuid = {0};
    void *ret;

    if (rqid == OSQL_RQID_USE_UUID) {
        rqlen = sizeof(osql_uuid_req_t) + sqlen;
    } else {
        rqlen = sizeof(osql_req_t) + sqlen;
    }

    if (rqid == OSQL_RQID_USE_UUID) {
        osql_uuid_req_t *r_uuid_ptr;

        r_uuid_ptr = (osql_uuid_req_t *)calloc(rqlen, 1);
        ret = r_uuid_ptr;

        if (!r_uuid_ptr) {
            logmsg(LOGMSG_ERROR, 
                    "create_sql: error malloc-ing for sql request, size %d\n",
                    rqlen);
            return NULL;
        }

        p_buf = (uint8_t *)r_uuid_ptr;
        p_buf_end = p_buf + rqlen;

        req_uuid.type = type;
        req_uuid.flags = flags;
        comdb2uuidcpy(req_uuid.uuid, uuid);
        req_uuid.rqlen = rqlen;
        req_uuid.sqlqlen = sqlen;

        p_buf = osqlcomm_req_uuid_type_put(&req_uuid, p_buf, p_buf_end);

        r_uuid_ptr->rqlen = rqlen;

        if (tzname)
            strncpy0(r_uuid_ptr->tzname, tzname, sizeof(r_uuid_ptr->tzname));
    } else {
        osql_req_t *r_ptr;

        r_ptr = (osql_req_t *)calloc(rqlen, 1);
        ret = r_ptr;

        if (!r_ptr) {
            logmsg(LOGMSG_ERROR, 
                    "create_sql: error malloc-ing for sql request, size %d\n",
                    rqlen);
            return NULL;
        }

        p_buf = (uint8_t *)r_ptr;
        p_buf_end = p_buf + rqlen;

        req.type = type;
        req.flags = flags;
        req.padding = 0;
        req.rqid = rqid;
        req.rqlen = rqlen;
        req.sqlqlen = sqlen;

        p_buf = osqlcomm_req_type_put(&req, p_buf, p_buf_end);
        r_ptr->rqlen = rqlen;

        if (tzname)
            strncpy0(r_ptr->tzname, tzname, sizeof(r_ptr->tzname));
    }

    p_buf = buf_no_net_put(sql, sqlen, p_buf, p_buf_end);

    *prqlen = rqlen;

    return ret;
}

/**
 * Change the rqid and to allow reusing the request
 *
 */
void osql_remap_request(osql_req_t *req, unsigned long long rqid)
{
    buf_put(&rqid, sizeof(rqid), (uint8_t *)&(req->rqid),
            (uint8_t *)&(req->rqid) + sizeof(long long));
}

/**
 * Retrieve the network-ordered rqid from this osql_req_t
 */

static long long osql_request_getrqid(osql_req_t *req)
{
    long long out_rqid = 0LL;
    buf_get(&out_rqid, sizeof(out_rqid), (uint8_t *)&req->rqid,
            (uint8_t *)&req->rqid + sizeof(long long));
    return out_rqid;
}

/**
 * Get request uuid (follows rqid if request supports it)
 */
static void osql_request_getuuid(osql_req_t *req, uuid_t uuid)
{
    comdb2uuid_clear(uuid);
}

/**
 * Sends a user command to offload net (used by "osqlnet")
 *
 */
void osql_net_cmd(char *line, int lline, int st, int op1)
{
    osql_comm_t *comm = get_thecomm();
    if (comm && comm->handle_sibling) {
        net_cmd(comm->handle_sibling, line, lline, st, op1);
    } else {
        logmsg(LOGMSG_WARN, "osql not ready yet\n");
    }
}

/**
 * Sends a sosql request to the master
 * Sql is the first update part of this transaction
 *
 */
int osql_comm_send_socksqlreq(const char *host, const char *sql, int sqlen,
                              unsigned long long rqid, uuid_t uuid,
                              char *tzname, int type, int flags)
{

    void *req = NULL;
    int reqlen = 0;
    int rc = 0;
    int net_type;

    stats[type].snd++;

    req = osql_create_request(sql, sqlen, type, rqid, uuid, tzname, &reqlen,
                              flags);
    if (!req) {
        stats[type].snd_failed++;
        return rc;
    }

    net_type = req2netreq(type);
    if (rqid == OSQL_RQID_USE_UUID) {
        if (net_type == NET_OSQL_SOCK_REQ)
            net_type = NET_OSQL_SOCK_REQ_UUID;
        if (net_type == NET_OSQL_RECOM_REQ)
            net_type = NET_OSQL_RECOM_REQ_UUID;
        else if (net_type == NET_OSQL_SNAPISOL_REQ)
            net_type = NET_OSQL_SNAPISOL_REQ_UUID;
        else if (net_type == NET_OSQL_SERIAL_REQ)
            net_type = NET_OSQL_SERIAL_REQ_UUID;
        else if (net_type < NET_OSQL_UUID_REQUEST_MIN ||
                 net_type > NET_OSQL_UUID_REQUEST_MAX) {
            logmsg(LOGMSG_FATAL, "unknown type %d\n", net_type);
            abort();
        }
    }

    rc = offload_net_send(host, net_type, req, reqlen, 1, NULL, 0);

    if (rc)
        stats[type].snd_failed++;

    free(req);

    return rc;
}

static int signal_spew = 0;
/**
 * Sends the result of block processor transaction commit
 * to the sql thread so that it can return the result to the
 * client
 *
 */
int osql_comm_signal_sqlthr_rc(const char *host, unsigned long long rqid,
                               uuid_t uuid, int nops, struct errstat *xerr,
                               snap_uid_t *snap, int rc)
{
    uuidstr_t us;
    int msglen = 0;
    int type;
    union {
        char a[OSQLCOMM_DONE_XERR_UUID_RPL_LEN];
        char b[OSQLCOMM_DONE_UUID_RPL_v2_LEN];
        char c[OSQLCOMM_DONE_XERR_RPL_LEN];
        char d[OSQLCOMM_DONE_RPL_LEN];
    } largest_message;
    uint8_t *buf = (uint8_t *)&largest_message;

    /* test if the sql thread was the one closing the request,
     * and if so, don't send anything back, request might be gone already anyway
     */
    if (xerr->errval == SQLITE_ABORT)
        return 0;

    /* if error, lets send the error string */
    if (host == gbl_myhostname) {
        /* local */
        return osql_chkboard_sqlsession_rc(rqid, uuid, nops, snap, xerr, (snap) ? &snap->effects : NULL, host);
    }

    /* remote */
    if (rc) {
        osql_done_xerr_uuid_t rpl_xerr = {{0}};
        msglen = OSQLCOMM_DONE_XERR_UUID_RPL_LEN;
        uint8_t *p_buf = buf;
        uint8_t *p_buf_end = buf + msglen;
        rpl_xerr.hd.type = OSQL_XERR;
        comdb2uuidcpy(rpl_xerr.hd.uuid, uuid);
        rpl_xerr.dt = *xerr;
        osqlcomm_done_xerr_uuid_type_put(&(rpl_xerr), p_buf, p_buf_end);
    } else {
        osql_done_uuid_rpl_t rpl_ok = {{0}};
        uint8_t *p_buf = buf;
        uint8_t *p_buf_end = buf + OSQLCOMM_DONE_UUID_RPL_v2_LEN;
        rpl_ok.hd.type = OSQL_DONE_WITH_EFFECTS;
        comdb2uuidcpy(rpl_ok.hd.uuid, uuid);
        rpl_ok.dt.rc = 0;
        rpl_ok.dt.nops = nops;
        if (snap) {
            rpl_ok.effects = snap->effects;
        }
        p_buf = osqlcomm_done_uuid_rpl_put(&(rpl_ok), p_buf, p_buf_end);

        msglen = OSQLCOMM_DONE_UUID_RPL_v1_LEN;

        /* Send query effects to the replicant. */
        p_buf = osqlcomm_query_effects_put(&(rpl_ok.effects), p_buf, p_buf_end);
        p_buf = osqlcomm_query_effects_put(&(rpl_ok.fk_effects), p_buf, p_buf_end);
        msglen = OSQLCOMM_DONE_UUID_RPL_v2_LEN;
    }
    type = osql_net_type_to_net_uuid_type(NET_OSQL_SIGNAL);
    if (signal_spew)
        logmsg(LOGMSG_DEBUG,
               "%s:%d master signaling %s uuid %s with rc=%d xerr=%d\n",
               __func__, __LINE__, host, comdb2uuidstr(uuid, us), rc,
               xerr->errval);
#if 0
  printf("Send %d rqid=%llu tmp=%llu\n",  NET_OSQL_SIGNAL, rqid, osql_log_time());
#endif
    /* nodrop: queue it even if the buffer to that node is full, rather than
     * retry; the seqnum waiter sends every handed-off reply, so one slow node
     * must not stall it */
    osql_comm_t *comm = get_thecomm();
    int irc = comm ? net_send_nodrop(comm->handle_sibling, host, type, buf, msglen, 1) : -1;
    if (irc) {
        irc = -1;
        logmsg(LOGMSG_ERROR, "%s: error sending done to %s!\n", __func__,
               host);
    }
    return irc;
}

/**
 * Report on the traffic noticed
 *
 */
static const char *reqtypes[OSQL_MAX_REQ] = {
    "invalid", "osql",      "sosql",      "recom",
    "serial",  "cost_osql", "cost_sosql", "snapisol"};

int osql_comm_quick_stat(void)
{
    int i = 0;

    for (i = 1; i < OSQL_MAX_REQ; i++) {
        logmsg(LOGMSG_USER, "%s snd(failed) %lu(%lu) rcv(failed, redundant) %lu(%lu,%lu)\n",
               reqtypes[i], stats[i].snd, stats[i].snd_failed, stats[i].rcv,
               stats[i].rcv_failed, stats[i].rcv_rdndt);
    }
    return 0;
}

int osql_comm_diffstat(struct reqlogger *statlogger, int *have_scon_header)
{
    static osql_stats_t last[OSQL_MAX_REQ], diff[OSQL_MAX_REQ];
    osql_stats_t now[OSQL_MAX_REQ];
    int rc = 0;

    for (int i = 0; i < OSQL_MAX_REQ; i++) {
        now[i].snd = stats[i].snd;
        now[i].snd_failed = stats[i].snd_failed;
        now[i].rcv = stats[i].rcv;
        now[i].rcv_failed = stats[i].rcv_failed;
        now[i].rcv_rdndt = stats[i].rcv_rdndt;

        diff[i].snd = now[i].snd - last[i].snd;
        diff[i].snd_failed = now[i].snd_failed - last[i].snd_failed;
        diff[i].rcv = now[i].rcv - last[i].rcv;
        diff[i].rcv_failed = now[i].rcv_failed - last[i].rcv_failed;
        diff[i].rcv_rdndt = now[i].rcv_rdndt - last[i].rcv_rdndt;

        last[i].snd = now[i].snd;
        last[i].snd_failed = now[i].snd_failed;
        last[i].rcv = now[i].rcv;
        last[i].rcv_failed = now[i].rcv_failed;
        last[i].rcv_rdndt = now[i].rcv_rdndt;

        if (diff[i].snd || diff[i].snd_failed || diff[i].rcv ||
            diff[i].rcv_failed || diff[i].rcv_rdndt) {
            if (statlogger) {
                reqlog_logf(statlogger, REQL_INFO,
                            "sqlwrops %s snd %ld snd_failed %ld rcv %ld "
                            "rcv_failed %ld rcv_redundant %ld\n",
                            reqtypes[i], diff[i].snd, diff[i].snd_failed,
                            diff[i].rcv, diff[i].rcv_failed, diff[i].rcv_rdndt);
            } else {
                if (!*have_scon_header) {
                    logmsg(LOGMSG_USER, "diff");
                    *have_scon_header = 1;
                }

                logmsg(LOGMSG_USER, " sqlwrops %s", reqtypes[i]);
                if (diff[i].snd)
                    logmsg(LOGMSG_USER, " snd %ld", diff[i].snd);
                if (diff[i].snd_failed)
                    logmsg(LOGMSG_USER, " snd_failed %ld", diff[i].snd_failed);
                if (diff[i].rcv)
                    logmsg(LOGMSG_USER, " rcv %ld", diff[i].rcv);
                if (diff[i].rcv_failed)
                    logmsg(LOGMSG_USER, " rcv %ld", diff[i].rcv_failed);
                if (diff[i].rcv_rdndt)
                    logmsg(LOGMSG_USER, " rcv_redundant %ld", diff[i].rcv_rdndt);
                rc = 1;
            }
        }
    }
    return rc;
}

/****************************** INTERNALS *************************************/

static void net_startthread_rtn(void *arg)
{
    bdb_thread_event((bdb_state_type *)arg, BDBTHR_EVENT_START);
}

static void net_stopthread_rtn(void *arg)
{
    bdb_thread_event((bdb_state_type *)arg, BDBTHR_EVENT_DONE);
}

static void net_osql_master_check(void *hndl, void *uptr, char *fromhost,
                                  struct interned_string *frominterned,
                                  int usertype, void *dtap, int dtalen,
                                  uint8_t is_tcp)
{
    uint8_t *p_buf = dtap;
    uint8_t *p_buf_end = p_buf + dtalen;
    osql_poke_t poke = {0};
    osql_poke_uuid_t pokeuuid;
    int found = 0;
    int rc = 0;

    uuid_t uuid;
    unsigned long long rqid = OSQL_RQID_USE_UUID;
    int reply_type;

    comdb2uuid_clear(uuid);

    if (db_is_exiting()) {
        /* don't do anything, we're going down */
        return;
    }

    if (osql_nettype_is_uuid(usertype)) {
        if (!osqlcomm_poke_uuid_type_get(&pokeuuid, p_buf, p_buf_end)) {
            logmsg(LOGMSG_ERROR, "%s: can't unpack %d request\n", __func__,
                    usertype);
            return;
        }
        comdb2uuidcpy(uuid, pokeuuid.uuid);
    } else {
        if (!(osqlcomm_poke_type_get(&poke, p_buf, p_buf_end))) {
            logmsg(LOGMSG_ERROR, "%s: can't unpack %d request\n", __func__,
                    usertype);
            return;
        }
        rqid = poke.rqid;
    }

    int rows_affected = -1;
    found = osql_repository_session_exists(rqid, uuid, &rows_affected);

    if (found) {
        uint8_t buf[OSQLCOMM_EXISTS_RPL_TYPE_LEN];
        uint8_t bufuuid[OSQLCOMM_EXISTS_UUID_RPL_TYPE_LEN];
        uint8_t *p_buf;

        if (rqid == OSQL_RQID_USE_UUID) {
            p_buf = bufuuid;
            p_buf_end = p_buf + OSQLCOMM_EXISTS_UUID_RPL_TYPE_LEN;
            osql_exists_uuid_rpl_t rpl = {{0}};

            rpl.hd.type = OSQL_EXISTS;
            comdb2uuidcpy(rpl.hd.uuid, uuid);
            rpl.dt.status = rows_affected;
            rpl.dt.timestamp = comdb2_time_epoch();

            if (!osqlcomm_exists_uuid_rpl_type_put(&rpl, p_buf, p_buf_end))
                abort();
            reply_type = NET_OSQL_MASTER_CHECKED_UUID;

            if ((rc = offload_net_send(fromhost, reply_type, bufuuid,
                                       sizeof(bufuuid), 1, NULL, 0))) {
                logmsg(LOGMSG_ERROR, "%s: error writting record to master in "
                                "offload mode rc=%d!\n",
                        __func__, rc);
            }
        } else {
            p_buf = buf;
            p_buf_end = p_buf + OSQLCOMM_EXISTS_RPL_TYPE_LEN;

            /* send a done with an error, lost request */
            osql_exists_rpl_t rpl = {{0}};

            rpl.hd.type = OSQL_EXISTS;
            rpl.hd.sid = rqid;
            rpl.dt.status = rows_affected;
            rpl.dt.timestamp = comdb2_time_epoch();

            if (!osqlcomm_exists_rpl_type_put(&rpl, p_buf, p_buf_end))
                abort();

            reply_type = NET_OSQL_MASTER_CHECKED;

            if ((rc = offload_net_send(fromhost, reply_type, buf, sizeof(buf),
                                       1, NULL, 0))) {
                logmsg(LOGMSG_ERROR, "%s: error writting record to master in "
                                "offload mode rc=%d!\n",
                        __func__, rc);
            }
        }

    } else {
        uuidstr_t us;
        logmsg(LOGMSG_ERROR,
               "Missing SORESE sql session %llx %s on %s from %d\n", poke.rqid,
               comdb2uuidstr(uuid, us), gbl_myhostname, poke.from);
    }
}

static void net_osql_master_checked(void *hndl, void *uptr, char *fromhost,
                                    struct interned_string *frominterned,
                                    int usertype, void *dtap, int dtalen,
                                    uint8_t is_tcp)
{
    uint8_t *p_buf = dtap;
    uint8_t *p_buf_end = p_buf + dtalen;
    int rc = 0;
    unsigned long long rqid = OSQL_RQID_USE_UUID;
    uuid_t uuid;
    uuidstr_t us;
    int status, timestamp;

    comdb2uuid_clear(uuid);

    if (db_is_exiting()) {
        /* don't do anything, we're going down */
        return;
    }

    if (osql_nettype_is_uuid(usertype)) {
        osql_exists_uuid_rpl_t rpluuid;
        if (!(osqlcomm_exists_uuid_rpl_type_get(&rpluuid, p_buf, p_buf_end))) {
            logmsg(LOGMSG_ERROR, "%s: invalid data length\n", __func__);
            return;
        }
        comdb2uuidcpy(uuid, rpluuid.hd.uuid);
        status = rpluuid.dt.status;
        timestamp = rpluuid.dt.timestamp;
    } else {
        osql_exists_rpl_t rpl;
        if (!(osqlcomm_exists_rpl_type_get(&rpl, p_buf, p_buf_end))) {
            logmsg(LOGMSG_ERROR, "%s: invalid data length\n", __func__);
            return;
        }
        rqid = rpl.hd.sid;
        status = rpl.dt.status;
        timestamp = rpl.dt.timestamp;
    }

    /* update the status of the sorese session */
    rc = osql_checkboard_update_status(rqid, uuid, status, timestamp);
    if (rc) {
        logmsg(LOGMSG_ERROR,
               "%s: failed to update status for rqid %llu %s rc=%d\n", __func__,
               rqid, comdb2uuidstr(uuid, us), rc);
    }
}

/* terminate node */
static int net_osql_nodedwn(netinfo_type *netinfo_ptr, struct interned_string *host)
{

    int rc = 0;

    /* this is mainly for master, but we might not be a master anymore at
       this point */
    rc = osql_repository_terminatenode(host->str);

    /* if only offload net drops, we might lose packets from connection but
       code will not be triggered to informed the sorese sessions that
       socket was dropped; call that here */
    osql_checkboard_check_down_nodes(host->str);

    return rc;
}

/* if the current node is marked down, master being,
   it will ship mastership to another node
   Here we cancell the pending requests and ask the
   client to resubmit
 */
static void signal_rtoff(void)
{

    if (g_osql_ready && thedb->master == gbl_myhostname) {
        logmsg(LOGMSG_INFO, "%s: canceling pending blocksql transactions\n", __func__);
        osql_repository_cancelall();
    }
}

/* this function routes the packet in the case of local communication
   include in this function only "usertype"-s that can have a tail
 */
#include <fsnapf.h>
int net_local_route_packet_tail(int usertype, void *data, int datalen, void *tail, int taillen)
{
    switch (usertype) {
    case NET_OSQL_SOCK_REQ:
    case NET_OSQL_SOCK_REQ_COST:
    case NET_OSQL_SOCK_REQ_UUID:
    case NET_OSQL_SOCK_REQ_COST_UUID:
        net_sosql_req(NULL, NULL, gbl_myhostname, gbl_myhostname_interned, usertype, data, datalen, 0);
        break;
    case NET_OSQL_RECOM_REQ:
    case NET_OSQL_RECOM_REQ_UUID:
        net_recom_req(NULL, NULL, gbl_myhostname, gbl_myhostname_interned, usertype, data, datalen, 0);
        break;
    case NET_OSQL_SNAPISOL_REQ:
    case NET_OSQL_SNAPISOL_REQ_UUID:
        net_snapisol_req(NULL, NULL, gbl_myhostname, gbl_myhostname_interned, usertype, data, datalen,
                         0);
        break;
    case NET_OSQL_SERIAL_REQ:
    case NET_OSQL_SERIAL_REQ_UUID:
        net_serial_req(NULL, NULL, gbl_myhostname, gbl_myhostname_interned, usertype, data, datalen, 0);
        break;
    case NET_BLOCK_REQ:
        net_block_req(NULL, NULL, 0, 0, usertype, data, datalen, 0);
        break;
    case NET_BLOCK_REPLY:
        net_block_reply(NULL, NULL, 0, 0, usertype, data, datalen, 0);
        break;
    case NET_OSQL_SOCK_RPL:
    case NET_OSQL_RECOM_RPL:
    case NET_OSQL_SNAPISOL_RPL:
    case NET_OSQL_SERIAL_RPL:
    case NET_OSQL_SOCK_RPL_UUID:
    case NET_OSQL_RECOM_RPL_UUID:
    case NET_OSQL_SNAPISOL_RPL_UUID:
    case NET_OSQL_SERIAL_RPL_UUID:
        return net_osql_rpl_tail(NULL, NULL, gbl_myhostname, usertype, data,
                                 datalen, tail, taillen);
    default:
        logmsg(LOGMSG_ERROR, "%s: unknown packet type routed locally, %d\n",
                __func__, usertype);
        return -1;
    }
    return 0;
}

int osql_comm_check_bdb_lock(const char *func, int line)
{
    int rc = 0;
    int start;
    int end;

    /* check here if we need to wait for the lock, so we don't prevent this from
     * happening */
    start = time(NULL);
    struct sql_thread *thd = pthread_getspecific(query_info_key);
    if (!thd)
        return 0;

    rc = clnt_check_bdb_lock_desired(thd->clnt);
    if (rc) {
        logmsg(LOGMSG_ERROR, "%s recover_deadlock returned %d\n", __func__, rc);
        rc = -1;
    }
    if ((end = time(NULL)) - start > 2) {
        logmsg(LOGMSG_DEBUG, "%s line %d: %s took %d seconds\n", func, line,
               __func__, end - start);
    }
    return rc;
}

static int offload_socket_send(COMDB2BUF *sb, int usertype, void *data, int datalen,
                               int nodelay, void *tail, int tailen)
{
    int rc;

    rc = cdb2buf_fwrite((char *)data, 1, datalen, sb);
    if (rc != datalen) {
        logmsg(LOGMSG_ERROR, "%s: failed to packet rc=%d\n", __func__, rc);
        return -1;
    }

    if (tail && tailen > 0) {
        rc = cdb2buf_fwrite((char *)tail, 1, tailen, sb);
        if (rc != tailen) {
            logmsg(LOGMSG_ERROR, "%s: failed to write packet tail rc=%d\n",
                   __func__, rc);
            return -1;
        }
    }

    return 0;
}

static int net_osql_rpl(void *hndl, void *uptr, char *fromnode, struct interned_string *frominterned,
                        int usertype, void *dtap, int dtalen, uint8_t is_tcp)
{
    int found = 0;
    int rc = 0;
    uuid_t uuid;
    int type = 0;
    uint8_t *p_buf = (uint8_t *)dtap;
    uint8_t *p_buf_end = (p_buf + dtalen);

    stats[netrpl2req(usertype)].rcv++;

    osql_uuid_rpl_t p_osql_uuid_rpl;
    if (!(p_buf = (uint8_t *)osqlcomm_uuid_rpl_type_get(
                    &p_osql_uuid_rpl, p_buf, p_buf_end))) {
        logmsg(LOGMSG_ERROR, "%s:%s returns NULL\n", __func__,
               "osqlcomm_uuid_rpl_type_get");
        rc = -1;
    } else {
        comdb2uuidcpy(uuid, p_osql_uuid_rpl.uuid);
        type = p_osql_uuid_rpl.type;
        rc = osql_sess_rcvop(uuid, type, dtap, dtalen, &found);
    }

#ifdef TEST_OSQL
    fprintf(stdout, "%s: calling sorese_rcvrpl type=%d sid=%llu\n", __func__,
            netrpl2req(usertype), ((osql_rpl_t *)dtap)->sid);
#endif

    if (rc)
        stats[netrpl2req(usertype)].rcv_failed++;
    if (!found)
        stats[netrpl2req(usertype)].rcv_rdndt++;

    return rc;
}

static int check_master(const char *host)
{
    char *master = thedb->master;

    if (host != master) {
        logmsg(LOGMSG_INFO, "%s: master swinged from %s to %s!\n", __func__,
               host, master);
        return -1;
    }

    return 0;
}

/* since net_send already serializes the tail,
   this is needed only when routing local packets
   we need to "serialize" the tail as well, therefore the need for duplicate */
static int net_osql_rpl_tail(void *hndl, void *uptr, char *fromhost,
                             int usertype, void *dtap, int dtalen, void *tail,
                             int tailen)
{
    void *dup;

    if (tail && tailen > 0) {
        if (dtalen + tailen > gbl_blob_sz_thresh_bytes)
            dup = comdb2_bmalloc(blobmem, dtalen + tailen);
        else
            dup = malloc(dtalen + tailen);

        if (!dup) {
            logmsg(
                LOGMSG_FATAL,
                "%s: master running out of memory! unable to alloc %d bytes\n",
                __func__, dtalen + tailen);
            abort(); /* rc = NET_SEND_FAIL_MALLOC_FAIL;*/
        }
        memmove(dup, dtap, dtalen);
        memmove((char *)dup + dtalen, tail, tailen);
    } else {
        dup = dtap;
    }

    int rc = net_osql_rpl(hndl, uptr, fromhost, NULL, usertype, dup,
                      dtalen + tailen, 0);

    if (dup != dtap)
        free(dup);

    return rc;
}

static void net_sosql_req(void *hndl, void *uptr, char *fromhost, struct interned_string *frominterned,
                          int usertype, void *dtap, int dtalen, uint8_t is_tcp)
{

    int rc = 0;
    int type;

    stats[OSQL_SOCK_REQ].rcv++;

#ifdef TEST_BLOCKSOCK
    fprintf(stdout, "%s: calling sorese_rcvreq %d\n", __func__,
            osql_request_getrqid((osql_req_t *)dtap));
#endif

#if 0
    printf( "NET REQ rqid=%llu tmp=%llu\n", ((osql_req_t*)dtap)->rqid, osql_log_time());
#endif

    if (usertype == NET_OSQL_SOCK_REQ_COST)
        type = OSQL_SOCK_REQ_COST;
    else
        type = OSQL_SOCK_REQ;

    /* we handle this inline;
       once we are done, the queue is ready for this fromnode:rqid session so
       reader thread is free to receive rows from replicant even if blockproc is
       not yet up for us */
    if ((rc = sorese_rcvreq(fromhost, dtap, dtalen, type, usertype))) {
        static int once = 0;
        if (!once) {
            logmsg(LOGMSG_ERROR, "%s:unable to receive request rc=%d\n", __func__,
                    rc);
            once = 1;
        }
        stats[OSQL_SOCK_REQ].rcv_failed++;
    }
}

static void net_recom_req(void *hndl, void *uptr, char *fromhost, 
                          struct interned_string *frominterned, int usertype,
                          void *dtap, int dtalen, uint8_t is_tcp)
{

    int rc = 0;

    stats[OSQL_RECOM_REQ].rcv++;

#ifdef TEST_RECOM
    fprintf(stdout, "%s: calling recom_rcvreq %d\n", __func__,
            osql_request_getrqid((osql_req_t *)dtap));
#endif

    /* we handle this inline;
       once we are done, the queue is ready for this fromhost:rqid session so
       reader thread is free to receive rows from replicant even if blockproc is
       not yet up for us */
    rc = sorese_rcvreq(fromhost, dtap, dtalen, OSQL_RECOM_REQ, usertype);

    if (rc)
        stats[OSQL_RECOM_REQ].rcv_failed++;
}

static void net_snapisol_req(void *hndl, void *uptr, char *fromhost,
                             struct interned_string *frominterned,
                             int usertype, void *dtap, int dtalen,
                             uint8_t is_tcp)
{

    int rc = 0;

    stats[OSQL_SNAPISOL_REQ].rcv++;

#ifdef TEST_SERIAL
    fprintf(stdout, "%s: calling serial_rcvreq %d\n", __func__,
            osql_request_getrqid((osql_req_t *)dtap));
#endif

    /* we handle this inline;
       once we are done, the queue is ready for this fromnode:rqid session so
       reader thread is free to receive rows from replicant even if blockproc is
       not yet up for us */
    rc = sorese_rcvreq(fromhost, dtap, dtalen, OSQL_SNAPISOL_REQ, usertype);

    if (rc)
        stats[OSQL_SNAPISOL_REQ].rcv_failed++;
}

static void net_serial_req(void *hndl, void *uptr, char *fromhost,
                           struct interned_string *fromintern, int usertype,
                           void *dtap, int dtalen, uint8_t is_tcp)
{

    int rc = 0;

    stats[OSQL_SERIAL_REQ].rcv++;

#ifdef TEST_SERIAL
    fprintf(stdout, "%s: calling serial_rcvreq %d\n", __func__,
            osql_request_getrqid((osql_req_t *)dtap));
#endif

    /* we handle this inline;
       once we are done, the queue is ready for this fromnode:rqid session so
       reader thread is free to receive rows from replicant even if blockproc is
       not yet up for us */
    rc = sorese_rcvreq(fromhost, dtap, dtalen, OSQL_SERIAL_REQ, usertype);

    if (rc)
        stats[OSQL_SERIAL_REQ].rcv_failed++;
}

/**************************** this belongs between comm and blockproc/ put it
 * here *****/

static int conv_rc_sql2blkop(struct ireq *iq, int step, int ixnum, int rc,
                             struct block_err *err, const char *tablename,
                             int idxerr)
{
    int ret = 0;
    /* TODO: maybe we want a more explicit error code ! */
    switch (rc) {
    case 0:
    case SQLITE_DONE:
        ret = RC_OK;
        break;

    case SQLITE_CONSTRAINT:
        reqerrstr(iq, COMDB2_DEL_RC_VFY_CSTRT, "constraints violation");
        ret = ERR_CONVERT_DTA;
        break;

    case SQLITE_DEADLOCK:
        /* hopefully this will retry the blockop */

        ret = RC_INTERNAL_RETRY;
        break;

    case ERR_NO_SUCH_TABLE:
        reqerrstr(iq, COMDB2_CSTRT_RC_INVL_TBL, "no such table \"%s\"",
                  tablename);
        ret = rc;
        break;

    case SQLITE_TOOBIG:
        reqerrstr(iq, COMDB2_BLK_RC_NB_REQS, "transaction too big");
        ret = ERR_TRAN_TOO_BIG;
        break;

    case ERR_SQL_PREP:
        reqerrstr(iq, ERR_SQL_PREPARE, "sql query syntax error");
        ret = ERR_SQL_PREPARE;
        break;

    case OSQL_FAILDISPATCH:
    case OSQL_TOOEARLY:
        ret = rc;
        break;

    case RC_TRAN_CLIENT_RETRY:
        reqerrstr(iq, COMDB2_BLK_RC_FAIL_COMMIT,
                  "block processor stopped rc = %d", rc);
        ret = rc;
        break;

    case ERR_CONVERT_DTA:
        reqerrstr(iq, COMDB2_ADD_RC_CNVT_DTA,
                  "block %d, error converting field index %d", step, idxerr);
        ret = rc;
        break;

    case ERR_BADREQ:
        /* A malformed osql packet. The caller describes the specific problem
           through reqerrstr() before it calls us. */
        ret = rc;
        break;

    default:
        reqerrstr(iq, COMDB2_BLK_RC_FAIL_COMMIT,
                  "generic internal exception rc = %d", rc);
        ret = ERR_INTERNAL;
        break;
    }

    if (ret && err) {
        err->blockop_num = step;
        err->errcode = ret;
        err->ixnum = ixnum;
    }
    return ret;
}

static inline int is_write_request(int type)
{
    switch (type) {
    case OSQL_DBQ_CONSUME:
    case OSQL_DELREC:
    case OSQL_DELETE:
    case OSQL_UPDSTAT:
    case OSQL_INSREC:
    case OSQL_INSERT:
    case OSQL_UPDREC:
    case OSQL_UPDATE:
        return 1;
    default:
        return 0;
    }
}

void free_cached_idx(uint8_t **cached_idx);

int dbtable_get_highest_genid(struct dbtable *table, unsigned long long *genids)
{
    int rc;
    void *rec;
    int i;
    int orglen = MAXLRL;
    int bdberr;

    rec = alloca(orglen);

    /* get max genid for each stripe */
    for (i = 0; i < table->dtastripe; ++i) {
        uint8_t ver;
        int dtalen = orglen;

        rc = bdb_find_newest_genid(table->handle, NULL, i, rec, &dtalen, dtalen, &genids[i], &ver, &bdberr);
        if (rc == IX_FND)
            logmsg(LOGMSG_INFO, "%s: LOOKING FOR %s STRIPE %d found genid %llx (%lld)\n", __func__, table->tablename, i,
                   genids[i], genids[i]);
        else if (rc == 1) {
            /* nothing in this stripe: say so explicitly rather than relying on
             * the caller having zeroed the array
             */
            genids[i] = 0ULL;
            logmsg(LOGMSG_INFO, "%s: LOOKING FOR %s STRIPE %d empty stripe, genid will be 0\n", __func__,
                   table->tablename, i);
        } else if (rc < 0 || bdberr != BDBERR_NOERROR) {
            return -1;
        }
    }
    return 0;
}

int gbl_disable_tpsc_tblvers = 0;
static int start_schema_change_tran_wrapper(const char *tblname,
                                            timepart_view_t **pview,
                                            timepart_sc_arg_t *arg)
{
    struct schema_change_type *sc = arg->s;
    struct ireq *iq = sc->iq;
    struct errstat err = {0};
    int rc;

    /* we need to use the actual table name here; it might match partition name
     */
    struct dbtable *db = get_dbtable_by_name(tblname);
    if (db) {
        strncpy0(sc->tablename, db->tablename, sizeof(sc->tablename));
    } else {
        strncpy0(sc->tablename, tblname, sizeof(sc->tablename));
    }

    if (gbl_disable_tpsc_tblvers) {
        sc->fix_tp_badvers = 1;
    }

    if (((sc->partition.type == PARTITION_ADD_TIMED || sc->partition.type == PARTITION_ADD_TIMED_RETRO ||
          sc->partition.type == PARTITION_ADD_MANUAL) &&
         (arg->pos & FIRST_SHARD)) ||
        (sc->partition.type == PARTITION_REMOVE && (arg->pos & LAST_SHARD))) {
        sc->publish = partition_publish;
        sc->unpublish = partition_unpublish;
    }

    /**
     * if view is provided, this is part of a shard walk;
     * release views lock here since sc can take awhile
     * NOTE: creating a new partition will have arg->part_name == NULL;
     *
     */
    if (arg->lockless)
        views_unlock();

    if (arg->retros) {
        /* the retros keep the current shard as the last one
         * each earlier shard is shifted left by 1, matching limits
         */
        if (arg->indx > 0)
            arg->retros->ss[arg->indx - 1] = sc;
        else
            arg->retros->ss[arg->retros->n - 1] = sc;
    }

    rc = start_schema_change_tran(iq, sc->tran);

    /* user suspended sc */
    if (rc != SC_OK || sc->preempted == SC_ACTION_RESUME || sc->kind == SC_ALTERTABLE_PENDING) {
        /* Use iq->sc, not the local sc: if start_schema_change_tran() freed the
         * schema change it also cleared iq->sc, leaving sc dangling, and there
         * is nothing to link since nothing was ever registered.  It may also
         * have swapped in a different sc (preempt/resume adopt), in which case
         * sc is stale too.  See the contract on start_schema_change_tran().
         */
        if (iq->sc && iq->sc->nothrevent) {
            /* we need to link the sc into sc_pending so that backout
             * picks it up
             */
            iq->sc->sc_next = iq->sc_pending;
            iq->sc_pending = iq->sc;
        }
        iq->sc = NULL;
        /* mark scdone so that cleanup removes llmeta */
        if (rc != SC_OK) {
            if (rc != SC_MASTER_DOWNGRADE)
                iq->osql_flags |= OSQL_FLAGS_SCDONE;
            else {
                /* potential downgrade during the last shard processing */
                iq->osql_flags &= ~OSQL_FLAGS_SCDONE;
            }
        }
    } else {
        iq->sc->sc_next = iq->sc_pending;
        iq->sc_pending = iq->sc;
        if (!arg->clonelast && (arg->pos & LAST_SHARD)) {
            /* last shard was done */
            iq->osql_flags |= OSQL_FLAGS_SCDONE;
        } else {
            struct schema_change_type *new_sc = clone_schemachange_type(sc);

            /* fields not cloned */
            new_sc->iq = sc->iq;
            new_sc->tran = sc->tran;

            /* update the new sc */
            arg->s = new_sc;
            iq->sc = new_sc;
        }
    }

    if (!rc && sc->kind == SC_ADDTABLE && sc->partition.type == PARTITION_ADD_TIMED_RETRO) {
        /* as we will start moving data from exiting table to new shards,
         * we need to add .new tags for the new shards to support live updates
         */
        rc = populate_db_with_alt_schema(thedb, sc->newdb, sc->newcsc2, &err);
        if (rc) {
            logmsg(LOGMSG_ERROR, "%s: populate_db_with_alt_schema failed with rc %d %s\n", __func__, rc, err.errstr);
            sc_errf(sc, "%s: populate_db_with_alt_schema failed with rc %d %s\n", __func__, rc, err.errstr);
            return VIEW_ERR_SC;
        }

        /* we also need to retrieve the highest genid */
        if (arg->indx > 0) {
            rc = dbtable_get_highest_genid(sc->newdb, arg->retros->cs[arg->indx - 1].resume_genids);
            if (rc) {
                sc_errf(sc, "%s: failed to find newest genid for shard %s\n", __func__, sc->tablename);
                return VIEW_ERR_SC;
            }
        }
    }

    if (arg->lockless) {
        *pview = timepart_reaquire_view(arg->part_name);
        if (!*pview) {
            logmsg(LOGMSG_ERROR, "%s view %s dropped while processing\n",
                   __func__, arg->part_name);
            return VIEW_ERR_SC;
        }
    }

    return rc;
}

/* rc is the result of this schema change's async phase: SC_OK/0 on success,
 * an error code otherwise.  On error, status->xerr is populated (unless
 * already set) so that whoever waits on this status - bplog_schemachange_run's
 * caller, or resume_sc_multiddl_txn_finalize_thd - can tell the failure
 * happened and report or act on it, instead of silently treating it as done.
 * Only status->tablename is used for the message, never sc/iq->sc: by the
 * time an error is known here, start_schema_change_tran() may already have
 * freed the sc. */
static void _signal_sc_done(schema_change_status *status, int rc)
{
    Pthread_mutex_lock(&status->mtx);
    if (rc && !status->xerr.errval) {
        errstat_set_rcstrf(&status->xerr, rc, "schema change failed for table %s rc %d", status->tablename, rc);
    }
    status->async_done = 1;
    Pthread_cond_signal(&status->cond);
    Pthread_mutex_unlock(&status->mtx);
}

/* Release a schema change that failed inside start_schema_change_tran() and is
 * not being linked into iq->sc_pending.
 *
 * A surviving sc still holds the running mark sc_set_running() took.  Only an
 * inline (nothrevent) schema change can report an error with the sc still
 * alive - the async path hands the sc to its own thread and always returns 0 -
 * and nothing releases that mark for an sc that never reached iq->sc_pending,
 * which is the only list osql_clear_sc_running() and
 * osql_scdone_abort_callback() walk.  Leaking it leaves the table reported as
 * "schema change running" until the db is bounced, and makes the next
 * downgrade abort in sc_assert_clear().
 *
 * The mark and the object are all that is left to clean: by the time we get
 * here do_ddl() has already called mark_schemachange_over_tran() - which also
 * drops the sc seed and the start LSN - and recorded BDB_SC_ABORTED, while
 * do_alter_table() / add_table_to_environment() have undone their temp btree,
 * tags and live-sc fields on the way out.
 *
 * A freed sc leaves iq->sc NULL and has nothing to release; see the ownership
 * contract on start_schema_change_tran().
 */
static void _release_failed_sc(struct ireq *iq)
{
    struct schema_change_type *sc = iq->sc;

    if (!sc)
        return;

    if (sc->set_running)
        sc_set_running(iq, sc, sc->tablename, 0, NULL, 0, __func__, __LINE__);

    free_schema_change_type(sc);
    iq->sc = NULL;
}

static int _process_single_table_sc(struct ireq *iq)
{
    int rc;
    schema_change_status *status = iq->sc->status;

    /* schema change for a regular table */
    rc = start_schema_change_tran(iq, NULL);
    if (rc != SC_OK || iq->sc->preempted == SC_ACTION_RESUME || iq->sc->kind == SC_ALTERTABLE_PENDING) {
        /* Only a genuine failure releases the sc.  A detached one
         * (preempt/pending) returns SC_OK and is owned by the ongoing-alter
         * machinery, which finalizes it later - releasing it here would pull
         * it out from under that. */
        if (rc != SC_OK)
            _release_failed_sc(iq);
        iq->sc = NULL;
        /* mark scdone so that cleanup removes llmeta */
        if (rc != SC_OK && rc != SC_MASTER_DOWNGRADE) {
            iq->osql_flags |= OSQL_FLAGS_SCDONE;
        }
    } else {
        iq->sc->sc_next = iq->sc_pending;
        iq->sc_pending = iq->sc;
        iq->osql_flags |= OSQL_FLAGS_SCDONE;
    }
    /* status is owned by iq->scs_status, not by the sc, so it stays valid even
     * though the sc may have just been released above */
    _signal_sc_done(status, rc);
    return rc;
}

/* iq->sc, iq->sc_seed and iq->usedb are single-slot, so an ireq can only carry
 * one schema change at a time; when a transaction has several and a resumed
 * merge runs in its own thread, sc_pending_mtx is what keeps them from
 * overlapping.  A transaction with a single schema change has exactly one
 * writer, so the mutex is pure overhead there - skip it, but prove the claim
 * while asserts are compiled in: if anyone else were running against this ireq
 * the trylock would fail. */
static void sc_pending_lock(struct ireq *iq)
{
    if (iq->sc_shared) {
        Pthread_mutex_lock(&iq->sc_pending_mtx);
        return;
    }
#ifndef NDEBUG
    int trylock_rc = pthread_mutex_trylock(&iq->sc_pending_mtx);
    assert(trylock_rc == 0 && "unshared ireq has a concurrent schema change");
    Pthread_mutex_unlock(&iq->sc_pending_mtx);
#endif
}

static void sc_pending_unlock(struct ireq *iq)
{
    if (iq->sc_shared)
        Pthread_mutex_unlock(&iq->sc_pending_mtx);
}

static int start_schema_change_tran_wrapper_merge(const char *tblname,
                                                  timepart_view_t **pview,
                                                  timepart_sc_arg_t *arg)
{
    struct schema_change_type *sc = arg->s;
    struct ireq *iq = sc->iq;
    int rc;

    /* first shard drops partition also */
    if (arg->pos & LAST_SHARD) {
        sc->publish = partition_publish;
        sc->unpublish = partition_unpublish;
    }

    struct schema_change_type *alter_sc = clone_schemachange_type(sc);

    alter_sc->newdb_borrowed = 1; 
    /* new target */
    strncpy0(alter_sc->tablename, tblname, sizeof(sc->tablename));
    /*alter_sc->usedbtablevers = sc->partition.u.mergetable.version;*/
    alter_sc->kind = SC_ALTERTABLE;
    /* use the created file as target */
    alter_sc->newdb = sc->newdb;
    /* it converts into sc's replacement, as sc decided */
    alter_sc->sc_skip_commit_map = sc->sc_skip_commit_map;
    alter_sc->force_rebuild = 1; /* we are moving rows here */
    /* alter only in parallel mode for live */
    alter_sc->scanmode = SCAN_PARALLEL;
    /**
     * if view is provided, this is part of a shard walk;
     * release views lock here since sc can take awhile
     *
     */
    if (arg->lockless)
        views_unlock();

    /* Protect iq->sc and iq->sc_pending: concurrent merge threads for different
     * tables share the same iq and would otherwise race on these fields. */
    sc_pending_lock(iq);
    iq->sc = alter_sc;
    rc = start_schema_change_tran(iq, NULL);

    /* link the alter, but only if it survived: a freed sc leaves iq->sc NULL
     * and has nothing to back out (see start_schema_change_tran) */
    if (iq->sc) {
        iq->sc->sc_next = iq->sc_pending;
        iq->sc_pending = iq->sc;
        iq->sc->newdb = NULL; /* lose ownership, otherwise double free */
    }
    sc_pending_unlock(iq);

    if (arg->lockless) {
        *pview = timepart_reaquire_view(arg->part_name);
        if (!*pview) {
            logmsg(LOGMSG_ERROR, "%s view %s dropped while processing\n",
                   __func__, arg->part_name);
            return VIEW_ERR_SC;
        }
    }

    /* mark scdone so that cleanup removes llmeta */
    if (rc != SC_OK) {
        iq->sc = NULL;
        if (rc != SC_MASTER_DOWNGRADE)
            iq->osql_flags |= OSQL_FLAGS_SCDONE;
        else {
            /* potential downgrade during the last shard processing */
            iq->osql_flags &= ~OSQL_FLAGS_SCDONE;
        }
    }
    return rc;
}

static int _process_single_table_sc_merge(struct ireq *iq)
{
    struct schema_change_type *sc = iq->sc;
    schema_change_status *status = sc->status;
    int rc;

    assert(sc->partition.type == PARTITION_MERGE);

    /* if this is an create .. merge, make sure we create table first
     * if this is an alter .. merge, we still prefer to sequence alters
     * to limit the amount of parallelism in flight
     */

    sc->newdb_borrowed = 0;
    sc->nothrevent = 1;
    sc->finalize = 0; /* make sure */
    if (sc->kind == SC_ALTERTABLE) {
        /* alter only switches to merge path if this is set */
        sc->partition.type = PARTITION_NONE;
    }

    rc = start_schema_change_tran(iq, NULL);

    /* link it only if it survived: a freed sc leaves iq->sc NULL and has
     * nothing to back out (see start_schema_change_tran) */
    if (iq->sc) {
        iq->sc->sc_next = iq->sc_pending;
        iq->sc_pending = iq->sc;
    }
    /* mark scdone so that cleanup removes llmeta */
    if (rc != SC_OK) {
        iq->sc = NULL;
        if (rc != SC_MASTER_DOWNGRADE)
            iq->osql_flags |= OSQL_FLAGS_SCDONE;
        else {
            /* potential downgrade during the last shard processing */
            iq->osql_flags &= ~OSQL_FLAGS_SCDONE;
        }
        rc = ERR_SC;
        goto done;
    }

    /* not working now, but if we reactivate resume on replicant, sc can be freed here
     * and replaced with iq->sc
     */
    sc = iq->sc;

    /* at this point we have created the future btree, launch an alter
     * for the to-be-merged table
     */
    timepart_sc_arg_t arg = {0};
    arg.s = sc;
    arg.s->iq = iq;
    arg.start = 1; /* no publishing */

    /* need table version */
    sc->usedbtablevers = sc->partition.u.mergetable.version;
    enum comdb2_partition_type old_part_type = sc->partition.type;
    sc->partition.type = PARTITION_MERGE;
    rc = start_schema_change_tran_wrapper_merge(
            sc->partition.u.mergetable.tablename, NULL, &arg);
    sc->partition.type = old_part_type;

    /* all started: a later failure is not resumable, and the abort has to
     * free the schema changes and remove llmeta, like for any other alter */
    if (rc == SC_OK)
        iq->osql_flags |= OSQL_FLAGS_SCDONE;

done:
    _signal_sc_done(status, rc);
    return rc;
}

static int _shard_set_sc_genids(const char *tablename, timepart_view_t **pview, timepart_sc_arg_t *arg)
{
    struct schema_change_type *sc = arg->s;
    int rc = 0;

    struct dbtable *shard = get_dbtable_by_name(tablename);
    if (!shard) {
        logmsg(LOGMSG_ERROR, "%s: failed to find shard %s\n", __func__, tablename);
        return -1;
    }

    rc = init_sc_genids(sc, shard->tablename, shard->dtastripe, NULL /* use llmeta */, &shard->sc_genids);
    if (rc) {
        logmsg(LOGMSG_ERROR, "%s: failed to get high genids for shard %s\n", __func__, shard->tablename);
        return -1;
    }

    /* link the newdb into db so live writes to target it */
    dbtable_set_alter_fields(shard, sc->partition.newdb);

    return rc;
}

/* Called for every shard when the destination could not be reopened and has to
 * be created fresh (the "no state" branch of _process_partitioned_table_merge).
 * That destination is shared by every shard's do_merge_table(), so no shard can
 * have converted anything into it - any high-genid mark still recorded for a
 * shard was written against a destination that no longer exists and would make
 * do_merge_table() silently skip that shard's rows on resume.  Reset it,
 * exactly like the destination's own mark is reset in do_alter_table().
 *
 * For an aliased partition this runs for shard 0 too, which is harmless: it is
 * about to be reset again by do_alter_table() when it processes shard 0 as the
 * destination.  For a non-aliased partition shard 0 has no such second reset -
 * it is merged in through do_merge_table() exactly like every other shard - so
 * this is the only place its mark gets cleared. */
static int _shard_reset_stale_sc_genids(const char *tablename, timepart_view_t **pview, timepart_sc_arg_t *arg)
{
    struct schema_change_type *sc = arg->s;

    struct dbtable *shard = get_dbtable_by_name(tablename);
    if (!shard) {
        logmsg(LOGMSG_ERROR, "%s: failed to find shard %s\n", __func__, tablename);
        return -1;
    }

    if (reset_stale_sc_genids(sc, shard->tablename, shard->dtastripe)) {
        logmsg(LOGMSG_ERROR, "%s: failed to reset stale sc_genids for shard %s\n", __func__, shard->tablename);
        return -1;
    }

    return 0;
}

static int _shard_undo_alter_fields(const char *tablename, timepart_view_t **unused, timepart_sc_arg_t *arg)
{
    struct schema_change_type *sc = arg->s;
    struct dbtable *shard = get_dbtable_by_name(tablename);
    if (!shard) {
        logmsg(LOGMSG_ERROR, "%s Unable to find table %s\n", __func__, tablename);
        return 0; /* best effort */
    }
    Pthread_rwlock_rdlock(shard->sc_live_lk);
    int was_set = (shard->sc_to == sc->partition.newdb);
    Pthread_rwlock_unlock(shard->sc_live_lk);
    if (was_set)
        live_sc_off(shard);
    return 0;
}

/* Tear down the merge target that the resume path set up in
 * sc->partition.newdb.
 *
 * This is the only safe way to get rid of that dbtable.  _shard_set_sc_genids()
 * pointed every shard's sc_to at it and put them in live-schema-change mode, so
 * the shards have to be taken off it first - otherwise their sc_to dangles and
 * live writes follow a freed pointer, and their doing_conversion stays set.
 * The borrowers (do_alter_table, add_table_to_environment) therefore leave the
 * object alone on failure and let us do it here, once.
 *
 * 'downgrade' decides the fate of the temp btree, following the same rule as
 * do_alter_table's errout: path: on a master downgrade it is only closed, so
 * the new master can resume the merge from it; otherwise nobody is going to
 * resume this merge and the btree is removed along with the dbtable.
 */
void cleanup_merge_resume_newdb(struct ireq *iq, struct schema_change_type *sc, int downgrade)
{
    struct dbtable *newdb = sc->partition.newdb;

    if (!newdb)
        return;

    /* undo dbtable_set_alter_fields on every shard still pointing at newdb */
    timepart_sc_arg_t cleanup_arg = {0};
    cleanup_arg.s = sc;
    cleanup_arg.part_name = strdup(sc->tablename);
    if (cleanup_arg.part_name) {
        timepart_foreach_shard(_shard_undo_alter_fields, &cleanup_arg);
        free(cleanup_arg.part_name);
    }

    if (newdb->handle) {
        if (!downgrade) {
            /* delete_temp_table() closes the handle and removes the btree */
            if (delete_temp_table(iq, newdb))
                logmsg(LOGMSG_ERROR, "%s: failed to delete temp table for %s\n", __func__, sc->tablename);
        } else {
            int bdberr = 0;
            bdb_close_only_sc(newdb->handle, NULL, &bdberr);
        }
        newdb->handle = NULL;
    }

    /* drop both references before the object goes away */
    if (sc->newdb == newdb)
        sc->newdb = NULL;
    sc->partition.newdb = NULL;

    cleanup_newdb(newdb);
}

typedef struct {
    struct ireq *iq;
    struct schema_change_type *sc;
} merge_resume_arg_t;

static int _do_process_partitioned_table_merge(struct ireq *iq, struct schema_change_type *sc);
static void *_partitioned_table_merge_resume_thd(void *arg);

static int _process_partitioned_table_merge(struct ireq *iq)
{
    struct schema_change_type *sc = iq->sc;
    int rc;
    pthread_t tid;

    assert(sc->kind == SC_ALTERTABLE);

    /* if this was a CREATE & ALTER, first shart is an aliased
     * table with the same name as the partition
     * use that as the destination for merging
     * OTHERWISE, create a new table with the same name as 
     * the partition
     */
    char *first_shard_name = timepart_shard_name(sc->tablename, 0, 0, NULL);
    struct dbtable *first_shard = get_dbtable_by_name(first_shard_name);
    free(first_shard_name);

    /* we need to move data */
    sc->force_rebuild = 1;

    sc->newdb_borrowed = 0;

    if (sc->resume) {
        /* we are trying to open the existing table;
         * 1) if new table does not exist, dispatch this to a separate thread
         * 2) if new table exists
         *  2.1) for each shard, collect llmeta entry for sc_genids
         *  2.2) for each shard, set the schema change alter fields (sc_to, sc_genids)
         *  2.3) dispatch to a separate thread
         */
        int local_sc = 0;
        if (!sc->iq->sc_locked) {
            wrlock_schema_lk();
            local_sc = 1;
        }
        char *prefixed_tblname;
        if (first_shard->sqlaliasname) {
            /* if the table was aliased, we reuse it and first sc is an alter table */
            prefixed_tblname = get_prefixed_tablename(first_shard->tablename);
        } else {
            /* if the table is not aliased, first sc is an add table */
            prefixed_tblname = strdup(first_shard->timepartition_name);
        }
        void *newdb_handle = open_temp_db_resume_early(first_shard, prefixed_tblname);
        free(prefixed_tblname);
        if (newdb_handle) {
            /* we have state, for each shard collect sc_genids and set alter fields */
            struct dbtable *newdb;
            Pthread_mutex_lock(&csc2_subsystem_mtx);
            /* use sc->newcsc2, not first_shard->csc2_schema: the on-disk temp file
             * being reopened here was built (before the crash) from sc->newcsc2,
             * which is what the non-resume path also uses. first_shard->csc2_schema
             * is the shard's *current* schema, which only happens to match
             * sc->newcsc2 when this collapse carries no schema change of its own
             * (e.g. "ALTER TABLE t {new schema} PARTITIONED BY NONE" would resume
             * with the wrong, stale schema otherwise). */
            if (!first_shard->sqlaliasname) {
                /* this is a "create table partitioned" partition;
                 * pass sc->timepartition_name (always NULL for a merge/collapse,
                 * matching the non-resume path), not first_shard->timepartition_name:
                 * the latter is a raw pointer into the partition view's own name
                 * string, which partition_publish() frees once the collapse
                 * finishes, leaving newdb->timepartition_name dangling on what is
                 * about to become a live, plain table in thedb->dbs */
                newdb =
                    do_add_table_newdb(first_shard->timepartition_name, sc->newcsc2, sc, iq, sc->timepartition_name);
            } else {
                /* this is a "alter table partitioned" partition */
                newdb = do_alter_table_newdb(first_shard->tablename, sc->newcsc2, first_shard->dbnum, sc, iq);
            }
            Pthread_mutex_unlock(&csc2_subsystem_mtx);
            if (newdb) {
                newdb->handle = newdb_handle;
                sc->partition.newdb = newdb;
            }
            if (local_sc) {
                unlock_schema_lk();
                local_sc = 0;
            }
            if (!newdb) {
                int bdberr;
                bdb_close_only_sc(newdb_handle, NULL, &bdberr);
                _signal_sc_done(sc->status, ERR_SC);
                return ERR_SC;
            }

            /* need to set the sc_genids for each shard */
            timepart_sc_arg_t arg = {0};
            arg.s = sc;
            arg.s->iq = iq;
            arg.part_name = strdup(sc->tablename);
            if (!arg.part_name)
                rc = VIEW_ERR_MALLOC;
            else {
                rc = timepart_foreach_shard(_shard_set_sc_genids, &arg);
                free(arg.part_name);
            }
            if (rc) {
                logmsg(LOGMSG_ERROR, "%s: %s failed to retrieve sc_genids rc %d\n", __func__, sc->tablename, rc);
                cleanup_merge_resume_newdb(iq, sc, 0 /*not a downgrade*/);
                _signal_sc_done(sc->status, rc);
                return ERR_SC;
            }
        } else {
            /* No destination temp to reopen: nothing has ever been converted
             * into it from any shard, so every shard's own high-genid mark -
             * if one survived from an earlier, now-defunct destination - is
             * stale.  Reset them all before dispatching; for an aliased
             * partition this harmlessly repeats what do_alter_table() will
             * independently redo for shard 0 as the destination. */
            timepart_sc_arg_t reset_arg = {0};
            reset_arg.s = sc;
            reset_arg.part_name = strdup(sc->tablename);
            if (!reset_arg.part_name) {
                _signal_sc_done(sc->status, ERR_SC);
                return ERR_SC;
            }
            rc = timepart_foreach_shard(_shard_reset_stale_sc_genids, &reset_arg);
            free(reset_arg.part_name);
            if (rc) {
                logmsg(LOGMSG_ERROR, "%s: %s failed to reset stale shard sc_genids rc %d\n", __func__, sc->tablename,
                       rc);
                _signal_sc_done(sc->status, rc);
                return ERR_SC;
            }
        }

        if (local_sc) {
            unlock_schema_lk();
            local_sc = 0;
        }

        /* no state, merging start from the beginning, do not keep the master upgrade waiting */
        merge_resume_arg_t *thd_arg = malloc(sizeof(*thd_arg));
        if (!thd_arg) {
            _signal_sc_done(sc->status, ERR_SC);
            return ERR_SC;
        }
        thd_arg->iq = iq;
        thd_arg->sc = sc; /* capture sc NOW before bplog_schemachange_run advances iq->sc */
        Pthread_create(&tid, &gbl_pthread_attr_detached, _partitioned_table_merge_resume_thd, thd_arg);
        return 0;
    }

    return _do_process_partitioned_table_merge(iq, iq->sc);
}

static int _do_process_partitioned_table_merge(struct ireq *iq, struct schema_change_type *sc)
{
    /* sc is passed explicitly and must be used directly throughout this function.
     * Do NOT read iq->sc here: multiple merge threads share the same iq, so
     * iq->sc may have been advanced to a different schema change by the time
     * this thread runs. iq->sc is only written under iq->sc_pending_mtx when
     * calling start_schema_change_tran(), and restored to the local sc afterward. */
    schema_change_status *status = sc->status;
    int rc = SC_OK;

    /* run one shard at a time */
    sc->nothrevent = 1;

    char *first_shard_name = timepart_shard_name(sc->tablename, 0, 0, NULL);
    struct dbtable *first_shard = get_dbtable_by_name(first_shard_name);
    free(first_shard_name);

    timepart_sc_arg_t arg = {0};
    if (!first_shard->sqlaliasname) {
        /*
         * create a table with the same name as the partition
         */
        sc->finalize = 0;   /* make sure */
        sc->kind = SC_ADDTABLE;

        strncpy(sc->tablename, first_shard->timepartition_name, sizeof(sc->tablename));

        /* Protect iq->sc and iq->sc_pending from concurrent merge threads */
        sc_pending_lock(iq);
        iq->sc = sc;
        rc = start_schema_change_tran(iq, NULL);

        /* mark scdone so that cleanup removes llmeta */
        if (rc != SC_OK) {
            /* the resume path pointed every shard at sc->partition.newdb, so
             * that target has to come down before the sc goes away; the
             * borrowers deliberately left it alone.  Safe under
             * sc_pending_mtx: start_schema_change_tran() above already runs the
             * whole inline schema change while holding it. */
            if (iq->sc)
                cleanup_merge_resume_newdb(iq, iq->sc, rc == SC_MASTER_DOWNGRADE);
            /* this merge forces nothrevent, so a failure here always means the
             * sc ran inline and still owns its running mark */
            _release_failed_sc(iq);
            sc_pending_unlock(iq);
            if (rc != SC_MASTER_DOWNGRADE) {
                iq->osql_flags |= OSQL_FLAGS_SCDONE;
                rc = ERR_SC;
            } else {
                /* keep it, the status must tell a downgrade apart */
                iq->osql_flags &= ~OSQL_FLAGS_SCDONE;
            }
            goto done;
        }

        iq->sc->sc_next = iq->sc_pending;
        iq->sc_pending = iq->sc;
        sc = iq->sc; /* may have been updated by start_schema_change_tran */
        sc_pending_unlock(iq);
    } else {
        /*
         * use the first shard as the destination, after first altering it
         */
        sc->finalize = 0;

        strncpy(sc->tablename, first_shard->tablename, sizeof(sc->tablename));

        /* Protect iq->sc and iq->sc_pending from concurrent merge threads */
        sc_pending_lock(iq);
        iq->sc = sc;
        rc = start_schema_change_tran(iq, NULL);

        /* mark scdone so that cleanup removes llmeta */
        if (rc != SC_OK) {
            /* the resume path pointed every shard at sc->partition.newdb, so
             * that target has to come down before the sc goes away; the
             * borrowers deliberately left it alone.  Safe under
             * sc_pending_mtx: start_schema_change_tran() above already runs the
             * whole inline schema change while holding it. */
            if (iq->sc)
                cleanup_merge_resume_newdb(iq, iq->sc, rc == SC_MASTER_DOWNGRADE);
            /* this merge forces nothrevent, so a failure here always means the
             * sc ran inline and still owns its running mark */
            _release_failed_sc(iq);
            sc_pending_unlock(iq);
            if (rc != SC_MASTER_DOWNGRADE) {
                iq->osql_flags |= OSQL_FLAGS_SCDONE;
                rc = ERR_SC;
            } else {
                /* keep it, the status must tell a downgrade apart */
                iq->osql_flags &= ~OSQL_FLAGS_SCDONE;
            }
            goto done;
        }

        iq->sc->sc_next = iq->sc_pending;
        iq->sc_pending = iq->sc;
        sc = iq->sc; /* may have been updated by start_schema_change_tran */

        arg.check_extra_shard = 1;
        strncpy(sc->newtable, sc->tablename, sizeof(sc->newtable)); /* piggyback a rename with alter */
        arg.start = 1;
        sc_pending_unlock(iq);
        /* since this is a partition drop, we do not need to set/reset arg.pos here */
    }

    /* at this point we have created the future btree, launch an alter
     * for each of the shards of the partition
     */
    arg.s = sc;
    arg.s->iq = iq;
    arg.part_name = strdup(sc->tablename);  /*sc->tablename gets rewritten*/
    if (!arg.part_name) {
        rc = VIEW_ERR_MALLOC;
        goto done;
    }
    arg.lockless = 1;   

    rc = timepart_foreach_shard(start_schema_change_tran_wrapper_merge, &arg);
    free(arg.part_name);

    /* all started: a later failure is not resumable, and the abort has to
     * free the schema changes and remove llmeta, like for any other alter */
    if (rc == SC_OK)
        iq->osql_flags |= OSQL_FLAGS_SCDONE;

    if (first_shard->sqlaliasname) {
        sc->partition.type = PARTITION_REMOVE; /* first shard is the collapsed table */
        sc->publish = partition_publish;
        sc->unpublish = partition_unpublish;
    }
done:
    _signal_sc_done(status, rc);
    return rc;
}

static void *_partitioned_table_merge_resume_thd(void *arg)
{
    merge_resume_arg_t *thd_arg = (merge_resume_arg_t *)arg;
    struct ireq *iq = thd_arg->iq;
    struct schema_change_type *sc = thd_arg->sc;
    free(thd_arg);

    comdb2_name_thread(__func__);
    int rc;

    thread_started("partition_merge");
    backend_thread_event(thedb, COMDB2_THR_EVENT_START);
    rc = _do_process_partitioned_table_merge(iq, sc);
    if (rc == SC_COMMIT_PENDING) {
        rc = SC_OK;
    }
    backend_thread_event(thedb, COMDB2_THR_EVENT_DONE);

    /* NOTE: the finalizing is done in a separate thread, which commits
     * all scs in this list atomically
     */

    long long out_rc = rc;
    return (void *)out_rc;
}

static int _process_partitioning_retro(timepart_sc_arg_t *arg)
{
    struct schema_change_type *sc = arg->s;
    struct errstat err = {0};
    int rc = 0;
    int ii;
    int attached = 0; /* set once the table owns retros */

    /* determine retroactive time boundaries for the shards */
    int len = sizeof(struct timepart_retro) +
              sc->partition.u.tpt.retention * (sizeof(int) + sizeof(int *) + sizeof(timepart_retro_ctr_t));
    arg->retros = malloc(len);
    if (!arg->retros) {
        logmsg(LOGMSG_ERROR, "%s malloc %d\n", __func__, len);
        rc = ERR_SC;
        goto err;
    }
    timepart_retro_t *retros = arg->retros;

    bzero(retros, len);
    retros->limits = (int *)(((char *)retros) + sizeof(struct timepart_retro));
    retros->ss = (struct schema_change_type **)((char *)retros + sizeof(struct timepart_retro) +
                                                sc->partition.u.tpt.retention * sizeof(int));
    retros->cs = (timepart_retro_ctr_t *)((char *)retros + sizeof(struct timepart_retro) +
                                          sc->partition.u.tpt.retention * (sizeof(int) + sizeof(int *)));
    /* set n before initializing the mutexes: timepart_retro_free() uses it to
     * know how many to destroy, and we can fail before
     * timepart_populate_timelimits() gets to set it to the same value
     */
    retros->n = sc->partition.u.tpt.retention;
    for (ii = 0; ii < sc->partition.u.tpt.retention; ii++) {
        pthread_mutex_init(&retros->cs[ii].mtx, 0);
    }
    rc = timepart_populate_timelimits(sc->newpartition, retros, &err);
    if (rc) {
        timepart_free_view(sc->newpartition);
        logmsg(LOGMSG_ERROR, "Failed to get time limits rc %d \"%s\"\n", err.errval, err.errstr);
        sc_errf(sc, "Failed to get time limits rc %d \"%s\"\n", err.errval, err.errstr);
        rc = ERR_SC;
        goto err;
    }
    timepart_view_t *newpartition = sc->newpartition;
    sc->newpartition = NULL;
    /* start by creating the empty shards */
    sc->timepartition_version = arg->s->db->tableversion + 1; /* next version */
    sc->kind = SC_ADDTABLE;
    sc->nothrevent = 1; /* serial */
    arg->start = 1;
    arg->pos = 0;
    arg->clonelast = 1; /* we need a clone of the sc to do the actual alter */
    rc = timepart_foreach_shard_lockless(newpartition, start_schema_change_tran_wrapper, arg);
    if (rc) {
        logmsg(LOGMSG_ERROR,
               "Failed to add shards for existing table %s while "
               "partitioning rc %d\n",
               sc->tablename, rc);
        sc_errf(sc,
                "Failed to add shards for existing table %s while "
                "partitioning rc %d",
                sc->tablename, rc);
        rc = ERR_SC;
        goto err;
    }
    retros->ss[sc->partition.u.tpt.retention - 1] = arg->s;

    /* NOTE: the per shard cs[].resume_genids collected above are consumed by
     * do_alter_table(), which maxes them into the existing table's sc_genids
     * so that a resume does not redo rows the previous master already
     * distributed
     */

    /* alter existing shard */
    arg->indx = 0;
    arg->pos = FIRST_SHARD | LAST_SHARD;
    arg->clonelast = 0;
    sc = arg->s;
    sc->kind = SC_ALTERTABLE;
    struct dbtable *db = get_dbtable_by_name(arg->part_name);
    /* from here on the table owns retros, live_sc_off() frees it */
    db->sharding_arg = retros;
    db->sharding_func = timepart_retro_route;
    attached = 1;
    sc->newpartition = newpartition;
    sc->force_rebuild = 1;
    /* run this async, this can be in upgrade thread */
    sc->nothrevent = 0;
    for (int jj = 0; jj < retros->n; jj++) {
        logmsg(LOGMSG_USER, "PARTITION %s shard %d time %u name %s\n", arg->part_name, jj, retros->limits[jj],
               (jj < (retros->n - 1)) ? retros->ss[jj]->tablename : arg->part_name);
    }
    /* existing table name matches the partition name */
    rc = start_schema_change_tran_wrapper(arg->part_name, NULL, arg);
    if (rc) {
        logmsg(LOGMSG_ERROR,
               "Failed to alter existing table %s while "
               "partitioning rc %d\n",
               sc->tablename, rc);
        sc_errf(sc,
                "Failed to alter existing table %s while "
                "partitioning rc %d",
                sc->tablename, rc);
        rc = ERR_SC;
        goto err;
    }
err:
    if (!attached) {
        /* the table never took ownership, nothing else is going to free it */
        timepart_retro_free(&arg->retros);
    }
    /* rc is 0 when we get here from the success path; the failures above all
     * set it, and the caller has to see them: schema changes that never got
     * started leave nothing behind for bplog_schemachange_wait to notice
     */
    return rc;
}

static struct schema_change_type* _create_logical_cron_systable(const char *tblname);

static int _process_single_table_sc_partitioning(struct ireq *iq) 
{
    struct schema_change_type *sc = iq->sc;
    schema_change_status *status = sc->status;
    int rc;
    int retro_partition = gbl_retro_tpt && sc->kind == SC_ALTERTABLE && sc->partition.type == PARTITION_ADD_TIMED_RETRO;

    if (sc->partition.type == PARTITION_ADD_TIMED_RETRO && !gbl_retro_tpt) {
        logmsg(LOGMSG_ERROR, "Retroactively partition disabled %s\n", sc->tablename);
        sc_errf(sc, "Retroactively partition disabled %s\n", sc->tablename);
        rc = ERR_SC;
        goto done;
    }

    if (sc->partition.type == PARTITION_REMOVE) {
        logmsg(LOGMSG_ERROR, "Partition %s does not exist\n", sc->tablename);
        sc_errf(sc, "Partition %s does not exist\n", sc->tablename);
        rc = ERR_SC;
        goto done;
    }

    assert(sc->partition.type == PARTITION_ADD_TIMED || sc->partition.type == PARTITION_ADD_TIMED_RETRO ||
           sc->partition.type == PARTITION_ADD_MANUAL);

    /* create a new time partition object */
    struct errstat err = {0};
    sc->newpartition = timepart_new_partition(
            sc->tablename, sc->partition.u.tpt.period,
            sc->partition.u.tpt.retention, sc->partition.u.tpt.start, NULL,
            TIMEPART_ROLLOUT_TRUNCATE, &sc->timepartition_name, &err);
    /* DHTEST 1 {
       sc->newpartition = NULL; err.errval = VIEW_ERR_PARAM;
       snprintf(err.errstr, sizeof(err.errstr), "Test fail"); } DHTEST */
    if (!sc->newpartition) {
        assert(err.errval != VIEW_NOERR);
        logmsg(LOGMSG_ERROR,
                   "Creating a new time partition failed rc %d \"%s\"\n",
                   err.errval, err.errstr);
        sc_errf(sc, "Creating a new time partition failed rc %d \"%s\"",
                err.errval, err.errstr);
        rc = ERR_SC;
        goto done;
    }

    /* create shards for the partition */
    rc = timepart_populate_shards(sc->newpartition, retro_partition, &err);
    if (rc) {
        assert(err.errval != VIEW_NOERR);

        timepart_free_view(sc->newpartition);
        logmsg(LOGMSG_ERROR, "Failed to pre-populate the shards rc %d \"%s\"\n",
               err.errval, err.errstr);
        sc_errf(sc, "Failed to pre-populate the shards rc %d \"%s\"",
                err.errval, err.errstr);
        rc = ERR_SC;
        goto done;
    }

    timepart_sc_arg_t arg = {0};
    arg.s = sc;
    arg.s->iq = iq;
    arg.part_name = strdup(sc->tablename);
    if (!arg.part_name) {
        rc = ERR_SC;
        goto done;
    }
    arg.lockless = 0; /* the partition does not exist */

    if (retro_partition) {
        /* we want to retroactively populate the shards with existing data */
        rc = _process_partitioning_retro(&arg);
        free(arg.part_name);
        goto done;
    }

    /* is this an alter? preserve existing table as first shard */
    if (sc->kind != SC_ADDTABLE) {
        /* we need to create a light rename for first shard,
         * together with the original alter
         * NOTE: we need to grab the table version first
         */
        arg.s->timepartition_version =
            arg.s->db->tableversion + 1; /* next version */

        arg.pos = FIRST_SHARD;
        /* launch alter for original shard */
        rc = start_schema_change_tran_wrapper(sc->tablename, NULL, &arg);
        if (rc) {
            logmsg(LOGMSG_ERROR,
                   "Failed to process alter for existing table %s while "
                   "partitioning rc %d\n",
                   sc->tablename, rc);
            sc_errf(sc,
                    "Failed to process alter for existing table %s while "
                    "partitioning rc %d",
                    sc->tablename, rc);
            free(arg.part_name);
            rc = ERR_SC;
            goto done;
        }
        /* we need to  generate retention-1 table adds, with schema provided
         * by previous alter; we need to convert an alter to a add sc
         */
        arg.s->kind = SC_ADDTABLE;
        arg.start = 1; /* first shard is already there */
        arg.pos = 0; /* reset this so we do not set publish on additional shards */
    }
    /* since we use sc_seed for multiple tables, they will race to set it which can
       result in the write sc_seed failing (deadlocks), which will break resume;
       we could retry the write, but at this PIT we prefer to run the partition changes serial
       */
    arg.s->nothrevent = 1;
    rc = timepart_foreach_shard_lockless(
            sc->newpartition, start_schema_change_tran_wrapper, &arg);

    if (!rc && sc->partition.type == PARTITION_ADD_MANUAL) {
        if (get_dbtable_by_name(LOGICAL_CRON_SYSTABLE)) {
            /* a dropped partition of the same name leaves its counter behind */
            char *sql =
                sqlite3_mprintf("delete from \"%w\" where name='%q'", LOGICAL_CRON_SYSTABLE, sc->timepartition_name);
            struct sqlclntstate clnt;
            start_internal_sql_clnt_named(&clnt, 1, "internal_logical_cron");
            int drc = run_internal_sql_clnt(&clnt, sql);
            if (drc)
                logmsg(LOGMSG_ERROR, "%s: failed to reset logical cron for %s rc %d\n", __func__,
                       sc->timepartition_name, drc);
            end_internal_sql_clnt(&clnt);
            sqlite3_free(sql);
        } else {
            struct schema_change_type *lcsc = _create_logical_cron_systable(LOGICAL_CRON_SYSTABLE);
            if (!lcsc) {
                rc = ERR_SC;
                goto done;
            }

            iq->sc = lcsc;
            iq->sc->iq = iq;

            rc = start_schema_change_tran(iq, NULL);

            /* link it only if it survived: a freed sc leaves iq->sc NULL and
             * has nothing to back out (see start_schema_change_tran) */
            if (iq->sc) {
                iq->sc->sc_next = iq->sc_pending;
                iq->sc_pending = iq->sc;
            }

            /* mark scdone so that cleanup removes llmeta */
            if (rc != SC_OK) {
                iq->sc = NULL;
                if (rc != SC_MASTER_DOWNGRADE)
                    iq->osql_flags |= OSQL_FLAGS_SCDONE;
                else
                    iq->osql_flags &= ~OSQL_FLAGS_SCDONE;
            }
        }
    }
    free(arg.part_name);
done:
    _signal_sc_done(status, rc);
    return rc;
}

static struct schema_change_type* _create_logical_cron_systable(const char *tblname)
{
    struct schema_change_type *sc;

    sc = new_schemachange_type();
    if (!sc) {
        logmsg(LOGMSG_ERROR, "Failed to create a new schema change object\n");
        return NULL;
    }

    strncpy0(sc->tablename, tblname, sizeof(sc->tablename));
    sc->tablename_len = strlen(sc->tablename) + 1;
    sc->kind = SC_ADDTABLE;
    sc->nothrevent = 1;
    sc->live = 1;
    sc->is_osql = 1;


    sc->newcsc2 = strdup(
        "schema {\n"
        "        cstring name[128]\n"
        "        int value null = yes\n"
        "}\n"
        "keys\n"
        "{\n"
        "        uniqnulls \"COMDB2_PK\" = name\n"
        "}\n"
        );
    return sc;
}

/**
 * Change the retention of an existing truncate (TIME or MANUAL) partition.
 * Reconfigures the ring in memory (see timepart_reconfigure_retention), then
 * chains one schema change per shard that must be physically created
 * (increase, SC_ADDTABLE, mirroring _process_single_table_sc_partitioning) or
 * dropped (decrease, SC_DROPTABLE, mirroring the per-shard drop shape used by
 * partition merge). The first chained schema change carries sc->newpartition
 * and publish/unpublish, so the reconfigured view is swapped in and llmeta
 * updated atomically with the whole chain, once all shards finalize.
 */
static int _process_partition_retention(struct ireq *iq)
{
    struct schema_change_type *sc = iq->sc;
    /* owned by iq->scs_status, stays valid even if sc is freed below */
    schema_change_status *status = sc->status;
    struct errstat err = {0};
    timepart_view_t *newview = NULL;
    const char *partition_name = NULL;
    char **names = NULL;
    int nnames = 0;
    int is_increase = 0;
    int rc;
    int i;

    assert(sc->kind == SC_ALTERTABLE);

    rc = timepart_reconfigure_retention(sc->tablename, sc->partition.u.tpt.retention,
                                        sc->partition.u.tpt.period == VIEW_PARTITION_MANUAL, &newview, &partition_name,
                                        &names, &nnames, &is_increase, &err);
    if (rc) {
        logmsg(LOGMSG_ERROR, "Failed to change retention for %s rc %d \"%s\"\n", sc->tablename, err.errval, err.errstr);
        sc_errf(sc, "Failed to change retention for %s: %s", sc->tablename, err.errstr);
        _signal_sc_done(status, ERR_SC);
        return ERR_SC;
    }

    sc->timepartition_name = partition_name;
    sc->force_rebuild = 0; /* no data movement */
    sc->nothrevent = 1;    /* serialize, mirrors create/rollout paths */

    rc = SC_OK;
    if (is_increase) {
        /* new shards inherit the partition's table version */
        sc->timepartition_version = comdb2_table_version(sc->tablename);
        if (sc->timepartition_version == (unsigned long long)-1) {
            sc_errf(sc, "Failed to get the version of partition %s", sc->tablename);
            iq->osql_flags |= OSQL_FLAGS_SCDONE;
            rc = ERR_SC;
        }
    }
    for (i = 0; rc == SC_OK && i < nnames; i++) {
        struct schema_change_type *cur;

        if (i == 0) {
            cur = sc;
        } else {
            cur = clone_schemachange_type(sc);
            if (!cur) {
                rc = ERR_SC;
                break;
            }
        }
        cur->iq = iq;
        cur->tran = sc->tran;
        cur->finalize = 0; /* make sure */
        strncpy0(cur->tablename, names[i], sizeof(cur->tablename));

        if (is_increase) {
            cur->kind = SC_ADDTABLE;
        } else {
            char *schemabuf = NULL;

            cur->kind = SC_DROPTABLE;
            cur->same_schema = 1;
            free(cur->newcsc2);
            cur->newcsc2 = NULL;
            if (get_csc2_file(names[i], -1, &schemabuf, NULL)) {
                sc_errf(cur, "could not get schema for shard '%s'", names[i]);
                if (cur != sc)
                    free_schema_change_type(cur);
                iq->osql_flags |= OSQL_FLAGS_SCDONE;
                rc = ERR_SC;
                break;
            }
            cur->newcsc2 = schemabuf;
        }

        iq->sc = cur;
        rc = start_schema_change_tran(iq, NULL);
        if (rc != SC_OK || cur->preempted == SC_ACTION_RESUME || cur->kind == SC_ALTERTABLE_PENDING) {
            /* link even on failure so backout frees it and clears any running
             * state it registered (matches start_schema_change_tran_wrapper).
             * Use iq->sc, not cur: a freed sc leaves iq->sc NULL and cur
             * dangling (see the contract on start_schema_change_tran) */
            if (iq->sc && iq->sc->nothrevent) {
                iq->sc->sc_next = iq->sc_pending;
                iq->sc_pending = iq->sc;
            } else if (iq->sc && iq->sc != sc) {
                free_schema_change_type(iq->sc);
            }
            iq->sc = NULL;
            if (rc != SC_OK) {
                if (rc != SC_MASTER_DOWNGRADE) {
                    iq->osql_flags |= OSQL_FLAGS_SCDONE;
                    rc = ERR_SC;
                } else {
                    /* keep it, the status must tell a downgrade apart */
                    iq->osql_flags &= ~OSQL_FLAGS_SCDONE;
                }
            }
            break;
        }
        iq->sc->sc_next = iq->sc_pending;
        iq->sc_pending = iq->sc;
    }

    if (rc == SC_OK) {
        /* Attach the reconfigured view + publish/unpublish to the first shard
         * sc. It is at the tail of sc_pending (LIFO) so it finalizes last,
         * after every shard has been created/dropped, swapping the in-memory
         * view and rewriting llmeta atomically with the whole chain.
         * Deferred to here so newview is owned by an sc only once the chain is
         * fully built -- otherwise (early failure below) we free it ourselves. */
        sc->newpartition = newview;
        sc->publish = partition_publish;
        sc->unpublish = partition_unpublish;
        iq->osql_flags |= OSQL_FLAGS_SCDONE;
    } else {
        /* nothing was published; no sc owns newview, so free it here, first
         * clearing the scs that point at its name (sc itself may be freed) */
        if (iq->sc == sc)
            sc->timepartition_name = NULL;
        for (struct schema_change_type *s = iq->sc_pending; s; s = s->sc_next) {
            if (s->timepartition_name == partition_name)
                s->timepartition_name = NULL;
        }
        timepart_free_view(newview);
    }

    for (i = 0; i < nnames; i++)
        free(names[i]);
    free(names);

    _signal_sc_done(status, rc);
    return rc;
}

static int _process_partition_alter_and_drop(struct ireq *iq)
{
    struct schema_change_type *sc = iq->sc;
    schema_change_status *status = sc->status;
    int rc;

    if (sc->kind == SC_ADDTABLE) {
        /* trying to create a duplicate time partition */
        logmsg(LOGMSG_ERROR, "Duplicate partition %s!\n", sc->tablename);
        sc_errf(sc, "Duplicate partition %s!", sc->tablename);
        rc = SC_TABLE_ALREADY_EXIST;
        goto done;
    }

    int nshards = timepart_get_num_shards(sc->tablename);
    if (nshards <= 0) {
        /*somehow the time partition got away from us */
        logmsg(LOGMSG_ERROR, "Failed to retrieve nshards in sc for %s\n",
               sc->tablename);
        sc_errf(sc, "Failed to retrieve nshards in sc for %s",
               sc->tablename);
        rc = ERR_SC;
        goto done;
    }


    if (sc->partition.type == PARTITION_MERGE) {
        return _process_partitioned_table_merge(iq);
    }

    if (sc->partition.type == PARTITION_RETENTION) {
        return _process_partition_retention(iq);
    }

    sc->nothrevent = nshards > gbl_dohsql_sc_max_threads;

    timepart_sc_arg_t arg = {0};
    arg.s = sc;
    arg.s->iq = iq;
    arg.check_extra_shard = 1;
    arg.part_name = strdup(sc->tablename);  /*sc->tablename gets rewritten*/
    if (!arg.part_name) {
        rc = VIEW_ERR_MALLOC;
        goto done;
    }
    arg.cur_last = gbl_partition_sc_reorder ?  sc->nothrevent : 0;
    arg.lockless = 1;
    rc = timepart_foreach_shard(start_schema_change_tran_wrapper, &arg);
    free(arg.part_name);

done:
    _signal_sc_done(status, rc);
    return rc;
}


static const uint8_t *_get_txn_info(char *msg, int *type)
{
    const uint8_t *p_buf;
    const uint8_t *p_buf_end;

    osql_uuid_rpl_t rpl;
    p_buf = (const uint8_t *)msg;
    p_buf_end = (uint8_t *)p_buf + sizeof(rpl);
    p_buf = osqlcomm_uuid_rpl_type_get(&rpl, p_buf, p_buf_end);
    *type = rpl.type;

    return p_buf;
}

struct schema_change_type *osqlcomm_get_schemachange(char *msg, int msglen)
{
    struct schema_change_type *sc;
    const uint8_t *p_buf;
    const uint8_t *p_buf_end;
    int type;

    if (msglen < (int)sizeof(osql_uuid_rpl_t))
        return NULL;

    p_buf = _get_txn_info(msg, &type);
    if (!p_buf)
        return NULL;
    assert(type == OSQL_SCHEMACHANGE);

    sc = new_schemachange_type();

    p_buf_end = (const uint8_t *)msg + msglen;
    p_buf = osqlcomm_schemachange_type_get(sc, p_buf, p_buf_end);
    if (!p_buf) {
        free_schema_change_type(sc);
        return NULL;
    }

    return sc;
}

/**
 * Handles each packet and start schema change
 *
 */
int osql_process_schemachange(struct schema_change_type *sc, uuid_t uuid)
{
    struct ireq *iq = sc->iq;
    uuidstr_t us;
    int rc = 0;

    comdb2uuidstr(uuid, us);

    logmsg(LOGMSG_DEBUG, "OSQL_SCHEMACHANGE '%s' uuid %s tableversion %d\n",
           sc->tablename, us, sc->usedbtablevers);

    if (bdb_attr_get(thedb->bdb_attr, BDB_ATTR_SC_ASYNC))
        sc->nothrevent = 0;
    else
        sc->nothrevent = 1;
    sc->finalize = 0;

    sc->is_osql = 1;
    /* only schema changes on existing tables get a db; for the rest (add
     * table, procedures, triggers, functions, views) tablename is not an
     * existing table, and a same-named table must not be picked up */
    if (sc->db == NULL && sc_kind_uses_existing_table(sc->kind)) {
        sc->db = get_dbtable_by_name(sc->tablename);
    }
    sc->tran = NULL;
    if (sc->db)
        iq->usedb = sc->db;

    int is_partition = timepart_is_partition(sc->tablename);

    /* register the time partition this touches, if any, so that a rollout of
     * it can abort us instead of truncating or dropping shards under us;
     * the registration goes away with the ctx, once all the schema changes
     * of this transaction are done;
     * only schema changes on its existing tables matter (e.g. creating a
     * duplicate partition is refused, and must not hold up its rollouts) */
    char *tpt = NULL;
    if (sc_kind_uses_existing_table(sc->kind))
        tpt = is_partition ? strdup(sc->tablename) : timepart_shard_partition_name(sc->tablename);
    if (tpt && sc->ctx) {
        int trc = sc_timepart_register(sc->ctx, tpt);
        if (trc) {
            schema_change_status *status = sc->status;
            Pthread_mutex_lock(&status->mtx);
            if (trc == 1)
                errstat_set_rcstrf(&status->xerr, ERR_SC, "Time partition %s rollout in progress, retry later", tpt);
            else if (trc == 2)
                errstat_set_rcstrf(&status->xerr, SC_CANT_SET_RUNNING,
                                   "Schema change already in progress on time partition %s", tpt);
            else
                errstat_set_rcstrf(&status->xerr, ERR_SC, "Failed to register time partition %s", tpt);
            Pthread_mutex_unlock(&status->mtx);
            free(tpt);
            _signal_sc_done(status, ERR_SC);
            free_schema_change_type(sc);
            iq->sc = NULL;
            iq->usedb = NULL;
            return ERR_SC;
        }
        /* a schema change of another transaction could have changed the
         * partition (e.g. dropped it) before we registered; now that we
         * did, no other one can, until we are done */
        is_partition = timepart_is_partition(sc->tablename);
    }
    free(tpt);

    if (!is_partition) {
        if ((sc->partition.type == PARTITION_NONE) ||
            (sc->partition.type == PARTITION_ADD_GENSHARD) ||
            (sc->partition.type == PARTITION_REM_GENSHARD)) {
            rc = _process_single_table_sc(iq);
        } else if (sc->partition.type == PARTITION_MERGE) {
            rc = _process_single_table_sc_merge(iq);
        } else {
            rc = _process_single_table_sc_partitioning(iq);
        }
    } else {
        rc = _process_partition_alter_and_drop(iq);
    }

    iq->usedb = NULL;

    /* SC_OK for everything else except errors */
    return  rc == SC_OK ? rc : ERR_SC;
}

/* get the table name part of the rpl request
 */
const char *get_tablename_from_rpl(int is_uuid, const uint8_t *rpl, int rpllen,
                                   int *tableversion)
{
    osql_usedb_t dt;
    const uint8_t *p_buf =
        rpl + (is_uuid ? sizeof(osql_uuid_rpl_t) : sizeof(osql_rpl_t));
    const uint8_t *p_buf_end = p_buf + sizeof(osql_usedb_t);
    const uint8_t *p_rpl_end = rpl + rpllen;
    const char *tablename;

    if (p_buf_end > p_rpl_end)
        return NULL;

    tablename = (const char *)osqlcomm_usedb_type_get(&dt, p_buf, p_buf_end);

    if (dt.tablenamelen == 0 ||
        dt.tablenamelen > p_rpl_end - (const uint8_t *)tablename ||
        tablename[dt.tablenamelen - 1] != '\0')
        return NULL;

    if (tableversion)
        *tableversion = dt.tableversion;
    return tablename;
}

void get_dist_txnid_from_prepare_rpl(int is_uuid, char *inrpl, int rpllen, char **dist_txnid, int64_t *timestamp)
{
    uint8_t *rpl = (uint8_t *)inrpl;
    const uint8_t *p_buf_end = (rpl + rpllen);
    const uint8_t *p_buf = rpl + (is_uuid ? sizeof(osql_uuid_rpl_t) : sizeof(osql_rpl_t));

    p_buf = osqlcomm_prepare_type_get_dist_txnid(dist_txnid, timestamp, p_buf, p_buf_end);
    if (!p_buf) {
        logmsg(LOGMSG_FATAL, "%s: error retrieveing dist-txnid from osql-stream\n", __func__);
        abort();
    }
}

void get_dist_txnid_from_dist_txn_rpl(int is_uuid, char *inrpl, int rpllen, char **dist_txnid, int64_t *timestamp)
{
    uint8_t *rpl = (uint8_t *)inrpl;
    const uint8_t *p_buf_end = (rpl + rpllen);
    const uint8_t *p_buf = rpl + (is_uuid ? sizeof(osql_uuid_rpl_t) : sizeof(osql_rpl_t));

    p_buf = osqlcomm_dist_txnid_type_get(dist_txnid, timestamp, p_buf, p_buf_end);
    if (!p_buf) {
        logmsg(LOGMSG_FATAL, "%s: error retrieveing dist-txnid from osql-stream\n", __func__);
        abort();
    }
}

void get_participant_from_rpl(int is_uuid, char *inrpl, int rpllen, char **participant_name, char **participant_tier)
{
    uint8_t *rpl = (uint8_t *)inrpl;
    const uint8_t *p_buf_end = (rpl + rpllen);
    const uint8_t *p_buf = rpl + (is_uuid ? sizeof(osql_uuid_rpl_t) : sizeof(osql_rpl_t));

    p_buf = osqlcomm_participant_type_get(participant_name, participant_tier, p_buf, p_buf_end);
    if (!p_buf) {
        logmsg(LOGMSG_FATAL, "%s: error retrieveing participant from osql-stream\n", __func__);
        abort();
    }
}

int osql_set_usedb(struct ireq *iq, const char *tablename, int tableversion, int step, struct block_err *err)
{
    if (is_tablename_queue(tablename)) {
        iq->usedb = getqueuebyname(tablename);
    } else {
        iq->usedb = get_dbtable_by_name(tablename);
    }

    if (iq->sorese && (iq->sorese->is_coordinator || iq->sorese->is_participant) &&
        !strcmp(tablename, DISTRIBUTED_TRANSACTIONS_TABLE)) {
        logmsg(LOGMSG_INFO, "%s: forbiding access to %s in distributed transaction\n", __func__, tablename);
        iq->usedb = NULL;
    }

    if (iq->usedb == NULL) {
        iq->usedb = iq->origdb;
        logmsg(LOGMSG_INFO, "%s: unable to get usedb for table %.*s\n",
               __func__, (int)strlen(tablename) + 1, tablename);
        return conv_rc_sql2blkop(iq, step, -1, ERR_NO_SUCH_TABLE, err,
                                 tablename, 0);
    }

    // check usedb table version and return verify error if different
    // add/upd/del always follow a usedb opcode
    // thus they will not need to check table version
    if (iq->usedb && iq->usedb->tableversion != tableversion) {
        if (iq->debug)
            reqprintf(iq, "Stale buffer: USEDB version %d vs curr ver %llu\n",
                      tableversion, iq->usedb->tableversion);
        poll(NULL, 0, BDB_ATTR_GET(thedb->bdb_attr, SC_DELAY_VERIFY_ERROR));
        err->errcode = OP_FAILED_VERIFY;
        return ERR_VERIFY;
    }
    return 0;
}

/**
 * Handle the finalize part of a chain of schema changes
 *
 */
void osql_clear_sc_running(struct ireq *iq)
{
    struct schema_change_type *sc = iq->sc_pending;
    while (sc != NULL) {
        sc_set_running(iq, sc, sc->tablename, 0, NULL, 0, __func__, __LINE__);
        sc = sc->sc_next;
    }
}

int osql_finalize_scs(struct ireq *iq, tran_type *trans)
{
    int rc;

    // TODO (NC): Check why iq->sc_pending is not getting set for views
    iq->sc = iq->sc_pending;

    if (!iq->sc)
        return 0;

    while (iq->sc != NULL) {
        if (!iq->sc_locked) {
            /* Lock schema from now on before we finalize any schema changes
             * and hold on to the lock until the transaction commits/aborts.
             */
            bdb_tran_assert_nolocks(thedb->bdb_env, trans);
            wrlock_schema_lk();
            iq->sc_locked = 1;
        }
        if (iq->sc->db)
            iq->usedb = iq->sc->db;
        assert(iq->sc->nothrevent);

        rc = finalize_schema_change(iq, iq->sc_tran);
        iq->usedb = NULL;
        if (rc != SC_OK) {
            /* rollback plan:
             * iq->sc_pending has all schema changes finalized or not
             * schema changes that failed early (example: already running error)
             * are already freed and not in this list anymore
             * backout code will process iq->sc_pending
             * and finaly remove sc_list from llmeta using iq->scs_uuid key
             */
            return ERR_SC;
        }
        if (IS_FASTINIT(iq->sc) && gbl_replicate_local)
            local_replicant_write_clear(iq, trans, iq->sc->db);
        iq->sc = iq->sc->sc_next;
    }

    /* Success, need to publish results in memory */
    iq->sc = iq->sc_pending;
    int error = 0;
    while (iq->sc != NULL) {
        if (iq->sc->publish) {
            error = iq->sc->publish(trans, iq->sc);
            if (error)
                break;
        }
        iq->sc = iq->sc->sc_next;
    }
    if (error) {
        struct schema_change_type *sc = iq->sc_pending;
        while (sc != iq->sc) {
            if (iq->sc->unpublish)  {
                sc->unpublish(sc);
            }
            sc = sc->sc_next;
        }
    }

    if (iq->sc_pending) {
        create_sqlmaster_records(iq->sc_tran);
        create_sqlite_master();
    }

    /* remove scl; the object is keyed by the osql session uuid, saved in
     * iq->scs_uuid -- sc->uuid is only set for TRANLEVEL_SOSQL
     */
    rc = osql_delete_sc_list(iq->scs_uuid, iq->sc_tran);
    if (rc) {
        error = ERR_SC;
    }

    if (!error && gbl_test_sc_finalize_pause_ms > 0) {
        /* test only: leave a window between finalizing and committing */
        logmsg(LOGMSG_USER, "%s: finalized, pausing %d ms before commit\n", __func__, gbl_test_sc_finalize_pause_ms);
        poll(NULL, 0, gbl_test_sc_finalize_pause_ms);
    }

    return error ? ERR_SC : 0;
}

/**
 * Handles each packet and calls record.c functions
 * to apply to received row updates
 *
 */
int osql_process_packet(struct ireq *iq, uuid_t uuid, void *trans, char **pmsg,
                        int msglen, int *flags, int **updCols,
                        blob_buffer_t blobs[MAXBLOBS], int step,
                        struct block_err *err, int *receivedrows)
{
    const uint8_t *p_buf;
    const uint8_t *p_buf_end;
    int rc = 0;
    struct dbtable *db = (iq->usedb) ? iq->usedb : &thedb->static_table;
    const unsigned char tag_name_ondisk[] = ".ONDISK";
    const size_t tag_name_ondisk_len = 8 /*includes NUL*/;
    int type;
    char *msg = *pmsg;
    const uint8_t *p_msg_end;

    if (msglen < (int)sizeof(osql_uuid_rpl_t)) {
        logmsg(LOGMSG_ERROR, "%s: truncated osql message, msglen %d\n",
               __func__, msglen);
        reqerrstr(iq, COMDB2_BLK_RC_BUF_SZ, "truncated osql message");
        return conv_rc_sql2blkop(iq, step, -1, ERR_BADREQ, err, NULL, 0);
    }

    p_msg_end = (const uint8_t *)msg + msglen;

    p_buf = _get_txn_info(msg, &type);

    if (type >= 0 && type < MAX_OSQL_TYPES)
        db->blockosqltypcnt[type]++;
    else
        db->blockosqltypcnt[0]++; /* invalids */

#if DEBUG_REORDER
    const char *osql_reqtype_str(int type);
    DEBUGMSG("osql_process_packet(): processing %s (%d)\n",
             osql_reqtype_str(type), type);
#endif

    switch (type) {
    case OSQL_DONE:
    case OSQL_DONE_SNAP: {
        p_buf_end = p_buf + sizeof(osql_done_t);
        osql_done_t dt = {0};

        if (p_buf_end > p_msg_end)
            goto badmsg;

        p_buf = osqlcomm_done_type_get(&dt, p_buf, p_buf_end);

        if (gbl_enable_osql_logging) {
            uuidstr_t us;
            logmsg(LOGMSG_DEBUG, "%s OSQL_DONE%s %d %d\n",
                   comdb2uuidstr(uuid, us),
                   (type == OSQL_DONE)
                       ? ""
                       : (type == OSQL_DONE_SNAP) ? "_SNAP" : "_STATS",
                   dt.nops, dt.rc);
        }

        /* just in case */
        free_blob_buffers(blobs, MAXBLOBS);

        rc = osql_finalize_scs(iq, trans);
        if (rc != SC_OK) {
            EVENTLOG_DEBUG(
                    uuidstr_t ustr;
                    comdb2uuidstr(uuid, ustr);
                    eventlog_debug("%s:%d uuid %s finalize_schema_change rc %d",
                        __func__, __LINE__, ustr, rc);
                    );
            return ERR_SC;
        }

        // TODO Notify all bpfunc of success

        /* dt.nops carries the possible conversion error index */
        rc = conv_rc_sql2blkop(iq, step, -1, dt.rc, err, NULL, dt.nops);

        if (type == OSQL_DONE_SNAP) {
            snap_uid_t snap_info;
            p_buf_end = (const uint8_t *)msg + msglen;

            /* Initial query effects for a transaction from replicants are
             * received by the master here. With, gbl_master_sends_query_effect
             * enabled, master zeros all the non-select counts and repopulates
             * them as it plows through the transaction's osql stream, and
             * finally sends them to the replicant as part of 'done'.
             */
            p_buf = snap_uid_get(&snap_info, p_buf, p_buf_end);
        }

        if (!rc && gbl_toblock_random_deadlock_trans && (rand() % 100) == 0) {
            logmsg(LOGMSG_USER, "%s throwing random deadlock\n", __func__);
            rc = RC_INTERNAL_RETRY;
        }

        return rc ? rc : OSQL_RC_DONE; /* signal caller done processing this
                                          request */
    }
    case OSQL_USEDB: {
        osql_usedb_t dt = {0};
        p_buf_end = (uint8_t *)p_buf + sizeof(osql_usedb_t);


        /* IDEA: don't store the usedb in the defered_table, rather right before
         * loading a new usedb, process the curret one,
         * this way tmptbl key is 8 bytes smaller
         *
        if (gbl_reorder_on) {
            process_defered_table(iq, ...);
        }
        */
        if (p_buf_end > p_msg_end)
            goto badmsg;

        const char *tablename = (const char *)osqlcomm_usedb_type_get(&dt, p_buf, p_buf_end);

        if (dt.tablenamelen == 0 ||
            dt.tablenamelen > p_msg_end - (const uint8_t *)tablename ||
            tablename[dt.tablenamelen - 1] != '\0')
            goto badmsg;

        if (iq->usedb && strcmp(iq->usedb->tablename, tablename) == 0) {
            assert(bdb_has_trans_tablename_locked(thedb->bdb_env, tablename, trans, TABLENAME_LOCKED_READ));
            return 0; /* already have tbl lock from before */
        }

        // get table lock
        rc = bdb_lock_tablename_read(thedb->bdb_env, tablename, trans);
        if (rc == BDBERR_DEADLOCK) {
            if (iq->debug)
                reqprintf(iq, "LOCK TABLE READ DEADLOCK");
            return RC_INTERNAL_RETRY;
        } else if (rc) {
            if (iq->debug)
                reqprintf(iq, "LOCK TABLE READ ERROR: %d", rc);
            return ERR_INTERNAL;
        }
        assert(bdb_has_trans_tablename_locked(thedb->bdb_env, tablename, trans, TABLENAME_LOCKED_READ));

        if (gbl_enable_osql_logging) {
            uuidstr_t us = {0};
            logmsg(LOGMSG_DEBUG, "%s OSQL_USEDB %*.s\n",
                   comdb2uuidstr(uuid, us), dt.tablenamelen, tablename);
        }

        rc = osql_set_usedb(iq, tablename, dt.tableversion, step, err);
        EVENTLOG_DEBUG(
            uuidstr_t ustr;
            comdb2uuidstr(uuid, ustr);
            eventlog_debug("%s:%d uuid %s usedb %s rc %d", __func__, __LINE__, ustr, tablename, rc);
        );
        if (rc) {
            return rc;
        }
    } break;
    case OSQL_DBQ_CONSUME: {
        genid_t *genid = (genid_t *)p_buf;

        p_buf_end = p_buf + sizeof(genid_t);
        if (p_buf_end > p_msg_end)
            goto badmsg;

        rc = dbq_consume_genid(iq, trans, 0, *genid);
        EVENTLOG_DEBUG(
            uuidstr_t ustr;
            comdb2uuidstr(uuid, ustr);
            eventlog_debug("%s:%d uuid %s dbq_consume %"PRIx64" rc %d", __func__, __LINE__, ustr, *genid, rc);
        );

        if (rc != 0) {
            if (rc != RC_INTERNAL_RETRY) logmsg(LOGMSG_ERROR, "%s: dbq_consume rc:%d\n", __func__, rc);
            return rc;
        }
        break;
    }
    case OSQL_DELREC:
    case OSQL_DELETE: {
        osql_del_t dt;
        int recv_dk = (type == OSQL_DELETE);
        if (recv_dk)
            p_buf_end = p_buf + sizeof(osql_del_t);
        else
            p_buf_end = p_buf + sizeof(osql_del_t) - sizeof(unsigned long long);

        if (p_buf_end > p_msg_end)
            goto badmsg;

        p_buf =
            (uint8_t *)osqlcomm_del_type_get(&dt, p_buf, p_buf_end, recv_dk);

        if (!recv_dk)
            dt.dk = -1ULL;

        if (gbl_enable_osql_logging) {
            unsigned long long lclgenid = bdb_genid_to_host_order(dt.genid);
            uuidstr_t us;
            logmsg(LOGMSG_DEBUG, "%s %s %llx (2:%lld)\n",
                   comdb2uuidstr(uuid, us),
                   recv_dk ? "OSQL_DELETE" : "OSQL_DELREC", lclgenid, lclgenid);
        }

        /* has this genid been written by this transaction? */
        if (iq->vfy_genid_track) {
            unsigned long long *g = hash_find(iq->vfy_genid_hash, &dt.genid);

            /* punt immediately with uncommittable txn */
            if (g) {
                rc = ERR_UNCOMMITTABLE_TXN;
                reqerrstr(iq, COMDB2_DEL_RC_INVL_KEY,
                          "uncommittable txn on del genid=%llx rc=%d",
                          bdb_genid_to_host_order(dt.genid), rc);
                err->blockop_num = step;
                err->ixnum = 0;
                err->errcode = ERR_UNCOMMITTABLE_TXN;

                EVENTLOG_DEBUG(
                    uuidstr_t ustr;
                    comdb2uuidstr(uuid, ustr);
                    eventlog_debug("%s:%d uuid %s uncommittable genid %"PRIx64" rc %d", __func__, __LINE__, ustr, dt.genid, rc);
                );
                return rc;
            }

            /* allocate it */
            g = pool_getablk(iq->vfy_genid_pool);
            memcpy(g, &dt.genid, sizeof(unsigned long long));
            hash_add(iq->vfy_genid_hash, g);
        }

        int locflags = RECFLAGS_DONT_LOCK_TBL;
        int isqueue;

        isqueue = is_tablename_queue(iq->usedb->tablename);
        rc = isqueue
            ? dbq_consume_genid(iq, trans, 0, dt.genid)
            : del_record(iq, trans, NULL, 0, dt.genid, dt.dk, &err->errcode, &err->ixnum, BLOCK2_DELKL, locflags);

        EVENTLOG_DEBUG(
            uuidstr_t ustr;
            comdb2uuidstr(uuid, ustr);
            eventlog_debug("%s:%d uuid %s %s genid %"PRIx64" rc %d", __func__, __LINE__, ustr, isqueue ? "dbq_consume_genid" : "del_record", dt.genid, rc);
        );

        if (iq->idxInsert || iq->idxDelete) {
            free_cached_idx(iq->idxInsert);
            free_cached_idx(iq->idxDelete);
            free(iq->idxInsert);
            free(iq->idxDelete);
            iq->idxInsert = iq->idxDelete = NULL;
        }

        if (rc != 0) {
            if (rc != RC_INTERNAL_RETRY) {
                errstat_cat_strf(&iq->errstat, " unable to delete genid =%llx rc=%d", bdb_genid_to_host_order(dt.genid),
                                 rc);
            }

            return rc; /*this is blkproc rc */
        }

        if (IQ_HAS_SNAPINFO(iq)) {
            IQ_SNAPINFO(iq)->effects.num_deleted++;
        }
        (*receivedrows)++;
    } break;
    case OSQL_UPDSTAT: {
        /* this opcode was used to insert/update into btree new stat1/2/4 record
         * but since we changed the way we backup stats (used to be in llmeta)
         * this opcode is only used to reload stats now
         */
        iq->osql_flags |= OSQL_FLAGS_ANALYZE;
    } break;
    case OSQL_INSREC:
    case OSQL_INSERT: {
        osql_ins_t dt;
        unsigned char *pData = NULL;
        int rrn = 0;
        unsigned long long newgenid = 0;
        int is_legacy = (type == OSQL_INSREC);

        const uint8_t *p_buf_end;
        if (is_legacy)
            p_buf_end = p_buf + OSQLCOMM_INS_LEGACY_TYPE_LEN;
        else
            p_buf_end = p_buf + OSQLCOMM_INS_TYPE_LEN;

        if (p_buf_end > p_msg_end)
            p_buf_end = p_msg_end;

        pData =
            (uint8_t *)osqlcomm_ins_type_get(&dt, p_buf, p_buf_end, is_legacy);

        if (!pData || dt.nData < 0 || dt.nData > p_msg_end - pData)
            goto badmsg;

        if (gbl_enable_osql_logging) {
            int jj = 0;
            uuidstr_t us;
            logmsg(LOGMSG_DEBUG, "%s %s [\n",
                   comdb2uuidstr(uuid, us),
                   is_legacy ? "OSQL_INSREC" : "OSQL_INSERT");
            for (jj = 0; jj < dt.nData; jj++)
                logmsg(LOGMSG_DEBUG, "%02x", pData[jj]);

            logmsg(LOGMSG_DEBUG, "\n] -> ");
        }

        int addflags = RECFLAGS_DYNSCHEMA_NULLS_ONLY | RECFLAGS_DONT_LOCK_TBL;
        if (!iq->sorese->is_delayed && iq->usedb->n_constraints == 0 &&
            gbl_goslow == 0) {
            addflags |= RECFLAGS_NO_CONSTRAINTS;
        } else {
            iq->sorese->is_delayed = 1;
        }

        rc = add_record(iq, trans, tag_name_ondisk,
                        tag_name_ondisk + tag_name_ondisk_len, /*tag*/
                        pData, pData + dt.nData,               /*dta*/
                        NULL,            /*nulls, no need as no
                                           ctag2stag is called */
                        blobs, MAXBLOBS, /*blobs*/
                        &err->errcode, &err->ixnum, &rrn, &newgenid, /*new id*/
                        dt.dk, BLOCK2_ADDKL, step, addflags,
                        dt.upsert_flags); /* do I need this?*/

        EVENTLOG_DEBUG(
            uuidstr_t ustr;
            comdb2uuidstr(uuid, ustr);
            eventlog_debug("%s:%d uuid %s add_record genid %"PRIx64" rc %d errcode %d flags %x upsert_flags %x vfy_idx_track %d dup_key_insert %d upsert_idx %d force_verify %d", __func__, __LINE__, ustr, newgenid, rc,
                           err->errcode, dt.flags, dt.upsert_flags, iq->vfy_genid_track, iq->dup_key_insert, dt.upsert_flags >> 8, dt.upsert_flags & OSQL_FORCE_VERIFY);
        );

        free_blob_buffers(blobs, MAXBLOBS);
        if (iq->idxInsert || iq->idxDelete) {
            free_cached_idx(iq->idxInsert);
            free_cached_idx(iq->idxDelete);
            free(iq->idxInsert);
            free(iq->idxDelete);
            iq->idxInsert = iq->idxDelete = NULL;
        }

        if (gbl_enable_osql_logging) {
            unsigned long long lclgenid = bdb_genid_to_host_order(newgenid);
            logmsg(LOGMSG_DEBUG, " %llx (%d:%lld)\n", lclgenid, rrn, lclgenid);
        }

        if (rc != 0) {
            if (err->errcode == OP_FAILED_UNIQ) {
                if (iq->vfy_idx_track == 1 && iq->dup_key_insert == 1) {
                    rc = ERR_UNCOMMITTABLE_TXN;
                    reqerrstr(iq, COMDB2_CSTRT_RC_DUP, "Transaction is uncommittable: "
                                                       "Duplicate insert on key '%s' "
                                                       "in table '%s' index %d",
                          get_keynm_from_db_idx(iq->usedb, err->ixnum),
                          iq->usedb->tablename, err->ixnum);
                    err->errcode = ERR_UNCOMMITTABLE_TXN;
                    goto done_delete;
                }

                if (upsert_collision_should_force_verify_error(dt.upsert_flags, err->ixnum)) {
                    err->errcode = OP_FAILED_VERIFY;
                    rc = ERR_VERIFY;
                }

                if ((dt.upsert_flags & OSQL_IGNORE_FAILURE) != 0) {
                    const int upsert_idx = dt.upsert_flags >> 8;
                    if (upsert_idx == MAXINDEX + 1) {
                        /* We're asked to ignore DUPs for all unique indices, no insert took place.*/
                        err->errcode = 0;
                        rc = 0;
                        goto done_delete;
                    } else if ((dt.upsert_flags & OSQL_FORCE_VERIFY) == 1) {
                        err->errcode = 0;
                        rc = 0;
                        goto done_delete;
                    } else if (upsert_idx == err->ixnum) {
                        /* We're asked to ignore DUPs for this particular * index, no insert took place.*/
                        err->errcode = 0;
                        rc = 0;
                        goto done_delete;
                    }
                }

                if (rc != ERR_VERIFY) {
                    /* this can happen if we're skipping delayed key adds */
                    reqerrstr(iq, COMDB2_CSTRT_RC_DUP, "add key constraint "
                                                       "duplicate key '%s' on "
                                                       "table '%s' index %d",
                              get_keynm_from_db_idx(iq->usedb, err->ixnum),
                              iq->usedb->tablename, err->ixnum);
                }
            } else if (rc != RC_INTERNAL_RETRY) {
                errstat_cat_strf(&iq->errstat, " unable to add record rc = %d",
                                 rc);
            }

            if (gbl_enable_osql_logging)
                logmsg(LOGMSG_DEBUG,
                       "Added new record failed, rrn = %d, newgenid=%llx\n",
                       rrn, bdb_genid_to_host_order(newgenid));

            if (0) {
done_delete:
                EVENTLOG_DEBUG(
                    uuidstr_t ustr;
                    comdb2uuidstr(uuid, ustr);
                    eventlog_debug("%s:%d uuid %s add_record genid %"PRIx64" rc adjusted to %d", __func__, __LINE__, ustr, newgenid, rc);
                );
                return rc;
            }

            return rc; /*this is blkproc rc */
        } else {
            if (gbl_enable_osql_logging)
                logmsg(LOGMSG_DEBUG,
                       "Added new record rrn = %d, newgenid=%llx\n", rrn,
                       bdb_genid_to_host_order(newgenid));
        }
#if DEBUG_REORDER
        logmsg(LOGMSG_DEBUG,
               "REORDER: Added new record rrn = %d, newgenid=%llx\n", rrn,
               bdb_genid_to_host_order(newgenid));
#endif

        if (IQ_HAS_SNAPINFO(iq)) {
            IQ_SNAPINFO(iq)->effects.num_inserted++;
        }
        (*receivedrows)++;
    } break;
    case OSQL_STARTGEN: {
        osql_startgen_t dt = {0};
        uint32_t cur_gen;
        const uint8_t *p_buf_end;
        p_buf_end = p_buf + sizeof(osql_startgen_t);
        if (p_buf_end > p_msg_end)
            goto badmsg;
        osqlcomm_startgen_type_get(&dt, p_buf, p_buf_end);
        cur_gen = bdb_get_rep_gen(thedb->bdb_env);
        if (cur_gen != dt.start_gen) {
            err->errcode = OP_FAILED_VERIFY;
            uuidstr_t us;
            logmsg(LOGMSG_DEBUG,
                   "%s Startgen check failed, start_gen "
                   "%u, cur_gen %u\n",
                   comdb2uuidstr(uuid, us), dt.start_gen, cur_gen);
            return ERR_VERIFY;
        }
    } break;

    case OSQL_CHECKS: {
        if (p_buf + sizeof(osql_checks_t) > p_msg_end)
            goto badmsg;
        buf_get(&iq->check_bits, sizeof(iq->check_bits), p_buf, p_msg_end);
    } break;

    case OSQL_FINGERPRINT: {
        osql_fingerprint_t dt = {{0}};
        const uint8_t *p_buf_end = p_buf + sizeof(osql_fingerprint_t);
        if (p_buf_end > p_msg_end)
            goto badmsg;
        if (!osqlcomm_fingerprint_type_get(&dt, p_buf, p_buf_end)) {
            logmsg(LOGMSG_ERROR, "%s: failed to read OSQL_FINGERPRINT\n", __func__);
            break;
        }
        /* Arm this thread; cleared once the session finishes applying. */
        bdb_fingerprint_rtstats_set_write(dt.fingerprint, FINGERPRINTSZ, fingerprint_has_main_entry(dt.fingerprint));

        /* Latch the most recent one for comdb2_active_osqls. */
        if (iq->sorese)
            osql_sess_set_fingerprint(iq->sorese, dt.fingerprint);

        /* Relay to the replicants, which redo this work from the log. Purely
         * diagnostic, so a failure here must not fail the transaction. */
        if (gbl_log_fingerprint && trans) {
            int fingerprint_bdberr = 0;
            if (bdb_llog_fingerprint_tran(thedb->bdb_env, trans, dt.fingerprint, &fingerprint_bdberr) != 0) {
                logmsg(LOGMSG_ERROR, "%s: failed to log fingerprint, bdberr %d\n", __func__, fingerprint_bdberr);
            }
        }
    } break;

    case OSQL_CLIENTINFO: {
        osql_clientinfo_t dt = {0};
        const uint8_t *p_buf_end = p_buf + sizeof(osql_clientinfo_t);
        if (p_buf_end > p_msg_end)
            goto badmsg;

        /* taskname is returned in place and runs past the fixed part, so bound
         * it against the whole message -- as OSQL_USEDB does for tablename. */
        const char *taskname = (const char *)osqlcomm_clientinfo_type_get(&dt, p_buf, p_buf_end);
        if (taskname == NULL)
            goto badmsg;
        if (dt.tasknamelen <= 0 || dt.tasknamelen > p_msg_end - (const uint8_t *)taskname ||
            taskname[dt.tasknamelen - 1] != '\0')
            goto badmsg;

        /* Purely diagnostic; never fails the transaction. */
        if (iq->sorese)
            osql_sess_set_clientinfo(iq->sorese, taskname, dt.pid);

        /* Relay to the replicants for comdb2_replication. The origin host comes
         * from the session -- the replicant has no other way to learn it. */
        if (gbl_log_clientinfo && trans) {
            int clientinfo_bdberr = 0;
            const char *host = (iq->sorese && iq->sorese->target_host) ? iq->sorese->target_host : "";
            if (bdb_llog_clientinfo_tran(thedb->bdb_env, trans, taskname, host, dt.pid, &clientinfo_bdberr) != 0) {
                logmsg(LOGMSG_ERROR, "%s: failed to log clientinfo, bdberr %d\n", __func__, clientinfo_bdberr);
            }
        }
    } break;

    case OSQL_UPDREC:
    case OSQL_UPDATE: {
        osql_upd_t dt;
        const uint8_t *p_buf_end;
        unsigned char *pData;
        int rrn = 2;
        unsigned long long genid;
        int recv_dk = (type == OSQL_UPDATE);
        if (recv_dk)
            p_buf_end = p_buf + sizeof(osql_upd_t);
        else
            p_buf_end = p_buf + sizeof(osql_upd_t) -
                        sizeof(unsigned long long) - sizeof(unsigned long long);

        if (p_buf_end > p_msg_end)
            goto badmsg;

        pData =
            (uint8_t *)osqlcomm_upd_type_get(&dt, p_buf, p_buf_end, recv_dk);

        if (dt.nData < 0 || dt.nData > p_msg_end - pData)
            goto badmsg;

        if (!recv_dk) {
            dt.ins_keys = -1ULL;
            dt.del_keys = -1ULL;
        }
        genid = dt.genid;

        if (gbl_debug_invalid_genid == 1) {
            genid++;
        }

        if (gbl_enable_osql_logging) {
            int jj = 0;
            uuidstr_t us;
            logmsg(LOGMSG_DEBUG,
                   "%s OSQL_UPDREC rrn = %d, genid = %llx[\n",
                   comdb2uuidstr(uuid, us), rrn,
                   bdb_genid_to_host_order(genid));
            for (jj = 0; jj < dt.nData; jj++)
                logmsg(LOGMSG_DEBUG, "%02x", pData[jj]);
            logmsg(LOGMSG_DEBUG, "\n] -> ");
        }

        /* has this genid been written by this transaction? */
        if (iq->vfy_genid_track) {
            unsigned long long *g = hash_find(iq->vfy_genid_hash, &genid);

            /* punt immediately with uncommittable txn */
            if (g) {
                rc = ERR_UNCOMMITTABLE_TXN;
                reqerrstr(iq, COMDB2_UPD_RC_INVL_KEY,
                          "uncommittable txn on upd genid=%llx rc=%d",
                          bdb_genid_to_host_order(genid), rc);
                err->blockop_num = step;
                err->ixnum = 0;
                err->errcode = ERR_UNCOMMITTABLE_TXN;

                EVENTLOG_DEBUG(
                    uuidstr_t ustr;
                    comdb2uuidstr(uuid, ustr);
                    eventlog_debug("%s:%d uuid %s uncommittable genid %"PRIx64" rc %d", __func__, __LINE__, ustr, genid, rc);
                );

                return rc;
            }

            /* allocate it */
            g = pool_getablk(iq->vfy_genid_pool);
            memcpy(g, &genid, sizeof(unsigned long long));
            hash_add(iq->vfy_genid_hash, g);
        }

#ifndef NDEBUG
        /* Sanity check the osql blob optimization. */
        if (*flags & OSQL_PROCESS_FLAGS_BLOB_OPTIMIZATION) {
            int ncols;

            assert(*updCols != NULL);
            ncols = (*updCols)[0];

            /* Make sure this is sane before sending to upd_record. */
            for (int ii = 0; ii < MAXBLOBS; ii++) {
                if (-2 == blobs[ii].length) {
                    int idx = get_schema_blob_field_idx(iq->usedb, ".ONDISK", ii);
                    assert(idx < ncols);
                    assert(-1 == (*updCols)[idx + 1]);
                }
            }
        }
#endif

        int locflags =
            RECFLAGS_DYNSCHEMA_NULLS_ONLY | RECFLAGS_DONT_LOCK_TBL |
            RECFLAGS_DONT_SKIP_BLOBS; /* because we only receive info about
                                        blobs that should exist in the new
                                        record, override the update
                                        function's default behaviour and
                                        have it erase any blobs that havent been
                                        collected. */
        uint64_t oldgenid = genid;

        rc = upd_record(iq, trans, NULL, rrn, genid, tag_name_ondisk,
                        tag_name_ondisk + tag_name_ondisk_len, /*tag*/
                        pData, pData + dt.nData,               /* rec */
                        NULL, NULL,                            /* vrec */
                        NULL, /*nulls, no need as no
                                ctag2stag is called */
                        *updCols, blobs, MAXBLOBS, &genid, dt.ins_keys,
                        dt.del_keys, &err->errcode, &err->ixnum, BLOCK2_UPDKL,
                        step, locflags);

        EVENTLOG_DEBUG(
             uuidstr_t ustr;
             comdb2uuidstr(uuid, ustr);
             eventlog_debug("%s:%d uuid %s upd_record genid %"PRIx64"->%"PRIx64" rc %d", __func__, __LINE__, ustr, oldgenid, genid, rc);
        );


        free_blob_buffers(blobs, MAXBLOBS);
        if (iq->idxInsert || iq->idxDelete) {
            free_cached_idx(iq->idxInsert);
            free_cached_idx(iq->idxDelete);
            free(iq->idxInsert);
            free(iq->idxDelete);
            iq->idxInsert = iq->idxDelete = NULL;
        }

        if (*updCols) {
            free(*updCols);
            *updCols = NULL;
            /* reset blob optimization, just in case; should
               be enabled by a new updCols
             */
            *flags = (*flags) & (!OSQL_PROCESS_FLAGS_BLOB_OPTIMIZATION);
        }

        if (gbl_enable_osql_logging) {
            unsigned long long lclgenid = bdb_genid_to_host_order(genid);
            logmsg(LOGMSG_DEBUG, " %llx (%d:%lld)\n", lclgenid, rrn, lclgenid);
        }

        if (rc != 0) {
            if (rc != RC_INTERNAL_RETRY) {
                errstat_cat_strf(&iq->errstat,
                                 " unable to update record rc = %d", rc);
            }
            if (gbl_enable_osql_logging)
                logmsg(LOGMSG_DEBUG,
                       "Updated record failed, rrn = %d, genid=%llx\n", rrn,
                       bdb_genid_to_host_order(genid));
            return rc;
        } else if (gbl_enable_osql_logging)
            logmsg(LOGMSG_DEBUG, "Updated record rrn = %d, genid=%llx\n", rrn,
                   bdb_genid_to_host_order(genid));

        if (IQ_HAS_SNAPINFO(iq)) {
            IQ_SNAPINFO(iq)->effects.num_updated++;
        }
        (*receivedrows)++;
    } break;
    case OSQL_UPDCOLS: {
        osql_updcols_t dt = {0};
        const uint8_t *p_buf_end = p_buf + sizeof(osql_updcols_t);
        int i;

        if (p_buf_end > p_msg_end)
            goto badmsg;

        p_buf = (uint8_t *)osqlcomm_updcols_type_get(&dt, p_buf, p_buf_end);

        if (dt.ncols <= 0 ||
            dt.ncols > (p_msg_end - p_buf_end) / (int)sizeof(int))
            goto badmsg;

        if (NULL != *updCols) {
            logmsg(LOGMSG_WARN, "%s recieved multiple update columns!  (ignoring duplicates)\n",
                __func__);
        } else {
            int sz = sizeof(int) * (dt.ncols + 1);
            *updCols = (int *)malloc(sz);

            if (!*updCols) {
                logmsg(LOGMSG_ERROR, "%s failed to allocate memory for an upd_cols "
                                "request, size %d\n",
                        __func__, sz);
                return conv_rc_sql2blkop(iq, step, -1, ERR_INTERNAL, err, NULL,
                                         0);
            }
            (*updCols)[0] = dt.ncols;

            /* reset to the end of the column list */
            p_buf_end = p_buf + sizeof(int) * dt.ncols;
            for (i = 0; i < dt.ncols; i++) {
                p_buf = (uint8_t *)buf_get(&(*updCols)[i + 1], sizeof(int),
                                           p_buf, p_buf_end);
            }

            if (!p_buf) {
                free(*updCols);
                *updCols = NULL;
                goto badmsg;
            }

            if (gbl_enable_osql_logging) {
                int jj;
                uuidstr_t us;
                logmsg(LOGMSG_DEBUG, "%s OSQL_UPDCOLS %d [\n",
                       comdb2uuidstr(uuid, us), dt.ncols);
                for (jj = 0; jj < dt.ncols; jj++)
                    logmsg(LOGMSG_DEBUG, "%d ", (*updCols)[jj + 1]);
                logmsg(LOGMSG_DEBUG, "\n");
            }
        }
        EVENTLOG_DEBUG(
             uuidstr_t ustr;
             comdb2uuidstr(uuid, ustr);
             eventlog_debug("%s:%d uuid %s updcols", __func__, __LINE__, ustr);
        );
    } break;
    case OSQL_SERIAL:
    case OSQL_SELECTV: {
        uint8_t *p_buf = (uint8_t *)&((osql_serial_uuid_rpl_t *)msg)->dt;
        uint8_t *p_buf_end = p_buf + sizeof(osql_serial_t);
        osql_serial_t dt = {0};
        CurRangeArr *arr;

        if (p_buf_end > p_msg_end)
            goto badmsg;

        p_buf = (uint8_t *)osqlcomm_serial_type_get(&dt, p_buf, p_buf_end);

        if (dt.buf_size < 0 || dt.buf_size > p_msg_end - p_buf ||
            dt.arr_size < 0)
            goto badmsg;

        arr = malloc(sizeof(CurRangeArr));
        currangearr_init(arr);

        arr->file = dt.file;
        arr->offset = dt.offset;

        p_buf_end = p_buf + dt.buf_size;

        p_buf = (uint8_t *)serial_readset_get(arr, dt.buf_size, dt.arr_size,
                                              p_buf, p_buf_end);

        if (!p_buf) {
            currangearr_free(arr);
            goto badmsg;
        }

        /* build up range hash */
        currangearr_build_hash(arr);
        if (type == OSQL_SERIAL) {
            iq->arr = arr;

        }
        else {
            iq->selectv_arr = arr;
        }

        if (gbl_enable_osql_logging) {
            uuidstr_t us;
            logmsg(LOGMSG_DEBUG, "%s %s %d %d_%d_%d\n",
                   comdb2uuidstr(uuid, us),
                   (type == OSQL_SERIAL) ? "OSQL_SERIAL" : "OSQL_SELECTV",
                   dt.buf_size, dt.arr_size, dt.file, dt.offset);
        }
        EVENTLOG_DEBUG(
             uuidstr_t ustr;
             comdb2uuidstr(uuid, ustr);
             eventlog_debug("%s:%d uuid %s serial/selectv", __func__, __LINE__, ustr);
        );
    } break;
    case OSQL_DELIDX:
    case OSQL_INSIDX: {
        osql_index_t dt = {0};
        unsigned char *pData = NULL;
        int isDelete = (type == OSQL_DELIDX);
        const uint8_t *p_buf_end;
        uint8_t *pIdx = NULL;

        p_buf_end = p_buf + sizeof(osql_index_t);

        if (p_buf_end > p_msg_end)
            goto badmsg;

        pData = (uint8_t *)osqlcomm_index_type_get(&dt, p_buf, p_buf_end);

        if (dt.ixnum < 0 || dt.ixnum >= MAXINDEX || dt.nData < 0 ||
            dt.nData > p_msg_end - pData)
            goto badmsg;

        if (gbl_enable_osql_logging) {
            int jj = 0;
            uuidstr_t us;
            logmsg(LOGMSG_DEBUG, "%s %s ixnum %d [\n",
                   comdb2uuidstr(uuid, us),
                   isDelete ? "OSQL_DELIDX" : "OSQL_INSIDX", dt.ixnum);
            for (jj = 0; jj < dt.nData; jj++)
                logmsg(LOGMSG_DEBUG, "%02x", pData[jj]);

            logmsg(LOGMSG_DEBUG, "]\n");
        }
        if (!iq->idxInsert && !iq->idxDelete) {
            iq->idxInsert = calloc(MAXINDEX, sizeof(uint8_t *));
            iq->idxDelete = calloc(MAXINDEX, sizeof(uint8_t *));
            if (!iq->idxInsert || !iq->idxDelete) {
                logmsg(LOGMSG_ERROR, "%s failed to allocated indexes\n", __func__);
                return ERR_INTERNAL;
            }
        }
        if (isDelete)
            iq->idxDelete[dt.ixnum] = pIdx = malloc(dt.nData);
        else
            iq->idxInsert[dt.ixnum] = pIdx = malloc(dt.nData);
        if (pIdx == NULL) {
            logmsg(LOGMSG_ERROR, "%s failed to allocated indexes data, len %d\n",
                    __func__, dt.nData);
            return ERR_INTERNAL;
        }
        EVENTLOG_DEBUG(
             uuidstr_t ustr;
             comdb2uuidstr(uuid, ustr);
             eventlog_debug("%s:%d uuid %s %s ix %d seq %"PRIx64"", __func__, __LINE__, ustr, isDelete ? "osql_delidx" : "osql_insidx", dt.ixnum, dt.seq);
        );
        memcpy(pIdx, pData, dt.nData);
    } break;
    case OSQL_QBLOB: {
        osql_qblob_t dt = {0};
        const uint8_t *p_buf_end = p_buf + sizeof(osql_qblob_t);

        if (p_buf_end > p_msg_end)
            goto badmsg;

        const uint8_t *blob = osqlcomm_qblob_type_get(&dt, p_buf, p_buf_end);

        if (dt.bloblen > p_msg_end - blob)
            goto badmsg;

        int odhready = (dt.id & OSQL_BLOB_ODH_BIT);

        dt.id &= ~OSQL_BLOB_ODH_BIT;

        if (iq->debug)
            reqprintf(iq, "OSQL_QBLOB id %d seq %llu bloblen %d odh %d", dt.id, dt.seq, dt.bloblen, odhready ? 1 : 0);

        if (dt.id < 0 || dt.id >= MAXBLOBS) {
            uuidstr_t us;
            if (iq->debug)
                reqprintf(iq, "QBLOB ID OUT OF RANGE %d (0..%d)", dt.id, MAXBLOBS - 1);
            logmsg(LOGMSG_ERROR,
                   "%s %s OSQL_QBLOB blob id %d out of range, failing the "
                   "transaction\n",
                   __func__, comdb2uuidstr(uuid, us), dt.id);
            reqerrstr(iq, COMDB2_ADD_RC_INVL_BLOB, "blob id %d out of range (0..%d)", dt.id, MAXBLOBS - 1);
            return conv_rc_sql2blkop(iq, step, -1, ERR_BADREQ, err, NULL, 0);
        }

        if (gbl_enable_osql_logging) {
            int jj = 0;
            uuidstr_t us;
            logmsg(LOGMSG_DEBUG, "%s OSQL_QBLOB %d %d [\n",
                   comdb2uuidstr(uuid, us), dt.id, dt.bloblen);
            for (jj = 0; jj < dt.bloblen; jj++)
                logmsg(LOGMSG_DEBUG, "%02x", blob[jj]);
            logmsg(LOGMSG_DEBUG, "\n]");
        }

        if (blobs[dt.id].exists) {
            if (iq->debug)
                reqprintf(iq, "QBLOB DUPLICATE ID %d (ignored)", dt.id);
            logmsg(LOGMSG_ERROR, 
                    "%s received a duplicated blob id %d! (ignoring duplicates)\n",
                    __func__, dt.id);
        }
        /* Blob isn't used so we sent a short token rather than the entire blob.
           */
        else if (dt.bloblen == OSQL_BLOB_FILLER_LENGTH) {
            if (iq->debug)
                reqprintf(iq, "QBLOB FILLER ID %d", dt.id);
            *flags |= OSQL_PROCESS_FLAGS_BLOB_OPTIMIZATION;
            blobs[dt.id].length = dt.bloblen;
            blobs[dt.id].exists = 1;
            blobs[dt.id].data = NULL;
            blobs[dt.id].collected = 1;
        } else {
            if (odhready)
                blobs[dt.id].odhind = (dt.id | OSQL_BLOB_ODH_BIT);
            blobs[dt.id].length = dt.bloblen;

            if (dt.bloblen >= 0) {
                blobs[dt.id].exists = 1;
                if (dt.bloblen > 0) {
                    blobs[dt.id].qblob = msg;
                    blobs[dt.id].data = (char *)blob;
                    blobs[dt.id].collected = dt.bloblen;
                    /* Take ownership.
                       It will be freed in free_blob_buffers(). */
                    *pmsg = NULL;
                } else {
                    blobs[dt.id].collected = 1;
                }

            } else {
                /* null blob */
                if (iq->debug)
                    reqprintf(iq, "QBLOB NULL ID %d", dt.id);
                blobs[dt.id].exists = 0;
                blobs[dt.id].data = NULL;
                blobs[dt.id].length = 0;
                blobs[dt.id].collected = 1;
            }
        }
        EVENTLOG_DEBUG(
             uuidstr_t ustr;
             comdb2uuidstr(uuid, ustr);
             eventlog_debug("%s:%d uuid %s blob id %d len %d", __func__, __LINE__, ustr, dt.id, dt.bloblen);
        );
    } break;
    case OSQL_DBGLOG: {
        osql_dbglog_t dbglog = {0};
        const uint8_t *p_buf = (const uint8_t *)msg;
        const uint8_t *p_buf_end = p_buf + sizeof(osql_dbglog_t);

        if (p_buf_end > p_msg_end)
            goto badmsg;

        osqlcomm_dbglog_type_get(&dbglog, p_buf, p_buf_end);

        if (!iq->dbglog_file)
            iq->dbglog_file = open_dbglog_file(dbglog.dbglog_cookie);

        dbglog_init_write_counters(iq);
        iq->queryid = dbglog.queryid;
    } break;
    case OSQL_RECGENID: {
        osql_recgenid_t dt = {0};
        int bdberr = 0;
        unsigned long long lclgenid;

        const uint8_t *p_buf_end = p_buf + sizeof(osql_recgenid_t);

        if (p_buf_end > p_msg_end)
            goto badmsg;

        osqlcomm_recgenid_type_get(&dt, p_buf, p_buf_end);

        lclgenid = bdb_genid_to_host_order(dt.genid);

        if (gbl_selectv_writelock)
            rc = ix_check_genid_wl(iq, trans, dt.genid, &bdberr);
        else
            rc = ix_check_genid(iq, trans, dt.genid, &bdberr);

        if (gbl_enable_osql_logging) {
            uuidstr_t us;
            logmsg(LOGMSG_DEBUG,
                   "%s OSQL_RECGENID %llx (%llu) -> rc = %d\n",
                   comdb2uuidstr(uuid, us), lclgenid, lclgenid, rc);
        }

        /* was error? verify error ? */
        if (rc != 1) {
            if ((bdberr == 0 && rc == 0) || (bdberr == IX_PASTEOF && rc == -1) || (bdberr == IX_EMPTY && rc == -1)) {
                /* verify error */
                err->ixnum = -1; /* data */
                err->errcode = ERR_CONSTR;
                /* we need to make error trace generic so we can test it;
                   keep the details in ctrace file */
                ctrace("constraints error, no genid %llx (%llu)\n", lclgenid,
                       lclgenid);
                reqerrstr(iq, COMDB2_CSTRT_RC_INVL_REC,
                          "constraints error, no genid");

                rc = ERR_CONSTR;
                goto done_recgenid;
            }

            if (bdberr != RC_INTERNAL_RETRY) {
                reqerrstr(iq, COMDB2_DEL_RC_INVL_KEY,
                          "unable to find genid =%llx rc=%d", lclgenid, bdberr);
            }

            rc = bdberr; /*this is blkproc rc */
            goto done_recgenid;
        }

        if (0) {
        done_recgenid:
            EVENTLOG_DEBUG(
                uuidstr_t ustr;
                comdb2uuidstr(uuid, ustr);
                eventlog_debug("%s:%d uuid %s recgenid %"PRIx64" rc %d", __func__, __LINE__, ustr, dt.genid, rc);
            );
            return rc;
        }

        EVENTLOG_DEBUG(
            uuidstr_t ustr;
            comdb2uuidstr(uuid, ustr);
            eventlog_debug("%s:%d uuid %s recgenid %"PRIx64" rc %d", __func__, __LINE__, ustr, dt.genid, rc);
        );
    } break;
    case OSQL_SCHEMACHANGE: {
        /* handled in osql_process_schemachange */
        return 0;
    } break;

    case OSQL_DIST_TXNID:
    case OSQL_PARTICIPANT:
    case OSQL_PREPARE: {
        /* handled in pre_process_saveop */
        return 0;
    } break;

    case OSQL_BPFUNC: {
        const uint8_t *p_buf_end = p_msg_end;
        osql_bpfunc_t *rpl = NULL;

        const uint8_t *n_p_buf = osqlcomm_bpfunc_type_get(&rpl, p_buf, p_buf_end);

        if (n_p_buf && rpl) {
            bpfunc_lstnode_t *lnode;
            bpfunc_t *func = NULL;
            bpfunc_info info;

            info.iq = iq;
            int rst = bpfunc_prepare(&func, rpl->data_len, rpl->data, &info);
            if (!rst)
                rc = func->exec(trans, func, &iq->errstat);

            if (rst || rc) {
                free_bpfunc(func);
            } else {
                lnode = (bpfunc_lstnode_t *)malloc(sizeof(bpfunc_lstnode_t));
                assert(lnode);
                lnode->func = func;
                listc_abl(&iq->bpfunc_lst, lnode);
                if (gbl_enable_osql_logging) {
                    uuidstr_t us;
                    logmsg(LOGMSG_DEBUG, "%s OSQL_BPFUNC type %d\n",
                           comdb2uuidstr(uuid, us), func->arg->type);
                }
            }
        } else {
            logmsg(LOGMSG_ERROR, "Cannot read bpfunc message");
            rc = -1;
        }

        free(rpl);
        return rc;
    } break;
    default: {
        uuidstr_t us;
        logmsg(LOGMSG_ERROR, "%s %s RECEIVED AN UNKNOWN OFF OPCODE %u, "
                        "failing the transaction\n",
                __func__, comdb2uuidstr(uuid, us), type);

        reqerrstr(iq, COMDB2_BLK_RC_UNKN_OP, "unknown osql opcode %u", type);
        return conv_rc_sql2blkop(iq, step, -1, ERR_BADREQ, err, NULL, 0);
    }
    }

    return 0;

badmsg: {
    uuidstr_t us;
    logmsg(LOGMSG_ERROR,
           "%s %s malformed osql opcode %u, msglen %d, failing the "
           "transaction\n",
           __func__, comdb2uuidstr(uuid, us), type, msglen);

    reqerrstr(iq, COMDB2_BLK_RC_BUF_SZ, "malformed osql opcode %u", type);
    return conv_rc_sql2blkop(iq, step, -1, ERR_BADREQ, err, NULL, 0);
}
}

void signal_replicant_error(const char *host, unsigned long long rqid,
                            uuid_t uuid, int rc, const char *msg)
{
    struct errstat generr = {0};
    errstat_set_rcstrf(&generr, rc, msg);
    int rc2 = osql_comm_signal_sqlthr_rc(host, rqid, uuid, 0, &generr, 0, rc);
    if (rc2) {
        uuidstr_t us;
        comdb2uuidstr(uuid, us);
        logmsg(LOGMSG_ERROR,
               "%s: failed to signaled rqid=[%llx %s] host=%s of error to create bplog\n",
               __func__, rqid, us, host);
    }
}

static int sorese_rcvreq(char *fromhost, void *dtap, int dtalen, int type,
                         int nettype)
{
    osql_sess_t *sess = NULL;
    unsigned long long rqid = 0;
    uuid_t uuid = {0};
    char *sql;
    int sqllen;
    char *tzname = NULL;
    int flags = 0;
    int send_rc = 1;
    const char *errmsg = "";
    int rc = 0;
    int added_to_repository = 0;

    /* grab the request */
    uint8_t *p_req_buf = dtap;
    const uint8_t *p_req_buf_end = p_req_buf + dtalen;
    if (osql_nettype_is_uuid(nettype)) {
        osql_uuid_req_t ureq;
        sql = (char *)osqlcomm_req_uuid_type_get(&ureq, p_req_buf, p_req_buf_end);
        if (!sql) {
            logmsg(LOGMSG_ERROR, "%s failed osqlcomm_req_uuid_type_get\n", __func__);
            errmsg = "unable to create new session";
            rc = -1;
            goto done;
        }
        rqid = OSQL_RQID_USE_UUID;
        comdb2uuidcpy(uuid, ureq.uuid);
        flags = ureq.flags;
        tzname = strdup(ureq.tzname);
        sqllen = ureq.sqlqlen;
    } else {
        osql_req_t req;
        sql = (char *)osqlcomm_req_type_get(&req, p_req_buf, p_req_buf_end);
        if (!sql) {
            logmsg(LOGMSG_ERROR, "%s failed osqlcomm_req_type_get\n", __func__);
            errmsg = "unable to create new session";
            rc = -1;
            goto done;
        }
        rqid = req.rqid;
        comdb2uuid_clear(uuid);
        flags = req.flags;
        tzname = strdup(req.tzname);
        sqllen = req.sqlqlen;
    }

    /* create the request */
    sess = osql_sess_create(sql, sqllen, tzname, type, rqid, uuid, fromhost, flags & OSQL_FLAGS_REORDER_ON,
                            flags & OSQL_FLAGS_FINAL);
    if (!sess) {
        logmsg(LOGMSG_ERROR, "%s unable to create new session\n", __func__);
        errmsg = "unable to create new session";
        rc = -1;
        goto done;
    }

    /* make this visible to the world */
    rc = osql_repository_add(sess);
    if (rc) {
        /* if the session is dispatched, don't send
        back a retry return code, since the block processor
        thread will send one */
        if (rc == -2)
            send_rc = 0;
        goto done;
    }
    added_to_repository = 1;

#if DEBUG_REORDER
    logmsg(LOGMSG_DEBUG,
           "REORDER: created sess %p, with sess->is_reorder_on %d\n", sess,
           sess->is_reorder_on);
#endif

    /* for socksql, is it a retry that needs to be checked for self-deadlock? */
    if ((type == OSQL_SOCK_REQ || type == OSQL_SOCK_REQ_COST) &&
        (flags & OSQL_FLAGS_CHECK_SELFLOCK)) {
        /* just make sure we are above the threshold */
        sess->verify_retries += gbl_osql_verify_ext_chk;
    }

done:
    if (tzname)
        free(tzname);

    if (added_to_repository) {
        /*
         * Add to repository was successful, let the session loose
         * It is possible that we are clearing sessions due to
         * master being rtcpu-ed, and it will wait for the session
         * clients to disappear before it will wipe out the session
         */

        rc = osql_repository_put(sess);
        if (!rc)
            return 0;
        /* if put noticed a termination flag, fall-through */
        send_rc = 1;
    } else if (sess) {
        /* Cleanup: in osql_sess_create() session is initialized with 1 client--this reader thread
         * Here we need call osql_sess_remclient() which does not get lock
         * (instead of osql_repository_put)
         */
        osql_sess_remclient(sess);
    }

    /* notify the sql thread there will be no response! */
    if (send_rc) {
        signal_replicant_error(fromhost, rqid, uuid, ERR_NOMASTER, errmsg);
    }

    if (sess)
        osql_sess_close(&sess, added_to_repository);

    return rc;
}

/* transaction result */
static void net_sorese_signal(void *hndl, void *uptr, char *fromhost,
                              struct interned_string *frominterned,
                              int usertype, void *dtap, int dtalen,
                              uint8_t is_tcp)
{
    osql_done_t done = {0};
    struct errstat *xerr;
    struct query_effects effects;
    struct query_effects *p_effects = NULL;
    uint8_t *p_buf = (uint8_t *)dtap;
    uint8_t *p_buf_end = p_buf + dtalen;
    uuid_t uuid;
    unsigned long long rqid;
    int type;

    if (osql_nettype_is_uuid(usertype)) {
        osql_uuid_rpl_t uuid_hdr;
        /* unpack */
        p_buf = (uint8_t *)osqlcomm_uuid_rpl_type_get(&uuid_hdr, p_buf, p_buf_end);
        comdb2uuidcpy(uuid, uuid_hdr.uuid);
        rqid = OSQL_RQID_USE_UUID;
        type = uuid_hdr.type;
    } else {
        osql_rpl_t hdr;
        p_buf = (uint8_t *)osqlcomm_rpl_type_get(&hdr, p_buf, p_buf_end);
        comdb2uuid_clear(uuid);
        type = hdr.type;
        rqid = hdr.sid;
    }

    osqlcomm_done_type_get(&done, p_buf, p_buf_end);

    /* This also receives the query effects from master. */
    if (osql_comm_is_done(NULL, type, dtap, dtalen, &xerr, &effects) == 1) {
        if (type == OSQL_DONE_WITH_EFFECTS) {
            p_effects = &effects;
        }

#if 0
      printf("Done rqid=%llu tmp=%llu\n", hdr->sid, osql_log_time());
#endif
        if (xerr) {
            struct errstat errstat;
            uint8_t *p_buf = (uint8_t *)xerr;
            uint8_t *p_buf_end = (p_buf + sizeof(struct errstat));
            osqlcomm_errstat_type_get(&errstat, p_buf, p_buf_end);

            osql_chkboard_sqlsession_rc(rqid, uuid, 0, NULL, &errstat, NULL, fromhost);
        } else {
            osql_chkboard_sqlsession_rc(rqid, uuid, done.nops, NULL, NULL, p_effects, fromhost);
        }

    } else {
        logmsg(LOGMSG_ERROR, "%s: wrong sqlthr signal %d\n", __func__, type);
        return;
    }
}

static int netrpl2req(int netrpltype)
{
    switch (netrpltype) {
    case NET_OSQL_SOCK_RPL:
    case NET_OSQL_SOCK_RPL_UUID:
        return OSQL_SOCK_REQ;

    case NET_OSQL_RECOM_RPL:
    case NET_OSQL_RECOM_RPL_UUID:
        return OSQL_RECOM_REQ;

    case NET_OSQL_SNAPISOL_RPL:
    case NET_OSQL_SNAPISOL_RPL_UUID:
        return OSQL_SNAPISOL_REQ;

    case NET_OSQL_SERIAL_RPL:
    case NET_OSQL_SERIAL_RPL_UUID:
        return OSQL_SERIAL_REQ;
    }

    logmsg(LOGMSG_ERROR, "%s: unknown request type %d\n", __func__, netrpltype);
    {
        int once = 0;
        if (!once) {
            cheap_stack_trace();
            once = 1;
        }
    }

    return 0; /* convenience to use this directly for indexing */
}

static void net_osql_rcv_echo_ping(void *hndl, void *uptr, char *fromhost,
                                   struct interned_string *frominterned,
                                   int usertype, void *dtap, int dtalen,
                                   uint8_t is_tcp)
{
    uint8_t *p_buf = dtap;
    uint8_t *p_buf_end = p_buf + dtalen;
    osql_echo_t msg;
    int rc = 0;

#if 0 
   printf("%s\n", __func__);
#endif
    if (dtalen != sizeof(osql_echo_t)) {
        logmsg(LOGMSG_ERROR,
               "Received malformed echo packet! size %d, should be %zu\n",
               dtalen, sizeof(osql_echo_t));
        return;
    }

    if (!(osqlcomm_echo_type_get(&msg, p_buf, p_buf_end))) {
        logmsg(LOGMSG_ERROR, "%s: Error unpacking echo request\n", __func__);
        return;
    }

    msg.rcv = osql_log_time();

    if (!(osqlcomm_echo_type_put(&msg, p_buf, p_buf_end))) {
        logmsg(LOGMSG_ERROR, "%s: Error packing echo request\n", __func__);
        return;
    }

    rc = offload_net_send(fromhost, NET_OSQL_ECHO_PONG, dtap, dtalen, 1, NULL,
                          0);
    if (rc) {
        logmsg(LOGMSG_ERROR, "Failure to pong!\n");
        return;
    }
}

static void net_osql_rcv_echo_pong(void *hndl, void *uptr, char *fromhost,
                                   struct interned_string *frominternd,
                                   int usertype, void *dtap, int dtalen,
                                   uint8_t is_tcp)
{
    uint8_t *p_buf = dtap;
    uint8_t *p_buf_end = p_buf + dtalen;
    osql_echo_t msg;

    if (!(osqlcomm_echo_type_get(&msg, p_buf, p_buf_end))) {
        logmsg(LOGMSG_ERROR, "%s: Error unpacking echo request\n", __func__);
        return;
    }

    Pthread_mutex_lock(&msgs_mtx);
    if (msgs[msg.idx].idx != msg.idx || msgs[msg.idx].nonce != msg.nonce ||
        msgs[msg.idx].snt != msg.snt) {
        logmsg(LOGMSG_ERROR, "%s: malformed pong\n", __func__);
        return;
    }

    Pthread_mutex_unlock(&msgs_mtx);

    msgs[msg.idx].rcv = msg.rcv;
}

int osql_comm_echo(char *tohost, int stream, unsigned long long *sent,
                   unsigned long long *replied, unsigned long long *received)
{
    osql_echo_t msg;
    osql_echo_t *p_msg;
    osql_echo_t *list[MAX_ECHOES];
    uint8_t buf[OSQLCOMM_ECHO_TYPE_LEN];
    uint8_t *p_buf = buf;
    uint8_t *p_buf_end = (p_buf + OSQLCOMM_ECHO_TYPE_LEN);
    unsigned long long snt;
    uint64_t nonce;
    int rc;
    int i;
    int j;
    int latency = 0;

    if (!osqlcomm_host_known(tohost)) {
        logmsg(LOGMSG_ERROR, "\"%s\" not a host knownt to osql\n", tohost);
        return 1;
    }

    i = 0;
    for (j = 0; j < stream; j++) {
        /* get an echo message */
        Pthread_mutex_lock(&msgs_mtx);

        for (; i < MAX_ECHOES; i++)
            if (msgs[i].nonce == 0)
                break;
        if (i == MAX_ECHOES) {
            logmsg(LOGMSG_ERROR, "%s: too many echoes pending\n", __func__);
            Pthread_mutex_unlock(&msgs_mtx);
            return -1;
        }

        nonce = lrand48();
        snt = osql_log_time();

        bzero(&msg, sizeof(osql_echo_t));
        bzero(&msgs[i], sizeof(osql_echo_t));
        msg.nonce = msgs[i].nonce = nonce;
        msg.idx = msgs[i].idx = i;
        msg.snt = msgs[i].snt = snt;

        Pthread_mutex_unlock(&msgs_mtx);

        list[j] = &msgs[i];

        if (!(osqlcomm_echo_type_put(&msg, p_buf, p_buf_end))) {
            logmsg(LOGMSG_ERROR, "%s: failed to pack echo message\n", __func__);
            return -1;
        }

        rc = offload_net_send(tohost, NET_OSQL_ECHO_PING, (char *)buf,
                sizeof(osql_echo_t), 1, NULL, 0);
        if (rc) {
            logmsg(LOGMSG_ERROR, "%s: failed to send ping rc=%d\n", __func__, rc);
                return -1;
        }
        i++;
    }

    for (j = 0; j < stream; j++) {
        p_msg = list[j];

        /* waiting for pong */
        while (p_msg->rcv == 0) {
            poll(NULL, 0, 1);
            latency++;
            if (latency >= MAX_LATENCY)
                break;
        }

        if (latency >= MAX_LATENCY) {
            logmsg(LOGMSG_ERROR, "%s: Dropped message\n", __func__);
            bzero(p_msg, sizeof(osql_echo_t));
            return -1;
        }

        if (stream == 1 && (p_msg->snt != snt || p_msg->nonce != nonce)) {
            logmsg(LOGMSG_ERROR, "%s: wrong reply!!!\n", __func__);
            return -1;
        }

        *sent = p_msg->snt;
        sent++;
        *replied = p_msg->rcv;
        replied++;
        *received = osql_log_time();
        received++;
        bzero(p_msg, sizeof(osql_echo_t));
    }

    return 0;
}

/**
 * Send RECGENID
 * It handles remote/local connectivity
 *
 */
int osql_send_recordgenid(const char *host, unsigned long long rqid,
                          uuid_t uuid, unsigned long long genid, int type)
{
    int rc = 0;
    uuidstr_t us;

    if (check_master(host))
        return OSQL_SEND_ERROR_WRONGMASTER;

    if (rqid == OSQL_RQID_USE_UUID) {
        osql_recgenid_uuid_rpl_t recgenid_rpl = {{0}};
        uint8_t buf[OSQLCOMM_RECGENID_UUID_RPL_TYPE_LEN];
        uint8_t *p_buf = buf;
        uint8_t *p_buf_end = p_buf + OSQLCOMM_RECGENID_UUID_RPL_TYPE_LEN;

        recgenid_rpl.hd.type = OSQL_RECGENID;
        comdb2uuidcpy(recgenid_rpl.hd.uuid, uuid);
        recgenid_rpl.dt.genid = genid;

        if (!(p_buf = osqlcomm_recgenid_uuid_rpl_type_put(&recgenid_rpl, p_buf,
                                                          p_buf_end))) {
            logmsg(LOGMSG_ERROR, "%s:%s returns NULL\n", __func__,
                    "osqlcomm_recgenid_rpl_type_put");
            return -1;
        }

        if (gbl_enable_osql_logging) {
            logmsg(LOGMSG_DEBUG, "[%llu %s] send OSQL_RECGENID %llx (%lld)\n",
                   rqid, comdb2uuidstr(uuid, us), genid, genid);
        }

        type = osql_net_type_to_net_uuid_type(type);
        offload_net_send(host, type, buf, sizeof(recgenid_rpl), 0, NULL, 0);
    } else {
        osql_recgenid_rpl_t recgenid_rpl = {{0}};
        uint8_t buf[OSQLCOMM_RECGENID_RPL_TYPE_LEN];
        uint8_t *p_buf = buf;
        uint8_t *p_buf_end = p_buf + OSQLCOMM_RECGENID_RPL_TYPE_LEN;

        recgenid_rpl.hd.type = OSQL_RECGENID;
        recgenid_rpl.hd.sid = rqid;
        recgenid_rpl.dt.genid = genid;

        if (!(p_buf = osqlcomm_recgenid_rpl_type_put(&recgenid_rpl, p_buf,
                                                     p_buf_end))) {
            logmsg(LOGMSG_ERROR, "%s:%s returns NULL\n", __func__,
                    "osqlcomm_recgenid_rpl_type_put");
            return -1;
        }

        if (gbl_enable_osql_logging) {
            logmsg(LOGMSG_DEBUG, "[%llu %s] send OSQL_RECGENID %llx (%lld)\n",
                   rqid, comdb2uuidstr(uuid, us), genid, genid);
        }

        offload_net_send(host, type, buf, sizeof(recgenid_rpl), 0, NULL, 0);
    }

    return rc;
}

enum { OSQL_AUTH_NODE = 1 };

typedef struct osql_corigin {
    int type; /* this is OSQL_AUTH_NODE */
    int node; /* node origin of the request */
} osql_corigin_t;

enum { OSQLCOMM_CORIGIN_TYPE_LEN = 4 + 4 };

BB_COMPILE_TIME_ASSERT(osqlcomm_corigin_type_len,
                       sizeof(osql_corigin_t) == OSQLCOMM_CORIGIN_TYPE_LEN);

static uint8_t *osqlcomm_corigin_type_put(const osql_corigin_t *p_corigin,
                                          uint8_t *p_buf,
                                          const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf || OSQLCOMM_CORIGIN_TYPE_LEN > (p_buf_end - p_buf))
        return NULL;

    p_buf =
        buf_put(&(p_corigin->type), sizeof(p_corigin->type), p_buf, p_buf_end);
    p_buf =
        buf_put(&(p_corigin->node), sizeof(p_corigin->node), p_buf, p_buf_end);

    return p_buf;
}

static const uint8_t *osqlcomm_corigin_type_get(osql_corigin_t *p_corigin,
                                                const uint8_t *p_buf,
                                                const uint8_t *p_buf_end)
{
    if (p_buf_end < p_buf || OSQLCOMM_CORIGIN_TYPE_LEN > (p_buf_end - p_buf))
        return NULL;

    p_buf =
        buf_get(&(p_corigin->type), sizeof(p_corigin->type), p_buf, p_buf_end);
    p_buf =
        buf_get(&(p_corigin->node), sizeof(p_corigin->node), p_buf, p_buf_end);

    return p_buf;
}

netinfo_type *osql_get_netinfo(void)
{
    osql_comm_t *comm = get_thecomm();
    if (!comm) return NULL;
    return (netinfo_type *)comm->handle_sibling;
}

/* prefault code */
#include "osqlpfthdpool.c"

/**
 * Send SCHEMACHANGE op
 * It handles remote/local connectivity
 *
 */
int osql_send_schemachange(const char *host, unsigned long long rqid,
                           uuid_t uuid, struct schema_change_type *sc, int type)
{
    void *sc_packed = NULL;
    size_t packed_len = 0;

    int rc = pack_schema_change_protobuf(sc, &sc_packed, &packed_len);
    if (rc != 0) {
        logmsg(LOGMSG_ERROR, "%s: failed to pack schema change, rc=%d\n", __func__, rc);
        return -1;
    }

    size_t osql_rpl_size =
        ((rqid == OSQL_RQID_USE_UUID) ? OSQLCOMM_UUID_RPL_TYPE_LEN : OSQLCOMM_RPL_TYPE_LEN) + sc->packed_len;
    uint8_t *buf = alloca(osql_rpl_size);
    uint8_t *p_buf = buf;
    uint8_t *p_buf_end = p_buf + osql_rpl_size;
    uuidstr_t us;

    if (check_master(host)) {
        free(sc_packed);
        return OSQL_SEND_ERROR_WRONGMASTER;
    }

    /* we could this field to set the source host */
    strcpy(sc->source_node, host);

    if (rqid == OSQL_RQID_USE_UUID) {
        osql_uuid_rpl_t hd_uuid = {0};

        hd_uuid.type = OSQL_SCHEMACHANGE;
        comdb2uuidcpy(hd_uuid.uuid, uuid);
        p_buf = osqlcomm_packed_schemachange_uuid_rpl_type_put(&hd_uuid, sc_packed, packed_len, p_buf, p_buf_end);

        if (!p_buf) {
            free(sc_packed);
            logmsg(LOGMSG_ERROR, "%s:%s returns NULL\n", __func__, "osqlcomm_schemachange_uuid_rpl_type_put");
            return -1;
        }

        type = osql_net_type_to_net_uuid_type(NET_OSQL_SOCK_RPL);
    } else {
        osql_rpl_t hd = {0};

        hd.type = OSQL_SCHEMACHANGE;
        hd.sid = rqid;

        p_buf = osqlcomm_packed_schemachange_rpl_type_put(&hd, sc_packed, packed_len, p_buf, p_buf_end);

        if (!p_buf) {
            free(sc_packed);
            logmsg(LOGMSG_ERROR, "%s:%s returns NULL\n", __func__, "osqlcomm_schemachange_rpl_type_put");
            return -1;
        }
    }
    free(sc_packed);

    if (gbl_enable_osql_logging) {
        logmsg(LOGMSG_DEBUG, "[%llu %s] send OSQL_SCHEMACHANGE %s\n", rqid, comdb2uuidstr(uuid, us), sc->tablename);
    }

    return offload_net_send(host, type, buf, osql_rpl_size, 0, NULL, 0);
}

int osql_send_bpfunc(const char *host, unsigned long long rqid,
                     uuid_t uuid, BpfuncArg *arg, int type)
{
    osql_bpfunc_t *dt;
    size_t data_len = bpfunc_arg__get_packed_size(arg);
    size_t osql_bpfunc_size;
    size_t osql_rpl_size;
    uint8_t *p_buf = NULL;
    uint8_t *p_buf_end;
    int rc = 0;
    uuidstr_t us;

    osql_bpfunc_size = OSQLCOMM_BPFUNC_TYPE_LEN + data_len;
    dt = malloc(osql_bpfunc_size);
    if (!dt) {
        rc = -1;
        goto freemem;
    }

    osql_rpl_size = ((rqid == OSQL_RQID_USE_UUID) ? OSQLCOMM_UUID_RPL_TYPE_LEN
                                                  : OSQLCOMM_RPL_TYPE_LEN) +
                    osql_bpfunc_size;
    p_buf = malloc(osql_rpl_size);
    if (!p_buf) {
        rc = -1;
        goto freemem;
    }

    p_buf_end = p_buf + osql_rpl_size;

    if (check_master(host)) {
        rc = OSQL_SEND_ERROR_WRONGMASTER;
        goto freemem;
    }

    dt->data_len = data_len;
    bpfunc_arg__pack(arg, dt->data);

    if (rqid == OSQL_RQID_USE_UUID) {
        osql_uuid_rpl_t hd_uuid = {0};

        hd_uuid.type = OSQL_BPFUNC;
        comdb2uuidcpy(hd_uuid.uuid, uuid);

        if (!osqlcomm_bpfunc_uuid_rpl_type_put(&hd_uuid, dt, p_buf,
                                               p_buf_end)) {
            logmsg(LOGMSG_ERROR, "%s:%s returns NULL\n", __func__,
                   "osqlcomm_bpfunc_uuid_rpl_type_put");
            rc = -1;
            goto freemem;
        }

        type = osql_net_type_to_net_uuid_type(NET_OSQL_SOCK_RPL);
    } else {
        osql_rpl_t hd = {0};

        hd.type = OSQL_BPFUNC;
        hd.sid = rqid;

        if (!osqlcomm_bpfunc_rpl_type_put(&hd, dt, p_buf, p_buf_end)) {
            logmsg(LOGMSG_ERROR, "%s:%s returns NULL\n", __func__,
                   "osqlcomm_bpfunc_rpl_type_put");
            rc = -1;
            goto freemem;
        }
    }

    if (gbl_enable_osql_logging) {
        logmsg(LOGMSG_DEBUG, "[%llu %s] send OSQL_BPFUNC type %d\n", rqid,
               comdb2uuidstr(uuid, us), arg->type);
    }

    rc = offload_net_send(host, type, p_buf, osql_rpl_size, 0, NULL, 0);

freemem:
    if (dt)
        free(dt);
    if (p_buf)
        free(p_buf);

    return rc;
}

/* test osql stream sending a dummy uuid OSQL_DONE request */
int osql_send_test(void)
{
    struct errstat xerr = {0};
    int nettype = NET_OSQL_SOCK_RPL_UUID;
    snap_uid_t snap_info = {{0}};
    snap_info.replicant_is_able_to_retry = 0;
    snap_info.uuid[0] = 1; // just assign dummy cnonce here
    int rc;

    rc = osql_send_commit(thedb->master, snap_info.uuid, 1 /*numops*/, &xerr,
                          nettype, NULL /*clnt->query_stats*/, &snap_info);
    return rc;
}

static void osql_extract_snap_info(osql_sess_t *sess, void *rpl, int rpllen)
{

    // TODO (NC) : check this
    if (gbl_disable_cnonce_blkseq)
        return;

    snap_uid_t *snap_info = calloc(1, sizeof(snap_uid_t));
    if (!snap_info) {
        logmsg(LOGMSG_ERROR, "%s malloc failure, no cnonce\n", __func__);
        return;
    }

    const uint8_t *p_buf =
        (uint8_t *)rpl + sizeof(osql_done_t) + sizeof(osql_uuid_rpl_t);

    const uint8_t *p_buf_end = (const uint8_t *)rpl + rpllen;
    if ((p_buf = snap_uid_get(snap_info, p_buf, p_buf_end)) == NULL)
        abort();

    sess->snap_info = snap_info;

    /* Reset 'write' query effects as master will repopulate them
     * and report them back to the replicant.
     */
    sess->snap_info->effects.num_affected = 0;
    sess->snap_info->effects.num_updated = 0;
    sess->snap_info->effects.num_deleted = 0;
    sess->snap_info->effects.num_inserted = 0;
}

#define UNK_ERR_SEND_RETRY 10

int offload_net_send(const char *host, int usertype, void *data, int datalen,
                     int nodelay, void *tail, int tailen)
{
    osql_comm_t *comm = get_thecomm();
    if (!comm)
        return -1;

    netinfo_type *netinfo_ptr = comm->handle_sibling;
    int backoff = gbl_osql_bkoff_netsend;
    int total_wait = backoff;
    int unknownerror_retry = 0;
    int rc = -1;

    if (!tail && debug_switch_osql_simulate_send_error()) {
        if (rand() % 4 == 0) /*25% chance of failure*/
        {
            logmsg(LOGMSG_ERROR, "Punting %s with error -1\n", __func__);
            return -1;
        }
    }

    if (host == gbl_myhostname) {
        /* local save */
        rc = net_local_route_packet_tail(usertype, data, datalen, tail, tailen);
        if (rc) {
            logmsg(LOGMSG_ERROR, "%s failed to route locally!\n", __func__);
        }
        return rc;
    }

    while (rc) {

        /* remote send */
        rc = net_send_tail(netinfo_ptr, host, usertype, data, datalen, nodelay,
                           tail, tailen);
        if (NET_SEND_FAIL_QUEUE_FULL == rc) {

            if (total_wait > gbl_osql_bkoff_netsend_lmt) {
                logmsg(
                    LOGMSG_ERROR,
                    "%s:%d giving up sending to %s, rc = %d, total wait = %d\n",
                    __FILE__, __LINE__, host, rc, total_wait);
                return rc;
            }

            if (osql_comm_check_bdb_lock(__func__, __LINE__) != 0) {
                logmsg(LOGMSG_ERROR,
                       "%s:%d failed to check bdb lock, giving up sending to "
                       "%s, rc = %d\n",
                       __FILE__, __LINE__, host, rc);
                return rc;
            }

            poll(NULL, 0, backoff);
            /*backoff *= 2; */
            total_wait += backoff;
        } else if (NET_SEND_FAIL_NOSOCK == rc) {
            /* on closed sockets, we simply return; a callback
               will trigger on the other side signalling we've
               lost the comm party */
            logmsg(LOGMSG_ERROR,
                   "%s:%d socket is closed, return wrong master\n", __FILE__,
                   __LINE__);
            return OSQL_SEND_ERROR_WRONGMASTER;
        } else if (rc) {
            unknownerror_retry++;
            if (unknownerror_retry >= UNK_ERR_SEND_RETRY) {
                logmsg(LOGMSG_ERROR, "%s:%d giving up sending to %s\n",
                       __FILE__, __LINE__, host);
                comdb2_linux_cheap_stack_trace();
                return -1;
            }
        }
    }

    return rc;
}

/* check if we need to get tpt lock */
int need_views_lock(char *msg, int msglen, int use_uuid)
{
    const uint8_t *p_buf, *p_buf_end;
    size_t hdrlen = use_uuid ? sizeof(osql_uuid_rpl_t) : sizeof(osql_rpl_t);
    int rc;

    if (msglen < (int)hdrlen)
        return -1;

    p_buf = (const uint8_t *)msg;
    p_buf_end = (const uint8_t *)msg + msglen;

    if (use_uuid) {
        osql_uuid_rpl_t rpl;
        p_buf = osqlcomm_uuid_rpl_type_get(&rpl, p_buf, p_buf + sizeof(rpl));
    } else {
        osql_rpl_t rpl;
        p_buf = osqlcomm_rpl_type_get(&rpl, p_buf, p_buf + sizeof(rpl));
    }

    osql_bpfunc_t *rpl = NULL;
    const uint8_t *n_p_buf = osqlcomm_bpfunc_type_get(&rpl, p_buf, p_buf_end);

    if (!n_p_buf || !rpl) {
        free(rpl);
        return -1;
    }

    rc = bpfunc_check(rpl->data, rpl->data_len, BPFUNC_TIMEPART_RETENTION);
    free(rpl);
    return rc;
}

#define GETI(field) \
    do { \
        p_buf = buf_get(&(field), sizeof(field), p_buf, p_buf_end); \
        if (!p_buf) \
            return NULL; \
    } while (0);
#define PUTI(field) \
    do { \
        p_buf = buf_put(&(field), sizeof(field), p_buf, p_buf_end); \
        if (!p_buf) \
            return NULL; \
    } while (0);

const uint8_t *osqlcomm_scl_get_key(struct sc_list *scl, const uint8_t *p_buf,
                                    const uint8_t *p_buf_end)
{
    int key_type = 0;
    /* key for a specfic uuid txn */
    GETI(key_type);
    GETI(scl->uuid);
    return p_buf;
}

uint8_t *osqlcomm_scl_put_key(struct sc_list *scl, uint8_t *p_buf,
                              const uint8_t *p_buf_end)
{
    int key_type = 0/*placeholder*/;

    /* key for a specfic uuid txn */
    PUTI(key_type);
    PUTI(scl->uuid);
    return p_buf;
}

/* 2pc config after the scs: magic, role, may_vote, strings (length incl. NUL, 0 for NULL) */
#define SCL_2PC_MAGIC 0x32504353 /* "2PCS" */
#define SCL_STR_SIZE(str) (sizeof(int) + ((str) ? strlen(str) + 1 : 0))
#define PUTS(str)                                                                                                      \
    do {                                                                                                               \
        int len = (str) ? strlen(str) + 1 : 0;                                                                         \
        PUTI(len);                                                                                                     \
        if (len && !(p_buf = buf_no_net_put((str), len, p_buf, p_buf_end)))                                            \
            return NULL;                                                                                               \
    } while (0)
#define GETS(str)                                                                                                      \
    do {                                                                                                               \
        int len = 0;                                                                                                   \
        GETI(len);                                                                                                     \
        if (len < 0 || len > p_buf_end - p_buf || (len && !((str) = calloc(1, len))))                                  \
            return NULL;                                                                                               \
        if (len && !(p_buf = buf_no_net_get((str), len, p_buf, p_buf_end)))                                            \
            return NULL;                                                                                               \
        if (len)                                                                                                       \
            (str)[len - 1] = '\0';                                                                                     \
    } while (0)

int osqlcomm_scl_2pc_size(struct sc_list *scl)
{
    sc_list_2pc_t *d = scl->dist;
    if (!d)
        return 0;
    return 3 * sizeof(int) + SCL_STR_SIZE(d->dist_txnid) + SCL_STR_SIZE(d->coordinator_dbname) +
           SCL_STR_SIZE(d->coordinator_tier);
}

static uint8_t *scl_2pc_put(sc_list_2pc_t *d, uint8_t *p_buf, const uint8_t *p_buf_end)
{
    int magic = SCL_2PC_MAGIC;
    PUTI(magic);
    PUTI(d->is_coordinator);
    PUTI(d->may_vote);
    PUTS(d->dist_txnid);
    PUTS(d->coordinator_dbname);
    PUTS(d->coordinator_tier);
    return p_buf;
}

/* on failure the caller frees *pd with sc_list_2pc_free() */
static const uint8_t *scl_2pc_get(sc_list_2pc_t **pd, const uint8_t *p_buf, const uint8_t *p_buf_end)
{
    int magic = 0;
    GETI(magic);
    if (magic != SCL_2PC_MAGIC) {
        logmsg(LOGMSG_ERROR, "%s: bad 2pc sc_list magic %x\n", __func__, magic);
        return NULL;
    }
    sc_list_2pc_t *d = *pd = calloc(1, sizeof(sc_list_2pc_t));
    if (!d)
        return NULL;
    GETI(d->is_coordinator);
    GETI(d->may_vote);
    GETS(d->dist_txnid);
    GETS(d->coordinator_dbname);
    GETS(d->coordinator_tier);
    if (!d->dist_txnid)
        return NULL;
    return p_buf;
}

const uint8_t *osqlcomm_scl_get(struct sc_list *scl,
                                const uint8_t *p_buf, const uint8_t *p_buf_end)
{
    GETI(scl->version);
    if (scl->version != SESS_SC_LIST_VER && scl->version != SESS_SC_LIST_2PC_VER) {
        logmsg(LOGMSG_ERROR, "Found unsupported SCL version %d\n", scl->version);
        return NULL;
    }
    GETI(scl->count);
    GETI(scl->ser_scs_len);
    scl->offsets = calloc(sizeof(int), scl->count);
    if (!scl->offsets)
        return NULL;
    int i;
    for(i = 0; i < scl->count; i++) {
        GETI(scl->offsets[i]);
    }
    scl->ser_scs = malloc(scl->ser_scs_len);
    if (!scl->ser_scs)
        return NULL;
    p_buf = buf_no_net_get(scl->ser_scs, scl->ser_scs_len, p_buf, p_buf_end);
    /* a 2pc sc_list has its configuration after the schema changes */
    if (p_buf && scl->version == SESS_SC_LIST_2PC_VER)
        p_buf = scl_2pc_get(&scl->dist, p_buf, p_buf_end);
    return p_buf;
}

uint8_t *osqlcomm_scl_put(struct sc_list *scl,
                          uint8_t *p_buf, const uint8_t *p_buf_end)
{
    PUTI(scl->version);
    PUTI(scl->count);
    PUTI(scl->ser_scs_len);
    int i;
    for(i = 0; i < scl->count; i++) {
        PUTI(scl->offsets[i]);
    }
    p_buf = buf_no_net_put(scl->ser_scs, scl->ser_scs_len, p_buf, p_buf_end);
    if (p_buf && scl->dist)
        p_buf = scl_2pc_put(scl->dist, p_buf, p_buf_end);
    return p_buf;
}

int osql_scl_print(uint8_t *p_buf_key, const uint8_t *p_buf_key_end,
                        uint8_t *p_buf, const uint8_t *p_buf_end)
{
    sc_list_t scl = {0};

    if (!osqlcomm_scl_get_key(&scl, p_buf_key, p_buf_key_end))
        return -1;

    if (!osqlcomm_scl_get(&scl, p_buf, p_buf_end)) {
        sc_list_free(&scl);
        return -1;
    }

    uuidstr_t us;
    comdb2uuidstr(scl.uuid, us);
    logmsg(LOGMSG_USER, "    version : %d\n", scl.version);
    logmsg(LOGMSG_USER, "    uuid : %s\n", us);
    logmsg(LOGMSG_USER, "    count : %d\n", scl.count);
    int i;
    int sizes[scl.count];
    for(i = 0; i < scl.count-1; i++)
        sizes[i] = scl.offsets[i+1]-scl.offsets[i];
    sizes[scl.count - 1] = scl.ser_scs_len - (scl.offsets[scl.count - 1] - scl.offsets[0]);
    if (scl.dist)
        logmsg(LOGMSG_USER, "    2pc %s : %s\n", scl.dist->is_coordinator ? "coordinator" : "participant",
               scl.dist->dist_txnid);

    for(i = 0; i < scl.count; i++) {
        logmsg(LOGMSG_USER, "    Sc %d size %d\n", i, sizes[i]);
        uint8_t *p_buf = (uint8_t*)&scl.ser_scs[scl.offsets[i] - scl.offsets[0]];
        uint8_t *p_buf_end = p_buf + sizes[i];

        struct schema_change_type *sc = new_schemachange_type();
        if (!buf_get_schemachange(sc, p_buf, p_buf_end))
            return -1;
        logmsg(LOGMSG_USER, "      tablename %s\n", sc->tablename);
        logmsg(LOGMSG_USER, "      kind %s\n", schema_change_kind(sc));
        logmsg(LOGMSG_USER, "      timepartition_name %s\n",
               sc->timepartition_name ? sc->timepartition_name : "none");
        if (sc->newcsc2)
            logmsg(LOGMSG_USER, "      schema \"%s\"\n", sc->newcsc2);
        free_schema_change_type(sc);
    }
    sc_list_free(&scl);
    return 0;
}

int osqlcomm_host_known(const char *tohost) 
{
    osql_comm_t *comm = get_thecomm();
    if (!comm) {
        logmsg(LOGMSG_ERROR, "osql_decom_node: no comm object?\n");
        return 0;
    }
    netinfo_type *netinfo_ptr = (netinfo_type *)comm->handle_sibling;
    const char *nodes[REPMAX];
    int nnodes = net_get_all_nodes(netinfo_ptr, nodes);
    for (int i = 0; i < nnodes; i++) {
        if (strcmp(tohost, nodes[i]) == 0)
            return 1;
    }
    return 0;
}

