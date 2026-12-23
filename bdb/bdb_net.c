/*
   Copyright 2015 Bloomberg Finance L.P.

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

#include <stdio.h>
#include <string.h>
#include <alloca.h>
#include <pthread.h>
#include <sys/types.h>
#include <sys/socket.h>
#include <arpa/inet.h>
#include <netdb.h>
#include <poll.h>
#include <sys/time.h>
#include <errno.h>
#include <stdlib.h>
#include <time.h>
#include <ctype.h>
#include <inttypes.h>

#include "bdb_api.h"
#include "bdb_int.h"
#include <net.h>
#include <locks.h>
#include <sys_wrap.h>
#include <comdb2_atomic.h>

#include <util.h>
#include <gettimeofday_ms.h>

#include <compat.h>
#include "endian_core.h"
#include "printformats.h"
#include "crc32c.h"
#include "genid.h"
#include "compile_time_assert.h"
#include <timer_util.h>
#include <hostname_support.h>
#include <thrman.h>

#undef UDP_DEBUG
#undef UDP_TRACE

#define TOSTR_(x) #x
#define TOSTR(x) TOSTR_(x)

#ifdef UDP_TRACE
#define debug_trace(x, args...)                                                \
    printf("%-15s %-20s[" x "]\n", __FILE__ ":" TOSTR(__LINE__), __func__,     \
           ##args)
#else
#define debug_trace(...)
#endif

extern void fsnapf(FILE *, void *, int);
extern int get_myseqnum(bdb_state_type *bdb_state, uint8_t *p_net_seqnum);
extern int verify_master_leases_int(bdb_state_type *bdb_state, const char *func, uint32_t line);

static unsigned int sent_udp = 0;
static unsigned int fail_udp = 0;

static unsigned int recd_udp = 0;
static unsigned int recl_udp = 0; /* problem with recv'd len */
static unsigned int rect_udp = 0; /* problem with recv'd to */

/* UDP prefault hints, shown by "udp stat" */
static unsigned int pf_ufid_sent = 0;    /* UFID hints sent by the master */
static unsigned int pf_ufid_recd = 0;    /* UFID hints received */
static unsigned int pf_ufid_dropped = 0; /* UFID hints not queued (prefault queue full) */
unsigned int udp_pf_ufid_pinned = 0;     /* UFID hints that found an open handle (bdb/rep.c) */
unsigned int udp_pf_ufid_skipped = 0;    /* UFID hints for a file not open or closing (bdb/rep.c) */

int bdb_udp_send(bdb_state_type *bdb_state, const char *to, size_t len,
                 void *data)
{
    repinfo_type *repinfo = bdb_state->repinfo;
    netinfo_type *netinfo = repinfo->netinfo;
    ssize_t nsent = net_udp_send(repinfo->udp_fd, netinfo, to, len, data);
    if (nsent < 0) {
        if (nsent != -999) {
            logmsgperror("udp_send:sendto");
            logmsg(LOGMSG_ERROR, "sz:%zu, to:%s\n", len, to);
        }
        ++fail_udp;
    } else {
        ++sent_udp;
    }
    return nsent;
}

static int udp_send_hostname(bdb_state_type *bdb_state, ack_info *info,
                             const char *to)
{
    size_t len = ack_info_size(info);
    ack_info_from_cpu(info);
    return bdb_udp_send(bdb_state, to, len, info);
}

udp_sender *udp_send_impl = udp_send_hostname;
void set_udp_sender(udp_sender *s)
{
    udp_send_impl = s;
}

static int udp_send(bdb_state_type *bdb_state, ack_info *info, const char *to)
{
    /* testing: drop this percentage of udp packets */
    int fails = bdb_state->attr->rand_udp_fails;
    if (fails > 0 && rand() % 100 < fails) {
        return 0;
    }
    return udp_send_impl(bdb_state, info, to);
}

static int udp_recv_hostname(ack_info *info, ssize_t *new_size)
{
    ack_info_to_cpu(info);
    return *new_size;
}

udp_receiver *udp_recv_impl = udp_recv_hostname;
void set_udp_receiver(udp_receiver *r)
{
    udp_recv_impl = r;
}

static int udp_recv(ack_info *i, ssize_t *new_size)
{
    return udp_recv_impl(i, new_size);
}

int gbl_ack_trace = 0;

void enable_ack_trace(void)
{
    gbl_ack_trace = 1;
}

void disable_ack_trace(void)
{
    gbl_ack_trace = 0;
}

static int do_ack_now(bdb_state_type *bdb_state, DB_LSN permlsn, uint32_t commit_gen, uint32_t rep_gen)
{
    int rc;
    char *master;
    ack_info *info;
    uint8_t *p_buf;
    uint8_t *p_buf_end;
    static time_t lastpr = 0;
    time_t now = 0;
    static unsigned long long cnt = 0;
    static unsigned long long lpcnt = 0;

    cnt++;
    if (gbl_ack_trace && (now = time(NULL)) > lastpr) {
        logmsg(LOGMSG_ERROR, "Sending ack %d:%d, commit_gen=%u rep_gen=%u cnt=%llu diff=%llu, udp=%d\n", permlsn.file,
               permlsn.offset, commit_gen, rep_gen, cnt, cnt - lpcnt, gbl_udp);
        lpcnt = cnt;
        lastpr = now;
    }

    seqnum_type seqnum = {{0}};
    seqnum.lsn = permlsn;
    seqnum.commit_generation = commit_gen;
    seqnum.generation = rep_gen;
    /* Master lease time is 0 (master will ignore) */

    if (permlsn.file == 0 || seqnum.lsn.file == 0)
        abort();

    new_ack_info(info, BDB_SEQNUM_TYPE_LEN, bdb_state->repinfo->myhost);

    p_buf = ack_info_data(info);
    p_buf_end = p_buf + BDB_SEQNUM_TYPE_LEN;
    rep_berkdb_seqnum_type_put(&seqnum, p_buf, p_buf_end);
    master = bdb_state->repinfo->master_host;

    if (unlikely(bdb_state->rep_trace)) {
        char str[80];
        lsn_to_str(str, &seqnum.lsn);
        logmsg(LOGMSG_ERROR, "sending NEWSEQ to %s <%s>\n", master, str);
    }

    if (gbl_udp) {
        info->from = 0;
        info->to = 0;
        info->type = USER_TYPE_BERKDB_NEWSEQ;
        udp_send(bdb_state, info, master);
        debug_trace("%d -> %d", ntohl(info->from), ntohl(info->to));
        rc = 0;
    } else {
        rc = net_send(bdb_state->repinfo->netinfo, master,
                      USER_TYPE_BERKDB_NEWSEQ, p_buf, sizeof(seqnum), 1);
    }
    return rc;
}

/* Test only: send every ack debug_ack_delay_ms late, from a separate thread,
 * to imitate a slow network without slowing the replicant down. */
int gbl_debug_ack_delay_ms = 0;
extern pthread_attr_t gbl_pthread_attr_detached;

struct delayed_ack {
    bdb_state_type *bdb_state;
    DB_LSN lsn;
    uint32_t commit_gen;
    uint32_t rep_gen;
    struct timespec due;
    struct delayed_ack *next;
};
static pthread_mutex_t delayed_ack_lk = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t delayed_ack_cd = PTHREAD_COND_INITIALIZER;
static struct delayed_ack *delayed_ack_head, *delayed_ack_tail;
static pthread_once_t delayed_ack_once = PTHREAD_ONCE_INIT;

/* Acks are queued in order with the same delay, so the head is always due first */
static void *delayed_ack_thd(void *arg)
{
    Pthread_mutex_lock(&delayed_ack_lk);
    for (;;) {
        struct delayed_ack *d = delayed_ack_head;
        if (d == NULL) {
            Pthread_cond_wait(&delayed_ack_cd, &delayed_ack_lk);
            continue;
        }
        if (pthread_cond_timedwait(&delayed_ack_cd, &delayed_ack_lk, &d->due) != ETIMEDOUT)
            continue;
        delayed_ack_head = d->next;
        if (delayed_ack_head == NULL)
            delayed_ack_tail = NULL;
        Pthread_mutex_unlock(&delayed_ack_lk);
        do_ack_now(d->bdb_state, d->lsn, d->commit_gen, d->rep_gen);
        free(d);
        Pthread_mutex_lock(&delayed_ack_lk);
    }
    return NULL;
}

static void start_delayed_ack_thd(void)
{
    pthread_t tid;
    Pthread_create(&tid, &gbl_pthread_attr_detached, delayed_ack_thd, NULL);
}

int do_ack(bdb_state_type *bdb_state, DB_LSN permlsn, uint32_t commit_gen, uint32_t rep_gen)
{
    int delay_ms = gbl_debug_ack_delay_ms;
    if (delay_ms <= 0)
        return do_ack_now(bdb_state, permlsn, commit_gen, rep_gen);

    pthread_once(&delayed_ack_once, start_delayed_ack_thd);
    struct delayed_ack *d = malloc(sizeof(*d));
    d->bdb_state = bdb_state;
    d->lsn = permlsn;
    d->commit_gen = commit_gen;
    d->rep_gen = rep_gen;
    d->next = NULL;
    clock_gettime(CLOCK_REALTIME, &d->due);
    d->due.tv_sec += delay_ms / 1000;
    d->due.tv_nsec += (delay_ms % 1000) * 1000000L;
    if (d->due.tv_nsec >= 1000000000L) {
        d->due.tv_sec++;
        d->due.tv_nsec -= 1000000000L;
    }

    Pthread_mutex_lock(&delayed_ack_lk);
    if (delayed_ack_tail)
        delayed_ack_tail->next = d;
    else
        delayed_ack_head = d;
    delayed_ack_tail = d;
    Pthread_cond_signal(&delayed_ack_cd);
    Pthread_mutex_unlock(&delayed_ack_lk);
    return 0;
}

void comdb2_early_ack(DB_ENV *dbenv, DB_LSN permlsn, uint32_t commit_gen, uint32_t rep_gen)
{
    bdb_state_type *bdb_state = (bdb_state_type *)dbenv->app_private;
    do_ack(bdb_state, permlsn, commit_gen, rep_gen);
}

char *print_addr(struct sockaddr_in *addr, char *buf)
{
    buf[0] = '\0';
    short port = ntohs(addr->sin_port);
    if (addr == NULL) {
        return buf;
    }
    if(addr->sin_addr.s_addr == htonl(INADDR_ANY)) {
        sprintf(buf, "[0.0.0.0 0.0.0.0:%d ]", port);
        return buf;
    }
    char ip[32] = {0};
    const char *name;
    char errbuf[256] = {0};

    if ((name = get_cached_hostname_by_addr(addr)) == NULL)
        return buf;

    if (inet_ntop(addr->sin_family, &addr->sin_addr.s_addr, ip, sizeof(ip))) {
        sprintf(buf, "[%s %s:%hd] ", name, ip, port);
    } else {
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wunused-result"
        strerror_r(errno, errbuf, sizeof(errbuf));
#pragma GCC diagnostic pop
        sprintf(buf, "%s:inet_ntop:%s", __func__, errbuf);
    }
    return buf;
}

static int send_timestamp(bdb_state_type *bdb_state, const char *to, int type)
{
    size_t size;
    ack_info *info;
    new_ack_info(info, sizeof(struct timeval), bdb_state->repinfo->myhost);
    info->from = 0;
    info->to = 0;
    info->type = type;
    gettimeofday(ack_info_data(info), NULL);
    switch (type) {
    case USER_TYPE_UDP_TIMESTAMP:
        return udp_send(bdb_state, info, to);
    case USER_TYPE_PING_TIMESTAMP:
    case USER_TYPE_TCP_TIMESTAMP:
        size = ack_info_size(info);
        ack_info_from_cpu(info);
        return net_send(bdb_state->repinfo->netinfo, to, type, info, size, 1);
    default:
        logmsg(LOGMSG_ERROR, "unknown timestamp type: %d\n", type);
        return 1;
    }
}

static int udp_send_header(bdb_state_type *bdb_state, char *to, int type)
{
    ack_info *info;
    new_ack_info(info, 0, bdb_state->repinfo->myhost);
    info->from = 0;
    info->to = 0;
    info->type = type;
    return udp_send(bdb_state, info, to);
}

void udp_ping(bdb_state_type *bdb_state, char *to)
{
    /* udp_send_header(bdb_state, to, USER_TYPE_UDP_PING); */
    if (send_timestamp(bdb_state, to, USER_TYPE_UDP_TIMESTAMP) > 0) {
        debug_trace("sent ping %s -> %s", gbl_myhostname, to);
    }
}

static void ping_all_int(bdb_state_type *bdb_state, int type)
{
    repinfo_type *repinfo = bdb_state->repinfo;
    const char *nodes[REPMAX];
    int i = net_get_all_nodes(repinfo->netinfo, nodes);

    while (i--) {
        send_timestamp(bdb_state, nodes[i], type);
    }
}

void udp_ping_all(bdb_state_type *bdb_state)
{
    ping_all_int(bdb_state, USER_TYPE_UDP_TIMESTAMP);
}

void udp_ping_ip(bdb_state_type *bdb_state, char *ip)
{
    char straddr[256];
    char *strport = strstr(ip, ":");
    *strport = '\0';
    ++strport;
    int port = strtol(strport, NULL, 10);

    struct sockaddr_in addr;
    struct sockaddr *paddr = (struct sockaddr *)&addr;
    int rc = inet_pton(AF_INET, ip, &addr.sin_addr);
    if (rc < 0) {
        logmsgperror("upd_ping_ip:inet_pton");
        return;
    } else if (rc == 0) {
        logmsg(LOGMSG_ERROR, "%s not a valid address\n", ip);
        return;
    }
    addr.sin_port = htons(port);
    addr.sin_family = AF_INET;

    repinfo_type *repinfo = bdb_state->repinfo;
    ack_info *info;
    new_ack_info(info, sizeof(struct timeval), bdb_state->repinfo->myhost);

    size_t len = ack_info_size(info);
    void *payload = ack_info_data(info);

    info->from = 0;
    info->to = 0;
    info->type = USER_TYPE_UDP_TIMESTAMP;
    gettimeofday(payload, NULL);
    ack_info_from_cpu(info);

    size_t nsent = sendto(repinfo->udp_fd, info, len, 0, paddr, sizeof(addr));
    if (nsent != len) {
        logmsgperror("udp_ping_ip:sendto");
        ack_info_to_cpu(info);
        printf("total len:%zu, hdr:%d type:%d len:%d from:%d to:%d %s\n", len,
               info->hdrsz, info->type, info->len, info->from, info->to,
               print_addr(&addr, straddr));
        return;
    }
    debug_trace("sent ping to %s", print_addr(&addr, straddr));
}

static void udp_bind(repinfo_type *repinfo)
{
    struct sockaddr_in *addr;
    socklen_t socklen = sizeof(*addr);

    repinfo->udp_fd = socket(AF_INET, SOCK_DGRAM, 0);
    if (repinfo->udp_fd < 0) {
        logmsgperror("udp_bind:socket");
        exit(1);
    }

    repinfo->udp_addr = addr = calloc(1, socklen);
    addr->sin_addr.s_addr = htonl(INADDR_ANY);
    addr->sin_port = htons(get_host_port(repinfo->netinfo));
    addr->sin_family = AF_INET;

    if (bind(repinfo->udp_fd, (struct sockaddr *)addr, socklen)) {
        logmsgperror("udp_bind:bind");
        exit(1);
    }
}
struct thdpool *gbl_udppfault_thdpool = NULL;

/* udppfaultpool threads are known to the thread manager for their lifetime: a clean exit (stop_threads) stops the
 * pool, then waits for them to exit before it frees the DB_ENV they use.  Work that starts once the exit has begun
 * does nothing (db_is_exiting). */
static void udppfault_thd_start(struct thdpool *pool, void *thddata)
{
    thrman_register(THRTYPE_UDPPFAULT);
}

static void udppfault_thd_end(struct thdpool *pool, void *thddata)
{
    thrman_unregister();
}

int udppfault_thdpool_init(void)
{
    gbl_udppfault_thdpool = thdpool_create("udppfaultpool", 0);

    thdpool_set_init_fn(gbl_udppfault_thdpool, udppfault_thd_start);
    thdpool_set_delt_fn(gbl_udppfault_thdpool, udppfault_thd_end);

    thdpool_set_minthds(gbl_udppfault_thdpool, 0);
    thdpool_set_maxthds(gbl_udppfault_thdpool, 8);
    thdpool_set_maxqueue(gbl_udppfault_thdpool, 1000);
    thdpool_set_linger(gbl_udppfault_thdpool, 10);
    thdpool_set_longwaitms(gbl_udppfault_thdpool, 10000);

    return 0;
}

/* USER_TYPE_UDP_PREFAULT_UFID payload: the file's UFID, then the page number */
enum { UDP_PREFAULT_UFID_LEN = DB_FILE_ID_LEN + sizeof(uint32_t) };

struct udppf_hint {
    uint8_t ufid[DB_FILE_ID_LEN];
    uint32_t pgno;
};

/* Send n (UFID, pgno) pairs in one packet (from the sender thread below).
 * Returns 1 if the packet was sent, 0 if not. */
static int send_prefault(bdb_state_type *bdb_state, const char *tohost, const struct udppf_hint *h, int n)
{
    ack_info *info;
    uint8_t *p_buf;
    uint8_t *p_buf_end;
    int i;

    new_ack_info(info, n * UDP_PREFAULT_UFID_LEN, bdb_state->repinfo->myhost);
    p_buf = ack_info_data(info);
    p_buf_end = p_buf + n * UDP_PREFAULT_UFID_LEN;
    for (i = 0; i < n; i++) {
        p_buf = buf_no_net_put(h[i].ufid, DB_FILE_ID_LEN, p_buf, p_buf_end);
        p_buf = buf_put(&h[i].pgno, sizeof(h[i].pgno), p_buf, p_buf_end);
    }

    info->from = 0;
    info->to = 0;
    info->type = USER_TYPE_UDP_PREFAULT_UFID;
    info->len = n * UDP_PREFAULT_UFID_LEN;

    if (udp_send(bdb_state, info, tohost) <= 0)
        return 0;
    ATOMIC_ADD32(pf_ufid_sent, n);
    return 1;
}

/*
 * UDP prefault hints are sent by one sender thread, started on the first hint.
 * The thread that reads a page from disk (block processor, osql prefault
 * thread) only appends (UFID, pgno) to a small fixed-size queue and never
 * blocks: a hint is dropped if the queue is full. The sender sends the queued
 * hints to the connected replicas, and drops them if this node is no longer the
 * master. The sender is woken only when it sleeps on an empty queue. It packs
 * up to UDPPF_BATCH_MAX (32) pages into one packet, the most the receiver
 * accepts.
 * With rep_write_hints, a replica's write-hint packets (bdb_send_write_hints)
 * go through the same sender: the SQL thread only copies the packet into a
 * second small queue, and the sender sends it to the master of the moment
 * and to the other replicas.
 */
enum { UDPPF_ASYNC_QMAX = 1024, UDPPF_ASYNC_TAKE = 64, UDPPF_BATCH_MAX = 32 };
enum {
    RWH_MAX = DB_RWH_MAX,
    UDPPF_RWH_QMAX = 64,
    UDPPF_RWH_TAKE = 8
}; /* replica write hints: pairs per packet, packets */
/* __memp_rwh_take() writes the pairs that send_prefault() and udp_reader() encode and decode with buf_put/buf_get */
BB_COMPILE_TIME_ASSERT(rwh_pair_len, UDP_PREFAULT_UFID_LEN == DB_RWH_PAIR_LEN && sizeof(uint32_t) == 4);
BB_COMPILE_TIME_ASSERT(rwh_fits_batch, (int)RWH_MAX <= (int)UDPPF_BATCH_MAX);
struct udppf_rwh {
    int n;                                        /* (UFID, pgno) pairs */
    uint8_t buf[RWH_MAX * UDP_PREFAULT_UFID_LEN]; /* in wire format */
};
static struct {
    pthread_mutex_t lk;
    pthread_cond_t cd;
    unsigned head, n;   /* n queued hints from q[head] on, circular */
    unsigned rhead, rn; /* rn queued write-hint packets from rq[rhead] on, circular */
    int sleeping, started;
    bdb_state_type *bdb_state;
    struct udppf_hint q[UDPPF_ASYNC_QMAX];
    struct udppf_rwh rq[UDPPF_RWH_QMAX];
} udppf_async = {.lk = PTHREAD_MUTEX_INITIALIZER, .cd = PTHREAD_COND_INITIALIZER};
static uint64_t udppf_async_queued, udppf_async_full, udppf_async_notmaster, udppf_async_wakeups, udppf_async_packets;
static uint64_t udppf_async_rwh_queued, udppf_async_rwh_full, udppf_async_rwh_nomaster;
static uint64_t rwh_sent, rwh_notsent; /* write-hint packets udp_send() sent / did not send */
static uint64_t rwh_peer_stmts, rwh_peer_packets, rwh_peer_pages, rwh_peer_failed;
static int send_write_hints(bdb_state_type *bdb_state, const uint8_t *buf, int n);

static void udppf_async_send(bdb_state_type *bdb_state, const struct udppf_hint *h, int n)
{
    repinfo_type *repinfo = bdb_state->repinfo;
    const char *hosts[REPMAX];
    int i, j, k, nhosts;

    if (!gbl_prefault_udp || repinfo->myhost != repinfo->master_host) {
        ATOMIC_ADD64(udppf_async_notmaster, n);
        return;
    }
    nhosts = net_get_all_nodes_connected(repinfo->netinfo, hosts);
    for (i = 0; i < n; i += UDPPF_BATCH_MAX) {
        k = n - i < UDPPF_BATCH_MAX ? n - i : UDPPF_BATCH_MAX;
        for (j = 0; j < nhosts; j++) {
            if (send_prefault(bdb_state, hosts[j], h + i, k))
                ATOMIC_ADD64(udppf_async_packets, 1);
        }
    }
}

static void *udppf_async_thd(void *arg)
{
    struct udppf_hint h[UDPPF_ASYNC_TAKE];
    struct udppf_rwh r[UDPPF_RWH_TAKE];
    bdb_state_type *bdb_state;
    unsigned i, n, rn;

    /* a generic thread, so that a clean exit waits for it to stop before freeing what it uses */
    thrman_register(THRTYPE_GENERIC);
    comdb2_name_thread("udppf_sender");
    while (!db_is_exiting()) {
        Pthread_mutex_lock(&udppf_async.lk);
        while (udppf_async.n == 0 && udppf_async.rn == 0 && !db_is_exiting()) {
            struct timespec ts;
            udppf_async.sleeping = 1;
            /* wake up at least once a second to notice a clean exit */
            clock_gettime(CLOCK_REALTIME, &ts);
            ts.tv_sec += 1;
            if (pthread_cond_timedwait(&udppf_async.cd, &udppf_async.lk, &ts) != ETIMEDOUT)
                ATOMIC_ADD64(udppf_async_wakeups, 1);
        }
        n = udppf_async.n < UDPPF_ASYNC_TAKE ? udppf_async.n : UDPPF_ASYNC_TAKE;
        for (i = 0; i < n; i++)
            h[i] = udppf_async.q[(udppf_async.head + i) % UDPPF_ASYNC_QMAX];
        udppf_async.head = (udppf_async.head + n) % UDPPF_ASYNC_QMAX;
        udppf_async.n -= n;
        rn = udppf_async.rn < UDPPF_RWH_TAKE ? udppf_async.rn : UDPPF_RWH_TAKE;
        for (i = 0; i < rn; i++)
            r[i] = udppf_async.rq[(udppf_async.rhead + i) % UDPPF_RWH_QMAX];
        udppf_async.rhead = (udppf_async.rhead + rn) % UDPPF_RWH_QMAX;
        udppf_async.rn -= rn;
        bdb_state = udppf_async.bdb_state;
        Pthread_mutex_unlock(&udppf_async.lk);
        for (i = 0; i < rn; i++) {
            if (send_write_hints(bdb_state, r[i].buf, r[i].n) != 0)
                ATOMIC_ADD64(udppf_async_rwh_nomaster, 1);
        }
        if (n > 0)
            udppf_async_send(bdb_state, h, n);
    }
    return NULL;
}

/* Called with udppf_async.lk held, after queueing: unlock, then wake the sender if it sleeps, or start it */
static void udppf_async_kick(bdb_state_type *bdb_state)
{
    int wake, start;

    wake = udppf_async.sleeping;
    udppf_async.sleeping = 0;
    start = !udppf_async.started && !db_is_exiting();
    if (start) {
        udppf_async.started = 1;
        udppf_async.bdb_state = bdb_state;
    }
    Pthread_mutex_unlock(&udppf_async.lk);
    if (wake)
        Pthread_cond_signal(&udppf_async.cd);
    if (start) {
        pthread_t tid;
        extern pthread_attr_t gbl_pthread_attr;
        Pthread_create(&tid, &gbl_pthread_attr, udppf_async_thd, NULL);
    }
}

static void udppf_async_enqueue(bdb_state_type *bdb_state, const unsigned char *ufid, unsigned int pgno)
{
    struct udppf_hint *h;

    Pthread_mutex_lock(&udppf_async.lk);
    if (udppf_async.n == UDPPF_ASYNC_QMAX) {
        Pthread_mutex_unlock(&udppf_async.lk);
        ATOMIC_ADD64(udppf_async_full, 1);
        return;
    }
    h = &udppf_async.q[(udppf_async.head + udppf_async.n) % UDPPF_ASYNC_QMAX];
    memcpy(h->ufid, ufid, DB_FILE_ID_LEN);
    h->pgno = pgno;
    udppf_async.n++;
    ATOMIC_ADD64(udppf_async_queued, 1);
    udppf_async_kick(bdb_state);
}

/* Queue one replica write-hint packet of n pairs (wire format) for the sender */
static void udppf_async_enqueue_rwh(bdb_state_type *bdb_state, const uint8_t *buf, int n)
{
    struct udppf_rwh *r;

    Pthread_mutex_lock(&udppf_async.lk);
    if (udppf_async.rn == UDPPF_RWH_QMAX) {
        Pthread_mutex_unlock(&udppf_async.lk);
        ATOMIC_ADD64(udppf_async_rwh_full, 1);
        return;
    }
    r = &udppf_async.rq[(udppf_async.rhead + udppf_async.rn) % UDPPF_RWH_QMAX];
    memcpy(r->buf, buf, n * UDP_PREFAULT_UFID_LEN);
    r->n = n;
    udppf_async.rn++;
    ATOMIC_ADD64(udppf_async_rwh_queued, 1);
    udppf_async_kick(bdb_state);
}

void udp_prefault_all(bdb_state_type *bdb_state, const unsigned char *ufid, unsigned int pgno)
{
    repinfo_type *repinfo = bdb_state->repinfo;

    if (!gbl_prefault_udp)
        return;

    if (repinfo->myhost != repinfo->master_host)
        return;

    udppf_async_enqueue(bdb_state, ufid, pgno);
}

/*
 * Replica write hints (off by default): at the end of a write
 * statement, or just before the commit it ends with, a replica sends the master
 * one UDP packet with the distinct B-tree leaf pages the statement recorded
 * (berkdb/mp/mp_fget.c), as (UFID, pgno) pairs in the
 * USER_TYPE_UDP_PREFAULT_UFID format, so that the master can prefetch them
 * before its block processor replays the transaction; the other replicas get
 * the same pages, to prefetch them before they replay it.
 * Lossy, never retried.
 */
int gbl_rep_write_hints = 0;
/* Whether the running statement records pages to hint: set when it starts (bdb_rwh_begin), cleared when its pages are
 * sent or dropped (bdb_send_write_hints).  Every recording path tests it, and only it. */
__thread int rwh_recording = 0;
int __memp_rwh_take(uint8_t *buf, int max);
void __memp_rwh_mark_op(const uint8_t *ufid, uint32_t pgno);

/* An osql update or delete of the row with this genid, read by cur: hint its data page */
void bdb_rwh_mark_row(bdb_state_type *bdb_state, bdb_cursor_ifn_t *cur, unsigned long long genid)
{
    int stripe = get_dtafile_from_genid(genid);
    unsigned int pgno;
    DB *dbp;

    if (cur == NULL || (pgno = bdb_cursor_dtapage(cur, genid)) == 0 || stripe < 0 ||
        stripe >= bdb_state->attr->dtastripe || (dbp = bdb_state->dbp_data[0][stripe]) == NULL)
        return;
    __memp_rwh_mark_op(dbp->fileid, pgno);
}

/* Replica write hints: the row with this genid is being written, and ixcur is a cursor on one of its table's indexes:
 * if its real berkdb cursor is on the row's entry, hint that leaf.  The row has an entry in that index, so the master
 * changes it, even in a partial index. */
void bdb_rwh_mark_ix_row(bdb_cursor_ifn_t *ixcur, unsigned long long genid)
{
    const unsigned char *ufid;
    unsigned int pgno = bdb_cursor_ixpage(ixcur, genid, &ufid);

    if (pgno != 0)
        __memp_rwh_mark_op(ufid, pgno);
}

/*
 * Blob leaves: each blob record a replica SQL thread fetches is saved as (table, search genid, blob number, stripe,
 * leaf page) in a per-thread ring of the RWH_BLOB_MAX most recent fetches (bdb_rwh_blob_save, called from
 * bdb/fetch.c), reset with the hint list.  An osql delete of a row, or an update that changes one of its blobs, hints
 * the saved leaves of those blobs of that row (bdb_rwh_mark_blobs): the old-blob leaves the master's block processor
 * reads.  A blob an update leaves unchanged is not hinted if the master surely skips it (inplace blob optimization;
 * see db/osqlsqlthr.c).  The written row's blobs are fetched right before its write (in an UPDATE's write loop, or by
 * a one-pass DELETE's WHERE clause), so a few recent fetches are enough.  A two-pass DELETE hints them when its first
 * pass selects the row (OP_RowSetAdd, db/sqlglue.c).
 */
#define RWH_BLOB_MAX 64
static __thread struct {
    const bdb_state_type *tbl;
    unsigned long long genid;
    unsigned int pgno;
    unsigned char blobno, stripe;
} rwh_blob[RWH_BLOB_MAX];
static __thread unsigned int rwh_blob_n; /* fetches saved since the reset */

/* A recording statement fetched blob blobno of the row with this search genid of table bdb_state from leaf pgno of
 * the blob file of this stripe */
void bdb_rwh_blob_save(bdb_state_type *bdb_state, unsigned int pgno, unsigned long long genid, int blobno, int stripe)
{
    unsigned int i;

    if (rwh_blob_n > 0) {
        i = (rwh_blob_n - 1) % RWH_BLOB_MAX;
        if (rwh_blob[i].tbl == bdb_state && rwh_blob[i].genid == genid && rwh_blob[i].blobno == blobno &&
            rwh_blob[i].pgno == pgno)
            return;
    }
    i = rwh_blob_n++ % RWH_BLOB_MAX;
    rwh_blob[i].tbl = bdb_state;
    rwh_blob[i].genid = genid;
    rwh_blob[i].pgno = pgno;
    rwh_blob[i].blobno = blobno;
    rwh_blob[i].stripe = stripe;
}

/* An osql delete, or update, of the row with this genid reads the old value of the blobs in mask (bit n: blob n):
 * hint the leaves the statement fetched them from */
void bdb_rwh_mark_blobs(bdb_state_type *bdb_state, unsigned long long genid, unsigned int mask)
{
    unsigned int i, n = rwh_blob_n < RWH_BLOB_MAX ? rwh_blob_n : RWH_BLOB_MAX;
    DB *dbp;

    genid = get_search_genid(bdb_state, genid);
    for (i = 0; i < n; i++)
        if (rwh_blob[i].tbl == bdb_state && rwh_blob[i].genid == genid && (mask & (1U << rwh_blob[i].blobno)) &&
            (dbp = bdb_state->dbp_data[rwh_blob[i].blobno + 1][rwh_blob[i].stripe]) != NULL)
            __memp_rwh_mark_op(dbp->fileid, rwh_blob[i].pgno);
}

/* Send n (UFID, pgno) pairs (wire format) to host as one packet of the given type */
static int send_ufid_pairs(bdb_state_type *bdb_state, const char *host, int type, const uint8_t *buf, int n)
{
    ack_info *info;

    new_ack_info(info, n * UDP_PREFAULT_UFID_LEN, bdb_state->repinfo->myhost);
    memcpy(ack_info_data(info), buf, n * UDP_PREFAULT_UFID_LEN);
    info->type = type;
    return udp_send(bdb_state, info, host);
}

/* Send n (UFID, pgno) pairs (wire format) to the current master in one packet, and to every other connected replica
 * as one USER_TYPE_UDP_PREFAULT_UFID packet, so that they prefetch the pages too; -1 if there is no master to send to
 */
static int send_write_hints(bdb_state_type *bdb_state, const uint8_t *buf, int n)
{
    repinfo_type *repinfo = bdb_state->repinfo;
    const char *master = repinfo->master_host;
    const char *hosts[REPMAX];
    int i, nhosts, npeers;

    if (!gbl_rep_write_hints || master == repinfo->myhost || master == db_eid_invalid || master == NULL)
        return -1;
    if (send_ufid_pairs(bdb_state, master, USER_TYPE_REP_WRITE_HINTS, buf, n) > 0)
        ATOMIC_ADD64(rwh_sent, 1);
    else
        ATOMIC_ADD64(rwh_notsent, 1);

    nhosts = net_get_all_nodes_connected(repinfo->netinfo, hosts);
    for (i = npeers = 0; i < nhosts; i++) {
        if (hosts[i] == master)
            continue;
        npeers++;
        if (send_ufid_pairs(bdb_state, hosts[i], USER_TYPE_UDP_PREFAULT_UFID, buf, n) > 0) {
            ATOMIC_ADD64(rwh_peer_packets, 1);
            ATOMIC_ADD64(rwh_peer_pages, n);
        } else {
            ATOMIC_ADD64(rwh_peer_failed, 1);
        }
    }
    if (npeers)
        ATOMIC_ADD64(rwh_peer_stmts, 1);
    return 0;
}

/* A statement starts: forget the pages and blob fetches recorded so far, and record its own if on and this node is
 * not the master */
void bdb_rwh_begin(bdb_state_type *bdb_state, int on)
{
    __memp_rwh_take(NULL, 0);
    rwh_blob_n = 0;
    rwh_recording = on && !bdb_amimaster(bdb_state);
}

/* Send this thread's recorded pages to the master if send is set (through the sender thread), forget them and the
 * saved blob fetches, and stop recording */
void bdb_send_write_hints(bdb_state_type *bdb_state, int send)
{
    repinfo_type *repinfo = bdb_state->repinfo;
    const char *master = repinfo->master_host;
    uint8_t buf[RWH_MAX * UDP_PREFAULT_UFID_LEN];
    int n;

    rwh_recording = 0;
    rwh_blob_n = 0;
    if (!send || !gbl_rep_write_hints || master == repinfo->myhost || master == db_eid_invalid || master == NULL) {
        __memp_rwh_take(NULL, 0);
        return;
    }
    n = __memp_rwh_take(buf, RWH_MAX);
    if (n == 0)
        return;
    udppf_async_enqueue_rwh(bdb_state, buf, n);
}

static void print_ping_rtt(ack_info *info)
{
    struct timeval now, *sent, diff;
    if (info == NULL)
        return;
    gettimeofday(&now, NULL);
    sent = ack_info_data(info);
    timersub(&now, sent, &diff);
    const char *type;
    switch (info->type) {
    case USER_TYPE_UDP_TIMESTAMP_ACK:
        type = "UDP";
        break;
    case USER_TYPE_TCP_TIMESTAMP_ACK:
        type = "TCP";
        break;
    case USER_TYPE_PING_TIMESTAMP_ACK:
        type = "TCP->UDP";
        break;
    default:
        type = "???";
        break;
    }
    logmsg(LOGMSG_USER, "NODE:%s %s time:%.3fms\n", ack_info_from_host(info), 
           type, (double)diff.tv_sec * 1000 + (double)diff.tv_usec / 1000);
}

int enque_udppfault_ufid(bdb_state_type *bdb_state, const uint8_t *ufid, unsigned int pgno);

static void udp_reader(int fd, short what, void *arg)
{
    bdb_state_type *bdb_state = arg;
    void *data;
    /* the largest packet: a header, a host name (lrl names are < 512 bytes) and a batch of
       hint pairs; a larger one is truncated by recvfrom() and dropped below */
    uint8_t buff[sizeof(ack_info) + 512 + UDPPF_BATCH_MAX * UDP_PREFAULT_UFID_LEN + 512] = {0};
    ack_info *info = (ack_info *)buff;
    uint8_t *p_buf, *p_buf_end;
    uint8_t *buff_end = buff + sizeof(buff);
    ssize_t nrecv;
    time_t now;
    static time_t lastpr = 0;
    char *from;
    int type;

    struct pollfd pol;
    pol.fd = fd;
    pol.events = POLLIN;

    // poll for any data on fd, if no data for one second, return to caller
    int rc = poll(&pol, 1, 1000);
    if (rc == 0 || (pol.revents & POLLIN) == 0)
        return;
    if (rc < 0) {
        logmsg(LOGMSG_ERROR, "udp_reader:%d: poll err %d %s\n", __LINE__, errno, strerror(errno));
        return;
    }

#ifdef UDP_DEBUG
    repinfo_type *repinfo = bdb_state->repinfo;
    netinfo_type *netinfo = repinfo->netinfo;
    char straddr[256];
    struct sockaddr_in addr;
    struct sockaddr_in *paddr = &addr;
    struct sockaddr *ptr;
    socklen_t socklen = sizeof(addr);
    ptr = (struct sockaddr *)&addr;
    nrecv = recvfrom(fd, &buff, sizeof(buff), 0, ptr, &socklen);
#else
    nrecv = recvfrom(fd, &buff, sizeof(buff), 0, NULL, NULL);
#endif

    if (nrecv < 0) {
        logmsgperror("udp_reader:recvfrom");
        return;
    }

    ++recd_udp;

    if (udp_recv(info, &nrecv) == 0) {
        return;
    }

    if (ack_info_size(info) != nrecv) {
        if ((now = time(NULL)) > lastpr) {
            logmsg(LOGMSG_ERROR,
                   "%s:invalid read of %zd (header suggests: %u)\n", __func__,
                   nrecv, ack_info_size(info));
            lastpr = now;
        }
        return;
    }

    /* Old format included source/dest node numbers - no longer have that
     * luxury - read them from
     * the packet past the data payload. */
    if (info->to != 0 && info->from != 0) {
        if ((now = time(NULL)) > lastpr) {
            logmsg(LOGMSG_ERROR,
                   "unexpected to/from setting: from=%d to=%d type=%d\n",
                   info->from, info->to, info->type);
            lastpr = now;
        }
        return;
    }

    from = ack_info_from_host(info);
    /* sanity check? */
    if (from == NULL || from <= (char *)buff ||
        from + info->fromlen - 1 >= (char *)buff_end ||
        from[info->fromlen - 1] != 0) {
        if ((now = time(NULL)) > lastpr) {
            logmsg(LOGMSG_ERROR,
                   "invalid packet? hdrsz=%u fromlen=%d from=%p buff=%p "
                   "buff_end=%p\n",
                   info->hdrsz, info->fromlen, from, buff, buff_end);
            fsnapf(stdout, info, 64);
            lastpr = now;
        }
        return;
    }
    struct interned_string *from_interned = intern_ptr(from);
    from = from_interned->str;

/* If to == 0 it was probably through udp_ping_ip */
#if 0
        if(info->to && info->to != bdb_state->repinfo->myhost) {
            ++rect_udp;
            /* Not intended for me; discard it */
            continue;
        }
#endif

    type = info->type;
    switch (type) {
    case USER_TYPE_BERKDB_NEWSEQ:
        data = ack_info_data(info);
        berkdb_receive_rtn(NULL, bdb_state, from, from_interned, type, data, info->len, 0);
        debug_trace("received lsn from: %s %s", from,
                    print_addr(paddr, straddr));
#ifdef UDP_DEBUG
        /* ack every received lsn. */
        udp_send_header(bdb_state, from, USER_TYPE_UDP_ACK);
        debug_trace("sent ack %d -> %s", info->to, from);
#endif
        break;

    case USER_TYPE_UDP_PREFAULT:
        /* the old prefault hint by dbreg id: no longer sent, dropped */
        break;

    case USER_TYPE_UDP_PREFAULT_UFID: {
        /* 1 to UDPPF_BATCH_MAX (UFID, pgno) pairs from the master's sender thread, or from the sender thread of
           a replica that ran a write statement (rep_write_hints) */
        uint32_t pgno = 0;
        if (info->len == 0 || info->len % UDP_PREFAULT_UFID_LEN != 0 ||
            info->len / UDP_PREFAULT_UFID_LEN > UDPPF_BATCH_MAX)
            break;
        data = ack_info_data(info);
        p_buf_end = (uint8_t *)data + info->len;
        for (p_buf = data; p_buf < p_buf_end; p_buf += UDP_PREFAULT_UFID_LEN) {
            buf_get(&pgno, sizeof(pgno), p_buf + DB_FILE_ID_LEN, p_buf_end);
            ++pf_ufid_recd;
            if (enque_udppfault_ufid(bdb_state, p_buf, pgno) != 0)
                ++pf_ufid_dropped;
        }
        break;
    }

    case USER_TYPE_REP_WRITE_HINTS: {
        /* replica write hints: used only by the master, with rep_write_hints on */
        uint32_t pgno = 0;
        if (info->len == 0 || info->len % UDP_PREFAULT_UFID_LEN != 0 || info->len / UDP_PREFAULT_UFID_LEN > RWH_MAX ||
            !gbl_rep_write_hints || bdb_state->repinfo->myhost != bdb_state->repinfo->master_host)
            break;
        data = ack_info_data(info);
        p_buf_end = (uint8_t *)data + info->len;
        for (p_buf = data; p_buf < p_buf_end; p_buf += UDP_PREFAULT_UFID_LEN) {
            buf_get(&pgno, sizeof(pgno), p_buf + DB_FILE_ID_LEN, p_buf_end);
            if (enque_udppfault_ufid(bdb_state, p_buf, pgno) != 0)
                ++pf_ufid_dropped;
        }
        break;
    }

    case USER_TYPE_UDP_ACK:
        debug_trace("received ack from %s %s", from,
                    print_addr(paddr, straddr));
        break;

    case USER_TYPE_UDP_PING: {
        udp_send_header(bdb_state, from, USER_TYPE_UDP_ACK);
        debug_trace("sent ack %d -> %s", info->to, from);
        break;
    }

    case USER_TYPE_UDP_TIMESTAMP: {
        /* Just send the packet back */
        ack_info *ackrsp;
        new_ack_info(ackrsp, info->len, bdb_state->repinfo->myhost);
        ackrsp->type = USER_TYPE_UDP_TIMESTAMP_ACK;
        memcpy(ack_info_data(ackrsp), ack_info_data(info), info->len);
        udp_send(bdb_state, ackrsp, from);
        debug_trace("recd timestamp from %s %s", from,
                    print_addr(paddr, straddr));
        break;
    }

    case USER_TYPE_COHERENCY_LEASE:
        data = ack_info_data(info);
        receive_coherency_lease(NULL, bdb_state, from, from_interned,
                                USER_TYPE_COHERENCY_LEASE, data, info->len, 0);
        break;

    case USER_TYPE_PAGE_COMPACT:
        data = ack_info_data(info);
        berkdb_receive_msg(NULL, bdb_state, from, from_interned, USER_TYPE_PAGE_COMPACT, data,
                           info->len, 0);
        break;

    case USER_TYPE_UDP_TIMESTAMP_ACK:
    case USER_TYPE_PING_TIMESTAMP_ACK:
        print_ping_rtt(info);
        break;

    default:
        if ((now = time(NULL)) > lastpr) {
            logmsg(LOGMSG_ERROR, "%s: recd unknown packet type:%d from:%s\n",
                   __func__, type, from);
            lastpr = now;
        }
        break;
    }

#ifdef UDP_DEBUG
    /* dont do this accounting unless in debug mode.
     * it slows down because it needs to get a lock */
    net_inc_recv_cnt_from(netinfo, from);
#endif
}

static void *udp_reader_thd(void *arg)
{
    bdb_state_type *bdb_state = arg;
    repinfo_type *repinfo = bdb_state->repinfo;
    int fd = repinfo->udp_fd;
    bdb_thread_event(bdb_state, BDBTHR_EVENT_START);
    while (!db_is_exiting()) {
        udp_reader(fd, 0, bdb_state);
    }
    bdb_thread_event(bdb_state, BDBTHR_EVENT_DONE);
    return NULL;
}

void start_udp_reader(bdb_state_type *bdb_state)
{
    repinfo_type *repinfo = bdb_state->repinfo;
    netinfo_type *netinfo = repinfo->netinfo;
    if (!is_real_netinfo(netinfo)) {
        return;
    }
    udp_bind(repinfo);
    pthread_t *thread = &repinfo->udp_thread;
    extern pthread_attr_t gbl_pthread_attr;
    Pthread_create(thread, &gbl_pthread_attr, udp_reader_thd, bdb_state);
}

void udp_summary(void)
{
    logmsg(LOGMSG_USER, 
           "udp packets sent: %u\n"
           "udp packets failed to send: %u\n"
           "udp packets received: %u\n"
           "udp packets received with len mismatch: %u\n"
           "udp packets received with destination mismatch: %u\n",
           sent_udp, fail_udp, recd_udp, recl_udp, rect_udp);
    logmsg(LOGMSG_USER,
           "udp prefault ufid hints sent: %u\n"
           "udp prefault ufid hints received: %u\n"
           "udp prefault ufid hints dropped (queue full): %u\n"
           "udp prefault ufid hints pinned: %u\n"
           "udp prefault ufid hints skipped (file not open): %u\n",
           pf_ufid_sent, pf_ufid_recd, pf_ufid_dropped, udp_pf_ufid_pinned, udp_pf_ufid_skipped);
    logmsg(LOGMSG_USER,
           "udp write-hint packets sent: %" PRIu64 "\n"
           "udp write-hint packets not sent (send failed or dropped): %" PRIu64 "\n",
           rwh_sent, rwh_notsent);
    if (udppf_async.started)
        logmsg(LOGMSG_USER,
               "udp prefault async hints queued: %" PRIu64 "\n"
               "udp prefault async hints dropped (queue full): %" PRIu64 "\n"
               "udp prefault async hints dropped (not master): %" PRIu64 "\n"
               "udp prefault async sender wakeups: %" PRIu64 "\n"
               "udp prefault async packets sent: %" PRIu64 "\n"
               "udp prefault async write-hint packets queued: %" PRIu64 "\n"
               "udp prefault async write-hint packets dropped (queue full): %" PRIu64 "\n"
               "udp prefault async write-hint packets dropped (no master): %" PRIu64 "\n"
               "udp prefault async write-hint peer fanout statements: %" PRIu64 "\n"
               "udp prefault async write-hint peer fanout packets sent: %" PRIu64 "\n"
               "udp prefault async write-hint peer fanout pages sent: %" PRIu64 "\n"
               "udp prefault async write-hint peer fanout packets failed: %" PRIu64 "\n",
               udppf_async_queued, udppf_async_full, udppf_async_notmaster, udppf_async_wakeups, udppf_async_packets,
               udppf_async_rwh_queued, udppf_async_rwh_full, udppf_async_rwh_nomaster, rwh_peer_stmts, rwh_peer_packets,
               rwh_peer_pages, rwh_peer_failed);
}

void udp_stats(unsigned int *in_sent_udp, unsigned int *in_fail_udp,
               unsigned int *in_recd_udp)
{
    *in_sent_udp = sent_udp;
    *in_fail_udp = fail_udp;
    *in_recd_udp = recd_udp;
}

// Zero out all counters
void udp_reset(netinfo_type *netinfo)
{
    if (!netinfo) return;
    rect_udp = recl_udp = fail_udp = sent_udp = recd_udp = 0;
    pf_ufid_sent = pf_ufid_recd = pf_ufid_dropped = udp_pf_ufid_pinned = udp_pf_ufid_skipped = 0;
    udppf_async_queued = udppf_async_full = udppf_async_notmaster = udppf_async_wakeups = udppf_async_packets = 0;
    udppf_async_rwh_queued = udppf_async_rwh_full = udppf_async_rwh_nomaster = 0;
    rwh_sent = rwh_notsent = 0;
    rwh_peer_stmts = rwh_peer_packets = rwh_peer_pages = rwh_peer_failed = 0;
    net_reset_udp_stat(netinfo);
}

void tcp_ping_all(bdb_state_type *bdb_state)
{
    ping_all_int(bdb_state, USER_TYPE_TCP_TIMESTAMP);
}

void tcp_ping(bdb_state_type *bdb_state, char *to)
{
    if (send_timestamp(bdb_state, to, USER_TYPE_TCP_TIMESTAMP) > 0) {
        debug_trace("sent ping %s -> %s", gbl_myhostname, to);
    }
}

void handle_tcp_timestamp(bdb_state_type *bdb_state, ack_info *info,
                          char *tohost)
{
    int type;

    ack_info_to_cpu(info);
    size_t size = ack_info_size(info);

    info->type = type = USER_TYPE_TCP_TIMESTAMP_ACK;
    info->from = info->to = 0;
    ack_info_from_cpu(info);

    net_send(bdb_state->repinfo->netinfo, tohost, type, info, size, 1);
}

void handle_tcp_timestamp_ack(bdb_state_type *bdb_state, ack_info *info)
{
    ack_info_to_cpu(info);
    print_ping_rtt(info);
}

int send_myseqnum_to_master_udp(bdb_state_type *bdb_state)
{
    ack_info *info;
    uint8_t *p_buf;
    int rc = 0;

    new_ack_info(info, BDB_SEQNUM_TYPE_LEN, bdb_state->repinfo->myhost);
    p_buf = ack_info_data(info);

    if (0 == (rc = get_myseqnum(bdb_state, p_buf))) {
        info->from = 0;
        info->to = 0;
        info->type = USER_TYPE_BERKDB_NEWSEQ;
        udp_send(bdb_state, info, bdb_state->repinfo->master_host);
    } else {
        static time_t lastpr = 0;
        time_t now;
        static uint64_t count = 0;

        count++;
        if ((now = time(NULL)) > lastpr) {
            logmsg(LOGMSG_ERROR,
                   "%s: get_myseqnum returned non-0, count=%" PRIu64 "\n",
                   __func__, count);
            lastpr = now;
        }
    }
    return rc;
}

int gbl_verbose_send_coherency_lease;

void send_coherency_leases(bdb_state_type *bdb_state, int lease_time,
                           int *inc_wait)
{
    int count, comcount, i, do_send, use_udp, master_is_coherent;
    uint8_t *p_buf, *p_buf_end, buf[COLEASE_TYPE_LEN];
    struct interned_string *hostlist[REPMAX];
    struct interned_string *comlist[REPMAX];
    colease_t colease;
    static int last_count = 0;

    colease.issue_time = gettimeofday_ms();
    colease.lease_ms = lease_time;

    if (bdb_state->attr->leasebase_trace) {
        static time_t lastpr = 0;
        time_t now;
        if ((now = time(NULL)) > lastpr) {
            logmsg(LOGMSG_INFO, "%s: lease base time is %" PRIu64 "\n",
                   __func__, colease.issue_time);
            lastpr = now;
        }
    }

    use_udp = bdb_state->attr->coherency_lease_udp;

    if (!use_udp) {
        p_buf = buf;
        p_buf_end = buf + COLEASE_TYPE_LEN;

        if (!(colease_type_put(&colease, p_buf, p_buf_end)))
            abort();
    }

    count = net_get_all_nodes_connected_interned(bdb_state->repinfo->netinfo, hostlist);
    comcount =
        net_get_all_commissioned_nodes_interned(bdb_state->repinfo->netinfo, comlist);

    if (count != comcount) {
        static time_t lastpr = 0;
        time_t now = time(NULL);

        /* Assume disconnected node(s) are incoherent */
        *inc_wait = 1;

        if (gbl_verbose_send_coherency_lease &&
            (last_count != count || (now = time(NULL)) - lastpr)) {
            char *machs = (char *)malloc(1);
            int machs_len = 0;
            machs[0] = '\0';

            for (i = 0; i < count; i++) {
                machs_len += (strlen(hostlist[i]->str) + 2);
                machs = (char *)realloc(machs, machs_len);
                strcat(machs, hostlist[i]->str);
                strcat(machs, " ");
            }
            logmsg(LOGMSG_INFO,
                   "%s: only %d of %d nodes are connected: %s epoch=%ld\n",
                   __func__, count, comcount, machs, time(NULL));
            free(machs);
            lastpr = now;
        }
    } else if (last_count != comcount) {
        logmsg(LOGMSG_INFO, "%s: sending leases to all nodes, epoch=%ld\n",
               __func__, time(NULL));
    }

    last_count = count;

    /* Check our master-lease */
    if (bdb_state->attr->master_lease) {
        master_is_coherent = verify_master_leases_int(bdb_state, __func__, __LINE__);
    } else
        master_is_coherent = 1;

    for (i = 0; i < count; i++) {
        struct hostinfo *h = retrieve_hostinfo(hostlist[i]);
        Pthread_mutex_lock(&(bdb_state->coherent_state_lock));

        if (!master_is_coherent || h->coherent_state != STATE_COHERENT) {
            *inc_wait = 1;
        }
        do_send = master_is_coherent && h->coherent_state == STATE_COHERENT; 
        Pthread_mutex_unlock(&(bdb_state->coherent_state_lock));

        if (do_send) {
            if (use_udp) {
                ack_info *info;
                new_ack_info(info, COLEASE_TYPE_LEN,
                        bdb_state->repinfo->myhost);
                p_buf = ack_info_data(info);
                p_buf_end = p_buf + COLEASE_TYPE_LEN;
                if (!(colease_type_put(&colease, p_buf, p_buf_end)))
                    abort();

                info->from = 0;
                info->to = 0;
                info->type = USER_TYPE_COHERENCY_LEASE;
                info->len = COLEASE_TYPE_LEN;

                udp_send(bdb_state, info, hostlist[i]->str);
            } else {
                net_send_message(bdb_state->repinfo->netinfo, hostlist[i]->str,
                                 USER_TYPE_COHERENCY_LEASE, buf,
                                 COLEASE_TYPE_LEN, 0, 0);
            }
        } else {
            static time_t lastpr = 0;
            time_t now;
            if (gbl_verbose_send_coherency_lease &&
                (now = time(NULL)) - lastpr) {
                logmsg(LOGMSG_ERROR,
                       "%s: not sending to %s: "
                       "master_is_coherent=%d\n",
                       __func__, hostlist[i]->str, master_is_coherent);
                lastpr = now;
            }
        }
    }
}

void handle_ping_timestamp(bdb_state_type *bdb_state, ack_info *info, char *to)
{
    ack_info_to_cpu(info);
    info->to = 0;
    info->from = 0;
    info->type = USER_TYPE_PING_TIMESTAMP_ACK;
    udp_send(bdb_state, info, to);
}

void ping_all(bdb_state_type *bdb_state)
{
    ping_all_int(bdb_state, USER_TYPE_PING_TIMESTAMP);
}

void ping_node(bdb_state_type *bdb_state, char *to)
{
    if (send_timestamp(bdb_state, to, USER_TYPE_TCP_TIMESTAMP) > 0) {
        debug_trace("sent ping %s -> %s", gbl_myhostname, to);
    }
}

/* vim: set sw=4 ts=4 et: */
static int prepare_pg_compact_msg(bdb_state_type *bdb_state, ack_info *info,
                                  int32_t fileid, uint32_t size,
                                  const void *data)
{
    uint8_t *p_buf;
    uint8_t *p_buf_end;
    pgcomp_snd_t snd;

    snd.id = fileid;
    snd.size = size;

    p_buf = ack_info_data(info);
    p_buf_end = p_buf + BDB_PGCOMP_SND_TYPE_LEN + size;

    (void)pgcomp_snd_type_put(&snd, p_buf, p_buf_end, data);

    info->from = info->to = 0;
    info->type = USER_TYPE_PAGE_COMPACT;

    return 0;
}

int send_pg_compact_req(bdb_state_type *bdb_state, int32_t fileid,
                        uint32_t size, const void *data)
{
    int rc;
    char *master;
    ack_info *info;
    uint8_t *p_buf;
    repinfo_type *repinfo;

    if (size > PGCOMPMAXLEN)
        return E2BIG;

    repinfo = bdb_state->repinfo;
    master = repinfo->master_host;

    if (repinfo->myhost == repinfo->master_host)
        rc = enqueue_pg_compact_work(bdb_state, fileid, size, data);
    else {
        new_ack_info(info, BDB_PGCOMP_SND_TYPE_LEN + size, repinfo->myhost);
        rc = prepare_pg_compact_msg(bdb_state, info, fileid, size, data);

        if (rc != 0)
            goto out;

        if (bdb_state->attr->page_compact_udp)
            rc = udp_send(bdb_state, info, master);
        else {
            p_buf = ack_info_data(info);
            rc = net_send(repinfo->netinfo, master, USER_TYPE_PAGE_COMPACT,
                          p_buf, BDB_PGCOMP_SND_TYPE_LEN + size, 1);
        }
    }
#ifdef PGCOMP_DBG
    char dbgbuf[(size << 1) + 1];
    const char *p = data;
    for (int i = 0; i != size; ++i)
        sprintf(dbgbuf + (i << 1), "%02x", *(p + i));
    dbgbuf[size << 1] = 0;
    fprintf(
        stderr,
        "(!) %s %d: sent DBT data (%d bytes) %s in fileid %d for compaction\n",
        __FILE__, __LINE__, size, dbgbuf, fileid);
#endif
out:
    return rc;
}

int send_truncate_to_master(bdb_state_type *bdb_state, unsigned file, unsigned offset)
{
    int timeout = 10 * 1000, rc;
    uint8_t buf[sizeof(DB_LSN)];
    DB_LSN trunc_lsn;
    u_int8_t *p_buf, *p_buf_end;

    if (bdb_state->repinfo->master_host == bdb_state->repinfo->myhost) {
        logmsg(LOGMSG_ERROR, "%s: I am the master\n", __func__);
        return -1;
    }

    trunc_lsn.file = file;
    trunc_lsn.offset = offset;

    p_buf = buf;
    p_buf_end = buf + sizeof(DB_LSN);

    db_lsn_type_put(&trunc_lsn, p_buf, p_buf_end);

    rc = net_send_message(
        bdb_state->repinfo->netinfo, bdb_state->repinfo->master_host,
        USER_TYPE_TRUNCATE_LOG, p_buf, sizeof(DB_LSN), 1, timeout);

    return rc;
}

const char *get_hostname_with_crc32(bdb_state_type *bdb_state,
                                    unsigned int hash)
{
    repinfo_type *repinfo = bdb_state->repinfo;
    int tmp = crc32c((const uint8_t *)repinfo->myhost, strlen(repinfo->myhost));
    if (tmp == hash)
        return repinfo->myhost;

    const char *hosts[REPMAX];
    int count = net_get_all_nodes(repinfo->netinfo, hosts);

    for (int i = 0; i < count; i++) {
        if(crc32c((const uint8_t*)hosts[i], strlen(hosts[i])) == hash) 
            return hosts[i];
    }
    return NULL;
}
