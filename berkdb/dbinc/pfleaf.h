/*
   Copyright 2026, Bloomberg Finance L.P.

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

#ifndef _DB_PFLEAF_H_
#define _DB_PFLEAF_H_

/*
 * Batched leaf prefetch (tunable osqlpf_async_io).  A prefetch worker finds
 * the leaves of several keys through the interior pages it has in the cache,
 * then reads the leaves that are not cached with one batch of asynchronous
 * reads into buffer pool buffers.  Prefetch only: no normal read goes
 * through here.
 */

#define DB_PFLEAF_MAX 32 /* keys (and reads) in one batch */

/* one read of a batch */
struct __os_aio_io {
	int fd;
	int direct;  /* the file is opened with O_DIRECT */
	void *buf;
	size_t len;
	off_t off;
	long res;    /* out: bytes read, or -errno */
};

/* os/os_aio.c */
int __os_aio_on __P((void));
int __os_aio_set __P((int));
int __os_aio_read __P((struct __os_aio_io *, int,
    void (*)(void *, int), void *));
int __os_aio_ready __P((void));
void __os_aio_thread_end __P((void));

/* os/os_rw.c */
void __os_io_read_account __P((size_t, u_int64_t, int));

struct __bh;

/* mp/mp_aread.c */
int __memp_aread_alloc __P((DB_MPOOLFILE *, db_pgno_t, struct __bh **));
void __memp_aread_free __P((DB_MPOOLFILE *, db_pgno_t, struct __bh *));
int __memp_aread_start __P((DB_MPOOLFILE *, db_pgno_t, struct __bh *,
    struct __bh **));
int __memp_aread_end __P((DB *, struct __bh *, long));

/* the outcome of the lookup of one key of a batch */
#define DB_PFLEAF_CACHED 0   /* its leaf is cached, or being read */
#define DB_PFLEAF_READ 1     /* its leaf was read into the cache */
#define DB_PFLEAF_FAILED 2   /* the read failed: dropped */
#define DB_PFLEAF_SYNC 3     /* not done: the caller looks it up */
#define DB_PFLEAF_INTERIOR 4 /* not done: a page above the leaf is not cached */
#define DB_PFLEAF_LOCKED 5   /* (caller) gave up on a lock in use: dropped */

struct db_pfleaf {
	DB *dbp;
	const void *key;
	u_int32_t keylen;
	int status; /* out: DB_PFLEAF_* */
};

/* totals since start */
struct db_pfleaf_stats {
	u_int64_t batches;   /* batches run */
	u_int64_t submitted; /* reads submitted */
	u_int64_t read;      /* reads that put a page in the cache */
	u_int64_t failed;    /* reads that failed: page dropped */
	u_int64_t cached;    /* keys whose leaf was cached already */
	u_int64_t sync;      /* keys left to a normal prefetch lookup */
	u_int64_t interior;  /* of which: a page above the leaf not cached */
};

/* btree/bt_pfleaf.c */
int __db_pfleaf_batch __P((DB_ENV *, struct db_pfleaf *, int));
void __db_pfleaf_stats __P((struct db_pfleaf_stats *));

#endif /* !_DB_PFLEAF_H_ */
