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

/*
 * Asynchronous reads of pages into the buffer pool, for the leaf prefetch
 * (dbinc/pfleaf.h).  A read is split in three parts of __memp_fget and
 * __memp_pgread, with the I/O done by the caller between the last two:
 *
 *   __memp_aread_alloc: as __memp_fget for a page not in the pool, allocate
 *	a buffer.  The caller allocates the buffers of all its reads before
 *	it starts any: an allocation may write a dirty page or sleep, and no
 *	reader should wait on a started read meanwhile.
 *   __memp_aread_start: put the buffer in the hash bucket, pinned,
 *	BH_TRASH, then as __memp_pgread, mark it BH_LOCKED and hold its mutex.
 *	A thread that wants the page meanwhile finds the buffer and waits on
 *	that mutex, as it waits for any read in progress.
 *   __memp_aread_end: with the page read into the buffer, call the pgin
 *	function (checksum, byte order, decryption) as __memp_pgread does,
 *	release the mutex, clear BH_LOCKED (and BH_TRASH if the page is good)
 *	and unpin the buffer as __memp_fput does.  A failed or short read
 *	frees the buffer, or leaves it BH_TRASH to a thread waiting for it,
 *	which then reads the page itself as __memp_fget does.  A page that
 *	fails its checksum is handled by pgin as for a normal read.
 *
 * The thread that starts a read must end it: it holds the buffer mutex.
 */

#include "db_config.h"

#include <sys/types.h>
#include <errno.h>
#include <string.h>

#include "db_int.h"
#include "dbinc/db_shash.h"
#include "dbinc/db_page.h"
#include "dbinc/btree.h"
#include "dbinc/mp.h"
#include "dbinc/pfleaf.h"

extern u_int64_t gbl_memp_pgreads;
extern __thread int send_prefault_udp;
struct bdb_state_tag;
void udp_prefault_all(struct bdb_state_tag *, const unsigned char *,
    unsigned int);

static DB_MPOOL_HASH *
memp_aread_bucket(DB_MPOOL *dbmp, MPOOLFILE *mfp, db_pgno_t pgno)
{
	DB_MPOOL_HASH *hp;
	MPOOL *c_mp;
	u_int32_t n_cache;

	n_cache = NCACHE(dbmp->reginfo[0].primary, mfp, pgno);
	c_mp = dbmp->reginfo[n_cache].primary;
	hp = R_ADDR(&dbmp->reginfo[n_cache], c_mp->htab);
	return (&hp[NBUCKET(c_mp, mfp, pgno)]);
}

/* the buffer of the page in the bucket, whatever its state; the bucket is
   locked */
static BH *
memp_aread_find(DB_MPOOL_HASH *hp, MPOOLFILE *mfp, db_pgno_t pgno)
{
	BH *bhp;

	for (bhp = SH_TAILQ_FIRST(&hp->hash_bucket, __bh);
	    bhp != NULL; bhp = SH_TAILQ_NEXT(bhp, hq, __bh))
		if (bhp->pgno == pgno && bhp->mpf == mfp)
			return (bhp);
	return (NULL);
}

/*
 * __memp_aread_alloc --
 *	Allocate the buffer of a read of page pgno of dbmfp.  0 with *allocp
 *	set: pass it to __memp_aread_start, or free it with __memp_aread_free.
 *	0 with *allocp NULL: the page is in the pool already, or being read.
 *	Otherwise an error, and nothing was allocated.
 */
int
__memp_aread_alloc(DB_MPOOLFILE *dbmfp, db_pgno_t pgno, BH **allocp)
{
	BH *bhp;
	DB_ENV *dbenv;
	DB_MPOOL *dbmp;
	DB_MPOOL_HASH *hp;
	MPOOLFILE *mfp;
	u_int32_t n_cache;
	int past_end;

	*allocp = NULL;
	dbenv = dbmfp->dbenv;
	dbmp = dbenv->mp_handle;
	mfp = dbmfp->mfp;

	/* a file without a handle (temporary) or mapped, or no buffer
	   locking: leave the page to a normal read */
	if (dbmfp->fhp == NULL || F_ISSET(dbenv, DB_ENV_NOLOCKING) ||
	    (dbmfp->addr != NULL && F_ISSET(mfp, MP_CAN_MMAP)))
		return (EINVAL);

	hp = memp_aread_bucket(dbmp, mfp, pgno);
	MUTEX_LOCK(dbenv, &hp->hash_mutex);
	bhp = memp_aread_find(hp, mfp, pgno);
	MUTEX_UNLOCK(dbenv, &hp->hash_mutex);
	if (bhp != NULL)
		return (0);

	/* never past the end of the file: that page would be a new one */
	R_LOCK(dbenv, dbmp->reginfo);
	past_end = pgno > mfp->last_pgno;
	R_UNLOCK(dbenv, dbmp->reginfo);
	if (past_end)
		return (DB_PAGE_NOTFOUND);

	n_cache = NCACHE(dbmp->reginfo[0].primary, mfp, pgno);
	return (__memp_alloc_flags(dbmp,
	    &dbmp->reginfo[n_cache], mfp, 0, NULL, 0, allocp));
}

/*
 * __memp_aread_free --
 *	Free a buffer from __memp_aread_alloc for page pgno that was not
 *	started.
 */
void
__memp_aread_free(DB_MPOOLFILE *dbmfp, db_pgno_t pgno, BH *alloc)
{
	DB_ENV *dbenv;
	DB_MPOOL *dbmp;
	MPOOL *c_mp;
	u_int32_t n_cache;

	dbenv = dbmfp->dbenv;
	dbmp = dbenv->mp_handle;
	n_cache = NCACHE(dbmp->reginfo[0].primary, dbmfp->mfp, pgno);
	c_mp = dbmp->reginfo[n_cache].primary;
	R_LOCK(dbenv, &dbmp->reginfo[n_cache]);
	__db_shalloc_free(dbmp->reginfo[n_cache].addr, alloc);
	c_mp->stat.st_pages--;
	R_UNLOCK(dbenv, &dbmp->reginfo[n_cache]);
}

/*
 * __memp_aread_start --
 *	Start the read of page pgno of dbmfp into alloc, its buffer from
 *	__memp_aread_alloc.  0 with *bhpp set: the caller reads the page into
 *	(*bhpp)->buf, then calls __memp_aread_end.  0 with *bhpp NULL: the
 *	page came into the pool meanwhile.  Otherwise an error.  alloc is
 *	used or freed in every case.
 */
int
__memp_aread_start(DB_MPOOLFILE *dbmfp, db_pgno_t pgno, BH *alloc,
    BH **bhpp)
{
	BH *bhp;
	DB_ENV *dbenv;
	DB_MPOOL *dbmp;
	DB_MPOOL_HASH *hp;
	MPOOLFILE *mfp;
	u_int32_t n_cache;
	int ret;

	*bhpp = NULL;
	dbenv = dbmfp->dbenv;
	dbmp = dbenv->mp_handle;
	mfp = dbmfp->mfp;
	n_cache = NCACHE(dbmp->reginfo[0].primary, mfp, pgno);
	hp = memp_aread_bucket(dbmp, mfp, pgno);

	MUTEX_LOCK(dbenv, &hp->hash_mutex);
	if (memp_aread_find(hp, mfp, pgno) != NULL) {
		MUTEX_UNLOCK(dbenv, &hp->hash_mutex);
		__memp_aread_free(dbmfp, pgno, alloc);
		return (0);
	}

	/* as __memp_fget for a page it must read (SECOND_MISS); the miss
	   is counted when the read is tried (__memp_aread_end) */
	bhp = alloc;
	memset(bhp, 0, sizeof(BH));
	bhp->ref = 1;
	bhp->priority = UINT32_T_MAX;
	bhp->pgno = pgno;
	bhp->mpf = mfp;
	SH_TAILQ_INSERT_TAIL(&hp->hash_bucket, bhp, hq);
	hp->hash_priority = SH_TAILQ_FIRST(&hp->hash_bucket, __bh)->priority;
	F_SET(bhp, BH_TRASH);

	MUTEX_LOCK(dbenv, &mfp->mutex);
	++mfp->block_cnt;
	MUTEX_UNLOCK(dbenv, &mfp->mutex);

	if ((ret = __db_mutex_setup(dbenv,
	    &dbmp->reginfo[n_cache], &bhp->mutex, 0)) != 0) {
		__memp_bhfree(dbmp, hp, bhp, 1); /* unlocks the bucket */
		return (ret);
	}

	/* as __memp_pgread: lock the buffer, then let go of the bucket */
	F_SET(bhp, BH_LOCKED);
	MUTEX_LOCK(dbenv, &bhp->mutex);
	MUTEX_UNLOCK(dbenv, &hp->hash_mutex);

#ifdef DIAGNOSTIC
	/* as __memp_fget: __memp_fput decrements it */
	R_LOCK(dbenv, dbmp->reginfo);
	++dbmfp->pinref;
	R_UNLOCK(dbenv, dbmp->reginfo);
#endif
	*bhpp = bhp;
	return (0);
}

/*
 * __memp_aread_end --
 *	End the read of bhp started by __memp_aread_start: nr is the number of
 *	bytes read, or -errno, -EAGAIN if the read was not tried.  dbp is the
 *	handle the page was read for (its UDP prefault is sent to the
 *	replicas, as __memp_fget sends it).  Returns 1 if the page is now in
 *	the pool, else 0.
 */
int
__memp_aread_end(DB *dbp, BH *bhp, long nr)
{
	DB_ENV *dbenv;
	DB_MPOOL *dbmp;
	DB_MPOOL_HASH *hp;
	DB_MPOOLFILE *dbmfp;
	MPOOLFILE *mfp;
	int ok, leaf;

	dbmfp = dbp->mpf;
	dbenv = dbmfp->dbenv;
	dbmp = dbenv->mp_handle;
	mfp = bhp->mpf;
	hp = memp_aread_bucket(dbmp, mfp, bhp->pgno);

	if (nr != -EAGAIN) {
		++mfp->stat.st_cache_miss;
		gbl_memp_pgreads++;
	}
	ok = nr == (long)mfp->stat.st_pagesize;
	if (ok) {
		++mfp->stat.st_page_in;
		/* a page that fails its checksum: pgin does as for a normal
		   read; any other failure only drops the page */
		ok = mfp->ftype == 0 || __memp_pg(dbmfp, bhp, 1) == 0;
	}

	MUTEX_UNLOCK(dbenv, &bhp->mutex);
	MUTEX_LOCK(dbenv, &hp->hash_mutex);
	F_CLR(bhp, BH_LOCKED);
	if (!ok) {
#ifdef DIAGNOSTIC
		R_LOCK(dbenv, dbmp->reginfo);
		--dbmfp->pinref;
		R_UNLOCK(dbenv, dbmp->reginfo);
#endif
		/* as __memp_fget's error path: a waiter sees BH_TRASH and
		   reads the page itself */
		if (bhp->ref == 1)
			__memp_bhfree(dbmp, hp, bhp, 1); /* unlocks the bucket */
		else {
			--bhp->ref;
			MUTEX_UNLOCK(dbenv, &hp->hash_mutex);
		}
		return (0);
	}
	F_CLR(bhp, BH_TRASH);
	leaf = ISLEAF(bhp->buf);
	if (leaf)
		++mfp->stat.st_cache_lmiss;
	else if (ISINTERNAL(bhp->buf))
		++mfp->stat.st_cache_imiss;
	MUTEX_UNLOCK(dbenv, &hp->hash_mutex);

	if (send_prefault_udp && dbp->log_filename != NULL &&
	    TYPE((PAGE *)bhp->buf) == P_LBTREE)
		udp_prefault_all(dbenv->app_private, dbp->fileid, bhp->pgno);

	/* unpin it as any reader does: sets its priority */
	(void)__memp_fput(dbmfp, bhp->buf, 0);
	return (1);
}
