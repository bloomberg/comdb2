/*-
 * See the file LICENSE for redistribution information.
 *
 * Copyright (c) 1996-2003
 *	Sleepycat Software.  All rights reserved.
 */
/*
 * Copyright (c) 1990, 1993, 1994, 1995, 1996
 *	Keith Bostic.  All rights reserved.
 */
/*
 * Copyright (c) 1990, 1993, 1994, 1995
 *	The Regents of the University of California.  All rights reserved.
 *
 * Redistribution and use in source and binary forms, with or without
 * modification, are permitted provided that the following conditions
 * are met:
 * 1. Redistributions of source code must retain the above copyright
 *    notice, this list of conditions and the following disclaimer.
 * 2. Redistributions in binary form must reproduce the above copyright
 *    notice, this list of conditions and the following disclaimer in the
 *    documentation and/or other materials provided with the distribution.
 * 3. Neither the name of the University nor the names of its contributors
 *    may be used to endorse or promote products derived from this software
 *    without specific prior written permission.
 *
 * THIS SOFTWARE IS PROVIDED BY THE REGENTS AND CONTRIBUTORS ``AS IS'' AND
 * ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE
 * IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE
 * ARE DISCLAIMED.  IN NO EVENT SHALL THE REGENTS OR CONTRIBUTORS BE LIABLE
 * FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL
 * DAMAGES (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS
 * OR SERVICES; LOSS OF USE, DATA, OR PROFITS; OR BUSINESS INTERRUPTION)
 * HOWEVER CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT
 * LIABILITY, OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY
 * OUT OF THE USE OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF
 * SUCH DAMAGE.
 */

#include "db_config.h"
#include <stdlib.h>
#include "cheapstack.h"

#if defined (DEBUG_STACK_AT_DB_OPEN_CLOSE)
void comdb2_cheapstack_sym(FILE *f, char *fmt, ...);
#endif

#ifndef lint
static const char revid[] = "$Id: db.c,v 11.283 2003/11/14 05:32:29 ubell Exp $";
#endif /* not lint */

#ifndef NO_SYSTEM_INCLUDES
#include <sys/types.h>
#include <string.h>
#endif
#include <netinet/in.h>

#include "db_int.h"
#include "dbinc/db_page.h"
#include "dbinc/db_shash.h"
#include "dbinc/db_swap.h"
#include "dbinc/btree.h"
#include "dbinc/hash.h"
#include "dbinc/lock.h"
#include "dbinc/log.h"
#include "dbinc/mp.h"
#include "dbinc/qam.h"
#include "dbinc/txn.h"
#include "logmsg.h"
#include <tohex.h>

static int __db_dbenv_mpool __P((DB *, const char *, u_int32_t));
static int __db_disassociate __P((DB *));

#if defined (UFID_HASH_DEBUG)
	void comdb2_cheapstack_sym(FILE *f, char *fmt, ...);
#endif

#if CONFIG_TEST
static void __db_makecopy __P((DB_ENV *, const char *, const char *));
static int  __db_testdocopy __P((DB_ENV *, const char *));
static int  __qam_testdocopy __P((DB *, const char *));
#endif

extern int gbl_is_physical_replicant;

/*
 * DB.C --
 *	This file contains the utility functions for the DBP layer.
 */

/*
 * __db_new_cq --
 *  Create a new cursor queue, add it to the thread-local hashtable,
 *  and hold its lock. __db_release_cq() must be called later to
 *  unlock the cursor queue.
 *
 * PUBLIC: DB_CQ *__db_new_cq __P((DB *));
 */
DB_CQ *
__db_new_cq(db)
	DB *db;
{
	DB_CQ *cq;
	DB_CQ_HASH *h = pthread_getspecific(tlcq_key);

	cq = malloc(sizeof(DB_CQ));
	cq->db = db;
	TAILQ_INIT(&cq->aq);
	TAILQ_INIT(&cq->fq);

	/* If a thread-local hashtable does not exist, create one as well. */
	if (h == NULL) {
		h = malloc(sizeof(DB_CQ_HASH));
		h->h = hash_init(sizeof(DB *));
		Pthread_mutex_init(&h->lk, NULL);
		Pthread_setspecific(tlcq_key, h);

		Pthread_mutex_lock(&gbl_all_cursors.lk);
		TAILQ_INSERT_TAIL(&gbl_all_cursors, h, links);
		Pthread_mutex_unlock(&gbl_all_cursors.lk);
	}

	/* We cheat a bit here: The cursor queue's mutex is the thread-local
	   hashtable's mutex. We don't need per-cursor-queue mutexes because
	   cursor queues are accessed mostly from the same thread. */
	cq->lk = &h->lk;

	/* Hold onto its lock. */
	Pthread_mutex_lock(cq->lk);

	/* Do hash_add under the lock. */
	hash_add(h->h, cq);
	return (cq);
}

/*
 * __db_acquire_cq --
 *  Given a DB structure, lock and return its thread-local cursor queue.
 *  __db_release_cq() must be called later to unlock the cursor queue.
 *
 * PUBLIC: DB_CQ *__db_acquire_cq __P((DB *));
 */
DB_CQ *
__db_acquire_cq(db)
	DB *db;
{
	DB_CQ *cq;
	DB_CQ_HASH *h;

	if ((h = pthread_getspecific(tlcq_key)) == NULL)
		return NULL;

	Pthread_mutex_lock(&h->lk);
	if ((cq = hash_find(h->h, &db)) == NULL)
		Pthread_mutex_unlock(&h->lk);

	return (cq);
}

/*
 * __db_release_cq --
 *  Unlock the thread-local hashtable.
 *
 * PUBLIC: void __db_release_cq __P((DB_CQ *));
 */
void
__db_release_cq(cq)
	DB_CQ *cq;
{
	if (cq == NULL)
		return;
	Pthread_mutex_unlock(cq->lk);
}

/*
 * __db_delete_cq --
 *  Destroy all thread-local free cursors.
 *  This is a pthread key destructor and is called
 *  on thread exit.
 *
 * PUBLIC: void __db_delete_cq __P((void *));
 */
void
__db_delete_cq(arg)
	void *arg;
{
	DB_CQ_HASH *h = arg;
	DB_CQ *cq;
	DBC *dbc;
	void *hashent;
	unsigned int pos;

	if (h == NULL)
		return;

	/* Destroy all free cursors */
	Pthread_mutex_lock(&h->lk);
	for (cq = hash_first(h->h, &hashent, &pos); cq != NULL;
			cq = hash_next(h->h, &hashent, &pos)) {
		/* Comdb2 shouldn't close dbhandles with active cursors */
		DB_ASSERT(TAILQ_EMPTY(&cq->aq));
		while ((dbc = TAILQ_FIRST(&cq->fq)) != NULL) {
			TAILQ_REMOVE(&cq->fq, dbc, links);
			(void)__db_c_destroy(dbc);
		}
		free(cq);
	}
	Pthread_mutex_unlock(&h->lk);

	/* Remove the thread-local hashtable from the global list. */
	Pthread_mutex_lock(&gbl_all_cursors.lk);
	TAILQ_REMOVE(&gbl_all_cursors, h, links);
	Pthread_mutex_unlock(&gbl_all_cursors.lk);

	/* And now it's safe to free the plhash and its mutex. */
	hash_free(h->h);
	Pthread_mutex_destroy(&h->lk);
	free(h);
}

/*
 * __db_close_cq --
 *  Close all free cursors matching the DB structure across all threads.
 *
 * PUBLIC: int __db_close_cq __P((DB *));
 */
int
__db_close_cq(db)
	DB *db;
{
	DBC *dbc;
	DB_CQ *cq;
	DB_CQ_HASH *h;
	int ret, t_ret;

	ret = 0;

	Pthread_mutex_lock(&gbl_all_cursors.lk);
	TAILQ_FOREACH(h, &gbl_all_cursors, links) {
		Pthread_mutex_lock(&h->lk);
		if ((cq = hash_find(h->h, &db)) != NULL) {
			/* Comdb2 shouldn't close dbhandles with active cursors */
			if (!TAILQ_EMPTY(&cq->aq)) {
				logmsg(LOGMSG_FATAL, "%s: closing dbp %p with active cursors\n", __func__, db);
				abort();
			}

			while ((dbc = TAILQ_FIRST(&cq->fq)) != NULL) {
				TAILQ_REMOVE(&cq->fq, dbc, links);
				if ((t_ret = __db_c_destroy(dbc)) != 0) {
					if (ret == 0)
						ret = t_ret;
					break;
				}
			}
		}
		Pthread_mutex_unlock(&h->lk);
	}
	Pthread_mutex_unlock(&gbl_all_cursors.lk);
	return (ret);
}

/*
 * __db_lock_aq --
 *  Lock active queue and return the 1st active cursor.
 *  This handles both per-thread and per-DB queues.
 *
 * PUBLIC: DBC *__db_lock_aq __P((DB *, DB *, DB_CQ **));
 */
DBC *
__db_lock_aq(db, ldb, cqp)
	DB *db;
	DB *ldb;
	DB_CQ **cqp;
{
	DBC *dbc;
	DB_ENV *dbenv;
	DB_CQ *cq;
	
	dbenv = db->dbenv;

	if (ldb->use_tlcq) {
		*cqp = cq = __db_acquire_cq(ldb);
		dbc = (cq == NULL) ? NULL : TAILQ_FIRST(&cq->aq);
	} else {
		MUTEX_THREAD_LOCK(dbenv, db->mutexp);
		dbc = TAILQ_FIRST(&ldb->active_queue);
	}

	return (dbc);
}

/*
 * __db_unlock_aq --
 *  Unlock active queue.
 *  This handles both per-thread and per-DB queues.
 *
 * PUBLIC: void __db_unlock_aq __P((DB *, DB *, DB_CQ *));
 */
void
__db_unlock_aq(db, ldb, cq)
	DB *db;
	DB *ldb;
	DB_CQ *cq;
{
	DB_ENV *dbenv = db->dbenv;

	if (ldb->use_tlcq)
		__db_release_cq(cq);
	else
		MUTEX_THREAD_UNLOCK(dbenv, db->mutexp);
}

/*
 * __db_master_open --
 *	Open up a handle on a master database.
 *
 * PUBLIC: int __db_master_open __P((DB *,
 * PUBLIC:     DB_TXN *, const char *, u_int32_t, int, DB **));
 */
int
__db_master_open(subdbp, txn, name, flags, mode, dbpp)
	DB *subdbp;
	DB_TXN *txn;
	const char *name;
	u_int32_t flags;
	int mode;
	DB **dbpp;
{
	DB *dbp;
	int ret;

	*dbpp = NULL;

	/* Open up a handle on the main database. */
	if ((ret = db_create(&dbp, subdbp->dbenv, 0)) != 0)
		return (ret);

	/*
	 * It's always a btree.
	 * Run in the transaction we've created.
	 * Set the pagesize in case we're creating a new database.
	 * Flag that we're creating a database with subdatabases.
	 */
	dbp->pgsize = subdbp->pgsize;
	F_SET(dbp, DB_AM_SUBDB);
	F_SET(dbp, F_ISSET(subdbp,
	    DB_AM_RECOVER | DB_AM_SWAP |
	    DB_AM_ENCRYPT | DB_AM_CHKSUM | DB_AM_NOT_DURABLE));

	/*
	 * If there was a subdb specified, then we only want to apply
	 * DB_EXCL to the subdb, not the actual file.  We only got here
	 * because there was a subdb specified.
	 */
	LF_CLR(DB_EXCL);
	LF_SET(DB_RDWRMASTER);
	if ((ret = __db_open(dbp,
	    txn, name, NULL, DB_BTREE, flags, mode, PGNO_BASE_MD)) != 0)
		goto err;

	/*
	 * Verify that pagesize is the same on both.
	 * The items in dbp were now initialized from the meta
	 * page.  The items in dbp were set in __db_dbopen
	 * when we either read or created the master file.
	 * Other items such as checksum and encryption are
	 * checked when we read the meta-page.  So we do not
	 * check those here.  However, if the meta-page caused
	 * chksumming to be turned on and it wasn't already, set
	 * it here.
	 */
	if (F_ISSET(dbp, DB_AM_CHKSUM))
		F_SET(subdbp, DB_AM_CHKSUM);
	if (subdbp->pgsize != 0 && dbp->pgsize != subdbp->pgsize) {
		ret = EINVAL;
		__db_err(dbp->dbenv,
		    "Different pagesize specified on existent file");
		goto err;
	}
err:
	if (ret != 0 && !F_ISSET(dbp, DB_AM_DISCARD))
		(void)__db_close(dbp, txn, 0);
	else
		*dbpp = dbp;
	return (ret);
}

/*
 * __db_master_update --
 *	Add/Open/Remove a subdatabase from a master database.
 *
 * PUBLIC: int __db_master_update __P((DB *, DB *, DB_TXN *, const char *,
 * PUBLIC:     DBTYPE, mu_action, const char *, u_int32_t));
 */
int
__db_master_update(mdbp, sdbp, txn, subdb, type, action, newname, flags)
	DB *mdbp, *sdbp;
	DB_TXN *txn;
	const char *subdb;
	DBTYPE type;
	mu_action action;
	const char *newname;
	u_int32_t flags;
{
	DB_ENV *dbenv;
	DBC *dbc, *ndbc;
	DBT key, data, ndata;
	PAGE *p;
	db_pgno_t t_pgno;
	int modify, ret, t_ret;

	dbenv = mdbp->dbenv;
	dbc = ndbc = NULL;
	p = NULL;

	memset(&key, 0, sizeof(key));
	memset(&data, 0, sizeof(data));

	/* Might we modify the master database?  If so, we'll need to lock. */
	modify = (action != MU_OPEN || LF_ISSET(DB_CREATE)) ? 1 : 0;

	/*
	 * Open up a cursor.  If this is CDB and we're creating the database,
	 * make it an update cursor.
	 */
	if ((ret = __db_cursor(mdbp, txn, &dbc,
	    (CDB_LOCKING(dbenv) && modify) ? DB_WRITECURSOR : 0)) != 0)
		goto err;

	/*
	 * Point the cursor at the record.
	 *
	 * If we're removing or potentially creating an entry, lock the page
	 * with DB_RMW.
	 *
	 * We do multiple cursor operations with the cursor in some cases and
	 * subsequently access the data DBT information.  Set DB_DBT_MALLOC so
	 * we don't risk modification of the data between our uses of it.
	 *
	 * !!!
	 * We don't include the name's nul termination in the database.
	 */
	key.data = (void *)subdb;
	key.size = (u_int32_t)strlen(subdb);
	F_SET(&data, DB_DBT_MALLOC);

	ret = __db_c_get(dbc, &key, &data,
	    DB_SET | ((STD_LOCKING(dbc) && modify) ? DB_RMW : 0));

	/*
	 * What we do next--whether or not we found a record for the
	 * specified subdatabase--depends on what the specified action is.
	 * Handle ret appropriately as the first statement of each case.
	 */
	switch (action) {
	case MU_REMOVE:
		/*
		 * We should have found something if we're removing it.  Note
		 * that in the common case where the DB we're asking to remove
		 * doesn't exist, we won't get this far;  __db_subdb_remove
		 * will already have returned an error from __db_open.
		 */
		if (ret != 0)
			goto err;

		/*
		 * Delete the subdatabase entry first;  if this fails,
		 * we don't want to touch the actual subdb pages.
		 */
		if ((ret = __db_c_del(dbc, 0)) != 0)
			goto err;

		/*
		 * We're handling actual data, not on-page meta-data,
		 * so it hasn't been converted to/from opposite
		 * endian architectures.  Do it explicitly, now.
		 */
		memcpy(&sdbp->meta_pgno, data.data, sizeof(db_pgno_t));
		sdbp->meta_pgno = ntohl(sdbp->meta_pgno);
		if ((ret =
		    PAGEGET(dbc, mdbp->mpf, &sdbp->meta_pgno, 0, &p)) != 0)
			goto err;

		/* Free and put the page. */
		if ((ret = __db_free(dbc, p)) != 0) {
			p = NULL;
			goto err;
		}
		p = NULL;
		break;
	case MU_RENAME:
		/* We should have found something if we're renaming it. */
		if (ret != 0)
			goto err;

		/*
		 * Before we rename, we need to make sure we're not
		 * overwriting another subdatabase, or else this operation
		 * won't be undoable.  Open a second cursor and check
		 * for the existence of newname;  it shouldn't appear under
		 * us since we hold the metadata lock.
		 */
		if ((ret = __db_cursor(mdbp, txn, &ndbc, 0)) != 0)
			goto err;
		key.data = (void *)newname;
		key.size = (u_int32_t)strlen(newname);

		/*
		 * We don't actually care what the meta page of the potentially-
		 * overwritten DB is;  we just care about existence.
		 */
		memset(&ndata, 0, sizeof(ndata));
		F_SET(&ndata, DB_DBT_USERMEM | DB_DBT_PARTIAL);

		if ((ret = __db_c_get(ndbc, &key, &ndata, DB_SET)) == 0) {
			/* A subdb called newname exists.  Bail. */
			ret = EEXIST;
			__db_err(dbenv, "rename: database %s exists", newname);
			goto err;
		} else if (ret != DB_NOTFOUND)
			goto err;

		/*
		 * Now do the put first;  we don't want to lose our
		 * sole reference to the subdb.  Use the second cursor
		 * so that the first one continues to point to the old record.
		 */
		if ((ret = __db_c_put(ndbc, &key, &data, DB_KEYFIRST)) != 0)
			goto err;
		if ((ret = __db_c_del(dbc, 0)) != 0) {
			/*
			 * If the delete fails, try to delete the record
			 * we just put, in case we're not txn-protected.
			 */
			(void)__db_c_del(ndbc, 0);
			goto err;
		}

		break;
	case MU_OPEN:
		/*
		 * Get the subdatabase information.  If it already exists,
		 * copy out the page number and we're done.
		 */
		switch (ret) {
		case 0:
			if (LF_ISSET(DB_CREATE) && LF_ISSET(DB_EXCL)) {
				ret = EEXIST;
				goto err;
			}
			memcpy(&sdbp->meta_pgno, data.data, sizeof(db_pgno_t));
			sdbp->meta_pgno = ntohl(sdbp->meta_pgno);
			goto done;
		case DB_NOTFOUND:
			if (LF_ISSET(DB_CREATE))
				break;
			/*
			 * No db_err, it is reasonable to remove a
			 * nonexistent db.
			 */
			ret = ENOENT;
			goto err;
		default:
			goto err;
		}

		/* Create a subdatabase. */
		if ((ret = __db_new(dbc,
		    type == DB_HASH ? P_HASHMETA : P_BTREEMETA, &p)) != 0)
			goto err;
		sdbp->meta_pgno = PGNO(p);

		/*
		 * XXX
		 * We're handling actual data, not on-page meta-data, so it
		 * hasn't been converted to/from opposite endian architectures.
		 * Do it explicitly, now.
		 */
		t_pgno = htonl(PGNO(p));
		memset(&ndata, 0, sizeof(ndata));
		ndata.data = &t_pgno;
		ndata.size = sizeof(db_pgno_t);
		if ((ret = __db_c_put(dbc, &key, &ndata, DB_KEYLAST)) != 0)
			goto err;
		F_SET(sdbp, DB_AM_CREATED);
		break;
	}

err:
done:	/*
	 * If we allocated a page: if we're successful, mark the page dirty
	 * and return it to the cache, otherwise, discard/free it.
	 */
	if (p != NULL) {
		if (ret == 0) {
			if ((t_ret =
			    PAGEPUT(dbc, mdbp->mpf, p, DB_MPOOL_DIRTY)) != 0)
				ret = t_ret;
			/*
			 * Since we cannot close this file until after
			 * transaction commit, we need to sync the dirty
			 * pages, because we'll read these directly from
			 * disk to open.
			 */
			if ((t_ret = __db_sync(mdbp)) != 0 && ret == 0)
				ret = t_ret;
		} else {
			PAGEPUT(dbc, mdbp->mpf, p, 0);
		}
	}

	/* Discard the cursor(s) and data. */
	if (data.data != NULL)
		__os_ufree(dbenv, data.data);
	if (dbc != NULL && (t_ret = __db_c_close(dbc)) != 0 && ret == 0)
		ret = t_ret;
	if (ndbc != NULL && (t_ret = __db_c_close(ndbc)) != 0 && ret == 0)
		ret = t_ret;

	return (ret);
}

int gbl_instrument_dblist = 0;

/*
* COMDB2 MODIFICATION
*/
static int get_dblist_max_fileid(dbenv)
	DB_ENV *dbenv;
{
	DB *ldbp;
	int max_fileid=0;
	/* Highest fileid is always at the list HEAD */
	ldbp = LIST_FIRST(&dbenv->dblist);
	if (ldbp)
		max_fileid = ldbp->adj_fileid;
	return max_fileid;
}

int get_dblist_count(dbenv, dbp, op, func, line)
	DB_ENV *dbenv;
	DB *dbp;
	const char *op;
	const char *func;
	int line;
{
	DB *ldbp;
	char *mem;
	int count=0;
	int ret;
	char *p;

	if (!gbl_instrument_dblist)
		return 0;

	for (ldbp = LIST_FIRST(&dbenv->dblist);
			ldbp != NULL; ldbp = LIST_NEXT(ldbp, dblistlinks))
		count++;

	int len = (count*(sizeof(ldbp)+10))+1;
	if ((ret = __os_malloc(dbenv, len, &mem)) != 0)
		abort();

	p = mem;

	for (ldbp = LIST_FIRST(&dbenv->dblist);
			ldbp != NULL; ldbp = LIST_NEXT(ldbp, dblistlinks)) {
		p += sprintf(p, "%p ", ldbp);
	}
	*p = '\0';
	logmsg(LOGMSG_DEBUG, "%s line %d %s %p, dbenv %p, count is %d\n", func,
			line, op, dbp, dbenv, count);
	logmsg(LOGMSG_DEBUG, "%s\n", mem);
	__os_free(dbenv, mem);
	return count;
}

/*
 * __db_dbenv_setup --
 *	Set up the underlying environment during a db_open.
 *
 * PUBLIC: int __db_dbenv_setup __P((DB *,
 * PUBLIC:	 DB_TXN *, const char *, u_int32_t, u_int32_t));
 */
int
__db_dbenv_setup(dbp, txn, fname, id, flags)
	DB *dbp;
	DB_TXN *txn;
	const char *fname;
	u_int32_t id, flags;
{
	DB *ldbp;
	DB *lldbp;
	DB_ENV *dbenv;
	DB_MPOOL *dbmp;
	struct fileid_adj_fileid *fidadj;

	int bef, aft;
	int ret;
	int i;
	int maxdb;

	dbenv = dbp->dbenv;

	/* Set up peer pointers */
	dbp->peer = NULL;
	dbp->revpeer = NULL;
	dbp->revpeer_count = 0;
	dbp->is_free = 0;

	/* If we don't yet have an environment, it's time to create it. */
	if (!F_ISSET(dbenv, DB_ENV_OPEN_CALLED)) {
		/* Make sure we have at least DB_MINCACHE pages in our cache. */
		if (dbenv->mp_gbytes == 0 &&
			dbenv->mp_bytes < dbp->pgsize * DB_MINPAGECACHE &&
			(ret = __memp_set_cachesize(
			dbenv, 0, dbp->pgsize * DB_MINPAGECACHE, 0)) != 0)
			return (ret);

		if ((ret = __dbenv_open(dbenv, NULL, DB_CREATE |
			DB_INIT_MPOOL | DB_PRIVATE | LF_ISSET(DB_THREAD), 0)) != 0)
			return (ret);
	}

	/* Join the underlying cache. */
	if ((ret = __db_dbenv_mpool(dbp, fname, flags)) != 0)
		return (ret);

	/*
	 * We may need a per-thread mutex.  Allocate it from the mpool
	 * region, there's supposed to be extra space there for that purpose.
	 */
	if (LF_ISSET(DB_THREAD)) {
		dbmp = dbenv->mp_handle;
		if ((ret = __db_mutex_setup(dbenv, dbmp->reginfo, &dbp->mutexp,
			MUTEX_ALLOC | MUTEX_THREAD)) != 0)
			return (ret);
		if ((ret = __db_mutex_setup(dbenv, dbmp->reginfo, &dbp->free_mutexp,
			MUTEX_ALLOC | MUTEX_THREAD)) != 0)
			return (ret);
	}

	/*
	 * Set up a bookkeeping entry for this database in the log region,
	 * if such a region exists.  Note that even if we're in recovery
	 * or a replication client, where we won't log registries, we'll
	 * still need an FNAME struct, so LOGGING_ON is the correct macro.
	 */
	if (LOGGING_ON(dbenv) &&
		(ret = __dbreg_setup(dbp, fname, id)) != 0)
		return (ret);

	/*
	 * If we're actively logging and our caller isn't a recovery function
	 * that already did so, assign this dbp a log fileid.
	 */
	if (DBENV_LOGGING(dbenv) && !F_ISSET(dbp, DB_AM_RECOVER) &&
#if !defined(DEBUG_ROP)
		!F_ISSET(dbp, DB_AM_RDONLY) &&
#endif
		(ret = __dbreg_new_id(dbp, txn)) != 0)
		return (ret);

	/*
	 * Insert ourselves into the DB_ENV's dblist.  We allocate a
	 * unique ID to each {fileid, meta page number} pair, and to
	 * each temporary file (since they all have a zero fileid).
	 * This ID gives us something to use to tell which DB handles
	 * go with which databases in all the cursor adjustment
	 * routines, where we don't want to do a lot of ugly and
	 * expensive memcmps.
	 */
	MUTEX_THREAD_LOCK(dbenv, dbenv->dblist_mutexp);

	if (F_ISSET(dbp, DB_AM_HASH)) {
		dbp->peer = dbp;
	}

	ldbp = NULL;
	if ((fidadj = hash_find(dbenv->fidhash, dbp->fileid)) != NULL) {
		LISTC_FOR_EACH(&dbenv->dbs[fidadj->adj_fileid], lldbp, adjlnk)
		{
			if (F_ISSET(dbp, DB_AM_HASH)) {
				lldbp->peer = dbp;
				dbp->revpeer_count++;
				dbp->revpeer = realloc(dbp->revpeer, dbp->revpeer_count *
						sizeof(DB *));
				dbp->revpeer[dbp->revpeer_count-1] = lldbp;
			} else {
				if (lldbp->peer && F_ISSET(lldbp->peer, DB_AM_HASH)) {
					dbp->peer = lldbp->peer;
					lldbp->peer->revpeer_count++;
					lldbp->peer->revpeer = realloc(lldbp->peer->revpeer,
							lldbp->peer->revpeer_count * sizeof(DB *));
					lldbp->peer->revpeer[lldbp->peer->revpeer_count-1] = dbp;
				}
			}
			if (fname != NULL && lldbp->meta_pgno == dbp->meta_pgno) {
				ldbp = lldbp;
			}
		}
	}

	/*
	 * If ldbp is NULL, we didn't find a match, or we weren't
	 * really looking because fname is NULL.  Assign the dbp an
	 * adj_fileid one higher than the largest we found, and
	 * insert it at the head of the master dbp list.
	 *
	 * If ldbp is not NULL, it is a match for our dbp.  Give dbp
	 * the same ID that ldbp has, and add it after ldbp so they're
	 * together in the list.
	 */
	if (ldbp == NULL) {
		/* COMDB2 MODIFICATION. Account for deleted fileids */
		maxdb = get_dblist_max_fileid(dbenv);
		dbp->adj_fileid = maxdb + 1;
		dbenv->dbs =
			realloc(dbenv->dbs,
					sizeof(listc_t) * (dbp->adj_fileid + 1));
		for (i = maxdb + 1 ; i <= dbp->adj_fileid; i++) {
			listc_init(&dbenv->dbs[i], offsetof(DB, adjlnk));
		}
		dbenv->maxdb = dbp->adj_fileid;
		listc_init(&dbenv->dbs[dbp->adj_fileid], offsetof(DB, adjlnk));

		bef = get_dblist_count(dbenv, dbp, "before-insert-head", __func__, __LINE__);
		LIST_INSERT_HEAD(&dbenv->dblist, dbp, dblistlinks);
		aft = get_dblist_count(dbenv, dbp, "after-insert-head", __func__, __LINE__);
		if (gbl_instrument_dblist && aft != (bef+1))
			abort();
		fidadj = calloc(1, sizeof(*fidadj));
		memcpy(fidadj->fileid, dbp->fileid, DB_FILE_ID_LEN);
		fidadj->adj_fileid = dbp->adj_fileid;
		hash_add(dbenv->fidhash, fidadj);
	} else {
		dbp->adj_fileid = ldbp->adj_fileid;
		bef = get_dblist_count(dbenv, dbp, "before-insert", __func__, __LINE__);
		LIST_INSERT_AFTER(ldbp, dbp, dblistlinks);
		aft = get_dblist_count(dbenv, dbp, "after-insert", __func__, __LINE__);
		if (gbl_instrument_dblist && aft != (bef+1))
			abort();
		if (gbl_instrument_dblist)
			logmsg(LOGMSG_DEBUG, "%s found match for dbp at adj_fileid %u\n",
					__func__, ldbp->adj_fileid);
	}
	dbp->inadjlist = 1;
	listc_abl(&dbenv->dbs[dbp->adj_fileid], dbp);
	if (gbl_instrument_dblist)
		logmsg(LOGMSG_DEBUG, "%s putting dbp %p adj_fileid %u into %p list "
				"%p\n", __func__, dbp, dbp->adj_fileid, dbenv, &dbenv->dbs[
				dbp->adj_fileid]);

	MUTEX_THREAD_UNLOCK(dbenv, dbenv->dblist_mutexp);

	return (0);
}

/*
 * __db_dbenv_mpool --
 *	Set up the underlying environment cache during a db_open.
 */
static int
__db_dbenv_mpool(dbp, fname, flags)
	DB *dbp;
	const char *fname;
	u_int32_t flags;
{
	DB_ENV *dbenv;
	DBT pgcookie;
	DB_MPOOLFILE *mpf;
	DB_PGINFO pginfo;
	u_int32_t clear_len;
	int ftype, ret;

	COMPQUIET(mpf, NULL);

	dbenv = dbp->dbenv;

	/* Register DB's pgin/pgout functions.  */
	if ((ret = __memp_register(
	    dbenv, DB_FTYPE_SET, __db_pgin, __db_pgout)) != 0)
		return (ret);

	/*
	 * If we need to pre- or post-process a file's pages on I/O, set the
	 * file type.  If it's a hash file, always call the pgin and pgout
	 * routines.  This means that hash files can never be mapped into
	 * process memory.  If it's a btree file and requires swapping, we
	 * need to page the file in and out.  This has to be right -- we can't
	 * mmap files that are being paged in and out.
	 */
	switch (dbp->type) {
	case DB_BTREE:
	case DB_RECNO:
		ftype = F_ISSET(dbp, DB_AM_SWAP | DB_AM_ENCRYPT | DB_AM_CHKSUM)
		    ? DB_FTYPE_SET : DB_FTYPE_NOTSET;
		clear_len = CRYPTO_ON(dbenv) ? dbp->pgsize : DB_PAGE_DB_LEN;
		break;
	case DB_HASH:
		ftype = DB_FTYPE_SET;
		clear_len = CRYPTO_ON(dbenv) ? dbp->pgsize : DB_PAGE_DB_LEN;
		break;
	case DB_QUEUE:
		ftype = F_ISSET(dbp,
		    DB_AM_SWAP | DB_AM_ENCRYPT | DB_AM_CHKSUM) ?
		    DB_FTYPE_SET : DB_FTYPE_NOTSET;
		clear_len = CRYPTO_ON(dbenv) ? dbp->pgsize : DB_PAGE_QUEUE_LEN;
		break;
	case DB_UNKNOWN:
		/*
		 * If we're running in the verifier, our database might
		 * be corrupt and we might not know its type--but we may
		 * still want to be able to verify and salvage.
		 *
		 * If we can't identify the type, it's not going to be safe
		 * to call __db_pgin--we pretty much have to give up all
		 * hope of salvaging cross-endianness.  Proceed anyway;
		 * at worst, the database will just appear more corrupt
		 * than it actually is, but at best, we may be able
		 * to salvage some data even with no metadata page.
		 */
		if (F_ISSET(dbp, DB_AM_VERIFYING)) {
			ftype = DB_FTYPE_NOTSET;
			clear_len = DB_PAGE_DB_LEN;
			break;
		}
		/* FALLTHROUGH */
	default:
		return (
		    __db_unknown_type(dbenv, "__db_dbenv_setup", dbp->type));
	}

	mpf = dbp->mpf;

	(void)__memp_set_clear_len(mpf, clear_len);
	(void)__memp_set_fileid(mpf, dbp->fileid);
	(void)__memp_set_ftype(mpf, ftype);
	(void)__memp_set_lsn_offset(mpf, 0);

	pginfo.db_pagesize = dbp->pgsize;
	pginfo.flags =
	    F_ISSET(dbp, (DB_AM_CHKSUM | DB_AM_ENCRYPT | DB_AM_SWAP));
	pginfo.type = dbp->type;
	pgcookie.data = &pginfo;
	pgcookie.size = sizeof(DB_PGINFO);
	(void)__memp_set_pgcookie(mpf, &pgcookie);

	if ((ret = __memp_fopen(mpf, NULL, fname,
	    LF_ISSET(DB_RDONLY | DB_NOMMAP |
	    DB_ODDFILESIZE | DB_TRUNCATE) |
	    (F_ISSET(dbenv, DB_ENV_DIRECT_DB) ? DB_DIRECT : 0) |
	    (F_ISSET(dbenv, DB_ENV_OSYNC) ? DB_OSYNC : 0) |
	    (F_ISSET(dbp, DB_AM_NOT_DURABLE) ? DB_TXN_NOT_DURABLE : 0),
	    0, dbp->pgsize)) != 0)
		return (ret);

	return (0);
}

int gbl_debug_fail_recover_dbp_close = 0;

static void
__fileid_track_forget(dbenv, dbp)
	DB_ENV *dbenv;
	DB *dbp;
{
	struct fileid_track *ft;
	struct lsn_range *r;
	int i;

	ft = &dbenv->fileid_track;
	for (i = 0; i < ft->numids; i++)
		for (r = ft->ranges[i].top; r != NULL; r = r->lnk.next)
			if (r->dbp == dbp)
				r->dbp = NULL;
}

/*
 * Without ufid logging, records name the file only by dbreg id, and the master
 * keeps using this id while the file stays live, so revoking it would leave the
 * replicant unable to apply them. A dbreg close record or __dbreg_close_files
 * closes it instead.
 */
static int
__db_dbreg_owned(dbp)
	DB *dbp;
{
	extern int gbl_ufid_log;

	return (!gbl_ufid_log && dbp->log_filename != NULL &&
	    dbp->log_filename->id != DB_LOGFILEID_INVALID);
}

/*
 * __db_close_recover_dbps --
 *	Close the handles recovery or replication opened on fileid (on every
 *	file if fileid is NULL), other than exclude. The ufid hash keeps only
 *	the latest of them, so find them all on the dblist.
 *
 * PUBLIC: int __db_close_recover_dbps __P((DB_ENV *, u_int8_t *, DB *,
 * PUBLIC:     DB_TXN *, u_int32_t));
 */
int
__db_close_recover_dbps(dbenv, fileid, exclude, txn, flags)
	DB_ENV *dbenv;
	u_int8_t *fileid;
	DB *exclude;
	DB_TXN *txn;
	u_int32_t flags;
{
	DB *ldbp;
	int ret, t_ret;
	FILE *f;
	char fname[PATH_MAX];

	ret = 0;
	for (;;) {
		MUTEX_THREAD_LOCK(dbenv, dbenv->dblist_mutexp);
		LIST_FOREACH(ldbp, &dbenv->dblist, dblistlinks)
			if (ldbp != exclude && F_ISSET(ldbp, DB_AM_RECOVER) &&
			    (fileid == NULL ||
			    (memcmp(ldbp->fileid, fileid, DB_FILE_ID_LEN) == 0 &&
			    !__db_dbreg_owned(ldbp))))
				break;
		MUTEX_THREAD_UNLOCK(dbenv, dbenv->dblist_mutexp);
		if (ldbp == NULL)
			return (ret);

		snprintf(fname, sizeof(fname), "%s", ldbp->fname ? ldbp->fname : "(null)");

		/* Keep the trace on server */
		f = io_override_get_std();
		io_override_set_std(stdout);
		logmsg(LOGMSG_WARN, "%s: closing recovery DB handle to %s\n", __func__, fname);
		io_override_set_std(f);

		/* Recovery's lsn ranges own their handles and close them at the next recovery */
		__fileid_track_forget(dbenv, ldbp);

		/* __db_close frees ldbp even on error */
		t_ret = __db_close(ldbp, txn, ldbp->mpf == NULL ? DB_NOSYNC : flags);
		if (t_ret == 0 && gbl_debug_fail_recover_dbp_close)
			t_ret = EIO;
		if (t_ret != 0) {
			__db_err(dbenv, "__db_close(%s)", fname);
			if (ret == 0)
				ret = t_ret;
		}
	}
}

/*
 * __db_clear_ufid_hash --
 * DB->clear_ufid_hash
 *	Attempts to close DB handle held by ufid hash
 *
 * PUBLIC: int __db_clear_ufid_hash __P((DB *, DB_TXN *, u_int32_t));
 */
int
__db_clear_ufid_hash(dbp, txn, flags)
	DB *dbp;
	DB_TXN *txn;
	u_int32_t flags;
{
	return (__db_close_recover_dbps(dbp->dbenv, dbp->fileid, dbp, txn, flags));
}
extern DB_OPEN_LIST gbl_db_open_list;

/*
 * __db_close --
 *	DB->close method.
 *
 * PUBLIC: int __db_close __P((DB *, DB_TXN *, u_int32_t));
 */
int
__db_close(dbp, txn, flags)
	DB *dbp;
	DB_TXN *txn;
	u_int32_t flags;
{
	DB_ENV *dbenv;
	u_int32_t dbpflags;
	int db_ref, deferred_close, ret, t_ret;

	dbenv = dbp->dbenv;
	deferred_close = ret = 0;

	dbenv->close_flags = flags;

#if defined (UFID_HASH_DEBUG)
    char fid_str[(DB_FILE_ID_LEN * 2) + 1] = {0};
    if (dbp) fileid_str(dbp->fileid, fid_str);
	comdb2_cheapstack_sym(stderr, "%s called on %p flags=0x%x %s:", __func__,
			dbp, flags, fid_str);
#endif
	/*
	 * Validate arguments, but as a DB handle destructor, we can't fail.
	 *
	 * Check for consistent transaction usage -- ignore errors.  Only
	 * internal callers specify transactions, so it's a serious problem
	 * if we get error messages.
	 */
	if (txn != NULL)
		(void)__db_check_txn(dbp, txn, DB_LOCK_INVALIDID, 0);

	dbpflags = dbp->flags;

	if (dbp->added_to_ufid) {
		__ufid_clear_dbp(dbenv,  dbp);
	}

	/* Refresh the structure and close any underlying resources. */
	ret = __db_refresh(dbp, txn, flags, &deferred_close);

	/*
	 * If we've deferred the close because the logging of the close failed,
	 * return our failure right away without destroying the handle.
	 */
	if (deferred_close)
		return (ret);

	/*
	 * Call the access specific close function.
	 *
	 * !!!
	 * Because of where these functions are called in the DB handle close
	 * process, these routines can't do anything that would dirty pages or
	 * otherwise affect closing down the database.  Specifically, we can't
	 * abort and recover any of the information they control.
	 */
	if ((t_ret = __bam_db_close(dbp)) != 0 && ret == 0)
		ret = t_ret;
	if ((t_ret = __ham_db_close(dbp)) != 0 && ret == 0)
		ret = t_ret;
	if ((t_ret = __qam_db_close(dbp, dbpflags)) != 0 && ret == 0)
		ret = t_ret;

	/* !!!
	 * This code has an apparent race between the moment we read and
	 * decrement dbenv->db_ref and the moment we check whether it's 0.
	 * However, if the environment is DBLOCAL, the user shouldn't have a
	 * reference to the dbenv handle anyway;  the only way we can get
	 * multiple dbps sharing a local dbenv is if we open them internally
	 * during something like a subdatabase open.  If any such thing is
	 * going on while the user is closing the original dbp with a local
	 * dbenv, someone's already badly screwed up, so there's no reason
	 * to bother engineering around this possibility.
	 */
	MUTEX_THREAD_LOCK(dbenv, dbenv->dblist_mutexp);
	db_ref = --dbenv->db_ref;

    /* Nullify references to this dbp */
	if (dbp->peer) {
		for (int i = 0; i < dbp->peer->revpeer_count; i++) {
			if (dbp->peer->revpeer[i] == dbp)
				dbp->peer->revpeer[i] = NULL;
		}
	}

	for (int i = 0; i < dbp->revpeer_count; i++) {
		DB *lldbp = dbp->revpeer[i];
		if (lldbp != NULL)
			lldbp->peer = NULL;
	}
	MUTEX_THREAD_UNLOCK(dbenv, dbenv->dblist_mutexp);
	if (F_ISSET(dbenv, DB_ENV_DBLOCAL) && db_ref == 0 &&
		(t_ret = __dbenv_close(dbenv, 0)) != 0 && ret == 0)
		ret = t_ret;

	/* Free bthash. */
	if (F_ISSET(dbp, DB_AM_HASH) && dbp->pg_hash) {
		genid_hash_free(dbenv, dbp->pg_hash);
		if (dbp->revpeer) {
			free(dbp->revpeer);
			dbp->revpeer = NULL;
		}
		dbp->pg_hash = NULL;
	}

	if (dbp->wb != NULL) {
		Pthread_mutex_lock(&gbl_db_open_list.lk);
		LIST_REMOVE(dbp->wb, lnk);
		Pthread_mutex_unlock(&gbl_db_open_list.lk);
		__os_free(dbenv, dbp->wb);
	}

	/* Free the database handle. */
	memset(dbp, CLEAR_BYTE, sizeof(*dbp));
	dbp->is_free = 1;

	__os_free(dbenv, dbp);

	return (ret);
}

/*
 * __db_refresh --
 *	Refresh the DB structure, releasing any allocated resources.
 * This does most of the work of closing files now because refresh
 * is what is used during abort processing (since we can't destroy
 * the actual handle) and during abort processing, we may have a
 * fully opened handle.
 *
 * PUBLIC: int __db_refresh __P((DB *, DB_TXN *, u_int32_t, int *));
 */
int
__db_refresh(dbp, txn, flags, deferred_closep)
	DB *dbp;
	DB_TXN *txn;
	u_int32_t flags;
	int *deferred_closep;
{
	DB *sdbp;
	DBC *dbc;
	DB_ENV *dbenv;
	DB_LOCKREQ lreq;
	DB_MPOOL *dbmp;
	int ret, t_ret;
	int aft, bef;
	struct fileid_adj_fileid *fidadj;

	ret = 0;

	dbenv = dbp->dbenv;

#if defined (DEBUG_STACK_AT_DB_OPEN_CLOSE)
	char fid_str[(DB_FILE_ID_LEN * 2) + 1] = {0};
	fileid_str(dbp->fileid, fid_str);
	comdb2_cheapstack_sym(stderr, "%ld closed %s at %p txn=0x%x unopened=%u:",
			pthread_self(), fid_str, dbp, txn ? txn->txnid : 0,
			F_ISSET(dbp, DB_AM_OPEN_CALLED));
#endif
	/* If never opened, or not currently open, it's easy. */
	if (!F_ISSET(dbp, DB_AM_OPEN_CALLED))
		goto never_opened;

	/*
	 * If we have any secondary indices, disassociate them from us.
	 * We don't bother with the mutex here;  it only protects some
	 * of the ops that will make us core-dump mid-close anyway, and
	 * if you're trying to do something with a secondary *while* you're
	 * closing the primary, you deserve what you get.  The disassociation
	 * is mostly done just so we can close primaries and secondaries in
	 * any order--but within one thread of control.
	 */
	for (sdbp = LIST_FIRST(&dbp->s_secondaries);
	    sdbp != NULL; sdbp = LIST_NEXT(sdbp, s_links)) {
		LIST_REMOVE(sdbp, s_links);
		if ((t_ret = __db_disassociate(sdbp)) != 0 && ret == 0)
			ret = t_ret;
	}

	/*
	 * Sync the underlying access method.  Do before closing the cursors
	 * because DB->sync allocates cursors in order to write Recno backing
	 * source text files.
	 *
	 * Sync is slow on some systems, notably Solaris filesystems where the
	 * entire buffer cache is searched.  If we're in recovery, don't flush
	 * the file, it's not necessary.
	 */
	if (!LF_ISSET(DB_NOSYNC) &&
	    !F_ISSET(dbp, DB_AM_DISCARD | DB_AM_RECOVER) &&
	    (t_ret = __db_sync(dbp)) != 0 && ret == 0)
		ret = t_ret;

	if (dbp->use_tlcq) {
		if ((t_ret = __db_close_cq(dbp)) != 0 && (ret == 0))
			ret = t_ret;
	} else {
		/* Comdb2 shouldn't close dbhandles with active cursors */
		MUTEX_THREAD_LOCK(dbenv, dbp->mutexp);
		int active = TAILQ_FIRST(&dbp->active_queue) != NULL;
		MUTEX_THREAD_UNLOCK(dbenv, dbp->mutexp);
		if (active) {
			logmsg(LOGMSG_FATAL, "%s: closing dbp %p with active cursors\n", __func__, dbp);
			abort();
		}

		while ((dbc = TAILQ_FIRST(&dbp->free_queue)) != NULL)
			if ((t_ret = __db_c_destroy(dbc)) != 0) {
				if (ret == 0)
					ret = t_ret;
				break;
			}
	}

	/*
	 * Close any outstanding join cursors.  Join cursors destroy
	 * themselves on close and have no separate destroy routine.
	 */
	while ((dbc = TAILQ_FIRST(&dbp->join_queue)) != NULL)
		if ((t_ret = __db_join_close(dbc)) != 0) {
			if (ret == 0)
				ret = t_ret;
			break;
		}


	/*
	 * Sync the memory pool, even though we've already called DB->sync,
	 * because closing cursors can dirty pages by deleting items they
	 * referenced.
	 *
	 * Sync is slow on some systems, notably Solaris filesystems where the
	 * entire buffer cache is searched.  If we're in recovery, don't flush
	 * the file, it's not necessary.
	 */
	if (!LF_ISSET(DB_NOSYNC) &&
	    !F_ISSET(dbp, DB_AM_DISCARD | DB_AM_RECOVER) &&
	    (t_ret = __memp_fsync(dbp->mpf)) != 0 && ret == 0)
		ret = t_ret;

	/*
	 * At this point, we haven't done anything to render the DB
	 * handle unusable, at least by a transaction abort.  Take the
	 * opportunity now to log the file close.  If this log fails
	 * and we're in a transaction, we have to bail out of the attempted
	 * close; we'll need a dbp in order to successfully abort the
	 * transaction, and we can't conjure a new one up because we haven't
	 * gotten out the dbreg_register record that represents the close.
	 * In this case, we put off actually closing the dbp until we've
	 * performed the abort.
	 */
	if (LOGGING_ON(dbp->dbenv)) {
		/*
		 * Discard the log file id, if any.  We want to log the close
		 * if and only if this is not a recovery dbp.
		 */
		if (F_ISSET(dbp, DB_AM_RECOVER))
			t_ret = __dbreg_revoke_id(dbp, 0, DB_LOGFILEID_INVALID);
		else {
			t_ret = __dbreg_close_id(dbp, txn);
			if (t_ret != 0) { 
					char fid_str[(DB_FILE_ID_LEN * 2) + 1] = {0};
					fileid_str(dbp->fileid, fid_str);
					logmsg(LOGMSG_DEBUG, "dbreg_close failed for %s, "
							"txn is %p\n", fid_str, txn);

				if (txn != NULL) {
					/*
					 * We're in a txn and the attempt to log the
					 * close failed;  let the txn subsystem know
					 * that we need to destroy this dbp once we're
					 * done with the abort, then bail from the
					 * close.
					 *
					 * Note that if the attempt to put off the
					 * close -also- fails--which it won't unless
					 * we're out of heap memory--we're really
					 * screwed.  Panic.
					 */
					if ((ret =
								__txn_closeevent(dbenv, txn, dbp)) != 0)
						return (__db_panic(dbenv, ret));
					if (deferred_closep != NULL)
						*deferred_closep = 1;
					return (t_ret);
				}
			}
		}

		if (ret == 0)
			ret = t_ret;

		/* Discard the log FNAME. */
		if ((t_ret = __dbreg_teardown(dbp)) != 0 && ret == 0)
			ret = t_ret;
	}

	/* Close any handle we've been holding since the open.  */
	if (dbp->saved_open_fhp != NULL &&
	    (t_ret = __os_closehandle(dbenv, dbp->saved_open_fhp)) != 0 &&
	    ret == 0)
		ret = t_ret;

never_opened:
	if (dbp->lid != DB_LOCK_INVALIDID) {
		/* We may have pending trade operations on this dbp. */
		if (txn != NULL)
			__txn_remlock(dbenv, txn, &dbp->handle_lock, dbp->lid);

		/* We may be holding the handle lock; release it. */
		lreq.op = DB_LOCK_PUT_ALL;
		lreq.obj = NULL;
		if ((t_ret = __lock_vec(dbenv,
		    dbp->lid, 0, &lreq, 1, NULL)) != 0 && ret == 0)
			ret = t_ret;

		if ((t_ret = __lock_id_free(dbenv, dbp->lid)) != 0 && ret == 0)
			ret = t_ret;
		dbp->lid = DB_LOCK_INVALIDID;
		LOCK_INIT(dbp->handle_lock);
	}

	/* Discard the locker ID allocated as the fileid. */
	if (F_ISSET(dbp, DB_AM_INMEM) && LOCKING_ON(dbenv) &&
	    (t_ret = __lock_id_free(dbenv, *(u_int32_t *)dbp->fileid)) != 0 &&
	    ret == 0)
		ret = t_ret;

	dbp->type = DB_UNKNOWN;

	/* Discard the thread mutex. */
	if (dbp->mutexp != NULL) {
		dbmp = dbenv->mp_handle;
		__db_mutex_free(dbenv, dbmp->reginfo, dbp->mutexp);
		dbp->mutexp = NULL;
	}
	if (dbp->free_mutexp != NULL) {
		dbmp = dbenv->mp_handle;
		__db_mutex_free(dbenv, dbmp->reginfo, dbp->free_mutexp);
		dbp->free_mutexp = NULL;
	}

	/* Discard any memory allocated for the file and database names. */
	if (dbp->fname != NULL) {
		__os_free(dbp->dbenv, dbp->fname);
		dbp->fname = NULL;
	}
	if (dbp->dname != NULL) {
		__os_free(dbp->dbenv, dbp->dname);
		dbp->dname = NULL;
	}

	/* Discard any memory used to store returned data. */
	if (dbp->my_rskey.data != NULL)
		__os_free(dbp->dbenv, dbp->my_rskey.data);
	if (dbp->my_rkey.data != NULL)
		__os_free(dbp->dbenv, dbp->my_rkey.data);
	if (dbp->my_rdata.data != NULL)
		__os_free(dbp->dbenv, dbp->my_rdata.data);

	/* For safety's sake;  we may refresh twice. */
	memset(&dbp->my_rskey, 0, sizeof(DBT));
	memset(&dbp->my_rkey, 0, sizeof(DBT));
	memset(&dbp->my_rdata, 0, sizeof(DBT));

	/*
	 * Remove this DB handle from the DB_ENV's dblist, if it's been added.
	 *
	 * Close our reference to the underlying cache while locked, we don't
	 * want to race with a thread searching for our underlying cache link
	 * while opening a DB handle.
	 */
	MUTEX_THREAD_LOCK(dbenv, dbenv->dblist_mutexp);
	if (dbp->dblistlinks.le_prev != NULL) {
        bef = get_dblist_count(dbenv, dbp, "before-remove", __func__, __LINE__);
		LIST_REMOVE(dbp, dblistlinks);
        aft = get_dblist_count(dbenv, dbp, "after-remove", __func__, __LINE__);
        if (gbl_instrument_dblist && aft != (bef - 1))
            abort();
		if (dbp->inadjlist) {
			if ((fidadj = hash_find(dbenv->fidhash, dbp->fileid)) != NULL) {
				hash_del(dbenv->fidhash, fidadj);
				free(fidadj);
			}
			listc_rfl(&dbenv->dbs[dbp->adj_fileid], dbp);
			dbp->inadjlist = 0;
            if (gbl_instrument_dblist)
                logmsg(LOGMSG_DEBUG, "%s removing dbp %p adj_fileid %u from %p "
                        "list %p\n", __func__, dbp, dbp->adj_fileid, dbenv,
                        &dbenv->dbs[dbp->adj_fileid]);
		}
		dbp->dblistlinks.le_prev = NULL;
	}

	/* Close the memory pool file handle. */
	if (dbp->mpf != NULL) {
		if ((t_ret = __memp_fclose(dbp->mpf,
		    F_ISSET(dbp, DB_AM_DISCARD) ? DB_MPOOL_DISCARD : 0)) != 0 &&
		    ret == 0)
			ret = t_ret;
		dbp->mpf = NULL;
	}

	MUTEX_THREAD_UNLOCK(dbenv, dbenv->dblist_mutexp);

	/* Save the fileid for close, if not done already */
	if (!dbp->use_close_fileid) {
		memcpy(dbp->close_fileid, dbp->fileid, sizeof(dbp->fileid));
		dbp->use_close_fileid = 1;
	}

	/* Clear out fields that normally get set during open. */
	memset(dbp->fileid, 0, sizeof(dbp->fileid));
	dbp->adj_fileid = 0;
	dbp->meta_pgno = 0;
	dbp->cur_lid = DB_LOCK_INVALIDID;
	dbp->associate_lid = DB_LOCK_INVALIDID;
	dbp->cl_id = 0;
	dbp->open_flags = 0;

	/*
	 * If we are being refreshed with a txn specified, then we need
	 * to make sure that we clear out the lock handle field, because
	 * releasing all the locks for this transaction will release this
	 * lock and we don't want close to stumble upon this handle and
	 * try to close it.
	 */
	if (txn != NULL)
		LOCK_INIT(dbp->handle_lock);

	/* Reset flags to whatever the user configured. */
	dbp->flags = dbp->orig_flags;

	return (ret);
}

/*
 * __db_log_page
 *	Log a meta-data or root page during a subdatabase create operation.
 *
 * PUBLIC: int __db_log_page __P((DB *, DB_TXN *, DB_LSN *, db_pgno_t, PAGE *));
 */
int
__db_log_page(dbp, txn, lsn, pgno, page)
	DB *dbp;
	DB_TXN *txn;
	DB_LSN *lsn;
	db_pgno_t pgno;
	PAGE *page;
{
	DBT page_dbt;
	DB_LSN new_lsn;
	int ret;

	if (!LOGGING_ON(dbp->dbenv) || txn == NULL)
		return (0);

	memset(&page_dbt, 0, sizeof(page_dbt));
	page_dbt.size = dbp->pgsize;
	page_dbt.data = page;

	ret = __crdel_metasub_log(dbp, txn, &new_lsn, 0, pgno, &page_dbt, lsn);

	if (ret == 0)
		page->lsn = new_lsn;
	return (ret);
}

/*
 * __db_backup_name
 *	Create the backup file name for a given file.
 *
 * PUBLIC: int __db_backup_name __P((DB_ENV *,
 * PUBLIC:     const char *, DB_TXN *, char **));
 */
#undef	BACKUP_PREFIX
#define	BACKUP_PREFIX	"__db."

#undef	MAX_LSN_TO_TEXT
#define	MAX_LSN_TO_TEXT	17

int
__db_backup_name(dbenv, name, txn, backup)
	DB_ENV *dbenv;
	const char *name;
	DB_TXN *txn;
	char **backup;
{
	DB_LSN lsn;
	size_t len;
	int plen, ret, use_lsn;
	char *p, *retp;

	/*
	 * Create the name.  Backup file names are in one of two forms:
	 *
	 *	In a transactional env: __db.LSN(8).LSN(8)
	 * and
	 *	in a non-transactional env: __db.FILENAME
	 *
	 * If the transaction doesn't have a current LSN, we write
	 * a dummy log record to force it, so that we ensure that
	 * all tmp names are unique.
	 *
	 * In addition, the name passed may contain an env-relative path.
	 * In that case, put the __db. in the right place (in the last
	 * component of the pathname).
	 */
	if (!F_ISSET(dbenv, DB_ENV_TXN_NOT_DURABLE) && txn != NULL) {
		if (IS_ZERO_LSN(txn->last_lsn)) {
			/*
			 * Write dummy log record.   The two choices for
			 * dummy log records are __db_noop_log and
			 * __db_debug_log; unfortunately __db_noop_log requires
			 * a valid dbp, and we aren't guaranteed to be able
			 * to pass one in here.
			 */
            if (!gbl_is_physical_replicant && 
                    ((ret = __db_debug_log(dbenv, txn, &lsn, 0,
                                           NULL, 0, NULL, NULL, 0)) != 0))
				return (ret);
		} else
			lsn = txn->last_lsn;
		use_lsn = 1;
	} else
		use_lsn = 0;

	/*
	 * Part of the name may be a full path, so we need to make sure that
	 * we allocate enough space for it, even in the case where we don't
	 * use the entire filename for the backup name.
	 */
	len = strlen(name) + strlen(BACKUP_PREFIX) + MAX_LSN_TO_TEXT;

	if ((ret = __os_malloc(dbenv, len, &retp)) != 0)
		return (ret);

	/*
	 * There are four cases here:
	 *	1. simple path w/out transaction
	 *	2. simple path + transaction
	 *	3. multi-component path w/out transaction
	 *	4. multi-component path + transaction
	 */
	if ((p = __db_rpath(name)) == NULL) {
		if (use_lsn) /* case 2 */
			snprintf(retp, len,
			    "%s%x.%x", BACKUP_PREFIX, lsn.file, lsn.offset);
		else /* case 1 */
			snprintf(retp, len, "%s%s", BACKUP_PREFIX, name);
	} else {
		plen = (int)(p - name) + 1;
		p++;
		if (use_lsn)	/* case 4 */
			snprintf(retp, len,
			    "%.*s%x.%x", plen, name, lsn.file, lsn.offset);
		else /* case 3 */
			snprintf(retp, len,
			    "%.*s%s%s", plen, name, BACKUP_PREFIX, p);
	}

	*backup = retp;
	return (0);
}

/*
 * __dblist_get --
 *	Get the first element of dbenv->dblist with
 *	dbp->adj_fileid matching adjid.
 *
 * PUBLIC: DB *__dblist_get __P((DB_ENV *, u_int32_t));
 */
DB *
__dblist_get(dbenv, adjid)
	DB_ENV *dbenv;
	u_int32_t adjid;
{
	DB *dbp;

	dbp = dbenv->dbs[adjid].top;
	return dbp;
}

/*
 * __db_disassociate --
 *	Destroy the association between a given secondary and its primary.
 */
static int
__db_disassociate(sdbp)
	DB *sdbp;
{
	DBC *dbc;
	int ret, t_ret;

	ret = 0;

	sdbp->s_callback = NULL;
	sdbp->s_primary = NULL;
	sdbp->get = sdbp->stored_get;
	sdbp->close = sdbp->stored_close;

	/*
	 * Complain, but proceed, if we have any active cursors.  (We're in
	 * the middle of a close, so there's really no turning back.)
	 */
	if (sdbp->s_refcnt != 1 ||
	    TAILQ_FIRST(&sdbp->active_queue) != NULL ||
	    TAILQ_FIRST(&sdbp->join_queue) != NULL) {
		__db_err(sdbp->dbenv,
    "Closing a primary DB while a secondary DB has active cursors is unsafe");
		ret = EINVAL;
	}
	sdbp->s_refcnt = 0;

	while ((dbc = TAILQ_FIRST(&sdbp->free_queue)) != NULL)
		if ((t_ret = __db_c_destroy(dbc)) != 0 && ret == 0)
			ret = t_ret;

	F_CLR(sdbp, DB_AM_SECONDARY);
	return (ret);
}

#if CONFIG_TEST
/*
 * __db_testcopy
 *	Create a copy of all backup files and our "main" DB.
 *
 * PUBLIC: #if CONFIG_TEST
 * PUBLIC: int __db_testcopy __P((DB_ENV *, DB *, const char *));
 * PUBLIC: #endif
 */
int
__db_testcopy(dbenv, dbp, name)
	DB_ENV *dbenv;
	DB *dbp;
	const char *name;
{
	DB_MPOOL *dbmp;
	DB_MPOOLFILE *mpf;

	DB_ASSERT(dbp != NULL || name != NULL);

	if (name == NULL) {
		dbmp = dbenv->mp_handle;
		mpf = dbp->mpf;
		name = R_ADDR(dbmp->reginfo, mpf->mfp->path_off);
	}

	if (dbp != NULL && dbp->type == DB_QUEUE)
		return (__qam_testdocopy(dbp, name));
	else
		return (__db_testdocopy(dbenv, name));
}

static int
__qam_testdocopy(dbp, name)
	DB *dbp;
	const char *name;
{
	QUEUE_FILELIST *filelist, *fp;
	char buf[256], *dir;
	int ret;

	filelist = NULL;
	if ((ret = __db_testdocopy(dbp->dbenv, name)) != 0)
		return (ret);
	if (dbp->mpf != NULL &&
	    (ret = __qam_gen_filelist(dbp, &filelist)) != 0)
		return (ret);

	if (filelist == NULL)
		return (0);
	dir = ((QUEUE *)dbp->q_internal)->dir;
	for (fp = filelist; fp->mpf != NULL; fp++) {
		snprintf(buf, sizeof(buf),
		    QUEUE_EXTENT, dir, PATH_SEPARATOR[0], name, fp->id);
		if ((ret = __db_testdocopy(dbp->dbenv, buf)) != 0)
			return (ret);
	}

	__os_free(dbp->dbenv, filelist);
	return (0);
}

/*
 * __db_testdocopy
 *	Create a copy of all backup files and our "main" DB.
 *
 */
static int
__db_testdocopy(dbenv, name)
	DB_ENV *dbenv;
	const char *name;
{
	size_t len;
	int dircnt, i, ret;
	char **namesp, *backup, *copy, *dir, *p, *real_name;
	real_name = NULL;
	/* Get the real backing file name. */
	if ((ret = __db_appname(dbenv,
	    DB_APP_DATA, name, 0, NULL, &real_name)) != 0)
		return (ret);

	copy = backup = NULL;
	namesp = NULL;

	/*
	 * Maximum size of file, including adding a ".afterop".
	 */
	len = strlen(real_name) + strlen(BACKUP_PREFIX) + MAX_LSN_TO_TEXT + 9;

	if ((ret = __os_malloc(dbenv, len, &copy)) != 0)
		goto out;

	if ((ret = __os_malloc(dbenv, len, &backup)) != 0)
		goto out;

	/*
	 * First copy the file itself.
	 */
	snprintf(copy, len, "%s.afterop", real_name);
	__db_makecopy(dbenv, real_name, copy);

	if ((ret = __os_strdup(dbenv, real_name, &dir)) != 0)
		goto out;
	__os_free(dbenv, real_name);
	real_name = NULL;
	/*
	 * Create the name.  Backup file names are of the form:
	 *
	 *	__db.name.0x[lsn-file].0x[lsn-offset]
	 *
	 * which guarantees uniqueness.  We want to look for the
	 * backup name, followed by a '.0x' (so that if they have
	 * files named, say, 'a' and 'abc' we won't match 'abc' when
	 * looking for 'a'.
	 */
	snprintf(backup, len, "%s%s.0x", BACKUP_PREFIX, name);

	/*
	 * We need the directory path to do the __os_dirlist.
	 */
	p = __db_rpath(dir);
	if (p != NULL)
		*p = '\0';
	ret = __os_dirlist(dbenv, dir, &namesp, &dircnt);
#if DIAGNOSTIC
	/*
	 * XXX
	 * To get the memory guard code to work because it uses strlen and we
	 * just moved the end of the string somewhere sooner.  This causes the
	 * guard code to fail because it looks at one byte past the end of the
	 * string.
	 */
	*p = '/';
#endif
	__os_free(dbenv, dir);
	if (ret != 0)
		goto out;
	for (i = 0; i < dircnt; i++) {
		/*
		 * Need to check if it is a backup file for this.
		 * No idea what namesp[i] may be or how long, so
		 * must use strncmp and not memcmp.  We don't want
		 * to use strcmp either because we are only matching
		 * the first part of the real file's name.  We don't
		 * know its LSN's.
		 */
		if (strncmp(namesp[i], backup, strlen(backup)) == 0) {
			if ((ret = __db_appname(dbenv, DB_APP_DATA,
			    namesp[i], 0, NULL, &real_name)) != 0)
				goto out;

			/*
			 * This should not happen.  Check that old
			 * .afterop files aren't around.
			 * If so, just move on.
			 */
			if (strstr(real_name, ".afterop") != NULL) {
				__os_free(dbenv, real_name);
				real_name = NULL;
				continue;
			}
			snprintf(copy, len, "%s.afterop", real_name);
			__db_makecopy(dbenv, real_name, copy);
			__os_free(dbenv, real_name);
			real_name = NULL;
		}
	}
out:
	if (backup != NULL)
		__os_free(dbenv, backup);
	if (copy != NULL)
		__os_free(dbenv, copy);
	if (namesp != NULL)
		__os_dirfree(dbenv, namesp, dircnt);
	if (real_name != NULL)
		__os_free(dbenv, real_name);
	return (ret);
}

static void
__db_makecopy(dbenv, src, dest)
	DB_ENV *dbenv;
	const char *src, *dest;
{
	DB_FH *rfhp, *wfhp;
	size_t rcnt, wcnt;
	char *buf;

	rfhp = wfhp = NULL;

	if (__os_malloc(dbenv, 1024, &buf) != 0)
		return;

	if (__os_open(dbenv,
	    src, DB_OSO_RDONLY, __db_omode("rw----"), &rfhp) != 0)
		goto err;
	if (__os_open(dbenv, dest,
	    DB_OSO_CREATE | DB_OSO_TRUNC, __db_omode("rw----"), &wfhp) != 0)
		goto err;

	for (;;)
		if (__os_read(dbenv, rfhp, buf, 1024, &rcnt) < 0 || rcnt == 0 ||
		    __os_write(dbenv, wfhp, buf, rcnt, &wcnt) < 0)
			break;

err:	if (buf != NULL)
		__os_free(dbenv, buf);
	if (rfhp != NULL)
		(void)__os_closehandle(dbenv, rfhp);
	if (wfhp != NULL)
		(void)__os_closehandle(dbenv, wfhp);
}
#endif
