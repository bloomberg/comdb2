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
 * A btree descent without page locks, for the prefetch of osql requests
 * (db/osqlpfthdpool.c): it only brings the leaf where a key is, or would
 * be, into the buffer pool, and discards what it reads.
 *
 * Without the page lock another thread can change, split or free a page
 * while it is read here, so the descent may see torn content.  It only
 * pins pages (__memp_fget with no flag, which never creates or extends a
 * page and returns DB_PAGE_NOTFOUND past the last page of the file; a
 * pinned buffer is never evicted or reused), reads each field it uses
 * once and checks it against the page size before use, and never writes
 * to a page.  A wrong child page number only costs a page read: the page
 * is pinned, found not to be what was expected, and released.
 */

#include "db_config.h"

#include <sys/types.h>
#include <string.h>

#include "db_int.h"
#include "dbinc/db_page.h"
#include "dbinc/btree.h"
#include "dbinc/mp.h"
#include "dbinc/bt_nolock.h"

/* set while a btree page is read: __memp_fget sends the prefault hint of a
 * leaf it reads from disk (bt_cursor.c) */
extern __thread DB *prefault_dbp;

#ifdef COMDB2_TEST
#include <stdlib.h>
#include <unistd.h>
#include <sys/mman.h>
#endif

/*
 * The page may change while it is read: read each field once, through a
 * volatile pointer so that the compiler does not read it again after it
 * was checked.  The reads race with writers by design; keep them out of
 * the thread sanitizer.
 */
#define	NL_U8(p)	(*(volatile const u_int8_t *)(p))
#define	NL_U16(p)	(*(volatile const u_int16_t *)(p))
#define	NL_U32(p)	(*(volatile const u_int32_t *)(p))

/* as P_INP, for a page without a prefix */
#define	NL_INP_OFF(dbp)	(SIZEOF_PAGE + (F_ISSET((dbp), DB_AM_ENCRYPT) ?	\
	sizeof(PG_CRYPTO) : F_ISSET((dbp), DB_AM_CHKSUM) ?		\
	sizeof(PG_CHKSUM) : 0))

#if defined(__has_feature)
#if __has_feature(thread_sanitizer)
#define	NL_NO_TSAN __attribute__((no_sanitize("thread")))
#endif
#endif
#if !defined(NL_NO_TSAN) && defined(__SANITIZE_THREAD__)
#define	NL_NO_TSAN __attribute__((no_sanitize_thread))
#endif
#ifndef NL_NO_TSAN
#define	NL_NO_TSAN
#endif

/* a leaf: its type, and its level */
static int NL_NO_TSAN
nl_is_leaf(PAGE *h)
{
	return ((NL_U8(&h->type) & TYPE_MASK) == P_LBTREE &&
	    NL_U8(&h->level) == LEAFLEVEL);
}

/*
 * nl_entry --
 *	The offset of entry indx of internal page p, of n entries whose
 *	index ends at inp_end, and its key length, if the entry lies in the
 *	page.  Entries are 4-byte aligned (BINTERNAL_SIZE).
 */
static int NL_NO_TSAN
nl_entry(DB *dbp, u_int8_t *p, u_int32_t inp_off, u_int32_t inp_end,
    db_indx_t indx, u_int32_t *offp, u_int32_t *lenp)
{
	u_int32_t off, len;

	off = NL_U16(p + inp_off + indx * sizeof(db_indx_t));
	if (off < inp_end || off % sizeof(u_int32_t) != 0 ||
	    off + SSZA(BINTERNAL, data) > dbp->pgsize)
		return (BT_NOLOCK_BADENTRY);
	len = NL_U16(p + off);
	if (off + SSZA(BINTERNAL, data) + len > dbp->pgsize)
		return (BT_NOLOCK_BADENTRY);
	*offp = off;
	*lenp = len;
	return (0);
}

/*
 * key against the len bytes at k, as __bam_defcmp, but a key that is a
 * strict prefix of the entry sorts after it.  comdb2 keys have a fixed
 * length per index, so a longer entry is a key of an index with duplicates
 * or nulls followed by its genid, and the prefetch looks the key up without
 * the genid: the descent then goes to the leaf where a new entry of the key
 * goes, which also holds the entry of a key that has one row, instead of
 * to the leaf before.
 */
static int NL_NO_TSAN
nl_cmp(const DBT *key, const u_int8_t *k, u_int32_t len)
{
	const u_int8_t *d;
	u_int32_t i, n;
	u_int8_t c;

	d = key->data;
	n = key->size < len ? key->size : len;
	for (i = 0; i < n; i++) {
		c = NL_U8(k + i);
		if (d[i] != c)
			return (d[i] < c ? -1 : 1);
	}
	return (key->size != len);
}

/*
 * nl_child --
 *	The child of internal page h to follow for key, picked as
 *	__bam_search picks it (but for a key that is a prefix of an entry,
 *	see nl_cmp), and the level of h.  level is the level h must have,
 *	or 0 for the root.
 */
static int NL_NO_TSAN
nl_child(DB *dbp, PAGE *h, u_int8_t level, const DBT *key,
    db_pgno_t *childp, u_int8_t *levelp)
{
	u_int8_t *p, type, lvl;
	u_int32_t inp_off, inp_end, off, len;
	db_indx_t n, base, lim, indx;
	int cmp, ret;

	p = (u_int8_t *)h;
	type = NL_U8(&h->type);
	lvl = NL_U8(&h->level);
	/* a prefix is only found on leaves */
	if ((type & PREFIX_MASK) || (type & TYPE_MASK) != P_IBTREE ||
	    lvl <= LEAFLEVEL || (level != 0 && lvl != level))
		return (BT_NOLOCK_BADPAGE);

	inp_off = NL_INP_OFF(dbp);
	n = NL_U16(&h->entries);
	inp_end = inp_off + (u_int32_t)n * sizeof(db_indx_t);
	if (n == 0 || inp_end > dbp->pgsize)
		return (BT_NOLOCK_BADENTRY);

	/* binary search, as __bam_search on an internal page */
	for (base = 0, lim = n; lim != 0; lim >>= 1) {
		indx = base + (lim >> 1);
		/* the first key sorts below any key (__bam_cmp) */
		if (indx == 0)
			cmp = 1;
		else {
			if ((ret = nl_entry(dbp,
			    p, inp_off, inp_end, indx, &off, &len)) != 0)
				return (ret);
			/* as B_TYPE: an overflow key would need its pages read */
			if ((NL_U8(p + off + SSZ(BINTERNAL, type)) &
			    ~(B_DELETE | B_PFX | B_RLE)) != B_KEYDATA)
				return (BT_NOLOCK_UNSUPPORTED);
			cmp = nl_cmp(key,
			    p + off + SSZA(BINTERNAL, data), len);
		}
		if (cmp == 0) {
			base = indx + O_INDX;
			break;
		}
		if (cmp > 0) {
			base = indx + O_INDX;
			--lim;
		}
	}
	indx = base > 0 ? base - O_INDX : base;
	if ((ret = nl_entry(dbp, p, inp_off, inp_end, indx, &off, &len)) != 0)
		return (ret);
	*childp = NL_U32(p + off + SSZ(BINTERNAL, pgno));
	*levelp = lvl;
	return (0);
}

/*
 * __bam_nolock_touch --
 *	Bring into the buffer pool the leaf of btree dbp where key is, or
 *	would be inserted, without the lock manager.  BT_NOLOCK_OK, or the
 *	reason the descent gave up (dbinc/bt_nolock.h).  A torn page can make
 *	it bring in a page that is not that leaf.
 *
 * PUBLIC: int __bam_nolock_touch __P((DB *, const DBT *));
 */
int
__bam_nolock_touch(dbp, key)
	DB *dbp;
	const DBT *key;
{
	BTREE *t;
	DB *saved_dbp;
	DB_MPOOLFILE *mpf;
	PAGE *h;
	db_pgno_t pg;
	u_int8_t level, lvl;
	int ret;

	t = dbp->bt_internal;
	mpf = dbp->mpf;
	if (dbp->type != DB_BTREE || t->bt_compare != __bam_defcmp)
		return (BT_NOLOCK_UNSUPPORTED);

	/* as the cursor does, so a leaf read from disk sends its hint */
	saved_dbp = prefault_dbp;
	prefault_dbp = dbp;

	/*
	 * Each child must be one level below its parent, so the descent
	 * ends within MAXBTREELEVEL pages whatever it reads.
	 */
	pg = t->bt_root;
	level = 0;
	for (;;) {
		if (__memp_fget(mpf, &pg, 0, &h) != 0) {
			ret = BT_NOLOCK_NOPAGE;
			break;
		}
		if (level == LEAFLEVEL || (level == 0 && nl_is_leaf(h))) {
			ret = nl_is_leaf(h) ? BT_NOLOCK_OK : BT_NOLOCK_BADPAGE;
			(void)__memp_fput(mpf, h, 0);
			break;
		}
		ret = nl_child(dbp, h, level, key, &pg, &lvl);
		(void)__memp_fput(mpf, h, 0);
		if (ret != 0)
			break;
		level = lvl - 1;
	}
	prefault_dbp = saved_dbp;
	return (ret);
}

/*
 * __bam_nolock_leaf --
 *	The page number of the leaf of btree dbp where key is, or would be
 *	inserted, found as __bam_nolock_touch finds it but through the pages
 *	the buffer pool has (DB_MPOOL_PROBE): it reads no page, and stops
 *	above the leaf.  BT_NOLOCK_OK with *leafp set, or PGNO_INVALID if the
 *	root is the leaf (so it is cached); DB_FIRST_MISS if a page above the
 *	leaf is not cached; else the reason the descent gave up.  A torn page
 *	can make *leafp a page that is not that leaf.
 *
 * PUBLIC: int __bam_nolock_leaf __P((DB *, const DBT *, db_pgno_t *));
 */
int
__bam_nolock_leaf(dbp, key, leafp)
	DB *dbp;
	const DBT *key;
	db_pgno_t *leafp;
{
	BTREE *t;
	DB_MPOOLFILE *mpf;
	PAGE *h;
	db_pgno_t pg;
	u_int8_t level, lvl;
	int ret;

	t = dbp->bt_internal;
	mpf = dbp->mpf;
	*leafp = PGNO_INVALID;
	if (dbp->type != DB_BTREE || t->bt_compare != __bam_defcmp)
		return (BT_NOLOCK_UNSUPPORTED);

	pg = t->bt_root;
	level = 0;
	for (;;) {
		if ((ret = __memp_fget(mpf, &pg, DB_MPOOL_PROBE, &h)) != 0)
			return (ret == DB_FIRST_MISS ?
			    DB_FIRST_MISS : BT_NOLOCK_NOPAGE);
		if (level == 0 && nl_is_leaf(h)) {
			(void)__memp_fput(mpf, h, 0);
			return (BT_NOLOCK_OK);
		}
		ret = nl_child(dbp, h, level, key, &pg, &lvl);
		(void)__memp_fput(mpf, h, 0);
		if (ret != 0)
			return (ret);
		if (lvl == LEAFLEVEL + 1) {
			*leafp = pg;
			return (BT_NOLOCK_OK);
		}
		level = lvl - 1;
	}
}

#ifdef COMDB2_TEST
#define	NL_FUZZ_PAGES	16

/* copy page h, which may change meanwhile */
static void NL_NO_TSAN
nl_copy(DB *dbp, u_int8_t *buf, PAGE *h)
{
	u_int32_t i;

	for (i = 0; i < dbp->pgsize; i++)
		buf[i] = NL_U8((u_int8_t *)h + i);
}

/* a page number: any, near the largest, or small (0 is the meta page) */
static db_pgno_t
nl_any_pgno(unsigned int *seed)
{
	switch (rand_r(seed) % 3) {
	case 0:
		return ((db_pgno_t)rand_r(seed) << 16 ^ rand_r(seed));
	case 1:
		return ((db_pgno_t)~0 - rand_r(seed) % 16);
	default:
		return (rand_r(seed) % 16);
	}
}

/* damage the copy p of an internal page in one of a few ways */
static void
nl_damage(DB *dbp, u_int8_t *p, unsigned int *seed)
{
	PAGE *h;
	u_int32_t i, n, inp_off;
	db_indx_t off;

	h = (PAGE *)p;
	inp_off = NL_INP_OFF(dbp);
	n = NUM_ENT(h);
	switch (rand_r(seed) % 8) {
	case 0:			/* random bytes anywhere */
		for (i = 1 + rand_r(seed) % 32; i > 0; i--)
			p[rand_r(seed) % dbp->pgsize] = rand_r(seed);
		break;
	case 1:			/* any entry count */
		NUM_ENT(h) = rand_r(seed);
		break;
	case 2:			/* an index slot pointing anywhere */
		if (n > 0 && inp_off + n * sizeof(db_indx_t) <= dbp->pgsize)
			((db_indx_t *)(p + inp_off))[rand_r(seed) % n] =
			    rand_r(seed);
		break;
	case 3:			/* a key length past the page */
	case 4:			/* a child page number anywhere */
		if (n == 0 || inp_off + n * sizeof(db_indx_t) > dbp->pgsize)
			break;
		off = ((db_indx_t *)(p + inp_off))[rand_r(seed) % n];
		if (off % 4 != 0 || off + sizeof(BINTERNAL) > dbp->pgsize)
			break;
		if (rand_r(seed) % 2)
			((BINTERNAL *)(p + off))->len = rand_r(seed);
		else
			((BINTERNAL *)(p + off))->pgno = nl_any_pgno(seed);
		break;
	case 5:			/* another type or level */
		h->type = rand_r(seed);
		h->level = rand_r(seed);
		break;
	case 6:			/* an overflow key */
		if (n > 1 && inp_off + n * sizeof(db_indx_t) <= dbp->pgsize) {
			off = ((db_indx_t *)(p + inp_off))[1 + rand_r(seed) %
			    (n - 1)];
			if (off % 4 == 0 && off + sizeof(BINTERNAL) <=
			    dbp->pgsize)
				((BINTERNAL *)(p + off))->type = B_OVERFLOW;
		}
		break;
	default:		/* all random */
		for (i = 0; i < dbp->pgsize; i++)
			p[i] = rand_r(seed);
		break;
	}
}

/*
 * __bam_nolock_fuzz --
 *	Test only: run the page step of the descent, nl_child, on iters
 *	damaged copies of interior pages of dbp, and follow the child page
 *	numbers it returns as the descent would.  The copy ends at a
 *	protected page, so that a read past it faults.  res counts the
 *	results of nl_child by BT_NOLOCK_*, and in res[BT_NOLOCK_NOPAGE]
 *	the child pages that could not be had.  0, or -1 if dbp has no
 *	interior page.
 *
 * PUBLIC: #ifdef COMDB2_TEST
 * PUBLIC: int __bam_nolock_fuzz __P((DB *, int, unsigned int, u_int64_t *));
 * PUBLIC: #endif
 */
int
__bam_nolock_fuzz(dbp, iters, seed, res)
	DB *dbp;
	int iters;
	unsigned int seed;
	u_int64_t *res;
{
	DB_MPOOLFILE *mpf;
	PAGE *h, *pages[NL_FUZZ_PAGES];
	DBT key;
	db_pgno_t pg, child;
	u_int8_t *map, *buf, kbuf[64], lvl;
	size_t osps, maplen;
	int i, j, npages, ret;

	mpf = dbp->mpf;
	if (dbp->type != DB_BTREE)
		return (-1);
	memset(&key, 0, sizeof(key));
	osps = (size_t)sysconf(_SC_PAGESIZE);
	maplen = ((dbp->pgsize + osps - 1) / osps + 1) * osps;
	map = mmap(NULL, maplen, PROT_READ | PROT_WRITE,
	    MAP_PRIVATE | MAP_ANON, -1, 0);
	if (map == MAP_FAILED)
		return (-1);
	if (mprotect(map + maplen - osps, osps, PROT_NONE) != 0) {
		(void)munmap(map, maplen);
		return (-1);
	}
	buf = map + maplen - osps - dbp->pgsize;

	/* copies of interior pages, found by descents to random keys */
	npages = 0;
	for (i = 0; i < 4 * NL_FUZZ_PAGES && npages < NL_FUZZ_PAGES; i++) {
		for (j = 0; j < 8; j++)
			kbuf[j] = rand_r(&seed);
		key.data = kbuf;
		key.size = 8;
		pg = ((BTREE *)dbp->bt_internal)->bt_root;
		while (npages < NL_FUZZ_PAGES &&
		    __memp_fget(mpf, &pg, 0, &h) == 0) {
			nl_copy(dbp, buf, h);
			(void)__memp_fput(mpf, h, 0);
			if (TYPE((PAGE *)buf) != P_IBTREE)
				break;
			for (j = 0; j < npages; j++)
				if (PGNO(pages[j]) == PGNO((PAGE *)buf))
					break;
			if (j == npages && __os_malloc(dbp->dbenv,
			    dbp->pgsize, &pages[npages]) == 0)
				memcpy(pages[npages++], buf, dbp->pgsize);
			if (nl_child(dbp, (PAGE *)buf, 0, &key, &pg, &lvl) != 0 ||
			    lvl == LEAFLEVEL + 1)
				break;
		}
	}
	if (npages == 0) {
		(void)munmap(map, maplen);
		return (-1);
	}

	for (i = 0; i < iters; i++) {
		memcpy(buf, pages[i % npages], dbp->pgsize);
		nl_damage(dbp, buf, &seed);
		key.size = rand_r(&seed) % (sizeof(kbuf) + 1);
		for (j = 0; j < (int)key.size; j++)
			kbuf[j] = rand_r(&seed);
		key.data = kbuf;
		ret = nl_child(dbp, (PAGE *)buf, 0, &key, &child, &lvl);
		res[ret]++;
		if (ret != 0)
			continue;
		/* follow it, as __bam_nolock_touch would */
		if (__memp_fget(mpf, &child, 0, &h) != 0) {
			res[BT_NOLOCK_NOPAGE]++;
			continue;
		}
		(void)__memp_fput(mpf, h, 0);
	}
	for (i = 0; i < npages; i++)
		__os_free(dbp->dbenv, pages[i]);
	(void)munmap(map, maplen);
	return (0);
}
#endif
