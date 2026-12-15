/*
 * Leaf range cache: per data file, the start key and page of the leaves under
 * each parent page that walks have passed through. See bt_lrcache.h.
 */

#include "db_config.h"
#include "db_int.h"
#include "dbinc/db_page.h"
#include "dbinc/db_shash.h"
#include "dbinc/mp.h"
#include <btree/bt_lrcache.h>

#include <pthread.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>

#include <comdb2_atomic.h>
#include <logmsg.h>

int gbl_leaf_range_cache = 1;
int gbl_leaf_range_cache_writes = 1;
int gbl_leaf_range_cache_indexes = 1;
int gbl_leaf_range_cache_slots = 0;
int gbl_leaf_range_cache_mb = 0;
int gbl_leaf_range_cache_test_delay_us = 0;
int gbl_leaf_range_cache_file_stats = 0;
int gbl_leaf_range_cache_index_wide = 1;

__thread uint64_t lrc_cnt[LRC_NCOUNTERS];	/* this thread's counts */
static uint64_t lrc_total[LRC_NCOUNTERS];	/* all threads', see lrc_flush */
static uint64_t lrc_used;	/* budget units reserved by all files */
static __thread uint32_t lrc_rnd = 2463534242u;	/* lrc_random's state */

/*
 * Two levels. The top array holds one entry per cached parent page: the start
 * of the keys it routes and its block, or LRC_NONE for keys not cached (from
 * that start up to the next entry). A block holds one parent's children:
 * their start keys and pages. A lookup takes the last top entry starting at
 * or below the key, then the last child in its block starting at or below it.
 *
 * Copying a parent in writes one block and one top entry, and evicting marks
 * one top entry LRC_NONE: neither moves more than the top array, which has
 * one entry per parent rather than per leaf.
 *
 * Everything is updated in place under the file's mutex while lock-free
 * readers search it. Every element is written with an atomic store and read
 * with an atomic load, and readers never go past a capacity, so a reader that
 * runs during an update reads valid entries, possibly out of order or of
 * another parent (blocks are reused); at worst it finds a wrong page, which
 * the search rejects. Each block is its own allocation, taken when a parent
 * needs one, and is never moved or freed before the handle closes, so a
 * block pointer stays valid: a block given up goes on the file's free list.
 * The top array keeps room for twice as many entries as there are blocks; a
 * full one doubles into a copy, and replaced copies are kept until the handle
 * closes (a reader may still be in one).
 *
 * Keys are 1 word (uint64_t), or 2 in a wide index file (lrc_k_t, high word
 * first): every key array of a file holds f->w words per entry.
 *
 * Memory is counted in 12-byte units (lrc_units: each allocation's size and
 * the allocator's cost for it). By default it is not limited: the caches grow
 * to every leaf looked up, about 18 bytes per 4 KB data page of all stripes,
 * about 0.45% of the data files' size. leaf_range_cache_mb above 0 limits all
 * files together; once that is used up, new parents evict cached ones. The
 * memory is on top of the buffer pool: an entry is worth having even when its
 * leaf is not in the pool, as it saves the walk through the internal pages.
 */
#define LRC_NONE 0		/* top entry: no block, not cached */

struct lrc_top {
	uint32_t cap;		/* entries allocated */
	uint32_t n;		/* entries in use; readers clamp it to cap */
	uint64_t *lo;		/* parent start keys, ascending, w words each */
	uint64_t *blk;		/* the parent's struct lrc_blk *, or LRC_NONE */
	struct lrc_top *old;	/* replaced copies, freed with the handle */
};

struct lrc_blk {
	uint32_t n;		/* children */
	uint32_t unused;
	struct lrc_blk *next;	/* free list link, under the file's mutex */
	struct lrc_blk *all;	/* every block of the file, freed with it */
	/* followed by uint64_t lo[bc * w] (ascending) and uint32_t pgno[bc] */
};

struct lrc_file {
	pthread_mutex_t lk;	/* serialises updates */
	uint32_t w;		/* words per key: 1, or 2 in a wide index file */
	uint32_t bc;		/* slots per block: the most children a parent has */
	uint32_t blksz;		/* bytes per block */
	uint32_t blkunits;	/* budget units per block */
	uint32_t nblk;		/* blocks allocated */
	uint32_t full;		/* a new parent must evict (read without lk) */
	uint32_t nogrow;	/* the last new block didn't fit the budget */
	uint64_t room;		/* budget left when it last didn't fit */
	struct lrc_blk *free;	/* free list head */
	struct lrc_blk *all;	/* every block, newest first */
	uint64_t top;		/* struct lrc_top * */
	uint64_t reserved;	/* budget units this file reserved */
};

/*
 * What the allocator adds to each allocation (comdb2ma's header, malloc's
 * and rounding), so that the budget counts the memory really used.
 */
#define LRC_ALLOC_OVERHEAD 32

/* Budget units (12 bytes) an allocation of size bytes takes. */
static inline uint64_t
lrc_units(uint64_t size)
{
	return ((size + LRC_ALLOC_OVERHEAD + 11) / 12);
}

/* Bytes of a top array of cap entries of w-word keys. */
static inline size_t
lrc_top_size(size_t cap, uint32_t w)
{
	return (sizeof(struct lrc_top) + cap * (w + 1) * sizeof(uint64_t));
}

/* Budget units a top array of cap entries of w-word keys takes. */
static inline uint64_t
lrc_top_units(uint64_t cap, uint32_t w)
{
	return (lrc_units(lrc_top_size(cap, w)));
}

/* Words per key of file dbp, fixed when it opened (DB->lrc_w). */
static inline uint32_t
lrc_width(DB *dbp)
{
	return (LRC_WIDE && dbp->is_ixfile && dbp->lrc_w == 2 ? 2 : 1);
}

lrc_k_t
lrc_kmax(DB *dbp)
{
	return (lrc_width(dbp) == 2 ? ~(lrc_k_t)0 : (lrc_k_t)UINT64_MAX);
}

uint32_t
lrc_key_bytes(DB *dbp)
{
	return (8 * lrc_width(dbp));
}

/* The first 8 bytes of b (len of them), big-endian and zero-padded. */
static inline uint64_t
lrc_be64(const uint8_t *b, uint32_t len)
{
	uint64_t v = 0;
	uint32_t i;

	for (i = 0; i < 8; i++)
		v = (v << 8) | (i < len ? b[i] : 0);
	return (v);
}

/*
 * A key as a number that sorts like the keys (bt_lrcache.h): a genid's 8
 * bytes, or an index key's 8 or 16 bytes after its header byte, big-endian
 * and zero-padded.
 */
lrc_k_t
lrc_key(DB *dbp, const void *key, uint32_t len)
{
	const uint8_t *b = key;
	uint32_t hdr;

	if (dbp->is_ixfile) {
		/* Set before anything is cached (__bam_search). */
		hdr = ATOMIC_LOAD32(dbp->lrc_ixhdr) & 0xff;
		if (len == 0 || b[0] < hdr)
			return (0);
		if (b[0] > hdr)
			return (lrc_kmax(dbp));
		b++;
		len--;
#if LRC_WIDE
		if (lrc_width(dbp) == 2)
			return ((lrc_k_t)lrc_be64(b, len) << 64 |
			    (len > 8 ? lrc_be64(b + 8, len - 8) : 0));
#endif
	}
	return (lrc_be64(b, len));
}

int
lrc_learn(DB *dbp, PAGE *h)
{
	BINTERNAL *bi;
	uint32_t none = 0;

	if (ATOMIC_LOAD32(dbp->lrc_ixhdr) != 0)
		return (1);
	if (NUM_ENT(h) < 2)
		return (0);
	/* Item 0 has no key; take one from the middle. */
	bi = GET_BINTERNAL(dbp, h, NUM_ENT(h) / 2);
	if (B_TYPE(bi) != B_KEYDATA || bi->len == 0)
		return (0);
	(void)CAS32(dbp->lrc_ixhdr, none, 0x100 | bi->data[0]);
	return (1);
}

/* Readers take no lock: they read these pointers with atomic loads. */
static inline struct lrc_file *
lrc_file(DB *dbp)
{
	return ((struct lrc_file *)(uintptr_t)ATOMIC_LOAD64(dbp->lrc_table));
}

static inline struct lrc_top *
lrc_top(struct lrc_file *f)
{
	return ((struct lrc_top *)(uintptr_t)ATOMIC_LOAD64(f->top));
}

static inline uint32_t
lrc_top_n(struct lrc_top *t)
{
	uint32_t n = ATOMIC_LOAD32(t->n);

	return (n > t->cap ? t->cap : n);
}

/* The block of top entry i of t, or NULL if the entry isn't cached. */
static inline struct lrc_blk *
lrc_top_blk(struct lrc_top *t, uint32_t i)
{
	return ((struct lrc_blk *)(uintptr_t)ATOMIC_LOAD64(t->blk[i]));
}

/* A block's start keys follow its header, and its page numbers them. */
static inline uint64_t *
lrc_blk_lo(struct lrc_blk *k)
{
	return ((uint64_t *)(k + 1));
}

static inline uint32_t *
lrc_blk_pgno(struct lrc_file *f, struct lrc_blk *k)
{
	return ((uint32_t *)(lrc_blk_lo(k) + (size_t)f->bc * f->w));
}

/* Children in use, clamped: a reader may race a refill of the block. */
static inline uint32_t
lrc_blk_n(struct lrc_file *f, struct lrc_blk *k)
{
	uint32_t n = ATOMIC_LOAD32(k->n);

	return (n > f->bc ? f->bc : n);
}

/* Per-thread xorshift, no shared state: the admission coin, eviction. */
static uint32_t
lrc_random(void)
{
	lrc_rnd ^= lrc_rnd << 13;
	lrc_rnd ^= lrc_rnd >> 17;
	lrc_rnd ^= lrc_rnd << 5;
	return (lrc_rnd);
}

/*
 * Budget units all files may reserve together: leaf_range_cache_mb, or no
 * limit when it is 0. Read on each use, as the setting can change at run time.
 */
static uint64_t
lrc_budget(void)
{
	int mb = gbl_leaf_range_cache_mb;

	if (mb <= 0)
		return (UINT64_MAX);
	return ((uint64_t)mb * 1048576 /
	    (sizeof(uint64_t) + sizeof(uint32_t)));
}

/* Budget units not reserved yet. */
static uint64_t
lrc_room(void)
{
	uint64_t budget = lrc_budget(), used = ATOMIC_LOAD64(lrc_used);

	return (used < budget ? budget - used : 0);
}

/*
 * Reserve want units of the budget, for f if not NULL. Returns 1 if it could.
 * A refusal writes nothing shared: it may run on every search of a file that
 * gets no memory once the budget is used up.
 */
static int
lrc_reserve(DB *dbp, struct lrc_file *f, uint64_t want)
{
	uint64_t budget = lrc_budget(), used;

	used = ATOMIC_LOAD64(lrc_used);
	do {
		if (want > budget || used > budget - want)
			return (0);
	} while (!CAS64(lrc_used, used, used + want));
	if (f != NULL)
		f->reserved += want;
	return (1);
}

/* Give back want units reserved for f (an allocation failed). */
static void
lrc_unreserve(struct lrc_file *f, uint64_t want)
{
	ATOMIC_ADD64(lrc_used, -want);
	f->reserved -= want;
}

/*
 * All of it comes from one allocator, "leaf_range_cache" in memstat.
 */
static comdb2ma lrc_ma;
static pthread_once_t lrc_ma_once = PTHREAD_ONCE_INIT;

static void
lrc_ma_init(void)
{
	lrc_ma = comdb2ma_create(0, 0, "leaf_range_cache", COMDB2MA_MT_SAFE);
}

static void *
lrc_calloc(size_t size)
{
	pthread_once(&lrc_ma_once, lrc_ma_init);
	return (lrc_ma == NULL ? NULL : comdb2_calloc(lrc_ma, 1, size));
}

/* A top array of cap entries of w-word keys (already reserved), or NULL. */
static struct lrc_top *
lrc_top_alloc(uint32_t cap, uint32_t w)
{
	struct lrc_top *t;

	if ((t = lrc_calloc(lrc_top_size(cap, w))) == NULL)
		return (NULL);
	t->cap = cap;
	t->lo = (uint64_t *)(t + 1);
	t->blk = t->lo + (size_t)cap * w;
	return (t);
}

/*
 * The file's state, allocated on first use with a 64-entry top array, and
 * published with a CAS: two walks may create it at once, and one keeps it.
 */
static struct lrc_file *
lrc_file_get(DB *dbp)
{
	struct lrc_file *f;
	struct lrc_top *t = NULL;
	uint64_t cur = 0, units;
	uint32_t cap = 64, w = lrc_width(dbp);

	if ((f = lrc_file(dbp)) != NULL)
		return (f);
	units = lrc_top_units(cap, w) + lrc_units(sizeof(*f));
	if (!lrc_reserve(dbp, NULL, units)) {
		lrc_count(LRC_NOBUDGET);
		return (NULL);
	}
	if ((f = lrc_calloc(sizeof(*f))) == NULL ||
	    (t = lrc_top_alloc(cap, w)) == NULL) {
		if (f != NULL)
			comdb2_free(f);
		ATOMIC_ADD64(lrc_used, -units);
		return (NULL);
	}
	pthread_mutex_init(&f->lk, NULL);
	/* The most children a parent page holds: every separator 1 byte. */
	f->bc = (dbp->pgsize - SIZEOF_PAGE) / BINTERNAL_PSIZE(1) + 1;
	f->w = w;
	f->blksz = sizeof(struct lrc_blk) +
	    f->bc * (w * sizeof(uint64_t) + sizeof(uint32_t));
	f->blksz = (f->blksz + 7) & ~7u;
	f->blkunits = lrc_units(f->blksz);
	f->top = (uint64_t)(uintptr_t)t;
	f->reserved = units;
	if (!CAS64(dbp->lrc_table, cur, (uint64_t)(uintptr_t)f)) {
		/* Another thread installed one. */
		comdb2_free(t);
		pthread_mutex_destroy(&f->lk);
		comdb2_free(f);
		ATOMIC_ADD64(lrc_used, -units);
		return ((struct lrc_file *)(uintptr_t)cur);
	}
	return (f);
}

/*
 * Free everything the file cached and return its budget: every top array
 * (current and replaced) and every block (cached or free), which nothing
 * freed before. The handle is closing, so no search is still reading them.
 */
void
lrc_free(DB *dbp)
{
	struct lrc_file *f = lrc_file(dbp);
	struct lrc_top *t, *old;
	struct lrc_blk *blk, *nblk;

	if (f == NULL)
		return;
	for (t = lrc_top(f); t != NULL; t = old) {
		old = t->old;
		comdb2_free(t);
	}
	for (blk = f->all; blk != NULL; blk = nblk) {
		nblk = blk->all;
		comdb2_free(blk);
	}
	ATOMIC_ADD64(lrc_used, -f->reserved);
	pthread_mutex_destroy(&f->lk);
	comdb2_free(f);
	dbp->lrc_table = 0;
}

/* Add this thread's counts to the totals (from lrc_find, every 64 lookups). */
static void
lrc_flush(void)
{
	int i;

	for (i = 0; i < LRC_NCOUNTERS; i++) {
		if (lrc_cnt[i]) {
			ATOMIC_ADD64(lrc_total[i], lrc_cnt[i]);
			lrc_cnt[i] = 0;
		}
	}
}

/*
 * Key i of an array of w-word keys. A wide key is two atomic loads: one that
 * races a store may mix words of two keys, which is like reading entries out
 * of order; at worst the reader finds a wrong page, which the search rejects.
 */
static inline lrc_k_t
lrc_ld(const uint64_t *lo, uint32_t i, uint32_t w)
{
#if LRC_WIDE
	if (w == 2)
		return (((lrc_k_t)ATOMIC_LOAD64(lo[2 * (size_t)i]) << 64) |
		    ATOMIC_LOAD64(lo[2 * (size_t)i + 1]));
#endif
	return (ATOMIC_LOAD64(lo[i]));
}

/* Store key k at i, one atomic store per word (lrc_ld). */
static inline void
lrc_st(uint64_t *lo, uint32_t i, uint32_t w, lrc_k_t k)
{
#if LRC_WIDE
	if (w == 2) {
		ATOMIC_STORE64_REL(lo[2 * (size_t)i], (uint64_t)(k >> 64));
		ATOMIC_STORE64_REL(lo[2 * (size_t)i + 1], (uint64_t)k);
		return;
	}
#endif
	ATOMIC_STORE64_REL(lo[i], (uint64_t)k);
}

/*
 * Index of the first of lo's first n entries (w words each) that is > k, so
 * the entry covering k is the one before it. A writer may move entries
 * meanwhile: the result is then just a wrong hint, never outside [0, n].
 */
static uint32_t
lrc_first_above(const uint64_t *lo, uint32_t n, lrc_k_t k, uint32_t w)
{
	uint32_t l = 0, h = n, mid;

	while (l < h) {
		mid = l + (h - l) / 2;
		if (lrc_ld(lo, mid, w) <= k)
			l = mid + 1;
		else
			h = mid;
	}
	return (l);
}

/*
 * The child entry of f holding k: its block and index. Returns 0 if no
 * cached parent holds k. Two binary searches without locks: the top array
 * (the reader keeps the one it loaded, even if it is replaced meanwhile),
 * then the block of the last parent starting at or below k.
 */
static int
lrc_locate(struct lrc_file *f, lrc_k_t k, struct lrc_blk **kp, uint32_t *jp)
{
	struct lrc_top *t = lrc_top(f);
	struct lrc_blk *blk;
	uint32_t i, j;

	if ((i = lrc_first_above(t->lo, lrc_top_n(t), k, f->w)) == 0 ||
	    (blk = lrc_top_blk(t, i - 1)) == NULL ||
	    (j = lrc_first_above(lrc_blk_lo(blk), lrc_blk_n(f, blk), k,
	    f->w)) == 0)
		return (0);
	*kp = blk;
	*jp = j - 1;
	return (1);
}

int
lrc_find(DB *dbp, const void *key, uint32_t len, uint32_t *pgno)
{
	struct lrc_file *f;
	struct lrc_blk *blk;
	uint32_t j;
	lrc_k_t k = lrc_key(dbp, key, len);

	/* Counters reach the totals every 64 lookups of a thread. */
	if (++lrc_cnt[LRC_LOOKUP] >= 64)
		lrc_flush();
	/*
	 * A page number of 0 is an entry lrc_drop cleared.
	 *
	 * An index key whose cache key is exactly a child's start may belong
	 * to the child before (its separator may have been cut), and keys
	 * sharing a long prefix all do: rather than lock a leaf that is
	 * likely wrong, search from the root. An 8-byte genid equal to a start
	 * is at or past it, so data files keep these.
	 */
	if ((f = lrc_file(dbp)) != NULL && lrc_locate(f, k, &blk, &j) &&
	    (!dbp->is_ixfile || lrc_ld(lrc_blk_lo(blk), j, f->w) != k) &&
	    (*pgno = ATOMIC_LOAD32(lrc_blk_pgno(f, blk)[j])) != 0)
		return (1);
	lrc_count(LRC_MISS);
	return (0);
}

void
lrc_drop(DB *dbp, const void *key, uint32_t len, uint32_t pgno)
{
	struct lrc_file *f = lrc_file(dbp);
	struct lrc_blk *blk;
	uint32_t j, none = 0;

	/* Only if it still holds pgno: a merge may have just refilled it. */
	if (f != NULL && lrc_locate(f, lrc_key(dbp, key, len), &blk, &j))
		(void)CAS32(lrc_blk_pgno(f, blk)[j], pgno, none);
}

/*
 * Start key of child i of parent page h, which routes [lo, hi]: item 0's
 * key is not used, and past the last child is hi + 1. A separator longer
 * than a cache key (index keys) is cut to it, so the start may equal the
 * next child's, or hi + 1. Returns 0 if it can't be expressed (a
 * separator on an overflow page).
 */
static int
lrc_start(DB *dbp, PAGE *h, uint32_t i, lrc_k_t lo, lrc_k_t hi, lrc_k_t *k)
{
	BINTERNAL *bi;

	if (i == 0)
		*k = lo;
	else if (i == NUM_ENT(h))
		*k = hi + 1;
	else if (B_TYPE(bi = GET_BINTERNAL(dbp, h, i)) == B_KEYDATA)
		*k = lrc_key(dbp, bi->data, bi->len);
	else
		return (0);
	return (1);
}

/*
 * Whether f already routes child indx of h's range to that child: an entry
 * at its start with its page, and the next entry (in the block, or the next
 * top entry after the block's last) at the next child's start, none if the
 * range runs to the end of the key space. Checked without the mutex, so
 * lookups that always fall back, e.g. of deleted rows, neither serialise
 * nor rewrite.
 */
static int
lrc_current(DB *dbp, struct lrc_file *f, PAGE *h, uint32_t indx, lrc_k_t lo,
    lrc_k_t hi)
{
	struct lrc_top *t = lrc_top(f);
	struct lrc_blk *blk;
	uint32_t n = lrc_top_n(t), i, j, bn, w = f->w;
	lrc_k_t k, next;
	int last = indx + 1 == NUM_ENT(h) && hi == lrc_kmax(dbp);

	if (!lrc_start(dbp, h, indx, lo, hi, &k) ||
	    (!last && !lrc_start(dbp, h, indx + 1, lo, hi, &next)))
		return (1);	/* can't be cached */
	/*
	 * No lookup is sent to a child that starts past the range, or with the
	 * same cache key as the next child (cut index keys) once the parent
	 * is copied in: leave it to root descents. But if keys with that cache
	 * key still go to an entry starting below them (the parent was copied
	 * before the child split off), copy it again, so that they meet the
	 * entry starting at them, which lrc_find refuses, instead of locking a
	 * leaf that can't hold them on every lookup.
	 */
	if (k > hi)
		return (1);
	if (!last && next <= k) {
		if ((i = lrc_first_above(t->lo, n, k, w)) == 0 ||
		    (blk = lrc_top_blk(t, i - 1)) == NULL ||
		    (j = lrc_first_above(lrc_blk_lo(blk), lrc_blk_n(f, blk),
		    k, w)) == 0)
			return (1);
		return (lrc_ld(lrc_blk_lo(blk), j - 1, w) == k);
	}
	if ((i = lrc_first_above(t->lo, n, k, w)) == 0 ||
	    (blk = lrc_top_blk(t, i - 1)) == NULL)
		return (0);
	bn = lrc_blk_n(f, blk);
	if ((j = lrc_first_above(lrc_blk_lo(blk), bn, k, w)) == 0 ||
	    lrc_ld(lrc_blk_lo(blk), j - 1, w) != k ||
	    ATOMIC_LOAD32(lrc_blk_pgno(f, blk)[j - 1]) !=
	    GET_BINTERNAL(dbp, h, indx)->pgno)
		return (0);
	if (last)
		return (j == bn && i == n);
	if (j < bn)	/* and no later parent starts inside the child */
		return (lrc_ld(lrc_blk_lo(blk), j, w) == next &&
		    (i == n || lrc_ld(t->lo, i, w) >= next));
	return (i < n && lrc_ld(t->lo, i, w) == next);
}

/*
 * Whether a cached parent routes some of [lo, hi]: a top entry with a block
 * that starts in it, or the one before, which covers lo (a parent that split
 * still routes the new right half). Without the mutex.
 */
static int
lrc_range_cached(struct lrc_file *f, lrc_k_t lo, lrc_k_t hi)
{
	struct lrc_top *t = lrc_top(f);
	uint32_t n = lrc_top_n(t), i, b;

	i = lrc_first_above(t->lo, n, lo, f->w);
	if (i > 0)
		i--;
	for (b = lrc_first_above(t->lo, n, hi, f->w); i < b; i++)
		if (ATOMIC_LOAD64(t->blk[i]) != LRC_NONE)
			return (1);
	return (0);
}

/* Copy top entry src of t (w-word keys) to dst. */
static inline void
lrc_copy(struct lrc_top *t, uint32_t w, uint32_t dst, uint32_t src)
{
	lrc_st(t->lo, dst, w, lrc_ld(t->lo, src, w));
	ATOMIC_STORE64_REL(t->blk[dst], t->blk[src]);
}

/*
 * Move cnt top entries of t from src to dst (ranges may overlap), one atomic
 * store per word, as lock-free readers may be searching t.
 */
static void
lrc_move(struct lrc_top *t, uint32_t w, uint32_t dst, uint32_t src,
    uint32_t cnt)
{
	uint32_t i;

	if (dst > src) {
		for (i = cnt; i-- > 0;)
			lrc_copy(t, w, dst + i, src + i);
	} else if (dst < src) {
		for (i = 0; i < cnt; i++)
			lrc_copy(t, w, dst + i, src + i);
	}
}

/*
 * Put blk on f's free list, under its mutex. It stays allocated: a reader
 * that loaded its address before it was unpublished may still search it.
 */
static void
lrc_blk_put(struct lrc_file *f, struct lrc_blk *blk)
{
	blk->next = f->free;
	f->free = blk;
}

/*
 * Free the blocks of top entries [a, b) of t and mark them not cached, so no
 * entry keeps pointing at a free block.
 */
static void
lrc_release_range(struct lrc_file *f, struct lrc_top *t, uint32_t a,
    uint32_t b)
{
	uint32_t i;

	for (i = a; i < b; i++) {
		if (t->blk[i] != LRC_NONE) {
			lrc_blk_put(f, (struct lrc_blk *)(uintptr_t)t->blk[i]);
			ATOMIC_STORE64_REL(t->blk[i], LRC_NONE);
		}
	}
}

/*
 * Drop redundant LRC_NONE entries from t's first n: one that follows another
 * LRC_NONE entry, or comes first. Returns the new count.
 */
static uint32_t
lrc_compact(struct lrc_top *t, uint32_t w, uint32_t n)
{
	uint32_t i, wr = 0;

	for (i = 0; i < n; i++) {
		if (t->blk[i] == LRC_NONE &&
		    (wr == 0 || t->blk[wr - 1] == LRC_NONE))
			continue;
		if (wr != i)
			lrc_copy(t, w, wr, i);
		wr++;
	}
	XCHANGE32(t->n, wr);
	return (wr);
}

/*
 * A new block for f, if the budget and leaf_range_cache_slots allow one,
 * growing the top array first if it must, to keep room for every block plus a
 * LRC_NONE entry each (at most one between two cached parents once
 * compacted), so compacting always makes room. t holds n entries. A replaced
 * top array stays allocated, so the new one is reserved whole. Returns 1 with
 * the block in *bp, 0 if it doesn't fit, -1 if allocating failed.
 */
static int
lrc_blk_new(DB *dbp, struct lrc_file *f, struct lrc_top *t, uint32_t n,
    struct lrc_blk **bp)
{
	struct lrc_top *nt;
	struct lrc_blk *blk;
	uint64_t tcap, want;

	if (gbl_leaf_range_cache_slots > 0 &&
	    (uint64_t)(f->nblk + 1) * f->bc >
	    (uint64_t)gbl_leaf_range_cache_slots)
		return (0);
	for (tcap = t->cap; tcap < 2 * ((uint64_t)f->nblk + 1) + 4;)
		tcap *= 2;
	if (tcap > UINT32_MAX)
		return (0);
	want = f->blkunits + (tcap == t->cap ? 0 : lrc_top_units(tcap, f->w));
	if (!lrc_reserve(dbp, f, want)) {
		lrc_count(LRC_NOBUDGET);
		return (0);
	}
	blk = lrc_calloc(f->blksz);
	nt = tcap == t->cap ? t : lrc_top_alloc((uint32_t)tcap, f->w);
	if (blk == NULL || nt == NULL) {
		if (blk != NULL)
			comdb2_free(blk);
		if (nt != NULL && nt != t)
			comdb2_free(nt);
		lrc_unreserve(f, want);
		return (-1);
	}
	if (nt != t) {
		/* nt isn't published yet: plain copies. t is kept, frozen. */
		memcpy(nt->lo, t->lo, (size_t)n * f->w * sizeof(uint64_t));
		memcpy(nt->blk, t->blk, n * sizeof(uint64_t));
		nt->n = n;
		nt->old = t;
		XCHANGE64(f->top, (uint64_t)(uintptr_t)nt);
	}
	/* Unpublished until lrc_merge fills it; freed only by lrc_free. */
	blk->all = f->all;
	f->all = blk;
	f->nblk++;
	*bp = blk;
	return (1);
}

/*
 * A free block for f, under its mutex: from the free list, a new one, or by
 * evicting a random cached parent of t (n entries). Returns NULL if there is
 * none. t may be replaced by a bigger copy; reread it.
 */
static struct lrc_blk *
lrc_blk_get(DB *dbp, struct lrc_file *f, struct lrc_top *t, uint32_t n)
{
	struct lrc_blk *blk;
	uint64_t room;
	uint32_t i, x;
	int got;

	if ((blk = f->free) != NULL) {
		f->free = blk->next;
		return (blk);
	}
	/*
	 * After a new block that didn't fit, retry only once there is more
	 * room; after a failed allocation, on the next new parent.
	 */
	room = lrc_room();
	if (!f->nogrow || room > f->room) {
		if ((got = lrc_blk_new(dbp, f, t, n, &blk)) > 0) {
			f->nogrow = 0;
			return (blk);
		}
		/* The room left now: others may have taken some since. */
		f->room = got < 0 ? 0 : lrc_room();
		f->nogrow = 1;
	}

	/*
	 * Full: evict a random cached parent. Unpublishing it is one store;
	 * its start key stays, now meaning "not cached from here".
	 */
	if (n == 0)
		return (NULL);
	x = lrc_random() % n;
	for (i = 0; i < n; i++, x = x + 1 < n ? x + 1 : 0) {
		if ((blk = (struct lrc_blk *)(uintptr_t)t->blk[x]) == NULL)
			continue;
		ATOMIC_STORE64_REL(t->blk[x], LRC_NONE);
		lrc_count(LRC_EVICT);
		return (blk);
	}
	return (NULL);
}

/*
 * Called by a root walk at the leaves' parent h, which routes [lo, hi]; indx
 * is the child the walk follows. Cheap checks first, without the mutex: the
 * child already routed right (lrc_current), a full file's 15-in-16 coin, or
 * a separator that can't be cached. Then under the mutex, taken with
 * trylock (a busy mutex means another walk is updating; skipping costs only a
 * later miss).
 */
void
lrc_merge(DB *dbp, PAGE *h, uint32_t indx, lrc_k_t lo, lrc_k_t hi)
{
	struct lrc_file *f;
	struct lrc_top *t;
	struct lrc_blk *blk;
	uint32_t a, b, i, n, cnt = NUM_ENT(h), len, *pg, w;
	lrc_k_t k, kmax = lrc_kmax(dbp);
	uint64_t *klo;
	int end;

	if (lo > hi || (f = lrc_file_get(dbp)) == NULL || cnt > f->bc)
		return;
	w = f->w;
	if (lrc_current(dbp, f, h, indx, lo, hi))
		return;
	/*
	 * A full file takes a new parent that must evict another on only one
	 * miss in 16, so random lookups over more leaves than it can hold don't
	 * rewrite it on every miss. Refreshing a range a cached parent routes
	 * is never held back.
	 */
	if (ATOMIC_LOAD32(f->full) && !lrc_range_cached(f, lo, hi) &&
	    (lrc_random() & 15) != 0)
		return;
	/*
	 * Every child's start must be readable (no overflow separator, index
	 * files only). Checked before the mutex: h is locked by the walk, and a
	 * parent that can't be cached mustn't take the mutex on every descent.
	 */
	for (i = 1; i < cnt; i++)
		if (!lrc_start(dbp, h, i, lo, hi, &k))
			return;
	if (pthread_mutex_trylock(&f->lk) != 0)
		return;

	/*
	 * Replace the top entries starting in [lo, hi] with one for h, followed
	 * by a LRC_NONE entry at hi + 1 unless an entry already starts there.
	 * Their blocks are freed first, so h may reuse one of them.
	 */
	t = lrc_top(f);
	n = t->n;
	a = lo == 0 ? 0 : lrc_first_above(t->lo, n, lo - 1, w);
	b = lrc_first_above(t->lo, n, hi, w);
	lrc_release_range(f, t, a, b);
	if ((blk = lrc_blk_get(dbp, f, t, n)) == NULL)
		goto out;
	t = lrc_top(f);		/* may have grown; same entries */
	end = hi != kmax && (b == n || lrc_ld(t->lo, b, w) != hi + 1);
	len = 1 + end;		/* entries h adds: its own, and a gap after */
	if (n - (b - a) + len > t->cap) {
		/* Room for 2 per block + 4 (lrc_blk_new): compacting makes room. */
		n = lrc_compact(t, w, n);
		a = lo == 0 ? 0 : lrc_first_above(t->lo, n, lo - 1, w);
		b = lrc_first_above(t->lo, n, hi, w);
		end = hi != kmax && (b == n || lrc_ld(t->lo, b, w) != hi + 1);
		len = 1 + end;
		if (n - (b - a) + len > t->cap) {
			lrc_blk_put(f, blk);
			goto out;
		}
	}

	/*
	 * Fill the block, then point the top entry at it: a reader can reach
	 * the block only after it holds h's children. Later entries move up
	 * first, so the top stays sorted for readers at every step.
	 */
	klo = lrc_blk_lo(blk);
	pg = lrc_blk_pgno(f, blk);
	for (i = 0; i < cnt; i++) {
		(void)lrc_start(dbp, h, i, lo, hi, &k);
		lrc_st(klo, i, w, k);
		ATOMIC_STORE32_REL(pg[i], GET_BINTERNAL(dbp, h, i)->pgno);
	}
	ATOMIC_STORE32_REL(blk->n, cnt);
	lrc_move(t, w, a + len, b, n - b);
	lrc_st(t->lo, a, w, lo);
	ATOMIC_STORE64_REL(t->blk[a], (uint64_t)(uintptr_t)blk);
	if (end) {
		lrc_st(t->lo, a + 1, w, hi + 1);
		ATOMIC_STORE64_REL(t->blk[a + 1], LRC_NONE);
	}
	XCHANGE32(t->n, a + len + (n - b));
	lrc_count(LRC_MERGE);
out:
	/* Whether the next new parent must evict, for the unlocked gate. */
	ATOMIC_STORE32_REL(f->full, f->free == NULL && f->nogrow);
	pthread_mutex_unlock(&f->lk);
}

/*
 * 'stat lrcache': memory in use and the budget (in 12-byte units, 0 for no
 * limit), counters.
 */
void
lrc_print_stats(void)
{
	static const char *names[LRC_NCOUNTERS] = {
		"lookups", "misses", "direct", "fallbacks", "merges", "evictions",
		"wlookups", "wdirect", "wfallbacks",
		"ilookups", "idirect", "ifallbacks"
	};
	uint64_t used = ATOMIC_LOAD64(lrc_used);
	uint64_t budget = lrc_budget();
	size_t esz = sizeof(uint64_t) + sizeof(uint32_t);	/* bytes per unit */
	int i;

	logmsg(LOGMSG_USER, "leaf_range_cache: %s, %llu units (%llu KB) "
	    "allocated\n", gbl_leaf_range_cache ? "on" : "off",
	    (unsigned long long)used, (unsigned long long)used * esz / 1024);
	if (budget == UINT64_MAX)
		logmsg(LOGMSG_USER, "  %-10s 0 (no limit)\n", "budget");
	else
		logmsg(LOGMSG_USER, "  %-10s %llu units (%llu KB)\n", "budget",
		    (unsigned long long)budget,
		    (unsigned long long)budget * esz / 1024);
	logmsg(LOGMSG_USER, "  %-10s %llu\n", "nobudget",
	    (unsigned long long)ATOMIC_LOAD64(lrc_total[LRC_NOBUDGET]));
	for (i = 0; i < LRC_NOBUDGET; i++)
		logmsg(LOGMSG_USER, "  %-10s %llu\n", names[i],
		    (unsigned long long)ATOMIC_LOAD64(lrc_total[i]));
}

/* DB->lrc_fstat, bdb's and 'stat lrcache''s arrays have LRC_F_N counters. */
typedef char lrc_fstat_size_check[sizeof(((DB *)0)->lrc_fstat) ==
    LRC_F_N * sizeof(uint64_t) ? 1 : -1];

void
lrc_file_count(DB *dbp, int c, int kind)
{
	ATOMIC_ADD64(dbp->lrc_fstat[c], 1);
	if (kind & LRC_K_WRITE)
		ATOMIC_ADD64(dbp->lrc_fstat[c + LRC_F_WLOOKUP], 1);
}

void
lrc_file_stats(DB *dbp, uint64_t *out)
{
	int c;

	for (c = 0; c < LRC_F_N; c++)
		out[c] += ATOMIC_LOAD64(dbp->lrc_fstat[c]);
}
