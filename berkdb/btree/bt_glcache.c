/*
 * Genid leaf cache: per data file, the start key and page of the leaves under
 * each parent page that walks have passed through. See bt_glcache.h.
 */

#include "db_config.h"
#include "db_int.h"
#include "dbinc/db_page.h"
#include "dbinc/db_shash.h"
#include "dbinc/mp.h"
#include <btree/bt_glcache.h>

#include <pthread.h>
#include <stdlib.h>
#include <string.h>

#include <comdb2_atomic.h>
#include <logmsg.h>

int gbl_genid_leaf_cache = 0;
int gbl_genid_leaf_cache_slots = 0;
int gbl_genid_leaf_cache_mb = 0;
int gbl_genid_leaf_cache_test_delay_us = 0;

__thread uint64_t glc_cnt[GLC_NCOUNTERS];
static uint64_t glc_total[GLC_NCOUNTERS];
static uint64_t glc_used;	/* entries reserved by all files */
static uint64_t glc_nobudget;	/* times a file wanted more than was left */
static uint64_t glc_budget_seen; /* the budget last computed, for stats */
static __thread uint32_t glc_rnd = 2463534242u;

/*
 * Two levels. The top array holds one entry per cached parent page: the start
 * of the keys it routes and its block, or GLC_NONE for keys not cached (from
 * that start up to the next entry). A block holds one parent's children:
 * their start keys and pages. A lookup takes the last top entry starting at
 * or below the key, then the last child in its block starting at or below it.
 *
 * Copying a parent in writes one block and one top entry, and evicting marks
 * one top entry GLC_NONE: neither moves more than the top array, which has
 * one entry per parent rather than per leaf.
 *
 * Everything is updated in place under the file's mutex while lock-free
 * readers search it. Every element is written with an atomic store and read
 * with an atomic load, and readers never go past a capacity, so a reader that
 * runs during an update reads valid entries, possibly out of order or of
 * another parent (blocks are reused); at worst it finds a wrong page, which
 * the search rejects. Blocks live in chunks of 1, 2, 4, ... blocks that are
 * never moved or freed before the handle closes, so a block index stays
 * valid. A full top array doubles into a copy, and replaced copies are kept
 * until the handle closes (a reader may still be in one).
 *
 * All files together hold at most genid_leaf_cache_mb of entries (block slots
 * and top entries, 12 bytes each), or by default one entry per 256 bytes of
 * buffer pool, that is about 5% of the pool's size. It is allocated on top of
 * the pool: an entry is worth having even when its leaf is not in the pool,
 * as it saves the walk through the internal pages. To cache every leaf of a
 * table, the budget needs about 18 bytes per 4 KB data page of all its
 * stripes, about 0.45% of their size.
 */
#define GLC_NONE 0xffffffffu
#define GLC_CHUNKS 32

struct glc_top {
	uint32_t cap;
	uint32_t n;
	uint64_t *lo;		/* parent start keys, ascending */
	uint32_t *blk;		/* the parent's block, or GLC_NONE */
	struct glc_top *old;	/* replaced copies, freed with the handle */
};

struct glc_blk {
	uint32_t n;		/* children */
	uint32_t next;		/* free list link, under the file's mutex */
	/* followed by uint64_t lo[bc] (ascending) and uint32_t pgno[bc] */
};

struct glc_file {
	pthread_mutex_t lk;	/* serialises updates */
	uint32_t bc;		/* children a block holds: a parent's maximum */
	uint32_t blksz;		/* bytes per block */
	uint32_t nblk;		/* blocks in the allocated chunks */
	uint32_t next;		/* next block never handed out */
	uint32_t end;		/* past the last block of the newest chunk */
	uint32_t free;		/* free list head, or GLC_NONE */
	uint32_t full;		/* no block to spare: taking a parent evicts */
	uint32_t nogrow;	/* the last chunk wanted didn't fit the budget */
	uint64_t room;		/* budget left when it last didn't fit */
	uint64_t top;		/* struct glc_top * */
	/*
	 * Chunk c holds blocks 2^c - 1 onwards: 2^c of them, or fewer if it was
	 * the last the budget allowed (later chunks start at their own place).
	 */
	uint64_t chunk[GLC_CHUNKS];
	uint64_t reserved;	/* entries this file reserved */
};

uint64_t
glc_key(const void *key, uint32_t len)
{
	const uint8_t *b = key;
	uint64_t v = 0;
	uint32_t i;

	for (i = 0; i < 8; i++)
		v = (v << 8) | (i < len ? b[i] : 0);
	return (v);
}

static inline struct glc_file *
glc_file(DB *dbp)
{
	return ((struct glc_file *)(uintptr_t)ATOMIC_LOAD64(dbp->glc_table));
}

static inline struct glc_top *
glc_top(struct glc_file *f)
{
	return ((struct glc_top *)(uintptr_t)ATOMIC_LOAD64(f->top));
}

static inline uint32_t
glc_top_n(struct glc_top *t)
{
	uint32_t n = ATOMIC_LOAD32(t->n);

	return (n > t->cap ? t->cap : n);
}

/* Block b of f, or NULL if its chunk isn't there. */
static inline struct glc_blk *
glc_blk(struct glc_file *f, uint32_t b)
{
	uint32_t c = 0;
	uintptr_t base;

	while (c + 1 < GLC_CHUNKS && ((uint64_t)b + 1) >> (c + 1))
		c++;
	if ((base = (uintptr_t)ATOMIC_LOAD64(f->chunk[c])) == 0)
		return (NULL);
	return ((struct glc_blk *)(base +
	    (size_t)((uint64_t)b + 1 - ((uint64_t)1 << c)) * f->blksz));
}

static inline uint64_t *
glc_blk_lo(struct glc_blk *k)
{
	return ((uint64_t *)(k + 1));
}

static inline uint32_t *
glc_blk_pgno(struct glc_file *f, struct glc_blk *k)
{
	return ((uint32_t *)(glc_blk_lo(k) + f->bc));
}

static inline uint32_t
glc_blk_n(struct glc_file *f, struct glc_blk *k)
{
	uint32_t n = ATOMIC_LOAD32(k->n);

	return (n > f->bc ? f->bc : n);
}

static uint32_t
glc_random(void)
{
	glc_rnd ^= glc_rnd << 13;
	glc_rnd ^= glc_rnd >> 17;
	glc_rnd ^= glc_rnd << 5;
	return (glc_rnd);
}

/* Entries all files may reserve together. */
static uint64_t
glc_budget(DB_ENV *dbenv)
{
	int mb = gbl_genid_leaf_cache_mb;
	uint64_t budget;

	if (mb > 0)
		budget = (uint64_t)mb * 1048576 /
		    (sizeof(uint64_t) + sizeof(uint32_t));
	else
		budget = ((uint64_t)dbenv->mp_gbytes * GIGABYTE +
		    dbenv->mp_bytes) / 256;
	ATOMIC_STORE64_REL(glc_budget_seen, budget);
	return (budget);
}

/* Budget entries not reserved yet. */
static uint64_t
glc_room(DB_ENV *dbenv)
{
	uint64_t budget = glc_budget(dbenv), used = ATOMIC_LOAD64(glc_used);

	return (used < budget ? budget - used : 0);
}

/* Reserve want entries in the budget, for f if not NULL. 1 if it could. */
static int
glc_reserve(DB *dbp, struct glc_file *f, uint64_t want)
{
	uint64_t budget = glc_budget(dbp->dbenv), used;

	used = ATOMIC_LOAD64(glc_used);
	do {
		if (used + want > budget)
			return (0);
	} while (!CAS64(glc_used, used, used + want));
	if (f != NULL)
		f->reserved += want;
	return (1);
}

/* Give back want entries reserved for f. */
static void
glc_unreserve(struct glc_file *f, uint64_t want)
{
	ATOMIC_ADD64(glc_used, -want);
	f->reserved -= want;
}

/*
 * All of it comes from one allocator, "genid_leaf_cache" in memstat.
 */
static comdb2ma glc_ma;
static pthread_once_t glc_ma_once = PTHREAD_ONCE_INIT;

static void
glc_ma_init(void)
{
	glc_ma = comdb2ma_create(0, 0, "genid_leaf_cache", COMDB2MA_MT_SAFE);
}

static void *
glc_calloc(size_t size)
{
	pthread_once(&glc_ma_once, glc_ma_init);
	return (glc_ma == NULL ? NULL : comdb2_calloc(glc_ma, 1, size));
}

/* A top array of cap entries (already reserved), or NULL. */
static struct glc_top *
glc_top_alloc(uint32_t cap)
{
	struct glc_top *t;

	if ((t = glc_calloc(sizeof(*t) +
	    (size_t)cap * (sizeof(uint64_t) + sizeof(uint32_t)))) == NULL)
		return (NULL);
	t->cap = cap;
	t->lo = (uint64_t *)(t + 1);
	t->blk = (uint32_t *)(t->lo + cap);
	return (t);
}

/* The file's state, allocated on first use. */
static struct glc_file *
glc_file_get(DB *dbp)
{
	struct glc_file *f;
	struct glc_top *t = NULL;
	uint64_t cur = 0;
	uint32_t cap = 64;

	if ((f = glc_file(dbp)) != NULL)
		return (f);
	if (!glc_reserve(dbp, NULL, cap)) {
		ATOMIC_ADD64(glc_nobudget, 1);
		return (NULL);
	}
	if ((f = glc_calloc(sizeof(*f))) == NULL ||
	    (t = glc_top_alloc(cap)) == NULL) {
		if (f != NULL)
			comdb2_free(f);
		ATOMIC_ADD64(glc_used, -(uint64_t)cap);
		return (NULL);
	}
	pthread_mutex_init(&f->lk, NULL);
	/* A parent page holds at most this many children. */
	f->bc = (dbp->pgsize - SIZEOF_PAGE) / BINTERNAL_PSIZE(1) + 1;
	f->blksz = sizeof(struct glc_blk) +
	    f->bc * (sizeof(uint64_t) + sizeof(uint32_t));
	f->blksz = (f->blksz + 7) & ~7u;
	f->free = GLC_NONE;
	f->top = (uint64_t)(uintptr_t)t;
	f->reserved = cap;
	if (!CAS64(dbp->glc_table, cur, (uint64_t)(uintptr_t)f)) {
		/* Another thread installed one. */
		comdb2_free(t);
		pthread_mutex_destroy(&f->lk);
		comdb2_free(f);
		ATOMIC_ADD64(glc_used, -(uint64_t)cap);
		return ((struct glc_file *)(uintptr_t)cur);
	}
	return (f);
}

void
glc_free(DB *dbp)
{
	struct glc_file *f = glc_file(dbp);
	struct glc_top *t, *old;
	int c;

	if (f == NULL)
		return;
	for (t = glc_top(f); t != NULL; t = old) {
		old = t->old;
		comdb2_free(t);
	}
	for (c = 0; c < GLC_CHUNKS; c++)
		if (f->chunk[c] != 0)
			comdb2_free((void *)(uintptr_t)f->chunk[c]);
	ATOMIC_ADD64(glc_used, -f->reserved);
	pthread_mutex_destroy(&f->lk);
	comdb2_free(f);
	dbp->glc_table = 0;
}

static void
glc_flush(void)
{
	int i;

	for (i = 0; i < GLC_NCOUNTERS; i++) {
		if (glc_cnt[i]) {
			ATOMIC_ADD64(glc_total[i], glc_cnt[i]);
			glc_cnt[i] = 0;
		}
	}
}

/* Index of the first of lo's first n entries that is > k. */
static uint32_t
glc_first_above(uint64_t *lo, uint32_t n, uint64_t k)
{
	uint32_t l = 0, h = n, mid;

	while (l < h) {
		mid = l + (h - l) / 2;
		if (ATOMIC_LOAD64(lo[mid]) <= k)
			l = mid + 1;
		else
			h = mid;
	}
	return (l);
}

/*
 * The child entry of f holding k: its block and index. Returns 0 if no
 * cached parent holds k.
 */
static int
glc_locate(struct glc_file *f, uint64_t k, struct glc_blk **kp, uint32_t *jp)
{
	struct glc_top *t = glc_top(f);
	struct glc_blk *blk;
	uint32_t i, b, j;

	if ((i = glc_first_above(t->lo, glc_top_n(t), k)) == 0 ||
	    (b = ATOMIC_LOAD32(t->blk[i - 1])) == GLC_NONE ||
	    (blk = glc_blk(f, b)) == NULL ||
	    (j = glc_first_above(glc_blk_lo(blk), glc_blk_n(f, blk), k)) == 0)
		return (0);
	*kp = blk;
	*jp = j - 1;
	return (1);
}

int
glc_find(DB *dbp, const void *key, uint32_t *pgno)
{
	struct glc_file *f;
	struct glc_blk *blk;
	uint32_t j;

	/* Counters reach the totals every 64 lookups of a thread. */
	if (++glc_cnt[GLC_LOOKUP] >= 64)
		glc_flush();
	if ((f = glc_file(dbp)) != NULL && glc_locate(f, glc_key(key, 8),
	    &blk, &j) && (*pgno = ATOMIC_LOAD32(glc_blk_pgno(f, blk)[j])) != 0)
		return (1);
	glc_count(GLC_MISS);
	return (0);
}

void
glc_drop(DB *dbp, const void *key, uint32_t pgno)
{
	struct glc_file *f = glc_file(dbp);
	struct glc_blk *blk;
	uint32_t j, none = 0;

	if (f != NULL && glc_locate(f, glc_key(key, 8), &blk, &j))
		(void)CAS32(glc_blk_pgno(f, blk)[j], pgno, none);
}

/*
 * Start key of child i of parent page h, which routes [lo, hi]: item 0's
 * key is not used, and past the last child is hi + 1. Returns 0 if it can't
 * be expressed.
 */
static int
glc_start(DB *dbp, PAGE *h, uint32_t i, uint64_t lo, uint64_t hi, uint64_t *k)
{
	BINTERNAL *bi;

	if (i == 0)
		*k = lo;
	else if (i == NUM_ENT(h))
		*k = hi + 1;
	else if (B_TYPE(bi = GET_BINTERNAL(dbp, h, i)) == B_KEYDATA &&
	    bi->len <= GENID_SIZE)
		*k = glc_key(bi->data, bi->len);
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
glc_current(DB *dbp, struct glc_file *f, PAGE *h, uint32_t indx, uint64_t lo,
    uint64_t hi)
{
	struct glc_top *t = glc_top(f);
	struct glc_blk *blk;
	uint32_t n = glc_top_n(t), i, b, j, bn;
	uint64_t k, next;
	int last = indx + 1 == NUM_ENT(h) && hi == UINT64_MAX;

	if (!glc_start(dbp, h, indx, lo, hi, &k) ||
	    (!last && !glc_start(dbp, h, indx + 1, lo, hi, &next)))
		return (1);	/* can't be cached */
	if ((i = glc_first_above(t->lo, n, k)) == 0 ||
	    (b = ATOMIC_LOAD32(t->blk[i - 1])) == GLC_NONE ||
	    (blk = glc_blk(f, b)) == NULL)
		return (0);
	bn = glc_blk_n(f, blk);
	if ((j = glc_first_above(glc_blk_lo(blk), bn, k)) == 0 ||
	    ATOMIC_LOAD64(glc_blk_lo(blk)[j - 1]) != k ||
	    ATOMIC_LOAD32(glc_blk_pgno(f, blk)[j - 1]) !=
	    GET_BINTERNAL(dbp, h, indx)->pgno)
		return (0);
	if (last)
		return (j == bn && i == n);
	if (j < bn)	/* and no later parent starts inside the child */
		return (ATOMIC_LOAD64(glc_blk_lo(blk)[j]) == next &&
		    (i == n || ATOMIC_LOAD64(t->lo[i]) >= next));
	return (i < n && ATOMIC_LOAD64(t->lo[i]) == next);
}

/*
 * Whether a cached parent routes some of [lo, hi]: a top entry with a block
 * that starts in it, or the one before, which covers lo (a parent that split
 * still routes the new right half). Without the mutex.
 */
static int
glc_range_cached(struct glc_file *f, uint64_t lo, uint64_t hi)
{
	struct glc_top *t = glc_top(f);
	uint32_t n = glc_top_n(t), i, b;

	i = glc_first_above(t->lo, n, lo);
	if (i > 0)
		i--;
	for (b = glc_first_above(t->lo, n, hi); i < b; i++)
		if (ATOMIC_LOAD32(t->blk[i]) != GLC_NONE)
			return (1);
	return (0);
}

/*
 * Move cnt top entries of t from src to dst (ranges may overlap), one atomic
 * store per element, as lock-free readers may be searching t.
 */
static void
glc_move(struct glc_top *t, uint32_t dst, uint32_t src, uint32_t cnt)
{
	uint32_t i;

	if (dst > src) {
		for (i = cnt; i-- > 0;) {
			ATOMIC_STORE64_REL(t->lo[dst + i], t->lo[src + i]);
			ATOMIC_STORE32_REL(t->blk[dst + i], t->blk[src + i]);
		}
	} else if (dst < src) {
		for (i = 0; i < cnt; i++) {
			ATOMIC_STORE64_REL(t->lo[dst + i], t->lo[src + i]);
			ATOMIC_STORE32_REL(t->blk[dst + i], t->blk[src + i]);
		}
	}
}

/* Put block b on f's free list. */
static void
glc_blk_put(struct glc_file *f, uint32_t b)
{
	struct glc_blk *blk = glc_blk(f, b);

	blk->next = f->free;
	f->free = b;
}

/*
 * Free the blocks of top entries [a, b) of t and mark them not cached, so no
 * entry keeps pointing at a free block.
 */
static void
glc_release_range(struct glc_file *f, struct glc_top *t, uint32_t a,
    uint32_t b)
{
	uint32_t i;

	for (i = a; i < b; i++) {
		if (t->blk[i] != GLC_NONE) {
			glc_blk_put(f, t->blk[i]);
			ATOMIC_STORE32_REL(t->blk[i], GLC_NONE);
		}
	}
}

/*
 * Drop redundant GLC_NONE entries from t's first n: one that follows another
 * GLC_NONE entry, or comes first. Returns the new count.
 */
static uint32_t
glc_compact(struct glc_top *t, uint32_t n)
{
	uint32_t i, w = 0;

	for (i = 0; i < n; i++) {
		if (t->blk[i] == GLC_NONE && (w == 0 || t->blk[w - 1] == GLC_NONE))
			continue;
		if (w != i) {
			ATOMIC_STORE64_REL(t->lo[w], t->lo[i]);
			ATOMIC_STORE32_REL(t->blk[w], t->blk[i]);
		}
		w++;
	}
	XCHANGE32(t->n, w);
	return (w);
}

/*
 * A new chunk for f, as big as the budget and genid_leaf_cache_slots allow
 * up to 2^c blocks, growing the top array to keep room for every block plus
 * a GLC_NONE entry each (at most one between two cached parents once
 * compacted), so compacting always makes room. t holds n entries. A replaced
 * top array stays allocated, so the new one is reserved whole. A chunk of
 * less than a quarter of 2^c blocks is refused: each chunk takes one of
 * GLC_CHUNKS places for good, so small ones would use them up. Returns 1 if
 * it added one, 0 if none fits, -1 if allocating one failed.
 */
static int
glc_grow(DB *dbp, struct glc_file *f, struct glc_top *t, uint32_t n)
{
	struct glc_top *nt;
	uint32_t c, cnt, least;
	uint64_t tcap = t->cap, want = 0;
	void *chunk;

	for (c = 0; c < GLC_CHUNKS && f->chunk[c] != 0; c++)
		;
	if (c == GLC_CHUNKS)
		return (0);
	least = c < 2 ? 1 : 1u << (c - 2);
	for (cnt = 1u << c; cnt >= least; cnt /= 2) {
		if (gbl_genid_leaf_cache_slots > 0 &&
		    (uint64_t)(f->nblk + cnt) * f->bc >
		    (uint64_t)gbl_genid_leaf_cache_slots)
			continue;
		for (tcap = t->cap; tcap < 2 * ((uint64_t)f->nblk + cnt) + 4;)
			tcap *= 2;
		if (tcap > UINT32_MAX)
			continue;
		want = (uint64_t)cnt * f->bc + (tcap == t->cap ? 0 : tcap);
		if (glc_reserve(dbp, f, want))
			break;
	}
	if (cnt < least) {
		ATOMIC_ADD64(glc_nobudget, 1);
		return (0);
	}
	chunk = glc_calloc((size_t)cnt * f->blksz);
	nt = tcap == t->cap ? t : glc_top_alloc((uint32_t)tcap);
	if (chunk == NULL || nt == NULL) {
		if (chunk != NULL)
			comdb2_free(chunk);
		if (nt != NULL && nt != t)
			comdb2_free(nt);
		glc_unreserve(f, want);
		return (-1);
	}
	if (nt != t) {
		/* nt isn't published yet: plain copies. */
		memcpy(nt->lo, t->lo, n * sizeof(uint64_t));
		memcpy(nt->blk, t->blk, n * sizeof(uint32_t));
		nt->n = n;
		nt->old = t;
		XCHANGE64(f->top, (uint64_t)(uintptr_t)nt);
	}
	XCHANGE64(f->chunk[c], (uint64_t)(uintptr_t)chunk);
	f->nblk += cnt;
	f->next = (1u << c) - 1;
	f->end = f->next + cnt;
	return (1);
}

/*
 * A free block for f, under its mutex: from the free list, a new chunk, or
 * by evicting a random cached parent of t (n entries). Returns GLC_NONE if
 * there is none. t may be replaced by a bigger copy; reread it.
 */
static uint32_t
glc_blk_get(DB *dbp, struct glc_file *f, struct glc_top *t, uint32_t n)
{
	uint32_t i, x, blk;
	uint64_t room;
	int grew;

	if (f->free != GLC_NONE) {
		blk = f->free;
		f->free = glc_blk(f, blk)->next;
		return (blk);
	}
	if (f->next < f->end)
		return (f->next++);
	/*
	 * After a grow that didn't fit, retry only once there is more room;
	 * after a failed allocation, on the next new parent.
	 */
	room = glc_room(dbp->dbenv);
	if (!f->nogrow || room > f->room) {
		if ((grew = glc_grow(dbp, f, t, n)) > 0) {
			f->nogrow = 0;
			return (f->next++);
		}
		f->room = grew < 0 ? 0 : room;
		f->nogrow = 1;
	}

	/* Full: evict a random cached parent. */
	if (n == 0)
		return (GLC_NONE);
	x = glc_random() % n;
	for (i = 0; i < n; i++, x = x + 1 < n ? x + 1 : 0) {
		if ((blk = t->blk[x]) == GLC_NONE)
			continue;
		ATOMIC_STORE32_REL(t->blk[x], GLC_NONE);
		glc_count(GLC_EVICT);
		return (blk);
	}
	return (GLC_NONE);
}

void
glc_merge(DB *dbp, PAGE *h, uint32_t indx, uint64_t lo, uint64_t hi)
{
	struct glc_file *f;
	struct glc_top *t;
	struct glc_blk *blk;
	uint32_t a, b, i, n, cnt = NUM_ENT(h), len, nb, *pg;
	uint64_t k, *klo;
	int end;

	if (lo > hi || (f = glc_file_get(dbp)) == NULL || cnt > f->bc)
		return;
	if (glc_current(dbp, f, h, indx, lo, hi))
		return;
	/*
	 * A full file takes a new parent that must evict another on only one
	 * miss in 16, so random lookups over more leaves than it can hold don't
	 * rewrite it on every miss. Refreshing a range a cached parent routes
	 * is never held back.
	 */
	if (ATOMIC_LOAD32(f->full) && !glc_range_cached(f, lo, hi) &&
	    (glc_random() & 15) != 0)
		return;
	if (pthread_mutex_trylock(&f->lk) != 0)
		return;
	for (i = 1; i < cnt; i++)
		if (!glc_start(dbp, h, i, lo, hi, &k))
			goto out;

	/*
	 * Replace the top entries starting in [lo, hi] with one for h, followed
	 * by a GLC_NONE entry at hi + 1 unless an entry already starts there.
	 * Their blocks are freed first, so h may reuse one of them.
	 */
	t = glc_top(f);
	n = t->n;
	a = lo == 0 ? 0 : glc_first_above(t->lo, n, lo - 1);
	b = glc_first_above(t->lo, n, hi);
	glc_release_range(f, t, a, b);
	if ((nb = glc_blk_get(dbp, f, t, n)) == GLC_NONE)
		goto out;
	t = glc_top(f);		/* may have grown; same entries */
	end = hi != UINT64_MAX && (b == n || t->lo[b] != hi + 1);
	len = 1 + end;
	if (n - (b - a) + len > t->cap) {
		n = glc_compact(t, n);
		a = lo == 0 ? 0 : glc_first_above(t->lo, n, lo - 1);
		b = glc_first_above(t->lo, n, hi);
		end = hi != UINT64_MAX && (b == n || t->lo[b] != hi + 1);
		len = 1 + end;
		if (n - (b - a) + len > t->cap) {
			glc_blk_put(f, nb);
			goto out;
		}
	}

	/* Fill the block, then point the top entry at it. */
	blk = glc_blk(f, nb);
	klo = glc_blk_lo(blk);
	pg = glc_blk_pgno(f, blk);
	for (i = 0; i < cnt; i++) {
		(void)glc_start(dbp, h, i, lo, hi, &k);
		ATOMIC_STORE64_REL(klo[i], k);
		ATOMIC_STORE32_REL(pg[i], GET_BINTERNAL(dbp, h, i)->pgno);
	}
	ATOMIC_STORE32_REL(blk->n, cnt);
	glc_move(t, a + len, b, n - b);
	ATOMIC_STORE64_REL(t->lo[a], lo);
	ATOMIC_STORE32_REL(t->blk[a], nb);
	if (end) {
		ATOMIC_STORE64_REL(t->lo[a + 1], hi + 1);
		ATOMIC_STORE32_REL(t->blk[a + 1], GLC_NONE);
	}
	XCHANGE32(t->n, a + len + (n - b));
	glc_count(GLC_MERGE);
out:
	/* Whether the next new parent must evict, for the unlocked gate. */
	ATOMIC_STORE32_REL(f->full, f->free == GLC_NONE && f->next >= f->end &&
	    f->nogrow);
	pthread_mutex_unlock(&f->lk);
}

void
glc_print_stats(void)
{
	static const char *names[GLC_NCOUNTERS] = {
		"lookups", "misses", "direct", "fallbacks", "merges", "evictions"
	};
	uint64_t used = ATOMIC_LOAD64(glc_used);
	uint64_t budget = gbl_genid_leaf_cache_mb > 0 ?
	    (uint64_t)gbl_genid_leaf_cache_mb * 1048576 /
	    (sizeof(uint64_t) + sizeof(uint32_t)) :
	    ATOMIC_LOAD64(glc_budget_seen);
	size_t esz = sizeof(uint64_t) + sizeof(uint32_t);
	int i;

	logmsg(LOGMSG_USER, "genid_leaf_cache: %s, %llu entries (%llu KB) "
	    "allocated\n", gbl_genid_leaf_cache ? "on" : "off",
	    (unsigned long long)used, (unsigned long long)used * esz / 1024);
	/* The pool's share as of the last reservation (0 before any). */
	logmsg(LOGMSG_USER, "  %-10s %llu entries (%llu KB)\n", "budget",
	    (unsigned long long)budget, (unsigned long long)budget * esz / 1024);
	logmsg(LOGMSG_USER, "  %-10s %llu\n", "nobudget",
	    (unsigned long long)ATOMIC_LOAD64(glc_nobudget));
	for (i = 0; i < GLC_NCOUNTERS; i++)
		logmsg(LOGMSG_USER, "  %-10s %llu\n", names[i],
		    (unsigned long long)ATOMIC_LOAD64(glc_total[i]));
}
