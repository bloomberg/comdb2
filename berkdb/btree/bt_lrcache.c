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

#include <fcntl.h>
#include <pthread.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/resource.h>
#include <time.h>
#include <unistd.h>

#include <comdb2_atomic.h>
#include <logmsg.h>

int gbl_leaf_range_cache = 1;
int gbl_leaf_range_cache_slots = 0;
int gbl_leaf_range_cache_mb = 0;
int gbl_leaf_range_cache_test_delay_us = 0;
int gbl_leaf_range_cache_test_full64 = 0;

__thread uint64_t lrc_cnt[LRC_NCOUNTERS];	/* this thread's counts */
static uint64_t lrc_total[LRC_NCOUNTERS];	/* all threads', see lrc_flush */
static uint64_t lrc_used;	/* budget units reserved by all files */
static uint64_t lrc_pool_bytes;	/* the buffer pool's configured size */
static uint64_t lrc_as_limit;	/* RLIMIT_AS in bytes, 0 if none */
static uint64_t lrc_vm_bytes;	/* VmSize when last read */
static uint64_t lrc_vm_time;	/* when lrc_vm_bytes was read */
static uint64_t lrc_nblk[2];	/* blocks of all files, by encoding */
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
 * A block holds as many children as its class: the most a parent holds when
 * every separator is a whole genid (8 bytes, which is almost always the case,
 * as BDB shortens a separator only when that saves aligned space), or, for
 * the few parents with shorter separators, the most any parent holds. When
 * the starts of a parent's children fit, the block stores them as 32-bit
 * offsets from the first, shifted right by the low bits they all share (a
 * genid48's low 16 bits are its stripe, the same in a whole file); otherwise
 * as full 64-bit keys. Capacity, encoding and class are fixed for the
 * allocation, so a reader of a block being reused never reads past it; base
 * and shift are rewritten with the starts, and a reader racing a refill finds
 * at worst a wrong page. With 4 KB pages a block of 32-bit offsets takes
 * about 8.5 bytes per leaf.
 *
 * All files together hold at most leaf_range_cache_mb of memory, counted in
 * 12-byte units (lrc_units: each allocation's size and the allocator's cost
 * for it). It is allocated on top of the buffer pool: an entry is worth
 * having even when its leaf is not in the pool, as it saves the walk through
 * the internal pages. To cache every leaf of a table, the budget needs about
 * 8.5 bytes per 4 KB data page of all its stripes, about 0.21% of their size.
 *
 * By default (leaf_range_cache_mb 0) the budget is 1/64 of the pool, enough
 * to cache every leaf the pool can hold when a few dozen of each parent's
 * children are in it, but at most 1/8 of the address space the process may
 * use beyond the pool (RLIMIT_AS).
 * Also, no file takes a new block while the process is within a quarter of
 * that space, at least 1 GB, of its limit (lrc_lowmem); files then reuse
 * their blocks.
 */
#define LRC_NONE 0		/* top entry: no block, not cached */

struct lrc_top {
	uint32_t cap;		/* entries allocated */
	uint32_t n;		/* entries in use; readers clamp it to cap */
	uint64_t *lo;		/* parent start keys, ascending */
	uint64_t *blk;		/* the parent's struct lrc_blk *, or LRC_NONE */
	struct lrc_top *old;	/* replaced copies, freed with the handle */
};

struct lrc_blk {
	uint32_t n;		/* children */
	uint32_t meta;		/* cap | enc << 16 | class << 24: fixed */
	struct lrc_blk *next;	/* free list link, under the file's mutex */
	struct lrc_blk *all;	/* every block of the file, freed with it */
	/*
	 * followed by, for LRC_FULL64, uint64_t lo[cap] (ascending), and for
	 * LRC_D32, struct lrc_d32 (start = base + (d << shift)); then
	 * uint32_t pgno[cap]
	 */
};

#define LRC_FULL64 0		/* encodings */
#define LRC_D32 1
#define LRC_NENC 2
#define LRC_NCLS 2		/* classes: 8-byte separators, any separators */

struct lrc_d32 {
	uint64_t base;		/* the first child's start */
	uint32_t shift;		/* low bits every offset has zero */
	uint32_t d[];		/* (start - base) >> shift, ascending */
};

struct lrc_file {
	pthread_mutex_t lk;	/* serialises updates */
	uint32_t bc;		/* the most children a parent has */
	uint32_t nblk;		/* blocks allocated */
	uint32_t full;		/* a new parent must evict (read without lk) */
	uint32_t nogrow;	/* the last new block didn't fit the budget */
	uint64_t room;		/* budget left when it last didn't fit */
	uint64_t nslots;	/* children all blocks can hold */
	uint32_t ncls;		/* capacity classes */
	uint32_t cap[LRC_NCLS];	/* children per class, ascending, last = bc */
	uint32_t units[LRC_NCLS][LRC_NENC];	/* budget units per block */
	struct lrc_blk *free[LRC_NCLS][LRC_NENC];	/* free lists */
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

/* Budget units a top array of cap entries takes. */
static inline uint64_t
lrc_top_units(uint64_t cap)
{
	return (lrc_units(sizeof(struct lrc_top) +
	    cap * (sizeof(uint64_t) + sizeof(uint64_t))));
}

/*
 * The first 8 bytes of a key as a big-endian number, zero-padded, so that
 * numbers sort like the keys (genids compare with memcmp).
 */
uint64_t
lrc_key(const void *key, uint32_t len)
{
	const uint8_t *b = key;
	uint64_t v = 0;
	uint32_t i;

	for (i = 0; i < 8; i++)
		v = (v << 8) | (i < len ? b[i] : 0);
	return (v);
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

/* Trailing zero bits of v, which isn't 0; Sun Studio has no builtin. */
static inline uint32_t
lrc_ctz64(uint64_t v)
{
#if defined(__GNUC__) || defined(__clang__)
	return ((uint32_t)__builtin_ctzll(v));
#else
	uint32_t n = 0;

	for (; (v & 1) == 0; v >>= 1)
		n++;
	return (n);
#endif
}

/* A block's fixed layout: capacity, encoding, class. */
static inline uint32_t
lrc_blk_cap(struct lrc_blk *k)
{
	return (ATOMIC_LOAD32(k->meta) & 0xffff);
}

static inline uint32_t
lrc_blk_enc(struct lrc_blk *k)
{
	return ((ATOMIC_LOAD32(k->meta) >> 16) & 0xff);
}

static inline uint32_t
lrc_blk_cls(struct lrc_blk *k)
{
	return (ATOMIC_LOAD32(k->meta) >> 24);
}

/* A block's start keys follow its header, and its page numbers them. */
static inline uint64_t *
lrc_blk_lo(struct lrc_blk *k)
{
	return ((uint64_t *)(k + 1));
}

static inline struct lrc_d32 *
lrc_blk_d32(struct lrc_blk *k)
{
	return ((struct lrc_d32 *)(k + 1));
}

static inline uint32_t *
lrc_blk_pgno(struct lrc_blk *k)
{
	uint32_t cap = lrc_blk_cap(k);

	if (lrc_blk_enc(k) == LRC_D32)
		return (lrc_blk_d32(k)->d + cap);
	return ((uint32_t *)(lrc_blk_lo(k) + cap));
}

/* Bytes of a block of cap children in encoding enc. */
static inline uint32_t
lrc_blk_bytes(uint32_t cap, uint32_t enc)
{
	size_t sz = sizeof(struct lrc_blk) + (enc == LRC_D32 ?
	    sizeof(struct lrc_d32) + cap * (2 * sizeof(uint32_t)) :
	    cap * (sizeof(uint64_t) + sizeof(uint32_t)));

	return ((uint32_t)((sz + 7) & ~(size_t)7));
}

/* Children in use, clamped: a reader may race a refill of the block. */
static inline uint32_t
lrc_blk_n(struct lrc_file *f, struct lrc_blk *k)
{
	uint32_t cap = lrc_blk_cap(k);
	uint32_t n = ATOMIC_LOAD32(k->n);

	return (n > cap ? cap : n);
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

/* Address space the process may use beyond the pool; 0 if not limited. */
static uint64_t
lrc_as_room(void)
{
	uint64_t as = ATOMIC_LOAD64(lrc_as_limit);
	uint64_t pool = ATOMIC_LOAD64(lrc_pool_bytes);

	if (as == 0)
		return (0);
	return (as > pool ? as - pool : 1);
}

/*
 * Budget units all files may reserve together: leaf_range_cache_mb if above
 * 0; if 0, 1/64 of the buffer pool, but at most 1/8 of the address space
 * beyond it; below 0, no limit. Computed on each use, as the setting can
 * change at run time. *src, if not NULL, says which applied.
 */
static uint64_t
lrc_budget_src(const char **src)
{
	int mb = gbl_leaf_range_cache_mb;
	uint64_t b, room;

	if (mb > 0) {
		if (src)
			*src = "absolute";
		return ((uint64_t)mb * 1048576 /
		    (sizeof(uint64_t) + sizeof(uint32_t)));
	}
	if (mb < 0) {
		if (src)
			*src = "unlimited";
		return (UINT64_MAX);
	}
	if (src)
		*src = "auto";
	b = ATOMIC_LOAD64(lrc_pool_bytes) / 64;
	if ((room = lrc_as_room()) != 0 && room / 8 < b)
		b = room / 8;
	return (b / (sizeof(uint64_t) + sizeof(uint32_t)));
}

/*
 * The process's virtual size (what RLIMIT_AS limits), read from /proc by one
 * thread at most once a second; others meanwhile get the last value read. 0
 * if it can't be read.
 */
static uint64_t
lrc_vm_size(void)
{
	uint64_t now = (uint64_t)time(NULL);
	uint64_t vm = ATOMIC_LOAD64(lrc_vm_bytes);
#ifdef __linux__
	uint64_t last = ATOMIC_LOAD64(lrc_vm_time);
	char buf[64];
	unsigned long long pages;
	ssize_t len;
	int fd;

	if (last == now || !CAS64(lrc_vm_time, last, now))
		return (vm);
	vm = 0;
	if ((fd = open("/proc/self/statm", O_RDONLY | O_CLOEXEC)) >= 0) {
		if ((len = read(fd, buf, sizeof(buf) - 1)) > 0) {
			buf[len] = '\0';
			if (sscanf(buf, "%llu", &pages) == 1)
				vm = (uint64_t)pages * (uint64_t)sysconf(_SC_PAGESIZE);
		}
		close(fd);
	}
	ATOMIC_STORE64_REL(lrc_vm_bytes, vm);
#endif
	(void)now;
	return (vm);
}

/*
 * Whether the process is within a quarter of the address space beyond the
 * pool, at least 1 GB, of RLIMIT_AS: then no file takes a new block. Not
 * without a limit, or where the virtual size can't be read.
 */
static int
lrc_lowmem(void)
{
	uint64_t room, keep, vm;
	uint64_t as = ATOMIC_LOAD64(lrc_as_limit);

	if ((room = lrc_as_room()) == 0 || (vm = lrc_vm_size()) == 0)
		return (0);
	keep = room / 4 > 1073741824 ? room / 4 : 1073741824;
	return (vm >= as || as - vm < keep);
}

static uint64_t
lrc_budget(void)
{
	return (lrc_budget_src(NULL));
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

/* A top array of cap entries (already reserved), or NULL. */
static struct lrc_top *
lrc_top_alloc(uint32_t cap)
{
	struct lrc_top *t;

	if ((t = lrc_calloc(sizeof(*t) +
	    (size_t)cap * (sizeof(uint64_t) + sizeof(uint64_t)))) == NULL)
		return (NULL);
	t->cap = cap;
	t->lo = (uint64_t *)(t + 1);
	t->blk = t->lo + cap;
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
	uint32_t cap = 64, bc8, i, e;

	if ((f = lrc_file(dbp)) != NULL)
		return (f);
	if (ATOMIC_LOAD64(lrc_pool_bytes) == 0) {
		struct rlimit rl;

		if (getrlimit(RLIMIT_AS, &rl) == 0 &&
		    rl.rlim_cur != RLIM_INFINITY)
			ATOMIC_STORE64_REL(lrc_as_limit, (uint64_t)rl.rlim_cur);
		ATOMIC_STORE64_REL(lrc_pool_bytes,
		    (uint64_t)dbp->dbenv->mp_gbytes * 1073741824 +
		    dbp->dbenv->mp_bytes);
	}
	if (lrc_lowmem()) {
		lrc_count(LRC_LOWMEM);
		return (NULL);
	}
	units = lrc_top_units(cap) + lrc_units(sizeof(*f));
	if (!lrc_reserve(dbp, NULL, units)) {
		lrc_count(LRC_NOBUDGET);
		return (NULL);
	}
	if ((f = lrc_calloc(sizeof(*f))) == NULL ||
	    (t = lrc_top_alloc(cap)) == NULL) {
		if (f != NULL)
			comdb2_free(f);
		ATOMIC_ADD64(lrc_used, -units);
		return (NULL);
	}
	pthread_mutex_init(&f->lk, NULL);
	/*
	 * The most children a parent page holds: every separator 1 byte; and
	 * when every separator is 8 bytes.
	 */
	f->bc = (dbp->pgsize - SIZEOF_PAGE) / BINTERNAL_PSIZE(1) + 1;
	bc8 = (dbp->pgsize - SIZEOF_PAGE) / BINTERNAL_PSIZE(GENID_SIZE) + 1;
	if (bc8 < f->bc)
		f->cap[f->ncls++] = bc8;
	f->cap[f->ncls++] = f->bc;
	for (i = 0; i < f->ncls; i++)
		for (e = 0; e < LRC_NENC; e++)
			f->units[i][e] = lrc_units(lrc_blk_bytes(f->cap[i], e));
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
		ATOMIC_ADD64(lrc_nblk[lrc_blk_enc(blk)], -1);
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
 * Index of the first of lo's first n entries that is > k, so the entry
 * covering k is the one before it. A writer may move entries meanwhile: the
 * result is then just a wrong hint, never outside [0, n].
 */
static uint32_t
lrc_first_above(uint64_t *lo, uint32_t n, uint64_t k)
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

/* Start of child j of blk. */
static inline uint64_t
lrc_blk_key(struct lrc_blk *k, uint32_t j)
{
	struct lrc_d32 *d;

	if (lrc_blk_enc(k) != LRC_D32)
		return (ATOMIC_LOAD64(lrc_blk_lo(k)[j]));
	d = lrc_blk_d32(k);
	return (ATOMIC_LOAD64(d->base) +
	    ((uint64_t)ATOMIC_LOAD32(d->d[j]) << (ATOMIC_LOAD32(d->shift) & 63)));
}

/*
 * lrc_first_above over a block's first n children. For offsets: start =
 * base + (d << shift) <= k exactly when d <= (k - base) >> shift, as the
 * offsets' low shift bits are zero.
 */
static uint32_t
lrc_blk_first_above(struct lrc_blk *k, uint32_t n, uint64_t key)
{
	struct lrc_d32 *d;
	uint64_t base, x;
	uint32_t l = 0, h = n, mid;

	if (lrc_blk_enc(k) != LRC_D32)
		return (lrc_first_above(lrc_blk_lo(k), n, key));
	d = lrc_blk_d32(k);
	if (key < (base = ATOMIC_LOAD64(d->base)))
		return (0);
	if ((x = (key - base) >> (ATOMIC_LOAD32(d->shift) & 63)) > UINT32_MAX)
		return (n);
	while (l < h) {
		mid = l + (h - l) / 2;
		if (ATOMIC_LOAD32(d->d[mid]) <= (uint32_t)x)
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
lrc_locate(struct lrc_file *f, uint64_t k, struct lrc_blk **kp, uint32_t *jp)
{
	struct lrc_top *t = lrc_top(f);
	struct lrc_blk *blk;
	uint32_t i, j;

	if ((i = lrc_first_above(t->lo, lrc_top_n(t), k)) == 0 ||
	    (blk = lrc_top_blk(t, i - 1)) == NULL ||
	    (j = lrc_blk_first_above(blk, lrc_blk_n(f, blk), k)) == 0)
		return (0);
	*kp = blk;
	*jp = j - 1;
	return (1);
}

int
lrc_find(DB *dbp, const void *key, uint32_t *pgno)
{
	struct lrc_file *f;
	struct lrc_blk *blk;
	uint32_t j;

	/* Counters reach the totals every 64 lookups of a thread. */
	if (++lrc_cnt[LRC_LOOKUP] >= 64)
		lrc_flush();
	/* A page number of 0 is an entry lrc_drop cleared. */
	if ((f = lrc_file(dbp)) != NULL && lrc_locate(f, lrc_key(key, 8),
	    &blk, &j) && (*pgno = ATOMIC_LOAD32(lrc_blk_pgno(blk)[j])) != 0)
		return (1);
	lrc_count(LRC_MISS);
	return (0);
}

void
lrc_drop(DB *dbp, const void *key, uint32_t pgno)
{
	struct lrc_file *f = lrc_file(dbp);
	struct lrc_blk *blk;
	uint32_t j, none = 0;

	/* Only if it still holds pgno: a merge may have just refilled it. */
	if (f != NULL && lrc_locate(f, lrc_key(key, 8), &blk, &j))
		(void)CAS32(lrc_blk_pgno(blk)[j], pgno, none);
}

/*
 * Start key of child i of parent page h, which routes [lo, hi]: item 0's
 * key is not used, and past the last child is hi + 1. Returns 0 if it can't
 * be expressed.
 */
static int
lrc_start(DB *dbp, PAGE *h, uint32_t i, uint64_t lo, uint64_t hi, uint64_t *k)
{
	BINTERNAL *bi;

	if (i == 0)
		*k = lo;
	else if (i == NUM_ENT(h))
		*k = hi + 1;
	else if (B_TYPE(bi = GET_BINTERNAL(dbp, h, i)) == B_KEYDATA &&
	    bi->len <= GENID_SIZE)
		*k = lrc_key(bi->data, bi->len);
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
lrc_current(DB *dbp, struct lrc_file *f, PAGE *h, uint32_t indx, uint64_t lo,
    uint64_t hi)
{
	struct lrc_top *t = lrc_top(f);
	struct lrc_blk *blk;
	uint32_t n = lrc_top_n(t), i, j, bn;
	uint64_t k, next;
	int last = indx + 1 == NUM_ENT(h) && hi == UINT64_MAX;

	if (!lrc_start(dbp, h, indx, lo, hi, &k) ||
	    (!last && !lrc_start(dbp, h, indx + 1, lo, hi, &next)))
		return (1);	/* can't be cached */
	if ((i = lrc_first_above(t->lo, n, k)) == 0 ||
	    (blk = lrc_top_blk(t, i - 1)) == NULL)
		return (0);
	bn = lrc_blk_n(f, blk);
	if ((j = lrc_blk_first_above(blk, bn, k)) == 0 ||
	    lrc_blk_key(blk, j - 1) != k ||
	    ATOMIC_LOAD32(lrc_blk_pgno(blk)[j - 1]) !=
	    GET_BINTERNAL(dbp, h, indx)->pgno)
		return (0);
	if (last)
		return (j == bn && i == n);
	if (j < bn)	/* and no later parent starts inside the child */
		return (lrc_blk_key(blk, j) == next &&
		    (i == n || ATOMIC_LOAD64(t->lo[i]) >= next));
	return (i < n && ATOMIC_LOAD64(t->lo[i]) == next);
}

/*
 * Whether a cached parent routes some of [lo, hi]: a top entry with a block
 * that starts in it, or the one before, which covers lo (a parent that split
 * still routes the new right half). Without the mutex.
 */
static int
lrc_range_cached(struct lrc_file *f, uint64_t lo, uint64_t hi)
{
	struct lrc_top *t = lrc_top(f);
	uint32_t n = lrc_top_n(t), i, b;

	i = lrc_first_above(t->lo, n, lo);
	if (i > 0)
		i--;
	for (b = lrc_first_above(t->lo, n, hi); i < b; i++)
		if (ATOMIC_LOAD64(t->blk[i]) != LRC_NONE)
			return (1);
	return (0);
}

/*
 * Move cnt top entries of t from src to dst (ranges may overlap), one atomic
 * store per element, as lock-free readers may be searching t.
 */
static void
lrc_move(struct lrc_top *t, uint32_t dst, uint32_t src, uint32_t cnt)
{
	uint32_t i;

	if (dst > src) {
		for (i = cnt; i-- > 0;) {
			ATOMIC_STORE64_REL(t->lo[dst + i], t->lo[src + i]);
			ATOMIC_STORE64_REL(t->blk[dst + i], t->blk[src + i]);
		}
	} else if (dst < src) {
		for (i = 0; i < cnt; i++) {
			ATOMIC_STORE64_REL(t->lo[dst + i], t->lo[src + i]);
			ATOMIC_STORE64_REL(t->blk[dst + i], t->blk[src + i]);
		}
	}
}

/*
 * Put blk on f's free list, under its mutex. It stays allocated: a reader
 * that loaded its address before it was unpublished may still search it.
 */
static void
lrc_blk_put(struct lrc_file *f, struct lrc_blk *blk)
{
	struct lrc_blk **l = &f->free[lrc_blk_cls(blk)][lrc_blk_enc(blk)];

	blk->next = *l;
	*l = blk;
}

/* Whether f has a free block of any class. */
static int
lrc_any_free(struct lrc_file *f)
{
	uint32_t c, e;

	for (c = 0; c < f->ncls; c++)
		for (e = 0; e < LRC_NENC; e++)
			if (f->free[c][e] != NULL)
				return (1);
	return (0);
}

/* Pop the free list of class c, encoding e, if not empty. */
static struct lrc_blk *
lrc_blk_pop(struct lrc_file *f, uint32_t c, uint32_t e)
{
	struct lrc_blk *blk = f->free[c][e];

	if (blk != NULL)
		f->free[c][e] = blk->next;
	return (blk);
}

/* Whether blk can hold a parent of cnt children wanting encoding enc. */
static inline int
lrc_blk_fits(struct lrc_blk *blk, uint32_t cnt, uint32_t enc)
{
	return (lrc_blk_cap(blk) >= cnt &&
	    (lrc_blk_enc(blk) == LRC_FULL64 || enc == LRC_D32));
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
lrc_compact(struct lrc_top *t, uint32_t n)
{
	uint32_t i, w = 0;

	for (i = 0; i < n; i++) {
		if (t->blk[i] == LRC_NONE && (w == 0 || t->blk[w - 1] == LRC_NONE))
			continue;
		if (w != i) {
			ATOMIC_STORE64_REL(t->lo[w], t->lo[i]);
			ATOMIC_STORE64_REL(t->blk[w], t->blk[i]);
		}
		w++;
	}
	XCHANGE32(t->n, w);
	return (w);
}

/*
 * A new block for f, if the budget and leaf_range_cache_slots allow one,
 * growing the top array first if it must, to keep room for every block plus a
 * LRC_NONE entry each (at most one between two cached parents once
 * compacted), so compacting always makes room. t holds n entries. A replaced
 * top array stays allocated, so the new one is reserved whole. Returns 1 with
 * the block in *bp, 0 if it doesn't fit, -1 if allocating failed or the
 * process is near its memory limit (try again on the next new parent).
 */
static int
lrc_blk_new(DB *dbp, struct lrc_file *f, struct lrc_top *t, uint32_t n,
    uint32_t cls, uint32_t enc, struct lrc_blk **bp)
{
	struct lrc_top *nt;
	struct lrc_blk *blk;
	uint64_t tcap, want;

	if (gbl_leaf_range_cache_slots > 0 &&
	    f->nslots + f->cap[cls] > (uint64_t)gbl_leaf_range_cache_slots)
		return (0);
	if (lrc_lowmem()) {
		lrc_count(LRC_LOWMEM);
		return (-1);
	}
	for (tcap = t->cap; tcap < 2 * ((uint64_t)f->nblk + 1) + 4;)
		tcap *= 2;
	if (tcap > UINT32_MAX)
		return (0);
	want = f->units[cls][enc] + (tcap == t->cap ? 0 : lrc_top_units(tcap));
	if (!lrc_reserve(dbp, f, want)) {
		lrc_count(LRC_NOBUDGET);
		return (0);
	}
	blk = lrc_calloc(lrc_blk_bytes(f->cap[cls], enc));
	nt = tcap == t->cap ? t : lrc_top_alloc((uint32_t)tcap);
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
		memcpy(nt->lo, t->lo, n * sizeof(uint64_t));
		memcpy(nt->blk, t->blk, n * sizeof(uint64_t));
		nt->n = n;
		nt->old = t;
		XCHANGE64(f->top, (uint64_t)(uintptr_t)nt);
	}
	/* Unpublished until lrc_merge fills it; freed only by lrc_free. */
	ATOMIC_STORE32_REL(blk->meta, f->cap[cls] | enc << 16 | cls << 24);
	blk->all = f->all;
	f->all = blk;
	f->nblk++;
	f->nslots += f->cap[cls];
	ATOMIC_ADD64(lrc_nblk[enc], 1);
	*bp = blk;
	return (1);
}

/*
 * A free block for f, under its mutex: from the free list, a new one, or by
 * evicting a random cached parent of t (n entries). Returns NULL if there is
 * none. t may be replaced by a bigger copy; reread it.
 */
static struct lrc_blk *
lrc_blk_get(DB *dbp, struct lrc_file *f, struct lrc_top *t, uint32_t n,
    uint32_t cnt, uint32_t cls, uint32_t enc)
{
	struct lrc_blk *blk;
	uint64_t room;
	uint32_t i, x, c;
	int got, e;

	if ((blk = lrc_blk_pop(f, cls, enc)) != NULL)
		return (blk);
	/*
	 * After a new block that didn't fit, retry only once there is more
	 * room; after a failed allocation, on the next new parent.
	 */
	room = lrc_room();
	if (!f->nogrow || room > f->room) {
		if ((got = lrc_blk_new(dbp, f, t, n, cls, enc, &blk)) > 0) {
			f->nogrow = 0;
			return (blk);
		}
		/* The room left now: others may have taken some since. */
		f->room = got < 0 ? 0 : lrc_room();
		f->nogrow = 1;
	}

	/* A free block of a bigger class, or full 64-bit for offsets. */
	for (c = cls; c < f->ncls; c++)
		for (e = (int)enc; e >= 0; e--)
			if ((blk = lrc_blk_pop(f, c, e)) != NULL)
				return (blk);

	/*
	 * Full: evict a random cached parent whose block fits. Unpublishing
	 * it is one store; its start key stays, now meaning "not cached from
	 * here".
	 */
	if (n == 0)
		return (NULL);
	x = lrc_random() % n;
	for (i = 0; i < n; i++, x = x + 1 < n ? x + 1 : 0) {
		if ((blk = (struct lrc_blk *)(uintptr_t)t->blk[x]) == NULL ||
		    !lrc_blk_fits(blk, cnt, enc))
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
 * child already routed right (lrc_current), or a full file's 15-in-16 coin.
 * Then under the mutex, taken with trylock (a busy mutex means another walk
 * is updating; skipping costs only a later miss).
 */
void
lrc_merge(DB *dbp, PAGE *h, uint32_t indx, uint64_t lo, uint64_t hi)
{
	struct lrc_file *f;
	struct lrc_top *t;
	struct lrc_blk *blk;
	uint32_t a, b, i, n, cnt = NUM_ENT(h), len, *pg, cls, enc, sh = 0;
	uint64_t k, *klo, prev, or = 0;
	int end, mono = 1;

	if (lo > hi || (f = lrc_file_get(dbp)) == NULL || cnt > f->bc)
		return;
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
	if (pthread_mutex_trylock(&f->lk) != 0)
		return;
	/* Every child's start must fit in 8 bytes (no overflow separator). */
	for (prev = lo, i = 1; i < cnt; i++) {
		if (!lrc_start(dbp, h, i, lo, hi, &k))
			goto out;
		if (k < prev)
			mono = 0;
		else
			or |= k - lo;
		prev = k;
	}
	/*
	 * The smallest class that holds cnt children; 32-bit offsets if the
	 * starts ascend and the last one's fits once shifted.
	 */
	for (cls = 0; f->cap[cls] < cnt; cls++)
		;
	enc = LRC_FULL64;
	if (mono && !gbl_leaf_range_cache_test_full64) {
		sh = or ? lrc_ctz64(or) : 0;
		if (((prev - lo) >> sh) <= UINT32_MAX)
			enc = LRC_D32;
	}

	/*
	 * Replace the top entries starting in [lo, hi] with one for h, followed
	 * by a LRC_NONE entry at hi + 1 unless an entry already starts there.
	 * Their blocks are freed first, so h may reuse one of them.
	 */
	t = lrc_top(f);
	n = t->n;
	a = lo == 0 ? 0 : lrc_first_above(t->lo, n, lo - 1);
	b = lrc_first_above(t->lo, n, hi);
	lrc_release_range(f, t, a, b);
	if ((blk = lrc_blk_get(dbp, f, t, n, cnt, cls, enc)) == NULL)
		goto out;
	t = lrc_top(f);		/* may have grown; same entries */
	end = hi != UINT64_MAX && (b == n || t->lo[b] != hi + 1);
	len = 1 + end;		/* entries h adds: its own, and a gap after */
	if (n - (b - a) + len > t->cap) {
		/* Room for 2 per block + 4 (lrc_blk_new): compacting makes room. */
		n = lrc_compact(t, n);
		a = lo == 0 ? 0 : lrc_first_above(t->lo, n, lo - 1);
		b = lrc_first_above(t->lo, n, hi);
		end = hi != UINT64_MAX && (b == n || t->lo[b] != hi + 1);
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
	pg = lrc_blk_pgno(blk);
	if (lrc_blk_enc(blk) == LRC_D32) {
		/* enc is LRC_D32 too: lrc_blk_get gives no D32 block otherwise */
		struct lrc_d32 *d = lrc_blk_d32(blk);

		ATOMIC_STORE64_REL(d->base, lo);
		ATOMIC_STORE32_REL(d->shift, sh);
		for (i = 0; i < cnt; i++) {
			(void)lrc_start(dbp, h, i, lo, hi, &k);
			ATOMIC_STORE32_REL(d->d[i], (uint32_t)((k - lo) >> sh));
			ATOMIC_STORE32_REL(pg[i],
			    GET_BINTERNAL(dbp, h, i)->pgno);
		}
	} else {
		klo = lrc_blk_lo(blk);
		for (i = 0; i < cnt; i++) {
			(void)lrc_start(dbp, h, i, lo, hi, &k);
			ATOMIC_STORE64_REL(klo[i], k);
			ATOMIC_STORE32_REL(pg[i],
			    GET_BINTERNAL(dbp, h, i)->pgno);
		}
	}
	ATOMIC_STORE32_REL(blk->n, cnt);
	lrc_move(t, a + len, b, n - b);
	ATOMIC_STORE64_REL(t->lo[a], lo);
	ATOMIC_STORE64_REL(t->blk[a], (uint64_t)(uintptr_t)blk);
	if (end) {
		ATOMIC_STORE64_REL(t->lo[a + 1], hi + 1);
		ATOMIC_STORE64_REL(t->blk[a + 1], LRC_NONE);
	}
	XCHANGE32(t->n, a + len + (n - b));
	lrc_count(LRC_MERGE);
out:
	/* Whether the next new parent must evict, for the unlocked gate. */
	ATOMIC_STORE32_REL(f->full, !lrc_any_free(f) && f->nogrow);
	pthread_mutex_unlock(&f->lk);
}

/*
 * 'stat lrcache': memory in use and the budget (in 12-byte units, 0 for no
 * limit), the pool and the address space limit, blocks by encoding, counters.
 */
void
lrc_print_stats(void)
{
	static const char *names[LRC_NCOUNTERS] = {
		"lookups", "misses", "direct", "fallbacks", "merges", "evictions"
	};
	uint64_t used = ATOMIC_LOAD64(lrc_used);
	const char *src;
	uint64_t budget = lrc_budget_src(&src);
	size_t esz = sizeof(uint64_t) + sizeof(uint32_t);	/* bytes per unit */
	int i;

	logmsg(LOGMSG_USER, "leaf_range_cache: %s, %llu units (%llu KB) "
	    "allocated\n", gbl_leaf_range_cache ? "on" : "off",
	    (unsigned long long)used, (unsigned long long)used * esz / 1024);
	/* The automatic budget is 0 before the first file is cached. */
	if (budget == UINT64_MAX)
		logmsg(LOGMSG_USER, "  %-10s 0 (no limit)\n", "budget");
	else
		logmsg(LOGMSG_USER, "  %-10s %llu units (%llu KB, %s)\n",
		    "budget", (unsigned long long)budget,
		    (unsigned long long)budget * esz / 1024, src);
	logmsg(LOGMSG_USER, "  %-10s %llu MB\n", "pool",
	    (unsigned long long)(ATOMIC_LOAD64(lrc_pool_bytes) >> 20));
	logmsg(LOGMSG_USER, "  %-10s %llu MB (0: none), virtual size %llu MB\n",
	    "aslimit", (unsigned long long)(ATOMIC_LOAD64(lrc_as_limit) >> 20),
	    (unsigned long long)(lrc_vm_size() >> 20));
	logmsg(LOGMSG_USER, "  %-10s %llu\n", "nobudget",
	    (unsigned long long)ATOMIC_LOAD64(lrc_total[LRC_NOBUDGET]));
	logmsg(LOGMSG_USER, "  %-10s %llu\n", "lowmem",
	    (unsigned long long)ATOMIC_LOAD64(lrc_total[LRC_LOWMEM]));
	logmsg(LOGMSG_USER, "  %-10s %llu (%llu with 32-bit offsets)\n",
	    "blocks", (unsigned long long)(ATOMIC_LOAD64(lrc_nblk[LRC_FULL64]) +
	    ATOMIC_LOAD64(lrc_nblk[LRC_D32])),
	    (unsigned long long)ATOMIC_LOAD64(lrc_nblk[LRC_D32]));
	for (i = 0; i < LRC_NOBUDGET; i++)
		logmsg(LOGMSG_USER, "  %-10s %llu\n", names[i],
		    (unsigned long long)ATOMIC_LOAD64(lrc_total[i]));
}
