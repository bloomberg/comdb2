#ifndef INCLUDE_BT_LRCACHE_H
#define INCLUDE_BT_LRCACHE_H

#include <stdint.h>

/*
 * Leaf range cache (lrc): per data file, and with leaf_range_cache_indexes
 * per index file, the start keys and pages of the leaves under the parent
 * pages that root descents pass through, one block per parent, and read
 * without locks. A key's leaf is the child with the last start <= key in the
 * block of the last parent starting <= key.
 *
 * Keys are kept as 8 bytes, or 16 for index files with longer keys
 * (leaf_range_cache_index_wide), read as a big-endian number (lrc_key),
 * which orders them like the B-tree's memcmp comparison except that keys
 * sharing those bytes compare equal. Genids are 8 bytes, so for data files
 * nothing is lost; for longer index keys several leaves can start with the
 * same bytes. lrc_find refuses an index key equal to such a start (it may
 * belong to an earlier leaf), and sends a larger key with the same first
 * bytes as an earlier start to the last leaf starting at or below it, which
 * may be the wrong one.
 *
 * So entries are only hints, and writers never maintain them. A search that
 * uses one locks P without waiting and fetches it, as the last step of a
 * descent would, and keeps the result only if P is a non-empty leaf that
 * holds the exact key, or has the key inside its range (a smaller key or
 * no left neighbour, and a larger key or no right neighbour). Anything else
 * releases P and searches from the root. This is enough because these
 * B-trees have unique keys (non-unique comdb2 indexes end their keys with
 * the genid), keys and neighbour links change only under the leaf's write
 * lock, and freed pages are reinitialised as empty P_INVALID pages: the
 * leaf found this way is the one a root descent would find, at the same
 * position. See __bam_search.
 */

struct __db;
struct _db_page;

extern int gbl_leaf_range_cache;
extern int gbl_leaf_range_cache_writes;
extern int gbl_leaf_range_cache_indexes;
extern int gbl_leaf_range_cache_slots;
extern int gbl_leaf_range_cache_mb;
extern int gbl_leaf_range_cache_test_delay_us;
extern int gbl_leaf_range_cache_file_stats;
extern int gbl_leaf_range_cache_index_wide;

/*
 * A cache key: 8 bytes in the low half, or 16 in a wide index file. Every key
 * of a file has its width (DB->lrc_w, fixed when the file opens), so they are
 * at most lrc_kmax. A compiler without a 128-bit integer (Sun Studio) keeps
 * every file at 8 bytes.
 */
#ifdef __SIZEOF_INT128__
#define LRC_WIDE 1
typedef unsigned __int128 lrc_k_t;
#else
#define LRC_WIDE 0
typedef uint64_t lrc_k_t;
#endif

enum {
	LRC_LOOKUP,	/* eligible searches */
	LRC_MISS,	/* no entry holds the key */
	LRC_DIRECT,	/* answered from the cached leaf */
	LRC_FALLBACK,	/* cached page couldn't answer: searched from the root */
	LRC_MERGE,	/* parent pages copied in */
	LRC_EVICT,	/* cached parents evicted to make room */
	LRC_WLOOKUP,	/* of the lookups, write searches (DB_RMW) */
	LRC_WDIRECT,	/* of the direct ones, write searches */
	LRC_WFALLBACK,	/* of the fallbacks, write searches */
	LRC_ILOOKUP,	/* of the lookups, in index files */
	LRC_IDIRECT,	/* of the direct ones, in index files */
	LRC_IFALLBACK,	/* of the fallbacks, in index files */
	LRC_NOBUDGET,	/* a file wanted more than the budget had left */
	LRC_NCOUNTERS
};

/* Kinds of search, for the counters. */
#define LRC_K_WRITE 1
#define LRC_K_INDEX 2

/* Per-thread counters, added to the totals by lrc_find. */
extern __thread uint64_t lrc_cnt[LRC_NCOUNTERS];
#define lrc_count(c) (lrc_cnt[(c)]++)
#define lrc_count_kind(c, wc, ic, k)					\
	do {								\
		lrc_count(c);						\
		if ((k) & LRC_K_WRITE)					\
			lrc_count(wc);					\
		if ((k) & LRC_K_INDEX)					\
			lrc_count(ic);					\
	} while (0)
/*
 * Per-file counters, exact, with leaf_range_cache_file_stats only (a shared
 * cache line per file): lookups, direct, fallbacks, and of those the write
 * searches. Read with lrc_file_stats.
 */
enum {
	LRC_F_LOOKUP,
	LRC_F_DIRECT,
	LRC_F_FALLBACK,
	LRC_F_WLOOKUP,
	LRC_F_WDIRECT,
	LRC_F_WFALLBACK,
	LRC_F_N
};
void lrc_file_count(struct __db *dbp, int c, int kind);
#define lrc_fcount(dbp, c, k)						\
	do {								\
		if (gbl_leaf_range_cache_file_stats)			\
			lrc_file_count((dbp), (c), (k));		\
	} while (0)
/* Adds the file's counters to out[LRC_F_N]. */
void lrc_file_stats(struct __db *dbp, uint64_t *out);
/* The bytes of the file's cache keys: 8, or 16 for a wide index file. */
uint32_t lrc_key_bytes(struct __db *dbp);

#define lrc_count_direct(dbp, k)					\
	do {								\
		lrc_count_kind(LRC_DIRECT, LRC_WDIRECT, LRC_IDIRECT, k);	\
		lrc_fcount(dbp, LRC_F_DIRECT, k);			\
	} while (0)
#define lrc_count_fallback(dbp, k)					\
	do {								\
		lrc_count_kind(LRC_FALLBACK, LRC_WFALLBACK, LRC_IFALLBACK, k);	\
		lrc_fcount(dbp, LRC_F_FALLBACK, k);			\
	} while (0)

/* Returns 1 and sets *pgno if an entry holds the key (len bytes). */
int lrc_find(struct __db *dbp, const void *key, uint32_t len, uint32_t *pgno);
/*
 * Cache the children of parent page h, which routes [lo, hi], replacing what
 * was cached for [lo, hi], unless child indx (the one being followed) is
 * already routed correctly.
 */
void lrc_merge(struct __db *dbp, struct _db_page *h, uint32_t indx,
    lrc_k_t lo, lrc_k_t hi);
/* Forget the entry holding the key, if it still maps to pgno. */
void lrc_drop(struct __db *dbp, const void *key, uint32_t len, uint32_t pgno);
/* Free what the file cached; the handle is closing (no search is in it). */
void lrc_free(struct __db *dbp);

/* The largest key of file dbp: UINT64_MAX, or 2^128 - 1 if it is wide. */
lrc_k_t lrc_kmax(struct __db *dbp);
/*
 * A key of len bytes of file dbp as a number, such that if a < b by memcmp
 * (shorter first on a tie), lrc_key(a) <= lrc_key(b). Data files: the
 * genid's 8 bytes, big-endian. Index files: comdb2 starts every key field
 * with a header byte, the same for every non-null value of the first column
 * (DB->lrc_ixhdr), so an index key with that first byte is its next 8 bytes,
 * or 16 in a wide file, big-endian (zeros past the end). Keys with a smaller
 * or larger first byte (a null first column) are 0 or lrc_kmax. Keys at 0 all
 * tie with the first leaf's start, so they search from the root; keys at
 * lrc_kmax go to the last cached leaf and are answered there only if it
 * holds them. The header byte only decides how often the cache answers: any
 * fixed value keeps the order, so results never depend on it.
 */
lrc_k_t lrc_key(struct __db *dbp, const void *key, uint32_t len);
/*
 * Index files: the header byte of lrc_key. comdb2 sets it from the schema
 * when it opens the table (bdb_set_lrc_ixhdr); a file opened without it
 * takes it from a separator of internal page h, once. Returns 0 if it is
 * still unknown (the cache can't be used yet). It never changes once set.
 */
int lrc_learn(struct __db *dbp, struct _db_page *h);

/* stat lrcache: memory in use, budget and counters. */
void lrc_print_stats(void);

#endif /* INCLUDE_BT_LRCACHE_H */
