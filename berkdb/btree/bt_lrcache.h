#ifndef INCLUDE_BT_LRCACHE_H
#define INCLUDE_BT_LRCACHE_H

#include <stdint.h>

/*
 * Leaf range cache (lrc): per data file, the start keys and pages of the
 * leaves under the parent pages that root descents pass through, one block
 * per parent, and read without locks. A key's leaf is the child with the
 * last start <= key in the block of the last parent starting <= key.
 *
 * Entries are only hints, and writers never maintain them. A search that
 * uses one locks P without waiting and fetches it, as the last step of a
 * descent would, and keeps the result only if P is a non-empty leaf that
 * holds the exact key, or has the key inside its range (a smaller key or
 * no left neighbour, and a larger key or no right neighbour). Anything else
 * releases P and searches from the root. This is enough because data
 * B-trees have unique keys, keys and neighbour links change only under the
 * leaf's write lock, and freed pages are reinitialised as empty P_INVALID
 * pages: the leaf found this way is the one a root descent would find, at
 * the same position. See __bam_search.
 */

struct __db;
struct _db_page;

extern int gbl_leaf_range_cache;
extern int gbl_leaf_range_cache_slots;
extern int gbl_leaf_range_cache_mb;
extern int gbl_leaf_range_cache_test_delay_us;
extern int gbl_leaf_range_cache_test_full64;

enum {
	LRC_LOOKUP,	/* eligible searches */
	LRC_MISS,	/* no entry holds the key */
	LRC_DIRECT,	/* answered from the cached leaf */
	LRC_FALLBACK,	/* cached page couldn't answer: searched from the root */
	LRC_MERGE,	/* parent pages copied in */
	LRC_EVICT,	/* cached parents evicted to make room */
	LRC_NOBUDGET,	/* a file wanted more than the budget had left */
	LRC_LOWMEM,	/* no new block: the process was near its memory limit */
	LRC_NCOUNTERS
};

/* Per-thread counters, added to the totals by lrc_find. */
extern __thread uint64_t lrc_cnt[LRC_NCOUNTERS];
#define lrc_count(c) (lrc_cnt[(c)]++)

/* Returns 1 and sets *pgno if an entry holds the 8-byte key. */
int lrc_find(struct __db *dbp, const void *key, uint32_t *pgno);
/*
 * Cache the children of parent page h, which routes [lo, hi], replacing what
 * was cached for [lo, hi], unless child indx (the one being followed) is
 * already routed correctly.
 */
void lrc_merge(struct __db *dbp, struct _db_page *h, uint32_t indx,
    uint64_t lo, uint64_t hi);
/* Forget the entry holding the key, if it still maps to pgno. */
void lrc_drop(struct __db *dbp, const void *key, uint32_t pgno);
/* Free what the file cached; the handle is closing (no search is in it). */
void lrc_free(struct __db *dbp);

/* Key bytes as a big-endian number, ordered like memcmp. */
uint64_t lrc_key(const void *key, uint32_t len);

/* stat lrcache: memory in use, budget and counters. */
void lrc_print_stats(void);

#endif /* INCLUDE_BT_LRCACHE_H */
