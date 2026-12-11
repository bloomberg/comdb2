#ifndef INCLUDE_BT_GLCACHE_H
#define INCLUDE_BT_GLCACHE_H

#include <stdint.h>

/*
 * Genid leaf cache (glc): per data file, the start keys and pages of the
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

extern int gbl_genid_leaf_cache;
extern int gbl_genid_leaf_cache_slots;
extern int gbl_genid_leaf_cache_mb;
extern int gbl_genid_leaf_cache_test_delay_us;

enum {
	GLC_LOOKUP,	/* eligible searches */
	GLC_MISS,	/* no entry holds the key */
	GLC_DIRECT,	/* answered from the cached leaf */
	GLC_FALLBACK,	/* cached page couldn't answer: searched from the root */
	GLC_MERGE,	/* parent pages copied in */
	GLC_EVICT,	/* cached parents evicted to make room */
	GLC_NCOUNTERS
};

/* Per-thread counters, added to the totals by glc_find. */
extern __thread uint64_t glc_cnt[GLC_NCOUNTERS];
#define glc_count(c) (glc_cnt[(c)]++)

/* Returns 1 and sets *pgno if an entry holds the 8-byte key. */
int glc_find(struct __db *dbp, const void *key, uint32_t *pgno);
/*
 * Cache the children of parent page h, which routes [lo, hi], replacing what
 * was cached for [lo, hi], unless child indx (the one being followed) is
 * already routed correctly.
 */
void glc_merge(struct __db *dbp, struct _db_page *h, uint32_t indx,
    uint64_t lo, uint64_t hi);
/* Forget the entry holding the key, if it still maps to pgno. */
void glc_drop(struct __db *dbp, const void *key, uint32_t pgno);
/* Free what the file cached; the handle is being closed. */
void glc_free(struct __db *dbp);

/* Key bytes as a big-endian number, ordered like memcmp. */
uint64_t glc_key(const void *key, uint32_t len);

void glc_print_stats(void);

#endif /* INCLUDE_BT_GLCACHE_H */
