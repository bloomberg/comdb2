#ifndef INCLUDE_BT_CACHE_H
#define INCLUDE_BT_CACHE_H

#include <stdint.h>

struct __db;

/*
 * Per-thread cache of B-tree root pages (rcache).
 *
 * Correctness rests on root versions: version[fileid] is bumped whenever a
 * page lock on a file's root (page 1) is granted in a write mode, and when
 * mpool marks page 1 dirty. A reader saves (copy, version) while holding the
 * root read lock, and after locking and fetching the child chosen from the
 * copy it checks that the version is unchanged. See __bam_search.
 */
void rcache_init(int count, int pgsz);
void rcache_destroy(void);
int rcache_enabled(void);

/* Returns the cached root of dbp's file, or NULL; *version is set on a hit. */
void *rcache_find(struct __db *dbp, uint64_t *version);
/* Caller holds the root's read lock and pin. */
void rcache_save(struct __db *dbp, void *page);
/* after_child: the copy failed validation after the child was locked. */
void rcache_invalidate(struct __db *dbp, int after_child);

uint64_t rcache_root_version(const uint8_t *fileid);
void rcache_root_changed(const uint8_t *fileid);

#endif //INCLUDE_BT_CACHE_H
