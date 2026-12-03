#include <db_config.h>
#include <db_int.h>
#include <dbinc/db_page.h>
#include <btree/bt_cache.h>
#include <comdb2_atomic.h>
#include <crc32c.h>

#include <stdio.h>
#include <string.h>
#include <stdlib.h>

#include <logmsg.h>

uint32_t rcache_hits;
uint32_t rcache_miss;
uint32_t rcache_savd;
uint32_t rcache_invalid;
uint32_t rcache_collide;
uint32_t rcache_retry;

/* Test only: pause between choosing a child from a cached root and locking it. */
int gbl_rcache_test_delay_us;

/*
 * Root versions, shared by all threads. Counters only increase; files that
 * hash to the same counter only cause extra invalidations.
 */
#define RCACHE_NVERSIONS 4096
static uint64_t root_versions[RCACHE_NVERSIONS];

/* Bound optional per-worker storage as well as checking size_t arithmetic. */
#define RCACHE_MAX_BYTES (64U * 1024 * 1024)

typedef struct {
	uint8_t fileid[DB_FILE_ID_LEN];
	int valid;
	uint64_t version;
	void *cached_pg;
} CacheSlot;

typedef struct {
	size_t pgsz;
	size_t count;
	CacheSlot slots[];
} CacheHndl;

static __thread CacheHndl *hndl = NULL;

/* Hash of a file id (DB_FILE_ID_LEN bytes); picks the version counter and cache slot. */
static inline uint32_t
fileid_hash(const uint8_t *fileid)
{
	return crc32c(fileid, DB_FILE_ID_LEN);
}

/* Current root version of the file identified by fileid. */
uint64_t
rcache_root_version(const uint8_t *fileid)
{
	return ATOMIC_LOAD64(root_versions[fileid_hash(fileid) % RCACHE_NVERSIONS]);
}

/* Bump the root version of fileid's file; called when its root is write-locked or dirtied. */
void
rcache_root_changed(const uint8_t *fileid)
{
	ATOMIC_ADD64(root_versions[fileid_hash(fileid) % RCACHE_NVERSIONS], 1);
}

/* Free this thread's root cache, if any. */
void
rcache_destroy(void)
{
	free(hndl);
	hndl = NULL;
}

/* Non-zero if this thread has a root cache. */
int
rcache_enabled(void)
{
	return hndl != NULL;
}

/* Allocate this thread's cache: count slots of pgsz bytes; logs and leaves it off if invalid. */
void
rcache_init(int count, int pgsz)
{
	rcache_destroy();
	if (count <= 0 || pgsz < 4096 || !IS_VALID_PAGESIZE(pgsz)) {
		logmsg(LOGMSG_ERROR, "%s invalid dimensions: count=%d pgsz=%d\n",
		    __func__, count, pgsz);
		return;
	}
	size_t nslots = (size_t)count;
	size_t slot_bytes = sizeof(CacheSlot) + (size_t)pgsz;
	if (nslots > (SIZE_MAX - sizeof(CacheHndl)) / slot_bytes) {
		logmsg(LOGMSG_ERROR, "%s allocation size overflow\n", __func__);
		return;
	}
	size_t bytes = sizeof(CacheHndl) + slot_bytes * nslots;
	if (bytes > RCACHE_MAX_BYTES) {
		logmsg(LOGMSG_ERROR, "%s allocation exceeds 64 MiB: %zu bytes\n",
		    __func__, bytes);
		return;
	}

	CacheHndl *cache = malloc(bytes);
	if (cache == NULL) {
		logmsg(LOGMSG_ERROR, "%s malloc failed:%zu bytes\n", __func__, bytes);
		return;
	}
	cache->count = nslots;
	cache->pgsz = (size_t)pgsz;
	uint8_t *pages = (uint8_t *)&cache->slots[nslots];
	for (size_t i = 0; i < nslots; ++i) {
		CacheSlot *slot = &cache->slots[i];
		memset(slot, 0, sizeof(*slot));
		slot->cached_pg = pages;
		pages += pgsz;
	}
	hndl = cache;
}

/* This thread's cache slot for dbp's file, or NULL if no cache or its pages are too big. */
static CacheSlot *
slot_for(DB *dbp)
{
	if (hndl == NULL || dbp->pgsize > hndl->pgsz)
		return NULL;
	return &hndl->slots[fileid_hash(dbp->fileid) % hndl->count];
}

/* Cached root copy of dbp's file if still current (sets *version), else NULL. */
void *
rcache_find(DB *dbp, uint64_t *version)
{
	CacheSlot *slot = slot_for(dbp);
	if (slot == NULL)
		return NULL;
	if (slot->valid &&
	    memcmp(slot->fileid, dbp->fileid, DB_FILE_ID_LEN) == 0) {
		if (slot->version == rcache_root_version(dbp->fileid)) {
			*version = slot->version;
			ATOMIC_ADD32(rcache_hits, 1);
			return slot->cached_pg;
		}
		slot->valid = 0;
		ATOMIC_ADD32(rcache_invalid, 1);
	}
	ATOMIC_ADD32(rcache_miss, 1);
	return NULL;
}

/* Non-zero if internal page h has overflow keys (only safe to compare under the root lock). */
static int
has_overflow_keys(DB *dbp, PAGE *h)
{
	for (db_indx_t i = 0; i < NUM_ENT(h); ++i) {
		if (B_TYPE(GET_BINTERNAL(dbp, h, i)) == B_OVERFLOW)
			return 1;
	}
	return 0;
}

/* Cache internal root page of dbp with the current version; caller holds its read lock and pin. */
void
rcache_save(DB *dbp, void *page)
{
	PAGE *h = page;
	CacheSlot *slot = slot_for(dbp);
	if (slot == NULL || TYPE(h) != P_IBTREE || has_overflow_keys(dbp, h))
		return;
	if (slot->valid &&
	    memcmp(slot->fileid, dbp->fileid, DB_FILE_ID_LEN) != 0)
		ATOMIC_ADD32(rcache_collide, 1);
	slot->version = rcache_root_version(dbp->fileid);
	memcpy(slot->cached_pg, page, dbp->pgsize);
	memcpy(slot->fileid, dbp->fileid, DB_FILE_ID_LEN);
	slot->valid = 1;
	ATOMIC_ADD32(rcache_savd, 1);
}

/* Drop dbp's cached root; after_child counts a failed check after the child was locked. */
void
rcache_invalidate(DB *dbp, int after_child)
{
	CacheSlot *slot = slot_for(dbp);
	if (slot && memcmp(slot->fileid, dbp->fileid, DB_FILE_ID_LEN) == 0)
		slot->valid = 0;
	ATOMIC_ADD32(rcache_invalid, 1);
	if (after_child)
		ATOMIC_ADD32(rcache_retry, 1);
}
