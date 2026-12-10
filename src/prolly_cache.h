
#ifndef SQLITE_PROLLY_CACHE_H
#define SQLITE_PROLLY_CACHE_H

#include "sqliteInt.h"
#include "prolly_hash.h"
#include "prolly_node.h"
#include "prolly_stats.h"

#define PROLLY_CACHE_SHARED_PREFIX 32
/* Bit 0 is cleared by a point read. Bit 1 stays set when a write scan
** loaded the leaf, so that scan can still drop a text key from the prefix. */
#define PROLLY_CACHE_SCAN_ONLY 0x01
#define PROLLY_CACHE_SCAN_KEEP 0x02
#define PROLLY_CACHE_SCAN_DROP 0x04
#define PROLLY_CACHE_SCAN_HOLD 16384

typedef struct ProllyCache ProllyCache;
typedef struct ProllyCacheEntry ProllyCacheEntry;

struct ProllyCacheEntry {
  ProllyHash hash;
  int nRef;
  ProllyCacheEntry *pHashNext;
  ProllyCacheEntry **apChild;
  u32 childGen;
  u32 nEntryBytes;
  u8 *pData;
  u8 *aChunkCV;
  u8 nChunkCV;
  u8 bScanOnly;
  u8 bTransient : 1;
  u8 bAllowPrefix : 1;
  u8 bReadAheadUnused : 1;
  u8 bWideFull : 1;
  u8 bWideRow : 1;
  u8 bPointInternal : 1;
  u8 bInlineCV : 1;
  u32 iTouch;
  ProllyNode node;
  u8 *pPacked;
  void *pBorrow;
  ProllyCacheEntry *pLruNext;
  ProllyCacheEntry *pLruPrev;
};

struct ProllyCache {
  i64 nMaxByte;
  i64 nByte;
  i64 nPressureByte;
  u32 evictGen;
  u32 nEvictCooldown;
  u32 nScanHold;
  u8 bAnyChildWired;
  int nUsed;
  int nBucket;
  ProllyCacheEntry **aBucket;
  ProllyStats *pStats;
  int nSharedPrefix;
  u32 nReadAheadStarved;
  u32 iClock;
  i64 nWideFull;
  i64 nInternal;
  i64 nCVByte;
  ProllyCacheEntry lruHead;
  ProllyCacheEntry lruTail;
  ProllyCacheEntry prefixHead;
  ProllyCacheEntry prefixTail;
  ProllyCacheEntry wideHead;
  ProllyCacheEntry wideTail;
  ProllyCacheEntry rowHead;
  ProllyCacheEntry rowTail;
  ProllyCacheEntry internalHead;
  ProllyCacheEntry internalTail;
};

int prollyCacheInit(ProllyCache *cache, i64 nMaxByte);
void prollyCacheNotePointRead(ProllyCache *cache, ProllyCacheEntry *entry);

void prollyCacheSetBudget(ProllyCache *cache, i64 nMaxByte);
void prollyCacheShrink(ProllyCache *cache);

ProllyCacheEntry *prollyCacheGet(ProllyCache *cache, const ProllyHash *hash);
ProllyCacheEntry *prollyCacheGetPrefix(ProllyCache*, const ProllyHash*, int);
ProllyCacheEntry *prollyCacheGetForScan(ProllyCache *cache,
                                      const ProllyHash *hash);
void prollyCacheTouchEntry(ProllyCache *cache, ProllyCacheEntry *entry);
void prollyCacheSetChild(ProllyCache *cache, ProllyCacheEntry *pParent,
                         int slot, ProllyCacheEntry *pChild);
void prollyCacheSetChunkCVs(ProllyCache *cache, ProllyCacheEntry *pEntry,
                            const u8 *aCVs, int nCVs);
void prollyCacheDemote(ProllyCache *cache, ProllyCacheEntry *entry);
static SQLITE_INLINE void prollyCacheDemoteIfChanged(
  ProllyCache *cache, ProllyCacheEntry *pOld, const ProllyHash *pHash
){
  if( cache && pOld
   && memcmp(pOld->hash.data, pHash->data, PROLLY_HASH_SIZE)!=0 ){
    prollyCacheDemote(cache, pOld);
  }
}
int prollyCacheInitSplicedLeafNode(
  ProllyNode *pOut, const ProllyNode *pOld, u8 flags,
  const u8 *pData, int nData, int idx, int isIns, int nInsKey
);
const ProllyNode *prollyCacheInitPatchedInternalNode(
  ProllyNode *pTmp, const ProllyNode *pOld, int idx1, const u8 *pReplaceKey
);

static SQLITE_INLINE i64 prollyCachePressureLimit(i64 nMaxByte){
  i64 a = nMaxByte - ((nMaxByte + 7) >> 3);
  i64 b = nMaxByte - 65536;
  return a < b ? a : b;
}

/* True when the cache has less than 1/8 of its budget or less than 64 KiB of
** headroom remaining, so strict LRU order must be maintained on every hit. */
static SQLITE_INLINE int prollyCacheUnderPressure(const ProllyCache *cache){
  return cache->nByte > cache->nPressureByte;
}

/* Fast-path child resolution via pParent->apChild when no eviction or
** compaction has invalidated childGen. Returns NULL on miss or incompatibility
** so the caller falls back to the full hash-table / chunk-store path. */
static SQLITE_INLINE ProllyCacheEntry *prollyCacheGetChild(
  ProllyCache *cache,
  ProllyCacheEntry *pParent,
  int slot,
  int bScan,
  int bPrefix
){
  ProllyCacheEntry *pChild;
  if( pParent->childGen!=cache->evictGen ) return 0;
  pChild = pParent->apChild[slot];
  if( !pChild || !pChild->pData ) return 0;
  if( pChild->node.nValuePrefix && !bPrefix ) return 0;
  assert( !pChild->bTransient );
  if( bScan ){
    cache->nScanHold = PROLLY_CACHE_SCAN_HOLD;
  }else{
    if( cache->nScanHold ) cache->nScanHold--;
    if( pChild->bScanOnly & (PROLLY_CACHE_SCAN_ONLY|PROLLY_CACHE_SCAN_DROP) ){
      pChild->bScanOnly &= (u8)~(PROLLY_CACHE_SCAN_ONLY|PROLLY_CACHE_SCAN_DROP);
    }
  }
  pChild->nRef++;
  if( pChild->bReadAheadUnused ){
    if( cache->nReadAheadStarved ) cache->nReadAheadStarved--;
    pChild->bReadAheadUnused = 0;
  }
  if( prollyCacheUnderPressure(cache) ){
    prollyCacheTouchEntry(cache, pChild);
  }
  prollyStatAdd(cache->pStats, nCacheHit, 1);
  return pChild;
}

ProllyCacheEntry *prollyCachePutOwned(ProllyCache *cache,
                                      const ProllyHash *hash,
                                      u8 *pData, int nData,
                                      int *pRc);
ProllyCacheEntry *prollyCachePutParsedOwnedWithCVs(ProllyCache *cache,
                                                   const ProllyHash *hash,
                                                   u8 *pData, int nData,
                                                   const ProllyNode *pParsedNode,
                                                   const u8 *aCVs, int nCVs,
                                                   int *pRc);

/* Caches a committed chunk the store lends in place (chunkStoreBorrow). The
** entry holds the loan and counts only its own bytes against the budget. */
ProllyCacheEntry *prollyCachePutBorrowed(ProllyCache *cache,
                                         const ProllyHash *hash,
                                         const u8 *pData, int nData,
                                         void *pBorrow, int *pRc);
ProllyCacheEntry *prollyCachePutParsedBorrowedWithCVs(
                                                ProllyCache *cache,
                                                const ProllyHash *hash,
                                                const u8 *pData, int nData,
                                                void *pBorrow,
                                                const ProllyNode *pParsedNode,
                                                const u8 *aCVs, int nCVs,
                                                int *pRc);
ProllyCacheEntry *prollyCacheInsertDirectWithCVs(
                                                ProllyCache *cache,
                                                const ProllyHash *hash,
                                                const u8 *pData, int nData,
                                                void *pBorrowSeg,
                                                const ProllyNode *pParsed,
                                                const u8 *aCVs, int nCVs,
                                                int *pRc);
ProllyCacheEntry *prollyCachePutTransientOwned(
                                      const ProllyHash *hash,
                                      u8 *pData, int nData, int nDataPhys,
                                      int *pRc);

void prollyCacheRelease(ProllyCache *cache, ProllyCacheEntry *entry);
void prollyCacheReleaseScan(ProllyCache *cache, ProllyCacheEntry *entry);
i64 prollyCacheCompactBytes(const ProllyNode *pNode);

/* Inline unpin fast path matching prollyCacheRelease for the common case where
** the entry is non-transient, cache is within budget, and wide-leaf draining
** cannot trigger (threshold 2048 matches PROLLY_CACHE_WIDE_VALUE). */
static SQLITE_INLINE void prollyCacheReleaseFast(
  ProllyCache *cache, ProllyCacheEntry *entry
){
  assert( entry->nRef>0 );
  if( entry->nRef>1 ){
    entry->nRef--;
    return;
  }
  if( !entry->bTransient
   && cache->nByte<=cache->nMaxByte
   && (entry->node.level>0
       || !entry->bAllowPrefix
       || entry->node.nValuePrefix
       || entry->node.nData<(i64)entry->node.nItems*2048) ){
    entry->nRef = 0;
    return;
  }
  prollyCacheRelease(cache, entry);
}

static SQLITE_INLINE int prollyCacheCanSteal(
  const ProllyCache *cache, const ProllyCacheEntry *pOld
){
  return cache!=0 && pOld!=0 && pOld->nRef==1
      && !pOld->bTransient && !pOld->pBorrow && !pOld->pPacked
      && !pOld->bWideFull && pOld->pData!=0
      && pOld->node.nValuePrefix==0
      && pOld->node.nDataPhys==pOld->node.nData;
}
void prollyCacheStealBegin(ProllyCache *cache, ProllyCacheEntry *pOld);
void prollyCacheStealFinish(ProllyCache *cache, ProllyCacheEntry *pOld,
                            const ProllyHash *pNewHash,
                            const u8 *aCVs, int nCVs);
int prollyCacheRebindBorrowed(ProllyCache *cache, ProllyCacheEntry *pOld,
                              const ProllyHash *pNewHash,
                              const u8 *pData, int nData, void *pBorrowSeg,
                              const ProllyNode *pParsed,
                              const u8 *aCVs, int nCVs);

void prollyCacheFree(ProllyCache *cache);

/* Rebuild the record prefix for an elided cache entry into pOut.
** *pnAvail is the number of original record bytes available. */
int prollyCacheExpandElidedPrefix(
  const ProllyNode *pNode, int iItem,
  u8 *pOut, int nOutCap, int *pnAvail, ProllyStats *pStats);

typedef struct ProllyWriteNodeItem ProllyWriteNodeItem;
struct ProllyWriteNodeItem {
  ProllyCacheEntry *pOld;
  u64 dirtyMask;
  const ProllyNode *pParsed;
  u8 *pData;
  int nData;
  ProllyHash *pOutHash;
  i64 iSlotOff;
  u8 bStolen;
  u8 bDirect;
};

#endif
