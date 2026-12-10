
#ifdef DOLTLITE_PROLLY

#include "prolly_cache.h"
#include "chunk_store.h"
#include "prolly_record.h"
#include "sortkey.h"
#include <string.h>
#include <assert.h>
#include <limits.h>

/* Guard against accidental ProllyCacheEntry growth on 64-bit platforms. */
typedef char prolly_cache_entry_size_check[
  (sizeof(void*)!=8 || sizeof(ProllyCacheEntry)==176) ? 1 : -1
];

/* Wide leaves are cached only as their compacted rows: a blob is read from
** disk each time it is needed, so full wide leaves never crowd out the
** internal nodes and small rows every lookup reuses. A few recently released
** ones stay whole so neighbouring rows of one leaf share a single read. */
#define PROLLY_CACHE_WIDE_VALUE 2048
#define PROLLY_CACHE_WIDE_WINDOW_DIV 16

static SQLITE_NOINLINE void cacheTrim(ProllyCache*, i64);
static void cacheGetLruLists(ProllyCache*, ProllyCacheEntry*[5],
                             ProllyCacheEntry*[5]);

/* Internal nodes a point read descended through outlive leaves and leaf
** prefixes while they hold less than this share of the budget: a point
** read that misses one re-reads and re-verifies a chunk a leaf prefix
** cannot stand in for. A scan passes each internal node once, so the ones
** only scans touched stay with the leaves and leave the budget to the
** prefixes a repeated scan reuses. For the same reason a scan larger than
** the cache puts them back behind prefixes for the next
** PROLLY_CACHE_SCAN_HOLD lookups: point reads between its runs must not push
** out its prefixes. */
#define PROLLY_CACHE_INTERNAL_DIV 4
#define PROLLY_CACHE_EVICT_COOLDOWN 16

static void cacheBumpEvictGen(ProllyCache *cache){
  cache->bAnyChildWired = 0;
  if( ++cache->evictGen==0 ){
    ProllyCacheEntry *aHead[5], *aTail[5];
    int i;
    cacheGetLruLists(cache, aHead, aTail);
    for(i=0; i<5; i++){
      ProllyCacheEntry *p;
      for(p=aHead[i]->pLruNext; p!=aTail[i]; p=p->pLruNext){
        p->childGen = 0;
      }
    }
    cache->evictGen = 1;
  }
  cache->nEvictCooldown = PROLLY_CACHE_EVICT_COOLDOWN;
}

static SQLITE_INLINE u32 cacheHash32(const ProllyHash *hash){
  u32 h;
  memcpy(&h, hash->data, sizeof(u32));
  return h;
}

static SQLITE_INLINE int cacheHashBucket(const ProllyCache *cache, const ProllyHash *hash){
  return (int)(cacheHash32(hash) & (u32)(cache->nBucket - 1));
}

static void lruRemove(ProllyCacheEntry *pEntry){
  pEntry->pLruPrev->pLruNext = pEntry->pLruNext;
  pEntry->pLruNext->pLruPrev = pEntry->pLruPrev;
  pEntry->pLruNext = 0;
  pEntry->pLruPrev = 0;
}

/* Packed prefixes share the prefix LRU; decoded buffers can be discarded
** without losing the packed copy. */
static ProllyCacheEntry *lruHeadFor(ProllyCache *cache, ProllyCacheEntry *p){
  return p->bPointInternal ? &cache->internalHead
       : p->pPacked ? (p->pData ? &cache->lruHead : &cache->prefixHead)
       : p->node.nValuePrefix ? (p->bWideRow ? &cache->rowHead : &cache->prefixHead)
       : p->bWideFull ? &cache->wideHead : &cache->lruHead;
}

static void lruInsertHead(ProllyCache *cache, ProllyCacheEntry *pEntry){
  ProllyCacheEntry *pHead = lruHeadFor(cache, pEntry);
  pEntry->pLruNext = pHead->pLruNext;
  pEntry->pLruPrev = pHead;
  pHead->pLruNext->pLruPrev = pEntry;
  pHead->pLruNext = pEntry;
}

static SQLITE_INLINE i64 cacheEntryCVBytes(const ProllyCacheEntry *p){
  if( !p->aChunkCV ) return 0;
  return p->bInlineCV ? (i64)p->nChunkCV * 32 : (i64)sqlite3_msize(p->aChunkCV);
}

#ifdef SQLITE_DEBUG
static i64 cacheEntryBytesSlow(const ProllyCacheEntry *p){
  i64 n = (i64)sqlite3_msize((void*)p);
  if( !p->pBorrow && p->pData ) n += (i64)sqlite3_msize(p->pData);
  if( p->pPacked ) n += (i64)sqlite3_msize(p->pPacked);
  if( p->apChild ) n += (i64)sqlite3_msize(p->apChild);
  if( p->aChunkCV && !p->bInlineCV ) n += (i64)sqlite3_msize(p->aChunkCV);
  return n;
}
#endif

static SQLITE_INLINE i64 cacheEntryBytes(const ProllyCacheEntry *p){
  assert( (i64)p->nEntryBytes == cacheEntryBytesSlow(p) );
  return (i64)p->nEntryBytes;
}

static void cacheEntryFreeData(ProllyCacheEntry *p){
  if( p->pBorrow ){
    chunkStoreBorrowRelease(p->pBorrow);
    p->pBorrow = 0;
  }else{
    sqlite3_free(p->pData);
  }
  p->pData = 0;
  sqlite3_free(p->pPacked);
  p->pPacked = 0;
  sqlite3_free(p->apChild);
  p->apChild = 0;
  p->childGen = 0;
  p->nEntryBytes = 0;
  if( !p->bInlineCV ) sqlite3_free(p->aChunkCV);
  p->aChunkCV = 0;
  p->nChunkCV = 0;
  p->bInlineCV = 0;
}

/* Evicting a chunk read ahead before its cursor reached it means the main
** list cannot hold a read-ahead batch; the next reads that use read-ahead
** keep it ahead of cached prefixes. */
static void cacheNoteEvicted(ProllyCache *cache, ProllyCacheEntry *p){
  if( p->bReadAheadUnused ) cache->nReadAheadStarved = 64;
  if( p->bPointInternal ) cache->nInternal -= cacheEntryBytes(p);
}

static void cacheWideForget(ProllyCache *cache, ProllyCacheEntry *p){
  if( p->bWideFull ){
    cache->nWideFull -= cacheEntryBytes(p);
    p->bWideFull = 0;
  }
}

static void hashRemoveWithHash(
  ProllyCache *cache, ProllyCacheEntry *pEntry, u32 h32
){
  int iBucket = (int)(h32 & (u32)(cache->nBucket - 1));
  ProllyCacheEntry **pp = &cache->aBucket[iBucket];
  while( *pp ){
    if( *pp==pEntry ){
      *pp = pEntry->pHashNext;
      pEntry->pHashNext = 0;
      return;
    }
    pp = &((*pp)->pHashNext);
  }
}

static void hashRemove(ProllyCache *cache, ProllyCacheEntry *pEntry){
  hashRemoveWithHash(cache, pEntry, cacheHash32(&pEntry->hash));
}

static SQLITE_NOINLINE void cacheEntryFree(ProllyCacheEntry *pEntry){
  if( pEntry ){
    cacheEntryFreeData(pEntry);
    sqlite3_free(pEntry);
  }
}

static void cacheGetLruLists(
  ProllyCache *c,
  ProllyCacheEntry *aHead[5],
  ProllyCacheEntry *aTail[5]
){
  aHead[0] = &c->lruHead;      aTail[0] = &c->lruTail;
  aHead[1] = &c->rowHead;      aTail[1] = &c->rowTail;
  aHead[2] = &c->internalHead; aTail[2] = &c->internalTail;
  aHead[3] = &c->wideHead;     aTail[3] = &c->wideTail;
  aHead[4] = &c->prefixHead;   aTail[4] = &c->prefixTail;
}

static SQLITE_INLINE void cacheEntryInitHeader(
  ProllyCacheEntry *pEntry, const ProllyHash *hash,
  u8 *pData, void *pBorrow, u8 bTransient
){
  memcpy(pEntry->hash.data, hash->data, PROLLY_HASH_SIZE);
  pEntry->nRef = 1;
  pEntry->pHashNext = 0; pEntry->apChild = 0;
  pEntry->childGen = 0; pEntry->nEntryBytes = 0;
  pEntry->pData = pData; pEntry->aChunkCV = 0;
  pEntry->nChunkCV = 0; pEntry->bScanOnly = 0;
  pEntry->bTransient = bTransient; pEntry->bAllowPrefix = 0;
  pEntry->bReadAheadUnused = 0; pEntry->bWideFull = 0;
  pEntry->bWideRow = 0; pEntry->bPointInternal = 0; pEntry->bInlineCV = 0;
  pEntry->pPacked = 0; pEntry->pBorrow = pBorrow;
  pEntry->iTouch = 0; pEntry->pLruNext = 0; pEntry->pLruPrev = 0;
}

static SQLITE_NOINLINE u8 *cachePadOwnedRealloc(
  u8 *pData,
  int nDataPhys,
  u64 nNeed,
  ProllyCacheEntry *pEntry,
  i64 *pnAlloc,
  int *pRc
){
  u8 *pPadded = (u8*)sqlite3_realloc64(pData, nNeed);
  if( pPadded==0 ){
    sqlite3_free(pData);
    sqlite3_free(pEntry);
    if( pRc ) *pRc = SQLITE_NOMEM;
    return 0;
  }
  memset(pPadded + nDataPhys, 0, PROLLY_NODE_BUFFER_SLOP);
  if( pnAlloc ) *pnAlloc = (i64)sqlite3_msize(pPadded);
  return pPadded;
}

static SQLITE_INLINE u8 *cachePadOwnedData(
  u8 *pData,
  int nDataPhys,
  ProllyCacheEntry *pEntry,
  i64 *pnAlloc,
  int *pRc
){
  u64 nNeed = (u64)nDataPhys + PROLLY_NODE_BUFFER_SLOP;
  if( pData ){
    u64 nAlloc = sqlite3_msize(pData);
    if( nAlloc>=nNeed ){
      memset(pData + nDataPhys, 0, PROLLY_NODE_BUFFER_SLOP);
      if( pnAlloc ) *pnAlloc = (i64)nAlloc;
      return pData;
    }
  }
  return cachePadOwnedRealloc(pData, nDataPhys, nNeed, pEntry, pnAlloc, pRc);
}

static ProllyCacheEntry *cacheEntryNewOwned(
  const ProllyHash *hash,
  u8 *pData,
  int nData,
  int nDataPhys,
  int bTransient,
  int *pRc
){
  ProllyCacheEntry *pEntry;
  int rc;

  if( pRc ) *pRc = SQLITE_OK;
  if( nData<0 || nDataPhys<0 ){
    sqlite3_free(pData);
    if( pRc ) *pRc = SQLITE_CORRUPT;
    return 0;
  }
  if( nData>INT_MAX-PROLLY_NODE_BUFFER_SLOP
   || nDataPhys>INT_MAX-PROLLY_NODE_BUFFER_SLOP ){
    sqlite3_free(pData);
    if( pRc ) *pRc = SQLITE_TOOBIG;
    return 0;
  }
  pEntry = (ProllyCacheEntry *)sqlite3_malloc(sizeof(ProllyCacheEntry));
  if( pEntry==0 ){
    sqlite3_free(pData);
    if( pRc ) *pRc = SQLITE_NOMEM;
    return 0;
  }

  pData = cachePadOwnedData(pData, nDataPhys, pEntry, 0, pRc);
  if( pData==0 ) return 0;

  cacheEntryInitHeader(pEntry, hash, pData, 0, bTransient ? 1 : 0);

  rc = prollyNodeParseSparse(&pEntry->node, pData, nData, nDataPhys);
  if( rc!=SQLITE_OK ){
    if( pRc ) *pRc = rc;
    cacheEntryFree(pEntry);
    return 0;
  }

  return pEntry;
}

int prollyCacheInit(ProllyCache *cache, i64 nMaxByte){
  ProllyCacheEntry *aHead[5], *aTail[5];
  int nBucket = 16;
  int i;

  memset(cache, 0, sizeof(*cache));
  cache->nMaxByte = MAX(nMaxByte, 4096);
  cache->nPressureByte = prollyCachePressureLimit(cache->nMaxByte);
  cache->evictGen = 1;
  cache->nUsed = 0;

  while( nBucket<1024
      && (i64)nBucket*2*(i64)sizeof(*cache->aBucket)<=cache->nMaxByte/128 ){
    nBucket *= 2;
  }
  cache->nBucket = nBucket;

  cache->aBucket = (ProllyCacheEntry **)sqlite3_malloc(
    sizeof(ProllyCacheEntry *) * nBucket
  );
  if( cache->aBucket==0 ){
    return SQLITE_NOMEM;
  }
  memset(cache->aBucket, 0, sizeof(ProllyCacheEntry *) * nBucket);
  cache->nByte = sqlite3_msize(cache->aBucket);

  cacheGetLruLists(cache, aHead, aTail);
  for(i=0; i<5; i++){
    aHead[i]->pLruNext = aTail[i];
    aHead[i]->pLruPrev = 0;
    aTail[i]->pLruPrev = aHead[i];
    aTail[i]->pLruNext = 0;
  }

  return SQLITE_OK;
}

static SQLITE_INLINE ProllyCacheEntry *cacheFindWithHash(
  ProllyCache *cache, const ProllyHash *hash, u32 h32
){
  ProllyCacheEntry *pEntry;
  if( !cache->aBucket ) return 0;
  pEntry = cache->aBucket[h32 & (u32)(cache->nBucket - 1)];
  while( pEntry && memcmp(pEntry->hash.data, hash->data, PROLLY_HASH_SIZE)!=0 ){
    pEntry = pEntry->pHashNext;
  }
  return pEntry;
}

void prollyCacheTouchEntry(ProllyCache *cache, ProllyCacheEntry *pEntry){
  pEntry->iTouch = ++cache->iClock;
  if( pEntry->pLruPrev!=lruHeadFor(cache, pEntry) ){
    lruRemove(pEntry);
    lruInsertHead(cache, pEntry);
  }
  if( cache->nByte>cache->nMaxByte ) cacheTrim(cache, cache->nMaxByte);
}

void prollyCacheSetChild(
  ProllyCache *cache,
  ProllyCacheEntry *pParent,
  int slot,
  ProllyCacheEntry *pChild
){
  int nItems;
  if( pParent->bTransient || pChild->bTransient || pParent->node.level==0 ){
    return;
  }
  nItems = pParent->node.nItems;
  if( slot<0 || slot>=nItems ) return;
  if( pParent->childGen!=cache->evictGen ){
    if( cache->nEvictCooldown ){
      cache->nEvictCooldown--;
      return;
    }
    if( !pParent->apChild ){
      i64 nNeed = (i64)nItems * (i64)sizeof(ProllyCacheEntry *);
      ProllyCacheEntry **ap;
      i64 nActual;
      if( cache->nByte + nNeed > cache->nMaxByte ) return;
      if( pParent->bPointInternal
       && cache->nInternal + nNeed
          > cache->nMaxByte / PROLLY_CACHE_INTERNAL_DIV ){
        return;
      }
      sqlite3BeginBenignMalloc();
      ap = (ProllyCacheEntry **)sqlite3_malloc64((u64)nNeed);
      sqlite3EndBenignMalloc();
      if( !ap ) return;
      nActual = sqlite3_msize(ap);
      if( cache->nByte + nActual > cache->nMaxByte
       || (pParent->bPointInternal
           && cache->nInternal + nActual
              > cache->nMaxByte / PROLLY_CACHE_INTERNAL_DIV) ){
        sqlite3_free(ap);
        return;
      }
      pParent->apChild = ap;
      pParent->nEntryBytes += (u32)nActual;
      cache->nByte += nActual;
      if( pParent->bPointInternal ) cache->nInternal += nActual;
    }
    memset(pParent->apChild, 0, (size_t)nItems * sizeof(ProllyCacheEntry *));
    pParent->childGen = cache->evictGen;
    cache->bAnyChildWired = 1;
  }
  pParent->apChild[slot] = pChild;
}

void prollyCacheSetChunkCVs(
  ProllyCache *cache,
  ProllyCacheEntry *pEntry,
  const u8 *aCVs,
  int nCVs
){
  i64 nNeed, nActual;
  u8 *pCopy;
  if( !cache || !pEntry || !aCVs || nCVs<2 || nCVs>PROLLY_HASH_MAX_CVS ){
    return;
  }
  if( pEntry->aChunkCV || pEntry->bTransient || pEntry->node.nValuePrefix
   || !pEntry->pData ){
    return;
  }
  nNeed = (i64)nCVs * 32;
  if( (i64)sqlite3_msize(pEntry) >= (i64)sizeof(ProllyCacheEntry) + nNeed ){
    pEntry->aChunkCV = (u8 *)(pEntry + 1);
    memcpy(pEntry->aChunkCV, aCVs, (size_t)nNeed);
    pEntry->nChunkCV = (u8)nCVs;
    pEntry->bInlineCV = 1;
    cache->nCVByte += nNeed;
    return;
  }
  if( cache->nByte + nNeed > cache->nMaxByte ) return;
  if( pEntry->bPointInternal
   && cache->nInternal + nNeed
      > cache->nMaxByte / PROLLY_CACHE_INTERNAL_DIV ){
    return;
  }
  sqlite3BeginBenignMalloc();
  pCopy = (u8 *)sqlite3_malloc64((u64)nNeed);
  sqlite3EndBenignMalloc();
  if( !pCopy ) return;
  nActual = (i64)sqlite3_msize(pCopy);
  if( cache->nByte + nActual > cache->nMaxByte
   || (pEntry->bPointInternal
       && cache->nInternal + nActual
          > cache->nMaxByte / PROLLY_CACHE_INTERNAL_DIV) ){
    sqlite3_free(pCopy);
    return;
  }
  memcpy(pCopy, aCVs, (size_t)nNeed);
  pEntry->aChunkCV = pCopy;
  pEntry->nChunkCV = (u8)nCVs;
  pEntry->bInlineCV = 0;
  pEntry->nEntryBytes += (u32)nActual;
  cache->nByte += nActual;
  cache->nCVByte += nActual;
  if( pEntry->bPointInternal ) cache->nInternal += nActual;
  if( pEntry->bWideFull ) cache->nWideFull += nActual;
}

void prollyCacheDemote(ProllyCache *cache, ProllyCacheEntry *pEntry){
  if( !cache || !pEntry || pEntry->bTransient || !pEntry->pLruNext
   || pEntry->pPacked || pEntry->node.nValuePrefix ){
    return;
  }
  if( pEntry->bPointInternal ){
    cache->nInternal -= cacheEntryBytes(pEntry);
    pEntry->bPointInternal = 0;
  }
  cacheWideForget(cache, pEntry);
  pEntry->bAllowPrefix = 0;
  if( pEntry->pLruNext!=&cache->lruTail ){
    lruRemove(pEntry);
    pEntry->pLruNext = &cache->lruTail;
    pEntry->pLruPrev = cache->lruTail.pLruPrev;
    cache->lruTail.pLruPrev->pLruNext = pEntry;
    cache->lruTail.pLruPrev = pEntry;
  }
}

static u16 cacheComputeCommonPrefix(const u8 *pA, const u8 *pB, u32 maxLen){
  u32 n = 0;
  if( maxLen>0xffffU ) maxLen = 0xffffU;
  while( n + 8 <= maxLen ){
    u64 a = PROLLY_GET_U64(pA + n);
    u64 b = PROLLY_GET_U64(pB + n);
    if( a!=b ){
#if PROLLY_LITTLE_ENDIAN && (defined(__GNUC__) || defined(__clang__))
      n += (u32)(__builtin_ctzll(a ^ b) >> 3);
#else
      while( pA[n]==pB[n] ) n++;
#endif
      return (u16)n;
    }
    n += 8;
  }
  while( n<maxLen && pA[n]==pB[n] ) n++;
  return (u16)n;
}

int prollyCacheInitSplicedLeafNode(
  ProllyNode *pOut, const ProllyNode *pOld, u8 flags,
  const u8 *pData, int nData, int idx, int isIns, int nInsKey
){
  int nOld = (int)pOld->nItems;
  int nNew = isIns ? nOld + 1 : nOld - 1;
  u8 nodeFlags = (u8)(flags & (u8)~PROLLY_NODE_SUBTREE_COUNTS);
  u16 fixedKeyLen, minKeyLen;
  u32 nOff, totalKeyBytes;

  if( nNew<=0 || !pData ) return 0;
  if( pOld->fixedKeyLen>0 && (!isIns || nInsKey==(int)pOld->fixedKeyLen) ){
    fixedKeyLen = pOld->fixedKeyLen;
    minKeyLen = pOld->fixedKeyLen;
  }else if( isIns && nOld>=2 && pOld->minKeyLen>0 && pOld->minKeyLen<0xffffU
         && nInsKey>0 && nInsKey<0xffff ){
    fixedKeyLen = 0;
    minKeyLen = (u16)(nInsKey < (int)pOld->minKeyLen
                      ? nInsKey : (int)pOld->minKeyLen);
  }else{
    return 0;
  }

  memset(pOut, 0, sizeof(*pOut));
  nOff = (u32)(nNew + 1) * 4;
  pOut->pData = pData;
  pOut->nData = nData;
  pOut->nDataPhys = nData;
  pOut->level = 0;
  pOut->flags = nodeFlags;
  pOut->nItems = (u16)nNew;
  pOut->fixedKeyLen = fixedKeyLen;
  pOut->minKeyLen = minKeyLen;
  pOut->pKeyOff = pData + 8;
  pOut->pValOff = pData + 8 + nOff;
  pOut->pKeyData = pData + 8 + nOff * 2;
  totalKeyBytes = prollyNodeOffset(pOut->pKeyOff, nNew);
  pOut->pValData = pOut->pKeyData + totalKeyBytes;
  if( (nodeFlags & PROLLY_NODE_BLOBKEY) && nNew>=2 && minKeyLen>0 ){
    int bEndsUnchanged = (!isIns && idx>0 && idx<nOld - 1)
                      || (isIns && idx>0 && idx<nOld);
    if( bEndsUnchanged && minKeyLen>=pOld->commonPrefixLen ){
      pOut->commonPrefixLen = pOld->commonPrefixLen;
    }else{
      u32 lastOff = prollyNodeOffset(pOut->pKeyOff, nNew - 1);
      pOut->commonPrefixLen = cacheComputeCommonPrefix(
          pOut->pKeyData, pOut->pKeyData + lastOff, minKeyLen);
    }
  }
  return 1;
}

const ProllyNode *prollyCacheInitPatchedInternalNode(
  ProllyNode *pTmp, const ProllyNode *pOld, int idx1, const u8 *pReplaceKey
){
  if( !pReplaceKey || (pOld->flags & PROLLY_NODE_INTKEY) ){
    return pOld;
  }
  *pTmp = *pOld;
  if( pOld->nItems>=2 && pOld->minKeyLen>0
   && (idx1==0 || idx1==(int)pOld->nItems - 1) ){
    u32 lastOff = prollyNodeOffset(pOld->pKeyOff, pOld->nItems - 1);
    const u8 *pK0 = (idx1==0) ? pReplaceKey : pOld->pKeyData;
    const u8 *pKL = (idx1==(int)pOld->nItems - 1)
                  ? pReplaceKey : (pOld->pKeyData + lastOff);
    pTmp->commonPrefixLen = cacheComputeCommonPrefix(pK0, pKL, pOld->minKeyLen);
  }
  return pTmp;
}

static SQLITE_NOINLINE int cacheDecodePacked(
  ProllyCache *cache,
  ProllyCacheEntry *pEntry
){
  ProllyNode node;
  int nPrefix = pEntry->node.nValuePrefix;
  int n = pEntry->node.nDataPhys;
  int nHead = n - pEntry->node.nItems
              * (PROLLY_CACHE_SHARED_PREFIX + PROLLY_NODE_BUFFER_SLOP);
  int nVar = 0, i, j;
  u8 aPos[PROLLY_CACHE_SHARED_PREFIX];
  const u8 *p = pEntry->pPacked + nHead;
  u32 mask = PROLLY_GET_U32(p);
  u8 *pData;
  sqlite3BeginBenignMalloc();
  pData = sqlite3_malloc(n + PROLLY_NODE_BUFFER_SLOP);
  sqlite3EndBenignMalloc();
  if( !pData ) return 0;
  memcpy(pData, pEntry->pPacked, nHead);
  for(i=0; i<PROLLY_CACHE_SHARED_PREFIX; i++){
    if( mask & ((u32)1<<i) ) aPos[nVar++] = i;
  }
  p += 4 + PROLLY_CACHE_SHARED_PREFIX;
  for(i=0; i<pEntry->node.nItems; i++){
    u8 *pRow = pData + nHead
             + i * (PROLLY_CACHE_SHARED_PREFIX + PROLLY_NODE_BUFFER_SLOP);
    memcpy(pRow, pEntry->pPacked + nHead + 4, PROLLY_CACHE_SHARED_PREFIX);
    for(j=0; j<nVar; j++) pRow[aPos[j]] = *p++;
    memset(pRow + PROLLY_CACHE_SHARED_PREFIX, 0, PROLLY_NODE_BUFFER_SLOP);
  }
  assert( p <= pEntry->pPacked + sqlite3_msize(pEntry->pPacked) );
  memset(pData + n, 0, PROLLY_NODE_BUFFER_SLOP);
  if( prollyNodeParseSparse(&node, pData, pEntry->node.nData, n)!=SQLITE_OK ){
    sqlite3_free(pData);
    return 0;
  }
  node.nValuePrefix = nPrefix;
  pEntry->node = node;
  pEntry->pData = pData;
  {
    i64 nDataSz = (i64)sqlite3_msize(pData);
    pEntry->nEntryBytes += (u32)nDataSz;
    cache->nByte += nDataSz;
  }
  return 1;
}

static SQLITE_NOINLINE ProllyCacheEntry *cacheTouchAndReturn(
  ProllyCache *cache, ProllyCacheEntry *pEntry
){
  prollyCacheTouchEntry(cache, pEntry);
  return pEntry;
}

static SQLITE_NOINLINE ProllyCacheEntry *cacheGetDecodedCounted(
  ProllyCache *cache, ProllyCacheEntry *pEntry, int bScan
){
  if( !cacheDecodePacked(cache, pEntry) ){
    prollyStatAdd(cache->pStats, nCacheMiss, 1);
    return 0;
  }
  if( !bScan
   && (pEntry->bScanOnly & (PROLLY_CACHE_SCAN_ONLY|PROLLY_CACHE_SCAN_DROP)) ){
    pEntry->bScanOnly &= (u8)~(PROLLY_CACHE_SCAN_ONLY|PROLLY_CACHE_SCAN_DROP);
  }
  pEntry->nRef++;
  if( pEntry->bReadAheadUnused ){
    if( cache->nReadAheadStarved ) cache->nReadAheadStarved--;
    pEntry->bReadAheadUnused = 0;
  }
  prollyStatAdd(cache->pStats, nCacheHit, 1);
  prollyCacheTouchEntry(cache, pEntry);
  return pEntry;
}

static SQLITE_INLINE ProllyCacheEntry *cacheGetCounted(
  ProllyCache *cache, const ProllyHash *hash, int bScan, int bPrefix
){
  ProllyCacheEntry *pEntry = cacheFindWithHash(cache, hash, cacheHash32(hash));
  if( bScan ) cache->nScanHold = PROLLY_CACHE_SCAN_HOLD;
  else if( cache->nScanHold ) cache->nScanHold--;
  if( !pEntry || (!bPrefix && pEntry->node.nValuePrefix) ){
    prollyStatAdd(cache->pStats, nCacheMiss, 1);
    return 0;
  }
  if( !pEntry->pData ){
    if( pEntry->pPacked ){
      return cacheGetDecodedCounted(cache, pEntry, bScan);
    }
  }
  /* A point read is not a large scan. A write scan's mark stays, so its
  ** leaf can still drop a text key when it is evicted. */
  if( !bScan
   && (pEntry->bScanOnly & (PROLLY_CACHE_SCAN_ONLY|PROLLY_CACHE_SCAN_DROP)) ){
    pEntry->bScanOnly &= (u8)~(PROLLY_CACHE_SCAN_ONLY|PROLLY_CACHE_SCAN_DROP);
  }
  pEntry->nRef++;
  if( pEntry->bReadAheadUnused ){
    if( cache->nReadAheadStarved ) cache->nReadAheadStarved--;
    pEntry->bReadAheadUnused = 0;
  }
  prollyStatAdd(cache->pStats, nCacheHit, 1);
  if( prollyCacheUnderPressure(cache) ){
    return cacheTouchAndReturn(cache, pEntry);
  }
  return pEntry;
}

ProllyCacheEntry *prollyCacheGet(ProllyCache *cache, const ProllyHash *hash){
  return cacheGetCounted(cache, hash, 0, 0);
}

ProllyCacheEntry *prollyCacheGetForScan(ProllyCache *cache, const ProllyHash *hash){
  return cacheGetCounted(cache, hash, 1, 0);
}

ProllyCacheEntry *prollyCacheGetPrefix(
  ProllyCache *cache, const ProllyHash *hash, int bScan
){
  return cacheGetCounted(cache, hash, bScan, 1);
}

/* Header must sit inside n. Field 0's payload may extend past n. */
static int prefixHeaderField0(
  const u8 *p, int n, int *pHdr, int *pLen, int *pType
){
  u64 hdrSize = 0, serial = 0;
  int nHdrB, nSerB, nLen;
  if( n<=0 ) return 0;
  nHdrB = dlReadVarint(p, p+n, &hdrSize);
  if( nHdrB<=0 || hdrSize<(u64)nHdrB || hdrSize>(u64)n
   || hdrSize>(u64)INT_MAX ){
    return 0;
  }
  nSerB = dlReadVarint(p+nHdrB, p+(int)hdrSize, &serial);
  if( nSerB<=0 || serial>0xffffffffu ) return 0;
  nLen = dlSerialTypeLen(serial);
  if( nLen<0 ) return 0;
  *pHdr = (int)hdrSize;
  *pLen = nLen;
  *pType = (int)serial;
  return 1;
}

/* Unescaped ASC text with no embedded NUL. *pn is the plain length. */
static int plainTextField0(const u8 *pKey, int nKey, const u8 **pp, int *pn){
  int i;
  if( nKey<3 || pKey[0]!=SORTKEY_TEXT ) return 0;
  for(i=1; i+1<nKey; i++){
    if( pKey[i]==0 ){
      if( pKey[i+1]!=0 ) return 0;
      if( i+2!=nKey && !sortKeyByteStartsField(pKey[i+2]) ) return 0;
      *pp = pKey+1;
      *pn = i-1;
      return 1;
    }
  }
  return 0;
}

static int keyField0Matches(
  const u8 *pKey, int nKey, const u8 *pField, int nField, int serial,
  ProllyStats *pStats
){
  const u8 *pPlain;
  int nPlain;
  SortKeyField field;
  u8 aPlain[PROLLY_PREFIX_ELIDE_MAX];
  if( plainTextField0(pKey, nKey, &pPlain, &nPlain) ){
    if( serial<13 || (serial&1)==0 ) return 0;
    return nPlain==nField && memcmp(pPlain, pField, nField)==0;
  }
  if( sortKeyFieldAt(pKey, nKey, 0, 0, &field, 0, pStats)!=SQLITE_OK ){
    return 0;
  }
  /* nData is uninitialized for numeric and NULL keys. */
  if( field.eType==SORTKEY_TEXT ){
    if( serial<13 || (serial&1)==0 ) return 0;
  }else if( field.eType==SORTKEY_BLOB ){
    if( serial<12 || (serial&1)!=0 ) return 0;
  }else{
    return 0;
  }
  if( field.nData!=nField || nField>PROLLY_PREFIX_ELIDE_MAX ) return 0;
  sortKeyFieldCopy(&field, aPlain);
  return memcmp(aPlain, pField, nField)==0;
}

/* True when a raw prefix would be spent on a long field 0 that the key
** already holds, and the value continues past that prefix. */
static int rowElidesFirstField(
  const u8 *pKey, int nKey, const u8 *pVal, int nVal, int nPrefix, int *pLen,
  ProllyStats *pStats
){
  int hdr, flen, typ;
  if( nVal<=nPrefix ) return 0;
  if( !prefixHeaderField0(pVal, nVal, &hdr, &flen, &typ) ) return 0;
  if( hdr<=0 || hdr>nPrefix ) return 0;
  if( flen<PROLLY_PREFIX_ELIDE_MIN || flen>PROLLY_PREFIX_ELIDE_MAX ) return 0;
  if( nPrefix+flen>PROLLY_PREFIX_EXPAND ) return 0;
  if( (i64)hdr+(i64)flen>nVal ) return 0;
  if( !keyField0Matches(pKey, nKey, pVal+hdr, flen, typ, pStats) ) return 0;
  *pLen = flen;
  return 1;
}

int prollyCacheExpandElidedPrefix(
  const ProllyNode *pNode, int iItem,
  u8 *pOut, int nOutCap, int *pnAvail, ProllyStats *pStats
){
  const u8 *pStored, *pKey, *pPlain;
  int nVal, nAvail, nKey, hdr, flen, nPlain, nLogical, nTail;
  SortKeyField field;
  u8 aPlain[PROLLY_PREFIX_ELIDE_MAX];

  *pnAvail = 0;
  if( (pNode->flags & PROLLY_NODE_PREFIX_ELIDE)==0 || nOutCap<=0 ){
    return SQLITE_NOTFOUND;
  }
  prollyNodeValueSpan(pNode, iItem, &pStored, &nVal, &nAvail);
  prollyNodeKey(pNode, iItem, &pKey, &nKey);
  if( nAvail<=0 || !pStored || !pKey ) return SQLITE_NOTFOUND;
  {
    int typ = 0;
    if( !prefixHeaderField0(pStored, nAvail, &hdr, &flen, &typ) || typ<12 ){
      return SQLITE_NOTFOUND;
    }
  }
  if( hdr<=0 || hdr>nAvail || flen<1 || flen>PROLLY_PREFIX_ELIDE_MAX ){
    return SQLITE_NOTFOUND;
  }
  if( hdr+flen>nOutCap ) return SQLITE_NOTFOUND;
  nLogical = nAvail+flen;
  if( nLogical>nVal ) nLogical = nVal;
  if( nLogical>nOutCap || nLogical<hdr+flen ) return SQLITE_NOTFOUND;
  if( plainTextField0(pKey, nKey, &pPlain, &nPlain) && nPlain==flen ){
    /* Key text is already the field bytes. */
  }else{
    if( sortKeyFieldAt(pKey, nKey, 0, 0, &field, 0, pStats)!=SQLITE_OK ){
      return SQLITE_NOTFOUND;
    }
    if( field.eType!=SORTKEY_TEXT && field.eType!=SORTKEY_BLOB ){
      return SQLITE_NOTFOUND;
    }
    if( field.nData!=flen ) return SQLITE_NOTFOUND;
    sortKeyFieldCopy(&field, aPlain);
    pPlain = aPlain;
  }
  memcpy(pOut, pStored, hdr);
  memcpy(pOut+hdr, pPlain, flen);
  nTail = nLogical-hdr-flen;
  if( nTail>nAvail-hdr ) nTail = nAvail-hdr;
  if( nTail>0 ) memcpy(pOut+hdr+flen, pStored+hdr, nTail);
  else nTail = 0;
  *pnAvail = hdr+flen+nTail;
  return SQLITE_OK;
}

static void cacheClearChunkCVs(ProllyCache *cache, ProllyCacheEntry *pEntry){
  if( !pEntry->aChunkCV ) return;
  cache->nCVByte -= cacheEntryCVBytes(pEntry);
  if( !pEntry->bInlineCV ){
    i64 nCV = (i64)sqlite3_msize(pEntry->aChunkCV);
    cache->nByte -= nCV;
    pEntry->nEntryBytes -= (u32)nCV;
    sqlite3_free(pEntry->aChunkCV);
  }
  pEntry->aChunkCV = 0;
  pEntry->nChunkCV = 0;
  pEntry->bInlineCV = 0;
}

static int cacheKeepPrefixes(ProllyCache *cache, ProllyCacheEntry *pEntry){
  ProllyNode *pNode = &pEntry->node;
  int nHead, nCompact, nPrefix, nStride, nAverage, i;
  int nBasePrefix;
  int bElide = 0;
  u8 *pPacked = 0;
  u8 *pData;
  if( pEntry->pBorrow ) return 0;
  if( pEntry->pPacked ){
    i64 nDataSz;
    if( !pEntry->pData ) return 0;
    nDataSz = (i64)sqlite3_msize(pEntry->pData);
    cache->nByte -= nDataSz;
    pEntry->nEntryBytes -= (u32)nDataSz;
    sqlite3_free(pEntry->pData);
    pEntry->pData = 0;
    cacheBumpEvictGen(cache);
    lruRemove(pEntry);
    lruInsertHead(cache, pEntry);
    return 1;
  }
  if( !pEntry->bAllowPrefix || pNode->level || pNode->nItems==0 ) return 0;
  /* A scan whose compacted rows cannot fit anyway would only push out what
  ** other reads reuse. */
  if( (pEntry->bScanOnly & (PROLLY_CACHE_SCAN_ONLY|PROLLY_CACHE_SCAN_DROP
                            |PROLLY_CACHE_SCAN_KEEP))
      ==(PROLLY_CACHE_SCAN_ONLY|PROLLY_CACHE_SCAN_DROP) ){
    return 0;
  }
  if( pNode->nValuePrefix ){
    if( pNode->nValuePrefix!=PROLLY_NODE_VALUE_PREFIX ) return 0;
  }else if( pNode->nDataPhys!=pNode->nData ) return 0;
  nHead = (int)(pNode->pValData - pNode->pData);
  if( nHead>pNode->nData/4 ) return 0;
  nAverage = (pNode->nData-nHead)/pNode->nItems;
  /* A narrow leaf only point reads touched keeps a 16-byte prefix, which
  ** rarely holds what the next lookup reads and pushes out the internal
  ** nodes those lookups reuse. Wider leaves keep prefixes that do serve
  ** their leading columns. */
  if( !pNode->nValuePrefix && nAverage<512
   && (pEntry->bScanOnly & (PROLLY_CACHE_SCAN_ONLY|PROLLY_CACHE_SCAN_KEEP))==0 ){
    return 0;
  }
  nBasePrefix = pNode->nValuePrefix ? PROLLY_NODE_VALUE_PREFIX/2
              : nAverage>=4096 ? PROLLY_NODE_VALUE_PREFIX
              : nAverage>=512 ? 32 : 16;
  /* A write scan drops the text key below instead of sharing a raw prefix.
  ** The shorter slot then reaches the column that scan reads next. */
  nPrefix = (pEntry->bScanOnly & PROLLY_CACHE_SCAN_ONLY)
         && (pEntry->bScanOnly & PROLLY_CACHE_SCAN_KEEP)==0
         && nAverage>=128 && nAverage<=1024
          ? PROLLY_CACHE_SHARED_PREFIX : nBasePrefix;
  nStride = nPrefix + PROLLY_NODE_BUFFER_SLOP;
  nCompact = nHead + pNode->nItems*nStride;
  if( nCompact>pNode->nData/4 && nPrefix!=nBasePrefix ){
    nPrefix = nBasePrefix;
    nStride = nPrefix+PROLLY_NODE_BUFFER_SLOP;
    nCompact = nHead+pNode->nItems*nStride;
  }
  if( nCompact>pNode->nData/4 ) return 0;
  assert( pEntry->nRef==0 );
  if( (pEntry->bScanOnly & PROLLY_CACHE_SCAN_ONLY)
   && (pEntry->bScanOnly & PROLLY_CACHE_SCAN_KEEP)==0
   && nPrefix==PROLLY_CACHE_SHARED_PREFIX
   && nAverage>=128 && nAverage<=1024 ){
    u32 mask = 0;
    u8 aDiff[PROLLY_CACHE_SHARED_PREFIX] = {0};
    u8 aPos[PROLLY_CACHE_SHARED_PREFIX];
    u8 aFirst[PROLLY_CACHE_SHARED_PREFIX] = {0};
    int nVar = 0, j, n, nVal, nAvail;
    const u8 *pVal;
    prollyNodeValueSpan(pNode, 0, &pVal, &nVal, &nAvail);
    memcpy(aFirst, pVal, MIN(nAvail, PROLLY_CACHE_SHARED_PREFIX));

    for(i=1; i<pNode->nItems; i++){
      u8 aShort[PROLLY_CACHE_SHARED_PREFIX] = {0};
      prollyNodeValueSpan(pNode, i, &pVal, &nVal, &nAvail);
      if( nAvail<PROLLY_CACHE_SHARED_PREFIX ){
        memcpy(aShort, pVal, nAvail);
        pVal = aShort;
      }
      for(j=0; j<PROLLY_CACHE_SHARED_PREFIX; j++){
        aDiff[j] |= aFirst[j]^pVal[j];
      }
    }
    for(j=0; j<PROLLY_CACHE_SHARED_PREFIX; j++){
      if( aDiff[j] ){
        mask |= (u32)1<<j;
        aPos[nVar++] = j;
      }
    }
    n = nHead+4+PROLLY_CACHE_SHARED_PREFIX+pNode->nItems*nVar;
    sqlite3BeginBenignMalloc();
    pPacked = n<=nCompact*3/4 ? sqlite3_malloc(n) : 0;
    sqlite3EndBenignMalloc();
    if( pPacked ){
      u8 *p = pPacked+nHead+4+PROLLY_CACHE_SHARED_PREFIX;
      memcpy(pPacked, pEntry->pData, nHead);
      PROLLY_PUT_U32(pPacked+nHead, mask);
      memcpy(pPacked+nHead+4, aFirst, PROLLY_CACHE_SHARED_PREFIX);
      for(i=0; i<pNode->nItems; i++){
        prollyNodeValueSpan(pNode, i, &pVal, &nVal, &nAvail);
        for(j=0; j<nVar; j++) *p++ = aPos[j]<nAvail ? pVal[aPos[j]] : 0;
      }
    }
  }
  pData = pPacked;
  if( !pPacked ){
    nPrefix = nBasePrefix;
    /* A raw prefix stops inside a long text primary key. Drop that field:
    ** the leaf key still has it, and the same slot then reaches later columns.
    ** Shared packing above already kept a dense raw prefix when it paid off.
    ** Point lookups stay raw: a following payload fetch would rebuild the
    ** record and then read the leaf anyway. */
    if( (pEntry->bScanOnly & (PROLLY_CACHE_SCAN_ONLY|PROLLY_CACHE_SCAN_KEEP))
     && !pNode->nValuePrefix && (pNode->flags & PROLLY_NODE_BLOBKEY)
     && (nPrefix==16 || nPrefix==32) ){
      int nElide = nAverage<PROLLY_CACHE_WIDE_VALUE ? 16 : nPrefix;
      bElide = 1;
      for(i=0; i<pNode->nItems; i++){
        const u8 *pKey, *pVal;
        int nKey, nVal, nAvail, flen = 0;
        prollyNodeKey(pNode, i, &pKey, &nKey);
        prollyNodeValueSpan(pNode, i, &pVal, &nVal, &nAvail);
        (void)nVal;
        if( !rowElidesFirstField(pKey, nKey, pVal, nAvail, nPrefix, &flen,
                                 cache->pStats) ){
          bElide = 0;
          break;
        }
        if( pVal[0]>nElide ) nElide = nPrefix;
      }
      if( bElide ) nPrefix = nElide;
    }
    nStride = nPrefix+(bElide ? 0 : PROLLY_NODE_BUFFER_SLOP);
    nCompact = nHead+pNode->nItems*nStride;
    sqlite3BeginBenignMalloc();
    pData = sqlite3_malloc(nCompact+PROLLY_NODE_BUFFER_SLOP);
    sqlite3EndBenignMalloc();
    if( !pData ) return 0;
    memcpy(pData, pEntry->pData, nHead);
    for(i=0; i<pNode->nItems; i++){
      const u8 *pVal;
      int nVal, nAvail;
      u8 *pDest = pData+nHead+i*nStride;
      prollyNodeValueSpan(pNode, i, &pVal, &nVal, &nAvail);
      if( bElide ){
        int hdr = 0, flen = 0, typ = 0, nTail, nHave;
        if( !prefixHeaderField0(pVal, nAvail, &hdr, &flen, &typ) ){
          sqlite3_free(pData);
          return 0;
        }
        memcpy(pDest, pVal, hdr);
        nTail = nPrefix-hdr;
        nHave = nAvail-(hdr+flen);
        if( nHave<0 ) nHave = 0;
        if( nTail>nHave ) nTail = nHave;
        if( nTail>0 ) memcpy(pDest+hdr, pVal+hdr+flen, nTail);
        memset(pDest+hdr+(nTail>0 ? nTail : 0), 0,
               nStride-(hdr+(nTail>0 ? nTail : 0)));
      }else{
        nVal = MIN(nAvail, nPrefix);
        memcpy(pDest, pVal, nVal);
        memset(pDest+nVal, 0, nStride-nVal);
      }
    }
    memset(pData+nCompact, 0, PROLLY_NODE_BUFFER_SLOP);
  }
  cacheWideForget(cache, pEntry);
  cacheClearChunkCVs(cache, pEntry);
  pNode->pKeyOff = pData + (pNode->pKeyOff-pNode->pData);
  pNode->pValOff = pData + (pNode->pValOff-pNode->pData);
  pNode->pKeyData = pData + (pNode->pKeyData-pNode->pData);
  pNode->pValData = pData + nHead;
  pNode->pData = pData;
  pNode->nDataPhys = nCompact;
  if( !pNode->nValuePrefix && nAverage>=PROLLY_CACHE_WIDE_VALUE ){
    pEntry->bWideRow = 1;
  }
  pNode->nValuePrefix = nPrefix;
  if( bElide ) pNode->flags |= PROLLY_NODE_PREFIX_ELIDE;
  else pNode->flags = (u8)(pNode->flags & (u8)~PROLLY_NODE_PREFIX_ELIDE);
  {
    i64 delta = (i64)sqlite3_msize(pData) - (i64)sqlite3_msize(pEntry->pData);
    cache->nByte += delta;
    pEntry->nEntryBytes = (u32)((i64)pEntry->nEntryBytes + delta);
  }
  sqlite3_free(pEntry->pData);
  pEntry->pData = pData;
  if( pPacked ){
    pEntry->pPacked = pPacked;
    cache->nSharedPrefix++;
    pEntry->pData = 0;
  }

  cacheBumpEvictGen(cache);
  lruRemove(pEntry);
  lruInsertHead(cache, pEntry);
  return 1;
}

/* The least a leaf shaped like pNode costs once compacted, or 0 when such a
** leaf is never compacted. */
i64 prollyCacheCompactBytes(const ProllyNode *pNode){
  int nHead, nAverage, nPrefix;
  i64 nCompact;
  if( pNode->level || pNode->nItems==0 ) return 0;
  nHead = (int)(pNode->pValData - pNode->pData);
  if( nHead>pNode->nData/4 ) return 0;
  nAverage = (pNode->nData-nHead)/pNode->nItems;
  if( nAverage>=128 && nAverage<=1024 ){
    nCompact = nHead + 4 + PROLLY_CACHE_SHARED_PREFIX;
  }else{
    nPrefix = nAverage>=4096 ? PROLLY_NODE_VALUE_PREFIX
            : nAverage>=512 ? 32 : 16;
    if( nAverage<PROLLY_CACHE_WIDE_VALUE
     && (pNode->flags & PROLLY_NODE_BLOBKEY) ) nPrefix = 16;
    nCompact = nHead + (i64)pNode->nItems*(nPrefix
        + ((pNode->flags & PROLLY_NODE_BLOBKEY) && nPrefix<=32
           ? 0 : PROLLY_NODE_BUFFER_SLOP));
    if( nCompact>pNode->nData/4 ) return 0;
  }
  return nCompact + (i64)sizeof(ProllyCacheEntry);
}

void prollyCacheReleaseScan(ProllyCache *cache, ProllyCacheEntry *entry){
  if( (entry->bScanOnly & PROLLY_CACHE_SCAN_ONLY) && !entry->bTransient
   && !entry->bWideFull && entry->nRef==1
   && entry->node.level==0 && !entry->node.nValuePrefix ){
    lruRemove(entry);
    entry->pLruNext = &cache->lruTail;
    entry->pLruPrev = cache->lruTail.pLruPrev;
    cache->lruTail.pLruPrev->pLruNext = entry;
    cache->lruTail.pLruPrev = entry;
  }
  prollyCacheRelease(cache, entry);
}

static ProllyCacheEntry *cacheOldestUnpinned(
  ProllyCacheEntry *pHead, ProllyCacheEntry *pTail
){
  ProllyCacheEntry *pEntry = pTail->pLruPrev;
  while( pEntry!=pHead ){
    if( pEntry->nRef==0 ) return pEntry;
    pEntry = pEntry->pLruPrev;
  }
  return 0;
}

/* The oldest unpinned prefix, looking only at the tail of the prefix list. */
static ProllyCacheEntry *cacheStalePrefixCandidate(ProllyCache *cache){
  ProllyCacheEntry *pEntry = cache->prefixTail.pLruPrev;
  int n = 0;
  while( pEntry!=&cache->prefixHead && n++<16 ){
    if( pEntry->nRef==0 ){
      return pEntry;
    }
    pEntry = pEntry->pLruPrev;
  }
  return 0;
}

static ProllyCacheEntry *cacheRowCandidate(ProllyCache *cache){
  return cacheOldestUnpinned(&cache->rowHead, &cache->rowTail);
}

static ProllyCacheEntry *cacheInternalCandidate(ProllyCache *cache){
  return cacheOldestUnpinned(&cache->internalHead, &cache->internalTail);
}

static void cacheEvictUnlinkData(ProllyCache *cache, ProllyCacheEntry *pEntry){
  if( pEntry->bReadAheadUnused ){
    prollyStatAdd(cache->pStats, nReadAheadUnused, 1);
  }
  cacheNoteEvicted(cache, pEntry);
  cacheWideForget(cache, pEntry);
  lruRemove(pEntry);
  hashRemove(cache, pEntry);
  cache->nByte -= cacheEntryBytes(pEntry);
  cache->nCVByte -= cacheEntryCVBytes(pEntry);
  if( pEntry->pPacked ) cache->nSharedPrefix--;
  cache->nUsed--;
  cacheEntryFreeData(pEntry);
  cacheBumpEvictGen(cache);
}

static SQLITE_NOINLINE ProllyCacheEntry *cacheEvictOne(ProllyCache *cache){
  ProllyCacheEntry *pEntry = 0;
  if( !cache->nScanHold
   && cache->nInternal>cache->nMaxByte/PROLLY_CACHE_INTERNAL_DIV ){
    pEntry = cacheInternalCandidate(cache);
  }
  if( !pEntry ){
    ProllyCacheEntry *pRow = cacheRowCandidate(cache);
    pEntry = cacheOldestUnpinned(&cache->lruHead, &cache->lruTail);
    if( !pEntry && cache->nScanHold ) pEntry = cacheInternalCandidate(cache);
    if( pRow && (!pEntry || (u32)(pRow->iTouch - pEntry->iTouch)>=0x80000000u) ){
      pEntry = pRow;
    }else if( !pEntry ){
      pEntry = cacheOldestUnpinned(&cache->prefixHead, &cache->prefixTail);
    }
    if( !pEntry ) pEntry = cacheInternalCandidate(cache);
  }
  if( pEntry && pEntry->bReadAheadUnused && cache->nReadAheadStarved ){
    ProllyCacheEntry *pPrefix = cacheStalePrefixCandidate(cache);
    if( pPrefix ) pEntry = pPrefix;
  }
  if( pEntry && cacheKeepPrefixes(cache, pEntry) ) return 0;
  if( pEntry ){
    cacheEvictUnlinkData(cache, pEntry);
  }
  return pEntry;
}

static void cacheEvictEntry(ProllyCache *cache, ProllyCacheEntry *pEntry){
  cacheEvictUnlinkData(cache, pEntry);
  sqlite3_free(pEntry);
}

static SQLITE_NOINLINE void cacheDrainWide(
  ProllyCache *cache, i64 nCap, i64 nMaxByte
){
  ProllyCacheEntry *pEntry = cache->wideTail.pLruPrev;
  while( pEntry!=&cache->wideHead
      && (cache->nWideFull>nCap || cache->nByte>nMaxByte) ){
    ProllyCacheEntry *pPrev = pEntry->pLruPrev;
    if( pEntry->nRef==0 ){
      cacheWideForget(cache, pEntry);
      if( !cacheKeepPrefixes(cache, pEntry) ){
        lruRemove(pEntry);
        lruInsertHead(cache, pEntry);
      }
    }
    pEntry = pPrev;
  }
}

static void cacheTrimList(ProllyCache *cache, ProllyCacheEntry *pHead,
                          ProllyCacheEntry *pTail, i64 nMaxByte){
  ProllyCacheEntry *pEntry = pTail->pLruPrev;
  while( cache->nByte>nMaxByte && pEntry!=pHead ){
    ProllyCacheEntry *pPrev = pEntry->pLruPrev;
    if( pEntry->nRef==0
     && (nMaxByte==0 || !cacheKeepPrefixes(cache, pEntry)) ){
      cacheEvictEntry(cache, pEntry);
    }
    pEntry = pPrev;
  }
}

static SQLITE_NOINLINE void cacheTrim(ProllyCache *cache, i64 nMaxByte){
  int pass;
  if( cache->nByte>nMaxByte && cache->nWideFull>0 ){
    cacheDrainWide(cache, 0, nMaxByte);
  }
  while( cache->nByte>nMaxByte && !cache->nScanHold
      && cache->nInternal>nMaxByte/PROLLY_CACHE_INTERNAL_DIV ){
    ProllyCacheEntry *pOld = cacheInternalCandidate(cache);
    if( !pOld ) break;
    cacheEvictEntry(cache, pOld);
  }
  for(pass=0; pass<2 && cache->nByte>nMaxByte; pass++){
    ProllyCacheEntry *pEntry = cache->lruTail.pLruPrev;
    int nVisit = cache->nUsed;
    if( pass==1 ){
      if( cache->nScanHold ){
        cacheTrimList(cache, &cache->internalHead, &cache->internalTail,
                      nMaxByte);
      }
      cacheTrimList(cache, &cache->rowHead, &cache->rowTail, nMaxByte);
      cacheTrimList(cache, &cache->prefixHead, &cache->prefixTail, nMaxByte);
      cacheTrimList(cache, &cache->internalHead, &cache->internalTail,
                    nMaxByte);
      if( cache->nByte<=nMaxByte ) break;
    }
    while( nVisit-- && cache->nByte>nMaxByte && pEntry!=&cache->lruHead ){
      ProllyCacheEntry *pPrev = pEntry->pLruPrev;
      /* A chunk read ahead for a cursor that has not reached it yet is about
      ** to be used; once read-ahead is being wasted, evicting it only reads
      ** it again, so the oldest prefix goes first. */
      if( pass==0 && nMaxByte>0 && pEntry->nRef==0
       && pEntry->bReadAheadUnused && cache->nReadAheadStarved ){
        ProllyCacheEntry *pOld = cacheStalePrefixCandidate(cache);
        if( pOld ){
          if( !cacheKeepPrefixes(cache, pOld) ) cacheEvictEntry(cache, pOld);
          continue;
        }
      }
      if( pass==0 && pEntry->nRef==0 ){
        ProllyCacheEntry *pOld = cacheRowCandidate(cache);
        if( pOld && (u32)(pOld->iTouch - pEntry->iTouch)>=0x80000000u ){
          if( nMaxByte==0 || !cacheKeepPrefixes(cache, pOld) ){
            cacheEvictEntry(cache, pOld);
          }
          continue;
        }
      }
      if( pEntry->nRef==0
       && (nMaxByte==0 || !cacheKeepPrefixes(cache, pEntry)) ){
        cacheEvictEntry(cache, pEntry);
      }
      pEntry = pPrev;
    }
  }
}

static SQLITE_NOINLINE void cacheRehash(ProllyCache *cache, int nBucket){
  ProllyCacheEntry *aHead[5], *aTail[5];
  ProllyCacheEntry **aBucket;
  ProllyCacheEntry *pEntry;
  int i;
  sqlite3BeginBenignMalloc();
  aBucket = sqlite3_malloc64((u64)nBucket * sizeof(*aBucket));
  sqlite3EndBenignMalloc();
  if( aBucket==0 ) return;
  memset(aBucket, 0, (size_t)nBucket * sizeof(*aBucket));
  cache->nByte += (i64)sqlite3_msize(aBucket)
               - (i64)sqlite3_msize(cache->aBucket);
  sqlite3_free(cache->aBucket);
  cache->aBucket = aBucket;
  cache->nBucket = nBucket;
  cacheGetLruLists(cache, aHead, aTail);
  for(i=0; i<5; i++){
    for(pEntry=aHead[i]->pLruNext; pEntry!=aTail[i]; pEntry=pEntry->pLruNext){
      int iBucket = cacheHashBucket(cache, &pEntry->hash);
      pEntry->pHashNext = cache->aBucket[iBucket];
      cache->aBucket[iBucket] = pEntry;
    }
  }
}

void prollyCacheShrink(ProllyCache *cache){
  if( cache->aBucket==0 ) return;
  cacheTrim(cache, 0);
  cacheBumpEvictGen(cache);
  if( cache->nUsed==0 && cache->nBucket>16 ) cacheRehash(cache, 16);
}

void prollyCacheSetBudget(ProllyCache *cache, i64 nMaxByte){
  int nBucket = cache->nBucket;
  cache->nMaxByte = MAX(nMaxByte, 4096);
  cache->nPressureByte = prollyCachePressureLimit(cache->nMaxByte);
  while( nBucket>16
      && (i64)nBucket*(i64)sizeof(*cache->aBucket)>cache->nMaxByte/16 ){
    nBucket /= 2;
  }
  if( nBucket!=cache->nBucket ){
    cacheTrim(cache, cache->nMaxByte + sqlite3_msize(cache->aBucket)
                    - (i64)nBucket*sizeof(*cache->aBucket));
    cacheRehash(cache, nBucket);
  }
  cacheTrim(cache, cache->nMaxByte);
}

static SQLITE_NOINLINE void cacheReleasePrefixOld(
  ProllyCache *cache,
  const ProllyHash *hash,
  u32 h32,
  ProllyCacheEntry *pOld,
  int bEvicted
){
  if( bEvicted ){
    pOld = cacheFindWithHash(cache, hash, h32);
    if( !pOld ) return;
  }
  assert( pOld->node.nValuePrefix );
  pOld->nRef++;
  lruRemove(pOld);
  hashRemoveWithHash(cache, pOld, h32);
  cache->nByte -= cacheEntryBytes(pOld);
  cache->nCVByte -= cacheEntryCVBytes(pOld);
  cache->nUsed--;
  if( pOld->pPacked ) cache->nSharedPrefix--;
  cacheBumpEvictGen(cache);
  /* Other cursors may still borrow the prefix buffer. */
  pOld->bTransient = 1;
  prollyCacheRelease(cache, pOld);
}

/* Copy a caller-supplied parsed ProllyNode onto pData, rebasing all interior
** pointers relative to pParsedNode->pData. */
static SQLITE_INLINE void cacheApplyParsedNode(
  ProllyNode *pDst,
  const ProllyNode *pSrc,
  const u8 *pData,
  int nData
){
  const u8 *pBase = pSrc->pData;
  *pDst = *pSrc;
  pDst->pData = pData;
  pDst->nData = nData;
  pDst->nDataPhys = nData;
  pDst->nValuePrefix = 0;
  pDst->pKeyOff = pSrc->pKeyOff
    ? pData + (pSrc->pKeyOff - pBase) : 0;
  pDst->pValOff = pSrc->pValOff
    ? pData + (pSrc->pValOff - pBase) : 0;
  pDst->pKeyData = pSrc->pKeyData
    ? (pData + (pSrc->pKeyData - pBase)) : 0;
  pDst->pValData = pSrc->pValData
    ? (pData + (pSrc->pValData - pBase)) : 0;
  pDst->pSubtreeCounts = pSrc->pSubtreeCounts
    ? (pData + (pSrc->pSubtreeCounts - pBase)) : 0;
#ifdef SQLITE_DEBUG
  {
    ProllyNode dbg;
    int dbgRc = prollyNodeParseSparse(&dbg, pData, nData, nData);
    assert( dbgRc==SQLITE_OK );
    assert( dbg.nData==pDst->nData );
    assert( dbg.nDataPhys==pDst->nDataPhys );
    assert( dbg.nValuePrefix==pDst->nValuePrefix );
    assert( dbg.level==pDst->level );
    assert( dbg.flags==pDst->flags );
    assert( dbg.nItems==pDst->nItems );
    assert( dbg.fixedKeyLen==pDst->fixedKeyLen );
    assert( dbg.commonPrefixLen==pDst->commonPrefixLen );
    assert( dbg.minKeyLen==pDst->minKeyLen );
    assert( dbg.pKeyOff==pDst->pKeyOff );
    assert( dbg.pValOff==pDst->pValOff );
    assert( dbg.pKeyData==pDst->pKeyData );
    assert( dbg.pValData==pDst->pValData );
    assert( dbg.pSubtreeCounts==pDst->pSubtreeCounts );
  }
#endif
}

/* Owns pData, or holds the loan pBorrow of a chunk the store lends in place,
** either way releasing it on failure. */
static ProllyCacheEntry *cacheInsert(
  ProllyCache *cache,
  const ProllyHash *hash,
  u8 *pData,
  int nData,
  void *pBorrow,
  const ProllyNode *pParsedNode,
  const u8 *aCVs,
  int nCVs,
  int *pRc
){
  u32 h32;
  int iBucket;
  ProllyCacheEntry *pFound;
  ProllyCacheEntry *pEntry;
  i64 nDataAlloc = 0;
  u32 nEntryAlloc = 0;
  int bEvicted = 0;
  int nCVsUse;
  size_t nEntryNeed;
  int rc;

  if( pRc ) *pRc = SQLITE_OK;

  if( nData<0 || nData>INT_MAX-PROLLY_NODE_BUFFER_SLOP ){
    if( pBorrow ) chunkStoreBorrowRelease(pBorrow);
    else sqlite3_free(pData);
    if( pRc ) *pRc = nData<0 ? SQLITE_CORRUPT : SQLITE_TOOBIG;
    return 0;
  }

  nCVsUse = 0;
  if( aCVs && nCVs>=2 && nCVs<=PROLLY_HASH_MAX_CVS ){
    int bInt = pParsedNode ? (pParsedNode->level>0)
                           : (pData && nData>=8 && pData[4]>0);
    i64 nCVNeed = (i64)nCVs * 32;
    if( (bInt && cache->nMaxByte>=128*1024
         && cache->nCVByte + nCVNeed <= cache->nMaxByte / 4)
     || (!bInt && cache->nMaxByte>=512*1024
         && cache->nCVByte + nCVNeed <= cache->nMaxByte / 8)
     || (cache->nByte + (pBorrow ? 0 : (i64)nData + PROLLY_NODE_BUFFER_SLOP)
         + (i64)sizeof(ProllyCacheEntry) + nCVNeed <= cache->nPressureByte) ){
      nCVsUse = nCVs;
    }
  }
  nEntryNeed = sizeof(ProllyCacheEntry) + (size_t)nCVsUse * 32;

  /* Existence check for a chunk the caller already looked up or just built.
  ** Counting it as a miss doubles every cold load. */
  if( cache->nScanHold ) cache->nScanHold--;
  h32 = cacheHash32(hash);
  pFound = cacheFindWithHash(cache, hash, h32);
  if( pFound && !pFound->node.nValuePrefix ){
    assert( pFound->pData!=0 && pFound->pPacked==0 );
    if( pFound->bScanOnly & (PROLLY_CACHE_SCAN_ONLY|PROLLY_CACHE_SCAN_DROP) ){
      pFound->bScanOnly &= (u8)~(PROLLY_CACHE_SCAN_ONLY|PROLLY_CACHE_SCAN_DROP);
    }
    pFound->nRef++;
    if( pFound->bReadAheadUnused ){
      if( cache->nReadAheadStarved ) cache->nReadAheadStarved--;
      pFound->bReadAheadUnused = 0;
    }
    if( nCVsUse && !pFound->aChunkCV ){
      prollyCacheSetChunkCVs(cache, pFound, aCVs, nCVsUse);
    }
    if( prollyCacheUnderPressure(cache) ){
      prollyCacheTouchEntry(cache, pFound);
    }
    if( pBorrow ) chunkStoreBorrowRelease(pBorrow);
    else sqlite3_free(pData);
    return pFound;
  }

  pEntry = 0;
  if( cache->nByte + (pBorrow ? 0 : (i64)nData + PROLLY_NODE_BUFFER_SLOP)
      + (i64)nEntryNeed>cache->nMaxByte ){
    pEntry = cacheEvictOne(cache);
    bEvicted = 1;
  }

  if( pEntry!=0 ){
    size_t nHave = (size_t)sqlite3_msize(pEntry);
    if( nHave<nEntryNeed
     || (nCVsUse==0 && nHave>sizeof(ProllyCacheEntry)+64) ){
      sqlite3_free(pEntry);
      pEntry = 0;
    }else{
      nEntryAlloc = (u32)nHave;
    }
  }
  if( pEntry==0 ){
    pEntry = (ProllyCacheEntry *)sqlite3_malloc64((u64)nEntryNeed);
    if( pEntry==0 ){
      if( pBorrow ) chunkStoreBorrowRelease(pBorrow);
      else sqlite3_free(pData);
      if( pRc ) *pRc = SQLITE_NOMEM;
      return 0;
    }
    nEntryAlloc = (u32)sqlite3_msize(pEntry);
  }

  if( !pBorrow ){
    pData = cachePadOwnedData(pData, nData, pEntry, &nDataAlloc, pRc);
    if( pData==0 ) return 0;
  }

  cacheEntryInitHeader(pEntry, hash, pData, pBorrow, 0);
  pEntry->nEntryBytes = nEntryAlloc + (u32)nDataAlloc;

  if( pParsedNode && pParsedNode->pData ){
    cacheApplyParsedNode(&pEntry->node, pParsedNode, pData, nData);
  }else{
    rc = pBorrow ? prollyNodeParseBorrowed(&pEntry->node, pData, nData)
                 : prollyNodeParse(&pEntry->node, pData, nData);
    if( rc!=SQLITE_OK ){
      if( pRc ) *pRc = rc;
      cacheEntryFree(pEntry);
      return 0;
    }
  }
  if( nCVsUse>0 ){
    pEntry->aChunkCV = (u8 *)(pEntry + 1);
    memcpy(pEntry->aChunkCV, aCVs, (size_t)nCVsUse * 32);
    pEntry->nChunkCV = (u8)nCVsUse;
    pEntry->bInlineCV = 1;
  }

  if( pFound ){
    cacheReleasePrefixOld(cache, hash, h32, pFound, bEvicted);
  }

  if( ((!prollyCacheUnderPressure(cache) && cache->nUsed>=cache->nBucket)
       || cache->nUsed/2>=cache->nBucket)
      && cache->nBucket<0x40000000
      && (i64)cache->nBucket*2*(i64)sizeof(*cache->aBucket)<=cache->nMaxByte/16 ){
    cacheRehash(cache, cache->nBucket*2);
  }
  iBucket = (int)(h32 & (u32)(cache->nBucket - 1));
  pEntry->pHashNext = cache->aBucket[iBucket];
  cache->aBucket[iBucket] = pEntry;

  pEntry->iTouch = ++cache->iClock;
  {
    ProllyCacheEntry *pHead = &cache->lruHead;
    pEntry->pLruNext = pHead->pLruNext;
    pEntry->pLruPrev = pHead;
    pHead->pLruNext->pLruPrev = pEntry;
    pHead->pLruNext = pEntry;
  }

  cache->nUsed++;
  cache->nByte += (i64)pEntry->nEntryBytes;
  if( nCVsUse>0 ) cache->nCVByte += (i64)nCVsUse * 32;
  if( cache->nByte>cache->nMaxByte ){
    cacheTrim(cache, cache->nMaxByte);
  }
  return pEntry;
}

void prollyCacheNotePointRead(ProllyCache *cache, ProllyCacheEntry *entry){
  if( entry->node.level==0 || entry->bPointInternal || entry->bTransient ){
    return;
  }
  lruRemove(entry);
  entry->bPointInternal = 1;
  cache->nInternal += cacheEntryBytes(entry);
  lruInsertHead(cache, entry);
}

ProllyCacheEntry *prollyCachePutOwned(
  ProllyCache *cache, const ProllyHash *hash, u8 *pData, int nData, int *pRc
){
  return cacheInsert(cache, hash, pData, nData, 0, 0, 0, 0, pRc);
}

ProllyCacheEntry *prollyCachePutParsedOwnedWithCVs(
  ProllyCache *cache, const ProllyHash *hash, u8 *pData, int nData,
  const ProllyNode *pParsedNode, const u8 *aCVs, int nCVs, int *pRc
){
  return cacheInsert(cache, hash, pData, nData, 0, pParsedNode, aCVs, nCVs, pRc);
}

ProllyCacheEntry *prollyCachePutBorrowed(
  ProllyCache *cache, const ProllyHash *hash,
  const u8 *pData, int nData, void *pBorrow, int *pRc
){
  assert( pBorrow!=0 );
  return cacheInsert(cache, hash, (u8*)pData, nData, pBorrow, 0, 0, 0, pRc);
}

ProllyCacheEntry *prollyCachePutParsedBorrowedWithCVs(
  ProllyCache *cache, const ProllyHash *hash, const u8 *pData, int nData,
  void *pBorrow, const ProllyNode *pParsedNode,
  const u8 *aCVs, int nCVs, int *pRc
){
  assert( pBorrow!=0 );
  return cacheInsert(cache, hash, (u8*)pData, nData, pBorrow,
                     pParsedNode, aCVs, nCVs, pRc);
}

ProllyCacheEntry *prollyCachePutTransientOwned(
  const ProllyHash *hash, u8 *pData, int nData, int nDataPhys, int *pRc
){
  return cacheEntryNewOwned(hash, pData, nData, nDataPhys, 1, pRc);
}

static int cacheIsWideLeaf(const ProllyCacheEntry *p){
  return p->node.level==0 && !p->node.nValuePrefix && p->pData
      && p->node.nItems>0
      && p->node.nData>=(i64)p->node.nItems*PROLLY_CACHE_WIDE_VALUE;
}

void prollyCacheRelease(ProllyCache *cache, ProllyCacheEntry *entry){
  assert( entry->nRef>0 );
  if( --entry->nRef>0 ) return;
  if( entry->bTransient ){
    cacheEntryFree(entry);
    return;
  }
  /* A read-ahead leaf stays whole until a cursor has read it once. */
  if( entry->bAllowPrefix && !entry->bReadAheadUnused
   && cacheIsWideLeaf(entry) ){
    if( !entry->bWideFull ){
      lruRemove(entry);
      entry->bWideFull = 1;
      cache->nWideFull += cacheEntryBytes(entry);
      lruInsertHead(cache, entry);
    }
    cacheDrainWide(cache, cache->nMaxByte/PROLLY_CACHE_WIDE_WINDOW_DIV,
                   cache->nMaxByte);
  }
  if( cache->nByte>cache->nMaxByte ){
    cacheTrim(cache, cache->nMaxByte);
  }
}

void prollyCacheStealBegin(ProllyCache *cache, ProllyCacheEntry *pOld){
  i64 nBytes = cacheEntryBytes(pOld);
  assert( prollyCacheCanSteal(cache, pOld) );
  if( cache->bAnyChildWired ) cacheBumpEvictGen(cache);
  if( pOld->bReadAheadUnused && cache->nReadAheadStarved ){
    cache->nReadAheadStarved--;
  }
  if( pOld->bPointInternal ) cache->nInternal -= nBytes;
  lruRemove(pOld);
  hashRemove(cache, pOld);
  cache->nByte -= nBytes;
  cache->nCVByte -= cacheEntryCVBytes(pOld);
  cache->nUsed--;
  pOld->bTransient = 1;
  pOld->bScanOnly = 0;
  pOld->bReadAheadUnused = 0;
}

void prollyCacheStealFinish(
  ProllyCache *cache, ProllyCacheEntry *pOld,
  const ProllyHash *pNewHash, const u8 *aCVs, int nCVs
){
  u32 h32;
  int iBucket;
  ProllyCacheEntry *pFound;
  i64 nBytes;

  assert( cache && pOld && pOld->bTransient && pOld->nRef>=1 );
#ifdef SQLITE_DEBUG
  {
    ProllyNode dbg;
    int dbgRc = prollyNodeParseSparse(&dbg, pOld->pData,
                                      pOld->node.nData, pOld->node.nData);
    assert( dbgRc==SQLITE_OK && dbg.level==pOld->node.level );
    assert( dbg.flags==pOld->node.flags && dbg.nItems==pOld->node.nItems );
    assert( dbg.fixedKeyLen==pOld->node.fixedKeyLen
         && dbg.commonPrefixLen==pOld->node.commonPrefixLen
         && dbg.minKeyLen==pOld->node.minKeyLen );
  }
#endif
  if( cache->nScanHold ) cache->nScanHold--;
  h32 = cacheHash32(pNewHash);
  pFound = cacheFindWithHash(cache, pNewHash, h32);
  if( pFound && !pFound->node.nValuePrefix ){
    if( aCVs && nCVs>=2 && !pFound->aChunkCV ){
      prollyCacheSetChunkCVs(cache, pFound, aCVs, nCVs);
    }
    return;
  }
  if( pFound ) cacheReleasePrefixOld(cache, pNewHash, h32, pFound, 0);
  memcpy(pOld->hash.data, pNewHash->data, PROLLY_HASH_SIZE);
  pOld->bTransient = 0;
  if( ((!prollyCacheUnderPressure(cache) && cache->nUsed>=cache->nBucket)
       || cache->nUsed/2>=cache->nBucket)
      && cache->nBucket<0x40000000
      && (i64)cache->nBucket*2*(i64)sizeof(*cache->aBucket)<=cache->nMaxByte/16 ){
    cacheRehash(cache, cache->nBucket*2);
  }
  iBucket = (int)(h32 & (u32)(cache->nBucket - 1));
  pOld->pHashNext = cache->aBucket[iBucket];
  cache->aBucket[iBucket] = pOld;
  pOld->iTouch = ++cache->iClock;
  lruInsertHead(cache, pOld);
  nBytes = cacheEntryBytes(pOld);
  cache->nUsed++;
  cache->nByte += nBytes;
  cache->nCVByte += cacheEntryCVBytes(pOld);
  if( pOld->bPointInternal ) cache->nInternal += nBytes;
  if( aCVs && nCVs>=2 && !pOld->aChunkCV ){
    prollyCacheSetChunkCVs(cache, pOld, aCVs, nCVs);
  }
  if( cache->nByte>cache->nMaxByte ) cacheTrim(cache, cache->nMaxByte);
}

void prollyCacheStealFinishResized(
  ProllyCache *cache, ProllyCacheEntry *pOld, const ProllyHash *pNewHash,
  int nData, const ProllyNode *pParsed, const u8 *aCVs, int nCVs
){
  assert( cache && pOld && pOld->bTransient && pOld->nRef>=1 && !pOld->pBorrow );
  if( pParsed && pParsed->pData ) cacheApplyParsedNode(&pOld->node, pParsed, pOld->pData, nData);
  else prollyNodeInitFromTrusted(&pOld->node, pOld->pData, nData);
  if( pOld->aChunkCV && (aCVs!=pOld->aChunkCV || nCVs!=(int)pOld->nChunkCV) ){
    if( !pOld->bInlineCV ){
      pOld->nEntryBytes -= (u32)sqlite3_msize(pOld->aChunkCV);
      sqlite3_free(pOld->aChunkCV);
    }
    pOld->aChunkCV = 0; pOld->nChunkCV = 0; pOld->bInlineCV = 0;
  }
  prollyCacheStealFinish(cache, pOld, pNewHash, aCVs, nCVs);
}

int prollyCacheRebindBorrowed(
  ProllyCache *cache, ProllyCacheEntry *pOld,
  const ProllyHash *pNewHash, const u8 *pData, int nData,
  void *pBorrowSeg, const ProllyNode *pParsed,
  const u8 *aCVs, int nCVs
){
  u32 h32;
  int iBucket;
  ProllyCacheEntry *pFound;
  void *pOldBorrow;

  if( !cache || !pOld || !pBorrowSeg || pOld->nRef!=1 || pOld->bTransient
   || !pOld->pBorrow || pOld->pPacked || pOld->bWideFull || pOld->apChild
   || pOld->node.nValuePrefix ){
    return 0;
  }
  h32 = cacheHash32(pNewHash);
  pFound = cacheFindWithHash(cache, pNewHash, h32);
  if( pFound ){
    if( pFound==pOld ){
      if( aCVs && nCVs>=2 && !pOld->aChunkCV ){
        prollyCacheSetChunkCVs(cache, pOld, aCVs, nCVs);
      }
      return 1;
    }
    return 0;
  }
  if( cache->bAnyChildWired ) cacheBumpEvictGen(cache);
  if( pOld->bReadAheadUnused && cache->nReadAheadStarved ){
    cache->nReadAheadStarved--;
  }
  hashRemove(cache, pOld);
  pOldBorrow = pOld->pBorrow;
  chunkStoreBorrowRef(pBorrowSeg);
  pOld->pBorrow = pBorrowSeg;
  pOld->pData = (u8 *)pData;
  if( pParsed && pParsed->pData ){
    cacheApplyParsedNode(&pOld->node, pParsed, pData, nData);
  }else{
    prollyNodeInitFromTrusted(&pOld->node, pData, nData);
  }
  chunkStoreBorrowRelease(pOldBorrow);
  if( aCVs && nCVs>=2 && nCVs<=PROLLY_HASH_MAX_CVS ){
    if( pOld->aChunkCV && nCVs<=(int)pOld->nChunkCV ){
      memcpy(pOld->aChunkCV, aCVs, (size_t)nCVs * 32);
      if( pOld->bInlineCV ){
        cache->nCVByte += (i64)(nCVs - (int)pOld->nChunkCV) * 32;
      }
      pOld->nChunkCV = (u8)nCVs;
    }else{
      cacheClearChunkCVs(cache, pOld);
      prollyCacheSetChunkCVs(cache, pOld, aCVs, nCVs);
    }
  }else if( pOld->aChunkCV ){
    cacheClearChunkCVs(cache, pOld);
  }
  memcpy(pOld->hash.data, pNewHash->data, PROLLY_HASH_SIZE);
  iBucket = (int)(h32 & (u32)(cache->nBucket - 1));
  pOld->pHashNext = cache->aBucket[iBucket];
  cache->aBucket[iBucket] = pOld;
  pOld->bScanOnly = 0;
  pOld->bReadAheadUnused = 0;
  if( prollyCacheUnderPressure(cache) ) prollyCacheTouchEntry(cache, pOld);
  return 1;
}

void prollyCacheFree(ProllyCache *cache){
  ProllyCacheEntry *aHead[5], *aTail[5];
  int i;

  if( cache->aBucket==0 ) return;

  cacheGetLruLists(cache, aHead, aTail);
  for(i=0; i<5; i++){
    ProllyCacheEntry *pEntry = aHead[i]->pLruNext;
    while( pEntry!=aTail[i] ){
      ProllyCacheEntry *pNext = pEntry->pLruNext;
      assert( pEntry->nRef==0 );
      cacheEntryFree(pEntry);
      pEntry = pNext;
    }
  }

  sqlite3_free(cache->aBucket);
  memset(cache, 0, sizeof(*cache));
}

ProllyCacheEntry *prollyCacheInsertDirectWithCVs(
  ProllyCache *pCache, const ProllyHash *pHash,
  const u8 *pData, int nData, void *pBorrowSeg,
  const ProllyNode *pParsed, const u8 *aCVs, int nCVs, int *pRc
){
  ProllyNode tmpNode;
  if( !pParsed ){
    prollyNodeInitFromTrusted(&tmpNode, pData, nData);
    pParsed = &tmpNode;
  }
  if( pBorrowSeg ){
    chunkStoreBorrowRef(pBorrowSeg);
    return prollyCachePutParsedBorrowedWithCVs(pCache, pHash, pData, nData,
                                               pBorrowSeg, pParsed,
                                               nCVs>=2 ? aCVs : 0, nCVs, pRc);
  }
  return prollyCachePutParsedOwnedWithCVs(pCache, pHash, (u8*)pData, nData,
                                          pParsed, nCVs>=2 ? aCVs : 0, nCVs,
                                          pRc);
}

#endif
