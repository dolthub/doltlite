
#ifdef DOLTLITE_PROLLY

#include "chunk_store.h"
#include "chunk_store_int.h"
#include "chunk_index.h"
#include "prolly_hash.h"
#include "prolly_encoding.h"
#include <string.h>
#include <stdio.h>
#include <stdlib.h>
#include <stddef.h>
#include <limits.h>

#define CS_INDEX_WINDOW_MIN 4096
#define CS_INDEX_WINDOW_MARGIN_DIV 64
#define CS_INDEX_CACHE_WAYS 4
#define CS_INDEX_BLOOM_MIN 64
#define CS_INDEX_BLOOM_MAX_WORDS (1U << 22)
#define CS_INDEX_DIR_BITS 10
#define CS_INDEX_DIR_SIZE (1U << CS_INDEX_DIR_BITS)
#define CS_INDEX_DIR_MIN 64
#define CS_INDEX_DIR_EAGER_MIN 1024
#define CS_INDEX_DIR_WARMUP 4

/* Immutable refcounted ChunkIndexEntry (+ optional Bloom + prefix Dir) buffer
** shared across same-process peers via csTailCache (SQLITE_MUTEX_STATIC_APP2). */
typedef struct CsSharedIndexBuf CsSharedIndexBuf;
struct CsSharedIndexBuf {
  CsSharedIndexBuf *pNext, *pPrev;
  int nRef, nEntries;
  u64 *aBloom;
  u32 nBloomMask;
  u64 bloomTag;
  u32 *aDir;
  ChunkIndexEntry aEntries[1];
};

static CsSharedIndexBuf *gSharedIndexBufHead = 0;
static int gSharedIndexBufCount = 0;

static SQLITE_INLINE int csSharedBufAnyLive(void){
#if defined(__GNUC__) || defined(__clang__)
  return __atomic_load_n(&gSharedIndexBufCount, __ATOMIC_ACQUIRE) > 0;
#else
  return 1;
#endif
}

static CsSharedIndexBuf *csSharedBufFindLocked(const ChunkIndexEntry *aIndex){
  CsSharedIndexBuf *p;
  if( !aIndex ) return 0;
  for(p = gSharedIndexBufHead; p; p = p->pNext){
    if( p->aEntries==aIndex ) return p;
  }
  return 0;
}

static void csSharedBufLinkLocked(CsSharedIndexBuf *pBuf){
  pBuf->pPrev = 0; pBuf->pNext = gSharedIndexBufHead;
  if( gSharedIndexBufHead ) gSharedIndexBufHead->pPrev = pBuf;
  gSharedIndexBufHead = pBuf;
#if defined(__GNUC__) || defined(__clang__)
  __atomic_store_n(&gSharedIndexBufCount, gSharedIndexBufCount + 1, __ATOMIC_RELEASE);
#else
  gSharedIndexBufCount++;
#endif
}

static void csSharedBufReleaseLocked(CsSharedIndexBuf *pBuf){
  if( !pBuf ) return;
  assert( pBuf->nRef > 0 );
  if( --pBuf->nRef == 0 ){
    if( pBuf->pPrev ) pBuf->pPrev->pNext = pBuf->pNext;
    else gSharedIndexBufHead = pBuf->pNext;
    if( pBuf->pNext ) pBuf->pNext->pPrev = pBuf->pPrev;
#if defined(__GNUC__) || defined(__clang__)
    __atomic_store_n(&gSharedIndexBufCount, gSharedIndexBufCount - 1, __ATOMIC_RELEASE);
#else
    gSharedIndexBufCount--;
#endif
    sqlite3_free(pBuf);
  }
}

static int csIndexPtrIsShared(const ChunkIndexEntry *aIndex, const void *ptr){
  sqlite3_mutex *pMtx;
  CsSharedIndexBuf *pBuf;
  int bShared;
  if( !ptr || !aIndex || !csSharedBufAnyLive() ) return 0;
  pMtx = sqlite3MutexAlloc(SQLITE_MUTEX_STATIC_APP2);
  sqlite3_mutex_enter(pMtx);
  pBuf = csSharedBufFindLocked(aIndex);
  bShared = (pBuf!=0 && (pBuf->aBloom==ptr || pBuf->aDir==ptr));
  sqlite3_mutex_leave(pMtx);
  return bShared;
}

static int csIndexAttachSharedAux(ChunkIndex *idx, int bBloom, int bDir){
  sqlite3_mutex *pMtx;
  CsSharedIndexBuf *pBuf;
  int bAttached = 0;
  if( !idx->aIndex || !csSharedBufAnyLive() ) return 0;
  pMtx = sqlite3MutexAlloc(SQLITE_MUTEX_STATIC_APP2);
  sqlite3_mutex_enter(pMtx);
  pBuf = csSharedBufFindLocked(idx->aIndex);
  if( pBuf && pBuf->nEntries==idx->nIndex ){
    if( bBloom && pBuf->aBloom ){
      idx->aBloom = pBuf->aBloom; idx->nBloomMask = pBuf->nBloomMask;
      idx->pBloomFor = pBuf->aEntries; idx->nBloomFor = pBuf->nEntries;
      idx->bloomTag = pBuf->bloomTag; bAttached = 1;
    }
    if( bDir && pBuf->aDir ){
      idx->aDir = pBuf->aDir; idx->pDirFor = pBuf->aEntries;
      idx->nDirFor = pBuf->nEntries; bAttached = 1;
    }
  }
  sqlite3_mutex_leave(pMtx);
  return bAttached;
}

void csIndexReleaseShared(ChunkIndex *idx){
  sqlite3_mutex *pMtx;
  CsSharedIndexBuf *pBuf;
  if( !idx->aIndex || !csSharedBufAnyLive() ) return;
  pMtx = sqlite3MutexAlloc(SQLITE_MUTEX_STATIC_APP2);
  sqlite3_mutex_enter(pMtx);
  pBuf = csSharedBufFindLocked(idx->aIndex);
  if( pBuf ){
    if( idx->aBloom==pBuf->aBloom ){
      idx->aBloom = 0; idx->nBloomMask = 0; idx->pBloomFor = 0;
      idx->nBloomFor = 0; idx->bloomTag = 0;
    }
    if( idx->aDir==pBuf->aDir ){
      idx->aDir = 0; idx->pDirFor = 0; idx->nDirFor = 0;
    }
    csSharedBufReleaseLocked(pBuf);
    idx->aIndex = 0; idx->nIndex = 0;
  }
  sqlite3_mutex_leave(pMtx);
}

static void csIndexFreeEntries(ChunkIndex *idx){
  if( !idx->aIndex ) return;
  csIndexReleaseShared(idx);
  if( idx->aIndex ){ sqlite3_free(idx->aIndex); idx->aIndex = 0; idx->nIndex = 0; }
}

static SQLITE_INLINE int csHashCmpTail(const ProllyHash *a, const ProllyHash *b){
  u64 wa = PROLLY_GET_BE64(a->data + 8);
  u64 wb = PROLLY_GET_BE64(b->data + 8);
  if( wa != wb ) return wa < wb ? -1 : 1;
  {
    u32 ta = PROLLY_GET_BE32(a->data + 16);
    u32 tb = PROLLY_GET_BE32(b->data + 16);
    if( ta != tb ) return ta < tb ? -1 : 1;
    return 0;
  }
}

static SQLITE_INLINE int csHashCmpFast(const ProllyHash *a, const ProllyHash *b){
  u64 wa = PROLLY_GET_BE64(a->data);
  u64 wb = PROLLY_GET_BE64(b->data);
  if( wa != wb ) return wa < wb ? -1 : 1;
  return csHashCmpTail(a, b);
}

static SQLITE_INLINE u32 csIndexDirBucket(const ProllyHash *pHash){
  return ((u32)pHash->data[0] << 2) | ((u32)pHash->data[1] >> 6);
}

static void csIndexDirFree(ChunkIndex *idx){
  if( idx->aDir && !csIndexPtrIsShared(idx->aIndex, idx->aDir) ) sqlite3_free(idx->aDir);
  idx->aDir = 0; idx->pDirFor = 0; idx->nDirFor = 0;
}

static void csIndexDirInvalidate(ChunkIndex *idx){ idx->pDirFor = 0; idx->nDirFor = 0; }

static void csIndexDirRebuild(ChunkIndex *idx){
  u32 *aDir;
  int i, n = idx->nIndex;
  u32 b;
  if( n < CS_INDEX_DIR_MIN ){ csIndexDirFree(idx); return; }
  if( idx->aDir && csIndexPtrIsShared(idx->aIndex, idx->aDir) ) idx->aDir = 0;
  if( !idx->aDir && csIndexAttachSharedAux(idx, 0, 1) ) return;
  aDir = idx->aDir;
  if( !aDir ){
    sqlite3BeginBenignMalloc();
    aDir = (u32*)sqlite3_malloc64((u64)(CS_INDEX_DIR_SIZE + 1) * sizeof(u32));
    sqlite3EndBenignMalloc();
    if( !aDir ){ idx->pDirFor = idx->aIndex; idx->nDirFor = n; return; }
    idx->aDir = aDir;
  }
  memset(aDir, 0, (CS_INDEX_DIR_SIZE + 1) * sizeof(u32));
  for(i=0; i<n; i++) aDir[csIndexDirBucket(&idx->aIndex[i].hash) + 1]++;
  for(b=1; b<=CS_INDEX_DIR_SIZE; b++) aDir[b] += aDir[b - 1];
  idx->pDirFor = idx->aIndex; idx->nDirFor = n;
}

static SQLITE_INLINE u64 csBloomReadU64(const u8 *p){
  u64 v;
  memcpy(&v, p, sizeof(v));
  return v;
}

static SQLITE_INLINE u64 csBloomBitMask(u64 w1){
  return ((u64)1 << (w1 & 63))
       | ((u64)1 << ((w1 >> 6) & 63))
       | ((u64)1 << ((w1 >> 12) & 63))
       | ((u64)1 << ((w1 >> 18) & 63));
}

static SQLITE_INLINE u64 csIndexBloomTag(
  const ChunkIndexEntry *aIdx,
  int nIdx
){
  if( nIdx<=0 || !aIdx ) return 0;
  return csBloomReadU64(aIdx[0].hash.data)
       ^ csBloomReadU64(aIdx[nIdx-1].hash.data + 8);
}

static SQLITE_INLINE void csIndexBloomAddHash(
  u64 *aBloom,
  u32 nMask,
  const ProllyHash *pHash
){
  u64 w0 = csBloomReadU64(pHash->data);
  u64 w1 = csBloomReadU64(pHash->data + 8);
  aBloom[w0 & nMask] |= csBloomBitMask(w1);
}

static u32 csBloomWordsFor(int nIdx){
  u32 nNeed;
  u32 nWords = 32;
  if( nIdx < CS_INDEX_BLOOM_MIN ) return 0;
  nNeed = (u32)(nIdx / 4) + 1;
  while( nWords < nNeed && nWords < CS_INDEX_BLOOM_MAX_WORDS ){
    nWords <<= 1;
  }
  return nWords;
}

static void csIndexBloomFree(ChunkIndex *idx){
  if( idx->aBloom && !csIndexPtrIsShared(idx->aIndex, idx->aBloom) ) sqlite3_free(idx->aBloom);
  idx->aBloom = 0; idx->nBloomMask = 0; idx->pBloomFor = 0; idx->nBloomFor = 0; idx->bloomTag = 0;
}

static void csIndexBloomInvalidate(ChunkIndex *idx){
  idx->pBloomFor = 0; idx->nBloomFor = 0; idx->bloomTag = 0;
}

static void csIndexBloomRebuild(ChunkIndex *idx){
  u32 nWords = csBloomWordsFor(idx->nIndex);
  u64 *aBloom;
  int i;
  if( nWords==0 ){ csIndexBloomFree(idx); return; }
  if( idx->aBloom && csIndexPtrIsShared(idx->aIndex, idx->aBloom) ){
    idx->aBloom = 0; idx->nBloomMask = 0;
  }
  if( !idx->aBloom && csIndexAttachSharedAux(idx, 1, 0) ) return;
  if( idx->aBloom && idx->nBloomMask == nWords - 1 ){
    memset(idx->aBloom, 0, (size_t)nWords * sizeof(u64));
    aBloom = idx->aBloom;
  }else{
    sqlite3BeginBenignMalloc();
    aBloom = (u64*)sqlite3MallocZero((u64)nWords * sizeof(u64));
    sqlite3EndBenignMalloc();
    if( !aBloom ){
      csIndexBloomFree(idx);
      idx->pBloomFor = idx->aIndex; idx->nBloomFor = idx->nIndex;
      return;
    }
    sqlite3_free(idx->aBloom);
    idx->aBloom = aBloom; idx->nBloomMask = nWords - 1;
  }
  for(i=0; i<idx->nIndex; i++) csIndexBloomAddHash(aBloom, idx->nBloomMask, &idx->aIndex[i].hash);
  idx->pBloomFor = idx->aIndex; idx->nBloomFor = idx->nIndex;
  idx->bloomTag = csIndexBloomTag(idx->aIndex, idx->nIndex);
}

static SQLITE_INLINE int csIndexBloomMayContain(ChunkIndex *idx, const ProllyHash *pHash){
  u64 w0, w1, mask;
  if( idx->nIndex < CS_INDEX_BLOOM_MIN ) return 1;
  if( idx->pBloomFor!=idx->aIndex || idx->nBloomFor!=idx->nIndex ) csIndexBloomRebuild(idx);
  if( !idx->aBloom ) return 1;
  w0 = csBloomReadU64(pHash->data);
  w1 = csBloomReadU64(pHash->data + 8);
  mask = csBloomBitMask(w1);
  return (idx->aBloom[w0 & idx->nBloomMask] & mask) == mask;
}

static void csIndexBloomOnMerge(
  ChunkIndex *idx, const ChunkIndexEntry *aPending, int nPending,
  const ChunkIndexEntry *aMerged, int nMerged
){
  u32 nNeedWords;
  int i;
  if( !idx->aBloom ){ csIndexBloomInvalidate(idx); return; }
  if( csIndexPtrIsShared(idx->aIndex, idx->aBloom) ){
    idx->aBloom = 0; idx->nBloomMask = 0; csIndexBloomInvalidate(idx); return;
  }
  if( idx->pBloomFor!=idx->aIndex || idx->nBloomFor!=idx->nIndex
   || idx->bloomTag!=csIndexBloomTag(idx->aIndex, idx->nIndex) ){
    csIndexBloomInvalidate(idx); return;
  }
  nNeedWords = csBloomWordsFor(nMerged);
  if( nNeedWords==0 || (u32)nMerged > (idx->nBloomMask + 1) * 5 ){
    csIndexBloomInvalidate(idx); return;
  }
  for(i=0; i<nPending; i++) csIndexBloomAddHash(idx->aBloom, idx->nBloomMask, &aPending[i].hash);
  idx->pBloomFor = aMerged; idx->nBloomFor = nMerged;
  idx->bloomTag = csIndexBloomTag(aMerged, nMerged);
}

static void csIndexPageCacheFree(ChunkStore *cs){
  int i;
  if( !cs->pIndexCache ) return;
  for(i=0; i<cs->pIndexCache->nSlot; i++){
    sqlite3_free(cs->pIndexCache->aPage[i].aBody);
  }
  sqlite3_free(cs->pIndexCache);
  cs->pIndexCache = 0;
}

void csIndexCacheFree(ChunkStore *cs){
  csIndexPageCacheFree(cs);
  csIndexBloomFree(&cs->index);
  csIndexDirFree(&cs->index);
  if( cs->file.pFile==0 ){
    csIndexReleaseShared(&cs->index);
  }
}

i64 csIndexCacheSetBudget(ChunkStore *cs, i64 nByte){
  int nSlot = 0;
  nByte = MIN(nByte, (i64)INT_MAX/2*CS_INDEX_PAGE_SIZE);
  if( nByte>(i64)sizeof(ChunkIndexCache) ){
    nSlot = (int)((nByte - sizeof(ChunkIndexCache))
                 / (CS_INDEX_PAGE_SIZE + sizeof(ChunkIndexCachePage)));
    nSlot -= nSlot % CS_INDEX_CACHE_WAYS;
  }
  if( nSlot!=cs->nIndexCacheSlot ) csIndexPageCacheFree(cs);
  cs->nIndexCacheSlot = nSlot;
  return nSlot ? sizeof(ChunkIndexCache)
      + nSlot*(CS_INDEX_PAGE_SIZE + sizeof(ChunkIndexCachePage)) : 0;
}

/* A lookup that misses this cache costs a verified 4 KB page read before the
** chunk itself can be read, and chunk hashes spread lookups evenly over the
** leaves. Past the base sixteenth, grow as far as the whole paged index
** needs, up to four fifths of the budget. */
i64 csIndexCacheBudgetFor(ChunkStore *cs, i64 nByte){
  i64 nWant = 0;
  if( cs->index.lazy.active==1 ){
    i64 nLeaf = cs->index.lazy.nEntries
        / ((CS_INDEX_PAGE_SIZE-CS_INDEX_PAGE_HEADER_SIZE)/CHUNK_INDEX_ENTRY_SIZE)
        + cs->index.lazy.nRun;
    i64 nPage = nLeaf
        + nLeaf/((CS_INDEX_PAGE_SIZE-CS_INDEX_PAGE_HEADER_SIZE)/CS_INDEX_CHILD_SIZE)
        + cs->index.lazy.nRun;
    nPage += nPage/8;
    nWant = sizeof(ChunkIndexCache)
          + nPage*(CS_INDEX_PAGE_SIZE + sizeof(ChunkIndexCachePage));
  }else if( cs->index.lazy.active==2 ){
    i64 nPage = cs->index.lazy.nEntries/128 + 1;
    nPage += nPage/8;
    nWant = sizeof(ChunkIndexCache)
          + nPage*(CS_INDEX_PAGE_SIZE + sizeof(ChunkIndexCachePage));
  }
  return MAX(nByte/16, MIN(nByte/5*4, nWant));
}

static int csIndexCacheSlot(ChunkStore *cs, const ProllyHash *pHash, int iChoice){
  u32 h;
  assert( !cs->pIndexCache || cs->pIndexCache->nSlot==cs->nIndexCacheSlot );
  memcpy(&h, pHash->data+iChoice*sizeof(h), sizeof(h));
  return (int)(h % (cs->nIndexCacheSlot/CS_INDEX_CACHE_WAYS))
         *CS_INDEX_CACHE_WAYS;
}

static const u8 *csIndexCacheFind(
  ChunkStore *cs, const ChunkIndexRun *pRun, i64 iOffset, int nBody,
  const ProllyHash *pHash
){
  int choice;
  if( !cs->pIndexCache ) return 0;
  for(choice=0; choice<2; choice++){
    int slot = csIndexCacheSlot(cs, pHash, choice);
    int i;
    for(i=0; i<CS_INDEX_CACHE_WAYS; i++){
      ChunkIndexCachePage *p = &cs->pIndexCache->aPage[slot+i];
      if( p->aBody && p->iOffset==iOffset && p->nBody==nBody
       && p->iDataEnd==pRun->iDataEnd
       && prollyHashCompare(&p->hash, pHash)==0 ){
        p->lastUse = ++cs->pIndexCache->clock;
        return p->aBody;
      }
    }
  }
  return 0;
}

static void csIndexCachePut(
  ChunkStore *cs, const ChunkIndexRun *pRun, i64 iOffset, int nBody,
  const ProllyHash *pHash, const u8 *aBody
){
  ChunkIndexCachePage *p;
  u8 *aCopy;
  int slot;
  int i;
  int choice;
  if( cs->nIndexCacheSlot==0 ) return;
  slot = csIndexCacheSlot(cs, pHash, 0);
  sqlite3BeginBenignMalloc();
  if( !cs->pIndexCache ){
    cs->pIndexCache = sqlite3MallocZero(sizeof(*cs->pIndexCache)
        + (cs->nIndexCacheSlot-1)*sizeof(ChunkIndexCachePage));
    if( cs->pIndexCache ){
      cs->pIndexCache->nSlot = cs->nIndexCacheSlot;
      cs->pIndexCache->nByte = sqlite3_msize(cs->pIndexCache);
    }
  }
  sqlite3EndBenignMalloc();
  if( !cs->pIndexCache ) return;
  p = &cs->pIndexCache->aPage[slot];
  for(choice=0; choice<2; choice++){
    slot = csIndexCacheSlot(cs, pHash, choice);
    for(i=0; i<CS_INDEX_CACHE_WAYS; i++){
      ChunkIndexCachePage *q = &cs->pIndexCache->aPage[slot+i];
      if( q->lastUse<p->lastUse ) p = q;
    }
  }
  if( !p->aBody ){
    i64 nLimit = sqlite3_soft_heap_limit64(-1);
    if( nLimit>0 ){
      i64 nOther = sqlite3_memory_used() - cs->pIndexCache->nByte;
      i64 nAvailable = nLimit - MAX(nOther, 0);
      if( cs->pIndexCache->nByte+nBody>nAvailable/16 ) return;
    }
  }
  sqlite3BeginBenignMalloc();
  aCopy = sqlite3_malloc(nBody);
  sqlite3EndBenignMalloc();
  if( !aCopy ) return;
  cs->pIndexCache->nByte += (i64)sqlite3_msize(aCopy)
                            - (i64)sqlite3_msize(p->aBody);
  sqlite3_free(p->aBody);
  p->hash = *pHash;
  p->iOffset = iOffset;
  p->iDataEnd = pRun->iDataEnd;
  p->nBody = nBody;
  p->aBody = aCopy;
  p->lastUse = ++cs->pIndexCache->clock;
  memcpy(aCopy, aBody, nBody);
}

void chunkIndexGetEntries(const ChunkIndex *idx, int *pn, const ChunkIndexEntry **par){
  assert( idx!=0 && pn!=0 && par!=0 );
  assert( idx->nIndex>=0 );
  assert( idx->nIndex==0 || idx->aIndex!=0 );
  *pn = idx->nIndex;
  *par = idx->aIndex;
}

int chunkIndexCount(const ChunkIndex *idx){
  i64 n;
  assert( idx!=0 );
  assert( idx->nIndex>=0 );
  n = (i64)idx->nIndex + idx->lazy.nEntries;
  return n>INT_MAX ? INT_MAX : (int)n;
}

void chunkIndexSetMetadata(ChunkIndex *idx, int nChunks, i64 iOffset, i64 nSize){
  assert( idx!=0 );
  assert( nChunks>=0 );
  assert( iOffset>=0 && nSize>=0 );
  idx->nChunks = nChunks;
  idx->iIndexOffset = iOffset;
  idx->nIndexSize = nSize;
}

void chunkIndexReplaceEntries(ChunkIndex *idx, ChunkIndexEntry *aNew, int nNew){
  int bKeepBloom, bShBloom, bShDir;
  assert( idx!=0 && nNew>=0 && (nNew==0 || aNew!=0) );
  bShBloom = csIndexPtrIsShared(idx->aIndex, idx->aBloom);
  bShDir = csIndexPtrIsShared(idx->aIndex, idx->aDir);
  bKeepBloom = (idx->aBloom!=0 && aNew!=0 && nNew>=CS_INDEX_BLOOM_MIN
                && aNew!=idx->aIndex && !bShBloom
                && idx->pBloomFor==aNew && idx->nBloomFor==nNew
                && idx->bloomTag==csIndexBloomTag(aNew, nNew));
  if( !bKeepBloom ){
    if( nNew<CS_INDEX_BLOOM_MIN || bShBloom ) csIndexBloomFree(idx);
    else csIndexBloomInvalidate(idx);
  }
  if( nNew<CS_INDEX_DIR_MIN || bShDir ) csIndexDirFree(idx);
  else csIndexDirInvalidate(idx);
  csIndexFreeEntries(idx);
  idx->aIndex = aNew; idx->nIndex = nNew;
  memset(&idx->lazy, 0, sizeof(idx->lazy));
}

void csIndexReplaceMergedEntries(ChunkIndex *idx, ChunkIndexEntry *aNew, int nNew){
  assert( idx!=0 && nNew>=0 && (nNew==0 || aNew!=0) );
  if( csIndexPtrIsShared(idx->aIndex, idx->aBloom) ){
    idx->aBloom = 0; idx->nBloomMask = 0; csIndexBloomInvalidate(idx);
  }
  if( csIndexPtrIsShared(idx->aIndex, idx->aDir) ){
    idx->aDir = 0; csIndexDirInvalidate(idx);
  }
  csIndexFreeEntries(idx);
  idx->aIndex = aNew; idx->nIndex = nNew;
}

static SQLITE_INLINE int csBSearchIndexRange(
  const ChunkIndexEntry *aIdx, int lo, int hi, const ProllyHash *pHash
){
  u64 k0 = PROLLY_GET_BE64(pHash->data);
  while( lo <= hi ){
    int mid = lo + ((hi - lo) >> 1);
    u64 m0 = PROLLY_GET_BE64(aIdx[mid].hash.data);
    if( m0 < k0 ) lo = mid + 1;
    else if( m0 > k0 ) hi = mid - 1;
    else{
      int cmp = csHashCmpTail(&aIdx[mid].hash, pHash);
      if( cmp == 0 ) return mid;
      if( cmp < 0 ) lo = mid + 1;
      else hi = mid - 1;
    }
  }
  return -1;
}

static SQLITE_INLINE int csIndexSearchDir(ChunkIndex *idx, const ProllyHash *pHash){
  if( idx->nIndex >= CS_INDEX_DIR_MIN ){
    if( idx->pDirFor!=idx->aIndex || idx->nDirFor!=idx->nIndex ){
      if( idx->nIndex < CS_INDEX_DIR_EAGER_MIN && idx->pDirFor==0 ){
        idx->nDirFor--;
        if( idx->nDirFor > -CS_INDEX_DIR_WARMUP ) return csSearchIndex(idx->aIndex, idx->nIndex, pHash);
      }
      csIndexDirRebuild(idx);
    }
    if( idx->aDir ){
      u32 b = csIndexDirBucket(pHash);
      int lo = (int)idx->aDir[b], hi = (int)idx->aDir[b + 1] - 1;
      if( lo > hi ) return -1;
      return csBSearchIndexRange(idx->aIndex, lo, hi, pHash);
    }
  }
  return csSearchIndex(idx->aIndex, idx->nIndex, pHash);
}

int csSearchIndex(const ChunkIndexEntry *aIdx, int nIdx, const ProllyHash *pHash){
  int lo = 0, hi = nIdx - 1, outerLo = 0, outerHi = nIdx - 1, idx;
  assert( pHash!=0 && nIdx>=0 && (nIdx==0 || aIdx!=0) );
  if( nIdx>=CS_INDEX_WINDOW_MIN ){
    int margin = nIdx/CS_INDEX_WINDOW_MARGIN_DIV + 1;
    int bucket = pHash->data[0];
    lo = (int)(((i64)bucket * nIdx) >> 8) - margin;
    hi = (int)(((i64)(bucket + 1) * nIdx) >> 8) + margin;
    if( lo<0 ) lo = 0;
    if( hi>=nIdx ) hi = nIdx - 1;
    outerLo = lo; outerHi = hi;
  }
  idx = csBSearchIndexRange(aIdx, lo, hi, pHash);
  if( idx>=0 || nIdx<CS_INDEX_WINDOW_MIN ) return idx;
  if( outerLo>0 && prollyHashCompare(pHash, &aIdx[outerLo].hash)<0 ){
    return csBSearchIndexRange(aIdx, 0, outerLo - 1, pHash);
  }
  if( outerHi<nIdx-1 && prollyHashCompare(pHash, &aIdx[outerHi].hash)>0 ){
    return csBSearchIndexRange(aIdx, outerHi + 1, nIdx - 1, pHash);
  }
  return -1;
}

int csDeserializeIndexEntry(const u8 *aBuf, ChunkIndexEntry *e){
  u32 sz = CS_READ_U32(aBuf + PROLLY_HASH_SIZE + 8);
  if( sz > (u32)0x7fffffff ) return SQLITE_CORRUPT;
  memcpy(e->hash.data, aBuf, PROLLY_HASH_SIZE);
  e->offset = CS_READ_I64(aBuf + PROLLY_HASH_SIZE);
  e->size = (int)sz;
  return SQLITE_OK;
}

static int csVisitFlat(ChunkStore *cs, CsIndexVisitor xVisit, void *pCtx){
  u8 a[4096];
  ProllyHash previous;
  int i = 0;
  int nEntries = (int)(cs->index.nIndexSize/CHUNK_INDEX_ENTRY_SIZE);
  while( i<nEntries ){
    int j;
    int n = MIN(nEntries-i, (int)sizeof(a)/CHUNK_INDEX_ENTRY_SIZE);
    int rc = csReadSliced(cs, a, n*CHUNK_INDEX_ENTRY_SIZE,
                         cs->index.iIndexOffset+(i64)i*CHUNK_INDEX_ENTRY_SIZE);
    if( rc!=SQLITE_OK ) return rc;
    for(j=0; j<n; j++, i++){
      ChunkIndexEntry e;
      rc = csDeserializeIndexEntry(a+j*CHUNK_INDEX_ENTRY_SIZE, &e);
      if( rc!=SQLITE_OK
       || !csIndexEntryInBounds(&e, CHUNK_MANIFEST_SIZE, cs->index.iIndexOffset)
       || (i>0 && prollyHashCompare(&previous, &e.hash)>=0) ){
        return SQLITE_CORRUPT;
      }
      previous = e.hash;
      if( xVisit ){
        rc = xVisit(pCtx, &e);
        if( rc!=SQLITE_OK ) return rc;
      }
    }
  }
  return SQLITE_OK;
}

static u64 csHashPrefix64(const u8 *p){
  u64 v = 0;
  int i;
  for(i=0; i<8; i++) v = (v<<8) | p[i];
  return v;
}

/* Flat blocks carry no content hash; the cache key is a mix of the offset,
** and the cache never outlives the file it was filled from. */
static int csReadFlatBlock(
  ChunkStore *cs, const ChunkIndexRun *pRun, int first, int n,
  u8 *aBuf, const u8 **pa
){
  i64 iOffset = pRun->iRootOffset+(i64)first*CHUNK_INDEX_ENTRY_SIZE;
  int nBody = n*CHUNK_INDEX_ENTRY_SIZE;
  u64 mix = (u64)iOffset*0x9E3779B97F4A7C15ULL;
  ProllyHash key;
  const u8 *aHit;
  int rc;
  memset(&key, 0, sizeof(key));
  memcpy(key.data, &mix, sizeof(mix));
  aHit = csIndexCacheFind(cs, pRun, iOffset, nBody, &key);
  if( aHit ){
    *pa = aHit;
    return SQLITE_OK;
  }
  rc = csReadSliced(cs, aBuf, nBody, iOffset);
  if( rc!=SQLITE_OK ) return rc;
  csIndexCachePut(cs, pRun, iOffset, nBody, &key, aBuf);
  *pa = aBuf;
  return SQLITE_OK;
}

/* Each probe is a 4 KB block. Hashes are uniform, so interpolating
** on the hash prefix lands on the right block in about one read; bisect
** after a few probes so a skewed index stays logarithmic. */
static int csFlatLookup(
  ChunkStore *cs, const ProllyHash *h, ChunkIndexEntry *e, int *pFound
){
  u8 aBuf[4096];
  const ChunkIndexRun *pRun = &cs->index.lazy.aRun[0];
  int lo = 0, hi = pRun->nEntries-1;
  u64 k = csHashPrefix64(h->data);
  u64 kLo = 0, kHi = ~(u64)0;
  int nProbe = 0;
  while( lo<=hi ){
    int guess = lo+(hi-lo)/2;
    const u8 *a;
    int first, n, l, r, rc;
    if( nProbe++<4 && k>=kLo && k<=kHi && kHi>kLo ){
      double f = (double)(k-kLo)/((double)(kHi-kLo)+1.0);
      guess = lo + (int)(f*(double)(hi-lo+1));
      if( guess<lo ) guess = lo;
      if( guess>hi ) guess = hi;
    }
    first = (guess/128)*128;
    n = MIN(128, pRun->nEntries-first);
    l = 0;
    r = n-1;
    rc = csReadFlatBlock(cs, pRun, first, n, aBuf, &a);
    if( rc!=SQLITE_OK ) return rc;
    while( l<=r ){
      int mid = l+(r-l)/2;
      int cmp = memcmp(a+mid*CHUNK_INDEX_ENTRY_SIZE, h->data, PROLLY_HASH_SIZE);
      if( cmp==0 ){
        rc = csDeserializeIndexEntry(a+mid*CHUNK_INDEX_ENTRY_SIZE, e);
        if( rc==SQLITE_OK ) *pFound = 1;
        return rc;
      }
      if( cmp<0 ) l = mid+1;
      else r = mid-1;
    }
    if( l==0 ){
      hi = first-1;
      kHi = csHashPrefix64(a);
    }else if( l==n ){
      lo = first+n;
      kLo = csHashPrefix64(a+(n-1)*CHUNK_INDEX_ENTRY_SIZE);
    }else{
      break;
    }
  }
  return SQLITE_OK;
}

void csIndexInstallFlat(ChunkIndex *p){
  chunkIndexReplaceEntries(p, 0, 0);
  p->lazy.active = p->nIndexSize>0 ? 2 : 0;
  p->lazy.nRun = p->lazy.active ? 1 : 0;
  p->lazy.aRun[0].iRootOffset = p->iIndexOffset;
  p->lazy.aRun[0].iDataEnd = p->iIndexOffset;
  p->lazy.aRun[0].nEntries = (int)(p->nIndexSize/CHUNK_INDEX_ENTRY_SIZE);
  p->lazy.nEntries = p->lazy.aRun[0].nEntries;
}

static int csLazyPageShape(const u8 *aBody, int nBody, u32 *pMagic, int *pnCell, int *pnCellSize){
  u32 magic, nCell;
  int nCellSize;
  if( nBody<CS_INDEX_PAGE_HEADER_SIZE ) return SQLITE_CORRUPT;
  magic = CS_READ_U32(aBody);
  nCell = CS_READ_U32(aBody+4);
  nCellSize = magic==CS_INDEX_PAGE_LEAF_MAGIC ? CHUNK_INDEX_ENTRY_SIZE
            : magic==CS_INDEX_PAGE_INTERNAL_MAGIC ? CS_INDEX_CHILD_SIZE : 0;
  if( nCellSize==0 || nCell==0 || nCell>(u32)INT_MAX
   || (i64)CS_INDEX_PAGE_HEADER_SIZE+(i64)nCell*nCellSize!=nBody ){
    return SQLITE_CORRUPT;
  }
  *pMagic = magic; *pnCell = (int)nCell; *pnCellSize = nCellSize;
  return SQLITE_OK;
}

static int csLazyPageMaxHash(const u8 *aBody, u32 magic, int nCell, ProllyHash *pMax){
  const u8 *p = aBody + CS_INDEX_PAGE_HEADER_SIZE + (nCell-1)
              * (magic==CS_INDEX_PAGE_LEAF_MAGIC ? CHUNK_INDEX_ENTRY_SIZE : CS_INDEX_CHILD_SIZE);
  memcpy(pMax->data, p, PROLLY_HASH_SIZE);
  return SQLITE_OK;
}

static int csValidateLazyPage(
  const ChunkIndexRun *pLazy, i64 iOffset, const u8 *aBody, int nBody
){
  u32 magic;
  int nCell;
  int nCellSize;
  int rc = csLazyPageShape(aBody, nBody, &magic, &nCell, &nCellSize);
  if( rc!=SQLITE_OK ) return rc;
  if( magic==CS_INDEX_PAGE_LEAF_MAGIC ){
    int i;
    ProllyHash previous;
    for(i=0; i<nCell; i++){
      const u8 *p = aBody+CS_INDEX_PAGE_HEADER_SIZE
                  +i*CHUNK_INDEX_ENTRY_SIZE;
      ChunkIndexEntry e;
      rc = csDeserializeIndexEntry(p, &e);
      if( rc!=SQLITE_OK
       || !csIndexEntryInBounds(&e, CHUNK_MANIFEST_SIZE, pLazy->iDataEnd)
       || (i>0 && prollyHashCompare(&previous, &e.hash)>=0) ){
        return SQLITE_CORRUPT;
      }
      previous = e.hash;
    }
  }else{
    int i;
    ProllyHash previous;
    for(i=0; i<nCell; i++){
      const u8 *q = aBody+CS_INDEX_PAGE_HEADER_SIZE
                  +i*CS_INDEX_CHILD_SIZE;
      ProllyHash h;
      i64 childOffset;
      u32 childSize;
      memcpy(h.data, q, PROLLY_HASH_SIZE);
      q += PROLLY_HASH_SIZE;
      childOffset = CS_READ_I64(q);
      q += 8;
      childSize = CS_READ_U32(q);
      if( (i>0 && prollyHashCompare(&previous, &h)>=0)
       || childSize<CS_INDEX_PAGE_HEADER_SIZE
       || childSize>CS_INDEX_PAGE_SIZE
       || childOffset<pLazy->iDataEnd
       || iOffset<CS_WAL_CHUNK_HDR_SIZE+(i64)childSize
       || childOffset>iOffset-CS_WAL_CHUNK_HDR_SIZE-childSize ){
        return SQLITE_CORRUPT;
      }
      previous = h;
    }
  }
  return SQLITE_OK;
}

int csVerifyIndexPageChunk(
  ChunkStore *cs,
  i64 iOffset,
  int nBody,
  const ProllyHash *pHash,
  int bCheckShape,
  u8 *aOut
){
  ProllyHash actual;
  u8 *aRaw;
  int rc;

  if( nBody<CS_INDEX_PAGE_HEADER_SIZE || nBody>CS_INDEX_PAGE_SIZE ){
    return SQLITE_CORRUPT;
  }
  aRaw = aOut ? aOut : sqlite3_malloc(nBody + CS_WAL_CHUNK_HDR_SIZE);
  if( !aRaw ) return SQLITE_NOMEM;
  rc = sqlite3OsRead(cs->file.pFile, aRaw,
                     nBody + CS_WAL_CHUNK_HDR_SIZE, iOffset);
  if( rc==SQLITE_OK
   && (aRaw[0]!=CS_WAL_TAG_CHUNK
       || CS_READ_U32(aRaw + CS_WAL_CHUNK_LEN_OFF)!=(u32)nBody
       || memcmp(aRaw + CS_WAL_CHUNK_HASH_OFF, pHash->data,
                 PROLLY_HASH_SIZE)!=0) ){
    rc = SQLITE_CORRUPT;
  }
  if( rc==SQLITE_OK ){
    const u8 *aBody = aRaw + CS_WAL_CHUNK_HDR_SIZE;
    prollyHashCompute(aBody, nBody, &actual);
    if( prollyHashCompare(&actual, pHash)!=0 ){
      rc = SQLITE_CORRUPT;
    }else if( bCheckShape ){
      u32 magic;
      int nCell, nCellSize;
      rc = csLazyPageShape(aBody, nBody, &magic, &nCell, &nCellSize);
    }
  }
  if( aOut ){
    if( rc==SQLITE_OK ){
      memmove(aOut, aOut + CS_WAL_CHUNK_HDR_SIZE, nBody);
    }
  }else{
    sqlite3_free(aRaw);
  }
  return rc;
}

/* Cached bodies are borrowed until the next page read. */
static int csReadLazyPage(
  ChunkStore *cs,
  const ChunkIndexRun *pRun,
  i64 iOffset,
  int nBody,
  const ProllyHash *pHash,
  i64 iLimit,
  u8 *aBuffer,
  u8 **ppBody
){
  u8 *aBody;
  int rc;

  *ppBody = 0;
  if( nBody<CS_INDEX_PAGE_HEADER_SIZE || nBody>CS_INDEX_PAGE_SIZE
   || iOffset<pRun->iDataEnd
   || iLimit<CS_WAL_CHUNK_HDR_SIZE+nBody
   || iOffset>iLimit-CS_WAL_CHUNK_HDR_SIZE-nBody ){
    return SQLITE_CORRUPT;
  }
  if( aBuffer ){
    const u8 *aHit = csIndexCacheFind(cs, pRun, iOffset, nBody, pHash);
    if( aHit ){
      *ppBody = (u8*)aHit;
      return SQLITE_OK;
    }
  }
  aBody = aBuffer ? aBuffer : sqlite3_malloc(nBody+CS_WAL_CHUNK_HDR_SIZE);
  if( !aBody ) return SQLITE_NOMEM;
  rc = csVerifyIndexPageChunk(cs, iOffset, nBody, pHash, 0, aBody);
  if( rc!=SQLITE_OK ){
    if( !aBuffer ) sqlite3_free(aBody);
    return rc;
  }
  if( aBuffer ){
    rc = csValidateLazyPage(pRun, iOffset, aBody, nBody);
    if( rc!=SQLITE_OK ) return rc;
    csIndexCachePut(cs, pRun, iOffset, nBody, pHash, aBody);
  }
  *ppBody = aBody;
  return SQLITE_OK;
}

static int csRunLookup(
  ChunkStore *cs,
  const ChunkIndexRun *pLazy,
  const ProllyHash *pHash,
  ChunkIndexEntry *pEntry,
  int *pFound
){
  u8 aBuffer[CS_INDEX_PAGE_SIZE+CS_WAL_CHUNK_HDR_SIZE];
  ProllyHash pageHash;
  ProllyHash expectedMax;
  i64 iOffset;
  i64 iLimit;
  int nBody;
  int haveExpectedMax = 0;
  int depth;

  iOffset = pLazy->iRootOffset;
  nBody = pLazy->nRootSize;
  pageHash = pLazy->rootHash;
  iLimit = iOffset+CS_WAL_CHUNK_HDR_SIZE+nBody;

  for(depth=0; depth<32; depth++){
    u8 *aBody = 0;
    u32 magic;
    int nCell;
    int nCellSize;
    ProllyHash pageMax;
    int rc = csReadLazyPage(cs, pLazy, iOffset, nBody, &pageHash, iLimit,
                            aBuffer, &aBody);
    if( rc!=SQLITE_OK ) return rc;
    rc = csLazyPageShape(aBody, nBody, &magic, &nCell, &nCellSize);
    if( rc==SQLITE_OK ){
      csLazyPageMaxHash(aBody, magic, nCell, &pageMax);
      if( haveExpectedMax
       && prollyHashCompare(&pageMax, &expectedMax)!=0 ){
        rc = SQLITE_CORRUPT;
      }
    }
    if( rc!=SQLITE_OK ){
      return rc;
    }

    if( magic==CS_INDEX_PAGE_LEAF_MAGIC ){
      int lo = 0;
      int hi = nCell-1;
      while( lo<=hi ){
        int mid = lo+(hi-lo)/2;
        const u8 *p = aBody+CS_INDEX_PAGE_HEADER_SIZE
                    +mid*CHUNK_INDEX_ENTRY_SIZE;
        ProllyHash h;
        int cmp;
        memcpy(h.data, p, PROLLY_HASH_SIZE);
        cmp = prollyHashCompare(&h, pHash);
        if( cmp<0 ) lo = mid+1;
        else if( cmp>0 ) hi = mid-1;
        else{
          rc = csDeserializeIndexEntry(p, pEntry);
          if( rc==SQLITE_OK
           && !csIndexEntryInBounds(pEntry, CHUNK_MANIFEST_SIZE,
                                    pLazy->iDataEnd) ){
            rc = SQLITE_CORRUPT;
          }
          if( rc==SQLITE_OK ) *pFound = 1;
          return rc;
        }
      }
      return SQLITE_OK;
    }else{
      int lo = 0;
      int hi = nCell;
      const u8 *p;
      while( lo<hi ){
        int mid = lo+(hi-lo)/2;
        const u8 *q = aBody+CS_INDEX_PAGE_HEADER_SIZE
                    +mid*CS_INDEX_CHILD_SIZE;
        ProllyHash h;
        memcpy(h.data, q, PROLLY_HASH_SIZE);
        if( prollyHashCompare(&h, pHash)<0 ) lo = mid+1;
        else hi = mid;
      }
      if( lo==nCell ){
        return SQLITE_OK;
      }
      p = aBody+CS_INDEX_PAGE_HEADER_SIZE+lo*CS_INDEX_CHILD_SIZE;
      memcpy(expectedMax.data, p, PROLLY_HASH_SIZE);
      p += PROLLY_HASH_SIZE;
      iLimit = iOffset;
      iOffset = CS_READ_I64(p);
      p += 8;
      nBody = (int)CS_READ_U32(p);
      p += 4;
      memcpy(pageHash.data, p, PROLLY_HASH_SIZE);
      haveExpectedMax = 1;
    }
  }
  return SQLITE_CORRUPT;
}

int csIndexLookup(ChunkStore *cs, const ProllyHash *pHash, ChunkIndexEntry *pEntry, int *pFound){
  ChunkIndexLazy *pLazy = &cs->index.lazy;
  int idx, i;
  *pFound = 0;
  if( cs->index.nIndex > 0 && csIndexBloomMayContain(&cs->index, pHash) ){
    idx = csIndexSearchDir(&cs->index, pHash);
    if( idx>=0 ){ *pEntry = cs->index.aIndex[idx]; *pFound = 1; return SQLITE_OK; }
  }
  if( !pLazy->active ) return SQLITE_OK;
  if( !cs->file.pFile ) return SQLITE_CANTOPEN;
  if( pLazy->active==2 ) return csFlatLookup(cs, pHash, pEntry, pFound);
  for(i=pLazy->nRun-1; i>=0; i--){
    int rc = csRunLookup(cs, &pLazy->aRun[i], pHash, pEntry, pFound);
    if( rc!=SQLITE_OK || *pFound ) return rc;
  }
  return SQLITE_OK;
}

int csIndexLookupDirect(ChunkStore *cs, const ProllyHash *pHash, ChunkIndexEntry *pEntry, int *pFound){
  *pFound = 0;
  if( cs->index.nIndex > 0 ){
    int idx = csIndexSearchDir(&cs->index, pHash);
    if( idx>=0 ){ *pEntry = cs->index.aIndex[idx]; *pFound = 1; return SQLITE_OK; }
  }
  if( cs->index.lazy.active ) return csIndexLookup(cs, pHash, pEntry, pFound);
  return SQLITE_OK;
}

static int csCollectLazyPage(
  ChunkStore *cs, const ChunkIndexRun *pRun, i64 iOffset, int nBody,
  const ProllyHash *pHash, i64 iLimit, const ProllyHash *pExpectedMax,
  ChunkIndexEntry *aOut, int nOut, int *pPos, int depth, ProllyHash *pLast,
  CsIndexVisitor xVisit, void *pCtx
){
  u8 *aBody = 0;
  u32 magic;
  int nCell, nCellSize, i, rc;
  ProllyHash pageMax;

  if( depth>=32 ) return SQLITE_CORRUPT;
  rc = csReadLazyPage(cs, pRun, iOffset, nBody, pHash, iLimit, 0, &aBody);
  if( rc!=SQLITE_OK ) return rc;
  rc = csLazyPageShape(aBody, nBody, &magic, &nCell, &nCellSize);
  if( rc!=SQLITE_OK ) goto collect_done;
  csLazyPageMaxHash(aBody, magic, nCell, &pageMax);
  if( pExpectedMax && prollyHashCompare(&pageMax, pExpectedMax)!=0 ){
    rc = SQLITE_CORRUPT; goto collect_done;
  }
  if( magic==CS_INDEX_PAGE_LEAF_MAGIC ){
    for(i=0; i<nCell; i++){
      ChunkIndexEntry e;
      rc = csDeserializeIndexEntry(aBody+CS_INDEX_PAGE_HEADER_SIZE+i*CHUNK_INDEX_ENTRY_SIZE, &e);
      if( rc!=SQLITE_OK ) goto collect_done;
      if( !csIndexEntryInBounds(&e, CHUNK_MANIFEST_SIZE, pRun->iDataEnd)
       || *pPos>=nOut || (*pPos>0 && prollyHashCompare(pLast, &e.hash)>=0) ){
        rc = SQLITE_CORRUPT; goto collect_done;
      }
      *pLast = e.hash;
      if( aOut ) aOut[*pPos] = e;
      (*pPos)++;
      if( xVisit ){ rc = xVisit(pCtx, &e); if( rc!=SQLITE_OK ) goto collect_done; }
    }
  }else{
    ProllyHash previousMax;
    for(i=0; i<nCell; i++){
      const u8 *p = aBody+CS_INDEX_PAGE_HEADER_SIZE+i*CS_INDEX_CHILD_SIZE;
      ProllyHash childMax, childHash;
      i64 childOffset;
      int childSize;
      memcpy(childMax.data, p, PROLLY_HASH_SIZE); p += PROLLY_HASH_SIZE;
      childOffset = CS_READ_I64(p); p += 8;
      childSize = (int)CS_READ_U32(p); p += 4;
      memcpy(childHash.data, p, PROLLY_HASH_SIZE);
      if( i>0 && prollyHashCompare(&previousMax, &childMax)>=0 ){
        rc = SQLITE_CORRUPT; goto collect_done;
      }
      previousMax = childMax;
      rc = csCollectLazyPage(cs, pRun, childOffset, childSize, &childHash,
                             iOffset, &childMax, aOut, nOut, pPos, depth+1,
                             pLast, xVisit, pCtx);
      if( rc!=SQLITE_OK ) goto collect_done;
    }
  }
collect_done:
  sqlite3_free(aBody);
  return rc;
}

static int csCollectRun(
  ChunkStore *cs, const ChunkIndexRun *pRun, ChunkIndexEntry *aOut,
  CsIndexVisitor xVisit, void *pCtx
){
  ProllyHash last;
  int n = 0;
  int rc = csCollectLazyPage(cs, pRun, pRun->iRootOffset, pRun->nRootSize,
                             &pRun->rootHash,
                             pRun->iRootOffset+CS_WAL_CHUNK_HDR_SIZE+pRun->nRootSize,
                             0, aOut, pRun->nEntries, &n, 0, &last, xVisit, pCtx);
  if( rc==SQLITE_OK && n!=pRun->nEntries ) rc = SQLITE_CORRUPT;
  return rc;
}

typedef struct CsIndexFilter CsIndexFilter;
struct CsIndexFilter {
  i64 iMinOffset;
  CsIndexVisitor xVisit;
  void *pCtx;
};
static int csIndexFilterVisit(void *pCtx, const ChunkIndexEntry *e){
  CsIndexFilter *p = pCtx;
  return e->offset>=p->iMinOffset ? p->xVisit(p->pCtx, e) : SQLITE_OK;
}

/* Entries at or past iMinOffset. Runs wholly below it are not read. */
int csVisitIndexFrom(
  ChunkStore *cs,
  i64 iMinOffset,
  CsIndexVisitor xVisit,
  void *pCtx
){
  ChunkIndexLazy *p = &cs->index.lazy;
  CsIndexFilter filter;
  int i;
  int rc = SQLITE_OK;
  filter.iMinOffset = iMinOffset;
  filter.xVisit = xVisit;
  filter.pCtx = pCtx;
  if( p->active==2 ){
    if( p->aRun[0].iDataEnd>iMinOffset ){
      rc = csVisitFlat(cs, csIndexFilterVisit, &filter);
    }
  }else if( p->active ){
    for(i=0; rc==SQLITE_OK && i<p->nRun; i++){
      if( p->aRun[i].iDataEnd<=iMinOffset ) continue;
      rc = csCollectRun(cs, &p->aRun[i], 0, csIndexFilterVisit, &filter);
    }
  }
  for(i=0; rc==SQLITE_OK && i<cs->index.nIndex; i++){
    rc = csIndexFilterVisit(&filter, &cs->index.aIndex[i]);
  }
  return rc;
}

int csVisitIndex(ChunkStore *cs, CsIndexVisitor xVisit, void *pCtx){
  return csVisitIndexFrom(cs, 0, xVisit, pCtx);
}

typedef struct CsIndexCollect CsIndexCollect;
struct CsIndexCollect {
  ChunkIndexEntry *a;
  int n;
};
static int csIndexCollect(void *pCtx, const ChunkIndexEntry *e){
  CsIndexCollect *p = pCtx;
  p->a[p->n++] = *e;
  return SQLITE_OK;
}

static int csIndexEntryOffsetCmp(const void *a, const void *b){
  const ChunkIndexEntry *ea = (const ChunkIndexEntry *)a;
  const ChunkIndexEntry *eb = (const ChunkIndexEntry *)b;
  int c = prollyHashCompare(&ea->hash, &eb->hash);
  if( c ) return c;
  return ea->offset<eb->offset ? -1 : ea->offset>eb->offset;
}

int csMaterializeIndex(ChunkStore *cs){
  ChunkIndexLazy lazy = cs->index.lazy;
  ChunkIndexEntry *aLazy = 0;
  ChunkIndexEntry *aMerged = 0;
  int nTotal;
  int i = 0;
  int j = 0;
  int k = 0;
  int rc;

  if( !lazy.active ) return SQLITE_OK;
  if( lazy.nEntries<=0
   || lazy.nEntries>INT_MAX/(int)sizeof(ChunkIndexEntry)
   || cs->index.nIndex>INT_MAX-lazy.nEntries ){
    return SQLITE_CORRUPT;
  }
  aLazy = sqlite3_malloc64(
      (sqlite3_uint64)lazy.nEntries*sizeof(ChunkIndexEntry));
  if( !aLazy ) return SQLITE_NOMEM;
  if( lazy.active==2 ){
    CsIndexCollect collect;
    collect.a = aLazy;
    collect.n = 0;
    rc = csVisitFlat(cs, csIndexCollect, &collect);
    i = collect.n;
  }else{
    int r;
    rc = SQLITE_OK;
    for(r=0; rc==SQLITE_OK && r<lazy.nRun; r++){
      if( lazy.aRun[r].nEntries>lazy.nEntries-i ){
        rc = SQLITE_CORRUPT;
        break;
      }
      rc = csCollectRun(cs, &lazy.aRun[r], aLazy+i, 0, 0);
      i += lazy.aRun[r].nEntries;
    }
    if( rc==SQLITE_OK && lazy.nRun>1 ){
      int n = 0;
      /* A later run's copy of a hash is the newer one: it has the larger
      ** offset, so keep the largest. */
      qsort(aLazy, i, sizeof(ChunkIndexEntry), csIndexEntryOffsetCmp);
      for(j=0; j<i; j++){
        if( n>0 && prollyHashCompare(&aLazy[n-1].hash, &aLazy[j].hash)==0 ){
          aLazy[n-1] = aLazy[j];
        }else{
          aLazy[n++] = aLazy[j];
        }
      }
      lazy.nEntries = i = n;
      j = 0;
    }
  }
  if( rc!=SQLITE_OK || i!=lazy.nEntries ){
    sqlite3_free(aLazy);
    return rc==SQLITE_OK ? SQLITE_CORRUPT : rc;
  }
  if( cs->index.nIndex==0 ){
    chunkIndexReplaceEntries(&cs->index, aLazy, lazy.nEntries);
    return SQLITE_OK;
  }
  nTotal = lazy.nEntries+cs->index.nIndex;
  aMerged = sqlite3_malloc64((sqlite3_uint64)nTotal*sizeof(ChunkIndexEntry));
  if( !aMerged ){
    sqlite3_free(aLazy);
    return SQLITE_NOMEM;
  }
  i = 0;
  while( i<lazy.nEntries && j<cs->index.nIndex ){
    int cmp = prollyHashCompare(&aLazy[i].hash, &cs->index.aIndex[j].hash);
    if( cmp<0 ) aMerged[k++] = aLazy[i++];
    else if( cmp>0 ) aMerged[k++] = cs->index.aIndex[j++];
    else{ aMerged[k++] = cs->index.aIndex[j++]; i++; }
  }
  while( i<lazy.nEntries ) aMerged[k++] = aLazy[i++];
  while( j<cs->index.nIndex ) aMerged[k++] = cs->index.aIndex[j++];
  sqlite3_free(aLazy);
  chunkIndexReplaceEntries(&cs->index, aMerged, k);
  return SQLITE_OK;
}

static int csValidateIndexEntries(const ChunkIndexEntry *aIndex, int nIndex, i64 iIndexOffset){
  int i;
  for( i=0; i<nIndex; i++ ){
    const ChunkIndexEntry *e = &aIndex[i];
    if( !csIndexEntryInBounds(e, CHUNK_MANIFEST_SIZE, iIndexOffset) ) return SQLITE_CORRUPT;
    if( i>0 && prollyHashCompare(&aIndex[i-1].hash, &e->hash) >= 0 ) return SQLITE_CORRUPT;
  }
  return SQLITE_OK;
}

int csReadIndex(ChunkStore *cs){
  int rc, nEntries, i;
  i64 nEntries64, fileSize = 0;
  memset(&cs->index.lazy, 0, sizeof(cs->index.lazy));
  csIndexBloomInvalidate(&cs->index);
  csIndexDirInvalidate(&cs->index);
  if( cs->index.nIndexSize == 0 ){
    cs->index.nIndex = 0; csIndexBloomFree(&cs->index); csIndexDirFree(&cs->index);
    return SQLITE_OK;
  }
  if( cs->index.nChunks == 0 ) return SQLITE_CORRUPT;
  nEntries64 = cs->index.nIndexSize / CHUNK_INDEX_ENTRY_SIZE;
  if( nEntries64 * CHUNK_INDEX_ENTRY_SIZE != cs->index.nIndexSize ) return SQLITE_CORRUPT;
  if( nEntries64 > INT_MAX ) return SQLITE_TOOBIG;
  nEntries = (int)nEntries64;
  if( nEntries > cs->index.nChunks ) return SQLITE_CORRUPT;
  if( cs->index.iIndexOffset < 0 || cs->index.nIndexSize < 0 ) return SQLITE_CORRUPT;
  if( cs->file.pFile==0 ) return SQLITE_IOERR;
  rc = sqlite3OsFileSize(cs->file.pFile, &fileSize);
  if( rc != SQLITE_OK ) return rc;
  if( fileSize > 0 && (cs->index.iIndexOffset > fileSize
      || cs->index.nIndexSize > fileSize - cs->index.iIndexOffset) ){
    return SQLITE_CORRUPT;
  }
  if( nEntries>8192 ){
    rc = csVisitFlat(cs, 0, 0);
    if( rc==SQLITE_OK ) csIndexInstallFlat(&cs->index);
    return rc;
  }
  cs->index.aIndex = (ChunkIndexEntry *)sqlite3_malloc(nEntries * (int)sizeof(ChunkIndexEntry));
  if( cs->index.aIndex == 0 ) return SQLITE_NOMEM;
  cs->index.nIndex = nEntries;
  assert( sizeof(ChunkIndexEntry)>=CHUNK_INDEX_ENTRY_SIZE );
  rc = csReadSliced(cs, cs->index.aIndex, cs->index.nIndexSize, cs->index.iIndexOffset);
  for(i=nEntries-1; rc==SQLITE_OK && i>=0; i--){
    ChunkIndexEntry e;
    rc = csDeserializeIndexEntry((u8*)cs->index.aIndex+(i64)i*CHUNK_INDEX_ENTRY_SIZE, &e);
    if( rc==SQLITE_OK ) cs->index.aIndex[i] = e;
  }
  if( rc==SQLITE_OK ){
    rc = csValidateIndexEntries(cs->index.aIndex, nEntries, cs->index.iIndexOffset);
  }
  if( rc!=SQLITE_OK ){
    sqlite3_free(cs->index.aIndex); cs->index.aIndex = 0; cs->index.nIndex = 0;
    return rc;
  }
  return SQLITE_OK;
}

#define CS_INDEX_RADIX_MIN 64
#define CS_INDEX_INSERTION_MAX 48

int csIndexEntryCmp(const void *a, const void *b){
  const ChunkIndexEntry *ea = (const ChunkIndexEntry *)a;
  const ChunkIndexEntry *eb = (const ChunkIndexEntry *)b;
  return csHashCmpFast(&ea->hash, &eb->hash);
}

static void csSortEntriesInsertion(ChunkIndexEntry *a, int n){
  int i;
  for( i = 1; i < n; i++ ){
    ChunkIndexEntry key = a[i];
    u64 k0 = PROLLY_GET_BE64(key.hash.data);
    int j = i - 1;
    while( j >= 0 ){
      u64 j0 = PROLLY_GET_BE64(a[j].hash.data);
      if( j0 < k0 ) break;
      if( j0 == k0 && csHashCmpTail(&a[j].hash, &key.hash) <= 0 ) break;
      a[j + 1] = a[j];
      j--;
    }
    a[j + 1] = key;
  }
}

/* 1-pass 256-bucket MSB radix sort on hash.data[0]. Cryptographic BLAKE3
** hashes distribute uniformly across all 256 buckets, leaving tiny buckets
** finished by register-hoisted insertion sort; oversized/adversarial buckets
** fall back to qsort for guaranteed O(N log N). */
static void csSortPendingRadix(const ChunkIndexEntry *aSrc, ChunkIndexEntry *aDst, int n){
  int aCount[256], aPos[256], i, b, sum = 0;
  memset(aCount, 0, sizeof(aCount));
  for( i = 0; i < n; i++ ) aCount[aSrc[i].hash.data[0]]++;
  for( b = 0; b < 256; b++ ){ aPos[b] = sum; sum += aCount[b]; }
  for( i = 0; i < n; i++ ) aDst[aPos[aSrc[i].hash.data[0]]++] = aSrc[i];
  sum = 0;
  for( b = 0; b < 256; b++ ){
    int cnt = aCount[b];
    if( cnt > 1 ){
      if( cnt <= CS_INDEX_INSERTION_MAX ) csSortEntriesInsertion(aDst + sum, cnt);
      else qsort(aDst + sum, (size_t)cnt, sizeof(ChunkIndexEntry), csIndexEntryCmp);
    }
    sum += cnt;
  }
}

static int csDedupSortedEntries(ChunkIndexEntry *a, int n){
  int i, nUnique = 1;
  for( i = 1; i < n; i++ ){
    if( csHashCmpFast(&a[i].hash, &a[nUnique - 1].hash) == 0 ){
      if( a[i].offset > a[nUnique - 1].offset ) a[nUnique - 1] = a[i];
    }else{
      if( nUnique != i ) a[nUnique] = a[i];
      nUnique++;
    }
  }
  return nUnique;
}

static int csIndexLowerBound(const ChunkIndexEntry *aIndex, int nIndex, int lo, const ProllyHash *pHash){
  int hi = nIndex;
  while( lo < hi ){
    int mid = lo + ((hi - lo) >> 1);
    if( csHashCmpFast(&aIndex[mid].hash, pHash) < 0 ) lo = mid + 1;
    else hi = mid;
  }
  return lo;
}

int csMergeIndex(ChunkStore *cs, ChunkIndexEntry **ppMerged, int *pnMerged){
  i64 nTotal64 = (i64)cs->index.nIndex + (i64)cs->staging.nPending;
  int nTotal, nOrigPending = cs->staging.nPending, nPending = nOrigPending;
  ChunkIndexEntry *aMerged, *aPendingSorted;
  const ChunkIndexEntry *aBloomSrc;
  int nBloomSrc, idxPos, pendPos, outPos;
  *ppMerged = 0; *pnMerged = 0;
  if( nTotal64 == 0 ) return SQLITE_OK;
  if( nTotal64 > INT_MAX/(int)sizeof(ChunkIndexEntry) ) return SQLITE_TOOBIG;
  nTotal = (int)nTotal64;
  aMerged = (ChunkIndexEntry *)sqlite3_malloc64((sqlite3_uint64)nTotal * sizeof(ChunkIndexEntry));
  if( aMerged == 0 ) return SQLITE_NOMEM;
  if( nPending >= CS_INDEX_RADIX_MIN ){
    aPendingSorted = aMerged + cs->index.nIndex;
    csSortPendingRadix(cs->staging.aPending, aPendingSorted, nPending);
    nPending = csDedupSortedEntries(aPendingSorted, nPending);
    if( cs->index.nIndex == 0 ){
      csIndexBloomOnMerge(&cs->index, aMerged, nPending, aMerged, nPending);
      csIndexDirInvalidate(&cs->index);
      *ppMerged = aMerged; *pnMerged = nPending;
      return SQLITE_OK;
    }
    aBloomSrc = cs->staging.aPending; nBloomSrc = nOrigPending;
  }else{
    aPendingSorted = cs->staging.aPending;
    if( nPending > 1 ){
      if( nPending <= CS_INDEX_INSERTION_MAX ) csSortEntriesInsertion(aPendingSorted, nPending);
      else qsort(aPendingSorted, (size_t)nPending, sizeof(ChunkIndexEntry), csIndexEntryCmp);
      nPending = csDedupSortedEntries(aPendingSorted, nPending);
    }
    aBloomSrc = aPendingSorted; nBloomSrc = nPending;
  }
  if( nPending > 0 && nPending <= 32 ){
    idxPos = 0; outPos = 0;
    for( pendPos = 0; pendPos < nPending; pendPos++ ){
      const ChunkIndexEntry *pPending = &aPendingSorted[pendPos];
      int pos = csIndexLowerBound(cs->index.aIndex, cs->index.nIndex, idxPos, &pPending->hash);
      int nCopy = pos - idxPos, found;
      if( nCopy > 0 ){
        memcpy(&aMerged[outPos], &cs->index.aIndex[idxPos], (size_t)nCopy * sizeof(ChunkIndexEntry));
        outPos += nCopy;
      }
      found = pos < cs->index.nIndex && csHashCmpFast(&cs->index.aIndex[pos].hash, &pPending->hash)==0;
      aMerged[outPos++] = *pPending;
      idxPos = found ? pos + 1 : pos;
    }
    if( idxPos < cs->index.nIndex ){
      int nCopy = cs->index.nIndex - idxPos;
      memcpy(&aMerged[outPos], &cs->index.aIndex[idxPos], (size_t)nCopy * sizeof(ChunkIndexEntry));
      outPos += nCopy;
    }
    csIndexBloomOnMerge(&cs->index, aBloomSrc, nBloomSrc, aMerged, outPos);
    csIndexDirInvalidate(&cs->index);
    *ppMerged = aMerged; *pnMerged = outPos;
    return SQLITE_OK;
  }
  idxPos = 0; pendPos = 0; outPos = 0;
  while( idxPos < cs->index.nIndex && pendPos < nPending ){
    int cmp = csHashCmpFast(&cs->index.aIndex[idxPos].hash, &aPendingSorted[pendPos].hash);
    if( cmp < 0 ) aMerged[outPos++] = cs->index.aIndex[idxPos++];
    else if( cmp > 0 ) aMerged[outPos++] = aPendingSorted[pendPos++];
    else{ aMerged[outPos++] = aPendingSorted[pendPos++]; idxPos++; }
  }
  if( idxPos < cs->index.nIndex ){
    int nCopy = cs->index.nIndex - idxPos;
    memcpy(&aMerged[outPos], &cs->index.aIndex[idxPos], (size_t)nCopy * sizeof(ChunkIndexEntry));
    outPos += nCopy;
  }
  if( pendPos < nPending ){
    int nCopy = nPending - pendPos;
    if( &aMerged[outPos] != &aPendingSorted[pendPos] ){
      memmove(&aMerged[outPos], &aPendingSorted[pendPos], (size_t)nCopy * sizeof(ChunkIndexEntry));
    }
    outPos += nCopy;
  }
  csIndexBloomOnMerge(&cs->index, aBloomSrc, nBloomSrc, aMerged, outPos);
  csIndexDirInvalidate(&cs->index);
  *ppMerged = aMerged; *pnMerged = outPos;
  return SQLITE_OK;
}

/*
** Live-peer verified post-checkpoint tail-index cache.
** Active ONLY while another open connection in the same process holds the
** same (dev, ino) handle; evicted immediately when unixInodeInfo.nRef hits 0.
** Every opening connection STILL reads and BLAKE3-verifies the offset-0
** manifest AND the EOF aTail CS_WAL_TAG_ROOT record from disk, validates
** exact (dev, ino, fileSize, mtime, ctime, checkpoint stamp, iTailRootOff,
** tailRootSelfHash), and verifies every data chunk on read in csGet (#3408).
*/
#define CS_TAIL_CACHE_SLOTS       8
#define CS_TAIL_CACHE_MAX_ENTRIES 16384

typedef struct CsTailCacheEntry CsTailCacheEntry;
struct CsTailCacheEntry {
  u8 inUse, tailCleanClose, lazyActive;
  u64 dev, ino;
  i64 fileSize, mtimeSec, mtimeNsec, ctimeSec, ctimeNsec;
  i64 iWalOffset, iCheckpointOffset, nCheckpointIndex, iCheckpointReplay, iCheckpointDataEnd;
  i64 iTailRootOff, tailEndBoundary, tailWalData;
  int nCheckpointEntries, nLazyEntries, tailNChunks, nRun, nIndex;
  u32 checkpointMagic;
  ProllyHash checkpointHash, tailRootSelfHash, tailRefsHash;
  ChunkIndexRun aRun[CS_INDEX_MAX_RUNS];
  CsSharedIndexBuf *pBuf;
  u64 lastUse;
};

static CsTailCacheEntry aTailCache[CS_TAIL_CACHE_SLOTS];
static int gTailCachePid = 0;
static u64 gTailCacheClock = 0;

static void csTailCacheClearSlot(CsTailCacheEntry *e){
  csSharedBufReleaseLocked(e->pBuf);
  memset(e, 0, sizeof(*e));
}

static void csTailCacheResetFork(int curPid){
  if( gTailCachePid!=curPid ){
    int i;
    for(i=0; i<CS_TAIL_CACHE_SLOTS; i++){
      if( aTailCache[i].inUse ) csTailCacheClearSlot(&aTailCache[i]);
    }
    gTailCachePid = curPid;
    gTailCacheClock = 0;
  }
}

static int csTailCacheIdentMatch(
  const CsTailCacheEntry *e, const ChunkStore *cs, const DoltliteFileIdent *pIdent
){
  return e->inUse && e->dev==pIdent->dev && e->ino==pIdent->ino
      && e->fileSize==pIdent->fileSize
      && e->mtimeSec==pIdent->mtimeSec && e->mtimeNsec==pIdent->mtimeNsec
      && e->ctimeSec==pIdent->ctimeSec && e->ctimeNsec==pIdent->ctimeNsec
      && e->iWalOffset==cs->wal.iWalOffset;
}

static CsSharedIndexBuf *csSharedBufAlloc(const ChunkIndex *pSrc){
  int nIdx = pSrc->nIndex, i;
  size_t offE = offsetof(CsSharedIndexBuf, aEntries);
  size_t szE = (size_t)nIdx * sizeof(ChunkIndexEntry);
  size_t offB = (offE + szE + 7) & ~(size_t)7;
  u32 nBW = csBloomWordsFor(nIdx);
  size_t szB = (size_t)nBW * sizeof(u64);
  size_t offD = (offB + szB + 7) & ~(size_t)7;
  size_t szD = nIdx>=CS_INDEX_DIR_MIN ? (size_t)(CS_INDEX_DIR_SIZE + 1)*sizeof(u32) : 0;
  CsSharedIndexBuf *pBuf;

  if( nIdx<=0 || !pSrc->aIndex ) return 0;
  sqlite3BeginBenignMalloc();
  pBuf = (CsSharedIndexBuf *)sqlite3_malloc64((u64)(offD + szD));
  sqlite3EndBenignMalloc();
  if( !pBuf ) return 0;
  memset(pBuf, 0, offE);
  pBuf->nRef = 1; pBuf->nEntries = nIdx;
  memcpy(pBuf->aEntries, pSrc->aIndex, szE);
  if( nBW > 0 ){
    u64 *aB = (u64 *)((u8 *)pBuf + offB);
    u32 nMask = nBW - 1;
    pBuf->aBloom = aB; pBuf->nBloomMask = nMask;
    if( pSrc->aBloom && pSrc->pBloomFor==pSrc->aIndex
     && pSrc->nBloomFor==nIdx && pSrc->nBloomMask==nMask ){
      memcpy(aB, pSrc->aBloom, szB); pBuf->bloomTag = pSrc->bloomTag;
    }else{
      memset(aB, 0, szB);
      for(i=0; i<nIdx; i++) csIndexBloomAddHash(aB, nMask, &pBuf->aEntries[i].hash);
      pBuf->bloomTag = csIndexBloomTag(pBuf->aEntries, nIdx);
    }
  }
  if( szD > 0 ){
    u32 *aD = (u32 *)((u8 *)pBuf + offD);
    pBuf->aDir = aD;
    if( pSrc->aDir && pSrc->pDirFor==pSrc->aIndex && pSrc->nDirFor==nIdx ){
      memcpy(aD, pSrc->aDir, szD);
    }else{
      u32 b;
      memset(aD, 0, szD);
      for(i=0; i<nIdx; i++) aD[csIndexDirBucket(&pBuf->aEntries[i].hash) + 1]++;
      for(b=1; b<=CS_INDEX_DIR_SIZE; b++) aD[b] += aD[b - 1];
    }
  }
  return pBuf;
}

void doltliteTailCacheEvictInode(u64 dev, u64 ino){
  sqlite3_mutex *pMtx = sqlite3MutexAlloc(SQLITE_MUTEX_STATIC_APP2);
  int i;
  sqlite3_mutex_enter(pMtx);
  for(i=0; i<CS_TAIL_CACHE_SLOTS; i++){
    if( aTailCache[i].inUse && aTailCache[i].dev==dev && aTailCache[i].ino==ino ){
      csTailCacheClearSlot(&aTailCache[i]);
    }
  }
  sqlite3_mutex_leave(pMtx);
}

int csTailCacheLookupOffset(
  const ChunkStore *cs, const DoltliteFileIdent *pIdent, i64 *piTailOff, i64 *piTailEnd
){
  sqlite3_mutex *pMtx;
  int i, bFound = 0;
  if( !pIdent || !pIdent->bHasLivePeer ) return 0;
  pMtx = sqlite3MutexAlloc(SQLITE_MUTEX_STATIC_APP2);
  sqlite3_mutex_enter(pMtx);
  csTailCacheResetFork(pIdent->pid);
  for(i=0; i<CS_TAIL_CACHE_SLOTS; i++){
    if( csTailCacheIdentMatch(&aTailCache[i], cs, pIdent) ){
      *piTailOff = aTailCache[i].iTailRootOff;
      *piTailEnd = aTailCache[i].tailEndBoundary;
      bFound = 1;
      break;
    }
  }
  sqlite3_mutex_leave(pMtx);
  return bFound;
}

int csTailCacheAdopt(
  ChunkStore *cs, const DoltliteFileIdent *pIdent, i64 iTailOff,
  const u8 *aTail, const WalState *pStamp, int *pbAdopted
){
  sqlite3_mutex *pMtx;
  CsSharedIndexBuf *pBuf = 0;
  ChunkIndexRun aRun[CS_INDEX_MAX_RUNS];
  ProllyHash refsHash;
  int nRun = 0, nChunks = 0, nLazyEntries = 0, i;
  i64 endBoundary = 0, walData = 0;
  u8 cleanClose = 0, lazyActive = 0;

  *pbAdopted = 0;
  if( !pIdent || !pIdent->bHasLivePeer ) return SQLITE_OK;
  pMtx = sqlite3MutexAlloc(SQLITE_MUTEX_STATIC_APP2);
  sqlite3_mutex_enter(pMtx);
  csTailCacheResetFork(pIdent->pid);
  for(i=0; i<CS_TAIL_CACHE_SLOTS; i++){
    CsTailCacheEntry *e = &aTailCache[i];
    if( !csTailCacheIdentMatch(e, cs, pIdent) ) continue;
    if( e->iTailRootOff!=iTailOff
     || memcmp(e->tailRootSelfHash.data, aTail + 1 + CS_MANIFEST_SELF_HASH_OFF, PROLLY_HASH_SIZE)!=0
     || memcmp(e->tailRefsHash.data, aTail + 1 + CS_MANIFEST_REFS_HASH_OFF, PROLLY_HASH_SIZE)!=0
     || e->iCheckpointOffset!=pStamp->iCheckpointOffset
     || e->nCheckpointIndex!=pStamp->nCheckpointIndex
     || e->iCheckpointReplay!=pStamp->iCheckpointReplay
     || e->iCheckpointDataEnd!=pStamp->iCheckpointDataEnd
     || e->nCheckpointEntries!=pStamp->nCheckpointEntries
     || e->checkpointMagic!=pStamp->checkpointMagic
     || prollyHashCompare(&e->checkpointHash, &pStamp->checkpointHash)!=0 ){
      break;
    }
    pBuf = e->pBuf;
    if( pBuf ) pBuf->nRef++;
    nRun = e->nRun;
    lazyActive = e->lazyActive;
    nLazyEntries = e->nLazyEntries;
    if( nRun>0 ) memcpy(aRun, e->aRun, (size_t)nRun * sizeof(ChunkIndexRun));
    refsHash = e->tailRefsHash; nChunks = e->tailNChunks;
    endBoundary = e->tailEndBoundary; walData = e->tailWalData;
    cleanClose = e->tailCleanClose; e->lastUse = ++gTailCacheClock;
    *pbAdopted = 1;
    break;
  }
  sqlite3_mutex_leave(pMtx);
  if( !*pbAdopted ) return SQLITE_OK;

  chunkIndexReplaceEntries(&cs->index, 0, 0);
  if( pBuf ){
    cs->index.aIndex = pBuf->aEntries; cs->index.nIndex = pBuf->nEntries;
    if( pBuf->aBloom ){
      cs->index.aBloom = pBuf->aBloom; cs->index.nBloomMask = pBuf->nBloomMask;
      cs->index.pBloomFor = pBuf->aEntries; cs->index.nBloomFor = pBuf->nEntries;
      cs->index.bloomTag = pBuf->bloomTag;
    }
    if( pBuf->aDir ){
      cs->index.aDir = pBuf->aDir; cs->index.pDirFor = pBuf->aEntries;
      cs->index.nDirFor = pBuf->nEntries;
    }
  }
  if( nRun>0 ){
    memcpy(cs->index.lazy.aRun, aRun, (size_t)nRun * sizeof(ChunkIndexRun));
    memcpy(cs->wal.aCheckpointRun, aRun, (size_t)nRun * sizeof(ChunkIndexRun));
  }
  cs->index.lazy.nRun = nRun; cs->index.lazy.nEntries = nLazyEntries;
  cs->index.lazy.active = lazyActive; cs->index.nChunks = nChunks;
  cs->refs.refsHash = refsHash;
  cs->wal.iCheckpointOffset = pStamp->iCheckpointOffset;
  cs->wal.nCheckpointIndex = pStamp->nCheckpointIndex;
  cs->wal.iCheckpointReplay = pStamp->iCheckpointReplay;
  cs->wal.iCheckpointDataEnd = pStamp->iCheckpointDataEnd;
  cs->wal.nCheckpointEntries = pStamp->nCheckpointEntries;
  cs->wal.checkpointHash = pStamp->checkpointHash;
  cs->wal.checkpointMagic = pStamp->checkpointMagic;
  cs->wal.nCheckpointRun = nRun; cs->wal.nWalData = walData;
  cs->wal.cleanCloseMarker = cleanClose; cs->file.iFileSize = endBoundary;
  return SQLITE_OK;
}

void csTailCachePublish(
  const ChunkStore *cs, const DoltliteFileIdent *pIdent, i64 iTailOff, const u8 *aTail
){
  sqlite3_mutex *pMtx;
  CsSharedIndexBuf *pBuf = 0;
  int bReused = 0;
  int nIdx, i, iSlot = -1;
  u64 oldest = ~(u64)0;

  if( !pIdent || !pIdent->bHasLivePeer || cs->noReadLock
   || cs->corruptMidStream || cs->wal.recoveredMidStream || cs->notADatabase
   || (cs->index.lazy.active!=0 && cs->index.lazy.active!=1)
   || (cs->index.lazy.active==1
       && (cs->index.lazy.nRun<=0 || cs->index.lazy.nRun>CS_INDEX_MAX_RUNS))
   || (cs->index.lazy.active==0 && cs->index.lazy.nRun!=0)
   || cs->index.nIndex<0 || cs->index.nIndex>CS_TAIL_CACHE_MAX_ENTRIES ){
    return;
  }
  nIdx = cs->index.nIndex;
  pMtx = sqlite3MutexAlloc(SQLITE_MUTEX_STATIC_APP2);
  if( nIdx>0 ){
    if( csSharedBufAnyLive() ){
      CsSharedIndexBuf *pExisting;
      sqlite3_mutex_enter(pMtx);
      pExisting = csSharedBufFindLocked(cs->index.aIndex);
      if( pExisting && pExisting->nEntries==nIdx ){
        pExisting->nRef++;
        pBuf = pExisting;
        bReused = 1;
      }
      sqlite3_mutex_leave(pMtx);
    }
    if( !pBuf ){
      pBuf = csSharedBufAlloc(&cs->index);
      if( !pBuf ) return;
    }
  }
  sqlite3_mutex_enter(pMtx);
  csTailCacheResetFork(pIdent->pid);
  if( pBuf && !bReused ){
    csSharedBufLinkLocked(pBuf);
  }
  for(i=0; i<CS_TAIL_CACHE_SLOTS; i++){
    if( aTailCache[i].inUse && aTailCache[i].dev==pIdent->dev && aTailCache[i].ino==pIdent->ino ){
      iSlot = i; break;
    }
    if( !aTailCache[i].inUse ){
      if( iSlot<0 ) iSlot = i;
    }else if( iSlot<0 && aTailCache[i].lastUse<oldest ){
      oldest = aTailCache[i].lastUse;
    }
  }
  if( iSlot<0 ){
    for(i=0; i<CS_TAIL_CACHE_SLOTS; i++){
      if( aTailCache[i].lastUse==oldest ){ iSlot = i; break; }
    }
    if( iSlot<0 ) iSlot = 0;
  }
  csTailCacheClearSlot(&aTailCache[iSlot]);
  {
    CsTailCacheEntry *e = &aTailCache[iSlot];
    e->inUse = 1; e->dev = pIdent->dev; e->ino = pIdent->ino;
    e->fileSize = pIdent->fileSize;
    e->mtimeSec = pIdent->mtimeSec; e->mtimeNsec = pIdent->mtimeNsec;
    e->ctimeSec = pIdent->ctimeSec; e->ctimeNsec = pIdent->ctimeNsec;
    e->iWalOffset = cs->wal.iWalOffset;
    e->iCheckpointOffset = cs->wal.iCheckpointOffset;
    e->nCheckpointIndex = cs->wal.nCheckpointIndex;
    e->iCheckpointReplay = cs->wal.iCheckpointReplay;
    e->iCheckpointDataEnd = cs->wal.iCheckpointDataEnd;
    e->nCheckpointEntries = cs->wal.nCheckpointEntries;
    e->checkpointMagic = cs->wal.checkpointMagic;
    e->checkpointHash = cs->wal.checkpointHash;
    e->iTailRootOff = iTailOff;
    memcpy(e->tailRootSelfHash.data, aTail + 1 + CS_MANIFEST_SELF_HASH_OFF, PROLLY_HASH_SIZE);
    e->tailRefsHash = cs->refs.refsHash;
    e->tailNChunks = cs->index.nChunks;
    e->tailEndBoundary = cs->file.iFileSize;
    e->tailWalData = cs->wal.nWalData;
    e->tailCleanClose = cs->wal.cleanCloseMarker;
    e->lazyActive = cs->index.lazy.active;
    e->nLazyEntries = cs->index.lazy.nEntries;
    e->nRun = cs->index.lazy.nRun;
    if( e->nRun>0 ){
      memcpy(e->aRun, cs->index.lazy.aRun, (size_t)e->nRun * sizeof(ChunkIndexRun));
    }
    e->pBuf = pBuf; e->nIndex = nIdx;
    e->lastUse = ++gTailCacheClock;
  }
  sqlite3_mutex_leave(pMtx);
}

#endif
