
#ifdef DOLTLITE_PROLLY

#include "chunk_staging.h"
#include "chunk_store.h"
#include <string.h>

#define CS_INIT_PENDING_ALLOC 16
#define CS_INIT_WRITEBUF_SIZE 4096
#define CS_PEND_HT_INIT_BITS 12
#define CS_PEND_HT_MAX_LOAD  4
#define CS_PEND_HT_MIN_COUNT 16
#define CS_RECENT_HT_MIN_COUNT 64

void chunkStagingGetPending(const ChunkStaging *st, int *pn, const ChunkIndexEntry **par){
  assert( st!=0 && pn!=0 && par!=0 );
  assert( st->nPending>=0 && st->nPending<=st->nPendingAlloc );
  *pn = st->nPending;
  *par = st->aPending;
}

void chunkStagingGetRecent(const ChunkStaging *st, int *pn, const ChunkIndexEntry **par){
  assert( st!=0 && pn!=0 && par!=0 );
  assert( st->nRecent>=0 && st->nRecent<=st->nRecentAlloc );
  assert( st->nRecentUncommitted>=0 && st->nRecentUncommitted<=st->nRecent );
  *pn = st->nRecent;
  *par = st->aRecent;
}

int chunkStagingPendingCount(const ChunkStaging *st){
  return st->nPending;
}

int chunkStagingRecentCount(const ChunkStaging *st){
  return st->nRecent;
}

void chunkStagingCloseSpill(ChunkStaging *st){
  if( st->pSpillFile ){
    sqlite3OsCloseFree(st->pSpillFile);
    st->pSpillFile = 0;
  }
  st->nSpillSize = 0;
}

static void csStagingHTClear(ChunkStagingHT *pHT){
  sqlite3_free(pHT->aBucket);
  sqlite3_free(pHT->aNext);
  memset(pHT, 0, sizeof(*pHT));
}

static void csStagingHTReset(ChunkStagingHT *pHT){
  int initSize = 1 << CS_PEND_HT_INIT_BITS;
  if( pHT->nSize > initSize ){
    csStagingHTClear(pHT);
    return;
  }
  if( pHT->aBucket ){
    memset(pHT->aBucket, 0xff, (size_t)pHT->nSize * sizeof(int));
  }
  pHT->nBuilt = 0;
}

void chunkStagingResetAfterSweep(ChunkStaging *st){
  st->nPending = 0;
  st->nRecent = 0;
  st->nRecentUncommitted = 0;
  st->iUncommittedStart = 0;
  st->iUncommittedBatchStart = 0;
  chunkStagingCloseSpill(st);
  csStagingHTClear(&st->pendingHT);
  csStagingHTClear(&st->recentHT);
  st->nWriteBuf = 0;
}

static SQLITE_INLINE u32 csPendBucket(const ProllyHash *h, int nHTMask){
  return ((u32)h->data[0] | ((u32)h->data[1]<<8)
        | ((u32)h->data[2]<<16) | ((u32)h->data[3]<<24)) & (u32)nHTMask;
}

void csPendHTClear(ChunkStore *cs){
  csStagingHTClear(&cs->staging.pendingHT);
}

void csPendHTReset(ChunkStore *cs){
  csStagingHTReset(&cs->staging.pendingHT);
}

void csRecentHTClear(ChunkStore *cs){
  csStagingHTClear(&cs->staging.recentHT);
}

static int csStagingHTEnsure(
  ChunkStagingHT *pHT,
  const ChunkIndexEntry *aEntry,
  int nEntry,
  int nEntryAlloc
){
  int i;
  if( nEntry==0 ) return SQLITE_OK;
  if( !pHT->aBucket ){
    int initSize = 1 << CS_PEND_HT_INIT_BITS;
    pHT->aBucket = sqlite3_malloc(initSize * (int)sizeof(int));
    if( !pHT->aBucket ) return SQLITE_NOMEM;
    memset(pHT->aBucket, 0xff, (size_t)initSize * sizeof(int));
    pHT->nSize = initSize;
    pHT->nBuilt = 0;
  }
  if( !pHT->aNext || nEntryAlloc > pHT->nNextAlloc ){
    int nAlloc = nEntryAlloc > 0 ? nEntryAlloc : 64;
    int *aNew = sqlite3_realloc(pHT->aNext, nAlloc * (int)sizeof(int));
    if( !aNew ) return SQLITE_NOMEM;
    pHT->aNext = aNew;
    pHT->nNextAlloc = nAlloc;
  }
  if( nEntry > pHT->nSize * CS_PEND_HT_MAX_LOAD
   && pHT->nSize <= (0x7fffffff / (int)sizeof(int)) / 4 ){
    int newSize = pHT->nSize * 4;
    int *aNew = sqlite3_realloc(pHT->aBucket, newSize * (int)sizeof(int));
    if( aNew ){
      /* Mask follows both reallocs. A larger size with uninit buckets
      ** misses hits and treats garbage as next-indexes. */
      pHT->aBucket = aNew;
      pHT->nSize = newSize;
      memset(pHT->aBucket, 0xff, (size_t)newSize * sizeof(int));
      pHT->nBuilt = 0;
    }
  }
  for(i=pHT->nBuilt; i<nEntry; i++){
    u32 b = csPendBucket(&aEntry[i].hash, pHT->nSize - 1);
    pHT->aNext[i] = pHT->aBucket[b];
    pHT->aBucket[b] = i;
  }
  pHT->nBuilt = nEntry;
  return SQLITE_OK;
}

static int csStagingLinearScan(
  const ChunkIndexEntry *aEntry,
  int nEntry,
  const ProllyHash *pHash,
  int bReverse
){
  int i;
  if( bReverse ){
    for(i=nEntry-1; i>=0; i--){
      if( prollyHashCompare(&aEntry[i].hash, pHash)==0 ) return i;
    }
  }else{
    for(i=0; i<nEntry; i++){
      if( prollyHashCompare(&aEntry[i].hash, pHash)==0 ) return i;
    }
  }
  return -1;
}

static int csStagingHTSearch(
  ChunkStagingHT *pHT,
  const ChunkIndexEntry *aEntry,
  int nEntry,
  int nEntryAlloc,
  int nMinCount,
  int bReverse,
  const ProllyHash *pHash,
  int *pIdx
){
  int i;
  u32 b;
  int rc;
  *pIdx = -1;
  if( nEntry==0 ) return SQLITE_OK;
  if( nEntry < nMinCount ){
    *pIdx = csStagingLinearScan(aEntry, nEntry, pHash, bReverse);
    return SQLITE_OK;
  }
  rc = csStagingHTEnsure(pHT, aEntry, nEntry, nEntryAlloc);
  if( rc!=SQLITE_OK ){
    *pIdx = csStagingLinearScan(aEntry, nEntry, pHash, bReverse);
    return *pIdx>=0 ? SQLITE_OK : rc;
  }
  b = csPendBucket(pHash, pHT->nSize - 1);
  i = pHT->aBucket[b];
  while( i>=0 ){
    if( prollyHashCompare(&aEntry[i].hash, pHash)==0 ){
      *pIdx = i;
      return SQLITE_OK;
    }
    i = pHT->aNext[i];
  }
  return SQLITE_OK;
}

int csSearchPending(ChunkStore *cs, const ProllyHash *pHash, int *pIdx){
  assert( cs!=0 && pHash!=0 && pIdx!=0 );
  assert( cs->staging.nPending>=0 && cs->staging.nPending<=cs->staging.nPendingAlloc );
  return csStagingHTSearch(&cs->staging.pendingHT,
                           cs->staging.aPending, cs->staging.nPending,
                           cs->staging.nPendingAlloc, CS_PEND_HT_MIN_COUNT,
                           0, pHash, pIdx);
}

int csSearchRecent(ChunkStore *cs, const ProllyHash *pHash, int *pIdx){
  assert( cs!=0 && pHash!=0 && pIdx!=0 );
  assert( cs->staging.nRecent>=0 && cs->staging.nRecent<=cs->staging.nRecentAlloc );
  assert( cs->staging.nRecentUncommitted>=0
       && cs->staging.nRecentUncommitted<=cs->staging.nRecent );
  return csStagingHTSearch(&cs->staging.recentHT,
                           cs->staging.aRecent, cs->staging.nRecent,
                           cs->staging.nRecentAlloc, CS_RECENT_HT_MIN_COUNT,
                           1, pHash, pIdx);
}

static int csGrowEntryPair(
  ChunkIndexEntry **paEntry,
  i64 **paZeroTail,
  int *pnAlloc,
  i64 nNeed
){
  if( nNeed > *pnAlloc ){
    i64 nNew = *pnAlloc ? (i64)(*pnAlloc) * 2 : CS_INIT_PENDING_ALLOC;
    ChunkIndexEntry *aNew;
    i64 *aNewZ;
    while( nNew < nNeed ) nNew *= 2;
    if( nNew > (i64)0x7fffffff/(i64)sizeof(ChunkIndexEntry) ) return SQLITE_NOMEM;
    aNew = (ChunkIndexEntry *)sqlite3_realloc64(
      *paEntry, (sqlite3_uint64)nNew * sizeof(ChunkIndexEntry)
    );
    if( aNew == 0 ) return SQLITE_NOMEM;
    *paEntry = aNew;
    aNewZ = (i64 *)sqlite3_realloc64(
      *paZeroTail, (sqlite3_uint64)nNew * sizeof(i64)
    );
    if( aNewZ == 0 ) return SQLITE_NOMEM;
    *paZeroTail = aNewZ;
    *pnAlloc = (int)nNew;
  }
  return SQLITE_OK;
}

int csGrowPending(ChunkStore *cs){
  assert( cs!=0 );
  assert( cs->staging.nPending>=0 && cs->staging.nPending<=cs->staging.nPendingAlloc );
  return csGrowEntryPair(&cs->staging.aPending, &cs->staging.aPendingZeroTail,
                         &cs->staging.nPendingAlloc,
                         (i64)cs->staging.nPending + 1);
}

int csGrowRecent(ChunkStore *cs, int nAdd){
  assert( cs!=0 );
  assert( nAdd>=0 );
  assert( cs->staging.nRecent>=0 && cs->staging.nRecent<=cs->staging.nRecentAlloc );
  return csGrowEntryPair(&cs->staging.aRecent, &cs->staging.aRecentZeroTail,
                         &cs->staging.nRecentAlloc,
                         (i64)cs->staging.nRecent + nAdd);
}

int csGrowWriteBuf(ChunkStore *cs, i64 nNeeded){
  i64 nRequired;
  assert( cs!=0 );
  assert( cs->staging.nWriteBuf>=0
       && cs->staging.nWriteBuf<=cs->staging.nWriteBufAlloc );
  assert( cs->staging.nCommittedWriteBuf>=0
       && cs->staging.nCommittedWriteBuf<=cs->staging.nWriteBuf );
  if( nNeeded<0 || nNeeded > SQLITE_MAX_ALLOCATION_SIZE - cs->staging.nWriteBuf ){
    return SQLITE_TOOBIG;
  }
  nRequired = cs->staging.nWriteBuf + nNeeded;
  if( nRequired > cs->staging.nWriteBufAlloc ){
    i64 nNew = cs->staging.nWriteBufAlloc ? cs->staging.nWriteBufAlloc : CS_INIT_WRITEBUF_SIZE;
    u8 *pNew;

    while( nNew < nRequired ){
      if( nNew < 64*1024*1024 ){
        nNew *= 2;
      }else{
        nNew += nNew / 2;
      }
    }
    if( nNew > SQLITE_MAX_ALLOCATION_SIZE ){
      nNew = SQLITE_MAX_ALLOCATION_SIZE;
    }
    pNew = (u8 *)sqlite3_realloc64(cs->staging.pWriteBuf, (sqlite3_uint64)nNew);
    if( pNew == 0 ) return SQLITE_NOMEM;
    cs->staging.pWriteBuf = pNew;
    cs->staging.nWriteBufAlloc = nNew;
  }
  return SQLITE_OK;
}

void csMemSegRelease(ChunkMemSeg *pSeg){
  if( pSeg && --pSeg->nRef==0 ){
    sqlite3_free(pSeg->a);
    sqlite3_free(pSeg);
  }
}

void csMemSegFreeAll(ChunkStore *cs){
  int i;
  for(i=0; i<cs->staging.nMemSeg; i++) csMemSegRelease(cs->staging.aMemSeg[i]);
  sqlite3_free(cs->staging.aMemSeg);
  cs->staging.aMemSeg = 0;
  cs->staging.nMemSeg = 0;
  cs->staging.nMemSegAlloc = 0;
}

/* Everything in an in-memory store's write buffer has just committed. Hand
** the buffer to a segment instead of copying it, so its chunks stay put for
** cache entries that borrow them. */
int csMemSeal(ChunkStore *cs){
  ChunkStaging *st = &cs->staging;
  ChunkMemSeg *pSeg;
  u8 *a;
  assert( cs->isMemory );
  if( st->nWriteBuf==0 ) return SQLITE_OK;
  if( st->nMemSeg>=st->nMemSegAlloc ){
    int nNew = st->nMemSegAlloc ? st->nMemSegAlloc*2 : 16;
    ChunkMemSeg **aNew = sqlite3_realloc64(st->aMemSeg,
                                           (sqlite3_uint64)nNew*sizeof(*aNew));
    if( !aNew ) return SQLITE_NOMEM;
    st->aMemSeg = aNew;
    st->nMemSegAlloc = nNew;
  }
  pSeg = sqlite3_malloc(sizeof(*pSeg));
  if( !pSeg ) return SQLITE_NOMEM;
  a = st->pWriteBuf;
  if( st->nWriteBufAlloc - st->nWriteBuf > st->nWriteBuf/8 ){
    u8 *aFit = sqlite3_realloc64(a, (sqlite3_uint64)st->nWriteBuf);
    if( aFit ) a = aFit;
  }
  pSeg->a = a;
  pSeg->iBase = st->iMemBase;
  pSeg->n = st->nWriteBuf;
  pSeg->nRef = 1;
  st->aMemSeg[st->nMemSeg++] = pSeg;
  st->iMemBase += st->nWriteBuf;
  st->pWriteBuf = 0;
  st->nWriteBuf = 0;
  st->nWriteBufAlloc = 0;
  st->nCommittedWriteBuf = 0;
  return SQLITE_OK;
}

/* The chunk at a logical offset of an in-memory store, or 0 when the offset
** and size do not name one. *ppSeg is the segment holding a committed chunk,
** or 0 for one still in the write buffer. */
const u8 *csMemChunk(ChunkStore *cs, i64 iOffset, int nData, ChunkMemSeg **ppSeg){
  ChunkStaging *st = &cs->staging;
  int lo = 0, hi = st->nMemSeg-1;
  *ppSeg = 0;
  if( iOffset<0 || nData<0 ) return 0;
  if( iOffset>=st->iMemBase ){
    i64 iRel = iOffset - st->iMemBase;
    if( !st->pWriteBuf || iRel+4+nData>st->nWriteBuf ) return 0;
    return st->pWriteBuf + iRel + 4;
  }
  while( lo<=hi ){
    int mid = lo + (hi-lo)/2;
    ChunkMemSeg *p = st->aMemSeg[mid];
    if( iOffset<p->iBase ){
      hi = mid-1;
    }else if( iOffset>=p->iBase+p->n ){
      lo = mid+1;
    }else{
      if( iOffset-p->iBase+4+nData+CHUNK_STORE_BORROW_PAD>p->n ) return 0;
      *ppSeg = p;
      return p->a + (iOffset-p->iBase) + 4;
    }
  }
  return 0;
}

#endif
