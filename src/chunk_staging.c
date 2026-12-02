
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

void chunkStagingResetAfterSweep(ChunkStaging *st){
  st->nPending = 0;
  st->nRecent = 0;
  st->nRecentUncommitted = 0;
  st->iUncommittedStart = 0;
  st->iUncommittedBatchStart = 0;
  chunkStagingCloseSpill(st);
  sqlite3_free(st->aPendingHT);
  sqlite3_free(st->aPendingHTNext);
  st->aPendingHT = 0;
  st->aPendingHTNext = 0;
  st->nPendingHTBuilt = 0;
  st->nPendingHTNextAlloc = 0;
  st->nPendingHTSize = 0;
  sqlite3_free(st->aRecentHT);
  sqlite3_free(st->aRecentHTNext);
  st->aRecentHT = 0;
  st->aRecentHTNext = 0;
  st->nRecentHTBuilt = 0;
  st->nRecentHTNextAlloc = 0;
  st->nRecentHTSize = 0;
  st->nWriteBuf = 0;
}

static u32 csPendBucket(const ProllyHash *h, int nHTMask){
  return ((u32)h->data[0] | ((u32)h->data[1]<<8)
        | ((u32)h->data[2]<<16) | ((u32)h->data[3]<<24)) & (u32)nHTMask;
}

void csPendHTClear(ChunkStore *cs){
  sqlite3_free(cs->staging.aPendingHT);
  sqlite3_free(cs->staging.aPendingHTNext);
  cs->staging.aPendingHT = 0;
  cs->staging.aPendingHTNext = 0;
  cs->staging.nPendingHTBuilt = 0;
  cs->staging.nPendingHTNextAlloc = 0;
  cs->staging.nPendingHTSize = 0;
}

void csPendHTReset(ChunkStore *cs){
  int initSize = 1 << CS_PEND_HT_INIT_BITS;
  if( cs->staging.nPendingHTSize > initSize ){
    csPendHTClear(cs);
    return;
  }
  if( cs->staging.aPendingHT ){
    memset(cs->staging.aPendingHT, 0xff,
           cs->staging.nPendingHTSize * sizeof(int));
  }
  cs->staging.nPendingHTBuilt = 0;
}

void csRecentHTClear(ChunkStore *cs){
  sqlite3_free(cs->staging.aRecentHT);
  sqlite3_free(cs->staging.aRecentHTNext);
  cs->staging.aRecentHT = 0;
  cs->staging.aRecentHTNext = 0;
  cs->staging.nRecentHTBuilt = 0;
  cs->staging.nRecentHTSize = 0;
  cs->staging.nRecentHTNextAlloc = 0;
}

static int csPendHTRebuild(ChunkStore *cs){
  int i;
  memset(cs->staging.aPendingHT, 0xff, cs->staging.nPendingHTSize * sizeof(int));
  for(i=0; i<cs->staging.nPending; i++){
    u32 b = csPendBucket(&cs->staging.aPending[i].hash, cs->staging.nPendingHTSize - 1);
    cs->staging.aPendingHTNext[i] = cs->staging.aPendingHT[b];
    cs->staging.aPendingHT[b] = i;
  }
  cs->staging.nPendingHTBuilt = cs->staging.nPending;
  return SQLITE_OK;
}

static int csPendHTEnsure(ChunkStore *cs){
  int i;
  if( cs->staging.nPending==0 ) return SQLITE_OK;
  if( !cs->staging.aPendingHT ){
    int initSize = 1 << CS_PEND_HT_INIT_BITS;
    cs->staging.aPendingHT = sqlite3_malloc(initSize * (int)sizeof(int));
    if( !cs->staging.aPendingHT ) return SQLITE_NOMEM;
    memset(cs->staging.aPendingHT, 0xff, initSize * sizeof(int));
    cs->staging.nPendingHTSize = initSize;
    cs->staging.nPendingHTBuilt = 0;
  }
  if( cs->staging.nPending > cs->staging.nPendingHTSize * CS_PEND_HT_MAX_LOAD ){
    int newSize = cs->staging.nPendingHTSize * 4;
    int *aNew = sqlite3_realloc(cs->staging.aPendingHT, newSize * (int)sizeof(int));
    if( aNew ){
      cs->staging.aPendingHT = aNew;
      if( !cs->staging.aPendingHTNext || cs->staging.nPendingAlloc > cs->staging.nPendingHTNextAlloc ){
        int nAlloc = cs->staging.nPendingAlloc > 0 ? cs->staging.nPendingAlloc : 64;
        int *aNew2 = sqlite3_realloc(cs->staging.aPendingHTNext, nAlloc*(int)sizeof(int));
        if( !aNew2 ) return SQLITE_NOMEM;
        cs->staging.aPendingHTNext = aNew2;
        cs->staging.nPendingHTNextAlloc = nAlloc;
      }
      /* Mask follows both reallocs. A larger size with uninit buckets
      ** misses hits and treats garbage as next-indexes. */
      cs->staging.nPendingHTSize = newSize;
      return csPendHTRebuild(cs);
    }

  }
  if( !cs->staging.aPendingHTNext || cs->staging.nPendingAlloc > cs->staging.nPendingHTNextAlloc ){
    int nAlloc = cs->staging.nPendingAlloc > 0 ? cs->staging.nPendingAlloc : 64;
    int *aNew = sqlite3_realloc(cs->staging.aPendingHTNext, nAlloc*(int)sizeof(int));
    if( !aNew ) return SQLITE_NOMEM;
    cs->staging.aPendingHTNext = aNew;
    cs->staging.nPendingHTNextAlloc = nAlloc;
  }

  for(i=cs->staging.nPendingHTBuilt; i<cs->staging.nPending; i++){
    u32 b = csPendBucket(&cs->staging.aPending[i].hash, cs->staging.nPendingHTSize - 1);
    cs->staging.aPendingHTNext[i] = cs->staging.aPendingHT[b];
    cs->staging.aPendingHT[b] = i;
  }
  cs->staging.nPendingHTBuilt = cs->staging.nPending;
  return SQLITE_OK;
}

int csSearchPending(ChunkStore *cs, const ProllyHash *pHash, int *pIdx){
  int i; u32 b; int rc;
  assert( cs!=0 && pHash!=0 && pIdx!=0 );
  assert( cs->staging.nPending>=0 && cs->staging.nPending<=cs->staging.nPendingAlloc );
  *pIdx = -1;
  if( cs->staging.nPending==0 ) return SQLITE_OK;
  if( cs->staging.nPending < CS_PEND_HT_MIN_COUNT ){
    for(i=0; i<cs->staging.nPending; i++){
      if( prollyHashCompare(&cs->staging.aPending[i].hash, pHash)==0 ){
        *pIdx = i;
        return SQLITE_OK;
      }
    }
    return SQLITE_OK;
  }
  rc = csPendHTEnsure(cs);
  if( rc!=SQLITE_OK ){

    for(i=0; i<cs->staging.nPending; i++){
      if( prollyHashCompare(&cs->staging.aPending[i].hash, pHash)==0 ){
        *pIdx = i;
        return SQLITE_OK;
      }
    }
    return rc;
  }
  b = csPendBucket(pHash, cs->staging.nPendingHTSize - 1);
  i = cs->staging.aPendingHT[b];
  while( i>=0 ){
    if( prollyHashCompare(&cs->staging.aPending[i].hash, pHash)==0 ){
      *pIdx = i;
      return SQLITE_OK;
    }
    i = cs->staging.aPendingHTNext[i];
  }
  return SQLITE_OK;
}

static int csRecentHTEnsure(ChunkStore *cs){
  int i;
  if( cs->staging.nRecent==0 ) return SQLITE_OK;
  if( !cs->staging.aRecentHT ){
    int initSize = 1 << CS_PEND_HT_INIT_BITS;
    cs->staging.aRecentHT = sqlite3_malloc(initSize * (int)sizeof(int));
    if( !cs->staging.aRecentHT ) return SQLITE_NOMEM;
    memset(cs->staging.aRecentHT, 0xff, initSize * sizeof(int));
    cs->staging.nRecentHTSize = initSize;
    cs->staging.nRecentHTBuilt = 0;
  }
  if( cs->staging.nRecent > cs->staging.nRecentHTSize * CS_PEND_HT_MAX_LOAD ){
    int newSize = cs->staging.nRecentHTSize * 4;
    int *aNew = sqlite3_realloc(cs->staging.aRecentHT, newSize * (int)sizeof(int));
    if( !aNew ) return SQLITE_NOMEM;
    cs->staging.aRecentHT = aNew;
    cs->staging.nRecentHTSize = newSize;
    memset(cs->staging.aRecentHT, 0xff, cs->staging.nRecentHTSize * sizeof(int));
    cs->staging.nRecentHTBuilt = 0;
  }
  if( !cs->staging.aRecentHTNext || cs->staging.nRecentAlloc > cs->staging.nRecentHTNextAlloc ){
    int nAlloc = cs->staging.nRecentAlloc > 0 ? cs->staging.nRecentAlloc : 64;
    int *aNew = sqlite3_realloc(cs->staging.aRecentHTNext, nAlloc*(int)sizeof(int));
    if( !aNew ) return SQLITE_NOMEM;
    cs->staging.aRecentHTNext = aNew;
    cs->staging.nRecentHTNextAlloc = nAlloc;
  }
  for(i=cs->staging.nRecentHTBuilt; i<cs->staging.nRecent; i++){
    u32 b = csPendBucket(&cs->staging.aRecent[i].hash, cs->staging.nRecentHTSize - 1);
    cs->staging.aRecentHTNext[i] = cs->staging.aRecentHT[b];
    cs->staging.aRecentHT[b] = i;
  }
  cs->staging.nRecentHTBuilt = cs->staging.nRecent;
  return SQLITE_OK;
}

int csSearchRecent(ChunkStore *cs, const ProllyHash *pHash, int *pIdx){
  int i; u32 b; int rc;
  assert( cs!=0 && pHash!=0 && pIdx!=0 );
  assert( cs->staging.nRecent>=0 && cs->staging.nRecent<=cs->staging.nRecentAlloc );
  assert( cs->staging.nRecentUncommitted>=0
       && cs->staging.nRecentUncommitted<=cs->staging.nRecent );
  *pIdx = -1;
  if( cs->staging.nRecent==0 ) return SQLITE_OK;
  if( cs->staging.nRecent < CS_RECENT_HT_MIN_COUNT ){
    for(i=cs->staging.nRecent-1; i>=0; i--){
      if( prollyHashCompare(&cs->staging.aRecent[i].hash, pHash)==0 ){
        *pIdx = i;
        return SQLITE_OK;
      }
    }
    return SQLITE_OK;
  }
  rc = csRecentHTEnsure(cs);
  if( rc!=SQLITE_OK ){
    for(i=cs->staging.nRecent-1; i>=0; i--){
      if( prollyHashCompare(&cs->staging.aRecent[i].hash, pHash)==0 ){
        *pIdx = i;
        return SQLITE_OK;
      }
    }
    return rc;
  }
  b = csPendBucket(pHash, cs->staging.nRecentHTSize - 1);
  i = cs->staging.aRecentHT[b];
  while( i>=0 ){
    if( prollyHashCompare(&cs->staging.aRecent[i].hash, pHash)==0 ){
      *pIdx = i;
      return SQLITE_OK;
    }
    i = cs->staging.aRecentHTNext[i];
  }
  return SQLITE_OK;
}

int csGrowPending(ChunkStore *cs){
  assert( cs!=0 );
  assert( cs->staging.nPending>=0 && cs->staging.nPending<=cs->staging.nPendingAlloc );
  if( cs->staging.nPending >= cs->staging.nPendingAlloc ){
    i64 nNew = cs->staging.nPendingAlloc ? (i64)cs->staging.nPendingAlloc * 2
                                         : CS_INIT_PENDING_ALLOC;
    ChunkIndexEntry *aNew;
    i64 *aNewZ;
    if( nNew > (i64)0x7fffffff/(i64)sizeof(ChunkIndexEntry) ) return SQLITE_NOMEM;
    aNew = (ChunkIndexEntry *)sqlite3_realloc64(
      cs->staging.aPending, (sqlite3_uint64)nNew * sizeof(ChunkIndexEntry)
    );
    if( aNew == 0 ) return SQLITE_NOMEM;
    cs->staging.aPending = aNew;
    aNewZ = (i64 *)sqlite3_realloc64(
      cs->staging.aPendingZeroTail, (sqlite3_uint64)nNew * sizeof(i64)
    );
    if( aNewZ == 0 ) return SQLITE_NOMEM;
    cs->staging.aPendingZeroTail = aNewZ;
    cs->staging.nPendingAlloc = (int)nNew;
  }
  return SQLITE_OK;
}

int csGrowRecent(ChunkStore *cs, int nAdd){
  i64 nNeed;
  assert( cs!=0 );
  assert( nAdd>=0 );
  assert( cs->staging.nRecent>=0 && cs->staging.nRecent<=cs->staging.nRecentAlloc );
  nNeed = (i64)cs->staging.nRecent + nAdd;
  if( nNeed > cs->staging.nRecentAlloc ){
    i64 nNew = cs->staging.nRecentAlloc ? (i64)cs->staging.nRecentAlloc * 2
                                        : CS_INIT_PENDING_ALLOC;
    ChunkIndexEntry *aNew;
    i64 *aNewZ;
    while( nNew < nNeed ) nNew *= 2;
    if( nNew > (i64)0x7fffffff/(i64)sizeof(ChunkIndexEntry) ) return SQLITE_NOMEM;
    aNew = (ChunkIndexEntry *)sqlite3_realloc64(
      cs->staging.aRecent, (sqlite3_uint64)nNew * sizeof(ChunkIndexEntry)
    );
    if( aNew == 0 ) return SQLITE_NOMEM;
    cs->staging.aRecent = aNew;
    aNewZ = (i64 *)sqlite3_realloc64(
      cs->staging.aRecentZeroTail, (sqlite3_uint64)nNew * sizeof(i64)
    );
    if( aNewZ == 0 ) return SQLITE_NOMEM;
    cs->staging.aRecentZeroTail = aNewZ;
    cs->staging.nRecentAlloc = (int)nNew;
  }
  return SQLITE_OK;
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
