
#ifdef DOLTLITE_PROLLY

#include "chunk_staging.h"
#include "chunk_store.h"
#include <string.h>

#define CS_INIT_PENDING_ALLOC 16
#define CS_INIT_WRITEBUF_SIZE 4096
#define CS_FILE_WARM_WRITEBUF_SIZE (64*1024)
#define CS_FILE_SEG_SIZE (1024*1024)
#define CS_FILE_SEG_RETAIN_MAX (2*1024*1024)
#define CS_MEM_SEG_MAX (1024*1024)
#define CS_PEND_HT_INIT_BITS 12
#define CS_PEND_HT_BLOOM_WORDS 1024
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
  sqlite3_free(pHT->aBloom);
  memset(pHT, 0, sizeof(*pHT));
}

static void csStagingHTReset(ChunkStagingHT *pHT){
  int initSize = 1 << CS_PEND_HT_INIT_BITS;
  if( pHT->nSize > initSize ){
    csStagingHTClear(pHT);
    return;
  }
  if( pHT->nBuilt > 0 ){
    if( pHT->aBucket ){
      memset(pHT->aBucket, 0xff, (size_t)pHT->nSize * sizeof(int));
    }
    if( pHT->aBloom ){
      memset(pHT->aBloom, 0, (size_t)(pHT->nBloomMask + 1) * sizeof(u64));
    }
    pHT->nBuilt = 0;
  }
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
  if( !st->pActiveMemSeg && st->nMemSeg>0 ){
    csFileSegReset(st, CS_FILE_SEG_RETAIN_MAX);
  }else{
    st->nWriteBuf = st->nCommittedWriteBuf;
  }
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
    sqlite3BeginBenignMalloc();
    pHT->aBloom = sqlite3_malloc(CS_PEND_HT_BLOOM_WORDS * (int)sizeof(u64));
    sqlite3EndBenignMalloc();
    if( pHT->aBloom ){
      memset(pHT->aBloom, 0, CS_PEND_HT_BLOOM_WORDS * sizeof(u64));
      pHT->nBloomMask = CS_PEND_HT_BLOOM_WORDS - 1;
    }else{
      pHT->nBloomMask = 0;
    }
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
      if( pHT->aBloom ){
        memset(pHT->aBloom, 0, (size_t)(pHT->nBloomMask + 1) * sizeof(u64));
      }
      pHT->nBuilt = 0;
    }
  }
  for(i=pHT->nBuilt; i<nEntry; i++){
    u32 b = csPendBucket(&aEntry[i].hash, pHT->nSize - 1);
    pHT->aNext[i] = pHT->aBucket[b];
    pHT->aBucket[b] = i;
    if( pHT->aBloom ){
      csStagingBloomAdd(pHT->aBloom, pHT->nBloomMask, &aEntry[i].hash);
    }
  }
  pHT->nBuilt = nEntry;
  return SQLITE_OK;
}

void csRecentHTSync(ChunkStore *cs){
  ChunkStaging *st = &cs->staging;
  if( st->nRecent < CS_RECENT_HT_MIN_COUNT ) return;
  if( st->recentHT.aBucket && st->recentHT.nBuilt==st->nRecent ) return;
  sqlite3BeginBenignMalloc();
  (void)csStagingHTEnsure(&st->recentHT, st->aRecent,
                          st->nRecent, st->nRecentAlloc);
  sqlite3EndBenignMalloc();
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

int csGrowPendingN(ChunkStore *cs, int nAdd){
  assert( cs!=0 && nAdd>=0 );
  return csGrowEntryPair(&cs->staging.aPending, &cs->staging.aPendingZeroTail,
                         &cs->staging.nPendingAlloc,
                         (i64)cs->staging.nPending + nAdd);
}

int csGrowRecent(ChunkStore *cs, int nAdd){
  assert( cs!=0 );
  assert( nAdd>=0 );
  assert( cs->staging.nRecent>=0 && cs->staging.nRecent<=cs->staging.nRecentAlloc );
  return csGrowEntryPair(&cs->staging.aRecent, &cs->staging.aRecentZeroTail,
                         &cs->staging.nRecentAlloc,
                         (i64)cs->staging.nRecent + nAdd);
}

static int csMemReserveSegSlot(ChunkStaging *st){
  if( st->nMemSeg>=st->nMemSegAlloc ){
    int nNew = st->nMemSegAlloc ? st->nMemSegAlloc*2 : 16;
    ChunkMemSeg **aNew = sqlite3_realloc64(
        st->aMemSeg, (sqlite3_uint64)nNew*sizeof(*aNew));
    if( !aNew ) return SQLITE_NOMEM;
    st->aMemSeg = aNew;
    st->nMemSegAlloc = nNew;
  }
  return SQLITE_OK;
}

static i64 csMemNextSegSize(int nMemSeg, i64 nNeeded){
  static const i64 aCap[5] = {
    CS_INIT_WRITEBUF_SIZE, 16*1024, 64*1024, 256*1024, 512*1024
  };
  i64 nCap = (nMemSeg<5) ? aCap[nMemSeg<0 ? 0 : nMemSeg] : CS_MEM_SEG_MAX;
  if( nNeeded > nCap ) nCap = nNeeded;
  if( nCap > SQLITE_MAX_ALLOCATION_SIZE ) nCap = SQLITE_MAX_ALLOCATION_SIZE;
  return nCap;
}

/* Seal the active in-memory write buffer into aMemSeg and allocate a fresh
** fixed-size segment for incoming chunks, avoiding realloc/vm_copy thrashing. */
static int csGrowMemWriteBuf(ChunkStore *cs, i64 nNeeded){
  ChunkStaging *st = &cs->staging;
  ChunkMemSeg *pNewSeg;
  i64 nCap;
  u8 *pNew;

  if( nNeeded<0 || nNeeded > SQLITE_MAX_ALLOCATION_SIZE ){
    return SQLITE_TOOBIG;
  }
  if( st->iMemBase > LARGEST_INT64 - st->nWriteBuf
   || st->iMemBase + st->nWriteBuf > LARGEST_INT64 - nNeeded ){
    return SQLITE_TOOBIG;
  }
  if( st->nWriteBuf <= st->nWriteBufAlloc - nNeeded ){
    return SQLITE_OK;
  }
  if( st->nWriteBuf>0 && csMemReserveSegSlot(st)!=SQLITE_OK ){
    return SQLITE_NOMEM;
  }
  nCap = csMemNextSegSize(st->nMemSeg + (st->nWriteBuf>0 ? 1 : 0), nNeeded);
  pNewSeg = (ChunkMemSeg *)sqlite3_malloc(sizeof(*pNewSeg));
  if( !pNewSeg ) return SQLITE_NOMEM;
  pNew = (u8 *)sqlite3_malloc64((sqlite3_uint64)nCap);
  if( !pNew ){
    sqlite3_free(pNewSeg);
    return SQLITE_NOMEM;
  }
  if( st->nWriteBuf==0 ){
    if( st->pActiveMemSeg ){
      csMemSegRelease(st->pActiveMemSeg);
    }else{
      sqlite3_free(st->pWriteBuf);
    }
  }else{
    assert( st->pActiveMemSeg!=0 && st->pActiveMemSeg->a==st->pWriteBuf );
    st->pActiveMemSeg->iBase = st->iMemBase;
    st->pActiveMemSeg->n = st->nWriteBuf;
    st->aMemSeg[st->nMemSeg++] = st->pActiveMemSeg;
    st->iMemBase += st->nWriteBuf;
    st->nWriteBuf = 0;
  }
  pNewSeg->a = pNew;
  pNewSeg->iBase = st->iMemBase;
  pNewSeg->n = 0;
  pNewSeg->nRef = 1;
  st->pActiveMemSeg = pNewSeg;
  st->pWriteBuf = pNew;
  st->nWriteBufAlloc = nCap;
  st->nCommittedWriteBuf = 0;
  return SQLITE_OK;
}

void csFileSegReset(ChunkStaging *st, i64 nRetainMax){
  int i;
  for(i=0; i<st->nMemSeg; i++) csMemSegRelease(st->aMemSeg[i]);
  st->nMemSeg = 0;
  st->nWriteBufAlloc -= st->iMemBase;
  st->iMemBase = 0;
  st->nWriteBuf = 0;
  if( st->nWriteBufAlloc > nRetainMax ){
    sqlite3_free(st->pWriteBuf);
    st->pWriteBuf = 0;
    st->nWriteBufAlloc = 0;
  }
}

static int csGrowFileWriteBuf(ChunkStore *cs, i64 nNeeded, int bAllowSeg){
  ChunkStaging *st = &cs->staging;
  i64 activeUsed, activeCap, nRequired;

  if( st->nPending==0 && st->nMemSeg>0 ){
    csFileSegReset(st, CS_FILE_SEG_RETAIN_MAX);
  }
  if( nNeeded<0 || nNeeded > SQLITE_MAX_ALLOCATION_SIZE
   || st->nWriteBuf > LARGEST_INT64 - nNeeded ){
    return SQLITE_TOOBIG;
  }
  if( !bAllowSeg && st->nMemSeg>0 ) return SQLITE_NOMEM;
  activeUsed = st->nWriteBuf - st->iMemBase;
  activeCap = st->nWriteBufAlloc - st->iMemBase;
  if( nNeeded <= activeCap - activeUsed ) return SQLITE_OK;
  nRequired = activeUsed + nNeeded;
  if( activeUsed==0 || !bAllowSeg
   || (st->nMemSeg==0 && nRequired<=CS_FILE_SEG_SIZE) ){
    i64 nNew = activeCap;
    u8 *pNew;
    if( nRequired > SQLITE_MAX_ALLOCATION_SIZE ) return SQLITE_TOOBIG;
    if( nNew==0 ){
      int nIdx = chunkIndexCount(&cs->index);
      nNew = st->nMemSeg>0 ? CS_FILE_SEG_SIZE
           : nIdx>=256     ? 256*1024
           : nIdx>=64      ? CS_FILE_WARM_WRITEBUF_SIZE
                           : CS_INIT_WRITEBUF_SIZE;
    }
    while( nNew < nRequired ){
      nNew = nNew < CS_FILE_SEG_SIZE/4 ? nNew * 4
           : nNew < CS_FILE_SEG_SIZE   ? CS_FILE_SEG_SIZE
                                       : nRequired;
    }
    pNew = (u8 *)sqlite3_realloc64(st->pWriteBuf, (sqlite3_uint64)nNew);
    if( !pNew ) return SQLITE_NOMEM;
    st->pWriteBuf = pNew;
    st->nWriteBufAlloc = st->iMemBase + nNew;
    return SQLITE_OK;
  }
  {
    i64 nCap = nNeeded > CS_FILE_SEG_SIZE ? nNeeded : CS_FILE_SEG_SIZE;
    ChunkMemSeg *pSealed;
    u8 *pNew;
    if( st->iMemBase > LARGEST_INT64 - activeUsed - 1
     || st->iMemBase + activeUsed + 1 > LARGEST_INT64 - nCap ){
      return SQLITE_TOOBIG;
    }
    if( csMemReserveSegSlot(st)!=SQLITE_OK ) return SQLITE_NOMEM;
    pSealed = (ChunkMemSeg *)sqlite3_malloc(sizeof(*pSealed));
    if( !pSealed ) return SQLITE_NOMEM;
    pNew = (u8 *)sqlite3_malloc64((sqlite3_uint64)nCap);
    if( !pNew ){ sqlite3_free(pSealed); return SQLITE_NOMEM; }
    pSealed->a = st->pWriteBuf;
    pSealed->iBase = st->iMemBase;
    pSealed->n = activeUsed;
    pSealed->nRef = 1;
    st->aMemSeg[st->nMemSeg++] = pSealed;
    /* +1 sentinel gap keeps csCommitWriteCoalesced on the single-buffer path
    ** and routes multi-segment commits through csWritePendingChunkData. */
    st->iMemBase += activeUsed + 1;
    st->pWriteBuf = pNew;
    st->nWriteBuf = st->iMemBase;
    st->nWriteBufAlloc = st->iMemBase + nCap;
    return SQLITE_OK;
  }
}

int csGrowWriteBufSeg(ChunkStore *cs, i64 nNeeded){
  assert( cs!=0 );
  assert( cs->staging.nWriteBuf>=0
       && cs->staging.nWriteBuf<=cs->staging.nWriteBufAlloc );
  assert( cs->staging.nCommittedWriteBuf>=0
       && cs->staging.nCommittedWriteBuf<=cs->staging.nWriteBuf );
  return cs->isMemory ? csGrowMemWriteBuf(cs, nNeeded)
                      : csGrowFileWriteBuf(cs, nNeeded, 1);
}

int csGrowWriteBuf(ChunkStore *cs, i64 nNeeded){
  assert( cs!=0 && cs->staging.nWriteBuf>=0
       && cs->staging.nWriteBuf<=cs->staging.nWriteBufAlloc );
  return cs->isMemory ? csGrowMemWriteBuf(cs, nNeeded)
                      : csGrowFileWriteBuf(cs, nNeeded, 0);
}

void csMemSegRelease(ChunkMemSeg *pSeg){
  if( pSeg && --pSeg->nRef==0 ){
    sqlite3_free(pSeg->a);
    sqlite3_free(pSeg);
  }
}

void csMemSegFreeAll(ChunkStore *cs){
  int i;
  if( cs->staging.pActiveMemSeg ){
    csMemSegRelease(cs->staging.pActiveMemSeg);
    cs->staging.pActiveMemSeg = 0;
    cs->staging.pWriteBuf = 0;
  }
  for(i=0; i<cs->staging.nMemSeg; i++) csMemSegRelease(cs->staging.aMemSeg[i]);
  sqlite3_free(cs->staging.aMemSeg);
  cs->staging.aMemSeg = 0;
  cs->staging.nMemSeg = 0;
  cs->staging.nMemSegAlloc = 0;
}

/* Everything in an in-memory store's write buffer up to nCommittedWriteBuf has
** just committed. Expose it on the active refcounted segment in place so small
** commits pack into the warm slab without per-commit allocation or copies. */
int csMemSeal(ChunkStore *cs){
  ChunkStaging *st = &cs->staging;
  assert( cs->isMemory );
  if( st->pActiveMemSeg ){
    st->pActiveMemSeg->iBase = st->iMemBase;
    st->pActiveMemSeg->n = st->nCommittedWriteBuf;
  }
  return SQLITE_OK;
}

/* The chunk at a logical offset of an in-memory store, or 0 when the offset
** and size do not name one. *ppSeg is the segment holding a committed chunk,
** or 0 for one still uncommitted in the write buffer. */
const u8 *csMemChunk(ChunkStore *cs, i64 iOffset, int nData, ChunkMemSeg **ppSeg){
  ChunkStaging *st = &cs->staging;
  int lo = 0, hi = st->nMemSeg-1;
  *ppSeg = 0;
  if( iOffset<0 || nData<0 ) return 0;
  if( iOffset>=st->iMemBase ){
    i64 iRel = iOffset - st->iMemBase;
    if( !st->pWriteBuf || iRel+4+nData>st->nWriteBuf ) return 0;
    if( st->pActiveMemSeg
     && iRel+4+nData+CHUNK_STORE_BORROW_PAD<=st->nCommittedWriteBuf ){
      *ppSeg = st->pActiveMemSeg;
    }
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
