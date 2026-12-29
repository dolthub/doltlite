#ifdef DOLTLITE_PROLLY

#include "chunk_store_int.h"

static i64 csPendingDrainLimit(void){
#if defined(SQLITE_TEST) || defined(DOLTLITE_MECH_REPRO)
  const char *zEnv = getenv("DOLTLITE_CHUNK_PENDING_DRAIN_LIMIT");
  if( zEnv && zEnv[0] ){
    int n = atoi(zEnv);
    if( n>0 ) return (i64)n;
  }
#endif
  return (i64)CS_PENDING_DRAIN_LIMIT;
}

int chunkStoreStagingExceedsDrain(ChunkStore *cs){
  if( !cs ) return 0;
  return cs->staging.nWriteBuf >= csPendingDrainLimit();
}

int chunkStoreHasMany(ChunkStore *cs, const ProllyHash *aHash, int nHash, u8 *aResult){
  int i;
  for(i=0; i<nHash; i++){
    int has = 0;
    int rc = chunkStoreHas(cs, &aHash[i], &has);
    if( rc!=SQLITE_OK ) return rc;
    aResult[i] = has ? 1 : 0;
  }
  return SQLITE_OK;
}

static SQLITE_INLINE int csHashEqFast(const ProllyHash *a, const ProllyHash *b){
  u64 x, y;
  memcpy(&x, a->data, 8);
  memcpy(&y, b->data, 8);
  return x==y && memcmp(a->data + 8, b->data + 8, PROLLY_HASH_SIZE - 8)==0;
}

static SQLITE_INLINE int csProbeEntriesFast(
  const ChunkStagingHT *pHT,
  const ChunkIndexEntry *aEntry,
  int nEntry,
  int nMinHT,
  const ProllyHash *pHash,
  int *pFound
){
  int i;
  if( nEntry==0 ){
    *pFound = 0;
    return 1;
  }
  if( nEntry < nMinHT ){
    for(i=0; i<nEntry; i++){
      if( csHashEqFast(&aEntry[i].hash, pHash) ){
        *pFound = 1;
        return 1;
      }
    }
    *pFound = 0;
    return 1;
  }
  if( pHT->aBucket && pHT->nBuilt==nEntry ){
    u32 b;
    if( pHT->aBloom
     && !csStagingBloomMayContain(pHT->aBloom, pHT->nBloomMask, pHash) ){
      *pFound = 0;
      return 1;
    }
    b = CS_READ_U32(pHash->data) & (u32)(pHT->nSize - 1);
    for(i=pHT->aBucket[b]; i>=0; i=pHT->aNext[i]){
      if( csHashEqFast(&aEntry[i].hash, pHash) ){
        *pFound = 1;
        return 1;
      }
    }
    *pFound = 0;
    return 1;
  }
  return 0;
}

static SQLITE_INLINE int csIndexBloomRejectFast(
  const ChunkIndex *idx,
  const ProllyHash *pHash
){
  if( idx->lazy.active || !idx->aBloom
   || idx->pBloomFor!=idx->aIndex || idx->nBloomFor!=idx->nIndex ){
    return 0;
  }
  return !csStagingBloomMayContain(idx->aBloom, idx->nBloomMask, pHash);
}

int chunkStoreHas(ChunkStore *cs, const ProllyHash *hash, int *pHas){
  int idx = -1;
  int rc;
  int found = 0;
  ChunkIndexEntry entry;
  *pHas = 0;
  if( cs->notADatabase ) return SQLITE_NOTADB;
  if( (cs->index.nIndex>0 || cs->index.lazy.active)
   && !csIndexBloomRejectFast(&cs->index, hash) ){
    rc = csIndexLookup(cs, hash, &entry, pHas);
    if( rc!=SQLITE_OK ) return rc;
    if( *pHas ) return SQLITE_OK;
  }
  if( csProbeEntriesFast(&cs->staging.recentHT, cs->staging.aRecent,
                         cs->staging.nRecent, 64, hash, &found) ){
    if( found ){ *pHas = 1; return SQLITE_OK; }
  }else{
    rc = csSearchRecent(cs, hash, &idx);
    if( rc!=SQLITE_OK ) return rc;
    if( idx >= 0 ){ *pHas = 1; return SQLITE_OK; }
  }
  if( csProbeEntriesFast(&cs->staging.pendingHT, cs->staging.aPending,
                         cs->staging.nPending, 16, hash, &found) ){
    if( found ){ *pHas = 1; return SQLITE_OK; }
  }else{
    rc = csSearchPending(cs, hash, &idx);
    if( rc!=SQLITE_OK ) return rc;
    if( idx >= 0 ){ *pHas = 1; return SQLITE_OK; }
  }
  if( cs->pChunkSource ){
    return chunkStoreSourceHas(cs, hash, pHas);
  }
  return SQLITE_OK;
}

static int csVerifyChunkBytes(
  const ProllyHash *hash,
  const u8 *pData,
  int nData
){
  ProllyHash h;
  prollyHashCompute(pData, nData, &h);
  return memcmp(&h, hash, sizeof(ProllyHash))==0 ? SQLITE_OK : SQLITE_CORRUPT;
}

int chunkStoreVerifyChunk(
  const ProllyHash *hash,
  u8 **ppData,
  int *pnData,
  ProllyStats *pStats
){
  int nData = *pnData;
  if( csVerifyChunkBytes(hash, *ppData, nData)!=SQLITE_OK ){
    sqlite3_free(*ppData);
    *ppData = 0;
    *pnData = 0;
    return SQLITE_CORRUPT;
  }
  prollyStatAdd(pStats, nChunkRead, 1);
  prollyStatAdd(pStats, nVerifyBytes, (u64)nData);
  return SQLITE_OK;
}

static int csReadChunkFromFile(
  sqlite3_file *pFile,
  const ChunkIndexEntry *e,
  const ProllyHash *pHash,
  u8 **ppData,
  int *pnData,
  ProllyStats *pStats
){
  u8 *pBuf;
  int rc;
  int sz = e->size;

  if( sz > INT_MAX - 4 ) return SQLITE_TOOBIG;
  pBuf = (u8*)sqlite3_malloc(sz + 4);
  if( !pBuf ) return SQLITE_NOMEM;
  rc = csReadSlicedFile(pFile, pBuf, (i64)sz + 4, e->offset);
  if( rc!=SQLITE_OK ){
    sqlite3_free(pBuf);
    return rc;
  }
  if( CS_READ_U32(pBuf)!=(u32)sz ){
    sqlite3_free(pBuf);
    return SQLITE_CORRUPT;
  }
  if( sz > 0 ) memmove(pBuf, pBuf + 4, sz);
  *ppData = pBuf;
  *pnData = sz;
  return chunkStoreVerifyChunk(pHash, ppData, pnData, pStats);
}

int csReadChunk(
  ChunkStore *cs,
  const ChunkIndexEntry *e,
  const ProllyHash *pHash,
  u8 **ppData,
  int *pnData
){
  return csReadChunkFromFile(cs->file.pFile, e, pHash, ppData, pnData,
                             cs->pStats);
}

static int csCheckReadable(ChunkStore *cs){
  if( cs->notADatabase ) return SQLITE_NOTADB;
  if( cs->iFailedRootOff ){
    int rc = csScrubFailedRoot(cs);
    if( rc!=SQLITE_OK ) return rc;
  }
  if( cs->corruptMidStream ) return SQLITE_CORRUPT;
  return SQLITE_OK;
}

int chunkStoreGet(
  ChunkStore *cs,
  const ProllyHash *hash,
  u8 **ppData,
  int *pnData
){
  int idx;
  int rc;

  *ppData = 0;
  *pnData = 0;

  rc = csCheckReadable(cs);
  if( rc!=SQLITE_OK ) return rc;

  idx = -1;
  if( cs->staging.nPending > 0 ){
    rc = csSearchPending(cs, hash, &idx);
    if( rc!=SQLITE_OK ) return rc;
  }
  if( idx >= 0 ){
    ChunkIndexEntry *e = &cs->staging.aPending[idx];
    i64 off = e->offset;
    int sz = e->size;
    i64 nZ = cs->staging.aPendingZeroTail[idx];
    u8 *pCopy = (u8 *)sqlite3_malloc(sz > 0 ? sz : 1);
    if( pCopy == 0 ) return SQLITE_NOMEM;

    if( sz > nZ ){
      if( cs->isMemory ){
        ChunkMemSeg *pSeg = 0;
        const u8 *pChunk = csMemChunk(cs, off, sz, &pSeg);
        if( !pChunk ){
          sqlite3_free(pCopy);
          return SQLITE_CORRUPT;
        }
        memcpy(pCopy, pChunk, (size_t)sz);
      }else{
        const u8 *pChunk = csFileStagingPtr(&cs->staging, off);
        if( !pChunk ){ sqlite3_free(pCopy); return SQLITE_CORRUPT; }
        memcpy(pCopy, pChunk + 4, (size_t)(sz - nZ));
      }
    }
    if( nZ>0 ) memset(pCopy + (sz - nZ), 0, (size_t)nZ);
    *ppData = pCopy;
    *pnData = sz;
    /* Memory-store bytes are private copies hashed by chunkStorePut(). */
    if( cs->isMemory ){
      prollyStatAdd(cs->pStats, nChunkRead, 1);
      return SQLITE_OK;
    }
    return chunkStoreVerifyChunk(hash, ppData, pnData, cs->pStats);
  }

  if( !cs->isMemory && cs->openPending && !cs->snapshotPinned ){
    int changed = 0;
    rc = chunkStoreRefreshIfChanged(cs, &changed);
    if( rc!=SQLITE_OK ) return rc;
  }

  {
    ChunkIndexEntry *e;
    ChunkIndexEntry indexEntry;
    int found = 0;
    idx = -1;
    if( cs->staging.nRecent > 0 ){
      rc = csSearchRecent(cs, hash, &idx);
      if( rc!=SQLITE_OK ) return rc;
    }
    if( idx >= 0 ){
      e = &cs->staging.aRecent[idx];
      if( cs->staging.pSpillFile ){
        return csReadChunkFromFile(cs->staging.pSpillFile, e, hash,
                                   ppData, pnData, cs->pStats);
      }
    }else{
      rc = csIndexLookup(cs, hash, &indexEntry, &found);
      if( rc!=SQLITE_OK ) return rc;
      if( !found ){
        return chunkStoreSourceGet(cs, hash, ppData, pnData);
      }
      e = &indexEntry;
    }

    if( cs->file.pFile == 0 ){
      ChunkMemSeg *pSeg;
      const u8 *pChunk;
      if( !cs->isMemory ) return SQLITE_CANTOPEN;
      pChunk = csMemChunk(cs, e->offset, e->size, &pSeg);
      if( pChunk ){
        u8 *pCopy = (u8 *)sqlite3_malloc(e->size > 0 ? e->size : 1);
        if( pCopy == 0 ) return SQLITE_NOMEM;
        if( e->size > 0 ) memcpy(pCopy, pChunk, e->size);
        *ppData = pCopy;
        *pnData = e->size;
        return SQLITE_OK;
      }
      return SQLITE_CORRUPT;
    }

    return csReadChunk(cs, e, hash, ppData, pnData);
  }
}

typedef struct CsBatchRead CsBatchRead;
struct CsBatchRead {
  ChunkIndexEntry entry;
  int iOut;
};

static int csBatchReadCmp(const void *a, const void *b){
  const CsBatchRead *p = (const CsBatchRead*)a;
  const CsBatchRead *q = (const CsBatchRead*)b;
  if( p->entry.offset<q->entry.offset ) return -1;
  if( p->entry.offset>q->entry.offset ) return 1;
  return p->iOut - q->iOut;
}

static int csReadBatchFitsGap(
  i64 iStart,
  i64 iEnd,
  const ChunkIndexEntry *e,
  int maxBytes,
  int maxGap
){
  return e->offset>=iEnd && e->offset-iEnd<=maxGap
      && e->offset-iStart<=maxBytes-e->size-4;
}

static int csReadBatchFits(i64 iStart, i64 iEnd, const ChunkIndexEntry *e){
  return csReadBatchFitsGap(iStart, iEnd, e, CHUNK_READ_BATCH_BYTES,
                            CS_WAL_CHUNK_HDR_SIZE);
}

static int csReadBatchEntryBoundsMax(
  const ChunkStore *cs,
  const ChunkIndexEntry *e,
  int minSize,
  int maxBytes
){
  return e->size>=minSize
      && e->size<=maxBytes-4
      && e->offset>=CHUNK_MANIFEST_SIZE
      && e->offset<=cs->file.iFileSize - e->size - 4;
}

static int csReadBatchEntryBounds(
  const ChunkStore *cs,
  const ChunkIndexEntry *e,
  int minSize
){
  return csReadBatchEntryBoundsMax(cs, e, minSize, CHUNK_READ_BATCH_BYTES);
}

static int csReadBatchUnpackRun(
  ChunkStore *cs,
  const ProllyHash *aHash,
  const CsBatchRead *aRead,
  int iFirst,
  int iLast,
  i64 iStart,
  const u8 *pBuf,
  u8 **apData,
  int *anData
){
  int k;
  for(k=iFirst; k<iLast; ){
    const u8 *apSrc[16];
    int anSrc[16];
    ProllyHash aActual[16];
    int nGrp = MIN(iLast - k, 16);
    int m;
    for(m=0; m<nGrp; m++){
      const ChunkIndexEntry *e = &aRead[k+m].entry;
      const u8 *p = pBuf + (e->offset - iStart);
      if( CS_READ_U32(p)!=(u32)e->size ) return SQLITE_CORRUPT;
      apSrc[m] = p + 4;
      anSrc[m] = e->size;
    }
    prollyHashComputeMany(apSrc, anSrc, nGrp, aActual);
    for(m=0; m<nGrp; m++){
      int out = aRead[k+m].iOut;
      int sz = anSrc[m];
      if( memcmp(&aActual[m], &aHash[out], sizeof(ProllyHash))!=0 ){
        return SQLITE_CORRUPT;
      }
      apData[out] = sqlite3_malloc(sz + 4);
      if( !apData[out] ) return SQLITE_NOMEM;
      if( sz > 0 ) memcpy(apData[out], apSrc[m], (size_t)sz);
      anData[out] = sz;
      prollyStatAdd(cs->pStats, nChunkRead, 1);
      prollyStatAdd(cs->pStats, nVerifyBytes, (u64)sz);
    }
    k += nGrp;
  }
  return SQLITE_OK;
}

int chunkStoreReadBatch(
  ChunkStore *cs,
  const ProllyHash *aHash,
  int nHash,
  u8 **apData,
  int *anData,
  int *pnRead
){
  CsBatchRead aRead[CHUNK_READ_BATCH_MAX];
  u8 *pBuf = 0;
  int nBufAlloc = 0;
  int batchBytes = CHUNK_READ_BATCH_BYTES;
  int nRead = 0;
  int nMax = MIN(nHash, CHUNK_READ_BATCH_MAX);
  int rc = SQLITE_OK;
  int i;

  *pnRead = 0;
  if( nHash<0 || nHash>CHUNK_READ_BATCH_MAX ) return SQLITE_MISUSE;
  if( nHash==0 ) return SQLITE_OK;
  memset(apData, 0, nMax*sizeof(*apData));
  memset(anData, 0, nMax*sizeof(*anData));
  rc = csCheckReadable(cs);
  if( rc!=SQLITE_OK ) return rc;
  if( cs->file.pFile && !cs->staging.pSpillFile
   && csMaxWriteSlice(cs->file.pFile) > CHUNK_READ_BATCH_BYTES ){
    batchBytes = CHUNK_READ_BATCH_LARGE_BYTES;
  }
  for(i=0; cs->file.pFile && !cs->staging.pSpillFile && i<nMax; i++){
    ChunkIndexEntry e;
    int idx;
    int found = 0;
    rc = csSearchPending(cs, &aHash[i], &idx);
    if( rc!=SQLITE_OK ) return rc;
    if( idx>=0 ) break;
    rc = csSearchRecent(cs, &aHash[i], &idx);
    if( rc!=SQLITE_OK ) return rc;
    if( idx>=0 ){
      e = cs->staging.aRecent[idx];
    }else{
      rc = csIndexLookup(cs, &aHash[i], &e, &found);
      if( rc!=SQLITE_OK ) return rc;
      if( !found ) break;
    }
    if( !csReadBatchEntryBoundsMax(cs, &e, 0, batchBytes) ) break;
    aRead[nRead].entry = e;
    aRead[nRead++].iOut = i;
  }
  if( nRead==0 ){
    rc = chunkStoreGet(cs, aHash, apData, anData);
    if( rc==SQLITE_NOTFOUND ) rc = SQLITE_OK;
    if( rc==SQLITE_OK ) *pnRead = 1;
    return rc;
  }
  qsort(aRead, nRead, sizeof(*aRead), csBatchReadCmp);
  for(i=0; i<nRead && rc==SQLITE_OK; ){
    i64 iStart = aRead[i].entry.offset;
    i64 iEnd = iStart+aRead[i].entry.size+4;
    int j = i+1;
    int nSpan;
    while( j<nRead
        && csReadBatchFitsGap(iStart, iEnd, &aRead[j].entry,
                              batchBytes, CHUNK_READ_BATCH_MAX_GAP) ){
      iEnd = aRead[j].entry.offset+aRead[j].entry.size+4;
      j++;
    }
    if( j==i+1 ){
      int out = aRead[i].iOut;
      rc = csReadChunk(cs, &aRead[i].entry, &aHash[out],
                       &apData[out], &anData[out]);
      i = j;
      continue;
    }
    nSpan = (int)(iEnd - iStart);
    if( nSpan > nBufAlloc ){
      int nNeed = nSpan > CHUNK_READ_BATCH_BYTES ? batchBytes
                : CHUNK_READ_BATCH_BYTES;
      u8 *pNew = sqlite3_realloc(pBuf, nNeed);
      if( !pNew ){
        rc = SQLITE_NOMEM;
        break;
      }
      pBuf = pNew;
      nBufAlloc = nNeed;
    }
    rc = csReadSliced(cs, pBuf, iEnd-iStart, iStart);
    if( rc==SQLITE_OK ){
      rc = csReadBatchUnpackRun(cs, aHash, aRead, i, j, iStart, pBuf,
                                apData, anData);
    }
    i = j;
  }
  sqlite3_free(pBuf);
  if( rc==SQLITE_OK ){
    *pnRead = nRead;
  }else{
    for(i=0; i<nMax; i++){
      sqlite3_free(apData[i]);
      apData[i] = 0;
      anData[i] = 0;
    }
  }
  return rc;
}

int chunkStoreBorrow(
  ChunkStore *cs,
  const ProllyHash *hash,
  const u8 **ppData,
  int *pnData,
  void **ppSeg
){
  ChunkIndexEntry e;
  ChunkMemSeg *pSeg = 0;
  const u8 *pChunk;
  int idx = -1;
  int found = 0;
  int rc;

  *ppData = 0;
  *pnData = 0;
  *ppSeg = 0;
  if( !cs->isMemory || cs->notADatabase || cs->corruptMidStream ){
    return SQLITE_NOTFOUND;
  }
  if( cs->staging.nRecent > 0 ){
    rc = csSearchRecent(cs, hash, &idx);
    if( rc!=SQLITE_OK ) return rc;
  }
  if( idx>=0 ){
    e = cs->staging.aRecent[idx];
    found = 1;
  }else{
    rc = csIndexLookupDirect(cs, hash, &e, &found);
    if( rc!=SQLITE_OK ) return rc;
  }
  if( !found
   || e.offset >= cs->staging.iMemBase + cs->staging.nCommittedWriteBuf ){
    return SQLITE_NOTFOUND;
  }
  pChunk = csMemChunk(cs, e.offset, e.size, &pSeg);
  if( !pChunk || !pSeg ) return SQLITE_CORRUPT;
  pSeg->nRef++;
  *ppData = pChunk;
  *pnData = e.size;
  *ppSeg = pSeg;
  return SQLITE_OK;
}

void chunkStoreBorrowRelease(void *pSeg){
  csMemSegRelease((ChunkMemSeg*)pSeg);
}

int chunkStoreReadAhead(
  ChunkStore *cs,
  const ProllyHash *aHash,
  int nHash,
  int (*xCached)(void*, const ProllyHash*),
  int (*xRead)(void*, const ProllyHash*, const u8*, int),
  void *pCtx
){
  ChunkIndexEntry aEntry[CHUNK_READ_AHEAD_MAX];
  i64 iStart = 0;
  i64 iEnd = 0;
  u8 *aData;
  int nEntry = 0;
  int i;
  int rc;

  rc = csCheckReadable(cs);
  if( rc!=SQLITE_OK ) return rc;
  if( !cs->file.pFile ) return SQLITE_OK;
  for(i=0; i<nHash && i<CHUNK_READ_AHEAD_MAX; i++){
    ChunkIndexEntry e;
    int idx = -1;
    int found = 0;
    rc = csSearchRecent(cs, &aHash[i], &idx);
    if( rc!=SQLITE_OK ) return rc;
    if( idx>=0 ){
      e = cs->staging.aRecent[idx];
      found = 1;
    }else{
      rc = csIndexLookup(cs, &aHash[i], &e, &found);
      if( rc!=SQLITE_OK ) return rc;
    }
    if( !found || !csReadBatchEntryBounds(cs, &e, 1) ) break;
    if( nEntry && !csReadBatchFits(iStart, iEnd, &e) ) break;
    if( nEntry==0 ) iStart = e.offset;
    if( e.offset-iStart>CHUNK_READ_BATCH_BYTES-e.size-4 ) break;
    iEnd = e.offset+e.size+4;
    aEntry[nEntry++] = e;
  }
  if( nEntry<2 ) return SQLITE_OK;
  aData = sqlite3_malloc((int)(iEnd-iStart));
  if( !aData ) return SQLITE_NOMEM;
  rc = csReadSliced(cs, aData, iEnd-iStart, iStart);
  for(i=0; rc==SQLITE_OK && i<nEntry; i++){
    ChunkIndexEntry *e = &aEntry[i];
    const u8 *p = aData+(e->offset-iStart);
    if( xCached(pCtx, &e->hash) ) continue;
    if( CS_READ_U32(p)!=(u32)e->size ){
      rc = SQLITE_CORRUPT;
      break;
    }
    rc = csVerifyChunkBytes(&e->hash, p+4, e->size);
    if( rc!=SQLITE_OK ) break;
    rc = xRead(pCtx, &e->hash, p+4, e->size);
  }
  sqlite3_free(aData);
  return rc;
}

static int csVerifySparseZeroTail(
  const ProllyHash *hash,
  u8 *pBuf,
  int nSize,
  int nPhys,
  i64 zeroTail,
  u8 **ppData,
  int *pnData,
  int *pnDataPhys
){
  ProllyHash h;
  prollyHashComputeZeroTail(pBuf, nPhys, zeroTail, &h);
  if( memcmp(&h, hash, sizeof(ProllyHash))!=0 ){
    sqlite3_free(pBuf);
    return SQLITE_CORRUPT;
  }
  *ppData = pBuf;
  *pnData = nSize;
  *pnDataPhys = nPhys;
  return SQLITE_OK;
}

int chunkStoreGetSparse(
  ChunkStore *cs,
  const ProllyHash *hash,
  u8 **ppData,
  int *pnData,
  int *pnDataPhys
){
  int idx;
  int rc;

  *ppData = 0;
  *pnData = 0;
  *pnDataPhys = 0;
  if( cs->notADatabase ) return SQLITE_NOTADB;

  if( cs->corruptMidStream ) return SQLITE_CORRUPT;

  idx = -1;
  if( cs->staging.nPending > 0 ){
    rc = csSearchPending(cs, hash, &idx);
    if( rc!=SQLITE_OK ) return rc;
  }
  if( idx>=0 && cs->staging.aPendingZeroTail
   && cs->staging.aPendingZeroTail[idx]>0 ){
    ChunkIndexEntry *e = &cs->staging.aPending[idx];
    i64 zeroTail = cs->staging.aPendingZeroTail[idx];
    int nPhys;
    u8 *pBuf;

    if( zeroTail<0 || zeroTail>(i64)e->size ) return SQLITE_CORRUPT;
    nPhys = e->size - (int)zeroTail;
    pBuf = (u8*)sqlite3_malloc(nPhys>0 ? nPhys : 1);
    if( !pBuf ) return SQLITE_NOMEM;
    if( nPhys>0 ){
      const u8 *pChunk = csFileStagingPtr(&cs->staging, e->offset);
      if( !pChunk ){ sqlite3_free(pBuf); return SQLITE_CORRUPT; }
      memcpy(pBuf, pChunk + 4, nPhys);
    }
    return csVerifySparseZeroTail(hash, pBuf, e->size, nPhys, zeroTail,
                                  ppData, pnData, pnDataPhys);
  }

  idx = -1;
  if( cs->staging.nRecent > 0 ){
    rc = csSearchRecent(cs, hash, &idx);
    if( rc!=SQLITE_OK ) return rc;
  }
  if( idx>=0 && cs->staging.aRecentZeroTail
   && cs->staging.aRecentZeroTail[idx]>0 ){
    ChunkIndexEntry *e = &cs->staging.aRecent[idx];
    i64 zeroTail = cs->staging.aRecentZeroTail[idx];
    int nPhys;
    u8 *pBuf;

    if( zeroTail<0 || zeroTail>(i64)e->size ) return SQLITE_CORRUPT;
    nPhys = e->size - (int)zeroTail;
    pBuf = (u8*)sqlite3_malloc(nPhys + 4);
    if( !pBuf ) return SQLITE_NOMEM;
    rc = csReadSlicedFile(
        cs->staging.pSpillFile ? cs->staging.pSpillFile : cs->file.pFile,
        pBuf, (i64)nPhys + 4, e->offset);
    if( rc!=SQLITE_OK ){
      sqlite3_free(pBuf);
      return rc;
    }
    if( (int)CS_READ_U32(pBuf) != e->size ){
      sqlite3_free(pBuf);
      return SQLITE_CORRUPT;
    }
    memmove(pBuf, pBuf + 4, nPhys);
    return csVerifySparseZeroTail(hash, pBuf, e->size, nPhys, zeroTail,
                                  ppData, pnData, pnDataPhys);
  }

  rc = chunkStoreGet(cs, hash, ppData, pnData);
  if( rc==SQLITE_OK ) *pnDataPhys = *pnData;
  return rc;
}

void csFillChunkHdr(u8 *p, const ProllyHash *pHash, u32 size){
  p[0] = CS_WAL_TAG_CHUNK;
  memcpy(p + CS_WAL_CHUNK_HASH_OFF, pHash, PROLLY_HASH_SIZE);
  CS_WRITE_U32(p + CS_WAL_CHUNK_LEN_OFF, size);
}

static int csWriteBufSlice(
  sqlite3_file *pFile, const u8 *pSrc, i64 remaining, i64 *pWriteOff,
  i64 maxWrite, void (*xBeforeWrite)(void*), void *pBeforeCtx, int *pbWrote
){
  int rc = SQLITE_OK;
  i64 writeOff = *pWriteOff;
  while( remaining > 0 ){
    int toWrite = remaining > maxWrite ? (int)maxWrite : (int)remaining;
    if( xBeforeWrite ) xBeforeWrite(pBeforeCtx);
    if( pbWrote ) *pbWrote = 1;
    rc = sqlite3OsWrite(pFile, pSrc, toWrite, writeOff);
    pSrc += toWrite; writeOff += toWrite; remaining -= toWrite;
    if( rc!=SQLITE_OK ) break;
  }
  *pWriteOff = writeOff;
  return rc;
}

int csWritePendingChunkData(
  ChunkStore *cs, sqlite3_file *pFile, i64 *pWriteOff, int bForcePerChunk,
  void (*xBeforeWrite)(void*), void *pBeforeCtx, int *pbWrote
){
  static const u8 aZeroWin[65536];
  ChunkStaging *st = &cs->staging;
  i64 writeOff = *pWriteOff;
  i64 totalBytes = 0, segOff = 0;
  int dense = !bForcePerChunk, segIdx = 0, i, rc = SQLITE_OK;

  if( st->nPending<=0 ) return SQLITE_OK;
  for(i=0; i<st->nPending; i++){
    ChunkIndexEntry *pe = &st->aPending[i];
    i64 recBytes = (i64)CS_WAL_CHUNK_HDR_SIZE + (i64)pe->size;
    if( totalBytes > LARGEST_INT64 - recBytes ) return SQLITE_TOOBIG;
    if( dense ){
      if( st->aPendingZeroTail[i]!=0 ){
        dense = 0;
      }else{
        i64 base;
        while( segIdx < st->nMemSeg && segOff == st->aMemSeg[segIdx]->n ){
          segIdx++; segOff = 0;
        }
        base = segIdx < st->nMemSeg ? st->aMemSeg[segIdx]->iBase : st->iMemBase;
        if( pe->offset != base + segOff + CS_WAL_CHUNK_LEN_OFF ) dense = 0;
        segOff += recBytes;
      }
    }
    totalBytes += recBytes;
  }
  if( writeOff > LARGEST_INT64 - totalBytes ) return SQLITE_TOOBIG;
  if( dense ){
    while( segIdx < st->nMemSeg && segOff == st->aMemSeg[segIdx]->n ){
      segIdx++; segOff = 0;
    }
    if( segIdx!=st->nMemSeg || segOff!=st->nWriteBuf - st->iMemBase ) dense = 0;
  }

  if( dense ){
    i64 maxWrite = xBeforeWrite ? 65536 : csMaxWriteSlice(pFile);
    int s;
    for(s=0; s<st->nMemSeg && rc==SQLITE_OK; s++){
      rc = csWriteBufSlice(pFile, st->aMemSeg[s]->a, st->aMemSeg[s]->n,
                           &writeOff, maxWrite, xBeforeWrite, pBeforeCtx, pbWrote);
    }
    if( rc==SQLITE_OK && st->nWriteBuf > st->iMemBase ){
      rc = csWriteBufSlice(pFile, st->pWriteBuf, st->nWriteBuf - st->iMemBase,
                           &writeOff, maxWrite, xBeforeWrite, pBeforeCtx, pbWrote);
    }
    *pWriteOff = writeOff;
    return rc;
  }

  for(i=0; i<st->nPending; i++){
    ChunkIndexEntry *pe = &st->aPending[i];
    u8 recHdr[CS_WAL_CHUNK_HDR_SIZE];
    const u8 *pSrc = csFileStagingPtr(st, pe->offset);
    i64 zeroTail = st->aPendingZeroTail[i];
    int remaining = (int)(pe->size - zeroTail);

    if( !pSrc ){ rc = SQLITE_CORRUPT; break; }
    csFillChunkHdr(recHdr, &pe->hash, (u32)pe->size);
    if( xBeforeWrite ) xBeforeWrite(pBeforeCtx);
    if( pbWrote ) *pbWrote = 1;
    rc = sqlite3OsWrite(pFile, recHdr, CS_WAL_CHUNK_HDR_SIZE, writeOff);
    writeOff += CS_WAL_CHUNK_HDR_SIZE;
    if( rc==SQLITE_OK && remaining > 0 ){
      rc = csWriteBufSlice(pFile, pSrc + 4, remaining, &writeOff, 65536,
                           xBeforeWrite, pBeforeCtx, 0);
    }
    while( zeroTail > 0 && rc==SQLITE_OK ){
      int toWrite = zeroTail > (i64)sizeof(aZeroWin)
                  ? (int)sizeof(aZeroWin) : (int)zeroTail;
      if( xBeforeWrite ) xBeforeWrite(pBeforeCtx);
      rc = sqlite3OsWrite(pFile, aZeroWin, toWrite, writeOff);
      writeOff += toWrite; zeroTail -= toWrite;
    }
    if( rc!=SQLITE_OK ) break;
  }
  *pWriteOff = writeOff;
  return rc;
}

void csResetPendingWriteBuf(ChunkStore *cs){
  if( !cs->isMemory ){
    csFileSegReset(&cs->staging, (i64)CS_WRITEBUF_RETAIN_MAX * 32);
  }else{
    cs->staging.nWriteBuf = 0;
  }
  cs->staging.nPending = 0;
  csPendHTReset(cs);
}

int csDrainPendingToWal(ChunkStore *cs){
  int rc;
  int i;
  i64 origFileSize;
  i64 origWalOffset;
  i64 writeOff;
  i64 chunkOff;
  int sectorSize = 1;
  int bWrote = 0;
  int drainLocked = 0;
  int toSpill = 0;
  sqlite3_file *pDrainFile = 0;
  sqlite3_file *pTarget = 0;

  if( cs->isMemory || chunkStoreWriteRefused(cs) || cs->corruptMidStream ){
    return SQLITE_OK;
  }
  if( cs->staging.nPending==0 ){
    return SQLITE_OK;
  }
  if( cs->lockDepth<=0 && !cs->isBuffer ){
    return SQLITE_OK;
  }
  if( cs->isBuffer && (cs->file.pFile==0 || cs->file.iFileSize<=0) ){
    return SQLITE_OK;
  }

  /* On an empty/brand-new DB file, spill uncommitted chunks to a private
  ** DELETEONCLOSE temp file so heap stays bounded while never writing an
  ** unrooted offset-0 manifest that poisons concurrent readers. */
  toSpill = !cs->isBuffer && (cs->file.pFile==0 || cs->file.iFileSize<=0);
  if( toSpill ){
    assert( cs->staging.nRecent==cs->staging.nRecentUncommitted );
    if( !cs->staging.pSpillFile ){
      sqlite3_vfs *pVfs = cs->file.pVfs ? cs->file.pVfs : sqlite3_vfs_find(0);
      rc = sqlite3OsOpenMalloc(pVfs, 0, &cs->staging.pSpillFile,
          SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_EXCLUSIVE
          | SQLITE_OPEN_DELETEONCLOSE | SQLITE_OPEN_TRANSIENT_DB, 0);
      if( rc!=SQLITE_OK ) return rc;
      cs->staging.nSpillSize = 0;
    }
    rc = csGrowRecent(cs, cs->staging.nPending);
    if( rc!=SQLITE_OK ){
      if( cs->staging.nRecentUncommitted==0 ){
        chunkStagingCloseSpill(&cs->staging);
      }
      return rc;
    }
    pTarget = cs->staging.pSpillFile;
    origFileSize = cs->staging.nSpillSize;
    origWalOffset = cs->wal.iWalOffset;
    writeOff = origFileSize;
  }else{
    rc = csGrowRecent(cs, cs->staging.nPending);
    if( rc!=SQLITE_OK ) return rc;

    pTarget = cs->file.pFile;
    origFileSize = cs->file.iFileSize;
    origWalOffset = cs->wal.iWalOffset;

    if( !cs->isBuffer ){
      rc = csAcquirePublishLock(cs, cs->xDefaultBusy, cs->pDefaultBusyArg);
      if( rc!=SQLITE_OK ) return rc;
      drainLocked = 1;
      pDrainFile = cs->file.pFile;
    }

    if( cs->staging.nRecentUncommitted==0 ){
      i64 physSize = 0;
      rc = sqlite3OsFileSize(cs->file.pFile, &physSize);
      if( rc!=SQLITE_OK ) goto drain_error;
      rc = csTruncateUnsealedTail(cs, origFileSize, physSize, 0);
      if( rc!=SQLITE_OK ) goto drain_error;
      cs->staging.iUncommittedStart = origFileSize;
      if( (sqlite3OsDeviceCharacteristics(cs->file.pFile)
           & (SQLITE_IOCAP_POWERSAFE_OVERWRITE|SQLITE_IOCAP_ATOMIC))==0 ){
        sectorSize = csClampedSectorSize(cs->file.pFile);
      }
    }

    writeOff = origFileSize;
    if( cs->staging.nRecentUncommitted==0 ){
      writeOff = csAlignUpSector(writeOff, sectorSize);
      cs->staging.iUncommittedBatchStart = writeOff;
    }
  }

  chunkOff = writeOff;
  rc = csWritePendingChunkData(cs, pTarget, &writeOff, 0, 0, 0, &bWrote);
  if( rc!=SQLITE_OK ) goto drain_error;

  for(i=0; i<cs->staging.nPending; i++){
    ChunkIndexEntry *pe = &cs->staging.aPending[i];
    ChunkIndexEntry *pr = &cs->staging.aRecent[cs->staging.nRecent+i];
    *pr = *pe;
    pr->offset = chunkOff + CS_WAL_CHUNK_LEN_OFF;
    cs->staging.aRecentZeroTail[cs->staging.nRecent+i] =
      cs->staging.aPendingZeroTail[i];
    chunkOff += (i64)CS_WAL_CHUNK_HDR_SIZE + (i64)pe->size;
  }

  cs->staging.nRecent += cs->staging.nPending;
  cs->staging.nRecentUncommitted += cs->staging.nPending;
  if( toSpill ){
    cs->staging.nSpillSize = writeOff;
  }else{
    cs->file.iFileSize = writeOff;
    if( writeOff > cs->wal.iWalOffset ){
      cs->wal.nWalData = writeOff - cs->wal.iWalOffset;
    }
  }

  csResetPendingWriteBuf(cs);
  if( drainLocked ) sqlite3OsUnlock(pDrainFile, SQLITE_LOCK_NONE);
  return SQLITE_OK;

drain_error:
  if( toSpill ){
    if( cs->staging.nRecentUncommitted==0 ){
      chunkStagingCloseSpill(&cs->staging);
    }else if( bWrote && cs->staging.pSpillFile ){
      (void)sqlite3OsTruncate(cs->staging.pSpillFile, origFileSize);
    }
    return rc;
  }
  if( bWrote && cs->file.pFile ){
    sqlite3_file *pRetiredFile = 0;
    (void)csRollbackFailedAppend(cs, origFileSize, &pRetiredFile);
    if( drainLocked ){
      sqlite3OsUnlock(pDrainFile, SQLITE_LOCK_NONE);
      drainLocked = 0;
    }
    csCloseFile(pRetiredFile);
  }
  if( drainLocked ) sqlite3OsUnlock(pDrainFile, SQLITE_LOCK_NONE);
  cs->wal.iWalOffset = origWalOffset;
  if( cs->staging.nRecentUncommitted==0 ){
    cs->staging.iUncommittedStart = 0;
    cs->staging.iUncommittedBatchStart = 0;
  }
  return rc;
}

void csNoteStoredHit(ChunkStore *cs, const ProllyHash *h){
  int idx = -1;
  if( cs->isMemory || cs->isBuffer ) return;
  if( csSearchPending(cs, h, &idx)==SQLITE_OK && idx>=0 ) return;
  if( cs->nStoredHit==0 && !cs->storedHitLost ){
    cs->storedHitReloadGen = cs->reloadGen;
  }
  if( cs->storedHitLost ) return;
  if( cs->nStoredHit>=cs->nStoredHitAlloc ){
    int nNew = cs->nStoredHitAlloc ? cs->nStoredHitAlloc*2 : 16;
    ProllyHash *aNew;
    sqlite3BeginBenignMalloc();
    aNew = sqlite3_realloc64(cs->aStoredHit, (u64)nNew*sizeof(ProllyHash));
    sqlite3EndBenignMalloc();
    if( !aNew ){
      cs->storedHitLost = 1;
      return;
    }
    cs->aStoredHit = aNew;
    cs->nStoredHitAlloc = nNew;
  }
  cs->aStoredHit[cs->nStoredHit++] = *h;
}

/* Every chunk format stores child hashes raw, so a pending chunk that
** references h carries its bytes. */
static int csPendingMentions(ChunkStore *cs, const ProllyHash *h){
  const ChunkStaging *st = &cs->staging;
  int s;
  for(s=0; s<=st->nMemSeg; s++){
    const u8 *p = s<st->nMemSeg ? st->aMemSeg[s]->a : st->pWriteBuf;
    i64 n = s<st->nMemSeg ? st->aMemSeg[s]->n : (st->nWriteBuf - st->iMemBase);
    i64 i;
    for(i=0; i+PROLLY_HASH_SIZE<=n; i++){
      const u8 *q = memchr(p+i, h->data[0], (size_t)(n-PROLLY_HASH_SIZE+1-i));
      if( !q ) break;
      i = q - p;
      if( memcmp(q, h->data, PROLLY_HASH_SIZE)==0 ) return 1;
    }
  }
  return 0;
}

void chunkStoreNoteSourceCommit(ChunkStore *cs, const ProllyHash *h){
  int i;
  if( cs->isMemory || cs->isBuffer ) return;
  if( cs->nSourceHit==0 && !cs->sourceHitLost ){
    cs->sourceHitReloadGen = cs->reloadGen;
  }
  for(i=0; i<cs->nSourceHit; i++){
    if( prollyHashCompare(&cs->aSourceHit[i], h)==0 ) return;
  }
  if( cs->nSourceHit>=(int)(sizeof(cs->aSourceHit)/sizeof(cs->aSourceHit[0])) ){
    cs->sourceHitLost = 1;
    return;
  }
  cs->aSourceHit[cs->nSourceHit++] = *h;
}

void chunkStoreClearSourceCommits(ChunkStore *cs){
  cs->nSourceHit = 0;
  cs->sourceHitLost = 0;
}

static int csSourceCommitSwept(ChunkStore *cs, int *pSwept){
  int i;
  *pSwept = 0;
  if( cs->nSourceHit==0 && !cs->sourceHitLost ) return SQLITE_OK;
  if( cs->reloadGen==cs->sourceHitReloadGen ) return SQLITE_OK;
  if( cs->sourceHitLost ){
    *pSwept = 1;
    return SQLITE_OK;
  }
  for(i=0; i<cs->nSourceHit; i++){
    int has = 0;
    int rc = chunkStoreHas(cs, &cs->aSourceHit[i], &has);
    if( rc!=SQLITE_OK ) return rc;
    if( !has ){
      *pSwept = 1;
      return SQLITE_OK;
    }
  }
  return SQLITE_OK;
}

/* Chunks leave the store only when a gc replaces the file, which forces a
** full reload; without one since the first hit, every hit still holds. When
** bOnlyMentioned is set, a swept hit matters only if this batch references
** it; one left by abandoned work does not. */
static int csCheckStoredHits(
  ChunkStore *cs,
  int bOnlyMentioned,
  int *pSwept
){
  int i;
  int rc;
  *pSwept = 0;
  rc = csSourceCommitSwept(cs, pSwept);
  if( rc!=SQLITE_OK || *pSwept ) return rc;
  if( cs->nStoredHit==0 && !cs->storedHitLost ) return SQLITE_OK;
  if( cs->reloadGen==cs->storedHitReloadGen ) return SQLITE_OK;
  if( cs->storedHitLost ){
    *pSwept = 1;
    return SQLITE_OK;
  }
  for(i=0; i<cs->nStoredHit; i++){
    int has = 0;
    rc = chunkStoreHas(cs, &cs->aStoredHit[i], &has);
    if( rc!=SQLITE_OK ) return rc;
    if( !has
     && (!bOnlyMentioned
         || prollyHashCompare(&cs->refs.refsHash, &cs->aStoredHit[i])==0
         || cs->staging.nRecentUncommitted>0
         || csPendingMentions(cs, &cs->aStoredHit[i])) ){
      *pSwept = 1;
      return SQLITE_OK;
    }
  }
  return SQLITE_OK;
}

int csVerifyStoredHits(ChunkStore *cs){
  int bSwept = 0;
  int rc = csCheckStoredHits(cs, 1, &bSwept);
  if( rc!=SQLITE_OK ) return rc;
  return bSwept ? SQLITE_BUSY : SQLITE_OK;
}

/* For a command about to read back what it built: any swept hit may be
** part of it. */
int chunkStoreStoredHitSwept(ChunkStore *cs, int *pSwept){
  return csCheckStoredHits(cs, 0, pSwept);
}

void chunkStoreClearStoredHits(ChunkStore *cs){
  cs->nStoredHit = 0;
  cs->storedHitLost = 0;
}

#define CS_MAX_CHUNK_OVERHEAD \
  (CS_WAL_CHUNK_HDR_SIZE > (4 + CHUNK_STORE_BORROW_PAD) \
    ? CS_WAL_CHUNK_HDR_SIZE : (4 + CHUNK_STORE_BORROW_PAD))

static int csStageChunk(
  ChunkStore *cs,
  const ProllyHash *pHash,
  const u8 *pPrefix,
  int nPrefix,
  i64 nZeroTail
){
  int rc;
  int nData = (int)((i64)nPrefix + nZeroTail);
  int bHas = 0;

  assert( nZeroTail==0 || !cs->isMemory );
  prollyStatAdd(cs->pStats, nHashBytes, (u64)nData);

  rc = chunkStoreHas(cs, pHash, &bHas);
  if( rc!=SQLITE_OK ) return rc;
  if( bHas ){
    csNoteStoredHit(cs, pHash);
    return SQLITE_OK;
  }

  if( !cs->isMemory && cs->staging.nPending==0 && cs->staging.nMemSeg>0 ){
    csFileSegReset(&cs->staging, (i64)CS_WRITEBUF_RETAIN_MAX * 32);
  }
  if( cs->staging.nPending >= cs->staging.nPendingAlloc ){
    rc = csGrowPending(cs);
    if( rc!=SQLITE_OK ) return rc;
  }

  {
    i64 nNeed = cs->isMemory
              ? ((i64)4 + nPrefix + CHUNK_STORE_BORROW_PAD)
              : ((i64)CS_WAL_CHUNK_HDR_SIZE + nPrefix);
    if( nNeed > cs->staging.nWriteBufAlloc - cs->staging.nWriteBuf ){
      rc = csGrowWriteBufSeg(cs, nNeed);
      if( rc!=SQLITE_OK ) return rc;
    }
  }

  {
    int idx = cs->staging.nPending;
    ChunkIndexEntry *e = &cs->staging.aPending[idx];
    ChunkStagingHT *pHT = &cs->staging.pendingHT;
    e->hash = *pHash;
    e->offset = cs->isMemory
              ? (cs->staging.iMemBase + cs->staging.nWriteBuf)
              : (cs->staging.nWriteBuf + CS_WAL_CHUNK_LEN_OFF);
    e->size = nData;
    cs->staging.aPendingZeroTail[idx] = nZeroTail;
    cs->staging.nPending = idx + 1;
    if( pHT->aBucket && pHT->nBuilt>0 && pHT->nBuilt==idx
     && idx<pHT->nNextAlloc && cs->staging.nPending <= pHT->nSize * 4 ){
      u32 b = CS_READ_U32(pHash->data) & (u32)(pHT->nSize - 1);
      pHT->aNext[idx] = pHT->aBucket[b];
      pHT->aBucket[b] = idx;
      if( pHT->aBloom ){
        csStagingBloomAdd(pHT->aBloom, pHT->nBloomMask, pHash);
      }
      pHT->nBuilt = idx + 1;
    }
  }

  {
    u8 *pDst = cs->staging.pWriteBuf
             + (cs->isMemory ? cs->staging.nWriteBuf
                             : (cs->staging.nWriteBuf - cs->staging.iMemBase));
    if( cs->isMemory ){
      CS_WRITE_U32(pDst, (u32)nData);
      pDst += 4;
      if( nPrefix > 0 ){ memcpy(pDst, pPrefix, nPrefix); pDst += nPrefix; }
      memset(pDst, 0, CHUNK_STORE_BORROW_PAD);
      cs->staging.nWriteBuf += (i64)4 + nPrefix + CHUNK_STORE_BORROW_PAD;
    }else{
      csFillChunkHdr(pDst, pHash, (u32)nData);
      if( nPrefix > 0 ) memcpy(pDst + CS_WAL_CHUNK_HDR_SIZE, pPrefix, nPrefix);
      cs->staging.nWriteBuf += (i64)CS_WAL_CHUNK_HDR_SIZE + nPrefix;
      if( cs->staging.nWriteBuf >= csPendingDrainLimit() ){
        rc = csDrainPendingToWal(cs);
        if( rc!=SQLITE_OK ) return rc;
      }
    }
  }

  prollyStatAdd(cs->pStats, nChunkWrite, 1);
  return SQLITE_OK;
}

static int csPutChunk(
  ChunkStore *cs,
  const u8 *pData,
  int nData,
  ProllyHash *pHash,
  const ProllyHash *pExpected
){
  ProllyHash h;

  if( cs->notADatabase ) return SQLITE_NOTADB;
  if( nData<0 || nData > 0x7fffffff - CS_MAX_CHUNK_OVERHEAD ){
    return SQLITE_TOOBIG;
  }
  prollyHashCompute(pData, nData, &h);
  if( pExpected && prollyHashCompare(&h, pExpected)!=0 ) return SQLITE_CORRUPT;
  if( pHash ) memcpy(pHash, &h, sizeof(ProllyHash));
  return chunkStorePutHashed(cs, pData, nData, &h);
}

/* pHash must be the content hash of pData; it is not recomputed. */
int chunkStorePutHashed(
  ChunkStore *cs,
  const u8 *pData,
  int nData,
  const ProllyHash *pHash
){
  ProllyHash h = *pHash;

  if( cs->notADatabase ) return SQLITE_NOTADB;
  if( nData<0 || nData > 0x7fffffff - CS_MAX_CHUNK_OVERHEAD ){
    return SQLITE_TOOBIG;
  }
  return csStageChunk(cs, &h, pData, nData, 0);
}

int chunkStorePut(
  ChunkStore *cs,
  const u8 *pData,
  int nData,
  ProllyHash *pHash
){
  return csPutChunk(cs, pData, nData, pHash, 0);
}

int chunkStorePutChecked(
  ChunkStore *cs,
  const ProllyHash *pExpected,
  const u8 *pData,
  int nData
){
  if( !pExpected ) return SQLITE_MISUSE;
  return csPutChunk(cs, pData, nData, 0, pExpected);
}

int chunkStorePutSparse(
  ChunkStore *cs,
  const u8 *pPrefix,
  int nPrefix,
  i64 nZeroTail,
  ProllyHash *pHash
){
  int rc;
  ProllyHash h;
  i64 nTotal64 = (i64)nPrefix + nZeroTail;
  int nData;

  if( cs->notADatabase ) return SQLITE_NOTADB;
  if( nPrefix<0 || nZeroTail<0
   || nPrefix > 0x7fffffff - CS_WAL_CHUNK_HDR_SIZE
   || nTotal64 > (i64)0x7fffffff ){
    return SQLITE_TOOBIG;
  }
  nData = (int)nTotal64;
  if( nZeroTail==0 ){
    return chunkStorePut(cs, pPrefix, nData, pHash);
  }
  if( cs->isMemory ){
    u8 *pFlat = (u8*)sqlite3_malloc(nData>0 ? nData : 1);
    if( !pFlat ) return SQLITE_NOMEM;
    if( nPrefix>0 ) memcpy(pFlat, pPrefix, nPrefix);
    memset(pFlat + nPrefix, 0, (size_t)nZeroTail);
    rc = chunkStorePut(cs, pFlat, nData, pHash);
    sqlite3_free(pFlat);
    return rc;
  }

  prollyHashComputeZeroTail(pPrefix, nPrefix, nZeroTail, &h);
  if( pHash ) memcpy(pHash, &h, sizeof(ProllyHash));
  return csStageChunk(cs, &h, pPrefix, nPrefix, nZeroTail);
}

#endif
