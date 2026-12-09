#ifdef DOLTLITE_PROLLY

#include "chunk_store_int.h"
#include "prolly_chunk_walk.h"
#include "prolly_hashset.h"

#define CS_COMMIT_V3 3
#define CS_COMMIT_HDR_SIZE 4
#define CS_COMMIT_MAX_PARENTS 8
#define CS_ANCESTOR_WALK_MAX 65536

static int csDecodeCommitParents(
  const u8 *data,
  int nData,
  ProllyHash aParents[CS_COMMIT_MAX_PARENTS],
  int *pnParents
){
  const u8 *p = data;
  const u8 *pEnd = data + nData;
  int nPar, i;
  *pnParents = 0;
  if( nData < CS_COMMIT_HDR_SIZE + 1 + PROLLY_HASH_SIZE + 8 + 6 ) return 0;
  if( p[0]!='D' || p[1]!='C' || p[2]!='M' || p[3]!=CS_COMMIT_V3 ) return 0;
  p += CS_COMMIT_HDR_SIZE;
  nPar = *p++;
  if( nPar > CS_COMMIT_MAX_PARENTS ) return 0;
  if( pEnd - p < nPar*PROLLY_HASH_SIZE + PROLLY_HASH_SIZE + 8 + 6 ) return 0;
  for(i=0; i<nPar; i++){
    memcpy(aParents[i].data, p, PROLLY_HASH_SIZE);
    p += PROLLY_HASH_SIZE;
  }
  p += PROLLY_HASH_SIZE + 8;
  for(i=0; i<3; i++){
    int len;
    if( pEnd - p < 2 ) return 0;
    len = (int)p[0] | ((int)p[1]<<8);
    p += 2;
    if( pEnd - p < len ) return 0;
    p += len;
  }
  while( p != pEnd ){
    u32 nExt;
    if( pEnd - p < 5 ) return 0;
    nExt = (u32)p[1] | ((u32)p[2]<<8) | ((u32)p[3]<<16) | ((u32)p[4]<<24);
    p += 5;
    if( nExt > (u32)(pEnd - p) ) return 0;
    p += nExt;
  }
  *pnParents = nPar;
  return 1;
}

/* Read a chunk directly from cs's currently-open handle without triggering
** refresh, source fallback, or failed-root side effects. */
static int csReadChunkLocal(
  ChunkStore *cs,
  const ProllyHash *hash,
  u8 **ppData,
  int *pnData
){
  ChunkIndexEntry e;
  int idx = -1;
  int found = 0;
  int rc;
  *ppData = 0;
  *pnData = 0;
  if( !cs || cs->notADatabase || cs->corruptMidStream || !cs->file.pFile ){
    return SQLITE_NOTFOUND;
  }
  rc = csSearchRecent(cs, hash, &idx);
  if( rc!=SQLITE_OK ) return rc;
  if( idx>=0 ){
    e = cs->staging.aRecent[idx];
    found = 1;
  }else{
    rc = csIndexLookup(cs, hash, &e, &found);
    if( rc!=SQLITE_OK ) return rc;
  }
  if( !found ) return SQLITE_NOTFOUND;
  return csReadChunk(cs, &e, hash, ppData, pnData);
}

typedef struct CsHashQueue CsHashQueue;
struct CsHashQueue {
  ProllyHash *aVisited;
  ProllyHashSet seen;
  int nVisited;
  int nAlloc;
};

static void csHashQueueFree(CsHashQueue *q){
  sqlite3_free(q->aVisited);
  prollyHashSetFree(&q->seen);
  memset(q, 0, sizeof(*q));
}

static int csHashQueueAdd(
  CsHashQueue *q,
  const ProllyHash *pHash,
  int nMax
){
  int rc;
  if( prollyHashIsEmpty(pHash) ) return SQLITE_OK;
  if( q->seen.nSlots>0 && prollyHashSetContains(&q->seen, pHash) ){
    return SQLITE_OK;
  }
  if( nMax>0 && q->nVisited >= nMax ) return SQLITE_OK;
  if( q->seen.nSlots==0 ){
    rc = prollyHashSetInit(&q->seen, 64);
    if( rc!=SQLITE_OK ) return rc;
  }
  if( q->nVisited >= q->nAlloc ){
    int nNew;
    ProllyHash *aNewV;
    if( nMax<=0 && q->nVisited >= INT_MAX / 4 ) return SQLITE_NOMEM;
    nNew = q->nAlloc ? (q->nAlloc * 2) : 64;
    if( nMax>0 && nNew > nMax ) nNew = nMax;
    aNewV = (ProllyHash*)sqlite3_realloc64(q->aVisited,
              (sqlite3_uint64)nNew * sizeof(ProllyHash));
    if( !aNewV ) return SQLITE_NOMEM;
    q->aVisited = aNewV;
    q->nAlloc = nNew;
  }
  rc = prollyHashSetAdd(&q->seen, pHash);
  if( rc!=SQLITE_OK ) return rc;
  q->aVisited[q->nVisited++] = *pHash;
  return SQLITE_OK;
}

int csStoreHasAnyBranchTipOrAncestor(
  ChunkStore *pSrc,
  const ProllyHash *pSrcRefsHash,
  ChunkStore *pCand,
  const BranchRef *aBr,
  int nBr,
  int *pHas
){
  CsHashQueue q;
  int head = 0;
  int i, rc = SQLITE_OK;

  memset(&q, 0, sizeof(q));
  *pHas = 0;
  for(i=0; i<nBr; i++){
    const ProllyHash *pTip = &aBr[i].commitHash;
    int has = 0;
    if( prollyHashIsEmpty(pTip) ) continue;
    rc = chunkStoreHas(pCand, pTip, &has);
    if( rc!=SQLITE_OK ) return rc;
    if( has ){
      *pHas = 1;
      return SQLITE_OK;
    }
  }
  if( pSrcRefsHash && !prollyHashIsEmpty(pSrcRefsHash) ){
    int has = 0;
    rc = chunkStoreHas(pCand, pSrcRefsHash, &has);
    if( rc!=SQLITE_OK ) return rc;
    if( has ){
      *pHas = 1;
      return SQLITE_OK;
    }
  }

  if( !pSrc || !pSrcRefsHash || pSrc->notADatabase || pSrc->corruptMidStream
   || !pSrc->file.pFile ){
    return SQLITE_OK;
  }
  /* Require the held inode's own committed prefix to remain intact before
  ** trusting its chunks for an ancestor-commit match. */
  rc = csVerifyWalTailPrefix(pSrc, pSrcRefsHash);
  if( rc==SQLITE_MISMATCH ) return SQLITE_OK;
  if( rc!=SQLITE_OK ) return rc;

  for(i=0; i<nBr && rc==SQLITE_OK; i++){
    rc = csHashQueueAdd(&q, &aBr[i].commitHash, CS_ANCESTOR_WALK_MAX);
  }

  while( rc==SQLITE_OK && head < q.nVisited ){
    ProllyHash cur = q.aVisited[head++];
    ProllyHash aPar[CS_COMMIT_MAX_PARENTS];
    u8 *pData = 0;
    int nData = 0;
    int nPar = 0;
    int readRc = csReadChunkLocal(pSrc, &cur, &pData, &nData);
    if( readRc==SQLITE_NOMEM || readRc==SQLITE_IOERR_NOMEM ){
      rc = readRc;
      break;
    }
    if( readRc!=SQLITE_OK ) continue;
    if( csDecodeCommitParents(pData, nData, aPar, &nPar) ){
      int j;
      for(j=0; j<nPar; j++){
        int has = 0;
        if( prollyHashIsEmpty(&aPar[j]) ) continue;
        rc = chunkStoreHas(pCand, &aPar[j], &has);
        if( rc!=SQLITE_OK ) break;
        if( has ){
          *pHas = 1;
          break;
        }
        rc = csHashQueueAdd(&q, &aPar[j], CS_ANCESTOR_WALK_MAX);
        if( rc!=SQLITE_OK ) break;
      }
    }
    sqlite3_free(pData);
    if( *pHas ) break;
  }

  csHashQueueFree(&q);
  return rc;
}

static int csCopyEntries(
  ChunkStore *pSrc,
  ChunkStore *pDest,
  const ChunkIndexEntry *aEntry,
  int nEntry
){
  int i;
  for(i=0; i<nEntry; i++){
    u8 *pData = 0;
    int nData = 0;
    int nPhys = 0;
    int rc = chunkStoreGetSparse(pSrc, &aEntry[i].hash,
                                 &pData, &nData, &nPhys);
    if( rc==SQLITE_OK ){
      rc = chunkStorePutSparse(pDest, pData, nPhys,
                               (i64)nData - nPhys, 0);
    }
    sqlite3_free(pData);
    if( rc!=SQLITE_OK ) return rc;
  }
  return SQLITE_OK;
}

static int csCopyWalkChildCb(void *pCtx, const ProllyHash *pHash){
  return csHashQueueAdd((CsHashQueue*)pCtx, pHash, 0);
}

static int csCopyDrainWalk(
  ChunkStore *pSrc,
  ChunkStore *pDest,
  CsHashQueue *pWalk
){
  int head = 0;
  int rc = SQLITE_OK;
  while( rc==SQLITE_OK && head < pWalk->nVisited ){
    ProllyHash cur = pWalk->aVisited[head++];
    int has = 0;
    u8 *pData = 0;
    int nData = 0;
    rc = chunkStoreHas(pDest, &cur, &has);
    if( rc!=SQLITE_OK ) break;
    if( has ){
      rc = chunkStoreGet(pDest, &cur, &pData, &nData);
      if( rc!=SQLITE_OK ) break;
      rc = doltliteEnumerateChunkChildren(pData, nData,
                                          csCopyWalkChildCb, pWalk);
      sqlite3_free(pData);
    }else{
      rc = chunkStoreGet(pSrc, &cur, &pData, &nData);
      if( rc==SQLITE_NOTFOUND ) rc = SQLITE_CORRUPT;
      if( rc!=SQLITE_OK ) break;
      rc = chunkStorePutChecked(pDest, &cur, pData, nData);
      if( rc==SQLITE_OK ){
        rc = doltliteEnumerateChunkChildren(pData, nData,
                                            csCopyWalkChildCb, pWalk);
      }
      sqlite3_free(pData);
    }
  }
  return rc;
}

static int csCopyReachableIntoDest(ChunkStore *pSrc, ChunkStore *pDest){
  CsHashQueue walk;
  int nBr = 0, nTg = 0, nTk = 0;
  const BranchRef *aBr = 0;
  const TagRef *aTg = 0;
  const TrackingBranch *aTk = 0;
  int i, rc = SQLITE_OK;

  memset(&walk, 0, sizeof(walk));
  refsTableGetBranches(&pDest->refs, &nBr, &aBr);
  for(i=0; rc==SQLITE_OK && i<nBr; i++){
    rc = csHashQueueAdd(&walk, &aBr[i].commitHash, 0);
    if( rc==SQLITE_OK ) rc = csHashQueueAdd(&walk, &aBr[i].workingSetHash, 0);
  }
  refsTableGetTags(&pDest->refs, &nTg, &aTg);
  for(i=0; rc==SQLITE_OK && i<nTg; i++){
    rc = csHashQueueAdd(&walk, &aTg[i].commitHash, 0);
  }
  refsTableGetTracking(&pDest->refs, &nTk, &aTk);
  for(i=0; rc==SQLITE_OK && i<nTk; i++){
    rc = csHashQueueAdd(&walk, &aTk[i].commitHash, 0);
  }
  if( rc==SQLITE_OK ){
    rc = csCopyDrainWalk(pSrc, pDest, &walk);
  }
  csHashQueueFree(&walk);
  return rc;
}

int chunkStoreMaterializeIntoDest(
  ChunkStore *pSrc,
  ChunkStore *pDest,
  const ProllyHash *pRoot
){
  CsHashQueue walk;
  int rc;
  memset(&walk, 0, sizeof(walk));
  rc = csHashQueueAdd(&walk, pRoot, 0);
  if( rc==SQLITE_OK ){
    rc = csCopyDrainWalk(pSrc, pDest, &walk);
  }
  csHashQueueFree(&walk);
  return rc;
}

int chunkStoreCopyIntoEmptyNoCommit(ChunkStore *pSrc, ChunkStore *pDest){
  const ChunkIndexEntry *aEntry = 0;
  u8 *pRefs = 0;
  int nEntry = 0;
  int nRefs = 0;
  int rc;

  assert( chunkStoreIsEmpty(pDest) );
  rc = csMaterializeIndex(pSrc);
  if( rc!=SQLITE_OK ) return rc;
  chunkIndexGetEntries(&pSrc->index, &nEntry, &aEntry);
  rc = csCopyEntries(pSrc, pDest, aEntry, nEntry);
  if( rc!=SQLITE_OK ) return rc;

  chunkStagingGetRecent(&pSrc->staging, &nEntry, &aEntry);
  rc = csCopyEntries(pSrc, pDest, aEntry, nEntry);
  if( rc!=SQLITE_OK ) return rc;

  chunkStagingGetPending(&pSrc->staging, &nEntry, &aEntry);
  rc = csCopyEntries(pSrc, pDest, aEntry, nEntry);
  if( rc!=SQLITE_OK ) return rc;

  rc = chunkStoreSerializeRefsToBlob(pSrc, &pRefs, &nRefs);
  if( rc==SQLITE_OK ){
    rc = chunkStoreInstallRefsBlob(pDest, pRefs, nRefs);
  }
  sqlite3_free(pRefs);
  if( rc==SQLITE_OK ){
    rc = csCopyReachableIntoDest(pSrc, pDest);
  }
  return rc;
}

int chunkStoreCopyIntoEmpty(ChunkStore *pSrc, ChunkStore *pDest){
  int rc = chunkStoreCopyIntoEmptyNoCommit(pSrc, pDest);
  if( rc!=SQLITE_OK ) return rc;
  return chunkStoreCommit(pDest);
}

int chunkStoreOwnFileHandles(const ChunkStore *cs){
  int n = 0;
  if( cs->file.pFile ) n++;
  if( cs->pGraphLockFile && cs->pGraphLockFile->pGuard ) n++;
  return n;
}

#endif
