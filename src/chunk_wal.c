
#ifdef DOLTLITE_PROLLY

#include "chunk_wal.h"
#include "chunk_store.h"
#include "chunk_store_int.h"
#include "chunk_staging.h"
#include "chunk_file.h"
#include "../ext/blake3/blake3.h"
#include <string.h>


static void walStateClearCheckpoint(WalState *w){
  w->iCheckpointOffset = w->nCheckpointIndex = 0;
  w->iCheckpointReplay = w->iCheckpointDataEnd = 0;
  w->nCheckpointEntries = w->nCheckpointRun = 0;
  w->checkpointMagic = 0;
  memset(&w->checkpointHash, 0, sizeof(w->checkpointHash));
}

static void walStateCopyCheckpoint(WalState *pDst, const WalState *pSrc){
  pDst->iCheckpointOffset = pSrc->iCheckpointOffset;
  pDst->nCheckpointIndex = pSrc->nCheckpointIndex;
  pDst->iCheckpointReplay = pSrc->iCheckpointReplay;
  pDst->iCheckpointDataEnd = pSrc->iCheckpointDataEnd;
  pDst->nCheckpointEntries = pSrc->nCheckpointEntries;
  pDst->checkpointHash = pSrc->checkpointHash;
  pDst->checkpointMagic = pSrc->checkpointMagic;
  pDst->nCheckpointRun = pSrc->nCheckpointRun;
  memcpy(pDst->aCheckpointRun, pSrc->aCheckpointRun, sizeof(pDst->aCheckpointRun));
}

void walStateSetOffset(WalState *w, i64 iOffset){
  assert( w!=0 && iOffset>=0 );
  w->iWalOffset = iOffset;
  walStateClearCheckpoint(w);
}

void walStateSetDataSize(WalState *w, i64 nData){ assert( w!=0 && nData>=0 ); w->nWalData = nData; }
i64 walStateGetDataSize(const WalState *w){ assert( w!=0 ); return w->nWalData; }

static int csReadCheckpointStamp(
  const u8 *aManifest, i64 iRootOffset, WalState *pWal
){
  i64 iOffset, nIndex, iReplay, iCheckpointRoot, iDataEnd = 0;
  int nEntries = 0;
  u32 magic = CS_READ_U32(aManifest + CS_MANIFEST_CHECKPOINT_MAGIC_OFF);
  if( magic!=CS_WAL_CHECKPOINT_MAGIC_V1 && !CS_CHECKPOINT_IS_TREE(magic) ){
    return 0;
  }
  iOffset = CS_READ_I64(aManifest + CS_MANIFEST_CHECKPOINT_OFFSET_OFF);
  nIndex = (i64)CS_READ_U32(aManifest + CS_MANIFEST_CHECKPOINT_SIZE_OFF);
  iReplay = CS_READ_I64(aManifest + CS_MANIFEST_CHECKPOINT_REPLAY_OFF);
  if( iOffset<pWal->iWalOffset || nIndex<=0 || nIndex>INT_MAX
   || iOffset>LARGEST_INT64-CS_WAL_CHUNK_HDR_SIZE-nIndex ){
    return 0;
  }
  if( magic==CS_WAL_CHECKPOINT_MAGIC_V1 ){
    if( nIndex%CHUNK_INDEX_ENTRY_SIZE!=0 ) return 0;
    nEntries = (int)(nIndex/CHUNK_INDEX_ENTRY_SIZE);
    iDataEnd = iOffset;
  }else{
    iDataEnd = CS_READ_I64(aManifest + CS_MANIFEST_CHECKPOINT_DATA_END_OFF);
    nEntries = (int)CS_READ_U32(aManifest + CS_MANIFEST_CHECKPOINT_COUNT_OFF);
    if( iDataEnd<pWal->iWalOffset || iDataEnd>iOffset || nEntries<=0 ) return 0;
    if( magic==CS_WAL_CHECKPOINT_MAGIC_V2
     ? (nIndex<CS_INDEX_PAGE_HEADER_SIZE || nIndex>CS_INDEX_PAGE_SIZE)
     : (nIndex<8+CS_INDEX_DIR_RUN_SIZE
        || nIndex>8+CS_INDEX_MAX_RUNS*CS_INDEX_DIR_RUN_SIZE
        || (nIndex-8)%CS_INDEX_DIR_RUN_SIZE!=0) ){
      return 0;
    }
  }
  iCheckpointRoot = iOffset + CS_WAL_CHUNK_HDR_SIZE + nIndex;
  if( iCheckpointRoot>iRootOffset
   || iCheckpointRoot>LARGEST_INT64-(1+CHUNK_MANIFEST_SIZE)
   || iReplay<iCheckpointRoot+1+CHUNK_MANIFEST_SIZE
   || iReplay-(iCheckpointRoot+1+CHUNK_MANIFEST_SIZE)>=65536 ){
    return 0;
  }
  pWal->iCheckpointOffset = iOffset;
  pWal->nCheckpointIndex = nIndex;
  pWal->iCheckpointReplay = iReplay;
  pWal->iCheckpointDataEnd = iDataEnd;
  pWal->nCheckpointEntries = nEntries;
  pWal->checkpointMagic = magic;
  if( CS_CHECKPOINT_IS_TREE(magic) ){
    memcpy(pWal->checkpointHash.data,
           aManifest + CS_MANIFEST_CHECKPOINT_HASH_OFF,
           PROLLY_HASH_SIZE);
  }else{
    memset(&pWal->checkpointHash, 0, sizeof(pWal->checkpointHash));
  }
  return 1;
}

void csStampWalCheckpoint(const ChunkStore *cs, u8 *aManifest){
  if( cs->wal.iCheckpointOffset<=0 || cs->wal.nCheckpointIndex<=0
   || cs->wal.iCheckpointReplay<=0
   || (cs->wal.checkpointMagic!=CS_WAL_CHECKPOINT_MAGIC_V1
       && !CS_CHECKPOINT_IS_TREE(cs->wal.checkpointMagic)) ) return;
  assert( cs->wal.nCheckpointIndex<=0xffffffffu );
  CS_WRITE_U32(aManifest + CS_MANIFEST_CHECKPOINT_MAGIC_OFF, cs->wal.checkpointMagic);
  CS_WRITE_I64(aManifest + CS_MANIFEST_CHECKPOINT_OFFSET_OFF, cs->wal.iCheckpointOffset);
  CS_WRITE_U32(aManifest + CS_MANIFEST_CHECKPOINT_SIZE_OFF, (u32)cs->wal.nCheckpointIndex);
  CS_WRITE_I64(aManifest + CS_MANIFEST_CHECKPOINT_REPLAY_OFF, cs->wal.iCheckpointReplay);
  if( CS_CHECKPOINT_IS_TREE(cs->wal.checkpointMagic) ){
    CS_WRITE_I64(aManifest + CS_MANIFEST_CHECKPOINT_DATA_END_OFF, cs->wal.iCheckpointDataEnd);
    memcpy(aManifest + CS_MANIFEST_CHECKPOINT_HASH_OFF, cs->wal.checkpointHash.data, PROLLY_HASH_SIZE);
    CS_WRITE_U32(aManifest + CS_MANIFEST_CHECKPOINT_COUNT_OFF, (u32)cs->wal.nCheckpointEntries);
  }
}

static i64 csWalEnvLimit(const char *zName, i64 nDefault){
  const char *z = getenv(zName);
  if( z && z[0] ){ i64 v = (i64)strtoll(z, 0, 10); if( v>0 ) return v; }
  return nDefault;
}

static i64 csWalCheckpointThreshold(void){
  return csWalEnvLimit("DOLTLITE_WAL_CHECKPOINT_THRESHOLD", CS_WAL_CHECKPOINT_BYTES);
}
static i64 csWalCheckpointChunkLimit(void){
  return csWalEnvLimit("DOLTLITE_WAL_CHECKPOINT_CHUNKS", CS_WAL_CHECKPOINT_CHUNKS);
}

int csWalCheckpointDue(const ChunkStore *cs){
  i64 iBase = cs->wal.iCheckpointReplay>0
            ? cs->wal.iCheckpointReplay : cs->wal.iWalOffset;
  i64 nSince;
  /* Ref-less raw stores still verify every WAL chunk. */
  if( prollyHashIsEmpty(&cs->refs.refsHash) ) return 0;
  if( iBase<=0 || cs->file.iFileSize<iBase ) return 0;
  if( cs->file.iFileSize-iBase>=csWalCheckpointThreshold() ) return 1;
  /* Open replays every record written since the checkpoint, so bounding the
  ** byte span alone bounds nothing a stream of small commits cares about:
  ** thousands of them cost thousands of reads while the bytes stay tiny. */
  nSince = (i64)chunkIndexCount(&cs->index) + cs->staging.nRecent
         - cs->wal.nCheckpointEntries;
  return nSince>=csWalCheckpointChunkLimit();
}

static void csSerializeCheckpointEntry(u8 *aBuf, const ChunkIndexEntry *pEntry){
  memcpy(aBuf, pEntry->hash.data, PROLLY_HASH_SIZE);
  CS_WRITE_I64(aBuf + PROLLY_HASH_SIZE, pEntry->offset);
  CS_WRITE_U32(aBuf + PROLLY_HASH_SIZE + 8, (u32)pEntry->size);
}

typedef struct CsCheckpointPageRef {
  ProllyHash maxHash;
  ProllyHash bodyHash;
  i64 offset;
  int size;
} CsCheckpointPageRef;

#define CS_CP_WRITE_BUF_SIZE 65536
#define CS_CP_LEAF_BATCH 16

typedef struct CsCheckpointWriter {
  ChunkStore *cs;
  i64 iBufOff, iWrite;
  int nBuf;
  u8 aBuf[CS_CP_WRITE_BUF_SIZE];
} CsCheckpointWriter;

static int csCheckpointWriterFlush(CsCheckpointWriter *w){
  int rc = SQLITE_OK;
  if( w->nBuf>0 ){
    rc = sqlite3OsWrite(w->cs->file.pFile, w->aBuf, w->nBuf, w->iBufOff);
    if( rc==SQLITE_OK ){ w->iBufOff += w->nBuf; w->nBuf = 0; }
  }
  return rc;
}

static int csCheckpointWriterAppend(
  CsCheckpointWriter *w, const u8 *aBody, int nBody,
  const ProllyHash *pBodyHash, const ProllyHash *pMaxHash,
  CsCheckpointPageRef *pRef
){
  ProllyHash hash;
  int nRec = CS_WAL_CHUNK_HDR_SIZE + nBody, rc;
  if( nBody<CS_INDEX_PAGE_HEADER_SIZE || nBody>CS_INDEX_PAGE_SIZE
   || w->iWrite>LARGEST_INT64-nRec ){
    return SQLITE_TOOBIG;
  }
  if( !pBodyHash ){ prollyHashCompute(aBody, nBody, &hash); pBodyHash = &hash; }
  if( w->nBuf + nRec > CS_CP_WRITE_BUF_SIZE ){
    rc = csCheckpointWriterFlush(w);
    if( rc!=SQLITE_OK ) return rc;
  }
  csFillChunkHdr(w->aBuf + w->nBuf, pBodyHash, (u32)nBody);
  memcpy(w->aBuf + w->nBuf + CS_WAL_CHUNK_HDR_SIZE, aBody, (size_t)nBody);
  pRef->maxHash = *pMaxHash;
  pRef->bodyHash = *pBodyHash;
  pRef->offset = w->iWrite;
  pRef->size = nBody;
  w->nBuf += nRec;
  w->iWrite += nRec;
  return SQLITE_OK;
}

typedef struct CsCheckpointBuilder {
  CsCheckpointWriter *pWriter;
  int nLeaf;
  struct { int n; ProllyHash maxHash; u8 aBody[CS_INDEX_PAGE_SIZE]; }
    aLeaf[CS_CP_LEAF_BATCH], aLevel[32];
} CsCheckpointBuilder;

static int csCheckpointFlushLevel(CsCheckpointBuilder *p, int level);

static int csCheckpointPushChild(
  CsCheckpointBuilder *p, int level, const CsCheckpointPageRef *pRef
){
  int n;
  u8 *a;
  if( level>=32 ) return SQLITE_TOOBIG;
  n = p->aLevel[level].n++;
  a = p->aLevel[level].aBody + CS_INDEX_PAGE_HEADER_SIZE + n*CS_INDEX_CHILD_SIZE;
  memcpy(a, pRef->maxHash.data, PROLLY_HASH_SIZE);
  CS_WRITE_I64(a+PROLLY_HASH_SIZE, pRef->offset);
  CS_WRITE_U32(a+PROLLY_HASH_SIZE+8, pRef->size);
  memcpy(a+PROLLY_HASH_SIZE+12, pRef->bodyHash.data, PROLLY_HASH_SIZE);
  p->aLevel[level].maxHash = pRef->maxHash;
  if( p->aLevel[level].n==(CS_INDEX_PAGE_SIZE-CS_INDEX_PAGE_HEADER_SIZE)/CS_INDEX_CHILD_SIZE ){
    return csCheckpointFlushLevel(p, level);
  }
  return SQLITE_OK;
}

static int csCheckpointFlushLevel(CsCheckpointBuilder *p, int level){
  CsCheckpointPageRef ref;
  int n, rc;
  u8 *a;
  if( level>=31 ) return SQLITE_TOOBIG;
  n = p->aLevel[level].n;
  a = p->aLevel[level].aBody;
  CS_WRITE_U32(a, CS_INDEX_PAGE_INTERNAL_MAGIC);
  CS_WRITE_U32(a+4, n);
  rc = csCheckpointWriterAppend(p->pWriter, a,
      CS_INDEX_PAGE_HEADER_SIZE+n*CS_INDEX_CHILD_SIZE,
      0, &p->aLevel[level].maxHash, &ref);
  if( rc!=SQLITE_OK ) return rc;
  p->aLevel[level].n = 0;
  return csCheckpointPushChild(p, level+1, &ref);
}

static int csCheckpointFlushLeaves(CsCheckpointBuilder *p){
  const u8 *apData[CS_CP_LEAF_BATCH];
  int anData[CS_CP_LEAF_BATCH], i, rc;
  ProllyHash aHash[CS_CP_LEAF_BATCH];
  if( p->nLeaf==0 ) return SQLITE_OK;
  for(i=0; i<p->nLeaf; i++){
    u8 *a = p->aLeaf[i].aBody;
    int n = p->aLeaf[i].n;
    CS_WRITE_U32(a, CS_INDEX_PAGE_LEAF_MAGIC);
    CS_WRITE_U32(a+4, n);
    apData[i] = a;
    anData[i] = CS_INDEX_PAGE_HEADER_SIZE + n*CHUNK_INDEX_ENTRY_SIZE;
  }
  prollyHashComputeMany(apData, anData, p->nLeaf, aHash);
  for(i=0; i<p->nLeaf; i++){
    CsCheckpointPageRef ref;
    rc = csCheckpointWriterAppend(p->pWriter, apData[i], anData[i],
                                  &aHash[i], &p->aLeaf[i].maxHash, &ref);
    if( rc==SQLITE_OK ) rc = csCheckpointPushChild(p, 1, &ref);
    if( rc!=SQLITE_OK ) return rc;
  }
  p->nLeaf = 0;
  p->aLeaf[0].n = 0;
  return SQLITE_OK;
}

static int csWriteCheckpointTree(
  CsCheckpointWriter *pWriter, ChunkIndexSpool *pIndex, CsCheckpointPageRef *pRoot
){
  const int maxLeaf = (CS_INDEX_PAGE_SIZE-CS_INDEX_PAGE_HEADER_SIZE)/CHUNK_INDEX_ENTRY_SIZE;
  CsCheckpointBuilder *p = sqlite3_malloc64(sizeof(*p));
  int i, rc = SQLITE_OK;
  if( !p ) return SQLITE_NOMEM;
  memset(p, 0, sizeof(*p));
  p->pWriter = pWriter;
  for(i=0; rc==SQLITE_OK && i<csIndexSpoolCount(pIndex); i++){
    ChunkIndexEntry e;
    int cur = p->nLeaf;
    rc = csIndexSpoolGet(pIndex, i, &e);
    if( rc!=SQLITE_OK ) break;
    csSerializeCheckpointEntry(
        p->aLeaf[cur].aBody + CS_INDEX_PAGE_HEADER_SIZE
        + p->aLeaf[cur].n*CHUNK_INDEX_ENTRY_SIZE, &e);
    p->aLeaf[cur].maxHash = e.hash;
    if( ++p->aLeaf[cur].n==maxLeaf ){
      if( ++p->nLeaf==CS_CP_LEAF_BATCH ) rc = csCheckpointFlushLeaves(p);
      else p->aLeaf[p->nLeaf].n = 0;
    }
  }
  if( rc==SQLITE_OK && p->aLeaf[p->nLeaf].n>0 ) p->nLeaf++;
  if( rc==SQLITE_OK && p->nLeaf>0 ) rc = csCheckpointFlushLeaves(p);
  for(i=1; rc==SQLITE_OK && i<32; i++){
    int j, above = 0;
    const u8 *a;
    if( p->aLevel[i].n==0 ) continue;
    for(j=i+1; j<32; j++) above |= p->aLevel[j].n;
    if( p->aLevel[i].n!=1 || above ){
      rc = csCheckpointFlushLevel(p, i);
      continue;
    }
    a = p->aLevel[i].aBody+CS_INDEX_PAGE_HEADER_SIZE;
    memcpy(pRoot->maxHash.data, a, PROLLY_HASH_SIZE);
    pRoot->offset = CS_READ_I64(a+PROLLY_HASH_SIZE);
    pRoot->size = (int)CS_READ_U32(a+PROLLY_HASH_SIZE+8);
    memcpy(pRoot->bodyHash.data, a+PROLLY_HASH_SIZE+12, PROLLY_HASH_SIZE);
    break;
  }
  if( rc==SQLITE_OK && i==32 ) rc = SQLITE_CORRUPT;
  sqlite3_free(p);
  return rc;
}

typedef struct CsCheckpointNew {
  ChunkIndexSpool *pSpool;
  i64 iMinOffset;
  int n;
} CsCheckpointNew;

static int csCheckpointCountNew(void *pCtx, const ChunkIndexEntry *e){
  CsCheckpointNew *p = pCtx;
  if( e->offset>=p->iMinOffset ) p->n++;
  return SQLITE_OK;
}

/* Everything at or past iFrom, which is the data end of the newest run the
** checkpoint keeps: the file only grows between collections, so the runs it
** folds in and the chunks written since are exactly that offset range. */
static int csCheckpointSpoolFrom(ChunkStore *cs, i64 iFrom,
                                 ChunkIndexSpool **pp){
  return csIndexSpoolFromSortedAndRecent(cs, iFrom, pp);
}

int csWriteWalCheckpoint(ChunkStore *cs, int sectorSize, int *pWritten){
  ChunkIndexSpool *pIndex = 0;
  CsCheckpointWriter *pWriter = 0;
  CsCheckpointPageRef root, dir;
  CsCheckpointNew count;
  ChunkIndexRun aRun[CS_INDEX_MAX_RUNS];
  u8 aDir[8+CS_INDEX_MAX_RUNS*CS_INDEX_DIR_RUN_SIZE];
  u8 aRoot[1 + CHUNK_MANIFEST_SIZE];
  int nDir, nRun, nKeep, nIndex = 0, i, rc;
  i64 nMerged, nTotal = 0, iFrom, iCheckpoint, iDataEnd, iWrite;
  i64 iRoot, iRootEnd, iNext;

  *pWritten = 0;
  nRun = CS_CHECKPOINT_IS_TREE(cs->wal.checkpointMagic)
       ? cs->wal.nCheckpointRun : 0;
  memcpy(aRun, cs->wal.aCheckpointRun, nRun*sizeof(aRun[0]));
  memset(&count, 0, sizeof(count));
  count.iMinOffset = nRun ? aRun[nRun-1].iDataEnd : 0;
  rc = csVisitIndexFrom(cs, count.iMinOffset, csCheckpointCountNew, &count);
  if( rc!=SQLITE_OK ) goto checkpoint_done;
  for(i=0; i<cs->staging.nRecent; i++){
    (void)csCheckpointCountNew(&count, &cs->staging.aRecent[i]);
  }
  if( count.n==0 ) goto checkpoint_done;
  nKeep = nRun;
  nMerged = count.n;
  while( nKeep>0
      && (aRun[nKeep-1].nEntries<=CS_WAL_CHECKPOINT_RUN_RATIO*nMerged
          || nKeep>=CS_INDEX_MAX_RUNS) ){
    nMerged += aRun[nKeep-1].nEntries;
    nKeep--;
  }
  iFrom = nKeep ? aRun[nKeep-1].iDataEnd : 0;
  rc = csCheckpointSpoolFrom(cs, iFrom, &pIndex);
  if( rc!=SQLITE_OK ) goto checkpoint_done;
  nIndex = csIndexSpoolCount(pIndex);
  if( nIndex==0 ) goto checkpoint_done;
  for(i=0; i<nKeep; i++) nTotal += aRun[i].nEntries;
  nTotal += nIndex;
  if( nTotal>INT_MAX ){
    rc = SQLITE_TOOBIG;
    goto checkpoint_done;
  }
  pWriter = sqlite3_malloc64(sizeof(*pWriter));
  if( !pWriter ){
    rc = SQLITE_NOMEM;
    goto checkpoint_done;
  }
  iDataEnd = cs->file.iFileSize;
  pWriter->cs = cs;
  pWriter->iBufOff = iDataEnd;
  pWriter->iWrite = iDataEnd;
  pWriter->nBuf = 0;
  rc = csWriteCheckpointTree(pWriter, pIndex, &root);
  if( rc!=SQLITE_OK ) goto checkpoint_rollback;
  aRun[nKeep].iRootOffset = root.offset;
  aRun[nKeep].nRootSize = root.size;
  aRun[nKeep].rootHash = root.bodyHash;
  aRun[nKeep].nEntries = nIndex;
  aRun[nKeep].iDataEnd = iDataEnd;
  nRun = nKeep+1;
  CS_WRITE_U32(aDir, CS_INDEX_DIR_MAGIC);
  CS_WRITE_U32(aDir+4, (u32)nRun);
  for(i=0; i<nRun; i++){
    u8 *p = aDir+8+i*CS_INDEX_DIR_RUN_SIZE;
    CS_WRITE_I64(p, aRun[i].iRootOffset);
    CS_WRITE_U32(p+8, (u32)aRun[i].nRootSize);
    memcpy(p+12, aRun[i].rootHash.data, PROLLY_HASH_SIZE);
    CS_WRITE_U32(p+12+PROLLY_HASH_SIZE, (u32)aRun[i].nEntries);
    CS_WRITE_I64(p+16+PROLLY_HASH_SIZE, aRun[i].iDataEnd);
  }
  nDir = 8+nRun*CS_INDEX_DIR_RUN_SIZE;
  rc = csCheckpointWriterAppend(pWriter, aDir, nDir, 0, &root.maxHash, &dir);
  if( rc==SQLITE_OK ) rc = csCheckpointWriterFlush(pWriter);
  if( rc!=SQLITE_OK ) goto checkpoint_rollback;
  iWrite = pWriter->iWrite;
  rc = csSyncFile(cs);
  if( rc!=SQLITE_OK ) goto checkpoint_rollback;

  iCheckpoint = dir.offset;
  iRoot = iWrite;
  iRootEnd = iRoot + (i64)sizeof(aRoot);
  iNext = csAlignUpSector(iRootEnd, sectorSize);
  {
    WalState savedWal = cs->wal;
    cs->wal.iCheckpointOffset = iCheckpoint;
    cs->wal.nCheckpointIndex = dir.size;
    cs->wal.iCheckpointReplay = iNext;
    cs->wal.iCheckpointDataEnd = iDataEnd;
    cs->wal.nCheckpointEntries = (int)nTotal;
    cs->wal.checkpointHash = dir.bodyHash;
    cs->wal.checkpointMagic = CS_WAL_CHECKPOINT_MAGIC_V3;
    cs->wal.nCheckpointRun = nRun;
    memcpy(cs->wal.aCheckpointRun, aRun, nRun*sizeof(aRun[0]));
    csWalFormatRootRecord(cs, aRoot, iRoot, iDataEnd, iDataEnd, iNext);
    rc = sqlite3OsWrite(cs->file.pFile, aRoot, sizeof(aRoot), iRoot);
    if( rc==SQLITE_OK ) rc = csSyncFile(cs);
    if( rc!=SQLITE_OK ){
      cs->wal = savedWal;
      goto checkpoint_rollback;
    }
  }
  cs->file.iFileSize = iNext;
  cs->wal.nWalData = iRootEnd - cs->wal.iWalOffset;
  cs->wal.cleanCloseMarker = 1;
  cs->bTailVerifiedUnderLock = 0;
  *pWritten = 1;
  rc = SQLITE_OK;
  goto checkpoint_done;

checkpoint_rollback:
  cs->bTailVerifiedUnderLock = 0;
  (void)sqlite3OsTruncate(cs->file.pFile, iDataEnd);
  (void)csSyncFile(cs);

checkpoint_done:
  sqlite3_free(pWriter);
  csIndexSpoolFree(pIndex);
  return rc;
}

static void csCaptureReplayState(ChunkStore *cs, ChunkStoreReplayState *pSaved){
  assert( cs!=0 && pSaved!=0 );
  memset(pSaved, 0, sizeof(*pSaved));
  pSaved->aIndex = cs->index.aIndex; pSaved->nIndex = cs->index.nIndex;
  pSaved->lazy = cs->index.lazy; pSaved->refsHash = cs->refs.refsHash;
  pSaved->nChunks = cs->index.nChunks; pSaved->nRecent = cs->staging.nRecent;
  pSaved->iFileSize = cs->file.iFileSize; pSaved->wal = cs->wal;
  /* Detach, do not alias: finalize frees live refs before adopting replayed ones. */
  csDetachSavedRefsState(cs, &pSaved->refs);
}

static void csRestoreReplayState(ChunkStore *cs, const ChunkStoreReplayState *pSaved){
  cs->index.aIndex = pSaved->aIndex; cs->index.nIndex = pSaved->nIndex;
  cs->index.lazy = pSaved->lazy; cs->refs.refsHash = pSaved->refsHash;
  cs->index.nChunks = pSaved->nChunks; cs->file.iFileSize = pSaved->iFileSize;
  cs->wal = pSaved->wal;
  csRestoreSavedRefsState(cs, &pSaved->refs);
}

void csCaptureReloadState(ChunkStore *cs, ChunkStoreReloadState *pSaved){
  memset(pSaved, 0, sizeof(*pSaved));
  pSaved->pFile = cs->file.pFile; pSaved->aIndex = cs->index.aIndex;
  csCaptureSavedRefsState(cs, &pSaved->refs);
}

static void csReleaseReplayState(ChunkStore *cs, ChunkStoreReplayState *pSaved){
  if( cs->index.aIndex!=pSaved->aIndex ) sqlite3_free(pSaved->aIndex);
  csFreeSavedRefsState(&pSaved->refs);
  memset(pSaved, 0, sizeof(*pSaved));
}

static void csRollbackReplayState(ChunkStore *cs, ChunkStoreReplayState *pSaved, int nPendingBefore){
  if( cs->index.aIndex!=pSaved->aIndex ) sqlite3_free(cs->index.aIndex);
  csRestoreReplayState(cs, pSaved);
  cs->staging.nPending = nPendingBefore; csPendHTClear(cs);
  cs->staging.nRecent = pSaved->nRecent; csRecentHTClear(cs);
}

void csAdoptOpenedStoreState(ChunkStore *pDst, ChunkStore *pSrc){
  csIndexCacheFree(pDst);
  if( pDst->nIndexCacheSlot!=pSrc->nIndexCacheSlot ) csIndexCacheFree(pSrc);
  pDst->pIndexCache = pSrc->pIndexCache; pSrc->pIndexCache = 0;
  sqlite3_free(pDst->staging.aRecent);
  pDst->staging.aRecent = 0; pDst->staging.nRecent = pDst->staging.nRecentAlloc = 0;
  pDst->staging.nRecentUncommitted = 0;
  pDst->staging.iUncommittedStart = pDst->staging.iUncommittedBatchStart = 0;
  chunkStagingCloseSpill(&pDst->staging);
  csRecentHTClear(pDst);
  pDst->file.pFile = pSrc->file.pFile; pDst->file.iFileSize = pSrc->file.iFileSize;
  pDst->readOnly = pSrc->readOnly;
  pDst->refs.refsHash = pSrc->refs.refsHash;
  pDst->refs.committedRefsHash = pSrc->refs.committedRefsHash;
  pDst->index = pSrc->index; pDst->wal = pSrc->wal;
  pDst->corruptMidStream = pSrc->corruptMidStream;
  pDst->corruptHeader = pSrc->corruptHeader;
  pDst->bDamageFinger = pSrc->bDamageFinger;
  pDst->nDamageFingerBytes = pSrc->nDamageFingerBytes;
  memcpy(pDst->aDamageFinger, pSrc->aDamageFinger, sizeof(pDst->aDamageFinger));
  pDst->notADatabase = pSrc->notADatabase;
  REFS_OWNED_COPY(pDst->refs, pSrc->refs);
  pSrc->file.pFile = 0;
  memset(&pSrc->index, 0, sizeof(pSrc->index));
  memset(&pSrc->wal, 0, sizeof(pSrc->wal));
  REFS_OWNED_CLEAR(pSrc->refs);
}

void csFreeReloadState(ChunkStoreReloadState *pSaved){
  csCloseFile(pSaved->pFile); sqlite3_free(pSaved->aIndex);
  csFreeSavedRefsState(&pSaved->refs); memset(pSaved, 0, sizeof(*pSaved));
}

/* Zero-tail probe cap; writer gaps are sector-bounded. */
#define CS_WAL_SCAN_MAX (64*1024*1024)

static int csWalTailIsZero(
  ChunkStore *cs, i64 pos, i64 walSize, i64 nMax, u8 *buf, int nBuf
){
  i64 off = cs->wal.iWalOffset + pos;
  i64 end = cs->wal.iWalOffset + walSize;
  if( end - off > nMax ) end = off + nMax;
  while( off < end ){
    int n = (end - off) > (i64)nBuf ? nBuf : (int)(end - off);
    int i = 0;
    if( sqlite3OsRead(cs->file.pFile, buf, n, off) != SQLITE_OK ) return 0;
    for( ; i+8<=n; i+=8 ){
      u64 w;
      memcpy(&w, buf + i, 8);
      if( w ) return 0;
    }
    for( ; i<n; i++ ){
      if( buf[i] ) return 0;
    }
    off += n;
  }
  return 1;
}

#define CS_DAMAGE_TORN      0
#define CS_DAMAGE_MIDSTREAM 1
#define CS_DAMAGE_RESUME    2

/* Classify WAL damage: mid-stream, declared gap, or torn tail. */
static int csWalResolveDamage(
  ChunkStore *cs,
  i64 damagePos,
  i64 walSize,
  int *pAction,
  i64 *pResume
){
  u8 *buf;
  int rc = SQLITE_OK;
  i64 q = damagePos + 1;
  i64 last = walSize - 5;
  i64 damageAbs = cs->wal.iWalOffset + damagePos;
  /* Scan to WAL end: a sealed root past a capped window proves the
  ** damage was committed; stopping early would rewind it as TORN. */
  *pAction = CS_DAMAGE_TORN;
  *pResume = 0;
  buf = sqlite3_malloc(CS_SCAN_WINDOW);
  if( !buf ) return SQLITE_NOMEM;
  while( q <= last ){
    i64 nAvail = walSize - q;
    int n = nAvail > (i64)CS_SCAN_WINDOW ? CS_SCAN_WINDOW : (int)nAvail;
    int i;
    rc = sqlite3OsRead(cs->file.pFile, buf, n, cs->wal.iWalOffset + q);
    if( rc != SQLITE_OK ) goto damage_done;
    for(i=0; i+5<=n && q+i<=last; i++){
      if( buf[i]==CS_WAL_TAG_ROOT && CS_READ_U32(buf+i+1)==CHUNK_STORE_MAGIC ){
        u8 aRoot[1 + CHUNK_MANIFEST_SIZE];
        i64 cand = q + i;
        if( cand + 1 + CHUNK_MANIFEST_SIZE > walSize ) continue;
        aRoot[0] = CS_WAL_TAG_ROOT;
        rc = sqlite3OsRead(cs->file.pFile, aRoot + 1, CHUNK_MANIFEST_SIZE,
                           cs->wal.iWalOffset + cand + 1);
        if( rc != SQLITE_OK ) goto damage_done;
        if( csWalRootRecordValid(cs, aRoot, cs->wal.iWalOffset + cand, 0, 1) ){
          const u8 *m = aRoot + 1;
          i64 durableTo = CS_READ_I64(m + CS_MANIFEST_DURABLE_TO_OFF);
          i64 batchStart = CS_READ_I64(m + CS_MANIFEST_BATCH_START_OFF);
          if( durableTo > damageAbs ){
            cs->wal.recoveredMidStream = 1;
            *pAction = CS_DAMAGE_MIDSTREAM;
            goto damage_done;
          }
          if( batchStart > damageAbs ){
            *pAction = CS_DAMAGE_RESUME;
            *pResume = batchStart - cs->wal.iWalOffset;
            goto damage_done;
          }
        }
      }
    }
    if( (i64)n >= nAvail ) break;
    q += n - 4;
  }

damage_done:
  sqlite3_free(buf);
  return rc;
}

typedef struct CsWalReplayCursor CsWalReplayCursor;
struct CsWalReplayCursor {
  i64 pos;
  i64 lastBoundary;
  i64 lastRootEnd;
  int nRootedPending;
  int nRootRecordsSeen;
};

typedef struct CsWalReadBuf CsWalReadBuf;
struct CsWalReadBuf {
  sqlite3_file *pFile;
  u8 *aBuf;
  i64 iWalOff, walSize, bufOff;
  int nBuf;
};

static int csWalBufSpan(
  CsWalReadBuf *pR, i64 walPos, int nNeed, i64 iLimit, const u8 **ppOut
){
  int keep = 0, rc;
  i64 rem, toRead;
  assert( nNeed>=0 && nNeed<=CS_SCAN_WINDOW );
  if( nNeed==0 ){ *ppOut = pR->aBuf; return SQLITE_OK; }
  if( pR->nBuf>0 && walPos>=pR->bufOff && walPos<pR->bufOff+pR->nBuf ){
    int off = (int)(walPos - pR->bufOff);
    int avail = pR->nBuf - off;
    if( avail>=nNeed ){ *ppOut = pR->aBuf + off; return SQLITE_OK; }
    keep = avail;
    memmove(pR->aBuf, pR->aBuf + off, (size_t)keep);
  }
  pR->bufOff = walPos;
  pR->nBuf = keep;
  rem = iLimit - (walPos + keep);
  if( rem < nNeed - keep ) rem = pR->walSize - (walPos + keep);
  toRead = rem > (i64)(CS_SCAN_WINDOW - keep)
         ? (i64)(CS_SCAN_WINDOW - keep) : rem;
  if( toRead < nNeed - keep ) return SQLITE_IOERR_SHORT_READ;
  rc = sqlite3OsRead(pR->pFile, pR->aBuf + keep, (int)toRead,
                     pR->iWalOff + walPos + keep);
  if( rc!=SQLITE_OK ){ pR->nBuf = 0; return rc; }
  pR->nBuf = keep + (int)toRead;
  *ppOut = pR->aBuf;
  return SQLITE_OK;
}

static int csWalReplayChunkRecord(
  ChunkStore *cs, const u8 *aPrefix, int havePrefix,
  i64 recPos, i64 walSize, i64 iLimit, int bTailMode,
  i64 iTrustedRootOff, CsWalReadBuf *pR, i64 *pPos, int *pbDamage
){
  ProllyHash hash, bodyHash;
  u32 len;
  i64 pos = *pPos;
  int bSkipBodyHash, rc = SQLITE_OK;

  *pbDamage = 0;
  if( !havePrefix ){
    sqlite3_log(SQLITE_NOTICE,
      "doltlite: WAL chunk header truncated at offset %lld; "
      "stopping replay at last commit boundary",
      (long long)(cs->wal.iWalOffset + recPos));
    *pbDamage = 1;
    return SQLITE_OK;
  }
  memcpy(&hash, aPrefix + CS_WAL_CHUNK_HASH_OFF, PROLLY_HASH_SIZE);
  len = CS_READ_U32(aPrefix + CS_WAL_CHUNK_LEN_OFF);
  if( pos < 0 || len > (u32)0x7fffffff || (u64)pos + len > (u64)walSize ){
    sqlite3_log(SQLITE_NOTICE,
      "doltlite: WAL chunk body truncated at offset %lld (declared len=%u); "
      "stopping replay at last commit boundary",
      (long long)(cs->wal.iWalOffset + recPos), (unsigned)len);
    *pbDamage = 1;
    return SQLITE_OK;
  }

  /* When replaying committed batches before a verified post-checkpoint tail
  ** root, skip body BLAKE3 here (csGet still verifies every chunk on read)
  ** and fall back to strict replay if framing fails to land on that root. */
  bSkipBodyHash = iTrustedRootOff > 0
               && cs->wal.iWalOffset + recPos < iTrustedRootOff;
  if( bSkipBodyHash ){
    if( cs->wal.iWalOffset + pos + (i64)len > iTrustedRootOff ){
      *pbDamage = 1;
      return SQLITE_OK;
    }
  }else if( len <= (u32)CS_SCAN_WINDOW ){
    const u8 *pBody = 0;
    rc = csWalBufSpan(pR, pos, (int)len, iLimit, &pBody);
    if( rc != SQLITE_OK ) return rc;
    prollyHashCompute(pBody, (int)len, &bodyHash);
  }else{
    blake3_hasher hasher;
    u32 nRem = len;
    i64 curOff = pos;
    blake3_hasher_init(&hasher);
    if( pR->nBuf>0 && curOff>=pR->bufOff && curOff<pR->bufOff+pR->nBuf ){
      int off = (int)(curOff - pR->bufOff);
      u32 avail = (u32)(pR->nBuf - off);
      u32 take = nRem < avail ? nRem : avail;
      blake3_hasher_update(&hasher, pR->aBuf + off, (size_t)take);
      curOff += take;
      nRem -= take;
    }
    pR->nBuf = 0;
    while( nRem > 0 ){
      u32 toRead = nRem > (u32)CS_SCAN_WINDOW ? (u32)CS_SCAN_WINDOW : nRem;
      rc = sqlite3OsRead(pR->pFile, pR->aBuf, (int)toRead, pR->iWalOff + curOff);
      if( rc != SQLITE_OK ) return rc;
      blake3_hasher_update(&hasher, pR->aBuf, (size_t)toRead);
      curOff += toRead;
      nRem -= toRead;
    }
    blake3_hasher_finalize(&hasher, bodyHash.data, PROLLY_HASH_SIZE);
  }
  if( !bSkipBodyHash && prollyHashCompare(&bodyHash, &hash) != 0 ){
    sqlite3_log(SQLITE_NOTICE,
      "doltlite: WAL chunk body hash mismatch at offset %lld (declared len=%u); "
      "stopping replay at last commit boundary",
      (long long)(cs->wal.iWalOffset + recPos), (unsigned)len);
    *pbDamage = 1;
    return SQLITE_OK;
  }
  {
    ChunkIndexEntry existingEntry;
    int existing = 0;
    if( bTailMode || cs->index.lazy.active==1 ){
      /* Fresh commits are almost never duplicates; probe only cheap sets. */
      int iRec = -1;
      existing = csSearchIndex(cs->index.aIndex, cs->index.nIndex, &hash)>=0;
      if( !existing ){
        rc = csSearchRecent(cs, &hash, &iRec);
        if( rc!=SQLITE_OK ) return rc;
        existing = iRec>=0;
      }
    }else{
      rc = csIndexLookup(cs, &hash, &existingEntry, &existing);
      if( rc!=SQLITE_OK ) return rc;
    }
    if( !existing ){
      ChunkIndexEntry *e;
      rc = csGrowPending(cs);
      if( rc != SQLITE_OK ) return rc;
      e = &cs->staging.aPending[cs->staging.nPending++];
      memcpy(&e->hash, &hash, sizeof(ProllyHash));
      e->offset = cs->wal.iWalOffset + (i64)(pos - 4);
      e->size = (int)len;
    }
  }
  *pPos = pos + len;
  return SQLITE_OK;
}

static int csWalReplayRootRecord(
  ChunkStore *cs, i64 recPos, i64 walSize, i64 iLimit,
  i64 iSkipStart, i64 iTrustedRootOff, CsWalReadBuf *pR,
  CsWalReplayCursor *pCur, int *pbDamage
){
  const u8 *pRoot = 0, *m;
  i64 recAbs, durableTo, batchStart, nextOff;
  int rc;

  *pbDamage = 0;
  if( recPos + 1 + CHUNK_MANIFEST_SIZE > walSize ){
    sqlite3_log(SQLITE_NOTICE,
      "doltlite: WAL root manifest truncated at offset %lld; "
      "stopping replay at last commit boundary",
      (long long)(cs->wal.iWalOffset + recPos));
    *pbDamage = 1;
    return SQLITE_OK;
  }
  rc = csWalBufSpan(pR, recPos, 1 + CHUNK_MANIFEST_SIZE, iLimit, &pRoot);
  if( rc != SQLITE_OK ) return rc;
  m = pRoot + 1;
  recAbs = cs->wal.iWalOffset + recPos;
  /* When replaying committed batches before a verified post-checkpoint tail
  ** root, skip intermediate root BLAKE3 here (the tail root itself is still
  ** BLAKE3-verified, and any framing/bounds mismatch retries strict replay). */
  if( iTrustedRootOff > 0 && recAbs < iTrustedRootOff ){
    if( pRoot[0]!=CS_WAL_TAG_ROOT
     || CS_READ_U32(m + CS_MANIFEST_MAGIC_OFF)!=CHUNK_STORE_MAGIC
     || csValidateWalRootManifest(cs, m, recAbs)!=SQLITE_OK ){
      *pbDamage = 1;
      return SQLITE_OK;
    }
  }else{
    /* Offsetless v12 seals are only safe at a sequential parse boundary.
    ** LEGACY (all-zero self-hash) is a torn prefix, not a commit. */
    if( !csWalRootRecordValid(cs, pRoot, recAbs, 1, 0) ){
      sqlite3_log(SQLITE_NOTICE,
        "doltlite: damaged WAL root manifest at offset %lld; "
        "stopping replay at last commit boundary",
        (long long)recAbs);
      *pbDamage = 1;
      return SQLITE_OK;
    }
    if( csValidateWalRootManifest(cs, m, recAbs)!=SQLITE_OK ){
      sqlite3_log(SQLITE_CORRUPT,
        "doltlite: invalid sealed WAL root manifest at offset %lld",
        (long long)recAbs);
      cs->corruptMidStream = 1;
      return SQLITE_CORRUPT;
    }
  }

  cs->index.nChunks = (int)CS_READ_U32(m + CS_MANIFEST_CHUNK_COUNT_OFF);
  memcpy(cs->refs.refsHash.data, m + CS_MANIFEST_REFS_HASH_OFF, PROLLY_HASH_SIZE);
  pCur->pos = recPos + 1 + CHUNK_MANIFEST_SIZE;
  pCur->lastRootEnd = pCur->pos;
  durableTo = CS_READ_I64(m + CS_MANIFEST_DURABLE_TO_OFF);
  batchStart = CS_READ_I64(m + CS_MANIFEST_BATCH_START_OFF);
  nextOff = CS_READ_I64(m + CS_MANIFEST_NEXT_OFF_OFF);
  cs->wal.cleanCloseMarker = durableTo >= recAbs && batchStart == recAbs;
  if( nextOff > cs->wal.iWalOffset + pCur->pos ){
    pCur->pos = nextOff - cs->wal.iWalOffset;
  }
  if( iSkipStart==0 ) (void)csReadCheckpointStamp(m, recAbs, &cs->wal);
  pCur->lastBoundary = pCur->pos;
  pCur->nRootedPending = cs->staging.nPending;
  pCur->nRootRecordsSeen++;
  return SQLITE_OK;
}

static int csWalReplayFinalizeRefs(
  ChunkStore *cs,
  int bTailMode
){
  ChunkStore tmpRefs;
  int haveTmpRefs = 0;
  int rc = SQLITE_OK;

  memset(&tmpRefs, 0, sizeof(tmpRefs));
  if( cs->staging.nPending > 0 ){
    if( bTailMode ){
      /* O(delta): the replayed chunks are committed content, exactly what
      ** a local commit appends to the recent set. Merging into the main
      ** index would copy it whole for every peer commit. */
      int i;
      rc = csGrowRecent(cs, cs->staging.nPending);
      if( rc != SQLITE_OK ) return rc;
      for(i=0; i<cs->staging.nPending; i++){
        cs->staging.aRecent[cs->staging.nRecent] = cs->staging.aPending[i];
        cs->staging.aRecentZeroTail[cs->staging.nRecent] = 0;
        cs->staging.nRecent++;
      }
      cs->staging.nPending = 0;
      csPendHTReset(cs);
    }else{
      ChunkIndexEntry *aMerged = 0;
      int nMerged = 0;
      rc = csMergeIndex(cs, &aMerged, &nMerged);
      if( rc != SQLITE_OK ) return rc;
      cs->index.aIndex = aMerged;
      cs->index.nIndex = nMerged;
      cs->staging.nPending = 0;
      csPendHTClear(cs);
    }
  }

  if( !prollyHashIsEmpty(&cs->refs.refsHash) ){
    u8 *refsData = 0;
    int nRefsData = 0;
    int rc2 = chunkStoreGet(cs, &cs->refs.refsHash, &refsData, &nRefsData);
    if( rc2==SQLITE_OK && refsData ){
      rc2 = csReplaceRefsStateFromBlob(&tmpRefs, refsData, nRefsData, 0);
      sqlite3_free(refsData);
      if( rc2!=SQLITE_OK ){
        return rc2;
      }
      haveTmpRefs = 1;
    }else if( rc2!=SQLITE_OK ){
      return rc2;
    }
  }
  if( haveTmpRefs ){
    csFreeRefsState(cs);
    csAdoptRefsState(cs, &tmpRefs);
    haveTmpRefs = 0;
  }
  rc = csEnsureDefaultBranch(cs);
  if( rc!=SQLITE_OK && haveTmpRefs ){
    csFreeRefsState(&tmpRefs);
  }
  return rc;
}

static int csReplayWalFrom(
  ChunkStore *cs, i64 iStart, i64 iSkipStart, i64 iSkipEnd,
  int bTailMode, i64 iEnd, i64 iTrustedRootOff
){
  i64 walSize, iFileSizeBefore, resumePos = 0;
  ChunkStoreReplayState saved;
  CsWalReplayCursor cur;
  int damageAction = 0, sawMidStream = 0, bTrustedRootSeen = 0;
  int nPendingBefore, rc = SQLITE_OK;
  u8 *chunkBuf = 0;

  assert( cs!=0 );
  nPendingBefore = cs->staging.nPending;
  memset(&cur, 0, sizeof(cur));
  cur.nRootedPending = cs->staging.nPending;

  if( cs->wal.iWalOffset <= 0 || !cs->file.pFile ) return SQLITE_OK;
  if( iStart<cs->wal.iWalOffset ) return SQLITE_CORRUPT;

  iFileSizeBefore = cs->file.iFileSize;
  {
    i64 fileSize = iEnd;
    if( fileSize<0 ){
      rc = sqlite3OsFileSize(cs->file.pFile, &fileSize);
      if( rc!=SQLITE_OK ) return rc;
    }
    /* A WAL offset past the end of a file that holds a header would read as
    ** "no WAL tail" and serve the store one commit behind. */
    if( fileSize>=CHUNK_MANIFEST_SIZE && cs->wal.iWalOffset > fileSize ){
      return SQLITE_CORRUPT;
    }
    walSize = fileSize - cs->wal.iWalOffset;
    cs->file.iFileSize = fileSize;
  }
  if( walSize <= 0 ){
    /* No WAL tail: chunk_count must match the compacted index. */
    if( chunkIndexCount(&cs->index)>0
     && cs->index.nChunks!=chunkIndexCount(&cs->index) ){
      return SQLITE_CORRUPT;
    }
    if( !bTailMode && chunkIndexCount(&cs->index)==0 ){
      memset(cs->refs.refsHash.data, 0, PROLLY_HASH_SIZE);
      cs->index.nChunks = 0;
      cs->wal.recoveredMidStream = 1;
    }
    return SQLITE_OK;
  }
  if( iTrustedRootOff > 0
   && (iTrustedRootOff < iStart
       || iTrustedRootOff > cs->wal.iWalOffset + walSize - (1 + CHUNK_MANIFEST_SIZE)) ){
    iTrustedRootOff = 0;
  }

  chunkBuf = sqlite3_malloc(CS_SCAN_WINDOW);
  if( !chunkBuf ){
    cs->file.iFileSize = iFileSizeBefore;
    return SQLITE_NOMEM;
  }

  csCaptureReplayState(cs, &saved);
  /* iFileSize was already advanced to the disk size above; rollback must
  ** rewind to the pre-replay value or a failed replay leaves the store
  ** claiming a size it never ingested and it stops re-detecting. */
  saved.iFileSize = iFileSizeBefore;

  cs->wal.nWalData = walSize;
  cur.lastBoundary = iStart - cs->wal.iWalOffset;
  cur.lastRootEnd = iStart > cs->wal.iWalOffset ? saved.wal.nWalData : 0;
  if( cur.lastRootEnd > walSize ) cur.lastRootEnd = walSize;
  cs->wal.cleanCloseMarker = cur.lastBoundary>=walSize;

  cur.pos = cur.lastBoundary;
  {
    CsWalReadBuf rb;
    rb.pFile = cs->file.pFile;
    rb.aBuf = chunkBuf;
    rb.iWalOff = cs->wal.iWalOffset;
    rb.walSize = walSize;
    rb.bufOff = 0;
    rb.nBuf = 0;
    while( cur.pos < walSize ){
      const u8 *pPrefix = 0;
      u8 tag = 0;
      i64 recPos = cur.pos;
      i64 iLimit;
      int nHdr, havePrefix, bDamage = 0, bRejectUnindexedStart = 0;
      if( iSkipStart>0
       && cs->wal.iWalOffset+cur.pos>=iSkipStart
       && cs->wal.iWalOffset+cur.pos<iSkipEnd ){
        cur.pos = iSkipEnd-cs->wal.iWalOffset;
        continue;
      }
      iLimit = (iSkipStart>0 && cs->wal.iWalOffset+recPos<iSkipStart)
             ? (iSkipStart - cs->wal.iWalOffset) : walSize;
      nHdr = (walSize - recPos < CS_WAL_CHUNK_HDR_SIZE)
           ? 1 : CS_WAL_CHUNK_HDR_SIZE;
      rc = csWalBufSpan(&rb, recPos, nHdr, iLimit, &pPrefix);
      if( rc != SQLITE_OK ) goto replay_error;
      tag = pPrefix[0];
      havePrefix = (nHdr == CS_WAL_CHUNK_HDR_SIZE);
      cur.pos = recPos + nHdr;

      if( tag == CS_WAL_TAG_CHUNK ){
        rc = csWalReplayChunkRecord(cs, pPrefix, havePrefix, recPos, walSize,
                                    iLimit, bTailMode, iTrustedRootOff,
                                    &rb, &cur.pos, &bDamage);
        if( rc != SQLITE_OK ) goto replay_error;
        if( bDamage ) goto wal_damage;
      } else if( tag == CS_WAL_TAG_ROOT ){
        rc = csWalReplayRootRecord(cs, recPos, walSize, iLimit,
                                   iSkipStart, iTrustedRootOff, &rb, &cur,
                                   &bDamage);
        if( rc != SQLITE_OK ) goto replay_error;
        if( bDamage ) goto wal_damage;
        if( iTrustedRootOff > 0
         && cs->wal.iWalOffset + recPos == iTrustedRootOff ){
          bTrustedRootSeen = 1;
        }
      } else if( tag == 0 ){
        rb.nBuf = 0;
        if( csWalTailIsZero(cs, recPos, walSize, CS_WAL_SCAN_MAX,
                            chunkBuf, CS_SCAN_WINDOW) ){
          /* SIZE_HINT/prealloc zero-extends past commit; treat as absent. */
          break;
        }
        goto wal_damage;
      } else {
        sqlite3_log(SQLITE_NOTICE,
          "doltlite: unrecognized WAL record tag 0x%02x at offset %lld; "
          "stopping replay at last commit boundary",
          (int)tag, (long long)(cs->wal.iWalOffset + recPos));
        bRejectUnindexedStart = (recPos == 0 && tag != 0
                              && chunkIndexCount(&cs->index)==0);
        goto wal_damage;
      }
      continue;

    wal_damage:
      if( iTrustedRootOff > 0 && !bTrustedRootSeen ) goto replay_retry_strict;
      rc = csWalResolveDamage(cs, recPos, walSize, &damageAction, &resumePos);
      if( rc != SQLITE_OK ) goto replay_error;
      if( damageAction==CS_DAMAGE_RESUME ){
        cur.pos = resumePos;
        continue;
      }
      /* Without an indexed base, damaged WAL start is not an empty store. */
      if( damageAction==CS_DAMAGE_TORN && bRejectUnindexedStart ){
        rc = SQLITE_CORRUPT;
        goto replay_error;
      }
      sawMidStream = (damageAction==CS_DAMAGE_MIDSTREAM);
      break;
    }
  }
  if( iTrustedRootOff > 0 && !bTrustedRootSeen ) goto replay_retry_strict;

  if( !bTailMode && cur.nRootRecordsSeen==0
   && nPendingBefore==0 && chunkIndexCount(&cs->index)==0 ){
    memset(cs->refs.refsHash.data, 0, PROLLY_HASH_SIZE);
    cs->index.nChunks = 0;
    cs->wal.recoveredMidStream = 1;
    sawMidStream = 1;
  }

  /* Reclaim uncommitted tail unless poisoned. */
  if( !sawMidStream ){
    cs->wal.nWalData = cur.lastRootEnd;
    cs->file.iFileSize = cs->wal.iWalOffset + cur.lastBoundary;
  }

  cs->staging.nPending = cur.nRootedPending;

  if( cur.nRootRecordsSeen == 0
   && nPendingBefore == 0 && chunkIndexCount(&cs->index)==0
   && !sawMidStream && !cs->wal.recoveredMidStream ){
    memset(cs->refs.refsHash.data, 0, PROLLY_HASH_SIZE);
    cs->index.nChunks = 0;
  }

  rc = csWalReplayFinalizeRefs(cs, bTailMode);
  if( rc!=SQLITE_OK ) goto replay_error;

  csReleaseReplayState(cs, &saved);
  sqlite3_free(chunkBuf);
  return SQLITE_OK;

replay_retry_strict:
  csRollbackReplayState(cs, &saved, nPendingBefore);
  sqlite3_free(chunkBuf);
  return csReplayWalFrom(cs, iStart, iSkipStart, iSkipEnd, bTailMode, iEnd, 0);

replay_error:
  csRollbackReplayState(cs, &saved, nPendingBefore);
  sqlite3_free(chunkBuf);
  return rc;
}

/* Ingest records appended after iStart into the live store. The caller
** proved the prefix below iStart is the content it already holds. */
int csReplayWalTail(ChunkStore *cs, i64 iStart){
  return csReplayWalFrom(cs, iStart, 0, 0, 1, -1, 0);
}

/* Verify that the file prefix up to cs->file.iFileSize still ends with
** the sealed header or WAL root manifest matching pRefsHash. */
int csVerifyWalTailPrefixEx(
  const ChunkStore *cs,
  const ProllyHash *pRefsHash,
  int bStrictHeader,
  int bValidateRoot
){
  u8 aRoot[1 + CHUNK_MANIFEST_SIZE];
  i64 contentEnd;
  i64 rootOff;
  int rc;

  if( cs->wal.nWalData==0 ){
    u8 expected[CHUNK_MANIFEST_SIZE];
    if( bStrictHeader && cs->file.iFileSize!=cs->wal.iWalOffset ){
      return SQLITE_MISMATCH;
    }
    rc = sqlite3OsRead(cs->file.pFile, aRoot+1, CHUNK_MANIFEST_SIZE, 0);
    if( rc==SQLITE_IOERR_SHORT_READ ) return SQLITE_MISMATCH;
    if( rc!=SQLITE_OK ) return rc;
    csSerializeManifest(cs, expected);
    memcpy(expected + CS_MANIFEST_REFS_HASH_OFF,
           pRefsHash->data, PROLLY_HASH_SIZE);
    csManifestSeal(expected, 0);
    if( memcmp(aRoot+1, expected, sizeof(expected))!=0 ){
      if( bStrictHeader
       || csManifestHashStateOffsetless(aRoot+1)!=CS_MANIFEST_HASH_OK
       || memcmp(aRoot+1, expected, CS_MANIFEST_SELF_HASH_OFF)!=0 ){
        return SQLITE_MISMATCH;
      }
    }
    return SQLITE_OK;
  }

  contentEnd = cs->wal.iWalOffset + cs->wal.nWalData;
  rootOff = contentEnd - (i64)sizeof(aRoot);
  if( rootOff < cs->wal.iWalOffset ) return SQLITE_MISMATCH;
  rc = sqlite3OsRead(cs->file.pFile, aRoot, (int)sizeof(aRoot), rootOff);
  /* A short read means the file shrank (compaction/replacement): not
  ** eligible, reload. Any other IO failure is a real error and must not
  ** be absorbed by the reload retry. */
  if( rc==SQLITE_IOERR_SHORT_READ ) return SQLITE_MISMATCH;
  if( rc!=SQLITE_OK ) return rc;
  if( !csWalRootRecordValid(cs, aRoot, rootOff, 1, bValidateRoot)
   || memcmp(aRoot + 1 + CS_MANIFEST_REFS_HASH_OFF,
             pRefsHash->data, PROLLY_HASH_SIZE)!=0 ){
    return SQLITE_MISMATCH;
  }
  return SQLITE_OK;
}

int csVerifyWalTailPrefix(
  const ChunkStore *cs,
  const ProllyHash *pRefsHash
){
  return csVerifyWalTailPrefixEx(cs, pRefsHash, 1, 0);
}

/* Replay records appended to the open inode past cs->file.iFileSize into a
** disposable store so read-only probes can inspect newer branch tips without
** mutating the live ChunkStore or its pinned snapshot. */
int csReplayWalTailIntoTemp(ChunkStore *cs, ChunkStore *pTmp){
  int rc;

  memset(pTmp, 0, sizeof(*pTmp));
  if( cs->staging.nRecentUncommitted>0 || cs->bRefsStale
   || cs->corruptMidStream || cs->notADatabase || cs->file.pFile==0
   || cs->wal.iWalOffset<=0
   || (cs->wal.nWalData!=0
       && cs->wal.nWalData < (i64)(1 + CHUNK_MANIFEST_SIZE)) ){
    return SQLITE_MISMATCH;
  }

  rc = csVerifyWalTailPrefix(cs, &cs->refs.committedRefsHash);
  if( rc!=SQLITE_OK ) return rc;

  pTmp->readOnly = 1;
  pTmp->file.pFile = cs->file.pFile;
  pTmp->file.iFileSize = cs->file.iFileSize;
  pTmp->index = cs->index;
  pTmp->wal = cs->wal;
  pTmp->refs.refsHash = cs->refs.committedRefsHash;
  pTmp->refs.committedRefsHash = cs->refs.committedRefsHash;

  if( cs->staging.nRecent > 0 ){
    rc = csGrowRecent(pTmp, cs->staging.nRecent);
    if( rc!=SQLITE_OK ) goto tail_tmp_err;
    memcpy(pTmp->staging.aRecent, cs->staging.aRecent,
           (size_t)cs->staging.nRecent * sizeof(ChunkIndexEntry));
    memcpy(pTmp->staging.aRecentZeroTail, cs->staging.aRecentZeroTail,
           (size_t)cs->staging.nRecent * sizeof(i64));
    pTmp->staging.nRecent = cs->staging.nRecent;
  }

  rc = csReplayWalTail(pTmp, pTmp->file.iFileSize);
  if( rc!=SQLITE_OK ) goto tail_tmp_err;
  return SQLITE_OK;

tail_tmp_err:
  pTmp->file.pFile = 0;
  memset(&pTmp->index, 0, sizeof(pTmp->index));
  chunkStoreClose(pTmp);
  return rc;
}

int csReplayWalSkipping(ChunkStore *cs, i64 iSkipStart, i64 iSkipEnd, i64 iEnd){
  walStateClearCheckpoint(&cs->wal);
  if( (iSkipStart==0)!=(iSkipEnd==0)
   || (iSkipStart>0 && (iSkipStart<cs->wal.iWalOffset || iSkipEnd<=iSkipStart)) ){
    return SQLITE_CORRUPT;
  }
  return csReplayWalFrom(cs, cs->wal.iWalOffset, iSkipStart, iSkipEnd, 0, iEnd, 0);
}

static int csCheckpointIndexInsert(
  ChunkIndexEntry *aIndex, int nIndex, const ChunkIndexEntry *pEntry
){
  int lo = 0, hi = nIndex;
  while( lo<hi ){
    int mid = lo + (hi-lo)/2;
    if( prollyHashCompare(&aIndex[mid].hash, &pEntry->hash)<0 ) lo = mid + 1;
    else hi = mid;
  }
  if( lo<nIndex && prollyHashCompare(&aIndex[lo].hash, &pEntry->hash)==0 ) return nIndex;
  memmove(aIndex + lo + 1, aIndex + lo, (nIndex-lo) * sizeof(ChunkIndexEntry));
  aIndex[lo] = *pEntry;
  return nIndex + 1;
}

static int csBufAnyNonZero(const u8 *aBuf, int n){
  int i = 0;
  for( ; i+8<=n; i+=8 ){ u64 w; memcpy(&w, aBuf+i, 8); if( w ) return 1; }
  for( ; i<n; i++ ){ if( aBuf[i] ) return 1; }
  return 0;
}

static int csScanRootWindow(
  ChunkStore *cs, const u8 *aBuf, int n, i64 iStart, i64 nFile, int bAtEof,
  i64 *pnZeroRun, i64 *piLastNonZero, u8 *aRoot, i64 *pRootOffset,
  WalState *pStamp, int *pStatus
){
  int i, rc = SQLITE_OK;
  *pStatus = 0;
  for(i=(bAtEof ? n-1 : n-5); i>=0; i--){
    i64 iRoot;
    WalState stamp;
    if( aBuf[i]==0 ){
      while( i>=8 ){
        u64 w; memcpy(&w, aBuf+i-8, 8);
        if( w!=0 ) break;
        i -= 8; *pnZeroRun += 8;
        if( *pnZeroRun>=CS_WAL_SCAN_MAX ){ *pStatus = 2; return SQLITE_OK; }
      }
      if( ++(*pnZeroRun)>=CS_WAL_SCAN_MAX ){ *pStatus = 2; return SQLITE_OK; }
      continue;
    }
    *pnZeroRun = 0;
    if( *piLastNonZero<0 ) *piLastNonZero = iStart+i;
    if( i>n-5 || aBuf[i]!=CS_WAL_TAG_ROOT || CS_READ_U32(aBuf+i+1)!=CHUNK_STORE_MAGIC ) continue;
    iRoot = iStart+i;
    if( iRoot>nFile-(i64)(1+CHUNK_MANIFEST_SIZE) ) continue;
    if( i+1+CHUNK_MANIFEST_SIZE<=n ){
      memcpy(aRoot, aBuf+i, 1+CHUNK_MANIFEST_SIZE);
    }else if( (rc = sqlite3OsRead(cs->file.pFile, aRoot, 1+CHUNK_MANIFEST_SIZE, iRoot))!=SQLITE_OK ){
      return rc;
    }
    stamp = *pStamp;
    if( csWalRootRecordValid(cs, aRoot, iRoot, 0, 1) ){
      if( csReadCheckpointStamp(aRoot+1, iRoot, &stamp) ){
        *pRootOffset = iRoot; *pStamp = stamp; *pStatus = 1; return SQLITE_OK;
      }
      /* Every subsequent valid root carries the active checkpoint stamp. */
      *pStatus = 2; return SQLITE_OK;
    }
  }
  return SQLITE_OK;
}

static int csFindLastCheckpointRoot(
  ChunkStore *cs, i64 nFile, u8 *aRoot, i64 *pRootOffset,
  WalState *pStamp, int *pFound, int *pbTailZero
){
  u8 aFast[4096], *aBuf = 0;
  i64 iEnd = nFile, nZeroRun = 0, iLastNonZero = -1;
  int bSkippedZero = 0, bAtEof = 1, bUseFast = 1, status = 0, rc = SQLITE_OK;

  *pFound = 0;
  *pbTailZero = 0;
  while( iEnd>cs->wal.iWalOffset ){
    i64 winSz = bUseFast ? (i64)sizeof(aFast) : (i64)CS_ROOT_SCAN_WINDOW;
    i64 iStart = MAX(cs->wal.iWalOffset, iEnd - winSz);
    int n = (int)(iEnd - iStart);
    u8 *pWin = aFast;
    if( !bUseFast ){
      if( !aBuf && !(aBuf = sqlite3_malloc(CS_ROOT_SCAN_WINDOW)) ) return SQLITE_NOMEM;
      pWin = aBuf;
    }
    rc = bUseFast ? sqlite3OsRead(cs->file.pFile, pWin, n, iStart)
                  : csReadSliced(cs, pWin, n, iStart);
    if( rc!=SQLITE_OK ) goto root_scan_done;
    rc = csScanRootWindow(cs, pWin, n, iStart, nFile, bAtEof, &nZeroRun,
                          &iLastNonZero, aRoot, pRootOffset, pStamp, &status);
    if( rc!=SQLITE_OK || status==2 ) goto root_scan_done;
    if( status==1 ) goto found_root;
    if( iStart==cs->wal.iWalOffset ) break;
    /* Exponential backward skip + binary search over preallocated zero tails. */
    if( bUseFast && !bSkippedZero && iLastNonZero<0 ){
      i64 iHi = iStart, iLo = iStart, step = 4096;
      i64 iFloor = MAX(cs->wal.iWalOffset, nFile - CS_WAL_SCAN_MAX);
      int bHitNz = 0;
      while( iHi>iFloor ){
        int nP; iLo = MAX(iFloor, iHi - step);
        nP = (int)MIN((i64)sizeof(aFast), iHi - iLo);
        if( (rc = sqlite3OsRead(cs->file.pFile, aFast, nP, iLo))!=SQLITE_OK ) goto root_scan_done;
        if( csBufAnyNonZero(aFast, nP) ){ bHitNz = 1; break; }
        iHi = iLo; if( step < 512*1024 ) step <<= 1;
      }
      if( !bHitNz ) goto root_scan_done;
      while( iHi - iLo > (i64)sizeof(aFast) ){
        i64 iMid = iLo + (((iHi - iLo) / 2) & ~(i64)4095);
        int nP;
        if( iMid<=iLo ) iMid = iLo + (i64)sizeof(aFast);
        if( iMid>=iHi ) break;
        nP = (int)MIN((i64)sizeof(aFast), iHi - iMid);
        if( (rc = sqlite3OsRead(cs->file.pFile, aFast, nP, iMid))!=SQLITE_OK ) goto root_scan_done;
        if( csBufAnyNonZero(aFast, nP) ) iLo = iMid; else iHi = iMid;
      }
      bSkippedZero = 1; bAtEof = 1; nZeroRun = 0; iEnd = iHi; continue;
    }
    bUseFast = 0; bAtEof = 0; iEnd = iStart + 4;
  }
  goto root_scan_done;

found_root:
  *pFound = 1;
  if( bSkippedZero ){
    int bRec = 1;
    i64 iAfter = *pRootOffset + 1 + CHUNK_MANIFEST_SIZE;
    rc = csTailHasRecordAt(cs, iAfter, nFile, &bRec);
    *pbTailZero = (rc==SQLITE_OK && !bRec
                   && nFile - iAfter <= CS_ZERO_TAIL_MAX_BYTES + 65536);
  }else{
    *pbTailZero = iLastNonZero < *pRootOffset + 1 + CHUNK_MANIFEST_SIZE;
  }
root_scan_done:
  sqlite3_free(aBuf);
  return rc;
}

static void csCheckpointSkipRange(
  const WalState *pStamp, i64 *pSkipStart, i64 *pSkipEnd
){
  *pSkipStart = CS_CHECKPOINT_IS_TREE(pStamp->checkpointMagic)
              ? pStamp->iCheckpointDataEnd : pStamp->iCheckpointOffset;
  *pSkipEnd = pStamp->iCheckpointReplay;
}

/* Each run's pages were written right after its own data end and before the
** next run's data, the newest run's before the directory itself. */
static int csReadCheckpointDir(
  ChunkStore *cs, const WalState *pStamp, ChunkIndexRun *aRun, int *pnRun
){
  u8 aDir[8+CS_INDEX_MAX_RUNS*CS_INDEX_DIR_RUN_SIZE];
  int nDir = (int)pStamp->nCheckpointIndex, i, rc;
  ProllyHash bodyHash;
  i64 nTotal = 0;
  u32 nRun;
  *pnRun = 0;
  if( nDir<8+CS_INDEX_DIR_RUN_SIZE || nDir>(int)sizeof(aDir) ) return SQLITE_CORRUPT;
  rc = sqlite3OsRead(cs->file.pFile, aDir, nDir, pStamp->iCheckpointOffset+CS_WAL_CHUNK_HDR_SIZE);
  if( rc!=SQLITE_OK ) return rc;
  prollyHashCompute(aDir, nDir, &bodyHash);
  nRun = CS_READ_U32(aDir+4);
  if( prollyHashCompare(&bodyHash, &pStamp->checkpointHash)!=0
   || CS_READ_U32(aDir)!=CS_INDEX_DIR_MAGIC
   || nRun==0 || nRun>CS_INDEX_MAX_RUNS
   || (i64)8+(i64)nRun*CS_INDEX_DIR_RUN_SIZE!=nDir ) return SQLITE_CORRUPT;
  for(i=0; i<(int)nRun; i++){
    const u8 *p = aDir+8+i*CS_INDEX_DIR_RUN_SIZE;
    ChunkIndexRun *r = &aRun[i];
    r->iRootOffset = CS_READ_I64(p);
    r->nRootSize = (int)CS_READ_U32(p+8);
    memcpy(r->rootHash.data, p+12, PROLLY_HASH_SIZE);
    r->nEntries = (int)CS_READ_U32(p+12+PROLLY_HASH_SIZE);
    r->iDataEnd = CS_READ_I64(p+16+PROLLY_HASH_SIZE);
    if( CS_READ_U32(p+12+PROLLY_HASH_SIZE)>(u32)INT_MAX || r->nEntries<=0
     || r->nRootSize<CS_INDEX_PAGE_HEADER_SIZE || r->nRootSize>CS_INDEX_PAGE_SIZE
     || r->iDataEnd<pStamp->iWalOffset || (i>0 && r->iDataEnd<=aRun[i-1].iDataEnd)
     || r->iRootOffset<r->iDataEnd ) return SQLITE_CORRUPT;
    nTotal += r->nEntries;
  }
  for(i=0; i<(int)nRun; i++){
    i64 iBound = i+1<(int)nRun ? aRun[i+1].iDataEnd : pStamp->iCheckpointOffset;
    if( aRun[i].iRootOffset > iBound-CS_WAL_CHUNK_HDR_SIZE-aRun[i].nRootSize ) return SQLITE_CORRUPT;
  }
  if( aRun[nRun-1].iDataEnd!=pStamp->iCheckpointDataEnd || nTotal!=pStamp->nCheckpointEntries ){
    return SQLITE_CORRUPT;
  }
  *pnRun = (int)nRun;
  return SQLITE_OK;
}

static int csInstallWalCheckpointAndReplay(
  ChunkStore *cs, const u8 *aRoot, i64 iRoot, i64 iTail,
  const WalState *pStamp, i64 iEnd, int *pLoaded
){
  int rc;
  cs->index.nChunks = (int)CS_READ_U32(aRoot+1+CS_MANIFEST_CHUNK_COUNT_OFF);
  memcpy(cs->refs.refsHash.data, aRoot+1+CS_MANIFEST_REFS_HASH_OFF, PROLLY_HASH_SIZE);
  walStateCopyCheckpoint(&cs->wal, pStamp);
  cs->wal.nWalData = iRoot + 1 + CHUNK_MANIFEST_SIZE - cs->wal.iWalOffset;
  rc = csReplayWalFrom(cs, pStamp->iCheckpointReplay, 0, 0, 0, iEnd, iTail);
  if( rc!=SQLITE_OK ) return rc;
  *pLoaded = 1;
  return SQLITE_OK;
}

static int csTryLoadTreeWalCheckpoint(
  ChunkStore *cs, const u8 *aHeader, const u8 *aRoot, i64 iRoot, i64 iTail,
  WalState *pStamp, i64 iEnd, int *pLoaded, i64 *pSkipStart, i64 *pSkipEnd
){
  ChunkIndexRun aRun[CS_INDEX_MAX_RUNS];
  int nRun = 0, i, savedNChunks, savedCorruptMidStream, rc;
  ProllyHash savedRefsHash;
  WalState savedWal;
  i64 savedFileSize;

  if( memcmp(aHeader+CS_WAL_CHUNK_HASH_OFF, pStamp->checkpointHash.data, PROLLY_HASH_SIZE)!=0 ){
    csCheckpointSkipRange(pStamp, pSkipStart, pSkipEnd);
    return SQLITE_OK;
  }
  if( pStamp->checkpointMagic==CS_WAL_CHECKPOINT_MAGIC_V2 ){
    aRun[0].iRootOffset = pStamp->iCheckpointOffset;
    aRun[0].nRootSize = (int)pStamp->nCheckpointIndex;
    aRun[0].rootHash = pStamp->checkpointHash;
    aRun[0].nEntries = pStamp->nCheckpointEntries;
    aRun[0].iDataEnd = pStamp->iCheckpointDataEnd;
    nRun = 1; rc = SQLITE_OK;
  }else{
    rc = csReadCheckpointDir(cs, pStamp, aRun, &nRun);
  }
  for(i=0; rc==SQLITE_OK && i<nRun; i++){
    rc = csVerifyIndexPageChunk(cs, aRun[i].iRootOffset, aRun[i].nRootSize,
                                &aRun[i].rootHash, 1, 0);
  }
  if( rc!=SQLITE_OK ){
    if( rc!=SQLITE_NOMEM ) csCheckpointSkipRange(pStamp, pSkipStart, pSkipEnd);
    return rc==SQLITE_NOMEM ? rc : SQLITE_OK;
  }
  savedNChunks = cs->index.nChunks; savedRefsHash = cs->refs.refsHash;
  savedWal = cs->wal; savedFileSize = cs->file.iFileSize;
  savedCorruptMidStream = cs->corruptMidStream;
  chunkIndexReplaceEntries(&cs->index, 0, 0);
  memcpy(cs->index.lazy.aRun, aRun, nRun*sizeof(aRun[0]));
  cs->index.lazy.nRun = nRun;
  cs->index.lazy.nEntries = pStamp->nCheckpointEntries;
  cs->index.lazy.active = 1;
  pStamp->nCheckpointRun = nRun;
  memcpy(pStamp->aCheckpointRun, aRun, nRun*sizeof(aRun[0]));
  rc = csInstallWalCheckpointAndReplay(cs, aRoot, iRoot, iTail, pStamp, iEnd, pLoaded);
  if( rc!=SQLITE_OK ){
    csIndexCacheFree(cs);
    memset(&cs->index.lazy, 0, sizeof(cs->index.lazy));
    cs->index.nChunks = savedNChunks; cs->refs.refsHash = savedRefsHash;
    cs->wal = savedWal; cs->file.iFileSize = savedFileSize;
    cs->corruptMidStream = savedCorruptMidStream;
    if( rc!=SQLITE_NOMEM ) csCheckpointSkipRange(pStamp, pSkipStart, pSkipEnd);
    return rc==SQLITE_NOMEM ? rc : SQLITE_OK;
  }
  return SQLITE_OK;
}

int csTryLoadWalCheckpoint(
  ChunkStore *cs, int *pLoaded, i64 *pSkipStart, i64 *pSkipEnd, i64 iEnd
){
  u8 aTail[1 + CHUNK_MANIFEST_SIZE], aRoot[1 + CHUNK_MANIFEST_SIZE];
  u8 aHeader[CS_WAL_CHUNK_HDR_SIZE], *aBuf = 0;
  i64 nFile = iEnd, iReplayEnd = iEnd, iTail = 0, iRoot, iRead, nRemain;
  WalState stamp, rootStamp;
  ChunkIndexEntry *aIndex = 0, snapshotEntry;
  ProllyHash bodyHash;
  blake3_hasher hasher;
  int nIndex, iEntry = 0, found = 0, bTailZero = 0, rc;
#if SQLITE_OS_UNIX && !defined(SQLITE_WASI) && !defined(__EMSCRIPTEN__)
  DoltliteFileIdent ident;
  int bHaveIdent = 0;
#endif

  *pLoaded = 0; *pSkipStart = 0; *pSkipEnd = 0;
  if( cs->wal.iWalOffset<=0 || !cs->file.pFile ) return SQLITE_OK;
#if SQLITE_OS_UNIX && !defined(SQLITE_WASI) && !defined(__EMSCRIPTEN__)
  if( doltliteOsFileIdent(cs->file.pFile, &ident)==SQLITE_OK ){
    bHaveIdent = 1; if( nFile<0 ) nFile = ident.fileSize;
  }
#endif
  if( nFile<0 && (rc = sqlite3OsFileSize(cs->file.pFile, &nFile))!=SQLITE_OK ) return rc;
#if SQLITE_OS_UNIX && !defined(SQLITE_WASI) && !defined(__EMSCRIPTEN__)
  if( bHaveIdent && ident.bHasLivePeer && (iEnd<0 || iEnd==ident.fileSize) ){
    i64 iCandOff = 0, iCandEnd = 0;
    if( csTailCacheLookupOffset(cs, &ident, &iCandOff, &iCandEnd)
     && iCandOff>=cs->wal.iWalOffset && iCandOff+(i64)sizeof(aTail)<=nFile ){
      int bClean = 1, bHasRec = 1;
      if( iCandEnd<nFile
       && (csTailHasRecordAt(cs, iCandEnd, nFile, &bHasRec)!=SQLITE_OK || bHasRec) ) bClean = 0;
      stamp = cs->wal;
      if( bClean && sqlite3OsRead(cs->file.pFile, aTail, (int)sizeof(aTail), iCandOff)==SQLITE_OK
       && csWalRootRecordValid(cs, aTail, iCandOff, 0, 1)
       && csReadCheckpointStamp(aTail+1, iCandOff, &stamp) ){
        int bAdopted = 0, savedNChunks = cs->index.nChunks;
        ProllyHash savedRefs = cs->refs.refsHash;
        WalState savedWal = cs->wal;
        i64 savedSz = cs->file.iFileSize;
        if( (rc = csTailCacheAdopt(cs, &ident, iCandOff, aTail, &stamp, &bAdopted))!=SQLITE_OK ) return rc;
        if( bAdopted ){
          if( (rc = csWalReplayFinalizeRefs(cs, 0))==SQLITE_OK ){ *pLoaded = 1; return SQLITE_OK; }
          chunkIndexReplaceEntries(&cs->index, 0, 0);
          cs->index.nChunks = savedNChunks; cs->refs.refsHash = savedRefs;
          cs->wal = savedWal; cs->file.iFileSize = savedSz;
          if( rc==SQLITE_NOMEM ) return rc;
        }
      }
    }
  }
#endif
  stamp = cs->wal;
  rc = csFindLastCheckpointRoot(cs, nFile, aTail, &iTail, &stamp, &found, &bTailZero);
  if( rc!=SQLITE_OK || !found ) return rc;
  iRoot = stamp.iCheckpointOffset + CS_WAL_CHUNK_HDR_SIZE + stamp.nCheckpointIndex;
  if( iRoot<0 || iRoot+(i64)sizeof(aRoot)>nFile ) return SQLITE_OK;
  if( iRoot==iTail ) memcpy(aRoot, aTail, sizeof(aRoot));
  else if( (rc = sqlite3OsRead(cs->file.pFile, aRoot, sizeof(aRoot), iRoot))!=SQLITE_OK ) return rc;
  rootStamp = cs->wal;
  if( !csWalRootRecordValid(cs, aRoot, iRoot, 0, 1)
   || !csReadCheckpointStamp(aRoot+1, iRoot, &rootStamp)
   || rootStamp.iCheckpointOffset!=stamp.iCheckpointOffset
   || rootStamp.nCheckpointIndex!=stamp.nCheckpointIndex
   || rootStamp.iCheckpointReplay!=stamp.iCheckpointReplay
   || rootStamp.checkpointMagic!=stamp.checkpointMagic
   || (CS_CHECKPOINT_IS_TREE(stamp.checkpointMagic)
       && (rootStamp.iCheckpointDataEnd!=stamp.iCheckpointDataEnd
           || rootStamp.nCheckpointEntries!=stamp.nCheckpointEntries
           || prollyHashCompare(&rootStamp.checkpointHash, &stamp.checkpointHash)!=0))
   || (CS_CHECKPOINT_IS_TREE(stamp.checkpointMagic)
       ? (CS_READ_I64(aRoot+1+CS_MANIFEST_DURABLE_TO_OFF)!=stamp.iCheckpointDataEnd
          || CS_READ_I64(aRoot+1+CS_MANIFEST_BATCH_START_OFF)!=stamp.iCheckpointDataEnd)
       : (CS_READ_I64(aRoot+1+CS_MANIFEST_DURABLE_TO_OFF)<iRoot
          || CS_READ_I64(aRoot+1+CS_MANIFEST_BATCH_START_OFF)!=iRoot))
   || CS_READ_I64(aRoot+1+CS_MANIFEST_NEXT_OFF_OFF)!=stamp.iCheckpointReplay ){
    return SQLITE_OK;
  }
  rc = sqlite3OsRead(cs->file.pFile, aHeader, sizeof(aHeader), stamp.iCheckpointOffset);
  if( rc!=SQLITE_OK ) return rc;
  if( aHeader[0]!=CS_WAL_TAG_CHUNK
   || (i64)CS_READ_U32(aHeader+CS_WAL_CHUNK_LEN_OFF)!=stamp.nCheckpointIndex ){
    csCheckpointSkipRange(&stamp, pSkipStart, pSkipEnd);
    return SQLITE_OK;
  }
  if( bTailZero ){
    i64 iTailEnd = MAX(iTail + (i64)sizeof(aTail), stamp.iCheckpointReplay);
    if( iTailEnd <= nFile ) iReplayEnd = iTailEnd;
  }
  if( CS_CHECKPOINT_IS_TREE(stamp.checkpointMagic) ){
    rc = csTryLoadTreeWalCheckpoint(cs, aHeader, aRoot, iRoot, iTail, &stamp,
                                    iReplayEnd, pLoaded, pSkipStart, pSkipEnd);
#if SQLITE_OS_UNIX && !defined(SQLITE_WASI) && !defined(__EMSCRIPTEN__)
    if( rc==SQLITE_OK && *pLoaded && bHaveIdent && ident.bHasLivePeer
     && (iEnd<0 || iEnd==ident.fileSize) ){
      csTailCachePublish(cs, &ident, iTail, aTail);
    }
#endif
    return rc;
  }
  nIndex = (int)(stamp.nCheckpointIndex / CHUNK_INDEX_ENTRY_SIZE);
  if( nIndex>=(INT_MAX/(int)sizeof(ChunkIndexEntry)) ) return SQLITE_TOOBIG;
  aIndex = sqlite3_malloc64(
      (sqlite3_uint64)(nIndex+1) * sizeof(ChunkIndexEntry));
  if( !aIndex ) return SQLITE_NOMEM;
  aBuf = sqlite3_malloc(CS_SCAN_WINDOW);
  if( !aBuf ){
    sqlite3_free(aIndex);
    return SQLITE_NOMEM;
  }

  blake3_hasher_init(&hasher);
  iRead = stamp.iCheckpointOffset + CS_WAL_CHUNK_HDR_SIZE;
  nRemain = stamp.nCheckpointIndex;
  while( nRemain>0 ){
    int n = nRemain>(i64)CS_SCAN_WINDOW ? CS_SCAN_WINDOW : (int)nRemain;
    int i;
    rc = sqlite3OsRead(cs->file.pFile, aBuf, n, iRead);
    if( rc!=SQLITE_OK ) goto checkpoint_invalid;
    blake3_hasher_update(&hasher, aBuf, (size_t)n);
    for(i=0; i<n; i+=CHUNK_INDEX_ENTRY_SIZE){
      rc = csDeserializeIndexEntry(aBuf+i, &aIndex[iEntry]);
      if( rc!=SQLITE_OK ) goto checkpoint_invalid;
      if( !csIndexEntryInBounds(&aIndex[iEntry], CHUNK_MANIFEST_SIZE,
                                stamp.iCheckpointOffset)
       || (iEntry>0
           && prollyHashCompare(&aIndex[iEntry-1].hash,
                                &aIndex[iEntry].hash)>=0) ){
        goto checkpoint_invalid;
      }
      iEntry++;
    }
    iRead += n;
    nRemain -= n;
  }
  blake3_hasher_finalize(&hasher, bodyHash.data, PROLLY_HASH_SIZE);
  if( memcmp(bodyHash.data, aHeader+CS_WAL_CHUNK_HASH_OFF,
             PROLLY_HASH_SIZE)!=0 ){
    goto checkpoint_invalid;
  }

  memcpy(snapshotEntry.hash.data, aHeader+CS_WAL_CHUNK_HASH_OFF,
         PROLLY_HASH_SIZE);
  snapshotEntry.offset = stamp.iCheckpointOffset + CS_WAL_CHUNK_LEN_OFF;
  snapshotEntry.size = (int)stamp.nCheckpointIndex;
  nIndex = csCheckpointIndexInsert(aIndex, nIndex, &snapshotEntry);
  chunkIndexReplaceEntries(&cs->index, aIndex, nIndex);
  aIndex = 0;
  sqlite3_free(aBuf);
  aBuf = 0;
  stamp.nCheckpointRun = 0;
  return csInstallWalCheckpointAndReplay(cs, aRoot, iRoot, iTail, &stamp,
                                         iReplayEnd, pLoaded);

checkpoint_invalid:
  sqlite3_free(aIndex);
  sqlite3_free(aBuf);
  if( rc!=SQLITE_NOMEM ){
    csCheckpointSkipRange(&stamp, pSkipStart, pSkipEnd);
  }
  return rc==SQLITE_NOMEM ? rc : SQLITE_OK;
}

#endif
