#ifdef DOLTLITE_PROLLY

#include "doltlite_remote.h"
#include "chunk_store_int.h"
#include "lib/c_test_common.h"

static const sqlite3_io_methods *pMethods;
static i64 iFirst, iLast, iFault = -1;
static int nReadCall, nMaxRead, bIoError;
static sqlite3_mem_methods allocator;
static int failAfter = -1;

static void *testMalloc(int n){
  if( failAfter==0 ) return 0;
  if( failAfter>0 ) failAfter--;
  return allocator.xMalloc(n);
}

static void *testRealloc(void *p, int n){
  if( failAfter==0 ) return 0;
  if( failAfter>0 ) failAfter--;
  return allocator.xRealloc(p, n);
}

static int countedRead(sqlite3_file *pFile, void *pBuf, int n, i64 off){
  int rc;
  if( off>=iFirst && off<iLast ){
    nReadCall++;
    if( n>nMaxRead ) nMaxRead = n;
    if( bIoError ) return SQLITE_IOERR_READ;
  }
  rc = pMethods->xRead(pFile, pBuf, n, off);
  if( rc==SQLITE_OK && iFault>=off && iFault-off<n ){
    ((u8*)pBuf)[iFault-off] ^= 1;
  }
  return rc;
}

static void fill(u8 *p, int n, int value){
  memset(p, value, n);
  if( n>=(int)sizeof(value) ) memcpy(p, &value, sizeof(value));
}

static int readAll(ChunkStore *cs, const ProllyHash *aHash, int nHash,
                   u8 **apData, int *anData){
  int i = 0;
  while( i<nHash ){
    int nRead = 0;
    int rc = chunkStoreReadBatch(cs, &aHash[i],
        MIN(nHash-i, CHUNK_READ_BATCH_MAX), &apData[i], &anData[i], &nRead);
    if( rc!=SQLITE_OK ) return rc;
    if( nRead<=0 ) return SQLITE_ERROR;
    i += nRead;
  }
  return SQLITE_OK;
}

static void freeResults(u8 **apData, int n){
  int i;
  for(i=0; i<n; i++){
    sqlite3_free(apData[i]);
    apData[i] = 0;
  }
}

static void testFile(void){
  const char *zPath = DOLTLITE_TEST_TMPDIR "/test_chunk_store_read_batch.db";
  ChunkStore cs;
  ChunkIndexEntry aEntry[40];
  ProllyHash aHash[40], aRequest[40], large, empty, missing, pending;
  u8 *apData[40] = {0};
  int anData[40] = {0};
  u8 *data = 0;
  sqlite3_io_methods methods;
  int i, nRead, nScalar, rc;

  dlTestRemoveDb(zPath);
  rc = chunkStoreOpen(&cs, sqlite3_vfs_find(0), zPath,
                      SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE);
  check("file open", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) return;
  data = sqlite3_malloc(70000);
  check("allocate test payload", data!=0);
  if( !data ){
    chunkStoreClose(&cs);
    return;
  }
  for(i=0; i<40; i++){
    fill(data, 4096, i);
    check("file put", chunkStorePut(&cs, data, 4096, &aHash[i])==SQLITE_OK);
  }
  fill(data, 70000, 41);
  check("large put", chunkStorePut(&cs, data, 70000, &large)==SQLITE_OK);
  check("empty put", chunkStorePut(&cs, (const u8*)"", 0, &empty)==SQLITE_OK);
  check("file commit", chunkStoreCommit(&cs)==SQLITE_OK);
  chunkStoreClose(&cs);
  rc = chunkStoreOpen(&cs, sqlite3_vfs_find(0), zPath, SQLITE_OPEN_READWRITE);
  check("file reopen", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ){ sqlite3_free(data); return; }
  iFirst = LARGEST_INT64;
  iLast = 0;
  for(i=0; i<40; i++){
    int found = 0;
    rc = csIndexLookup(&cs, &aHash[i], &aEntry[i], &found);
    check("locate chunk", rc==SQLITE_OK && found);
    if( aEntry[i].offset<iFirst ) iFirst = aEntry[i].offset;
    if( aEntry[i].offset+4100>iLast ) iLast = aEntry[i].offset+4100;
    aRequest[i] = aHash[39-i];
  }
  pMethods = cs.file.pFile->pMethods;
  methods = *pMethods;
  methods.xRead = countedRead;
  cs.file.pFile->pMethods = &methods;
  nReadCall = nMaxRead = 0;
  for(i=0; i<40; i++){
    rc = chunkStoreGet(&cs, &aRequest[i], &apData[i], &anData[i]);
    check("scalar control", rc==SQLITE_OK);
  }
  nScalar = nReadCall;
  freeResults(apData, 40);
  nReadCall = nMaxRead = 0;
  rc = readAll(&cs, aRequest, 40, apData, anData);
  check("batch reverse reads", rc==SQLITE_OK);
  for(i=0; i<40; i++){
    fill(data, 4096, 39-i);
    check("batch request order", apData[i] && anData[i]==4096
        && memcmp(apData[i], data, 4096)==0);
  }
  check("fewer data reads", nScalar==40 && nReadCall<nScalar/2);
  check("bounded reads", nMaxRead<=CHUNK_READ_BATCH_LARGE_BYTES);
  printf("data reads: scalar=%d batch=%d max_bytes=%d\n",
         nScalar, nReadCall, nMaxRead);
  freeResults(apData, 40);
  aRequest[0] = aHash[0];
  aRequest[1] = aHash[2];
  nReadCall = nMaxRead = 0;
  rc = readAll(&cs, aRequest, 2, apData, anData);
  check("coalesce small unrequested chunk gap", rc==SQLITE_OK && nReadCall==1
        && nMaxRead<=CHUNK_READ_BATCH_BYTES);
  freeResults(apData, 2);
  aRequest[0] = aHash[0];
  aRequest[1] = aHash[4];
  nReadCall = nMaxRead = 0;
  rc = readAll(&cs, aRequest, 2, apData, anData);
  check("skip large unrequested chunk gap", rc==SQLITE_OK && nReadCall==2
        && nMaxRead==4100);
  freeResults(apData, 2);

  for(i=0; i<3; i++){
    int j;
    for(j=0; j<4; j++) aRequest[j] = aHash[j];
    nRead = 99;
    iFault = i==0 ? aEntry[2].offset : aEntry[2].offset+4;
    bIoError = i==2;
    rc = chunkStoreReadBatch(&cs, aRequest, 4, apData, anData, &nRead);
    check("batch rejects corrupt length/data or I/O error",
          rc==(i==2 ? SQLITE_IOERR_READ : SQLITE_CORRUPT) && nRead==0);
    for(j=0; j<4; j++){
      check("error clears all outputs", apData[j]==0 && anData[j]==0);
    }
    iFault = -1;
    bIoError = 0;
  }

  for(i=0; i<24; i++){
    sqlite3_int64 nBefore = sqlite3_memory_used();
    int j;
    failAfter = i;
    rc = chunkStoreReadBatch(&cs, aRequest, 4, apData, anData, &nRead);
    failAfter = -1;
    check("allocation failure result", rc==SQLITE_OK || rc==SQLITE_NOMEM);
    if( rc!=SQLITE_OK ){
      check("allocation failure consumes no input", nRead==0);
      for(j=0; j<4; j++){
        check("allocation failure clears outputs", !apData[j] && anData[j]==0);
      }
    }
    freeResults(apData, 4);
    check("allocation failure frees buffers", sqlite3_memory_used()==nBefore);
  }

  aRequest[0] = aHash[0];
  aRequest[1] = aHash[0];
  aRequest[2] = aHash[1];
  rc = readAll(&cs, aRequest, 3, apData, anData);
  check("duplicate reads", rc==SQLITE_OK && apData[0] && apData[1]
        && apData[0]!=apData[1] && memcmp(apData[0], apData[1], 4096)==0);
  freeResults(apData, 3);

  prollyHashCompute("missing", 7, &missing);
  aRequest[0] = aHash[0];
  aRequest[1] = missing;
  aRequest[2] = large;
  aRequest[3] = empty;
  aRequest[4] = aHash[39];
  nReadCall = nMaxRead = 0;
  rc = readAll(&cs, aRequest, 5, apData, anData);
  fill(data, 70000, 41);
  check("mixed missing, large and empty chunks", rc==SQLITE_OK
        && apData[0] && !apData[1] && anData[1]==0
        && apData[2] && anData[2]==70000
        && memcmp(apData[2], data, 70000)==0
        && apData[3] && anData[3]==0 && apData[4]);
  check("large gap is not read", nReadCall==2);
  freeResults(apData, 5);

  fill(data, 4096, 90);
  check("pending put", chunkStorePut(&cs, data, 4096, &pending)==SQLITE_OK);
  aRequest[0] = aHash[0];
  aRequest[1] = pending;
  aRequest[2] = aHash[1];
  rc = readAll(&cs, aRequest, 3, apData, anData);
  check("pending chunk fallback", rc==SQLITE_OK && apData[1]
        && anData[1]==4096 && memcmp(apData[1], data, 4096)==0);
  freeResults(apData, 3);
  chunkStoreRollback(&cs);
  cs.file.pFile->pMethods = pMethods;
  {
    DoltliteRemote *pRemote = doltliteFsRemoteOpen(sqlite3_vfs_find(0), zPath);
    check("file remote exposes batch reads", pRemote && pRemote->xGetChunks);
    if( pRemote && pRemote->xGetChunks ){
      check("empty remote batch",
            pRemote->xGetChunks(pRemote, 0, 0, 0, 0)==SQLITE_OK);
      aRequest[0] = aHash[0];
      aRequest[1] = missing;
      aRequest[2] = aHash[0];
      rc = pRemote->xGetChunks(pRemote, aRequest, 3, apData, anData);
      check("remote batch preserves order and missing slots", rc==SQLITE_OK
          && apData[0] && !apData[1] && apData[2]
          && anData[0]==4096 && anData[1]==0 && anData[2]==4096
          && apData[0]!=apData[2]
          && memcmp(apData[0], apData[2], 4096)==0);
      freeResults(apData, 3);
    }
    if( pRemote ) pRemote->xClose(pRemote);
  }
  chunkStoreClose(&cs);
  sqlite3_free(data);
  dlTestRemoveDb(zPath);
}

static void testMemory(void){
  ChunkStore cs;
  ProllyHash aHash[2];
  u8 *apData[2] = {0};
  int anData[2], nRead, i, rc;
  rc = chunkStoreOpen(&cs, 0, ":memory:", SQLITE_OPEN_CREATE);
  check("memory open", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) return;
  check("memory put", chunkStorePut(&cs, (const u8*)"abc", 3,
                                    &aHash[0])==SQLITE_OK);
  check("memory sparse put", chunkStorePutSparse(&cs, (const u8*)"abc",
      3, 4093, &aHash[1])==SQLITE_OK);
  for(i=0; i<2; i++){
    rc = readAll(&cs, aHash, 2, apData, anData);
    check("memory pending and committed reads", rc==SQLITE_OK
          && anData[0]==3 && anData[1]==4096
          && apData[0] && memcmp(apData[0], "abc", 3)==0
          && apData[1] && memcmp(apData[1], "abc", 3)==0
          && apData[1][4095]==0);
    freeResults(apData, 2);
    check("memory commit", chunkStoreCommit(&cs)==SQLITE_OK);
  }
  check("empty batch", chunkStoreReadBatch(&cs, 0, 0, 0, 0,
                                            &nRead)==SQLITE_OK && nRead==0);
  check("negative count", chunkStoreReadBatch(&cs, 0, -1, 0, 0,
                                               &nRead)==SQLITE_MISUSE);
  check("oversized count", chunkStoreReadBatch(&cs, 0,
      CHUNK_READ_BATCH_MAX+1, 0, 0, &nRead)==SQLITE_MISUSE);
  cs.notADatabase = 1;
  check("invalid store rejected", chunkStoreReadBatch(&cs, aHash, 2,
      apData, anData, &nRead)==SQLITE_NOTADB && nRead==0
      && !apData[0] && !apData[1] && anData[0]==0 && anData[1]==0);
  cs.notADatabase = 0;
  cs.corruptMidStream = 1;
  check("corrupt store rejected", chunkStoreReadBatch(&cs, aHash, 2,
      apData, anData, &nRead)==SQLITE_CORRUPT && nRead==0
      && !apData[0] && !apData[1] && anData[0]==0 && anData[1]==0);
  cs.corruptMidStream = 0;
  chunkStoreClose(&cs);
}

static void testDeferredOpenGet(void){
  const char *zPath = DOLTLITE_TEST_TMPDIR "/test_chunk_store_deferred_get.db";
  const char *zPayload = "deferred open chunk payload";
  int nPayload = (int)strlen(zPayload);
  sqlite3_vfs *pVfs = sqlite3_vfs_find(0);
  ChunkStore writer, reader;
  ProllyHash hash;
  u8 *pData = 0;
  int nData = 0;
  int rc;

  dlTestRemoveDb(zPath);
  memset(&writer, 0, sizeof(writer));
  memset(&reader, 0, sizeof(reader));
  rc = chunkStoreOpen(&writer, pVfs, zPath,
                      SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE);
  check("deferred get writer open", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) return;

  rc = chunkStorePut(&writer, (const u8*)zPayload, nPayload, &hash);
  check("deferred get writer put", rc==SQLITE_OK);
  rc = chunkStoreCommit(&writer);
  check("deferred get writer commit", rc==SQLITE_OK);

  rc = sqlite3OsLock(writer.file.pFile, SQLITE_LOCK_SHARED);
  if( rc==SQLITE_OK ) rc = sqlite3OsLock(writer.file.pFile, SQLITE_LOCK_RESERVED);
  if( rc==SQLITE_OK ) rc = sqlite3OsLock(writer.file.pFile, SQLITE_LOCK_EXCLUSIVE);
  check("deferred get writer exclusive lock", rc==SQLITE_OK);

  rc = chunkStoreOpenDeferred(&reader, pVfs, zPath, SQLITE_OPEN_READWRITE, 0);
  check("deferred get reader open", rc==SQLITE_OK);
  check("deferred get openPending with open file",
        reader.openPending!=0 && reader.file.pFile!=0);

  sqlite3OsUnlock(writer.file.pFile, SQLITE_LOCK_NONE);

  rc = chunkStoreGet(&reader, &hash, &pData, &nData);
  check("deferred get refreshes and finds chunk",
        rc==SQLITE_OK && reader.openPending==0
        && pData!=0 && nData==nPayload
        && memcmp(pData, zPayload, nPayload)==0);

  sqlite3_free(pData);
  chunkStoreClose(&reader);
  chunkStoreClose(&writer);
  dlTestRemoveDb(zPath);
}

static void testStagingHTAndMemSlab(void){
  ChunkStore cs;
  ProllyHash aCommit[120];
  ProllyHash aPend[96];
  ProllyHash hMissing;
  u8 buf[128];
  const u8 *pBorrow = 0;
  void *pSeg = 0;
  int nBorrow = 0;
  sqlite3_int64 memBefore = sqlite3_memory_used();
  int i, j, has, rc, nSegAfterSeed;

  memset(&cs, 0, sizeof(cs));
  rc = chunkStoreOpen(&cs, sqlite3_vfs_find(0), ":memory:", SQLITE_OPEN_CREATE);
  check("slab_open", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) return;

  /* Seed an initial index so small commits stay on the recent fast path. */
  for(i=0; i<40; i++){
    memset(buf, (u8)(i + 1), sizeof(buf));
    buf[0] = (u8)i;
    buf[1] = 0x11;
    rc = chunkStorePut(&cs, buf, (int)sizeof(buf), &aCommit[0]);
    if( rc!=SQLITE_OK ) break;
  }
  check("slab_seed_put", rc==SQLITE_OK);
  rc = chunkStoreCommit(&cs);
  check("slab_seed_commit", rc==SQLITE_OK && cs.index.nIndex==40);
  nSegAfterSeed = cs.staging.nMemSeg;

  /* 80 small commits pack into the active slab and keep recentHT synced. */
  for(i=0; i<80; i++){
    memset(buf, (u8)(i + 5), sizeof(buf));
    buf[0] = (u8)i;
    buf[1] = 0x22;
    rc = chunkStorePut(&cs, buf, (int)sizeof(buf), &aCommit[i]);
    if( rc==SQLITE_OK ) rc = chunkStoreCommit(&cs);
    if( rc!=SQLITE_OK ) break;
  }
  check("slab_small_commits", rc==SQLITE_OK && cs.staging.nRecent==80);
  check("slab_reused_without_per_commit_seg",
        cs.staging.nMemSeg <= nSegAfterSeed + 2);
  check("slab_recent_ht_synced",
        cs.staging.recentHT.aBucket!=0
        && cs.staging.recentHT.nBuilt==cs.staging.nRecent
        && cs.staging.recentHT.aBloom!=0);

  /* Borrow directly from active slab and verify trailing zero pad. */
  rc = chunkStoreBorrow(&cs, &aCommit[79], &pBorrow, &nBorrow, &pSeg);
  {
    int padOk = 1;
    if( rc==SQLITE_OK ){
      for(j=0; j<CHUNK_STORE_BORROW_PAD; j++){
        if( pBorrow[nBorrow + j]!=0 ) padOk = 0;
      }
    }
    check("slab_active_borrow",
          rc==SQLITE_OK && pBorrow!=0 && pSeg!=0
          && nBorrow==(int)sizeof(buf) && pBorrow[0]==79 && padOk);
  }

  /* Verify recentHT + Bloom hits and misses. */
  prollyHashCompute((const u8*)"absent-chunk-key", 16, &hMissing);
  has = 1;
  check("slab_recent_absent",
        chunkStoreHas(&cs, &hMissing, &has)==SQLITE_OK && has==0);
  has = 0;
  check("slab_recent_present",
        chunkStoreHas(&cs, &aCommit[79], &has)==SQLITE_OK && has==1);

  /* Stage 96 pending chunks to exercise inline pendingHT + Bloom updates. */
  for(i=0; i<96; i++){
    memset(buf, (u8)(i + 9), sizeof(buf));
    buf[0] = (u8)i;
    buf[1] = 0x33;
    rc = chunkStorePut(&cs, buf, (int)sizeof(buf), &aPend[i]);
    if( rc!=SQLITE_OK ) break;
  }
  check("slab_pending_stage",
        rc==SQLITE_OK && cs.staging.nPending==96
        && cs.staging.pendingHT.aBucket!=0
        && cs.staging.pendingHT.nBuilt==96
        && cs.staging.pendingHT.aBloom!=0);
  has = 0;
  check("slab_pending_present",
        chunkStoreHas(&cs, &aPend[95], &has)==SQLITE_OK && has==1);
  has = 1;
  check("slab_pending_absent",
        chunkStoreHas(&cs, &hMissing, &has)==SQLITE_OK && has==0);

  /* Rollback discards uncommitted tail while preserving committed active slab. */
  chunkStoreRollback(&cs);
  has = 1;
  check("slab_rb_clears_pending",
        cs.staging.nPending==0
        && cs.staging.pendingHT.nBuilt==0
        && cs.staging.nWriteBuf==cs.staging.nCommittedWriteBuf
        && chunkStoreHas(&cs, &aPend[95], &has)==SQLITE_OK && has==0);
  has = 0;
  check("slab_rb_keeps_committed",
        chunkStoreHas(&cs, &aCommit[79], &has)==SQLITE_OK && has==1);

  /* Borrowed active segment survives store close until released. */
  chunkStoreClose(&cs);
  check("slab_borrow_survives_close", pBorrow!=0 && pBorrow[0]==79);
  chunkStoreBorrowRelease(pSeg);
  check("slab_no_leak", sqlite3_memory_used()==memBefore);
}

static int gTailProbeMaxRead = 0;
static int gTailProbeReads = 0;
static i64 gTailProbeOff = 0;
static int gOverrideDevChar = 0;
static int gDevCharVal = 0;
static const sqlite3_io_methods *pTailOrigMethods = 0;

static int tailProbeRead(sqlite3_file *pFile, void *pBuf, int n, i64 off){
  if( off >= gTailProbeOff ){
    gTailProbeReads++;
    if( n > gTailProbeMaxRead ) gTailProbeMaxRead = n;
  }
  return pTailOrigMethods->xRead(pFile, pBuf, n, off);
}

static int tailProbeDevChar(sqlite3_file *pFile){
  if( gOverrideDevChar ) return gDevCharVal;
  return pTailOrigMethods->xDeviceCharacteristics(pFile);
}

static void testTailCacheSharedAndSlimProbe(void){
  const char *zPath = DOLTLITE_TEST_TMPDIR "/test_tail_cache_shared.db";
  sqlite3_vfs *pVfs = sqlite3_vfs_find(0);
  ChunkStore cs1, cs2, cs3;
  ProllyHash aHash[96], hExtra;
  u8 buf[128];
  u8 aTail[1 + CHUNK_MANIFEST_SIZE];
  WalState stamp;
  DoltliteFileIdent ident;
  sqlite3_int64 memBefore = sqlite3_memory_used();
  int i, rc, bAdopted = 0, bFound = 0, changed = 0;
  ChunkIndexEntry eOut;

  dlTestRemoveDb(zPath);
  memset(&cs1, 0, sizeof(cs1));
  memset(&cs2, 0, sizeof(cs2));
  memset(&cs3, 0, sizeof(cs3));

  /* 1. Create an uncheckpointed WAL store with 80 chunks (>=64 so both
  ** aBloom and aDir are built into CsSharedIndexBuf). */
  rc = chunkStoreOpen(&cs1, pVfs, zPath, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE);
  check("tc_open_1", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) return;
  for(i=0; i<80; i++){
    memset(buf, (u8)(i + 1), sizeof(buf));
    buf[0] = (u8)i;
    buf[1] = 0x55;
    rc = chunkStorePut(&cs1, buf, (int)sizeof(buf), &aHash[i]);
    if( rc!=SQLITE_OK ) break;
  }
  check("tc_seed_put", rc==SQLITE_OK);
  rc = chunkStoreCommit(&cs1);
  check("tc_seed_commit", rc==SQLITE_OK);
  chunkStoreClose(&cs1);

  /* Reopen cs1 (live peer), cs2, cs3 on the same inode. */
  check("tc_reopen_1", chunkStoreOpen(&cs1, pVfs, zPath, SQLITE_OPEN_READWRITE)==SQLITE_OK);
  check("tc_reopen_2", chunkStoreOpen(&cs2, pVfs, zPath, SQLITE_OPEN_READWRITE)==SQLITE_OK);
  check("tc_reopen_3", chunkStoreOpen(&cs3, pVfs, zPath, SQLITE_OPEN_READWRITE)==SQLITE_OK);

#if SQLITE_OS_UNIX && !defined(SQLITE_WASI) && !defined(__EMSCRIPTEN__)
  check("tc_ident", doltliteOsFileIdent(cs1.file.pFile, &ident)==SQLITE_OK
        && ident.bHasLivePeer);
  check("tc_non_lazy_has_80", cs1.index.lazy.active==0 && cs1.index.nIndex>=80);

  /* Build synthetic matching tail root bytes & stamp for csTailCachePublish/Adopt. */
  memset(aTail, 0, sizeof(aTail));
  aTail[0] = CS_WAL_TAG_ROOT;
  memcpy(aTail + 1 + CS_MANIFEST_REFS_HASH_OFF, cs1.refs.refsHash.data, PROLLY_HASH_SIZE);
  prollyHashCompute((const u8*)"synthetic-self-hash", 19,
                    (ProllyHash*)(aTail + 1 + CS_MANIFEST_SELF_HASH_OFF));
  stamp = cs1.wal;

  /* Warm up cs1's Bloom and prefix Dir before publishing so csSharedBufAlloc
  ** exercises both copy-existing-Bloom/Dir and build-from-scratch paths. */
  csTailCachePublish(&cs1, &ident, cs1.wal.iWalOffset, aTail);
  for(i=0; i<6; i++){
    csIndexLookup(&cs1, &aHash[i], &eOut, &bFound);
  }
  check("tc_cs1_aux_built", cs1.index.aBloom!=0 && cs1.index.aDir!=0);
  csTailCachePublish(&cs1, &ident, cs1.wal.iWalOffset, aTail);
  {
    i64 candOff = 0, candEnd = 0;
    check("tc_lookup_hit",
          csTailCacheLookupOffset(&cs2, &ident, &candOff, &candEnd)==1
          && candOff==cs1.wal.iWalOffset && candEnd==cs1.file.iFileSize);
  }
  check("tc_adopt_2",
        csTailCacheAdopt(&cs2, &ident, cs1.wal.iWalOffset, aTail, &stamp, &bAdopted)==SQLITE_OK
        && bAdopted==1);
  bAdopted = 0;
  check("tc_adopt_3",
        csTailCacheAdopt(&cs3, &ident, cs1.wal.iWalOffset, aTail, &stamp, &bAdopted)==SQLITE_OK
        && bAdopted==1);
  check("tc_zero_copy_shared_ptrs",
        cs2.index.aIndex!=0 && cs2.index.aIndex==cs3.index.aIndex
        && cs2.index.aBloom!=0 && cs2.index.aBloom==cs3.index.aBloom
        && cs2.index.aDir!=0 && cs2.index.aDir==cs3.index.aDir
        && cs2.index.lazy.active==0);

  /* Re-publishing an already-shared index reuses the exact same CsSharedIndexBuf. */
  csTailCachePublish(&cs2, &ident, cs1.wal.iWalOffset, aTail);
  check("tc_lookup_all_80",
        csIndexLookup(&cs2, &aHash[0], &eOut, &bFound)==SQLITE_OK && bFound==1
        && csIndexLookup(&cs3, &aHash[79], &eOut, &bFound)==SQLITE_OK && bFound==1);

  /* csIndexCacheFree while file is open detaches bloom/dir without freeing shared buf,
  ** and next lookup reattaches shared bloom/dir directly. */
  {
    u64 *pOrigBloom = cs2.index.aBloom;
    u32 *pOrigDir = cs2.index.aDir;
    csIndexCacheFree(&cs2);
    check("tc_cache_free_keeps_aIndex",
          cs2.index.aIndex==cs3.index.aIndex
          && cs2.index.aBloom==0 && cs2.index.aDir==0);
    bFound = 0;
    check("tc_reattach_shared_aux",
          csIndexLookup(&cs2, &aHash[40], &eOut, &bFound)==SQLITE_OK && bFound==1
          && cs2.index.aBloom==pOrigBloom);
    /* Warm up dir or trigger rebuild and confirm reattach. */
    for(i=0; i<6; i++){
      csIndexLookup(&cs2, &aHash[i], &eOut, &bFound);
    }
    check("tc_reattach_shared_dir", cs2.index.aDir==pOrigDir);
  }

  /* Small commit stays on recent fast path without mutating shared CsSharedIndexBuf;
  ** merging into aIndex detaches cs2 onto a fresh private copy while cs3 stays intact. */
  memset(buf, 0xaa, sizeof(buf));
  check("tc_cow_put", chunkStorePut(&cs2, buf, (int)sizeof(buf), &hExtra)==SQLITE_OK);
  check("tc_cow_commit", chunkStoreCommit(&cs2)==SQLITE_OK);
  {
    int hasExtra = 0;
    ChunkIndexEntry *aMerged = 0;
    int nMerged = 0;
    check("tc_cow_recent_keeps_shared",
          chunkStoreHas(&cs2, &hExtra, &hasExtra)==SQLITE_OK && hasExtra==1
          && csIndexLookup(&cs3, &aHash[79], &eOut, &bFound)==SQLITE_OK && bFound==1);
    check("tc_cow_merge_alloc", csMergeIndex(&cs2, &aMerged, &nMerged)==SQLITE_OK && aMerged!=0);
    /* Re-adopt shared buf on cs2 briefly to test csIndexReplaceMergedEntries
    ** detaching an attached shared aBloom & aDir directly. */
    {
      ChunkIndexEntry *aCopy2 = (ChunkIndexEntry*)sqlite3_malloc64((u64)nMerged * sizeof(ChunkIndexEntry));
      if( aCopy2 ){
        memcpy(aCopy2, aMerged, (size_t)nMerged * sizeof(ChunkIndexEntry));
        bAdopted = 0;
        csTailCacheAdopt(&cs2, &ident, cs1.wal.iWalOffset, aTail, &stamp, &bAdopted);
        csIndexReplaceMergedEntries(&cs2.index, aCopy2, nMerged);
      }
      sqlite3_free(aMerged);
    }
    check("tc_cow_private_detached",
          cs2.index.aIndex!=cs3.index.aIndex
          && csIndexLookup(&cs2, &aHash[0], &eOut, &bFound)==SQLITE_OK && bFound==1
          && csIndexLookup(&cs3, &aHash[79], &eOut, &bFound)==SQLITE_OK && bFound==1);
  }

  /* Evict cache slot while cs3 still holds its ref; cs3 must remain valid until
  ** csIndexReleaseShared detaches both shared aux pointers and drops its ref. */
  doltliteTailCacheEvictInode(ident.dev, ident.ino);
  bFound = 0;
  check("tc_survives_slot_evict",
        csIndexLookup(&cs3, &aHash[12], &eOut, &bFound)==SQLITE_OK && bFound==1);
  csIndexReleaseShared(&cs3.index);
  check("tc_release_shared_clears_all",
        cs3.index.aIndex==0 && cs3.index.nIndex==0
        && cs3.index.aBloom==0 && cs3.index.aDir==0);

  /* 2. Slim 64-byte zero-tail probe when PSOW is enabled, fallback when disabled. */
  {
    sqlite3_io_methods methods;
    i64 logicalEnd = cs2.file.iFileSize;
    u8 zZero[4096];
    memset(zZero, 0, sizeof(zZero));
    /* Zero-extend file past logicalEnd so physSize > iFileSize. */
    check("tc_extend_zero_tail",
          sqlite3OsWrite(cs2.file.pFile, zZero, (int)sizeof(zZero), logicalEnd)==SQLITE_OK);
    pTailOrigMethods = cs2.file.pFile->pMethods;
    methods = *pTailOrigMethods;
    methods.xRead = tailProbeRead;
    methods.xDeviceCharacteristics = tailProbeDevChar;
    cs2.file.pFile->pMethods = &methods;

    gTailProbeOff = logicalEnd;
    gTailProbeMaxRead = 0;
    gTailProbeReads = 0;
    gOverrideDevChar = 1;
    gDevCharVal = SQLITE_IOCAP_POWERSAFE_OVERWRITE;
    check("tc_slim_probe_unchanged",
          chunkStoreSnapshotUnchangedFast(&cs2)==1
          && gTailProbeReads==1 && gTailProbeMaxRead==64);

    /* Non-PSOW fallback probes past 64 bytes up to sector boundary. */
    gTailProbeMaxRead = 0;
    gTailProbeReads = 0;
    gDevCharVal = 0;
    check("tc_non_psow_full_probe",
          chunkStoreSnapshotUnchangedFast(&cs2)==1
          && gTailProbeReads>=1 && gTailProbeMaxRead>64);

    /* Restore PSOW and verify peer write at logicalEnd is detected immediately. */
    gDevCharVal = SQLITE_IOCAP_POWERSAFE_OVERWRITE;
    cs2.file.pFile->pMethods = pTailOrigMethods;
    gOverrideDevChar = 0;

    /* Peer cs1 refreshes and commits a new chunk into the zero tail. */
    check("tc_peer_refresh", chunkStoreRefreshIfChanged(&cs1, &changed)==SQLITE_OK);
    memset(buf, 0xbb, sizeof(buf));
    check("tc_peer_put", chunkStorePut(&cs1, buf, (int)sizeof(buf), &hExtra)==SQLITE_OK);
    check("tc_peer_commit", chunkStoreCommit(&cs1)==SQLITE_OK);

    cs2.file.pFile->pMethods = &methods;
    gOverrideDevChar = 1;
    gDevCharVal = SQLITE_IOCAP_POWERSAFE_OVERWRITE;
    gTailProbeMaxRead = 0;
    gTailProbeReads = 0;
    check("tc_slim_probe_detects_peer",
          chunkStoreSnapshotUnchangedFast(&cs2)==0
          && gTailProbeReads==1 && gTailProbeMaxRead==64);
    cs2.file.pFile->pMethods = pTailOrigMethods;
    gOverrideDevChar = 0;
  }
#endif

  chunkStoreClose(&cs3);
  chunkStoreClose(&cs2);
  chunkStoreClose(&cs1);
  dlTestRemoveDb(zPath);
  check("tc_shared_zero_leaks", sqlite3_memory_used()==memBefore);
}

int main(void){
  sqlite3_mem_methods methods;
  if( sqlite3_config(SQLITE_CONFIG_GETMALLOC, &allocator)!=SQLITE_OK ) return 1;
  methods = allocator;
  methods.xMalloc = testMalloc;
  methods.xRealloc = testRealloc;
  if( sqlite3_config(SQLITE_CONFIG_MALLOC, &methods)!=SQLITE_OK ) return 1;
  sqlite3_initialize();
  testFile();
  testMemory();
  testDeferredOpenGet();
  testStagingHTAndMemSlab();
  testTailCacheSharedAndSlimProbe();
  sqlite3_shutdown();
  return dlTestSummary();
}

#else
int main(void){ return 0; }
#endif
