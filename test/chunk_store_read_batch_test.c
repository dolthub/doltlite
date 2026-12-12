#ifdef DOLTLITE_PROLLY

#include "doltlite_remote.h"
#include "prolly_btree_int.h"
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

static int execSql(sqlite3 *db, const char *zSql){
  char *zErr = 0;
  int rc = sqlite3_exec(db, zSql, 0, 0, &zErr);
  if( zErr ){
    fprintf(stderr, "SQL error (%d): %s\n  %s\n", rc, zErr, zSql);
    sqlite3_free(zErr);
  }
  return rc;
}

static i64 queryI64(sqlite3 *db, const char *zSql){
  sqlite3_stmt *pStmt = 0;
  i64 v = -1;
  if( sqlite3_prepare_v2(db, zSql, -1, &pStmt, 0)==SQLITE_OK ){
    if( sqlite3_step(pStmt)==SQLITE_ROW ){
      v = sqlite3_column_int64(pStmt, 0);
    }
    sqlite3_finalize(pStmt);
  }
  return v;
}

/* Verify ChunkIndex defers Dir (16 lookups) and Bloom (16 misses) even when
** nIndex >= 1024, and resets cleanly on index replacement. */
static void testDeferredIndexDirAndBloom(void){
  const char *zPath = DOLTLITE_TEST_TMPDIR "/test_chunk_index_lazy_dir_bloom.db";
  ChunkStore cs;
  ProllyHash *aHash = 0;
  ProllyHash hExtra;
  u8 buf[64];
  ChunkIndexEntry e;
  int nChunks = 1100;
  int i, found, rc;

  dlTestRemoveDb(zPath);
  aHash = (ProllyHash*)sqlite3_malloc((int)((size_t)nChunks * sizeof(ProllyHash)));
  check("lazy_idx_alloc_hashes", aHash!=0);
  if( !aHash ) return;

  rc = chunkStoreOpen(&cs, sqlite3_vfs_find(0), zPath,
                      SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE);
  check("lazy_idx_open_create", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ){ sqlite3_free(aHash); return; }

  for(i=0; i<nChunks; i++){
    memset(buf, (u8)(i & 0xff), sizeof(buf));
    memcpy(buf, &i, sizeof(i));
    rc = chunkStorePut(&cs, buf, (int)sizeof(buf), &aHash[i]);
    if( rc!=SQLITE_OK ) break;
  }
  check("lazy_idx_put_all", rc==SQLITE_OK);
  check("lazy_idx_commit", chunkStoreCommit(&cs)==SQLITE_OK);
  chunkStoreClose(&cs);

  rc = chunkStoreOpen(&cs, sqlite3_vfs_find(0), zPath, SQLITE_OPEN_READWRITE);
  check("lazy_idx_reopen", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ){ sqlite3_free(aHash); return; }
  check("lazy_idx_loaded_clean",
        cs.index.nIndex>=1024 && cs.index.aDir==0 && cs.index.aBloom==0
        && cs.index.nDirLookups==0 && cs.index.nBloomMisses==0);

  /* First 15 hits must use binary search without allocating Dir or Bloom. */
  for(i=0; i<15; i++){
    found = 0;
    rc = csIndexLookup(&cs, &aHash[i * 50], &e, &found);
    if( rc!=SQLITE_OK || !found ) break;
  }
  check("lazy_idx_15_hits_deferred",
        i==15 && cs.index.aDir==0 && cs.index.nDirLookups==15
        && cs.index.aBloom==0 && cs.index.nBloomMisses==0);

  /* 16th lookup triggers Dir build; hits still do not build Bloom. */
  found = 0;
  rc = csIndexLookup(&cs, &aHash[15 * 50], &e, &found);
  check("lazy_idx_16th_builds_dir",
        rc==SQLITE_OK && found && cs.index.aDir!=0
        && cs.index.pDirFor==cs.index.aIndex
        && cs.index.nDirFor==cs.index.nIndex
        && cs.index.aBloom==0 && cs.index.nBloomMisses==0);

  /* Lookups via Dir still find hits accurately. */
  for(i=0; i<16; i++){
    found = 0;
    rc = csIndexLookup(&cs, &aHash[nChunks - 1 - i], &e, &found);
    if( rc!=SQLITE_OK || !found ) break;
  }
  check("lazy_idx_dir_hits_ok", i==16 && cs.index.aBloom==0);

  /* First 15 misses must NOT build Bloom yet. */
  for(i=0; i<15; i++){
    ProllyHash hMiss;
    int tag = 0x70000000 + i;
    prollyHashCompute(&tag, sizeof(tag), &hMiss);
    found = 1;
    rc = csIndexLookup(&cs, &hMiss, &e, &found);
    if( rc!=SQLITE_OK || found ) break;
  }
  check("lazy_idx_15_misses_deferred",
        i==15 && cs.index.aBloom==0 && cs.index.nBloomMisses==15);

  /* 16th miss reaches threshold; next lookup builds Bloom. */
  {
    ProllyHash hMiss16, hMiss17;
    int t16 = 0x70000100, t17 = 0x70000101;
    prollyHashCompute(&t16, sizeof(t16), &hMiss16);
    prollyHashCompute(&t17, sizeof(t17), &hMiss17);
    found = 1;
    rc = csIndexLookup(&cs, &hMiss16, &e, &found);
    check("lazy_idx_16th_miss_threshold",
          rc==SQLITE_OK && !found && cs.index.nBloomMisses==16);
    found = 1;
    rc = csIndexLookup(&cs, &hMiss17, &e, &found);
    check("lazy_idx_17th_builds_bloom",
          rc==SQLITE_OK && !found && cs.index.aBloom!=0
          && cs.index.pBloomFor==cs.index.aIndex
          && cs.index.nBloomFor==cs.index.nIndex);
  }

  /* Hits still work with both Bloom and Dir active. */
  found = 0;
  rc = csIndexLookup(&cs, &aHash[0], &e, &found);
  check("lazy_idx_bloom_and_dir_hit", rc==SQLITE_OK && found);

  /* Merging > 32 new chunks forces csMergeIndex + chunkIndexReplaceEntries,
  ** invalidating Dir and resetting warmup counter. */
  for(i=0; i<40; i++){
    memset(buf, (u8)(0x80 + i), sizeof(buf));
    memcpy(buf, &i, sizeof(i));
    rc = chunkStorePut(&cs, buf, (int)sizeof(buf), &hExtra);
    if( rc!=SQLITE_OK ) break;
  }
  check("lazy_idx_put_extra", rc==SQLITE_OK);
  check("lazy_idx_commit_extra", chunkStoreCommit(&cs)==SQLITE_OK);
  check("lazy_idx_dir_reset_on_replace",
        cs.index.pDirFor==0 && cs.index.nDirLookups==0);
  found = 0;
  rc = csIndexLookup(&cs, &hExtra, &e, &found);
  check("lazy_idx_extra_found_after_merge", rc==SQLITE_OK && found);

  chunkStoreClose(&cs);
  sqlite3_free(aHash);
  dlTestRemoveDb(zPath);
}

/* Verify bHasPendingSeq O(1) fast path + dirty clear and BtreeSharedSeqCache
** hit/invalidation across commits, rollbacks, savepoints, renames, branches. */
static void testPendingSeqAndSharedSeqCache(void){
  const char *zPath = DOLTLITE_TEST_TMPDIR "/test_pending_seq_cache.db";
  sqlite3 *db = 0;
  Btree *pBt;
  int rc;

  dlTestRemoveDb(zPath);
  rc = sqlite3_open_v2(zPath, &db,
      SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_URI, 0);
  check("seq_open", rc==SQLITE_OK && db!=0);
  if( rc!=SQLITE_OK || !db ) return;
  pBt = db->aDb[0].pBt;

  /* Clean btree fast path: ClearPendingSequence & FlushPendingSequences. */
  check("seq_clean_initial", pBt->bHasPendingSeq==0);
  doltliteBtreeClearPendingSequence(pBt, 0);
  check("seq_clean_flush", doltliteBtreeFlushPendingSequences(pBt)==SQLITE_OK);

  check("seq_create_tables",
        execSql(db,
          "CREATE TABLE t1(a INT, b TEXT);"
          "CREATE TABLE t2(a INT, b TEXT);"
          "CREATE TABLE t3(a INT, b TEXT);"
          "INSERT INTO t1 VALUES(1,'a'),(2,'b');"
          "INSERT INTO t2 VALUES(10,'x');")==SQLITE_OK);
  check("seq_after_commit_cleared", pBt->bHasPendingSeq==0);

  /* Repeated inserts into t1 populate & hit BtreeSharedSeqCache. */
  check("seq_cache_populate_and_hit",
        execSql(db,
          "BEGIN;"
          "INSERT INTO t1 VALUES(3,'c');"
          "INSERT INTO t1 VALUES(4,'d');"
          "INSERT INTO t1 VALUES(5,'e');"
          "COMMIT;")==SQLITE_OK);
  check("seq_t1_max_rowid", queryI64(db, "SELECT max(rowid) FROM t1")==5);

  /* Bulk REPLACE INTO ... SELECT hits cache repeatedly on a single cursor. */
  check("seq_bulk_replace_begin",
        execSql(db, "BEGIN; REPLACE INTO t3 SELECT a, b FROM t1;")==SQLITE_OK);
  check("seq_t3_cache_populated", pBt->sharedSeqCache.iTable!=0);
  check("seq_bulk_replace_commit", execSql(db, "COMMIT;")==SQLITE_OK);
  check("seq_t3_cache_invalidated_on_commit", pBt->sharedSeqCache.iTable==0);
  check("seq_t3_max_rowid", queryI64(db, "SELECT max(rowid) FROM t3")==5);

  /* Delete all rows from t1: shared high-water must prevent rowid reuse. */
  check("seq_delete_t1", execSql(db, "DELETE FROM t1;")==SQLITE_OK);
  check("seq_after_delete_no_reuse",
        execSql(db, "INSERT INTO t1 VALUES(6,'f');")==SQLITE_OK);
  check("seq_t1_rowid_gt_5", queryI64(db, "SELECT rowid FROM t1")==6);

  /* Named ClearPendingSequence clears one table while keeping another pending. */
  check("seq_begin_two",
        execSql(db,
          "BEGIN;"
          "INSERT INTO t1 VALUES(7,'g');"
          "INSERT INTO t2 VALUES(20,'y');")==SQLITE_OK);
  check("seq_pending_flag_set", pBt->bHasPendingSeq==1);
  doltliteBtreeClearPendingSequence(pBt, "t1");
  check("seq_partial_clear_keeps_flag", pBt->bHasPendingSeq==1);
  doltliteBtreeClearPendingSequence(pBt, "t2");
  check("seq_full_clear_resets_flag", pBt->bHasPendingSeq==0);
  check("seq_rollback_two", execSql(db, "ROLLBACK;")==SQLITE_OK);

  /* Savepoint rollback invalidates sequence cache and restores high-water. */
  check("seq_savepoint_rb",
        execSql(db,
          "BEGIN;"
          "SAVEPOINT sp1;"
          "INSERT INTO t1 VALUES(8,'h'),(9,'i');"
          "ROLLBACK TO sp1;"
          "RELEASE sp1;"
          "COMMIT;")==SQLITE_OK);
  check("seq_after_sp_rb_insert",
        execSql(db, "INSERT INTO t1 VALUES(10,'j');")==SQLITE_OK);
  check("seq_t1_rowid_after_sp_rb", queryI64(db, "SELECT max(rowid) FROM t1")==7);

  /* ALTER TABLE RENAME invalidates cache via schema cookie & flush. */
  check("seq_rename",
        execSql(db, "ALTER TABLE t1 RENAME TO t1_ren;")==SQLITE_OK);
  check("seq_after_rename_insert",
        execSql(db, "INSERT INTO t1_ren VALUES(11,'k');")==SQLITE_OK);
  check("seq_t1_ren_rowid", queryI64(db, "SELECT max(rowid) FROM t1_ren")==8);

  /* Branch switch invalidates cache and preserves shared sequence across branches. */
  check("seq_dolt_commit",
        execSql(db, "SELECT dolt_commit('-Am', 'base');")==SQLITE_OK);
  check("seq_dolt_checkout_b",
        execSql(db, "SELECT dolt_checkout('-b', 'feat');")==SQLITE_OK);
  check("seq_feat_insert",
        execSql(db, "INSERT INTO t1_ren VALUES(12,'l');")==SQLITE_OK);
  check("seq_feat_rowid", queryI64(db, "SELECT max(rowid) FROM t1_ren")==9);
  check("seq_checkout_main",
        execSql(db, "SELECT dolt_checkout('main');")==SQLITE_OK);
  check("seq_main_insert_after_feat",
        execSql(db, "INSERT INTO t1_ren VALUES(13,'m');")==SQLITE_OK);
  check("seq_main_rowid_advances", queryI64(db, "SELECT max(rowid) FROM t1_ren")==10);

  /* Temp table & sqlite_stat1 exercise the -2 / non-tracked sequence cache path. */
  check("seq_temp_and_analyze",
        execSql(db,
          "CREATE TEMP TABLE tmp_seq(x INT);"
          "INSERT INTO tmp_seq VALUES(1),(2);"
          "ANALYZE;"
          "INSERT INTO sqlite_stat1 VALUES('t1_ren', NULL, '10');")==SQLITE_OK);

  /* Trigger interleaving two tables on one cursor hits cachedTabValid on cache miss. */
  check("seq_trigger_interleave",
        execSql(db,
          "CREATE TABLE t_uk(id INT UNIQUE, v TEXT);"
          "INSERT INTO t_uk VALUES(1,'a');"
          "CREATE TRIGGER tr_uk_ins AFTER INSERT ON t_uk BEGIN "
          "  INSERT INTO t2 VALUES(NEW.id + 100, NEW.v); "
          "END;"
          "BEGIN;"
          "REPLACE INTO t_uk VALUES(1,'b'),(2,'c');"
          "COMMIT;"
          "DROP TRIGGER tr_uk_ins;")==SQLITE_OK);

  /* Attached sibling branch exercises the multi-db shared sequence scan. */
  {
    char *zAttach = sqlite3_mprintf("ATTACH '%s/feat' AS aux;", zPath);
    check("seq_attach_uri", zAttach!=0 && execSql(db, zAttach)==SQLITE_OK);
    sqlite3_free(zAttach);
    check("seq_attach_cross_branch_insert",
          execSql(db,
            "BEGIN;"
            "INSERT INTO aux.t1_ren VALUES(14,'n');"
            "INSERT INTO main.t1_ren VALUES(15,'o');"
            "COMMIT;")==SQLITE_OK);
    check("seq_attach_rowid_monotonic",
          queryI64(db, "SELECT max(rowid) FROM main.t1_ren")
          > queryI64(db, "SELECT max(rowid) FROM aux.t1_ren"));
    check("seq_detach_aux", execSql(db, "DETACH aux;")==SQLITE_OK);
  }

  sqlite3_close(db);
  dlTestRemoveDb(zPath);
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
  testDeferredIndexDirAndBloom();
  testPendingSeqAndSharedSeqCache();
  sqlite3_shutdown();
  return dlTestSummary();
}

#else
int main(void){ return 0; }
#endif
