#ifdef DOLTLITE_PROLLY

#include "sqlite3.h"
#include "chunk_store.h"
#include "chunk_store_int.h"
#include "chunk_index.h"
#include "chunk_refs.h"
#include "doltlite_internal.h"
#include "lib/test_tmpdir.h"
#include <stdio.h>
#include <string.h>
#include <stdlib.h>
#ifndef _WIN32
# include <unistd.h>
#endif

static int nPass = 0;
static int nFail = 0;

static void check(const char *name, int cond){
  if( cond ){
    nPass++;
  }else{
    nFail++;
    fprintf(stderr, "FAIL: %s\n", name);
  }
}

static sqlite3_mem_methods gReal;
static int gFailReallocAtLeast;
static int gFailMallocCountdown;

static void *wrapMalloc(int n){
  if( gFailMallocCountdown>0 && --gFailMallocCountdown==0 ) return 0;
  return gReal.xMalloc(n);
}
static void wrapFree(void *p){ if( p ) gReal.xFree(p); }
static void *wrapRealloc(void *p, int n){
  if( gFailReallocAtLeast>0 && n>=gFailReallocAtLeast ) return 0;
  return gReal.xRealloc(p, n);
}
static int wrapSize(void *p){ return gReal.xSize(p); }
static int wrapRoundup(int n){ return gReal.xRoundup(n); }
static int wrapInit(void *p){ return gReal.xInit ? gReal.xInit(p) : SQLITE_OK; }
static void wrapShutdown(void *p){ if( gReal.xShutdown ) gReal.xShutdown(p); }

static sqlite3_mem_methods gWrap = {
  wrapMalloc, wrapFree, wrapRealloc, wrapSize, wrapRoundup,
  wrapInit, wrapShutdown, 0
};

static int putI(ChunkStore *cs, int i, ProllyHash *pHash){
  u8 a[4];
  a[0] = (u8)i; a[1] = (u8)(i>>8); a[2] = (u8)(i>>16); a[3] = (u8)(i>>24);
  return chunkStorePut(cs, a, 4, pHash);
}

static void testNegativePut(void){
  ChunkStore cs;
  ProllyHash h;
  int has = 0;
  u8 body = 1;
  int rc;

  memset(&cs, 0, sizeof(cs));
  rc = chunkStoreOpen(&cs, 0, ":memory:", SQLITE_OPEN_CREATE);
  check("neg_open", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) return;

  rc = chunkStorePut(&cs, &body, -1, &h);
  check("neg_put_toobig", rc==SQLITE_TOOBIG);

  rc = chunkStorePut(&cs, 0, -100, 0);
  check("neg_put_null_toobig", rc==SQLITE_TOOBIG);

  rc = chunkStoreHas(&cs, &h, &has);
  check("neg_has_ok", rc==SQLITE_OK);
  check("neg_not_inserted", has==0);

  rc = chunkStorePut(&cs, &body, 1, &h);
  check("pos_put_ok", rc==SQLITE_OK);
  rc = chunkStoreHas(&cs, &h, &has);
  check("pos_has", rc==SQLITE_OK && has==1);

  rc = chunkStorePut(&cs, (const u8*)"", 0, &h);
  check("empty_put_ok", rc==SQLITE_OK);

  chunkStoreClose(&cs);
}

static void testPendingHtNomemKeepsHits(void){
  ChunkStore cs;
  ProllyHash first;
  ProllyHash extra;
  int has = 0;
  int i;
  int rc;

  memset(&cs, 0, sizeof(cs));
  rc = chunkStoreOpen(&cs, 0, ":memory:", SQLITE_OPEN_CREATE);
  check("ht_open", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) return;

  /* Init HT is 4096 buckets, max load 4: grow on the 16385th pending entry.
  ** Put that many so the next lookup reallocs the table and the next-index
  ** array (the latter is the larger realloc). */
  for(i=0; i<16385; i++){
    rc = putI(&cs, i, i==0 ? &first : 0);
    if( rc!=SQLITE_OK ){
      check("ht_warmup_put", 0);
      chunkStoreClose(&cs);
      return;
    }
  }
  check("ht_warmup_put", 1);

  gFailReallocAtLeast = 100000;
  rc = putI(&cs, 200000, &extra);
  gFailReallocAtLeast = 0;
  check("ht_grow_nomem", rc==SQLITE_NOMEM);

  rc = chunkStoreHas(&cs, &first, &has);
  check("ht_first_has_rc", rc==SQLITE_OK);
  check("ht_first_still_present", has==1);

  rc = putI(&cs, 200001, &extra);
  check("ht_put_after_nomem", rc==SQLITE_OK);
  rc = chunkStoreHas(&cs, &extra, &has);
  check("ht_new_present", rc==SQLITE_OK && has==1);
  rc = chunkStoreHas(&cs, &first, &has);
  check("ht_first_after_recover", rc==SQLITE_OK && has==1);

  chunkStoreClose(&cs);
}

static void testMemoryCopies(void){
  ChunkStore cs;
  ProllyHash hash;
  ProllyHash sparse;
  u8 data[4096];
  u8 *pRead = 0;
  int nRead = 0;
  int nPhys = 0;
  int rc;
  int i;
  int has = 0;

  rc = chunkStoreOpen(&cs, 0, ":memory:", SQLITE_OPEN_CREATE);
  check("copies_open", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) return;
  memset(data, 0x5a, sizeof(data));
  rc = chunkStorePut(&cs, data, sizeof(data), &hash);
  check("copies_put", rc==SQLITE_OK);
  memset(data, 0, sizeof(data));
  for(i=0; i<4; i++){
    if( i==2 ){
      rc = chunkStoreCommit(&cs);
      check("copies_commit", rc==SQLITE_OK);
    }
    rc = chunkStoreGet(&cs, &hash, &pRead, &nRead);
    check("copies_get", rc==SQLITE_OK && nRead==sizeof(data));
    if( rc==SQLITE_OK && nRead==sizeof(data) ){
      memset(data, 0x5a, sizeof(data));
      check("copies_unchanged", memcmp(pRead, data, sizeof(data))==0);
      memset(pRead, 0, nRead);
    }
    sqlite3_free(pRead);
  }
  rc = chunkStorePutSparse(&cs, (const u8*)"abc", 3, 4093, &sparse);
  check("copies_sparse_put", rc==SQLITE_OK);
  rc = chunkStoreGetSparse(&cs, &sparse, &pRead, &nRead, &nPhys);
  check("copies_sparse_get", rc==SQLITE_OK && nRead==4096
        && nPhys==4096);
  if( rc==SQLITE_OK && nPhys==4096 ){
    memset(data, 0, sizeof(data));
    memcpy(data, "abc", 3);
    check("copies_sparse_content", memcmp(pRead, data, sizeof(data))==0);
  }
  sqlite3_free(pRead);
  chunkStoreRollback(&cs);
  rc = chunkStoreHas(&cs, &sparse, &has);
  check("copies_rollback_pending", rc==SQLITE_OK && !has);
  rc = chunkStoreGet(&cs, &hash, &pRead, &nRead);
  check("copies_rollback_committed", rc==SQLITE_OK && nRead==sizeof(data));
  if( rc==SQLITE_OK && nRead==sizeof(data) ){
    memset(data, 0x5a, sizeof(data));
    check("copies_rollback_content", memcmp(pRead, data, sizeof(data))==0);
  }
  sqlite3_free(pRead);
  chunkStoreClose(&cs);
}

static void testCheckedPut(void){
  ChunkStore cs;
  ProllyHash hash, wrong, other;
  u8 data[4096];
  u8 *pRead = 0;
  int nRead = 0;
  int has = 0;
  int rc;

  rc = chunkStoreOpen(&cs, 0, ":memory:", SQLITE_OPEN_CREATE);
  check("checked_open", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) return;
  memset(data, 0x5a, sizeof(data));
  prollyHashCompute(data, sizeof(data), &hash);
  wrong = hash;
  wrong.data[0] ^= 1;
  rc = chunkStorePutChecked(&cs, &wrong, data, sizeof(data));
  check("checked_mismatch", rc==SQLITE_CORRUPT);
  check("checked_mismatch_not_staged", cs.staging.nPending==0
        && cs.staging.nWriteBuf==0);
  check("checked_mismatch_not_present",
        chunkStoreHas(&cs, &hash, &has)==SQLITE_OK && !has);
  rc = chunkStorePutChecked(&cs, &hash, data, sizeof(data));
  check("checked_put", rc==SQLITE_OK);
  rc = chunkStorePutChecked(&cs, &hash, data, sizeof(data));
  check("checked_duplicate", rc==SQLITE_OK && cs.staging.nPending==1);
  data[0] ^= 1;
  rc = chunkStorePutChecked(&cs, &hash, data, sizeof(data));
  check("checked_existing_hash_still_verified", rc==SQLITE_CORRUPT
        && cs.staging.nPending==1);
  data[0] ^= 1;
  rc = chunkStoreGet(&cs, &hash, &pRead, &nRead);
  check("checked_original_preserved", rc==SQLITE_OK && nRead==sizeof(data)
        && memcmp(pRead, data, sizeof(data))==0);
  sqlite3_free(pRead);
  rc = chunkStorePutChecked(&cs, &hash, 0, -1);
  check("checked_negative_size", rc==SQLITE_TOOBIG);
  rc = chunkStorePutChecked(&cs, 0, data, sizeof(data));
  check("checked_missing_hash", rc==SQLITE_MISUSE);
  check("checked_commit", chunkStoreCommit(&cs)==SQLITE_OK);
  data[0] ^= 1;
  prollyHashCompute(data, sizeof(data), &other);
  check("checked_second_put",
        chunkStorePutChecked(&cs, &other, data, sizeof(data))==SQLITE_OK);
  chunkStoreRollback(&cs);
  check("checked_rollback_pending",
        chunkStoreHas(&cs, &other, &has)==SQLITE_OK && !has);
  check("checked_rollback_committed",
        chunkStoreHas(&cs, &hash, &has)==SQLITE_OK && has);
  chunkStoreClose(&cs);
}

static void testPendingHtResetAfterSweep(void){
  ChunkStore cs;
  ProllyHash oldHashes[32];
  ProllyHash newHashes[24];
  u8 *pRead = 0;
  int nRead = 0;
  int has = 0;
  int i;
  int rc;

  memset(&cs, 0, sizeof(cs));
  rc = chunkStoreOpen(&cs, 0, ":memory:", SQLITE_OPEN_CREATE);
  check("sweep_ht_open", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) return;

  for(i=0; i<32; i++){
    rc = putI(&cs, 1000 + i, &oldHashes[i]);
    if( rc!=SQLITE_OK ){
      check("sweep_ht_pre_put", 0);
      chunkStoreClose(&cs);
      return;
    }
  }
  rc = chunkStoreHas(&cs, &oldHashes[0], &has);
  check("sweep_ht_pre_has", rc==SQLITE_OK && has==1);
  check("sweep_ht_pre_built", cs.staging.aPendingHT!=0
        && cs.staging.nPendingHTBuilt==32);

  chunkStagingResetAfterSweep(&cs.staging);
  check("sweep_ht_cleared", cs.staging.aPendingHT==0
        && cs.staging.aPendingHTNext==0
        && cs.staging.nPendingHTBuilt==0
        && cs.staging.nPendingHTSize==0
        && cs.staging.nPendingHTNextAlloc==0);

  for(i=0; i<24; i++){
    rc = putI(&cs, 2000 + i, &newHashes[i]);
    if( rc!=SQLITE_OK ){
      check("sweep_ht_post_put", 0);
      chunkStoreClose(&cs);
      return;
    }
  }

  for(i=0; i<24; i++){
    u8 expect[4];
    int v = 2000 + i;
    expect[0] = (u8)v; expect[1] = (u8)(v>>8);
    expect[2] = (u8)(v>>16); expect[3] = (u8)(v>>24);
    rc = chunkStoreHas(&cs, &newHashes[i], &has);
    if( rc!=SQLITE_OK || has!=1 ){
      check("sweep_ht_post_has", 0);
      break;
    }
    pRead = 0;
    nRead = 0;
    rc = chunkStoreGet(&cs, &newHashes[i], &pRead, &nRead);
    if( rc!=SQLITE_OK || nRead!=4 || memcmp(pRead, expect, 4)!=0 ){
      sqlite3_free(pRead);
      check("sweep_ht_post_get", 0);
      break;
    }
    sqlite3_free(pRead);
  }
  if( i==24 ){
    check("sweep_ht_post_has", 1);
    check("sweep_ht_post_get", 1);
  }

  for(i=0; i<32; i++){
    rc = chunkStoreHas(&cs, &oldHashes[i], &has);
    if( rc!=SQLITE_OK || has!=0 ){
      check("sweep_ht_old_absent", 0);
      break;
    }
  }
  if( i==32 ){
    check("sweep_ht_old_absent", 1);
  }

  rc = putI(&cs, 1000 + 28, &oldHashes[28]);
  check("sweep_ht_restage_old_put", rc==SQLITE_OK);
  pRead = 0;
  nRead = 0;
  rc = chunkStoreGet(&cs, &oldHashes[28], &pRead, &nRead);
  check("sweep_ht_restage_old_get", rc==SQLITE_OK && nRead==4);
  sqlite3_free(pRead);

  chunkStoreClose(&cs);
}

static void testZeroByteChunkGet(void){
  const char *zPath = DOLTLITE_TEST_TMPDIR "/test_zero_byte_chunk_get.db";
  char zLock[512];
  ChunkStore memCs;
  ChunkStore *cs;
  sqlite3 *db = 0;
  ProllyHash hEmpty, hPut, hNonEmpty;
  ProllyHash aBatch[2];
  u8 *apData[2] = {0, 0};
  int anData[2] = {-1, -1};
  u8 *pRead = 0;
  const u8 *pBorrow = 0;
  void *pSeg = 0;
  int nRead = -1;
  int nPhys = -1;
  int nBorrow = -1;
  int nBatchRead = 0;
  int rc;

  prollyHashCompute((const u8*)"", 0, &hEmpty);

  /* :memory: store (pending, committed, borrow, sparse, PutHashed) */
  memset(&memCs, 0, sizeof(memCs));
  rc = chunkStoreOpen(&memCs, 0, ":memory:", SQLITE_OPEN_CREATE);
  check("zero_mem_open", rc==SQLITE_OK);
  if( rc==SQLITE_OK ){
    rc = chunkStorePut(&memCs, (const u8*)"", 0, &hPut);
    check("zero_mem_put", rc==SQLITE_OK && prollyHashCompare(&hPut, &hEmpty)==0);
    pRead = 0; nRead = -1;
    rc = chunkStoreGet(&memCs, &hPut, &pRead, &nRead);
    check("zero_mem_pending_get", rc==SQLITE_OK && pRead!=0 && nRead==0);
    sqlite3_free(pRead);

    chunkStoreRollback(&memCs);
    rc = chunkStorePutHashed(&memCs, 0, 0, &hEmpty);
    check("zero_mem_put_hashed", rc==SQLITE_OK);
    pRead = 0; nRead = -1;
    rc = chunkStoreGet(&memCs, &hEmpty, &pRead, &nRead);
    check("zero_mem_put_hashed_get", rc==SQLITE_OK && pRead!=0 && nRead==0);
    sqlite3_free(pRead);

    rc = chunkStoreCommit(&memCs);
    check("zero_mem_commit", rc==SQLITE_OK);

    pRead = 0; nRead = -1;
    rc = chunkStoreGet(&memCs, &hEmpty, &pRead, &nRead);
    check("zero_mem_committed_get", rc==SQLITE_OK && pRead!=0 && nRead==0);
    sqlite3_free(pRead);

    pRead = 0; nRead = -1; nPhys = -1;
    rc = chunkStoreGetSparse(&memCs, &hEmpty, &pRead, &nRead, &nPhys);
    check("zero_mem_committed_sparse",
          rc==SQLITE_OK && pRead!=0 && nRead==0 && nPhys==0);
    sqlite3_free(pRead);

    pBorrow = 0; nBorrow = -1; pSeg = 0;
    rc = chunkStoreBorrow(&memCs, &hEmpty, &pBorrow, &nBorrow, &pSeg);
    check("zero_mem_borrow",
          rc==SQLITE_OK && pBorrow!=0 && nBorrow==0 && pSeg!=0);
    if( pSeg ) chunkStoreBorrowRelease(pSeg);

    chunkStoreClose(&memCs);
  }

  /* Disk store (pending, committed/recent, reopened, readBatch) */
  remove(zPath);
  snprintf(zLock, sizeof(zLock), "%s-lock", zPath);
  remove(zLock);

  rc = sqlite3_open(zPath, &db);
  check("zero_disk_open", rc==SQLITE_OK && db!=0);
  if( rc!=SQLITE_OK || !db ){
    sqlite3_close(db);
    return;
  }
  cs = doltliteGetChunkStore(db);
  check("zero_disk_cs", cs!=0);
  if( cs ){
    rc = chunkStorePut(cs, (const u8*)"", 0, &hPut);
    check("zero_disk_put", rc==SQLITE_OK && prollyHashCompare(&hPut, &hEmpty)==0);
    pRead = 0; nRead = -1;
    rc = chunkStoreGet(cs, &hPut, &pRead, &nRead);
    check("zero_disk_pending_get", rc==SQLITE_OK && pRead!=0 && nRead==0);
    sqlite3_free(pRead);

    rc = chunkStorePut(cs, (const u8*)"abc", 3, &hNonEmpty);
    check("zero_disk_put_nonempty", rc==SQLITE_OK);

    rc = chunkStoreCommit(cs);
    check("zero_disk_commit", rc==SQLITE_OK);

    pRead = 0; nRead = -1;
    rc = chunkStoreGet(cs, &hPut, &pRead, &nRead);
    check("zero_disk_recent_get", rc==SQLITE_OK && pRead!=0 && nRead==0);
    sqlite3_free(pRead);
  }
  sqlite3_close(db);
  db = 0;

  rc = sqlite3_open(zPath, &db);
  check("zero_disk_reopen", rc==SQLITE_OK && db!=0);
  if( rc==SQLITE_OK && db ){
    cs = doltliteGetChunkStore(db);
    check("zero_disk_reopen_cs", cs!=0);
    if( cs ){
      pRead = 0; nRead = -1;
      rc = chunkStoreGet(cs, &hEmpty, &pRead, &nRead);
      check("zero_disk_reopen_get", rc==SQLITE_OK && pRead!=0 && nRead==0);
      sqlite3_free(pRead);

      aBatch[0] = hNonEmpty;
      aBatch[1] = hEmpty;
      rc = chunkStoreReadBatch(cs, aBatch, 2, apData, anData, &nBatchRead);
      check("zero_disk_batch_get",
            rc==SQLITE_OK && nBatchRead==2
            && apData[0]!=0 && anData[0]==3 && memcmp(apData[0], "abc", 3)==0
            && apData[1]!=0 && anData[1]==0);
      sqlite3_free(apData[0]);
      sqlite3_free(apData[1]);
    }
  }
  sqlite3_close(db);
  remove(zPath);
  remove(zLock);
}

static ProllyHash makeOrderedHash(int v){
  ProllyHash h;
  memset(&h, 0, sizeof(h));
  h.data[0] = (u8)((v >> 8) & 0xff);
  h.data[1] = (u8)(v & 0xff);
  return h;
}

static void testMergeIndexDedupPending(void){
  ChunkStore cs;
  ChunkIndexEntry aIndex[2];
  ChunkIndexEntry aSmallPend[6];
  ChunkIndexEntry aLargePend[44];
  ChunkIndexEntry *aMerged = 0;
  int nMerged = 0;
  int rc;
  int i;

  memset(&cs, 0, sizeof(cs));
  aIndex[0].hash = makeOrderedHash(10); aIndex[0].offset = 100; aIndex[0].size = 10;
  aIndex[1].hash = makeOrderedHash(30); aIndex[1].offset = 300; aIndex[1].size = 10;
  cs.index.aIndex = aIndex;
  cs.index.nIndex = 2;

  aSmallPend[0].hash = makeOrderedHash(20); aSmallPend[0].offset = 200; aSmallPend[0].size = 11;
  aSmallPend[1].hash = makeOrderedHash(20); aSmallPend[1].offset = 500; aSmallPend[1].size = 12;
  aSmallPend[2].hash = makeOrderedHash(20); aSmallPend[2].offset = 350; aSmallPend[2].size = 13;
  aSmallPend[3].hash = makeOrderedHash(10); aSmallPend[3].offset = 150; aSmallPend[3].size = 14;
  aSmallPend[4].hash = makeOrderedHash(10); aSmallPend[4].offset = 600; aSmallPend[4].size = 15;
  aSmallPend[5].hash = makeOrderedHash(40); aSmallPend[5].offset = 400; aSmallPend[5].size = 16;
  cs.staging.aPending = aSmallPend;
  cs.staging.nPending = 6;

  rc = csMergeIndex(&cs, &aMerged, &nMerged);
  check("merge_dedup_small_rc", rc==SQLITE_OK);
  check("merge_dedup_small_count", nMerged==4);
  if( rc==SQLITE_OK && nMerged==4 ){
    check("merge_dedup_small_h0", prollyHashCompare(&aMerged[0].hash, &aIndex[0].hash)==0
          && aMerged[0].offset==600);
    check("merge_dedup_small_h1", aMerged[1].hash.data[1]==20 && aMerged[1].offset==500);
    check("merge_dedup_small_h2", prollyHashCompare(&aMerged[2].hash, &aIndex[1].hash)==0
          && aMerged[2].offset==300);
    check("merge_dedup_small_h3", aMerged[3].hash.data[1]==40 && aMerged[3].offset==400);
  }
  sqlite3_free(aMerged);
  aMerged = 0;

  for(i=0; i<40; i++){
    aLargePend[i].hash = makeOrderedHash(100 + i);
    aLargePend[i].offset = 1000 + i;
    aLargePend[i].size = 8;
  }
  aLargePend[40].hash = makeOrderedHash(105); aLargePend[40].offset = 9005; aLargePend[40].size = 8;
  aLargePend[41].hash = makeOrderedHash(105); aLargePend[41].offset = 2005; aLargePend[41].size = 8;
  aLargePend[42].hash = makeOrderedHash(120); aLargePend[42].offset = 9020; aLargePend[42].size = 8;
  aLargePend[43].hash = makeOrderedHash(10);  aLargePend[43].offset = 9010; aLargePend[43].size = 8;
  cs.staging.aPending = aLargePend;
  cs.staging.nPending = 44;

  rc = csMergeIndex(&cs, &aMerged, &nMerged);
  check("merge_dedup_large_rc", rc==SQLITE_OK);
  check("merge_dedup_large_count", nMerged==42);
  if( rc==SQLITE_OK && nMerged==42 ){
    int strictlySorted = 1;
    i64 off10 = -1, off105 = -1, off120 = -1;
    for(i=0; i<nMerged; i++){
      if( i>0 && prollyHashCompare(&aMerged[i-1].hash, &aMerged[i].hash)>=0 ){
        strictlySorted = 0;
      }
      if( aMerged[i].hash.data[0]==0 && aMerged[i].hash.data[1]==10 ) off10 = aMerged[i].offset;
      if( aMerged[i].hash.data[0]==0 && aMerged[i].hash.data[1]==105 ) off105 = aMerged[i].offset;
      if( aMerged[i].hash.data[0]==0 && aMerged[i].hash.data[1]==120 ) off120 = aMerged[i].offset;
    }
    check("merge_dedup_large_sorted", strictlySorted);
    check("merge_dedup_large_offsets", off10==9010 && off105==9005 && off120==9020);
  }
  sqlite3_free(aMerged);
}

static void testRefsMergeCategoryOomNoLeak(void){
  int k;
  for(k=1; k<=5; k++){
    ChunkStore cs;
    RefsTable base;
    SavedRefsState local;
    TagRef tag;
    RemoteRef remote;
    TrackingBranch track;
    sqlite3_int64 memBefore;
    int rc;

    memBefore = sqlite3_memory_used();
    memset(&cs, 0, sizeof(cs));
    memset(&base, 0, sizeof(base));
    memset(&local, 0, sizeof(local));
    memset(&tag, 0, sizeof(tag));
    memset(&remote, 0, sizeof(remote));
    memset(&track, 0, sizeof(track));

    rc = chunkStoreOpen(&cs, 0, ":memory:", SQLITE_OPEN_CREATE);
    if( rc!=SQLITE_OK ){
      check("refs_oom_open", 0);
      return;
    }

    tag.zName = "v1.0";
    tag.zTagger = "Alice";
    tag.zEmail = "alice@example.com";
    tag.zMessage = "release";
    local.aTags = &tag;
    local.nTags = 1;

    gFailMallocCountdown = k;
    rc = csMergeSavedRefsOntoDisk(&cs, &local, &base);
    gFailMallocCountdown = 0;
    check("refs_oom_tag_nomem", rc==SQLITE_NOMEM && cs.refs.nTags==0);
    chunkStoreClose(&cs);
    check("refs_oom_tag_noleak", sqlite3_memory_used()==memBefore);

    if( k<=3 ){
      memBefore = sqlite3_memory_used();
      memset(&cs, 0, sizeof(cs));
      rc = chunkStoreOpen(&cs, 0, ":memory:", SQLITE_OPEN_CREATE);
      if( rc!=SQLITE_OK ){
        check("refs_oom_open_remote", 0);
        return;
      }
      memset(&local, 0, sizeof(local));
      remote.zName = "origin";
      remote.zUrl = "https://example.com/repo";
      local.aRemotes = &remote;
      local.nRemotes = 1;

      gFailMallocCountdown = k;
      rc = csMergeSavedRefsOntoDisk(&cs, &local, &base);
      gFailMallocCountdown = 0;
      check("refs_oom_remote_nomem", rc==SQLITE_NOMEM && cs.refs.nRemotes==0);
      chunkStoreClose(&cs);
      check("refs_oom_remote_noleak", sqlite3_memory_used()==memBefore);

      memBefore = sqlite3_memory_used();
      memset(&cs, 0, sizeof(cs));
      rc = chunkStoreOpen(&cs, 0, ":memory:", SQLITE_OPEN_CREATE);
      if( rc!=SQLITE_OK ){
        check("refs_oom_open_track", 0);
        return;
      }
      memset(&local, 0, sizeof(local));
      track.zRemote = "origin";
      track.zBranch = "main";
      local.aTracking = &track;
      local.nTracking = 1;

      gFailMallocCountdown = k;
      rc = csMergeSavedRefsOntoDisk(&cs, &local, &base);
      gFailMallocCountdown = 0;
      check("refs_oom_track_nomem", rc==SQLITE_NOMEM && cs.refs.nTracking==0);
      chunkStoreClose(&cs);
      check("refs_oom_track_noleak", sqlite3_memory_used()==memBefore);
    }
  }
}

static void testVerifyStoredHitsSwept(void){
  const char *zPath = DOLTLITE_TEST_TMPDIR "/test_verify_stored_hits.db";
  char zLock[512];
  ChunkStore cs;
  ProllyHash hStored, hWrapper, hZero;
  u8 aWrapper[PROLLY_HASH_SIZE + 4];
  int has = 0;
  int rc;

  memset(&hZero, 0, sizeof(hZero));
  remove(zPath);
  snprintf(zLock, sizeof(zLock), "%s-lock", zPath);
  remove(zLock);

  memset(&cs, 0, sizeof(cs));
  rc = chunkStoreOpen(&cs, 0, zPath, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE);
  check("vsh_open", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) return;

  rc = chunkStorePut(&cs, (const u8*)"stored_hit_payload", 18, &hStored);
  check("vsh_put_initial", rc==SQLITE_OK);
  rc = chunkStoreCommit(&cs);
  check("vsh_commit_initial", rc==SQLITE_OK);

  rc = chunkStoreLockAndRefresh(&cs);
  check("vsh_lock", rc==SQLITE_OK);

  rc = chunkStorePut(&cs, (const u8*)"stored_hit_payload", 18, &hStored);
  check("vsh_put_hit", rc==SQLITE_OK && cs.nStoredHit==1
        && cs.staging.nPending==0 && cs.staging.nWriteBuf==0);

  cs.index.nIndex = 0;
  cs.staging.nRecent = 0;
  cs.reloadGen++;
  rc = chunkStoreHas(&cs, &hStored, &has);
  check("vsh_swept_absent", rc==SQLITE_OK && has==0);

  cs.refs.refsHash = hZero;
  check("vsh_unreferenced_ok", csVerifyStoredHits(&cs)==SQLITE_OK);

  cs.refs.refsHash = hStored;
  check("vsh_refs_hash_busy", csVerifyStoredHits(&cs)==SQLITE_BUSY);
  cs.refs.refsHash = hZero;

  memcpy(aWrapper, hStored.data, PROLLY_HASH_SIZE);
  memcpy(aWrapper + PROLLY_HASH_SIZE, "ref!", 4);
  rc = chunkStorePut(&cs, aWrapper, sizeof(aWrapper), &hWrapper);
  check("vsh_put_wrapper", rc==SQLITE_OK && cs.staging.nPending==1);
  check("vsh_pending_mentions_busy", csVerifyStoredHits(&cs)==SQLITE_BUSY);

  cs.staging.nPending = 0;
  cs.staging.nWriteBuf = 0;
  cs.staging.nRecentUncommitted = 1;
  check("vsh_drained_busy", csVerifyStoredHits(&cs)==SQLITE_BUSY);
  cs.staging.nRecentUncommitted = 0;

  chunkStoreRollback(&cs);
  chunkStoreUnlock(&cs);
  chunkStoreClose(&cs);
  remove(zPath);
  remove(zLock);
}

/* Minimal VFS wrapper for #5904: arms SQLITE_FCNTL_HAS_MOVED right after
** csReloadFromDisk reopens the main DB file so csFileHasMovedNoFault fires
** immediately after chunkStoreLockAndRefresh reloads disk refs. */
typedef struct MovedVfsFile MovedVfsFile;
struct MovedVfsFile {
  sqlite3_file base;
  sqlite3_file *pReal;
};

static sqlite3_vfs *gRealVfs = 0;
static int gMovedArmOnMainOpen = 0;
static int gMovedArmed = 0;

static int movedClose(sqlite3_file *pFile){
  MovedVfsFile *p = (MovedVfsFile*)pFile;
  return p->pReal->pMethods->xClose(p->pReal);
}
static int movedRead(sqlite3_file *pFile, void *zBuf, int iAmt, sqlite3_int64 iOfst){
  MovedVfsFile *p = (MovedVfsFile*)pFile;
  return p->pReal->pMethods->xRead(p->pReal, zBuf, iAmt, iOfst);
}
static int movedWrite(sqlite3_file *pFile, const void *zBuf, int iAmt, sqlite3_int64 iOfst){
  MovedVfsFile *p = (MovedVfsFile*)pFile;
  return p->pReal->pMethods->xWrite(p->pReal, zBuf, iAmt, iOfst);
}
static int movedTruncate(sqlite3_file *pFile, sqlite3_int64 size){
  MovedVfsFile *p = (MovedVfsFile*)pFile;
  return p->pReal->pMethods->xTruncate(p->pReal, size);
}
static int movedSync(sqlite3_file *pFile, int flags){
  MovedVfsFile *p = (MovedVfsFile*)pFile;
  return p->pReal->pMethods->xSync(p->pReal, flags);
}
static int movedFileSize(sqlite3_file *pFile, sqlite3_int64 *pSize){
  MovedVfsFile *p = (MovedVfsFile*)pFile;
  return p->pReal->pMethods->xFileSize(p->pReal, pSize);
}
static int movedLock(sqlite3_file *pFile, int eLock){
  MovedVfsFile *p = (MovedVfsFile*)pFile;
  return p->pReal->pMethods->xLock(p->pReal, eLock);
}
static int movedUnlock(sqlite3_file *pFile, int eLock){
  MovedVfsFile *p = (MovedVfsFile*)pFile;
  return p->pReal->pMethods->xUnlock(p->pReal, eLock);
}
static int movedCheckReservedLock(sqlite3_file *pFile, int *pResOut){
  MovedVfsFile *p = (MovedVfsFile*)pFile;
  return p->pReal->pMethods->xCheckReservedLock(p->pReal, pResOut);
}
static int movedFileControl(sqlite3_file *pFile, int op, void *pArg){
  MovedVfsFile *p = (MovedVfsFile*)pFile;
  if( op==SQLITE_FCNTL_HAS_MOVED && gMovedArmed ){
    *(int*)pArg = 1;
    return SQLITE_OK;
  }
  return p->pReal->pMethods->xFileControl(p->pReal, op, pArg);
}
static int movedSectorSize(sqlite3_file *pFile){
  MovedVfsFile *p = (MovedVfsFile*)pFile;
  return p->pReal->pMethods->xSectorSize(p->pReal);
}
static int movedDeviceCharacteristics(sqlite3_file *pFile){
  MovedVfsFile *p = (MovedVfsFile*)pFile;
  return p->pReal->pMethods->xDeviceCharacteristics(p->pReal);
}

static const sqlite3_io_methods gMovedIoMethods = {
  1, movedClose, movedRead, movedWrite, movedTruncate, movedSync,
  movedFileSize, movedLock, movedUnlock, movedCheckReservedLock,
  movedFileControl, movedSectorSize, movedDeviceCharacteristics,
  0, 0, 0, 0, 0, 0
};

static int movedOpen(
  sqlite3_vfs *pVfs,
  const char *zName,
  sqlite3_file *pFile,
  int flags,
  int *pOutFlags
){
  MovedVfsFile *p = (MovedVfsFile*)pFile;
  int rc;
  (void)pVfs;
  p->pReal = (sqlite3_file*)((u8*)p + sizeof(MovedVfsFile));
  rc = gRealVfs->xOpen(gRealVfs, zName, p->pReal, flags, pOutFlags);
  if( rc==SQLITE_OK ){
    p->base.pMethods = &gMovedIoMethods;
    if( gMovedArmOnMainOpen && (flags & SQLITE_OPEN_MAIN_DB) ){
      gMovedArmOnMainOpen = 0;
      gMovedArmed = 1;
    }
  }
  return rc;
}
static int movedDelete(sqlite3_vfs *pVfs, const char *zName, int syncDir){
  (void)pVfs;
  return gRealVfs->xDelete(gRealVfs, zName, syncDir);
}
static int movedAccess(sqlite3_vfs *pVfs, const char *zName, int flags, int *pResOut){
  (void)pVfs;
  return gRealVfs->xAccess(gRealVfs, zName, flags, pResOut);
}
static int movedFullPathname(sqlite3_vfs *pVfs, const char *zName, int nOut, char *zOut){
  (void)pVfs;
  return gRealVfs->xFullPathname(gRealVfs, zName, nOut, zOut);
}

/* Regression test for #5904: when preserveRefs is true and
** chunkStoreLockAndRefresh reloads disk refs before csFileHasMovedNoFault
** fails the commit, csCommitWithBusyHandler must free the reloaded ref
** allocations and restore cs->refs.committedRefsHash to baseRefsHash. */
static void testCommitMovedRestoresCommittedRefsHash(void){
  ChunkStore cs1, cs2;
  ProllyHash h1, h2, h3, baseRefsHash, localRefsHash;
  sqlite3_vfs movedVfs;
  sqlite3_int64 memBaseline;
  const char *zPath = DOLTLITE_TEST_TMPDIR "/cs_commit_moved_refs.db";
  char zLock[528];
  int rc;

  snprintf(zLock, sizeof(zLock), "%s-lock", zPath);
  remove(zPath);
  remove(zLock);

  gRealVfs = sqlite3_vfs_find(0);
  check("c5904_find_vfs", gRealVfs!=0);
  if( !gRealVfs ) return;
  memset(&movedVfs, 0, sizeof(movedVfs));
  movedVfs.iVersion = 1;
  movedVfs.szOsFile = (int)sizeof(MovedVfsFile) + gRealVfs->szOsFile;
  movedVfs.mxPathname = gRealVfs->mxPathname;
  movedVfs.zName = "moved_commit_vfs";
  movedVfs.xOpen = movedOpen;
  movedVfs.xDelete = movedDelete;
  movedVfs.xAccess = movedAccess;
  movedVfs.xFullPathname = movedFullPathname;
  rc = sqlite3_vfs_register(&movedVfs, 0);
  check("c5904_reg_vfs", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) return;

  memBaseline = sqlite3_memory_used();
  gMovedArmOnMainOpen = 0;
  gMovedArmed = 0;

  memset(&cs1, 0, sizeof(cs1));
  memset(&cs2, 0, sizeof(cs2));
  memset(&h1, 0x11, sizeof(h1));
  memset(&h2, 0x22, sizeof(h2));
  memset(&h3, 0x33, sizeof(h3));

  rc = chunkStoreOpen(&cs1, &movedVfs, zPath,
                      SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE);
  check("c5904_open1", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ){
    sqlite3_vfs_unregister(&movedVfs);
    return;
  }

  rc = chunkStoreAddBranch(&cs1, "main", &h1);
  check("c5904_add_main", rc==SQLITE_OK);
  rc = chunkStoreSerializeRefs(&cs1);
  check("c5904_ser_main", rc==SQLITE_OK);
  rc = chunkStoreCommit(&cs1);
  check("c5904_commit_main", rc==SQLITE_OK);
  baseRefsHash = cs1.refs.committedRefsHash;

  /* Peer handle commits a new branch so disk refs advance beyond baseRefsHash. */
  rc = chunkStoreOpen(&cs2, 0, zPath, SQLITE_OPEN_READWRITE);
  check("c5904_open2", rc==SQLITE_OK);
  rc = chunkStoreAddBranch(&cs2, "peer_branch", &h2);
  check("c5904_add_peer", rc==SQLITE_OK);
  rc = chunkStoreSerializeRefs(&cs2);
  check("c5904_ser_peer", rc==SQLITE_OK);
  rc = chunkStoreCommit(&cs2);
  check("c5904_commit_peer", rc==SQLITE_OK);
  chunkStoreClose(&cs2);

  /* Mutate local refs on cs1 so preserveRefs is true. */
  rc = chunkStoreAddBranch(&cs1, "local_br", &h3);
  check("c5904_add_local", rc==SQLITE_OK);
  rc = chunkStoreSerializeRefs(&cs1);
  check("c5904_ser_local", rc==SQLITE_OK);
  localRefsHash = cs1.refs.refsHash;
  check("c5904_refs_dirty",
        prollyHashCompare(&localRefsHash, &baseRefsHash)!=0);

  /* Arm HAS_MOVED when csReloadFromDisk reopens zPath during
  ** chunkStoreLockAndRefresh so csFileHasMovedNoFault triggers after disk
  ** refs have been loaded into cs1->refs. */
  gMovedArmOnMainOpen = 1;
  gMovedArmed = 0;
  rc = chunkStoreCommit(&cs1);
  gMovedArmOnMainOpen = 0;
  gMovedArmed = 0;

  check("c5904_commit_busy_snapshot", rc==SQLITE_BUSY_SNAPSHOT);
  check("c5904_refs_hash_restored",
        prollyHashCompare(&cs1.refs.refsHash, &localRefsHash)==0);
  check("c5904_committed_hash_restored",
        prollyHashCompare(&cs1.refs.committedRefsHash, &baseRefsHash)==0);

  chunkStoreClose(&cs1);
  check("c5904_no_leak", sqlite3_memory_used()==memBaseline);

  sqlite3_vfs_unregister(&movedVfs);
  remove(zPath);
  remove(zLock);
}

/* Regression test for #5905: csIncrementalTailRefresh must clear
** bTailTrusted and nTailStreak after replaying peer WAL commits. */
static void testIncrementalTailRefreshClearsTailTrust(void){
  ChunkStore cs1, cs2;
  ProllyHash h1, h2;
  const char *zPath = DOLTLITE_TEST_TMPDIR "/cs_inc_tail_trust.db";
  char zLock[528];
  int changed = 0;
  int rc;

  snprintf(zLock, sizeof(zLock), "%s-lock", zPath);
  remove(zPath);
  remove(zLock);

  memset(&cs1, 0, sizeof(cs1));
  memset(&cs2, 0, sizeof(cs2));

  rc = chunkStoreOpen(&cs1, 0, zPath, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE);
  check("c5905_open1", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) return;

  rc = chunkStorePut(&cs1, (const u8*)"chunk_one", 9, &h1);
  check("c5905_put1", rc==SQLITE_OK);
  rc = chunkStoreCommit(&cs1);
  check("c5905_commit1", rc==SQLITE_OK);
  check("c5905_trusted_after_commit", cs1.bTailTrusted==1);

  rc = chunkStoreOpen(&cs2, 0, zPath, SQLITE_OPEN_READWRITE);
  check("c5905_open2", rc==SQLITE_OK);
  rc = chunkStorePut(&cs2, (const u8*)"peer_chunk_two", 14, &h2);
  check("c5905_put2", rc==SQLITE_OK);
  rc = chunkStoreCommit(&cs2);
  check("c5905_commit2", rc==SQLITE_OK);

  rc = chunkStoreRefreshIfChanged(&cs1, &changed);
  check("c5905_refresh_ok", rc==SQLITE_OK && changed==1);
  check("c5905_trust_cleared", cs1.bTailTrusted==0 && cs1.nTailStreak==0);

  chunkStoreClose(&cs2);
  chunkStoreClose(&cs1);
  remove(zPath);
  remove(zLock);
}

static int alwaysRefuseWriteGate(void *pArg){
  (void)pArg;
  return 1;
}

/* Regression test for #5906: csDrainPendingToWal must check
** chunkStoreWriteRefused(cs) (honoring movedReadOnly and xWriteGate),
** not just cs->readOnly. */
static void testDrainPendingRespectsWriteRefused(void){
  ChunkStore cs;
  ProllyHash hInit, hBig1, hBig2;
  u8 *pBig = 0;
  const char *zPath = DOLTLITE_TEST_TMPDIR "/cs_drain_write_refused.db";
  char zLock[528];
  i64 origSize;
  int rc;

  snprintf(zLock, sizeof(zLock), "%s-lock", zPath);
  remove(zPath);
  remove(zLock);

  pBig = (u8*)calloc(1, CS_PENDING_DRAIN_LIMIT);
  check("c5906_alloc_big", pBig!=0);
  if( !pBig ) return;

  memset(&cs, 0, sizeof(cs));
  rc = chunkStoreOpen(&cs, 0, zPath, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE);
  check("c5906_open", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ){
    free(pBig);
    return;
  }

  rc = chunkStorePut(&cs, (const u8*)"init", 4, &hInit);
  check("c5906_put_init", rc==SQLITE_OK);
  rc = chunkStoreCommit(&cs);
  check("c5906_commit_init", rc==SQLITE_OK);

  rc = chunkStoreLockAndRefresh(&cs);
  check("c5906_lock", rc==SQLITE_OK);
  origSize = cs.file.iFileSize;

  /* 1) xWriteGate active: drain must not write to the WAL. */
  memset(&hBig1, 0xa1, sizeof(hBig1));
  cs.xWriteGate = alwaysRefuseWriteGate;
  cs.pWriteGateArg = 0;
  rc = chunkStorePutHashed(&cs, pBig, CS_PENDING_DRAIN_LIMIT, &hBig1);
  check("c5906_gate_put_ok", rc==SQLITE_OK);
  check("c5906_gate_no_drain",
        cs.file.iFileSize==origSize && cs.staging.nRecentUncommitted==0);
  cs.xWriteGate = 0;
  chunkStoreRollback(&cs);

  /* 2) movedReadOnly active: drain must not write to the WAL. */
  memset(&hBig2, 0xb2, sizeof(hBig2));
  cs.movedReadOnly = 1;
  rc = chunkStorePutHashed(&cs, pBig, CS_PENDING_DRAIN_LIMIT, &hBig2);
  check("c5906_moved_put_ok", rc==SQLITE_OK);
  check("c5906_moved_no_drain",
        cs.file.iFileSize==origSize && cs.staging.nRecentUncommitted==0);
  cs.movedReadOnly = 0;
  chunkStoreRollback(&cs);

  chunkStoreUnlock(&cs);
  chunkStoreClose(&cs);
  free(pBig);
  remove(zPath);
  remove(zLock);
}

/* Regression test for #5916: gcSweep must reset iFailedTailEnd,
** iFailedRootOff, bTailTrusted, and nTailStreak after replacing the file. */
static void testGcSweepResetsTailAndFailedRootState(void){
  sqlite3 *db = 0;
  ChunkStore *cs = 0;
  const char *zPath = DOLTLITE_TEST_TMPDIR "/cs_gc_sweep_reset.db";
  char zLock[528];
  int rc;

  snprintf(zLock, sizeof(zLock), "%s-lock", zPath);
  remove(zPath);
  remove(zLock);

  rc = sqlite3_open(zPath, &db);
  check("c5916_open", rc==SQLITE_OK && db!=0);
  if( rc!=SQLITE_OK ){
    if( db ) sqlite3_close(db);
    return;
  }

  rc = sqlite3_exec(db,
    "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);"
    "INSERT INTO t VALUES(1, 'alpha'), (2, 'beta');"
    "UPDATE t SET v = 'gamma' WHERE id = 1;"
    "DELETE FROM t WHERE id = 2;",
    0, 0, 0);
  check("c5916_dml", rc==SQLITE_OK);

  cs = doltliteGetChunkStore(db);
  check("c5916_get_cs", cs!=0);
  if( cs ){
    cs->iFailedTailEnd = 12345;
    cs->iFailedRootOff = 0;
    cs->bTailTrusted = 1;
    cs->nTailStreak = 3;

    rc = sqlite3_exec(db, "SELECT dolt_gc();", 0, 0, 0);
    check("c5916_gc_ok", rc==SQLITE_OK);
    check("c5916_reset_fields",
          cs->iFailedTailEnd==0 && cs->iFailedRootOff==0
          && cs->bTailTrusted==0 && cs->nTailStreak==0);
  }

  sqlite3_close(db);
  remove(zPath);
  remove(zLock);
}

/* Regression test for #5917: csRefreshIfChanged must preserve
** adoptReplacement and movedReadOnly when csReloadFromDisk fails with
** SQLITE_NOMEM, and clear them only after a successful reload. */
static void testAdoptReplacementPreservedOnReloadNomem(void){
  ChunkStore cs;
  ProllyHash h1;
  const char *zPath = DOLTLITE_TEST_TMPDIR "/cs_adopt_nomem.db";
  char zLock[528];
  int changed = 0;
  int rc;

  snprintf(zLock, sizeof(zLock), "%s-lock", zPath);
  remove(zPath);
  remove(zLock);

  memset(&cs, 0, sizeof(cs));
  rc = chunkStoreOpen(&cs, 0, zPath, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE);
  check("c5917_open", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) return;

  rc = chunkStorePut(&cs, (const u8*)"adopt_payload", 13, &h1);
  check("c5917_put", rc==SQLITE_OK);
  rc = chunkStoreCommit(&cs);
  check("c5917_commit", rc==SQLITE_OK);

  cs.adoptReplacement = 1;
  cs.movedReadOnly = 1;

  gFailMallocCountdown = 1;
  rc = chunkStoreRefreshIfChanged(&cs, &changed);
  gFailMallocCountdown = 0;
  check("c5917_nomem", rc==SQLITE_NOMEM);
  check("c5917_flags_preserved",
        cs.adoptReplacement==1 && cs.movedReadOnly==1);

  changed = 0;
  rc = chunkStoreRefreshIfChanged(&cs, &changed);
  check("c5917_retry_ok", rc==SQLITE_OK && changed==1);
  check("c5917_flags_cleared",
        cs.adoptReplacement==0 && cs.movedReadOnly==0);

  chunkStoreClose(&cs);
  remove(zPath);
  remove(zLock);
}

/* Regression test for #5937: when snapshotPinned is set and lockDepth == 0,
** csCommitWithBusyHandler detaches local refs before chunkStoreLockAndRefresh,
** which skips reloading disk refs. If a peer advanced disk refs,
** csRestoreOrMergeLocalRefs must return SQLITE_BUSY_SNAPSHOT and reinstate
** all local branches/refs rather than merging onto an empty cs->refs. */
static void testPinnedSnapshotPreserveRefsBusySnapshot(void){
  ChunkStore cs1, cs2;
  ProllyHash hMain, hKeep, hPeer, hLocal, baseRefsHash, gotHash;
  const char *zPath = DOLTLITE_TEST_TMPDIR "/cs_pinned_preserve_refs.db";
  char zLock[528];
  int rc;

  snprintf(zLock, sizeof(zLock), "%s-lock", zPath);
  remove(zPath);
  remove(zLock);

  memset(&cs1, 0, sizeof(cs1));
  memset(&cs2, 0, sizeof(cs2));

  rc = chunkStoreOpen(&cs1, 0, zPath, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE);
  check("c5937_open1", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) return;

  rc = chunkStorePut(&cs1, (const u8*)"main_commit", 11, &hMain);
  check("c5937_put_main", rc==SQLITE_OK);
  rc = chunkStorePut(&cs1, (const u8*)"keep_commit", 11, &hKeep);
  check("c5937_put_keep", rc==SQLITE_OK);
  rc = chunkStoreAddBranch(&cs1, "main", &hMain);
  check("c5937_add_main", rc==SQLITE_OK);
  rc = chunkStoreAddBranch(&cs1, "keep", &hKeep);
  check("c5937_add_keep", rc==SQLITE_OK);
  rc = chunkStoreSerializeRefs(&cs1);
  check("c5937_ser1", rc==SQLITE_OK);
  rc = chunkStoreCommit(&cs1);
  check("c5937_commit1", rc==SQLITE_OK);
  baseRefsHash = cs1.refs.committedRefsHash;

  /* Peer opens and commits a new branch on disk. */
  rc = chunkStoreOpen(&cs2, 0, zPath, SQLITE_OPEN_READWRITE);
  check("c5937_open2", rc==SQLITE_OK);
  rc = chunkStorePut(&cs2, (const u8*)"peer_commit", 11, &hPeer);
  check("c5937_put_peer", rc==SQLITE_OK);
  rc = chunkStoreAddBranch(&cs2, "peer", &hPeer);
  check("c5937_add_peer", rc==SQLITE_OK);
  rc = chunkStoreSerializeRefs(&cs2);
  check("c5937_ser2", rc==SQLITE_OK);
  rc = chunkStoreCommit(&cs2);
  check("c5937_commit2", rc==SQLITE_OK);

  /* cs1 has snapshotPinned set and an uncommitted local ref change. */
  cs1.snapshotPinned = 1;
  rc = chunkStorePut(&cs1, (const u8*)"local_commit", 12, &hLocal);
  check("c5937_put_local", rc==SQLITE_OK);
  rc = chunkStoreAddBranch(&cs1, "local", &hLocal);
  check("c5937_add_local", rc==SQLITE_OK);
  rc = chunkStoreSerializeRefs(&cs1);
  check("c5937_ser_local", rc==SQLITE_OK);

  rc = chunkStoreCommit(&cs1);
  check("c5937_commit_busy_snapshot", rc==SQLITE_BUSY_SNAPSHOT);
  check("c5937_base_hash_intact",
        prollyHashCompare(&cs1.refs.committedRefsHash, &baseRefsHash)==0);

  /* All local branches (untouched and newly added) must still be present. */
  rc = chunkStoreFindBranch(&cs1, "main", &gotHash);
  check("c5937_main_preserved",
        rc==SQLITE_OK && prollyHashCompare(&gotHash, &hMain)==0);
  rc = chunkStoreFindBranch(&cs1, "keep", &gotHash);
  check("c5937_keep_preserved",
        rc==SQLITE_OK && prollyHashCompare(&gotHash, &hKeep)==0);
  rc = chunkStoreFindBranch(&cs1, "local", &gotHash);
  check("c5937_local_preserved",
        rc==SQLITE_OK && prollyHashCompare(&gotHash, &hLocal)==0);

  /* Disk state must remain untouched with peer branch intact. */
  chunkStoreClose(&cs2);
  memset(&cs2, 0, sizeof(cs2));
  rc = chunkStoreOpen(&cs2, 0, zPath, SQLITE_OPEN_READONLY);
  check("c5937_reopen_disk", rc==SQLITE_OK);
  rc = chunkStoreFindBranch(&cs2, "main", &gotHash);
  check("c5937_disk_main",
        rc==SQLITE_OK && prollyHashCompare(&gotHash, &hMain)==0);
  rc = chunkStoreFindBranch(&cs2, "keep", &gotHash);
  check("c5937_disk_keep",
        rc==SQLITE_OK && prollyHashCompare(&gotHash, &hKeep)==0);
  rc = chunkStoreFindBranch(&cs2, "peer", &gotHash);
  check("c5937_disk_peer",
        rc==SQLITE_OK && prollyHashCompare(&gotHash, &hPeer)==0);

  chunkStoreClose(&cs2);
  chunkStoreClose(&cs1);
  remove(zPath);
  remove(zLock);
}

#ifndef _WIN32
/* Regression test for #5957: csCommitResolveAppendPoint must reject a
** deferred 0-byte file that has multiple hard links with SQLITE_READONLY. */
static void testZeroByteHardLinkSmallCommitReadOnly(void){
  ChunkStore cs;
  ProllyHash h1;
  const char *zPath = DOLTLITE_TEST_TMPDIR "/cs_hardlink_zero.db";
  const char *zLink = DOLTLITE_TEST_TMPDIR "/cs_hardlink_zero_alias.db";
  char zLock[528];
  FILE *f;
  int rc;

  snprintf(zLock, sizeof(zLock), "%s-lock", zPath);
  remove(zLink);
  remove(zPath);
  remove(zLock);

  f = fopen(zPath, "wb");
  check("c5957_create_zero", f!=0);
  if( !f ) return;
  fclose(f);

  rc = link(zPath, zLink);
  check("c5957_link", rc==0);
  if( rc!=0 ){
    remove(zPath);
    return;
  }

  memset(&cs, 0, sizeof(cs));
  rc = chunkStoreOpen(&cs, 0, zPath, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE);
  check("c5957_open", rc==SQLITE_OK && cs.file.pFile==0);
  if( rc==SQLITE_OK ){
    rc = chunkStorePut(&cs, (const u8*)"small_payload", 13, &h1);
    check("c5957_put", rc==SQLITE_OK);
    rc = chunkStoreCommit(&cs);
    check("c5957_commit_readonly", rc==SQLITE_READONLY);
    check("c5957_marked_readonly", cs.readOnly==1 && cs.file.pFile==0);
    chunkStoreClose(&cs);
  }

  remove(zLink);
  remove(zPath);
  remove(zLock);
}
#endif

typedef struct SpyFile SpyFile;
struct SpyFile {
  sqlite3_file base;
  sqlite3_file *pReal;
  int isMainDb;
};

static sqlite3_vfs *gSpyParentVfs = 0;
static int gSpyMainDbLockCount = 0;

static int spyClose(sqlite3_file *p){
  SpyFile *sf = (SpyFile*)p;
  int rc = sf->pReal->pMethods->xClose(sf->pReal);
  sqlite3_free(sf->pReal);
  sf->pReal = 0;
  return rc;
}
static int spyRead(sqlite3_file *p, void *zBuf, int iAmt, sqlite3_int64 iOfst){
  SpyFile *sf = (SpyFile*)p;
  return sf->pReal->pMethods->xRead(sf->pReal, zBuf, iAmt, iOfst);
}
static int spyWrite(sqlite3_file *p, const void *zBuf, int iAmt, sqlite3_int64 iOfst){
  SpyFile *sf = (SpyFile*)p;
  return sf->pReal->pMethods->xWrite(sf->pReal, zBuf, iAmt, iOfst);
}
static int spyTruncate(sqlite3_file *p, sqlite3_int64 size){
  SpyFile *sf = (SpyFile*)p;
  return sf->pReal->pMethods->xTruncate(sf->pReal, size);
}
static int spySync(sqlite3_file *p, int flags){
  SpyFile *sf = (SpyFile*)p;
  return sf->pReal->pMethods->xSync(sf->pReal, flags);
}
static int spyFileSize(sqlite3_file *p, sqlite3_int64 *pSize){
  SpyFile *sf = (SpyFile*)p;
  return sf->pReal->pMethods->xFileSize(sf->pReal, pSize);
}
static int spyLock(sqlite3_file *p, int eLock){
  SpyFile *sf = (SpyFile*)p;
  if( sf->isMainDb && eLock >= SQLITE_LOCK_SHARED ){
    gSpyMainDbLockCount++;
  }
  return sf->pReal->pMethods->xLock(sf->pReal, eLock);
}
static int spyUnlock(sqlite3_file *p, int eLock){
  SpyFile *sf = (SpyFile*)p;
  return sf->pReal->pMethods->xUnlock(sf->pReal, eLock);
}
static int spyCheckReservedLock(sqlite3_file *p, int *pResOut){
  SpyFile *sf = (SpyFile*)p;
  return sf->pReal->pMethods->xCheckReservedLock(sf->pReal, pResOut);
}
static int spyFileControl(sqlite3_file *p, int op, void *pArg){
  SpyFile *sf = (SpyFile*)p;
  return sf->pReal->pMethods->xFileControl(sf->pReal, op, pArg);
}
static int spySectorSize(sqlite3_file *p){
  SpyFile *sf = (SpyFile*)p;
  return sf->pReal->pMethods->xSectorSize(sf->pReal);
}
static int spyDeviceCharacteristics(sqlite3_file *p){
  SpyFile *sf = (SpyFile*)p;
  return sf->pReal->pMethods->xDeviceCharacteristics(sf->pReal);
}

static const sqlite3_io_methods gSpyIoMethods = {
  1,
  spyClose,
  spyRead,
  spyWrite,
  spyTruncate,
  spySync,
  spyFileSize,
  spyLock,
  spyUnlock,
  spyCheckReservedLock,
  spyFileControl,
  spySectorSize,
  spyDeviceCharacteristics,
  0, 0, 0, 0, 0, 0
};

static int spyOpen(
  sqlite3_vfs *pVfs,
  sqlite3_filename zName,
  sqlite3_file *pFile,
  int flags,
  int *pOutFlags
){
  SpyFile *sf = (SpyFile*)pFile;
  sqlite3_file *pReal = (sqlite3_file*)sqlite3_malloc(gSpyParentVfs->szOsFile);
  int rc;
  (void)pVfs;
  memset(sf, 0, sizeof(*sf));
  if( !pReal ) return SQLITE_NOMEM;
  memset(pReal, 0, (size_t)gSpyParentVfs->szOsFile);
  rc = gSpyParentVfs->xOpen(gSpyParentVfs, zName, pReal, flags, pOutFlags);
  if( rc!=SQLITE_OK ){
    sqlite3_free(pReal);
    return rc;
  }
  sf->base.pMethods = &gSpyIoMethods;
  sf->pReal = pReal;
  sf->isMainDb = (flags & SQLITE_OPEN_MAIN_DB)!=0;
  return SQLITE_OK;
}
static int spyDelete(sqlite3_vfs *pVfs, const char *zName, int syncDir){
  (void)pVfs;
  return gSpyParentVfs->xDelete(gSpyParentVfs, zName, syncDir);
}
static int spyAccess(sqlite3_vfs *pVfs, const char *zName, int flags, int *pResOut){
  (void)pVfs;
  return gSpyParentVfs->xAccess(gSpyParentVfs, zName, flags, pResOut);
}
static int spyFullPathname(sqlite3_vfs *pVfs, const char *zName, int nOut, char *zOut){
  (void)pVfs;
  return gSpyParentVfs->xFullPathname(gSpyParentVfs, zName, nOut, zOut);
}
static int spyRandomness(sqlite3_vfs *pVfs, int nByte, char *zOut){
  (void)pVfs;
  return gSpyParentVfs->xRandomness(gSpyParentVfs, nByte, zOut);
}
static int spySleep(sqlite3_vfs *pVfs, int microseconds){
  (void)pVfs;
  return gSpyParentVfs->xSleep(gSpyParentVfs, microseconds);
}
static int spyCurrentTime(sqlite3_vfs *pVfs, double *prNow){
  (void)pVfs;
  return gSpyParentVfs->xCurrentTime(gSpyParentVfs, prNow);
}

/* Regression test for #5958: csReloadFromDisk must propagate cs->noReadLock
** so a mode=ro&nolock=1 connection does not acquire a POSIX SHARED lock. */
static void testNoReadLockPreservedAcrossReload(void){
  sqlite3_vfs spyVfs;
  sqlite3 *dbWriter = 0;
  sqlite3 *dbReader = 0;
  ChunkStore *cs = 0;
  const char *zPath = DOLTLITE_TEST_TMPDIR "/cs_nolock_reload.db";
  char zUri[640];
  char zLock[528];
  int changed = 0;
  int rc;

  snprintf(zLock, sizeof(zLock), "%s-lock", zPath);
  remove(zPath);
  remove(zLock);

  gSpyParentVfs = sqlite3_vfs_find(0);
  check("c5958_parent_vfs", gSpyParentVfs!=0);
  if( !gSpyParentVfs ) return;

  memset(&spyVfs, 0, sizeof(spyVfs));
  spyVfs.iVersion = 1;
  spyVfs.szOsFile = (int)sizeof(SpyFile);
  spyVfs.mxPathname = gSpyParentVfs->mxPathname;
  spyVfs.zName = "doltlite_nolock_spy";
  spyVfs.xOpen = spyOpen;
  spyVfs.xDelete = spyDelete;
  spyVfs.xAccess = spyAccess;
  spyVfs.xFullPathname = spyFullPathname;
  spyVfs.xRandomness = spyRandomness;
  spyVfs.xSleep = spySleep;
  spyVfs.xCurrentTime = spyCurrentTime;

  rc = sqlite3_vfs_register(&spyVfs, 0);
  check("c5958_vfs_register", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) return;

  rc = sqlite3_open(zPath, &dbWriter);
  check("c5958_open_writer", rc==SQLITE_OK && dbWriter!=0);
  if( rc==SQLITE_OK ){
    rc = sqlite3_exec(dbWriter,
      "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);"
      "INSERT INTO t VALUES(1, 'one');",
      0, 0, 0);
    check("c5958_writer_dml", rc==SQLITE_OK);
  }

  /* Sanity check: a normal read-only open DOES acquire a SHARED lock. */
  gSpyMainDbLockCount = 0;
  snprintf(zUri, sizeof(zUri), "file:%s?mode=ro", zPath);
  rc = sqlite3_open_v2(zUri, &dbReader,
                       SQLITE_OPEN_READONLY | SQLITE_OPEN_URI,
                       "doltlite_nolock_spy");
  check("c5958_ro_open", rc==SQLITE_OK && dbReader!=0);
  check("c5958_ro_takes_lock", gSpyMainDbLockCount > 0);
  if( dbReader ){
    sqlite3_close(dbReader);
    dbReader = 0;
  }

  /* Open with mode=ro&nolock=1: neither open nor reload may take a lock. */
  gSpyMainDbLockCount = 0;
  snprintf(zUri, sizeof(zUri), "file:%s?mode=ro&nolock=1", zPath);
  rc = sqlite3_open_v2(zUri, &dbReader,
                       SQLITE_OPEN_READONLY | SQLITE_OPEN_URI,
                       "doltlite_nolock_spy");
  check("c5958_nolock_open", rc==SQLITE_OK && dbReader!=0);
  check("c5958_nolock_open_no_lock", gSpyMainDbLockCount == 0);

  if( dbReader ){
    cs = doltliteGetChunkStore(dbReader);
    check("c5958_nolock_flag_set", cs!=0 && cs->noReadLock==1);
    if( cs ){
      /* Force csReloadFromDisk via adoptReplacement. */
      cs->adoptReplacement = 1;
      changed = 0;
      rc = chunkStoreRefreshIfChanged(cs, &changed);
      check("c5958_reload_ok", rc==SQLITE_OK && changed==1);
      check("c5958_reload_no_lock", gSpyMainDbLockCount == 0);
      check("c5958_nolock_still_set", cs->noReadLock==1);
    }
    sqlite3_close(dbReader);
    dbReader = 0;
  }

  if( dbWriter ) sqlite3_close(dbWriter);
  sqlite3_vfs_unregister(&spyVfs);
  gSpyParentVfs = 0;
  remove(zPath);
  remove(zLock);
}

int main(void){
  int rc;

  sqlite3_shutdown();
  rc = sqlite3_config(SQLITE_CONFIG_GETMALLOC, &gReal);
  if( rc!=SQLITE_OK ){
    fprintf(stderr, "FAIL: getmalloc %d\n", rc);
    return 1;
  }
  rc = sqlite3_config(SQLITE_CONFIG_MALLOC, &gWrap);
  if( rc!=SQLITE_OK ){
    fprintf(stderr, "FAIL: setmalloc %d\n", rc);
    return 1;
  }
  rc = sqlite3_initialize();
  if( rc!=SQLITE_OK ){
    fprintf(stderr, "FAIL: initialize %d\n", rc);
    return 1;
  }

  testNegativePut();
  testPendingHtNomemKeepsHits();
  testMemoryCopies();
  testCheckedPut();
  testPendingHtResetAfterSweep();
  testZeroByteChunkGet();
  testMergeIndexDedupPending();
  testRefsMergeCategoryOomNoLeak();
  testVerifyStoredHitsSwept();
  testCommitMovedRestoresCommittedRefsHash();
  testIncrementalTailRefreshClearsTailTrust();
  testDrainPendingRespectsWriteRefused();
  testGcSweepResetsTailAndFailedRootState();
  testAdoptReplacementPreservedOnReloadNomem();
  testPinnedSnapshotPreserveRefsBusySnapshot();
#ifndef _WIN32
  testZeroByteHardLinkSmallCommitReadOnly();
#endif
  testNoReadLockPreservedAcrossReload();

  printf("%d passed, %d failed\n", nPass, nFail);
  sqlite3_shutdown();
  return nFail ? 1 : 0;
}

#else
int main(void){ return 0; }
#endif
