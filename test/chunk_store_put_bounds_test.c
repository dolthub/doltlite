#ifdef DOLTLITE_PROLLY

#include "sqlite3.h"
#include "chunk_store.h"
#include "chunk_store_int.h"
#include "chunk_index.h"
#include "chunk_refs.h"
#include "prolly_node.h"
#include "doltlite_internal.h"
#include "../ext/blake3/blake3.h"
#include "lib/c_test_sql.h"
#ifndef _WIN32
# include <sys/stat.h>
# include <unistd.h>
#endif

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
  check("sweep_ht_pre_built", cs.staging.pendingHT.aBucket!=0
        && cs.staging.pendingHT.nBuilt==32);

  chunkStagingResetAfterSweep(&cs.staging);
  check("sweep_ht_cleared", cs.staging.pendingHT.aBucket==0
        && cs.staging.pendingHT.aNext==0
        && cs.staging.pendingHT.nBuilt==0
        && cs.staging.pendingHT.nSize==0
        && cs.staging.pendingHT.nNextAlloc==0);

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
  dlTestRemoveDb(zPath);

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
  dlTestRemoveDb(zPath);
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
  ChunkStore cs;
  ProllyHash hStored, hWrapper, hZero;
  u8 aWrapper[PROLLY_HASH_SIZE + 4];
  int has = 0;
  int rc;

  memset(&hZero, 0, sizeof(hZero));
  dlTestRemoveDb(zPath);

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
  dlTestRemoveDb(zPath);
}

/* Arm HAS_MOVED on reopen to fail the commit after it reloads refs. */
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

/* A failed commit after a peer ref refresh must restore the original ref basis. */
static void testCommitMovedRestoresCommittedRefsHash(void){
  ChunkStore cs1, cs2;
  ProllyHash h1, h2, h3, baseRefsHash, localRefsHash;
  sqlite3_vfs movedVfs;
  sqlite3_int64 memBaseline;
  const char *zPath = DOLTLITE_TEST_TMPDIR "/cs_commit_moved_refs.db";
  int rc;

  dlTestRemoveDb(zPath);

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
  dlTestRemoveDb(zPath);
}

/* Replaying peer WAL commits invalidates the cached tail proof. */
static void testIncrementalTailRefreshClearsTailTrust(void){
  ChunkStore cs1, cs2;
  ProllyHash h1, h2;
  const char *zPath = DOLTLITE_TEST_TMPDIR "/cs_inc_tail_trust.db";
  int changed = 0;
  int rc;

  dlTestRemoveDb(zPath);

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
  dlTestRemoveDb(zPath);
}

static int alwaysRefuseWriteGate(void *pArg){
  (void)pArg;
  return 1;
}

/* WAL drain must honor the moved-file and write-gate checks. */
static void testDrainPendingRespectsWriteRefused(void){
  ChunkStore cs;
  ProllyHash hInit, hBig1, hBig2;
  u8 *pBig = 0;
  const char *zPath = DOLTLITE_TEST_TMPDIR "/cs_drain_write_refused.db";
  i64 origSize;
  int rc;

  dlTestRemoveDb(zPath);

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
  dlTestRemoveDb(zPath);
}

/* GC replaces the file and invalidates the cached tail proof. */
static void testGcSweepResetsTailAndFailedRootState(void){
  sqlite3 *db = 0;
  ChunkStore *cs = 0;
  const char *zPath = DOLTLITE_TEST_TMPDIR "/cs_gc_sweep_reset.db";
  int rc;

  dlTestRemoveDb(zPath);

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
  dlTestRemoveDb(zPath);
}

/* A failed reload must preserve the pending replacement and write refusal. */
static void testAdoptReplacementPreservedOnReloadNomem(void){
  ChunkStore cs;
  ProllyHash h1;
  const char *zPath = DOLTLITE_TEST_TMPDIR "/cs_adopt_nomem.db";
  int changed = 0;
  int rc;

  dlTestRemoveDb(zPath);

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
  dlTestRemoveDb(zPath);
}

/* A pinned snapshot can skip the refs reload. A peer advance must then
** reject the commit and restore the detached refs. */
static void testPinnedSnapshotPreserveRefsBusySnapshot(void){
  ChunkStore cs1, cs2;
  ProllyHash hMain, hKeep, hPeer, hLocal, baseRefsHash, gotHash;
  const char *zPath = DOLTLITE_TEST_TMPDIR "/cs_pinned_preserve_refs.db";
  int rc;

  dlTestRemoveDb(zPath);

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
  dlTestRemoveDb(zPath);
}

#ifndef _WIN32
static void testZeroByteHardLinkSmallCommitReadOnly(void){
  ChunkStore cs;
  ProllyHash h1;
  const char *zPath = DOLTLITE_TEST_TMPDIR "/cs_hardlink_zero.db";
  const char *zLink = DOLTLITE_TEST_TMPDIR "/cs_hardlink_zero_alias.db";
  FILE *f;
  int rc;

  remove(zLink);
  dlTestRemoveDb(zPath);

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
  dlTestRemoveDb(zPath);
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
static sqlite3_int64 gSpyWriteLimit = 0;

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
  if( gSpyWriteLimit>0 && sf->isMainDb && iOfst + (sqlite3_int64)iAmt > gSpyWriteLimit ){
    return SQLITE_FULL;
  }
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
  if( zName && (flags & SQLITE_OPEN_MAIN_DB) ){
    check("spy_main_db_filename", sqlite3_filename_database(zName)==zName);
  }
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

static int filenameOpen(
  sqlite3_vfs *pVfs, sqlite3_filename zName, sqlite3_file *pFile,
  int flags, int *pOutFlags
){
  (void)pVfs; (void)pFile; (void)pOutFlags;
  check("vfs_filename_database", sqlite3_filename_database(zName)==zName);
  check("vfs_filename_exclusive",
        sqlite3_uri_boolean(zName, "exclusive", 0)==((flags & SQLITE_OPEN_URI)!=0));
  return SQLITE_CANTOPEN;
}

static void testVfsFilename(void){
  sqlite3_vfs vfs = *sqlite3_vfs_find(0);
  sqlite3_file *pFile = 0;
  const char *azParam[] = {"exclusive", "1"};
  sqlite3_filename z = sqlite3_create_filename("other.db", "test.db", "",
                                               1, azParam);
  int rc;
  check("vfs_filename_alloc", z!=0);
  if( !z ) return;
  vfs.xOpen = filenameOpen;
  rc = csOpenFile(&vfs, sqlite3_filename_journal(z), &pFile,
                  SQLITE_OPEN_READWRITE | SQLITE_OPEN_MAIN_DB, 0);
  check("vfs_filename_open", rc==SQLITE_CANTOPEN);
  rc = csOpenFile(&vfs, z, &pFile,
                  SQLITE_OPEN_READWRITE | SQLITE_OPEN_MAIN_DB | SQLITE_OPEN_URI, 0);
  check("vfs_filename_uri_open", rc==SQLITE_CANTOPEN);
  sqlite3_free_filename(z);
}

static void testNoReadLockPreservedAcrossReload(void){
  sqlite3_vfs spyVfs;
  sqlite3 *dbWriter = 0;
  sqlite3 *dbReader = 0;
  ChunkStore *cs = 0;
  const char *zPath = DOLTLITE_TEST_TMPDIR "/cs_nolock_reload.db";
  char zUri[640];
  int changed = 0;
  int rc;

  dlTestRemoveDb(zPath);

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
  dlTestRemoveDb(zPath);
}

/* #6109: Idle connection across two dolt_gc() cycles with intervening amend
** must match via ancestor commit walk instead of latching movedReadOnly,
** while unrelated DB replacement must still latch movedReadOnly. */
static void testIdleConnAcrossTwoGcAndAmend(void){
  const char *zPath = DOLTLITE_TEST_TMPDIR "/cs_6109_two_gc_amend.db";
  const char *zOther = DOLTLITE_TEST_TMPDIR "/cs_6109_unrelated.db";
  sqlite3 *dbA = 0, *dbB = 0, *dbOther = 0;
  ChunkStore *csB = 0;
  int cnt = 0;
  int rc;

  dlTestRemoveDb(zPath);
  dlTestRemoveDb(zOther);

  rc = sqlite3_open(zPath, &dbA);
  check("c6109_open_a", rc==SQLITE_OK && dbA!=0);
  rc = sqlite3_open(zPath, &dbB);
  check("c6109_open_b", rc==SQLITE_OK && dbB!=0);
  if( !dbA || !dbB ) goto cleanup_6109;

  rc = sqlite3_exec(dbA,
    "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);"
    "INSERT INTO t VALUES(1, 'one');"
    "SELECT dolt_commit('-Am', 'c1');",
    0, 0, 0);
  check("c6109_setup_c1", rc==SQLITE_OK);

  rc = dlQueryInt(dbB, "SELECT count(*) FROM t;", &cnt);
  check("c6109_b_reads_1", rc==SQLITE_OK && cnt==1);

  /* GC #1 (inode 1 -> 2), rewrite history via --amend, GC #2 (inode 2 -> 3,
  ** sweeping dbB's old tip 'c1', while keeping the shared seed commit). */
  rc = sqlite3_exec(dbA, "SELECT dolt_gc();", 0, 0, 0);
  check("c6109_gc1", rc==SQLITE_OK);
  rc = sqlite3_exec(dbA,
    "INSERT INTO t VALUES(2, 'two');"
    "SELECT dolt_commit('--amend', '-Am', 'c1_amended');",
    0, 0, 0);
  check("c6109_amend", rc==SQLITE_OK);
  rc = sqlite3_exec(dbA, "SELECT dolt_gc();", 0, 0, 0);
  check("c6109_gc2", rc==SQLITE_OK);

  rc = dlQueryInt(dbB, "SELECT count(*) FROM t;", &cnt);
  check("c6109_b_sees_amended_rows", rc==SQLITE_OK && cnt==2);
  csB = doltliteGetChunkStore(dbB);
  check("c6109_b_not_moved_readonly", csB!=0 && csB->movedReadOnly==0);

  rc = sqlite3_exec(dbB, "INSERT INTO t VALUES(3, 'from_b');", 0, 0, 0);
  check("c6109_b_can_write", rc==SQLITE_OK);
  rc = dlQueryInt(dbA, "SELECT count(*) FROM t;", &cnt);
  check("c6109_a_sees_b_write", rc==SQLITE_OK && cnt==3);

  /* Negative control: replacing path with a completely unrelated DB must
  ** still latch movedReadOnly on dbB. */
  rc = sqlite3_open(zOther, &dbOther);
  check("c6109_open_other", rc==SQLITE_OK && dbOther!=0);
  if( dbOther ){
    rc = sqlite3_exec(dbOther,
      "CREATE TABLE u(id INTEGER PRIMARY KEY);"
      "INSERT INTO u VALUES(99);"
      "SELECT dolt_commit('-Am', 'other');",
      0, 0, 0);
    check("c6109_other_commit", rc==SQLITE_OK);
    sqlite3_close(dbOther);
    dbOther = 0;
  }
  sqlite3_close(dbA);
  dbA = 0;
#ifndef _WIN32
  check("c6109_rename_unrelated", rename(zOther, zPath)==0);
  rc = sqlite3_exec(dbB, "INSERT INTO t VALUES(4, 'should_fail');", 0, 0, 0);
  check("c6109_unrelated_readonly", rc==SQLITE_READONLY);
  check("c6109_unrelated_latched", csB!=0 && csB->movedReadOnly==1);
#endif

cleanup_6109:
  if( dbOther ) sqlite3_close(dbOther);
  if( dbB ) sqlite3_close(dbB);
  if( dbA ) sqlite3_close(dbA);
  dlTestRemoveDb(zPath);
  dlTestRemoveDb(zOther);
}

/* #6110: csCommitToFile must pass csClampedSectorSize to csTailHasSealedRoot,
** csTailHasSealedRoot must recognize offsetless v12 roots, and csSkipZeroTail
** must skip sector padding and validate roots. */
static void testPsowZeroTailSealedRootAndSkipZeroTail(void){
  const char *zPath = DOLTLITE_TEST_TMPDIR "/cs_6110_psow_tail.db";
  char zUriNoPsow[600];
  sqlite3 *dbPsow = 0, *dbNoPsow = 0, *dbCheck = 0;
  ChunkStore *csPsow = 0, *csNoPsow = 0;
  ChunkStore csRaw;
  ProllyHash diskRefs, expectedRefs, hExtra;
  i64 physSize = 0;
  int bSealed = 0;
  int cnt = 0;
  int rc;

  dlTestRemoveDb(zPath);
  rc = sqlite3_open(zPath, &dbPsow);
  check("c6110_open_psow", rc==SQLITE_OK && dbPsow!=0);
  if( !dbPsow ) goto cleanup_6110;

  rc = sqlite3_exec(dbPsow,
    "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);"
    "INSERT INTO t VALUES(1, 'base');",
    0, 0, 0);
  check("c6110_base", rc==SQLITE_OK);

  snprintf(zUriNoPsow, sizeof(zUriNoPsow), "file:%s?psow=0", zPath);
  rc = sqlite3_open_v2(zUriNoPsow, &dbNoPsow,
                       SQLITE_OPEN_READWRITE | SQLITE_OPEN_URI, 0);
  check("c6110_open_nopsow", rc==SQLITE_OK && dbNoPsow!=0);
  if( !dbNoPsow ) goto cleanup_6110;

  /* dbPsow sits at an unaligned logical end; dbNoPsow commits on the next
  ** sector boundary leaving zero padding after dbPsow's iFileSize. */
  csPsow = doltliteGetChunkStore(dbPsow);
  csNoPsow = doltliteGetChunkStore(dbNoPsow);
  check("c6110_unaligned_start",
        csPsow!=0 && csNoPsow!=0
        && (csPsow->file.iFileSize % csClampedSectorSize(csPsow->file.pFile))!=0);

  rc = sqlite3_exec(dbNoPsow, "INSERT INTO t VALUES(2, 'nopsow');", 0, 0, 0);
  check("c6110_nopsow_insert", rc==SQLITE_OK);
  expectedRefs = csNoPsow->refs.committedRefsHash;

  /* 1) csCommitToFile on a PSOW handle behind physFileSize (while holding the
  ** graph lock without refreshing, simulating the race window) must detect
  ** the sector-padded sealed root via csClampedSectorSize and return
  ** SQLITE_BUSY_SNAPSHOT instead of truncating the peer's commit. */
  rc = sqlite3OsFileSize(csPsow->file.pFile, &physSize);
  check("c6110_phys_grew", rc==SQLITE_OK && physSize > csPsow->file.iFileSize);
  rc = csTailHasSealedRoot(csPsow, csPsow->file.iFileSize, physSize,
                           csClampedSectorSize(csPsow->file.pFile), &bSealed);
  check("c6110_tail_has_sealed", rc==SQLITE_OK && bSealed==1);

  /* Hold graph lock on csPsow without refreshing (simulate stale fileSize),
  ** stage a chunk, and attempt chunkStoreCommit: must return BUSY_SNAPSHOT
  ** and MUST NOT truncate dbNoPsow's row 2. */
  csPsow->snapshotPinned = 1;
  rc = chunkStoreLockAndRefresh(csPsow);
  check("c6110_psow_lock", rc==SQLITE_OK);
  rc = chunkStorePut(csPsow, (const u8*)"stale_psow_write", 16, &hExtra);
  check("c6110_psow_put", rc==SQLITE_OK);
  rc = chunkStoreCommit(csPsow);
  check("c6110_psow_commit_no_truncate", rc==SQLITE_BUSY_SNAPSHOT);
  chunkStoreRollback(csPsow);
  chunkStoreUnlock(csPsow);
  csPsow->snapshotPinned = 0;

  rc = sqlite3_open(zPath, &dbCheck);
  check("c6110_reopen", rc==SQLITE_OK && dbCheck!=0);
  if( dbCheck ){
    rc = dlQueryInt(dbCheck, "SELECT count(*) FROM t;", &cnt);
    check("c6110_peer_commit_preserved", rc==SQLITE_OK && cnt==2);
    sqlite3_close(dbCheck);
    dbCheck = 0;
  }

  /* 2) csSkipZeroTail via csReadDiskRefsHash: extend EOF with trailing zeros
  ** so csSkipZeroTail runs over the sector padding before dbNoPsow's commit. */
  {
    u8 aZeros[64];
    i64 eofNow = 0;
    memset(aZeros, 0, sizeof(aZeros));
    rc = sqlite3OsFileSize(csPsow->file.pFile, &eofNow);
    check("c6110_eof_now", rc==SQLITE_OK);
    rc = sqlite3OsWrite(csPsow->file.pFile, aZeros, (int)sizeof(aZeros), eofNow);
    check("c6110_pad_eof", rc==SQLITE_OK);
    check("c6110_read_disk_refs_sector_pad",
          csReadDiskRefsHash(csPsow, &diskRefs)==1
          && prollyHashCompare(&diskRefs, &expectedRefs)==0);

    /* Append an unvalidated bogus CS_WAL_TAG_ROOT + garbage + trailing zeros:
    ** csSkipZeroTail must reject it and still return expectedRefs. */
    {
      u8 aBogus[1 + CHUNK_MANIFEST_SIZE + 32];
      memset(aBogus, 0, sizeof(aBogus));
      aBogus[0] = CS_WAL_TAG_ROOT;
      CS_WRITE_U32(aBogus + 1 + CS_MANIFEST_MAGIC_OFF, CHUNK_STORE_MAGIC);
      CS_WRITE_U32(aBogus + 1 + CS_MANIFEST_VERSION_OFF, CHUNK_STORE_VERSION);
      memset(aBogus + 1 + CS_MANIFEST_SELF_HASH_OFF, 0xaa, PROLLY_HASH_SIZE);
      rc = sqlite3OsWrite(csPsow->file.pFile, aBogus, (int)sizeof(aBogus), eofNow);
      check("c6110_write_bogus_root", rc==SQLITE_OK);
      check("c6110_skip_ignores_unvalidated_root",
            csReadDiskRefsHash(csPsow, &diskRefs)==1
            && prollyHashCompare(&diskRefs, &expectedRefs)==0);
      /* Truncate back to clean eofNow. */
      sqlite3OsTruncate(csPsow->file.pFile, eofNow);
    }
  }

  /* 3) csTailHasSealedRoot recognizes offsetless v12 sealed roots. */
  sqlite3_close(dbNoPsow);
  dbNoPsow = 0;
  sqlite3_close(dbPsow);
  dbPsow = 0;

  memset(&csRaw, 0, sizeof(csRaw));
  rc = chunkStoreOpen(&csRaw, 0, zPath, SQLITE_OPEN_READWRITE);
  check("c6110_raw_open", rc==SQLITE_OK);
  if( rc==SQLITE_OK ){
    u8 aRoot[1 + CHUNK_MANIFEST_SIZE];
    blake3_hasher hasher;
    i64 rootOff = csRaw.file.iFileSize;
    aRoot[0] = CS_WAL_TAG_ROOT;
    csSerializeManifest(&csRaw, aRoot + 1);
    CS_WRITE_I64(aRoot + 1 + CS_MANIFEST_DURABLE_TO_OFF, rootOff);
    CS_WRITE_I64(aRoot + 1 + CS_MANIFEST_BATCH_START_OFF, rootOff);
    CS_WRITE_I64(aRoot + 1 + CS_MANIFEST_NEXT_OFF_OFF, rootOff + (i64)sizeof(aRoot));
    memset(aRoot + 1 + CS_MANIFEST_SELF_HASH_OFF, 0, PROLLY_HASH_SIZE);
    /* A seal not bound to its offset is what version 12 wrote. It is not
    ** a seal here, so the record is not a root. */
    blake3_hasher_init(&hasher);
    blake3_hasher_update(&hasher, aRoot + 1, CHUNK_MANIFEST_SIZE);
    blake3_hasher_finalize(&hasher, aRoot + 1 + CS_MANIFEST_SELF_HASH_OFF,
                           PROLLY_HASH_SIZE);
    check("c6110_offsetless_is_bad",
          csManifestHashState(aRoot + 1, rootOff)==CS_MANIFEST_HASH_BAD);
    rc = sqlite3OsWrite(csRaw.file.pFile, aRoot, (int)sizeof(aRoot), rootOff);
    check("c6110_write_offsetless", rc==SQLITE_OK);
    bSealed = 1;
    rc = csTailHasSealedRoot(&csRaw, rootOff, rootOff + (i64)sizeof(aRoot),
                             4096, &bSealed);
    check("c6110_tail_ignores_offsetless_root", rc==SQLITE_OK && bSealed==0);
    chunkStoreClose(&csRaw);
  }

cleanup_6110:
  if( dbCheck ) sqlite3_close(dbCheck);
  if( dbNoPsow ) sqlite3_close(dbNoPsow);
  if( dbPsow ) sqlite3_close(dbPsow);
  dlTestRemoveDb(zPath);
}

/* Spy VFS for #6111: forces non-PSOW and tracks minimum write offset. */
static sqlite3_vfs *gPsowParentVfs = 0;
static i64 gPsowMinWriteOff = -1;
static int gPsowTrackWrites = 0;

typedef struct PsowSpyFile PsowSpyFile;
struct PsowSpyFile {
  sqlite3_file base;
  sqlite3_file *pReal;
  int isMainDb;
};

static int psowSpyClose(sqlite3_file *pFile){
  PsowSpyFile *p = (PsowSpyFile*)pFile;
  int rc = p->pReal->pMethods->xClose(p->pReal);
  sqlite3_free(p->pReal);
  p->pReal = 0;
  return rc;
}
static int psowSpyRead(sqlite3_file *pFile, void *zBuf, int iAmt, sqlite3_int64 iOfst){
  PsowSpyFile *p = (PsowSpyFile*)pFile;
  return p->pReal->pMethods->xRead(p->pReal, zBuf, iAmt, iOfst);
}
static int psowSpyWrite(sqlite3_file *pFile, const void *zBuf, int iAmt, sqlite3_int64 iOfst){
  PsowSpyFile *p = (PsowSpyFile*)pFile;
  if( p->isMainDb && gPsowTrackWrites ){
    if( gPsowMinWriteOff<0 || iOfst<gPsowMinWriteOff ){
      gPsowMinWriteOff = iOfst;
    }
  }
  return p->pReal->pMethods->xWrite(p->pReal, zBuf, iAmt, iOfst);
}
static int psowSpyTruncate(sqlite3_file *pFile, sqlite3_int64 size){
  PsowSpyFile *p = (PsowSpyFile*)pFile;
  return p->pReal->pMethods->xTruncate(p->pReal, size);
}
static int psowSpySync(sqlite3_file *pFile, int flags){
  PsowSpyFile *p = (PsowSpyFile*)pFile;
  return p->pReal->pMethods->xSync(p->pReal, flags);
}
static int psowSpyFileSize(sqlite3_file *pFile, sqlite3_int64 *pSize){
  PsowSpyFile *p = (PsowSpyFile*)pFile;
  return p->pReal->pMethods->xFileSize(p->pReal, pSize);
}
static int psowSpyLock(sqlite3_file *pFile, int eLock){
  PsowSpyFile *p = (PsowSpyFile*)pFile;
  return p->pReal->pMethods->xLock(p->pReal, eLock);
}
static int psowSpyUnlock(sqlite3_file *pFile, int eLock){
  PsowSpyFile *p = (PsowSpyFile*)pFile;
  return p->pReal->pMethods->xUnlock(p->pReal, eLock);
}
static int psowSpyCheckReservedLock(sqlite3_file *pFile, int *pResOut){
  PsowSpyFile *p = (PsowSpyFile*)pFile;
  return p->pReal->pMethods->xCheckReservedLock(p->pReal, pResOut);
}
static int psowSpyFileControl(sqlite3_file *pFile, int op, void *pArg){
  PsowSpyFile *p = (PsowSpyFile*)pFile;
  return p->pReal->pMethods->xFileControl(p->pReal, op, pArg);
}
static int psowSpySectorSize(sqlite3_file *pFile){
  PsowSpyFile *p = (PsowSpyFile*)pFile;
  return p->pReal->pMethods->xSectorSize(p->pReal);
}
static int psowSpyDeviceCharacteristics(sqlite3_file *pFile){
  PsowSpyFile *p = (PsowSpyFile*)pFile;
  int dc = p->pReal->pMethods->xDeviceCharacteristics(p->pReal);
  return dc & ~(SQLITE_IOCAP_POWERSAFE_OVERWRITE | SQLITE_IOCAP_ATOMIC);
}

static const sqlite3_io_methods gPsowSpyMethods = {
  1,
  psowSpyClose,
  psowSpyRead,
  psowSpyWrite,
  psowSpyTruncate,
  psowSpySync,
  psowSpyFileSize,
  psowSpyLock,
  psowSpyUnlock,
  psowSpyCheckReservedLock,
  psowSpyFileControl,
  psowSpySectorSize,
  psowSpyDeviceCharacteristics,
  0, 0, 0, 0, 0, 0
};

static int psowSpyOpen(
  sqlite3_vfs *pVfs,
  const char *zName,
  sqlite3_file *pFile,
  int flags,
  int *pOutFlags
){
  PsowSpyFile *p = (PsowSpyFile*)pFile;
  int rc;
  (void)pVfs;
  memset(p, 0, sizeof(*p));
  p->pReal = (sqlite3_file*)sqlite3_malloc(gPsowParentVfs->szOsFile);
  if( !p->pReal ) return SQLITE_NOMEM;
  rc = gPsowParentVfs->xOpen(gPsowParentVfs, zName, p->pReal, flags, pOutFlags);
  if( rc!=SQLITE_OK ){
    sqlite3_free(p->pReal);
    p->pReal = 0;
    return rc;
  }
  p->base.pMethods = &gPsowSpyMethods;
  p->isMainDb = (flags & SQLITE_OPEN_MAIN_DB)!=0
             && zName!=0
             && strstr(zName, "-lock")==0;
  return SQLITE_OK;
}

/* #6111: (a) >64MB uncommitted drain on brand-new DB must not poison
** concurrent readers with SQLITE_CORRUPT; (b) non-PSOW drain after dolt_gc()
** must align writes to the next sector boundary and recover cleanly. */
static void testDrainPendingNewDbAndNonPsowAfterGc(void){
  const char *zNew = DOLTLITE_TEST_TMPDIR "/cs_6111_new_drain.db";
  const char *zGc = DOLTLITE_TEST_TMPDIR "/cs_6111_nopsow_gc_drain.db";
  ChunkStore csW, csR, csVerify;
  ProllyHash hBig;
  u8 *pBig = 0;
  sqlite3_vfs psowVfs;
  sqlite3 *dbW = 0, *dbR = 0, *dbVerify = 0;
  ChunkStore *csSql = 0;
  i64 walOff = 0, alignedOff = 0;
  int sectorSize = 4096;
  int has = 0, cnt = 0;
  int rc;

  dlTestRemoveDb(zNew);
  dlTestRemoveDb(zGc);

  /* Part A: brand-new DB with >64MB uncommitted put spills to private temp
  ** spill file (keeping heap bounded without poisoning concurrent readers). */
  pBig = (u8*)calloc(1, CS_PENDING_DRAIN_LIMIT);
  check("c6111_alloc_big", pBig!=0);
  if( !pBig ) return;
  pBig[0] = 0x42;
  pBig[CS_PENDING_DRAIN_LIMIT - 1] = 0x99;

  memset(&csW, 0, sizeof(csW));
  rc = chunkStoreOpen(&csW, 0, zNew, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE);
  check("c6111_new_open_w", rc==SQLITE_OK);
  if( rc==SQLITE_OK ){
    ProllyHash hTail;
    u8 *pGot = 0;
    int nGot = 0;

    rc = chunkStoreLockAndRefresh(&csW);
    check("c6111_new_lock", rc==SQLITE_OK);
    rc = chunkStorePut(&csW, pBig, CS_PENDING_DRAIN_LIMIT, &hBig);
    check("c6111_new_put_big", rc==SQLITE_OK);
    check("c6111_new_spilled_to_temp",
          csW.staging.nRecentUncommitted==1
          && csW.staging.pSpillFile!=0
          && csW.staging.nWriteBuf==0
          && csW.file.iFileSize==0);

    /* Reading spilled chunk back before commit reads from pSpillFile. */
    rc = chunkStoreGet(&csW, &hBig, &pGot, &nGot);
    check("c6111_new_read_spilled_before_commit",
          rc==SQLITE_OK && nGot==CS_PENDING_DRAIN_LIMIT
          && pGot!=0 && pGot[0]==0x42
          && pGot[CS_PENDING_DRAIN_LIMIT - 1]==0x99);
    sqlite3_free(pGot);
    pGot = 0;

    /* Concurrent reader opens brand-new DB while writer holds >64MB spilled. */
    memset(&csR, 0, sizeof(csR));
    rc = chunkStoreOpen(&csR, 0, zNew, SQLITE_OPEN_READONLY | SQLITE_OPEN_CREATE);
    if( rc==SQLITE_CANTOPEN ){
      /* Brand-new file not created yet: cleanly absent, not SQLITE_CORRUPT. */
      check("c6111_new_reader_clean_absent", 1);
    }else{
      check("c6111_new_reader_ok",
            rc==SQLITE_OK && !csR.corruptMidStream && !csR.wal.recoveredMidStream);
      chunkStoreClose(&csR);
    }

    /* Rollback closes temp spill file cleanly and keeps live DB untouched. */
    chunkStoreRollback(&csW);
    check("c6111_new_rollback_closes_spill",
          csW.staging.pSpillFile==0 && csW.staging.nRecentUncommitted==0
          && csW.file.iFileSize==0);

    /* Re-spill + add trailing pending chunk + commit. */
    rc = chunkStorePut(&csW, pBig, CS_PENDING_DRAIN_LIMIT, &hBig);
    check("c6111_new_put_big_again", rc==SQLITE_OK && csW.staging.pSpillFile!=0);
    rc = chunkStorePut(&csW, (const u8*)"after_spill", 11, &hTail);
    check("c6111_new_put_tail", rc==SQLITE_OK);
    rc = chunkStoreCommit(&csW);
    check("c6111_new_commit", rc==SQLITE_OK && csW.staging.pSpillFile==0);

    /* Reading both chunks after commit uses updated live-file offsets. */
    rc = chunkStoreGet(&csW, &hBig, &pGot, &nGot);
    check("c6111_new_read_big_after_commit",
          rc==SQLITE_OK && nGot==CS_PENDING_DRAIN_LIMIT
          && pGot!=0 && pGot[0]==0x42
          && pGot[CS_PENDING_DRAIN_LIMIT - 1]==0x99);
    sqlite3_free(pGot);
    pGot = 0;
    rc = chunkStoreGet(&csW, &hTail, &pGot, &nGot);
    check("c6111_new_read_tail_after_commit",
          rc==SQLITE_OK && nGot==11 && pGot!=0
          && memcmp(pGot, "after_spill", 11)==0);
    sqlite3_free(pGot);
    pGot = 0;

    chunkStoreUnlock(&csW);
    chunkStoreClose(&csW);

    memset(&csVerify, 0, sizeof(csVerify));
    rc = chunkStoreOpen(&csVerify, 0, zNew, SQLITE_OPEN_READONLY);
    check("c6111_new_verify_open", rc==SQLITE_OK && !csVerify.corruptMidStream);
    if( rc==SQLITE_OK ){
      rc = chunkStoreHas(&csVerify, &hBig, &has);
      check("c6111_new_verify_has_big", rc==SQLITE_OK && has==1);
      rc = chunkStoreHas(&csVerify, &hTail, &has);
      check("c6111_new_verify_has_tail", rc==SQLITE_OK && has==1);
      chunkStoreClose(&csVerify);
    }
  }
  free(pBig);
  pBig = 0;

  /* Part B: non-PSOW (>64MB) drain after dolt_gc() must start on a fresh
  ** sector boundary and recover cleanly on reopen. */
  gPsowParentVfs = sqlite3_vfs_find(0);
  check("c6111_parent_vfs", gPsowParentVfs!=0);
  if( !gPsowParentVfs ) goto cleanup_6111;

  psowVfs = *gPsowParentVfs;
  psowVfs.zName = "doltlite_psow_spy_6111";
  psowVfs.szOsFile = (int)sizeof(PsowSpyFile);
  psowVfs.xOpen = psowSpyOpen;
  rc = sqlite3_vfs_register(&psowVfs, 0);
  check("c6111_reg_vfs", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto cleanup_6111;

  gPsowTrackWrites = 0;
  gPsowMinWriteOff = -1;
  rc = sqlite3_open_v2(zGc, &dbW, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE,
                       "doltlite_psow_spy_6111");
  check("c6111_gc_open_w", rc==SQLITE_OK && dbW!=0);
  if( !dbW ) goto cleanup_6111_vfs;

  rc = sqlite3_exec(dbW,
    "CREATE TABLE t(id INTEGER PRIMARY KEY, v BLOB);"
    "INSERT INTO t VALUES(1, zeroblob(100));"
    "SELECT dolt_commit('-Am', 'base');"
    "SELECT dolt_gc();",
    0, 0, 0);
  check("c6111_gc_setup", rc==SQLITE_OK);

  csSql = doltliteGetChunkStore(dbW);
  check("c6111_gc_cs", csSql!=0 && csSql->file.pFile!=0);
  if( csSql && csSql->file.pFile ){
    walOff = csSql->file.iFileSize;
    sectorSize = csClampedSectorSize(csSql->file.pFile);
    alignedOff = walOff;
    if( sectorSize > 1 && (alignedOff % sectorSize)!=0 ){
      alignedOff += sectorSize - (alignedOff % sectorSize);
    }
    check("c6111_gc_unaligned_index",
          sectorSize > 1 && (walOff % sectorSize)!=0 && alignedOff > walOff);

    gPsowMinWriteOff = -1;
    gPsowTrackWrites = 1;
    rc = sqlite3_exec(dbW,
      "BEGIN; INSERT INTO t VALUES(2, randomblob(68000000));",
      0, 0, 0);
    check("c6111_gc_big_insert", rc==SQLITE_OK);
    check("c6111_gc_spilled", csSql->staging.nRecentUncommitted > 0);
    check("c6111_gc_sector_aligned_drain",
          gPsowMinWriteOff >= alignedOff);

    /* Concurrent reader while uncommitted >64MB is drained must see 1 row. */
    rc = sqlite3_open_v2(zGc, &dbR, SQLITE_OPEN_READONLY, 0);
    check("c6111_gc_reader_open", rc==SQLITE_OK && dbR!=0);
    if( dbR ){
      rc = dlQueryInt(dbR, "SELECT count(*) FROM t;", &cnt);
      check("c6111_gc_reader_sees_base", rc==SQLITE_OK && cnt==1);
      sqlite3_close(dbR);
      dbR = 0;
    }

    rc = sqlite3_exec(dbW, "COMMIT;", 0, 0, 0);
    gPsowTrackWrites = 0;
    check("c6111_gc_commit", rc==SQLITE_OK);
    check("c6111_gc_commit_sector_aligned", gPsowMinWriteOff >= alignedOff);
  }
  sqlite3_close(dbW);
  dbW = 0;

  /* Reopen fresh and verify full recovery + integrity. */
  rc = sqlite3_open(zGc, &dbVerify);
  check("c6111_gc_reopen", rc==SQLITE_OK && dbVerify!=0);
  if( dbVerify ){
    int len = 0;
    rc = dlQueryInt(dbVerify, "SELECT count(*) FROM t;", &cnt);
    check("c6111_gc_reopen_rows", rc==SQLITE_OK && cnt==2);
    rc = dlQueryInt(dbVerify, "SELECT length(v) FROM t WHERE id=2;", &len);
    check("c6111_gc_reopen_blob_len", rc==SQLITE_OK && len==68000000);
    sqlite3_close(dbVerify);
    dbVerify = 0;
  }

cleanup_6111_vfs:
  if( dbVerify ) sqlite3_close(dbVerify);
  if( dbR ) sqlite3_close(dbR);
  if( dbW ) sqlite3_close(dbW);
  sqlite3_vfs_unregister(&psowVfs);
  gPsowParentVfs = 0;
cleanup_6111:
  dlTestRemoveDb(zNew);
  dlTestRemoveDb(zGc);
}

/* #6112: csReadDiskRefsHash must check HAS_MOVED and
** chunkStoreReadPublishedBranchWorkingSet must fall back to disk on
** moved/compacted stores instead of stale in-memory committedRefsHash. */
static void testPublishedWorkingSetAfterGcAndMovedInode(void){
  const char *zPath = DOLTLITE_TEST_TMPDIR "/cs_6112_pub_ws_gc.db";
  sqlite3 *dbA = 0, *dbB = 0;
  ChunkStore *csA = 0, *csB = 0;
  ProllyHash wsA, wsBStale, wsPub, diskRefs;
  int foundPub = 0;
  int cnt = 0;
  int rc;

  dlTestRemoveDb(zPath);
  rc = sqlite3_open(zPath, &dbA);
  check("c6112_open_a", rc==SQLITE_OK && dbA!=0);
  rc = sqlite3_open(zPath, &dbB);
  check("c6112_open_b", rc==SQLITE_OK && dbB!=0);
  if( !dbA || !dbB ) goto cleanup_6112;

  rc = sqlite3_exec(dbA,
    "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);"
    "INSERT INTO t VALUES(1, 'v1');"
    "SELECT dolt_commit('-Am', 'c1');",
    0, 0, 0);
  check("c6112_setup", rc==SQLITE_OK);

  /* Pin dbB's snapshot so it keeps the old inode open. */
  rc = sqlite3_exec(dbB, "BEGIN;", 0, 0, 0);
  check("c6112_b_begin", rc==SQLITE_OK);
  rc = dlQueryInt(dbB, "SELECT count(*) FROM t;", &cnt);
  check("c6112_b_read1", rc==SQLITE_OK && cnt==1);

  csA = doltliteGetChunkStore(dbA);
  csB = doltliteGetChunkStore(dbB);
  check("c6112_cs", csA!=0 && csB!=0);
  if( !csA || !csB ) goto cleanup_6112;

  rc = chunkStoreGetBranchWorkingSet(csB, "main", &wsBStale);
  check("c6112_b_stale_ws", rc==SQLITE_OK);

  /* Peer updates working set and runs dolt_gc() (new compacted inode,
  ** nWalData == 0, and dbB's fd is now moved). */
  rc = sqlite3_exec(dbA,
    "INSERT INTO t VALUES(2, 'peer_ws_update');"
    "SELECT dolt_gc();",
    0, 0, 0);
  check("c6112_a_update_and_gc", rc==SQLITE_OK);
  rc = chunkStoreGetBranchWorkingSet(csA, "main", &wsA);
  check("c6112_a_new_ws", rc==SQLITE_OK && prollyHashCompare(&wsA, &wsBStale)!=0);

  /* csReadDiskRefsHash on moved fd must return 0. */
  check("c6112_read_disk_refs_moved_zero", csReadDiskRefsHash(csB, &diskRefs)==0);

  /* chunkStoreReadPublishedBranchWorkingSet must read true disk WS, not stale
  ** in-memory committedRefsHash. */
  rc = chunkStoreReadPublishedBranchWorkingSet(csB, "main", &wsPub, &foundPub);
  check("c6112_pub_ws_matches_peer",
        rc==SQLITE_OK && foundPub==1 && prollyHashCompare(&wsPub, &wsA)==0);

  /* Also verify on an unmoved compacted handle, whose WAL holds only its
  ** index and whose committedRefsHash is stale relative to a compacted
  ** replacement. */
  check("c6112_a_compacted", csA->index.lazy.active && csA->wal.nCheckpointRun==1
        && csA->wal.iCheckpointDataEnd==csA->wal.iWalOffset);
  rc = chunkStoreReadPublishedBranchWorkingSet(csA, "main", &wsPub, &foundPub);
  check("c6112_compacted_pub_ws_ok",
        rc==SQLITE_OK && foundPub==1 && prollyHashCompare(&wsPub, &wsA)==0);

  sqlite3_exec(dbB, "ROLLBACK;", 0, 0, 0);

cleanup_6112:
  if( dbB ) sqlite3_close(dbB);
  if( dbA ) sqlite3_close(dbA);
  dlTestRemoveDb(zPath);
}

#ifndef _WIN32
/* #6114: Read-only connection without write permission on DB directory or
** .db-lock must still follow dolt_gc() compaction instead of latching
** movedReadOnly on the unlinked inode. */
static void testReadOnlyConnInUnwritableDirFollowsGc(void){
  const char *zDir = DOLTLITE_TEST_TMPDIR "/cs_6114_ro_dir";
  char zPath[600];
  char zLock[600];
  sqlite3 *dbW = 0, *dbR = 0;
  ChunkStore *csR = 0;
  int cnt = 0;
  int rc;

  if( geteuid()==0 ){
    /* Root bypasses POSIX directory permission checks. */
    return;
  }

  snprintf(zPath, sizeof(zPath), "%s/test.db", zDir);
  snprintf(zLock, sizeof(zLock), "%s/.test.db-lock", zDir);
  chmod(zDir, 0755);
  chmod(zLock, 0644);
  dlTestRemoveDb(zPath);
  rmdir(zDir);

  check("c6114_mkdir", mkdir(zDir, 0755)==0);

  rc = sqlite3_open(zPath, &dbW);
  check("c6114_open_w", rc==SQLITE_OK && dbW!=0);
  if( !dbW ) goto cleanup_6114;

  rc = sqlite3_exec(dbW,
    "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);"
    "INSERT INTO t VALUES(1, 'v1');"
    "SELECT dolt_commit('-Am', 'c1');",
    0, 0, 0);
  check("c6114_setup", rc==SQLITE_OK);

  rc = sqlite3_open_v2(zPath, &dbR, SQLITE_OPEN_READONLY, 0);
  check("c6114_open_r", rc==SQLITE_OK && dbR!=0);
  if( !dbR ) goto cleanup_6114;

  rc = dlQueryInt(dbR, "SELECT count(*) FROM t;", &cnt);
  check("c6114_r_initial", rc==SQLITE_OK && cnt==1);

  /* Writer adds row 2, commits, and runs dolt_gc() (replacing inode). */
  rc = sqlite3_exec(dbW,
    "INSERT INTO t VALUES(2, 'v2');"
    "SELECT dolt_commit('-Am', 'c2');"
    "SELECT dolt_gc();",
    0, 0, 0);
  check("c6114_w_gc", rc==SQLITE_OK);
  sqlite3_close(dbW);
  dbW = 0;

  /* Remove write permission on both .db-lock and directory. */
  chmod(zLock, 0444);
  chmod(zDir, 0555);

  rc = dlQueryInt(dbR, "SELECT count(*) FROM t;", &cnt);
  check("c6114_r_follows_gc_ro_dir", rc==SQLITE_OK && cnt==2);
  csR = doltliteGetChunkStore(dbR);
  check("c6114_r_not_moved_readonly", csR!=0 && csR->movedReadOnly==0);

cleanup_6114:
  chmod(zDir, 0755);
  chmod(zLock, 0644);
  if( dbR ) sqlite3_close(dbR);
  if( dbW ) sqlite3_close(dbW);
  dlTestRemoveDb(zPath);
  rmdir(zDir);
}
#endif

/* #6116: csReadManifest must enforce INT_MAX bounds on nChunks / nIndexSize
** and iIndexOffset >= CHUNK_MANIFEST_SIZE on a sealed offset-0 header. */
static void testLegacyManifestIntMaxAndIndexOffsetBounds(void){
  const char *zPath = DOLTLITE_TEST_TMPDIR "/cs_6116_legacy_hdr.db";
  u8 aHdr[CHUNK_MANIFEST_SIZE];
  ChunkStore cs;
  ProllyHash hDummy;
  u8 *pOut = 0;
  int nOut = 0;
  int i, rc;

  memset(&hDummy, 0x11, sizeof(hDummy));

  for(i=0; i<5; i++){
    FILE *f;
    dlTestRemoveDb(zPath);
    memset(aHdr, 0, sizeof(aHdr));
    CS_WRITE_U32(aHdr + CS_MANIFEST_MAGIC_OFF, CHUNK_STORE_MAGIC);
    CS_WRITE_U32(aHdr + CS_MANIFEST_VERSION_OFF, CHUNK_STORE_VERSION);
    if( i==0 ){
      /* nChunks > INT_MAX (would become negative int). */
      CS_WRITE_U32(aHdr + CS_MANIFEST_CHUNK_COUNT_OFF, 0x80000000u);
      CS_WRITE_I64(aHdr + CS_MANIFEST_INDEX_OFFSET_OFF, 0);
      CS_WRITE_U32(aHdr + CS_MANIFEST_INDEX_SIZE_OFF, 0);
      CS_WRITE_I64(aHdr + CS_MANIFEST_WAL_OFFSET_OFF, CHUNK_MANIFEST_SIZE);
    }else if( i==1 ){
      /* nIndexSize > 0 with iIndexOffset < CHUNK_MANIFEST_SIZE. */
      CS_WRITE_U32(aHdr + CS_MANIFEST_CHUNK_COUNT_OFF, 1);
      CS_WRITE_I64(aHdr + CS_MANIFEST_INDEX_OFFSET_OFF, 64);
      CS_WRITE_U32(aHdr + CS_MANIFEST_INDEX_SIZE_OFF, CHUNK_INDEX_ENTRY_SIZE);
      CS_WRITE_I64(aHdr + CS_MANIFEST_WAL_OFFSET_OFF, CHUNK_MANIFEST_SIZE);
    }else if( i==2 ){
      /* nIndexSize > INT_MAX. */
      CS_WRITE_U32(aHdr + CS_MANIFEST_CHUNK_COUNT_OFF, 1);
      CS_WRITE_I64(aHdr + CS_MANIFEST_INDEX_OFFSET_OFF, CHUNK_MANIFEST_SIZE);
      CS_WRITE_U32(aHdr + CS_MANIFEST_INDEX_SIZE_OFF, 0x80000000u);
      CS_WRITE_I64(aHdr + CS_MANIFEST_WAL_OFFSET_OFF, (i64)0x80000100u);
    }else if( i==3 ){
      /* An index size whose low half alone would pass. */
      CS_WRITE_U32(aHdr + CS_MANIFEST_CHUNK_COUNT_OFF, 1);
      CS_WRITE_I64(aHdr + CS_MANIFEST_INDEX_OFFSET_OFF, CHUNK_MANIFEST_SIZE);
      CS_WRITE_I64(aHdr + CS_MANIFEST_INDEX_SIZE_OFF,
                   ((i64)1<<32) + CHUNK_INDEX_ENTRY_SIZE);
      CS_WRITE_I64(aHdr + CS_MANIFEST_WAL_OFFSET_OFF,
                   ((i64)1<<33));
    }else{
      /* A format flag this build does not know. */
      CS_WRITE_I64(aHdr + CS_MANIFEST_WAL_OFFSET_OFF, CHUNK_MANIFEST_SIZE);
      CS_WRITE_U32(aHdr + CS_MANIFEST_FLAGS_OFF, 1);
    }

    csManifestSeal(aHdr, 0);
    f = fopen(zPath, "wb");
    check("c6116_fopen", f!=0);
    if( f ){
      fwrite(aHdr, 1, sizeof(aHdr), f);
      fclose(f);
    }

    memset(&cs, 0, sizeof(cs));
    rc = chunkStoreOpen(&cs, 0, zPath, SQLITE_OPEN_READWRITE);
    if( i==4 ){
      check("manifest_unknown_flag_refused",
            rc==SQLITE_NOTADB || (rc==SQLITE_OK && cs.notADatabase));
      if( rc==SQLITE_OK ) chunkStoreClose(&cs);
      dlTestRemoveDb(zPath);
      continue;
    }
    check("c6116_open_marks_corrupt",
          rc==SQLITE_CORRUPT
          || (rc==SQLITE_OK && cs.corruptHeader && cs.corruptMidStream
              && cs.index.nChunks >= 0));
    if( rc==SQLITE_OK ){
      check("c6116_get_corrupt",
            chunkStoreGet(&cs, &hDummy, &pOut, &nOut)==SQLITE_CORRUPT);
      check("c6116_commit_corrupt", chunkStoreCommit(&cs)==SQLITE_CORRUPT);
      sqlite3_free(pOut);
      pOut = 0;
      chunkStoreClose(&cs);
    }
    dlTestRemoveDb(zPath);
  }
}

/* #6118: Incremental tail refresh (bTailMode == 1) must scan up to
** CS_WAL_SCAN_MAX in csWalTailIsZero so >4KB mid-stream zero corruption
** followed by valid commits is detected as SQLITE_CORRUPT. */
static void testIncrementalTailRefreshDetectsLargeZeroHole(void){
  const char *zPath = DOLTLITE_TEST_TMPDIR "/cs_6118_incr_zero_hole.db";
  ChunkStore csW, csR;
  ProllyHash h1, h2, h3, h4;
  u8 aBig[12288];
  i64 offAfter2 = 0, offAfter3 = 0;
  int changed = 0;
  u8 *pOut = 0;
  int nOut = 0;
  int rc;

  dlTestRemoveDb(zPath);
  memset(&csW, 0, sizeof(csW));
  memset(&csR, 0, sizeof(csR));

  rc = chunkStoreOpen(&csW, 0, zPath, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE);
  check("c6118_open_w", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) return;

  /* Commit 1: baseline seen by csR. */
  rc = chunkStorePut(&csW, (const u8*)"commit1", 7, &h1);
  check("c6118_put1", rc==SQLITE_OK);
  rc = chunkStoreCommit(&csW);
  check("c6118_commit1", rc==SQLITE_OK);

  rc = chunkStoreOpen(&csR, 0, zPath, SQLITE_OPEN_READONLY);
  check("c6118_open_r", rc==SQLITE_OK && !csR.corruptMidStream);
  if( rc!=SQLITE_OK ){
    chunkStoreClose(&csW);
    dlTestRemoveDb(zPath);
    return;
  }

  /* Commit 2 (valid prefix of tail so csTailHasRecord sees nonzero bytes). */
  memset(aBig, 0x22, sizeof(aBig));
  rc = chunkStorePut(&csW, aBig, 1024, &h2);
  check("c6118_put2", rc==SQLITE_OK);
  rc = chunkStoreCommit(&csW);
  check("c6118_commit2", rc==SQLITE_OK);
  offAfter2 = csW.file.iFileSize;

  /* Commit 3 (>8KB so zeroing it exceeds the old 4097-byte probe!). */
  memset(aBig, 0x33, sizeof(aBig));
  rc = chunkStorePut(&csW, aBig, (int)sizeof(aBig), &h3);
  check("c6118_put3", rc==SQLITE_OK);
  rc = chunkStoreCommit(&csW);
  check("c6118_commit3", rc==SQLITE_OK);
  offAfter3 = csW.file.iFileSize;

  /* Commit 4 (valid sealed commit AFTER the zeroed commit 3). */
  memset(aBig, 0x44, sizeof(aBig));
  rc = chunkStorePut(&csW, aBig, 1024, &h4);
  check("c6118_put4", rc==SQLITE_OK);
  rc = chunkStoreCommit(&csW);
  check("c6118_commit4", rc==SQLITE_OK);

  /* Zero out all bytes of commit 3 on disk (offAfter3 - offAfter2 > 12KB). */
  {
    i64 holeLen = offAfter3 - offAfter2;
    u8 *pZeros = (u8*)calloc(1, (size_t)holeLen);
    check("c6118_hole_gt_8kb", holeLen > 8192 && pZeros!=0);
    if( pZeros ){
      rc = sqlite3OsWrite(csW.file.pFile, pZeros, (int)holeLen, offAfter2);
      check("c6118_zero_commit3", rc==SQLITE_OK);
      free(pZeros);
    }
  }
  chunkStoreClose(&csW);

  /* Trigger incremental tail refresh on csR: must detect mid-stream
  ** corruption instead of silently stopping at commit 2. */
  rc = chunkStoreRefreshIfChanged(&csR, &changed);
  check("c6118_refresh_poisoned",
        rc==SQLITE_CORRUPT
        || (rc==SQLITE_OK && csR.corruptMidStream==1
            && csR.wal.recoveredMidStream==1));
  check("c6118_get_returns_corrupt",
        chunkStoreGet(&csR, &h1, &pOut, &nOut)==SQLITE_CORRUPT);
  sqlite3_free(pOut);

  chunkStoreClose(&csR);
  dlTestRemoveDb(zPath);
}

static void testChunkIndexBloomNoFalseNegativesAndOom(void){
  ChunkStore cs;
  ProllyHash aPresent[1050];
  ProllyHash hAbsent;
  int nPresent = 0;
  int i, has, rc;
  sqlite3_int64 memBefore;

  memBefore = sqlite3_memory_used();
  memset(&cs, 0, sizeof(cs));
  rc = chunkStoreOpen(&cs, 0, ":memory:", SQLITE_OPEN_CREATE);
  check("bloom_open", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) return;

  /* 1. Initial commit >= CS_INDEX_BLOOM_MIN triggers Bloom build on lookup. */
  for(i=0; i<128; i++){
    rc = putI(&cs, i, &aPresent[nPresent++]);
    if( rc!=SQLITE_OK ) break;
  }
  check("bloom_put_128", rc==SQLITE_OK && chunkStoreCommit(&cs)==SQLITE_OK);
  has = 0;
  rc = chunkStoreHas(&cs, &aPresent[0], &has);
  check("bloom_built", rc==SQLITE_OK && has==1 && cs.index.aBloom!=0);

  /* 2. Small incremental merge (<= 32 pending) updates Bloom in-place. */
  for(i=128; i<138; i++){
    rc = putI(&cs, i, &aPresent[nPresent++]);
    if( rc!=SQLITE_OK ) break;
  }
  check("bloom_inc_commit", rc==SQLITE_OK && chunkStoreCommit(&cs)==SQLITE_OK);
  check("bloom_kept_after_inc",
        cs.index.aBloom!=0 && cs.index.pBloomFor==cs.index.aIndex
        && cs.index.nBloomFor==cs.index.nIndex);

  /* 3. Large merge grows beyond load threshold -> invalidates and rebuilds. */
  for(i=138; i<438; i++){
    rc = putI(&cs, i, &aPresent[nPresent++]);
    if( rc!=SQLITE_OK ) break;
  }
  check("bloom_grow_commit", rc==SQLITE_OK && chunkStoreCommit(&cs)==SQLITE_OK);

  for(i=0; i<nPresent; i++){
    has = 0;
    rc = chunkStoreHas(&cs, &aPresent[i], &has);
    if( rc!=SQLITE_OK || has!=1 ) break;
  }
  check("bloom_all_438_present", i==nPresent);

  for(i=0; i<128; i++){
    u8 a[4];
    a[0] = (u8)(i+50000); a[1] = (u8)((i+50000)>>8);
    a[2] = (u8)((i+50000)>>16); a[3] = (u8)((i+50000)>>24);
    prollyHashCompute(a, 4, &hAbsent);
    has = 1;
    rc = chunkStoreHas(&cs, &hAbsent, &has);
    if( rc!=SQLITE_OK || has!=0 ) break;
  }
  check("bloom_absent_not_found", i==128);

  /* 4. OOM during Bloom rebuild falls back cleanly with zero false negatives. */
  for(i=438; i<1038; i++){
    rc = putI(&cs, i, &aPresent[nPresent++]);
    if( rc!=SQLITE_OK ) break;
  }
  check("bloom_pre_oom_commit", rc==SQLITE_OK && chunkStoreCommit(&cs)==SQLITE_OK);
  gFailMallocCountdown = 1;
  has = 0;
  rc = chunkStoreHas(&cs, &aPresent[1037], &has);
  gFailMallocCountdown = 0;
  check("bloom_oom_fallback_hit", rc==SQLITE_OK && has==1 && cs.index.aBloom==0);

  for(i=0; i<nPresent; i++){
    has = 0;
    rc = chunkStoreHas(&cs, &aPresent[i], &has);
    if( rc!=SQLITE_OK || has!=1 ) break;
  }
  check("bloom_oom_all_1038_present", i==nPresent);

  /* 5. Next commit recovers Bloom allocation cleanly. */
  rc = putI(&cs, 1038, &aPresent[nPresent++]);
  check("bloom_recover_commit", rc==SQLITE_OK && chunkStoreCommit(&cs)==SQLITE_OK);
  has = 0;
  rc = chunkStoreHas(&cs, &aPresent[1038], &has);
  check("bloom_recovered", rc==SQLITE_OK && has==1 && cs.index.aBloom!=0);

  /* 6. Clearing index frees Bloom. */
  chunkIndexReplaceEntries(&cs.index, 0, 0);
  check("bloom_freed_on_clear", cs.index.aBloom==0);

  chunkStoreClose(&cs);
  check("bloom_no_leak", sqlite3_memory_used()==memBefore);
}

static void testMemSegFixedSegmentSealRollbackAndOom(void){
  ChunkStore cs;
  ProllyHash aCommitted[210];
  ProllyHash hRolledBack;
  u8 buf[4096];
  u8 *pGot = 0;
  int nGot = 0;
  int i, j, has, rc;
  sqlite3_int64 memBefore;

  memBefore = sqlite3_memory_used();
  memset(&cs, 0, sizeof(cs));
  rc = chunkStoreOpen(&cs, 0, ":memory:", SQLITE_OPEN_CREATE);
  check("mseg_open", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) return;

  /* Stage 200 x 4 KB chunks in one txn -> seals multiple segments mid-txn. */
  for(i=0; i<200; i++){
    memset(buf, (u8)(i & 0xff), sizeof(buf));
    buf[0] = (u8)(i & 0xff);
    buf[1] = (u8)((i >> 8) & 0xff);
    rc = chunkStorePut(&cs, buf, (int)sizeof(buf), &aCommitted[i]);
    if( rc!=SQLITE_OK ) break;
  }
  check("mseg_stage_200", rc==SQLITE_OK && cs.staging.nMemSeg>=4);

  /* Pending chunks in earlier sealed segments must be readable before commit. */
  rc = chunkStoreGet(&cs, &aCommitted[0], &pGot, &nGot);
  check("mseg_pending_early_get",
        rc==SQLITE_OK && nGot==4096 && pGot[0]==0 && pGot[4095]==0);
  sqlite3_free(pGot);
  pGot = 0;
  rc = chunkStoreGet(&cs, &aCommitted[199], &pGot, &nGot);
  check("mseg_pending_late_get",
        rc==SQLITE_OK && nGot==4096 && pGot[0]==199 && pGot[4095]==199);
  sqlite3_free(pGot);
  pGot = 0;

  rc = chunkStoreCommit(&cs);
  check("mseg_commit_200", rc==SQLITE_OK);

  /* Borrow committed chunks and verify CHUNK_STORE_BORROW_PAD trailing zeros. */
  for(i=0; i<200; i+=99){
    const u8 *pBorrow = 0;
    void *pSeg = 0;
    int nBorrow = 0;
    int padOk = 1;
    rc = chunkStoreBorrow(&cs, &aCommitted[i], &pBorrow, &nBorrow, &pSeg);
    if( rc==SQLITE_OK ){
      for(j=0; j<CHUNK_STORE_BORROW_PAD; j++){
        if( pBorrow[nBorrow + j]!=0 ) padOk = 0;
      }
      chunkStoreBorrowRelease(pSeg);
    }
    check(i==0 ? "mseg_borrow_0" : "mseg_borrow_mid",
          rc==SQLITE_OK && nBorrow==4096 && padOk);
  }

  /* Follow-up tiny commits exercise warm buffer retention in csMemSeal. */
  for(i=0; i<5; i++){
    u8 smallBuf[256];
    memset(smallBuf, (u8)(0xa0 + i), sizeof(smallBuf));
    rc = chunkStorePut(&cs, smallBuf, (int)sizeof(smallBuf), &aCommitted[200+i]);
    if( rc==SQLITE_OK ) rc = chunkStoreCommit(&cs);
    if( rc!=SQLITE_OK ) break;
  }
  check("mseg_small_followups", rc==SQLITE_OK);

  /* Stage across segments then rollback; committed survive, rolled-back gone. */
  for(i=0; i<160; i++){
    memset(buf, (u8)((i + 50) & 0xff), sizeof(buf));
    buf[0] = (u8)(i & 0xff);
    buf[1] = 0x77;
    rc = chunkStorePut(&cs, buf, (int)sizeof(buf), i==0 ? &hRolledBack : 0);
    if( rc!=SQLITE_OK ) break;
  }
  check("mseg_stage_for_rb", rc==SQLITE_OK);
  chunkStoreRollback(&cs);
  has = 1;
  rc = chunkStoreHas(&cs, &hRolledBack, &has);
  check("mseg_rb_absent", rc==SQLITE_OK && has==0);
  has = 0;
  rc = chunkStoreHas(&cs, &aCommitted[204], &has);
  check("mseg_committed_survives_rb", rc==SQLITE_OK && has==1);

  /* OOM allocating a new segment leaves store intact and leak-free. */
  {
    int nBig = 1024*1024 + 64;
    u8 *pBig = (u8*)malloc((size_t)nBig);
    check("mseg_oom_alloc_big", pBig!=0);
    if( pBig ){
      memset(pBig, 0x5a, (size_t)nBig);
      gFailMallocCountdown = 1;
      rc = chunkStorePut(&cs, pBig, nBig, 0);
      gFailMallocCountdown = 0;
      check("mseg_oom_put", rc==SQLITE_NOMEM);
      free(pBig);
    }
  }
  rc = chunkStoreGet(&cs, &aCommitted[0], &pGot, &nGot);
  check("mseg_intact_after_oom", rc==SQLITE_OK && nGot==4096 && pGot[0]==0);
  sqlite3_free(pGot);

  chunkStoreClose(&cs);
  check("mseg_no_leak", sqlite3_memory_used()==memBefore);
}

static void testNodeBuilderSlopAndFastPath(void){
  ProllyNodeBuilder b;
  ProllyNode node;
  u8 *pOut = 0;
  int nOut = 0;
  int i, j, rc, slopOk;
  sqlite3_int64 memBefore = sqlite3_memory_used();

  /* Empty leaf slop check. */
  prollyNodeBuilderInit(&b, 0, PROLLY_NODE_INTKEY);
  rc = prollyNodeBuilderFinish(&b, &pOut, &nOut);
  slopOk = 1;
  if( rc==SQLITE_OK ){
    for(j=0; j<PROLLY_NODE_BUFFER_SLOP; j++){
      if( pOut[nOut + j]!=0 ) slopOk = 0;
    }
  }
  check("nb_empty_slop", rc==SQLITE_OK && nOut==8 && slopOk
        && sqlite3_msize(pOut)>=nOut + PROLLY_NODE_BUFFER_SLOP);
  sqlite3_free(pOut);
  pOut = 0;

  /* 120-item leaf exercising prollyNodeBuilderAdd fast-path + slop check. */
  prollyNodeBuilderReset(&b);
  for(i=0; i<120; i++){
    u8 k[8], v[32];
    prollyEncodeIntKey(i + 1, k);
    memset(v, (u8)i, sizeof(v));
    rc = prollyNodeBuilderAdd(&b, k, 8, v, 32);
    if( rc!=SQLITE_OK ) break;
  }
  check("nb_add_120", rc==SQLITE_OK);
  rc = prollyNodeBuilderFinish(&b, &pOut, &nOut);
  slopOk = 1;
  if( rc==SQLITE_OK ){
    for(j=0; j<PROLLY_NODE_BUFFER_SLOP; j++){
      if( pOut[nOut + j]!=0 ) slopOk = 0;
    }
    rc = prollyNodeParse(&node, pOut, nOut);
  }
  check("nb_leaf_slop_and_parse",
        rc==SQLITE_OK && slopOk && node.nItems==120
        && sqlite3_msize(pOut)>=nOut + PROLLY_NODE_BUFFER_SLOP
        && prollyNodeIntKey(&node, 0)==1
        && prollyNodeIntKey(&node, 119)==120);
  sqlite3_free(pOut);
  prollyNodeBuilderFree(&b);
  check("nb_no_leak", sqlite3_memory_used()==memBefore);
}

static ProllyHash makePseudoHash(u32 seed){
  u8 buf[8];
  ProllyHash h;
  buf[0] = (u8)(seed);
  buf[1] = (u8)(seed >> 8);
  buf[2] = (u8)(seed >> 16);
  buf[3] = (u8)(seed >> 24);
  buf[4] = (u8)(seed * 17U);
  buf[5] = (u8)(seed * 31U);
  buf[6] = (u8)(seed * 131U);
  buf[7] = (u8)(seed ^ 0xa5U);
  prollyHashCompute(buf, (int)sizeof(buf), &h);
  return h;
}

static int verifyMergeStrictlySorted(
  const ChunkIndexEntry *a,
  int n
){
  int i;
  for(i=1; i<n; i++){
    if( prollyHashCompare(&a[i-1].hash, &a[i].hash)>=0 ) return 0;
  }
  return 1;
}

static void testMergeIndexRadixSortAndEdgeCases(void){
  ChunkStore cs;
  ChunkIndexEntry *aIdx = 0;
  ChunkIndexEntry *aPend = 0;
  ChunkIndexEntry *aMerged = 0;
  int nMerged = 0;
  int i, rc;
  sqlite3_int64 memBefore = sqlite3_memory_used();

  /* 1. Empty merge. */
  memset(&cs, 0, sizeof(cs));
  rc = csMergeIndex(&cs, &aMerged, &nMerged);
  check("radix_empty", rc==SQLITE_OK && aMerged==0 && nMerged==0);

  /* 2. Large radix merge with nIndex == 0 (in-place aMerged path) + dups. */
  aPend = (ChunkIndexEntry*)sqlite3_malloc(2100 * (int)sizeof(ChunkIndexEntry));
  check("radix_alloc_pend", aPend!=0);
  if( !aPend ) return;
  for(i=0; i<2000; i++){
    aPend[i].hash = makePseudoHash((u32)(i + 1));
    aPend[i].offset = 1000 + i;
    aPend[i].size = 4096;
  }
  for(i=0; i<100; i++){
    aPend[2000 + i].hash = aPend[i * 17].hash;
    aPend[2000 + i].offset = 900000 + i;
    aPend[2000 + i].size = 4096;
  }
  cs.staging.aPending = aPend;
  cs.staging.nPending = 2100;
  rc = csMergeIndex(&cs, &aMerged, &nMerged);
  check("radix_empty_idx_rc",
        rc==SQLITE_OK && nMerged==2000 && verifyMergeStrictlySorted(aMerged, nMerged));
  if( rc==SQLITE_OK && nMerged==2000 ){
    int dupOk = 1;
    for(i=0; i<100; i++){
      int pos = csSearchIndex(aMerged, nMerged, &aPend[i * 17].hash);
      if( pos<0 || aMerged[pos].offset!=900000 + i ) dupOk = 0;
    }
    check("radix_empty_idx_dedup_max_off", dupOk);
  }
  sqlite3_free(aMerged);
  aMerged = 0;

  /* 3. Large radix merge into non-empty sorted aIndex (with overlap + tail). */
  aIdx = (ChunkIndexEntry*)sqlite3_malloc(600 * (int)sizeof(ChunkIndexEntry));
  check("radix_alloc_idx", aIdx!=0);
  if( !aIdx ){ sqlite3_free(aPend); return; }
  for(i=0; i<600; i++){
    aIdx[i].hash = makePseudoHash((u32)(1800 + i));
    aIdx[i].offset = 50 + i;
    aIdx[i].size = 2048;
  }
  qsort(aIdx, 600, sizeof(ChunkIndexEntry), csIndexEntryCmp);
  cs.index.aIndex = aIdx;
  cs.index.nIndex = 600;
  cs.staging.aPending = aPend;
  cs.staging.nPending = 2100;
  rc = csMergeIndex(&cs, &aMerged, &nMerged);
  /* 1..2000 in pend, 1800..2399 in idx -> 201 overlap -> 2399 unique. */
  check("radix_nonempty_idx_rc",
        rc==SQLITE_OK && nMerged==2399 && verifyMergeStrictlySorted(aMerged, nMerged));
  if( rc==SQLITE_OK && nMerged==2399 ){
    ProllyHash hOv = makePseudoHash(1900);
    int pos = csSearchIndex(aMerged, nMerged, &hOv);
    check("radix_pending_shadows_idx", pos>=0 && aMerged[pos].offset>=1000);
  }
  sqlite3_free(aMerged);
  aMerged = 0;

  /* 4. Adversarial: 300 entries all sharing byte 0 (qsort bucket fallback)
  **    plus entries sharing bytes 0..7 and 0..15 (tests csHashCmpTail). */
  for(i=0; i<300; i++){
    memset(&aPend[i].hash, 0, sizeof(ProllyHash));
    aPend[i].hash.data[0] = 0xab;
    aPend[i].hash.data[1] = (u8)((i < 50) ? 0x11 : (i & 0xff));
    aPend[i].hash.data[8] = (u8)((i < 25) ? 0x22 : ((299 - i) & 0xff));
    aPend[i].hash.data[19] = (u8)((299 - i) & 0xff);
    aPend[i].offset = 500 + i;
    aPend[i].size = 128;
  }
  cs.index.aIndex = aIdx;
  cs.index.nIndex = 600;
  cs.staging.aPending = aPend;
  cs.staging.nPending = 300;
  rc = csMergeIndex(&cs, &aMerged, &nMerged);
  check("radix_adversarial_same_msb",
        rc==SQLITE_OK && nMerged==900 && verifyMergeStrictlySorted(aMerged, nMerged));
  sqlite3_free(aMerged);
  aMerged = 0;

  /* 5. >= 64 pending that dedup down to <= 32 unique (radix -> lowerBound path). */
  for(i=0; i<120; i++){
    aPend[i].hash = makePseudoHash((u32)(5000 + (i % 10)));
    aPend[i].offset = 100 + i;
    aPend[i].size = 64;
  }
  cs.staging.nPending = 120;
  rc = csMergeIndex(&cs, &aMerged, &nMerged);
  check("radix_dedup_to_small_path",
        rc==SQLITE_OK && nMerged==610 && verifyMergeStrictlySorted(aMerged, nMerged));
  sqlite3_free(aMerged);
  aMerged = 0;

  /* 6. OOM during csMergeIndex propagates SQLITE_NOMEM with zero leaks. */
  gFailMallocCountdown = 1;
  rc = csMergeIndex(&cs, &aMerged, &nMerged);
  gFailMallocCountdown = 0;
  check("radix_oom_nomem", rc==SQLITE_NOMEM && aMerged==0 && nMerged==0);

  sqlite3_free(aIdx);
  sqlite3_free(aPend);
  check("radix_no_leak", sqlite3_memory_used()==memBefore);
}

static void testFileSegWriteBufCommitRollbackAndOom(void){
  const char *zPath = DOLTLITE_TEST_TMPDIR "/test_file_seg_wb.db";
  ChunkStore cs;
  ProllyHash *aHash = 0;
  ProllyHash hSparse, hRb, hEdge, hSmall;
  u8 buf[4096];
  u8 *pGot = 0;
  int nGot = 0, nPhys = 0;
  int i, rc, has;
  sqlite3_int64 memBefore;

  dlTestRemoveDb(zPath);
  memBefore = sqlite3_memory_used();
  aHash = (ProllyHash*)sqlite3_malloc(800 * (int)sizeof(ProllyHash));
  check("fseg_alloc_hashes", aHash!=0);
  if( !aHash ) return;

  memset(&cs, 0, sizeof(cs));
  rc = chunkStoreOpen(&cs, 0, zPath, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE);
  check("fseg_open", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ){ sqlite3_free(aHash); return; }

  /* 1. Stage 800 x 4 KiB (~3.2 MiB) -> seals >= 3 segments on file-backed store. */
  for(i=0; i<800; i++){
    memset(buf, (u8)(i & 0xff), sizeof(buf));
    buf[0] = (u8)(i & 0xff);
    buf[1] = (u8)((i >> 8) & 0xff);
    buf[2] = 0x3c;
    rc = chunkStorePut(&cs, buf, (int)sizeof(buf), &aHash[i]);
    if( rc!=SQLITE_OK ) break;
  }
  check("fseg_stage_800", rc==SQLITE_OK && cs.staging.nMemSeg>=3);

  /* Read back pending chunks across early, middle, and active segments before commit. */
  for(i=0; i<800; i+=399){
    pGot = 0; nGot = 0;
    rc = chunkStoreGet(&cs, &aHash[i], &pGot, &nGot);
    check(i==0 ? "fseg_get_seg0" : (i<500 ? "fseg_get_mid" : "fseg_get_active"),
          rc==SQLITE_OK && nGot==4096
          && pGot[0]==(u8)(i & 0xff) && pGot[1]==(u8)((i >> 8) & 0xff));
    sqlite3_free(pGot);
  }

  /* Commit, verify segments reset, reopen from disk and verify all 800 chunks. */
  rc = chunkStoreCommit(&cs);
  check("fseg_commit_800", rc==SQLITE_OK && cs.staging.nMemSeg==0
        && cs.staging.iMemBase==0 && cs.staging.nWriteBuf==0);
  chunkStoreClose(&cs);

  memset(&cs, 0, sizeof(cs));
  rc = chunkStoreOpen(&cs, 0, zPath, SQLITE_OPEN_READWRITE);
  check("fseg_reopen", rc==SQLITE_OK);
  if( rc==SQLITE_OK ){
    int allOk = 1;
    for(i=0; i<800; i++){
      pGot = 0; nGot = 0;
      rc = chunkStoreGet(&cs, &aHash[i], &pGot, &nGot);
      if( rc!=SQLITE_OK || nGot!=4096
       || pGot[0]!=(u8)(i & 0xff) || pGot[1]!=(u8)((i >> 8) & 0xff) ){
        allOk = 0;
        sqlite3_free(pGot);
        break;
      }
      sqlite3_free(pGot);
    }
    check("fseg_reopen_verify_800", allOk);
  }

  /* 2. Multi-segment commit mixing normal + sparse zero-tail chunks. */
  for(i=0; i<300; i++){
    memset(buf, (u8)((i + 11) & 0xff), sizeof(buf));
    buf[0] = (u8)(i & 0xff); buf[1] = (u8)((i >> 8) & 0xff); buf[2] = 0x55;
    rc = chunkStorePut(&cs, buf, (int)sizeof(buf), 0);
    if( rc!=SQLITE_OK ) break;
  }
  if( rc==SQLITE_OK ){
    u8 prefix[64];
    memset(prefix, 0x7e, sizeof(prefix));
    rc = chunkStorePutSparse(&cs, prefix, (int)sizeof(prefix), 65536, &hSparse);
  }
  for(i=300; rc==SQLITE_OK && i<600; i++){
    memset(buf, (u8)((i + 11) & 0xff), sizeof(buf));
    buf[0] = (u8)(i & 0xff); buf[1] = (u8)((i >> 8) & 0xff); buf[2] = 0x55;
    rc = chunkStorePut(&cs, buf, (int)sizeof(buf), 0);
  }
  check("fseg_sparse_staged", rc==SQLITE_OK && cs.staging.nMemSeg>=2);
  pGot = 0; nGot = 0; nPhys = 0;
  rc = chunkStoreGetSparse(&cs, &hSparse, &pGot, &nGot, &nPhys);
  check("fseg_sparse_pending_get",
        rc==SQLITE_OK && nGot==65600 && nPhys==64 && pGot[0]==0x7e);
  sqlite3_free(pGot);
  rc = chunkStoreCommit(&cs);
  check("fseg_sparse_commit", rc==SQLITE_OK);
  pGot = 0; nGot = 0;
  rc = chunkStoreGet(&cs, &hSparse, &pGot, &nGot);
  check("fseg_sparse_post_commit_get",
        rc==SQLITE_OK && nGot==65600 && pGot[0]==0x7e && pGot[65599]==0);
  sqlite3_free(pGot);

  /* 3. Multi-segment rollback followed by clean small commit. */
  for(i=0; i<600; i++){
    memset(buf, (u8)((i + 33) & 0xff), sizeof(buf));
    buf[0] = (u8)(i & 0xff); buf[1] = (u8)((i >> 8) & 0xff); buf[2] = 0x99;
    rc = chunkStorePut(&cs, buf, (int)sizeof(buf), i==0 ? &hRb : 0);
    if( rc!=SQLITE_OK ) break;
  }
  check("fseg_rb_staged", rc==SQLITE_OK && cs.staging.nMemSeg>=2);
  chunkStoreRollback(&cs);
  has = 1;
  rc = chunkStoreHas(&cs, &hRb, &has);
  check("fseg_rb_absent", rc==SQLITE_OK && has==0);
  memset(buf, 0xc3, 256);
  rc = chunkStorePut(&cs, buf, 256, &hSmall);
  check("fseg_post_rb_put", rc==SQLITE_OK && cs.staging.nMemSeg==0);
  rc = chunkStoreCommit(&cs);
  check("fseg_post_rb_commit", rc==SQLITE_OK);

  /* 4. Boundary coalesced commit right near 1 MiB (forces csGrowWriteBuf(nRoot)). */
  {
    int nEdge = 1024*1024 - CS_WAL_CHUNK_HDR_SIZE - 80;
    u8 *pEdge = (u8*)sqlite3_malloc(nEdge);
    check("fseg_edge_alloc", pEdge!=0);
    if( pEdge ){
      memset(pEdge, 0x42, (size_t)nEdge);
      rc = chunkStorePut(&cs, pEdge, nEdge, &hEdge);
      sqlite3_free(pEdge);
      check("fseg_edge_put", rc==SQLITE_OK && cs.staging.nMemSeg==0);
      rc = chunkStoreCommit(&cs);
      check("fseg_edge_commit", rc==SQLITE_OK);
    }
  }

  /* 5. OOM on segment rollover preserves staged state and leaks zero bytes. */
  for(i=0; i<260; i++){
    memset(buf, (u8)((i + 77) & 0xff), sizeof(buf));
    buf[0] = (u8)(i & 0xff); buf[1] = (u8)((i >> 8) & 0xff); buf[2] = 0xee;
    rc = chunkStorePut(&cs, buf, (int)sizeof(buf), i==0 ? &hRb : 0);
    if( rc!=SQLITE_OK ) break;
  }
  {
    int nBig = 1024*1024 + 64;
    u8 *pBig = (u8*)malloc((size_t)nBig);
    check("fseg_oom_alloc_big", pBig!=0);
    if( pBig ){
      memset(pBig, 0x5b, (size_t)nBig);
      gFailMallocCountdown = 1;
      rc = chunkStorePut(&cs, pBig, nBig, 0);
      gFailMallocCountdown = 0;
      check("fseg_oom_rollover_nomem", rc==SQLITE_NOMEM);
      gFailMallocCountdown = 2;
      rc = chunkStorePut(&cs, pBig, nBig, 0);
      gFailMallocCountdown = 0;
      check("fseg_oom_rollover_buf_nomem", rc==SQLITE_NOMEM);
      free(pBig);
    }
  }
  pGot = 0; nGot = 0;
  rc = chunkStoreGet(&cs, &hRb, &pGot, &nGot);
  check("fseg_intact_after_oom", rc==SQLITE_OK && nGot==4096 && pGot[2]==0xee);
  sqlite3_free(pGot);
  rc = chunkStoreCommit(&cs);
  check("fseg_commit_after_oom", rc==SQLITE_OK);

  chunkStoreClose(&cs);

  /* Final reopen verify for hSmall and hEdge. */
  memset(&cs, 0, sizeof(cs));
  rc = chunkStoreOpen(&cs, 0, zPath, SQLITE_OPEN_READONLY);
  check("fseg_final_reopen", rc==SQLITE_OK);
  if( rc==SQLITE_OK ){
    pGot = 0; nGot = 0;
    rc = chunkStoreGet(&cs, &hEdge, &pGot, &nGot);
    check("fseg_final_edge_ok", rc==SQLITE_OK && nGot==1024*1024 - CS_WAL_CHUNK_HDR_SIZE - 80);
    sqlite3_free(pGot);
    pGot = 0; nGot = 0;
    rc = chunkStoreGet(&cs, &hSmall, &pGot, &nGot);
    check("fseg_final_small_ok", rc==SQLITE_OK && nGot==256 && pGot[0]==0xc3);
    sqlite3_free(pGot);
    chunkStoreClose(&cs);
  }

  sqlite3_free(aHash);
  dlTestRemoveDb(zPath);
  check("fseg_no_leak", sqlite3_memory_used()==memBefore);
}

static void testDirectWriteBufBatchCommitDedupOomAndBorrow(void){
  ChunkStore cs;
  ChunkWriteBatch wb;
  ChunkWriteSlot aSlot[4];
  ProllyHash aHash[4], hPre;
  void *pBorrowSeg = 0;
  u8 preBuf[512], *pGot = 0;
  int nGot = 0, has = 0, rc, i;
  const char *zPath = DOLTLITE_TEST_TMPDIR "/test_dwbatch_file.db";
  sqlite3_int64 memBefore = sqlite3_memory_used();

  /* 1. :memory: batch commit, intra-batch & existing dedup, borrow survival across rollback. */
  memset(&cs, 0, sizeof(cs));
  rc = chunkStoreOpen(&cs, 0, ":memory:", SQLITE_OPEN_CREATE);
  check("dwbatch_mem_open", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) return;

  memset(preBuf, 0x41, sizeof(preBuf));
  rc = chunkStorePut(&cs, preBuf, sizeof(preBuf), &hPre);
  check("dwbatch_mem_preput", rc==SQLITE_OK);

  chunkStoreWriteBatchInit(&cs, &wb);
  for(i=0; i<4; i++){
    int sz = (i==1) ? (int)sizeof(preBuf) : 600;
    rc = chunkStoreReserveBatchSlot(&wb, sz, &aSlot[i]);
    check("dwbatch_mem_res", rc==SQLITE_OK && aSlot[i].pPayload!=0);
    if( rc==SQLITE_OK ){
      if( i==1 ) memcpy(aSlot[i].pPayload, preBuf, (size_t)sz);
      else if( i==3 ) memset(aSlot[i].pPayload, 0x72, (size_t)sz); /* dup of slot 0 */
      else memset(aSlot[i].pPayload, i==0 ? 0x72 : 0x73, (size_t)sz);
      prollyHashCompute(aSlot[i].pPayload, sz, &aHash[i]);
    }
  }
  rc = chunkStoreCommitReservedBatch(&wb, aSlot, aHash, 4, &pBorrowSeg);
  check("dwbatch_mem_commit", rc==SQLITE_OK && pBorrowSeg!=0);
  check("dwbatch_mem_dedup_count", cs.staging.nPending==3);
  for(i=0; i<3; i++){
    pGot = 0; nGot = 0;
    rc = chunkStoreGet(&cs, &aHash[i], &pGot, &nGot);
    check("dwbatch_mem_get", rc==SQLITE_OK && nGot==aSlot[i].nData
          && memcmp(pGot, aSlot[i].pPayload, (size_t)nGot)==0);
    sqlite3_free(pGot);
  }
  /* Rollback must clear pending hits but NEVER overwrite borrowed bytes! */
  chunkStoreRollback(&cs);
  rc = chunkStoreHas(&cs, &aHash[0], &has);
  check("dwbatch_mem_rb_absent", rc==SQLITE_OK && !has);
  for(i=0; i<4; i++){
    u8 tmp[2048];
    memset(tmp, 0xee, sizeof(tmp));
    rc = chunkStorePut(&cs, tmp, sizeof(tmp), 0);
    check("dwbatch_mem_post_rb_put", rc==SQLITE_OK);
  }
  {
    ProllyHash hChk;
    prollyHashCompute(aSlot[0].pPayload, aSlot[0].nData, &hChk);
    check("dwbatch_mem_borrow_intact", prollyHashCompare(&hChk, &aHash[0])==0);
  }
  chunkStoreBorrowRelease(pBorrowSeg);

  /* Abort unwinds nWriteBuf cleanly; SQLITE_FULL triggers cleanly near 4 MiB seg boundary. */
  chunkStoreWriteBatchInit(&cs, &wb);
  {
    int savedW = cs.staging.nWriteBuf;
    rc = chunkStoreReserveBatchSlot(&wb, 4096, &aSlot[0]);
    check("dwbatch_mem_abort_res", rc==SQLITE_OK);
    chunkStoreAbortReservedBatch(&wb);
    check("dwbatch_mem_abort_unwind", cs.staging.nWriteBuf==savedW && !wb.bActive);
  }
  chunkStoreWriteBatchInit(&cs, &wb);
  {
    ChunkWriteSlot sBig;
    int gotFull = 0, nFilled = 0;
    rc = chunkStoreReserveBatchSlot(&wb, 1024*1024, &sBig);
    while( rc==SQLITE_OK && nFilled<8 ){
      nFilled++;
      rc = chunkStoreReserveBatchSlot(&wb, 1024*1024, &sBig);
    }
    if( rc==SQLITE_FULL ) gotFull = 1;
    chunkStoreAbortReservedBatch(&wb);
    check("dwbatch_mem_seg_full", gotFull==1 && nFilled>=1);
  }
  chunkStoreClose(&cs);

  /* 2. File-backed batch commit, dedup compaction (dense), OOM rollback, and reopen. */
  dlTestRemoveDb(zPath);
  memset(&cs, 0, sizeof(cs));
  rc = chunkStoreOpen(&cs, 0, zPath, SQLITE_OPEN_CREATE|SQLITE_OPEN_READWRITE);
  check("dwbatch_file_open", rc==SQLITE_OK);
  if( rc==SQLITE_OK ){
    rc = chunkStorePut(&cs, preBuf, sizeof(preBuf), &hPre);
    check("dwbatch_file_preput", rc==SQLITE_OK);
    chunkStoreWriteBatchInit(&cs, &wb);
    for(i=0; i<4; i++){
      int sz = (i==1) ? (int)sizeof(preBuf) : 600;
      rc = chunkStoreReserveBatchSlot(&wb, sz, &aSlot[i]);
      check("dwbatch_file_res", rc==SQLITE_OK);
      if( rc==SQLITE_OK ){
        if( i==1 ) memcpy(aSlot[i].pPayload, preBuf, (size_t)sz);
        else if( i==3 ) memset(aSlot[i].pPayload, 0x81, (size_t)sz); /* dup of slot 0 */
        else memset(aSlot[i].pPayload, i==0 ? 0x81 : 0x82, (size_t)sz);
        prollyHashCompute(aSlot[i].pPayload, sz, &aHash[i]);
      }
    }
    rc = chunkStoreCommitReservedBatch(&wb, aSlot, aHash, 4, 0);
    check("dwbatch_file_commit_batch", rc==SQLITE_OK && cs.staging.nPending==3
          && cs.staging.nWriteBuf==(i64)(3*CS_WAL_CHUNK_HDR_SIZE + (int)sizeof(preBuf) + 1200));

    /* OOM during aPending growth must roll back cleanly. */
    while( cs.staging.nPending < cs.staging.nPendingAlloc ){
      rc = putI(&cs, 9000 + cs.staging.nPending, 0);
      if( rc!=SQLITE_OK ) break;
    }
    {
      int nPendBefore = cs.staging.nPending;
      chunkStoreWriteBatchInit(&cs, &wb);
      rc = chunkStoreReserveBatchSlot(&wb, 200, &aSlot[0]);
      check("dwbatch_file_oom_res", rc==SQLITE_OK);
      if( rc==SQLITE_OK ){
        memset(aSlot[0].pPayload, 0x9a, 200);
        prollyHashCompute(aSlot[0].pPayload, 200, &aHash[3]);
        gFailReallocAtLeast = 1;
        rc = chunkStoreCommitReservedBatch(&wb, aSlot, &aHash[3], 1, 0);
        gFailReallocAtLeast = 0;
        check("dwbatch_file_oom_rc", rc==SQLITE_NOMEM
              && cs.staging.nPending==nPendBefore && !wb.bActive);
      }
    }

    rc = chunkStoreCommit(&cs);
    check("dwbatch_file_commit_disk", rc==SQLITE_OK);
    chunkStoreClose(&cs);

    memset(&cs, 0, sizeof(cs));
    rc = chunkStoreOpen(&cs, 0, zPath, SQLITE_OPEN_READONLY);
    check("dwbatch_file_reopen", rc==SQLITE_OK);
    if( rc==SQLITE_OK ){
      for(i=0; i<3; i++){
        int wantSz = (i==1) ? (int)sizeof(preBuf) : 600;
        u8 wantByte = (i==1) ? 0x41 : (i==0 ? 0x81 : 0x82);
        pGot = 0; nGot = 0;
        rc = chunkStoreGet(&cs, &aHash[i], &pGot, &nGot);
        check("dwbatch_file_verify", rc==SQLITE_OK && nGot==wantSz
              && pGot[0]==wantByte && pGot[wantSz-1]==wantByte);
        sqlite3_free(pGot);
      }
      chunkStoreClose(&cs);
    }
  }
  dlTestRemoveDb(zPath);
  check("dwbatch_no_leak", sqlite3_memory_used()==memBefore);
}

static sqlite3_vfs *gSpoolBaseVfs;
static int gSpoolTempOpens;

static int countSpoolOpen(
  sqlite3_vfs *pVfs,
  sqlite3_filename zName,
  sqlite3_file *pFile,
  int flags,
  int *pOutFlags
){
  (void)pVfs;
  if( zName==0 ) gSpoolTempOpens++;
  return gSpoolBaseVfs->xOpen(gSpoolBaseVfs, zName, pFile, flags, pOutFlags);
}

static void makeSpoolOrderedHash(ProllyHash *pOut, int id){
  memset(pOut->data, 0, sizeof(pOut->data));
  pOut->data[0] = (u8)((id >> 24) & 0xff);
  pOut->data[1] = (u8)((id >> 16) & 0xff);
  pOut->data[2] = (u8)((id >> 8) & 0xff);
  pOut->data[3] = (u8)(id & 0xff);
  pOut->data[19] = (u8)((id * 131 + 17) & 0xff);
}

static void testInRamCheckpointSpoolMerge(void){
  ChunkStore cs;
  sqlite3_vfs vfs;
  ChunkIndexSpool *pSpool = 0;
  ChunkIndexEntry *aIdx = 0;
  ChunkIndexEntry *aRec = 0;
  ChunkIndexEntry e;
  int rc, i, nIdx = 10000, nRec = 400;
  sqlite3_int64 memBefore = sqlite3_memory_used();

  gSpoolBaseVfs = sqlite3_vfs_find(0);
  vfs = *gSpoolBaseVfs;
  vfs.xOpen = countSpoolOpen;
  gSpoolTempOpens = 0;

  /* 1. Empty store returns ready 0-entry spool with zero temp opens. */
  memset(&cs, 0, sizeof(cs));
  cs.file.pVfs = &vfs;
  rc = csIndexSpoolFromSortedAndRecent(&cs, 0, &pSpool);
  check("inram_spool_empty", rc==SQLITE_OK && pSpool!=0
        && csIndexSpoolCount(pSpool)==0 && gSpoolTempOpens==0);
  csIndexSpoolFree(pSpool);
  pSpool = 0;

  /* 2. 10,000 sorted aIndex (>8192!) + 400 unsorted aRecent with overlaps,
  ** duplicate recent hashes, and entries below iFrom=5000. */
  aIdx = (ChunkIndexEntry*)sqlite3_malloc64(
      (sqlite3_uint64)nIdx * sizeof(ChunkIndexEntry));
  aRec = (ChunkIndexEntry*)sqlite3_malloc64(
      (sqlite3_uint64)nRec * sizeof(ChunkIndexEntry));
  check("inram_spool_alloc", aIdx!=0 && aRec!=0);
  if( aIdx && aRec ){
    int nExpected = 0;
    for(i=0; i<nIdx; i++){
      makeSpoolOrderedHash(&aIdx[i].hash, i * 2);
      aIdx[i].offset = (i64)i * 10;
      aIdx[i].size = 100 + (i % 50);
      if( aIdx[i].offset>=5000 ) nExpected++;
    }
    /* First 100 recent entries: below iFrom (filtered out).
    ** Next 100 recent entries: overlap aIndex ids 1000..1099 (even ids,
    **   aRecent must win with larger offset/size).
    ** Next 100 recent entries: brand new odd ids 1, 3, ..., 199 (above iFrom).
    ** Last 100 recent entries: duplicate of odd ids 1..199 with higher offset
    **   (higher offset must win). */
    for(i=0; i<100; i++){
      makeSpoolOrderedHash(&aRec[i].hash, 900000 + i);
      aRec[i].offset = 100 + i;
      aRec[i].size = 7;
    }
    for(i=0; i<100; i++){
      int idx = 100 + (99 - i);
      makeSpoolOrderedHash(&aRec[idx].hash, (600 + i) * 2);
      aRec[idx].offset = 200000 + i;
      aRec[idx].size = 777;
    }
    for(i=0; i<100; i++){
      int idx = 200 + (99 - i);
      makeSpoolOrderedHash(&aRec[idx].hash, i * 2 + 1);
      aRec[idx].offset = 300000 + i;
      aRec[idx].size = 333;
      nExpected++;
    }
    for(i=0; i<100; i++){
      int idx = 300 + i;
      makeSpoolOrderedHash(&aRec[idx].hash, i * 2 + 1);
      aRec[idx].offset = 400000 + i;
      aRec[idx].size = 444;
    }

    cs.index.aIndex = aIdx;
    cs.index.nIndex = nIdx;
    cs.staging.aRecent = aRec;
    cs.staging.nRecent = nRec;

    gSpoolTempOpens = 0;
    rc = csIndexSpoolFromSortedAndRecent(&cs, 5000, &pSpool);
    check("inram_spool_merge_ok", rc==SQLITE_OK && pSpool!=0
          && gSpoolTempOpens==0 && csIndexSpoolCount(pSpool)==nExpected);
    if( rc==SQLITE_OK && pSpool ){
      int sortedOk = 1, overlapOk = 1, dupOk = 1, foundIdx = -1;
      ProllyHash prev, hCheck;
      memset(&prev, 0, sizeof(prev));
      for(i=0; i<csIndexSpoolCount(pSpool); i++){
        rc = csIndexSpoolGet(pSpool, i, &e);
        if( rc!=SQLITE_OK || e.offset<5000 ){ sortedOk = 0; break; }
        if( i>0 && prollyHashCompare(&prev, &e.hash)>=0 ){ sortedOk = 0; break; }
        prev = e.hash;
      }
      /* Verify overlap won by aRecent (id 650*2 => offset 200050, size 777). */
      makeSpoolOrderedHash(&hCheck, 650 * 2);
      rc = csIndexSpoolFind(pSpool, &hCheck, &foundIdx);
      if( rc!=SQLITE_OK || foundIdx<0
       || csIndexSpoolGet(pSpool, foundIdx, &e)!=SQLITE_OK
       || e.offset!=200050 || e.size!=777 ){
        overlapOk = 0;
      }
      /* Verify duplicate recent entry won by newer offset (id 17*2+1 => 400017). */
      makeSpoolOrderedHash(&hCheck, 17 * 2 + 1);
      rc = csIndexSpoolFind(pSpool, &hCheck, &foundIdx);
      if( rc!=SQLITE_OK || foundIdx<0
       || csIndexSpoolGet(pSpool, foundIdx, &e)!=SQLITE_OK
       || e.offset!=400017 || e.size!=444 ){
        dupOk = 0;
      }
      check("inram_spool_order_overlap_dup", sortedOk && overlapOk && dupOk);
    }
    csIndexSpoolFree(pSpool);
    pSpool = 0;

    /* 3. Benign OOM on fast-path buffer falls back cleanly to disk spool. */
    gSpoolTempOpens = 0;
    gFailMallocCountdown = 2; /* fails fast-path aBuffer alloc; fallback runs */
    rc = csIndexSpoolFromSortedAndRecent(&cs, 5000, &pSpool);
    gFailMallocCountdown = 0;
    check("inram_spool_oom_fallback", rc==SQLITE_OK && pSpool!=0
          && gSpoolTempOpens>0 && csIndexSpoolCount(pSpool)==nExpected);
    csIndexSpoolFree(pSpool);
    pSpool = 0;

    /* 4. Sorted-prefix + unsorted-suffix backward merge inside csSpoolSortDedup
    ** (hits lazy-checkpoint in-RAM finish path with both overlaps and non-overlaps). */
    gSpoolTempOpens = 0;
    rc = csIndexSpoolInit(&vfs, &pSpool);
    for(i=0; rc==SQLITE_OK && i<2000; i++){
      e.hash = aIdx[i].hash;
      e.offset = 5000 + i * 10;
      e.size = 100;
      rc = csIndexSpoolAdd(pSpool, &e);
    }
    for(i=0; rc==SQLITE_OK && i<300; i++){
      int id = (i < 100) ? ((500 + (99 - i)) * 2) : (i * 2 + 1);
      makeSpoolOrderedHash(&e.hash, id);
      e.offset = 900000 + i;
      e.size = (i < 100) ? 888 : 555;
      rc = csIndexSpoolAdd(pSpool, &e);
    }
    if( rc==SQLITE_OK ) rc = csIndexSpoolFinish(pSpool);
    check("inram_spool_prefix_merge_ok", rc==SQLITE_OK && gSpoolTempOpens==0
          && csIndexSpoolCount(pSpool)==2200);
    if( rc==SQLITE_OK ){
      int ok = 1, foundIdx = -1;
      ProllyHash prev, hCheck;
      memset(&prev, 0, sizeof(prev));
      for(i=0; i<csIndexSpoolCount(pSpool); i++){
        if( csIndexSpoolGet(pSpool, i, &e)!=SQLITE_OK
         || (i>0 && prollyHashCompare(&prev, &e.hash)>=0) ){
          ok = 0;
          break;
        }
        prev = e.hash;
      }
      makeSpoolOrderedHash(&hCheck, 550 * 2);
      if( csIndexSpoolFind(pSpool, &hCheck, &foundIdx)!=SQLITE_OK
       || foundIdx<0 || csIndexSpoolGet(pSpool, foundIdx, &e)!=SQLITE_OK
       || e.size!=888 ){
        ok = 0;
      }
      check("inram_spool_prefix_merge_order", ok);
    }
    csIndexSpoolFree(pSpool);
    pSpool = 0;
  }
  sqlite3_free(aIdx);
  sqlite3_free(aRec);
  check("inram_spool_no_leak", sqlite3_memory_used()==memBefore);
}

static void testFastCatIdxAndCatalogPatchCache(void){
  sqlite3 *db = 0;
  char zSql[256];
  int rc, i, sumVal = 0;
  sqlite3_stmt *pStmt = 0;
  sqlite3_int64 memBefore = sqlite3_memory_used();

  rc = sqlite3_open(":memory:", &db);
  check("fastcat_open", rc==SQLITE_OK && db!=0);
  if( rc!=SQLITE_OK ) return;

  /* Create 70 tables spanning pgno < 64 and >= 64, exercise DML + DROP +
  ** SAVEPOINT ROLLBACK TO + repeated autocommit catalog root patches. */
  for(i=0; i<70; i++){
    sqlite3_snprintf(sizeof(zSql), zSql,
        "CREATE TABLE t%d(id INTEGER PRIMARY KEY, v INT);"
        "INSERT INTO t%d VALUES(1, %d);", i, i, i * 10);
    rc = sqlite3_exec(db, zSql, 0, 0, 0);
    if( rc!=SQLITE_OK ) break;
  }
  check("fastcat_create_70", rc==SQLITE_OK);

  rc = sqlite3_exec(db,
      "BEGIN; SAVEPOINT sp1; DROP TABLE t2; DROP TABLE t5; DROP TABLE t10;"
      "CREATE TABLE t_tmp(x INT); INSERT INTO t_tmp VALUES(99);"
      "ROLLBACK TO sp1; RELEASE sp1; COMMIT;", 0, 0, 0);
  check("fastcat_savepoint_rollback", rc==SQLITE_OK);

  rc = sqlite3_exec(db,
      "DROP TABLE t3; DROP TABLE t12; DROP TABLE t66;"
      "CREATE TABLE t_new(id INTEGER PRIMARY KEY, v INT);"
      "INSERT INTO t_new VALUES(1, 777);", 0, 0, 0);
  check("fastcat_drop_recreate", rc==SQLITE_OK);

  /* Run repeated autocommit updates across small & large pgno tables so
  ** serializeCatalogPatchRoots hits both slow build and cached-offset fast path. */
  for(i=0; i<10; i++){
    sqlite3_snprintf(sizeof(zSql), zSql,
        "UPDATE t2 SET v = v + 1 WHERE id = 1;"
        "UPDATE t65 SET v = v + 2 WHERE id = 1;"
        "UPDATE t_new SET v = v + 3 WHERE id = 1;");
    rc = sqlite3_exec(db, zSql, 0, 0, 0);
    if( rc!=SQLITE_OK ) break;
  }
  check("fastcat_autocommit_updates", rc==SQLITE_OK);

  rc = sqlite3_prepare_v2(db,
      "SELECT (SELECT v FROM t2)+(SELECT v FROM t5)+(SELECT v FROM t10)"
      "+(SELECT v FROM t65)+(SELECT v FROM t_new);", -1, &pStmt, 0);
  if( rc==SQLITE_OK && sqlite3_step(pStmt)==SQLITE_ROW ){
    sumVal = sqlite3_column_int(pStmt, 0);
  }
  sqlite3_finalize(pStmt);
  /* t2: 20+10=30, t5: 50, t10: 100, t65: 650+20=670, t_new: 777+30=807 => 1657 */
  check("fastcat_values_exact", sumVal==1657);

  rc = sqlite3_prepare_v2(db, "PRAGMA integrity_check;", -1, &pStmt, 0);
  check("fastcat_integrity", rc==SQLITE_OK
        && sqlite3_step(pStmt)==SQLITE_ROW
        && strcmp((const char*)sqlite3_column_text(pStmt, 0), "ok")==0);
  sqlite3_finalize(pStmt);

  sqlite3_close(db);

  /* Also test <= 16 tables to exercise the cached root-offset fast path in
  ** serializeCatalogPatchRoots across repeated autocommits + schema change. */
  rc = sqlite3_open(":memory:", &db);
  check("fastcat_small_open", rc==SQLITE_OK && db!=0);
  if( rc==SQLITE_OK ){
    rc = sqlite3_exec(db,
        "CREATE TABLE a(id INTEGER PRIMARY KEY, k INT, c TEXT);"
        "CREATE INDEX a_k ON a(k);"
        "CREATE TABLE b(id INTEGER PRIMARY KEY, v INT);"
        "INSERT INTO a VALUES(1, 10, 'x'); INSERT INTO b VALUES(1, 100);",
        0, 0, 0);
    for(i=0; rc==SQLITE_OK && i<8; i++){
      rc = sqlite3_exec(db,
          "UPDATE a SET k = k + 1 WHERE id = 1;"
          "UPDATE b SET v = v + 5 WHERE id = 1;", 0, 0, 0);
    }
    if( rc==SQLITE_OK ){
      rc = sqlite3_exec(db,
          "CREATE TABLE c(id INTEGER PRIMARY KEY, w INT);"
          "INSERT INTO c VALUES(1, 7);"
          "UPDATE a SET k = k + 1 WHERE id = 1;", 0, 0, 0);
    }
    check("fastcat_small_patch_ok", rc==SQLITE_OK);
    sumVal = 0;
    rc = sqlite3_prepare_v2(db,
        "SELECT (SELECT k FROM a)+(SELECT v FROM b)+(SELECT w FROM c);",
        -1, &pStmt, 0);
    if( rc==SQLITE_OK && sqlite3_step(pStmt)==SQLITE_ROW ){
      sumVal = sqlite3_column_int(pStmt, 0);
    }
    sqlite3_finalize(pStmt);
    /* a.k: 10+8+1=19, b.v: 100+40=140, c.w: 7 => 166 */
    check("fastcat_small_values_exact", sumVal==166);
    rc = sqlite3_prepare_v2(db, "PRAGMA integrity_check;", -1, &pStmt, 0);
    check("fastcat_small_integrity", rc==SQLITE_OK
          && sqlite3_step(pStmt)==SQLITE_ROW
          && strcmp((const char*)sqlite3_column_text(pStmt, 0), "ok")==0);
    sqlite3_finalize(pStmt);
    sqlite3_close(db);
  }
  check("fastcat_no_leak", sqlite3_memory_used()==memBefore);
}

static void makeSpoolPseudoHash(ProllyHash *p, u32 seed, int bSamePrefix){
  u64 x = (u64)seed * 6364136223846793005ULL + 1442695040888963407ULL;
  int j;
  for(j=0; j<PROLLY_HASH_SIZE; j++){
    x = x * 6364136223846793005ULL + 1442695040888963407ULL;
    p->data[j] = (u8)(x >> 56);
  }
  if( bSamePrefix ){
    p->data[0] = 0xAA;
    p->data[1] = 0xBB;
  }
}

/* Exercises 1-pass & 2-pass adaptive MSB radix sort + insertion sort +
** adversarial identical-2B-prefix qsort fallback + duplicate max-offset
** tie-breaking + OOM fallback inside chunk_index_spool.c. */
static void testSpoolRadixSortDedupAndEdgeCases(void){
  sqlite3_int64 memBefore = sqlite3_memory_used();
  sqlite3_vfs *pVfs = sqlite3_vfs_find(0);
  static const int aSizes[] = { 1, 2, 17, 48, 49, 256, 4096, 20000 };
  int si;

  for(si=0; si<(int)(sizeof(aSizes)/sizeof(aSizes[0])); si++){
    int n = aSizes[si];
    ChunkStore cs;
    ChunkIndexEntry *aRec;
    ChunkIndexSpool *pSpool = 0;
    int i, rc, nUniqueExpect = 0, sortedOk = 1, maxOffOk = 1;
    ProllyHash prev;
    ChunkIndexEntry e;

    memset(&cs, 0, sizeof(cs));
    cs.file.pVfs = pVfs;
    aRec = (ChunkIndexEntry*)sqlite3_malloc64(
        (sqlite3_uint64)n * sizeof(ChunkIndexEntry));
    check("spool_radix_alloc", aRec!=0);
    if( !aRec ) continue;

    /* Inject duplicates with out-of-order offsets so max-offset dedup is tested
    ** across all paths (insertion, 1-pass radix, 2-pass radix). */
    for(i=0; i<n; i++){
      int keyId = (i % 13 == 0 && i > 0) ? (i - 1) : i;
      makeSpoolPseudoHash(&aRec[i].hash, (u32)(keyId + 1 + si * 100000), 0);
      aRec[i].offset = (i % 13 == 0 && i > 0)
                     ? ((i64)(i - 1) * 100 + 50)
                     : ((i64)i * 100 + 10);
      aRec[i].size = (i % 13 == 0 && i > 0) ? 999 : 100;
      if( !(i % 13 == 0 && i > 0) ) nUniqueExpect++;
    }
    /* Also inject a lower-offset duplicate AFTER a higher-offset entry so
    ** order-independence (keeping max offset, not last-seen) is verified. */
    if( n>=20 ){
      aRec[19].hash = aRec[5].hash;
      aRec[19].offset = 1;
      aRec[19].size = 111;
      nUniqueExpect--;
    }

    cs.staging.aRecent = aRec;
    cs.staging.nRecent = n;
    rc = csIndexSpoolFromSortedAndRecent(&cs, 0, &pSpool);
    check("spool_radix_merge_ok", rc==SQLITE_OK && pSpool!=0
          && csIndexSpoolCount(pSpool)==nUniqueExpect);
    if( rc==SQLITE_OK && pSpool ){
      memset(&prev, 0, sizeof(prev));
      for(i=0; i<csIndexSpoolCount(pSpool); i++){
        if( csIndexSpoolGet(pSpool, i, &e)!=SQLITE_OK ){ sortedOk = 0; break; }
        if( i>0 && prollyHashCompare(&prev, &e.hash)>=0 ){ sortedOk = 0; break; }
        prev = e.hash;
      }
      if( n>=20 ){
        int found = -1;
        /* Key 12 had a duplicate at i=13 with higher offset 12*100+50, size 999. */
        rc = csIndexSpoolFind(pSpool, &aRec[12].hash, &found);
        if( rc!=SQLITE_OK || found<0
         || csIndexSpoolGet(pSpool, found, &e)!=SQLITE_OK
         || e.offset!=(i64)12*100+50 || e.size!=999 ){
          maxOffOk = 0;
        }
        /* Key 5 had a duplicate at i=19 with LOWER offset 1: offset 510 must win. */
        rc = csIndexSpoolFind(pSpool, &aRec[5].hash, &found);
        if( rc!=SQLITE_OK || found<0
         || csIndexSpoolGet(pSpool, found, &e)!=SQLITE_OK
         || e.offset!=(i64)5*100+10 || e.size!=100 ){
          maxOffOk = 0;
        }
      }
      check("spool_radix_order_and_dedup", sortedOk && maxOffOk);
    }
    csIndexSpoolFree(pSpool);
    sqlite3_free(aRec);
  }

  /* Adversarial identical 2-byte prefix (200 entries all starting with AA BB),
  ** forcing byte-0 -> byte-1 -> qsort fallback inside csSpoolSortDedup. */
  {
    ChunkIndexSpool *pSpool = 0;
    ChunkIndexEntry e;
    ProllyHash prev, dupHash;
    int i, rc, ok = 1, found = -1;

    rc = csIndexSpoolInit(pVfs, &pSpool);
    for(i=0; rc==SQLITE_OK && i<200; i++){
      makeSpoolPseudoHash(&e.hash, (u32)(5000 - i), 1);
      e.offset = (i64)i * 64 + 8;
      e.size = 64;
      if( i==100 ) dupHash = e.hash;
      rc = csIndexSpoolAdd(pSpool, &e);
    }
    if( rc==SQLITE_OK ){
      e.hash = dupHash;
      e.offset = 999999;
      e.size = 777;
      rc = csIndexSpoolAdd(pSpool, &e);
    }
    if( rc==SQLITE_OK ) rc = csIndexSpoolFinish(pSpool);
    check("spool_radix_adversarial_ok", rc==SQLITE_OK
          && csIndexSpoolCount(pSpool)==200);
    if( rc==SQLITE_OK ){
      memset(&prev, 0, sizeof(prev));
      for(i=0; i<csIndexSpoolCount(pSpool); i++){
        if( csIndexSpoolGet(pSpool, i, &e)!=SQLITE_OK ){ ok = 0; break; }
        if( i>0 && prollyHashCompare(&prev, &e.hash)>=0 ){ ok = 0; break; }
        prev = e.hash;
      }
      if( csIndexSpoolFind(pSpool, &dupHash, &found)!=SQLITE_OK || found<0
       || csIndexSpoolGet(pSpool, found, &e)!=SQLITE_OK
       || e.offset!=999999 || e.size!=777 ){
        ok = 0;
      }
      check("spool_radix_adversarial_order", ok);
    }
    csIndexSpoolFree(pSpool);
  }

  /* Benign OOM during csSpoolSortDedupRecent falls back to qsort cleanly. */
  {
    ChunkIndexSpool *pSpool = 0;
    ChunkIndexEntry e;
    ProllyHash prev;
    int i, rc, ok = 1;

    rc = csIndexSpoolInit(pVfs, &pSpool);
    for(i=0; rc==SQLITE_OK && i<300; i++){
      makeSpoolPseudoHash(&e.hash, (u32)(9000 - i), 0);
      e.offset = (i64)i * 32 + 4;
      e.size = 32;
      rc = csIndexSpoolAdd(pSpool, &e);
    }
    gFailMallocCountdown = 1; /* fail aTmp inside csSpoolSortDedupRecent */
    if( rc==SQLITE_OK ) rc = csIndexSpoolFinish(pSpool);
    gFailMallocCountdown = 0;
    check("spool_radix_oom_fallback_ok", rc==SQLITE_OK
          && csIndexSpoolCount(pSpool)==300);
    if( rc==SQLITE_OK ){
      memset(&prev, 0, sizeof(prev));
      for(i=0; i<csIndexSpoolCount(pSpool); i++){
        if( csIndexSpoolGet(pSpool, i, &e)!=SQLITE_OK ){ ok = 0; break; }
        if( i>0 && prollyHashCompare(&prev, &e.hash)>=0 ){ ok = 0; break; }
        prev = e.hash;
      }
      check("spool_radix_oom_fallback_order", ok);
    }
    csIndexSpoolFree(pSpool);
  }

  check("spool_radix_no_leak", sqlite3_memory_used()==memBefore);
}

/* Exercises double-buffered pCatalogScratch reuse across repeated autocommits,
** capacity growth when new tables are added, shrink on DROP TABLE, OOM on
** scratch growth, rollback/reset cache invalidation, and leak-free close. */
static void testCatalogScratchReuseGrowAndRollback(void){
  sqlite3 *db = 0;
  sqlite3_stmt *pStmt = 0;
  sqlite3_int64 memBefore = sqlite3_memory_used();
  int rc, i, val = 0;

  rc = sqlite3_open(":memory:", &db);
  check("catscratch_open", rc==SQLITE_OK && db!=0);
  if( rc!=SQLITE_OK ) return;

  rc = sqlite3_exec(db,
      "CREATE TABLE t1(id INTEGER PRIMARY KEY AUTOINCREMENT, v INT);"
      "INSERT INTO t1(v) VALUES(10);"
      "SELECT dolt_commit('-Am', 'init');", 0, 0, 0);
  check("catscratch_init", rc==SQLITE_OK);

  /* Repeated autocommits ping-pong pCatalogCache <-> pCatalogScratch. */
  for(i=0; rc==SQLITE_OK && i<12; i++){
    rc = sqlite3_exec(db, "UPDATE t1 SET v = v + 1 WHERE id = 1;", 0, 0, 0);
  }
  check("catscratch_reuse_updates", rc==SQLITE_OK);

  /* Grow catalog size by adding tables so scratch buffer must grow. */
  rc = sqlite3_exec(db,
      "CREATE TABLE t2(id INTEGER PRIMARY KEY, a TEXT, b INT);"
      "CREATE TABLE t3(id INTEGER PRIMARY KEY, x INT);"
      "CREATE TABLE t4(id INTEGER PRIMARY KEY, y INT);"
      "INSERT INTO t2 VALUES(1, 'hello', 5);"
      "INSERT INTO t3 VALUES(1, 20);"
      "INSERT INTO t4 VALUES(1, 30);", 0, 0, 0);
  check("catscratch_grow_schema", rc==SQLITE_OK);

  for(i=0; rc==SQLITE_OK && i<10; i++){
    rc = sqlite3_exec(db,
        "UPDATE t1 SET v = v + 2 WHERE id = 1;"
        "UPDATE t3 SET x = x + 1 WHERE id = 1;", 0, 0, 0);
  }
  check("catscratch_grown_reuse", rc==SQLITE_OK);

  /* Explicit rollback and dolt_reset('--hard') invalidate catalog cache + scratch. */
  rc = sqlite3_exec(db,
      "BEGIN; UPDATE t1 SET v = 9999 WHERE id = 1; ROLLBACK;"
      "SELECT dolt_commit('-Am', 'grown');"
      "UPDATE t1 SET v = 7777 WHERE id = 1;"
      "SELECT dolt_reset('--hard', 'HEAD');", 0, 0, 0);
  check("catscratch_rollback_and_reset", rc==SQLITE_OK);

  /* Shrink catalog via DROP TABLE and reuse larger scratch buffer cleanly. */
  rc = sqlite3_exec(db, "DROP TABLE t4;", 0, 0, 0);
  for(i=0; rc==SQLITE_OK && i<6; i++){
    rc = sqlite3_exec(db, "UPDATE t1 SET v = v + 1 WHERE id = 1;", 0, 0, 0);
  }
  check("catscratch_shrink_reuse", rc==SQLITE_OK);

  /* t1.v: 10 + 12 + 20 + 6 = 48; t3.x: 20 + 10 = 30 => sum 78 */
  rc = sqlite3_prepare_v2(db,
      "SELECT (SELECT v FROM t1 WHERE id=1)+(SELECT x FROM t3 WHERE id=1);",
      -1, &pStmt, 0);
  if( rc==SQLITE_OK && sqlite3_step(pStmt)==SQLITE_ROW ){
    val = sqlite3_column_int(pStmt, 0);
  }
  sqlite3_finalize(pStmt);
  check("catscratch_values_exact", val==78);

  rc = sqlite3_prepare_v2(db, "PRAGMA integrity_check;", -1, &pStmt, 0);
  check("catscratch_integrity", rc==SQLITE_OK
        && sqlite3_step(pStmt)==SQLITE_ROW
        && strcmp((const char*)sqlite3_column_text(pStmt, 0), "ok")==0);
  sqlite3_finalize(pStmt);

  sqlite3_close(db);
  check("catscratch_no_leak", sqlite3_memory_used()==memBefore);
}

/* Verifies byte-for-byte identity and round-trip fidelity of the stack
** fast-path (nSequences 0..4 within 256 B) vs heap fallback (>256 B or >=5
** sequences) in chunkStoreSerializeRefs. */
/* Rolling back a refs replacement empties a group that was empty before. */
static void testRefsUndoRestoresEmptyGroup(void){
  ChunkStore src, cs;
  ChunkStoreRefsUndo undo;
  ProllyHash h;
  u8 *pBlob = 0;
  int nBlob = 0;
  int rc;

  printf("--- refs undo: a group that started empty ---\n");
  memset(&src, 0, sizeof(src));
  memset(&h, 0x11, sizeof(h));
  rc = chunkStoreSetDefaultBranch(&src, "main");
  if( rc==SQLITE_OK ) rc = chunkStoreAddBranch(&src, "main", &h);
  if( rc==SQLITE_OK ) rc = chunkStoreAddTag(&src, "v1", &h);
  if( rc==SQLITE_OK ) rc = chunkStoreSerializeRefsToBlob(&src, &pBlob, &nBlob);
  chunkStoreClose(&src);
  check("refs_undo_empty_blob", rc==SQLITE_OK);
  memset(&cs, 0, sizeof(cs));
  rc = chunkStoreOpen(&cs, sqlite3_vfs_find(0), ":memory:",
      SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_MAIN_DB);
  check("refs_undo_empty_open", rc==SQLITE_OK && cs.refs.nTags==0);
  if( rc==SQLITE_OK ){
    rc = chunkStoreRefsUndoBegin(&cs, &undo);
    if( rc==SQLITE_OK ) rc = chunkStoreLoadRefsFromBlob(&cs, pBlob, nBlob);
    check("refs_undo_empty_loaded", rc==SQLITE_OK && cs.refs.nTags==1);
    chunkStoreRefsUndoEnd(&cs, &undo, 1);
    check("refs_undo_empty_rolled_back",
          cs.refs.nTags==0 && cs.refs.aTags==0 && !cs.bRefsStale);
    chunkStoreClose(&cs);
  }
  sqlite3_free(pBlob);
}

static void testRefsSerializeStackFastPathAndFallback(void){
  ChunkStore cs;
  ProllyHash hCommit, hWs;
  sqlite3_int64 memBefore = sqlite3_memory_used();
  int rc, i;

  memset(&cs, 0, sizeof(cs));
  memset(&hCommit, 0x11, sizeof(hCommit));
  memset(&hWs, 0x22, sizeof(hWs));

  rc = chunkStoreOpen(&cs, 0, ":memory:", SQLITE_OPEN_CREATE);
  check("refs_fast_open", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) return;

  rc = chunkStoreAddBranch(&cs, "main", &hCommit);
  check("refs_fast_add_main", rc==SQLITE_OK);
  rc = chunkStoreSetBranchWorkingSet(&cs, "main", &hWs);
  check("refs_fast_set_ws", rc==SQLITE_OK);

  /* Cases: 0, 1, 2, 4 short sequences (stack path), 5 sequences (heap fallback),
  ** and 4 sequences with a long name exceeding 256 B (stack overflow fallback). */
  for(i=0; i<6; i++){
    u8 *pActual = 0, *pExpect = 0;
    int nActual = 0, nExpect = 0;
    ChunkStore csCheck;
    int expectSeq = 0;

    csFreeSequences(&cs);
    if( i==0 ){
      expectSeq = 0;
    }else if( i==1 ){
      expectSeq = 1;
      rc = chunkStoreSetSequence(&cs, "sbtest1", 10001);
    }else if( i==2 ){
      expectSeq = 2;
      rc = chunkStoreSetSequence(&cs, "t_a", 42);
      if( rc==SQLITE_OK ) rc = chunkStoreSetSequence(&cs, "t_b", 9999999999LL);
    }else if( i==3 ){
      expectSeq = 4;
      rc = chunkStoreSetSequence(&cs, "seq_one", 1);
      if( rc==SQLITE_OK ) rc = chunkStoreSetSequence(&cs, "seq_two", 2);
      if( rc==SQLITE_OK ) rc = chunkStoreSetSequence(&cs, "seq_three", 3);
      if( rc==SQLITE_OK ) rc = chunkStoreSetSequence(&cs, "seq_four", 4);
    }else if( i==4 ){
      expectSeq = 5;
      rc = chunkStoreSetSequence(&cs, "s1", 10);
      if( rc==SQLITE_OK ) rc = chunkStoreSetSequence(&cs, "s2", 20);
      if( rc==SQLITE_OK ) rc = chunkStoreSetSequence(&cs, "s3", 30);
      if( rc==SQLITE_OK ) rc = chunkStoreSetSequence(&cs, "s4", 40);
      if( rc==SQLITE_OK ) rc = chunkStoreSetSequence(&cs, "s5", 50);
    }else{
      char zLong[200];
      memset(zLong, 'x', sizeof(zLong)-1);
      zLong[sizeof(zLong)-1] = 0;
      expectSeq = 2;
      rc = chunkStoreSetSequence(&cs, "short", 7);
      if( rc==SQLITE_OK ) rc = chunkStoreSetSequence(&cs, zLong, 888);
    }
    check("refs_fast_setup_seq", rc==SQLITE_OK);

    rc = chunkStoreSerializeRefs(&cs);
    check("refs_fast_serialize", rc==SQLITE_OK);
    if( rc==SQLITE_OK ){
      rc = chunkStoreGetRefsBlob(&cs, &cs.refs.refsHash, &pActual, &nActual);
      check("refs_fast_get_actual", rc==SQLITE_OK && pActual!=0);
      rc = chunkStoreSerializeRefsToBlob(&cs, &pExpect, &nExpect);
      check("refs_fast_get_expect", rc==SQLITE_OK && pExpect!=0);
      check("refs_fast_byte_identical",
            nActual==nExpect && pActual && pExpect
            && memcmp(pActual, pExpect, (size_t)nActual)==0);

      memset(&csCheck, 0, sizeof(csCheck));
      rc = chunkStoreOpen(&csCheck, 0, ":memory:", SQLITE_OPEN_CREATE);
      if( rc==SQLITE_OK && pActual ){
        rc = chunkStoreLoadRefsFromBlob(&csCheck, pActual, nActual);
        check("refs_fast_roundtrip",
              rc==SQLITE_OK && csCheck.refs.nBranches==1
              && csCheck.refs.nSequences==expectSeq);
        if( i==1 ){
          check("refs_fast_seq1_val",
                chunkStoreGetSequenceValue(&csCheck, "sbtest1")==10001);
        }else if( i==3 ){
          check("refs_fast_seq4_val",
                chunkStoreGetSequenceValue(&csCheck, "seq_four")==4);
        }else if( i==4 ){
          check("refs_fast_seq5_val",
                chunkStoreGetSequenceValue(&csCheck, "s5")==50);
        }
      }
      chunkStoreClose(&csCheck);
    }
    sqlite3_free(pActual);
    sqlite3_free(pExpect);
  }

  /* Verify OOM on heap fallback path (>4 sequences) returns SQLITE_NOMEM cleanly. */
  csFreeSequences(&cs);
  rc = chunkStoreSetSequence(&cs, "o1", 1);
  if( rc==SQLITE_OK ) rc = chunkStoreSetSequence(&cs, "o2", 2);
  if( rc==SQLITE_OK ) rc = chunkStoreSetSequence(&cs, "o3", 3);
  if( rc==SQLITE_OK ) rc = chunkStoreSetSequence(&cs, "o4", 4);
  if( rc==SQLITE_OK ) rc = chunkStoreSetSequence(&cs, "o5", 5);
  check("refs_fast_oom_setup", rc==SQLITE_OK);
  gFailMallocCountdown = 1;
  rc = chunkStoreSerializeRefs(&cs);
  gFailMallocCountdown = 0;
  check("refs_fast_oom_fallback", rc==SQLITE_NOMEM);

  chunkStoreClose(&cs);
  check("refs_fast_no_leak", sqlite3_memory_used()==memBefore);
}

/* Exercises single-session single-branch fast path vs multi-branch and
** multi-session paths in chunkStoreSetBranchWorkingSet and
** chunkStoreNoteSelfPublishedWorkingSet. */
static void testWorkingSetSingleBranchFastPathVsMulti(void){
  ChunkStore cs;
  CsWsSession extraSess;
  ProllyHash hC, h1, h2, h3, h4, hGot;
  sqlite3_int64 memBefore = sqlite3_memory_used();
  int rc;

  memset(&cs, 0, sizeof(cs));
  memset(&hC, 0x01, sizeof(hC));
  memset(&h1, 0x10, sizeof(h1));
  memset(&h2, 0x20, sizeof(h2));
  memset(&h3, 0x30, sizeof(h3));
  memset(&h4, 0x40, sizeof(h4));

  rc = chunkStoreOpen(&cs, 0, ":memory:", SQLITE_OPEN_CREATE);
  check("ws_fast_open", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) return;

  rc = chunkStoreAddBranch(&cs, "main", &hC);
  check("ws_fast_add_main", rc==SQLITE_OK);

  /* Missing branch returns SQLITE_NOTFOUND. */
  check("ws_fast_missing",
        chunkStoreSetBranchWorkingSet(&cs, "nope", &h1)==SQLITE_NOTFOUND);

  /* First write on single session + single branch (!bWsBasis). */
  rc = chunkStoreSetBranchWorkingSet(&cs, "main", &h1);
  check("ws_fast_first_set", rc==SQLITE_OK && cs.wsMain.bWsBasis==1
        && cs.wsMain.bWsReplacing==0 && cs.wsMain.bWsSelfWritten==1);
  chunkStoreNoteSelfPublishedWorkingSet(&cs);
  check("ws_fast_self_pub_h1",
        chunkStoreWorkingSetSelfPublished(&cs, "main", &h1)==1);

  /* Rewriting identical hash does not set bWsReplacing or change basis. */
  rc = chunkStoreSetBranchWorkingSet(&cs, "main", &h1);
  check("ws_fast_same_noop", rc==SQLITE_OK && cs.wsMain.bWsReplacing==0);

  /* Second write with new hash sets bWsReplacing and advances basis/self. */
  rc = chunkStoreSetBranchWorkingSet(&cs, "main", &h2);
  check("ws_fast_second_set", rc==SQLITE_OK && cs.wsMain.bWsReplacing==1
        && prollyHashCompare(&cs.wsMain.wsReplaced, &h1)==0
        && prollyHashCompare(&cs.wsMain.wsReplacedBasis, &h1)==0
        && prollyHashCompare(&cs.wsMain.wsBasis, &h2)==0
        && prollyHashCompare(&cs.wsMain.wsSelfWritten, &h2)==0);
  chunkStoreNoteSelfPublishedWorkingSet(&cs);
  check("ws_fast_self_pub_h2",
        chunkStoreWorkingSetSelfPublished(&cs, "main", &h2)==1);
  chunkStoreClearWorkingSetReplacing(&cs);

  /* Basis tracking a different branch must NOT be overwritten when main is set. */
  chunkStoreSetWorkingSetBasis(&cs, "other_branch", &h1);
  rc = chunkStoreSetBranchWorkingSet(&cs, "main", &h3);
  check("ws_fast_other_basis_preserved", rc==SQLITE_OK
        && cs.wsMain.bWsReplacing==0
        && prollyHashCompare(&cs.wsMain.wsBasis, &h1)==0
        && prollyHashCompare(&cs.refs.aBranches[0].workingSetHash, &h3)==0);
  chunkStoreNoteSelfPublishedWorkingSet(&cs);
  check("ws_fast_self_pub_h3",
        chunkStoreWorkingSetSelfPublished(&cs, "main", &h3)==1);

  /* Multi-branch + multi-session path exercises generic loops. */
  rc = chunkStoreAddBranch(&cs, "dev", &hC);
  check("ws_fast_add_dev", rc==SQLITE_OK);
  chunkStoreAttachWsSession(&cs, &extraSess);
  chunkStoreSetWorkingSetBasis(&cs, "main", &h3);
  chunkStoreSetWorkingSetBasis(&cs, "dev", &h1);
  rc = chunkStoreSetBranchWorkingSet(&cs, "dev", &h4);
  check("ws_multi_set_dev", rc==SQLITE_OK);
  chunkStoreNoteSelfPublishedWorkingSet(&cs);
  check("ws_multi_self_pub_dev",
        chunkStoreWorkingSetSelfPublished(&cs, "dev", &h4)==1);
  rc = chunkStoreGetBranchWorkingSet(&cs, "dev", &hGot);
  check("ws_multi_get_dev", rc==SQLITE_OK && prollyHashCompare(&hGot, &h4)==0);
  chunkStoreDetachWsSession(&cs, &extraSess);

  chunkStoreClose(&cs);
  check("ws_fast_no_leak", sqlite3_memory_used()==memBefore);
}

#ifndef _WIN32
/* Verifies that csCommitPrepareTail page-aligns the 1 MiB zero-tail end to
** 4 KiB while preserving the [512 KiB, 1 MiB] tail contract and clean close. */
static void testPageAlignedZeroTail(void){
  char zPath[256];
  char zLock[280];
  sqlite3 *db = 0;
  sqlite3_stmt *pStmt = 0;
  struct stat stBase, stOpen1, stOpen2, stClosed;
  sqlite3_int64 memBefore = sqlite3_memory_used();
  int rc, i;

  sqlite3_snprintf(sizeof(zPath), zPath, "test_zt_align_%d.db", (int)getpid());
  sqlite3_snprintf(sizeof(zLock), zLock, ".test_zt_align_%d.db-lock", (int)getpid());
  unlink(zPath);
  unlink(zLock);

  rc = sqlite3_open(zPath, &db);
  check("zt_align_open_seed", rc==SQLITE_OK && db!=0);
  if( rc!=SQLITE_OK ) return;
  rc = sqlite3_exec(db,
      "CREATE TABLE t(k INTEGER PRIMARY KEY, v TEXT);"
      "INSERT INTO t VALUES(0, 'seed');"
      "SELECT dolt_commit('-Am', 'seed');", 0, 0, 0);
  check("zt_align_seed", rc==SQLITE_OK);
  sqlite3_close(db);
  db = 0;

  check("zt_align_stat_base", stat(zPath, &stBase)==0);

  rc = sqlite3_open(zPath, &db);
  check("zt_align_reopen", rc==SQLITE_OK && db!=0);
  if( rc==SQLITE_OK ){
    char zSql[128];
    /* First burst of small autocommits triggers initial zero-tail fill. */
    for(i=1; rc==SQLITE_OK && i<=10; i++){
      sqlite3_snprintf(sizeof(zSql), zSql,
          "INSERT INTO t VALUES(%d, 'row_%d');", i, i);
      rc = sqlite3_exec(db, zSql, 0, 0, 0);
    }
    check("zt_align_burst1", rc==SQLITE_OK);
    check("zt_align_stat_open1", stat(zPath, &stOpen1)==0);
#if CS_ZERO_TAIL_ENABLED
    check("zt_align_tail_present1",
          stOpen1.st_size >= stBase.st_size + 524288);
    check("zt_align_4k_aligned1", (stOpen1.st_size & 4095)==0);
#endif

    /* Second burst of ~24 KB rows crosses 1 MiB and triggers a 2nd refill. */
    for(i=11; rc==SQLITE_OK && i<=70; i++){
      sqlite3_snprintf(sizeof(zSql), zSql,
          "INSERT INTO t VALUES(%d, hex(randomblob(12000)));", i);
      rc = sqlite3_exec(db, zSql, 0, 0, 0);
    }
    check("zt_align_burst2", rc==SQLITE_OK);
    check("zt_align_stat_open2", stat(zPath, &stOpen2)==0);
#if CS_ZERO_TAIL_ENABLED
    check("zt_align_grew_past_open1", stOpen2.st_size > stOpen1.st_size);
    check("zt_align_4k_aligned2", (stOpen2.st_size & 4095)==0);
#endif
    sqlite3_close(db);
    db = 0;

    check("zt_align_stat_closed", stat(zPath, &stClosed)==0);
#if CS_ZERO_TAIL_ENABLED
    check("zt_align_trimmed_1mib",
          stOpen2.st_size - stClosed.st_size >= 1
          && stOpen2.st_size - stClosed.st_size <= 1048576);
#endif

    rc = sqlite3_open(zPath, &db);
    if( rc==SQLITE_OK ){
      int nRows = 0;
      rc = sqlite3_prepare_v2(db, "SELECT count(*) FROM t;", -1, &pStmt, 0);
      if( rc==SQLITE_OK && sqlite3_step(pStmt)==SQLITE_ROW ){
        nRows = sqlite3_column_int(pStmt, 0);
      }
      sqlite3_finalize(pStmt);
      check("zt_align_row_count", nRows==71);
      rc = sqlite3_prepare_v2(db, "PRAGMA integrity_check;", -1, &pStmt, 0);
      check("zt_align_integrity", rc==SQLITE_OK
            && sqlite3_step(pStmt)==SQLITE_ROW
            && strcmp((const char*)sqlite3_column_text(pStmt, 0), "ok")==0);
      sqlite3_finalize(pStmt);
      sqlite3_close(db);
    }
  }

  unlink(zPath);
  unlink(zLock);
  check("zt_align_no_leak", sqlite3_memory_used()==memBefore);
}

/* Medium zero-tail (128..192 KiB -> 1 MiB post-payload refill), in-place
** streak recovery after a >192 KiB commit, 8 MiB WAL checkpoint threshold,
** zero-tail SQLITE_FULL fallback truncation, retryBusy unlock coalescing, and
** same-lock bTailVerifiedUnderLock / knownPhysSize reuse. */
static void testMediumZeroTailCheckpointAndLockVerify(void){
  char zPath[128], zLock[128], zCrash[128], zCrashLock[128];
  ChunkStore cs, csCheck;
  ProllyHash hSeed, hBig, hMed[6];
  u8 *pMed = 0, *pBig = 0;
  struct stat st1, st2, stClosed;
  sqlite3_int64 memBefore = sqlite3_memory_used();
  const int nMed = 150 * 1024;
  const int nBig = 210 * 1024;
  int i, rc;

  sqlite3_snprintf(sizeof(zPath), zPath, "test_zt_med_%d.db", (int)getpid());
  sqlite3_snprintf(sizeof(zLock), zLock, ".test_zt_med_%d.db-lock", (int)getpid());
  sqlite3_snprintf(sizeof(zCrash), zCrash, "test_zt_med_crash_%d.db", (int)getpid());
  sqlite3_snprintf(sizeof(zCrashLock), zCrashLock, ".test_zt_med_crash_%d.db-lock", (int)getpid());
  unlink(zPath); unlink(zLock); unlink(zCrash); unlink(zCrashLock);

  pMed = (u8*)malloc((size_t)nMed);
  pBig = (u8*)malloc((size_t)nBig);
  check("zt_med_alloc", pMed!=0 && pBig!=0);
  if( !pMed || !pBig ){
    free(pMed); free(pBig);
    return;
  }
  memset(pMed, 0x3a, (size_t)nMed);
  memset(pBig, 0x5c, (size_t)nBig);

  memset(&cs, 0, sizeof(cs));
  rc = chunkStoreOpen(&cs, 0, zPath, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE);
  check("zt_med_open", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ){
    free(pMed); free(pBig);
    return;
  }

  /* Seed commit creates the file; commit 2 sets nTailStreak=1 (small commit).
  ** Unlocked chunkStoreCommit also exercises knownPhysSize from
  ** bTailVerifiedUnderLock on commit 2+. */
  rc = chunkStorePut(&cs, (const u8*)"seed_init", 9, &hSeed);
  check("zt_med_seed_put", rc==SQLITE_OK);
  rc = chunkStoreCommit(&cs);
  check("zt_med_seed_commit", rc==SQLITE_OK);

  rc = chunkStorePut(&cs, (const u8*)"streak_start", 12, &hSeed);
  check("zt_med_streak_put", rc==SQLITE_OK);
  rc = chunkStoreCommit(&cs);
  check("zt_med_streak_commit", rc==SQLITE_OK);
#if CS_ZERO_TAIL_ENABLED
  check("zt_med_streak_armed", cs.nTailStreak==1);
#endif

  /* Medium commit (~150 KiB, in (128 KiB, 192 KiB]) triggers 1 MiB
  ** post-payload refill (single pwrite, no overlap with commit payload). */
  pMed[0] = 1;
  rc = chunkStorePut(&cs, pMed, nMed, &hMed[0]);
  check("zt_med_put0", rc==SQLITE_OK);
  rc = chunkStoreCommit(&cs);
  check("zt_med_commit0", rc==SQLITE_OK);
  check("zt_med_stat1", stat(zPath, &st1)==0);
#if CS_ZERO_TAIL_ENABLED
  check("zt_med_1mib_refill",
        st1.st_size - cs.file.iFileSize >= CS_ZERO_TAIL_MEDIUM_BYTES - 4096
        && st1.st_size - cs.file.iFileSize <= CS_ZERO_TAIL_MEDIUM_BYTES);
  check("zt_med_4k_aligned", (st1.st_size & 4095)==0);
  /* Verify every byte in [cs.file.iFileSize, st1.st_size) is zero on disk. */
  {
    FILE *fp = fopen(zPath, "rb");
    int allZero = 1;
    check("zt_med_zero_verify_open", fp!=0);
    if( fp && fseek(fp, (long)cs.file.iFileSize, SEEK_SET)==0 ){
      u8 zbuf[8192];
      i64 rem = (i64)st1.st_size - cs.file.iFileSize;
      while( rem > 0 && allZero ){
        size_t want = rem > (i64)sizeof(zbuf) ? sizeof(zbuf) : (size_t)rem;
        size_t got = fread(zbuf, 1, want, fp);
        size_t k;
        if( got != want ){ allZero = 0; break; }
        for(k=0; k<got; k++){
          if( zbuf[k] != 0 ){ allZero = 0; break; }
        }
        rem -= (i64)got;
      }
    }else{
      allZero = 0;
    }
    if( fp ) fclose(fp);
    check("zt_med_tail_all_zero", allZero);
  }
#endif

  /* Next 3 medium commits fit in-place without growing st_size. */
  for(i=1; i<=3; i++){
    pMed[0] = (u8)(i + 1);
    rc = chunkStorePut(&cs, pMed, nMed, &hMed[i]);
    check("zt_med_put_inplace", rc==SQLITE_OK);
    rc = chunkStoreCommit(&cs);
    check("zt_med_commit_inplace", rc==SQLITE_OK);
  }
  check("zt_med_stat2", stat(zPath, &st2)==0);
#if CS_ZERO_TAIL_ENABLED
  check("zt_med_no_growth", st2.st_size==st1.st_size && cs.nTailStreak==1);
#endif

  /* Commit > CS_ZERO_TAIL_MAX_COMMIT (210 KiB) fits in remaining tail and
  ** resets nTailStreak=0; an in-place medium commit restores nTailStreak=1. */
  rc = chunkStorePut(&cs, pBig, nBig, &hBig);
  check("zt_med_big_put", rc==SQLITE_OK);
  rc = chunkStoreCommit(&cs);
  check("zt_med_big_commit", rc==SQLITE_OK);
#if CS_ZERO_TAIL_ENABLED
  check("zt_med_big_resets_streak", cs.nTailStreak==0);
#endif

  pMed[0] = 5;
  rc = chunkStorePut(&cs, pMed, nMed, &hMed[4]);
  check("zt_med_restore_put", rc==SQLITE_OK);
  rc = chunkStoreCommit(&cs);
  check("zt_med_restore_commit", rc==SQLITE_OK);
#if CS_ZERO_TAIL_ENABLED
  check("zt_med_inplace_restores_streak", cs.nTailStreak==1);
#endif

  /* Two consecutive commits under the same held graph lock preserve
  ** bTailVerifiedUnderLock across commits and clear it on unlock;
  ** chunkStoreCommitRetryable coalesces publish+guard unlock even when
  ** bCoalesceUnlock is unset (schema DDL commits). */
  rc = chunkStoreLockAndRefresh(&cs);
  check("zt_med_lock_ok", rc==SQLITE_OK);
  pMed[0] = 6;
  rc = chunkStorePut(&cs, pMed, nMed, &hMed[5]);
  check("zt_med_locked_put1", rc==SQLITE_OK);
  rc = chunkStoreCommit(&cs);
  check("zt_med_locked_commit1", rc==SQLITE_OK);
  check("zt_med_verified_after_commit",
        cs.bTailVerifiedUnderLock==1 && cs.iTailVerifiedSize>=cs.file.iFileSize);
  rc = chunkStorePut(&cs, (const u8*)"same_lock_second", 16, &hSeed);
  check("zt_med_locked_put2", rc==SQLITE_OK);
  cs.bCoalesceUnlock = 0;
  rc = chunkStoreCommitRetryable(&cs, 0, 0);
  check("zt_med_locked_commit2", rc==SQLITE_OK);
  check("zt_med_retryable_coalesced_unlock",
        cs.pDeferredPubUnlock==cs.file.pFile);
  check("zt_med_verified_after_commit2",
        cs.bTailVerifiedUnderLock==1 && cs.iTailVerifiedSize>=cs.file.iFileSize);
  chunkStoreUnlock(&cs);
  check("zt_med_verified_cleared_unlock",
        cs.bTailVerifiedUnderLock==0 && cs.pDeferredPubUnlock==0);

  /* Snapshot the open file with its unclosed 2 MiB zero tail to simulate a
  ** crash and verify recovery opens and reads all committed chunks cleanly. */
  {
    FILE *in = fopen(zPath, "rb");
    FILE *out = fopen(zCrash, "wb");
    u8 buf[8192];
    size_t nRead;
    check("zt_med_crash_copy_open", in!=0 && out!=0);
    if( in && out ){
      while( (nRead = fread(buf, 1, sizeof(buf), in)) > 0 ){
        fwrite(buf, 1, nRead, out);
      }
    }
    if( in ) fclose(in);
    if( out ) fclose(out);
  }
  memset(&csCheck, 0, sizeof(csCheck));
  rc = chunkStoreOpen(&csCheck, 0, zCrash, SQLITE_OPEN_READWRITE);
  check("zt_med_crash_reopen", rc==SQLITE_OK);
  if( rc==SQLITE_OK ){
    u8 *pGot = 0;
    int nGot = 0;
    rc = chunkStoreGet(&csCheck, &hMed[5], &pGot, &nGot);
    check("zt_med_crash_get_med5", rc==SQLITE_OK && nGot==nMed && pGot[0]==6);
    sqlite3_free(pGot);
    chunkStoreClose(&csCheck);
  }

  /* Verify 8 MiB WAL checkpoint threshold: with refsHash set, ~4.2 MiB does
  ** not checkpoint, while crossing 8 MiB triggers a V3 WAL checkpoint. */
  if( getenv("DOLTLITE_WAL_CHECKPOINT_THRESHOLD")==0
   && getenv("DOLTLITE_WAL_CHECKPOINT_CHUNKS")==0 ){
    sqlite3 *db = 0;
    ChunkStore *pDbCs = 0;
    char zCpDb[128], zCpLock[128];
    sqlite3_snprintf(sizeof(zCpDb), zCpDb, "test_cp_8mib_%d.db", (int)getpid());
    sqlite3_snprintf(sizeof(zCpLock), zCpLock, ".test_cp_8mib_%d.db-lock", (int)getpid());
    unlink(zCpDb); unlink(zCpLock);
    rc = sqlite3_open(zCpDb, &db);
    check("cp_8mib_open", rc==SQLITE_OK && db!=0);
    if( rc==SQLITE_OK ){
      rc = sqlite3_exec(db,
          "CREATE TABLE b(id INTEGER PRIMARY KEY, v BLOB);"
          "INSERT INTO b VALUES(1, randomblob(4200000));", 0, 0, 0);
      check("cp_8mib_insert1", rc==SQLITE_OK);
      pDbCs = doltliteGetChunkStore(db);
      check("cp_8mib_no_cp_at_4_2mb",
            pDbCs!=0 && pDbCs->wal.checkpointMagic==0);
      rc = sqlite3_exec(db,
          "INSERT INTO b VALUES(2, randomblob(4200000));", 0, 0, 0);
      check("cp_8mib_insert2", rc==SQLITE_OK);
      check("cp_8mib_cp_at_8_4mb",
            pDbCs!=0 && pDbCs->wal.checkpointMagic==CS_WAL_CHECKPOINT_MAGIC);
      sqlite3_close(db);
      db = 0;
      rc = sqlite3_open(zCpDb, &db);
      check("cp_8mib_reopen", rc==SQLITE_OK && db!=0);
      if( rc==SQLITE_OK ){
        sqlite3_stmt *pStmt = 0;
        int nRows = 0;
        if( sqlite3_prepare_v2(db, "SELECT count(*) FROM b;", -1, &pStmt, 0)==SQLITE_OK
         && sqlite3_step(pStmt)==SQLITE_ROW ){
          nRows = sqlite3_column_int(pStmt, 0);
        }
        sqlite3_finalize(pStmt);
        check("cp_8mib_reopen_rows", nRows==2);
        sqlite3_close(db);
      }
    }
    unlink(zCpDb); unlink(zCpLock);
  }
  /* Verify post-payload zero-tail hitting SQLITE_FULL still commits cleanly,
  ** sets bTailFull=1, and truncates to exact unrounded logical iFileSize. */
  {
    sqlite3_vfs *pOrig = sqlite3_vfs_find(0);
    sqlite3_vfs limVfs;
    ChunkStore csLim, csLimReopen;
    ProllyHash hLim[3];
    char zLim[128], zLimLock[128];
    struct stat stLim;

    sqlite3_snprintf(sizeof(zLim), zLim, "test_zt_lim_%d.db", (int)getpid());
    sqlite3_snprintf(sizeof(zLimLock), zLimLock, ".test_zt_lim_%d.db-lock", (int)getpid());
    unlink(zLim); unlink(zLimLock);

    gSpyParentVfs = pOrig;
    memset(&limVfs, 0, sizeof(limVfs));
    limVfs.iVersion = 1;
    limVfs.szOsFile = (int)sizeof(SpyFile);
    limVfs.mxPathname = pOrig->mxPathname;
    limVfs.zName = "doltlite_zt_limit_vfs";
    limVfs.xOpen = spyOpen;
    limVfs.xDelete = spyDelete;
    limVfs.xAccess = spyAccess;
    limVfs.xFullPathname = spyFullPathname;
    limVfs.xRandomness = spyRandomness;
    limVfs.xSleep = spySleep;
    limVfs.xCurrentTime = spyCurrentTime;
    rc = sqlite3_vfs_register(&limVfs, 0);
    check("zt_lim_vfs_reg", rc==SQLITE_OK);
    if( rc==SQLITE_OK ){
      memset(&csLim, 0, sizeof(csLim));
      rc = chunkStoreOpen(&csLim, &limVfs, zLim,
                          SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE);
      check("zt_lim_open", rc==SQLITE_OK);
      if( rc==SQLITE_OK ){
        gSpyWriteLimit = 0;
        rc = chunkStorePut(&csLim, (const u8*)"lim_seed_0", 10, &hLim[0]);
        if( rc==SQLITE_OK ) rc = chunkStoreCommit(&csLim);
        check("zt_lim_c0", rc==SQLITE_OK);
        rc = chunkStorePut(&csLim, (const u8*)"lim_seed_1", 10, &hLim[1]);
        if( rc==SQLITE_OK ) rc = chunkStoreCommit(&csLim);
        check("zt_lim_c1", rc==SQLITE_OK);
        /* Cap file growth below the 1 MiB zero tail, above commit #2's size. */
        gSpyWriteLimit = csLim.file.iFileSize + 131072;
        rc = chunkStorePut(&csLim, (const u8*)"lim_after_full", 14, &hLim[2]);
        if( rc==SQLITE_OK ) rc = chunkStoreCommit(&csLim);
        gSpyWriteLimit = 0;
        check("zt_lim_c2_ok", rc==SQLITE_OK);
        check("zt_lim_stat", stat(zLim, &stLim)==0);
#if CS_ZERO_TAIL_ENABLED
        check("zt_lim_btailfull", csLim.bTailFull==1);
        check("zt_lim_exact_size", (i64)stLim.st_size==csLim.file.iFileSize);
#endif
        chunkStoreClose(&csLim);

        memset(&csLimReopen, 0, sizeof(csLimReopen));
        rc = chunkStoreOpen(&csLimReopen, 0, zLim, SQLITE_OPEN_READWRITE);
        check("zt_lim_reopen", rc==SQLITE_OK);
        if( rc==SQLITE_OK ){
          u8 *pGot = 0;
          int nGot = 0;
          rc = chunkStoreGet(&csLimReopen, &hLim[2], &pGot, &nGot);
          check("zt_lim_get_c2", rc==SQLITE_OK && nGot==14
                && memcmp(pGot, "lim_after_full", 14)==0);
          sqlite3_free(pGot);
          chunkStoreClose(&csLimReopen);
        }
      }
      sqlite3_vfs_unregister(&limVfs);
    }
    unlink(zLim); unlink(zLimLock);
  }
  chunkStoreClose(&cs);
  check("zt_med_stat_closed", stat(zPath, &stClosed)==0);
#if CS_ZERO_TAIL_ENABLED
  check("zt_med_trimmed_on_close", stClosed.st_size < st2.st_size);
#endif
  free(pMed); free(pBig);
  unlink(zPath); unlink(zLock); unlink(zCrash); unlink(zCrashLock);
  check("zt_med_no_leak", sqlite3_memory_used()==memBefore);
}
#endif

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
  testVfsFilename();
  testNoReadLockPreservedAcrossReload();
  testIdleConnAcrossTwoGcAndAmend();
  testPsowZeroTailSealedRootAndSkipZeroTail();
  testDrainPendingNewDbAndNonPsowAfterGc();
  testPublishedWorkingSetAfterGcAndMovedInode();
#ifndef _WIN32
  testReadOnlyConnInUnwritableDirFollowsGc();
#endif
  testLegacyManifestIntMaxAndIndexOffsetBounds();
  testIncrementalTailRefreshDetectsLargeZeroHole();
  testChunkIndexBloomNoFalseNegativesAndOom();
  testMemSegFixedSegmentSealRollbackAndOom();
  testNodeBuilderSlopAndFastPath();
  testMergeIndexRadixSortAndEdgeCases();
  testFileSegWriteBufCommitRollbackAndOom();
  testDirectWriteBufBatchCommitDedupOomAndBorrow();
  testInRamCheckpointSpoolMerge();
  testFastCatIdxAndCatalogPatchCache();
  testSpoolRadixSortDedupAndEdgeCases();
  testCatalogScratchReuseGrowAndRollback();
  testRefsSerializeStackFastPathAndFallback();
  testRefsUndoRestoresEmptyGroup();
  testWorkingSetSingleBranchFastPathVsMulti();
#ifndef _WIN32
  testPageAlignedZeroTail();
  testMediumZeroTailCheckpointAndLockVerify();
#endif

  sqlite3_shutdown();
  return dlTestSummary();
}

#else
int main(void){ return 0; }
#endif
