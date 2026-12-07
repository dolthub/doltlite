#include <stdio.h>
#include <string.h>
#include <stdlib.h>
#include <unistd.h>
#include "sqlite3.h"
#include "chunk_store.h"
#include "doltlite_commit.h"
#include "lib/c_test_sql.h"

static int captureTip(sqlite3 *db, const char *zBranch, ProllyHash *pTip){
  char zSql[256];
  const char *zHex;
  sqlite3_snprintf(sizeof(zSql), zSql,
      "SELECT hash FROM dolt_branches WHERE name='%s'", zBranch);
  zHex = dlQueryScalarText(db, zSql);
  if( strlen(zHex)!=40 ) return SQLITE_ERROR;
  return doltliteHexToHash(zHex, pTip);
}

static int captureWorkingSet(const char *path, const char *zBranch,
                             ProllyHash *pWs){
  ChunkStore cs;
  int rc = chunkStoreOpen(&cs, sqlite3_vfs_find(0), path,
                          SQLITE_OPEN_READONLY | SQLITE_OPEN_MAIN_DB);
  if( rc!=SQLITE_OK ) return rc;
  rc = chunkStoreGetBranchWorkingSet(&cs, zBranch, pWs);
  chunkStoreClose(&cs);
  return rc;
}

static int storeHasChunk(const char *path, const ProllyHash *pHash, int *pHas){
  ChunkStore cs;
  int rc = chunkStoreOpen(&cs, sqlite3_vfs_find(0), path,
                          SQLITE_OPEN_READONLY | SQLITE_OPEN_MAIN_DB);
  *pHas = 0;
  if( rc!=SQLITE_OK ) return rc;
  rc = chunkStoreHas(&cs, pHash, pHas);
  chunkStoreClose(&cs);
  return rc;
}

/* The moved-file ownership check refuses to adopt a file at this handle's path
** unless the file holds one of the handle's branch tips. That is only sound if
** GC preserves every branch tip -- including a tip the handle remembers from an
** arbitrarily stale view, which survives as an ancestor of whatever the branch
** has since become. These tests pin that contract at the chunk level so a
** change to GC's root set fails here instead of silently breaking moved-file
** correctness. */
static void test_tip_survives_gc(void){
  const char *path = "test_gc_tip_basic.db";
  sqlite3 *db = 0;
  ProllyHash seedTip, tip1;
  int has = 0;

  printf("--- Tip survival: seed and committed tips across dolt_gc ---\n");
  dlTestRemoveDb(path);

  sqlite3_open(path, &db);
  check("basic_seed_tip_captured", captureTip(db, "main", &seedTip)==SQLITE_OK);
  check("basic_gc_on_seed_only",
        strstr(dlQueryScalarText(db, "SELECT dolt_gc()"), "error")==0);
  sqlite3_close(db);
  check("basic_seed_tip_survives",
        storeHasChunk(path, &seedTip, &has)==SQLITE_OK && has);

  sqlite3_open(path, &db);
  check("basic_setup", dlExecSqlQuiet(db,
      "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);"
      "INSERT INTO t VALUES(1,'a');")==SQLITE_OK);
  check("basic_commit",
        strlen(dlQueryScalarText(db, "SELECT dolt_commit('-A','-m','c1')"))==40);
  check("basic_tip_captured", captureTip(db, "main", &tip1)==SQLITE_OK);
  check("basic_gc",
        strstr(dlQueryScalarText(db, "SELECT dolt_gc()"), "error")==0);
  sqlite3_close(db);
  check("basic_tip_survives",
        storeHasChunk(path, &tip1, &has)==SQLITE_OK && has);
  check("basic_seed_still_reachable_as_ancestor",
        storeHasChunk(path, &seedTip, &has)==SQLITE_OK && has);

  dlTestRemoveDb(path);
}

static void test_stale_tip_survives_peer_advance_and_gc(void){
  const char *path = "test_gc_tip_stale.db";
  sqlite3 *db = 0;
  ProllyHash staleTip, staleWs;
  int has = 0;
  int i;

  printf("--- Tip survival: stale tip across peer advance + gc; working set does not ---\n");
  dlTestRemoveDb(path);

  sqlite3_open(path, &db);
  check("stale_setup", dlExecSqlQuiet(db,
      "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);"
      "INSERT INTO t VALUES(1,'a');")==SQLITE_OK);
  check("stale_commit",
        strlen(dlQueryScalarText(db, "SELECT dolt_commit('-A','-m','old')"))==40);
  check("stale_tip_captured", captureTip(db, "main", &staleTip)==SQLITE_OK);
  sqlite3_close(db);
  check("stale_ws_captured",
        captureWorkingSet(path, "main", &staleWs)==SQLITE_OK);

  for(i=0; i<3; i++){
    char zSql[128];
    sqlite3_open(path, &db);
    sqlite3_snprintf(sizeof(zSql), zSql,
        "INSERT INTO t VALUES(%d+10, 'p%d');", i, i);
    check("stale_peer_write", dlExecSqlQuiet(db, zSql)==SQLITE_OK);
    check("stale_peer_commit",
          strlen(dlQueryScalarText(db, "SELECT dolt_commit('-A','-m','adv')"))==40);
    check("stale_peer_gc",
          strstr(dlQueryScalarText(db, "SELECT dolt_gc()"), "error")==0);
    sqlite3_close(db);
  }

  check("stale_tip_survives_repeated_gc",
        storeHasChunk(path, &staleTip, &has)==SQLITE_OK && has);
  /* The negative space: the stale working-set root is legitimately swept once a
  ** peer advances, which is why the ownership check must not probe it. */
  check("stale_working_set_swept",
        storeHasChunk(path, &staleWs, &has)==SQLITE_OK && !has);

  dlTestRemoveDb(path);
}

static void test_tip_survives_vacuum(void){
  const char *path = "test_gc_tip_vacuum.db";
  sqlite3 *db = 0;
  ProllyHash tip;
  int has = 0;

  printf("--- Tip survival: VACUUM is gc ---\n");
  dlTestRemoveDb(path);

  sqlite3_open(path, &db);
  check("vacuum_setup", dlExecSqlQuiet(db,
      "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);"
      "INSERT INTO t VALUES(1,'a');")==SQLITE_OK);
  check("vacuum_commit",
        strlen(dlQueryScalarText(db, "SELECT dolt_commit('-A','-m','c1')"))==40);
  check("vacuum_tip_captured", captureTip(db, "main", &tip)==SQLITE_OK);
  check("vacuum_more_writes", dlExecSqlQuiet(db,
      "INSERT INTO t VALUES(2,'b'); DELETE FROM t WHERE id=2;")==SQLITE_OK);
  check("vacuum_runs", dlExecSqlQuiet(db, "VACUUM;")==SQLITE_OK);
  sqlite3_close(db);
  check("vacuum_tip_survives",
        storeHasChunk(path, &tip, &has)==SQLITE_OK && has);

  dlTestRemoveDb(path);
}

static void test_branch_tips_across_gc(void){
  const char *path = "test_gc_tip_branches.db";
  sqlite3 *db = 0;
  ProllyHash featTip;
  int has = 0;

  printf("--- Tip survival: side branch kept; deleted branch's unique tip collected ---\n");
  dlTestRemoveDb(path);

  sqlite3_open(path, &db);
  check("branch_setup", dlExecSqlQuiet(db,
      "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);"
      "INSERT INTO t VALUES(1,'a');")==SQLITE_OK);
  check("branch_base_commit",
        strlen(dlQueryScalarText(db, "SELECT dolt_commit('-A','-m','base')"))==40);
  check("branch_create",
        strstr(dlQueryScalarText(db, "SELECT dolt_branch('feat')"), "error")==0);
  check("branch_checkout",
        strstr(dlQueryScalarText(db, "SELECT dolt_checkout('feat')"), "error")==0);
  check("branch_feat_write",
        dlExecSqlQuiet(db, "INSERT INTO t VALUES(2,'feat');")==SQLITE_OK);
  check("branch_feat_commit",
        strlen(dlQueryScalarText(db, "SELECT dolt_commit('-A','-m','feat')"))==40);
  check("branch_feat_tip_captured", captureTip(db, "feat", &featTip)==SQLITE_OK);
  check("branch_back_to_main",
        strstr(dlQueryScalarText(db, "SELECT dolt_checkout('main')"), "error")==0);
  check("branch_main_advance", dlExecSqlQuiet(db,
      "INSERT INTO t VALUES(3,'main');")==SQLITE_OK);
  check("branch_main_commit",
        strlen(dlQueryScalarText(db, "SELECT dolt_commit('-A','-m','main2')"))==40);
  check("branch_gc_keeps_side_branch",
        strstr(dlQueryScalarText(db, "SELECT dolt_gc()"), "error")==0);
  sqlite3_close(db);
  check("branch_feat_tip_survives",
        storeHasChunk(path, &featTip, &has)==SQLITE_OK && has);

  /* Deleting feat makes its unique tip unreachable; gc collects it. A handle
  ** that only remembers deleted branches then fails the ownership proof and
  ** goes read-only, which is the intended behavior for a database that has
  ** genuinely moved on without it. */
  sqlite3_open(path, &db);
  check("branch_delete",
        strstr(dlQueryScalarText(db, "SELECT dolt_branch('-D','feat')"), "error")==0);
  check("branch_gc_after_delete",
        strstr(dlQueryScalarText(db, "SELECT dolt_gc()"), "error")==0);
  sqlite3_close(db);
  check("branch_deleted_tip_collected",
        storeHasChunk(path, &featTip, &has)==SQLITE_OK && !has);

  dlTestRemoveDb(path);
}

static int seedAllocationFixture(
  const char *path, ProllyHash *pDead, int nLive
){
  sqlite3 *db = 0;
  ChunkStore cs;
  int i, wrote = 0;
  int rc;

  dlTestRemoveDb(path);
  rc = sqlite3_open(path, &db);
  if( rc==SQLITE_OK ){
    rc = dlExecSqlQuiet(db,
        "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);"
        "INSERT INTO t VALUES(1,'kept');"
        "SELECT dolt_commit('-Am','kept');");
  }
  sqlite3_close(db);
  if( rc!=SQLITE_OK ) return rc;
  rc = chunkStoreOpen(&cs, sqlite3_vfs_find(0), path,
                      SQLITE_OPEN_READWRITE | SQLITE_OPEN_MAIN_DB);
  if( rc!=SQLITE_OK ) return rc;
  rc = chunkStoreLockAndRefresh(&cs);
  if( rc==SQLITE_OK && nLive>0 ){
    DoltliteCommit commit;
    ProllyHash tip;
    u8 *data = 0;
    int nData = 0;
    ProllyHash *aTips = sqlite3_malloc64((sqlite3_uint64)nLive*sizeof(ProllyHash));
    memset(&commit, 0, sizeof(commit));
    rc = aTips ? chunkStoreFindBranch(&cs, "main", &tip) : SQLITE_NOMEM;
    if( rc==SQLITE_OK ) rc = chunkStoreGet(&cs, &tip, &data, &nData);
    if( rc==SQLITE_OK ) rc = doltliteCommitDeserialize(data, nData, &commit);
    sqlite3_free(data);
    for(i=nLive-1; rc==SQLITE_OK && i>=0; i--){
      int j;
      data = 0;
      commit.nParents = 0;
      commit.timestamp = i;
      for(j=8*i+1; j<nLive && j<=8*i+8; j++){
        commit.aParents[commit.nParents++] = aTips[j];
      }
      if( commit.nParents==0 ) commit.aParents[commit.nParents++] = tip;
      rc = doltliteCommitSerialize(&commit, &data, &nData);
      if( rc==SQLITE_OK ) rc = chunkStorePut(&cs, data, nData, &aTips[i]);
      sqlite3_free(data);
    }
    doltliteCommitClear(&commit);
    if( rc==SQLITE_OK ) rc = chunkStoreUpdateBranch(&cs, "main", &aTips[0]);
    sqlite3_free(aTips);
    if( rc==SQLITE_OK ) rc = chunkStoreSerializeRefs(&cs);
  }
  for(i=0; rc==SQLITE_OK && i<40000; i++){
    u8 data[4];
    data[0] = (u8)i;
    data[1] = (u8)(i>>8);
    data[2] = (u8)(i>>16);
    data[3] = (u8)(i>>24);
    rc = chunkStorePut(&cs, data, sizeof(data), pDead);
  }
  if( rc==SQLITE_OK ) rc = chunkStoreCommit(&cs);
  if( rc==SQLITE_OK ) rc = csWriteWalCheckpoint(&cs, 1, &wrote);
  if( rc==SQLITE_OK && !wrote && cs.wal.checkpointMagic==0 ) rc = SQLITE_ERROR;
  chunkStoreUnlock(&cs);
  chunkStoreClose(&cs);
  return rc;
}

static void test_gc_allocation_budget(void){
  const char *path = "test_gc_allocation.db";
  const char *copy = "test_gc_allocation_copy.db";
  const char *aSql[] = {
    "VACUUM", "SELECT dolt_gc()", "VACUUM INTO 'test_gc_allocation_copy.db'"
  };
  ProllyHash dead;
  ChunkStore cs;
  sqlite3 *db = 0;
  sqlite3_int64 oldLimit;
  int rc, i, has;

  rc = seedAllocationFixture(path, &dead, 0);
  check("allocation_seed_lazy_index", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto allocation_done;
  rc = chunkStoreOpen(&cs, sqlite3_vfs_find(0), path,
                      SQLITE_OPEN_READONLY | SQLITE_OPEN_MAIN_DB);
  check("allocation_open_lazy_index", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto allocation_done;
  check("allocation_index_has_no_overlay",
        cs.index.lazy.active && cs.index.lazy.nEntries>40000 && cs.index.nIndex==0);
  oldLimit = sqlite3_hard_heap_limit64(sqlite3_memory_used()+2*1024*1024);
  rc = csMaterializeIndex(&cs);
  sqlite3_hard_heap_limit64(oldLimit);
  check("allocation_materialize_with_2mib_headroom", rc==SQLITE_OK);
  rc = chunkStoreHas(&cs, &dead, &has);
  check("allocation_materialize_keeps_index_entries", rc==SQLITE_OK && has);
  chunkStoreClose(&cs);

  for(i=0; i<3; i++){
    const char *resultPath = i==2 ? copy : path;
    dlTestRemoveDb(copy);
    rc = seedAllocationFixture(path, &dead, 0);
    check("allocation_gc_seed", rc==SQLITE_OK);
    if( rc!=SQLITE_OK ) goto allocation_done;
    rc = sqlite3_open(path, &db);
    check("allocation_gc_open", rc==SQLITE_OK);
    if( rc!=SQLITE_OK ) goto allocation_done;
    oldLimit = sqlite3_hard_heap_limit64(sqlite3_memory_used()+2*1024*1024);
    rc = dlExecSqlQuiet(db, aSql[i]);
    sqlite3_hard_heap_limit64(oldLimit);
    if( rc!=SQLITE_OK ) fprintf(stderr, "%s: %s\n", aSql[i], sqlite3_errmsg(db));
    check("allocation_gc_with_2mib_headroom", rc==SQLITE_OK);
    sqlite3_close(db);
    db = 0;
    if( rc!=SQLITE_OK ) continue;
    rc = storeHasChunk(resultPath, &dead, &has);
    check("allocation_gc_collects_unreachable", rc==SQLITE_OK && !has);
    rc = sqlite3_open(resultPath, &db);
    check("allocation_gc_reopen", rc==SQLITE_OK);
    check("allocation_gc_preserves_rows",
          strcmp(dlQueryScalarText(db, "SELECT v FROM t WHERE id=1"), "kept")==0);
    check("allocation_gc_preserves_history",
          strcmp(dlQueryScalarText(db, "SELECT count(*) FROM dolt_log"), "2")==0);
    check("allocation_gc_integrity",
          strcmp(dlQueryScalarText(db, "PRAGMA integrity_check"), "ok")==0);
    sqlite3_close(db);
    db = 0;
  }

allocation_done:
  if( db ) sqlite3_close(db);
  dlTestRemoveDb(path);
  dlTestRemoveDb(copy);
}

static void test_gc_live_allocation_budget(void){
  const char *path = "test_gc_live_allocation.db";
  const char *copy = "test_gc_live_copy.db";
  const char *aSql[] = {
    "VACUUM", "SELECT dolt_gc()", "VACUUM INTO 'test_gc_live_copy.db'"
  };
  int i, rc, has;
  ProllyHash dead;
  sqlite3 *db = 0;
  sqlite3_int64 oldLimit;

  for(i=0; i<3; i++){
    const char *resultPath = i==2 ? copy : path;
    ChunkStore cs;
    dlTestRemoveDb(copy);
    rc = seedAllocationFixture(path, &dead, 40000);
    check("live_allocation_seed", rc==SQLITE_OK);
    if( rc!=SQLITE_OK ) break;
    rc = sqlite3_open(path, &db);
    check("live_allocation_open", rc==SQLITE_OK);
    if( rc!=SQLITE_OK ) break;
    oldLimit = sqlite3_hard_heap_limit64(sqlite3_memory_used()+5*1024*1024);
    rc = dlExecSqlQuiet(db, aSql[i]);
    sqlite3_hard_heap_limit64(oldLimit);
    if( rc!=SQLITE_OK ) fprintf(stderr, "%s: %s\n", aSql[i], sqlite3_errmsg(db));
    check("live_allocation_gc_with_5mib_headroom", rc==SQLITE_OK);
    if( rc!=SQLITE_OK ){
      check("live_allocation_failed_gc_preserves_history",
            strcmp(dlQueryScalarText(db, "SELECT count(*) FROM dolt_log"), "40002")==0);
      rc = dlExecSqlQuiet(db, aSql[i]);
      check("live_allocation_retry", rc==SQLITE_OK);
    }
    sqlite3_close(db);
    db = 0;
    if( rc!=SQLITE_OK ) continue;
    rc = storeHasChunk(resultPath, &dead, &has);
    check("live_allocation_collects_unreachable", rc==SQLITE_OK && !has);
    rc = sqlite3_open(resultPath, &db);
    check("live_allocation_reopen", rc==SQLITE_OK);
    if( rc!=SQLITE_OK ) break;
    check("live_allocation_preserves_rows",
          strcmp(dlQueryScalarText(db, "SELECT v FROM t WHERE id=1"), "kept")==0);
    check("live_allocation_preserves_history",
          strcmp(dlQueryScalarText(db, "SELECT count(*) FROM dolt_log"), "40002")==0);
    check("live_allocation_integrity",
          strcmp(dlQueryScalarText(db, "PRAGMA integrity_check"), "ok")==0);
    sqlite3_close(db);
    db = 0;
    rc = chunkStoreOpen(&cs, sqlite3_vfs_find(0), resultPath,
                        SQLITE_OPEN_READONLY | SQLITE_OPEN_MAIN_DB);
    check("live_allocation_open_compacted_index", rc==SQLITE_OK);
    if( rc!=SQLITE_OK ) break;
    chunkIndexReplaceEntries(&cs.index, 0, 0);
    oldLimit = sqlite3_hard_heap_limit64(
        sqlite3_memory_used()+256*1024);
    rc = csReadIndex(&cs);
    sqlite3_hard_heap_limit64(oldLimit);
    check("live_allocation_read_index_without_full_copy", rc==SQLITE_OK);
    if( rc==SQLITE_OK ){
      rc = chunkStoreHas(&cs, &dead, &has);
      check("live_allocation_lazy_lookup", rc==SQLITE_OK && !has);
    }
    chunkStoreClose(&cs);
    rc = chunkStoreOpen(&cs, sqlite3_vfs_find(0), resultPath,
                        SQLITE_OPEN_READWRITE | SQLITE_OPEN_MAIN_DB);
    check("live_allocation_checkpoint_open", rc==SQLITE_OK);
    if( rc==SQLITE_OK ){
      int wrote = 0;
      rc = chunkStoreLockAndRefresh(&cs);
      if( rc==SQLITE_OK ){
        oldLimit = sqlite3_hard_heap_limit64(sqlite3_memory_used()+1024*1024);
        rc = csWriteWalCheckpoint(&cs, 1, &wrote);
        sqlite3_hard_heap_limit64(oldLimit);
      }
      check("live_allocation_checkpoint_with_1mib_headroom", rc==SQLITE_OK && wrote);
      chunkStoreUnlock(&cs);
      chunkStoreClose(&cs);
    }
    rc = sqlite3_open(resultPath, &db);
    check("live_allocation_checkpoint_reopen", rc==SQLITE_OK);
    check("live_allocation_checkpoint_history",
          strcmp(dlQueryScalarText(db, "SELECT count(*) FROM dolt_log"), "40002")==0);
    check("live_allocation_write_after_checkpoint",
          dlExecSqlQuiet(db, "INSERT INTO t VALUES(2,'after'); SELECT dolt_commit('-Am','after');")==SQLITE_OK);
    sqlite3_close(db);
    db = 0;
  }
  if( db ) sqlite3_close(db);
  dlTestRemoveDb(path);
  dlTestRemoveDb(copy);
}

static void indexTestHash(ProllyHash *h, int i){
  memset(h, 0, sizeof(*h));
  h->data[0] = (u8)(i>>24);
  h->data[1] = (u8)(i>>16);
  h->data[2] = (u8)(i>>8);
  h->data[3] = (u8)i;
}

static sqlite3_vfs *pSpoolVfs;
static sqlite3_io_methods spoolMethods;
static int (*xSpoolRead)(sqlite3_file*, void*, int, sqlite3_int64);
static int nSpoolOpen;
static int nSpoolRead;
static int failNextSpoolRead;

static int spoolRead(sqlite3_file *f, void *buf, int n, sqlite3_int64 off){
  nSpoolRead++;
  if( failNextSpoolRead ){
    failNextSpoolRead = 0;
    if( n>0 ) memset(buf, 0xA5, n>64 ? 64 : n);
    return SQLITE_IOERR_READ;
  }
  return xSpoolRead(f, buf, n, off);
}

static int spoolOpen(
  sqlite3_vfs *vfs, const char *path, sqlite3_file *f, int flags, int *out
){
  int rc = pSpoolVfs->xOpen(pSpoolVfs, path, f, flags, out);
  (void)vfs;
  nSpoolOpen++;
  if( rc==SQLITE_OK ){
    spoolMethods = *f->pMethods;
    xSpoolRead = spoolMethods.xRead;
    spoolMethods.xRead = spoolRead;
    f->pMethods = &spoolMethods;
  }
  return rc;
}

static void test_index_spool(void){
  ChunkIndexSpool *p = 0;
  ChunkIndexEntry e;
  sqlite3_vfs vfs;
  sqlite3_int64 oldLimit = sqlite3_hard_heap_limit64(sqlite3_memory_used()+512*1024);
  int i, maxRead = 0, rc;
  pSpoolVfs = sqlite3_vfs_find(0);
  vfs = *pSpoolVfs;
  vfs.xOpen = spoolOpen;
  rc = csIndexSpoolInit(&vfs, &p);
  for(i=0; rc==SQLITE_OK && i<80000; i++){
    int key = (int)(((sqlite3_int64)i*7919)%40000);
    indexTestHash(&e.hash, key);
    e.offset = key+CHUNK_MANIFEST_SIZE;
    e.size = key;
    rc = csIndexSpoolAdd(p, &e);
  }
  if( rc==SQLITE_OK ) rc = csIndexSpoolFinish(p);
  check("spool_sort_and_deduplicate_with_512kib", rc==SQLITE_OK);
  if( rc==SQLITE_OK ){
    check("spool_unique_count", csIndexSpoolCount(p)==40000);
    for(i=0; rc==SQLITE_OK && i<40000; i++){
      ProllyHash h;
      indexTestHash(&h, i);
      rc = csIndexSpoolGet(p, i, &e);
      if( rc==SQLITE_OK && (memcmp(&e.hash, &h, sizeof(h))
       || e.size!=i || e.offset!=i+CHUNK_MANIFEST_SIZE) ) rc = SQLITE_ERROR;
    }
    check("spool_sorted_entries", rc==SQLITE_OK);
    for(i=39999; rc==SQLITE_OK && i>=0; i-=97){
      ProllyHash h;
      int found;
      indexTestHash(&h, i);
      rc = csIndexSpoolFind(p, &h, &found);
      if( rc==SQLITE_OK && found!=i ) rc = SQLITE_ERROR;
    }
    check("spool_random_lookup", rc==SQLITE_OK);
    for(i=0; rc==SQLITE_OK && i<1000; i++){
      ProllyHash h;
      int found, before = nSpoolRead;
      int key = (i*7919)%40000;
      indexTestHash(&h, key);
      rc = csIndexSpoolFind(p, &h, &found);
      if( rc==SQLITE_OK && found!=key ) rc = SQLITE_ERROR;
      if( nSpoolRead-before>maxRead ) maxRead = nSpoolRead-before;
    }
    check("spool_lookup_reads_at_most_one_block", rc==SQLITE_OK && maxRead<=1);
    printf("spool lookup maximum block reads: %d\n", maxRead);
  }
  csIndexSpoolFree(p);
  sqlite3_hard_heap_limit64(oldLimit);
}

static void test_index_spool_bounds(void){
  static const int sizes[] = {0, 1, 127, 128, 129, 1048576, 1048577};
  int k;
  for(k=0; k<(int)(sizeof(sizes)/sizeof(sizes[0])); k++){
    ChunkIndexSpool *p = 0;
    ChunkIndexEntry e;
    ProllyHash h;
    sqlite3_int64 oldLimit = sqlite3_hard_heap_limit64(sqlite3_memory_used()+512*1024);
    int i, found, n = sizes[k];
    int rc = csIndexSpoolInit(sqlite3_vfs_find(0), &p);
    for(i=0; rc==SQLITE_OK && i<n; i++){
      indexTestHash(&e.hash, 2*i+2);
      e.offset = i+CHUNK_MANIFEST_SIZE;
      e.size = i;
      rc = csIndexSpoolAdd(p, &e);
    }
    if( rc==SQLITE_OK ) rc = csIndexSpoolFinish(p);
    if( rc==SQLITE_OK ) rc = csIndexSpoolFinish(p);
    if( rc==SQLITE_OK && csIndexSpoolCount(p)!=n ) rc = SQLITE_ERROR;
    for(i=0; rc==SQLITE_OK && i<n; i+=MAX(1,n/127)){
      indexTestHash(&h, 2*i+2);
      rc = csIndexSpoolFind(p, &h, &found);
      if( rc==SQLITE_OK && found!=i ) rc = SQLITE_ERROR;
      indexTestHash(&h, 2*i+1);
      if( rc==SQLITE_OK ) rc = csIndexSpoolFind(p, &h, &found);
      if( rc==SQLITE_OK && found!=-1 ) rc = SQLITE_ERROR;
    }
    if( rc==SQLITE_OK && n>0 ){
      indexTestHash(&h, 2*n);
      rc = csIndexSpoolFind(p, &h, &found);
      if( rc==SQLITE_OK && found!=n-1 ) rc = SQLITE_ERROR;
    }
    indexTestHash(&h, 2*n+3);
    if( rc==SQLITE_OK ) rc = csIndexSpoolFind(p, &h, &found);
    if( rc==SQLITE_OK && found!=-1 ) rc = SQLITE_ERROR;
    check("spool_edge_and_missing_hashes_with_512kib", rc==SQLITE_OK);
    csIndexSpoolFree(p);
    sqlite3_hard_heap_limit64(oldLimit);
  }
}

static void test_index_spool_in_ram(void){
  static const int sizes[] = {0, 1, 127, 8192};
  sqlite3_vfs vfs;
  int k;
  pSpoolVfs = sqlite3_vfs_find(0);
  vfs = *pSpoolVfs;
  vfs.xOpen = spoolOpen;
  for(k=0; k<(int)(sizeof(sizes)/sizeof(sizes[0])); k++){
    ChunkIndexSpool *p = 0;
    ChunkIndexEntry e;
    int n = sizes[k], i, rc, opensBefore = nSpoolOpen, readsBefore = nSpoolRead;
    rc = csIndexSpoolInit(&vfs, &p);
    for(i=0; rc==SQLITE_OK && i<n; i++){
      int key = (int)(((sqlite3_int64)i*7919) % (n>0 ? n : 1));
      indexTestHash(&e.hash, key);
      e.offset = key + CHUNK_MANIFEST_SIZE;
      e.size = key;
      rc = csIndexSpoolAdd(p, &e);
    }
    if( rc==SQLITE_OK ) rc = csIndexSpoolFinish(p);
    check("spool_in_ram_no_disk_io",
          rc==SQLITE_OK && nSpoolOpen==opensBefore && nSpoolRead==readsBefore
          && csIndexSpoolCount(p)==n);
    for(i=0; rc==SQLITE_OK && i<n; i++){
      ProllyHash h;
      int found = -1;
      indexTestHash(&h, i);
      rc = csIndexSpoolGet(p, i, &e);
      if( rc==SQLITE_OK && (memcmp(&e.hash, &h, sizeof(h))!=0
       || e.offset!=i+CHUNK_MANIFEST_SIZE || e.size!=i) ) rc = SQLITE_ERROR;
      if( rc==SQLITE_OK && (i==0 || i==n-1 || (i%127)==0) ){
        rc = csIndexSpoolFind(p, &h, &found);
        if( rc==SQLITE_OK && found!=i ) rc = SQLITE_ERROR;
      }
    }
    check("spool_in_ram_sorted_and_searchable",
          rc==SQLITE_OK && nSpoolOpen==opensBefore && nSpoolRead==readsBefore);
    csIndexSpoolFree(p);
  }
  {
    ChunkIndexSpool *p = 0;
    ChunkIndexEntry e;
    int i, rc, opensBefore = nSpoolOpen;
    rc = csIndexSpoolInit(&vfs, &p);
    for(i=0; rc==SQLITE_OK && i<8193; i++){
      indexTestHash(&e.hash, 8192 - i);
      e.offset = i + CHUNK_MANIFEST_SIZE;
      e.size = i;
      rc = csIndexSpoolAdd(p, &e);
    }
    if( rc==SQLITE_OK ) rc = csIndexSpoolFinish(p);
    check("spool_spills_at_8193",
          rc==SQLITE_OK && nSpoolOpen>opensBefore && csIndexSpoolCount(p)==8193);
    csIndexSpoolFree(p);
  }
}

static void test_index_spool_read_error(void){
  ChunkIndexSpool *p = 0;
  ChunkIndexEntry e;
  ProllyHash h;
  sqlite3_vfs vfs;
  int i, before, rc;
  const int nEntries = 8192 + 128;
  pSpoolVfs = sqlite3_vfs_find(0);
  vfs = *pSpoolVfs;
  vfs.xOpen = spoolOpen;
  failNextSpoolRead = 0;
  rc = csIndexSpoolInit(&vfs, &p);
  for(i=0; rc==SQLITE_OK && i<nEntries; i++){
    indexTestHash(&e.hash, i);
    e.offset = i + CHUNK_MANIFEST_SIZE;
    e.size = i;
    rc = csIndexSpoolAdd(p, &e);
  }
  if( rc==SQLITE_OK ) rc = csIndexSpoolFinish(p);
  check("spool_read_err_setup", rc==SQLITE_OK && csIndexSpoolCount(p)==nEntries);
  if( rc==SQLITE_OK ){
    rc = csIndexSpoolGet(p, 0, &e);
    indexTestHash(&h, 0);
    check("spool_read_err_prime_slot0",
          rc==SQLITE_OK && memcmp(&e.hash, &h, sizeof(h))==0
          && e.offset==CHUNK_MANIFEST_SIZE && e.size==0);

    failNextSpoolRead = 1;
    rc = csIndexSpoolGet(p, 8192, &e);
    check("spool_read_err_injected_failure", rc==SQLITE_IOERR_READ);

    before = nSpoolRead;
    rc = csIndexSpoolGet(p, 0, &e);
    check("spool_read_err_reloads_evicted_slot",
          rc==SQLITE_OK && nSpoolRead==before+1
          && memcmp(&e.hash, &h, sizeof(h))==0
          && e.offset==CHUNK_MANIFEST_SIZE && e.size==0);

    rc = csIndexSpoolGet(p, 8192, &e);
    indexTestHash(&h, 8192);
    check("spool_read_err_subsequent_read_ok",
          rc==SQLITE_OK && memcmp(&e.hash, &h, sizeof(h))==0
          && e.offset==8192+CHUNK_MANIFEST_SIZE && e.size==8192);
  }
  failNextSpoolRead = 0;
  csIndexSpoolFree(p);
}

#define LARGE_INDEX_COUNT (67108864+129)
#define LARGE_INDEX_OFFSET (CHUNK_MANIFEST_SIZE+5)
static int largeIndexRead(sqlite3_file *f, void *buf, int n, sqlite3_int64 off){
  u8 *a = buf;
  int i;
  (void)f;
  if( off<LARGE_INDEX_OFFSET || (off-LARGE_INDEX_OFFSET)%32 || n%32 ){
    return SQLITE_IOERR;
  }
  for(i=0; i<n; i+=32){
    ProllyHash h;
    int key = (int)((off-LARGE_INDEX_OFFSET+i)/32);
    indexTestHash(&h, key);
    memcpy(a+i, h.data, PROLLY_HASH_SIZE);
    CS_WRITE_I64(a+i+20, CHUNK_MANIFEST_SIZE);
    CS_WRITE_U32(a+i+28, 1);
  }
  return SQLITE_OK;
}
static int largeIndexSize(sqlite3_file *f, sqlite3_int64 *size){
  (void)f;
  *size = LARGE_INDEX_OFFSET+(sqlite3_int64)LARGE_INDEX_COUNT*32;
  return SQLITE_OK;
}
static void test_index_over_2gib(void){
  sqlite3_io_methods methods;
  sqlite3_file file;
  ChunkStore cs;
  ChunkIndexEntry e;
  ProllyHash h;
  sqlite3_int64 oldLimit;
  int found = 0, rc;
  memset(&methods, 0, sizeof(methods));
  methods.iVersion = 1;
  methods.xRead = largeIndexRead;
  methods.xFileSize = largeIndexSize;
  file.pMethods = &methods;
  memset(&cs, 0, sizeof(cs));
  cs.file.pFile = &file;
  chunkIndexSetMetadata(&cs.index, LARGE_INDEX_COUNT, LARGE_INDEX_OFFSET,
                       (sqlite3_int64)LARGE_INDEX_COUNT*32);
  oldLimit = sqlite3_hard_heap_limit64(sqlite3_memory_used()+256*1024);
  rc = csReadIndex(&cs);
  check("flat_index_over_2gib_with_256kib", rc==SQLITE_OK);
  if( rc==SQLITE_OK ){
    indexTestHash(&h, LARGE_INDEX_COUNT-1);
    rc = csIndexLookup(&cs, &h, &e, &found);
    check("flat_index_lookup_beyond_2gib", rc==SQLITE_OK && found && e.size==1);
    indexTestHash(&h, LARGE_INDEX_COUNT);
    rc = csIndexLookup(&cs, &h, &e, &found);
    check("flat_index_absent_beyond_2gib", rc==SQLITE_OK && !found);
  }
  chunkIndexReplaceEntries(&cs.index, 0, 0);
  sqlite3_hard_heap_limit64(oldLimit);
}

static void test_gc_active_statements(void){
  static const char *readers[] = {
    "SELECT message FROM dolt_log('x')",
    "SELECT id, length(v) FROM dolt_history_t('x')",
    "SELECT id, length(v) FROM dolt_at_t('x')",
    "SELECT id FROM t",
    "SELECT 1 UNION ALL SELECT 2"
  };
  static const int expectedRows[] = {4, 46, 22, 2, 2};
  int reader, finish;
  for(reader=0; reader<5; reader++){
    for(finish=0; finish<3; finish++){
      sqlite3 *db = 0;
      sqlite3_stmt *stmt = 0;
      sqlite3_stmt *gc = 0;
      ProllyHash tip;
      char path[80];
      int has = 0;
      int count = 1;
      int rc;
      snprintf(path, sizeof(path), "test_gc_active_%d_%d.db", reader, finish);
      dlTestRemoveDb(path);
      check("active_gc_open", sqlite3_open(path, &db)==SQLITE_OK);
      check("active_gc_seed", dlExecSqlQuiet(db,
          "CREATE TABLE t(id INTEGER PRIMARY KEY, v);"
          "INSERT INTO t VALUES(1,1),(2,2);"
          "SELECT dolt_commit('-Am','c1');"
          "SELECT dolt_checkout('-b','x');"
          "WITH RECURSIVE n(x) AS (VALUES(11) UNION ALL "
          "SELECT x+1 FROM n WHERE x<30)"
          "INSERT INTO t SELECT x,randomblob(3000) FROM n;"
          "SELECT dolt_commit('-am','x1');"
          "UPDATE t SET v=randomblob(3000) WHERE id>10;"
          "SELECT dolt_commit('-am','x2');"
          "SELECT dolt_checkout('main');")==SQLITE_OK);
      check("active_gc_capture_tip", captureTip(db, "x", &tip)==SQLITE_OK);
      check("active_gc_prepare",
            sqlite3_prepare_v2(db, readers[reader], -1, &stmt, 0)==SQLITE_OK);
      check("active_gc_unstepped_allows_gc",
            dlExecSqlQuiet(db, "SELECT dolt_gc()")==SQLITE_OK);
      check("active_gc_first_row", sqlite3_step(stmt)==SQLITE_ROW);
      check("active_gc_delete_branch",
            dlExecSqlQuiet(db, "SELECT dolt_branch('-D','x')")==SQLITE_OK);
      check("active_gc_prepare_gc", sqlite3_prepare_v2(
          db, "SELECT dolt_gc()", -1, &gc, 0)==SQLITE_OK);
      rc = sqlite3_step(gc);
      check("active_gc_refuses_busy", rc==SQLITE_BUSY);
      check("active_gc_names_active_statements",
            strstr(sqlite3_errmsg(db), "SQL statements in progress")!=0);
      sqlite3_finalize(gc);
      check("active_gc_does_not_sweep",
            storeHasChunk(path, &tip, &has)==SQLITE_OK && has);
      rc = sqlite3_step(stmt);
      check("active_gc_reader_resumes", rc==SQLITE_ROW);
      if( rc==SQLITE_ROW ) count++;
      if( finish==0 ){
        while( (rc=sqlite3_step(stmt))==SQLITE_ROW ) count++;
        check("active_gc_reader_completes", rc==SQLITE_DONE);
        check("active_gc_reader_rows", count==expectedRows[reader]);
      }else if( finish==1 ){
        check("active_gc_reader_reset", sqlite3_reset(stmt)==SQLITE_OK);
      }else{
        sqlite3_finalize(stmt);
        stmt = 0;
      }
      check("active_gc_retry_after_reader",
            dlExecSqlQuiet(db, "SELECT dolt_gc()")==SQLITE_OK);
      check("active_gc_retry_collects_deleted_tip",
            storeHasChunk(path, &tip, &has)==SQLITE_OK && !has);
      sqlite3_finalize(stmt);
      check("active_gc_integrity",
            strcmp(dlQueryScalarText(db, "PRAGMA integrity_check"), "ok")==0);
      check("active_gc_close", sqlite3_close(db)==SQLITE_OK);
      dlTestRemoveDb(path);
    }
  }
}

static void test_moved_file_probe_no_mutate(void){
  const char *path = "test_moved_probe_no_mutate.db";
  const char *foreignPath = "test_moved_probe_foreign.db";
  sqlite3 *db = 0;
  ChunkStore cs;
  ProllyHash origRefsHash, origCommittedRefsHash, origTip, curTip;
  i64 origFileSize, origWalData;
  int origRecent;
  u32 origReloadGen;
  u64 origRefreshGen;
  int changed = 0;
  int has = 0;
  int rc;

  printf("--- Moved-file probe: tail inspection does not mutate ChunkStore ---\n");
  dlTestRemoveDb(path);
  dlTestRemoveDb(foreignPath);

  check("probe_seed_open", sqlite3_open(path, &db)==SQLITE_OK);
  check("probe_seed_sql", dlExecSqlQuiet(db,
      "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);"
      "INSERT INTO t VALUES(1,'a');"
      "SELECT dolt_commit('-Am','c1');")==SQLITE_OK);
  sqlite3_close(db);
  db = 0;

  rc = chunkStoreOpen(&cs, sqlite3_vfs_find(0), path,
                      SQLITE_OPEN_READWRITE | SQLITE_OPEN_MAIN_DB);
  check("probe_cs_open", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto probe_done;

  origRefsHash = cs.refs.refsHash;
  origCommittedRefsHash = cs.refs.committedRefsHash;
  origFileSize = cs.file.iFileSize;
  origWalData = cs.wal.nWalData;
  origRecent = cs.staging.nRecent;
  origReloadGen = cs.reloadGen;
  origRefreshGen = cs.refreshGen;
  check("probe_orig_tip", chunkStoreFindBranch(&cs, "main", &origTip)==SQLITE_OK);

  /* Peer amends on the old inode and GCs, sweeping origTip. */
  check("probe_peer_open", sqlite3_open(path, &db)==SQLITE_OK);
  check("probe_peer_amend", dlExecSqlQuiet(db,
      "INSERT INTO t VALUES(2,'b');"
      "SELECT dolt_commit('-A','--amend','-m','c1-amend');")==SQLITE_OK);
  check("probe_peer_gc",
        strstr(dlQueryScalarText(db, "SELECT dolt_gc()"), "error")==0);
  sqlite3_close(db);
  db = 0;

  check("probe_orig_tip_swept",
        storeHasChunk(path, &origTip, &has)==SQLITE_OK && !has);

  changed = 0;
  rc = chunkStoreHasExternalChanges(&cs, &changed);
  check("probe_detects_our_compacted_file",
        rc==SQLITE_OK && changed==1 && cs.movedReadOnly==0);
  check("probe_no_mutate_refs_hash",
        prollyHashCompare(&cs.refs.refsHash, &origRefsHash)==0
        && prollyHashCompare(&cs.refs.committedRefsHash,
                             &origCommittedRefsHash)==0);
  check("probe_no_mutate_file_and_wal",
        cs.file.iFileSize==origFileSize
        && cs.wal.nWalData==origWalData
        && cs.staging.nRecent==origRecent
        && cs.reloadGen==origReloadGen
        && cs.refreshGen==origRefreshGen);
  check("probe_no_mutate_branch_tip",
        chunkStoreFindBranch(&cs, "main", &curTip)==SQLITE_OK
        && prollyHashCompare(&curTip, &origTip)==0);

  /* Now replace the path with a foreign database while cs still holds the
  ** grown old inode. Probe must report foreign and leave cs untouched. */
  check("probe_foreign_open", sqlite3_open(foreignPath, &db)==SQLITE_OK);
  check("probe_foreign_seed", dlExecSqlQuiet(db,
      "CREATE TABLE other(k INTEGER PRIMARY KEY);"
      "INSERT INTO other VALUES(99);"
      "SELECT dolt_commit('-Am','foreign');")==SQLITE_OK);
  sqlite3_close(db);
  db = 0;
  check("probe_foreign_replace", rename(foreignPath, path)==0);

  changed = 1;
  rc = chunkStoreHasExternalChanges(&cs, &changed);
  check("probe_foreign_rejected",
        rc==SQLITE_OK && changed==0 && cs.movedReadOnly==1);
  check("probe_foreign_no_mutate_refs_hash",
        prollyHashCompare(&cs.refs.refsHash, &origRefsHash)==0
        && prollyHashCompare(&cs.refs.committedRefsHash,
                             &origCommittedRefsHash)==0);
  check("probe_foreign_no_mutate_file_and_wal",
        cs.file.iFileSize==origFileSize
        && cs.wal.nWalData==origWalData
        && cs.staging.nRecent==origRecent
        && cs.reloadGen==origReloadGen
        && cs.refreshGen==origRefreshGen);
  check("probe_foreign_no_mutate_branch_tip",
        chunkStoreFindBranch(&cs, "main", &curTip)==SQLITE_OK
        && prollyHashCompare(&curTip, &origTip)==0);

  chunkStoreClose(&cs);

probe_done:
  if( db ) sqlite3_close(db);
  dlTestRemoveDb(path);
  dlTestRemoveDb(foreignPath);
}

static void test_pinned_snapshot_survives_peer_amend_gc(void){
  const char *path = "test_pinned_snap_amend_gc.db";
  sqlite3 *reader = 0;
  sqlite3 *peer = 0;
  ProllyHash origTip;
  char origHead[64];
  char peerHead[64];
  int has = 0;
  int rc;

  printf("--- Pinned snapshot: write upgrade after peer amend + GC preserves snapshot ---\n");
  dlTestRemoveDb(path);

  check("pinned_open_reader", sqlite3_open(path, &reader)==SQLITE_OK);
  check("pinned_open_peer", sqlite3_open(path, &peer)==SQLITE_OK);
  check("pinned_seed", dlExecSqlQuiet(reader,
      "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);"
      "INSERT INTO t VALUES(1,'v1');"
      "SELECT dolt_commit('-Am','c1');"
      "INSERT INTO t VALUES(2,'v2');"
      "SELECT dolt_commit('-Am','c2');")==SQLITE_OK);
  check("pinned_capture_tip", captureTip(reader, "main", &origTip)==SQLITE_OK);
  sqlite3_snprintf(sizeof(origHead), origHead, "%s",
                   dlQueryScalarText(reader, "SELECT dolt_hashof('HEAD')"));

  /* Pin a read snapshot on reader. */
  check("pinned_begin", dlExecSqlQuiet(reader, "BEGIN;")==SQLITE_OK);
  check("pinned_read",
        strcmp(dlQueryScalarText(reader, "SELECT v FROM t WHERE id=2"), "v2")==0);

  /* Peer amends c2 on the old inode and GCs, sweeping origTip. */
  check("pinned_peer_amend", dlExecSqlQuiet(peer,
      "UPDATE t SET v='amended' WHERE id=2;"
      "SELECT dolt_commit('-A','--amend','-m','c2-amend');")==SQLITE_OK);
  check("pinned_peer_gc",
        strstr(dlQueryScalarText(peer, "SELECT dolt_gc()"), "error")==0);
  sqlite3_snprintf(sizeof(peerHead), peerHead, "%s",
                   dlQueryScalarText(peer, "SELECT dolt_hashof('HEAD')"));
  check("pinned_head_changed", strcmp(origHead, peerHead)!=0);
  check("pinned_orig_tip_swept",
        storeHasChunk(path, &origTip, &has)==SQLITE_OK && !has);

  /* Write upgrade must fail with SQLITE_BUSY_SNAPSHOT and NOT mutate the
  ** pinned snapshot's refs or visible data. */
  rc = dlExecSqlQuiet(reader, "INSERT INTO t VALUES(3,'v3');");
  check("pinned_upgrade_busy_snapshot",
        rc!=SQLITE_OK && sqlite3_extended_errcode(reader)==SQLITE_BUSY_SNAPSHOT);
  check("pinned_head_intact",
        strcmp(dlQueryScalarText(reader, "SELECT dolt_hashof('HEAD')"),
               origHead)==0);
  check("pinned_branch_intact",
        strcmp(dlQueryScalarText(reader,
               "SELECT hash FROM dolt_branches WHERE name='main'"),
               origHead)==0);
  check("pinned_row_intact",
        strcmp(dlQueryScalarText(reader, "SELECT v FROM t WHERE id=2"), "v2")==0);

  /* Ending the pinned transaction lets reader adopt the peer's compacted DB. */
  check("pinned_rollback", dlExecSqlQuiet(reader, "ROLLBACK;")==SQLITE_OK);
  check("pinned_after_rollback_head",
        strcmp(dlQueryScalarText(reader, "SELECT dolt_hashof('HEAD')"),
               peerHead)==0);
  check("pinned_after_rollback_row",
        strcmp(dlQueryScalarText(reader, "SELECT v FROM t WHERE id=2"),
               "amended")==0);
  check("pinned_integrity",
        strcmp(dlQueryScalarText(reader, "PRAGMA integrity_check"), "ok")==0);

  sqlite3_close(peer);
  sqlite3_close(reader);
  dlTestRemoveDb(path);
}

int main(void){
  printf("=== GC Tip Survival Contract Tests ===\n\n");

  test_tip_survives_gc();
  test_stale_tip_survives_peer_advance_and_gc();
  test_tip_survives_vacuum();
  test_branch_tips_across_gc();
  test_moved_file_probe_no_mutate();
  test_pinned_snapshot_survives_peer_amend_gc();
  test_gc_active_statements();
  test_gc_allocation_budget();
  test_gc_live_allocation_budget();
  test_index_spool();
  test_index_spool_bounds();
  test_index_spool_in_ram();
  test_index_spool_read_error();
  test_index_over_2gib();

  return dlTestSummary();
}
