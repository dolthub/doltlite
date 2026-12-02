#ifdef DOLTLITE_PROLLY

#include "sqlite3.h"
#include "doltlite_commit.h"
#include "doltlite_remote.h"
#include "lib/test_tmpdir.h"
#include <stdio.h>
#include <string.h>

int doltliteRemoteSrvApplyScopedRefsForTest(
  ChunkStore *pStore, const char *zBranch, int bForce,
  const u8 *pBody, int nBody
);

static int failures;

static void check(const char *zName, int ok){
  if( !ok ){
    fprintf(stderr, "FAIL: %s\n", zName);
    failures++;
  }
}

typedef struct StoreRemote StoreRemote;
struct StoreRemote {
  DoltliteRemote base;
  ChunkStore *pStore;
};

static int srGetChunk(DoltliteRemote *p, const ProllyHash *pHash,
                      u8 **ppData, int *pnData){
  return chunkStoreGet(((StoreRemote*)p)->pStore, pHash, ppData, pnData);
}

static int srPutChunk(DoltliteRemote *p, const ProllyHash *pHash,
                      const u8 *pData, int nData){
  (void)pHash;
  return chunkStorePut(((StoreRemote*)p)->pStore, pData, nData, 0);
}

static int srHasChunks(DoltliteRemote *p, const ProllyHash *aHash, int nHash,
                       u8 *aResult){
  int i;
  for(i=0; i<nHash; i++){
    int has = 0;
    int rc = chunkStoreHas(((StoreRemote*)p)->pStore, &aHash[i], &has);
    if( rc!=SQLITE_OK ) return rc;
    aResult[i] = (u8)has;
  }
  return SQLITE_OK;
}

static void initRemote(StoreRemote *p, ChunkStore *pStore){
  memset(p, 0, sizeof(*p));
  p->pStore = pStore;
  p->base.xGetChunk = srGetChunk;
  p->base.xPutChunk = srPutChunk;
  p->base.xHasChunks = srHasChunks;
}

static int syncInto(ChunkStore *pSrc, ChunkStore *pDst, const ProllyHash *pRoot,
                    int bForce, int *pbFlagAfter){
  StoreRemote src, dst;
  ProllyHash root = *pRoot;
  int rc;
  initRemote(&src, pSrc);
  initRemote(&dst, pDst);
  dst.base.bForceResumeScan = bForce;
  rc = chunkStoreLockAndRefresh(pDst);
  if( rc!=SQLITE_OK ) return rc;
  rc = doltliteSyncChunks(&src.base, &dst.base, &root, 1);
  if( rc==SQLITE_OK ) rc = chunkStoreCommit(pDst);
  chunkStoreUnlock(pDst);
  if( pbFlagAfter ) *pbFlagAfter = dst.base.bForceResumeScan;
  return rc;
}

static int putOne(ChunkStore *pSrc, ChunkStore *pDst, const ProllyHash *pHash){
  u8 *pData = 0;
  int nData = 0;
  int rc = chunkStoreGet(pSrc, pHash, &pData, &nData);
  if( rc==SQLITE_OK ) rc = chunkStoreLockAndRefresh(pDst);
  if( rc==SQLITE_OK ){
    rc = chunkStorePut(pDst, pData, nData, 0);
    if( rc==SQLITE_OK ) rc = chunkStoreCommit(pDst);
    chunkStoreUnlock(pDst);
  }
  sqlite3_free(pData);
  return rc;
}

static u8 *refsBlobFor(ChunkStore *pStore, const ProllyHash *pCommit, int *pnBlob){
  ChunkStore refs;
  u8 *pBlob = 0;
  memset(&refs, 0, sizeof(refs));
  if( chunkStoreSerializeRefsToBlob(pStore, &pBlob, pnBlob)!=SQLITE_OK ) return 0;
  if( chunkStoreLoadRefsFromBlob(&refs, pBlob, *pnBlob)!=SQLITE_OK ){
    sqlite3_free(pBlob);
    return 0;
  }
  sqlite3_free(pBlob);
  pBlob = 0;
  if( chunkStoreSetDefaultBranch(&refs, "main")==SQLITE_OK
   && (chunkStoreFindBranch(&refs, "main", 0)==SQLITE_OK
       ? chunkStoreUpdateBranch(&refs, "main", pCommit)
       : chunkStoreAddBranch(&refs, "main", pCommit))==SQLITE_OK
   && chunkStoreSerializeRefsToBlob(&refs, &pBlob, pnBlob)!=SQLITE_OK ){
    pBlob = 0;
  }
  chunkStoreClose(&refs);
  return pBlob;
}

static int headHash(sqlite3 *db, ProllyHash *pOut){
  sqlite3_stmt *p = 0;
  int rc = sqlite3_prepare_v2(db, "SELECT dolt_hashof('HEAD')", -1, &p, 0);
  if( rc==SQLITE_OK && sqlite3_step(p)==SQLITE_ROW ){
    rc = doltliteHexToHash((const char*)sqlite3_column_text(p, 0), pOut);
  }else if( rc==SQLITE_OK ){
    rc = SQLITE_ERROR;
  }
  sqlite3_finalize(p);
  return rc;
}

static int execSqlQuiet(sqlite3 *db, const char *zSql, char **pzErr){
  if( pzErr ) *pzErr = 0;
  return sqlite3_exec(db, zSql, 0, 0, pzErr);
}

static int queryIntScalar(sqlite3 *db, const char *zSql, int *pOut){
  sqlite3_stmt *p = 0;
  int rc = sqlite3_prepare_v2(db, zSql, -1, &p, 0);
  if( rc==SQLITE_OK && sqlite3_step(p)==SQLITE_ROW ){
    *pOut = sqlite3_column_int(p, 0);
  }else if( rc==SQLITE_OK ){
    rc = SQLITE_ERROR;
  }
  sqlite3_finalize(p);
  return rc;
}

static int queryTextScalar(sqlite3 *db, const char *zSql, char *zOut, int nOut){
  sqlite3_stmt *p = 0;
  int rc = sqlite3_prepare_v2(db, zSql, -1, &p, 0);
  zOut[0] = 0;
  if( rc==SQLITE_OK && sqlite3_step(p)==SQLITE_ROW ){
    const unsigned char *z = sqlite3_column_text(p, 0);
    sqlite3_snprintf(nOut, zOut, "%s", z ? (const char*)z : "");
  }else if( rc==SQLITE_OK ){
    rc = SQLITE_ERROR;
  }
  sqlite3_finalize(p);
  return rc;
}

static void rmDbFiles(const char *zPath){
  char zLock[512];
  const char *zSlash = strrchr(zPath, '/');
  remove(zPath);
  if( zSlash ){
    snprintf(zLock, sizeof(zLock), "%.*s.%s-lock",
             (int)(zSlash - zPath + 1), zPath, zSlash + 1);
  }else{
    snprintf(zLock, sizeof(zLock), ".%s-lock", zPath);
  }
  remove(zLock);
}

/* #6144: Push and fetch into a partially-hydrated lazy store must verify
** level-1 Prolly leaf presence instead of committing incomplete graphs. */
static void test_lazy_store_leaf_verification(void){
  const char *zOrigin = DOLTLITE_TEST_TMPDIR "/p6144_origin.db";
  const char *zLazy = DOLTLITE_TEST_TMPDIR "/p6144_lazy.db";
  const char *zLazyFetch = DOLTLITE_TEST_TMPDIR "/p6144_lazy_fetch.db";
  const char *zFull = DOLTLITE_TEST_TMPDIR "/p6144_full.db";
  char zSql[1024], zUri[640], zVal[128];
  sqlite3 *db = 0;
  char *zErr = 0;
  int n = -1;
  int rc;

  rmDbFiles(zOrigin);
  rmDbFiles(zLazy);
  rmDbFiles(zLazyFetch);
  rmDbFiles(zFull);

  /* origin.db: table t with 3000 rows (level-1+ Prolly tree) and table t2. */
  check("6144: open origin", sqlite3_open(zOrigin, &db)==SQLITE_OK);
  rc = execSqlQuiet(db,
      "CREATE TABLE t(id INTEGER PRIMARY KEY, v BLOB);"
      "CREATE TABLE t2(id INTEGER PRIMARY KEY, v TEXT);"
      "WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM c WHERE i<3000)"
      " INSERT INTO t SELECT i, randomblob(120) FROM c;"
      "INSERT INTO t2 VALUES(1,'v1');"
      "SELECT dolt_commit('-Am','c1');", &zErr);
  check("6144: seed origin", rc==SQLITE_OK);
  sqlite3_free(zErr);
  sqlite3_close(db);
  db = 0;

  /* Lazily clone into zLazy and hydrate ONLY row id=1 (C1, Cat1, N, L0). */
  check("6144: open lazy", sqlite3_open(zLazy, &db)==SQLITE_OK);
  snprintf(zSql, sizeof(zSql), "SELECT dolt_clone('--lazy','file://%s');", zOrigin);
  check("6144: lazy clone", execSqlQuiet(db, zSql, &zErr)==SQLITE_OK);
  sqlite3_free(zErr);
  sqlite3_close(db);
  db = 0;

  snprintf(zUri, sizeof(zUri), "file:%s?lazy_origin=1", zLazy);
  check("6144: open lazy with lazy_origin",
        sqlite3_open_v2(zUri, &db,
            SQLITE_OPEN_READWRITE | SQLITE_OPEN_URI, 0)==SQLITE_OK);
  n = -1;
  check("6144: hydrate single row of t",
        queryIntScalar(db, "SELECT count(*) FROM t WHERE id=1", &n)==SQLITE_OK && n==1);
  sqlite3_close(db);
  db = 0;

  /* Same setup in zLazyFetch for fetch test. */
  check("6144: open lazy_fetch", sqlite3_open(zLazyFetch, &db)==SQLITE_OK);
  snprintf(zSql, sizeof(zSql), "SELECT dolt_clone('--lazy','file://%s');", zOrigin);
  check("6144: lazy_fetch clone", execSqlQuiet(db, zSql, &zErr)==SQLITE_OK);
  sqlite3_free(zErr);
  sqlite3_close(db);
  db = 0;

  snprintf(zUri, sizeof(zUri), "file:%s?lazy_origin=1", zLazyFetch);
  check("6144: open lazy_fetch with lazy_origin",
        sqlite3_open_v2(zUri, &db,
            SQLITE_OPEN_READWRITE | SQLITE_OPEN_URI, 0)==SQLITE_OK);
  n = -1;
  check("6144: lazy_fetch hydrate single row",
        queryIntScalar(db, "SELECT count(*) FROM t WHERE id=1", &n)==SQLITE_OK && n==1);
  sqlite3_close(db);
  db = 0;

  /* Full clone modifies t2 (sharing C1 and t's level-1 node N). */
  check("6144: open full", sqlite3_open(zFull, &db)==SQLITE_OK);
  snprintf(zSql, sizeof(zSql),
      "SELECT dolt_clone('file://%s');"
      "SELECT dolt_branch('at_c1');"
      "INSERT INTO t2 VALUES(2,'v2');"
      "SELECT dolt_commit('-am','c2');"
      "SELECT dolt_remote('add','lazy','file://%s');"
      "SELECT dolt_push('lazy','main');", zOrigin, zLazy);
  rc = execSqlQuiet(db, zSql, &zErr);
  check("6144: push C2 to partially-hydrated lazy store heals and succeeds",
        rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) fprintf(stderr, "  6144 push err: %s\n", zErr ? zErr : "");
  sqlite3_free(zErr);
  sqlite3_close(db);
  db = 0;

  /* Reopen lazy store WITHOUT lazy_origin=1: all 3000 rows of t and t2 must be
  ** present and integrity_check must pass! */
  check("6144: reopen lazy without lazy_origin", sqlite3_open(zLazy, &db)==SQLITE_OK);
  n = -1;
  check("6144: lazy store has all 3000 rows of t",
        queryIntScalar(db, "SELECT count(*) FROM t", &n)==SQLITE_OK && n==3000);
  n = -1;
  check("6144: lazy store has 2 rows of t2",
        queryIntScalar(db, "SELECT count(*) FROM t2", &n)==SQLITE_OK && n==2);
  check("6144: lazy store integrity_check ok",
        queryTextScalar(db, "PRAGMA integrity_check", zVal, sizeof(zVal))==SQLITE_OK
        && strcmp(zVal, "ok")==0);
  sqlite3_close(db);
  db = 0;

  /* Fetch C1 (installed ref equality!) and C2 from non-origin remote into
  ** partially-hydrated zLazyFetch without lazy_origin=1. */
  check("6144: reopen lazy_fetch without lazy_origin",
        sqlite3_open(zLazyFetch, &db)==SQLITE_OK);
  snprintf(zSql, sizeof(zSql),
      "SELECT dolt_remote('add','other','file://%s');", zFull);
  check("6144: add other remote", execSqlQuiet(db, zSql, &zErr)==SQLITE_OK);
  sqlite3_free(zErr);

  /* Fetching at_c1 (same commit as local main, but leaves L1..Lk missing)
  ** must NOT shortcut and install other/at_c1 with missing chunks. */
  rc = execSqlQuiet(db, "SELECT dolt_fetch('other','at_c1');", &zErr);
  check("6144: fetch of incomplete installed ref C1 refused", rc!=SQLITE_OK);
  sqlite3_free(zErr);

  /* First fetch of C2 must refuse incomplete graph rather than committing it;
  ** retry resumes below present C2/N and installs a complete graph. */
  rc = execSqlQuiet(db, "SELECT dolt_fetch('other','main');", &zErr);
  check("6144: first fetch of C2 refuses incomplete graph", rc!=SQLITE_OK);
  sqlite3_free(zErr);
  rc = execSqlQuiet(db, "SELECT dolt_fetch('other','main');", &zErr);
  check("6144: retry fetch of C2 resumes and completes graph", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) fprintf(stderr, "  6144 retry err: %s\n", zErr ? zErr : "");
  sqlite3_free(zErr);
  n = -1;
  check("6144: fetched other/main has all 3000 rows without lazy_origin",
        queryIntScalar(db, "SELECT count(*) FROM dolt_at_t('other/main')", &n)==SQLITE_OK
        && n==3000);
  check("6144: lazy_fetch integrity_check ok",
        queryTextScalar(db, "PRAGMA integrity_check", zVal, sizeof(zVal))==SQLITE_OK
        && strcmp(zVal, "ok")==0);
  sqlite3_close(db);

  rmDbFiles(zOrigin);
  rmDbFiles(zLazy);
  rmDbFiles(zLazyFetch);
  rmDbFiles(zFull);
}

/* #6147: Stale csSourceSetModeError must not leak from remoteTagTargetAvailable
** and must not break syncIsAncestor partial-put detection on stores with an
** origin remote. */
static void test_origin_remote_error_and_ancestor_detection(void){
  const char *zOrigin = DOLTLITE_TEST_TMPDIR "/p6147_origin.db";
  const char *zLocal = DOLTLITE_TEST_TMPDIR "/p6147_local.db";
  const char *zDest = DOLTLITE_TEST_TMPDIR "/p6147_dest.db";
  const char *zSrc = DOLTLITE_TEST_TMPDIR "/p6147_src.db";
  char zSql[1024];
  sqlite3 *db = 0;
  ChunkStore srcCs, destCs;
  ProllyHash c2;
  u8 *pBlob = 0;
  int nBlob = 0;
  char *zErr = 0;
  int rc;

  rmDbFiles(zOrigin);
  rmDbFiles(zLocal);
  rmDbFiles(zDest);
  rmDbFiles(zSrc);

  /* Part 1: origin.db with main, other, and tag v2 on other. */
  check("6147: open origin", sqlite3_open(zOrigin, &db)==SQLITE_OK);
  rc = execSqlQuiet(db,
      "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);"
      "INSERT INTO t VALUES(1,'main1');"
      "SELECT dolt_commit('-Am','m1');"
      "SELECT dolt_checkout('-b','other');"
      "INSERT INTO t VALUES(2,'other1');"
      "SELECT dolt_commit('-am','o1');"
      "SELECT dolt_tag('v2','other');"
      "SELECT dolt_checkout('main');", &zErr);
  check("6147: seed origin", rc==SQLITE_OK);
  sqlite3_free(zErr);
  sqlite3_close(db);
  db = 0;

  /* Non-lazy --single-branch clone into zLocal, make uncommitted edit, pull. */
  check("6147: open local", sqlite3_open(zLocal, &db)==SQLITE_OK);
  snprintf(zSql, sizeof(zSql),
      "SELECT dolt_clone('--single-branch','file://%s');"
      "INSERT INTO t VALUES(99,'dirty');", zOrigin);
  check("6147: single-branch clone + dirty edit",
        execSqlQuiet(db, zSql, &zErr)==SQLITE_OK);
  sqlite3_free(zErr);

  rc = execSqlQuiet(db, "SELECT dolt_pull('origin','main');", &zErr);
  check("6147: pull fails with non-CORRUPT error",
        rc!=SQLITE_OK && (rc&0xff)!=SQLITE_CORRUPT);
  check("6147: pull error does not mention lazy_origin",
        zErr!=0 && strstr(zErr, "lazy_origin")==0);
  if( (rc&0xff)==SQLITE_CORRUPT || (zErr && strstr(zErr, "lazy_origin")) ){
    fprintf(stderr, "  6147 leaked error: rc=%d msg=%s\n", rc, zErr ? zErr : "");
  }
  sqlite3_free(zErr);
  sqlite3_close(db);
  db = 0;

  /* Part 2: partial push to a destination store that itself has an origin remote. */
  check("6147: open dest", sqlite3_open(zDest, &db)==SQLITE_OK);
  snprintf(zSql, sizeof(zSql), "SELECT dolt_clone('file://%s');", zOrigin);
  check("6147: dest clone (gives dest an origin remote)",
        execSqlQuiet(db, zSql, &zErr)==SQLITE_OK);
  sqlite3_free(zErr);
  sqlite3_close(db);
  db = 0;

  check("6147: open src", sqlite3_open(zSrc, &db)==SQLITE_OK);
  snprintf(zSql, sizeof(zSql),
      "SELECT dolt_clone('file://%s');"
      "WITH RECURSIVE c(i) AS (SELECT 10 UNION ALL SELECT i+1 FROM c WHERE i<2000)"
      " INSERT INTO t SELECT i, printf('row-%%d', i) FROM c;"
      "SELECT dolt_commit('-am','src_c2');", zOrigin);
  check("6147: src commit c2", execSqlQuiet(db, zSql, &zErr)==SQLITE_OK);
  sqlite3_free(zErr);
  check("6147: read src c2 hash", headHash(db, &c2)==SQLITE_OK);
  sqlite3_close(db);
  db = 0;

  memset(&srcCs, 0, sizeof(srcCs));
  memset(&destCs, 0, sizeof(destCs));
  check("6147: open src store",
        chunkStoreOpen(&srcCs, sqlite3_vfs_find(0), zSrc,
                       SQLITE_OPEN_READONLY | SQLITE_OPEN_MAIN_DB)==SQLITE_OK);
  check("6147: open dest store",
        chunkStoreOpen(&destCs, sqlite3_vfs_find(0), zDest,
                       SQLITE_OPEN_READWRITE | SQLITE_OPEN_MAIN_DB)==SQLITE_OK);

  /* Validate refs update for absent c2 on dest (which has origin remote):
  ** syncIsAncestor must report SQLITE_BUSY_SNAPSHOT (*pbMissing=1), not
  ** SQLITE_NOTFOUND/SQLITE_CORRUPT. */
  pBlob = refsBlobFor(&destCs, &c2, &nBlob);
  check("6147: absent c2 on origin-bearing dest returns BUSY_SNAPSHOT",
        pBlob && doltliteRemoteSrvApplyScopedRefsForTest(
            &destCs, "main", 0, pBlob, nBlob)==SQLITE_BUSY_SNAPSHOT);

  /* Seed ONLY c2 commit chunk (partial push), then push from src to dest:
  ** bForceResumeScan must trigger and push must succeed. */
  check("6147: put partial c2 commit into dest",
        putOne(&srcCs, &destCs, &c2)==SQLITE_OK);
  check("6147: partial c2 on origin-bearing dest returns BUSY_SNAPSHOT",
        doltliteRemoteSrvApplyScopedRefsForTest(
            &destCs, "main", 0, pBlob, nBlob)==SQLITE_BUSY_SNAPSHOT);
  sqlite3_free(pBlob);
  chunkStoreClose(&destCs);
  chunkStoreClose(&srcCs);

  check("6147: reopen src for full push", sqlite3_open(zSrc, &db)==SQLITE_OK);
  snprintf(zSql, sizeof(zSql),
      "SELECT dolt_remote('add','dest','file://%s');"
      "SELECT dolt_push('dest','main');", zDest);
  rc = execSqlQuiet(db, zSql, &zErr);
  check("6147: push to partially-seeded origin-bearing dest succeeds",
        rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) fprintf(stderr, "  6147 push err: %s\n", zErr ? zErr : "");
  sqlite3_free(zErr);
  sqlite3_close(db);

  rmDbFiles(zOrigin);
  rmDbFiles(zLocal);
  rmDbFiles(zDest);
  rmDbFiles(zSrc);
}

int main(void){
  const char *zLocal = DOLTLITE_TEST_TMPDIR "/partial_push_local.db";
  const char *zServer = DOLTLITE_TEST_TMPDIR "/partial_push_server.db";
  char zLock[512];
  sqlite3 *db = 0;
  ChunkStore local, server;
  ProllyHash c1, c2;
  u8 *pBlob = 0;
  int nBlob = 0;
  int flagAfter = -1;
  int rc;

  remove(zLocal);
  remove(zServer);
  snprintf(zLock, sizeof(zLock), DOLTLITE_TEST_TMPDIR "/.partial_push_local.db-lock");
  remove(zLock);
  snprintf(zLock, sizeof(zLock), DOLTLITE_TEST_TMPDIR "/.partial_push_server.db-lock");
  remove(zLock);

  rc = sqlite3_open(zLocal, &db);
  check("open local", rc==SQLITE_OK);
  rc = sqlite3_exec(db,
      "CREATE TABLE t(id INTEGER PRIMARY KEY, v BLOB);"
      "INSERT INTO t VALUES(1,'base');"
      "SELECT dolt_commit('-Am','c1');", 0, 0, 0);
  check("commit c1", rc==SQLITE_OK && headHash(db, &c1)==SQLITE_OK);
  rc = sqlite3_exec(db,
      "WITH RECURSIVE n(i) AS (SELECT 2 UNION ALL SELECT i+1 FROM n WHERE i<3000)"
      " INSERT INTO t SELECT i, randomblob(100) FROM n;"
      "SELECT dolt_commit('-am','c2');", 0, 0, 0);
  check("commit c2", rc==SQLITE_OK && headHash(db, &c2)==SQLITE_OK);
  sqlite3_close(db);

  memset(&local, 0, sizeof(local));
  memset(&server, 0, sizeof(server));
  rc = chunkStoreOpen(&local, sqlite3_vfs_find(0), zLocal,
                      SQLITE_OPEN_READWRITE | SQLITE_OPEN_MAIN_DB);
  check("open local store", rc==SQLITE_OK);
  rc = chunkStoreOpen(&server, sqlite3_vfs_find(0), zServer,
                      SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE
                      | SQLITE_OPEN_MAIN_DB);
  check("open server store", rc==SQLITE_OK);

  /* Server holds c1 and main -> c1. */
  check("sync c1", syncInto(&local, &server, &c1, 0, 0)==SQLITE_OK);
  pBlob = refsBlobFor(&server, &c1, &nBlob);
  check("install main -> c1",
        pBlob && doltliteRemoteSrvApplyScopedRefsForTest(
            &server, "main", 0, pBlob, nBlob)==SQLITE_OK);
  sqlite3_free(pBlob);

  /* c2 not held at all, as after a gc swept an unreferenced upload: the
  ** ancestry walk cannot prove a fast-forward, which is not a refusal. */
  pBlob = refsBlobFor(&server, &c2, &nBlob);
  check("absent commit is retryable, not non-ff",
        pBlob && doltliteRemoteSrvApplyScopedRefsForTest(
            &server, "main", 0, pBlob, nBlob)==SQLITE_BUSY_SNAPSHOT);

  /* Only c2's commit chunk landed, as after an interrupted push. */
  check("put c2 commit only", putOne(&local, &server, &c2)==SQLITE_OK);
  check("partial graph is retryable, not corrupt",
        doltliteRemoteSrvApplyScopedRefsForTest(
            &server, "main", 0, pBlob, nBlob)==SQLITE_BUSY_SNAPSHOT);

  /* A sync that trusts present chunks leaves the graph incomplete; the
  ** forced resume scan uploads what is missing below them. */
  check("plain sync", syncInto(&local, &server, &c2, 0, 0)==SQLITE_OK);
  check("plain sync skips the present commit's descendants",
        doltliteRemoteSrvApplyScopedRefsForTest(
            &server, "main", 0, pBlob, nBlob)==SQLITE_BUSY_SNAPSHOT);
  check("forced resume sync",
        syncInto(&local, &server, &c2, 1, &flagAfter)==SQLITE_OK);
  check("forced resume flag is consumed", flagAfter==0);
  check("completed graph installs",
        doltliteRemoteSrvApplyScopedRefsForTest(
            &server, "main", 0, pBlob, nBlob)==SQLITE_OK);
  sqlite3_free(pBlob);

  chunkStoreClose(&server);
  chunkStoreClose(&local);
  remove(zLocal);
  remove(zServer);

  test_lazy_store_leaf_verification();
  test_origin_remote_error_and_ancestor_detection();

  if( failures ){
    fprintf(stderr, "%d failure(s)\n", failures);
    return 1;
  }
  printf("remote_partial_push_test: ok\n");
  return 0;
}

#else
int main(void){ return 0; }
#endif
