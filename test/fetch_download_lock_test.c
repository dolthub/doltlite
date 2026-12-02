#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <pthread.h>
#include "sqlite3.h"
#include "chunk_store.h"
#include "doltlite_commit.h"
#include "lib/test_tmpdir.h"

static int nPass = 0;
static int nFail = 0;

static void check(const char *name, int condition){
  if( condition ){
    nPass++;
  }else{
    nFail++;
    fprintf(stderr, "FAIL: %s\n", name);
  }
}

static int execSql(sqlite3 *db, const char *zSql){
  char *zErr = 0;
  int rc = sqlite3_exec(db, zSql, 0, 0, &zErr);
  if( rc!=SQLITE_OK ){
    fprintf(stderr, "SQL rc=%d %s\n  %s\n", rc, zErr ? zErr : "", zSql);
  }
  sqlite3_free(zErr);
  return rc;
}

static int openDb(const char *zPath, sqlite3 **ppDb){
  int rc = sqlite3_open(zPath, ppDb);
  if( rc==SQLITE_OK ) sqlite3_busy_timeout(*ppDb, 0);
  return rc;
}

static int queryText(sqlite3 *db, const char *zSql, char *zOut, int nOut){
  sqlite3_stmt *st = 0;
  int rc;
  zOut[0] = 0;
  rc = sqlite3_prepare_v2(db, zSql, -1, &st, 0);
  if( rc!=SQLITE_OK ){
    sqlite3_snprintf(nOut, zOut, "prepare:%s", sqlite3_errmsg(db));
    return rc;
  }
  rc = sqlite3_step(st);
  if( rc==SQLITE_ROW ){
    const unsigned char *z = sqlite3_column_text(st, 0);
    sqlite3_snprintf(nOut, zOut, "%s", z ? (const char *)z : "");
    rc = SQLITE_OK;
  }else if( rc==SQLITE_DONE ){
    sqlite3_snprintf(nOut, zOut, "(no row)");
    rc = SQLITE_DONE;
  }else{
    sqlite3_snprintf(nOut, zOut, "step:%s", sqlite3_errmsg(db));
  }
  sqlite3_finalize(st);
  return rc;
}

static int queryInt(sqlite3 *db, const char *zSql, int *pOut){
  sqlite3_stmt *st = 0;
  int rc = sqlite3_prepare_v2(db, zSql, -1, &st, 0);
  if( rc!=SQLITE_OK ) return rc;
  rc = sqlite3_step(st);
  if( rc==SQLITE_ROW ){
    *pOut = sqlite3_column_int(st, 0);
    rc = SQLITE_OK;
  }
  sqlite3_finalize(st);
  return rc;
}

static void rmDb(const char *zPath){
  char zBuf[512];
  const char *zSlash = strrchr(zPath, '/');
  remove(zPath);
  sqlite3_snprintf(sizeof(zBuf), zBuf, "%s-lock", zPath);
  remove(zBuf);
  sqlite3_snprintf(sizeof(zBuf), zBuf, "%s-wal", zPath);
  remove(zBuf);
  if( zSlash ){
    sqlite3_snprintf(sizeof(zBuf), zBuf, "%.*s.%s-lock",
                     (int)(zSlash - zPath + 1), zPath, zSlash + 1);
  }else{
    sqlite3_snprintf(sizeof(zBuf), zBuf, ".%s-lock", zPath);
  }
  remove(zBuf);
}

static int touchFile(const char *zPath){
  FILE *f = fopen(zPath, "w");
  if( !f ) return 0;
  if( fputc('x', f)==EOF ){
    fclose(f);
    return 0;
  }
  return fclose(f)==0;
}

static int waitReady(const char *zReady){
  int i;
  for(i=0; i<250; i++){
    if( access(zReady, F_OK)==0 ) return 1;
    usleep(20000);
  }
  return 0;
}

typedef struct FetchJob FetchJob;
struct FetchJob {
  sqlite3 *db;
  int rc;
  char *zErr;
};

static void *fetchThreadMain(void *pArg){
  FetchJob *p = (FetchJob *)pArg;
  p->zErr = 0;
  p->rc = sqlite3_exec(p->db, "SELECT dolt_fetch('origin','main');",
                       0, 0, &p->zErr);
  return 0;
}

/* bAbort: stop the download after the local insert and expect tracking to
** stay put. Otherwise the fetch finishes and the tracking ref moves. */
static void test_fetch_download(int bAbort){
  char zRemote[512], zLocal[512], zPause[512];
  /* A full pause path plus ".ready" or ".fail" is 518 bytes. */
  char zReady[520], zFail[520];
  char zSql[640], zMsg[128];
  sqlite3 *dbRemote = 0, *dbLocal = 0, *dbWrite = 0, *dbCheck = 0;
  FetchJob job;
  pthread_t thread;
  int n = -1;
  int rc;
  int started;
  const char *zTag = bAbort ? "abort" : "live";

  snprintf(zRemote, sizeof(zRemote),
           DOLTLITE_TEST_TMPDIR "/fetch_dl_%s_remote_%d.db", zTag, (int)getpid());
  snprintf(zLocal, sizeof(zLocal),
           DOLTLITE_TEST_TMPDIR "/fetch_dl_%s_local_%d.db", zTag, (int)getpid());
  snprintf(zPause, sizeof(zPause),
           DOLTLITE_TEST_TMPDIR "/fetch_dl_%s_pause_%d", zTag, (int)getpid());
  snprintf(zReady, sizeof(zReady), "%s.ready", zPause);
  snprintf(zFail, sizeof(zFail), "%s.fail", zPause);
  rmDb(zRemote);
  rmDb(zLocal);
  remove(zPause);
  remove(zReady);
  remove(zFail);
  unsetenv("DOLTLITE_PAUSE_DURING_LOCAL_PUT");
  unsetenv("DOLTLITE_FETCH_FLUSH_BYTES");

  check(bAbort ? "abort: open remote" : "live: open remote",
        openDb(zRemote, &dbRemote)==SQLITE_OK);
  check(bAbort ? "abort: seed" : "live: seed",
        execSql(dbRemote,
          "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);"
          "INSERT INTO t VALUES(1,'base');"
          "SELECT dolt_commit('-Am','base');")==SQLITE_OK);

  check(bAbort ? "abort: open local" : "live: open local",
        openDb(zLocal, &dbLocal)==SQLITE_OK);
  sqlite3_snprintf(sizeof(zSql), zSql,
                   "SELECT dolt_clone('file://%s');"
                   "CREATE TABLE app(x INTEGER);"
                   "INSERT INTO app VALUES(0);"
                   "SELECT dolt_commit('-Am','app');", zRemote);
  check(bAbort ? "abort: clone" : "live: clone", execSql(dbLocal, zSql)==SQLITE_OK);
  check(bAbort ? "abort: remote moves" : "live: remote moves",
        execSql(dbRemote,
          "INSERT INTO t VALUES(2,'more');"
          "SELECT dolt_commit('-Am','more');")==SQLITE_OK);

  check(bAbort ? "abort: pause file" : "live: pause file", touchFile(zPause));
  setenv("DOLTLITE_PAUSE_DURING_LOCAL_PUT", zPause, 1);
  if( !bAbort ) setenv("DOLTLITE_FETCH_FLUSH_BYTES", "1", 1);

  memset(&job, 0, sizeof(job));
  job.db = dbLocal;
  job.rc = SQLITE_ERROR;
  started = pthread_create(&thread, 0, fetchThreadMain, &job)==0;
  check(bAbort ? "abort: fetch thread" : "live: fetch thread", started);

  if( started ){
    check(bAbort ? "abort: download paused" : "live: download paused",
          waitReady(zReady));
    check(bAbort ? "abort: open writer" : "live: open writer",
          openDb(zLocal, &dbWrite)==SQLITE_OK);
    rc = execSql(dbWrite, "INSERT INTO app VALUES(1);");
    check(bAbort ? "fetch_abort_write_during_download"
                 : "fetch_download_allows_local_write",
          rc==SQLITE_OK);
    if( bAbort ){
      check("abort: fail marker", touchFile(zFail));
    }
    remove(zPause);
    pthread_join(thread, 0);
    if( bAbort ){
      check("fetch_abort_leaves_tracking", job.rc!=SQLITE_OK);
    }else{
      check("live: fetch finished", job.rc==SQLITE_OK);
      if( job.rc!=SQLITE_OK ){
        fprintf(stderr, "  fetch rc=%d err=%s\n", job.rc,
                job.zErr ? job.zErr : "(null)");
      }
    }
    sqlite3_free(job.zErr);
  }

  unsetenv("DOLTLITE_PAUSE_DURING_LOCAL_PUT");
  unsetenv("DOLTLITE_FETCH_FLUSH_BYTES");
  remove(zPause);
  remove(zReady);
  remove(zFail);

  check(bAbort ? "abort: reopen" : "live: reopen",
        openDb(zLocal, &dbCheck)==SQLITE_OK);
  n = -1;
  rc = queryInt(dbCheck, "SELECT count(*) FROM app WHERE x=1", &n);
  check(bAbort ? "abort: inserted row kept" : "live: inserted row kept",
        rc==SQLITE_OK && n==1);
  rc = queryText(dbCheck,
      "SELECT message FROM dolt_log('origin/main') LIMIT 1",
      zMsg, sizeof(zMsg));
  if( bAbort ){
    check("abort: tracking still base",
          rc==SQLITE_OK && strcmp(zMsg, "base")==0);
  }else{
    check("live: tracking installed",
          rc==SQLITE_OK && strcmp(zMsg, "more")==0);
  }
  if( rc!=SQLITE_OK || strcmp(zMsg, bAbort ? "base" : "more")!=0 ){
    fprintf(stderr, "  origin/main tip is '%s'\n", zMsg);
  }
  rc = queryText(dbCheck,
      "SELECT message FROM dolt_log('main') LIMIT 1",
      zMsg, sizeof(zMsg));
  check(bAbort ? "abort: local branch stays" : "live: local branch stays",
        rc==SQLITE_OK && strcmp(zMsg, "app")==0);

  if( dbCheck ) sqlite3_close(dbCheck);
  if( dbWrite ) sqlite3_close(dbWrite);
  if( dbLocal ) sqlite3_close(dbLocal);
  if( dbRemote ) sqlite3_close(dbRemote);
  rmDb(zRemote);
  rmDb(zLocal);
}

static int seedSingleChunkFromRemote(
  const char *zRemotePath,
  const char *zLocalPath,
  const char *zHexHash
){
  ChunkStore src, dst;
  ProllyHash h;
  u8 *pData = 0;
  int nData = 0;
  int rc;

  memset(&src, 0, sizeof(src));
  memset(&dst, 0, sizeof(dst));
  rc = doltliteHexToHash(zHexHash, &h);
  if( rc!=SQLITE_OK ) return rc;
  rc = chunkStoreOpen(&src, sqlite3_vfs_find(0), zRemotePath,
                      SQLITE_OPEN_READONLY | SQLITE_OPEN_MAIN_DB);
  if( rc!=SQLITE_OK ) return rc;
  rc = chunkStoreGet(&src, &h, &pData, &nData);
  chunkStoreClose(&src);
  if( rc!=SQLITE_OK ) return rc;

  rc = chunkStoreOpen(&dst, sqlite3_vfs_find(0), zLocalPath,
                      SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE
                      | SQLITE_OPEN_MAIN_DB);
  if( rc==SQLITE_OK ){
    rc = chunkStoreLockAndRefresh(&dst);
    if( rc==SQLITE_OK ){
      rc = chunkStorePut(&dst, pData, nData, 0);
      if( rc==SQLITE_OK ) rc = chunkStoreCommit(&dst);
      chunkStoreUnlock(&dst);
    }
    chunkStoreClose(&dst);
  }
  sqlite3_free(pData);
  return rc;
}

/* #6134: dolt_fetch and dolt_pull inside BEGIN must not durably publish
** uncommitted working sets or unresolved merge conflicts. */
static void test_fetch_inside_begin_masks_working_sets(void){
  char zRemote[512], zLocal[512], zSql[640], zMsg[128], zVal[128];
  sqlite3 *dbRemote = 0, *dbLocal = 0, *dbPeer = 0;
  char *zErr = 0;
  int n = -1;
  int rc;

  snprintf(zRemote, sizeof(zRemote),
           DOLTLITE_TEST_TMPDIR "/fetch_begin_remote_%d.db", (int)getpid());
  snprintf(zLocal, sizeof(zLocal),
           DOLTLITE_TEST_TMPDIR "/fetch_begin_local_%d.db", (int)getpid());
  rmDb(zRemote);
  rmDb(zLocal);
  setenv("DOLTLITE_FETCH_FLUSH_BYTES", "1", 1);

  check("6134: open remote", openDb(zRemote, &dbRemote)==SQLITE_OK);
  check("6134: seed remote",
        execSql(dbRemote,
          "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);"
          "INSERT INTO t VALUES(1,'base');"
          "SELECT dolt_commit('-Am','base');")==SQLITE_OK);

  check("6134: open local", openDb(zLocal, &dbLocal)==SQLITE_OK);
  sqlite3_snprintf(sizeof(zSql), zSql,
                   "SELECT dolt_clone('file://%s');"
                   "SELECT dolt_checkout('-b','conflict_br');"
                   "UPDATE t SET v='theirs' WHERE id=1;"
                   "SELECT dolt_commit('-am','theirs');"
                   "SELECT dolt_checkout('main');"
                   "SELECT dolt_checkout('-b','clean_br');"
                   "INSERT INTO t VALUES(2,'from_clean');"
                   "SELECT dolt_commit('-am','clean');"
                   "SELECT dolt_checkout('main');"
                   "UPDATE t SET v='ours' WHERE id=1;"
                   "SELECT dolt_commit('-am','ours');", zRemote);
  check("6134: setup local branches", execSql(dbLocal, zSql)==SQLITE_OK);

  /* Advance origin/main so fetch actually writes chunks and installs refs. */
  check("6134: advance remote 1",
        execSql(dbRemote,
          "INSERT INTO t VALUES(10,'r1');"
          "SELECT dolt_commit('-am','r1');")==SQLITE_OK);

  /* Case A: conflicted dolt_merge inside BEGIN, followed by dolt_fetch. */
  check("6134a: BEGIN", execSql(dbLocal, "BEGIN;")==SQLITE_OK);
  rc = sqlite3_exec(dbLocal, "SELECT dolt_merge('conflict_br');", 0, 0, &zErr);
  check("6134a: merge conflicts", rc!=SQLITE_OK);
  sqlite3_free(zErr);
  zErr = 0;

  check("6134a: fetch succeeds inside BEGIN",
        execSql(dbLocal, "SELECT dolt_fetch('origin','main');")==SQLITE_OK);

  /* Peer connection opened BEFORE ROLLBACK must see zero conflicts and the
  ** updated tracking ref. */
  check("6134a: open peer", openDb(zLocal, &dbPeer)==SQLITE_OK);
  n = -1;
  rc = queryInt(dbPeer, "SELECT count(*) FROM dolt_conflicts", &n);
  check("6134a: peer sees 0 conflicts", rc==SQLITE_OK && n==0);
  n = -1;
  rc = queryInt(dbPeer, "SELECT count(*) FROM dolt_status", &n);
  check("6134a: peer sees clean status", rc==SQLITE_OK && n==0);
  rc = queryText(dbPeer,
      "SELECT message FROM dolt_log('origin/main') LIMIT 1",
      zMsg, sizeof(zMsg));
  check("6134a: peer sees fetched tracking r1",
        rc==SQLITE_OK && strcmp(zMsg, "r1")==0);
  sqlite3_close(dbPeer);
  dbPeer = 0;

  /* Same connection inside BEGIN still sees its conflicts until ROLLBACK. */
  n = -1;
  rc = queryInt(dbLocal, "SELECT count(*) FROM dolt_conflicts", &n);
  check("6134a: txn still sees conflict", rc==SQLITE_OK && n>0);

  /* Also test dolt_pull inside BEGIN while conflicted. */
  check("6134a: advance remote 2",
        execSql(dbRemote,
          "INSERT INTO t VALUES(11,'r2');"
          "SELECT dolt_commit('-am','r2');")==SQLITE_OK);
  rc = sqlite3_exec(dbLocal, "SELECT dolt_pull('origin','main');", 0, 0, &zErr);
  check("6134a: pull refuses conflicted merge", rc!=SQLITE_OK);
  sqlite3_free(zErr);
  zErr = 0;

  check("6134a: open peer after pull", openDb(zLocal, &dbPeer)==SQLITE_OK);
  n = -1;
  rc = queryInt(dbPeer, "SELECT count(*) FROM dolt_conflicts", &n);
  check("6134a: peer still sees 0 conflicts after pull", rc==SQLITE_OK && n==0);
  sqlite3_close(dbPeer);
  dbPeer = 0;

  check("6134a: ROLLBACK", execSql(dbLocal, "ROLLBACK;")==SQLITE_OK);
  check("6134a: open peer after rollback", openDb(zLocal, &dbPeer)==SQLITE_OK);
  n = -1;
  rc = queryInt(dbPeer, "SELECT count(*) FROM dolt_conflicts", &n);
  check("6134a: reopened sees 0 conflicts", rc==SQLITE_OK && n==0);
  rc = queryText(dbPeer, "PRAGMA integrity_check", zVal, sizeof(zVal));
  check("6134a: integrity ok", rc==SQLITE_OK && strcmp(zVal, "ok")==0);
  sqlite3_close(dbPeer);
  dbPeer = 0;

  /* Case B: dolt_merge('--no-commit') inside BEGIN + dolt_fetch + ROLLBACK. */
  check("6134b: advance remote 3",
        execSql(dbRemote,
          "INSERT INTO t VALUES(12,'r3');"
          "SELECT dolt_commit('-am','r3');")==SQLITE_OK);
  check("6134b: BEGIN + no-commit merge",
        execSql(dbLocal,
          "BEGIN;"
          "SELECT dolt_merge('--no-commit','clean_br');")==SQLITE_OK);
  check("6134b: fetch inside BEGIN",
        execSql(dbLocal, "SELECT dolt_fetch('origin','main');")==SQLITE_OK);

  check("6134b: open peer", openDb(zLocal, &dbPeer)==SQLITE_OK);
  n = -1;
  rc = queryInt(dbPeer, "SELECT count(*) FROM t WHERE id=2", &n);
  check("6134b: peer does not see uncommitted merge row", rc==SQLITE_OK && n==0);
  n = -1;
  rc = queryInt(dbPeer, "SELECT count(*) FROM dolt_status", &n);
  check("6134b: peer sees clean status", rc==SQLITE_OK && n==0);
  rc = queryText(dbPeer,
      "SELECT message FROM dolt_log('origin/main') LIMIT 1",
      zMsg, sizeof(zMsg));
  check("6134b: peer sees fetched r3", rc==SQLITE_OK && strcmp(zMsg, "r3")==0);
  sqlite3_close(dbPeer);
  dbPeer = 0;

  check("6134b: ROLLBACK", execSql(dbLocal, "ROLLBACK;")==SQLITE_OK);
  n = -1;
  rc = queryInt(dbLocal, "SELECT count(*) FROM t WHERE id=2", &n);
  check("6134b: rollback drops uncommitted merge row", rc==SQLITE_OK && n==0);

  /* Case C: fast-forward dolt_merge('--squash') inside BEGIN + two fetches + COMMIT. */
  check("6134c: create ff branch",
        execSql(dbLocal,
          "SELECT dolt_checkout('-b','ff_br');"
          "INSERT INTO t VALUES(3,'from_ff');"
          "SELECT dolt_commit('-am','ff');"
          "SELECT dolt_checkout('main');")==SQLITE_OK);
  check("6134c: advance remote 4",
        execSql(dbRemote,
          "INSERT INTO t VALUES(13,'r4');"
          "SELECT dolt_commit('-am','r4');")==SQLITE_OK);
  check("6134c: BEGIN + ff squash + fetch 1",
        execSql(dbLocal,
          "BEGIN;"
          "SELECT dolt_merge('--squash','ff_br');"
          "SELECT dolt_fetch('origin','main');")==SQLITE_OK);
  check("6134c: open peer before commit", openDb(zLocal, &dbPeer)==SQLITE_OK);
  n = -1;
  rc = queryInt(dbPeer, "SELECT count(*) FROM t WHERE id=3", &n);
  check("6134c: peer does not see uncommitted ff squash row", rc==SQLITE_OK && n==0);
  sqlite3_close(dbPeer);
  dbPeer = 0;

  check("6134c: advance remote 5",
        execSql(dbRemote,
          "INSERT INTO t VALUES(14,'r5');"
          "SELECT dolt_commit('-am','r5');")==SQLITE_OK);
  check("6134c: fetch 2 inside same BEGIN",
        execSql(dbLocal, "SELECT dolt_fetch('origin','main');")==SQLITE_OK);
  check("6134c: COMMIT", execSql(dbLocal, "COMMIT;")==SQLITE_OK);

  check("6134c: open peer after commit", openDb(zLocal, &dbPeer)==SQLITE_OK);
  n = -1;
  rc = queryInt(dbPeer, "SELECT count(*) FROM t WHERE id=3", &n);
  check("6134c: committed ff squash row visible", rc==SQLITE_OK && n==1);
  rc = queryText(dbPeer,
      "SELECT message FROM dolt_log('origin/main') LIMIT 1",
      zMsg, sizeof(zMsg));
  check("6134c: peer sees fetched r5", rc==SQLITE_OK && strcmp(zMsg, "r5")==0);
  rc = queryText(dbPeer, "PRAGMA integrity_check", zVal, sizeof(zVal));
  check("6134c: integrity ok", rc==SQLITE_OK && strcmp(zVal, "ok")==0);
  sqlite3_close(dbPeer);
  dbPeer = 0;

  unsetenv("DOLTLITE_FETCH_FLUSH_BYTES");
  sqlite3_close(dbLocal);
  sqlite3_close(dbRemote);
  rmDb(zRemote);
  rmDb(zLocal);
}

/* #6143: Interrupted multi-batch dolt_fetch or multi-branch dolt_clone that
** flushed root commit chunks before failing must recover on retry instead of
** bricking with SQLITE_BUSY_SNAPSHOT until manual dolt_gc. */
static void test_interrupted_multibatch_fetch_and_clone_resume(void){
  char zRemote[512], zLocal[512], zClone[512], zSql[640];
  char zHashMain[128], zVal[128];
  sqlite3 *dbRemote = 0, *dbLocal = 0, *dbClone = 0;
  int n = -1;
  int rc;

  snprintf(zRemote, sizeof(zRemote),
           DOLTLITE_TEST_TMPDIR "/resume_remote_%d.db", (int)getpid());
  snprintf(zLocal, sizeof(zLocal),
           DOLTLITE_TEST_TMPDIR "/resume_local_%d.db", (int)getpid());
  snprintf(zClone, sizeof(zClone),
           DOLTLITE_TEST_TMPDIR "/resume_clone_%d.db", (int)getpid());
  rmDb(zRemote);
  rmDb(zLocal);
  rmDb(zClone);

  check("6143: open remote", openDb(zRemote, &dbRemote)==SQLITE_OK);
  check("6143: seed remote base",
        execSql(dbRemote,
          "CREATE TABLE t(id INTEGER PRIMARY KEY, v BLOB);"
          "INSERT INTO t VALUES(1, zeroblob(100));"
          "SELECT dolt_commit('-Am','base');")==SQLITE_OK);

  /* Clone base into local. */
  check("6143: open local", openDb(zLocal, &dbLocal)==SQLITE_OK);
  sqlite3_snprintf(sizeof(zSql), zSql, "SELECT dolt_clone('file://%s');", zRemote);
  check("6143: initial clone", execSql(dbLocal, zSql)==SQLITE_OK);
  sqlite3_close(dbLocal);
  dbLocal = 0;

  /* Add a multi-chunk commit on remote/main and a second branch remote/feat. */
  check("6143: remote big commit on main",
        execSql(dbRemote,
          "WITH RECURSIVE c(i) AS (SELECT 2 UNION ALL SELECT i+1 FROM c WHERE i<2500)"
          " INSERT INTO t SELECT i, randomblob(100) FROM c;"
          "SELECT dolt_commit('-am','big_main');")==SQLITE_OK);
  rc = queryText(dbRemote, "SELECT dolt_hashof('main')",
                 zHashMain, sizeof(zHashMain));
  check("6143: got main hash", rc==SQLITE_OK && strlen(zHashMain)==40);
  check("6143: remote feature branch",
        execSql(dbRemote,
          "SELECT dolt_checkout('-b','feat');"
          "CREATE TABLE f(id INTEGER PRIMARY KEY, v BLOB);"
          "WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM c WHERE i<1500)"
          " INSERT INTO f SELECT i, randomblob(100) FROM c;"
          "SELECT dolt_commit('-Am','big_feat');"
          "SELECT dolt_checkout('main');")==SQLITE_OK);
  sqlite3_close(dbRemote);
  dbRemote = 0;

  /* Simulate interrupted multi-batch fetch: flush ONLY main's commit chunk
  ** into local.db without its catalog/leaf chunks or tracking ref update. */
  check("6143: seed partial root into local",
        seedSingleChunkFromRemote(zRemote, zLocal, zHashMain)==SQLITE_OK);
  check("6143: reopen local", openDb(zLocal, &dbLocal)==SQLITE_OK);
  check("6143: retry fetch recovers",
        execSql(dbLocal, "SELECT dolt_fetch('origin','main');")==SQLITE_OK);
  n = -1;
  rc = queryInt(dbLocal, "SELECT count(*) FROM dolt_at_t('origin/main')", &n);
  check("6143: fetched all 2500 rows", rc==SQLITE_OK && n==2500);
  rc = queryText(dbLocal, "PRAGMA integrity_check", zVal, sizeof(zVal));
  check("6143: fetch integrity ok", rc==SQLITE_OK && strcmp(zVal, "ok")==0);
  sqlite3_close(dbLocal);
  dbLocal = 0;

  /* Simulate interrupted multi-branch clone: pre-seed ONLY main's commit chunk
  ** (leaving main's children AND all of feat absent) into an empty target. */
  check("6143: seed partial main root into clone target",
        seedSingleChunkFromRemote(zRemote, zClone, zHashMain)==SQLITE_OK);
  check("6143: open clone target", openDb(zClone, &dbClone)==SQLITE_OK);
  sqlite3_snprintf(sizeof(zSql), zSql, "SELECT dolt_clone('file://%s');", zRemote);
  check("6143: retry multi-branch clone recovers",
        execSql(dbClone, zSql)==SQLITE_OK);
  n = -1;
  rc = queryInt(dbClone, "SELECT count(*) FROM t", &n);
  check("6143: cloned main has 2500 rows", rc==SQLITE_OK && n==2500);
  n = -1;
  rc = queryInt(dbClone, "SELECT count(*) FROM dolt_at_f('origin/feat')", &n);
  check("6143: cloned origin/feat has 1500 rows", rc==SQLITE_OK && n==1500);
  rc = queryText(dbClone, "PRAGMA integrity_check", zVal, sizeof(zVal));
  check("6143: clone integrity ok", rc==SQLITE_OK && strcmp(zVal, "ok")==0);
  sqlite3_close(dbClone);
  dbClone = 0;

  rmDb(zRemote);
  rmDb(zLocal);
  rmDb(zClone);
}

int main(void){
  sqlite3_initialize();
  test_fetch_download(0);
  test_fetch_download(1);
  test_fetch_inside_begin_masks_working_sets();
  test_interrupted_multibatch_fetch_and_clone_resume();
  printf("fetch_download_lock_test: %d passed, %d failed\n", nPass, nFail);
  return nFail ? 1 : 0;
}
