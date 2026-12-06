#include <stdio.h>
#include <string.h>
#include <unistd.h>
#include "sqlite3.h"
#include "lib/c_test_sql.h"

static int openRo(const char *zPath, sqlite3 **ppDb){
  char zUri[512];
  int rc;
  sqlite3_snprintf(sizeof(zUri), zUri, "file:%s?mode=ro", zPath);
  rc = sqlite3_open_v2(zUri, ppDb, SQLITE_OPEN_READONLY|SQLITE_OPEN_URI, 0);
  if( rc==SQLITE_OK ) sqlite3_busy_timeout(*ppDb, 0);
  return rc;
}

static int readLog(const char *zPath, const char *zRev, char *zOut, int nOut){
  sqlite3 *db = 0;
  char zSql[160];
  int rc = dlOpenDb(zPath, &db, 0);
  if( rc!=SQLITE_OK ){
    sqlite3_snprintf(nOut, zOut, "open");
    return rc;
  }
  sqlite3_snprintf(sizeof(zSql), zSql,
                   "SELECT message FROM dolt_log('%s') LIMIT 1", zRev);
  rc = dlQueryText(db, zSql, zOut, nOut);
  sqlite3_close(db);
  return rc;
}

static int branchCount(const char *zPath, const char *zName, int *pOut){
  sqlite3 *db = 0;
  char zSql[160];
  int rc = dlOpenDb(zPath, &db, 0);
  if( rc!=SQLITE_OK ) return rc;
  sqlite3_snprintf(sizeof(zSql), zSql,
      "SELECT count(*) FROM dolt_branches WHERE name='%s'", zName);
  rc = dlQueryInt(db, zSql, pOut);
  sqlite3_close(db);
  return rc;
}

/* A local write lock or a read-only connection is refused before the remote
** ref moves. Deleting a remote branch this clone never fetched succeeds. */
static void test_push_tracking_preconditions(void){
  char zRemote[256], zLocal[256];
  char zSql[640], zMsg[128];
  sqlite3 *dbRemote = 0, *dbLocal = 0, *dbPeer = 0;
  sqlite3 *dbRo = 0, *dbQo = 0;
  char *zErr = 0;
  int n = -1;
  int rc;

  snprintf(zRemote, sizeof(zRemote),
           DOLTLITE_TEST_TMPDIR "/push_pre_remote_%d.db", (int)getpid());
  snprintf(zLocal, sizeof(zLocal),
           DOLTLITE_TEST_TMPDIR "/push_pre_local_%d.db", (int)getpid());
  dlTestRemoveDb(zRemote);
  dlTestRemoveDb(zLocal);

  check("open remote", dlOpenDb(zRemote, &dbRemote, 0)==SQLITE_OK);
  check("seed", dlExecSql(dbRemote,
    "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);"
    "INSERT INTO t VALUES(1,'a');"
    "SELECT dolt_commit('-Am','c1');")==SQLITE_OK);
  check("open local", dlOpenDb(zLocal, &dbLocal, 0)==SQLITE_OK);
  sqlite3_snprintf(sizeof(zSql), zSql,
                   "SELECT dolt_clone('file://%s');", zRemote);
  check("clone", dlExecSql(dbLocal, zSql)==SQLITE_OK);
  check("remote other", dlExecSql(dbRemote,
      "SELECT dolt_branch('other');")==SQLITE_OK);
  check("local c2", dlExecSql(dbLocal,
    "INSERT INTO t VALUES(2,'b');"
    "SELECT dolt_commit('-Am','c2');")==SQLITE_OK);

  check("open peer", dlOpenDb(zLocal, &dbPeer, 0)==SQLITE_OK);
  check("peer holds write", dlExecSql(dbPeer,
    "BEGIN IMMEDIATE; INSERT INTO t VALUES(99,'peer');")==SQLITE_OK);
  rc = dlExecSqlErr(dbLocal, "SELECT dolt_push('origin','main');", &zErr);
  check("push_locked_busy",
        rc==SQLITE_BUSY && zErr && strcmp(zErr, "database is locked")==0);
  if( rc!=SQLITE_BUSY || !zErr || strcmp(zErr, "database is locked")!=0 ){
    fprintf(stderr, "  locked push rc=%d err=%s\n", rc, zErr ? zErr : "(null)");
  }
  sqlite3_free(zErr);
  zErr = 0;
  rc = readLog(zRemote, "main", zMsg, sizeof(zMsg));
  check("push_locked_leaves_remote", rc==SQLITE_OK && strcmp(zMsg, "c1")==0);
  rc = dlQueryText(dbLocal,
      "SELECT message FROM dolt_log('origin/main') LIMIT 1",
      zMsg, sizeof(zMsg));
  check("tracking stays c1", rc==SQLITE_OK && strcmp(zMsg, "c1")==0);

  check("peer rolls back", dlExecSql(dbPeer, "ROLLBACK;")==SQLITE_OK);
  n = -1;
  rc = dlQueryInt(dbLocal, "SELECT dolt_push('origin','main');", &n);
  check("push_after_unlock_advances", rc==SQLITE_OK && n==0);
  rc = readLog(zRemote, "main", zMsg, sizeof(zMsg));
  check("remote advances to c2", rc==SQLITE_OK && strcmp(zMsg, "c2")==0);
  rc = dlQueryText(dbLocal,
      "SELECT message FROM dolt_log('origin/main') LIMIT 1",
      zMsg, sizeof(zMsg));
  check("tracking advances to c2", rc==SQLITE_OK && strcmp(zMsg, "c2")==0);

  check("open mode=ro", openRo(zLocal, &dbRo)==SQLITE_OK);
  rc = dlExecSqlErr(dbRo, "SELECT dolt_push('origin','main:ro_created');", &zErr);
  check("push_readonly_leaves_remote",
        rc==SQLITE_READONLY && zErr
        && strcmp(zErr, "attempt to write a readonly database")==0);
  if( rc!=SQLITE_READONLY || !zErr
   || strcmp(zErr, "attempt to write a readonly database")!=0 ){
    fprintf(stderr, "  ro push rc=%d err=%s\n", rc, zErr ? zErr : "(null)");
  }
  sqlite3_free(zErr);
  zErr = 0;
  n = -1;
  rc = branchCount(zRemote, "ro_created", &n);
  check("ro_created absent", rc==SQLITE_OK && n==0);

  check("open query_only", dlOpenDb(zLocal, &dbQo, 0)==SQLITE_OK);
  check("set query_only", dlExecSql(dbQo, "PRAGMA query_only=1;")==SQLITE_OK);
  rc = dlExecSqlErr(dbQo, "SELECT dolt_push('origin','main:qo_created');", &zErr);
  check("push_query_only_leaves_remote",
        rc==SQLITE_READONLY && zErr
        && strcmp(zErr, "attempt to write a readonly database")==0);
  if( rc!=SQLITE_READONLY || !zErr
   || strcmp(zErr, "attempt to write a readonly database")!=0 ){
    fprintf(stderr, "  qo push rc=%d err=%s\n", rc, zErr ? zErr : "(null)");
  }
  sqlite3_free(zErr);
  n = -1;
  rc = branchCount(zRemote, "qo_created", &n);
  check("qo_created absent", rc==SQLITE_OK && n==0);

  n = -1;
  rc = branchCount(zRemote, "other", &n);
  check("remote has other", rc==SQLITE_OK && n==1);
  n = -1;
  rc = dlQueryInt(dbLocal, "SELECT dolt_push('origin',':other');", &n);
  check("push_delete_untracked_ok", rc==SQLITE_OK && n==0);
  n = -1;
  rc = branchCount(zRemote, "other", &n);
  check("untracked delete removed other", rc==SQLITE_OK && n==0);

  zErr = 0;
  rc = dlExecSqlErr(dbLocal, "SELECT dolt_push('origin',':other');", &zErr);
  check("push_delete_missing_error", rc==SQLITE_ERROR && zErr
      && strstr(zErr, "'refs/heads/other'") && strstr(zErr, "branch not found"));
  sqlite3_free(zErr);
  rc = readLog(zRemote, "main", zMsg, sizeof(zMsg));
  check("missing delete preserves remote main", rc==SQLITE_OK
      && strcmp(zMsg, "c2")==0);

  check("remote stale branch", dlExecSql(dbRemote,
      "SELECT dolt_branch('stale');")==SQLITE_OK);
  check("track stale branch", dlExecSql(dbLocal,
      "SELECT dolt_fetch('origin','stale');")==SQLITE_OK);
  check("peer deletes stale branch", dlExecSql(dbRemote,
      "SELECT dolt_branch('-D','stale');")==SQLITE_OK);
  rc = dlExecSql(dbLocal, "SELECT dolt_push('origin',':refs/heads/stale');");
  check("push_delete_stale_tracking_ok", rc==SQLITE_OK);
  rc = dlQueryInt(dbLocal,
      "SELECT count(*) FROM dolt_remote_branches "
      "WHERE name='remotes/origin/stale';", &n);
  check("stale tracking removed", rc==SQLITE_OK && n==0);

  sqlite3_close(dbQo);
  sqlite3_close(dbRo);
  sqlite3_close(dbPeer);
  sqlite3_close(dbLocal);
  sqlite3_close(dbRemote);
  dlTestRemoveDb(zRemote);
  dlTestRemoveDb(zLocal);
}

int main(void){
  sqlite3_initialize();
  test_push_tracking_preconditions();
  return dlTestSummary();
}
