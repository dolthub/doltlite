#include <stdio.h>
#include <string.h>
#include <unistd.h>
#include "sqlite3.h"
#include "lib/c_test_sql.h"

/* A file:// read must see committed rows while a write transaction is open
** on the remote. A push still needs that remote's graph lock. */
static void test_file_fetch_during_remote_write(void){
  char zRemote[256], zLocal[256], zClone[256];
  char zSql[640], zMsg[128];
  sqlite3 *dbRemote = 0, *dbWriter = 0, *dbRead = 0;
  sqlite3 *dbLocal = 0, *dbClone = 0;
  char *zErr = 0;
  int n = -1;
  int rc;

  snprintf(zRemote, sizeof(zRemote),
           DOLTLITE_TEST_TMPDIR "/file_read_remote_%d.db", (int)getpid());
  snprintf(zLocal, sizeof(zLocal),
           DOLTLITE_TEST_TMPDIR "/file_read_local_%d.db", (int)getpid());
  snprintf(zClone, sizeof(zClone),
           DOLTLITE_TEST_TMPDIR "/file_read_clone_%d.db", (int)getpid());
  dlTestRemoveDb(zRemote);
  dlTestRemoveDb(zLocal);
  dlTestRemoveDb(zClone);

  check("open remote", dlOpenDb(zRemote, &dbRemote, 0)==SQLITE_OK);
  check("seed", dlExecSql(dbRemote,
    "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);"
    "INSERT INTO t VALUES(1,'a');"
    "SELECT dolt_commit('-Am','c1');")==SQLITE_OK);

  check("open local", dlOpenDb(zLocal, &dbLocal, 0)==SQLITE_OK);
  sqlite3_snprintf(sizeof(zSql), zSql,
                   "SELECT dolt_clone('file://%s');", zRemote);
  check("clone", dlExecSql(dbLocal, zSql)==SQLITE_OK);

  check("open writer", dlOpenDb(zRemote, &dbWriter, 0)==SQLITE_OK);
  check("writer begins", dlExecSql(dbWriter,
    "BEGIN; INSERT INTO t VALUES(50,'uncommitted');")==SQLITE_OK);
  rc = dlQueryInt(dbWriter, "SELECT count(*) FROM t", &n);
  check("writer sees its row", rc==SQLITE_OK && n==2);

  check("open plain reader", dlOpenDb(zRemote, &dbRead, 0)==SQLITE_OK);
  n = -1;
  rc = dlQueryInt(dbRead, "SELECT count(*) FROM t", &n);
  check("plain read sees committed row", rc==SQLITE_OK && n==1);
  sqlite3_close(dbRead);

  n = -1;
  rc = dlQueryInt(dbLocal, "SELECT dolt_fetch('origin');", &n);
  check("file_fetch_during_remote_write", rc==SQLITE_OK && n==0);
  n = -1;
  rc = dlQueryInt(dbLocal, "SELECT dolt_pull('origin');", &n);
  check("file pull during remote write", rc==SQLITE_OK && n==0);

  check("open second clone", dlOpenDb(zClone, &dbClone, 0)==SQLITE_OK);
  sqlite3_snprintf(sizeof(zSql), zSql,
                   "SELECT dolt_clone('file://%s');", zRemote);
  n = -1;
  rc = dlQueryInt(dbClone, zSql, &n);
  check("file clone during remote write", rc==SQLITE_OK && n==0);
  n = -1;
  rc = dlQueryInt(dbClone, "SELECT count(*) FROM t", &n);
  check("clone has only the committed row", rc==SQLITE_OK && n==1);
  sqlite3_close(dbClone);

  check("local commit", dlExecSql(dbLocal,
    "INSERT INTO t VALUES(2,'local');"
    "SELECT dolt_commit('-Am','local');")==SQLITE_OK);
  rc = dlExecSqlErr(dbLocal, "SELECT dolt_push('origin','main');", &zErr);
  check("push still reports the lock",
        rc==SQLITE_BUSY && zErr && strstr(zErr, "locked")!=0);
  if( rc!=SQLITE_BUSY ){
    fprintf(stderr, "  push rc=%d err=%s\n", rc, zErr ? zErr : "(null)");
  }
  sqlite3_free(zErr);

  check("writer commits", dlExecSql(dbWriter,
    "COMMIT; SELECT dolt_commit('-Am','c2');")==SQLITE_OK);
  n = -1;
  rc = dlQueryInt(dbLocal, "SELECT dolt_pull('origin');", &n);
  check("pull after remote commit", rc==SQLITE_OK && n==0);
  n = -1;
  rc = dlQueryInt(dbLocal, "SELECT count(*) FROM t", &n);
  check("pull brought the committed row", rc==SQLITE_OK && n==3);
  rc = dlQueryText(dbLocal,
      "SELECT message FROM dolt_log('origin/main') LIMIT 1",
      zMsg, sizeof(zMsg));
  check("tracking advanced to c2", rc==SQLITE_OK && strcmp(zMsg, "c2")==0);

  sqlite3_close(dbWriter);
  sqlite3_close(dbLocal);
  sqlite3_close(dbRemote);
  dlTestRemoveDb(zRemote);
  dlTestRemoveDb(zLocal);
  dlTestRemoveDb(zClone);
}

int main(void){
  sqlite3_initialize();
  test_file_fetch_during_remote_write();
  return dlTestSummary();
}
