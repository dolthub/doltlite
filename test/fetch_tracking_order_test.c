#include <stdio.h>
#include <string.h>
#include <unistd.h>
#include "sqlite3.h"
#include "doltlite_internal.h"
#include "doltlite_test_hooks.h"
#include "doltlite_remote.h"
#include "lib/c_test_sql.h"

/* The slow fetch has already read C1. Commit C2 and let a second
** connection install it before the slow fetch writes its tracking ref. */
typedef struct FetchRace {
  sqlite3 *dbRemote;
  sqlite3 *dbPeer;
  int remoteRc;
  int fetchRc;
  int fired;
} FetchRace;

static void raceInstallHook(void *pArg){
  FetchRace *p = (FetchRace *)pArg;
  p->fired = 1;
  p->remoteRc = dlExecSql(p->dbRemote,
      "INSERT INTO t VALUES(3,'c2');"
      "SELECT dolt_commit('-Am','C2');");
  if( p->remoteRc==SQLITE_OK ){
    p->fetchRc = dlExecSql(p->dbPeer, "SELECT dolt_fetch('origin','main');");
  }
}

static void test_stale_fetch_keeps_newer_tracking(void){
  char zRemote[256], zLocal[256], zUrl[512], zMsg[128];
  sqlite3 *dbRemote = 0, *dbLocal = 0, *dbPeer = 0, *dbDisk = 0;
  FetchRace race;
  int fetchRc = -1;
  int rc;

  snprintf(zRemote, sizeof(zRemote),
           DOLTLITE_TEST_TMPDIR "/fetch_order_remote_%d.db", (int)getpid());
  snprintf(zLocal, sizeof(zLocal),
           DOLTLITE_TEST_TMPDIR "/fetch_order_local_%d.db", (int)getpid());
  dlTestRemoveDb(zRemote);
  dlTestRemoveDb(zLocal);

  check("open remote", dlOpenDb(zRemote, &dbRemote, 5000)==SQLITE_OK);
  check("seed base",
        dlExecSql(dbRemote,
          "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);"
          "INSERT INTO t VALUES(1,'base');"
          "SELECT dolt_commit('-Am','base');")==SQLITE_OK);

  check("open local", dlOpenDb(zLocal, &dbLocal, 5000)==SQLITE_OK);
  sqlite3_snprintf(sizeof(zUrl), zUrl,
                   "SELECT dolt_clone('file://%s');", zRemote);
  check("clone", dlExecSql(dbLocal, zUrl)==SQLITE_OK);
  check("remote C1",
        dlExecSql(dbRemote,
          "INSERT INTO t VALUES(2,'c1');"
          "SELECT dolt_commit('-Am','C1');")==SQLITE_OK);
  check("open peer", dlOpenDb(zLocal, &dbPeer, 5000)==SQLITE_OK);

  memset(&race, 0, sizeof(race));
  race.dbRemote = dbRemote;
  race.dbPeer = dbPeer;
  race.remoteRc = SQLITE_ERROR;
  race.fetchRc = SQLITE_ERROR;
  doltliteTestSetBeforeRefInstallHook(raceInstallHook, &race);
  rc = dlQueryInt(dbLocal, "SELECT dolt_fetch('origin','main');", &fetchRc);
  doltliteTestSetBeforeRefInstallHook(0, 0);

  check("slow fetch ran the hook", race.fired==1);
  check("hook commit C2", race.remoteRc==SQLITE_OK);
  check("fast fetch returns 0", race.fetchRc==SQLITE_OK);
  check("slow fetch returns 0", rc==SQLITE_OK && fetchRc==0);

  rc = dlQueryText(dbLocal,
      "SELECT message FROM dolt_log('origin/main') LIMIT 1",
      zMsg, sizeof(zMsg));
  check("stale_fetch_keeps_newer_tracking",
        rc==SQLITE_OK && strcmp(zMsg, "C2")==0);
  if( rc!=SQLITE_OK || strcmp(zMsg, "C2")!=0 ){
    fprintf(stderr, "  origin/main tip is '%s'\n", zMsg);
  }
  rc = dlQueryText(dbRemote,
      "SELECT message FROM dolt_log('main') LIMIT 1",
      zMsg, sizeof(zMsg));
  dlCheckStrEq("remote tip stays C2", rc==SQLITE_OK ? zMsg : "", "C2");

  check("open disk", dlOpenDb(zLocal, &dbDisk, 5000)==SQLITE_OK);
  rc = dlQueryText(dbDisk,
      "SELECT message FROM dolt_log('origin/main') LIMIT 1",
      zMsg, sizeof(zMsg));
  dlCheckStrEq("reopened tracking is C2", rc==SQLITE_OK ? zMsg : "", "C2");
  sqlite3_close(dbDisk);

  check("remote C3",
        dlExecSql(dbRemote,
          "INSERT INTO t VALUES(4,'c3');"
          "SELECT dolt_commit('-Am','C3');")==SQLITE_OK);
  fetchRc = -1;
  rc = dlQueryInt(dbLocal, "SELECT dolt_fetch('origin','main');", &fetchRc);
  check("later fetch returns 0", rc==SQLITE_OK && fetchRc==0);
  rc = dlQueryText(dbLocal,
      "SELECT message FROM dolt_log('origin/main') LIMIT 1",
      zMsg, sizeof(zMsg));
  dlCheckStrEq("later fetch advances tracking", rc==SQLITE_OK ? zMsg : "", "C3");

  sqlite3_close(dbPeer);
  sqlite3_close(dbLocal);
  sqlite3_close(dbRemote);
  dlTestRemoveDb(zRemote);
  dlTestRemoveDb(zLocal);
}

typedef struct DivergeRace {
  sqlite3 *dbRemote;
  sqlite3 *dbPeer;
  char zBase[128];
  int calls;
  int nextId;
  int errRc;
} DivergeRace;

static void divergeInstallHook(void *pArg){
  DivergeRace *p = (DivergeRace *)pArg;
  char zSql[512];
  int rc;
  int dId = p->nextId++;
  int rId = p->nextId++;
  p->calls++;
  sqlite3_snprintf(sizeof(zSql), zSql,
      "SELECT dolt_reset('--hard', '%s');"
      "INSERT INTO t VALUES(%d, 'd%d');"
      "SELECT dolt_commit('-Am', 'D%d');",
      p->zBase, dId, p->calls, p->calls);
  rc = dlExecSql(p->dbRemote, zSql);
  if( rc==SQLITE_OK ){
    rc = dlExecSql(p->dbPeer, "SELECT dolt_fetch('origin','main');");
  }
  if( rc==SQLITE_OK ){
    sqlite3_snprintf(sizeof(zSql), zSql,
        "SELECT dolt_reset('--hard', '%s');"
        "INSERT INTO t VALUES(%d, 'r%d');"
        "SELECT dolt_commit('-Am', 'R%d');",
        p->zBase, rId, p->calls, p->calls);
    rc = dlExecSql(p->dbRemote, zSql);
  }
  if( rc!=SQLITE_OK && p->errRc==SQLITE_OK ) p->errRc = rc;
  doltliteTestSetBeforeRefInstallHook(divergeInstallHook, p);
}

static void test_fetch_retry_exhaustion_returns_busy_snapshot(void){
  char zRemote[256], zLocal[256], zUrl[512], zMsg[128];
  sqlite3 *dbRemote = 0, *dbLocal = 0, *dbPeer = 0;
  ChunkStore *cs = 0;
  DoltliteRemote *pRemote = 0;
  DivergeRace race;
  int missingBranch = 0;
  int fetchRc = -1;
  int rc;

  snprintf(zRemote, sizeof(zRemote),
           DOLTLITE_TEST_TMPDIR "/fetch_retry_remote_%d.db", (int)getpid());
  snprintf(zLocal, sizeof(zLocal),
           DOLTLITE_TEST_TMPDIR "/fetch_retry_local_%d.db", (int)getpid());
  dlTestRemoveDb(zRemote);
  dlTestRemoveDb(zLocal);

  check("exhaust: open remote", dlOpenDb(zRemote, &dbRemote, 5000)==SQLITE_OK);
  check("exhaust: seed base",
        dlExecSql(dbRemote,
          "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);"
          "INSERT INTO t VALUES(1,'base');"
          "SELECT dolt_commit('-Am','base');")==SQLITE_OK);

  memset(&race, 0, sizeof(race));
  check("exhaust: base hash",
        dlQueryText(dbRemote,
          "SELECT commit_hash FROM dolt_log('main') LIMIT 1",
          race.zBase, sizeof(race.zBase))==SQLITE_OK);

  check("exhaust: open local", dlOpenDb(zLocal, &dbLocal, 5000)==SQLITE_OK);
  sqlite3_snprintf(sizeof(zUrl), zUrl,
                   "SELECT dolt_clone('file://%s');", zRemote);
  check("exhaust: clone", dlExecSql(dbLocal, zUrl)==SQLITE_OK);
  check("exhaust: remote R0",
        dlExecSql(dbRemote,
          "INSERT INTO t VALUES(2,'r0');"
          "SELECT dolt_commit('-Am','R0');")==SQLITE_OK);
  check("exhaust: open peer", dlOpenDb(zLocal, &dbPeer, 5000)==SQLITE_OK);

  race.dbRemote = dbRemote;
  race.dbPeer = dbPeer;
  race.nextId = 100;
  race.errRc = SQLITE_OK;

  cs = doltliteGetChunkStore(dbLocal);
  pRemote = doltliteFsRemoteOpen(sqlite3_vfs_find(0), zRemote);
  check("exhaust: local cs and remote open", cs!=0 && pRemote!=0);
  if( cs && pRemote ){
    doltliteTestSetBeforeRefInstallHook(divergeInstallHook, &race);
    rc = doltliteFetchInto(cs, pRemote, "origin", "main", "main",
                           &missingBranch);
    doltliteTestSetBeforeRefInstallHook(0, 0);
    pRemote->xClose(pRemote);

    check("exhaust: hook succeeded", race.errRc==SQLITE_OK);
    check("exhaust: ran all 8 attempts", race.calls==8);
    check("exhaust: returns SQLITE_BUSY_SNAPSHOT", rc==SQLITE_BUSY_SNAPSHOT);
    check("exhaust: missingBranch clear", missingBranch==0);

    rc = dlQueryText(dbLocal,
        "SELECT message FROM dolt_log('origin/main') LIMIT 1",
        zMsg, sizeof(zMsg));
    dlCheckStrEq("exhaust: tracking stays at peer tip D8",
            rc==SQLITE_OK ? zMsg : "", "D8");
  }

  race.calls = 0;
  race.errRc = SQLITE_OK;
  doltliteTestSetBeforeRefInstallHook(divergeInstallHook, &race);
  rc = dlQueryInt(dbLocal, "SELECT dolt_fetch('origin','main');", &fetchRc);
  doltliteTestSetBeforeRefInstallHook(0, 0);
  check("exhaust sql: hook succeeded", race.errRc==SQLITE_OK);
  check("exhaust sql: ran all 8 attempts", race.calls==8);
  check("exhaust sql: dolt_fetch fails on exhaustion", rc!=SQLITE_OK);

  fetchRc = -1;
  rc = dlQueryInt(dbLocal, "SELECT dolt_fetch('origin','main');", &fetchRc);
  check("exhaust: later fetch succeeds", rc==SQLITE_OK && fetchRc==0);
  rc = dlQueryText(dbLocal,
      "SELECT message FROM dolt_log('origin/main') LIMIT 1",
      zMsg, sizeof(zMsg));
  dlCheckStrEq("exhaust: later fetch settles on R8",
          rc==SQLITE_OK ? zMsg : "", "R8");

  sqlite3_close(dbPeer);
  sqlite3_close(dbLocal);
  sqlite3_close(dbRemote);
  dlTestRemoveDb(zRemote);
  dlTestRemoveDb(zLocal);
}

int main(void){
  sqlite3_initialize();
  test_stale_fetch_keeps_newer_tracking();
  test_fetch_retry_exhaustion_returns_busy_snapshot();
  return dlTestSummary();
}
