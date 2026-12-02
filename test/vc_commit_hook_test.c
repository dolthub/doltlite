/* The commit and rollback hooks report SQL transaction boundaries. A version
** control operation that only moves refs never opens one, so it fires
** neither. Pinned here because the boundary is a published contract and the
** difference between the two groups is otherwise invisible. */
#include <stdio.h>
#include <string.h>
#include <unistd.h>
#include "sqlite3.h"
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

static int nCommit = 0;
static int nRollback = 0;

static int onCommit(void *pArg){ (void)pArg; nCommit++; return 0; }
static int rejectCommit(void *pArg){ (void)pArg; nCommit++; return 1; }
static void onRollback(void *pArg){ (void)pArg; nRollback++; }

static int exec(sqlite3 *db, const char *zSql){
  return sqlite3_exec(db, zSql, 0, 0, 0);
}

/* Run zSql and report how many times each hook fired. */
static void fired(sqlite3 *db, const char *zSql, int *pnCommit, int *pnRollback){
  nCommit = 0;
  nRollback = 0;
  check(zSql, exec(db, zSql)==SQLITE_OK);
  *pnCommit = nCommit;
  *pnRollback = nRollback;
}

static void expectHooks(
  sqlite3 *db, const char *zLabel, const char *zSql, int bWantCommit
){
  int c = 0, r = 0;
  char zName[192];
  fired(db, zSql, &c, &r);
  snprintf(zName, sizeof(zName), "%s: commit hook %s", zLabel,
           bWantCommit ? "fires" : "silent");
  check(zName, c==(bWantCommit?1:0));
  snprintf(zName, sizeof(zName), "%s: rollback hook silent", zLabel);
  check(zName, r==0);
}

static int scalarInt(sqlite3 *db, const char *zSql){
  sqlite3_stmt *p = 0;
  int result = -1;
  if( sqlite3_prepare_v2(db, zSql, -1, &p, 0)==SQLITE_OK
   && sqlite3_step(p)==SQLITE_ROW ) result = sqlite3_column_int(p, 0);
  sqlite3_finalize(p);
  return result;
}

static void siblingHooks(void){
  static const char *const commands[] = {
    "COMMIT",
    "SELECT dolt_commit_all('-am','sibling hook')",
    "SELECT dolt_checkout('-b','created')"
  };
  int op, veto, mainWrite, mode, siblings;
  for(op=0; op<3; op++) for(veto=0; veto<2; veto++)
  for(mainWrite=0; mainWrite<2; mainWrite++) for(mode=0; mode<3; mode++)
  for(siblings=1; siblings<=2; siblings++){
    char path[512];
    char *attach;
    sqlite3 *db = 0, *peer = 0;
    int rc, before = nFail;
    snprintf(path,sizeof(path),DOLTLITE_TEST_TMPDIR "/sibling_hook_%d_%d_%d_%d_%d_%d.db",
        (int)getpid(),op,veto,mainWrite,mode,siblings);
    remove(path);
    check("sibling hook opens",sqlite3_open(path,&db)==SQLITE_OK);
    check("sibling hook setup",exec(db,
        "CREATE TABLE t(a INTEGER PRIMARY KEY,b TEXT); INSERT INTO t VALUES(1,'base');"
        "SELECT dolt_commit('-Am','seed'); SELECT dolt_branch('feat');"
        "SELECT dolt_branch('more')")==SQLITE_OK);
    attach = sqlite3_mprintf("ATTACH '%q/feat' AS f",path);
    check("sibling hook attach",exec(db,attach)==SQLITE_OK);
    sqlite3_free(attach);
    if( siblings==2 ){
      char *branch = sqlite3_mprintf("%s/more",path);
      attach = sqlite3_mprintf("ATTACH %Q AS g",branch);
      sqlite3_free(branch);
      check("second sibling hook attach",exec(db,attach)==SQLITE_OK);
      sqlite3_free(attach);
    }
    sqlite3_extended_result_codes(db,1);
    check("sibling hook begin",exec(db,mode==2 ? "SAVEPOINT outer" : mode ? "BEGIN IMMEDIATE" : "BEGIN")==SQLITE_OK);
    check("sibling hook write",exec(db,"INSERT INTO f.t VALUES(7,'feat')")==SQLITE_OK);
    if( siblings==2 ) check("second sibling hook write",exec(db,"INSERT INTO g.t VALUES(8,'more')")==SQLITE_OK);
    if( mainWrite ) check("sibling hook main control",exec(db,"INSERT INTO main.t VALUES(9,'main')")==SQLITE_OK);
    sqlite3_commit_hook(db,veto ? rejectCommit : onCommit,0);
    sqlite3_rollback_hook(db,onRollback,0);
    nCommit = nRollback = 0;
    rc = exec(db,commands[op]);
    check("sibling commit hook result",rc==(veto ? SQLITE_CONSTRAINT_COMMITHOOK : SQLITE_OK));
    check("sibling commit hook exactly once",nCommit==1);
    check("sibling rollback hook count",nRollback==veto);
    sqlite3_commit_hook(db,0,0);
    sqlite3_rollback_hook(db,0,0);
    if( veto ){
      check("sibling commit hook veto keeps branch",scalarInt(db,"SELECT active_branch()='main'")==1);
      check("sibling commit hook veto discards rows",scalarInt(db,"SELECT count(*) FROM f.t WHERE a=7")==0);
      if( mainWrite ) check("sibling veto discards main rows",scalarInt(db,"SELECT count(*) FROM main.t WHERE a=9")==0);
    }
    if( !sqlite3_get_autocommit(db) ) check("sibling hook cleanup",exec(db,"ROLLBACK")==SQLITE_OK);
    check("sibling hook refs",scalarInt(db,"SELECT count(*) FROM dolt_branches WHERE name='created'")==(!veto && op==2));
    sqlite3_close(db);
    {
      char *branch = sqlite3_mprintf("%s/feat",path);
      check("sibling hook observer opens",sqlite3_open_v2(branch,&peer,SQLITE_OPEN_READONLY,0)==SQLITE_OK);
      sqlite3_free(branch);
      check("sibling hook durable rows",scalarInt(peer,"SELECT count(*) FROM t WHERE a=7")==!veto);
      check("sibling hook durable HEAD",scalarInt(peer,
          "SELECT count(*) FROM dolt_log WHERE message='sibling hook'")==(!veto && op==1));
      sqlite3_close(peer);
    }
    if( siblings==2 ){
      char *branch = sqlite3_mprintf("%s/more",path);
      check("second sibling hook observer opens",sqlite3_open_v2(branch,&peer,SQLITE_OPEN_READONLY,0)==SQLITE_OK);
      sqlite3_free(branch);
      check("second sibling hook durable rows",scalarInt(peer,"SELECT count(*) FROM t WHERE a=8")==!veto);
      sqlite3_close(peer);
    }
    remove(path);
    if( nFail!=before ) fprintf(stderr,"sibling hook case: op=%d veto=%d main=%d mode=%d siblings=%d\n",
        op,veto,mainWrite,mode,siblings);
  }
}

int main(void){
  char zPath[256];
  sqlite3 *db = 0;

  sqlite3_initialize();
  siblingHooks();
  snprintf(zPath, sizeof(zPath), DOLTLITE_TEST_TMPDIR "/vc_commit_hook_%d.db", (int)getpid());
  remove(zPath);
  check("open", sqlite3_open(zPath, &db)==SQLITE_OK);
  if( !db ) return 1;
  check("seed", exec(db,
      "CREATE TABLE t(a INTEGER PRIMARY KEY, b TEXT);"
      "INSERT INTO t VALUES(1,'x');"
      "SELECT dolt_commit('-Am','c0');"
      "SELECT dolt_checkout('-b','side');"
      "INSERT INTO t VALUES(9,'side');"
      "SELECT dolt_commit('-am','on side');"
      "SELECT dolt_checkout('main');")==SQLITE_OK);

  sqlite3_commit_hook(db, onCommit, 0);
  sqlite3_rollback_hook(db, onRollback, 0);

  /* Writing rows is a SQL transaction, so both groups are represented. */
  expectHooks(db, "insert", "INSERT INTO t VALUES(2,'y')", 1);
  expectHooks(db, "dolt_add", "SELECT dolt_add('-A')", 1);
  expectHooks(db, "add inside SQL writer", "INSERT INTO t VALUES(30,dolt_add('t'))", 1);

  /* These move refs and publish working state without a SQL transaction. */
  expectHooks(db, "dolt_commit", "SELECT dolt_commit('-m','c1')", 0);
  expectHooks(db, "dolt_branch", "SELECT dolt_branch('b2')", 0);
  expectHooks(db, "dolt_tag", "SELECT dolt_tag('v1')", 0);
  expectHooks(db, "dolt_checkout", "SELECT dolt_checkout('side')", 0);
  expectHooks(db, "dolt_checkout back", "SELECT dolt_checkout('main')", 0);
  expectHooks(db, "dolt_reset hard", "SELECT dolt_reset('--hard')", 0);

  /* A ref move inside an explicit transaction is still not one: the command
  ** seals the transaction itself, leaving the later COMMIT nothing to do. */
  expectHooks(db, "branch in txn",
              "BEGIN; SELECT dolt_branch('b3'); COMMIT;", 0);

  /* Rows written alongside a version control command still commit normally. */
  expectHooks(db, "rows beside dolt_commit",
              "BEGIN; INSERT INTO t VALUES(3,'z'); SELECT dolt_commit('-Am','c2');", 1);

  /* A rolled back SQL transaction reaches the rollback hook as usual. */
  nCommit = 0;
  nRollback = 0;
  check("rollback runs", exec(db,
      "BEGIN; INSERT INTO t VALUES(4,'q'); ROLLBACK;")==SQLITE_OK);
  check("rollback: rollback hook fires", nRollback==1);
  check("rollback: commit hook silent", nCommit==0);

  check("add failure seed", exec(db, "INSERT INTO t VALUES(5,'pending')")==SQLITE_OK);
  nCommit = nRollback = 0;
  check("add missing table fails", exec(db, "SELECT dolt_add('t','missing')")==SQLITE_ERROR);
  check("add missing table closes transaction", sqlite3_get_autocommit(db));
  check("add missing table hooks", nCommit==0 && nRollback==1);
  check("add missing table leaves staging unchanged", scalarInt(db,
      "SELECT count(*) FROM dolt_status WHERE staged")==0);

  sqlite3_commit_hook(db, rejectCommit, 0);
  nCommit = nRollback = 0;
  check("add rejected commit fails", (exec(db, "SELECT dolt_add('-A')")&255)==SQLITE_CONSTRAINT);
  check("add rejected commit closes transaction", sqlite3_get_autocommit(db));
  check("add rejected commit hooks", nCommit==1 && nRollback==1);
  check("add rejected commit leaves staging unchanged", scalarInt(db,
      "SELECT count(*) FROM dolt_status WHERE staged")==0);
  check("add rejected commit keeps working rows", scalarInt(db,
      "SELECT count(*) FROM t WHERE a=5")==1);
  {
    sqlite3 *peer = 0;
    check("add rejected commit peer open", sqlite3_open(zPath, &peer)==SQLITE_OK);
    check("add rejected commit durable staging unchanged", scalarInt(peer,
        "SELECT count(*) FROM dolt_status WHERE staged")==0);
    check("add rejected commit durable working rows", scalarInt(peer,
        "SELECT count(*) FROM t WHERE a=5")==1);
    check("add rejected commit releases lock", exec(peer,
        "INSERT INTO t VALUES(6,'peer')")==SQLITE_OK);
    sqlite3_close(peer);
  }
  sqlite3_commit_hook(db, onCommit, 0);
  expectHooks(db, "add retry after rejected commit", "SELECT dolt_add('t')", 1);
  expectHooks(db, "commit staged rows", "SELECT dolt_commit('-m','staged')", 0);
  expectHooks(db, "empty commit inside BEGIN",
      "BEGIN; SELECT dolt_commit('--allow-empty','-m','empty');", 0);

  sqlite3_commit_hook(db, rejectCommit, 0);
  nCommit = nRollback = 0;
  check("commit veto inside BEGIN",
      (exec(db, "BEGIN; INSERT INTO t VALUES(70,'veto');"
                "SELECT dolt_commit('-am','vetoed');")&255)==SQLITE_CONSTRAINT);
  check("commit veto inside BEGIN hooks", nCommit==1 && nRollback==1);
  check("commit veto inside BEGIN discards rows", scalarInt(db,
      "SELECT count(*) FROM t WHERE a=70")==0);
  check("commit veto inside BEGIN keeps HEAD", scalarInt(db,
      "SELECT count(*) FROM dolt_log WHERE message='vetoed'")==0);

  {
    static const char *const azOp[] = {
      "SELECT dolt_cherry_pick('side')",
      "SELECT dolt_revert('HEAD~1')",
      "SELECT dolt_reset('--hard','HEAD~1')",
    };
    int i;
    for(i=0; i<3; i++){
      char zName[96];
      int nLog, nRows;
      sqlite3_commit_hook(db, 0, 0);
      exec(db, "ROLLBACK");
      nLog = scalarInt(db, "SELECT count(*) FROM dolt_log");
      nRows = scalarInt(db, "SELECT count(*) FROM t");
      sqlite3_commit_hook(db, rejectCommit, 0);
      snprintf(zName, sizeof(zName), "veto inside BEGIN refuses: %s", azOp[i]);
      exec(db, "BEGIN");
      check(zName, (exec(db, azOp[i])&255)==SQLITE_CONSTRAINT);
      sqlite3_commit_hook(db, 0, 0);
      exec(db, "ROLLBACK");
      snprintf(zName, sizeof(zName), "veto inside BEGIN keeps HEAD: %s", azOp[i]);
      check(zName, scalarInt(db, "SELECT count(*) FROM dolt_log")==nLog);
      snprintf(zName, sizeof(zName), "veto inside BEGIN keeps rows: %s", azOp[i]);
      check(zName, scalarInt(db, "SELECT count(*) FROM t")==nRows
          && scalarInt(db, "SELECT count(*) FROM dolt_status")==0);
    }
  }

  sqlite3_commit_hook(db, 0, 0);
  exec(db, "ROLLBACK");
  sqlite3_commit_hook(db, rejectCommit, 0);
  nCommit = 0;
  exec(db, "BEGIN; INSERT INTO t VALUES(80,'branch veto');");
  check("branch veto inside BEGIN refuses",
      (exec(db, "SELECT dolt_branch('vetoed_branch')")&255)==SQLITE_CONSTRAINT);
  sqlite3_commit_hook(db, 0, 0);
  exec(db, "ROLLBACK");
  check("branch veto inside BEGIN asks once", nCommit==1);
  check("branch veto inside BEGIN keeps refs", scalarInt(db,
      "SELECT count(*) FROM dolt_branches WHERE name='vetoed_branch'")==0);
  check("branch veto inside BEGIN discards rows", scalarInt(db,
      "SELECT count(*) FROM t WHERE a=80")==0);
  sqlite3_commit_hook(db, onCommit, 0);
  expectHooks(db, "branch beside rows inside BEGIN",
      "BEGIN; INSERT INTO t VALUES(81,'branch'); SELECT dolt_branch('kept_branch'); COMMIT;", 1);
  check("branch beside rows keeps both", scalarInt(db,
      "SELECT count(*) FROM dolt_branches WHERE name='kept_branch'")==1
      && scalarInt(db, "SELECT count(*) FROM t WHERE a=81")==1);

  /* Issue #6082: Top-level SAVEPOINT must defer VC publication until commit
  ** hook approval so a vetoed hook never publishes branch advances, new
  ** branches, resets, or table checkouts to disk. */
  {
    static const char *const azSpOp[] = {
      "SELECT dolt_merge('side')",
      "SELECT dolt_checkout('-b','sp_veto_branch')",
      "SELECT dolt_checkout('side')",
      "SELECT dolt_checkout('t')",
      "SELECT dolt_reset('--hard','HEAD~1')",
      "SELECT dolt_cherry_pick('side')",
      "SELECT dolt_revert('HEAD')",
    };
    int i;
    for(i=0; i<(int)(sizeof(azSpOp)/sizeof(azSpOp[0])); i++){
      char zName[128];
      char zSpPath[256];
      sqlite3 *spDb = 0, *spPeer = 0;
      int nLog, nRows;
      snprintf(zSpPath, sizeof(zSpPath),
               DOLTLITE_TEST_TMPDIR "/vc_sp_hook_%d_%d.db", (int)getpid(), i);
      remove(zSpPath);
      check("sp veto open", sqlite3_open(zSpPath, &spDb)==SQLITE_OK);
      check("sp veto seed", exec(spDb,
          "CREATE TABLE t(a INTEGER PRIMARY KEY, b TEXT);"
          "INSERT INTO t VALUES(1,'x');"
          "SELECT dolt_commit('-Am','c0');"
          "INSERT INTO t VALUES(2,'y');"
          "SELECT dolt_commit('-am','c1');"
          "SELECT dolt_checkout('-b','side');"
          "INSERT INTO t VALUES(9,'side');"
          "SELECT dolt_commit('-am','on side');"
          "SELECT dolt_checkout('main');")==SQLITE_OK);
      if( i==3 ){
        check("sp veto dirty t", exec(spDb, "INSERT INTO t VALUES(5,'dirty')")==SQLITE_OK);
      }
      nLog = scalarInt(spDb, "SELECT count(*) FROM dolt_log");
      nRows = scalarInt(spDb, "SELECT count(*) FROM t");
      sqlite3_extended_result_codes(spDb, 1);
      check("sp veto begin", exec(spDb, "SAVEPOINT sp")==SQLITE_OK);
      if( i==1 || i==2 ){
        check("sp veto write", exec(spDb, "INSERT INTO t VALUES(77,'sp')")==SQLITE_OK);
      }
      sqlite3_commit_hook(spDb, rejectCommit, 0);
      nCommit = 0;
      snprintf(zName, sizeof(zName), "sp veto refuses: %s", azSpOp[i]);
      check(zName, exec(spDb, azSpOp[i])==SQLITE_CONSTRAINT_COMMITHOOK);
      sqlite3_commit_hook(spDb, 0, 0);
      snprintf(zName, sizeof(zName), "sp veto autocommit restored: %s", azSpOp[i]);
      check(zName, sqlite3_get_autocommit(spDb)==1);
      snprintf(zName, sizeof(zName), "sp veto session intact: %s", azSpOp[i]);
      check(zName, scalarInt(spDb, "SELECT active_branch()='main'")==1
          && scalarInt(spDb, "SELECT count(*) FROM dolt_branches WHERE name='sp_veto_branch'")==0
          && scalarInt(spDb, "SELECT count(*) FROM dolt_log")==nLog
          && scalarInt(spDb, "SELECT count(*) FROM t")==nRows);
      check("sp veto peer open", sqlite3_open_v2(zSpPath, &spPeer, SQLITE_OPEN_READONLY, 0)==SQLITE_OK);
      snprintf(zName, sizeof(zName), "sp veto disk intact: %s", azSpOp[i]);
      check(zName, scalarInt(spPeer, "SELECT count(*) FROM dolt_branches WHERE name='sp_veto_branch'")==0
          && scalarInt(spPeer, "SELECT count(*) FROM dolt_log")==nLog
          && scalarInt(spPeer, "SELECT count(*) FROM t")==nRows);
      sqlite3_close(spPeer);
      sqlite3_close(spDb);
      remove(zSpPath);
    }
  }

  sqlite3_commit_hook(db, 0, 0);
  sqlite3_rollback_hook(db, 0, 0);
  sqlite3_close(db);
  remove(zPath);
  printf("vc_commit_hook_test: %d passed, %d failed\n", nPass, nFail);
  return nFail ? 1 : 0;
}
