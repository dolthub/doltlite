#include <unistd.h>
#include <sys/types.h>
#include <sys/wait.h>
#include "sqlite3.h"
#include "doltlite_commit.h"
#include "doltlite_internal.h"
#include "lib/c_test_sql.h"

#ifndef MAX_FAIL_N
# define MAX_FAIL_N 500
#endif

typedef struct OomState {
  long long nCall;
  long long nFailAt;
  int       persistent;
  int       triggered;
} OomState;

static OomState gOom;
static sqlite3_mem_methods gReal;

static void *oomMalloc(int n){
  long long c;
  c = ++gOom.nCall;
  if( gOom.nFailAt>0 && (c==gOom.nFailAt || (gOom.persistent && c>=gOom.nFailAt)) ){
    gOom.triggered = 1;
    return 0;
  }
  return gReal.xMalloc(n);
}

static void oomFree(void *p){
  if( p==0 ) return;
  gReal.xFree(p);
}

static void *oomRealloc(void *p, int n){
  long long c;
  c = ++gOom.nCall;
  if( gOom.nFailAt>0 && (c==gOom.nFailAt || (gOom.persistent && c>=gOom.nFailAt)) ){
    gOom.triggered = 1;
    return 0;
  }
  return gReal.xRealloc(p, n);
}

static int oomSize(void *p){ return gReal.xSize(p); }
static int oomRoundup(int n){ return gReal.xRoundup(n); }
static int oomInit(void *p){ return gReal.xInit ? gReal.xInit(p) : SQLITE_OK; }
static void oomShutdown(void *p){ if(gReal.xShutdown) gReal.xShutdown(p); }

static sqlite3_mem_methods gWrap = {
  oomMalloc, oomFree, oomRealloc, oomSize, oomRoundup, oomInit, oomShutdown, 0
};

static int installOomAllocator(void){
  int rc = sqlite3_config(SQLITE_CONFIG_GETMALLOC, &gReal);
  if( rc!=SQLITE_OK ) return rc;
  rc = sqlite3_config(SQLITE_CONFIG_MALLOC, &gWrap);
  return rc;
}

static void resetOom(long long failAt){
  gOom.nCall = 0;
  gOom.nFailAt = failAt;
  gOom.persistent = 0;
  gOom.triggered = 0;
}

static void resetOomPersistent(long long failAt){
  gOom.nCall = 0;
  gOom.nFailAt = failAt;
  gOom.persistent = 1;
  gOom.triggered = 0;
}

static void disableOom(void){
  resetOom(-1);
}

static int isAcceptableErr(int rc){
  if( rc==SQLITE_OK ) return 1;
  if( rc==SQLITE_NOMEM ) return 1;
  if( rc==SQLITE_IOERR_NOMEM ) return 1;
  if( rc==SQLITE_FULL ) return 1;
  if( rc==SQLITE_BUSY ) return 1;
  if( rc==SQLITE_CONSTRAINT ) return 1;
  if( rc==SQLITE_ERROR ) return 1;
  return 0;
}

static int runQuerySilent(sqlite3 *db, const char *sql){
  sqlite3_stmt *stmt = 0;
  int rc;
  int frc;
  rc = sqlite3_prepare_v2(db, sql, -1, &stmt, 0);
  if( rc!=SQLITE_OK ){
    if( stmt ) sqlite3_finalize(stmt);
    return rc;
  }
  while( (rc = sqlite3_step(stmt))==SQLITE_ROW ){
    int n;
    int i;
    n = sqlite3_column_count(stmt);
    for( i=0; i<n; i++ ){
      (void)sqlite3_column_text(stmt, i);
    }
  }
  frc = sqlite3_finalize(stmt);
  if( rc==SQLITE_DONE ) return frc;
  return rc;
}

static int querySingleInt(sqlite3 *db, const char *sql, int *pValue){
  sqlite3_stmt *stmt = 0;
  int rc;
  int frc;
  rc = sqlite3_prepare_v2(db, sql, -1, &stmt, 0);
  if( rc!=SQLITE_OK ) return rc;
  rc = sqlite3_step(stmt);
  if( rc==SQLITE_ROW ){
    *pValue = sqlite3_column_int(stmt, 0);
    rc = sqlite3_step(stmt)==SQLITE_DONE ? SQLITE_OK : SQLITE_CORRUPT;
  }else if( rc==SQLITE_DONE ){
    rc = SQLITE_CORRUPT;
  }
  frc = sqlite3_finalize(stmt);
  return rc==SQLITE_OK ? frc : rc;
}

static int querySingleText(
  sqlite3 *db,
  const char *sql,
  char *zOut,
  int nOut
){
  sqlite3_stmt *stmt = 0;
  const unsigned char *zValue;
  int rc;
  int frc;
  rc = sqlite3_prepare_v2(db, sql, -1, &stmt, 0);
  if( rc!=SQLITE_OK ) return rc;
  rc = sqlite3_step(stmt);
  if( rc==SQLITE_ROW ){
    zValue = sqlite3_column_text(stmt, 0);
    if( !zValue || sqlite3_column_bytes(stmt, 0)>=nOut ){
      rc = SQLITE_CORRUPT;
    }else{
      memcpy(zOut, zValue, (size_t)sqlite3_column_bytes(stmt, 0)+1);
      rc = sqlite3_step(stmt)==SQLITE_DONE ? SQLITE_OK : SQLITE_CORRUPT;
    }
  }else if( rc==SQLITE_DONE ){
    rc = SQLITE_CORRUPT;
  }
  frc = sqlite3_finalize(stmt);
  return rc==SQLITE_OK ? frc : rc;
}

static int setupBase(sqlite3 *db){
  int rc;
  rc = dlExecSqlQuiet(db,
      "SELECT dolt_config('user.name','oom-author'),"
      "       dolt_config('user.email','oom@example.com')");
  if( rc ) return rc;
  rc = dlExecSqlQuiet(db, "CREATE TABLE t(a INTEGER PRIMARY KEY, b TEXT)");
  if( rc ) return rc;
  rc = dlExecSqlQuiet(db, "INSERT INTO t VALUES(1,'one'),(2,'two'),(3,'three')");
  if( rc ) return rc;
  rc = dlExecSqlQuiet(db, "SELECT dolt_add('-A')");
  if( rc ) return rc;
  rc = dlExecSqlQuiet(db, "SELECT dolt_commit('-m','base')");
  return rc;
}

typedef int (*OpFn)(sqlite3 *db);
typedef int (*OpSetupFn)(sqlite3 *db);

static ProllyHash gSavepointPreRebase;
static ProllyHash gSavepointRebaseOnto;

static int verifyLatestCommitMetadata(sqlite3 *db){
  sqlite3_stmt *stmt = 0;
  const char *zName;
  const char *zEmail;
  const char *zMessage;
  int rc;
  int frc;
  rc = sqlite3_prepare_v2(db,
      "SELECT committer,email,message FROM dolt_log LIMIT 1",
      -1, &stmt, 0);
  if( rc!=SQLITE_OK ) return rc;
  rc = sqlite3_step(stmt);
  if( rc==SQLITE_ROW ){
    zName = (const char*)sqlite3_column_text(stmt, 0);
    zEmail = (const char*)sqlite3_column_text(stmt, 1);
    zMessage = (const char*)sqlite3_column_text(stmt, 2);
    rc = zName && strcmp(zName, "oom-author")==0
      && zEmail && strcmp(zEmail, "oom@example.com")==0
      && zMessage && strcmp(zMessage, "iter")==0
      ? SQLITE_OK : SQLITE_CORRUPT;
  }else if( rc==SQLITE_DONE ){
    rc = SQLITE_CORRUPT;
  }
  frc = sqlite3_finalize(stmt);
  return rc==SQLITE_OK ? frc : rc;
}

static int opCommit(sqlite3 *db){
  int rc;
  rc = dlExecSqlQuiet(db, "INSERT INTO t VALUES(4,'four')");
  if( rc ) return rc;
  rc = dlExecSqlQuiet(db, "SELECT dolt_add('-A')");
  if( rc ) return rc;
  rc = dlExecSqlQuiet(db, "SELECT dolt_commit('-m','iter')");
  if( rc ) return rc;
  return verifyLatestCommitMetadata(db);
}

static int opBranchCreate(sqlite3 *db){
  return dlExecSqlQuiet(db, "SELECT dolt_branch('br_iter')");
}

static int opBranchDelete(sqlite3 *db){
  int rc = dlExecSqlQuiet(db, "SELECT dolt_branch('br_del')");
  if( rc ) return rc;
  return dlExecSqlQuiet(db, "SELECT dolt_branch('-D','br_del')");
}

static int opCheckout(sqlite3 *db){
  int rc = dlExecSqlQuiet(db, "SELECT dolt_branch('br_co')");
  if( rc ) return rc;
  rc = dlExecSqlQuiet(db, "SELECT dolt_checkout('br_co')");
  if( rc ) return rc;
  return dlExecSqlQuiet(db, "SELECT dolt_checkout('main')");
}

static int opLogScan(sqlite3 *db){
  return runQuerySilent(db,
    "SELECT commit_hash, message, committer FROM dolt_log LIMIT 32");
}

static int opMerge(sqlite3 *db){
  int rc;
  rc = dlExecSqlQuiet(db, "SELECT dolt_branch('br_merge')");
  if( rc ) return rc;
  rc = dlExecSqlQuiet(db, "SELECT dolt_checkout('br_merge')");
  if( rc ) return rc;
  rc = dlExecSqlQuiet(db, "INSERT INTO t VALUES(99,'merge-branch')");
  if( rc ) return rc;
  rc = dlExecSqlQuiet(db, "SELECT dolt_add('-A')");
  if( rc ) return rc;
  rc = dlExecSqlQuiet(db, "SELECT dolt_commit('-m','for-merge')");
  if( rc ) return rc;
  rc = dlExecSqlQuiet(db, "SELECT dolt_checkout('main')");
  if( rc ) return rc;
  return dlExecSqlQuiet(db, "SELECT dolt_merge('br_merge')");
}

/* Three-way merge: both sides insert so pass1/pass2 and row merge run. */
static int setupThreeWayMerge(sqlite3 *db){
  int rc;
  rc = dlExecSqlQuiet(db, "SELECT dolt_branch('feat')");
  if( rc ) return rc;
  rc = dlExecSqlQuiet(db, "SELECT dolt_checkout('feat')");
  if( rc ) return rc;
  rc = dlExecSqlQuiet(db, "INSERT INTO t VALUES(20,'feat')");
  if( rc ) return rc;
  rc = dlExecSqlQuiet(db, "SELECT dolt_add('-A')");
  if( rc ) return rc;
  rc = dlExecSqlQuiet(db, "SELECT dolt_commit('-m','feat-side')");
  if( rc ) return rc;
  rc = dlExecSqlQuiet(db, "SELECT dolt_checkout('main')");
  if( rc ) return rc;
  rc = dlExecSqlQuiet(db, "INSERT INTO t VALUES(10,'main')");
  if( rc ) return rc;
  rc = dlExecSqlQuiet(db, "SELECT dolt_add('-A')");
  if( rc ) return rc;
  return dlExecSqlQuiet(db, "SELECT dolt_commit('-m','main-side')");
}

static int opThreeWayMerge(sqlite3 *db){
  return dlExecSqlQuiet(db, "SELECT dolt_merge('feat')");
}

static int setupLinearRebase(sqlite3 *db){
  int rc;
  rc = dlExecSqlQuiet(db, "SELECT dolt_checkout('-b','feat')");
  if( rc ) return rc;
  rc = dlExecSqlQuiet(db, "INSERT INTO t VALUES(4,'feat-one')");
  if( rc ) return rc;
  rc = dlExecSqlQuiet(db, "SELECT dolt_add('-A')");
  if( rc ) return rc;
  rc = dlExecSqlQuiet(db, "SELECT dolt_commit('-m','feat-one')");
  if( rc ) return rc;
  rc = dlExecSqlQuiet(db, "INSERT INTO t VALUES(6,'feat-two')");
  if( rc ) return rc;
  rc = dlExecSqlQuiet(db, "SELECT dolt_add('-A')");
  if( rc ) return rc;
  rc = dlExecSqlQuiet(db, "SELECT dolt_commit('-m','feat-two')");
  if( rc ) return rc;
  rc = dlExecSqlQuiet(db, "SELECT dolt_checkout('main')");
  if( rc ) return rc;
  rc = dlExecSqlQuiet(db, "INSERT INTO t VALUES(5,'main')");
  if( rc ) return rc;
  rc = dlExecSqlQuiet(db, "SELECT dolt_add('-A')");
  if( rc ) return rc;
  rc = dlExecSqlQuiet(db, "SELECT dolt_commit('-m','main')");
  if( rc ) return rc;
  return dlExecSqlQuiet(db, "SELECT dolt_checkout('feat')");
}

static int opLinearRebase(sqlite3 *db){
  return dlExecSqlQuiet(db, "SELECT dolt_rebase('main')");
}

static int setupCherryPick(sqlite3 *db){
  int rc;
  rc = dlExecSqlQuiet(db, "SELECT dolt_checkout('-b','feat')");
  if( rc ) return rc;
  rc = dlExecSqlQuiet(db, "INSERT INTO t VALUES(4,'picked')");
  if( rc ) return rc;
  rc = dlExecSqlQuiet(db, "SELECT dolt_add('-A')");
  if( rc ) return rc;
  rc = dlExecSqlQuiet(db, "SELECT dolt_commit('-m','pick-one')");
  if( rc ) return rc;
  return dlExecSqlQuiet(db, "SELECT dolt_checkout('main')");
}

static int opCherryPick(sqlite3 *db){
  return dlExecSqlQuiet(db, "SELECT dolt_cherry_pick('feat')");
}

static int opDiffTable(sqlite3 *db){
  int rc = dlExecSqlQuiet(db, "INSERT INTO t VALUES(50,'diffed')");
  if( rc ) return rc;
  return runQuerySilent(db,
    "SELECT to_a, to_b, diff_type FROM dolt_diff_t LIMIT 16");
}

static int setupGc(sqlite3 *db){
  int rc;
  rc = dlExecSqlQuiet(db, "SELECT dolt_checkout('-b','tmp_gc')");
  if( rc ) return rc;
  rc = dlExecSqlQuiet(db, "INSERT INTO t VALUES(90,'garbage')");
  if( rc ) return rc;
  rc = dlExecSqlQuiet(db, "SELECT dolt_add('-A')");
  if( rc ) return rc;
  rc = dlExecSqlQuiet(db, "SELECT dolt_commit('-m','trash')");
  if( rc ) return rc;
  rc = dlExecSqlQuiet(db, "SELECT dolt_checkout('main')");
  if( rc ) return rc;
  return dlExecSqlQuiet(db, "SELECT dolt_branch('-D','tmp_gc')");
}

static int opGc(sqlite3 *db){
  return dlExecSqlQuiet(db, "SELECT dolt_gc()");
}

static int setupPatch(sqlite3 *db){
  int rc;
  rc = dlExecSqlQuiet(db, "INSERT INTO t VALUES(4,'four')");
  if( rc ) return rc;
  rc = dlExecSqlQuiet(db, "SELECT dolt_add('-A')");
  if( rc ) return rc;
  return dlExecSqlQuiet(db, "SELECT dolt_commit('-m','iter')");
}

static int opPatch(sqlite3 *db){
  return runQuerySilent(db,
    "SELECT statement_order, diff_type, table_name, statement "
    "FROM dolt_patch('HEAD~1','HEAD') ORDER BY statement_order");
}

static int setupRevert(sqlite3 *db){
  int rc;
  rc = dlExecSqlQuiet(db, "INSERT INTO t VALUES(4,'reverted')");
  if( rc ) return rc;
  rc = dlExecSqlQuiet(db, "SELECT dolt_add('-A')");
  if( rc ) return rc;
  return dlExecSqlQuiet(db, "SELECT dolt_commit('-m','to-revert')");
}

static int opRevert(sqlite3 *db){
  return dlExecSqlQuiet(db, "SELECT dolt_revert('HEAD')");
}

static int setupSavepointState(sqlite3 *db){
  int rc;
  rc = doltliteGetHeadCatalogHash(db, &gSavepointPreRebase);
  if( rc!=SQLITE_OK ) return rc;
  doltliteGetSessionHead(db, &gSavepointRebaseOnto);
  return doltliteSetSessionRebaseState(db, 1, &gSavepointPreRebase,
                                       &gSavepointRebaseOnto, "main", "main");
}

static int opSavepointState(sqlite3 *db){
  ProllyHash stagedBefore;
  ProllyHash stagedAfter;
  ProllyHash preRebase;
  ProllyHash rebaseOnto;
  const char *zOrig = 0;
  const char *zReturn = 0;
  u8 isRebasing = 0;
  int stateRestored;
  int rc;

  doltliteGetSessionStaged(db, &stagedBefore);
  rc = dlExecSqlQuiet(db, "INSERT INTO t VALUES(4,'four')");
  if( rc ) return rc;
  rc = dlExecSqlQuiet(db, "BEGIN IMMEDIATE; SAVEPOINT state_sp");
  if( rc ) return rc;
  rc = dlExecSqlQuiet(db, "SELECT dolt_add('-A')");
  if( rc ) return rc;
  rc = dlExecSqlQuiet(db, "ROLLBACK TO state_sp");
  if( rc ) return rc;

  doltliteGetSessionStaged(db, &stagedAfter);
  doltliteGetSessionRebaseState(db, &isRebasing, &preRebase, &rebaseOnto,
                               &zOrig, &zReturn);
  stateRestored =
      memcmp(&stagedAfter, &stagedBefore, sizeof(stagedAfter))==0
   && isRebasing
   && memcmp(&preRebase, &gSavepointPreRebase, sizeof(preRebase))==0
   && memcmp(&rebaseOnto, &gSavepointRebaseOnto, sizeof(rebaseOnto))==0
   && zOrig && strcmp(zOrig, "main")==0
   && zReturn && strcmp(zReturn, "main")==0;
  (void)dlExecSqlQuiet(db, "ROLLBACK");
  return stateRestored ? SQLITE_OK : SQLITE_CORRUPT;
}

static int opRebaseStateSet(sqlite3 *db){
  ProllyHash newPreRebase;
  ProllyHash newRebaseOnto;
  ProllyHash actualPreRebase;
  ProllyHash actualRebaseOnto;
  const char *zOrig = 0;
  const char *zReturn = 0;
  u8 isRebasing = 0;
  int rc;
  int stateValid;

  memset(&newPreRebase, 0x91, sizeof(newPreRebase));
  memset(&newRebaseOnto, 0x92, sizeof(newRebaseOnto));
  rc = doltliteSetSessionRebaseState(db, 1, &newPreRebase, &newRebaseOnto,
                                     "new-orig", "new-return");
  doltliteGetSessionRebaseState(db, &isRebasing, &actualPreRebase,
                               &actualRebaseOnto, &zOrig, &zReturn);
  if( rc==SQLITE_OK ){
    stateValid = isRebasing
      && memcmp(&actualPreRebase, &newPreRebase, sizeof(newPreRebase))==0
      && memcmp(&actualRebaseOnto, &newRebaseOnto, sizeof(newRebaseOnto))==0
      && zOrig && strcmp(zOrig, "new-orig")==0
      && zReturn && strcmp(zReturn, "new-return")==0;
  }else{
    stateValid = isRebasing
      && memcmp(&actualPreRebase, &gSavepointPreRebase,
                sizeof(gSavepointPreRebase))==0
      && memcmp(&actualRebaseOnto, &gSavepointRebaseOnto,
                sizeof(gSavepointRebaseOnto))==0
      && zOrig && strcmp(zOrig, "main")==0
      && zReturn && strcmp(zReturn, "main")==0;
  }
  return stateValid ? rc : SQLITE_CORRUPT;
}

static int opJsonDiff(sqlite3 *db){
  int rc = runQuerySilent(db,
      "SELECT diff_type, path, from_value, to_value "
      "FROM dolt_json_diff("
      "  '{\"z\":1,\"b\":{\"x\":1,\"y\":[1,2,\"a\\nb\"]},\"a\":1,\"long\":\"' || replace(hex(zeroblob(150)),'00','a') || '\"}',"
      "  '{\"a\":1,\"b\":{\"x\":1,\"y\":[1,9,\"c\\td\"],\"k\":true},\"d\":null,\"long\":\"' || replace(hex(zeroblob(150)),'00','b') || '\"}'"
      ")");
  if( rc!=SQLITE_OK ) return rc;
  return runQuerySilent(db,
      "SELECT diff_type, path, from_value, to_value "
      "FROM dolt_json_diff("
      "  jsonb('{\"a\":1,\"b\":{\"x\":1}}'),"
      "  jsonb('{\"a\":2,\"b\":{\"x\":1},\"c\":[1,2]}')"
      ")");
}

static int setupJsonMerge(sqlite3 *db){
  int rc;
  rc = dlExecSqlQuiet(db,
      "CREATE TABLE tj(id INTEGER PRIMARY KEY, j JSON, jb JSONB);"
      "INSERT INTO tj VALUES(1,'{\"a\":1,\"b\":2,\"n\":{\"x\":1,\"y\":2}}',"
      "  jsonb('{\"a\":1,\"b\":2}'));"
      "SELECT dolt_commit('-Am','jbase');"
      "SELECT dolt_checkout('-b','jfeat');"
      "UPDATE tj SET j='{\"a\":1,\"b\":20,\"n\":{\"x\":1,\"y\":20,\"z\":3}}',"
      "  jb=jsonb('{\"a\":1,\"b\":20,\"c\":3}') WHERE id=1;"
      "SELECT dolt_commit('-am','jfeat');"
      "SELECT dolt_checkout('main');"
      "UPDATE tj SET j='{\"a\":10,\"b\":2,\"n\":{\"x\":10,\"y\":2}}',"
      "  jb=jsonb('{\"a\":10,\"b\":2}') WHERE id=1;"
      "SELECT dolt_commit('-am','jmain');");
  return rc;
}

static int opJsonMerge(sqlite3 *db){
  return dlExecSqlQuiet(db, "SELECT dolt_merge('jfeat')");
}

typedef struct OpEntry {
  const char *name;
  OpFn fn;
  OpSetupFn setup;
  const char *zOptionalBranch;
  int iOptionalRow;
  const char *zOptionalValue;
  int iOptionalRow2;
  const char *zOptionalValue2;
  const char *zOptionalHeadMessage;
  const char *zOptionalHeadMessage2;
  int allowRebaseState;
  const char *zActiveBranch;
  const char *zStateInvariantSql;
  int iOptionalRow3;
  const char *zOptionalValue3;
  const char *zOptionalHeadMessagePrefix;
} OpEntry;

static OpEntry kOps[] = {
  { "dolt_commit",         opCommit, 0,
    0, 4, "four", 0, 0, "iter", 0, 0, 0, 0, 0, 0, 0 },
  { "dolt_branch_create",  opBranchCreate, 0,
    "br_iter", 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0 },
  { "dolt_branch_delete",  opBranchDelete, 0,
    "br_del", 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0 },
  { "dolt_checkout",       opCheckout, 0,
    "br_co", 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0 },
  { "dolt_log_scan",       opLogScan, 0,
    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0 },
  { "dolt_merge",          opMerge, 0,
    "br_merge", 99, "merge-branch", 0, 0, "for-merge", 0, 0, 0, 0, 0, 0, 0 },
  { "dolt_three_way_merge", opThreeWayMerge, setupThreeWayMerge,
    "feat", 10, "main", 20, "feat",
    "Merge branch 'feat' into main", "main-side", 0, 0, 0, 0, 0, 0 },
  { "dolt_rebase_linear",   opLinearRebase, setupLinearRebase,
    "feat", 4, "feat-one", 5, "main", "feat-two", 0, 0, "feat",
    "SELECT "
      "EXISTS(SELECT 1 FROM t WHERE a=4 AND b='feat-one') AND "
      "EXISTS(SELECT 1 FROM t WHERE a=6 AND b='feat-two') AND "
      "((EXISTS(SELECT 1 FROM t WHERE a=5 AND b='main')) OR "
       "(NOT EXISTS(SELECT 1 FROM t WHERE a=5))) AND "
      "NOT EXISTS(SELECT 1 FROM dolt_status)", 6, "feat-two", 0 },
  { "dolt_cherry_pick",     opCherryPick, setupCherryPick,
    "feat", 4, "picked", 0, 0, "pick-one", 0, 0, 0,
    "SELECT ("
      "(message='base' AND NOT EXISTS(SELECT 1 FROM t WHERE a=4)) OR "
      "(message='pick-one' AND EXISTS("
        "SELECT 1 FROM t WHERE a=4 AND b='picked'))"
      ") AND NOT EXISTS(SELECT 1 FROM dolt_status) "
    "FROM dolt_log LIMIT 1", 0, 0, 0 },
  { "dolt_diff_table",     opDiffTable, 0,
    0, 50, "diffed", 0, 0, 0, 0, 0, 0, 0, 0, 0, 0 },
  { "dolt_gc",             opGc, setupGc,
    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0 },
  { "dolt_patch",          opPatch, setupPatch,
    0, 4, "four", 0, 0, "iter", 0, 0, 0, 0, 0, 0, 0 },
  { "dolt_revert",         opRevert, setupRevert,
    0, 4, "reverted", 0, 0, "to-revert", 0, 0, 0,
    "SELECT ("
      "(message='to-revert' AND EXISTS("
        "SELECT 1 FROM t WHERE a=4 AND b='reverted')) OR "
      "(message LIKE 'Revert \"to-revert\"%' AND "
        "NOT EXISTS(SELECT 1 FROM t WHERE a=4))"
      ") AND NOT EXISTS(SELECT 1 FROM dolt_status) "
    "FROM dolt_log LIMIT 1", 0, 0, "Revert \"to-revert\"" },
  { "savepoint_vc_state",  opSavepointState, setupSavepointState,
    0, 4, "four", 0, 0, 0, 0, 1, 0, 0, 0, 0, 0 },
  { "rebase_state_set",    opRebaseStateSet, setupSavepointState,
    0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0 },
  { "dolt_json_diff",      opJsonDiff, 0,
    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0 },
  { "dolt_json_merge",     opJsonMerge, setupJsonMerge,
    "jfeat", 0, 0, 0, 0, "Merge branch 'jfeat' into main", "jmain", 0, 0, 0, 0, 0, 0 },
};
#define N_OPS (int)(sizeof(kOps)/sizeof(kOps[0]))

static const char *kDbBase = DOLTLITE_TEST_TMPDIR "/test_oom_dolt.db";

#define CHILD_OK 0
#define CHILD_ERR_OK 1
#define CHILD_BUG 2
#define CHILD_SWEPT 3

static int verifyCatalogHash(sqlite3 *db, const ProllyHash *pHash){
  struct TableEntry *aTables = 0;
  int nTables = 0;
  int rc;
  if( prollyHashIsEmpty(pHash) ) return SQLITE_CORRUPT;
  rc = doltliteLoadCatalog(db, pHash, &aTables, &nTables, 0);
  if( rc==SQLITE_OK && nTables<1 ) rc = SQLITE_CORRUPT;
  doltliteFreeCatalog(aTables, nTables);
  return rc;
}

static int verifyCommitHash(sqlite3 *db, const ProllyHash *pHash){
  DoltliteCommit c;
  int rc;
  if( prollyHashIsEmpty(pHash) ) return SQLITE_CORRUPT;
  memset(&c, 0, sizeof(c));
  rc = doltliteLoadCommit(db, pHash, &c);
  if( rc==SQLITE_OK ){
    if( !c.zName || !c.zName[0]
     || !c.zEmail || !c.zEmail[0]
     || !c.zMessage || !c.zMessage[0] ){
      rc = SQLITE_CORRUPT;
    }else{
      rc = verifyCatalogHash(db, &c.catalogHash);
    }
  }
  doltliteCommitClear(&c);
  return rc;
}

static int verifyReopenedState(
  sqlite3 *db,
  const OpEntry *op,
  const char **pzInvariant
){
  ProllyHash head;
  ProllyHash staged;
  ProllyHash mergeCommit;
  ProllyHash conflictsCatalog;
  ProllyHash preRebaseCatalog;
  ProllyHash rebaseOnto;
  const char *zOrig = 0;
  const char *zReturn = 0;
  sqlite3_stmt *stmt = 0;
  char zText[128];
  char *zSql = 0;
  u8 isMerging = 0;
  u8 isRebasing = 0;
  int n;
  int rc;
  int frc;

#define VERIFY_INVARIANT(label, expression) \
  do{ \
    rc = (expression); \
    if( rc!=SQLITE_OK ){ \
      *pzInvariant = (label); \
      goto verify_done; \
    } \
  }while(0)

  if( !sqlite3_get_autocommit(db) ){
    *pzInvariant = "reopen autocommit";
    return SQLITE_CORRUPT;
  }

  VERIFY_INVARIANT("integrity_check",
      querySingleText(db, "PRAGMA integrity_check", zText, sizeof(zText)));
  if( strcmp(zText, "ok")!=0 ){
    *pzInvariant = "integrity_check result";
    return SQLITE_CORRUPT;
  }

  if( op->zActiveBranch ){
    zSql = sqlite3_mprintf("SELECT dolt_checkout(%Q)", op->zActiveBranch);
    if( !zSql ){
      *pzInvariant = "verify branch SQL allocation";
      return SQLITE_NOMEM;
    }
    rc = dlExecSqlQuiet(db, zSql);
    sqlite3_free(zSql);
    zSql = 0;
    if( rc!=SQLITE_OK ){
      *pzInvariant = "verify branch checkout";
      return rc;
    }
  }

  VERIFY_INVARIANT("active branch",
      querySingleText(db, "SELECT active_branch()", zText, sizeof(zText)));
  if( strcmp(zText, op->zActiveBranch ? op->zActiveBranch : "main")!=0 ){
    *pzInvariant = "active branch";
    return SQLITE_CORRUPT;
  }

  zSql = sqlite3_mprintf(
      "SELECT count(*) FROM dolt_branches "
      "WHERE name NOT IN ('main',%Q) "
      "OR name IS NULL OR name='' OR length(hash)!=40 "
      "OR latest_committer IS NULL OR latest_committer='' "
      "OR latest_committer_email IS NULL OR latest_committer_email='' "
      "OR latest_commit_message IS NULL OR latest_commit_message=''",
      op->zOptionalBranch ? op->zOptionalBranch : "main");
  if( !zSql ){
    *pzInvariant = "branch invariant SQL allocation";
    return SQLITE_NOMEM;
  }
  rc = querySingleInt(db, zSql, &n);
  sqlite3_free(zSql);
  zSql = 0;
  if( rc!=SQLITE_OK || n!=0 ){
    *pzInvariant = "branch refs and metadata";
    return rc==SQLITE_OK ? SQLITE_CORRUPT : rc;
  }
  VERIFY_INVARIANT("main branch count",
      querySingleInt(db,
        "SELECT count(*) FROM dolt_branches WHERE name='main'", &n));
  if( n!=1 ){
    *pzInvariant = "exactly one main branch";
    return SQLITE_CORRUPT;
  }
  zSql = sqlite3_mprintf(
      "SELECT count(*) FROM dolt_branches "
      "WHERE name=%Q AND hash=dolt_hashof('HEAD')",
      op->zActiveBranch ? op->zActiveBranch : "main");
  if( !zSql ){
    *pzInvariant = "HEAD/branch SQL allocation";
    return SQLITE_NOMEM;
  }
  rc = querySingleInt(db, zSql, &n);
  sqlite3_free(zSql);
  zSql = 0;
  if( rc!=SQLITE_OK ){
    *pzInvariant = "HEAD/branch equality query";
    return rc;
  }
  if( n!=1 ){
    *pzInvariant = "HEAD equals active branch";
    return SQLITE_CORRUPT;
  }

  doltliteGetSessionHead(db, &head);
  VERIFY_INVARIANT("HEAD commit graph", verifyCommitHash(db, &head));
  doltliteGetSessionStaged(db, &staged);
  VERIFY_INVARIANT("staged catalog", verifyCatalogHash(db, &staged));

  VERIFY_INVARIANT("log metadata scan",
      querySingleInt(db,
        "SELECT count(*) FROM dolt_log "
        "WHERE length(commit_hash)!=40 "
        "OR committer IS NULL OR committer='' "
        "OR message IS NULL OR message='' "
        "OR (message NOT LIKE 'Initialize data repository%' "
        "    AND (email IS NULL OR email=''))", &n));
  if( n!=0 ){
    *pzInvariant = "complete log metadata";
    return SQLITE_CORRUPT;
  }
  VERIFY_INVARIANT("log head message",
      querySingleText(db,
        "SELECT message FROM dolt_log LIMIT 1", zText, sizeof(zText)));
  if( strcmp(zText, "base")!=0
   && (!op->zOptionalHeadMessage
       || strcmp(zText, op->zOptionalHeadMessage)!=0)
   && (!op->zOptionalHeadMessage2
       || strcmp(zText, op->zOptionalHeadMessage2)!=0)
   && (!op->zOptionalHeadMessagePrefix
       || strncmp(zText, op->zOptionalHeadMessagePrefix,
                  strlen(op->zOptionalHeadMessagePrefix))!=0) ){
    *pzInvariant = "allowed HEAD message";
    return SQLITE_CORRUPT;
  }

  VERIFY_INVARIANT("base working rows",
      querySingleInt(db,
        "SELECT count(*) FROM t WHERE "
        "(a=1 AND b='one') OR "
        "(a=2 AND b='two') OR "
        "(a=3 AND b='three')", &n));
  if( n!=3 ){
    *pzInvariant = "base working rows preserved";
    return SQLITE_CORRUPT;
  }
  if( op->iOptionalRow>0 && op->iOptionalRow2>0 && op->iOptionalRow3>0 ){
    zSql = sqlite3_mprintf(
        "SELECT count(*) FROM t WHERE NOT ("
        "(a=1 AND b='one') OR "
        "(a=2 AND b='two') OR "
        "(a=3 AND b='three') OR "
        "(a=%d AND b=%Q) OR "
        "(a=%d AND b=%Q) OR "
        "(a=%d AND b=%Q))",
        op->iOptionalRow, op->zOptionalValue,
        op->iOptionalRow2, op->zOptionalValue2,
        op->iOptionalRow3, op->zOptionalValue3);
  }else if( op->iOptionalRow>0 && op->iOptionalRow2>0 ){
    zSql = sqlite3_mprintf(
        "SELECT count(*) FROM t WHERE NOT ("
        "(a=1 AND b='one') OR "
        "(a=2 AND b='two') OR "
        "(a=3 AND b='three') OR "
        "(a=%d AND b=%Q) OR "
        "(a=%d AND b=%Q))",
        op->iOptionalRow, op->zOptionalValue,
        op->iOptionalRow2, op->zOptionalValue2);
  }else if( op->iOptionalRow>0 ){
    zSql = sqlite3_mprintf(
        "SELECT count(*) FROM t WHERE NOT ("
        "(a=1 AND b='one') OR "
        "(a=2 AND b='two') OR "
        "(a=3 AND b='three') OR "
        "(a=%d AND b=%Q))",
        op->iOptionalRow, op->zOptionalValue);
  }else{
    zSql = sqlite3_mprintf(
        "SELECT count(*) FROM t WHERE NOT ("
        "(a=1 AND b='one') OR "
        "(a=2 AND b='two') OR "
        "(a=3 AND b='three'))");
  }
  if( !zSql ){
    *pzInvariant = "row invariant SQL allocation";
    return SQLITE_NOMEM;
  }
  rc = querySingleInt(db, zSql, &n);
  sqlite3_free(zSql);
  zSql = 0;
  if( rc!=SQLITE_OK || n!=0 ){
    *pzInvariant = "only complete working rows";
    return rc==SQLITE_OK ? SQLITE_CORRUPT : rc;
  }

  if( op->zStateInvariantSql ){
    VERIFY_INVARIANT("complete operation state",
        querySingleInt(db, op->zStateInvariantSql, &n));
    if( n!=1 ){
      *pzInvariant = "complete operation state";
      return SQLITE_CORRUPT;
    }
  }

  rc = sqlite3_prepare_v2(db,
      "SELECT table_name,staged,status FROM dolt_status", -1, &stmt, 0);
  if( rc!=SQLITE_OK ){
    *pzInvariant = "status prepare";
    goto verify_done;
  }
  n = 0;
  while( (rc = sqlite3_step(stmt))==SQLITE_ROW ){
    const char *zTable = (const char*)sqlite3_column_text(stmt, 0);
    const char *zStatus = (const char*)sqlite3_column_text(stmt, 2);
    int stagedValue = sqlite3_column_int(stmt, 1);
    if( !zTable || strcmp(zTable, "t")!=0
     || (stagedValue!=0 && stagedValue!=1)
     || !zStatus || strcmp(zStatus, "modified")!=0 ){
      rc = SQLITE_CORRUPT;
      break;
    }
    n++;
    if( n>2 ){
      rc = SQLITE_CORRUPT;
      break;
    }
  }
  if( rc==SQLITE_DONE ) rc = SQLITE_OK;
  frc = sqlite3_finalize(stmt);
  stmt = 0;
  if( rc==SQLITE_OK ) rc = frc;
  if( rc!=SQLITE_OK ){
    *pzInvariant = "coherent staged/working status";
    goto verify_done;
  }

  VERIFY_INVARIANT("conflict rows",
      querySingleInt(db, "SELECT count(*) FROM dolt_conflicts", &n));
  if( n!=0 ){
    *pzInvariant = "no merge conflict rows";
    return SQLITE_CORRUPT;
  }
  VERIFY_INVARIANT("constraint violation rows",
      querySingleInt(db,
        "SELECT count(*) FROM dolt_constraint_violations", &n));
  if( n!=0 ){
    *pzInvariant = "no constraint violation rows";
    return SQLITE_CORRUPT;
  }

  doltliteGetSessionMergeState(db, &isMerging,
                               &mergeCommit, &conflictsCatalog);
  if( isMerging ){
    *pzInvariant = "no merge state after fast-forward/error";
    return SQLITE_CORRUPT;
  }
  doltliteGetSessionRebaseState(db, &isRebasing,
      &preRebaseCatalog, &rebaseOnto, &zOrig, &zReturn);
  if( isRebasing ){
    if( !op->allowRebaseState || !zOrig || !zOrig[0]
     || !zReturn || !zReturn[0] ){
      *pzInvariant = "coherent rebase strings";
      return SQLITE_CORRUPT;
    }
    VERIFY_INVARIANT("pre-rebase catalog",
        verifyCatalogHash(db, &preRebaseCatalog));
    VERIFY_INVARIANT("rebase-onto commit",
        verifyCommitHash(db, &rebaseOnto));
  }

  rc = SQLITE_OK;
verify_done:
  sqlite3_finalize(stmt);
  sqlite3_free(zSql);
  return rc;
#undef VERIFY_INVARIANT
}

static int childRunOp(OpEntry *op, long long failAt){
  sqlite3 *db = 0;
  sqlite3 *verifyDb = 0;
  const char *zInvariant = 0;
  int rc;
  int orc;
  int crc;
  int vrc;
  long long triggered;
  long long ncall;
  dlTestRemoveDb(kDbBase);
  disableOom();
  rc = sqlite3_open(kDbBase, &db);
  if( rc!=SQLITE_OK ){
    if( db ) sqlite3_close(db);
    dlTestRemoveDb(kDbBase);
    return CHILD_BUG;
  }
  rc = setupBase(db);
  if( rc!=SQLITE_OK ){
    sqlite3_close(db);
    dlTestRemoveDb(kDbBase);
    return CHILD_BUG;
  }
  if( op->setup ){
    rc = op->setup(db);
    if( rc!=SQLITE_OK ){
      sqlite3_close(db);
      dlTestRemoveDb(kDbBase);
      return CHILD_BUG;
    }
  }
  resetOom(failAt);
  orc = op->fn(db);
  triggered = gOom.triggered;
  ncall = gOom.nCall;
  disableOom();
  crc = sqlite3_close(db);
  if( !isAcceptableErr(orc) ){
    fprintf(stderr, "  BUG[%s,N=%lld]: op rc=%d (not acceptable). triggered=%lld nCall=%lld closeRc=%d\n",
            op->name, failAt, orc, triggered, ncall, crc);
    dlTestRemoveDb(kDbBase);
    return CHILD_BUG;
  }
  if( !triggered && orc!=SQLITE_OK ){
    fprintf(stderr, "  BUG[%s,N=%lld]: op rc=%d without injected OOM. nCall=%lld closeRc=%d\n",
            op->name, failAt, orc, ncall, crc);
    dlTestRemoveDb(kDbBase);
    return CHILD_BUG;
  }
  if( crc!=SQLITE_OK ){
    fprintf(stderr, "  BUG[%s,N=%lld]: close rc=%d after op rc=%d\n",
            op->name, failAt, crc, orc);
    dlTestRemoveDb(kDbBase);
    return CHILD_BUG;
  }
  rc = sqlite3_open(kDbBase, &verifyDb);
  if( rc!=SQLITE_OK ){
    fprintf(stderr, "  BUG[%s,N=%lld]: reopen rc=%d after op rc=%d\n",
            op->name, failAt, rc, orc);
    if( verifyDb ) sqlite3_close(verifyDb);
    dlTestRemoveDb(kDbBase);
    return CHILD_BUG;
  }
  vrc = verifyReopenedState(verifyDb, op, &zInvariant);
  if( vrc!=SQLITE_OK ){
    char zHeadMessage[128] = "";
    int nRow4 = -1;
    int nRow5 = -1;
    int nRow6 = -1;
    int nStatus = -1;
    (void)querySingleText(verifyDb,
        "SELECT message FROM dolt_log LIMIT 1",
        zHeadMessage, sizeof(zHeadMessage));
    (void)querySingleInt(verifyDb,
        "SELECT count(*) FROM t WHERE a=4", &nRow4);
    (void)querySingleInt(verifyDb,
        "SELECT count(*) FROM t WHERE a=5", &nRow5);
    (void)querySingleInt(verifyDb,
        "SELECT count(*) FROM t WHERE a=6", &nRow6);
    (void)querySingleInt(verifyDb,
        "SELECT count(*) FROM dolt_status", &nStatus);
    fprintf(stderr,
        "  BUG[%s,N=%lld]: reopen invariant \"%s\" rc=%d "
        "after op rc=%d triggered=%lld nCall=%lld "
        "head=%s rows=%d/%d/%d status=%d\n",
        op->name, failAt, zInvariant ? zInvariant : "unknown",
        vrc, orc, triggered, ncall, zHeadMessage,
        nRow4, nRow5, nRow6, nStatus);
    sqlite3_close(verifyDb);
    dlTestRemoveDb(kDbBase);
    return CHILD_BUG;
  }
  crc = sqlite3_close(verifyDb);
  dlTestRemoveDb(kDbBase);
  if( crc!=SQLITE_OK ){
    fprintf(stderr,
        "  BUG[%s,N=%lld]: verification close rc=%d after op rc=%d\n",
        op->name, failAt, crc, orc);
    return CHILD_BUG;
  }
  if( orc!=SQLITE_OK && triggered ){
    return CHILD_ERR_OK;
  }
  return CHILD_OK;
}

static int sweepOp(OpEntry *op){
  int opBugs = 0;
  int nOk = 0;
  int nErrOk = 0;
  long long nMax = MAX_FAIL_N;
  long long nStart = 1;
  long long n;
  const char *zFailAt = getenv("OOM_DOLT_FAIL_AT");
  pid_t pid;
  pid_t r;
  int status;
  fflush(stdout);
  fflush(stderr);
  if( zFailAt && zFailAt[0] ){
    nStart = strtoll(zFailAt, 0, 10);
    nMax = nStart;
  }
  for( n=nStart; n<=nMax; n++ ){
    pid = fork();
    if( pid<0 ){
      fprintf(stderr, "  fork failed at N=%lld\n", n);
      return 1;
    }
    if( pid==0 ){
      int rc = childRunOp(op, n);
      fflush(stdout);
      fflush(stderr);
      _exit(rc);
    }
    status = 0;
    r = waitpid(pid, &status, 0);
    if( r<0 ){
      fprintf(stderr, "  waitpid failed at N=%lld\n", n);
      return 1;
    }
    if( WIFSIGNALED(status) ){
      int sig = WTERMSIG(status);
      fprintf(stderr, "  BUG[%s,N=%lld]: child killed by signal %d\n",
              op->name, n, sig);
      opBugs++;
    }else if( WIFEXITED(status) ){
      int ec = WEXITSTATUS(status);
      if( ec==CHILD_BUG ){
        opBugs++;
      }else if( ec==CHILD_ERR_OK ){
        nErrOk++;
      }else{
        nOk++;
      }
    }
  }
  printf("  [%s] swept N=%lld..%lld, ok=%d, errOk=%d, bugs=%d\n",
         op->name, nStart, n-1, nOk, nErrOk, opBugs);
  fflush(stdout);
  return opBugs;
}

/* Failed merge-commit must restore this connection; retry would record a single-parent commit. Residue is in-session, not on reopen. */
static int childMergeRestoreCase(long long failAt){
  sqlite3 *db = 0;
  char zText[128];
  int orc;
  int rc;
  int n;
  int triggered;
  int bug = 0;

  dlTestRemoveDb(kDbBase);
  disableOom();
  if( sqlite3_open(kDbBase, &db)!=SQLITE_OK
   || setupBase(db)!=SQLITE_OK
   || setupThreeWayMerge(db)!=SQLITE_OK ){
    if( db ) sqlite3_close(db);
    dlTestRemoveDb(kDbBase);
    return CHILD_BUG;
  }

  /* failAt<=0 counts allocations so the parent can sweep the tail. */
  if( failAt<=0 ){
    char zPath[512];
    FILE *f;
    resetOom(0);
    orc = dlExecSqlQuiet(db, "SELECT dolt_merge('feat')");
    n = (int)gOom.nCall;
    disableOom();
    sqlite3_close(db);
    dlTestRemoveDb(kDbBase);
    if( orc!=SQLITE_OK ) return CHILD_BUG;
    snprintf(zPath, sizeof(zPath), "%s.ncall", kDbBase);
    f = fopen(zPath, "w");
    if( !f ) return CHILD_BUG;
    fprintf(f, "%d\n", n);
    fclose(f);
    return CHILD_OK;
  }

  resetOom(failAt);
  orc = dlExecSqlQuiet(db, "SELECT dolt_merge('feat')");
  triggered = gOom.triggered;
  disableOom();

  if( !triggered ){
    sqlite3_close(db);
    dlTestRemoveDb(kDbBase);
    if( orc!=SQLITE_OK ){
      fprintf(stderr,
          "  BUG[merge_restore,N=%lld]: merge rc=%d without injected OOM\n",
          failAt, orc);
      return CHILD_BUG;
    }
    return CHILD_SWEPT;
  }

  if( orc!=SQLITE_OK ){
    if( !isAcceptableErr(orc) ){
      fprintf(stderr,
          "  BUG[merge_restore,N=%lld]: merge rc=%d (not acceptable)\n",
          failAt, orc);
      bug = 1;
    }
    rc = querySingleInt(db, "SELECT count(*) FROM dolt_status", &n);
    if( rc!=SQLITE_OK || n!=0 ){
      fprintf(stderr,
          "  BUG[merge_restore,N=%lld]: failed merge left dolt_status "
          "rows (rc=%d n=%d)\n", failAt, rc, n);
      bug = 1;
    }
    rc = querySingleInt(db, "SELECT EXISTS(SELECT 1 FROM t WHERE a=20)", &n);
    if( rc!=SQLITE_OK || n!=0 ){
      fprintf(stderr,
          "  BUG[merge_restore,N=%lld]: failed merge left theirs rows in "
          "the working tree (rc=%d n=%d)\n", failAt, rc, n);
      bug = 1;
    }
    rc = querySingleText(db, "SELECT message FROM dolt_log LIMIT 1",
                         zText, sizeof(zText));
    if( rc!=SQLITE_OK || strcmp(zText, "main-side")!=0 ){
      fprintf(stderr,
          "  BUG[merge_restore,N=%lld]: failed merge moved HEAD "
          "(rc=%d msg=%s)\n", failAt, rc, zText);
      bug = 1;
    }
  }

  sqlite3_close(db);
  dlTestRemoveDb(kDbBase);
  if( bug ) return CHILD_BUG;
  return orc==SQLITE_OK ? CHILD_OK : CHILD_ERR_OK;
}

static int runMergeRestoreChild(long long failAt){
  pid_t pid;
  int status = 0;
  fflush(stdout);
  fflush(stderr);
  pid = fork();
  if( pid<0 ){
    fprintf(stderr, "  fork failed at N=%lld\n", failAt);
    return -1;
  }
  if( pid==0 ){
    int rc = childMergeRestoreCase(failAt);
    fflush(stdout);
    fflush(stderr);
    _exit(rc);
  }
  if( waitpid(pid, &status, 0)<0 ){
    fprintf(stderr, "  waitpid failed at N=%lld\n", failAt);
    return -1;
  }
  if( WIFSIGNALED(status) ){
    fprintf(stderr, "  BUG[merge_restore,N=%lld]: child killed by signal %d\n",
            failAt, WTERMSIG(status));
    return CHILD_BUG;
  }
  return WIFEXITED(status) ? WEXITSTATUS(status) : CHILD_BUG;
}

static int sweepMergeRestore(void){
  int opBugs = 0;
  int nOk = 0;
  int nErrOk = 0;
  long long nStart;
  long long nEnd;
  long long nTotal = 0;
  long long n;

  /* Commit+branch-advance sit at the tail, past a front-anchored window. */
  if( runMergeRestoreChild(0)!=CHILD_OK ){
    fprintf(stderr, "  BUG[merge_restore]: allocation measure run failed\n");
    return 1;
  }
  {
    char zPath[512];
    FILE *f;
    snprintf(zPath, sizeof(zPath), "%s.ncall", kDbBase);
    f = fopen(zPath, "r");
    if( !f || fscanf(f, "%lld", &nTotal)!=1 || nTotal<=0 ){
      if( f ) fclose(f);
      fprintf(stderr, "  BUG[merge_restore]: bad allocation count\n");
      return 1;
    }
    fclose(f);
    remove(zPath);
  }
  nEnd = nTotal + 2;
  nStart = nTotal > MAX_FAIL_N ? nTotal - (MAX_FAIL_N - 3) : 1;

  for( n=nStart; n<=nEnd; n++ ){
    int ec = runMergeRestoreChild(n);
    if( ec<0 ) return 1;
    if( ec==CHILD_BUG ){
      opBugs++;
    }else if( ec==CHILD_ERR_OK ){
      nErrOk++;
    }else{
      nOk++;
    }
  }
  printf("  [merge_commit_restore] swept N=%lld..%lld of %lld, "
         "ok=%d, errOk=%d, bugs=%d\n",
         nStart, nEnd, nTotal, nOk, nErrOk, opBugs);
  fflush(stdout);
  return opBugs;
}

static int childHardResetRestoreCase(long long failAt){
  sqlite3 *db = 0;
  ProllyHash c1Commit;
  ProllyHash c1CatHash;
  char zText[128];
  int orc;
  int rc;
  int n;
  int triggered;
  int bug = 0;

  dlTestRemoveDb(kDbBase);
  disableOom();
  if( sqlite3_open(kDbBase, &db)!=SQLITE_OK
   || dlExecSqlQuiet(db,
        "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);"
        "INSERT INTO t VALUES(1, 'v1');"
        "SELECT dolt_commit('-A', '-m', 'c1');")!=SQLITE_OK ){
    if( db ) sqlite3_close(db);
    dlTestRemoveDb(kDbBase);
    return CHILD_BUG;
  }
  memset(&c1Commit, 0, sizeof(c1Commit));
  memset(&c1CatHash, 0, sizeof(c1CatHash));
  doltliteGetSessionHead(db, &c1Commit);
  if( doltliteCommitCatalogHash(db, &c1Commit, &c1CatHash)!=SQLITE_OK
   || dlExecSqlQuiet(db,
        "UPDATE t SET v = 'v2' WHERE id = 1;"
        "CREATE TABLE t2(a INTEGER PRIMARY KEY, b TEXT);"
        "INSERT INTO t2 VALUES(10, 'extra');"
        "SELECT dolt_commit('-A', '-m', 'c2');")!=SQLITE_OK ){
    sqlite3_close(db);
    dlTestRemoveDb(kDbBase);
    return CHILD_BUG;
  }

  if( failAt<=0 ){
    char zPath[512];
    FILE *f;
    resetOom(0);
    sqlite3_mutex_enter(sqlite3_db_mutex(db));
    orc = doltliteHardReset(db, &c1CatHash);
    sqlite3_mutex_leave(sqlite3_db_mutex(db));
    n = (int)gOom.nCall;
    disableOom();
    sqlite3_close(db);
    dlTestRemoveDb(kDbBase);
    if( orc!=SQLITE_OK ) return CHILD_BUG;
    snprintf(zPath, sizeof(zPath), "%s.ncall", kDbBase);
    f = fopen(zPath, "w");
    if( !f ) return CHILD_BUG;
    fprintf(f, "%d\n", n);
    fclose(f);
    return CHILD_OK;
  }

  resetOomPersistent(failAt);
  sqlite3_mutex_enter(sqlite3_db_mutex(db));
  orc = doltliteHardReset(db, &c1CatHash);
  sqlite3_mutex_leave(sqlite3_db_mutex(db));
  triggered = gOom.triggered;
  disableOom();

  if( !triggered ){
    sqlite3_close(db);
    dlTestRemoveDb(kDbBase);
    if( orc!=SQLITE_OK ){
      fprintf(stderr,
          "  BUG[hardreset_restore_oom,N=%lld]: rc=%d without injected OOM\n",
          failAt, orc);
      return CHILD_BUG;
    }
    return CHILD_SWEPT;
  }

  if( orc!=SQLITE_OK && !isAcceptableErr(orc) ){
    fprintf(stderr,
        "  BUG[hardreset_restore_oom,N=%lld]: rc=%d (not acceptable)\n",
        failAt, orc);
    bug = 1;
  }

  rc = querySingleInt(db,
      "SELECT count(*) FROM sqlite_master WHERE type='table' AND name='t'",
      &n);
  if( rc!=SQLITE_OK || n!=1 ){
    fprintf(stderr,
        "  BUG[hardreset_restore_oom,N=%lld]: catalog left empty after "
        "failed hardReset (orc=%d rc=%d n=%d)\n", failAt, orc, rc, n);
    bug = 1;
  }

  zText[0] = 0;
  rc = querySingleText(db, "SELECT v FROM t WHERE id=1", zText, sizeof(zText));
  if( rc!=SQLITE_OK
   || (orc!=SQLITE_OK && strcmp(zText, "v2")!=0)
   || (orc==SQLITE_OK && strcmp(zText, "v1")!=0) ){
    fprintf(stderr,
        "  BUG[hardreset_restore_oom,N=%lld]: unexpected row after hardReset "
        "(orc=%d rc=%d v='%s')\n", failAt, orc, rc, zText);
    bug = 1;
  }

  zText[0] = 0;
  rc = querySingleText(db, "PRAGMA integrity_check", zText, sizeof(zText));
  if( rc!=SQLITE_OK || strcmp(zText, "ok")!=0 ){
    fprintf(stderr,
        "  BUG[hardreset_restore_oom,N=%lld]: integrity_check failed "
        "(rc=%d res='%s')\n", failAt, rc, zText);
    bug = 1;
  }

  sqlite3_close(db);
  dlTestRemoveDb(kDbBase);
  if( bug ) return CHILD_BUG;
  return orc==SQLITE_OK ? CHILD_OK : CHILD_ERR_OK;
}

static int runHardResetRestoreChild(long long failAt){
  pid_t pid;
  int status = 0;
  fflush(stdout);
  fflush(stderr);
  pid = fork();
  if( pid<0 ){
    fprintf(stderr, "  fork failed at N=%lld\n", failAt);
    return -1;
  }
  if( pid==0 ){
    int rc = childHardResetRestoreCase(failAt);
    fflush(stdout);
    fflush(stderr);
    _exit(rc);
  }
  if( waitpid(pid, &status, 0)<0 ){
    fprintf(stderr, "  waitpid failed at N=%lld\n", failAt);
    return -1;
  }
  if( WIFSIGNALED(status) ){
    fprintf(stderr, "  BUG[hardreset_restore_oom,N=%lld]: child killed by signal %d\n",
            failAt, WTERMSIG(status));
    return CHILD_BUG;
  }
  return WIFEXITED(status) ? WEXITSTATUS(status) : CHILD_BUG;
}

static int sweepHardResetRestore(void){
  int opBugs = 0;
  int nOk = 0;
  int nErrOk = 0;
  long long nTotal = 0;
  long long n;

  if( runHardResetRestoreChild(0)!=CHILD_OK ){
    fprintf(stderr, "  BUG[hardreset_restore_oom]: allocation measure run failed\n");
    return 1;
  }
  {
    char zPath[512];
    FILE *f;
    snprintf(zPath, sizeof(zPath), "%s.ncall", kDbBase);
    f = fopen(zPath, "r");
    if( !f || fscanf(f, "%lld", &nTotal)!=1 || nTotal<=0 ){
      if( f ) fclose(f);
      fprintf(stderr, "  BUG[hardreset_restore_oom]: bad allocation count\n");
      return 1;
    }
    fclose(f);
    remove(zPath);
  }

  for( n=1; n<=nTotal+2; n++ ){
    int ec = runHardResetRestoreChild(n);
    if( ec<0 ) return 1;
    if( ec==CHILD_BUG ){
      opBugs++;
    }else if( ec==CHILD_ERR_OK ){
      nErrOk++;
    }else{
      nOk++;
    }
  }
  printf("  [hardreset_restore_oom] swept N=1..%lld of %lld, "
         "ok=%d, errOk=%d, bugs=%d\n",
         nTotal+2, nTotal, nOk, nErrOk, opBugs);
  fflush(stdout);
  return opBugs;
}

static int setupConflictsResolve(sqlite3 *db){
  int rc;
  int n = 0;
  rc = dlExecSqlQuiet(db, "SELECT dolt_checkout('-b','feat')");
  if( rc ) return rc;
  rc = dlExecSqlQuiet(db, "UPDATE t SET b='feat-one' WHERE a=1");
  if( rc ) return rc;
  rc = dlExecSqlQuiet(db, "SELECT dolt_commit('-Am','feat-conflict')");
  if( rc ) return rc;
  rc = dlExecSqlQuiet(db, "SELECT dolt_checkout('main')");
  if( rc ) return rc;
  rc = dlExecSqlQuiet(db, "UPDATE t SET b='main-one' WHERE a=1");
  if( rc ) return rc;
  rc = dlExecSqlQuiet(db, "SELECT dolt_commit('-Am','main-conflict')");
  if( rc ) return rc;
  rc = dlExecSqlQuiet(db, "BEGIN");
  if( rc ) return rc;
  (void)dlExecSqlQuiet(db, "SELECT dolt_merge('feat')");
  rc = querySingleInt(db, "SELECT count(*) FROM dolt_conflicts", &n);
  if( rc!=SQLITE_OK || n!=1 ) return SQLITE_CORRUPT;
  return SQLITE_OK;
}

static int childConflictsResolveCase(long long failAt){
  sqlite3 *db = 0;
  sqlite3 *verifyDb = 0;
  char zText[128];
  int orc;
  int crc;
  int rc;
  int n = 0;
  int nConflicts = -1;
  int triggered;
  int bug = 0;

  dlTestRemoveDb(kDbBase);
  disableOom();
  if( sqlite3_open(kDbBase, &db)!=SQLITE_OK
   || setupBase(db)!=SQLITE_OK
   || setupConflictsResolve(db)!=SQLITE_OK ){
    if( db ) sqlite3_close(db);
    dlTestRemoveDb(kDbBase);
    return CHILD_BUG;
  }

  if( failAt<=0 ){
    char zPath[512];
    FILE *f;
    resetOom(0);
    orc = dlExecSqlQuiet(db, "SELECT dolt_conflicts_resolve('--theirs','t')");
    n = (int)gOom.nCall;
    disableOom();
    (void)dlExecSqlQuiet(db, "ROLLBACK");
    sqlite3_close(db);
    dlTestRemoveDb(kDbBase);
    if( orc!=SQLITE_OK ) return CHILD_BUG;
    snprintf(zPath, sizeof(zPath), "%s.ncall", kDbBase);
    f = fopen(zPath, "w");
    if( !f ) return CHILD_BUG;
    fprintf(f, "%d\n", n);
    fclose(f);
    return CHILD_OK;
  }

  resetOom(failAt);
  orc = dlExecSqlQuiet(db, "SELECT dolt_conflicts_resolve('--theirs','t')");
  triggered = gOom.triggered;
  disableOom();

  if( !isAcceptableErr(orc) ){
    fprintf(stderr,
        "  BUG[dolt_conflicts_resolve,N=%lld]: rc=%d (not acceptable)\n",
        failAt, orc);
    (void)dlExecSqlQuiet(db, "ROLLBACK");
    sqlite3_close(db);
    dlTestRemoveDb(kDbBase);
    return CHILD_BUG;
  }
  if( !triggered && orc!=SQLITE_OK ){
    fprintf(stderr,
        "  BUG[dolt_conflicts_resolve,N=%lld]: rc=%d without injected OOM\n",
        failAt, orc);
    (void)dlExecSqlQuiet(db, "ROLLBACK");
    sqlite3_close(db);
    dlTestRemoveDb(kDbBase);
    return CHILD_BUG;
  }

  /* Verify live transaction invariants before closing/reopening. */
  rc = querySingleInt(db,
      "SELECT count(*) FROM dolt_conflicts", &nConflicts);
  if( rc!=SQLITE_OK
   || (orc==SQLITE_OK && nConflicts!=0)
   || (orc!=SQLITE_OK && nConflicts!=0 && nConflicts!=1) ){
    fprintf(stderr,
        "  BUG[dolt_conflicts_resolve,N=%lld]: bad conflict count "
        "(orc=%d rc=%d nConflicts=%d)\n", failAt, orc, rc, nConflicts);
    bug = 1;
  }
  zText[0] = 0;
  rc = querySingleText(db,
      "SELECT b FROM t WHERE a=1", zText, sizeof(zText));
  if( rc!=SQLITE_OK
   || (nConflicts==0 && strcmp(zText, "feat-one")!=0)
   || (nConflicts==1 && strcmp(zText, "main-one")!=0) ){
    fprintf(stderr,
        "  BUG[dolt_conflicts_resolve,N=%lld]: bad row a=1 "
        "(orc=%d nConflicts=%d rc=%d b='%s')\n",
        failAt, orc, nConflicts, rc, zText);
    bug = 1;
  }
  if( !bug && orc==SQLITE_OK ){
    rc = dlExecSqlQuiet(db, "COMMIT");
    if( rc!=SQLITE_OK ){
      fprintf(stderr,
          "  BUG[dolt_conflicts_resolve,N=%lld]: COMMIT failed rc=%d\n",
          failAt, rc);
      bug = 1;
    }
  }else{
    (void)dlExecSqlQuiet(db, "ROLLBACK");
  }

  crc = sqlite3_close(db);
  if( crc!=SQLITE_OK ){
    fprintf(stderr,
        "  BUG[dolt_conflicts_resolve,N=%lld]: close rc=%d after op rc=%d\n",
        failAt, crc, orc);
    dlTestRemoveDb(kDbBase);
    return CHILD_BUG;
  }

  rc = sqlite3_open(kDbBase, &verifyDb);
  if( rc!=SQLITE_OK ){
    fprintf(stderr,
        "  BUG[dolt_conflicts_resolve,N=%lld]: reopen rc=%d after op rc=%d\n",
        failAt, rc, orc);
    if( verifyDb ) sqlite3_close(verifyDb);
    dlTestRemoveDb(kDbBase);
    return CHILD_BUG;
  }

  zText[0] = 0;
  rc = querySingleText(verifyDb, "PRAGMA integrity_check", zText, sizeof(zText));
  if( rc!=SQLITE_OK || strcmp(zText, "ok")!=0 ){
    fprintf(stderr,
        "  BUG[dolt_conflicts_resolve,N=%lld]: integrity_check failed "
        "(rc=%d res='%s')\n", failAt, rc, zText);
    bug = 1;
  }
  rc = querySingleInt(verifyDb,
      "SELECT count(*) FROM t WHERE "
      "(a=2 AND b='two') OR (a=3 AND b='three')", &n);
  if( rc!=SQLITE_OK || n!=2 ){
    fprintf(stderr,
        "  BUG[dolt_conflicts_resolve,N=%lld]: untouched rows damaged "
        "(rc=%d n=%d)\n", failAt, rc, n);
    bug = 1;
  }
  if( orc==SQLITE_OK ){
    zText[0] = 0;
    rc = querySingleText(verifyDb,
        "SELECT b FROM t WHERE a=1", zText, sizeof(zText));
    if( rc!=SQLITE_OK || strcmp(zText, "feat-one")!=0 ){
      fprintf(stderr,
          "  BUG[dolt_conflicts_resolve,N=%lld]: persisted row a=1 mismatch "
          "(rc=%d b='%s')\n", failAt, rc, zText);
      bug = 1;
    }
  }

  crc = sqlite3_close(verifyDb);
  dlTestRemoveDb(kDbBase);
  if( crc!=SQLITE_OK ) return CHILD_BUG;
  if( bug ) return CHILD_BUG;
  if( !triggered ) return CHILD_SWEPT;
  return orc==SQLITE_OK ? CHILD_OK : CHILD_ERR_OK;
}

static int runConflictsResolveChild(long long failAt){
  pid_t pid;
  int status = 0;
  fflush(stdout);
  fflush(stderr);
  pid = fork();
  if( pid<0 ){
    fprintf(stderr, "  fork failed at N=%lld\n", failAt);
    return -1;
  }
  if( pid==0 ){
    int rc = childConflictsResolveCase(failAt);
    fflush(stdout);
    fflush(stderr);
    _exit(rc);
  }
  if( waitpid(pid, &status, 0)<0 ){
    fprintf(stderr, "  waitpid failed at N=%lld\n", failAt);
    return -1;
  }
  if( WIFSIGNALED(status) ){
    fprintf(stderr,
        "  BUG[dolt_conflicts_resolve,N=%lld]: child killed by signal %d\n",
        failAt, WTERMSIG(status));
    return CHILD_BUG;
  }
  return WIFEXITED(status) ? WEXITSTATUS(status) : CHILD_BUG;
}

static int sweepConflictsResolve(void){
  int opBugs = 0;
  int nOk = 0;
  int nErrOk = 0;
  long long nTotal = 0;
  long long nEnd;
  long long n;

  if( runConflictsResolveChild(0)!=CHILD_OK ){
    fprintf(stderr,
        "  BUG[dolt_conflicts_resolve]: allocation measure run failed\n");
    return 1;
  }
  {
    char zPath[512];
    FILE *f;
    snprintf(zPath, sizeof(zPath), "%s.ncall", kDbBase);
    f = fopen(zPath, "r");
    if( !f || fscanf(f, "%lld", &nTotal)!=1 || nTotal<=0 ){
      if( f ) fclose(f);
      fprintf(stderr,
          "  BUG[dolt_conflicts_resolve]: bad allocation count\n");
      return 1;
    }
    fclose(f);
    remove(zPath);
  }
  nEnd = nTotal + 2;
  if( nEnd > MAX_FAIL_N ) nEnd = MAX_FAIL_N;

  for( n=1; n<=nEnd; n++ ){
    int ec = runConflictsResolveChild(n);
    if( ec<0 ) return 1;
    if( ec==CHILD_BUG ){
      opBugs++;
    }else if( ec==CHILD_ERR_OK ){
      nErrOk++;
    }else{
      nOk++;
    }
  }
  printf("  [dolt_conflicts_resolve] swept N=1..%lld of %lld, "
         "ok=%d, errOk=%d, bugs=%d\n",
         nEnd, nTotal, nOk, nErrOk, opBugs);
  fflush(stdout);
  return opBugs;
}

int main(void){
  const char *zOnlyOp = getenv("OOM_DOLT_OP");
  int rc = installOomAllocator();
  if( rc!=SQLITE_OK ){
    fprintf(stderr, "Failed to install OOM allocator: rc=%d\n", rc);
    return 2;
  }
  disableOom();
  rc = sqlite3_initialize();
  if( rc!=SQLITE_OK ){
    fprintf(stderr, "sqlite3_initialize failed: rc=%d\n", rc);
    return 2;
  }

  {
    int totalBugs = 0;
    int i;
    printf("OOM fault-injection sweep across %d operations, MAX_FAIL_N=%d\n",
           N_OPS, MAX_FAIL_N);
    for( i=0; i<N_OPS; i++ ){
      int opBugs;
      if( zOnlyOp && strcmp(zOnlyOp, kOps[i].name)!=0 ) continue;
      printf("[%d/%d] sweeping op: %s\n", i+1, N_OPS, kOps[i].name);
      opBugs = sweepOp(&kOps[i]);
      if( opBugs>0 ){
        nFail++;
      }else{
        nPass++;
      }
      totalBugs += opBugs;
    }
    if( !zOnlyOp || strcmp(zOnlyOp, "merge_commit_restore")==0 ){
      int mergeBugs;
      printf("[extra] sweeping op: merge_commit_restore\n");
      mergeBugs = sweepMergeRestore();
      if( mergeBugs>0 ){
        nFail++;
      }else{
        nPass++;
      }
      totalBugs += mergeBugs;
    }
    if( !zOnlyOp || strcmp(zOnlyOp, "hardreset_restore_oom")==0 ){
      int hrBugs;
      printf("[extra] sweeping op: hardreset_restore_oom\n");
      hrBugs = sweepHardResetRestore();
      if( hrBugs>0 ){
        nFail++;
      }else{
        nPass++;
      }
      totalBugs += hrBugs;
    }
    if( !zOnlyOp || strcmp(zOnlyOp, "dolt_conflicts_resolve")==0 ){
      int crBugs;
      printf("[extra] sweeping op: dolt_conflicts_resolve\n");
      crBugs = sweepConflictsResolve();
      if( crBugs>0 ){
        nFail++;
      }else{
        nPass++;
      }
      totalBugs += crBugs;
    }
    printf("\n%d ops passed, %d ops surfaced bugs\n", nPass, nFail);
    printf("Total fault-iterations that surfaced bugs: %d\n", totalBugs);
  }
  return nFail>0 ? 1 : 0;
}
