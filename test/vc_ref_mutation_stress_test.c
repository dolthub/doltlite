#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>
#include "sqlite3.h"
#include "doltlite_internal.h"
#include "doltlite_test_hooks.h"
#include "lib/test_tmpdir.h"

#define N_WORKERS 3
#define N_ROUNDS 4
#define DEFAULT_RENAME_ROUNDS 50

/* Wall-clock retry budgets, not attempt counts (TSan is ~10x slower). */
#define STRESS_BUSY_MS_DEFAULT 60000

static sqlite3_int64 nowMs(void){
  struct timespec ts;
  clock_gettime(CLOCK_MONOTONIC, &ts);
  return (sqlite3_int64)ts.tv_sec*1000 + ts.tv_nsec/1000000;
}

static int stressBusyMs(void){
  static int ms = 0;
  if( ms==0 ){
    const char *z = getenv("DOLTLITE_STRESS_BUSY_MS");
    ms = z ? atoi(z) : STRESS_BUSY_MS_DEFAULT;
    if( ms<1000 ) ms = STRESS_BUSY_MS_DEFAULT;
  }
  return ms;
}

typedef struct Budget Budget;
struct Budget {
  sqlite3_int64 deadline;
  int attempts;
};

/* Nested retries: cap inner budgets per phase so the product cannot outrun CI. */
static sqlite3_int64 gPhaseDeadline = 0;

static void startPhase(void){
  gPhaseDeadline = nowMs() + stressBusyMs();
}

static void budgetStart(Budget *p){
  sqlite3_int64 deadline = nowMs() + stressBusyMs();
  if( gPhaseDeadline && deadline>gPhaseDeadline ) deadline = gPhaseDeadline;
  p->deadline = deadline;
  p->attempts = 0;
}

static void budgetStartWithFloor(Budget *p, int floorMs){
  budgetStart(p);
  if( nowMs() >= p->deadline ) p->deadline = nowMs() + floorMs;
}

static int budgetLive(Budget *p){
  p->attempts++;
  return nowMs() < p->deadline;
}

/* Give-up must name the op. SQLITE_BUSY from a loop used to report "not an error". */
static int budgetSpent(Budget *p, const char *zOp, int rc, const char *zMsg){
  fprintf(stderr, "gave up on %s after %d attempts in %dms; last rc=%d msg=%s\n",
          zOp, p->attempts - 1, stressBusyMs(), rc,
          zMsg && zMsg[0] ? zMsg : "(none)");
  return SQLITE_BUSY;
}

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

static void cleanupDb(const char *path){
  char wal[256];
  char shm[256];
  remove(path);
  snprintf(wal, sizeof(wal), "%s-wal", path);
  remove(wal);
  snprintf(shm, sizeof(shm), "%s-shm", path);
  remove(shm);
}

static int isRetryableRc(int rc){
  return rc==SQLITE_BUSY || rc==SQLITE_LOCKED || rc==SQLITE_SCHEMA;
}

static int msgContains(const char *msg, const char *needle){
  return msg && strstr(msg, needle)!=0;
}

static int isRetryableMsg(const char *msg){
  return msgContains(msg, "busy")
      || msgContains(msg, "locked")
      || msgContains(msg, "schema has changed")
      || msgContains(msg, "failed to snapshot current branch state")
      || msgContains(msg, "unknown operation");
}

static int execSql(sqlite3 *db, const char *sql){
  char *err = 0;
  int rc = sqlite3_exec(db, sql, 0, 0, &err);
  if( rc!=SQLITE_OK ){
    fprintf(stderr, "SQL error rc=%d: %s\n  SQL: %s\n",
            rc, err ? err : sqlite3_errmsg(db), sql);
  }
  sqlite3_free(err);
  return rc;
}

static int execSqlWithRetry(sqlite3 *db, const char *sql){
  Budget budget;
  char last[256];
  int lastRc = SQLITE_OK;
  last[0] = 0;
  budgetStart(&budget);
  while( budgetLive(&budget) ){
    char *err = 0;
    int rc = sqlite3_exec(db, sql, 0, 0, &err);
    const char *msg = err ? err : sqlite3_errmsg(db);
    if( rc==SQLITE_OK ){
      sqlite3_free(err);
      return SQLITE_OK;
    }
    if( !isRetryableRc(rc) && !isRetryableMsg(msg) ){
      fprintf(stderr, "SQL error rc=%d: %s\n  SQL: %s\n", rc, msg, sql);
      sqlite3_free(err);
      return rc;
    }
    lastRc = rc;
    snprintf(last, sizeof(last), "%s", msg ? msg : "");
    sqlite3_free(err);
    sqlite3_sleep(5);
  }
  fprintf(stderr, "  SQL: %s\n", sql);
  return budgetSpent(&budget, "execSqlWithRetry", lastRc, last);
}

static int queryTextWithRetry(sqlite3 *db, const char *sql, char *out, int nOut){
  Budget budget;
  char last[256];
  int lastRc = SQLITE_OK;
  out[0] = 0;
  last[0] = 0;
  budgetStart(&budget);
  while( budgetLive(&budget) ){
    sqlite3_stmt *stmt = 0;
    int rc = sqlite3_prepare_v2(db, sql, -1, &stmt, 0);
    if( rc!=SQLITE_OK ){
      if( isRetryableRc(rc) || isRetryableMsg(sqlite3_errmsg(db)) ){
        lastRc = rc;
        snprintf(last, sizeof(last), "%s", sqlite3_errmsg(db));
        sqlite3_sleep(5);
        continue;
      }
      snprintf(out, nOut, "ERROR: %s", sqlite3_errmsg(db));
      return rc;
    }
    rc = sqlite3_step(stmt);
    if( rc==SQLITE_ROW ){
      const char *v = (const char*)sqlite3_column_text(stmt, 0);
      if( v ) snprintf(out, nOut, "%s", v);
      sqlite3_finalize(stmt);
      return SQLITE_OK;
    }
    sqlite3_finalize(stmt);
    if( rc==SQLITE_DONE ) return SQLITE_OK;
    if( msgContains(sqlite3_errmsg(db),
                    "conflict: another connection committed") ){
      snprintf(out, nOut, "%s", sqlite3_errmsg(db));
      return rc;
    }
    if( !isRetryableRc(rc) && !isRetryableMsg(sqlite3_errmsg(db)) ){
      snprintf(out, nOut, "%s", sqlite3_errmsg(db));
      return rc;
    }
    lastRc = rc;
    snprintf(last, sizeof(last), "%s", sqlite3_errmsg(db));
    sqlite3_sleep(5);
  }
  snprintf(out, nOut, "BUSY");
  fprintf(stderr, "  SQL: %s\n", sql);
  return budgetSpent(&budget, "queryTextWithRetry", lastRc, last);
}

static int queryIntWithRetry(sqlite3 *db, const char *sql, int *pOut){
  char buf[128];
  int rc = queryTextWithRetry(db, sql, buf, sizeof(buf));
  if( rc==SQLITE_OK ) *pOut = atoi(buf);
  return rc;
}

/* Merge refuses a dirty working set. A failed reset must surface so the
** retry loop does not treat leftover dirt as a successful cleanup. */
static int discardWorking(sqlite3 *db, char *out, int nOut){
  char *err = 0;
  int rc = sqlite3_exec(db, "SELECT dolt_reset('--hard')", 0, 0, &err);
  if( rc!=SQLITE_OK && out && nOut>0 ){
    const char *msg = err ? err : sqlite3_errmsg(db);
    snprintf(out, nOut, "%s", msg && msg[0] ? msg : "reset failed");
  }
  sqlite3_free(err);
  return rc;
}

/* Open racing the store lock is retryable; unretried it returned "not an error". */
static int reopenDb(const char *path, sqlite3 **pDb){
  Budget budget;
  int rc = SQLITE_OK;
  char last[256];
  last[0] = 0;
  if( *pDb ){
    sqlite3_close(*pDb);
    *pDb = 0;
  }
  budgetStartWithFloor(&budget, 2000);
  while( budgetLive(&budget) ){
    const char *msg;
    rc = sqlite3_open(path, pDb);
    if( rc==SQLITE_OK ){
      sqlite3_busy_timeout(*pDb, 5000);
      return SQLITE_OK;
    }
    msg = *pDb ? sqlite3_errmsg(*pDb) : 0;
    snprintf(last, sizeof(last), "%s", msg ? msg : "");
    if( !isRetryableRc(rc) && !isRetryableMsg(msg) ){
      fprintf(stderr, "open failed rc=%d: %s\n", rc, msg ? msg : "(none)");
      return rc;
    }
    sqlite3_close(*pDb);
    *pDb = 0;
    sqlite3_sleep(5);
  }
  return budgetSpent(&budget, "reopenDb", rc, last[0] ? last : "open never succeeded");
}

static int setupDb(const char *path){
  sqlite3 *db = 0;
  int rc;
  cleanupDb(path);
  rc = sqlite3_open(path, &db);
  if( rc!=SQLITE_OK ) return rc;
  sqlite3_busy_timeout(db, 5000);
  rc = execSql(db, "CREATE TABLE ref_rows(id INTEGER PRIMARY KEY, worker INT, round INT)");
  if( rc==SQLITE_OK ){
    rc = execSql(db, "INSERT INTO ref_rows VALUES(0, -1, -1)");
  }
  if( rc==SQLITE_OK ){
    rc = execSql(db, "SELECT dolt_commit('-A','-m','ref mutation init')");
  }
  sqlite3_close(db);
  return rc;
}

static int createBranch(sqlite3 *db, const char *zBranch){
  char sql[256];
  char out[256];
  int rc;
  snprintf(sql, sizeof(sql), "SELECT dolt_branch('%s')", zBranch);
  rc = queryTextWithRetry(db, sql, out, sizeof(out));
  if( rc==SQLITE_OK ) return SQLITE_OK;
  if( msgContains(out, "branch already exists") ) return SQLITE_OK;
  return rc;
}

static int commitBranchRow(sqlite3 **pDb, const char *path, int worker, int round){
  sqlite3 *db = *pDb;
  char branch[64];
  char sql[256];
  char out[256];
  int rowid = worker*1000 + round;
  Budget budget;
  out[0] = 0;
  snprintf(branch, sizeof(branch), "stress_w%d_r%d", worker, round);

  budgetStart(&budget);
  while( budgetLive(&budget) ){
    int rc;
    rc = createBranch(db, branch);
    if( rc!=SQLITE_OK ) goto retry;
    snprintf(sql, sizeof(sql), "SELECT dolt_checkout('%s')", branch);
    rc = execSqlWithRetry(db, sql);
    if( rc!=SQLITE_OK ) goto retry;
    snprintf(sql, sizeof(sql),
             "INSERT OR IGNORE INTO ref_rows VALUES(%d, %d, %d)",
             rowid, worker, round);
    rc = execSqlWithRetry(db, sql);
    if( rc!=SQLITE_OK ) goto retry;
    snprintf(sql, sizeof(sql),
             "SELECT dolt_commit('-A','-m','%s commit')", branch);
    rc = queryTextWithRetry(db, sql, out, sizeof(out));
    if( rc==SQLITE_OK && strlen(out)==40 ) return SQLITE_OK;
    if( msgContains(out, "nothing to commit, working tree clean") ){
      return SQLITE_OK;
    }
retry:
    sqlite3_sleep(5);
    rc = reopenDb(path, pDb);
    if( rc!=SQLITE_OK ) return rc;
    db = *pDb;
  }
  return budgetSpent(&budget, "commitBranchRow", SQLITE_BUSY, out);
}

static int mergeBranchToMain(sqlite3 **pDb, const char *path, int worker, int round){
  sqlite3 *db = *pDb;
  char branch[64];
  char sql[256];
  char out[256];
  int rowid = worker*1000 + round;
  int count = 0;
  Budget budget;
  out[0] = 0;
  snprintf(branch, sizeof(branch), "stress_w%d_r%d", worker, round);

  budgetStart(&budget);
  while( budgetLive(&budget) ){
    int rc = execSqlWithRetry(db, "SELECT dolt_checkout('main')");
    if( rc==SQLITE_OK ){
      snprintf(sql, sizeof(sql),
               "SELECT count(*) FROM ref_rows WHERE id=%d", rowid);
      rc = queryIntWithRetry(db, sql, &count);
      if( rc==SQLITE_OK && count==1 ) return SQLITE_OK;
      rc = discardWorking(db, out, sizeof(out));
      if( rc==SQLITE_OK ){
        snprintf(sql, sizeof(sql), "SELECT dolt_merge('%s')", branch);
        rc = queryTextWithRetry(db, sql, out, sizeof(out));
        if( rc==SQLITE_OK
         && (strlen(out)==40 || msgContains(out, "Already up to date")) ){
          /* Hash is not success unless the worker row is on main (CAS clobber). */
          count = 0;
          snprintf(sql, sizeof(sql),
                   "SELECT count(*) FROM ref_rows WHERE id=%d", rowid);
          rc = queryIntWithRetry(db, sql, &count);
          if( rc==SQLITE_OK && count==1 ) return SQLITE_OK;
        }
        if( msgContains(out, "uncommitted changes") ){
          discardWorking(db, out, sizeof(out));
        }
      }
    }
    sqlite3_sleep(msgContains(out, "uncommitted changes") ? 25 : 5);
    rc = reopenDb(path, pDb);
    if( rc!=SQLITE_OK ) return rc;
    db = *pDb;
  }
  return budgetSpent(&budget, "mergeBranchToMain", SQLITE_BUSY, out);
}

static int deleteBranch(sqlite3 *db, const char *zBranch){
  char sql[256];
  char last[256];
  int lastRc = SQLITE_OK;
  Budget budget;
  last[0] = 0;
  snprintf(sql, sizeof(sql), "SELECT dolt_branch('-d','%s')", zBranch);
  budgetStart(&budget);
  while( budgetLive(&budget) ){
    char *err = 0;
    int rc = sqlite3_exec(db, sql, 0, 0, &err);
    const char *msg = err ? err : sqlite3_errmsg(db);
    if( rc==SQLITE_OK || msgContains(msg, "branch not found") ){
      sqlite3_free(err);
      return SQLITE_OK;
    }
    if( !isRetryableRc(rc) && !isRetryableMsg(msg) ){
      fprintf(stderr, "delete branch failed rc=%d: %s\n", rc, msg);
      sqlite3_free(err);
      return rc;
    }
    lastRc = rc;
    snprintf(last, sizeof(last), "%s", msg ? msg : "");
    sqlite3_free(err);
    sqlite3_sleep(5);
  }
  return budgetSpent(&budget, "deleteBranch", lastRc, last);
}

static int runWorker(const char *path, int worker){
  sqlite3 *db = 0;
  int rc;
  int round;
  rc = reopenDb(path, &db);
  if( rc!=SQLITE_OK ) return 10;

  for( round=1; round<=N_ROUNDS; round++ ){
    char branch[64];
    startPhase();
    snprintf(branch, sizeof(branch), "stress_w%d_r%d", worker, round);
    rc = commitBranchRow(&db, path, worker, round);
    if( rc!=SQLITE_OK ) goto worker_error;
    rc = mergeBranchToMain(&db, path, worker, round);
    if( rc!=SQLITE_OK ) goto worker_error;
    rc = execSqlWithRetry(db, "SELECT dolt_checkout('main')");
    if( rc!=SQLITE_OK ) goto worker_error;
    rc = deleteBranch(db, branch);
    if( rc!=SQLITE_OK ) goto worker_error;
  }

  sqlite3_close(db);
  return 0;

worker_error:
  fprintf(stderr, "worker %d failed rc=%d msg=%s\n",
          worker, rc, db ? sqlite3_errmsg(db) : "no live connection");
  sqlite3_close(db);
  return 1;
}

static void verifyFinalState(const char *path){
  sqlite3 *db = 0;
  int rc;
  int count = 0;
  char msg[256];

  startPhase();
  rc = sqlite3_open(path, &db);
  check("verify_open", rc==SQLITE_OK);
  sqlite3_busy_timeout(db, 5000);

  rc = execSqlWithRetry(db, "SELECT dolt_connect_branch('main')");
  check("verify_checkout_main", rc==SQLITE_OK);
  rc = queryIntWithRetry(db, "SELECT count(*) FROM ref_rows", &count);
  check("verify_all_rows_merged",
        rc==SQLITE_OK && count==1 + N_WORKERS*N_ROUNDS);
  rc = queryIntWithRetry(db,
    "SELECT count(*) FROM ref_rows WHERE worker>=0", &count);
  check("verify_worker_rows_merged", rc==SQLITE_OK && count==N_WORKERS*N_ROUNDS);
  rc = queryIntWithRetry(db,
    "SELECT count(*) FROM dolt_branches WHERE name='main'", &count);
  check("verify_main_branch_exists", rc==SQLITE_OK && count==1);
  rc = queryIntWithRetry(db,
    "SELECT count(*) FROM dolt_branches WHERE name LIKE 'stress_w%'", &count);
  check("verify_temp_branches_deleted", rc==SQLITE_OK && count==0);
  rc = queryTextWithRetry(db, "SELECT message FROM dolt_log LIMIT 1",
                          msg, sizeof(msg));
  check("verify_log_readable", rc==SQLITE_OK && msg[0]!=0);

  sqlite3_close(db);
}

static int pipeSend(int fd, char value){
  return write(fd, &value, 1)==1 ? 0 : 1;
}

static int pipeReceive(int fd, char *pValue){
  return read(fd, pValue, 1)==1 ? 0 : 1;
}

static int setupDefaultRenameDb(const char *path){
  sqlite3 *db = 0;
  int rc;
  cleanupDb(path);
  rc = sqlite3_open(path, &db);
  if( rc==SQLITE_OK ){
    rc = execSql(db,
      "CREATE TABLE t(id INTEGER PRIMARY KEY);"
      "SELECT dolt_commit('-A','-m','init');"
      "SELECT dolt_branch('feat')");
  }
  sqlite3_close(db);
  return rc;
}

static int runDefaultSetterChild(const char *path, int readFd, int writeFd){
  sqlite3 *db = 0;
  char value;
  char out[128];
  int i;
  int rc = sqlite3_open(path, &db);
  if( rc!=SQLITE_OK ) return 1;
  sqlite3_busy_timeout(db, 5000);
  for(i=0; i<DEFAULT_RENAME_ROUNDS; i++){
    if( pipeReceive(readFd, &value) ){
      sqlite3_close(db);
      return 1;
    }
    rc = queryTextWithRetry(db, "SELECT dolt_default_branch('feat')",
                            out, sizeof(out));
    value = rc==SQLITE_OK && strcmp(out, "0")==0 ? '1' : '0';
    if( pipeSend(writeFd, value) ){
      sqlite3_close(db);
      return 1;
    }
    if( value!='1' ){
      sqlite3_close(db);
      return 1;
    }
  }
  sqlite3_close(db);
  return 0;
}

static void runDefaultRenameStress(void){
  const char *path = DOLTLITE_TEST_TMPDIR "/test_vc_default_rename_stress.db";
  sqlite3 *db = 0;
  int toChild[2];
  int fromChild[2];
  pid_t pid;
  int status = 0;
  int i;
  const char *zSrc = "main";
  const char *zDest = "trunk";
  char out[128];

  startPhase();
  check("default_rename_setup", setupDefaultRenameDb(path)==SQLITE_OK);
  check("default_rename_open", sqlite3_open(path, &db)==SQLITE_OK);
  sqlite3_busy_timeout(db, 5000);
  check("default_rename_initial_default",
        queryTextWithRetry(db, "SELECT dolt_default_branch()",
                           out, sizeof(out))==SQLITE_OK
        && strcmp(out, "main")==0);
  check("default_rename_pipe_to_child", pipe(toChild)==0);
  check("default_rename_pipe_from_child", pipe(fromChild)==0);
  pid = fork();
  check("default_rename_fork", pid>=0);
  if( pid==0 ){
    close(toChild[1]);
    close(fromChild[0]);
    _exit(runDefaultSetterChild(path, toChild[0], fromChild[1]));
  }
  close(toChild[0]);
  close(fromChild[1]);

  for(i=0; i<DEFAULT_RENAME_ROUNDS && pid>0; i++){
    char value = 0;
    char sql[256];
    int rc;
    startPhase();
    check("default_rename_signal_setter", pipeSend(toChild[1], '1')==0);
    check("default_rename_setter_completed",
          pipeReceive(fromChild[0], &value)==0 && value=='1');
    snprintf(sql, sizeof(sql),
             "SELECT dolt_branch('-m','%s','%s')", zSrc, zDest);
    rc = queryTextWithRetry(db, sql, out, sizeof(out));
    check("default_rename_move_completed",
          rc==SQLITE_OK && strcmp(out, "0")==0);
    rc = queryTextWithRetry(db, "SELECT dolt_default_branch()",
                            out, sizeof(out));
    check("default_rename_preserves_peer_default",
          rc==SQLITE_OK && strcmp(out, "feat")==0);
    snprintf(sql, sizeof(sql),
             "SELECT dolt_default_branch('%s')", zDest);
    rc = queryTextWithRetry(db, sql, out, sizeof(out));
    check("default_rename_prepares_next_round",
          rc==SQLITE_OK && strcmp(out, "0")==0);
    {
      const char *zTmp = zSrc;
      zSrc = zDest;
      zDest = zTmp;
    }
  }

  close(toChild[1]);
  close(fromChild[0]);
  if( pid>0 ) waitpid(pid, &status, 0);
  check("default_rename_setter_exited_cleanly",
        pid>0 && WIFEXITED(status) && WEXITSTATUS(status)==0);
  sqlite3_close(db);
  cleanupDb(path);
}

typedef struct FailingMutationCtx FailingMutationCtx;
struct FailingMutationCtx {
  const char *zBranch;
  ProllyHash head;
};

static int failAfterBranchAdd(sqlite3 *db, ChunkStore *cs, void *pArg){
  FailingMutationCtx *p = (FailingMutationCtx*)pArg;
  int rc;
  (void)db;
  rc = chunkStoreAddBranch(cs, p->zBranch, &p->head);
  return rc==SQLITE_OK ? SQLITE_IOERR : rc;
}

static int addMutationBranch(sqlite3 *db, ChunkStore *cs, void *pArg){
  FailingMutationCtx *p = (FailingMutationCtx*)pArg;
  (void)db;
  return chunkStoreAddBranch(cs, p->zBranch, &p->head);
}

static void runAtomicMutationTests(void){
  const char *path = DOLTLITE_TEST_TMPDIR "/test_vc_atomic_mutation.db";
  sqlite3 *db1 = 0;
  sqlite3 *db2 = 0;
  FailingMutationCtx mutation;
  DoltliteBranchExpectation expected;
  int count = 0;
  int rc;

  startPhase();
  check("atomic_mutation_setup", setupDb(path)==SQLITE_OK);
  check("atomic_mutation_open_first", sqlite3_open(path, &db1)==SQLITE_OK);
  sqlite3_busy_timeout(db1, 5000);
  doltliteGetSessionHead(db1, &mutation.head);
  mutation.zBranch = "rollback_probe";
  rc = doltliteMutateRefs(db1, failAfterBranchAdd, &mutation);
  check("atomic_mutation_surfaces_callback_failure", rc==SQLITE_IOERR);
  check("atomic_mutation_restores_in_memory_refs",
        queryIntWithRetry(db1,
          "SELECT count(*) FROM dolt_branches WHERE name='rollback_probe'",
          &count)==SQLITE_OK && count==0);
  sqlite3_close(db1);
  db1 = 0;
  check("atomic_mutation_reopen_first", sqlite3_open(path, &db1)==SQLITE_OK);
  check("atomic_mutation_failure_not_persisted",
        queryIntWithRetry(db1,
          "SELECT count(*) FROM dolt_branches WHERE name='rollback_probe'",
          &count)==SQLITE_OK && count==0);

  check("atomic_mutation_open_peer", sqlite3_open(path, &db2)==SQLITE_OK);
  sqlite3_busy_timeout(db1, 5000);
  sqlite3_busy_timeout(db2, 5000);
  doltliteGetSessionHead(db1, &mutation.head);
  check("atomic_mutation_peer_insert",
        execSql(db2, "INSERT INTO ref_rows VALUES(99, 99, 99)")==SQLITE_OK);
  check("atomic_mutation_peer_commit",
        execSql(db2, "SELECT dolt_commit('-A','-m','peer advance')")==SQLITE_OK);
  mutation.zBranch = "cas_probe";
  expected.zBranch = "main";
  expected.pTip = &mutation.head;
  rc = doltliteMutateRefsExpected(
      db1, &expected, 1, addMutationBranch, &mutation);
  check("atomic_mutation_rejects_stale_expected_tip", rc==SQLITE_BUSY);
  check("atomic_mutation_rejected_ref_absent",
        queryIntWithRetry(db1,
          "SELECT count(*) FROM dolt_branches WHERE name='cas_probe'",
          &count)==SQLITE_OK && count==0);
  sqlite3_close(db2);
  sqlite3_close(db1);
  cleanupDb(path);
}

static void runPeerCommitRetryTest(void){
  const char *path = DOLTLITE_TEST_TMPDIR "/test_vc_ref_retry.db";
  sqlite3 *db = 0;
  char out[256];
  int count = 0;
  int rc;

  startPhase();
  cleanupDb(path);
  rc = sqlite3_open(path, &db);
  check("peer_retry_open", rc==SQLITE_OK);
  rc = execSql(db,
    "CREATE TABLE t(id INTEGER PRIMARY KEY);"
    "INSERT INTO t VALUES(1);"
    "SELECT dolt_commit('-Am','seed');"
    "SELECT dolt_branch('feature');"
    "SELECT dolt_checkout('feature');"
    "INSERT INTO t VALUES(2);"
    "SELECT dolt_commit('-Am','feature');"
    "SELECT dolt_checkout('main');");
  check("peer_retry_setup", rc==SQLITE_OK);

  doltliteTestFailNextHeadConfirm();
  rc = queryTextWithRetry(db, "SELECT dolt_merge('feature')", out, sizeof(out));
  check("peer_retry_returns_to_outer_operation", rc==SQLITE_BUSY);
  check("peer_retry_preserves_error", msgContains(out,
        "conflict: another connection committed"));
  rc = queryIntWithRetry(db, "SELECT count(*) FROM t", &count);
  check("peer_retry_does_not_merge_before_restart", rc==SQLITE_OK && count==1);

  rc = reopenDb(path, &db);
  check("peer_retry_reopen", rc==SQLITE_OK);
  rc = queryTextWithRetry(db, "SELECT dolt_merge('feature')", out, sizeof(out));
  check("peer_retry_merge_after_restart", rc==SQLITE_OK && strlen(out)==40);
  rc = queryIntWithRetry(db, "SELECT count(*) FROM t", &count);
  check("peer_retry_keeps_both_rows", rc==SQLITE_OK && count==2);
  sqlite3_close(db);
  cleanupDb(path);
}

/* 4-dim float32 vectors: [1,0,0,0], [0,1,0,0], [0,0,1,0], [0,0,0,1] */
#define V4_1 "x'0000803f000000000000000000000000'"
#define V4_2 "x'000000000000803f0000000000000000'"
#define V4_3 "x'00000000000000000000803f00000000'"
#define V4_4 "x'0000000000000000000000000000803f'"

/* 2-dim float32 vectors: [1,0], [0,1], [0.8,0.2], [0.2,0.8] */
#define V2_1 "x'0000803f00000000'"
#define V2_2 "x'000000000000803f'"
#define V2_3 "x'cdcc4c3fcccc4c3e'"
#define V2_4 "x'cccc4c3ecdcc4c3f'"

static int isForbiddenRcOrMsg(int rc, const char *msg){
  int baseRc = rc & 0xff;
  if( baseRc==SQLITE_CORRUPT || baseRc==SQLITE_NOTFOUND ) return 1;
  if( msgContains(msg, "unknown operation")
   || msgContains(msg, "database disk image is malformed")
   || msgContains(msg, "corrupt") ){
    return 1;
  }
  return 0;
}

static int execSqlStrict(sqlite3 *db, const char *sql, char *zErr, int nErr){
  char *err = 0;
  int rc;
  if( zErr && nErr>0 ) zErr[0] = 0;
  rc = sqlite3_exec(db, sql, 0, 0, &err);
  if( rc!=SQLITE_OK && zErr && nErr>0 ){
    const char *msg = err ? err : sqlite3_errmsg(db);
    snprintf(zErr, nErr, "%s", msg ? msg : "");
  }
  sqlite3_free(err);
  return rc;
}

static int queryTextStrict(
  sqlite3 *db,
  const char *sql,
  char *out,
  int nOut,
  char *zErr,
  int nErr
){
  sqlite3_stmt *stmt = 0;
  int rc;
  if( out && nOut>0 ) out[0] = 0;
  if( zErr && nErr>0 ) zErr[0] = 0;
  rc = sqlite3_prepare_v2(db, sql, -1, &stmt, 0);
  if( rc!=SQLITE_OK ){
    if( zErr && nErr>0 ){
      snprintf(zErr, nErr, "%s", sqlite3_errmsg(db));
    }
    return rc;
  }
  rc = sqlite3_step(stmt);
  if( rc==SQLITE_ROW ){
    const char *v = (const char*)sqlite3_column_text(stmt, 0);
    if( v && out && nOut>0 ) snprintf(out, nOut, "%s", v);
    rc = sqlite3_finalize(stmt);
    if( rc!=SQLITE_OK && zErr && nErr>0 ){
      snprintf(zErr, nErr, "%s", sqlite3_errmsg(db));
    }
    return rc;
  }
  if( rc==SQLITE_DONE ){
    rc = sqlite3_finalize(stmt);
    if( rc!=SQLITE_OK && zErr && nErr>0 ){
      snprintf(zErr, nErr, "%s", sqlite3_errmsg(db));
    }
    return rc;
  }
  if( zErr && nErr>0 ){
    snprintf(zErr, nErr, "%s", sqlite3_errmsg(db));
  }
  sqlite3_finalize(stmt);
  return rc;
}

static int queryIntStrict(
  sqlite3 *db,
  const char *sql,
  int *pOut,
  char *zErr,
  int nErr
){
  char buf[128];
  int rc = queryTextStrict(db, sql, buf, sizeof(buf), zErr, nErr);
  if( rc==SQLITE_OK && pOut ) *pOut = atoi(buf);
  return rc;
}

static int isContentionRcOrMsg(int rc, const char *msg){
  int baseRc = rc & 0xff;
  if( baseRc==SQLITE_BUSY || baseRc==SQLITE_LOCKED || baseRc==SQLITE_SCHEMA ){
    return 1;
  }
  return msgContains(msg, "busy")
      || msgContains(msg, "locked")
      || msgContains(msg, "schema has changed")
      || msgContains(msg, "failed to snapshot current branch state");
}

static int queryTextStrictRetry(
  sqlite3 *db,
  const char *sql,
  char *out,
  int nOut,
  char *zErr,
  int nErr
){
  Budget budget;
  int rc = SQLITE_OK;
  budgetStart(&budget);
  while( budgetLive(&budget) ){
    rc = queryTextStrict(db, sql, out, nOut, zErr, nErr);
    if( rc==SQLITE_OK ) return SQLITE_OK;
    if( isForbiddenRcOrMsg(rc, zErr) ) return rc;
    if( !isContentionRcOrMsg(rc, zErr) ) return rc;
    sqlite3_sleep(5);
  }
  return rc;
}

static int pipeClosed(int fd){
  char ch;
  ssize_t n = read(fd, &ch, 1);
  return n==0;
}

/* =========================================================================
** Suite 1: Concurrent dolt_gc() + open peer connections
** ========================================================================= */
static int setupGcPeerDb(const char *path){
  sqlite3 *db = 0;
  int rc;
  int i;
  char sql[256];
  cleanupDb(path);
  rc = sqlite3_open(path, &db);
  if( rc!=SQLITE_OK ) return rc;
  sqlite3_busy_timeout(db, 5000);
  rc = execSql(db,
    "CREATE TABLE gc_t(id INTEGER PRIMARY KEY, tag TEXT, payload TEXT);");
  for(i=1; rc==SQLITE_OK && i<=20; i++){
    snprintf(sql, sizeof(sql),
             "INSERT INTO gc_t VALUES(%d, 'init', 'payload_%d_padding_data')",
             i, i);
    rc = execSql(db, sql);
  }
  if( rc==SQLITE_OK ){
    rc = execSql(db,
      "SELECT dolt_commit('-A','-m','gc init');"
      "SELECT dolt_branch('keep_b');"
      "SELECT dolt_checkout('keep_b');"
      "INSERT INTO gc_t VALUES(1000, 'keep', 'keep_payload');"
      "SELECT dolt_commit('-A','-m','keep_b commit');"
      "SELECT dolt_checkout('main');"
      "SELECT dolt_branch('ephemeral');"
      "SELECT dolt_checkout('ephemeral');"
      "INSERT INTO gc_t VALUES(2000, 'eph', 'eph_payload');"
      "SELECT dolt_commit('-A','-m','ephemeral commit');"
      "SELECT dolt_checkout('main');");
  }
  sqlite3_close(db);
  return rc;
}

static int runGcWorkerChild(const char *path){
  sqlite3 *db = 0;
  sqlite3_int64 deadline = nowMs() + 2500;
  int i;
  char out[256];
  char err[256];
  if( reopenDb(path, &db)!=SQLITE_OK ) return 10;
  sqlite3_busy_timeout(db, 100);
  for(i=0; i<25 && nowMs()<deadline; i++){
    int rc = queryTextStrict(db, "SELECT dolt_gc()", out, sizeof(out),
                             err, sizeof(err));
    if( isForbiddenRcOrMsg(rc, err) || isForbiddenRcOrMsg(rc, out) ){
      fprintf(stderr, "gc_worker forbidden rc=%d out=%s err=%s\n",
              rc, out, err);
      sqlite3_close(db);
      return 11;
    }
    sqlite3_sleep(15);
  }
  sqlite3_close(db);
  return 0;
}

static int runGcReaderChild(const char *path){
  sqlite3 *db = 0;
  sqlite3_int64 deadline = nowMs() + 2500;
  int i;
  char out[256];
  char err[256];
  char sql[256];
  if( reopenDb(path, &db)!=SQLITE_OK ) return 20;
  sqlite3_busy_timeout(db, 100);
  for(i=0; i<30 && nowMs()<deadline; i++){
    int rc;
    int inTxn = 0;
    rc = execSqlStrict(db, "BEGIN", err, sizeof(err));
    if( isForbiddenRcOrMsg(rc, err) ){
      fprintf(stderr, "gc_reader BEGIN forbidden rc=%d err=%s\n", rc, err);
      sqlite3_close(db);
      return 21;
    }
    if( rc==SQLITE_OK ) inTxn = 1;
    if( inTxn ){
      rc = queryTextStrict(db, "SELECT count(*) FROM gc_t",
                           out, sizeof(out), err, sizeof(err));
      if( isForbiddenRcOrMsg(rc, err) ){
        fprintf(stderr, "gc_reader count forbidden rc=%d err=%s\n", rc, err);
        sqlite3_close(db);
        return 22;
      }
      sqlite3_sleep(10);
      rc = queryTextStrict(db, "SELECT count(*) FROM dolt_branches",
                           out, sizeof(out), err, sizeof(err));
      if( isForbiddenRcOrMsg(rc, err) ){
        fprintf(stderr, "gc_reader branches forbidden rc=%d err=%s\n", rc, err);
        sqlite3_close(db);
        return 23;
      }
      rc = execSqlStrict(db, "COMMIT", err, sizeof(err));
      if( rc!=SQLITE_OK ){
        if( isForbiddenRcOrMsg(rc, err) ){
          fprintf(stderr, "gc_reader COMMIT forbidden rc=%d err=%s\n", rc, err);
          sqlite3_close(db);
          return 24;
        }
        execSqlStrict(db, "ROLLBACK", err, sizeof(err));
      }
    }
    /* Occasionally hop onto a scratch branch that the mutator may delete
    ** right before GC runs, then return to main. */
    if( (i % 3)==0 ){
      snprintf(sql, sizeof(sql), "SELECT dolt_checkout('gc_tmp_%d')", i % 3);
      rc = queryTextStrict(db, sql, out, sizeof(out), err, sizeof(err));
      if( isForbiddenRcOrMsg(rc, err) ){
        fprintf(stderr, "gc_reader checkout tmp forbidden rc=%d err=%s\n",
                rc, err);
        sqlite3_close(db);
        return 25;
      }
      rc = queryTextStrict(db, "SELECT count(*) FROM gc_t",
                           out, sizeof(out), err, sizeof(err));
      if( isForbiddenRcOrMsg(rc, err) ){
        fprintf(stderr, "gc_reader tmp query forbidden rc=%d err=%s\n",
                rc, err);
        sqlite3_close(db);
        return 26;
      }
      rc = queryTextStrict(db, "SELECT dolt_checkout('main')",
                           out, sizeof(out), err, sizeof(err));
      if( isForbiddenRcOrMsg(rc, err) ){
        fprintf(stderr, "gc_reader checkout main forbidden rc=%d err=%s\n",
                rc, err);
        sqlite3_close(db);
        return 27;
      }
    }
    sqlite3_sleep(5);
  }
  sqlite3_close(db);
  return 0;
}

static int runGcMutatorChild(const char *path){
  sqlite3 *db = 0;
  sqlite3_int64 deadline = nowMs() + 2500;
  int i;
  char out[256];
  char err[256];
  char sql[256];
  if( reopenDb(path, &db)!=SQLITE_OK ) return 30;
  sqlite3_busy_timeout(db, 150);
  for(i=0; i<24 && nowMs()<deadline; i++){
    int bIdx = i % 3;
    int delIdx = (i + 1) % 3;
    int rc;

    snprintf(sql, sizeof(sql), "SELECT dolt_branch('gc_tmp_%d')", bIdx);
    rc = queryTextStrict(db, sql, out, sizeof(out), err, sizeof(err));
    if( isForbiddenRcOrMsg(rc, err) ){
      fprintf(stderr, "gc_mutator branch forbidden rc=%d err=%s\n", rc, err);
      sqlite3_close(db);
      return 31;
    }

    snprintf(sql, sizeof(sql), "SELECT dolt_checkout('gc_tmp_%d')", bIdx);
    rc = queryTextStrict(db, sql, out, sizeof(out), err, sizeof(err));
    if( isForbiddenRcOrMsg(rc, err) ){
      fprintf(stderr, "gc_mutator checkout forbidden rc=%d err=%s\n", rc, err);
      sqlite3_close(db);
      return 32;
    }

    if( rc==SQLITE_OK ){
      snprintf(sql, sizeof(sql),
               "INSERT OR REPLACE INTO gc_t VALUES(%d, 'tmp', 'v_%d')",
               5000 + i*2, i);
      rc = execSqlStrict(db, sql, err, sizeof(err));
      if( isForbiddenRcOrMsg(rc, err) ){
        fprintf(stderr, "gc_mutator insert1 forbidden rc=%d err=%s\n", rc, err);
        sqlite3_close(db);
        return 33;
      }
      rc = queryTextStrict(db, "SELECT dolt_commit('-A','-m','tmp c1')",
                           out, sizeof(out), err, sizeof(err));
      if( isForbiddenRcOrMsg(rc, err) ){
        fprintf(stderr, "gc_mutator commit1 forbidden rc=%d err=%s\n", rc, err);
        sqlite3_close(db);
        return 34;
      }
      snprintf(sql, sizeof(sql),
               "INSERT OR REPLACE INTO gc_t VALUES(%d, 'tmp', 'v2_%d')",
               5001 + i*2, i);
      rc = execSqlStrict(db, sql, err, sizeof(err));
      if( isForbiddenRcOrMsg(rc, err) ){
        fprintf(stderr, "gc_mutator insert2 forbidden rc=%d err=%s\n", rc, err);
        sqlite3_close(db);
        return 35;
      }
      rc = queryTextStrict(db, "SELECT dolt_commit('-A','-m','tmp c2')",
                           out, sizeof(out), err, sizeof(err));
      if( isForbiddenRcOrMsg(rc, err) ){
        fprintf(stderr, "gc_mutator commit2 forbidden rc=%d err=%s\n", rc, err);
        sqlite3_close(db);
        return 36;
      }
      rc = queryTextStrict(db, "SELECT dolt_reset('--hard','HEAD~1')",
                           out, sizeof(out), err, sizeof(err));
      if( isForbiddenRcOrMsg(rc, err) ){
        fprintf(stderr, "gc_mutator reset forbidden rc=%d err=%s\n", rc, err);
        sqlite3_close(db);
        return 37;
      }
    }

    rc = queryTextStrict(db, "SELECT dolt_checkout('main')",
                         out, sizeof(out), err, sizeof(err));
    if( isForbiddenRcOrMsg(rc, err) ){
      fprintf(stderr, "gc_mutator checkout main forbidden rc=%d err=%s\n",
              rc, err);
      sqlite3_close(db);
      return 38;
    }
    if( rc==SQLITE_OK && (i % 4)==0 ){
      snprintf(sql, sizeof(sql),
               "INSERT OR REPLACE INTO gc_t VALUES(%d, 'main', 'm_%d')",
               3000 + i, i);
      rc = execSqlStrict(db, sql, err, sizeof(err));
      if( isForbiddenRcOrMsg(rc, err) ){
        fprintf(stderr, "gc_mutator main insert forbidden rc=%d err=%s\n",
                rc, err);
        sqlite3_close(db);
        return 39;
      }
      rc = queryTextStrict(db, "SELECT dolt_commit('-A','-m','main c')",
                           out, sizeof(out), err, sizeof(err));
      if( isForbiddenRcOrMsg(rc, err) ){
        fprintf(stderr, "gc_mutator main commit forbidden rc=%d err=%s\n",
                rc, err);
        sqlite3_close(db);
        return 40;
      }
    }

    snprintf(sql, sizeof(sql), "SELECT dolt_branch('-D','gc_tmp_%d')", delIdx);
    rc = queryTextStrict(db, sql, out, sizeof(out), err, sizeof(err));
    if( isForbiddenRcOrMsg(rc, err) ){
      fprintf(stderr, "gc_mutator delete branch forbidden rc=%d err=%s\n",
              rc, err);
      sqlite3_close(db);
      return 41;
    }
    sqlite3_sleep(5);
  }
  sqlite3_close(db);
  return 0;
}

static void runConcurrentGcPeerStress(void){
  const char *path = DOLTLITE_TEST_TMPDIR "/test_vc_gc_peer_stress.db";
  sqlite3 *dbPeer = 0;
  sqlite3 *dbGc = 0;
  sqlite3 *db = 0;
  char out[256];
  char err[256];
  pid_t pids[3];
  int status;
  int rc;
  int i;
  int count = 0;

  startPhase();
  check("gc_peer_setup", setupGcPeerDb(path)==SQLITE_OK);

  /* Phase 1A: Deterministic deleted-branch + dolt_gc() with open peer. */
  check("gc_peer_open_peer", sqlite3_open(path, &dbPeer)==SQLITE_OK);
  check("gc_peer_open_gc", sqlite3_open(path, &dbGc)==SQLITE_OK);
  sqlite3_busy_timeout(dbPeer, 5000);
  sqlite3_busy_timeout(dbGc, 5000);

  rc = queryTextStrict(dbPeer, "SELECT dolt_checkout('ephemeral')",
                       out, sizeof(out), err, sizeof(err));
  check("gc_peer_checkout_ephemeral", rc==SQLITE_OK);
  rc = queryIntStrict(dbPeer, "SELECT count(*) FROM gc_t",
                      &count, err, sizeof(err));
  check("gc_peer_ephemeral_rows", rc==SQLITE_OK && count==21);

  /* Hold an open read transaction on dbPeer while dbGc deletes ephemeral
  ** and attempts dolt_gc(). */
  check("gc_peer_begin_read",
        execSqlStrict(dbPeer, "BEGIN", err, sizeof(err))==SQLITE_OK);
  check("gc_peer_read_in_txn",
        queryIntStrict(dbPeer, "SELECT count(*) FROM gc_t",
                       &count, err, sizeof(err))==SQLITE_OK && count==21);
  rc = queryTextStrict(dbGc, "SELECT dolt_branch('-D','ephemeral')",
                       out, sizeof(out), err, sizeof(err));
  check("gc_peer_delete_ephemeral",
        rc==SQLITE_OK && !isForbiddenRcOrMsg(rc, err));

  sqlite3_busy_timeout(dbGc, 100);
  rc = queryTextStrict(dbGc, "SELECT dolt_gc()",
                       out, sizeof(out), err, sizeof(err));
  check("gc_peer_gc_while_reader_open_no_forbidden",
        !isForbiddenRcOrMsg(rc, err) && !isForbiddenRcOrMsg(rc, out));
  sqlite3_busy_timeout(dbGc, 5000);

  check("gc_peer_commit_read",
        execSqlStrict(dbPeer, "COMMIT", err, sizeof(err))==SQLITE_OK);

  /* Now run GC to completion after reader releases its read txn. */
  rc = queryTextStrictRetry(dbGc, "SELECT dolt_gc()",
                            out, sizeof(out), err, sizeof(err));
  check("gc_peer_gc_after_delete_ok",
        rc==SQLITE_OK && !isForbiddenRcOrMsg(rc, err));

  /* dbPeer is still pointed at the deleted+GC'd branch 'ephemeral'.
  ** Operations must NEVER return SQLITE_CORRUPT or raw SQLITE_NOTFOUND. */
  rc = queryIntStrict(dbPeer, "SELECT count(*) FROM gc_t",
                      &count, err, sizeof(err));
  check("gc_peer_query_deleted_branch_no_forbidden",
        !isForbiddenRcOrMsg(rc, err));
  rc = execSqlStrict(dbPeer,
                     "INSERT INTO gc_t VALUES(2001, 'after_del', 'x')",
                     err, sizeof(err));
  check("gc_peer_insert_deleted_branch_no_forbidden",
        !isForbiddenRcOrMsg(rc, err));
  rc = queryTextStrict(dbPeer, "SELECT dolt_commit('-A','-m','after_del')",
                       out, sizeof(out), err, sizeof(err));
  check("gc_peer_commit_deleted_branch_no_forbidden",
        !isForbiddenRcOrMsg(rc, err));

  /* Recover by switching back to main. */
  rc = queryTextStrictRetry(dbPeer, "SELECT dolt_connect_branch('main')",
                            out, sizeof(out), err, sizeof(err));
  check("gc_peer_recover_to_main",
        rc==SQLITE_OK && !isForbiddenRcOrMsg(rc, err));
  rc = queryTextStrict(dbPeer, "PRAGMA integrity_check",
                       out, sizeof(out), err, sizeof(err));
  check("gc_peer_integrity_after_phase1a",
        rc==SQLITE_OK && strcmp(out, "ok")==0);

  sqlite3_close(dbPeer);
  sqlite3_close(dbGc);

  /* Phase 1B: Multi-process concurrent GC + reader + ref/commit/reset. */
  startPhase();
  pids[0] = fork();
  if( pids[0]==0 ) _exit(runGcWorkerChild(path));
  pids[1] = fork();
  if( pids[1]==0 ) _exit(runGcReaderChild(path));
  pids[2] = fork();
  if( pids[2]==0 ) _exit(runGcMutatorChild(path));

  for(i=0; i<3; i++){
    check("gc_peer_fork_ok", pids[i]>=0);
    if( pids[i]<0 ) continue;
    status = 0;
    waitpid(pids[i], &status, 0);
    check("gc_peer_child_clean",
          WIFEXITED(status) && WEXITSTATUS(status)==0);
  }

  /* Verify final GC and PRAGMA integrity_check on every surviving branch. */
  startPhase();
  check("gc_peer_verify_open", sqlite3_open(path, &db)==SQLITE_OK);
  sqlite3_busy_timeout(db, 5000);
  rc = queryTextStrictRetry(db, "SELECT dolt_gc()",
                            out, sizeof(out), err, sizeof(err));
  check("gc_peer_final_gc_ok",
        rc==SQLITE_OK && !isForbiddenRcOrMsg(rc, err));

  {
    sqlite3_stmt *stmt = 0;
    char branches[32][64];
    int nBranches = 0;
    int sawMain = 0;
    int sawKeep = 0;
    rc = sqlite3_prepare_v2(db, "SELECT name FROM dolt_branches ORDER BY name",
                            -1, &stmt, 0);
    check("gc_peer_list_branches", rc==SQLITE_OK);
    while( rc==SQLITE_OK && sqlite3_step(stmt)==SQLITE_ROW && nBranches<32 ){
      const char *zName = (const char*)sqlite3_column_text(stmt, 0);
      if( zName ){
        snprintf(branches[nBranches], sizeof(branches[nBranches]), "%s", zName);
        if( strcmp(zName, "main")==0 ) sawMain = 1;
        if( strcmp(zName, "keep_b")==0 ) sawKeep = 1;
        nBranches++;
      }
    }
    sqlite3_finalize(stmt);
    check("gc_peer_main_and_keep_survive", sawMain && sawKeep);

    for(i=0; i<nBranches; i++){
      char sql[256];
      snprintf(sql, sizeof(sql), "SELECT dolt_checkout('%.63s')", branches[i]);
      rc = queryTextStrict(db, sql, out, sizeof(out), err, sizeof(err));
      check("gc_peer_verify_checkout_surviving",
            rc==SQLITE_OK && !isForbiddenRcOrMsg(rc, err));
      rc = queryTextStrict(db, "PRAGMA integrity_check",
                           out, sizeof(out), err, sizeof(err));
      check("gc_peer_verify_branch_integrity",
            rc==SQLITE_OK && strcmp(out, "ok")==0);
    }
    rc = queryTextStrict(db, "SELECT dolt_checkout('keep_b')",
                         out, sizeof(out), err, sizeof(err));
    check("gc_peer_keep_b_checkout", rc==SQLITE_OK);
    rc = queryIntStrict(db, "SELECT count(*) FROM gc_t WHERE id=1000",
                        &count, err, sizeof(err));
    check("gc_peer_keep_b_row_intact", rc==SQLITE_OK && count==1);
  }

  sqlite3_close(db);
  cleanupDb(path);
}

/* =========================================================================
** Suite 2: Concurrent sqlite3_backup racing writes, branch-tip moves, GC
** ========================================================================= */
static int setupBackupSrcDb(const char *path, char *zBaseHash, int nBaseHash){
  sqlite3 *db = 0;
  int rc;
  char err[256];
  cleanupDb(path);
  rc = sqlite3_open(path, &db);
  if( rc!=SQLITE_OK ) return rc;
  sqlite3_busy_timeout(db, 5000);
  rc = execSql(db,
    "CREATE TABLE bt(id INTEGER PRIMARY KEY, val TEXT);"
    "CREATE VIRTUAL TABLE bf USING fts5(body);"
    "CREATE VIRTUAL TABLE bv USING vec1(vector);"
    "CREATE TABLE bm(id INTEGER PRIMARY KEY, v BLOB);"
    "INSERT INTO bt VALUES(1,'a'),(2,'b'),(3,'c'),(4,'d');"
    "INSERT INTO bf(rowid, body) VALUES"
    "  (1, 'alpha fourdim'), (2, 'beta fourdim');"
    "INSERT INTO bv(rowid, vector) VALUES"
    "  (1, " V4_1 "), (2, " V4_2 "), (3, " V4_3 "), (4, " V4_4 "),"
    "  (5, " V4_1 "), (6, " V4_2 "), (7, " V4_3 "), (8, " V4_4 ");"
    "INSERT INTO bm SELECT 1,"
    "  vec1_train(vector, '{nbucket: 2, distance: \"l2\"}') FROM bv_base;"
    "INSERT INTO bv(cmd, arg) VALUES ('rebuild', (SELECT v FROM bm));"
    "SELECT dolt_commit('-A','-m','src base 4d');");
  if( rc==SQLITE_OK ){
    rc = queryTextStrict(db, "SELECT dolt_hashof('main')",
                         zBaseHash, nBaseHash, err, sizeof(err));
  }
  sqlite3_close(db);
  return rc;
}

static int setupBackupDst2dDb(const char *path){
  sqlite3 *db = 0;
  int rc;
  cleanupDb(path);
  rc = sqlite3_open(path, &db);
  if( rc!=SQLITE_OK ) return rc;
  sqlite3_busy_timeout(db, 5000);
  /* Identical sqlite_master as source, but 2-dim trained vec1 model. */
  rc = execSql(db,
    "CREATE TABLE bt(id INTEGER PRIMARY KEY, val TEXT);"
    "CREATE VIRTUAL TABLE bf USING fts5(body);"
    "CREATE VIRTUAL TABLE bv USING vec1(vector);"
    "CREATE TABLE bm(id INTEGER PRIMARY KEY, v BLOB);"
    "INSERT INTO bt VALUES(10,'stale');"
    "INSERT INTO bf(rowid, body) VALUES (10, 'stale twodim');"
    "INSERT INTO bv(rowid, vector) VALUES"
    "  (10, " V2_1 "), (20, " V2_2 "), (30, " V2_3 "), (40, " V2_4 "),"
    "  (50, " V2_1 "), (60, " V2_2 "), (70, " V2_3 "), (80, " V2_4 ");"
    "INSERT INTO bm SELECT 1,"
    "  vec1_train(vector, '{nbucket: 2, distance: \"l2\"}') FROM bv_base;"
    "INSERT INTO bv(cmd, arg) VALUES ('rebuild', (SELECT v FROM bm));"
    "SELECT dolt_commit('-A','-m','dst stale 2d');");
  sqlite3_close(db);
  return rc;
}

static int runBackupMutatorChild(
  const char *path,
  const char *zBaseHash,
  int stopFd
){
  sqlite3 *db = 0;
  sqlite3_int64 deadline = nowMs() + 5000;
  int i;
  char out[256];
  char err[256];
  char sql[512];
  fcntl(stopFd, F_SETFL, O_NONBLOCK);
  if( reopenDb(path, &db)!=SQLITE_OK ) return 50;
  sqlite3_busy_timeout(db, 100);
  for(i=0; i<60 && nowMs()<deadline; i++){
    int rc;
    if( pipeClosed(stopFd) ) break;

    snprintf(sql, sizeof(sql),
             "INSERT OR REPLACE INTO bt VALUES(%d, 'mut_%d')", 100+i, i);
    rc = execSqlStrict(db, sql, err, sizeof(err));
    if( isForbiddenRcOrMsg(rc, err) ){
      fprintf(stderr, "backup_mutator bt insert forbidden rc=%d err=%s\n",
              rc, err);
      sqlite3_close(db);
      return 51;
    }
    snprintf(sql, sizeof(sql),
             "INSERT OR REPLACE INTO bf(rowid, body) VALUES(%d, 'fourdim mut_%d')",
             100+i, i);
    rc = execSqlStrict(db, sql, err, sizeof(err));
    if( isForbiddenRcOrMsg(rc, err) ){
      fprintf(stderr, "backup_mutator bf insert forbidden rc=%d err=%s\n",
              rc, err);
      sqlite3_close(db);
      return 52;
    }
    snprintf(sql, sizeof(sql),
             "INSERT OR REPLACE INTO bv(rowid, vector) VALUES(%d, " V4_1 ")",
             100+i);
    rc = execSqlStrict(db, sql, err, sizeof(err));
    if( isForbiddenRcOrMsg(rc, err) ){
      fprintf(stderr, "backup_mutator bv insert forbidden rc=%d err=%s\n",
              rc, err);
      sqlite3_close(db);
      return 53;
    }
    rc = queryTextStrict(db, "SELECT dolt_commit('-A','-m','mut step')",
                         out, sizeof(out), err, sizeof(err));
    if( isForbiddenRcOrMsg(rc, err) ){
      fprintf(stderr, "backup_mutator commit forbidden rc=%d err=%s\n",
              rc, err);
      sqlite3_close(db);
      return 54;
    }

    if( (i % 3)==2 ){
      /* Branch create + delete + dolt_gc() racing backup. */
      rc = queryTextStrict(db, "SELECT dolt_branch('bak_scratch')",
                           out, sizeof(out), err, sizeof(err));
      if( isForbiddenRcOrMsg(rc, err) ){
        fprintf(stderr, "backup_mutator branch forbidden rc=%d err=%s\n",
                rc, err);
        sqlite3_close(db);
        return 55;
      }
      rc = queryTextStrict(db, "SELECT dolt_branch('-D','bak_scratch')",
                           out, sizeof(out), err, sizeof(err));
      if( isForbiddenRcOrMsg(rc, err) ){
        fprintf(stderr, "backup_mutator del branch forbidden rc=%d err=%s\n",
                rc, err);
        sqlite3_close(db);
        return 56;
      }
      rc = queryTextStrict(db, "SELECT dolt_gc()",
                           out, sizeof(out), err, sizeof(err));
      if( isForbiddenRcOrMsg(rc, err) ){
        fprintf(stderr, "backup_mutator gc forbidden rc=%d err=%s\n",
                rc, err);
        sqlite3_close(db);
        return 57;
      }
    }

    if( (i % 4)==3 ){
      /* Move main branch tip back to base 4-dim commit. */
      snprintf(sql, sizeof(sql), "SELECT dolt_reset('--hard','%s')", zBaseHash);
      rc = queryTextStrict(db, sql, out, sizeof(out), err, sizeof(err));
      if( isForbiddenRcOrMsg(rc, err) ){
        fprintf(stderr, "backup_mutator reset forbidden rc=%d err=%s\n",
                rc, err);
        sqlite3_close(db);
        return 58;
      }
    }
    sqlite3_sleep(8);
  }
  sqlite3_close(db);
  return 0;
}

static void runConcurrentBackupVtabStress(void){
  const char *srcPath = DOLTLITE_TEST_TMPDIR "/test_vc_backup_vtab_src.db";
  const char *dstPath = DOLTLITE_TEST_TMPDIR "/test_vc_backup_vtab_dst.db";
  char baseHash[64];
  int stopPipe[2];
  pid_t pid;
  int status = 0;
  int round;

  startPhase();
  baseHash[0] = 0;
  check("backup_vtab_setup_src",
        setupBackupSrcDb(srcPath, baseHash, sizeof(baseHash))==SQLITE_OK
        && strlen(baseHash)==40);
  check("backup_vtab_pipe", pipe(stopPipe)==0);
  pid = fork();
  check("backup_vtab_fork", pid>=0);
  if( pid==0 ){
    close(stopPipe[1]);
    _exit(runBackupMutatorChild(srcPath, baseHash, stopPipe[0]));
  }
  close(stopPipe[0]);

  for(round=0; round<6 && pid>0; round++){
    sqlite3 *src = 0;
    sqlite3 *dst = 0;
    sqlite3 *dstPeer = 0;
    sqlite3_backup *pBackup = 0;
    Budget budget;
    char out[256];
    char err[256];
    int knnRow = 0;
    int ftsCount = 0;
    int rc;

    check("backup_vtab_setup_dst", setupBackupDst2dDb(dstPath)==SQLITE_OK);
    check("backup_vtab_open_dst", sqlite3_open(dstPath, &dst)==SQLITE_OK);
    check("backup_vtab_open_dst_peer",
          sqlite3_open(dstPath, &dstPeer)==SQLITE_OK);
    sqlite3_busy_timeout(dst, 5000);
    sqlite3_busy_timeout(dstPeer, 5000);

    /* Connect vec1 on both dst and dstPeer so both cache the 2-dim model. */
    rc = queryIntStrict(dst,
      "SELECT rowid FROM bv(" V2_2 ", '{k: 1, nprobe: 2}')",
      &knnRow, err, sizeof(err));
    check("backup_vtab_dst_cached_2d",
          rc==SQLITE_OK && (knnRow==20 || knnRow==60));
    rc = queryIntStrict(dstPeer,
      "SELECT rowid FROM bv(" V2_2 ", '{k: 1, nprobe: 2}')",
      &knnRow, err, sizeof(err));
    check("backup_vtab_dst_peer_cached_2d",
          rc==SQLITE_OK && (knnRow==20 || knnRow==60));

    rc = reopenDb(srcPath, &src);
    check("backup_vtab_open_src", rc==SQLITE_OK);

    pBackup = sqlite3_backup_init(dst, "main", src, "main");
    check("backup_vtab_init", pBackup!=0);
    if( pBackup ){
      budgetStart(&budget);
      do {
        rc = sqlite3_backup_step(pBackup, -1);
        if( rc==SQLITE_BUSY || rc==SQLITE_LOCKED ){
          sqlite3_sleep(5);
        }
      } while( (rc==SQLITE_OK || rc==SQLITE_BUSY || rc==SQLITE_LOCKED)
               && budgetLive(&budget) );
      check("backup_vtab_step_done",
            rc==SQLITE_DONE && !isForbiddenRcOrMsg(rc, sqlite3_errmsg(dst)));
      rc = sqlite3_backup_finish(pBackup);
      check("backup_vtab_finish_ok", rc==SQLITE_OK);
    }

    /* Verify destination DB integrity, FTS5 integrity, and 4-dim vec1 KNN
    ** on both dst and dstPeer (confirming stale 2-dim model was evicted). */
    rc = queryTextStrict(dst, "PRAGMA integrity_check",
                         out, sizeof(out), err, sizeof(err));
    check("backup_vtab_dst_integrity",
          rc==SQLITE_OK && strcmp(out, "ok")==0);
    rc = execSqlStrict(dst, "INSERT INTO bf(bf) VALUES('integrity-check')",
                       err, sizeof(err));
    check("backup_vtab_dst_fts5_integrity", rc==SQLITE_OK);
    rc = queryIntStrict(dst,
      "SELECT count(*) FROM bf WHERE bf MATCH 'fourdim'",
      &ftsCount, err, sizeof(err));
    check("backup_vtab_dst_fts5_match", rc==SQLITE_OK && ftsCount>=2);
    knnRow = 0;
    rc = queryIntStrict(dst,
      "SELECT rowid FROM bv(" V4_3 ", '{k: 1, nprobe: 2}')",
      &knnRow, err, sizeof(err));
    check("backup_vtab_dst_4d_knn",
          rc==SQLITE_OK && (knnRow==3 || knnRow==7));

    rc = queryTextStrict(dstPeer, "PRAGMA integrity_check",
                         out, sizeof(out), err, sizeof(err));
    if( rc!=SQLITE_OK || strcmp(out, "ok")!=0 ){
      fprintf(stderr, "backup_vtab_peer_integrity rc=%d out=%s err=%s\n",
              rc, out, err);
    }
    check("backup_vtab_peer_integrity",
          rc==SQLITE_OK && strcmp(out, "ok")==0);
    rc = execSqlStrict(dstPeer, "INSERT INTO bf(bf) VALUES('integrity-check')",
                       err, sizeof(err));
    check("backup_vtab_peer_fts5_integrity", rc==SQLITE_OK);
    knnRow = 0;
    rc = queryIntStrict(dstPeer,
      "SELECT rowid FROM bv(" V4_4 ", '{k: 1, nprobe: 2}')",
      &knnRow, err, sizeof(err));
    check("backup_vtab_peer_4d_knn",
          rc==SQLITE_OK && (knnRow==4 || knnRow==8));

    sqlite3_close(src);
    sqlite3_close(dstPeer);
    sqlite3_close(dst);
  }

  close(stopPipe[1]);
  if( pid>0 ) waitpid(pid, &status, 0);
  check("backup_vtab_mutator_clean",
        pid>0 && WIFEXITED(status) && WEXITSTATUS(status)==0);
  cleanupDb(srcPath);
  cleanupDb(dstPath);
}

/* =========================================================================
** Suite 3: Peer connection FTS5 + vec1 reload across branch-tip moves
** ========================================================================= */
static int setupPeerVtabReloadDb(
  const char *path,
  char *zC0,
  int nC0,
  char *zC2d,
  int nC2d
){
  sqlite3 *db = 0;
  int rc;
  char err[256];
  cleanupDb(path);
  rc = sqlite3_open(path, &db);
  if( rc!=SQLITE_OK ) return rc;
  sqlite3_busy_timeout(db, 5000);
  rc = execSql(db,
    "CREATE VIRTUAL TABLE pv USING vec1(vector);"
    "CREATE TABLE pm(id INTEGER PRIMARY KEY, v BLOB);"
    "CREATE VIRTUAL TABLE pf USING fts5(body);"
    "SELECT dolt_commit('-A','-m','c0 empty');");
  if( rc==SQLITE_OK ){
    rc = queryTextStrict(db, "SELECT dolt_hashof('main')",
                         zC0, nC0, err, sizeof(err));
  }
  if( rc==SQLITE_OK ){
    rc = execSql(db,
      "SELECT dolt_checkout('-b', 'b4d');"
      "INSERT INTO pv(rowid, vector) VALUES"
      "  (10, " V4_1 "), (20, " V4_2 "), (30, " V4_3 "), (40, " V4_4 "),"
      "  (50, " V4_1 "), (60, " V4_2 "), (70, " V4_3 "), (80, " V4_4 ");"
      "INSERT INTO pm SELECT 1,"
      "  vec1_train(vector, '{nbucket: 2, distance: \"l2\"}') FROM pv_base;"
      "INSERT INTO pv(cmd, arg) VALUES ('rebuild', (SELECT v FROM pm));"
      "INSERT INTO pf(rowid, body) VALUES"
      "  (10, 'fourdim alpha'), (20, 'fourdim beta');"
      "SELECT dolt_commit('-A','-m','c4d');"

      "SELECT dolt_checkout('main');"
      "INSERT INTO pv(rowid, vector) VALUES"
      "  (1, " V2_1 "), (2, " V2_2 "), (3, " V2_3 "), (4, " V2_4 "),"
      "  (5, " V2_1 "), (6, " V2_2 "), (7, " V2_3 "), (8, " V2_4 ");"
      "INSERT INTO pm SELECT 1,"
      "  vec1_train(vector, '{nbucket: 2, distance: \"l2\"}') FROM pv_base;"
      "INSERT INTO pv(cmd, arg) VALUES ('rebuild', (SELECT v FROM pm));"
      "INSERT INTO pf(rowid, body) VALUES"
      "  (1, 'twodim alpha'), (2, 'twodim beta');"
      "SELECT dolt_commit('-A','-m','c2d');");
  }
  if( rc==SQLITE_OK ){
    rc = queryTextStrict(db, "SELECT dolt_hashof('main')",
                         zC2d, nC2d, err, sizeof(err));
  }
  sqlite3_close(db);
  return rc;
}

static int runVtabTipFlipperChild(
  const char *path,
  const char *zC0,
  const char *zC2d
){
  sqlite3 *db = 0;
  sqlite3_int64 deadline = nowMs() + 3000;
  int i;
  char out[256];
  char err[256];
  char sql[256];
  if( reopenDb(path, &db)!=SQLITE_OK ) return 60;
  sqlite3_busy_timeout(db, 150);
  for(i=0; i<30 && nowMs()<deadline; i++){
    int rc;
    if( (i % 3)==0 ){
      rc = queryTextStrict(db, "SELECT dolt_reset('--hard','b4d')",
                           out, sizeof(out), err, sizeof(err));
    }else if( (i % 3)==1 ){
      snprintf(sql, sizeof(sql), "SELECT dolt_reset('--hard','%s')", zC2d);
      rc = queryTextStrict(db, sql, out, sizeof(out), err, sizeof(err));
    }else{
      snprintf(sql, sizeof(sql), "SELECT dolt_reset('--hard','%s')", zC0);
      rc = queryTextStrict(db, sql, out, sizeof(out), err, sizeof(err));
      if( isForbiddenRcOrMsg(rc, err) ){
        fprintf(stderr, "vtab_flipper reset c0 forbidden rc=%d err=%s\n",
                rc, err);
        sqlite3_close(db);
        return 61;
      }
      if( rc==SQLITE_OK ){
        rc = queryTextStrict(db, "SELECT dolt_merge('b4d')",
                             out, sizeof(out), err, sizeof(err));
      }
    }
    if( isForbiddenRcOrMsg(rc, err) ){
      fprintf(stderr, "vtab_flipper step %d forbidden rc=%d err=%s\n",
              i, rc, err);
      sqlite3_close(db);
      return 62;
    }
    sqlite3_sleep(10);
  }
  sqlite3_close(db);
  return 0;
}

static void runPeerVtabReloadStress(void){
  const char *path = DOLTLITE_TEST_TMPDIR "/test_vc_peer_vtab_reload.db";
  char c0Hash[64];
  char c2dHash[64];
  char sql[256];
  char out[256];
  char err[256];
  sqlite3 *dbA = 0;
  sqlite3 *dbB = 0;
  pid_t pid;
  int status = 0;
  int rc;
  int knnRow = 0;
  int n4 = 0;
  int n2 = 0;
  int nVerifiedSnapshots = 0;
  int nBadSnapshots = 0;

  startPhase();
  c0Hash[0] = 0;
  c2dHash[0] = 0;
  check("peer_vtab_setup",
        setupPeerVtabReloadDb(path, c0Hash, sizeof(c0Hash),
                              c2dHash, sizeof(c2dHash))==SQLITE_OK
        && strlen(c0Hash)==40 && strlen(c2dHash)==40);

  /* Phase 3A: Deterministic lockstep branch-tip moves across two connections. */
  check("peer_vtab_open_a", sqlite3_open(path, &dbA)==SQLITE_OK);
  check("peer_vtab_open_b", sqlite3_open(path, &dbB)==SQLITE_OK);
  sqlite3_busy_timeout(dbA, 5000);
  sqlite3_busy_timeout(dbB, 5000);

  /* Connect both pv (2-dim) and pf (FTS5) on dbA. */
  rc = queryIntStrict(dbA,
    "SELECT rowid FROM pv(" V2_2 ", '{k: 1, nprobe: 2}')",
    &knnRow, err, sizeof(err));
  check("peer_vtab_initial_2d_knn",
        rc==SQLITE_OK && (knnRow==2 || knnRow==6));
  rc = queryIntStrict(dbA,
    "SELECT count(*) FROM pf WHERE pf MATCH 'twodim'",
    &n2, err, sizeof(err));
  check("peer_vtab_initial_fts5", rc==SQLITE_OK && n2==2);

  /* dbB resets main -> b4d (4-dim model, identical sqlite_master). */
  check("peer_vtab_b_reset_4d",
        queryTextStrict(dbB, "SELECT dolt_reset('--hard','b4d')",
                        out, sizeof(out), err, sizeof(err))==SQLITE_OK);
  knnRow = 0;
  rc = queryIntStrict(dbA,
    "SELECT rowid FROM pv(" V4_3 ", '{k: 1, nprobe: 2}')",
    &knnRow, err, sizeof(err));
  if( rc!=SQLITE_OK || (knnRow!=30 && knnRow!=70) ){
    fprintf(stderr, "peer_vtab_a_after_reset_4d_knn rc=%d knnRow=%d err=%s\n",
            rc, knnRow, err);
  }
  check("peer_vtab_a_after_reset_4d_knn",
        rc==SQLITE_OK && (knnRow==30 || knnRow==70));
  rc = queryIntStrict(dbA,
    "SELECT count(*) FROM pf WHERE pf MATCH 'fourdim'",
    &n4, err, sizeof(err));
  rc = rc==SQLITE_OK
     ? queryIntStrict(dbA, "SELECT count(*) FROM pf WHERE pf MATCH 'twodim'",
                      &n2, err, sizeof(err))
     : rc;
  check("peer_vtab_a_after_reset_4d_fts5", rc==SQLITE_OK && n4==2 && n2==0);
  check("peer_vtab_a_after_reset_4d_fts5_check",
        execSqlStrict(dbA, "INSERT INTO pf(pf) VALUES('integrity-check')",
                      err, sizeof(err))==SQLITE_OK);

  /* dbB resets main -> c2d (2-dim model). */
  snprintf(sql, sizeof(sql), "SELECT dolt_reset('--hard','%s')", c2dHash);
  check("peer_vtab_b_reset_2d",
        queryTextStrict(dbB, sql, out, sizeof(out), err, sizeof(err))==SQLITE_OK);
  knnRow = 0;
  rc = queryIntStrict(dbA,
    "SELECT rowid FROM pv(" V2_1 ", '{k: 1, nprobe: 2}')",
    &knnRow, err, sizeof(err));
  check("peer_vtab_a_after_reset_2d_knn",
        rc==SQLITE_OK && (knnRow==1 || knnRow==5));
  rc = queryIntStrict(dbA,
    "SELECT count(*) FROM pf WHERE pf MATCH 'twodim'",
    &n2, err, sizeof(err));
  rc = rc==SQLITE_OK
     ? queryIntStrict(dbA, "SELECT count(*) FROM pf WHERE pf MATCH 'fourdim'",
                      &n4, err, sizeof(err))
     : rc;
  check("peer_vtab_a_after_reset_2d_fts5", rc==SQLITE_OK && n2==2 && n4==0);

  /* dbB resets main -> c0 and fast-forward merges b4d. */
  snprintf(sql, sizeof(sql), "SELECT dolt_reset('--hard','%s')", c0Hash);
  check("peer_vtab_b_reset_c0",
        queryTextStrict(dbB, sql, out, sizeof(out), err, sizeof(err))==SQLITE_OK);
  check("peer_vtab_b_ff_merge_4d",
        queryTextStrict(dbB, "SELECT dolt_merge('b4d')",
                        out, sizeof(out), err, sizeof(err))==SQLITE_OK);
  knnRow = 0;
  rc = queryIntStrict(dbA,
    "SELECT rowid FROM pv(" V4_4 ", '{k: 1, nprobe: 2}')",
    &knnRow, err, sizeof(err));
  check("peer_vtab_a_after_merge_4d_knn",
        rc==SQLITE_OK && (knnRow==40 || knnRow==80));
  rc = queryIntStrict(dbA,
    "SELECT count(*) FROM pf WHERE pf MATCH 'fourdim'",
    &n4, err, sizeof(err));
  check("peer_vtab_a_after_merge_4d_fts5", rc==SQLITE_OK && n4==2);

  sqlite3_close(dbB);
  dbB = 0;
  sqlite3_close(dbA);
  dbA = 0;

  /* Phase 3B: Concurrent multi-process branch-tip flips while dbA keeps its
  ** persistent FTS5 + vec1 handles open and verifies consistent snapshots. */
  startPhase();
  pid = fork();
  check("peer_vtab_fork_flipper", pid>=0);
  if( pid==0 ){
    _exit(runVtabTipFlipperChild(path, c0Hash, c2dHash));
  }

  check("peer_vtab_reopen_a", reopenDb(path, &dbA)==SQLITE_OK);
  sqlite3_busy_timeout(dbA, 150);
  {
    sqlite3_int64 deadline = nowMs() + 4000;
    int childDone = 0;
    while( !childDone && nowMs()<deadline ){
      int w = waitpid(pid, &status, WNOHANG);
      if( w==pid ){
        childDone = 1;
      }
      rc = execSqlStrict(dbA, "BEGIN", err, sizeof(err));
      if( rc!=SQLITE_OK ){
        if( isForbiddenRcOrMsg(rc, err) ){
          fprintf(stderr, "peer_vtab BEGIN forbidden rc=%d err=%s\n", rc, err);
          nBadSnapshots++;
          break;
        }
        sqlite3_sleep(3);
        continue;
      }

      n4 = -1;
      n2 = -1;
      rc = queryIntStrict(dbA,
        "SELECT count(*) FROM pf WHERE pf MATCH 'fourdim'",
        &n4, err, sizeof(err));
      if( rc==SQLITE_OK ){
        rc = queryIntStrict(dbA,
          "SELECT count(*) FROM pf WHERE pf MATCH 'twodim'",
          &n2, err, sizeof(err));
      }
      if( rc==SQLITE_OK ){
        if( n4==2 && n2==0 ){
          knnRow = 0;
          rc = queryIntStrict(dbA,
            "SELECT rowid FROM pv(" V4_3 ", '{k: 1, nprobe: 2}')",
            &knnRow, err, sizeof(err));
          if( rc==SQLITE_OK && knnRow!=30 && knnRow!=70 ){
            fprintf(stderr, "peer_vtab wrong 4d knn=%d\n", knnRow);
            nBadSnapshots++;
          }else if( rc==SQLITE_OK ){
            nVerifiedSnapshots++;
          }
        }else if( n2==2 && n4==0 ){
          knnRow = 0;
          rc = queryIntStrict(dbA,
            "SELECT rowid FROM pv(" V2_2 ", '{k: 1, nprobe: 2}')",
            &knnRow, err, sizeof(err));
          if( rc==SQLITE_OK && knnRow!=2 && knnRow!=6 ){
            fprintf(stderr, "peer_vtab wrong 2d knn=%d\n", knnRow);
            nBadSnapshots++;
          }else if( rc==SQLITE_OK ){
            nVerifiedSnapshots++;
          }
        }else if( n4==0 && n2==0 ){
          int baseCnt = -1;
          rc = queryIntStrict(dbA, "SELECT count(*) FROM pv_base",
                              &baseCnt, err, sizeof(err));
          if( rc==SQLITE_OK && baseCnt!=0 ){
            fprintf(stderr, "peer_vtab expected empty pv_base, got %d\n",
                    baseCnt);
            nBadSnapshots++;
          }else if( rc==SQLITE_OK ){
            nVerifiedSnapshots++;
          }
        }else{
          fprintf(stderr, "peer_vtab inconsistent fts5 n4=%d n2=%d\n", n4, n2);
          nBadSnapshots++;
        }
      }

      if( rc!=SQLITE_OK ){
        if( isForbiddenRcOrMsg(rc, err) || !isContentionRcOrMsg(rc, err) ){
          fprintf(stderr, "peer_vtab snapshot error rc=%d err=%s\n", rc, err);
          nBadSnapshots++;
        }
        execSqlStrict(dbA, "ROLLBACK", err, sizeof(err));
      }else{
        rc = execSqlStrict(dbA, "COMMIT", err, sizeof(err));
        if( rc!=SQLITE_OK ){
          if( isForbiddenRcOrMsg(rc, err) ){
            fprintf(stderr, "peer_vtab COMMIT forbidden rc=%d err=%s\n",
                    rc, err);
            nBadSnapshots++;
          }
          execSqlStrict(dbA, "ROLLBACK", err, sizeof(err));
        }
      }
      if( nBadSnapshots>0 ) break;
      sqlite3_sleep(3);
    }
    if( !childDone && pid>0 ){
      waitpid(pid, &status, 0);
    }
  }

  check("peer_vtab_flipper_clean",
        pid>0 && WIFEXITED(status) && WEXITSTATUS(status)==0);
  check("peer_vtab_zero_bad_snapshots", nBadSnapshots==0);
  check("peer_vtab_verified_snapshots", nVerifiedSnapshots>0);

  sqlite3_busy_timeout(dbA, 5000);
  rc = queryTextStrict(dbA, "PRAGMA integrity_check",
                       out, sizeof(out), err, sizeof(err));
  check("peer_vtab_final_integrity",
        rc==SQLITE_OK && strcmp(out, "ok")==0);
  rc = execSqlStrict(dbA, "INSERT INTO pf(pf) VALUES('integrity-check')",
                     err, sizeof(err));
  check("peer_vtab_final_fts5_integrity", rc==SQLITE_OK);

  sqlite3_close(dbA);
  cleanupDb(path);
}

int main(void){
  const char *path = DOLTLITE_TEST_TMPDIR "/test_vc_ref_mutation_stress.db";
  pid_t pids[N_WORKERS];
  int status;
  int i;

  setvbuf(stdout, 0, _IOLBF, 0);
  printf("=== VC Ref Mutation Stress Test ===\n\n");
  check("setup_db", setupDb(path)==SQLITE_OK);

  for( i=0; i<N_WORKERS; i++ ){
    pids[i] = fork();
    if( pids[i]==0 ) _exit(runWorker(path, i));
    check("fork_worker", pids[i]>=0);
  }

  for( i=0; i<N_WORKERS; i++ ){
    if( pids[i]<0 ) continue;
    status = 0;
    waitpid(pids[i], &status, 0);
    check("worker_exited_cleanly",
          WIFEXITED(status) && WEXITSTATUS(status)==0);
  }

  verifyFinalState(path);
  cleanupDb(path);
  runDefaultRenameStress();
  runAtomicMutationTests();
  runPeerCommitRetryTest();
  runConcurrentGcPeerStress();
  runConcurrentBackupVtabStress();
  runPeerVtabReloadStress();

  printf("\nResults: %d passed, %d failed out of %d tests\n",
         nPass, nFail, nPass+nFail);
  return nFail>0 ? 1 : 0;
}
