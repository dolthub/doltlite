#include <sys/types.h>
#include <sys/wait.h>
#include <unistd.h>
#include "sqlite3.h"
#include "lib/c_test_retry.h"

#define N_WORKERS 2
#define N_COMMITS_PER_WORKER 6
/* Graph lock can span a commit; 1200 attempts covers peer wait. */
#define N_OPERATION_ATTEMPTS 1200

static void checkIntAtLeast(const char *name, int rc, int actual, int minimum){
  if( rc==SQLITE_OK && actual>=minimum ){
    nPass++;
  }else{
    nFail++;
    fprintf(stderr, "FAIL: %s minimum=%d actual=%d rc=%d\n",
            name, minimum, actual, rc);
  }
}

static int isCleanWorkingTreeMsg(const char *msg){
  return msg!=0 && strstr(msg, "nothing to commit, working tree clean")!=0;
}

static int queryCommitWithRetry(sqlite3 *db, const char *sql, char *out, int nOut){
  int attempt;
  out[0] = 0;
  for( attempt=0; attempt<1000; attempt++ ){
    sqlite3_stmt *stmt = 0;
    int rc = sqlite3_prepare_v2(db, sql, -1, &stmt, 0);
    if( rc!=SQLITE_OK ){
      const char *msg = sqlite3_errmsg(db);
      if( dlIsCommitConflictMsg(msg) ){
        snprintf(out, nOut, "%s", msg);
        return rc;
      }
      if( dlIsRetryableRc(rc) || dlIsRetryableMsg(msg) ){
        sqlite3_sleep(10);
        continue;
      }
      snprintf(out, nOut, "ERROR: %s", msg);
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
    if( rc==SQLITE_DONE ){
      out[0] = 0;
      return SQLITE_OK;
    }
    if( dlIsCommitConflictMsg(sqlite3_errmsg(db)) ){
      snprintf(out, nOut, "%s", sqlite3_errmsg(db));
      return rc;
    }
    if( dlIsRetryableRc(rc) || dlIsRetryableMsg(sqlite3_errmsg(db)) ){
      sqlite3_sleep(10);
      continue;
    }
    snprintf(out, nOut, "%s", sqlite3_errmsg(db));
    return rc;
  }
  snprintf(out, nOut, "BUSY");
  return SQLITE_BUSY;
}

static int reopenDb(const char *path, sqlite3 **pDb){
  int rc;
  if( *pDb ){
    sqlite3_close(*pDb);
    *pDb = 0;
  }
  rc = sqlite3_open(path, pDb);
  if( rc==SQLITE_OK ){
    sqlite3_busy_timeout(*pDb, 5000);
  }
  return rc;
}

static int setupDb(const char *path){
  sqlite3 *db = 0;
  int rc;
  int worker;

  dlTestRemoveDb(path);
  rc = sqlite3_open(path, &db);
  if( rc!=SQLITE_OK ) return rc;
  sqlite3_busy_timeout(db, 5000);

  rc = dlExecSql(db, "CREATE TABLE vc_rows(id INTEGER PRIMARY KEY, branch TEXT, seq INT)");
  if( rc==SQLITE_OK ){
    rc = dlExecSql(db, "INSERT INTO vc_rows VALUES(0, 'main', 0)");
  }
  if( rc==SQLITE_OK ){
    rc = dlExecSql(db, "SELECT dolt_commit('-A','-m','vc init')");
  }
  for( worker=0; rc==SQLITE_OK && worker<N_WORKERS; worker++ ){
    char sql[128];
    snprintf(sql, sizeof(sql), "SELECT dolt_branch('worker%d')", worker);
    rc = dlExecSql(db, sql);
  }

  sqlite3_close(db);
  return rc;
}

static int runWorker(const char *path, int worker){
  sqlite3 *db = 0;
  char branch[32];
  char sql[256];
  char buf[256];
  int rc;
  int i;
  int branchCount = 0;

  snprintf(branch, sizeof(branch), "worker%d", worker);
  rc = sqlite3_open(path, &db);
  if( rc!=SQLITE_OK ) return 10;
  sqlite3_busy_timeout(db, 5000);

  for( i=1; i<=N_COMMITS_PER_WORKER; i++ ){
    int attempt;
    int committed = 0;

    for( attempt=0; attempt<N_OPERATION_ATTEMPTS && !committed; attempt++ ){
      snprintf(sql, sizeof(sql), "SELECT dolt_checkout('%s')", branch);
      rc = dlExecSqlMsgRetry(db, sql, N_OPERATION_ATTEMPTS, 10);
      if( rc!=SQLITE_OK ) goto worker_error;

      rc = dlQueryTextMsgRetry(db, "SELECT active_branch()", buf, sizeof(buf), N_OPERATION_ATTEMPTS, 10);
      if( rc!=SQLITE_OK || strcmp(buf, branch)!=0 ) goto worker_error;

      snprintf(sql, sizeof(sql),
               "INSERT OR REPLACE INTO vc_rows VALUES(%d, '%s', %d)",
               worker*100 + i, branch, i*1000 + attempt);
      rc = dlExecSqlMsgRetry(db, sql, N_OPERATION_ATTEMPTS, 10);
      if( rc!=SQLITE_OK ) goto worker_error;

      snprintf(sql, sizeof(sql),
               "SELECT dolt_commit('-A','-m','%s commit %d')",
               branch, i);
      rc = queryCommitWithRetry(db, sql, buf, sizeof(buf));
      if( rc==SQLITE_OK && strlen(buf)==40 ){
        snprintf(sql, sizeof(sql),
                 "SELECT count(*) FROM vc_rows WHERE branch='%s'",
                 branch);
        rc = dlQueryIntMsgRetry(db, sql, &branchCount, N_OPERATION_ATTEMPTS, 10);
        if( rc!=SQLITE_OK ){
          if( dlIsRetryableRc(rc) || dlIsRetryableMsg(sqlite3_errmsg(db)) ){
            sqlite3_sleep(10);
            rc = reopenDb(path, &db);
            if( rc!=SQLITE_OK ) return 11;
            continue;
          }
          goto worker_error;
        }
        if( branchCount<i ){
          sqlite3_sleep(10);
          rc = reopenDb(path, &db);
          if( rc!=SQLITE_OK ) return 11;
          continue;
        }
        snprintf(sql, sizeof(sql),
                 "SELECT count(*) FROM dolt_log "
                 "WHERE message LIKE '%s commit %%'",
                 branch);
        rc = dlQueryIntMsgRetry(db, sql, &branchCount, N_OPERATION_ATTEMPTS, 10);
        if( rc!=SQLITE_OK ){
          if( dlIsRetryableRc(rc) || dlIsRetryableMsg(sqlite3_errmsg(db)) ){
            sqlite3_sleep(10);
            rc = reopenDb(path, &db);
            if( rc!=SQLITE_OK ) return 11;
            continue;
          }
          goto worker_error;
        }
        if( branchCount<i ){
          sqlite3_sleep(10);
          rc = reopenDb(path, &db);
          if( rc!=SQLITE_OK ) return 11;
          continue;
        }
        committed = 1;
        break;
      }
      if( dlIsCommitConflictMsg(buf) || isCleanWorkingTreeMsg(buf) ){
        sqlite3_sleep(10);
        rc = reopenDb(path, &db);
        if( rc!=SQLITE_OK ) return 11;
        continue;
      }
      if( rc==SQLITE_BUSY || rc==SQLITE_LOCKED || rc==SQLITE_SCHEMA ){
        sqlite3_sleep(10);
        rc = reopenDb(path, &db);
        if( rc!=SQLITE_OK ) return 11;
        continue;
      }
      goto worker_error;
    }
    if( !committed ){
      rc = SQLITE_BUSY;
      goto worker_error;
    }

    rc = dlQueryTextMsgRetry(db, "SELECT message FROM dolt_log LIMIT 1",
                            buf, sizeof(buf), N_OPERATION_ATTEMPTS, 10);
    snprintf(sql, sizeof(sql), "%s commit %d", branch, i);
    if( rc!=SQLITE_OK || strcmp(buf, sql)!=0 ) goto worker_error;

    rc = dlQueryIntMsgRetry(db,
      "SELECT count(*) FROM dolt_branches", &branchCount, N_OPERATION_ATTEMPTS, 10);
    if( rc!=SQLITE_OK || branchCount<N_WORKERS+1 ) goto worker_error;

    if( i%2==0 ){
      rc = dlExecSqlMsgRetry(db, "SELECT dolt_checkout('main')", N_OPERATION_ATTEMPTS, 10);
      if( rc!=SQLITE_OK ) goto worker_error;
      rc = dlQueryTextMsgRetry(db, "SELECT active_branch()", buf, sizeof(buf), N_OPERATION_ATTEMPTS, 10);
      if( rc!=SQLITE_OK || strcmp(buf, "main")!=0 ) goto worker_error;
      snprintf(sql, sizeof(sql), "SELECT dolt_checkout('%s')", branch);
      rc = dlExecSqlMsgRetry(db, sql, N_OPERATION_ATTEMPTS, 10);
      if( rc!=SQLITE_OK ) goto worker_error;
    }
    if( i==3 ){
      rc = reopenDb(path, &db);
      if( rc!=SQLITE_OK ) return 11;
    }
  }

  sqlite3_close(db);
  return 0;

worker_error:
  fprintf(stderr, "worker %d failed rc=%d msg=%s sql=%s\n",
          worker, rc, sqlite3_errmsg(db), sql);
  sqlite3_close(db);
  return 1;
}

static void verifyBranchesAndMerge(const char *path){
  sqlite3 *db = 0;
  int rc;
  int worker;
  int count = 0;
  int minWorkerLogCount = N_COMMITS_PER_WORKER + 2;
  int minMainLogCount = 2;
  int minMergedLogCount = 1 + N_WORKERS*N_COMMITS_PER_WORKER + N_WORKERS;
  char sql[256];
  char msg[256];

  rc = sqlite3_open(path, &db);
  check("verify_open", rc==SQLITE_OK);
  sqlite3_busy_timeout(db, 5000);

  rc = dlQueryIntMsgRetry(db, "SELECT count(*) FROM dolt_branches", &count, N_OPERATION_ATTEMPTS, 10);
  check("verify_branch_count", rc==SQLITE_OK && count==N_WORKERS+1);
  rc = dlQueryIntMsgRetry(db,
    "SELECT count(*) FROM dolt_branches WHERE name='main'", &count, N_OPERATION_ATTEMPTS, 10);
  check("verify_main_branch_exists", rc==SQLITE_OK && count==1);

  for( worker=0; worker<N_WORKERS; worker++ ){
    snprintf(sql, sizeof(sql),
             "SELECT count(*) FROM dolt_branches WHERE name='worker%d'",
             worker);
    rc = dlQueryIntMsgRetry(db, sql, &count, N_OPERATION_ATTEMPTS, 10);
    check("verify_worker_branch_exists", rc==SQLITE_OK && count==1);

    snprintf(sql, sizeof(sql), "SELECT dolt_checkout('worker%d')", worker);
    rc = dlExecSqlMsgRetry(db, sql, N_OPERATION_ATTEMPTS, 10);
    check("verify_checkout_worker", rc==SQLITE_OK);

    snprintf(sql, sizeof(sql),
             "SELECT count(*) FROM vc_rows WHERE branch='worker%d'",
             worker);
    rc = dlQueryIntMsgRetry(db, sql, &count, N_OPERATION_ATTEMPTS, 10);
    check("verify_worker_row_count",
          rc==SQLITE_OK && count==N_COMMITS_PER_WORKER);

    rc = dlQueryIntMsgRetry(db, "SELECT count(*) FROM vc_rows", &count, N_OPERATION_ATTEMPTS, 10);
    check("verify_worker_total_row_count",
          rc==SQLITE_OK && count==N_COMMITS_PER_WORKER+1);

    snprintf(sql, sizeof(sql),
             "SELECT count(*) FROM vc_rows "
             "WHERE branch NOT IN ('main','worker%d')",
             worker);
    rc = dlQueryIntMsgRetry(db, sql, &count, N_OPERATION_ATTEMPTS, 10);
    check("verify_worker_branch_isolation", rc==SQLITE_OK && count==0);

    rc = dlQueryTextMsgRetry(db, "SELECT message FROM dolt_log LIMIT 1",
                            msg, sizeof(msg), N_OPERATION_ATTEMPTS, 10);
    snprintf(sql, sizeof(sql), "worker%d commit %d", worker, N_COMMITS_PER_WORKER);
    check("verify_worker_latest_commit",
          rc==SQLITE_OK && strcmp(msg, sql)==0);

    rc = dlQueryIntMsgRetry(db, "SELECT count(*) FROM dolt_log", &count, N_OPERATION_ATTEMPTS, 10);
    checkIntAtLeast("verify_worker_log_count", rc, count,
                    minWorkerLogCount);

    snprintf(sql, sizeof(sql),
             "SELECT count(*) FROM dolt_log "
             "WHERE message LIKE 'worker%d commit %%'",
             worker);
    rc = dlQueryIntMsgRetry(db, sql, &count, N_OPERATION_ATTEMPTS, 10);
    checkIntAtLeast("verify_worker_log_messages", rc, count,
                    N_COMMITS_PER_WORKER);

    rc = dlQueryIntMsgRetry(db,
      "SELECT count(*) FROM dolt_log WHERE message='vc init'", &count, N_OPERATION_ATTEMPTS, 10);
    check("verify_worker_has_init_commit", rc==SQLITE_OK && count==1);
  }

  rc = dlExecSqlMsgRetry(db, "SELECT dolt_checkout('main')", N_OPERATION_ATTEMPTS, 10);
  check("checkout_main_for_merge", rc==SQLITE_OK);
  rc = dlQueryIntMsgRetry(db, "SELECT count(*) FROM vc_rows", &count, N_OPERATION_ATTEMPTS, 10);
  check("main_still_initial", rc==SQLITE_OK && count==1);
  rc = dlQueryIntMsgRetry(db, "SELECT count(*) FROM dolt_log", &count, N_OPERATION_ATTEMPTS, 10);
  checkIntAtLeast("main_log_count_before_merge", rc, count,
                  minMainLogCount);
  rc = dlQueryTextMsgRetry(db, "SELECT message FROM dolt_log LIMIT 1",
                          msg, sizeof(msg), N_OPERATION_ATTEMPTS, 10);
  check("main_latest_commit_before_merge",
        rc==SQLITE_OK && strcmp(msg, "vc init")==0);

  for( worker=0; worker<N_WORKERS; worker++ ){
    snprintf(sql, sizeof(sql), "SELECT dolt_merge('worker%d')", worker);
    rc = dlQueryTextMsgRetry(db, sql, msg, sizeof(msg), N_OPERATION_ATTEMPTS, 10);
    check("merge_worker_branch", rc==SQLITE_OK && strlen(msg)==40);
  }

  rc = dlQueryIntMsgRetry(db, "SELECT count(*) FROM dolt_branches", &count, N_OPERATION_ATTEMPTS, 10);
  check("merged_branch_count", rc==SQLITE_OK && count==N_WORKERS+1);
  rc = dlQueryIntMsgRetry(db, "SELECT count(*) FROM vc_rows", &count, N_OPERATION_ATTEMPTS, 10);
  check("merged_row_count",
        rc==SQLITE_OK && count==1 + N_WORKERS*N_COMMITS_PER_WORKER);
  rc = dlQueryIntMsgRetry(db, "SELECT count(*) FROM dolt_log", &count, N_OPERATION_ATTEMPTS, 10);
  checkIntAtLeast("merged_log_count", rc, count, minMergedLogCount);

  for( worker=0; worker<N_WORKERS; worker++ ){
    snprintf(sql, sizeof(sql),
             "SELECT count(*) FROM dolt_log "
             "WHERE message LIKE 'worker%d commit %%'",
             worker);
    rc = dlQueryIntMsgRetry(db, sql, &count, N_OPERATION_ATTEMPTS, 10);
    checkIntAtLeast("merged_log_worker_messages", rc, count,
                    N_COMMITS_PER_WORKER);
  }

  sqlite3_close(db);
}

int main(void){
  const char *path = DOLTLITE_TEST_TMPDIR "/test_vc_concurrency.db";
  pid_t pids[N_WORKERS];
  int status;
  int i;

  setvbuf(stdout, 0, _IOLBF, 0);
  printf("=== VC Concurrency Test ===\n\n");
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

  verifyBranchesAndMerge(path);
  dlTestRemoveDb(path);

  return dlTestSummary();
}
