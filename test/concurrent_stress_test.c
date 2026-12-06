#include <sys/types.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>
#include "sqlite3.h"
#include "lib/c_test_retry.h"

#define N_WORKERS 4
#define N_KEYS_PER_WORKER 32
#define N_OPS_PER_WORKER 120
#define BASE_SEED 0x5eed1234u

typedef struct KeyState KeyState;
struct KeyState {
  int present;
  int val;
};

static unsigned nextRand(unsigned *pSeed){
  *pSeed = (*pSeed * 1103515245u) + 12345u;
  return *pSeed;
}

static int envInt(const char *zName, int defaultValue){
  const char *zValue = getenv(zName);
  char *zEnd = 0;
  long v;
  if( zValue==0 || zValue[0]==0 ) return defaultValue;
  v = strtol(zValue, &zEnd, 10);
  if( zEnd==zValue || zEnd[0]!=0 || v<0 || v>0x7fffffff ){
    fprintf(stderr, "Ignoring invalid %s=%s\n", zName, zValue);
    return defaultValue;
  }
  return (int)v;
}

static void applyModelOp(KeyState state[N_WORKERS][N_KEYS_PER_WORKER],
                         int worker, int op, unsigned rnd){
  int key = (int)(rnd % N_KEYS_PER_WORKER);
  int action = (int)((rnd >> 8) % 5);
  int val = (worker + 1) * 100000 + op * 257 + key;
  KeyState *p = &state[worker][key];

  if( action==0 ){
    p->present = 0;
    p->val = 0;
  }else{
    p->present = 1;
    p->val = val;
  }
}

static void buildOpSql(char *zSql, size_t nSql, int worker, int op, unsigned rnd){
  int key = (int)(rnd % N_KEYS_PER_WORKER);
  int action = (int)((rnd >> 8) % 5);
  int id = worker * 1000 + key;
  int val = (worker + 1) * 100000 + op * 257 + key;

  if( action==0 ){
    snprintf(zSql, nSql, "DELETE FROM kv WHERE id=%d", id);
  }else{
    snprintf(zSql, nSql,
             "INSERT INTO kv(id, val, worker, op) VALUES(%d, %d, %d, %d) "
             "ON CONFLICT(id) DO UPDATE SET val=excluded.val, "
             "worker=excluded.worker, op=excluded.op",
             id, val, worker, op);
  }
}

static int setupDb(const char *path){
  sqlite3 *db = 0;
  int rc;

  dlTestRemoveDb(path);
  rc = sqlite3_open(path, &db);
  if( rc!=SQLITE_OK ) return rc;
  sqlite3_busy_timeout(db, 5000);
  rc = dlExecSql(db,
    "CREATE TABLE kv("
    "id INTEGER PRIMARY KEY,"
    "val INTEGER NOT NULL,"
    "worker INTEGER NOT NULL,"
    "op INTEGER NOT NULL)");
  if( rc==SQLITE_OK ){
    rc = dlExecSql(db, "CREATE INDEX kv_worker_idx ON kv(worker, op)");
  }
  if( rc==SQLITE_OK ){
    rc = dlExecSql(db, "SELECT dolt_commit('-A','-m','stress init')");
  }
  sqlite3_close(db);
  return rc;
}

static int runWriter(const char *path, int worker, unsigned baseSeed){
  sqlite3 *db = 0;
  unsigned seed = baseSeed + (unsigned)worker * 7919u;
  int rc;
  int op;

  rc = sqlite3_open(path, &db);
  if( rc!=SQLITE_OK ) return 10;
  sqlite3_busy_timeout(db, 5000);

  for( op=0; op<N_OPS_PER_WORKER; op++ ){
    unsigned rnd = nextRand(&seed);
    char sql[512];
    buildOpSql(sql, sizeof(sql), worker, op, rnd);

    if( op%11==0 ){
      rc = dlExecSqlRetry(db, "BEGIN IMMEDIATE", 200, 5);
      if( rc!=SQLITE_OK ) goto writer_error;
      usleep(1000 + (worker * 400));
      rc = dlExecSqlRetry(db, sql, 200, 5);
      if( rc!=SQLITE_OK ) goto writer_rollback;
      rc = dlExecSqlRetry(db, "COMMIT", 200, 5);
      if( rc!=SQLITE_OK ) goto writer_rollback;
    }else{
      rc = dlExecSqlRetry(db, sql, 200, 5);
      if( rc!=SQLITE_OK ) goto writer_error;
    }

    if( op%37==0 ){
      sqlite3_int64 count = 0;
      rc = dlQueryInt64Retry(db, "SELECT count(*) FROM kv", &count, 200, 5);
      if( rc!=SQLITE_OK || count<0 ) goto writer_error;
    }
  }

  sqlite3_close(db);
  return 0;

writer_rollback:
  dlExecSqlRetry(db, "ROLLBACK", 200, 5);
writer_error:
  fprintf(stderr, "writer %d failed at op %d rc=%d: %s\n",
          worker, op, rc, sqlite3_errmsg(db));
  sqlite3_close(db);
  return 1;
}

static int runReader(const char *path){
  sqlite3 *db = 0;
  int i;
  int rc = sqlite3_open(path, &db);
  if( rc!=SQLITE_OK ) return 20;
  sqlite3_busy_timeout(db, 5000);

  for( i=0; i<350; i++ ){
    sqlite3_int64 count = 0;
    sqlite3_int64 sum = 0;
    rc = dlQueryInt64Retry(db, "SELECT count(*) FROM kv", &count, 200, 5);
    if( rc!=SQLITE_OK || count<0 ) goto reader_error;
    rc = dlQueryInt64Retry(db, "SELECT coalesce(sum(val),0) FROM kv", &sum, 200, 5);
    if( rc!=SQLITE_OK || sum<0 ) goto reader_error;

    if( i%75==0 ){
      sqlite3_close(db);
      rc = sqlite3_open(path, &db);
      if( rc!=SQLITE_OK ) return 21;
      sqlite3_busy_timeout(db, 5000);
    }
    usleep(2000);
  }

  sqlite3_close(db);
  return 0;

reader_error:
  fprintf(stderr, "reader failed at iteration %d rc=%d: %s\n",
          i, rc, sqlite3_errmsg(db));
  sqlite3_close(db);
  return 1;
}

static void expectedFinal(sqlite3_int64 *pCount, sqlite3_int64 *pSum,
                          unsigned baseSeed){
  KeyState state[N_WORKERS][N_KEYS_PER_WORKER];
  int worker, key, op;

  memset(state, 0, sizeof(state));
  for( worker=0; worker<N_WORKERS; worker++ ){
    unsigned seed = baseSeed + (unsigned)worker * 7919u;
    for( op=0; op<N_OPS_PER_WORKER; op++ ){
      unsigned rnd = nextRand(&seed);
      applyModelOp(state, worker, op, rnd);
    }
  }

  *pCount = 0;
  *pSum = 0;
  for( worker=0; worker<N_WORKERS; worker++ ){
    for( key=0; key<N_KEYS_PER_WORKER; key++ ){
      if( state[worker][key].present ){
        (*pCount)++;
        (*pSum) += state[worker][key].val;
      }
    }
  }
}

static int runStressIteration(int iter, unsigned baseSeed){
  char path[256];
  pid_t pids[N_WORKERS + 1];
  int nPids = 0;
  int i;
  int status;
  sqlite3_int64 expectedCount = 0, expectedSum = 0;
  sqlite3_int64 actualCount = 0, actualSum = 0;
  sqlite3 *db = 0;
  int rc;

  snprintf(path, sizeof(path), DOLTLITE_TEST_TMPDIR "/test_concurrent_stress_%d.db", iter);
  printf("--- iteration=%d seed=0x%x workers=%d ops_per_worker=%d keys_per_worker=%d ---\n",
         iter, baseSeed, N_WORKERS, N_OPS_PER_WORKER, N_KEYS_PER_WORKER);

  rc = setupDb(path);
  check("setup_db", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ){
    return 1;
  }

  pids[nPids] = fork();
  if( pids[nPids]==0 ) _exit(runReader(path));
  check("fork_reader", pids[nPids]>=0);
  nPids++;

  for( i=0; i<N_WORKERS; i++ ){
    pids[nPids] = fork();
    if( pids[nPids]==0 ) _exit(runWriter(path, i, baseSeed));
    check("fork_writer", pids[nPids]>=0);
    nPids++;
  }

  for( i=0; i<nPids; i++ ){
    if( pids[i]<0 ) continue;
    status = 0;
    waitpid(pids[i], &status, 0);
    check("child_exited_cleanly",
          WIFEXITED(status) && WEXITSTATUS(status)==0);
  }

  expectedFinal(&expectedCount, &expectedSum, baseSeed);

  rc = sqlite3_open(path, &db);
  check("open_final", rc==SQLITE_OK);
  sqlite3_busy_timeout(db, 5000);
  check("final_count_query",
        dlQueryInt64Retry(db, "SELECT count(*) FROM kv", &actualCount, 200, 5)==SQLITE_OK);
  check("final_sum_query",
        dlQueryInt64Retry(db, "SELECT coalesce(sum(val),0) FROM kv", &actualSum, 200, 5)==SQLITE_OK);
  check("final_count_matches", actualCount==expectedCount);
  check("final_sum_matches", actualSum==expectedSum);

  rc = dlExecSql(db, "SELECT dolt_commit('-A','-m','stress final')");
  check("final_commit", rc==SQLITE_OK);
  check("dolt_log_readable",
        dlQueryInt64Retry(db, "SELECT count(*) FROM dolt_log", &actualCount, 200, 5)==SQLITE_OK
        && actualCount>=2);
  sqlite3_close(db);
  dlTestRemoveDb(path);
  return nFail>0 ? 1 : 0;
}

int main(void){
  int seconds = envInt("DOLTLITE_STRESS_SECONDS", 0);
  int maxRuns = envInt("DOLTLITE_STRESS_RUNS", 1);
  int iter = 0;
  time_t deadline = seconds>0 ? time(0) + seconds : 0;

  setvbuf(stdout, 0, _IOLBF, 0);
  printf("=== Concurrent Stress Test ===\n");
  if( seconds>0 ){
    maxRuns = 0x7fffffff;
  }

  do {
    unsigned seed = BASE_SEED + (unsigned)iter * 104729u;
    if( runStressIteration(iter, seed)!=0 ) break;
    iter++;
  } while( iter<maxRuns && (seconds==0 || time(0)<deadline) );

  printf("Completed stress iterations: %d\n", iter);
  return dlTestSummary();
}
