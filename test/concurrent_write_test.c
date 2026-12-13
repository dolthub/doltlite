#include <unistd.h>
#include <sys/wait.h>
#include <pthread.h>
#include "sqlite3.h"
#include "lib/c_test_sql.h"

typedef struct ThreadSql ThreadSql;
struct ThreadSql {
  sqlite3 *db;
  const char *sql;
  int rc;
  char *err;
};

static void *execSqlThreadMain(void *pArg){
  ThreadSql *p = (ThreadSql*)pArg;
  p->rc = sqlite3_exec(p->db, p->sql, 0, 0, &p->err);
  return 0;
}

static int execSqlOnNewThread(sqlite3 *db, const char *sql){
  pthread_t thread;
  ThreadSql job;
  int rc;
  memset(&job, 0, sizeof(job));
  job.db = db;
  job.sql = sql;
  rc = pthread_create(&thread, 0, execSqlThreadMain, &job);
  if( rc!=0 ) return SQLITE_ERROR;
  rc = pthread_join(thread, 0);
  if( rc!=0 ) return SQLITE_ERROR;
  if( job.rc!=SQLITE_OK ){
    fprintf(stderr, "  SQL error: %s (rc=%d)\n  SQL: %s\n",
            job.err ? job.err : "?", job.rc, sql);
  }
  sqlite3_free(job.err);
  return job.rc;
}

typedef struct HeldThreadSql HeldThreadSql;
struct HeldThreadSql {
  ThreadSql job;
  pthread_t thread;
  pthread_mutex_t mutex;
  pthread_cond_t cond;
  int completed;
  int release;
};

static void *execHeldSqlThreadMain(void *pArg){
  HeldThreadSql *p = (HeldThreadSql*)pArg;
  execSqlThreadMain(&p->job);
  pthread_mutex_lock(&p->mutex);
  p->completed = 1;
  pthread_cond_signal(&p->cond);
  while( !p->release ) pthread_cond_wait(&p->cond, &p->mutex);
  pthread_mutex_unlock(&p->mutex);
  return 0;
}

static int heldSqlStart(HeldThreadSql *p, sqlite3 *db, const char *sql){
  int rc;
  memset(p, 0, sizeof(*p));
  p->job.db = db;
  p->job.sql = sql;
  rc = pthread_mutex_init(&p->mutex, 0);
  if( rc!=0 ) return rc;
  rc = pthread_cond_init(&p->cond, 0);
  if( rc!=0 ){
    pthread_mutex_destroy(&p->mutex);
    return rc;
  }
  rc = pthread_create(&p->thread, 0, execHeldSqlThreadMain, p);
  if( rc!=0 ){
    pthread_cond_destroy(&p->cond);
    pthread_mutex_destroy(&p->mutex);
    return rc;
  }
  pthread_mutex_lock(&p->mutex);
  while( !p->completed ) pthread_cond_wait(&p->cond, &p->mutex);
  pthread_mutex_unlock(&p->mutex);
  return 0;
}

static int heldSqlFinish(HeldThreadSql *p){
  int rc = p->job.rc;
  pthread_mutex_lock(&p->mutex);
  p->release = 1;
  pthread_cond_signal(&p->cond);
  pthread_mutex_unlock(&p->mutex);
  pthread_join(p->thread, 0);
  if( rc!=SQLITE_OK ){
    fprintf(stderr, "  SQL error: %s (rc=%d)\n  SQL: %s\n",
            p->job.err ? p->job.err : "?", rc, p->job.sql);
  }
  sqlite3_free(p->job.err);
  pthread_cond_destroy(&p->cond);
  pthread_mutex_destroy(&p->mutex);
  return rc;
}

static void test_cross_thread_transaction(void){
  sqlite3 *db = 0;
  sqlite3 *peer = 0;
  const char *dbpath = DOLTLITE_TEST_TMPDIR "/test_cross_thread_transaction.db";
  int i;
  int rc;
  int allOk = 1;

  printf("--- Test 12: Explicit transaction across threads ---\n");
  dlTestRemoveDb(dbpath);
  rc = sqlite3_open_v2(dbpath, &db,
      SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_FULLMUTEX, 0);
  check("cross_thread_open", rc==SQLITE_OK);
  sqlite3_busy_timeout(db, 5000);
  rc = dlExecSql(db, "CREATE TABLE t(pk INTEGER PRIMARY KEY, v TEXT)");
  check("cross_thread_create", rc==SQLITE_OK);

  for(i=0; i<16; i++){
    char sql[128];
    HeldThreadSql begin;
    rc = heldSqlStart(&begin, db, "BEGIN IMMEDIATE");
    if( rc!=0 ){
      allOk = 0;
      break;
    }
    if( begin.job.rc==SQLITE_OK ){
      sqlite3_snprintf(sizeof(sql), sql,
          "INSERT INTO t(pk,v) VALUES(%d,'x')", i);
      rc = execSqlOnNewThread(db, sql);
    }else{
      rc = begin.job.rc;
    }
    if( rc==SQLITE_OK ) rc = execSqlOnNewThread(db, "COMMIT");
    heldSqlFinish(&begin);
    if( rc!=SQLITE_OK ){
      allOk = 0;
      dlExecSql(db, "ROLLBACK");
      break;
    }
  }
  check("cross_thread_all_transactions_ok", allOk);
  check("cross_thread_all_rows_committed",
    strcmp(dlQueryScalarText(db, "SELECT count(*) FROM t"), "16")==0);

  {
    HeldThreadSql begin;
    int started = heldSqlStart(&begin, db, "BEGIN IMMEDIATE");
    rc = started==0 ? begin.job.rc : SQLITE_ERROR;
    if( rc==SQLITE_OK ) rc = execSqlOnNewThread(db, "ROLLBACK");
    if( started==0 ) heldSqlFinish(&begin);
    check("cross_thread_rollback_releases_lock", rc==SQLITE_OK);
  }

  rc = sqlite3_open_v2(dbpath, &peer,
      SQLITE_OPEN_READWRITE | SQLITE_OPEN_FULLMUTEX, 0);
  check("cross_thread_peer_open", rc==SQLITE_OK);
  sqlite3_busy_timeout(peer, 100);
  {
    HeldThreadSql begin;
    int started = heldSqlStart(&begin, db, "BEGIN IMMEDIATE");
    int ownerRc = started==0 ? begin.job.rc : SQLITE_ERROR;
    int peerRc = SQLITE_ERROR;
    if( ownerRc==SQLITE_OK ){
      ownerRc = execSqlOnNewThread(db,
          "INSERT INTO t(pk,v) VALUES(100,'owner')");
    }
    if( ownerRc==SQLITE_OK ){
      peerRc = dlExecSql(peer, "INSERT INTO t(pk,v) VALUES(101,'peer')");
      ownerRc = execSqlOnNewThread(db, "COMMIT");
    }
    if( started==0 ) heldSqlFinish(&begin);
    check("cross_thread_owner_commit_ok", ownerRc==SQLITE_OK);
    check("cross_thread_peer_blocked", peerRc==SQLITE_BUSY);
  }
  sqlite3_busy_timeout(peer, 5000);
  rc = dlExecSql(peer, "INSERT INTO t(pk,v) VALUES(101,'peer')");
  check("cross_thread_peer_retries_after_commit", rc==SQLITE_OK);

  sqlite3_close(peer);
  sqlite3_close(db);
  dlTestRemoveDb(dbpath);
}

static void test_multi_writer_dml(void){
  sqlite3 *a = 0, *b = 0, *fresh = 0;
  const char *dbpath = DOLTLITE_TEST_TMPDIR "/test_multi_writer_dml.db";
  const char *r;
  int rc;

  printf("--- Test 11: Multi-writer DML from different connections ---\n");

  dlTestRemoveDb(dbpath);

  rc = sqlite3_open(dbpath, &a);
  check("mw_open_a", rc==SQLITE_OK);
  rc = sqlite3_open(dbpath, &b);
  check("mw_open_b", rc==SQLITE_OK);
  sqlite3_busy_timeout(a, 5000);
  sqlite3_busy_timeout(b, 5000);

  rc = dlExecSql(a, "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT, qty INT)");
  check("mw_create_table", rc==SQLITE_OK);
  rc = dlExecSql(a, "CREATE INDEX t_v_idx ON t(v)");
  check("mw_create_index", rc==SQLITE_OK);
  r = dlQueryScalarText(a, "SELECT dolt_commit('-A','-m','mw init')");
  check("mw_initial_commit", strlen(r)==40);

  rc = dlExecSql(a, "INSERT INTO t VALUES(1, 'from_a', 10)");
  check("mw_a_insert_1", rc==SQLITE_OK);
  rc = dlExecSql(b, "INSERT INTO t VALUES(2, 'from_b', 20)");
  check("mw_b_insert_2", rc==SQLITE_OK);
  check("mw_count_after_two_writers",
    strcmp(dlQueryScalarText(a, "SELECT count(*) FROM t"), "2")==0);
  check("mw_reader_sees_two",
    strcmp(dlQueryScalarText(b, "SELECT count(*) FROM t"), "2")==0);

  rc = dlExecSql(a, "UPDATE t SET qty=11 WHERE id=1");
  check("mw_a_update", rc==SQLITE_OK);
  rc = dlExecSql(b, "UPDATE t SET qty=22 WHERE id=2");
  check("mw_b_update", rc==SQLITE_OK);
  check("mw_updates_visible",
    strcmp(dlQueryScalarText(a, "SELECT sum(qty) FROM t"), "33")==0);

  rc = dlExecSql(a, "DELETE FROM t WHERE id=1");
  check("mw_a_delete", rc==SQLITE_OK);
  rc = dlExecSql(b, "INSERT INTO t VALUES(3, 'from_b_3', 30)");
  check("mw_b_insert_3", rc==SQLITE_OK);
  check("mw_delete_insert_count",
    strcmp(dlQueryScalarText(a, "SELECT count(*) FROM t"), "2")==0);
  check("mw_index_lookup",
    strcmp(dlQueryScalarText(b, "SELECT id FROM t WHERE v='from_b_3'"), "3")==0);

  rc = dlExecSql(a, "INSERT INTO t VALUES(3, 'dup', 99)");
  check("mw_duplicate_pk_rejected", rc!=SQLITE_OK);
  check("mw_duplicate_did_not_corrupt",
    strcmp(dlQueryScalarText(b, "SELECT count(*) FROM t"), "2")==0);

  dlExecSql(a, "BEGIN");
  rc = dlExecSql(a, "INSERT INTO t VALUES(4, 'held_by_a', 40)");
  check("mw_explicit_a_insert", rc==SQLITE_OK);
  sqlite3_busy_timeout(b, 100);
  rc = dlExecSql(b, "INSERT INTO t VALUES(5, 'blocked_b', 50)");
  check("mw_explicit_b_busy", rc==SQLITE_BUSY);
  rc = dlExecSql(a, "COMMIT");
  check("mw_explicit_a_commit", rc==SQLITE_OK);
  sqlite3_busy_timeout(b, 5000);
  rc = dlExecSql(b, "INSERT INTO t VALUES(5, 'blocked_b', 50)");
  check("mw_explicit_b_retry_ok", rc==SQLITE_OK);

  r = dlQueryScalarText(b, "SELECT dolt_commit('-A','-m','mw mixed writes')");
  check("mw_commit_mixed_writes", strlen(r)==40);

  rc = sqlite3_open(dbpath, &fresh);
  check("mw_open_fresh", rc==SQLITE_OK);
  check("mw_fresh_count",
    strcmp(dlQueryScalarText(fresh, "SELECT count(*) FROM t"), "4")==0);
  check("mw_fresh_sum",
    strcmp(dlQueryScalarText(fresh, "SELECT sum(qty) FROM t"), "142")==0);
  check("mw_latest_commit",
    strcmp(dlQueryScalarText(fresh, "SELECT message FROM dolt_log LIMIT 1"),
           "mw mixed writes")==0);

  sqlite3_close(fresh);
  sqlite3_close(a);
  sqlite3_close(b);
  dlTestRemoveDb(dbpath);
}

static void test_open_statement_snapshot(void){
  sqlite3 *a = 0, *b = 0;
  sqlite3_stmt *cur = 0;
  const char *dbpath = DOLTLITE_TEST_TMPDIR "/test_open_stmt_snapshot.db";
  int rc;

  printf("--- Test 13: An open statement pins the connection's snapshot ---\n");

  dlTestRemoveDb(dbpath);
  sqlite3_open(dbpath, &a);
  sqlite3_open(dbpath, &b);
  rc = dlExecSql(a, "CREATE TABLE acct(id INTEGER PRIMARY KEY, bal INT);"
                  "INSERT INTO acct VALUES(1,100),(2,100); CREATE TABLE log(x);");
  check("os_setup", rc==SQLITE_OK);

  rc = sqlite3_prepare_v2(a, "SELECT bal FROM acct ORDER BY id", -1, &cur, 0);
  check("os_prepare", rc==SQLITE_OK);
  rc = sqlite3_step(cur);
  check("os_cursor_row", rc==SQLITE_ROW && sqlite3_column_int(cur, 0)==100);

  rc = dlExecSql(b, "UPDATE acct SET bal=bal+500 WHERE id=1");
  check("os_peer_update", rc==SQLITE_OK);

  check("os_unrelated_read",
    strcmp(dlQueryScalarText(a, "SELECT count(*) FROM log"), "0")==0);
  check("os_second_read_same_snapshot",
    strcmp(dlQueryScalarText(a, "SELECT bal FROM acct WHERE id=1"), "100")==0);
  rc = sqlite3_exec(a, "UPDATE acct SET bal=101 WHERE id=1", 0, 0, 0);
  check("os_stale_write_refused",
    sqlite3_extended_errcode(a)==SQLITE_BUSY_SNAPSHOT);
  check("os_cursor_continues", sqlite3_step(cur)==SQLITE_ROW);
  sqlite3_finalize(cur);

  check("os_peer_write_kept",
    strcmp(dlQueryScalarText(b, "SELECT bal FROM acct WHERE id=1"), "600")==0);
  check("os_refreshes_after_finalize",
    strcmp(dlQueryScalarText(a, "SELECT bal FROM acct WHERE id=1"), "600")==0);
  rc = dlExecSql(a, "UPDATE acct SET bal=bal+1 WHERE id=1");
  check("os_write_after_finalize", rc==SQLITE_OK);
  check("os_final_balance",
    strcmp(dlQueryScalarText(b, "SELECT bal FROM acct WHERE id=1"), "601")==0);

  sqlite3_close(a);
  sqlite3_close(b);
  dlTestRemoveDb(dbpath);
}

/* A no-wait reset that finds the lock held retries once it is free. If the
** holder deleted this connection's branch before releasing the lock, the
** retry reports that branch, not a lock busy. The holder stays on main:
** the branch being deleted is not its current branch. */
static void test_reset_probe_deleted_branch(void){
  char path[256];
  char pause[256];
  char ready[300];
  char dirtied[256];
  char go[256];
  sqlite3 *holder = 0;
  int status = 0;
  int i;
  pid_t pid;

  printf("--- Test 14: reset probe retry names a deleted branch ---\n");
  snprintf(path, sizeof(path),
           DOLTLITE_TEST_TMPDIR "/reset_probe_deleted_%d.db", (int)getpid());
  snprintf(pause, sizeof(pause),
           DOLTLITE_TEST_TMPDIR "/reset_probe_deleted_%d.pause", (int)getpid());
  snprintf(ready, sizeof(ready), "%s.ready", pause);
  snprintf(dirtied, sizeof(dirtied),
           DOLTLITE_TEST_TMPDIR "/reset_probe_deleted_%d.dirtied", (int)getpid());
  snprintf(go, sizeof(go),
           DOLTLITE_TEST_TMPDIR "/reset_probe_deleted_%d.go", (int)getpid());
  remove(path);
  remove(pause);
  remove(ready);
  remove(dirtied);
  remove(go);

  check("probe_del_open", sqlite3_open(path, &holder)==SQLITE_OK);
  sqlite3_busy_timeout(holder, 5000);
  check("probe_del_seed", dlExecSql(holder,
    "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);"
    "INSERT INTO t VALUES(1,'one');"
    "SELECT dolt_commit('-A','-m','base');"
    "SELECT dolt_branch('other');")==SQLITE_OK);
  check("probe_del_holder_on_main",
        strcmp(dlQueryScalarText(holder, "SELECT active_branch()"), "main")==0);
  pid = fork();
  if( pid<0 ){
    perror("fork");
    check("probe_del_fork", 0);
    sqlite3_close(holder);
    remove(path);
    return;
  }
  if( pid==0 ){
    sqlite3 *db = 0;
    FILE *mark = 0;
    char *err = 0;
    int rc;
    int ok;
    int j;
    if( sqlite3_open(path, &db)!=SQLITE_OK ) _exit(1);
    sqlite3_busy_timeout(db, 5000);
    rc = sqlite3_exec(db,
        "SELECT dolt_checkout('other');"
        "INSERT INTO t VALUES(2,'two');", 0, 0, &err);
    if( rc!=SQLITE_OK ){
      fprintf(stderr, "  child setup rc=%d err=%s\n", rc, err ? err : "(null)");
      sqlite3_free(err);
      sqlite3_close(db);
      _exit(4);
    }
    mark = fopen(dirtied, "w");
    if( !mark || fputc('x', mark)==EOF ){
      if( mark ) fclose(mark);
      sqlite3_close(db);
      _exit(4);
    }
    fclose(mark);
    for( j=0; j<500 && access(go, F_OK)!=0; j++ ) sqlite3_sleep(20);
    if( access(go, F_OK)!=0 ){
      sqlite3_close(db);
      _exit(3);
    }
    setenv("DOLTLITE_PAUSE_BEFORE_HEAD_CONFIRM", pause, 1);
    err = 0;
    rc = sqlite3_exec(db, "SELECT dolt_reset('--hard');", 0, 0, &err);
    ok = rc==SQLITE_BUSY && err
      && strstr(err, "branch 'other' no longer exists")!=0
      && strstr(err, "holds the write lock")==0;
    if( !ok ){
      fprintf(stderr, "  child reset rc=%d err=%s\n", rc, err ? err : "(null)");
    }
    sqlite3_free(err);
    sqlite3_close(db);
    _exit(ok ? 0 : 2);
  }
  for( i=0; i<500 && access(dirtied, F_OK)!=0; i++ ) sqlite3_sleep(20);
  check("probe_del_dirtied", access(dirtied, F_OK)==0);
  check("probe_del_lock", dlExecSql(holder, "BEGIN IMMEDIATE;")==SQLITE_OK);
  {
    FILE *hold = 0;
    FILE *started = 0;
    hold = fopen(pause, "w");
    if( !hold || fputc('x', hold)==EOF ){
      perror("pause");
      if( hold ) fclose(hold);
      check("probe_del_pause_file", 0);
    }else{
      fclose(hold);
      started = fopen(go, "w");
      if( !started || fputc('x', started)==EOF ){
        perror("go");
        if( started ) fclose(started);
        check("probe_del_go_file", 0);
      }else{
        fclose(started);
        check("probe_del_go_file", 1);
      }
    }
  }
  for( i=0; i<500 && access(ready, F_OK)!=0; i++ ) sqlite3_sleep(20);
  check("probe_del_reached_pause", access(ready, F_OK)==0);
  check("probe_del_drop_branch",
        dlExecSql(holder, "SELECT dolt_branch('-D','other');")==SQLITE_OK);
  check("probe_del_commit", dlExecSql(holder, "COMMIT;")==SQLITE_OK);
  remove(pause);
  waitpid(pid, &status, 0);
  check("probe_del_reset_names_branch",
        WIFEXITED(status) && WEXITSTATUS(status)==0);
  check("probe_del_stays_deleted",
        strcmp(dlQueryScalarText(holder,
            "SELECT count(*) FROM dolt_branches WHERE name='other'"), "0")==0);
  sqlite3_close(holder);
  remove(path);
  remove(pause);
  remove(ready);
  remove(dirtied);
  remove(go);

  check("probe_lock_open", sqlite3_open(path, &holder)==SQLITE_OK);
  sqlite3_busy_timeout(holder, 0);
  check("probe_lock_seed", dlExecSql(holder,
    "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);"
    "INSERT INTO t VALUES(1,'one');"
    "SELECT dolt_commit('-A','-m','base');"
    "SELECT dolt_checkout('-b','other');"
    "INSERT INTO t VALUES(2,'two');")==SQLITE_OK);
  {
    sqlite3 *waiter = 0;
    char *err = 0;
    int rc;
    check("probe_lock_peer", sqlite3_open(path, &waiter)==SQLITE_OK);
    sqlite3_busy_timeout(waiter, 0);
    check("probe_lock_held", dlExecSql(holder, "BEGIN IMMEDIATE;")==SQLITE_OK);
    rc = sqlite3_exec(waiter, "SELECT dolt_reset('--hard');", 0, 0, &err);
    check("probe_lock_is_busy", rc==SQLITE_BUSY);
    check("probe_lock_names_lock",
          err!=0 && strstr(err, "holds the write lock")!=0);
    sqlite3_free(err);
    check("probe_lock_release", dlExecSql(holder, "ROLLBACK;")==SQLITE_OK);
    check("probe_lock_branch_remains",
          strcmp(dlQueryScalarText(holder,
              "SELECT count(*) FROM dolt_branches WHERE name='other'"),
              "1")==0);
    sqlite3_close(waiter);
  }
  sqlite3_close(holder);
  remove(path);
}

typedef struct FirstCreateCtx FirstCreateCtx;
struct FirstCreateCtx {
  const char *zPath;
  pthread_mutex_t mu;
  pthread_cond_t cv;
  int nReady;
  int nTotal;
  int go;
  int nNotadb;
  int nOrigEngine;
  int nBadOpen;
};

typedef struct FirstCreateArg FirstCreateArg;
struct FirstCreateArg {
  FirstCreateCtx *pCtx;
  int idx;
};

static void *firstCreateWorker(void *pRaw){
  FirstCreateArg *pArg = (FirstCreateArg*)pRaw;
  FirstCreateCtx *p = pArg->pCtx;
  sqlite3 *db = 0;
  int rc;
  int isWriter = (pArg->idx < 2);
  int isReopener = (pArg->idx >= 6);
  int iter;

  pthread_mutex_lock(&p->mu);
  p->nReady++;
  if( p->nReady == p->nTotal ){
    p->go = 1;
    pthread_cond_broadcast(&p->cv);
  }
  while( !p->go ) pthread_cond_wait(&p->cv, &p->mu);
  pthread_mutex_unlock(&p->mu);

  rc = sqlite3_open(p->zPath, &db);
  if( rc!=SQLITE_OK || !db ){
    pthread_mutex_lock(&p->mu);
    p->nBadOpen++;
    pthread_mutex_unlock(&p->mu);
    if( db ) sqlite3_close(db);
    return 0;
  }
  sqlite3_busy_timeout(db, 2000);

  for(iter=0; iter<8; iter++){
    sqlite3_stmt *stmt = 0;
    if( isReopener && iter>0 ){
      sqlite3_close(db);
      db = 0;
      rc = sqlite3_open(p->zPath, &db);
      if( rc!=SQLITE_OK || !db ){
        pthread_mutex_lock(&p->mu);
        p->nBadOpen++;
        pthread_mutex_unlock(&p->mu);
        break;
      }
      sqlite3_busy_timeout(db, 2000);
    }
    rc = sqlite3_prepare_v2(db, "SELECT doltlite_engine()", -1, &stmt, 0);
    if( rc==SQLITE_OK && sqlite3_step(stmt)==SQLITE_ROW ){
      const char *zEng = (const char*)sqlite3_column_text(stmt, 0);
      if( !zEng || strcmp(zEng, "prolly")!=0 ){
        pthread_mutex_lock(&p->mu);
        p->nOrigEngine++;
        pthread_mutex_unlock(&p->mu);
      }
    }else if( (rc & 0xff)==SQLITE_NOTADB ){
      pthread_mutex_lock(&p->mu);
      p->nNotadb++;
      pthread_mutex_unlock(&p->mu);
    }
    sqlite3_finalize(stmt);

    if( isWriter ){
      char sql[128];
      rc = sqlite3_exec(db,
          "CREATE TABLE IF NOT EXISTS t1(a INTEGER PRIMARY KEY, b TEXT)",
          0, 0, 0);
      if( (rc & 0xff)==SQLITE_NOTADB ){
        pthread_mutex_lock(&p->mu);
        p->nNotadb++;
        pthread_mutex_unlock(&p->mu);
      }
      snprintf(sql, sizeof(sql),
               "INSERT OR REPLACE INTO t1 VALUES(%d, 'v%d')",
               pArg->idx * 100 + iter, iter);
      rc = sqlite3_exec(db, sql, 0, 0, 0);
      if( (rc & 0xff)==SQLITE_NOTADB ){
        pthread_mutex_lock(&p->mu);
        p->nNotadb++;
        pthread_mutex_unlock(&p->mu);
      }
    }else{
      rc = sqlite3_exec(db, "SELECT count(*) FROM sqlite_master", 0, 0, 0);
      if( (rc & 0xff)==SQLITE_NOTADB ){
        pthread_mutex_lock(&p->mu);
        p->nNotadb++;
        pthread_mutex_unlock(&p->mu);
      }
      rc = sqlite3_exec(db, "SELECT count(*) FROM t1", 0, 0, 0);
      if( (rc & 0xff)==SQLITE_NOTADB ){
        pthread_mutex_lock(&p->mu);
        p->nNotadb++;
        pthread_mutex_unlock(&p->mu);
      }
    }
  }

  if( db ) sqlite3_close(db);
  return 0;
}

static void test_concurrent_first_create_open_no_notadb(void){
  const char *zPath = DOLTLITE_TEST_TMPDIR "/test_concurrent_first_create.db";
  const char *zCorrupt = DOLTLITE_TEST_TMPDIR "/test_concurrent_corrupt.db";
  int totalNotadb = 0;
  int totalOrig = 0;
  int totalBadOpen = 0;
  int passMode;

  printf("--- Test 15: Concurrent first-create + open never hits SQLITE_NOTADB (#6576) ---\n");
  for(passMode=0; passMode<2; passMode++){
    int nRounds = passMode==0 ? 25 : 10;
    int round;
    sqlite3_enable_shared_cache(passMode==0 ? 1 : 0);
    for(round=0; round<nRounds; round++){
      FirstCreateCtx ctx;
      FirstCreateArg args[10];
      pthread_t threads[10];
      int i;

      dlTestRemoveDb(zPath);
      memset(&ctx, 0, sizeof(ctx));
      ctx.zPath = zPath;
      ctx.nTotal = 10;
      pthread_mutex_init(&ctx.mu, 0);
      pthread_cond_init(&ctx.cv, 0);
      for(i=0; i<10; i++){
        args[i].pCtx = &ctx;
        args[i].idx = i;
        pthread_create(&threads[i], 0, firstCreateWorker, &args[i]);
      }
      for(i=0; i<10; i++) pthread_join(threads[i], 0);
      totalNotadb += ctx.nNotadb;
      totalOrig += ctx.nOrigEngine;
      totalBadOpen += ctx.nBadOpen;
      pthread_cond_destroy(&ctx.cv);
      pthread_mutex_destroy(&ctx.mu);
    }
    sqlite3_enable_shared_cache(0);
  }
  dlTestRemoveDb(zPath);
  check("first_create_zero_notadb", totalNotadb==0);
  check("first_create_zero_orig_misroute", totalOrig==0);
  check("first_create_zero_bad_open", totalBadOpen==0);

  /* Genuinely non-DoltLite garbage files still return SQLITE_NOTADB. */
  {
    FILE *f;
    sqlite3 *db = 0;
    int rc;
    dlTestRemoveDb(zCorrupt);
    f = fopen(zCorrupt, "wb");
    if( f ){
      fwrite("not a valid database header!", 1, 28, f);
      fclose(f);
    }
    check("corrupt_open_ok", sqlite3_open(zCorrupt, &db)==SQLITE_OK);
    rc = sqlite3_exec(db, "SELECT * FROM sqlite_master", 0, 0, 0);
    check("corrupt_first_use_notadb", (rc & 0xff)==SQLITE_NOTADB);
    sqlite3_close(db);
    dlTestRemoveDb(zCorrupt);
  }
}

typedef struct CreatorProbeVfsCtx CreatorProbeVfsCtx;
struct CreatorProbeVfsCtx {
  sqlite3_vfs *pBase;
  const char *zDbPath;
  sqlite3_file *pHeldDb;
  sqlite3_file *pHeldLock;
  const unsigned char *pDoltImg;
  int nDoltImg;
  const unsigned char *pSqliteImg;
  int nSqliteImg;
  int mode; /* 1=write DLTC+unlock, 2=write SQLite+unlock, 3=rollback unlock,
            ** 4=fail sidecar open, 5=fail db RO probe open */
  int fired;
};

static int cpVfsOpen(
  sqlite3_vfs *pVfs, const char *zName, sqlite3_file *pFile,
  int flags, int *pOutFlags
){
  CreatorProbeVfsCtx *p = (CreatorProbeVfsCtx*)pVfs->pAppData;
  if( zName ){
    if( p->mode==4 && strstr(zName, "-lock")!=0
     && (flags & SQLITE_OPEN_READONLY)!=0 ){
      p->fired = 1;
      return SQLITE_CANTOPEN;
    }
    if( p->mode==5 && !p->fired && strstr(zName, p->zDbPath)!=0
     && strstr(zName, "-lock")==0
     && (flags & SQLITE_OPEN_READONLY)!=0 ){
      p->fired = 1;
      return SQLITE_CANTOPEN;
    }
  }
  return p->pBase->xOpen(p->pBase, zName, pFile, flags, pOutFlags);
}

static int cpVfsDelete(sqlite3_vfs *pVfs, const char *zName, int syncDir){
  CreatorProbeVfsCtx *p = (CreatorProbeVfsCtx*)pVfs->pAppData;
  return p->pBase->xDelete(p->pBase, zName, syncDir);
}

static int cpVfsAccess(
  sqlite3_vfs *pVfs, const char *zName, int flags, int *pResOut
){
  CreatorProbeVfsCtx *p = (CreatorProbeVfsCtx*)pVfs->pAppData;
  if( zName && strstr(zName, "-lock")!=0 && !p->fired
   && (p->mode==1 || p->mode==2 || p->mode==3) ){
    p->fired = 1;
    if( p->mode==1 && p->pHeldDb && p->pDoltImg && p->nDoltImg>0 ){
      p->pHeldDb->pMethods->xWrite(p->pHeldDb, p->pDoltImg, p->nDoltImg, 0);
    }else if( p->mode==2 && p->pHeldDb && p->pSqliteImg && p->nSqliteImg>0 ){
      p->pHeldDb->pMethods->xWrite(p->pHeldDb, p->pSqliteImg, p->nSqliteImg, 0);
    }
    if( p->pHeldDb ) p->pHeldDb->pMethods->xUnlock(p->pHeldDb, SQLITE_LOCK_NONE);
    if( p->pHeldLock ){
      p->pHeldLock->pMethods->xUnlock(p->pHeldLock, SQLITE_LOCK_NONE);
    }
  }
  return p->pBase->xAccess(p->pBase, zName, flags, pResOut);
}

static int cpVfsFullPathname(
  sqlite3_vfs *pVfs, const char *zName, int nOut, char *zOut
){
  CreatorProbeVfsCtx *p = (CreatorProbeVfsCtx*)pVfs->pAppData;
  return p->pBase->xFullPathname(p->pBase, zName, nOut, zOut);
}

static int cpVfsRandomness(sqlite3_vfs *pVfs, int nByte, char *zOut){
  CreatorProbeVfsCtx *p = (CreatorProbeVfsCtx*)pVfs->pAppData;
  return p->pBase->xRandomness(p->pBase, nByte, zOut);
}

static int cpVfsSleep(sqlite3_vfs *pVfs, int microseconds){
  CreatorProbeVfsCtx *p = (CreatorProbeVfsCtx*)pVfs->pAppData;
  return p->pBase->xSleep(p->pBase, microseconds);
}

static int cpVfsCurrentTime(sqlite3_vfs *pVfs, double *prNow){
  CreatorProbeVfsCtx *p = (CreatorProbeVfsCtx*)pVfs->pAppData;
  return p->pBase->xCurrentTime(p->pBase, prNow);
}

static int cpVfsGetLastError(sqlite3_vfs *pVfs, int nBuf, char *zBuf){
  CreatorProbeVfsCtx *p = (CreatorProbeVfsCtx*)pVfs->pAppData;
  return p->pBase->xGetLastError(p->pBase, nBuf, zBuf);
}

static int cpVfsCurrentTimeInt64(sqlite3_vfs *pVfs, sqlite3_int64 *piNow){
  CreatorProbeVfsCtx *p = (CreatorProbeVfsCtx*)pVfs->pAppData;
  return p->pBase->xCurrentTimeInt64(p->pBase, piNow);
}

typedef struct CpLockedFile CpLockedFile;
struct CpLockedFile {
  sqlite3_file *pFile;
  char *zPath;
};

static void cpUnlockAndClose(CpLockedFile *p){
  if( !p || !p->pFile ) return;
  p->pFile->pMethods->xUnlock(p->pFile, SQLITE_LOCK_NONE);
  p->pFile->pMethods->xClose(p->pFile);
  free(p->pFile);
  free(p->zPath);
  p->pFile = 0;
  p->zPath = 0;
}

static int cpOpenAndLock(
  sqlite3_vfs *pVfs, const char *zPath, int bExcl, CpLockedFile *pOut
){
  size_t n = strlen(zPath);
  int outFlags = 0;
  int rc;
  memset(pOut, 0, sizeof(*pOut));
  pOut->pFile = (sqlite3_file*)calloc(1, (size_t)pVfs->szOsFile);
  pOut->zPath = (char*)calloc(1, n + 2);
  if( !pOut->pFile || !pOut->zPath ){
    free(pOut->pFile);
    free(pOut->zPath);
    memset(pOut, 0, sizeof(*pOut));
    return 0;
  }
  memcpy(pOut->zPath, zPath, n);
  rc = pVfs->xOpen(pVfs, pOut->zPath, pOut->pFile,
                   SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_MAIN_DB,
                   &outFlags);
  if( rc!=SQLITE_OK ){
    free(pOut->pFile);
    free(pOut->zPath);
    memset(pOut, 0, sizeof(*pOut));
    return 0;
  }
  rc = pOut->pFile->pMethods->xLock(pOut->pFile, SQLITE_LOCK_SHARED);
  if( rc==SQLITE_OK ){
    rc = pOut->pFile->pMethods->xLock(pOut->pFile, SQLITE_LOCK_RESERVED);
  }
  if( rc==SQLITE_OK && bExcl ){
    rc = pOut->pFile->pMethods->xLock(pOut->pFile, SQLITE_LOCK_EXCLUSIVE);
  }
  if( rc!=SQLITE_OK ){
    cpUnlockAndClose(pOut);
    return 0;
  }
  return 1;
}

static unsigned char *cpCaptureSeedImage(
  const char *zTmpPath, int bSqlite, int *pnOut
){
  char zUri[512];
  sqlite3 *db = 0;
  FILE *f;
  long len;
  unsigned char *pBuf = 0;
  *pnOut = 0;
  dlTestRemoveDb(zTmpPath);
  if( bSqlite ){
    snprintf(zUri, sizeof(zUri), "file:%s?doltlite_engine=sqlite", zTmpPath);
    if( sqlite3_open_v2(zUri, &db,
            SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_URI, 0)!=SQLITE_OK ){
      if( db ) sqlite3_close(db);
      return 0;
    }
  }else{
    if( sqlite3_open(zTmpPath, &db)!=SQLITE_OK ){
      if( db ) sqlite3_close(db);
      return 0;
    }
  }
  (void)dlExecSql(db, "CREATE TABLE seed(v INTEGER PRIMARY KEY); INSERT INTO seed VALUES(1)");
  sqlite3_close(db);
  f = fopen(zTmpPath, "rb");
  if( f ){
    if( fseek(f, 0, SEEK_END)==0 ){
      len = ftell(f);
      if( len>0 && fseek(f, 0, SEEK_SET)==0 ){
        pBuf = (unsigned char*)malloc((size_t)len);
        if( pBuf && fread(pBuf, 1, (size_t)len, f)==(size_t)len ){
          *pnOut = (int)len;
        }else{
          free(pBuf);
          pBuf = 0;
        }
      }
    }
    fclose(f);
  }
  dlTestRemoveDb(zTmpPath);
  return pBuf;
}

static void test_zero_byte_creator_sidecar_distinction(void){
  const char *zPath = DOLTLITE_TEST_TMPDIR "/test_zero_byte_sidecar_dist.db";
  const char *zLock = DOLTLITE_TEST_TMPDIR "/.test_zero_byte_sidecar_dist.db-lock";
  const char *zSeed = DOLTLITE_TEST_TMPDIR "/test_zero_byte_sidecar_seed.db";
  char zUri[512];
  sqlite3_vfs *pBase = sqlite3_vfs_find(0);
  sqlite3_vfs wrapVfs;
  CreatorProbeVfsCtx vctx;
  CpLockedFile fDb, fLock;
  sqlite3 *peer = 0, *creator = 0;
  unsigned char *pDoltImg = 0, *pSqliteImg = 0;
  int nDoltImg = 0, nSqliteImg = 0;
  FILE *f;
  int mode;

  printf("--- Test 16: Zero-byte creator lock + sidecar distinction (#6576) ---\n");
  if( !pBase ) return;
  memset(&fDb, 0, sizeof(fDb));
  memset(&fLock, 0, sizeof(fLock));
  pDoltImg = cpCaptureSeedImage(zSeed, 0, &nDoltImg);
  pSqliteImg = cpCaptureSeedImage(zSeed, 1, &nSqliteImg);
  check("sidecar_16_seed_images", pDoltImg!=0 && nDoltImg>0 && pSqliteImg!=0 && nSqliteImg>0);

  /* 16a: DoltLite creator holds .db-lock (RESERVED) + 0-byte db (EXCLUSIVE).
  ** Peer must open on prolly engine and read rows once creator commits. */
  dlTestRemoveDb(zPath);
  remove(zLock);
  check("sidecar_16a_locks_acquired",
        cpOpenAndLock(pBase, zLock, 0, &fLock)
        && cpOpenAndLock(pBase, zPath, 1, &fDb));
  check("sidecar_16a_peer_open", sqlite3_open(zPath, &peer)==SQLITE_OK);
  check("sidecar_16a_peer_is_prolly",
        strcmp(dlQueryScalarText(peer, "SELECT doltlite_engine()"), "prolly")==0);
  cpUnlockAndClose(&fDb);
  cpUnlockAndClose(&fLock);
  check("sidecar_16a_creator_open", sqlite3_open(zPath, &creator)==SQLITE_OK);
  check("sidecar_16a_creator_write",
        dlExecSql(creator, "CREATE TABLE t(a INTEGER PRIMARY KEY); INSERT INTO t VALUES(42)")==SQLITE_OK);
  check("sidecar_16a_peer_sees_row",
        strcmp(dlQueryScalarText(peer, "SELECT a FROM t"), "42")==0);
  sqlite3_close(creator);
  sqlite3_close(peer);
  creator = peer = 0;

  /* 16b: Stale unlocked .db-lock beside a Stock SQLite creator holding
  ** RESERVED on a 0-byte db. Peer must still follow Stock SQLite ("orig"). */
  dlTestRemoveDb(zPath);
  remove(zLock);
  f = fopen(zPath, "wb"); if( f ) fclose(f);
  f = fopen(zLock, "wb"); if( f ) fclose(f);
  snprintf(zUri, sizeof(zUri), "file:%s?doltlite_engine=sqlite", zPath);
  check("sidecar_16b_sqlite_open",
        sqlite3_open_v2(zUri, &creator,
            SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_URI, 0)==SQLITE_OK);
  check("sidecar_16b_sqlite_begin",
        dlExecSql(creator, "BEGIN IMMEDIATE; CREATE TABLE s(x); INSERT INTO s VALUES(7)")==SQLITE_OK);
  check("sidecar_16b_peer_open", sqlite3_open(zPath, &peer)==SQLITE_OK);
  check("sidecar_16b_peer_is_orig",
        strcmp(dlQueryScalarText(peer, "SELECT doltlite_engine()"), "orig")==0);
  check("sidecar_16b_sqlite_commit", dlExecSql(creator, "COMMIT")==SQLITE_OK);
  check("sidecar_16b_peer_sees_row",
        strcmp(dlQueryScalarText(peer, "SELECT x FROM s"), "7")==0);
  sqlite3_close(peer);
  sqlite3_close(creator);
  peer = creator = 0;

  /* 16c: TOCTOU and open-error edge cases via wrapper VFS. */
  memset(&wrapVfs, 0, sizeof(wrapVfs));
  wrapVfs.iVersion = 2;
  wrapVfs.szOsFile = pBase->szOsFile;
  wrapVfs.mxPathname = pBase->mxPathname;
  wrapVfs.zName = "cp_toctou_vfs";
  wrapVfs.pAppData = &vctx;
  wrapVfs.xOpen = cpVfsOpen;
  wrapVfs.xDelete = cpVfsDelete;
  wrapVfs.xAccess = cpVfsAccess;
  wrapVfs.xFullPathname = cpVfsFullPathname;
  wrapVfs.xRandomness = cpVfsRandomness;
  wrapVfs.xSleep = cpVfsSleep;
  wrapVfs.xCurrentTime = cpVfsCurrentTime;
  wrapVfs.xGetLastError = cpVfsGetLastError;
  wrapVfs.xCurrentTimeInt64 = cpVfsCurrentTimeInt64;
  check("sidecar_16c_register_vfs", sqlite3_vfs_register(&wrapVfs, 0)==SQLITE_OK);

  for(mode=1; mode<=5; mode++){
    const char *zExpect = (mode==2 || mode==4) ? "orig" : "prolly";
    char lbl[64];
    dlTestRemoveDb(zPath);
    remove(zLock);
    memset(&vctx, 0, sizeof(vctx));
    vctx.pBase = pBase;
    vctx.zDbPath = zPath;
    vctx.pDoltImg = pDoltImg;
    vctx.nDoltImg = nDoltImg;
    vctx.pSqliteImg = pSqliteImg;
    vctx.nSqliteImg = nSqliteImg;
    vctx.mode = mode;
    if( mode==1 || mode==3 ){
      cpOpenAndLock(pBase, zLock, 0, &fLock);
      cpOpenAndLock(pBase, zPath, 1, &fDb);
    }else if( mode==2 || mode==5 ){
      cpOpenAndLock(pBase, zPath, 0, &fDb);
    }else if( mode==4 ){
      f = fopen(zLock, "wb"); if( f ) fclose(f);
      cpOpenAndLock(pBase, zPath, 0, &fDb);
    }
    vctx.pHeldDb = fDb.pFile;
    vctx.pHeldLock = fLock.pFile;
    peer = 0;
    snprintf(lbl, sizeof(lbl), "sidecar_16c_mode%d_open", mode);
    check(lbl, sqlite3_open_v2(zPath, &peer,
        SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE, "cp_toctou_vfs")==SQLITE_OK);
    snprintf(lbl, sizeof(lbl), "sidecar_16c_mode%d_fired", mode);
    check(lbl, vctx.fired==1);
    if( peer ){
      snprintf(lbl, sizeof(lbl), "sidecar_16c_mode%d_engine", mode);
      check(lbl, strcmp(dlQueryScalarText(peer, "SELECT doltlite_engine()"), zExpect)==0);
      sqlite3_close(peer);
    }
    cpUnlockAndClose(&fDb);
    cpUnlockAndClose(&fLock);
  }

  sqlite3_vfs_unregister(&wrapVfs);
  free(pDoltImg);
  free(pSqliteImg);
  dlTestRemoveDb(zPath);
  remove(zLock);
}

int main(){
  sqlite3 *db1 = 0, *db2 = 0, *db3 = 0, *db4 = 0;
  const char *dbpath = DOLTLITE_TEST_TMPDIR "/test_concurrent_write.db";
  int rc;

  dlTestRemoveDb(dbpath);

  printf("=== Concurrent Write Test ===\n\n");

  rc = sqlite3_open(dbpath, &db1);
  check("open_db1", rc==SQLITE_OK);
  rc = sqlite3_open(dbpath, &db2);
  check("open_db2", rc==SQLITE_OK);
  rc = sqlite3_open(dbpath, &db3);
  check("open_db3", rc==SQLITE_OK);
  rc = sqlite3_open(dbpath, &db4);
  check("open_db4", rc==SQLITE_OK);

  sqlite3_busy_timeout(db1, 5000);
  sqlite3_busy_timeout(db2, 5000);
  sqlite3_busy_timeout(db3, 5000);
  sqlite3_busy_timeout(db4, 5000);

  check("db1_on_main", strcmp(dlQueryScalarText(db1, "SELECT active_branch()"), "main")==0);
  check("db2_on_main", strcmp(dlQueryScalarText(db2, "SELECT active_branch()"), "main")==0);
  check("db3_on_main", strcmp(dlQueryScalarText(db3, "SELECT active_branch()"), "main")==0);
  check("db4_on_main", strcmp(dlQueryScalarText(db4, "SELECT active_branch()"), "main")==0);

  printf("--- Test 1: Schema setup from connection 1 ---\n");
  rc = dlExecSql(db1, "CREATE TABLE items(id INTEGER PRIMARY KEY, name TEXT, qty INTEGER)");
  check("create_table", rc==SQLITE_OK);
  rc = dlExecSql(db1, "INSERT INTO items VALUES(1, 'apple', 10)");
  check("seed_insert", rc==SQLITE_OK);
  dlQueryScalarText(db1, "SELECT dolt_commit('-A', '-m', 'initial schema and seed data')");

  check("db2_sees_table", strcmp(dlQueryScalarText(db2, "SELECT count(*) FROM items"), "1")==0);
  check("db3_sees_table", strcmp(dlQueryScalarText(db3, "SELECT count(*) FROM items"), "1")==0);
  check("db4_sees_table", strcmp(dlQueryScalarText(db4, "SELECT count(*) FROM items"), "1")==0);

  printf("--- Test 2: Single-writer INSERT, multi-reader verify ---\n");

  rc = dlExecSql(db1, "INSERT INTO items VALUES(2, 'banana', 20)");
  check("db1_insert_2", rc==SQLITE_OK);
  rc = dlExecSql(db1, "INSERT INTO items VALUES(3, 'cherry', 30)");
  check("db1_insert_3", rc==SQLITE_OK);
  rc = dlExecSql(db1, "INSERT INTO items VALUES(4, 'date', 40)");
  check("db1_insert_4", rc==SQLITE_OK);
  rc = dlExecSql(db1, "INSERT INTO items VALUES(5, 'elderberry', 50)");
  check("db1_insert_5", rc==SQLITE_OK);

  check("all_inserts_visible_db1", strcmp(dlQueryScalarText(db1, "SELECT count(*) FROM items"), "5")==0);
  check("all_inserts_visible_db2", strcmp(dlQueryScalarText(db2, "SELECT count(*) FROM items"), "5")==0);

  printf("--- Test 3: Single-writer UPDATE, multi-reader verify ---\n");

  rc = dlExecSql(db1, "UPDATE items SET qty=11 WHERE id=1");
  check("db1_update_1", rc==SQLITE_OK);
  rc = dlExecSql(db1, "UPDATE items SET qty=22 WHERE id=2");
  check("db1_update_2", rc==SQLITE_OK);
  rc = dlExecSql(db1, "UPDATE items SET qty=33 WHERE id=3");
  check("db1_update_3", rc==SQLITE_OK);
  rc = dlExecSql(db1, "UPDATE items SET qty=44 WHERE id=4");
  check("db1_update_4", rc==SQLITE_OK);

  check("update_visible_1", strcmp(dlQueryScalarText(db3, "SELECT qty FROM items WHERE id=1"), "11")==0);
  check("update_visible_2", strcmp(dlQueryScalarText(db4, "SELECT qty FROM items WHERE id=2"), "22")==0);
  check("update_visible_3", strcmp(dlQueryScalarText(db2, "SELECT qty FROM items WHERE id=3"), "33")==0);
  check("update_visible_4", strcmp(dlQueryScalarText(db3, "SELECT qty FROM items WHERE id=4"), "44")==0);

  printf("--- Test 4: Single-writer DELETE, multi-reader verify ---\n");

  rc = dlExecSql(db1, "DELETE FROM items WHERE id=5");
  check("db1_delete", rc==SQLITE_OK);

  check("delete_visible_db2", strcmp(dlQueryScalarText(db2, "SELECT count(*) FROM items"), "4")==0);
  check("delete_visible_db3", strcmp(dlQueryScalarText(db3, "SELECT count(*) FROM items"), "4")==0);

  printf("--- Test 5: Mixed operations, single writer ---\n");

  rc = dlExecSql(db1, "INSERT INTO items VALUES(6, 'fig', 60)");
  check("mix_insert", rc==SQLITE_OK);
  rc = dlExecSql(db1, "UPDATE items SET name='apricot' WHERE id=1");
  check("mix_update", rc==SQLITE_OK);
  rc = dlExecSql(db1, "DELETE FROM items WHERE id=4");
  check("mix_delete", rc==SQLITE_OK);

  check("final_count", strcmp(dlQueryScalarText(db2, "SELECT count(*) FROM items"), "4")==0);
  check("row1_name", strcmp(dlQueryScalarText(db3, "SELECT name FROM items WHERE id=1"), "apricot")==0);
  check("row6_exists", strcmp(dlQueryScalarText(db4, "SELECT name FROM items WHERE id=6"), "fig")==0);
  check("row4_gone", strcmp(dlQueryScalarText(db2, "SELECT count(*) FROM items WHERE id=4"), "0")==0);

  printf("--- Test 6: dolt_commit captures all writes ---\n");

  dlQueryScalarText(db1, "SELECT dolt_commit('-A', '-m', 'writes from single connection')");

  check("commit_log_db1",
    strcmp(dlQueryScalarText(db1, "SELECT message FROM dolt_log LIMIT 1"),
           "writes from single connection")==0);

  printf("--- Test 7: dolt_log shows commit from this session ---\n");

  check("log_has_entries", strcmp(dlQueryScalarText(db1, "SELECT count(*) FROM dolt_log"), "0")!=0);
  check("log_first",
    strcmp(dlQueryScalarText(db1, "SELECT message FROM dolt_log LIMIT 1"),
           "writes from single connection")==0);

  printf("--- Test 8: Reads from other connections while writing ---\n");

  rc = dlExecSql(db1, "INSERT INTO items VALUES(7, 'grape', 70)");
  check("write_for_read_test", rc==SQLITE_OK);

  check("read_during_write_db2",
    strcmp(dlQueryScalarText(db2, "SELECT count(*) FROM items"), "5")==0);
  check("read_during_write_db3",
    strcmp(dlQueryScalarText(db3, "SELECT name FROM items WHERE id=1"), "apricot")==0);
  check("read_during_write_db4",
    strcmp(dlQueryScalarText(db4, "SELECT count(*) FROM items WHERE id=7"), "1")==0);

  rc = dlExecSql(db1, "UPDATE items SET qty=77 WHERE id=7");
  check("update_write", rc==SQLITE_OK);

  check("read_after_update",
    strcmp(dlQueryScalarText(db3, "SELECT qty FROM items WHERE id=7"), "77")==0);

  printf("--- Test 9: Bulk writes from single connection ---\n");

  {
    int i;
    int totalOk = 0;
    for( i=100; i<110; i++ ){
      char sql[256];
      snprintf(sql, sizeof(sql), "INSERT INTO items VALUES(%d, 'bulk-%d', %d)", i, i, i*10);
      rc = dlExecSql(db1, sql);
      if( rc==SQLITE_OK ) totalOk++;
    }
    check("bulk_writes_all_succeeded", totalOk==10);
    check("bulk_count", strcmp(dlQueryScalarText(db1, "SELECT count(*) FROM items WHERE id>=100"), "10")==0);
  }

  printf("--- Test 10: Final commit and verification ---\n");

  dlQueryScalarText(db1, "SELECT dolt_commit('-A', '-m', 'bulk inserts and interleaved ops')");

  check("final_log_has_entries", strcmp(dlQueryScalarText(db1, "SELECT count(*) FROM dolt_log"), "0")!=0);
  check("final_log_msg",
    strcmp(dlQueryScalarText(db1, "SELECT message FROM dolt_log LIMIT 1"),
           "bulk inserts and interleaved ops")==0);

  check("final_total_db1", strcmp(dlQueryScalarText(db1, "SELECT count(*) FROM items"), "15")==0);
  {
    sqlite3 *fresh = 0;
    sqlite3_open(dbpath, &fresh);
    check("final_total_fresh", strcmp(dlQueryScalarText(fresh, "SELECT count(*) FROM items"), "15")==0);
    sqlite3_close(fresh);
  }

  sqlite3_close(db1);
  sqlite3_close(db2);
  sqlite3_close(db3);
  sqlite3_close(db4);
  dlTestRemoveDb(dbpath);

  test_multi_writer_dml();
  test_cross_thread_transaction();
  test_open_statement_snapshot();
  test_reset_probe_deleted_branch();
  test_concurrent_first_create_open_no_notadb();
  test_zero_byte_creator_sidecar_distinction();

  return dlTestSummary();
}
