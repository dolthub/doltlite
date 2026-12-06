#include <stdio.h>
#include <string.h>
#include <stdlib.h>
#include <ctype.h>
#include "sqlite3.h"
#include "lib/c_test_sql.h"

static int isValidHash(const char *s){
  int i;
  if( !s || strlen(s)!=40 ) return 0;
  for( i=0; i<40; i++ ){
    if( !isxdigit((unsigned char)s[i]) ) return 0;
  }
  return 1;
}

static int checkInvariants(sqlite3 *db, const char *context){
  int violations = 0;
  char label[256];

  {
    sqlite3_stmt *stmt = 0;
    int rc = sqlite3_prepare_v2(db,
      "SELECT name, hash FROM dolt_branches", -1, &stmt, 0);
    if( rc!=SQLITE_OK ){
      snprintf(label, sizeof(label), "%s: prepare dolt_branches", context);
      check(label, 0);
      violations++;
    }else{
      int nBranches = 0;
      while( sqlite3_step(stmt)==SQLITE_ROW ){
        const char *name = (const char*)sqlite3_column_text(stmt, 0);
        const char *hash = (const char*)sqlite3_column_text(stmt, 1);
        nBranches++;
        snprintf(label, sizeof(label), "%s: branch '%s' has valid hash",
                 context, name ? name : "NULL");
        if( !isValidHash(hash) ){
          check(label, 0);
          violations++;
        }else{
          check(label, 1);
        }
      }
      sqlite3_finalize(stmt);
      snprintf(label, sizeof(label), "%s: at least one branch exists", context);
      if( nBranches < 1 ){
        check(label, 0);
        violations++;
      }else{
        check(label, 1);
      }
    }
  }

  {
    sqlite3_stmt *stmt = 0;
    int rc = sqlite3_prepare_v2(db,
      "SELECT commit_hash, committer, date, message FROM dolt_log",
      -1, &stmt, 0);
    if( rc!=SQLITE_OK ){
      snprintf(label, sizeof(label), "%s: prepare dolt_log", context);
      check(label, 0);
      violations++;
    }else{
      int nCommits = 0;
      while( sqlite3_step(stmt)==SQLITE_ROW ){
        const char *hash = (const char*)sqlite3_column_text(stmt, 0);
        const char *date = (const char*)sqlite3_column_text(stmt, 2);
        const char *message = (const char*)sqlite3_column_text(stmt, 3);
        nCommits++;

        snprintf(label, sizeof(label), "%s: log commit %d has valid hash",
                 context, nCommits);
        if( !isValidHash(hash) ){
          check(label, 0); violations++;
        }else{
          check(label, 1);
        }

        snprintf(label, sizeof(label), "%s: log commit %d has message",
                 context, nCommits);
        if( !message || strlen(message)==0 ){
          check(label, 0); violations++;
        }else{
          check(label, 1);
        }

        snprintf(label, sizeof(label), "%s: log commit %d has date",
                 context, nCommits);
        if( !date || strlen(date)==0 ){
          check(label, 0); violations++;
        }else{
          check(label, 1);
        }
      }
      sqlite3_finalize(stmt);

      snprintf(label, sizeof(label), "%s: at least one commit in log", context);
      if( nCommits < 1 ){
        check(label, 0); violations++;
      }else{
        check(label, 1);
      }
    }
  }

  {
    const char *branch;
    char sql[512];
    int cnt;
    branch = dlQueryScalarText(db, "SELECT active_branch()");
    snprintf(label, sizeof(label), "%s: active_branch() non-empty", context);
    if( !branch || strlen(branch)==0 || strncmp(branch,"ERROR",5)==0 ){
      check(label, 0); violations++;
    }else{
      check(label, 1);

      snprintf(sql, sizeof(sql),
        "SELECT count(*) FROM dolt_branches WHERE name='%s'", branch);
      cnt = dlQueryInt64(db, sql, -1);
      snprintf(label, sizeof(label),
        "%s: active_branch '%s' exists in dolt_branches", context, branch);
      if( cnt!=1 ){
        check(label, 0); violations++;
      }else{
        check(label, 1);
      }
    }
  }

  {
    sqlite3_stmt *stmt = 0;
    int rc = sqlite3_prepare_v2(db,
      "SELECT name FROM sqlite_master WHERE type='table'",
      -1, &stmt, 0);
    if( rc==SQLITE_OK ){
      while( sqlite3_step(stmt)==SQLITE_ROW ){
        const char *tname = (const char*)sqlite3_column_text(stmt, 0);
        if( tname ){
          char sql[512];
          int cnt;
          snprintf(sql, sizeof(sql), "SELECT count(*) FROM \"%s\"", tname);
          cnt = dlQueryInt64(db, sql, -1);
          snprintf(label, sizeof(label),
            "%s: table '%s' is queryable", context, tname);
          if( cnt < 0 ){
            check(label, 0); violations++;
          }else{
            check(label, 1);
          }
        }
      }
      sqlite3_finalize(stmt);
    }
  }

  {
    sqlite3_stmt *stmt = 0;
    int rc = sqlite3_prepare_v2(db,
      "SELECT table_name, staged, status FROM dolt_status",
      -1, &stmt, 0);
    snprintf(label, sizeof(label), "%s: dolt_status is queryable", context);
    if( rc!=SQLITE_OK ){
      check(label, 0); violations++;
    }else{
      check(label, 1);
      while( sqlite3_step(stmt)==SQLITE_ROW ){
        const char *tname = (const char*)sqlite3_column_text(stmt, 0);
        int staged = sqlite3_column_int(stmt, 1);
        const char *status = (const char*)sqlite3_column_text(stmt, 2);
        (void)tname; (void)staged; (void)status;
      }
      sqlite3_finalize(stmt);
    }
  }

  return violations;
}

static void checkCleanStatus(sqlite3 *db, const char *context){
  char label[256];
  int cnt = dlQueryInt64(db, "SELECT count(*) FROM dolt_status", -1);
  snprintf(label, sizeof(label),
    "%s: dolt_status shows no uncommitted changes", context);
  check(label, cnt==0);
}


static void test_basic_commit(void){
  sqlite3 *db = 0;
  const char *dbpath = DOLTLITE_TEST_TMPDIR "/test_inv_basic.db";

  printf("--- Test 1: Basic create/insert/commit ---\n");
  dlTestRemoveDb(dbpath);

  check("open_basic", sqlite3_open(dbpath, &db)==SQLITE_OK);
  dlExecSql(db, "CREATE TABLE t1(id INTEGER PRIMARY KEY, name TEXT)");
  dlExecSql(db, "INSERT INTO t1 VALUES(1, 'alice')");
  dlExecSql(db, "INSERT INTO t1 VALUES(2, 'bob')");
  dlQueryScalarText(db, "SELECT dolt_commit('-A', '-m', 'Initial commit')");

  checkInvariants(db, "basic_commit");
  checkCleanStatus(db, "basic_commit");

  sqlite3_close(db);
  dlTestRemoveDb(dbpath);
}

static void test_multi_branch(void){
  sqlite3 *db = 0;
  const char *dbpath = DOLTLITE_TEST_TMPDIR "/test_inv_multibranch.db";

  printf("--- Test 2: Multiple branches with commits ---\n");
  dlTestRemoveDb(dbpath);

  check("open_multibranch", sqlite3_open(dbpath, &db)==SQLITE_OK);

  dlExecSql(db, "CREATE TABLE t1(id INTEGER PRIMARY KEY, val TEXT)");
  dlExecSql(db, "INSERT INTO t1 VALUES(1, 'main-init')");
  dlQueryScalarText(db, "SELECT dolt_commit('-A', '-m', 'init on main')");

  dlQueryScalarText(db, "SELECT dolt_branch('dev')");
  dlQueryScalarText(db, "SELECT dolt_branch('staging')");

  dlQueryScalarText(db, "SELECT dolt_checkout('dev')");
  dlExecSql(db, "INSERT INTO t1 VALUES(2, 'dev-row')");
  dlQueryScalarText(db, "SELECT dolt_commit('-A', '-m', 'dev commit')");
  checkInvariants(db, "multibranch_dev");
  checkCleanStatus(db, "multibranch_dev");

  dlQueryScalarText(db, "SELECT dolt_checkout('staging')");
  dlExecSql(db, "INSERT INTO t1 VALUES(3, 'staging-row')");
  dlQueryScalarText(db, "SELECT dolt_commit('-A', '-m', 'staging commit')");
  checkInvariants(db, "multibranch_staging");
  checkCleanStatus(db, "multibranch_staging");

  dlQueryScalarText(db, "SELECT dolt_checkout('main')");
  checkInvariants(db, "multibranch_main");
  checkCleanStatus(db, "multibranch_main");

  check("three_branches", dlQueryInt64(db, "SELECT count(*) FROM dolt_branches", -1)==3);

  sqlite3_close(db);
  dlTestRemoveDb(dbpath);
}

static void test_merge(void){
  sqlite3 *db = 0;
  const char *dbpath = DOLTLITE_TEST_TMPDIR "/test_inv_merge.db";

  printf("--- Test 3: Merge two branches ---\n");
  dlTestRemoveDb(dbpath);

  check("open_merge", sqlite3_open(dbpath, &db)==SQLITE_OK);

  dlExecSql(db, "CREATE TABLE t1(id INTEGER PRIMARY KEY, val TEXT)");
  dlExecSql(db, "INSERT INTO t1 VALUES(1, 'init')");
  dlQueryScalarText(db, "SELECT dolt_commit('-A', '-m', 'init')");

  dlQueryScalarText(db, "SELECT dolt_branch('feature')");
  dlQueryScalarText(db, "SELECT dolt_checkout('feature')");
  dlExecSql(db, "INSERT INTO t1 VALUES(2, 'feature-data')");
  dlQueryScalarText(db, "SELECT dolt_commit('-A', '-m', 'feature commit')");

  dlQueryScalarText(db, "SELECT dolt_checkout('main')");
  dlExecSql(db, "INSERT INTO t1 VALUES(3, 'main-data')");
  dlQueryScalarText(db, "SELECT dolt_commit('-A', '-m', 'main commit')");

  dlQueryScalarText(db, "SELECT dolt_merge('feature')");
  checkInvariants(db, "after_merge");

  check("merge_row_count", dlQueryInt64(db, "SELECT count(*) FROM t1", -1)==3);

  sqlite3_close(db);
  dlTestRemoveDb(dbpath);
}

static void test_insert_delete(void){
  sqlite3 *db = 0;
  const char *dbpath = DOLTLITE_TEST_TMPDIR "/test_inv_del.db";

  printf("--- Test 4: Insert then delete rows ---\n");
  dlTestRemoveDb(dbpath);

  check("open_del", sqlite3_open(dbpath, &db)==SQLITE_OK);

  dlExecSql(db, "CREATE TABLE t1(id INTEGER PRIMARY KEY, val TEXT)");
  dlExecSql(db, "INSERT INTO t1 VALUES(1, 'a')");
  dlExecSql(db, "INSERT INTO t1 VALUES(2, 'b')");
  dlExecSql(db, "INSERT INTO t1 VALUES(3, 'c')");
  dlExecSql(db, "INSERT INTO t1 VALUES(4, 'd')");
  dlQueryScalarText(db, "SELECT dolt_commit('-A', '-m', 'add 4 rows')");
  checkInvariants(db, "insert_phase");
  checkCleanStatus(db, "insert_phase");

  dlExecSql(db, "DELETE FROM t1 WHERE id IN (2, 4)");
  dlQueryScalarText(db, "SELECT dolt_commit('-A', '-m', 'delete rows 2 and 4')");
  checkInvariants(db, "delete_phase");
  checkCleanStatus(db, "delete_phase");

  check("remaining_rows", dlQueryInt64(db, "SELECT count(*) FROM t1", -1)==2);

  sqlite3_close(db);
  dlTestRemoveDb(dbpath);
}

static void test_sequential_commits(void){
  sqlite3 *db = 0;
  const char *dbpath = DOLTLITE_TEST_TMPDIR "/test_inv_seq.db";
  int i;

  printf("--- Test 5: 10 sequential commits ---\n");
  dlTestRemoveDb(dbpath);

  check("open_seq", sqlite3_open(dbpath, &db)==SQLITE_OK);

  dlExecSql(db, "CREATE TABLE t1(id INTEGER PRIMARY KEY, val TEXT)");
  dlQueryScalarText(db, "SELECT dolt_commit('-A', '-m', 'create table')");
  checkInvariants(db, "seq_0");

  for( i=1; i<=10; i++ ){
    char sql[256], ctx[64], msg[64];
    switch( i % 4 ){
      case 1:
        snprintf(sql, sizeof(sql),
          "INSERT INTO t1 VALUES(%d, 'row%d')", i*10, i);
        break;
      case 2:
        snprintf(sql, sizeof(sql),
          "UPDATE t1 SET val='updated%d' WHERE id=(SELECT min(id) FROM t1)", i);
        break;
      case 3:
        snprintf(sql, sizeof(sql),
          "INSERT INTO t1 VALUES(%d, 'extra%d')", i*10+1, i);
        break;
      case 0:
        snprintf(sql, sizeof(sql),
          "DELETE FROM t1 WHERE id=(SELECT max(id) FROM t1)");
        break;
    }
    dlExecSql(db, sql);
    snprintf(msg, sizeof(msg), "SELECT dolt_commit('-A', '-m', 'commit %d')", i);
    dlQueryScalarText(db, msg);
    snprintf(ctx, sizeof(ctx), "seq_%d", i);
    checkInvariants(db, ctx);
    checkCleanStatus(db, ctx);
  }

  check("seq_log_count", dlQueryInt64(db, "SELECT count(*) FROM dolt_log", -1)==12);

  sqlite3_close(db);
  dlTestRemoveDb(dbpath);
}

static void test_schema_change(void){
  sqlite3 *db = 0;
  const char *dbpath = DOLTLITE_TEST_TMPDIR "/test_inv_schema.db";
  const char *r;

  printf("--- Test 6: Schema change on branch ---\n");
  dlTestRemoveDb(dbpath);

  check("open_schema", sqlite3_open(dbpath, &db)==SQLITE_OK);

  dlExecSql(db, "CREATE TABLE t1(id INTEGER PRIMARY KEY, name TEXT)");
  dlExecSql(db, "INSERT INTO t1 VALUES(1, 'alice')");
  dlQueryScalarText(db, "SELECT dolt_commit('-A', '-m', 'init')");

  dlQueryScalarText(db, "SELECT dolt_branch('schema-change')");
  dlQueryScalarText(db, "SELECT dolt_checkout('schema-change')");
  dlExecSql(db, "ALTER TABLE t1 ADD COLUMN age INTEGER DEFAULT 0");
  dlExecSql(db, "UPDATE t1 SET age=30 WHERE id=1");
  dlQueryScalarText(db, "SELECT dolt_commit('-A', '-m', 'add age column')");
  checkInvariants(db, "schema_branch");
  checkCleanStatus(db, "schema_branch");

  dlQueryScalarText(db, "SELECT dolt_checkout('main')");
  checkInvariants(db, "schema_main_after");
  checkCleanStatus(db, "schema_main_after");

  r = dlQueryScalarText(db, "SELECT age FROM t1");
  check("main_no_age_column", strncmp(r, "ERROR", 5)==0);

  sqlite3_close(db);
  dlTestRemoveDb(dbpath);
}

static void test_gc(void){
  sqlite3 *db = 0;
  const char *dbpath = DOLTLITE_TEST_TMPDIR "/test_inv_gc.db";

  printf("--- Test 7: GC preserves invariants ---\n");
  dlTestRemoveDb(dbpath);

  check("open_gc", sqlite3_open(dbpath, &db)==SQLITE_OK);

  dlExecSql(db, "CREATE TABLE t1(id INTEGER PRIMARY KEY, val TEXT)");
  dlExecSql(db, "INSERT INTO t1 VALUES(1, 'a')");
  dlQueryScalarText(db, "SELECT dolt_commit('-A', '-m', 'c1')");
  dlExecSql(db, "INSERT INTO t1 VALUES(2, 'b')");
  dlQueryScalarText(db, "SELECT dolt_commit('-A', '-m', 'c2')");
  dlExecSql(db, "INSERT INTO t1 VALUES(3, 'c')");
  dlQueryScalarText(db, "SELECT dolt_commit('-A', '-m', 'c3')");

  dlQueryScalarText(db, "SELECT dolt_gc()");
  checkInvariants(db, "after_gc");
  checkCleanStatus(db, "after_gc");

  check("gc_data_intact", dlQueryInt64(db, "SELECT count(*) FROM t1", -1)==3);
  check("gc_log_intact", dlQueryInt64(db, "SELECT count(*) FROM dolt_log", -1)==4);

  sqlite3_close(db);
  dlTestRemoveDb(dbpath);
}

static void test_reset_hard(void){
  sqlite3 *db = 0;
  const char *dbpath = DOLTLITE_TEST_TMPDIR "/test_inv_reset.db";

  printf("--- Test 8: Reset --hard preserves invariants ---\n");
  dlTestRemoveDb(dbpath);

  check("open_reset", sqlite3_open(dbpath, &db)==SQLITE_OK);

  dlExecSql(db, "CREATE TABLE t1(id INTEGER PRIMARY KEY, val TEXT)");
  dlExecSql(db, "INSERT INTO t1 VALUES(1, 'original')");
  dlQueryScalarText(db, "SELECT dolt_commit('-A', '-m', 'init')");

  dlExecSql(db, "INSERT INTO t1 VALUES(2, 'uncommitted')");
  dlExecSql(db, "UPDATE t1 SET val='modified' WHERE id=1");

  check("dirty_before_reset",
    dlQueryInt64(db, "SELECT count(*) FROM dolt_status", -1) > 0);

  dlQueryScalarText(db, "SELECT dolt_reset('--hard')");
  checkInvariants(db, "after_reset");
  checkCleanStatus(db, "after_reset");

  check("reset_data", strcmp(dlQueryScalarText(db, "SELECT val FROM t1 WHERE id=1"),
                             "original")==0);
  check("reset_row_count", dlQueryInt64(db, "SELECT count(*) FROM t1", -1)==1);

  sqlite3_close(db);
  dlTestRemoveDb(dbpath);
}

static void test_random_operations(void){
  sqlite3 *db = 0;
  const char *dbpath = DOLTLITE_TEST_TMPDIR "/test_inv_random.db";
  int i;

  printf("--- Test 9: 100 random operations ---\n");
  dlTestRemoveDb(dbpath);

  check("open_random", sqlite3_open(dbpath, &db)==SQLITE_OK);

  dlExecSql(db, "CREATE TABLE t1(id INTEGER PRIMARY KEY, val TEXT)");
  dlQueryScalarText(db, "SELECT dolt_commit('-A', '-m', 'init')");

  srand(42); /* Deterministic seed */
  for( i=0; i<100; i++ ){
    char sql[256];
    int op = rand() % 5;
    switch( op ){
      case 0: /* INSERT */
        snprintf(sql, sizeof(sql),
          "INSERT OR IGNORE INTO t1 VALUES(%d, 'v%d')", rand()%500, i);
        dlExecSql(db, sql);
        break;
      case 1: /* UPDATE */
        snprintf(sql, sizeof(sql),
          "UPDATE t1 SET val='u%d' WHERE id=(SELECT id FROM t1 ORDER BY RANDOM() LIMIT 1)", i);
        dlExecSql(db, sql);
        break;
      case 2: /* DELETE */
        dlExecSql(db, "DELETE FROM t1 WHERE id=(SELECT id FROM t1 ORDER BY RANDOM() LIMIT 1)");
        break;
      case 3: /* COMMIT */
        snprintf(sql, sizeof(sql),
          "SELECT dolt_commit('-A', '-m', 'random op %d')", i);
        dlQueryScalarText(db, sql);
        break;
      case 4: /* SELECT (read-only, verify no crash) */
        dlQueryScalarText(db, "SELECT count(*) FROM t1");
        break;
    }
  }

  dlQueryScalarText(db, "SELECT dolt_commit('-A', '-m', 'final random commit')");
  checkInvariants(db, "after_random_100");
  checkCleanStatus(db, "after_random_100");

  sqlite3_close(db);
  dlTestRemoveDb(dbpath);
}

static void test_multi_table(void){
  sqlite3 *db = 0;
  const char *dbpath = DOLTLITE_TEST_TMPDIR "/test_inv_multi.db";

  printf("--- Test 10: Multiple tables ---\n");
  dlTestRemoveDb(dbpath);

  check("open_multi", sqlite3_open(dbpath, &db)==SQLITE_OK);

  dlExecSql(db, "CREATE TABLE users(id INTEGER PRIMARY KEY, name TEXT)");
  dlExecSql(db, "CREATE TABLE posts(id INTEGER PRIMARY KEY, uid INTEGER, title TEXT)");
  dlExecSql(db, "CREATE TABLE tags(id INTEGER PRIMARY KEY, pid INTEGER, tag TEXT)");
  dlExecSql(db, "INSERT INTO users VALUES(1,'alice')");
  dlExecSql(db, "INSERT INTO users VALUES(2,'bob')");
  dlExecSql(db, "INSERT INTO posts VALUES(1,1,'Hello')");
  dlExecSql(db, "INSERT INTO posts VALUES(2,2,'World')");
  dlExecSql(db, "INSERT INTO tags VALUES(1,1,'intro')");
  dlQueryScalarText(db, "SELECT dolt_commit('-A', '-m', 'multi table init')");
  checkInvariants(db, "multi_table");
  checkCleanStatus(db, "multi_table");

  dlExecSql(db, "INSERT INTO users VALUES(3,'charlie')");
  dlExecSql(db, "INSERT INTO posts VALUES(3,3,'Third post')");
  dlExecSql(db, "INSERT INTO tags VALUES(2,3,'new')");
  dlExecSql(db, "DELETE FROM tags WHERE id=1");
  dlQueryScalarText(db, "SELECT dolt_commit('-A', '-m', 'multi table update')");
  checkInvariants(db, "multi_table_updated");
  checkCleanStatus(db, "multi_table_updated");

  sqlite3_close(db);
  dlTestRemoveDb(dbpath);
}

static void test_diverge_merge(void){
  sqlite3 *db = 0;
  const char *dbpath = DOLTLITE_TEST_TMPDIR "/test_inv_divmerge.db";

  printf("--- Test 11: Diverge and merge ---\n");
  dlTestRemoveDb(dbpath);

  check("open_divmerge", sqlite3_open(dbpath, &db)==SQLITE_OK);

  dlExecSql(db, "CREATE TABLE t1(id INTEGER PRIMARY KEY, val TEXT)");
  dlExecSql(db, "INSERT INTO t1 VALUES(1, 'shared')");
  dlQueryScalarText(db, "SELECT dolt_commit('-A', '-m', 'init')");

  dlQueryScalarText(db, "SELECT dolt_branch('branch_a')");
  dlQueryScalarText(db, "SELECT dolt_branch('branch_b')");

  dlQueryScalarText(db, "SELECT dolt_checkout('branch_a')");
  dlExecSql(db, "INSERT INTO t1 VALUES(100, 'from_a')");
  dlQueryScalarText(db, "SELECT dolt_commit('-A', '-m', 'branch_a work')");
  checkInvariants(db, "branch_a");

  dlQueryScalarText(db, "SELECT dolt_checkout('branch_b')");
  dlExecSql(db, "INSERT INTO t1 VALUES(200, 'from_b')");
  dlQueryScalarText(db, "SELECT dolt_commit('-A', '-m', 'branch_b work')");
  checkInvariants(db, "branch_b");

  dlQueryScalarText(db, "SELECT dolt_checkout('main')");
  dlQueryScalarText(db, "SELECT dolt_merge('branch_a')");
  checkInvariants(db, "merge_a_into_main");

  dlQueryScalarText(db, "SELECT dolt_merge('branch_b')");
  checkInvariants(db, "merge_b_into_main");

  check("merged_all_rows", dlQueryInt64(db, "SELECT count(*) FROM t1", -1)==3);

  sqlite3_close(db);
  dlTestRemoveDb(dbpath);
}

static void test_gc_after_branch_delete(void){
  sqlite3 *db = 0;
  const char *dbpath = DOLTLITE_TEST_TMPDIR "/test_inv_gcbr.db";

  printf("--- Test 12: GC after branch deletion ---\n");
  dlTestRemoveDb(dbpath);

  check("open_gcbr", sqlite3_open(dbpath, &db)==SQLITE_OK);

  dlExecSql(db, "CREATE TABLE t1(id INTEGER PRIMARY KEY, val TEXT)");
  dlExecSql(db, "INSERT INTO t1 VALUES(1, 'init')");
  dlQueryScalarText(db, "SELECT dolt_commit('-A', '-m', 'init')");

  dlQueryScalarText(db, "SELECT dolt_branch('ephemeral')");
  dlQueryScalarText(db, "SELECT dolt_checkout('ephemeral')");
  dlExecSql(db, "INSERT INTO t1 VALUES(2, 'ephemeral')");
  dlQueryScalarText(db, "SELECT dolt_commit('-A', '-m', 'ephemeral commit')");

  dlQueryScalarText(db, "SELECT dolt_checkout('main')");
  dlQueryScalarText(db, "SELECT dolt_branch('-d', 'ephemeral')");
  dlQueryScalarText(db, "SELECT dolt_gc()");

  checkInvariants(db, "gc_after_branch_delete");
  checkCleanStatus(db, "gc_after_branch_delete");
  check("gcbr_data", dlQueryInt64(db, "SELECT count(*) FROM t1", -1)==1);

  sqlite3_close(db);
  dlTestRemoveDb(dbpath);
}

static void test_persistence(void){
  sqlite3 *db = 0;
  const char *dbpath = DOLTLITE_TEST_TMPDIR "/test_inv_persist.db";

  printf("--- Test 13: Persistence across reopen ---\n");
  dlTestRemoveDb(dbpath);

  check("open_persist1", sqlite3_open(dbpath, &db)==SQLITE_OK);
  dlExecSql(db, "CREATE TABLE t1(id INTEGER PRIMARY KEY, val TEXT)");
  dlExecSql(db, "INSERT INTO t1 VALUES(1, 'persistent')");
  dlQueryScalarText(db, "SELECT dolt_commit('-A', '-m', 'persist commit')");
  dlQueryScalarText(db, "SELECT dolt_branch('saved')");
  sqlite3_close(db);

  db = 0;
  check("open_persist2", sqlite3_open(dbpath, &db)==SQLITE_OK);
  checkInvariants(db, "after_reopen");
  checkCleanStatus(db, "after_reopen");

  check("persist_data", strcmp(dlQueryScalarText(db, "SELECT val FROM t1 WHERE id=1"),
                               "persistent")==0);
  check("persist_branches",
    dlQueryInt64(db, "SELECT count(*) FROM dolt_branches", -1)==2);

  sqlite3_close(db);
  dlTestRemoveDb(dbpath);
}

static void test_large_table(void){
  sqlite3 *db = 0;
  const char *dbpath = DOLTLITE_TEST_TMPDIR "/test_inv_large.db";
  int i;

  printf("--- Test 14: Large table (500 rows) ---\n");
  dlTestRemoveDb(dbpath);

  check("open_large", sqlite3_open(dbpath, &db)==SQLITE_OK);

  dlExecSql(db, "CREATE TABLE t1(id INTEGER PRIMARY KEY, val TEXT)");
  dlExecSql(db, "BEGIN");
  for( i=0; i<500; i++ ){
    char sql[128];
    snprintf(sql, sizeof(sql), "INSERT INTO t1 VALUES(%d, 'row_%d')", i, i);
    dlExecSql(db, sql);
  }
  dlExecSql(db, "COMMIT");
  dlQueryScalarText(db, "SELECT dolt_commit('-A', '-m', 'bulk insert 500 rows')");

  checkInvariants(db, "large_table");
  checkCleanStatus(db, "large_table");
  check("large_count", dlQueryInt64(db, "SELECT count(*) FROM t1", -1)==500);

  sqlite3_close(db);
  dlTestRemoveDb(dbpath);
}

static void test_drop_table(void){
  sqlite3 *db = 0;
  const char *dbpath = DOLTLITE_TEST_TMPDIR "/test_inv_drop.db";
  const char *r;

  printf("--- Test 15: Drop table ---\n");
  dlTestRemoveDb(dbpath);

  check("open_drop", sqlite3_open(dbpath, &db)==SQLITE_OK);

  dlExecSql(db, "CREATE TABLE t1(id INTEGER PRIMARY KEY, val TEXT)");
  dlExecSql(db, "CREATE TABLE t2(id INTEGER PRIMARY KEY, val TEXT)");
  dlExecSql(db, "INSERT INTO t1 VALUES(1, 'a')");
  dlExecSql(db, "INSERT INTO t2 VALUES(1, 'b')");
  dlQueryScalarText(db, "SELECT dolt_commit('-A', '-m', 'two tables')");
  checkInvariants(db, "before_drop");

  dlExecSql(db, "DROP TABLE t2");
  dlQueryScalarText(db, "SELECT dolt_commit('-A', '-m', 'drop t2')");
  checkInvariants(db, "after_drop");
  checkCleanStatus(db, "after_drop");

  r = dlQueryScalarText(db, "SELECT count(*) FROM t2");
  check("t2_gone", strncmp(r, "ERROR", 5)==0);

  sqlite3_close(db);
  dlTestRemoveDb(dbpath);
}

static void test_staging(void){
  sqlite3 *db = 0;
  const char *dbpath = DOLTLITE_TEST_TMPDIR "/test_inv_staging.db";

  printf("--- Test 16: Staging workflow ---\n");
  dlTestRemoveDb(dbpath);

  check("open_staging", sqlite3_open(dbpath, &db)==SQLITE_OK);

  dlExecSql(db, "CREATE TABLE t1(id INTEGER PRIMARY KEY, val TEXT)");
  dlExecSql(db, "INSERT INTO t1 VALUES(1, 'a')");
  dlQueryScalarText(db, "SELECT dolt_commit('-A', '-m', 'init')");

  dlExecSql(db, "INSERT INTO t1 VALUES(2, 'b')");
  dlQueryScalarText(db, "SELECT dolt_add('t1')");

  check("staging_has_staged",
    dlQueryInt64(db, "SELECT count(*) FROM dolt_status WHERE staged=1", -1) > 0);

  checkInvariants(db, "with_staged_changes");

  dlQueryScalarText(db, "SELECT dolt_commit('-m', 'staged commit')");
  checkInvariants(db, "after_staged_commit");
  checkCleanStatus(db, "after_staged_commit");

  sqlite3_close(db);
  dlTestRemoveDb(dbpath);
}

static void test_reset_to_hash(void){
  sqlite3 *db = 0;
  const char *dbpath = DOLTLITE_TEST_TMPDIR "/test_inv_resethash.db";
  const char *h;
  char hash1[64];

  printf("--- Test 17: Reset to specific commit hash ---\n");
  dlTestRemoveDb(dbpath);

  check("open_resethash", sqlite3_open(dbpath, &db)==SQLITE_OK);

  dlExecSql(db, "CREATE TABLE t1(id INTEGER PRIMARY KEY, val TEXT)");
  dlExecSql(db, "INSERT INTO t1 VALUES(1, 'v1')");
  dlQueryScalarText(db, "SELECT dolt_commit('-A', '-m', 'c1')");

  h = dlQueryScalarText(db, "SELECT commit_hash FROM dolt_log LIMIT 1");
  snprintf(hash1, sizeof(hash1), "%s", h);

  dlExecSql(db, "INSERT INTO t1 VALUES(2, 'v2')");
  dlQueryScalarText(db, "SELECT dolt_commit('-A', '-m', 'c2')");

  dlExecSql(db, "INSERT INTO t1 VALUES(3, 'v3')");
  dlQueryScalarText(db, "SELECT dolt_commit('-A', '-m', 'c3')");

  check("before_reset_3_commits",
    dlQueryInt64(db, "SELECT count(*) FROM dolt_log", -1)==4);

  {
    char sql[256];
    snprintf(sql, sizeof(sql), "SELECT dolt_reset('--hard','%s')", hash1);
    dlQueryScalarText(db, sql);
  }

  checkInvariants(db, "after_reset_to_hash");
  checkCleanStatus(db, "after_reset_to_hash");
  check("reset_to_c1", dlQueryInt64(db, "SELECT count(*) FROM t1", -1)==1);

  sqlite3_close(db);
  dlTestRemoveDb(dbpath);
}

static void test_single_row_mutation_fast_path(void){
  sqlite3 *db = 0;
  const char *dbpath = DOLTLITE_TEST_TMPDIR "/test_inv_single_mutation.db";
  int i;

  printf("--- Test 18: Single-row mutation fast path shape ---\n");
  dlTestRemoveDb(dbpath);

  check("open_single_mutation", sqlite3_open(dbpath, &db)==SQLITE_OK);

  dlExecSql(db, "CREATE TABLE t1(id INTEGER PRIMARY KEY, val TEXT)");
  dlExecSql(db, "BEGIN");
  for( i=1; i<=5000; i++ ){
    char sql[128];
    snprintf(sql, sizeof(sql), "INSERT INTO t1 VALUES(%d, 'row_%d')", i, i);
    dlExecSql(db, sql);
  }
  dlExecSql(db, "COMMIT");

  dlExecSql(db, "DELETE FROM t1 WHERE id=2500");
  dlExecSql(db, "INSERT INTO t1 VALUES(2500, 'restored')");
  dlExecSql(db, "DELETE FROM t1 WHERE id=3333");
  dlExecSql(db, "INSERT INTO t1 VALUES(3333, 'again')");

  check("single_mutation_count",
    dlQueryInt64(db, "SELECT count(*) FROM t1", -1)==5000);
  check("single_mutation_min",
    dlQueryInt64(db, "SELECT min(id) FROM t1", -1)==1);
  check("single_mutation_max",
    dlQueryInt64(db, "SELECT max(id) FROM t1", -1)==5000);
  check("single_mutation_value_2500",
    strcmp(dlQueryScalarText(db, "SELECT val FROM t1 WHERE id=2500"),
           "restored")==0);
  check("single_mutation_value_3333",
    strcmp(dlQueryScalarText(db, "SELECT val FROM t1 WHERE id=3333"),
           "again")==0);
  check("single_mutation_integrity",
    strcmp(dlQueryScalarText(db, "PRAGMA integrity_check"), "ok")==0);

  dlExecSql(db, "CREATE TABLE tblob(id BLOB PRIMARY KEY, val TEXT, pad TEXT)");
  dlExecSql(db, "BEGIN");
  for( i=1; i<=5000; i++ ){
    char sql[256];
    snprintf(sql, sizeof(sql),
      "INSERT INTO tblob VALUES(x'%032x', 'row_%d', 'pad')", i, i);
    dlExecSql(db, sql);
  }
  dlExecSql(db, "COMMIT");

  dlExecSql(db,
    "UPDATE tblob SET val='short' WHERE id=x'000000000000000000000000000009c4'");
  dlExecSql(db,
    "UPDATE tblob SET val='this replacement is intentionally longer' "
    "WHERE id=x'00000000000000000000000000000d05'");

  check("single_mutation_blob_count",
    dlQueryInt64(db, "SELECT count(*) FROM tblob", -1)==5000);
  check("single_mutation_blob_short",
    strcmp(dlQueryScalarText(db,
      "SELECT val FROM tblob WHERE id=x'000000000000000000000000000009c4'"),
      "short")==0);
  check("single_mutation_blob_long",
    strcmp(dlQueryScalarText(db,
      "SELECT val FROM tblob WHERE id=x'00000000000000000000000000000d05'"),
      "this replacement is intentionally longer")==0);
  check("single_mutation_blob_integrity",
    strcmp(dlQueryScalarText(db, "PRAGMA integrity_check"), "ok")==0);

  dlExecSql(db, "CREATE TABLE ttext(id TEXT PRIMARY KEY, k INTEGER, val TEXT)");
  dlExecSql(db, "CREATE INDEX ttext_k ON ttext(k)");
  dlExecSql(db, "BEGIN");
  for( i=1; i<=5000; i++ ){
    char sql[256];
    snprintf(sql, sizeof(sql),
      "INSERT INTO ttext VALUES('%032x', %d, 'row_%d')", i, i, i);
    dlExecSql(db, sql);
  }
  dlExecSql(db, "COMMIT");

  dlExecSql(db,
    "UPDATE ttext SET k=8001 "
    "WHERE id='000000000000000000000000000009c4'");
  dlExecSql(db,
    "UPDATE ttext SET k=8002 "
    "WHERE id='00000000000000000000000000000d05'");

  check("single_mutation_text_index_count",
    dlQueryInt64(db, "SELECT count(*) FROM ttext", -1)==5000);
  check("single_mutation_text_index_old_gone",
    dlQueryInt64(db, "SELECT count(*) FROM ttext WHERE k IN (2500,3333)", -1)==0);
  check("single_mutation_text_index_new",
    dlQueryInt64(db, "SELECT count(*) FROM ttext WHERE k IN (8001,8002)", -1)==2);
  check("single_mutation_text_index_integrity",
    strcmp(dlQueryScalarText(db, "PRAGMA integrity_check"), "ok")==0);

  sqlite3_close(db);
  dlTestRemoveDb(dbpath);
}


int main(void){
  printf("=== DoltLite Invariant Tests ===\n\n");

  test_basic_commit();
  test_multi_branch();
  test_merge();
  test_insert_delete();
  test_sequential_commits();
  test_schema_change();
  test_gc();
  test_reset_hard();
  test_random_operations();
  test_multi_table();
  test_diverge_merge();
  test_gc_after_branch_delete();
  test_persistence();
  test_large_table();
  test_drop_table();
  test_staging();
  test_reset_to_hash();
  test_single_row_mutation_fast_path();

  return dlTestSummary();
}
