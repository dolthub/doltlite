#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include "sqlite3.h"
#include "lib/c_test_sql.h"

static int execSqlWithRetry(sqlite3 *db, const char *sql, int maxRetries){
  int rc;
  int attempts = 0;
  do {
    rc = dlExecSqlQuiet(db, sql);
    if( rc==SQLITE_BUSY ){
      sqlite3_sleep(10);
      attempts++;
    }else{
      break;
    }
  } while( attempts < maxRetries );
  return rc;
}

static void test_insert_conflict(void){
  const char *path = DOLTLITE_TEST_TMPDIR "/test_txn_insert.db";
  sqlite3 *a = 0, *b = 0;
  int rc_a_ins, rc_b_ins;

  printf("--- Test 1: INSERT same PK from two transactions ---\n");
  dlTestRemoveDb(path);

  dlOpenDb(path, &a, 5000);
  dlExecSqlQuiet(a, "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)");
  dlQueryScalarText(a, "SELECT dolt_commit('-A','-m','init')");

  dlOpenDb(path, &b, 5000);

  dlExecSqlQuiet(a, "BEGIN");
  dlExecSqlQuiet(b, "BEGIN");

  rc_a_ins = dlExecSqlQuiet(a, "INSERT INTO t VALUES(1, 'from_a')");
  check("insert_a_ok", rc_a_ins==SQLITE_OK);

  rc_b_ins = dlExecSqlQuiet(b, "INSERT INTO t VALUES(1, 'from_b')");
  check("insert_b_busy", rc_b_ins==SQLITE_BUSY);

  dlExecSqlQuiet(a, "COMMIT");

  rc_b_ins = dlExecSqlQuiet(b, "INSERT INTO t VALUES(1, 'from_b')");
  check("insert_b_constraint", rc_b_ins!=SQLITE_OK);

  dlExecSqlQuiet(b, "ROLLBACK");

  check("insert_a_wins",
    strcmp(dlQueryScalarText(a, "SELECT v FROM t WHERE id=1"), "from_a")==0);

  sqlite3_close(a);
  sqlite3_close(b);
  dlTestRemoveDb(path);
}

static void test_update_conflict(void){
  const char *path = DOLTLITE_TEST_TMPDIR "/test_txn_update.db";
  sqlite3 *a = 0, *b = 0;
  int rc;

  printf("--- Test 2: UPDATE same row from two transactions ---\n");
  dlTestRemoveDb(path);

  dlOpenDb(path, &a, 5000);
  dlExecSqlQuiet(a, "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)");
  dlExecSqlQuiet(a, "INSERT INTO t VALUES(1, 'original')");
  dlQueryScalarText(a, "SELECT dolt_commit('-A','-m','init')");
  sqlite3_close(a);
  a = 0;

  dlOpenDb(path, &a, 5000);
  dlOpenDb(path, &b, 5000);

  dlExecSqlQuiet(a, "BEGIN");
  dlExecSqlQuiet(b, "BEGIN");

  rc = dlExecSqlQuiet(a, "UPDATE t SET v='updated_a' WHERE id=1");
  check("update_a_ok", rc==SQLITE_OK);

  rc = dlExecSqlQuiet(b, "UPDATE t SET v='updated_b' WHERE id=1");
  check("update_b_busy", rc==SQLITE_BUSY);

  dlExecSqlQuiet(a, "COMMIT");
  dlExecSqlQuiet(b, "ROLLBACK");

  check("update_a_wins",
    strcmp(dlQueryScalarText(a, "SELECT v FROM t WHERE id=1"), "updated_a")==0);

  sqlite3_close(a);
  sqlite3_close(b);
  dlTestRemoveDb(path);
}

static void test_delete_update_conflict(void){
  const char *path = DOLTLITE_TEST_TMPDIR "/test_txn_delupd.db";
  sqlite3 *a = 0, *b = 0;
  int rc;

  printf("--- Test 3: DELETE vs UPDATE same row ---\n");
  dlTestRemoveDb(path);

  dlOpenDb(path, &a, 5000);
  dlExecSqlQuiet(a, "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)");
  dlExecSqlQuiet(a, "INSERT INTO t VALUES(1, 'original')");
  dlQueryScalarText(a, "SELECT dolt_commit('-A','-m','init')");
  sqlite3_close(a);
  a = 0;

  dlOpenDb(path, &a, 5000);
  dlOpenDb(path, &b, 5000);

  dlExecSqlQuiet(a, "BEGIN");
  dlExecSqlQuiet(b, "BEGIN");

  rc = dlExecSqlQuiet(a, "DELETE FROM t WHERE id=1");
  check("delupd_a_ok", rc==SQLITE_OK);

  rc = dlExecSqlQuiet(b, "UPDATE t SET v='updated_b' WHERE id=1");
  check("delupd_b_busy", rc==SQLITE_BUSY);

  dlExecSqlQuiet(a, "COMMIT");
  dlExecSqlQuiet(b, "ROLLBACK");

  check("delupd_row_gone",
    strcmp(dlQueryScalarText(a, "SELECT count(*) FROM t WHERE id=1"), "0")==0);

  sqlite3_close(a);
  sqlite3_close(b);
  dlTestRemoveDb(path);
}

static void test_non_conflicting_inserts(void){
  const char *path = DOLTLITE_TEST_TMPDIR "/test_txn_noconflict.db";
  sqlite3 *a = 0, *b = 0;
  int rc;

  printf("--- Test 4: Non-conflicting INSERTs (different PKs) ---\n");
  dlTestRemoveDb(path);

  dlOpenDb(path, &a, 5000);
  dlOpenDb(path, &b, 5000);

  dlExecSqlQuiet(a, "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)");
  dlQueryScalarText(a, "SELECT dolt_commit('-A','-m','init')");

  dlExecSqlQuiet(a, "BEGIN");
  dlExecSqlQuiet(a, "INSERT INTO t VALUES(1, 'from_a')");
  rc = dlExecSqlQuiet(a, "COMMIT");
  check("noconflict_a_ok", rc==SQLITE_OK);

  sqlite3_close(b);
  b = 0;
  dlOpenDb(path, &b, 5000);

  dlExecSqlQuiet(b, "BEGIN");
  rc = dlExecSqlQuiet(b, "INSERT INTO t VALUES(2, 'from_b')");
  check("noconflict_b_insert_ok", rc==SQLITE_OK);
  rc = dlExecSqlQuiet(b, "COMMIT");
  check("noconflict_b_commit_ok", rc==SQLITE_OK);

  {
    sqlite3 *c = 0;
    dlOpenDb(path, &c, 5000);
    check("noconflict_both_exist",
      strcmp(dlQueryScalarText(c, "SELECT count(*) FROM t"), "2")==0);
    sqlite3_close(c);
  }

  sqlite3_close(a);
  sqlite3_close(b);
  dlTestRemoveDb(path);
}

static void test_sequential_transactions(void){
  const char *path = DOLTLITE_TEST_TMPDIR "/test_txn_seq.db";
  sqlite3 *a = 0, *b = 0;
  int rc;

  printf("--- Test 5: Sequential transactions (no overlap) ---\n");
  dlTestRemoveDb(path);

  dlOpenDb(path, &a, 5000);
  dlOpenDb(path, &b, 5000);

  dlExecSqlQuiet(a, "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)");
  dlQueryScalarText(a, "SELECT dolt_commit('-A','-m','init')");

  dlExecSqlQuiet(a, "BEGIN");
  dlExecSqlQuiet(a, "INSERT INTO t VALUES(1, 'from_a')");
  rc = dlExecSqlQuiet(a, "COMMIT");
  check("seq_a_ok", rc==SQLITE_OK);

  sqlite3_close(b);
  b = 0;
  dlOpenDb(path, &b, 5000);

  dlExecSqlQuiet(b, "BEGIN");
  rc = dlExecSqlQuiet(b, "INSERT INTO t VALUES(2, 'from_b')");
  check("seq_b_insert_ok", rc==SQLITE_OK);
  rc = dlExecSqlQuiet(b, "COMMIT");
  check("seq_b_commit_ok", rc==SQLITE_OK);

  {
    sqlite3 *c = 0;
    dlOpenDb(path, &c, 5000);
    check("seq_count",
      strcmp(dlQueryScalarText(c, "SELECT count(*) FROM t"), "2")==0);
    sqlite3_close(c);
  }

  sqlite3_close(a);
  sqlite3_close(b);
  dlTestRemoveDb(path);
}

static void test_read_during_write(void){
  const char *path = DOLTLITE_TEST_TMPDIR "/test_txn_readwrite.db";
  sqlite3 *a = 0, *b = 0;

  printf("--- Test 6: Read during write transaction ---\n");
  dlTestRemoveDb(path);

  dlOpenDb(path, &a, 5000);
  dlOpenDb(path, &b, 5000);

  dlExecSqlQuiet(a, "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)");
  dlExecSqlQuiet(a, "INSERT INTO t VALUES(1, 'original')");
  dlQueryScalarText(a, "SELECT dolt_commit('-A','-m','init')");

  dlExecSqlQuiet(a, "BEGIN");
  dlExecSqlQuiet(a, "INSERT INTO t VALUES(2, 'new_row')");

  check("read_during_write",
    strcmp(dlQueryScalarText(b, "SELECT count(*) FROM t"), "0")!=0);

  dlExecSqlQuiet(a, "COMMIT");

  sqlite3_close(a);
  sqlite3_close(b);
  dlTestRemoveDb(path);
}

static void test_rollback_releases(void){
  const char *path = DOLTLITE_TEST_TMPDIR "/test_txn_rollback.db";
  sqlite3 *a = 0, *b = 0;
  int rc;

  printf("--- Test 7: ROLLBACK releases lock ---\n");
  dlTestRemoveDb(path);

  dlOpenDb(path, &a, 5000);
  dlOpenDb(path, &b, 5000);

  dlExecSqlQuiet(a, "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)");
  dlQueryScalarText(a, "SELECT dolt_commit('-A','-m','init')");

  dlExecSqlQuiet(a, "BEGIN");
  dlExecSqlQuiet(a, "INSERT INTO t VALUES(1, 'will_rollback')");
  dlExecSqlQuiet(a, "ROLLBACK");

  dlExecSqlQuiet(b, "BEGIN");
  rc = dlExecSqlQuiet(b, "INSERT INTO t VALUES(1, 'from_b')");
  check("rollback_b_insert_ok", rc==SQLITE_OK);
  rc = dlExecSqlQuiet(b, "COMMIT");
  check("rollback_b_commit_ok", rc==SQLITE_OK);

  check("rollback_b_value",
    strcmp(dlQueryScalarText(b, "SELECT v FROM t WHERE id=1"), "from_b")==0);

  sqlite3_close(a);
  sqlite3_close(b);
  dlTestRemoveDb(path);
}

static void test_busy_retry(void){
  const char *path = DOLTLITE_TEST_TMPDIR "/test_txn_retry.db";
  sqlite3 *a = 0, *b = 0;
  int rc;

  printf("--- Test 8: B waits with busy_timeout for A ---\n");
  dlTestRemoveDb(path);

  dlOpenDb(path, &a, 5000);
  dlOpenDb(path, &b, 5000);

  dlExecSqlQuiet(a, "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)");
  dlQueryScalarText(a, "SELECT dolt_commit('-A','-m','init')");

  dlExecSqlQuiet(a, "BEGIN");
  dlExecSqlQuiet(a, "INSERT INTO t VALUES(1, 'from_a')");

  sqlite3_busy_timeout(b, 100);
  rc = dlExecSqlQuiet(b, "INSERT INTO t VALUES(2, 'from_b')");
  check("retry_b_busy_timeout", rc==SQLITE_BUSY);

  dlExecSqlQuiet(a, "COMMIT");

  rc = execSqlWithRetry(b, "INSERT INTO t VALUES(2, 'from_b')", 50);
  check("retry_b_succeeds_after", rc==SQLITE_OK);

  sqlite3_close(a);
  sqlite3_close(b);
  dlTestRemoveDb(path);
}

int main(void){
  printf("=== SQL Transaction Concurrency Tests ===\n\n");

  test_insert_conflict();
  test_update_conflict();
  test_delete_update_conflict();
  test_non_conflicting_inserts();
  test_sequential_transactions();
  test_read_during_write();
  test_rollback_releases();
  test_busy_retry();

  return dlTestSummary();
}
