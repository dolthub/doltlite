#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <sys/types.h>
#include <sys/wait.h>
#include "sqlite3.h"
#include "lib/c_test_sql.h"

static void test_seq_bump_visible(void){
  const char *path = DOLTLITE_TEST_TMPDIR "/test_seq_bump.db";
  sqlite3 *b = 0;
  pid_t pid;
  int status;
  long long maxId, newId;
  int rc;

  printf("--- Test 1: AUTOINCREMENT bump in other proc visible after refresh ---\n");
  dlTestRemoveDb(path);

  dlOpenDb(path, &b, 5000);
  dlExecSql(b, "CREATE TABLE t(id INTEGER PRIMARY KEY AUTOINCREMENT, v TEXT)");
  dlExecSql(b, "INSERT INTO t(v) VALUES('p1')");
  dlExecSql(b, "SELECT dolt_commit('-A','-m','init')");
  check("seq_initial_max_id_is_1", dlQueryInt64(b, "SELECT MAX(id) FROM t", -1)==1);

  fflush(NULL);
  pid = fork();
  if( pid==0 ){
    sqlite3 *c = 0;
    dlOpenDb(path, &c, 5000);
    dlExecSql(c, "INSERT INTO t(v) VALUES('c2')");
    dlExecSql(c, "INSERT INTO t(v) VALUES('c3')");
    dlExecSql(c, "INSERT INTO t(v) VALUES('c4')");
    dlExecSql(c, "INSERT INTO t(v) VALUES('c5')");
    dlExecSql(c, "SELECT dolt_commit('-A','-m','child bump')");
    sqlite3_close(c);
    exit(0);
  }
  waitpid(pid, &status, 0);
  check("seq_child_exited_ok", WIFEXITED(status) && WEXITSTATUS(status)==0);

  maxId = dlQueryInt64(b, "SELECT MAX(id) FROM t", -1);
  check("seq_parent_sees_child_rows", maxId==5);

  rc = dlExecSql(b, "INSERT INTO t(v) VALUES('p6')");
  check("seq_parent_insert_after_refresh_ok", rc==SQLITE_OK);

  newId = dlQueryInt64(b, "SELECT id FROM t WHERE v='p6'", -1);
  check("seq_parent_insert_picks_id_6", newId==6);

  sqlite3_close(b);
  dlTestRemoveDb(path);
}

static void test_new_seq_visible(void){
  const char *path = DOLTLITE_TEST_TMPDIR "/test_seq_new.db";
  sqlite3 *b = 0;
  pid_t pid;
  int status;
  long long newId;
  int rc;

  printf("--- Test 2: new AUTOINCREMENT table in other proc visible after refresh ---\n");
  dlTestRemoveDb(path);

  dlOpenDb(path, &b, 5000);
  dlExecSql(b, "CREATE TABLE other(x INTEGER)");
  dlExecSql(b, "INSERT INTO other VALUES(1)");
  dlExecSql(b, "SELECT dolt_commit('-A','-m','no seq yet')");
  check("newseq_initial_no_sequences",
        dlQueryInt64(b, "SELECT COUNT(*) FROM other", -1)==1);

  fflush(NULL);
  pid = fork();
  if( pid==0 ){
    sqlite3 *c = 0;
    dlOpenDb(path, &c, 5000);
    dlExecSql(c, "CREATE TABLE t(id INTEGER PRIMARY KEY AUTOINCREMENT, v TEXT)");
    dlExecSql(c, "INSERT INTO t(v) VALUES('c1')");
    dlExecSql(c, "INSERT INTO t(v) VALUES('c2')");
    dlExecSql(c, "INSERT INTO t(v) VALUES('c3')");
    dlExecSql(c, "SELECT dolt_commit('-A','-m','add seq table')");
    sqlite3_close(c);
    exit(0);
  }
  waitpid(pid, &status, 0);
  check("newseq_child_exited_ok", WIFEXITED(status) && WEXITSTATUS(status)==0);

  check("newseq_parent_sees_child_rows",
        dlQueryInt64(b, "SELECT COUNT(*) FROM t", -1)==3);

  rc = dlExecSql(b, "INSERT INTO t(v) VALUES('p4')");
  check("newseq_parent_insert_after_refresh_ok", rc==SQLITE_OK);

  newId = dlQueryInt64(b, "SELECT id FROM t WHERE v='p4'", -1);
  check("newseq_parent_insert_picks_id_4", newId==4);

  sqlite3_close(b);
  dlTestRemoveDb(path);
}

/* Regression test for #6318: OP_DoltliteSeqMax/Bump/Set/Drop/Rename must
** convert UTF-16 and non-NUL-terminated MEM_Str table names to UTF-8 and
** OP_DoltliteSeqMax must use sqlite3VdbeMemSetInt64 for dynamic pCtr. */
static void test_seq_utf16_and_non_nul(void){
  const char *path = DOLTLITE_TEST_TMPDIR "/test_seq_utf16.db";
  sqlite3 *db = 0;
  sqlite3_stmt *stmt = 0;
  /* UTF-16 native representation of "t" */
  unsigned short utf16_t[2] = { 't', 0 };
  /* Non-NUL-terminated buffer whose first byte is 't' followed by garbage */
  char non_nul_buf[4] = { 't', 'X', 'Y', 'Z' };
  int rc;

  printf("--- Test 3: OP_DoltliteSeq* UTF-16, non-NUL, and dynamic pCtr (#6318) ---\n");
  dlTestRemoveDb(path);

  dlOpenDb(path, &db, 5000);
  check("seq6318_create", dlExecSql(db,
      "CREATE TABLE t(id INTEGER PRIMARY KEY AUTOINCREMENT, v TEXT)")==SQLITE_OK);
  check("seq6318_ins1", dlExecSql(db, "INSERT INTO t(v) VALUES('a')")==SQLITE_OK);
  check("seq6318_commit", dlExecSql(db, "SELECT dolt_commit('-A','-m','c1')")==SQLITE_OK);
  check("seq6318_branch", dlExecSql(db, "SELECT dolt_branch('other')")==SQLITE_OK);
  check("seq6318_del_rows", dlExecSql(db, "DELETE FROM t")==SQLITE_OK);

  /* Update sqlite_sequence using UTF-16 bound name -> exercises OP_DoltliteSeqSet */
  rc = sqlite3_prepare_v2(db,
      "UPDATE sqlite_sequence SET seq=100 WHERE name=?", -1, &stmt, 0);
  check("seq6318_prep_utf16_set", rc==SQLITE_OK);
  rc = sqlite3_bind_text16(stmt, 1, utf16_t, 2, SQLITE_STATIC);
  check("seq6318_bind_utf16_set", rc==SQLITE_OK);
  rc = sqlite3_step(stmt);
  check("seq6318_step_utf16_set", rc==SQLITE_DONE);
  sqlite3_finalize(stmt);
  stmt = 0;

  check("seq6318_ins_after_utf16_set",
        dlExecSql(db, "INSERT INTO t(v) VALUES('after_utf16_set')")==SQLITE_OK);
  check("seq6318_id_after_utf16_set",
        dlQueryInt64(db, "SELECT id FROM t WHERE v='after_utf16_set'", -1)==101);

  /* Delete from sqlite_sequence using non-NUL-terminated 1-byte string 't'
  ** (followed by 'X','Y','Z') -> exercises OP_DoltliteSeqDrop */
  check("seq6318_del_rows2", dlExecSql(db, "DELETE FROM t")==SQLITE_OK);
  rc = sqlite3_prepare_v2(db,
      "DELETE FROM sqlite_sequence WHERE name=?", -1, &stmt, 0);
  check("seq6318_prep_nonnul_drop", rc==SQLITE_OK);
  rc = sqlite3_bind_text(stmt, 1, non_nul_buf, 1, SQLITE_STATIC);
  check("seq6318_bind_nonnul_drop", rc==SQLITE_OK);
  rc = sqlite3_step(stmt);
  check("seq6318_step_nonnul_drop", rc==SQLITE_DONE);
  sqlite3_finalize(stmt);
  stmt = 0;

  check("seq6318_ins_after_nonnul_drop",
        dlExecSql(db, "INSERT INTO t(v) VALUES('after_drop')")==SQLITE_OK);
  check("seq6318_id_after_nonnul_drop",
        dlQueryInt64(db, "SELECT id FROM t WHERE v='after_drop'", -1)==1);

  /* Non-integer dynamic string in sqlite_sequence.seq -> exercises
  ** OP_DoltliteSeqMax overwriting a dynamic Mem via sqlite3VdbeMemSetInt64 */
  check("seq6318_set_str_seq", dlExecSql(db,
      "UPDATE sqlite_sequence SET seq='not_an_integer_dynamic_string_value' WHERE name='t'")==SQLITE_OK);
  check("seq6318_ins_after_str_seq",
        dlExecSql(db, "INSERT INTO t(v) VALUES('after_str_seq')")==SQLITE_OK);
  check("seq6318_id_after_str_seq",
        dlQueryInt64(db, "SELECT id FROM t WHERE v='after_str_seq'", -1)>=2);

  sqlite3_close(db);
  dlTestRemoveDb(path);
}

#ifdef SQLITE_ENABLE_PREUPDATE_HOOK
static int g_blobwrite_col = -999;
static int g_preupdate_calls = 0;
static void test_preupdate_cb(
  void *pCtx, sqlite3 *db, int op,
  const char *zDb, const char *zName,
  sqlite3_int64 iKey1, sqlite3_int64 iKey2
){
  (void)pCtx; (void)op; (void)zDb; (void)zName; (void)iKey1; (void)iKey2;
  g_preupdate_calls++;
  g_blobwrite_col = sqlite3_preupdate_blobwrite(db);
}

/* Regression test for #6323: sqlite3_preupdate_blobwrite must return the table
** column index, not the clustered PK index storage slot. */
static void test_preupdate_blobwrite_clustered_pk(void){
  const char *path = DOLTLITE_TEST_TMPDIR "/test_preupdate_blobwrite.db";
  sqlite3 *db = 0;
  sqlite3_blob *pBlob = 0;
  long long rid;
  int rc;

  printf("--- Test 4: sqlite3_preupdate_blobwrite on clustered-PK table (#6323) ---\n");
  dlTestRemoveDb(path);

  dlOpenDb(path, &db, 5000);
  /* Table columns: b=0, c=1, k=2. PK index storage slots: k=0, b=1, c=2. */
  check("pre6323_create", dlExecSql(db,
      "CREATE TABLE pre_pk(b BLOB, c TEXT, k TEXT PRIMARY KEY);"
      "INSERT INTO pre_pk VALUES(X'01020304', 'hello', 'pk1');")==SQLITE_OK);
  rid = dlQueryInt64(db, "SELECT rowid FROM pre_pk WHERE k='pk1'", -1);
  check("pre6323_rowid_nonzero", rid!=0);

  sqlite3_preupdate_hook(db, test_preupdate_cb, 0);

  g_preupdate_calls = 0;
  g_blobwrite_col = -999;
  rc = sqlite3_blob_open(db, "main", "pre_pk", "b", rid, 1, &pBlob);
  check("pre6323_open_b", rc==SQLITE_OK && pBlob!=0);
  if( pBlob ){
    rc = sqlite3_blob_write(pBlob, "ABCD", 4, 0);
    check("pre6323_write_b", rc==SQLITE_OK);
    sqlite3_blob_close(pBlob);
    pBlob = 0;
  }
  check("pre6323_b_called", g_preupdate_calls==1);
  check("pre6323_b_col_is_0", g_blobwrite_col==0);

  g_preupdate_calls = 0;
  g_blobwrite_col = -999;
  rc = sqlite3_blob_open(db, "main", "pre_pk", "c", rid, 1, &pBlob);
  check("pre6323_open_c", rc==SQLITE_OK && pBlob!=0);
  if( pBlob ){
    rc = sqlite3_blob_write(pBlob, "WORLD", 5, 0);
    check("pre6323_write_c", rc==SQLITE_OK);
    sqlite3_blob_close(pBlob);
    pBlob = 0;
  }
  check("pre6323_c_called", g_preupdate_calls==1);
  check("pre6323_c_col_is_1", g_blobwrite_col==1);

  sqlite3_preupdate_hook(db, 0, 0);
  sqlite3_close(db);
  dlTestRemoveDb(path);
}
#endif

int main(void){
  printf("=== AUTOINCREMENT cross-process reload tests ===\n\n");

  test_seq_bump_visible();
  test_new_seq_visible();
  test_seq_utf16_and_non_nul();
#ifdef SQLITE_ENABLE_PREUPDATE_HOOK
  test_preupdate_blobwrite_clustered_pk();
#endif

  return dlTestSummary();
}
