#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include "sqlite3.h"
#include "lib/c_test_sql.h"

static int g_auth_deny = 0;
static int g_update_count = 0;

static int testAuthorizer(
  void *pArg, int action, const char *zA, const char *zB,
  const char *zDb, const char *zTrig
){
  (void)pArg; (void)action; (void)zA; (void)zB; (void)zDb; (void)zTrig;
  return g_auth_deny ? SQLITE_DENY : SQLITE_OK;
}

static void testUpdateHook(
  void *pArg, int op, const char *zDb, const char *zTab, sqlite3_int64 rowid
){
  (void)pArg; (void)op; (void)zDb; (void)zTab; (void)rowid;
  g_update_count++;
}

static void test_basic_dml_and_literals(void){
  sqlite3 *db = 0;
  char sql[512];
  int i;

  printf("--- Test 1: Basic SELECT/INSERT/UPDATE/DELETE & literal types ---\n");
  check("open_mem", dlOpenDb(":memory:", &db, 0)==SQLITE_OK);
  check("create_tbl", dlExecSql(db,
    "CREATE TABLE t(id INTEGER PRIMARY KEY, k INTEGER, r REAL, s TEXT, b BLOB);"
    "CREATE INDEX idx_k ON t(k);")==SQLITE_OK);

  for(i=1; i<=20; i++){
    sqlite3_snprintf(sizeof(sql), sql,
      "INSERT INTO t VALUES(%d, %d, %d.25, 'val''%d', X'dead%04x');",
      i, -i * 10, -i, i, i);
    check("ins_loop", dlExecSql(db, sql)==SQLITE_OK);
  }
  check("ins_empty_str_blob", dlExecSql(db,
    "INSERT INTO t VALUES(21, 0, 0.0, '', X'');")==SQLITE_OK);
  check("ins_null", dlExecSql(db,
    "INSERT INTO t VALUES(22, NULL, NULL, NULL, NULL);")==SQLITE_OK);
  check("ins_or_replace", dlExecSql(db,
    "INSERT OR REPLACE INTO t VALUES(5, -999, -5.5, 'replaced''5', X'cafe');")==SQLITE_OK);
  check("replace_into", dlExecSql(db,
    "REPLACE INTO t VALUES(6, 666, 6.5, 'rep6', X'beef');")==SQLITE_OK);

  check("sel_point_1", strcmp(dlQueryScalarText(db, "SELECT s FROM t WHERE id=1"), "val'1")==0);
  check("sel_point_5", strcmp(dlQueryScalarText(db, "SELECT s FROM t WHERE id=5"), "replaced'5")==0);
  check("sel_point_6", strcmp(dlQueryScalarText(db, "SELECT s FROM t WHERE id=6"), "rep6")==0);
  check("sel_empty_str", strcmp(dlQueryScalarText(db, "SELECT length(s) FROM t WHERE id=21"), "0")==0);
  check("sel_empty_blob", strcmp(dlQueryScalarText(db, "SELECT length(b) FROM t WHERE id=21"), "0")==0);
  check("sel_hex_blob", strcmp(dlQueryScalarText(db, "SELECT hex(b) FROM t WHERE id=5"), "CAFE")==0);
  check("sel_neg_k", strcmp(dlQueryScalarText(db, "SELECT id FROM t WHERE k=-30"), "3")==0);
  check("sel_between", strcmp(dlQueryScalarText(db, "SELECT count(*) FROM t WHERE id BETWEEN 2 AND 10"), "9")==0);
  check("sel_between_k", strcmp(dlQueryScalarText(db, "SELECT count(k) FROM t WHERE id BETWEEN 2 AND 10"), "9")==0);
  check("sel_between_float", strcmp(dlQueryScalarText(db, "SELECT count(k) FROM t WHERE id BETWEEN 1.5 AND 5.5"), "4")==0);
  check("sel_between_null", strcmp(dlQueryScalarText(db, "SELECT count(k) FROM t WHERE id BETWEEN NULL AND 5"), "0")==0);
  check("sel_in", strcmp(dlQueryScalarText(db, "SELECT count(*) FROM t WHERE id IN (1, 5, 6, 21)"), "4")==0);
  check("sel_in_dup", strcmp(dlQueryScalarText(db, "SELECT count(*) FROM t WHERE id IN (1, 1, 5, 5)"), "2")==0);
  check("sel_in_mixed", strcmp(dlQueryScalarText(db, "SELECT count(*) FROM t WHERE id IN ('1', 2.0, 2.5, 'nope', NULL, X'01')"), "2")==0);
  check("sel_blob_where", strcmp(dlQueryScalarText(db, "SELECT id FROM t WHERE b=X'cafe'"), "5")==0);

  check("upd_arith_add", dlExecSql(db, "UPDATE t SET k = k + 7 WHERE id = 1")==SQLITE_OK);
  check("upd_arith_sub", dlExecSql(db, "UPDATE t SET k = k - 3 WHERE id = 1")==SQLITE_OK);
  check("upd_arith_chk", strcmp(dlQueryScalarText(db, "SELECT k FROM t WHERE id=1"), "-6")==0);
  check("upd_neg", dlExecSql(db, "UPDATE t SET k = -42, s = 'u''42' WHERE id = 2")==SQLITE_OK);
  check("upd_neg_chk", strcmp(dlQueryScalarText(db, "SELECT k || ':' || s FROM t WHERE id=2"), "-42:u'42")==0);

  check("del_one", dlExecSql(db, "DELETE FROM t WHERE id = 22")==SQLITE_OK);
  check("del_two", dlExecSql(db, "DELETE FROM t WHERE id = 21")==SQLITE_OK);
  check("del_cnt", strcmp(dlQueryScalarText(db, "SELECT count(*) FROM t"), "20")==0);

  /* Composite PK tuple BETWEEN and IN */
  check("create_comp", dlExecSql(db,
    "CREATE TABLE c(a INTEGER NOT NULL, b INTEGER NOT NULL, v TEXT, PRIMARY KEY(a,b)) WITHOUT ROWID;"
    "INSERT INTO c VALUES(0,1,'a'),(0,2,'b'),(0,3,'c'),(1,1,'d'),(1,2,'e');")==SQLITE_OK);
  check("comp_between_1", strcmp(dlQueryScalarText(db,
    "SELECT count(*) FROM c WHERE (a,b) BETWEEN (0,2) AND (1,1)"), "3")==0);
  check("comp_between_2", strcmp(dlQueryScalarText(db,
    "SELECT count(*) FROM c WHERE (a,b) BETWEEN (0,1) AND (0,3)"), "3")==0);
  check("comp_in_1", strcmp(dlQueryScalarText(db,
    "SELECT count(*) FROM c WHERE (a,b) IN ((0,1),(1,2))"), "2")==0);
  check("comp_in_2", strcmp(dlQueryScalarText(db,
    "SELECT count(*) FROM c WHERE (a,b) IN ((0,2),(1,1))"), "2")==0);

  check("close_1", sqlite3_close(db)==SQLITE_OK);
}

static void test_api_fidelity_and_concurrency(void){
  sqlite3 *db = 0;
  sqlite3_stmt *s1 = 0, *s2 = 0, *s3 = 0, *s4 = 0, *s5 = 0;
  const char *zTail = 0;
  char *zExp = 0;
  const char *zMulti = "SELECT v FROM t WHERE id = 10; SELECT v FROM t WHERE id = 20;";

  printf("--- Test 2: API fidelity, pzTail, concurrent identical stmts ---\n");
  check("open_api", dlOpenDb(":memory:", &db, 0)==SQLITE_OK);
  check("setup_api", dlExecSql(db,
    "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);"
    "INSERT INTO t VALUES(10,'ten'),(20,'twenty'),(30,'thirty'),(40,'forty'),(50,'fifty');")==SQLITE_OK);

  /* Prime cache */
  check("prime", strcmp(dlQueryScalarText(db, "SELECT v FROM t WHERE id = 10;"), "ten")==0);

  /* Idle cached stmt must be invisible to sqlite3_next_stmt */
  check("next_stmt_null_when_idle", sqlite3_next_stmt(db, 0)==0);

  /* Checkout hit with multi-statement zSql and pzTail */
  check("prep_hit", sqlite3_prepare_v2(db, zMulti, -1, &s1, &zTail)==SQLITE_OK);
  check("tail_exact", zTail!=0 && strcmp(zTail, " SELECT v FROM t WHERE id = 20;")==0);
  check("sql_exact", strcmp(sqlite3_sql(s1), "SELECT v FROM t WHERE id = 10;")==0);
  zExp = sqlite3_expanded_sql(s1);
  check("expanded_exact", zExp!=0 && strcmp(zExp, "SELECT v FROM t WHERE id = 10;")==0);
  sqlite3_free(zExp);
  check("param_count_0", sqlite3_bind_parameter_count(s1)==0);
  check("param_name_null", sqlite3_bind_parameter_name(s1, 1)==0);
  check("param_idx_0", sqlite3_bind_parameter_index(s1, "?1")==0);
  check("bind_int_range", sqlite3_bind_int(s1, 1, 99)==SQLITE_RANGE);
  check("bind_text_range", sqlite3_bind_text(s1, 1, "x", 1, SQLITE_STATIC)==SQLITE_RANGE);
  check("clear_bindings_ok", sqlite3_clear_bindings(s1)==SQLITE_OK);
  check("stmt_memused_ok", sqlite3_stmt_status(s1, SQLITE_STMTSTATUS_MEMUSED, 0)>0);
  check("next_stmt_visible", sqlite3_next_stmt(db, 0)==s1);
  check("next_stmt_end", sqlite3_next_stmt(db, s1)==0);
  check("close_busy_while_checked_out", sqlite3_close(db)==SQLITE_BUSY);

  /* Concurrent identical statements while s1 is inUse */
  check("prep_s2", sqlite3_prepare_v2(db, zTail, -1, &s2, &zTail)==SQLITE_OK);
  check("tail_end", zTail!=0 && *zTail=='\0');
  check("prep_s3", sqlite3_prepare_v2(db, "SELECT v FROM t WHERE id = 30;", -1, &s3, 0)==SQLITE_OK);
  check("prep_s4", sqlite3_prepare_v2(db, "SELECT v FROM t WHERE id = 40;", -1, &s4, 0)==SQLITE_OK);
  check("prep_s5", sqlite3_prepare_v2(db, "SELECT v FROM t WHERE id = 50;", -1, &s5, 0)==SQLITE_OK);

  check("step_s1", sqlite3_step(s1)==SQLITE_ROW && strcmp((const char*)sqlite3_column_text(s1, 0), "ten")==0);
  check("step_s2", sqlite3_step(s2)==SQLITE_ROW && strcmp((const char*)sqlite3_column_text(s2, 0), "twenty")==0);
  check("step_s3", sqlite3_step(s3)==SQLITE_ROW && strcmp((const char*)sqlite3_column_text(s3, 0), "thirty")==0);
  check("step_s4", sqlite3_step(s4)==SQLITE_ROW && strcmp((const char*)sqlite3_column_text(s4, 0), "forty")==0);
  check("step_s5", sqlite3_step(s5)==SQLITE_ROW && strcmp((const char*)sqlite3_column_text(s5, 0), "fifty")==0);

  check("fin_s1", sqlite3_finalize(s1)==SQLITE_OK);
  check("fin_s2", sqlite3_finalize(s2)==SQLITE_OK);
  check("fin_s3", sqlite3_finalize(s3)==SQLITE_OK);
  check("fin_s4", sqlite3_finalize(s4)==SQLITE_OK);
  check("fin_s5", sqlite3_finalize(s5)==SQLITE_OK);
  check("next_stmt_null_after_fin", sqlite3_next_stmt(db, 0)==0);

  /* nBytes >= 0 exact slicing */
  check("prep_nbytes", sqlite3_prepare_v2(db, "SELECT v FROM t WHERE id = 20GARBAGE", 29, &s1, &zTail)==SQLITE_OK);
  check("step_nbytes", sqlite3_step(s1)==SQLITE_ROW && strcmp((const char*)sqlite3_column_text(s1, 0), "twenty")==0);
  check("fin_nbytes", sqlite3_finalize(s1)==SQLITE_OK);

  /* sqlite3_stmt_explain on cached stmt */
  check("prep_eqp", sqlite3_prepare_v2(db, "SELECT v FROM t WHERE id = 30;", -1, &s1, 0)==SQLITE_OK);
  check("set_eqp", sqlite3_stmt_explain(s1, 2)==SQLITE_OK);
  check("step_eqp", sqlite3_step(s1)==SQLITE_ROW);
  check("fin_eqp", sqlite3_finalize(s1)==SQLITE_OK);

  /* release_memory flushes idle cache cleanly */
  check("release_mem", sqlite3_db_release_memory(db)==SQLITE_OK);
  check("post_release_query", strcmp(dlQueryScalarText(db, "SELECT v FROM t WHERE id = 40;"), "forty")==0);

  /* close_v2 while checked out */
  check("prep_v2", sqlite3_prepare_v2(db, "SELECT v FROM t WHERE id = 50;", -1, &s1, 0)==SQLITE_OK);
  check("close_v2", sqlite3_close_v2(db)==SQLITE_OK);
  check("step_v2", sqlite3_step(s1)==SQLITE_ROW && strcmp((const char*)sqlite3_column_text(s1, 0), "fifty")==0);
  check("fin_v2", sqlite3_finalize(s1)==SQLITE_OK);
}

static void test_semantic_edge_cases(void){
  sqlite3 *db = 0;
  sqlite3_stmt *s = 0;
  int rc;

  printf("--- Test 3: Column names, ORDER BY 1, LIKE, partial/expr idx, errors ---\n");
  check("open_edge", dlOpenDb(":memory:", &db, 0)==SQLITE_OK);
  check("setup_edge", dlExecSql(db,
    "CREATE TABLE t(id INTEGER PRIMARY KEY, k INTEGER, c TEXT);"
    "INSERT INTO t VALUES(1, 10, 'abcdef'),(2, 5, 'xyzabc'),(3, 20, 'hello');")==SQLITE_OK);

  /* Column name preservation (SELECT 123, 'lit') */
  check("prep_colname", sqlite3_prepare_v2(db, "SELECT 123, 'lit' FROM t WHERE id = 1", -1, &s, 0)==SQLITE_OK);
  check("colname_0", strcmp(sqlite3_column_name(s, 0), "123")==0);
  check("colname_1", strcmp(sqlite3_column_name(s, 1), "'lit'")==0);
  sqlite3_finalize(s);
  check("prep_colname2", sqlite3_prepare_v2(db, "SELECT 123, 'lit' FROM t WHERE id = 2", -1, &s, 0)==SQLITE_OK);
  check("colname2_0", strcmp(sqlite3_column_name(s, 0), "123")==0);
  check("colname2_1", strcmp(sqlite3_column_name(s, 1), "'lit'")==0);
  sqlite3_finalize(s);

  /* Positional ORDER BY preservation */
  check("order_by_pos1", strcmp(dlQueryScalarText(db,
    "SELECT id, k FROM t WHERE id >= 1 ORDER BY 2 DESC, 1 ASC"), "3")==0);
  check("order_by_pos2", strcmp(dlQueryScalarText(db,
    "SELECT id, k FROM t WHERE id >= 2 ORDER BY 2 ASC, 1 ASC"), "2")==0);

  /* Boolean AND 0 must not parameterize 0 */
  check("and_0", strcmp(dlQueryScalarText(db, "SELECT count(*) FROM t WHERE id = 1 AND 0"), "0")==0);
  check("and_1", strcmp(dlQueryScalarText(db, "SELECT count(*) FROM t WHERE id = 1 AND 1"), "1")==0);

  /* Function calls in WHERE must not parameterize args */
  check("func_substr1", strcmp(dlQueryScalarText(db, "SELECT id FROM t WHERE substr(c, 1, 3) = 'abc'"), "1")==0);
  check("func_substr2", strcmp(dlQueryScalarText(db, "SELECT id FROM t WHERE substr(c, 1, 3) = 'xyz'"), "2")==0);

  /* LIKE constant-pattern & 0-param cache */
  check("like_1", strcmp(dlQueryScalarText(db, "SELECT count(*) FROM t WHERE c LIKE '%abc%'"), "2")==0);
  check("like_2", strcmp(dlQueryScalarText(db, "SELECT count(*) FROM t WHERE c LIKE '%abc%'"), "2")==0);
  check("like_3", strcmp(dlQueryScalarText(db, "SELECT count(*) FROM t WHERE c LIKE '%hel%'"), "1")==0);

  /* Constraint error path must return error and not corrupt cache */
  check("ins_ok_first", dlExecSql(db, "INSERT INTO t VALUES(4, 40, 'four')")==SQLITE_OK);
  check("ins_dup_err", sqlite3_prepare_v2(db, "INSERT INTO t VALUES(4, 99, 'dup')", -1, &s, 0)==SQLITE_OK);
  rc = sqlite3_step(s);
  check("ins_dup_step", rc==SQLITE_CONSTRAINT);
  rc = sqlite3_finalize(s);
  check("ins_dup_fin", rc==SQLITE_CONSTRAINT);
  check("ins_ok_after_err", dlExecSql(db, "INSERT INTO t VALUES(5, 50, 'five')")==SQLITE_OK);
  check("ins_verify", strcmp(dlQueryScalarText(db, "SELECT c FROM t WHERE id = 5"), "five")==0);

  /* Reprepare when schema changes while cached stmt is checked out */
  check("prep_reprep", sqlite3_prepare_v2(db, "SELECT c FROM t WHERE id = 5", -1, &s, 0)==SQLITE_OK);
  check("alter_schema", dlExecSql(db, "ALTER TABLE t ADD COLUMN extra TEXT DEFAULT 'def'")==SQLITE_OK);
  check("step_after_reprep", sqlite3_step(s)==SQLITE_ROW && strcmp((const char*)sqlite3_column_text(s, 0), "five")==0);
  check("sql_after_reprep", strcmp(sqlite3_sql(s), "SELECT c FROM t WHERE id = 5")==0);
  check("fin_after_reprep", sqlite3_finalize(s)==SQLITE_OK);

  /* Partial index & expression index */
  check("create_part_idx", dlExecSql(db, "CREATE INDEX idx_part ON t(k) WHERE k > 15")==SQLITE_OK);
  check("query_part_1", strcmp(dlQueryScalarText(db, "SELECT id FROM t WHERE k = 20 AND k > 15"), "3")==0);
  check("query_part_2", strcmp(dlQueryScalarText(db, "SELECT id FROM t WHERE k = 40 AND k > 15"), "4")==0);
  check("drop_part_idx", dlExecSql(db, "DROP INDEX idx_part")==SQLITE_OK);

  /* Authorizer & update hook */
  g_update_count = 0;
  sqlite3_update_hook(db, testUpdateHook, 0);
  check("upd_hook_1", dlExecSql(db, "UPDATE t SET k = 11 WHERE id = 1")==SQLITE_OK);
  check("upd_hook_2", dlExecSql(db, "UPDATE t SET k = 12 WHERE id = 2")==SQLITE_OK);
  check("upd_hook_cnt", g_update_count==2);
  sqlite3_update_hook(db, 0, 0);

  sqlite3_set_authorizer(db, testAuthorizer, 0);
  g_auth_deny = 1;
  check("auth_deny", sqlite3_prepare_v2(db, "SELECT c FROM t WHERE id = 1", -1, &s, 0)==SQLITE_AUTH);
  g_auth_deny = 0;
  sqlite3_set_authorizer(db, 0, 0);
  check("auth_cleared", strcmp(dlQueryScalarText(db, "SELECT c FROM t WHERE id = 1"), "abcdef")==0);

  /* Syntax error offset matches */
  rc = sqlite3_prepare_v2(db, "SELECT c FROM no_such_table WHERE id = 1", -1, &s, 0);
  check("missing_tbl_err", rc==SQLITE_ERROR && s==0);

  /* WHERE with OR must keep SQLite's single-index OR simplification order
  ** (regression test for rowvalue2-2.1 / 2.2). */
  check("rv2_setup", dlExecSql(db,
    "CREATE TABLE rv2(a INTEGER, b INTEGER, c INTEGER, d INTEGER);"
    "CREATE INDEX rv2_idx ON rv2(a, b, c);"
    "INSERT INTO rv2 VALUES(2,2,0,40),(2,3,0,44),(2,3,1,45),(3,0,0,48),(3,1,0,52);")==SQLITE_OK);
  check("rv2_gt_first", strcmp(dlQueryScalarText(db,
    "SELECT d FROM rv2 WHERE a>2 OR (a=2 AND b>2)"), "44")==0);
  check("rv2_ge_first", strcmp(dlQueryScalarText(db,
    "SELECT d FROM rv2 WHERE a>2 OR (a=2 AND b>=2)"), "40")==0);
  check("rv2_tuple_gt", strcmp(dlQueryScalarText(db,
    "SELECT d FROM rv2 WHERE (a, b) > (2, 2)"), "44")==0);
  check("rv2_tuple_ge", strcmp(dlQueryScalarText(db,
    "SELECT d FROM rv2 WHERE (a, b) >= (2, 2)"), "40")==0);

  /* Eponymous virtual tables (e.g. pragma_table_info) bypass cleanly */
  check("epo_vtab", strcmp(dlQueryScalarText(db,
    "SELECT count(*) FROM pragma_table_info('rv2') WHERE cid >= 0"), "4")==0);

  check("close_edge", sqlite3_close(db)==SQLITE_OK);
}

static void test_vc_invalidation_and_eviction(void){
  const char *path = DOLTLITE_TEST_TMPDIR "/test_stmt_cache_vc.db";
  sqlite3 *db = 0;
  char sql[256];
  int i;

  printf("--- Test 4: DoltLite VC invalidation & 64-slot eviction stress ---\n");
  dlTestRemoveDb(path);
  check("open_vc", dlOpenDb(path, &db, 5000)==SQLITE_OK);
  check("vc_init", dlExecSql(db,
    "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);"
    "INSERT INTO t VALUES(1,'main1'),(2,'main2');")==SQLITE_OK);
  check("vc_c1", dlQueryScalarText(db, "SELECT dolt_commit('-A','-m','c1')")[0]!=0);
  check("vc_q_main", strcmp(dlQueryScalarText(db, "SELECT v FROM t WHERE id=1"), "main1")==0);

  /* Branch, alter schema & data on feature branch, checkout back & forth */
  check("vc_br", dlQueryScalarText(db, "SELECT dolt_checkout('-b','feat')")[0]!=0);
  check("vc_feat_upd", dlExecSql(db,
    "ALTER TABLE t ADD COLUMN w INTEGER DEFAULT 7;"
    "UPDATE t SET v='feat1' WHERE id=1;")==SQLITE_OK);
  check("vc_c2", dlQueryScalarText(db, "SELECT dolt_commit('-A','-m','c2')")[0]!=0);
  check("vc_q_feat", strcmp(dlQueryScalarText(db, "SELECT v FROM t WHERE id=1"), "feat1")==0);

  check("vc_co_main", dlQueryScalarText(db, "SELECT dolt_checkout('main')")[0]!=0);
  check("vc_q_main2", strcmp(dlQueryScalarText(db, "SELECT v FROM t WHERE id=1"), "main1")==0);

  /* Merge feat into main and verify cache invalidates */
  check("vc_merge", dlQueryScalarText(db, "SELECT dolt_merge('feat')")[0]!=0);
  check("vc_q_merged", strcmp(dlQueryScalarText(db, "SELECT v FROM t WHERE id=1"), "feat1")==0);

  /* Reset hard to HEAD~1 */
  check("vc_reset", dlQueryScalarText(db, "SELECT dolt_reset('--hard','HEAD~1')")[0]!=0);
  check("vc_q_reset", strcmp(dlQueryScalarText(db, "SELECT v FROM t WHERE id=1"), "main1")==0);

  /* Eviction stress: 100 distinct templates (> 64 slots) */
  for(i=0; i<100; i++){
    sqlite3_snprintf(sizeof(sql), sql,
      "SELECT v, %d FROM t WHERE id = %d", i, (i % 2) + 1);
    check("evict_q", strcmp(dlQueryScalarText(db, sql), (i%2)==0 ? "main1" : "main2")==0);
  }

  check("close_vc", sqlite3_close(db)==SQLITE_OK);
  dlTestRemoveDb(path);
}

int main(void){
  test_basic_dml_and_literals();
  test_api_fidelity_and_concurrency();
  test_semantic_edge_cases();
  test_vc_invalidation_and_eviction();
  printf("stmt_cache_test: %d passed, %d failed\n", nPass, nFail);
  return nFail ? 1 : 0;
}
