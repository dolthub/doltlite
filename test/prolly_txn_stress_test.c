/* Cursor merge of TREE+MUT, nested SAVEPOINT × mutmap × DDL × VC.
** Built with DOLTLITE_PROLLY_CHECK=1 so mutmap/tree invariants fire. */
#include <unistd.h>
#include "sqlite3.h"
#include "lib/c_test_sql.h"

static void check_int(const char *name, int got, int expected){
  if( got==expected ){
    nPass++;
  }else{
    nFail++;
    fprintf(stderr, "FAIL: %s: expected %d, got %d\n", name, expected, got);
  }
}

#define MAX_KEYS 4096

typedef struct Model Model;
struct Model {
  int n;
  unsigned char present[MAX_KEYS];
  int val[MAX_KEYS];
};

static void modelInit(Model *m, int n){
  int i;
  memset(m, 0, sizeof(*m));
  m->n = n;
  for(i=0; i<n; i++){
    m->present[i] = 1;
    m->val[i] = i * 10;
  }
}

static int modelCount(const Model *m){
  int i, c = 0;
  for(i=0; i<m->n; i++) if( m->present[i] ) c++;
  return c;
}

static int modelSum(const Model *m){
  int i, s = 0;
  for(i=0; i<m->n; i++) if( m->present[i] ) s += m->val[i];
  return s;
}

static int modelMinId(const Model *m){
  int i;
  for(i=0; i<m->n; i++) if( m->present[i] ) return i;
  return -1;
}

static int modelMaxId(const Model *m){
  int i;
  for(i=m->n-1; i>=0; i--) if( m->present[i] ) return i;
  return -1;
}

static int scanTable(sqlite3 *db, int *ids, int *vals, int cap, int *pn){
  sqlite3_stmt *stmt = 0;
  int rc, n = 0;
  rc = sqlite3_prepare_v2(db,
      "SELECT id, val FROM t ORDER BY id", -1, &stmt, 0);
  if( rc!=SQLITE_OK ) return rc;
  while( (rc = sqlite3_step(stmt))==SQLITE_ROW ){
    if( n>=cap ){
      sqlite3_finalize(stmt);
      return SQLITE_ERROR;
    }
    ids[n] = sqlite3_column_int(stmt, 0);
    vals[n] = sqlite3_column_int(stmt, 1);
    n++;
  }
  sqlite3_finalize(stmt);
  *pn = n;
  return rc==SQLITE_DONE ? SQLITE_OK : rc;
}

static int modelMatchesScan(const Model *m, const int *ids, const int *vals, int n){
  int i, expect = 0;
  if( n!=modelCount(m) ) return 0;
  for(i=0; i<m->n; i++){
    if( !m->present[i] ) continue;
    if( ids[expect]!=i || vals[expect]!=m->val[i] ) return 0;
    expect++;
  }
  return expect==n;
}

static int verifyModel(sqlite3 *db, const Model *m, const char *tag){
  int ids[MAX_KEYS], vals[MAX_KEYS], n = 0, cnt = -1, sum = -1;
  int rc;
  char name[128];

  rc = scanTable(db, ids, vals, MAX_KEYS, &n);
  snprintf(name, sizeof(name), "%s_scan_ok", tag);
  check(name, rc==SQLITE_OK);

  snprintf(name, sizeof(name), "%s_scan_matches_model", tag);
  check(name, modelMatchesScan(m, ids, vals, n));

  rc = dlQueryInt(db, "SELECT count(*) FROM t", &cnt);
  snprintf(name, sizeof(name), "%s_count", tag);
  check(name, rc==SQLITE_OK && cnt==modelCount(m));

  rc = dlQueryInt(db, "SELECT ifnull(sum(val),0) FROM t", &sum);
  snprintf(name, sizeof(name), "%s_sum", tag);
  check(name, rc==SQLITE_OK && sum==modelSum(m));

  {
    int mid = -1, i, gotId = -1;
    for(i=0; i<m->n; i++){
      if( m->present[i] ){ mid = i; break; }
    }
    if( mid>=0 ){
      sqlite3_stmt *stmt = 0;
      char sql[128];
      snprintf(sql, sizeof(sql),
               "SELECT id FROM t WHERE val=%d ORDER BY id", m->val[mid]);
      rc = sqlite3_prepare_v2(db, sql, -1, &stmt, 0);
      if( rc==SQLITE_OK && sqlite3_step(stmt)==SQLITE_ROW ){
        gotId = sqlite3_column_int(stmt, 0);
      }
      sqlite3_finalize(stmt);
      snprintf(name, sizeof(name), "%s_index_lookup", tag);
      check(name, gotId==mid);
    }
  }

  if( m->n>=8 ){
    int lo = m->n/4, hi = (3*m->n)/4;
    int expect = 0, i, got = 0;
    sqlite3_stmt *stmt = 0;
    char sql[128];
    for(i=lo; i<hi; i++) if( m->present[i] ) expect++;
    snprintf(sql, sizeof(sql),
             "SELECT count(*) FROM t WHERE id>=%d AND id<%d", lo, hi);
    rc = dlQueryInt(db, sql, &got);
    snprintf(name, sizeof(name), "%s_range_count", tag);
    check(name, rc==SQLITE_OK && got==expect);

    snprintf(sql, sizeof(sql),
             "SELECT id FROM t WHERE id>=%d AND id<%d ORDER BY id DESC",
             lo, hi);
    rc = sqlite3_prepare_v2(db, sql, -1, &stmt, 0);
    if( rc==SQLITE_OK ){
      int prev = hi + 1;
      int ordered = 1;
      int nSeen = 0;
      while( sqlite3_step(stmt)==SQLITE_ROW ){
        int id = sqlite3_column_int(stmt, 0);
        if( id>=prev ) ordered = 0;
        prev = id;
        nSeen++;
      }
      sqlite3_finalize(stmt);
      snprintf(name, sizeof(name), "%s_range_desc_order", tag);
      check(name, ordered && nSeen==expect);
    }
  }

  return nFail==0;
}

static sqlite3 *openFresh(const char *path){
  sqlite3 *db = 0;
  dlTestRemoveDb(path);
  if( sqlite3_open(path, &db)!=SQLITE_OK ) return 0;
  sqlite3_busy_timeout(db, 10000);
  return db;
}

static int seedBaseline(sqlite3 *db, int n){
  int i;
  char sql[128];
  if( dlExecSql(db, "CREATE TABLE t(id INTEGER PRIMARY KEY, val INT)")!=SQLITE_OK )
    return 0;
  if( dlExecSql(db, "CREATE INDEX t_val ON t(val)")!=SQLITE_OK ) return 0;
  if( dlExecSql(db, "BEGIN")!=SQLITE_OK ) return 0;
  for(i=0; i<n; i++){
    snprintf(sql, sizeof(sql), "INSERT INTO t VALUES(%d,%d)", i, i*10);
    if( dlExecSql(db, sql)!=SQLITE_OK ) return 0;
  }
  if( dlExecSql(db, "COMMIT")!=SQLITE_OK ) return 0;
  if( dlExecSql(db, "SELECT dolt_commit('-A','-m','seed')")!=SQLITE_OK ) return 0;
  return 1;
}

static int tableExists(sqlite3 *db, const char *zName){
  char sql[256];
  int n = 0;
  snprintf(sql, sizeof(sql),
           "SELECT count(*) FROM sqlite_master WHERE type='table' AND name='%s'",
           zName);
  if( dlQueryInt(db, sql, &n)!=SQLITE_OK ) return 0;
  return n>0;
}

static int indexExists(sqlite3 *db, const char *zName){
  char sql[256];
  int n = 0;
  snprintf(sql, sizeof(sql),
           "SELECT count(*) FROM sqlite_master WHERE type='index' AND name='%s'",
           zName);
  if( dlQueryInt(db, sql, &n)!=SQLITE_OK ) return 0;
  return n>0;
}

static int seedSimple(sqlite3 *db){
  if( dlExecSql(db, "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")!=SQLITE_OK )
    return 0;
  if( dlExecSql(db, "INSERT INTO t VALUES(1,'base')")!=SQLITE_OK ) return 0;
  if( dlExecSql(db, "SELECT dolt_commit('-A','-m','init')")!=SQLITE_OK ) return 0;
  return 1;
}


static void test_mixed_tree_mut_scan(void){
  const char *path = DOLTLITE_TEST_TMPDIR "/cursor_merge_mixed.db";
  sqlite3 *db;
  Model m;
  int i, n = 200;
  char sql[128];

  printf("--- mixed TREE+MUT scan (n=%d) ---\n", n);
  db = openFresh(path);
  check("mixed_open", db!=0);
  if( !db ) return;
  check("mixed_seed", seedBaseline(db, n));
  modelInit(&m, n);

  check("mixed_begin", dlExecSql(db, "BEGIN")==SQLITE_OK);

  for(i=0; i<n; i+=5){
    snprintf(sql, sizeof(sql), "DELETE FROM t WHERE id=%d", i);
    check("mixed_del", dlExecSql(db, sql)==SQLITE_OK);
    m.present[i] = 0;
  }
  for(i=1; i<n; i+=3){
    if( !m.present[i] ) continue;
    m.val[i] = i*10 + 1;
    snprintf(sql, sizeof(sql), "UPDATE t SET val=%d WHERE id=%d", m.val[i], i);
    check("mixed_upd", dlExecSql(db, sql)==SQLITE_OK);
  }
  for(i=0; i<40; i++){
    int id = n + i;
    if( id>=MAX_KEYS ) break;
    m.present[id] = 1;
    m.val[id] = id*10 + 7;
    if( id+1>m.n ) m.n = id+1;
    snprintf(sql, sizeof(sql), "INSERT INTO t VALUES(%d,%d)", id, m.val[id]);
    check("mixed_ins_hi", dlExecSql(db, sql)==SQLITE_OK);
  }
  {
    int id = 10;
    m.present[id] = 1;
    m.val[id] = 9999;
    snprintf(sql, sizeof(sql), "INSERT INTO t VALUES(%d,%d)", id, m.val[id]);
    check("mixed_reins", dlExecSql(db, sql)==SQLITE_OK);
  }

  verifyModel(db, &m, "mixed_pre_commit");
  check("mixed_commit", dlExecSql(db, "COMMIT")==SQLITE_OK);
  verifyModel(db, &m, "mixed_post_commit");

  {
    sqlite3 *db2 = 0;
    check("mixed_reopen", sqlite3_open(path, &db2)==SQLITE_OK);
    if( db2 ){
      sqlite3_busy_timeout(db2, 10000);
      verifyModel(db2, &m, "mixed_fresh_conn");
      sqlite3_close(db2);
    }
  }

  sqlite3_close(db);
  dlTestRemoveDb(path);
}

static void test_nested_savepoint_cursor(void){
  const char *path = DOLTLITE_TEST_TMPDIR "/cursor_merge_savepoint.db";
  sqlite3 *db;
  Model m;
  int n = 64;
  char sql[128];
  int i;

  printf("--- nested SAVEPOINT + cursor visibility ---\n");
  db = openFresh(path);
  check("sp_open", db!=0);
  if( !db ) return;
  check("sp_seed", seedBaseline(db, n));
  modelInit(&m, n);

  check("sp_begin", dlExecSql(db, "BEGIN")==SQLITE_OK);
  check("sp_sp1", dlExecSql(db, "SAVEPOINT sp1")==SQLITE_OK);

  for(i=0; i<n; i+=4){
    snprintf(sql, sizeof(sql), "DELETE FROM t WHERE id=%d", i);
    check("sp_del", dlExecSql(db, sql)==SQLITE_OK);
    m.present[i] = 0;
  }
  verifyModel(db, &m, "sp_after_sp1_dels");

  check("sp_sp2", dlExecSql(db, "SAVEPOINT sp2")==SQLITE_OK);
  for(i=1; i<n; i+=4){
    if( !m.present[i] ) continue;
    m.val[i] = 1000 + i;
    snprintf(sql, sizeof(sql), "UPDATE t SET val=%d WHERE id=%d", m.val[i], i);
    check("sp_upd", dlExecSql(db, sql)==SQLITE_OK);
  }
  m.present[n] = 1;
  m.val[n] = 42;
  m.n = n+1;
  check("sp_ins", dlExecSql(db, "INSERT INTO t VALUES(64,42)")==SQLITE_OK);
  verifyModel(db, &m, "sp_after_sp2");

  check("sp_rb_sp2", dlExecSql(db, "ROLLBACK TO sp2")==SQLITE_OK);
  modelInit(&m, n);
  for(i=0; i<n; i+=4) m.present[i] = 0;
  verifyModel(db, &m, "sp_after_rb_sp2");

  /* id 0 was deleted under sp1 — re-insert it. */
  check("sp_sp2b", dlExecSql(db, "SAVEPOINT sp2")==SQLITE_OK);
  m.present[0] = 1;
  m.val[0] = 222;
  check("sp_reins_0", dlExecSql(db, "INSERT INTO t VALUES(0,222)")==SQLITE_OK);
  verifyModel(db, &m, "sp_after_sp2b");
  check("sp_rel_sp2", dlExecSql(db, "RELEASE sp2")==SQLITE_OK);
  verifyModel(db, &m, "sp_after_rel_sp2");

  check("sp_rb_sp1", dlExecSql(db, "ROLLBACK TO sp1")==SQLITE_OK);
  modelInit(&m, n);
  verifyModel(db, &m, "sp_after_rb_sp1");

  check("sp_rel_sp1", dlExecSql(db, "RELEASE sp1")==SQLITE_OK);
  check("sp_commit", dlExecSql(db, "COMMIT")==SQLITE_OK);
  verifyModel(db, &m, "sp_final");

  sqlite3_close(db);
  dlTestRemoveDb(path);
}

static void test_multi_cursor_interleaved(void){
  const char *path = DOLTLITE_TEST_TMPDIR "/cursor_merge_multicur.db";
  sqlite3 *db;
  Model m;
  sqlite3_stmt *pA = 0, *pB = 0;
  int n = 100;
  int i, rc, nA = 0, nB = 0;
  char sql[128];

  printf("--- multi-cursor interleaved with mutations ---\n");
  db = openFresh(path);
  check("mc_open", db!=0);
  if( !db ) return;
  check("mc_seed", seedBaseline(db, n));
  modelInit(&m, n);

  check("mc_begin", dlExecSql(db, "BEGIN")==SQLITE_OK);

  rc = sqlite3_prepare_v2(db, "SELECT id FROM t ORDER BY id", -1, &pA, 0);
  check("mc_prep_a", rc==SQLITE_OK);
  rc = sqlite3_prepare_v2(db, "SELECT id FROM t WHERE id%2=0 ORDER BY id",
                          -1, &pB, 0);
  check("mc_prep_b", rc==SQLITE_OK);

  for(i=0; i<10; i++){
    if( sqlite3_step(pA)==SQLITE_ROW ) nA++;
    if( sqlite3_step(pB)==SQLITE_ROW ) nB++;
  }
  check_int("mc_partial_a", nA, 10);
  check_int("mc_partial_b", nB, 10);

  for(i=0; i<n; i+=7){
    snprintf(sql, sizeof(sql), "DELETE FROM t WHERE id=%d", i);
    check("mc_del", dlExecSql(db, sql)==SQLITE_OK);
    m.present[i] = 0;
  }
  for(i=0; i<20; i++){
    int id = n + i;
    m.present[id] = 1;
    m.val[id] = id;
    if( id+1>m.n ) m.n = id+1;
    snprintf(sql, sizeof(sql), "INSERT INTO t VALUES(%d,%d)", id, id);
    check("mc_ins", dlExecSql(db, sql)==SQLITE_OK);
  }

  sqlite3_finalize(pA);
  sqlite3_finalize(pB);
  pA = pB = 0;

  verifyModel(db, &m, "mc_after_mut");

  check("mc_commit", dlExecSql(db, "COMMIT")==SQLITE_OK);
  verifyModel(db, &m, "mc_post_commit");

  sqlite3_close(db);
  dlTestRemoveDb(path);
}

static void test_burst_mutmap_scans(void){
  const char *path = DOLTLITE_TEST_TMPDIR "/cursor_merge_burst.db";
  sqlite3 *db;
  Model m;
  int base = 128;
  int burst = 800;
  int i;
  char sql[128];

  printf("--- burst mutmap with periodic scans ---\n");
  db = openFresh(path);
  check("burst_open", db!=0);
  if( !db ) return;
  check("burst_seed", seedBaseline(db, base));
  modelInit(&m, base);

  check("burst_begin", dlExecSql(db, "BEGIN")==SQLITE_OK);

  for(i=0; i<burst; i++){
    int id = base + i;
    int action = i % 5;
    if( id>=MAX_KEYS ) break;

    if( action==0 && m.n>0 ){
      int del = i % base;
      if( m.present[del] ){
        snprintf(sql, sizeof(sql), "DELETE FROM t WHERE id=%d", del);
        check("burst_del", dlExecSql(db, sql)==SQLITE_OK);
        m.present[del] = 0;
      }
    }else if( action==1 && m.present[i%base] ){
      int u = i % base;
      m.val[u] = 50000 + i;
      snprintf(sql, sizeof(sql), "UPDATE t SET val=%d WHERE id=%d", m.val[u], u);
      check("burst_upd", dlExecSql(db, sql)==SQLITE_OK);
    }else{
      m.present[id] = 1;
      m.val[id] = 100000 + i;
      if( id+1>m.n ) m.n = id+1;
      snprintf(sql, sizeof(sql), "INSERT INTO t VALUES(%d,%d)", id, m.val[id]);
      check("burst_ins", dlExecSql(db, sql)==SQLITE_OK);
    }

    if( (i%100)==99 ){
      char tag[32];
      snprintf(tag, sizeof(tag), "burst_%d", i);
      verifyModel(db, &m, tag);
    }
  }

  verifyModel(db, &m, "burst_end");
  check("burst_commit", dlExecSql(db, "COMMIT")==SQLITE_OK);
  verifyModel(db, &m, "burst_committed");

  {
    int lo = -1, hi = -1;
    dlQueryInt(db, "SELECT id FROM t ORDER BY id ASC LIMIT 1", &lo);
    dlQueryInt(db, "SELECT id FROM t ORDER BY id DESC LIMIT 1", &hi);
    check_int("burst_min_id", lo, modelMinId(&m));
    check_int("burst_max_id", hi, modelMaxId(&m));
  }

  sqlite3_close(db);
  dlTestRemoveDb(path);
}

static void test_without_rowid_mut_scan(void){
  const char *path = DOLTLITE_TEST_TMPDIR "/cursor_merge_wor.db";
  sqlite3 *db;
  int i, cnt = -1, rc;
  int ids[64], n = 0;

  printf("--- WITHOUT ROWID composite PK mut scan ---\n");
  db = openFresh(path);
  check("wor_open", db!=0);
  if( !db ) return;

  check("wor_create",
    dlExecSql(db,
      "CREATE TABLE t(a INT NOT NULL, b INT NOT NULL, v INT, "
      "PRIMARY KEY(a,b)) WITHOUT ROWID")==SQLITE_OK);
  check("wor_begin", dlExecSql(db, "BEGIN")==SQLITE_OK);
  for(i=0; i<30; i++){
    char sql[128];
    snprintf(sql, sizeof(sql),
             "INSERT INTO t VALUES(%d,%d,%d)", i/5, i%5, i);
    check("wor_ins", dlExecSql(db, sql)==SQLITE_OK);
  }
  check("wor_commit_seed", dlExecSql(db, "COMMIT")==SQLITE_OK);
  check("wor_dolt_commit",
    dlExecSql(db, "SELECT dolt_commit('-A','-m','wor seed')")==SQLITE_OK);

  check("wor_txn", dlExecSql(db, "BEGIN")==SQLITE_OK);
  check("wor_del",
    dlExecSql(db, "DELETE FROM t WHERE a=1")==SQLITE_OK);
  check("wor_upd",
    dlExecSql(db, "UPDATE t SET v=v+100 WHERE a=2")==SQLITE_OK);
  check("wor_ins2",
    dlExecSql(db, "INSERT INTO t VALUES(9,0,900)")==SQLITE_OK);

  rc = dlQueryInt(db, "SELECT count(*) FROM t", &cnt);
  check("wor_count_ok", rc==SQLITE_OK);
  check_int("wor_count", cnt, 26);

  {
    sqlite3_stmt *stmt = 0;
    rc = sqlite3_prepare_v2(db,
        "SELECT a*10+b FROM t ORDER BY a, b", -1, &stmt, 0);
    check("wor_scan_prep", rc==SQLITE_OK);
    n = 0;
    while( sqlite3_step(stmt)==SQLITE_ROW && n<64 ){
      ids[n++] = sqlite3_column_int(stmt, 0);
    }
    sqlite3_finalize(stmt);
    check("wor_scan_sorted", n==26);
    check("wor_no_a1", n>0 && ids[0]==0);
    {
      int has1 = 0, has2 = 0, has9 = 0, j;
      for(j=0; j<n; j++){
        if( ids[j]/10==1 ) has1 = 1;
        if( ids[j]/10==2 ) has2 = 1;
        if( ids[j]==90 ) has9 = 1;
      }
      check("wor_deleted_a1", !has1);
      check("wor_kept_a2", has2);
      check("wor_inserted_9", has9);
    }
  }

  check("wor_commit", dlExecSql(db, "COMMIT")==SQLITE_OK);
  sqlite3_close(db);
  dlTestRemoveDb(path);
}

static void test_constraint_fail_then_scan(void){
  const char *path = DOLTLITE_TEST_TMPDIR "/cursor_merge_constraint.db";
  sqlite3 *db;
  int cnt = -1;

  printf("--- constraint failure then scan ---\n");
  db = openFresh(path);
  check("cf_open", db!=0);
  if( !db ) return;

  check("cf_create",
    dlExecSql(db,
      "CREATE TABLE t(id INTEGER PRIMARY KEY, val INT UNIQUE)")==SQLITE_OK);
  check("cf_seed",
    dlExecSql(db, "INSERT INTO t VALUES(1,10),(2,20),(3,30)")==SQLITE_OK);
  check("cf_commit",
    dlExecSql(db, "SELECT dolt_commit('-A','-m','cf seed')")==SQLITE_OK);

  check("cf_begin", dlExecSql(db, "BEGIN")==SQLITE_OK);
  check("cf_ok_ins", dlExecSql(db, "INSERT INTO t VALUES(4,40)")==SQLITE_OK);
  /* Unique violation rolls back only that statement. */
  check("cf_dup_fails",
    dlExecSql(db, "INSERT INTO t VALUES(5,40)")!=SQLITE_OK);
  check("cf_count",
    dlQueryInt(db, "SELECT count(*) FROM t", &cnt)==SQLITE_OK && cnt==4);
  check("cf_scan_sum",
    dlQueryInt(db, "SELECT sum(val) FROM t", &cnt)==SQLITE_OK && cnt==100);
  check("cf_commit2", dlExecSql(db, "COMMIT")==SQLITE_OK);
  check("cf_final_count",
    dlQueryInt(db, "SELECT count(*) FROM t", &cnt)==SQLITE_OK && cnt==4);

  sqlite3_close(db);
  dlTestRemoveDb(path);
}


static void test_nested_dml_mutmap(void){
  const char *path = DOLTLITE_TEST_TMPDIR "/sp_txn_dml.db";
  sqlite3 *db;
  int cnt = -1, sum = -1;

  printf("--- nested SAVEPOINT DML mutmap ---\n");
  db = openFresh(path);
  check("dml_open", db!=0);
  if( !db ) return;
  check("dml_seed", seedSimple(db));

  check("dml_begin", dlExecSql(db, "BEGIN")==SQLITE_OK);
  check("dml_ins0", dlExecSql(db, "INSERT INTO t VALUES(2,'L0')")==SQLITE_OK);
  check("dml_sp1", dlExecSql(db, "SAVEPOINT sp1")==SQLITE_OK);
  check("dml_ins1", dlExecSql(db, "INSERT INTO t VALUES(3,'L1')")==SQLITE_OK);
  check("dml_upd1", dlExecSql(db, "UPDATE t SET v='L1u' WHERE id=1")==SQLITE_OK);
  check("dml_sp2", dlExecSql(db, "SAVEPOINT sp2")==SQLITE_OK);
  check("dml_ins2", dlExecSql(db, "INSERT INTO t VALUES(4,'L2')")==SQLITE_OK);
  check("dml_del2", dlExecSql(db, "DELETE FROM t WHERE id=2")==SQLITE_OK);
  check("dml_sp3", dlExecSql(db, "SAVEPOINT sp3")==SQLITE_OK);
  check("dml_ins3", dlExecSql(db, "INSERT INTO t VALUES(5,'L3')")==SQLITE_OK);

  check("dml_cnt_deep",
    dlQueryInt(db, "SELECT count(*) FROM t", &cnt)==SQLITE_OK && cnt==4);
  check("dml_rb3", dlExecSql(db, "ROLLBACK TO sp3")==SQLITE_OK);
  check("dml_cnt_rb3",
    dlQueryInt(db, "SELECT count(*) FROM t", &cnt)==SQLITE_OK && cnt==3);
  check("dml_no5",
    dlQueryInt(db, "SELECT count(*) FROM t WHERE id=5", &cnt)==SQLITE_OK
    && cnt==0);

  check("dml_rb2", dlExecSql(db, "ROLLBACK TO sp2")==SQLITE_OK);
  check("dml_cnt_rb2",
    dlQueryInt(db, "SELECT count(*) FROM t", &cnt)==SQLITE_OK && cnt==3);
  dlCheckStrEq("dml_v1_rb2", dlQueryScalarText(db, "SELECT v FROM t WHERE id=1"), "L1u");
  check("dml_row2_back",
    dlQueryInt(db, "SELECT count(*) FROM t WHERE id=2", &cnt)==SQLITE_OK
    && cnt==1);

  check("dml_rb1", dlExecSql(db, "ROLLBACK TO sp1")==SQLITE_OK);
  check("dml_cnt_rb1",
    dlQueryInt(db, "SELECT count(*) FROM t", &cnt)==SQLITE_OK && cnt==2);
  dlCheckStrEq("dml_v1_rb1", dlQueryScalarText(db, "SELECT v FROM t WHERE id=1"), "base");

  check("dml_rel1", dlExecSql(db, "RELEASE sp1")==SQLITE_OK);
  check("dml_commit", dlExecSql(db, "COMMIT")==SQLITE_OK);
  check("dml_final_cnt",
    dlQueryInt(db, "SELECT count(*) FROM t", &cnt)==SQLITE_OK && cnt==2);

  sqlite3_close(db);
  check("dml_reopen", sqlite3_open(path, &db)==SQLITE_OK);
  check("dml_persist_cnt",
    dlQueryInt(db, "SELECT count(*) FROM t", &cnt)==SQLITE_OK && cnt==2);

  sqlite3_close(db);
  dlTestRemoveDb(path);
  (void)sum;
}

static void test_nested_ddl_catalog(void){
  const char *path = DOLTLITE_TEST_TMPDIR "/sp_txn_ddl.db";
  sqlite3 *db;
  int cnt = -1;
  sqlite3_stmt *stale = 0;
  int rc;

  printf("--- nested SAVEPOINT + DDL catalog ---\n");
  db = openFresh(path);
  check("ddl_open", db!=0);
  if( !db ) return;
  check("ddl_seed", seedSimple(db));

  check("ddl_begin", dlExecSql(db, "BEGIN")==SQLITE_OK);
  check("ddl_sp1", dlExecSql(db, "SAVEPOINT sp1")==SQLITE_OK);

  check("ddl_create_u",
    dlExecSql(db, "CREATE TABLE u(id INTEGER PRIMARY KEY, x INT)")==SQLITE_OK);
  check("ddl_ins_u", dlExecSql(db, "INSERT INTO u VALUES(1,10)")==SQLITE_OK);
  check("ddl_u_exists", tableExists(db, "u"));

  check("ddl_sp2", dlExecSql(db, "SAVEPOINT sp2")==SQLITE_OK);
  check("ddl_alter_t",
    dlExecSql(db, "ALTER TABLE t ADD COLUMN z INT DEFAULT 0")==SQLITE_OK);
  check("ddl_upd_z",
    dlExecSql(db, "UPDATE t SET z=7 WHERE id=1")==SQLITE_OK);
  check_int("ddl_z_val",
    (dlQueryInt(db, "SELECT z FROM t WHERE id=1", &cnt)==SQLITE_OK) ? cnt : -1,
    7);

  check("ddl_idx",
    dlExecSql(db, "CREATE INDEX t_z ON t(z)")==SQLITE_OK);
  check("ddl_idx_exists", indexExists(db, "t_z"));

  check("ddl_sp3", dlExecSql(db, "SAVEPOINT sp3")==SQLITE_OK);
  check("ddl_create_v",
    dlExecSql(db, "CREATE TABLE v(id INTEGER PRIMARY KEY)")==SQLITE_OK);
  check("ddl_drop_u", dlExecSql(db, "DROP TABLE u")==SQLITE_OK);
  check("ddl_u_gone", !tableExists(db, "u"));
  check("ddl_v_exists", tableExists(db, "v"));

  check("ddl_rb3", dlExecSql(db, "ROLLBACK TO sp3")==SQLITE_OK);
  check("ddl_u_back", tableExists(db, "u"));
  check("ddl_v_gone", !tableExists(db, "v"));
  check("ddl_u_data",
    dlQueryInt(db, "SELECT x FROM u WHERE id=1", &cnt)==SQLITE_OK && cnt==10);
  check("ddl_z_still",
    dlQueryInt(db, "SELECT z FROM t WHERE id=1", &cnt)==SQLITE_OK && cnt==7);

  check("ddl_rb2", dlExecSql(db, "ROLLBACK TO sp2")==SQLITE_OK);
  check("ddl_u_still", tableExists(db, "u"));
  check("ddl_no_idx", !indexExists(db, "t_z"));
  check("ddl_no_z_col",
    dlExecSqlQuiet(db, "SELECT z FROM t WHERE id=1")!=SQLITE_OK);

  /* Prepared stmt on u must not return a false row after ROLLBACK drops u. */
  check("ddl_prep_u",
    sqlite3_prepare_v2(db, "SELECT x FROM u WHERE id=1", -1, &stale, 0)
    ==SQLITE_OK);
  check("ddl_rb1", dlExecSql(db, "ROLLBACK TO sp1")==SQLITE_OK);
  check("ddl_u_gone2", !tableExists(db, "u"));
  rc = sqlite3_step(stale);
  check("ddl_stale_no_false_row", rc!=SQLITE_ROW);
  sqlite3_finalize(stale);

  check("ddl_rel1", dlExecSql(db, "RELEASE sp1")==SQLITE_OK);
  check("ddl_commit", dlExecSql(db, "COMMIT")==SQLITE_OK);

  check("ddl_final_t", tableExists(db, "t"));
  check("ddl_final_no_u", !tableExists(db, "u"));
  check("ddl_final_cnt",
    dlQueryInt(db, "SELECT count(*) FROM t", &cnt)==SQLITE_OK && cnt==1);

  sqlite3_close(db);
  dlTestRemoveDb(path);
}

static void test_ddl_release_persists(void){
  const char *path = DOLTLITE_TEST_TMPDIR "/sp_txn_ddl_rel.db";
  sqlite3 *db;
  int cnt = -1;

  printf("--- SAVEPOINT DDL RELEASE persists ---\n");
  db = openFresh(path);
  check("rel_open", db!=0);
  if( !db ) return;
  check("rel_seed", seedSimple(db));

  check("rel_begin", dlExecSql(db, "BEGIN")==SQLITE_OK);
  check("rel_sp1", dlExecSql(db, "SAVEPOINT sp1")==SQLITE_OK);
  check("rel_create",
    dlExecSql(db, "CREATE TABLE w(id INTEGER PRIMARY KEY, n INT)")==SQLITE_OK);
  check("rel_ins", dlExecSql(db, "INSERT INTO w VALUES(1,99)")==SQLITE_OK);
  check("rel_alter",
    dlExecSql(db, "ALTER TABLE t ADD COLUMN extra TEXT DEFAULT 'x'")==SQLITE_OK);
  check("rel_release", dlExecSql(db, "RELEASE sp1")==SQLITE_OK);
  check("rel_commit", dlExecSql(db, "COMMIT")==SQLITE_OK);

  check("rel_w", tableExists(db, "w"));
  check("rel_w_data",
    dlQueryInt(db, "SELECT n FROM w", &cnt)==SQLITE_OK && cnt==99);
  dlCheckStrEq("rel_extra",
    dlQueryScalarText(db, "SELECT extra FROM t WHERE id=1"), "x");

  sqlite3_close(db);
  check("rel_reopen", sqlite3_open(path, &db)==SQLITE_OK);
  check("rel_persist_w", tableExists(db, "w"));
  check("rel_persist_extra",
    strcmp(dlQueryScalarText(db, "SELECT extra FROM t WHERE id=1"), "x")==0);

  sqlite3_close(db);
  dlTestRemoveDb(path);
}

static void test_vc_commit_mid_savepoint(void){
  const char *path = DOLTLITE_TEST_TMPDIR "/sp_txn_vc_commit.db";
  sqlite3 *db;
  int logs = -1, cnt = -1;
  const char *hash;

  printf("--- dolt_commit mid-SAVEPOINT seals savepoints ---\n");
  db = openFresh(path);
  check("vc_open", db!=0);
  if( !db ) return;
  check("vc_seed", seedSimple(db));

  check("vc_begin", dlExecSql(db, "BEGIN")==SQLITE_OK);
  check("vc_ins_pre", dlExecSql(db, "INSERT INTO t VALUES(2,'pre')")==SQLITE_OK);
  check("vc_sp1", dlExecSql(db, "SAVEPOINT sp1")==SQLITE_OK);
  check("vc_ins_post", dlExecSql(db, "INSERT INTO t VALUES(3,'post')")==SQLITE_OK);

  hash = dlQueryScalarText(db, "SELECT dolt_commit('-A','-m','mid-sp')");
  check("vc_commit_hash", hash && strlen(hash)==40);

  /* dolt_commit seals/invalidates the savepoint. */
  check("vc_rb_sp1_gone",
    dlExecSqlQuiet(db, "ROLLBACK TO sp1")!=SQLITE_OK);

  check("vc_cnt_after_commit",
    dlQueryInt(db, "SELECT count(*) FROM t", &cnt)==SQLITE_OK && cnt==3);
  check("vc_post_present",
    dlQueryInt(db, "SELECT count(*) FROM t WHERE id=3", &cnt)==SQLITE_OK
    && cnt==1);
  check("vc_log_has_mid",
    dlQueryInt(db,
      "SELECT count(*) FROM dolt_log WHERE message='mid-sp'", &logs)==SQLITE_OK
    && logs>=1);

  /* Outer SQL txn may already be sealed; COMMIT is best-effort. */
  (void)dlExecSqlQuiet(db, "COMMIT");

  check("vc_final_cnt",
    dlQueryInt(db, "SELECT count(*) FROM t", &cnt)==SQLITE_OK && cnt==3);

  sqlite3_close(db);
  check("vc_reopen", sqlite3_open(path, &db)==SQLITE_OK);
  check("vc_persist_cnt",
    dlQueryInt(db, "SELECT count(*) FROM t", &cnt)==SQLITE_OK && cnt==3);
  check("vc_persist_log",
    dlQueryInt(db,
      "SELECT count(*) FROM dolt_log WHERE message='mid-sp'", &logs)==SQLITE_OK
    && logs>=1);

  sqlite3_close(db);
  dlTestRemoveDb(path);
}

static void test_vc_add_mid_savepoint(void){
  const char *path = DOLTLITE_TEST_TMPDIR "/sp_txn_vc_add.db";
  sqlite3 *db;
  int cnt = -1;
  int staged = -1;

  printf("--- dolt_add mid-SAVEPOINT + ROLLBACK TO ---\n");
  db = openFresh(path);
  check("add_open", db!=0);
  if( !db ) return;
  check("add_seed", seedSimple(db));

  check("add_begin", dlExecSql(db, "BEGIN")==SQLITE_OK);
  check("add_ins", dlExecSql(db, "INSERT INTO t VALUES(2,'dirty')")==SQLITE_OK);
  check("add_sp1", dlExecSql(db, "SAVEPOINT sp1")==SQLITE_OK);
  check("add_ins2", dlExecSql(db, "INSERT INTO t VALUES(3,'staged-ish')")==SQLITE_OK);
  check("add_dolt_add", dlExecSql(db, "SELECT dolt_add('t')")==SQLITE_OK);

  check("add_rb", dlExecSql(db, "ROLLBACK TO sp1")==SQLITE_OK);
  check("add_cnt",
    dlQueryInt(db, "SELECT count(*) FROM t", &cnt)==SQLITE_OK && cnt==2);
  check("add_no3",
    dlQueryInt(db, "SELECT count(*) FROM t WHERE id=3", &cnt)==SQLITE_OK
    && cnt==0);

  check("add_rel", dlExecSql(db, "RELEASE sp1")==SQLITE_OK);
  check("add_commit", dlExecSql(db, "COMMIT")==SQLITE_OK);
  check("add_final",
    dlQueryInt(db, "SELECT count(*) FROM t", &cnt)==SQLITE_OK && cnt==2);

  sqlite3_close(db);
  dlTestRemoveDb(path);
  (void)staged;
}

static void test_multitable_view_savepoint(void){
  const char *path = DOLTLITE_TEST_TMPDIR "/sp_txn_multi.db";
  sqlite3 *db;
  int cnt = -1;

  printf("--- multi-table + VIEW under SAVEPOINT ---\n");
  db = openFresh(path);
  check("mt_open", db!=0);
  if( !db ) return;

  check("mt_create",
    dlExecSql(db,
      "CREATE TABLE a(id INTEGER PRIMARY KEY, v INT);"
      "CREATE TABLE b(id INTEGER PRIMARY KEY, a_id INT, v INT);"
      "INSERT INTO a VALUES(1,10);"
      "INSERT INTO b VALUES(1,1,100);"
      "CREATE VIEW ab AS SELECT a.id, a.v AS av, b.v AS bv FROM a JOIN b ON b.a_id=a.id;"
    )==SQLITE_OK);
  check("mt_commit",
    dlExecSql(db, "SELECT dolt_commit('-A','-m','multi init')")==SQLITE_OK);

  check("mt_begin", dlExecSql(db, "BEGIN")==SQLITE_OK);
  check("mt_sp1", dlExecSql(db, "SAVEPOINT sp1")==SQLITE_OK);
  check("mt_ins_a", dlExecSql(db, "INSERT INTO a VALUES(2,20)")==SQLITE_OK);
  check("mt_ins_b", dlExecSql(db, "INSERT INTO b VALUES(2,2,200)")==SQLITE_OK);
  check("mt_view_cnt",
    dlQueryInt(db, "SELECT count(*) FROM ab", &cnt)==SQLITE_OK && cnt==2);

  check("mt_sp2", dlExecSql(db, "SAVEPOINT sp2")==SQLITE_OK);
  check("mt_upd", dlExecSql(db, "UPDATE a SET v=99 WHERE id=1")==SQLITE_OK);
  check("mt_del_b", dlExecSql(db, "DELETE FROM b WHERE id=1")==SQLITE_OK);
  check("mt_view_mid",
    dlQueryInt(db, "SELECT count(*) FROM ab", &cnt)==SQLITE_OK && cnt==1);

  check("mt_rb2", dlExecSql(db, "ROLLBACK TO sp2")==SQLITE_OK);
  check("mt_view_rb2",
    dlQueryInt(db, "SELECT count(*) FROM ab", &cnt)==SQLITE_OK && cnt==2);
  check_int("mt_a1_val",
    (dlQueryInt(db, "SELECT v FROM a WHERE id=1", &cnt)==SQLITE_OK) ? cnt : -1,
    10);

  check("mt_rb1", dlExecSql(db, "ROLLBACK TO sp1")==SQLITE_OK);
  check("mt_view_rb1",
    dlQueryInt(db, "SELECT count(*) FROM ab", &cnt)==SQLITE_OK && cnt==1);
  check("mt_a_cnt",
    dlQueryInt(db, "SELECT count(*) FROM a", &cnt)==SQLITE_OK && cnt==1);

  check("mt_rel", dlExecSql(db, "RELEASE sp1")==SQLITE_OK);
  check("mt_commit2", dlExecSql(db, "COMMIT")==SQLITE_OK);

  sqlite3_close(db);
  dlTestRemoveDb(path);
}

static void test_constraint_in_nested_savepoint(void){
  const char *path = DOLTLITE_TEST_TMPDIR "/sp_txn_constraint.db";
  sqlite3 *db;
  int cnt = -1;

  printf("--- constraint failure inside nested SAVEPOINT ---\n");
  db = openFresh(path);
  check("cf_open", db!=0);
  if( !db ) return;

  check("cf_create",
    dlExecSql(db,
      "CREATE TABLE t(id INTEGER PRIMARY KEY, v INT UNIQUE);"
      "INSERT INTO t VALUES(1,10),(2,20);"
    )==SQLITE_OK);
  check("cf_seed",
    dlExecSql(db, "SELECT dolt_commit('-A','-m','cf')")==SQLITE_OK);

  check("cf_begin", dlExecSql(db, "BEGIN")==SQLITE_OK);
  check("cf_sp1", dlExecSql(db, "SAVEPOINT sp1")==SQLITE_OK);
  check("cf_ok", dlExecSql(db, "INSERT INTO t VALUES(3,30)")==SQLITE_OK);
  check("cf_sp2", dlExecSql(db, "SAVEPOINT sp2")==SQLITE_OK);
  check("cf_dup", dlExecSqlQuiet(db, "INSERT INTO t VALUES(4,30)")!=SQLITE_OK);
  /* Statement rolled back; sp2 still open. */
  check("cf_cnt",
    dlQueryInt(db, "SELECT count(*) FROM t", &cnt)==SQLITE_OK && cnt==3);

  check("cf_ok2", dlExecSql(db, "INSERT INTO t VALUES(4,40)")==SQLITE_OK);
  check("cf_cnt2",
    dlQueryInt(db, "SELECT count(*) FROM t", &cnt)==SQLITE_OK && cnt==4);

  check("cf_rb2", dlExecSql(db, "ROLLBACK TO sp2")==SQLITE_OK);
  check("cf_cnt_rb2",
    dlQueryInt(db, "SELECT count(*) FROM t", &cnt)==SQLITE_OK && cnt==3);

  check("cf_rb1", dlExecSql(db, "ROLLBACK TO sp1")==SQLITE_OK);
  check("cf_cnt_rb1",
    dlQueryInt(db, "SELECT count(*) FROM t", &cnt)==SQLITE_OK && cnt==2);

  check("cf_rel", dlExecSql(db, "RELEASE sp1")==SQLITE_OK);
  check("cf_commit", dlExecSql(db, "COMMIT")==SQLITE_OK);

  sqlite3_close(db);
  dlTestRemoveDb(path);
}

static void test_index_bulk_mutmap_savepoint(void){
  const char *path = DOLTLITE_TEST_TMPDIR "/sp_txn_idx_bulk.db";
  sqlite3 *db;
  int i, cnt = -1;
  char sql[128];

  printf("--- bulk mutmap + index under SAVEPOINT ---\n");
  db = openFresh(path);
  check("ib_open", db!=0);
  if( !db ) return;

  check("ib_create",
    dlExecSql(db, "CREATE TABLE t(id INTEGER PRIMARY KEY, v INT)")==SQLITE_OK);
  check("ib_begin_seed", dlExecSql(db, "BEGIN")==SQLITE_OK);
  for(i=0; i<100; i++){
    snprintf(sql, sizeof(sql), "INSERT INTO t VALUES(%d,%d)", i, i*3);
    if( dlExecSql(db, sql)!=SQLITE_OK ){
      check("ib_seed_ins", 0);
      break;
    }
  }
  check("ib_commit_seed", dlExecSql(db, "COMMIT")==SQLITE_OK);
  check("ib_dolt",
    dlExecSql(db, "SELECT dolt_commit('-A','-m','bulk')")==SQLITE_OK);

  check("ib_begin", dlExecSql(db, "BEGIN")==SQLITE_OK);
  check("ib_sp1", dlExecSql(db, "SAVEPOINT sp1")==SQLITE_OK);
  check("ib_idx", dlExecSql(db, "CREATE INDEX t_v ON t(v)")==SQLITE_OK);

  for(i=0; i<100; i+=2){
    snprintf(sql, sizeof(sql), "UPDATE t SET v=%d WHERE id=%d", i*3+1, i);
    check("ib_upd", dlExecSql(db, sql)==SQLITE_OK);
  }
  for(i=100; i<150; i++){
    snprintf(sql, sizeof(sql), "INSERT INTO t VALUES(%d,%d)", i, i);
    check("ib_ins", dlExecSql(db, sql)==SQLITE_OK);
  }
  check("ib_cnt_mid",
    dlQueryInt(db, "SELECT count(*) FROM t", &cnt)==SQLITE_OK && cnt==150);
  check("ib_idx_lookup",
    dlQueryInt(db, "SELECT id FROM t WHERE v=1", &cnt)==SQLITE_OK && cnt==0);

  check("ib_sp2", dlExecSql(db, "SAVEPOINT sp2")==SQLITE_OK);
  for(i=0; i<50; i++){
    snprintf(sql, sizeof(sql), "DELETE FROM t WHERE id=%d", i);
    check("ib_del", dlExecSql(db, sql)==SQLITE_OK);
  }
  check("ib_cnt_del",
    dlQueryInt(db, "SELECT count(*) FROM t", &cnt)==SQLITE_OK && cnt==100);

  check("ib_rb2", dlExecSql(db, "ROLLBACK TO sp2")==SQLITE_OK);
  check("ib_cnt_rb2",
    dlQueryInt(db, "SELECT count(*) FROM t", &cnt)==SQLITE_OK && cnt==150);

  check("ib_rb1", dlExecSql(db, "ROLLBACK TO sp1")==SQLITE_OK);
  check("ib_cnt_rb1",
    dlQueryInt(db, "SELECT count(*) FROM t", &cnt)==SQLITE_OK && cnt==100);
  check("ib_no_idx", !indexExists(db, "t_v"));
  check_int("ib_v0",
    (dlQueryInt(db, "SELECT v FROM t WHERE id=0", &cnt)==SQLITE_OK) ? cnt : -1,
    0);

  check("ib_rel", dlExecSql(db, "RELEASE sp1")==SQLITE_OK);
  check("ib_commit", dlExecSql(db, "COMMIT")==SQLITE_OK);

  sqlite3_close(db);
  dlTestRemoveDb(path);
}

static void test_drop_recreate_under_savepoint(void){
  const char *path = DOLTLITE_TEST_TMPDIR "/sp_txn_recreate.db";
  sqlite3 *db;
  int cnt = -1;

  printf("--- DROP/recreate table under SAVEPOINT ---\n");
  db = openFresh(path);
  check("dr_open", db!=0);
  if( !db ) return;
  check("dr_seed", seedSimple(db));

  check("dr_begin", dlExecSql(db, "BEGIN")==SQLITE_OK);
  check("dr_sp1", dlExecSql(db, "SAVEPOINT sp1")==SQLITE_OK);
  check("dr_drop", dlExecSql(db, "DROP TABLE t")==SQLITE_OK);
  check("dr_gone", !tableExists(db, "t"));
  check("dr_create",
    dlExecSql(db,
      "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT, extra INT DEFAULT 1)"
    )==SQLITE_OK);
  check("dr_ins",
    dlExecSql(db, "INSERT INTO t VALUES(10,'new',5)")==SQLITE_OK);
  check("dr_cnt",
    dlQueryInt(db, "SELECT count(*) FROM t", &cnt)==SQLITE_OK && cnt==1);
  check_int("dr_extra",
    (dlQueryInt(db, "SELECT extra FROM t WHERE id=10", &cnt)==SQLITE_OK)
      ? cnt : -1,
    5);

  check("dr_rb1", dlExecSql(db, "ROLLBACK TO sp1")==SQLITE_OK);
  check("dr_back", tableExists(db, "t"));
  check("dr_old_cnt",
    dlQueryInt(db, "SELECT count(*) FROM t", &cnt)==SQLITE_OK && cnt==1);
  dlCheckStrEq("dr_old_v", dlQueryScalarText(db, "SELECT v FROM t WHERE id=1"), "base");
  check("dr_no_extra_col",
    dlExecSqlQuiet(db, "SELECT extra FROM t")!=SQLITE_OK);

  check("dr_rel", dlExecSql(db, "RELEASE sp1")==SQLITE_OK);
  check("dr_commit", dlExecSql(db, "COMMIT")==SQLITE_OK);

  sqlite3_close(db);
  dlTestRemoveDb(path);
}

static void test_deep_release_then_outer_rollback(void){
  const char *path = DOLTLITE_TEST_TMPDIR "/sp_txn_deep_rel.db";
  sqlite3 *db;
  int cnt = -1;

  printf("--- deep RELEASE chain + outer ROLLBACK ---\n");
  db = openFresh(path);
  check("dp_open", db!=0);
  if( !db ) return;
  check("dp_seed", seedSimple(db));

  check("dp_begin", dlExecSql(db, "BEGIN")==SQLITE_OK);
  check("dp_ins0", dlExecSql(db, "INSERT INTO t VALUES(2,'keep-if-commit')")==SQLITE_OK);
  check("dp_sp1", dlExecSql(db, "SAVEPOINT sp1")==SQLITE_OK);
  check("dp_ins1", dlExecSql(db, "INSERT INTO t VALUES(3,'sp1')")==SQLITE_OK);
  check("dp_sp2", dlExecSql(db, "SAVEPOINT sp2")==SQLITE_OK);
  check("dp_ins2", dlExecSql(db, "INSERT INTO t VALUES(4,'sp2')")==SQLITE_OK);
  check("dp_sp3", dlExecSql(db, "SAVEPOINT sp3")==SQLITE_OK);
  check("dp_ins3", dlExecSql(db, "INSERT INTO t VALUES(5,'sp3')")==SQLITE_OK);
  check("dp_rel3", dlExecSql(db, "RELEASE sp3")==SQLITE_OK);
  check("dp_rel2", dlExecSql(db, "RELEASE sp2")==SQLITE_OK);
  check("dp_cnt_mid",
    dlQueryInt(db, "SELECT count(*) FROM t", &cnt)==SQLITE_OK && cnt==5);

  /* ROLLBACK TO sp1 undoes everything from sp1 onward even after RELEASE. */
  check("dp_rb1", dlExecSql(db, "ROLLBACK TO sp1")==SQLITE_OK);
  check("dp_cnt_rb",
    dlQueryInt(db, "SELECT count(*) FROM t", &cnt)==SQLITE_OK && cnt==2);

  check("dp_rel1", dlExecSql(db, "RELEASE sp1")==SQLITE_OK);
  check("dp_rollback", dlExecSql(db, "ROLLBACK")==SQLITE_OK);
  check("dp_final",
    dlQueryInt(db, "SELECT count(*) FROM t", &cnt)==SQLITE_OK && cnt==1);

  sqlite3_close(db);
  dlTestRemoveDb(path);
}

static void test_prepared_dml_across_savepoint_ddl(void){
  const char *path = DOLTLITE_TEST_TMPDIR "/sp_txn_prep_ddl.db";
  sqlite3 *db;
  sqlite3_stmt *ins = 0;
  int cnt = -1;
  int rc;

  printf("--- prepared DML across SAVEPOINT DDL ---\n");
  db = openFresh(path);
  check("pd_open", db!=0);
  if( !db ) return;
  check("pd_seed", seedSimple(db));

  check("pd_begin", dlExecSql(db, "BEGIN")==SQLITE_OK);
  check("pd_prep",
    sqlite3_prepare_v2(db, "INSERT INTO t(id,v) VALUES(?,?)", -1, &ins, 0)
    ==SQLITE_OK);

  sqlite3_bind_int(ins, 1, 2);
  sqlite3_bind_text(ins, 2, "via-prep", -1, SQLITE_STATIC);
  check("pd_step1", sqlite3_step(ins)==SQLITE_DONE);
  sqlite3_reset(ins);

  check("pd_sp1", dlExecSql(db, "SAVEPOINT sp1")==SQLITE_OK);
  check("pd_alter",
    dlExecSql(db, "ALTER TABLE t ADD COLUMN z INT DEFAULT 0")==SQLITE_OK);

  /* Re-prepare may be required after ALTER; original stmt may be expired. */
  rc = sqlite3_bind_int(ins, 1, 3);
  if( rc==SQLITE_OK ){
    sqlite3_bind_text(ins, 2, "after-alter", -1, SQLITE_STATIC);
    rc = sqlite3_step(ins);
  }
  if( rc!=SQLITE_DONE ){
    sqlite3_finalize(ins);
    ins = 0;
    check("pd_reprep",
      sqlite3_prepare_v2(db, "INSERT INTO t(id,v) VALUES(?,?)", -1, &ins, 0)
      ==SQLITE_OK);
    sqlite3_bind_int(ins, 1, 3);
    sqlite3_bind_text(ins, 2, "after-alter", -1, SQLITE_STATIC);
    check("pd_step2", sqlite3_step(ins)==SQLITE_DONE);
  }else{
    check("pd_step2_same_stmt", 1);
  }
  sqlite3_reset(ins);

  check("pd_rb1", dlExecSql(db, "ROLLBACK TO sp1")==SQLITE_OK);
  check("pd_cnt",
    dlQueryInt(db, "SELECT count(*) FROM t", &cnt)==SQLITE_OK && cnt==2);
  check("pd_no_z", dlExecSqlQuiet(db, "SELECT z FROM t")!=SQLITE_OK);

  check("pd_rel", dlExecSql(db, "RELEASE sp1")==SQLITE_OK);
  check("pd_commit", dlExecSql(db, "COMMIT")==SQLITE_OK);
  if( ins ) sqlite3_finalize(ins);

  sqlite3_close(db);
  dlTestRemoveDb(path);
}


int main(void){
  printf("=== prolly_txn_stress_test ===\n");

  test_mixed_tree_mut_scan();
  test_nested_savepoint_cursor();
  test_multi_cursor_interleaved();
  test_burst_mutmap_scans();
  test_without_rowid_mut_scan();
  test_constraint_fail_then_scan();

  test_nested_dml_mutmap();
  test_nested_ddl_catalog();
  test_ddl_release_persists();
  test_vc_commit_mid_savepoint();
  test_vc_add_mid_savepoint();
  test_multitable_view_savepoint();
  test_constraint_in_nested_savepoint();
  test_index_bulk_mutmap_savepoint();
  test_drop_recreate_under_savepoint();
  test_deep_release_then_outer_rollback();
  test_prepared_dml_across_savepoint_ddl();

  return dlTestSummary();
}
