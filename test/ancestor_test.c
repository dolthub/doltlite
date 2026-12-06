#include <stdio.h>
#include <string.h>
#include <stdlib.h>
#include "sqlite3.h"
#include "lib/c_test_sql.h"

int main(void){
  sqlite3 *db = 0;
  const char *dbpath = DOLTLITE_TEST_TMPDIR "/test_ancestor.db";
  int rc;
  const char *main_head, *feature_head, *ancestor, *c2_hash;
  char main_head_buf[128], feature_head_buf[128], merge_head_buf[128];
  char c2_hash_buf[128];

  dlTestRemoveDb(dbpath);

  rc = sqlite3_open(dbpath, &db);
  check("open db", rc==SQLITE_OK);

  dlExecSql(db, "CREATE TABLE t1(a INTEGER PRIMARY KEY, b TEXT)");
  dlExecSql(db, "INSERT INTO t1 VALUES(1, 'hello')");
  dlExecSql(db, "SELECT dolt_add('-A')");
  dlExecSql(db, "SELECT dolt_commit('-m', 'C1: initial')");

  dlExecSql(db, "INSERT INTO t1 VALUES(2, 'world')");
  dlExecSql(db, "SELECT dolt_add('-A')");
  dlExecSql(db, "SELECT dolt_commit('-m', 'C2: add row 2')");

  c2_hash = dlQueryScalarText(db, "SELECT commit_hash FROM dolt_log LIMIT 1");
  snprintf(c2_hash_buf, sizeof(c2_hash_buf), "%s", c2_hash);

  dlExecSql(db, "SELECT dolt_branch('feature')");

  dlExecSql(db, "INSERT INTO t1 VALUES(3, 'main-only')");
  dlExecSql(db, "SELECT dolt_add('-A')");
  dlExecSql(db, "SELECT dolt_commit('-m', 'C3: main diverge')");

  main_head = dlQueryScalarText(db, "SELECT commit_hash FROM dolt_log LIMIT 1");
  snprintf(main_head_buf, sizeof(main_head_buf), "%s", main_head);

  dlExecSql(db, "SELECT dolt_checkout('feature')");
  dlExecSql(db, "INSERT INTO t1 VALUES(4, 'feature-row')");
  dlExecSql(db, "SELECT dolt_add('-A')");
  dlExecSql(db, "SELECT dolt_commit('-m', 'C4: feature work')");

  dlExecSql(db, "INSERT INTO t1 VALUES(5, 'more-feature')");
  dlExecSql(db, "SELECT dolt_add('-A')");
  dlExecSql(db, "SELECT dolt_commit('-m', 'C5: more feature work')");

  feature_head = dlQueryScalarText(db, "SELECT commit_hash FROM dolt_log LIMIT 1");
  snprintf(feature_head_buf, sizeof(feature_head_buf), "%s", feature_head);

  printf("C2 (expected ancestor): %s\n", c2_hash_buf);
  printf("C3 (main HEAD):         %s\n", main_head_buf);
  printf("C5 (feature HEAD):      %s\n", feature_head_buf);

  {
    char sql[512];
    snprintf(sql, sizeof(sql),
      "SELECT dolt_merge_base('%s', '%s')", main_head_buf, feature_head_buf);
    ancestor = dlQueryScalarText(db, sql);
    printf("Ancestor (main,feature): %s\n", ancestor);
    check("ancestor of diverged branches is C2",
          strcmp(ancestor, c2_hash_buf)==0);
  }

  {
    char sql[512];
    snprintf(sql, sizeof(sql),
      "SELECT dolt_merge_base('%s', '%s')", main_head_buf, main_head_buf);
    ancestor = dlQueryScalarText(db, sql);
    printf("Ancestor (self,self):    %s\n", ancestor);
    check("ancestor of commit with itself is the commit",
          strcmp(ancestor, main_head_buf)==0);
  }

  {
    char sql[512];
    snprintf(sql, sizeof(sql),
      "SELECT dolt_merge_base('%s', '%s')", c2_hash_buf, feature_head_buf);
    ancestor = dlQueryScalarText(db, sql);
    printf("Ancestor (C2,feature):   %s\n", ancestor);
    check("ancestor where one is ancestor of other",
          strcmp(ancestor, c2_hash_buf)==0);
  }

  dlExecSql(db, "SELECT dolt_checkout('main')");
  dlExecSql(db, "SELECT dolt_merge('feature')");
  main_head = dlQueryScalarText(db, "SELECT commit_hash FROM dolt_log LIMIT 1");
  snprintf(merge_head_buf, sizeof(merge_head_buf), "%s", main_head);

  {
    char sql[512];
    snprintf(sql, sizeof(sql),
      "SELECT dolt_merge_base('%s^2', '%s^2')", merge_head_buf, merge_head_buf);
    ancestor = dlQueryScalarText(db, sql);
    printf("Ancestor (HEAD^2,HEAD^2): %s\n", ancestor);
    check("merge second-parent ref resolves to feature head",
          strcmp(ancestor, feature_head_buf)==0);
  }

  {
    char sql[512];
    snprintf(sql, sizeof(sql),
      "SELECT dolt_merge_base('%s^2', '%s~1')", merge_head_buf, merge_head_buf);
    ancestor = dlQueryScalarText(db, sql);
    printf("Ancestor (HEAD^2,HEAD~1): %s\n", ancestor);
    check("merge first/second parent base is C2",
          strcmp(ancestor, c2_hash_buf)==0);
  }

  sqlite3_close(db);
  dlTestRemoveDb(dbpath);

  /* Autocommit peer refresh: db1 must see commits and branches created by db2
  ** without needing a prior table query. */
  {
    sqlite3 *db1 = 0;
    sqlite3 *db2 = 0;
    const char *peer_dbpath = DOLTLITE_TEST_TMPDIR "/test_ancestor_peer.db";
    char peer_c2_buf[128];
    char peer_feat_buf[128];

    dlTestRemoveDb(peer_dbpath);

    check("peer: open db1", sqlite3_open(peer_dbpath, &db1)==SQLITE_OK);
    check("peer: open db2", sqlite3_open(peer_dbpath, &db2)==SQLITE_OK);

    check("peer: init table",
          dlExecSql(db1, "CREATE TABLE t1(a INTEGER PRIMARY KEY, b TEXT)")==SQLITE_OK);
    check("peer: init row",
          dlExecSql(db1, "INSERT INTO t1 VALUES(1, 'init')")==SQLITE_OK);
    check("peer: init commit",
          dlExecSql(db1, "SELECT dolt_commit('-Am', 'init')")==SQLITE_OK);

    /* Prime db1's cached refs/HEAD before db2 writes. */
    ancestor = dlQueryScalarText(db1, "SELECT dolt_merge_base('HEAD', 'HEAD')");
    check("peer: initial merge_base succeeds", strlen(ancestor)==40);

    /* Peer db2 advances main, forks feature, and commits on both branches. */
    check("peer: db2 insert c2",
          dlExecSql(db2, "INSERT INTO t1 VALUES(2, 'main-c2')")==SQLITE_OK);
    check("peer: db2 commit c2",
          dlExecSql(db2, "SELECT dolt_commit('-Am', 'main c2')")==SQLITE_OK);
    snprintf(peer_c2_buf, sizeof(peer_c2_buf), "%s",
             dlQueryScalarText(db2, "SELECT dolt_hashof('HEAD')"));

    check("peer: db2 checkout -b feature",
          dlExecSql(db2, "SELECT dolt_checkout('-b', 'feature')")==SQLITE_OK);
    check("peer: db2 insert feat",
          dlExecSql(db2, "INSERT INTO t1 VALUES(3, 'feat-c3')")==SQLITE_OK);
    check("peer: db2 commit feat",
          dlExecSql(db2, "SELECT dolt_commit('-Am', 'feature c3')")==SQLITE_OK);
    snprintf(peer_feat_buf, sizeof(peer_feat_buf), "%s",
             dlQueryScalarText(db2, "SELECT dolt_hashof('HEAD')"));

    check("peer: db2 checkout main",
          dlExecSql(db2, "SELECT dolt_checkout('main')")==SQLITE_OK);
    check("peer: db2 insert c4",
          dlExecSql(db2, "INSERT INTO t1 VALUES(4, 'main-c4')")==SQLITE_OK);
    check("peer: db2 commit c4",
          dlExecSql(db2, "SELECT dolt_commit('-Am', 'main c4')")==SQLITE_OK);

    /* db1 in autocommit mode must immediately resolve feature and return c2. */
    ancestor = dlQueryScalarText(db1, "SELECT dolt_merge_base('HEAD', 'feature')");
    check("peer: db1 sees new branch and updated merge_base",
          strcmp(ancestor, peer_c2_buf)==0);

    /* Peer db2 merges feature into main; db1 must see the advanced merge base. */
    check("peer: db2 merge feature",
          dlExecSql(db2, "SELECT dolt_merge('feature')")==SQLITE_OK);
    ancestor = dlQueryScalarText(db1, "SELECT dolt_merge_base('HEAD', 'feature')");
    check("peer: db1 sees advanced merge_base after peer merge",
          strcmp(ancestor, peer_feat_buf)==0);

    sqlite3_close(db1);
    sqlite3_close(db2);
    dlTestRemoveDb(peer_dbpath);
  }

  return dlTestSummary();
}
