#include <stdio.h>
#include <string.h>
#include <unistd.h>
#include "sqlite3.h"
#include "lib/c_test_sql.h"

/* Changing one ref must not cost work in proportion to the number of refs.
** The gate is the largest single allocation a statement makes, which is
** exact and does not depend on the machine: handling the refs as a whole,
** to copy, store or compare them, takes a buffer as large as all of them. */
#define N_REFS 3000
#define N_SAMPLE 8

static sqlite3_int64 largestAlloc(sqlite3 *db, const char *zSql){
  sqlite3_int64 cur = 0, hi = 0;
  sqlite3_status64(SQLITE_STATUS_MALLOC_SIZE, &cur, &hi, 1);
  if( dlExecSqlQuiet(db, zSql)!=SQLITE_OK ) return -1;
  sqlite3_status64(SQLITE_STATUS_MALLOC_SIZE, &cur, &hi, 0);
  return hi;
}

/* An array that grows takes one large allocation now and then; the
** smallest of several statements is what each of them needs. */
static sqlite3_int64 smallestOf(sqlite3 *db, const char *zFmt, int iBase){
  sqlite3_int64 best = -1;
  int i;
  for(i=0; i<N_SAMPLE; i++){
    char zSql[256];
    sqlite3_int64 n;
    sqlite3_snprintf(sizeof(zSql), zSql, zFmt, iBase+i, iBase+i);
    n = largestAlloc(db, zSql);
    if( n<0 ) return -1;
    if( best<0 || n<best ) best = n;
  }
  return best;
}

static void test_ref_change_cost_is_flat(void){
  sqlite3 *db = 0;
  char zPath[256];
  sqlite3_int64 nFew[4], nMany[4];
  int i, k, n = 0;
  static const char *const azOp[4] = {
    "SELECT dolt_branch('s%d')",
    "SELECT dolt_tag('u%d')",
    "SELECT dolt_branch('d%d'); SELECT dolt_branch('-d','d%d')",
    "INSERT INTO t VALUES(%d,%d); SELECT dolt_commit('-Am','c')"
  };
  static const char *const azName[4] = {
    "refs_scale: creating a branch does not handle every ref",
    "refs_scale: creating a tag does not handle every ref",
    "refs_scale: creating and deleting a branch does not handle every ref",
    "refs_scale: a commit does not handle every ref"
  };

  snprintf(zPath, sizeof(zPath), DOLTLITE_TEST_TMPDIR "/refs_scale_%d.db",
           (int)getpid());
  dlTestRemoveDb(zPath);
  check("refs_scale: open", sqlite3_open(zPath, &db)==SQLITE_OK);
  check("refs_scale: init", dlExecSqlQuiet(db,
      "CREATE TABLE t(a INTEGER PRIMARY KEY, b);"
      "INSERT INTO t VALUES(1,1); SELECT dolt_commit('-Am','init')")
      ==SQLITE_OK);

  for(k=0; k<4; k++) nFew[k] = smallestOf(db, azOp[k], 100000+k*1000);
  for(i=0; i<N_REFS; i++){
    char zSql[128];
    sqlite3_snprintf(sizeof(zSql), zSql,
        "SELECT dolt_branch('b%d'); SELECT dolt_tag('t%d')", i, i);
    if( dlExecSqlQuiet(db, zSql)!=SQLITE_OK ) break;
  }
  check("refs_scale: refs created", i==N_REFS);
  for(k=0; k<4; k++) nMany[k] = smallestOf(db, azOp[k], 200000+k*1000);

  for(k=0; k<4; k++){
    printf("  %-24.24s  few refs %lld bytes, %d refs %lld bytes\n",
           azOp[k], (long long)nFew[k], 2*N_REFS, (long long)nMany[k]);
#ifdef DOLTLITE_PROLLY_CHECK
    /* A check build recomputes the whole refs record to verify each change. */
    check(azName[k], nFew[k]>0 && nMany[k]>0);
#else
    check(azName[k], nFew[k]>0 && nMany[k]>0 && nMany[k]<=2*nFew[k]+4096);
#endif
  }

  sqlite3_close(db);
  db = 0;
  check("refs_scale: reopen", sqlite3_open(zPath, &db)==SQLITE_OK);
  dlQueryInt(db, "SELECT count(*) FROM dolt_branches", &n);
  check("refs_scale: branches survive a reopen", n==1+N_REFS+2*N_SAMPLE);
  dlQueryInt(db, "SELECT count(*) FROM dolt_tags", &n);
  check("refs_scale: tags survive a reopen", n==N_REFS+2*N_SAMPLE);
  dlQueryInt(db, "SELECT count(*) FROM t", &n);
  check("refs_scale: commits survive a reopen", n==1+2*N_SAMPLE);
  sqlite3_close(db);
  dlTestRemoveDb(zPath);
}

int main(void){
  sqlite3_initialize();
  printf("ref change cost test\n");
  printf("====================\n\n");

  test_ref_change_cost_is_flat();

  return dlTestSummary();
}
