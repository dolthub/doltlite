#ifndef DOLTLITE_C_TEST_SQL_H
#define DOLTLITE_C_TEST_SQL_H

#include "c_test_common.h"

static inline int dlOpenDb(const char *zPath, sqlite3 **ppDb, int busyMs){
  int rc = sqlite3_open(zPath, ppDb);
  if( rc==SQLITE_OK && busyMs>=0 ){
    sqlite3_busy_timeout(*ppDb, busyMs);
  }
  return rc;
}

static inline int dlExecSql(sqlite3 *db, const char *zSql){
  char *zErr = 0;
  int rc = sqlite3_exec(db, zSql, 0, 0, &zErr);
  if( rc!=SQLITE_OK ){
    fprintf(stderr, "SQL rc=%d %s\n  %s\n",
            rc, zErr ? zErr : sqlite3_errstr(rc), zSql);
  }
  sqlite3_free(zErr);
  return rc;
}

static inline int dlExecSqlQuiet(sqlite3 *db, const char *zSql){
  char *zErr = 0;
  int rc = sqlite3_exec(db, zSql, 0, 0, &zErr);
  sqlite3_free(zErr);
  return rc;
}

static inline int dlExecSqlErr(sqlite3 *db, const char *zSql, char **pzErr){
  char *zErr = 0;
  int rc;
  if( pzErr ) *pzErr = 0;
  rc = sqlite3_exec(db, zSql, 0, 0, &zErr);
  if( pzErr ){
    *pzErr = zErr;
  }else{
    sqlite3_free(zErr);
  }
  return rc;
}

static inline int dlQueryText(
  sqlite3 *db,
  const char *zSql,
  char *zOut,
  int nOut
){
  sqlite3_stmt *pStmt = 0;
  int rc;
  if( zOut && nOut>0 ) zOut[0] = 0;
  rc = sqlite3_prepare_v2(db, zSql, -1, &pStmt, 0);
  if( rc!=SQLITE_OK ){
    if( zOut && nOut>0 ){
      sqlite3_snprintf(nOut, zOut, "prepare:%s", sqlite3_errmsg(db));
    }
    return rc;
  }
  rc = sqlite3_step(pStmt);
  if( rc==SQLITE_ROW ){
    const unsigned char *z = sqlite3_column_text(pStmt, 0);
    if( zOut && nOut>0 ){
      sqlite3_snprintf(nOut, zOut, "%s", z ? (const char *)z : "");
    }
    rc = SQLITE_OK;
  }else if( rc==SQLITE_DONE ){
    if( zOut && nOut>0 ){
      sqlite3_snprintf(nOut, zOut, "(no row)");
    }
    rc = SQLITE_DONE;
  }else{
    if( zOut && nOut>0 ){
      sqlite3_snprintf(nOut, zOut, "step:%s", sqlite3_errmsg(db));
    }
  }
  sqlite3_finalize(pStmt);
  return rc;
}

/* Keep out-of-line under GCC/Clang so -O1/-O2 -Werror=format-truncation does
** not assume callers copying into smaller buffers can overflow from zBuf[4096].
*/
#if defined(__GNUC__) || defined(__clang__)
static __attribute__((noinline, unused)) const char *dlQueryScalarText(
  sqlite3 *db,
  const char *zSql
){
#else
static inline const char *dlQueryScalarText(sqlite3 *db, const char *zSql){
#endif
  static char zBuf[4096];
  sqlite3_stmt *pStmt = 0;
  int rc;
  zBuf[0] = 0;
  rc = sqlite3_prepare_v2(db, zSql, -1, &pStmt, 0);
  if( rc!=SQLITE_OK ){
    sqlite3_snprintf((int)sizeof(zBuf), zBuf, "ERROR: %s", sqlite3_errmsg(db));
    return zBuf;
  }
  rc = sqlite3_step(pStmt);
  if( rc==SQLITE_ROW ){
    const unsigned char *z = sqlite3_column_text(pStmt, 0);
    sqlite3_snprintf((int)sizeof(zBuf), zBuf, "%s", z ? (const char *)z : "");
  }else if( rc!=SQLITE_DONE ){
    sqlite3_snprintf((int)sizeof(zBuf), zBuf, "ERROR: %s", sqlite3_errmsg(db));
  }
  sqlite3_finalize(pStmt);
  return zBuf;
}

static inline int dlQueryInt(sqlite3 *db, const char *zSql, int *pOut){
  sqlite3_stmt *pStmt = 0;
  int rc = sqlite3_prepare_v2(db, zSql, -1, &pStmt, 0);
  if( rc!=SQLITE_OK ) return rc;
  rc = sqlite3_step(pStmt);
  if( rc==SQLITE_ROW ){
    if( pOut ) *pOut = sqlite3_column_int(pStmt, 0);
    rc = SQLITE_OK;
  }
  sqlite3_finalize(pStmt);
  return rc;
}

static inline sqlite3_int64 dlQueryInt64(
  sqlite3 *db,
  const char *zSql,
  sqlite3_int64 dflt
){
  sqlite3_stmt *pStmt = 0;
  sqlite3_int64 res = dflt;
  if( sqlite3_prepare_v2(db, zSql, -1, &pStmt, 0)==SQLITE_OK
   && sqlite3_step(pStmt)==SQLITE_ROW ){
    res = sqlite3_column_int64(pStmt, 0);
  }
  sqlite3_finalize(pStmt);
  return res;
}

#endif
