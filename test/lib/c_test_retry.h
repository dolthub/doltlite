#ifndef DOLTLITE_C_TEST_RETRY_H
#define DOLTLITE_C_TEST_RETRY_H

#include "c_test_sql.h"

static inline int dlIsRetryableRc(int rc){
  return rc==SQLITE_BUSY || rc==SQLITE_LOCKED || rc==SQLITE_SCHEMA;
}

static inline int dlIsBusyLockRc(int rc){
  return rc==SQLITE_BUSY || rc==SQLITE_LOCKED || rc==SQLITE_BUSY_SNAPSHOT;
}

static inline int dlIsRetryableMsg(const char *zMsg){
  return zMsg!=0 && (
    strstr(zMsg, "busy")!=0 ||
    strstr(zMsg, "locked")!=0 ||
    strstr(zMsg, "schema has changed")!=0 ||
    strstr(zMsg, "failed to snapshot current branch state")!=0 ||
    strstr(zMsg, "unknown operation")!=0
  );
}

static inline int dlIsCommitConflictMsg(const char *zMsg){
  return zMsg!=0 && strstr(zMsg, "conflict: another connection committed")!=0;
}

static inline int dlTextLooksLikeError(const char *z){
  if( !z ) return 1;
  return strstr(z, "ERR")!=0 || strstr(z, "err")!=0;
}

static inline int dlTextLooksLikeLockBusy(const char *z){
  if( !z ) return 0;
  if( z[0]==0 ) return 1;
  return strstr(z, "locked")!=0 || strstr(z, "busy")!=0
      || strstr(z, "BUSY")!=0 || strstr(z, "ERR")!=0;
}

static inline int dlExecSqlRetry(
  sqlite3 *db,
  const char *zSql,
  int maxAttempts,
  int sleepMs
){
  int attempt;
  for( attempt=0; attempt<maxAttempts; attempt++ ){
    int rc = dlExecSqlQuiet(db, zSql);
    if( rc==SQLITE_OK ) return SQLITE_OK;
    if( !dlIsRetryableRc(rc) ) return rc;
    sqlite3_sleep(sleepMs);
  }
  return SQLITE_BUSY;
}

static inline int dlExecSqlBusyLockRetry(
  sqlite3 *db,
  const char *zSql,
  int maxAttempts,
  int sleepMs
){
  int attempt;
  for( attempt=0; attempt<maxAttempts; attempt++ ){
    int rc = dlExecSqlQuiet(db, zSql);
    if( rc==SQLITE_OK ) return SQLITE_OK;
    if( !dlIsBusyLockRc(rc) ) return rc;
    sqlite3_sleep(sleepMs);
  }
  return SQLITE_BUSY;
}

static inline int dlExecSqlMsgRetry(
  sqlite3 *db,
  const char *zSql,
  int maxAttempts,
  int sleepMs
){
  int attempt;
  for( attempt=0; attempt<maxAttempts; attempt++ ){
    char *zErr = 0;
    int rc = sqlite3_exec(db, zSql, 0, 0, &zErr);
    if( rc==SQLITE_OK ){
      sqlite3_free(zErr);
      return SQLITE_OK;
    }
    if( rc==SQLITE_ERROR
     && dlIsRetryableMsg(zErr ? zErr : sqlite3_errmsg(db)) ){
      sqlite3_free(zErr);
      sqlite3_sleep(sleepMs);
      continue;
    }
    sqlite3_free(zErr);
    if( !dlIsRetryableRc(rc) ) return rc;
    sqlite3_sleep(sleepMs);
  }
  return SQLITE_BUSY;
}

static inline int dlQueryInt64Retry(
  sqlite3 *db,
  const char *zSql,
  sqlite3_int64 *pOut,
  int maxAttempts,
  int sleepMs
){
  int attempt;
  for( attempt=0; attempt<maxAttempts; attempt++ ){
    sqlite3_stmt *pStmt = 0;
    int rc = sqlite3_prepare_v2(db, zSql, -1, &pStmt, 0);
    if( rc!=SQLITE_OK ){
      if( dlIsRetryableRc(rc) ){
        sqlite3_sleep(sleepMs);
        continue;
      }
      return rc;
    }
    rc = sqlite3_step(pStmt);
    if( rc==SQLITE_ROW ){
      if( pOut ) *pOut = sqlite3_column_int64(pStmt, 0);
      sqlite3_finalize(pStmt);
      return SQLITE_OK;
    }
    sqlite3_finalize(pStmt);
    if( !dlIsRetryableRc(rc) ) return rc;
    sqlite3_sleep(sleepMs);
  }
  return SQLITE_BUSY;
}

static inline int dlQueryTextMsgRetry(
  sqlite3 *db,
  const char *zSql,
  char *zOut,
  int nOut,
  int maxAttempts,
  int sleepMs
){
  int attempt;
  if( zOut && nOut>0 ) zOut[0] = 0;
  for( attempt=0; attempt<maxAttempts; attempt++ ){
    sqlite3_stmt *pStmt = 0;
    int rc = sqlite3_prepare_v2(db, zSql, -1, &pStmt, 0);
    if( rc!=SQLITE_OK ){
      if( dlIsRetryableRc(rc) || dlIsRetryableMsg(sqlite3_errmsg(db)) ){
        sqlite3_sleep(sleepMs);
        continue;
      }
      if( zOut && nOut>0 ){
        sqlite3_snprintf(nOut, zOut, "ERROR: %s", sqlite3_errmsg(db));
      }
      return rc;
    }
    rc = sqlite3_step(pStmt);
    if( rc==SQLITE_ROW ){
      const char *zVal = (const char *)sqlite3_column_text(pStmt, 0);
      if( zVal && zOut && nOut>0 ){
        sqlite3_snprintf(nOut, zOut, "%s", zVal);
      }
      sqlite3_finalize(pStmt);
      return SQLITE_OK;
    }
    sqlite3_finalize(pStmt);
    if( rc==SQLITE_DONE ){
      if( zOut && nOut>0 ) zOut[0] = 0;
      return SQLITE_OK;
    }
    if( !dlIsRetryableRc(rc) && !dlIsRetryableMsg(sqlite3_errmsg(db)) ){
      if( zOut && nOut>0 ){
        sqlite3_snprintf(nOut, zOut, "STEP_ERR(%d)", rc);
      }
      return rc;
    }
    sqlite3_sleep(sleepMs);
  }
  if( zOut && nOut>0 ){
    sqlite3_snprintf(nOut, zOut, "BUSY");
  }
  return SQLITE_BUSY;
}

static inline int dlQueryIntMsgRetry(
  sqlite3 *db,
  const char *zSql,
  int *pOut,
  int maxAttempts,
  int sleepMs
){
  char zBuf[128];
  int rc = dlQueryTextMsgRetry(db, zSql, zBuf, (int)sizeof(zBuf),
                               maxAttempts, sleepMs);
  if( rc==SQLITE_OK && pOut ){
    *pOut = atoi(zBuf);
  }
  return rc;
}

#endif
