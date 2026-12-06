#ifndef DOLTLITE_C_TEST_COMMON_H
#define DOLTLITE_C_TEST_COMMON_H

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#ifndef DOLTLITE_NO_TEST_TMPDIR
# include "test_tmpdir.h"
#endif

static int nPass = 0;
static int nFail = 0;

static inline int check(const char *zName, int ok){
  if( ok ){
    nPass++;
  }else{
    nFail++;
    fprintf(stderr, "FAIL: %s\n", zName);
  }
  return ok ? 1 : 0;
}

static inline int dlCheckStrEq(
  const char *zName,
  const char *zGot,
  const char *zWant
){
  if( zGot && zWant && strcmp(zGot, zWant)==0 ){
    nPass++;
    return 1;
  }
  nFail++;
  fprintf(stderr, "FAIL: %s (got '%s', want '%s')\n",
          zName, zGot ? zGot : "(null)", zWant ? zWant : "(null)");
  return 0;
}

static inline int dlTestSummary(void){
  printf("Results: %d passed, %d failed\n", nPass, nFail);
  return nFail > 0 ? 1 : 0;
}

static inline void dlTestRemoveDb(const char *zPath){
  char zBuf[1024];
  const char *zSlash;
  const char *zBack;
  const char *zSep;
  if( !zPath ) return;
  remove(zPath);
  snprintf(zBuf, sizeof(zBuf), "%s-wal", zPath);
  remove(zBuf);
  snprintf(zBuf, sizeof(zBuf), "%s-shm", zPath);
  remove(zBuf);
  snprintf(zBuf, sizeof(zBuf), "%s-journal", zPath);
  remove(zBuf);
  snprintf(zBuf, sizeof(zBuf), "%s-lock", zPath);
  remove(zBuf);
  snprintf(zBuf, sizeof(zBuf), "%s-chunks", zPath);
  remove(zBuf);
  zSlash = strrchr(zPath, '/');
  zBack = strrchr(zPath, '\\');
  zSep = (zBack && (!zSlash || zBack > zSlash)) ? zBack : zSlash;
  if( zSep ){
    snprintf(zBuf, sizeof(zBuf), "%.*s.%s-lock",
             (int)(zSep - zPath + 1), zPath, zSep + 1);
  }else{
    snprintf(zBuf, sizeof(zBuf), ".%s-lock", zPath);
  }
  remove(zBuf);
}

#endif
