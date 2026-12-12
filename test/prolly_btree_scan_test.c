#include <stdio.h>
#include <string.h>
#include <unistd.h>
#include "sqliteInt.h"
#include "vdbeInt.h"
#include "prolly_btree_int.h"
#include "prolly_diff.h"
#include "lib/c_test_sql.h"

static sqlite3_mem_methods gRealMem;
static int gFailNextAlloc = 0;

static void *oomMalloc(int n){
  if( gFailNextAlloc>0 ){
    gFailNextAlloc--;
    if( gFailNextAlloc==0 ) return 0;
  }
  return gRealMem.xMalloc(n);
}

static void *oomRealloc(void *p, int n){
  if( gFailNextAlloc>0 ){
    gFailNextAlloc--;
    if( gFailNextAlloc==0 ) return 0;
  }
  return gRealMem.xRealloc(p, n);
}

static void checkI64(const char *zName, i64 got, i64 want){
  if( got==want ){
    nPass++;
  }else{
    nFail++;
    fprintf(stderr, "FAIL: %s: got %lld, want %lld\n",
            zName, (long long)got, (long long)want);
  }
}

static int explainHasOpcode(sqlite3 *db, const char *zSql, const char *zOp){
  sqlite3_stmt *p = 0;
  char *zExplain = sqlite3_mprintf("EXPLAIN %s", zSql);
  int found = 0;
  if( !zExplain ) return -1;
  if( sqlite3_prepare_v2(db, zExplain, -1, &p, 0)!=SQLITE_OK ){
    sqlite3_free(zExplain);
    return -1;
  }
  sqlite3_free(zExplain);
  while( sqlite3_step(p)==SQLITE_ROW ){
    const unsigned char *z = sqlite3_column_text(p, 1);
    if( z && strcmp((const char*)z, zOp)==0 ) found = 1;
  }
  sqlite3_finalize(p);
  return found;
}

static int queryIsNull(sqlite3 *db, const char *zSql){
  sqlite3_stmt *p = 0;
  int isNull = -1;
  if( sqlite3_prepare_v2(db, zSql, -1, &p, 0)!=SQLITE_OK ) return -1;
  if( sqlite3_step(p)==SQLITE_ROW ){
    isNull = (sqlite3_column_type(p, 0)==SQLITE_NULL) ? 1 : 0;
  }
  sqlite3_finalize(p);
  return isNull;
}

static int queryDouble(sqlite3 *db, const char *zSql, double *pOut){
  sqlite3_stmt *p = 0;
  int rc = sqlite3_prepare_v2(db, zSql, -1, &p, 0);
  if( rc!=SQLITE_OK ) return rc;
  rc = sqlite3_step(p);
  if( rc==SQLITE_ROW ){
    *pOut = sqlite3_column_double(p, 0);
    rc = SQLITE_OK;
  }
  sqlite3_finalize(p);
  return rc;
}

static int stepErrorCode(sqlite3 *db, const char *zSql){
  sqlite3_stmt *p = 0;
  int rc = sqlite3_prepare_v2(db, zSql, -1, &p, 0);
  if( rc!=SQLITE_OK ) return rc;
  while( (rc = sqlite3_step(p))==SQLITE_ROW ){}
  sqlite3_finalize(p);
  return rc;
}

/* -------------------------------------------------------------------------
** 1. OP_SumRange on intkey tables: wide headers (>127 bytes), 2-byte and
**    3-byte varint prior columns, NULLs, all integer widths including 6-byte
**    signed positive/negative integers, empty table, pending edits, REAL/TEXT
**    and int64-overflow fallback.
** ------------------------------------------------------------------------- */
static void testSumIntRangeEdges(void){
  char zDb[256];
  sqlite3 *db = 0;
  char zColSql[4096];
  char zInsSql[4096];
  int pos, i;
  double d = 0.0;

  snprintf(zDb, sizeof(zDb), "%s/prolly_scan_sum_int_%d.db",
           DOLTLITE_TEST_TMPDIR, (int)getpid());
  dlTestRemoveDb(zDb);
  check("sum_int: open", sqlite3_open(zDb, &db)==SQLITE_OK);
  if( !db ) return;

  /* 1a. Wide record header (>= 128 bytes): 135 integer columns. */
  pos = snprintf(zColSql, sizeof(zColSql), "CREATE TABLE tw(id INTEGER PRIMARY KEY");
  for(i=1; i<=135; i++){
    pos += snprintf(zColSql + pos, sizeof(zColSql) - (size_t)pos, ", c%d INT", i);
  }
  snprintf(zColSql + pos, sizeof(zColSql) - (size_t)pos, ");");
  check("sum_int: create wide", dlExecSql(db, zColSql)==SQLITE_OK);

  pos = snprintf(zInsSql, sizeof(zInsSql), "INSERT INTO tw VALUES(1");
  for(i=1; i<=134; i++){
    pos += snprintf(zInsSql + pos, sizeof(zInsSql) - (size_t)pos, ", 0");
  }
  snprintf(zInsSql + pos, sizeof(zInsSql) - (size_t)pos, ", 77);");
  check("sum_int: insert wide 1", dlExecSql(db, zInsSql)==SQLITE_OK);

  pos = snprintf(zInsSql, sizeof(zInsSql), "INSERT INTO tw VALUES(2");
  for(i=1; i<=134; i++){
    pos += snprintf(zInsSql + pos, sizeof(zInsSql) - (size_t)pos, ", 1");
  }
  snprintf(zInsSql + pos, sizeof(zInsSql) - (size_t)pos, ", 23);");
  check("sum_int: insert wide 2", dlExecSql(db, zInsSql)==SQLITE_OK);

  check("sum_int: wide uses SumRange",
        explainHasOpcode(db, "SELECT sum(c135) FROM tw WHERE id BETWEEN 1 AND 2",
                         "SumRange")==1);
  checkI64("sum_int: wide sum",
           dlQueryInt64(db, "SELECT sum(c135) FROM tw WHERE id BETWEEN 1 AND 2", -1),
           100);

  /* 1b. Prior 2-byte varint (100B text) & 3-byte varint (9000B text) fields,
  **     NULLs, 0, 1, 1B, 2B, 3B, 4B, 6B (+ and -), 8B integers.
  **     Include a non-NULL trailing column so SQLite emits serial type 0 for
  **     NULL v instead of truncating the record header. */
  check("sum_int: create tvar",
        dlExecSql(db,
          "CREATE TABLE tvar(id INTEGER PRIMARY KEY, s1 TEXT, s2 TEXT, v INTEGER, tail INTEGER);"
          "CREATE TABLE tempty(id INTEGER PRIMARY KEY, v INTEGER);")==SQLITE_OK);
  {
    sqlite3_stmt *pIns = 0;
    char aMed[101];
    char aBig[9001];
    static const struct { int isNull; i64 val; } aRows[] = {
      { 1, 0 },
      { 0, 0 },
      { 0, 1 },
      { 0, -42 },
      { 0, 1000 },
      { 0, 100000 },
      { 0, 1000000000LL },
      { 0, 5000000000LL },        /* 6-byte positive (st==5) */
      { 0, -4000000000LL },       /* 6-byte negative (st==5) */
      { 0, 100000000000000LL },   /* 8-byte (st==6) */
    };
    i64 wantSum = 0;
    int nRows = (int)(sizeof(aRows)/sizeof(aRows[0]));
    memset(aMed, 'm', 100); aMed[100] = '\0';
    memset(aBig, 'b', 9000); aBig[9000] = '\0';

    check("sum_int: prepare tvar insert",
          sqlite3_prepare_v2(db, "INSERT INTO tvar VALUES(?, ?, ?, ?, 1)",
                             -1, &pIns, 0)==SQLITE_OK);
    for(i=0; i<nRows; i++){
      sqlite3_reset(pIns);
      sqlite3_bind_int(pIns, 1, i + 1);
      sqlite3_bind_text(pIns, 2, aMed, 100, SQLITE_STATIC);
      sqlite3_bind_text(pIns, 3, aBig, 9000, SQLITE_STATIC);
      if( aRows[i].isNull ){
        sqlite3_bind_null(pIns, 4);
      }else{
        sqlite3_bind_int64(pIns, 4, aRows[i].val);
        wantSum += aRows[i].val;
      }
      check("sum_int: insert tvar row", sqlite3_step(pIns)==SQLITE_DONE);
    }
    sqlite3_finalize(pIns);

    check("sum_int: tvar uses SumRange",
          explainHasOpcode(db, "SELECT sum(v) FROM tvar WHERE id BETWEEN 1 AND 10",
                           "SumRange")==1);
    checkI64("sum_int: tvar sum",
             dlQueryInt64(db, "SELECT sum(v) FROM tvar WHERE id BETWEEN 1 AND 10", -1),
             wantSum);
    checkI64("sum_int: rowid sum",
             dlQueryInt64(db, "SELECT sum(id) FROM tvar WHERE id BETWEEN 1 AND 10", -1),
             55);
    check("sum_int: all-NULL range returns NULL",
          queryIsNull(db, "SELECT sum(v) FROM tvar WHERE id BETWEEN 1 AND 1")==1);
    check("sum_int: total on all-NULL range returns 0.0",
          queryDouble(db, "SELECT total(v) FROM tvar WHERE id BETWEEN 1 AND 1", &d)==SQLITE_OK
          && d==0.0);
    check("sum_int: empty table returns NULL",
          queryIsNull(db, "SELECT sum(v) FROM tempty WHERE id BETWEEN 1 AND 10")==1);
    check("sum_int: inverted bounds returns NULL",
          queryIsNull(db, "SELECT sum(v) FROM tvar WHERE id BETWEEN 10 AND 5")==1);

    /* Pending uncommitted edit triggers SQLITE_NOTFOUND fallback to VDBE. */
    check("sum_int: pending begin", dlExecSql(db, "BEGIN; INSERT INTO tvar VALUES(11, 'x', 'y', 50, 1);")==SQLITE_OK);
    checkI64("sum_int: pending sum",
             dlQueryInt64(db, "SELECT sum(v) FROM tvar WHERE id BETWEEN 1 AND 11", -1),
             wantSum + 50);
    check("sum_int: pending rollback", dlExecSql(db, "ROLLBACK;")==SQLITE_OK);

    /* REAL and int64-overflow fallback paths. */
    check("sum_int: create tmix",
          dlExecSql(db,
            "CREATE TABLE tmix(id INTEGER PRIMARY KEY, v);"
            "INSERT INTO tmix VALUES(1, 1.5), (2, '2.5'), (3, 9223372036854775807), (4, 10);")==SQLITE_OK);
    check("sum_int: real+text fallback",
          queryDouble(db, "SELECT sum(v) FROM tmix WHERE id BETWEEN 1 AND 2", &d)==SQLITE_OK
          && d==4.0);
    check("sum_int: int64 overflow fallback",
          stepErrorCode(db, "SELECT sum(v) FROM tmix WHERE id BETWEEN 3 AND 4")==SQLITE_ERROR);
    check("sum_int: total overflow to float",
          queryDouble(db, "SELECT total(v) FROM tmix WHERE id BETWEEN 3 AND 4", &d)==SQLITE_OK
          && d > 9.0e18);
  }

  sqlite3_close(db);
  dlTestRemoveDb(zDb);
}

/* -------------------------------------------------------------------------
** 2. OP_SumRange on non-intkey (covering index) ranges: multi-leaf, exclusive
**    bounds, empty/inverted blob range, seek past end (res<0), unsupported
**    collation (RTRIM), and NOCASE with embedded NUL bound.
** ------------------------------------------------------------------------- */
static void testSumBlobRangeEdges(void){
  char zDb[256];
  sqlite3 *db = 0;
  int i;

  snprintf(zDb, sizeof(zDb), "%s/prolly_scan_sum_blob_%d.db",
           DOLTLITE_TEST_TMPDIR, (int)getpid());
  dlTestRemoveDb(zDb);
  check("sum_blob: open", sqlite3_open(zDb, &db)==SQLITE_OK);
  if( !db ) return;

  check("sum_blob: schema",
        dlExecSql(db,
          "CREATE TABLE tb(id INTEGER PRIMARY KEY, k INTEGER, v INTEGER);"
          "CREATE INDEX idx_tb_kv ON tb(k, v);"
          "CREATE TABLE tr(id INTEGER PRIMARY KEY, k TEXT COLLATE RTRIM, v INTEGER);"
          "CREATE INDEX idx_tr_kv ON tr(k, v);"
          "CREATE TABLE tn(id INTEGER PRIMARY KEY, k TEXT COLLATE NOCASE, v INTEGER);"
          "CREATE INDEX idx_tn_kv ON tn(k, v);")==SQLITE_OK);

  check("sum_blob: begin seed", dlExecSql(db, "BEGIN;")==SQLITE_OK);
  {
    sqlite3_stmt *pIns = 0;
    check("sum_blob: prepare",
          sqlite3_prepare_v2(db, "INSERT INTO tb VALUES(?, ?, ?)", -1, &pIns, 0)==SQLITE_OK);
    for(i=1; i<=300; i++){
      sqlite3_reset(pIns);
      sqlite3_bind_int(pIns, 1, i);
      sqlite3_bind_int(pIns, 2, i * 2); /* even keys 2..600 */
      if( i==5 ) sqlite3_bind_null(pIns, 3);
      else if( i==10 ) sqlite3_bind_int64(pIns, 3, 5000000000LL);
      else sqlite3_bind_int(pIns, 3, i);
      check("sum_blob: insert", sqlite3_step(pIns)==SQLITE_DONE);
    }
    sqlite3_finalize(pIns);
  }
  check("sum_blob: seed rtrim+nocase",
        dlExecSql(db,
          "INSERT INTO tr VALUES(1,'a ',10),(2,'b',20),(3,'c',30);"
          "INSERT INTO tn VALUES(1,'Alpha',10),(2,'beta',20),(3,'gamma',30);"
          "COMMIT;")==SQLITE_OK);

  check("sum_blob: uses SumRange",
        explainHasOpcode(db, "SELECT sum(v) FROM tb WHERE k BETWEEN 2 AND 20",
                         "SumRange")==1);
  /* Keys 2,4,6,8,10(NULL),12,14,16,18,20 -> values 1+2+3+4+6+7+8+9+5000000000 */
  checkI64("sum_blob: inclusive range",
           dlQueryInt64(db, "SELECT sum(v) FROM tb WHERE k BETWEEN 2 AND 20", -1),
           5000000040LL);
  checkI64("sum_blob: exclusive bounds",
           dlQueryInt64(db, "SELECT sum(v) FROM tb WHERE k > 2 AND k < 10", -1),
           9); /* k=4,6,8 -> v=2+3+4 */
  /* Empty blob range where pStartKey >= pStopKey. */
  check("sum_blob: inverted bounds",
        queryIsNull(db, "SELECT sum(v) FROM tb WHERE k > 100 AND k < 100")==1);
  check("sum_blob: reversed BETWEEN",
        queryIsNull(db, "SELECT sum(v) FROM tb WHERE k BETWEEN 200 AND 100")==1);
  /* Seek past last key in tree (triggers res<0 -> prollyCursorNext in sumTreeBlobRange). */
  check("sum_blob: seek past end",
        queryIsNull(db, "SELECT sum(v) FROM tb WHERE k >= 1000 AND k <= 2000")==1);
  /* Seek between even keys (k >= 3 AND k <= 9 -> keys 4, 6, 8). */
  checkI64("sum_blob: seek between keys",
           dlQueryInt64(db, "SELECT sum(v) FROM tb WHERE k >= 3 AND k <= 9", -1),
           9);
  /* Unsupported collation RTRIM -> fallback returns exact sum. */
  checkI64("sum_blob: RTRIM fallback",
           dlQueryInt64(db, "SELECT sum(v) FROM tr WHERE k BETWEEN 'a' AND 'c'", -1),
           60);
  /* NOCASE with embedded NUL in bound -> fallback returns exact sum. */
  checkI64("sum_blob: NOCASE NUL lower",
           dlQueryInt64(db, "SELECT sum(v) FROM tn WHERE k BETWEEN ('a' || char(0)) AND 'z'", -1),
           60);
  checkI64("sum_blob: NOCASE NUL upper",
           dlQueryInt64(db, "SELECT sum(v) FROM tn WHERE k BETWEEN 'a' AND ('z' || char(0))", -1),
           60);

  sqlite3_close(db);
  dlTestRemoveDb(zDb);
}

/* -------------------------------------------------------------------------
** 3. OP_CountLike: empty table, wide record header (>=128B), prior 2-byte and
**    3-byte varint fields, NULLs, 3-byte varint target text (9000B), non-text
**    value in target column (fallback), case-sensitive/insensitive, 1-char &
**    empty literal, short & long strings.
** ------------------------------------------------------------------------- */
static void testCountLikeEdges(void){
  char zDb[256];
  sqlite3 *db = 0;
  char zColSql[4096];
  char zInsSql[4096];
  int pos, i;

  snprintf(zDb, sizeof(zDb), "%s/prolly_scan_count_like_%d.db",
           DOLTLITE_TEST_TMPDIR, (int)getpid());
  dlTestRemoveDb(zDb);
  check("like: open", sqlite3_open(zDb, &db)==SQLITE_OK);
  if( !db ) return;

  /* 3a. Empty table. */
  check("like: create empty",
        dlExecSql(db, "CREATE TABLE te(id INTEGER PRIMARY KEY, s TEXT);")==SQLITE_OK);
  check("like: empty uses CountLike",
        explainHasOpcode(db, "SELECT count(*) FROM te WHERE s LIKE '%abc%'",
                         "CountLike")==1);
  checkI64("like: empty count",
           dlQueryInt64(db, "SELECT count(*) FROM te WHERE s LIKE '%abc%'", -1), 0);

  /* 3b. Wide record header (>= 128 bytes): 135 columns. */
  pos = snprintf(zColSql, sizeof(zColSql), "CREATE TABLE tw(id INTEGER PRIMARY KEY");
  for(i=1; i<=134; i++){
    pos += snprintf(zColSql + pos, sizeof(zColSql) - (size_t)pos, ", c%d INT", i);
  }
  snprintf(zColSql + pos, sizeof(zColSql) - (size_t)pos, ", s TEXT);");
  check("like: create wide", dlExecSql(db, zColSql)==SQLITE_OK);

  pos = snprintf(zInsSql, sizeof(zInsSql), "INSERT INTO tw VALUES(1");
  for(i=1; i<=134; i++){
    pos += snprintf(zInsSql + pos, sizeof(zInsSql) - (size_t)pos, ", 0");
  }
  snprintf(zInsSql + pos, sizeof(zInsSql) - (size_t)pos, ", 'wide_needle_row');");
  check("like: insert wide", dlExecSql(db, zInsSql)==SQLITE_OK);
  check("like: wide uses CountLike",
        explainHasOpcode(db, "SELECT count(*) FROM tw WHERE s LIKE '%needle%'",
                         "CountLike")==1);
  checkI64("like: wide count",
           dlQueryInt64(db, "SELECT count(*) FROM tw WHERE s LIKE '%needle%'", -1), 1);

  /* 3c. Prior 2-byte varint & 3-byte varint fields, NULL target, 9000-byte
  **     (3-byte varint) target text, case-sensitive, 1-char, empty literal,
  **     and non-text target value (fallback).
  **     Trailing non-NULL column ensures NULL s writes serial type 0. */
  check("like: create tl",
        dlExecSql(db, "CREATE TABLE tl(id INTEGER PRIMARY KEY, p1 TEXT, p2 TEXT, s, tail INTEGER);")==SQLITE_OK);
  {
    sqlite3_stmt *pIns = 0;
    char aMed[101];
    char aBig[9001];
    char aLongTarget[9010];
    memset(aMed, 'm', 100); aMed[100] = '\0';
    memset(aBig, 'p', 9000); aBig[9000] = '\0';
    memset(aLongTarget, 'x', 9000);
    memcpy(aLongTarget + 8990, "NEEDLE_END", 10);
    aLongTarget[9000] = '\0';

    check("like: prepare tl",
          sqlite3_prepare_v2(db, "INSERT INTO tl VALUES(?, ?, ?, ?, 1)", -1, &pIns, 0)==SQLITE_OK);

    /* Row 1: NULL target */
    sqlite3_bind_int(pIns, 1, 1);
    sqlite3_bind_text(pIns, 2, aMed, 100, SQLITE_STATIC);
    sqlite3_bind_text(pIns, 3, aBig, 9000, SQLITE_STATIC);
    sqlite3_bind_null(pIns, 4);
    check("like: ins 1", sqlite3_step(pIns)==SQLITE_DONE);

    /* Row 2: 9000-byte target text (3-byte varint serial type) */
    sqlite3_reset(pIns);
    sqlite3_bind_int(pIns, 1, 2);
    sqlite3_bind_text(pIns, 2, aMed, 100, SQLITE_STATIC);
    sqlite3_bind_text(pIns, 3, aBig, 9000, SQLITE_STATIC);
    sqlite3_bind_text(pIns, 4, aLongTarget, 9000, SQLITE_STATIC);
    check("like: ins 2", sqlite3_step(pIns)==SQLITE_DONE);

    /* Row 3: short matching lowercase */
    sqlite3_reset(pIns);
    sqlite3_bind_int(pIns, 1, 3);
    sqlite3_bind_text(pIns, 2, aMed, 100, SQLITE_STATIC);
    sqlite3_bind_text(pIns, 3, aBig, 9000, SQLITE_STATIC);
    sqlite3_bind_text(pIns, 4, "hello needle world", -1, SQLITE_STATIC);
    check("like: ins 3", sqlite3_step(pIns)==SQLITE_DONE);

    /* Row 4: non-matching string with embedded NUL */
    sqlite3_reset(pIns);
    sqlite3_bind_int(pIns, 1, 4);
    sqlite3_bind_text(pIns, 2, aMed, 100, SQLITE_STATIC);
    sqlite3_bind_text(pIns, 3, aBig, 9000, SQLITE_STATIC);
    sqlite3_bind_text(pIns, 4, "before\0needle", 13, SQLITE_STATIC);
    check("like: ins 4", sqlite3_step(pIns)==SQLITE_DONE);

    sqlite3_finalize(pIns);

    check("like: tl uses CountLike",
          explainHasOpcode(db, "SELECT count(*) FROM tl WHERE s LIKE '%needle%'",
                           "CountLike")==1);
    checkI64("like: nocase count",
             dlQueryInt64(db, "SELECT count(*) FROM tl WHERE s LIKE '%needle%'", -1), 2);
    checkI64("like: 1-char literal",
             dlQueryInt64(db, "SELECT count(*) FROM tl WHERE s LIKE '%w%'", -1), 1);
    checkI64("like: empty literal %%",
             dlQueryInt64(db, "SELECT count(*) FROM tl WHERE s LIKE '%%'", -1), 3);

    check("like: case_sensitive ON",
          dlExecSql(db, "PRAGMA case_sensitive_like = ON;")==SQLITE_OK);
    checkI64("like: case sensitive count",
             dlQueryInt64(db, "SELECT count(*) FROM tl WHERE s LIKE '%NEEDLE%'", -1), 1);
    check("like: case_sensitive OFF",
          dlExecSql(db, "PRAGMA case_sensitive_like = OFF;")==SQLITE_OK);

    /* Row 5: integer value in s column -> scanDecodeTextField returns SQLITE_NOTFOUND
    ** and VDBE falls back cleanly to standard LIKE evaluation. */
    check("like: ins non-text",
          dlExecSql(db, "INSERT INTO tl VALUES(5, 'a', 'b', 987654, 1);")==SQLITE_OK);
    checkI64("like: non-text fallback count",
             dlQueryInt64(db, "SELECT count(*) FROM tl WHERE s LIKE '%876%'", -1), 1);
  }

  sqlite3_close(db);
  dlTestRemoveDb(zDb);
}

/* -------------------------------------------------------------------------
** 4. Interrupt and progress-handler checks inside scanCheckInterrupt()
**    during multi-leaf OP_SumRange and OP_CountLike scans.
** ------------------------------------------------------------------------- */
typedef struct ProgCtx ProgCtx;
struct ProgCtx {
  sqlite3 *db;
  int nCalls;
  int mode; /* 0 = return 1 immediately; 1 = call sqlite3_interrupt and return 0 */
};

static int scanProgressCb(void *pArg){
  ProgCtx *p = (ProgCtx*)pArg;
  p->nCalls++;
  if( p->mode==0 ){
    return 1;
  }
  sqlite3_interrupt(p->db);
  return 0;
}

static void testScanInterruptAndProgress(void){
  char zDb[256];
  sqlite3 *db = 0;
  ProgCtx ctx;
  int i;

  snprintf(zDb, sizeof(zDb), "%s/prolly_scan_interrupt_%d.db",
           DOLTLITE_TEST_TMPDIR, (int)getpid());
  dlTestRemoveDb(zDb);
  check("intr: open", sqlite3_open(zDb, &db)==SQLITE_OK);
  if( !db ) return;

  check("intr: schema",
        dlExecSql(db,
          "CREATE TABLE ti(id INTEGER PRIMARY KEY, k INTEGER, v INTEGER, s TEXT);"
          "CREATE INDEX idx_ti_kv ON ti(k, v);")==SQLITE_OK);
  check("intr: begin", dlExecSql(db, "BEGIN;")==SQLITE_OK);
  {
    sqlite3_stmt *pIns = 0;
    char aPad[256];
    memset(aPad, 'z', 220);
    aPad[220] = '\0';
    check("intr: prepare",
          sqlite3_prepare_v2(db, "INSERT INTO ti VALUES(?, ?, ?, ?)", -1, &pIns, 0)==SQLITE_OK);
    for(i=1; i<=600; i++){
      sqlite3_reset(pIns);
      sqlite3_bind_int(pIns, 1, i);
      sqlite3_bind_int(pIns, 2, i);
      sqlite3_bind_int(pIns, 3, i);
      sqlite3_bind_text(pIns, 4, aPad, 220, SQLITE_STATIC);
      check("intr: insert", sqlite3_step(pIns)==SQLITE_DONE);
    }
    sqlite3_finalize(pIns);
  }
  check("intr: commit", dlExecSql(db, "COMMIT;")==SQLITE_OK);

  /* Mode 0: progress handler returns non-zero -> SQLITE_INTERRUPT. */
  memset(&ctx, 0, sizeof(ctx));
  ctx.db = db;
  ctx.mode = 0;
  sqlite3_progress_handler(db, 1000000, scanProgressCb, &ctx);
  check("intr: progress aborts int SumRange",
        stepErrorCode(db, "SELECT sum(v) FROM ti WHERE id BETWEEN 1 AND 600")==SQLITE_INTERRUPT);
  check("intr: progress aborts blob SumRange",
        stepErrorCode(db, "SELECT sum(v) FROM ti WHERE k BETWEEN 1 AND 600")==SQLITE_INTERRUPT);
  check("intr: progress aborts CountLike",
        stepErrorCode(db, "SELECT count(*) FROM ti WHERE s LIKE '%needle%'")==SQLITE_INTERRUPT);
  check("intr: progress callback invoked", ctx.nCalls>=3);

  /* Mode 1: progress handler calls sqlite3_interrupt(db) and returns 0,
  ** so the NEXT leaf's scanCheckInterrupt sees isInterrupted!=0. */
  memset(&ctx, 0, sizeof(ctx));
  ctx.db = db;
  ctx.mode = 1;
  sqlite3_progress_handler(db, 1000000, scanProgressCb, &ctx);
  check("intr: isInterrupted aborts int SumRange",
        stepErrorCode(db, "SELECT sum(v) FROM ti WHERE id BETWEEN 1 AND 600")==SQLITE_INTERRUPT);
  check("intr: isInterrupted aborts blob SumRange",
        stepErrorCode(db, "SELECT sum(v) FROM ti WHERE k BETWEEN 1 AND 600")==SQLITE_INTERRUPT);
  check("intr: isInterrupted aborts CountLike",
        stepErrorCode(db, "SELECT count(*) FROM ti WHERE s LIKE '%needle%'")==SQLITE_INTERRUPT);

  sqlite3_progress_handler(db, 0, 0, 0);
  sqlite3_close(db);
  dlTestRemoveDb(zDb);
}

/* -------------------------------------------------------------------------
** 5. Zero-tail (sparse) leaves: verify OP_SumRange and OP_CountLike produce
**    exact results on tables containing large zeroblob columns.
** ------------------------------------------------------------------------- */
static void testScanSparseLeafFallback(void){
  char zDb[256];
  sqlite3 *db = 0;

  snprintf(zDb, sizeof(zDb), "%s/prolly_scan_sparse_%d.db",
           DOLTLITE_TEST_TMPDIR, (int)getpid());
  dlTestRemoveDb(zDb);
  check("sparse: open", sqlite3_open(zDb, &db)==SQLITE_OK);
  if( !db ) return;

  check("sparse: create+seed",
        dlExecSql(db,
          "CREATE TABLE ts(id INTEGER PRIMARY KEY, k INTEGER, v INTEGER, s TEXT, pad BLOB);"
          "CREATE INDEX idx_ts_kv ON ts(k, v);"
          "INSERT INTO ts VALUES(1, 10, 100, 'alpha needle', zeroblob(32768));"
          "INSERT INTO ts VALUES(2, 20, 200, 'beta other', zeroblob(32768));"
          "INSERT INTO ts VALUES(3, 30, 300, 'gamma needle', zeroblob(32768));")==SQLITE_OK);

  checkI64("sparse: prime int leaf",
           dlQueryInt64(db, "SELECT id FROM ts WHERE id = 1", -1), 1);

  check("sparse: int SumRange uses opcode",
        explainHasOpcode(db, "SELECT sum(v) FROM ts WHERE id BETWEEN 1 AND 3",
                         "SumRange")==1);
  checkI64("sparse: int SumRange result",
           dlQueryInt64(db, "SELECT sum(v) FROM ts WHERE id BETWEEN 1 AND 3", -1), 600);

  check("sparse: blob SumRange uses opcode",
        explainHasOpcode(db, "SELECT sum(v) FROM ts WHERE k BETWEEN 10 AND 30",
                         "SumRange")==1);
  checkI64("sparse: blob SumRange result",
           dlQueryInt64(db, "SELECT sum(v) FROM ts WHERE k BETWEEN 10 AND 30", -1), 600);

  check("sparse: CountLike uses opcode",
        explainHasOpcode(db, "SELECT count(*) FROM ts WHERE s LIKE '%needle%'",
                         "CountLike")==1);
  checkI64("sparse: CountLike result",
           dlQueryInt64(db, "SELECT count(*) FROM ts WHERE s LIKE '%needle%'", -1), 2);

  sqlite3_close(db);
  dlTestRemoveDb(zDb);
}

/* -------------------------------------------------------------------------
** 6. CountRange SMALLEST_INT64, RangeRank on empty index, RowCountEst edges
**    (empty+pending, cached level-0 root, cold-cache miss), and
**    sortKeyFromUnpackedRecordBuffer SQLITE_NOTFOUND serialization fallback.
** ------------------------------------------------------------------------- */
static void testCountRangeRankAndRowCountEst(void){
  char zDb[256];
  sqlite3 *db = 0;
  Btree *pBt;
  Table *pTab;
  Index *pIdx;
  KeyInfo *pKeyInfo = 0;
  Parse sParse;
  BtCursor *pCur = 0;
  i64 less = -1, lessEq = -1, total = -1, pending = -1;
  i64 est = -1;

  snprintf(zDb, sizeof(zDb), "%s/prolly_scan_count_est_%d.db",
           DOLTLITE_TEST_TMPDIR, (int)getpid());
  dlTestRemoveDb(zDb);
  check("est: open", sqlite3_open(zDb, &db)==SQLITE_OK);
  if( !db ) return;

  check("est: schema",
        dlExecSql(db,
          "CREATE TABLE t1(id INTEGER PRIMARY KEY, k INTEGER);"
          "CREATE INDEX idx_t1_k ON t1(k);"
          "INSERT INTO t1 VALUES(-100, 1), (1, 2), (5, 3), (10, 4), (20, 5);"
          "CREATE TABLE tempty(id INTEGER PRIMARY KEY, k INTEGER);"
          "CREATE INDEX idx_te_k ON tempty(k);")==SQLITE_OK);

  /* SQL two-sided CountRange and <= 10 count. */
  checkI64("est: <= 10 count",
           dlQueryInt64(db, "SELECT count(*) FROM t1 WHERE id <= 10", -1),
           4);
  check("est: BETWEEN uses CountRange",
        explainHasOpcode(db, "SELECT count(*) FROM t1 WHERE id BETWEEN -100 AND 10",
                         "CountRange")==1);
  checkI64("est: BETWEEN count",
           dlQueryInt64(db, "SELECT count(*) FROM t1 WHERE id BETWEEN -100 AND 10", -1),
           4);

  /* Reopen with cold cache to test RowCountEst cache-miss (10000), cached
  ** level-0 root, empty+pending, RangeRank on empty index, and
  ** sortKeyFromUnpackedRecordBuffer fallback. */
  sqlite3_close(db);
  check("est: reopen", sqlite3_open(zDb, &db)==SQLITE_OK);
  if( !db ) return;

  /* Force schema load without touching t1 data. */
  checkI64("est: load schema",
           dlQueryInt64(db, "SELECT count(*) FROM sqlite_master", -1) >= 2, 1);

  sqlite3_mutex_enter(db->mutex);
  sqlite3BtreeEnterAll(db);
  pBt = db->aDb[0].pBt;
  pCur = (BtCursor*)sqlite3_malloc(sqlite3BtreeCursorSize());
  check("est: alloc cursor", pCur!=0);
  if( pCur ){
    /* 6a. Empty index sqlite3BtreeProllyRangeRank. */
    pIdx = sqlite3FindIndex(db, "idx_te_k", "main");
    check("est: find idx_te_k", pIdx!=0);
    if( pIdx ){
      check("est: begin read", sqlite3BtreeBeginTrans(pBt, 0, 0)==SQLITE_OK);
      check("est: RangeRank empty index",
            sqlite3BtreeProllyRangeRank(pBt, pIdx->tnum, 5,
                                        &less, &lessEq, &total, &pending)==SQLITE_OK);
      checkI64("est: empty less", less, 0);
      checkI64("est: empty lessEq", lessEq, 0);
      checkI64("est: empty total", total, 0);
      checkI64("est: empty pending", pending, 0);
      sqlite3BtreeCommit(pBt);
    }

    /* 6b. RowCountEst on cold-cache unpositioned cursor (returns 10000). */
    pTab = sqlite3FindTable(db, "t1", "main");
    check("est: find t1", pTab!=0);
    if( pTab ){
      memset(pCur, 0, (size_t)sqlite3BtreeCursorSize());
      check("est: begin read 2", sqlite3BtreeBeginTrans(pBt, 0, 0)==SQLITE_OK);
      check("est: open t1 cursor",
            sqlite3BtreeCursor(pBt, pTab->tnum, 0, 0, pCur)==SQLITE_OK);
      est = sqlite3BtreeRowCountEst(pCur);
      checkI64("est: uncached root returns 10000", est, 10000);
      /* Now load t1 root into cache via Count, leaving cursor unpositioned. */
      {
        i64 cnt = 0;
        check("est: count loads root", sqlite3BtreeCount(db, pCur, &cnt)==SQLITE_OK);
        checkI64("est: t1 count", cnt, 5);
        /* Direct SMALLEST_INT64 lower bound in countTreeIntRange. */
        check("est: CountRange SMALLEST_INT64",
              sqlite3BtreeCountRange(db, pCur, SMALLEST_INT64, 10, &cnt)==SQLITE_OK);
        checkI64("est: CountRange SMALLEST_INT64 value", cnt, 4);
      }
      /* Root is now cached and level==0 -> RowCountEst returns rootItems (5). */
      est = sqlite3BtreeRowCountEst(pCur);
      checkI64("est: cached level-0 root returns 5", est, 5);
      sqlite3BtreeCloseCursor(pCur);
      sqlite3BtreeCommit(pBt);
    }

    /* 6c. sortKeyFromUnpackedRecordBuffer fallback when Mem has flags==0. */
    pIdx = sqlite3FindIndex(db, "idx_t1_k", "main");
    if( pIdx ){
      u8 *pSkBuf = 0;
      int nSkAlloc = 0, nSkOut = 0;
      UnpackedRecord rec;
      Mem aMem[2];
      memset(&sParse, 0, sizeof(sParse));
      sParse.db = db;
      pKeyInfo = sqlite3KeyInfoOfIndex(&sParse, pIdx);
      check("est: keyInfo", pKeyInfo!=0);
      if( pKeyInfo ){
        memset(pCur, 0, (size_t)sqlite3BtreeCursorSize());
        check("est: begin read 3", sqlite3BtreeBeginTrans(pBt, 0, 0)==SQLITE_OK);
        check("est: open idx cursor",
              sqlite3BtreeCursor(pBt, pIdx->tnum, 0, pKeyInfo, pCur)==SQLITE_OK);
        memset(&rec, 0, sizeof(rec));
        memset(aMem, 0, sizeof(aMem));
        aMem[0].flags = 0; /* triggers sortKeyMemSerialType -> SQLITE_NOTFOUND */
        aMem[0].db = db;
        rec.pKeyInfo = pKeyInfo;
        rec.aMem = aMem;
        rec.nField = 1;
        check("est: sortKeyFromUnpackedRecordBuffer fallback ok",
              sortKeyFromUnpackedRecordBuffer(pCur, &rec, 1, &pSkBuf,
                                              &nSkAlloc, &nSkOut, 0, 0)==SQLITE_OK);
        check("est: fallback produced non-empty key", nSkOut>0);
        sqlite3_free(pSkBuf);
        sqlite3BtreeCloseCursor(pCur);
        sqlite3BtreeCommit(pBt);
        sqlite3KeyInfoUnref(pKeyInfo);
      }
    }
    sqlite3_free(pCur);
  }
  sqlite3BtreeLeaveAll(db);
  sqlite3_mutex_leave(db->mutex);

  /* 6d. RowCountEst on empty root + uncommitted pending inserts. */
  check("est: empty pending begin",
        dlExecSql(db, "BEGIN; INSERT INTO tempty VALUES(1,10),(2,20),(3,30);")==SQLITE_OK);
  sqlite3_mutex_enter(db->mutex);
  sqlite3BtreeEnterAll(db);
  pTab = sqlite3FindTable(db, "tempty", "main");
  pCur = (BtCursor*)sqlite3_malloc(sqlite3BtreeCursorSize());
  if( pTab && pCur ){
    memset(pCur, 0, (size_t)sqlite3BtreeCursorSize());
    check("est: open tempty cursor",
          sqlite3BtreeCursor(pBt, pTab->tnum, 0, 0, pCur)==SQLITE_OK);
    est = sqlite3BtreeRowCountEst(pCur);
    checkI64("est: empty root + 3 pending returns 3", est, 3);
    sqlite3BtreeCloseCursor(pCur);
  }
  sqlite3_free(pCur);
  sqlite3BtreeLeaveAll(db);
  sqlite3_mutex_leave(db->mutex);
  check("est: empty pending rollback", dlExecSql(db, "ROLLBACK;")==SQLITE_OK);

  sqlite3_close(db);
  dlTestRemoveDb(zDb);
}

/* -------------------------------------------------------------------------
** 7. CURSOR_FAULT && bCatalogGone, bHasDeferredVerify, missing TableEntry,
**    and direct inverted-bounds calls across both prolly_btree_scan.c and
**    prolly_btree_cursor_count.c.
** ------------------------------------------------------------------------- */
static void testFaultDeferredVerifyAndMissingTable(void){
  char zDb[256];
  sqlite3 *db = 0;
  Btree *pBt;
  Table *pTab;
  Index *pIdx;
  KeyInfo *pKeyInfo = 0;
  Parse sParse;
  BtCursor *pIntCur = 0;
  BtCursor *pIdxCur = 0;
  i64 cnt = 0, sum = 0, nNonNull = 0, nMatch = 0, nTested = 0;
  UnpackedRecord rLo, rHi;
  Mem mLo, mHi;

  snprintf(zDb, sizeof(zDb), "%s/prolly_scan_fault_%d.db",
           DOLTLITE_TEST_TMPDIR, (int)getpid());
  dlTestRemoveDb(zDb);
  check("fault: open", sqlite3_open(zDb, &db)==SQLITE_OK);
  if( !db ) return;

  check("fault: schema+seed",
        dlExecSql(db,
          "CREATE TABLE tf(id INTEGER PRIMARY KEY, k INTEGER, v INTEGER, s TEXT);"
          "CREATE INDEX idx_tf_kv ON tf(k, v);"
          "INSERT INTO tf VALUES(1, 10, 100, 'alpha needle');"
          "INSERT INTO tf VALUES(2, 20, 200, 'beta needle');"
          "INSERT INTO tf VALUES(3, 30, 300, 'gamma other');")==SQLITE_OK);

  /* 7a. Trigger bHasDeferredVerify via uncommitted DELETE on indexed table. */
  check("fault: begin+delete",
        dlExecSql(db, "BEGIN; DELETE FROM tf WHERE id = 1;")==SQLITE_OK);

  sqlite3_mutex_enter(db->mutex);
  sqlite3BtreeEnterAll(db);
  pBt = db->aDb[0].pBt;
  pTab = sqlite3FindTable(db, "tf", "main");
  pIdx = sqlite3FindIndex(db, "idx_tf_kv", "main");
  memset(&sParse, 0, sizeof(sParse));
  sParse.db = db;
  pKeyInfo = pIdx ? sqlite3KeyInfoOfIndex(&sParse, pIdx) : 0;
  pIntCur = (BtCursor*)sqlite3_malloc(sqlite3BtreeCursorSize());
  pIdxCur = (BtCursor*)sqlite3_malloc(sqlite3BtreeCursorSize());
  check("fault: setup", pBt!=0 && pTab!=0 && pIdx!=0 && pKeyInfo!=0 && pIntCur!=0 && pIdxCur!=0);

  if( pBt && pTab && pIdx && pKeyInfo && pIntCur && pIdxCur ){
    memset(pIntCur, 0, (size_t)sqlite3BtreeCursorSize());
    memset(pIdxCur, 0, (size_t)sqlite3BtreeCursorSize());
    check("fault: open int cur", sqlite3BtreeCursor(pBt, pTab->tnum, 0, 0, pIntCur)==SQLITE_OK);
    check("fault: open idx cur", sqlite3BtreeCursor(pBt, pIdx->tnum, 0, pKeyInfo, pIdxCur)==SQLITE_OK);

    memset(&rLo, 0, sizeof(rLo));
    memset(&rHi, 0, sizeof(rHi));
    memset(&mLo, 0, sizeof(mLo));
    memset(&mHi, 0, sizeof(mHi));
    mLo.flags = MEM_Int; mLo.u.i = 10; mLo.db = db;
    mHi.flags = MEM_Int; mHi.u.i = 30; mHi.db = db;
    rLo.pKeyInfo = pKeyInfo; rLo.aMem = &mLo; rLo.nField = 1;
    rHi.pKeyInfo = pKeyInfo; rHi.aMem = &mHi; rHi.nField = 1;

    /* Ensure bHasDeferredVerify is set (DELETE from indexed table sets it;
    ** test SumRange/CountLike before Count flushes the pending map). */
    pBt->bHasDeferredVerify = 1;
    check("fault: bHasDeferredVerify SumRange (pending -> NOTFOUND)",
          doltliteBtreeSumRange(db, pIntCur, 1, 1, 3, 0, 0, 0, 0, 2,
                                &sum, &nNonNull)==SQLITE_NOTFOUND);
    pBt->bHasDeferredVerify = 1;
    check("fault: bHasDeferredVerify CountLike (pending -> NOTFOUND)",
          doltliteBtreeCountLike(db, pIntCur, 3, (const u8*)"needle", 6, 1,
                                 &nMatch, &nTested)==SQLITE_NOTFOUND);
    pBt->bHasDeferredVerify = 1;
    check("fault: bHasDeferredVerify Count",
          sqlite3BtreeCount(db, pIntCur, &cnt)==SQLITE_OK && cnt==2);
    pBt->bHasDeferredVerify = 1;
    check("fault: bHasDeferredVerify CountRange",
          sqlite3BtreeCountRange(db, pIntCur, 1, 3, &cnt)==SQLITE_OK && cnt==2);
    pBt->bHasDeferredVerify = 1;
    check("fault: bHasDeferredVerify CountIndexRange",
          sqlite3BtreeCountIndexRange(db, pIdxCur, &rLo, &rHi, &cnt)==SQLITE_OK && cnt==2);
    pBt->bHasDeferredVerify = 0;

    /* 7b. CURSOR_FAULT && bCatalogGone across all scan & count entry points. */
    pIntCur->eState = CURSOR_FAULT;
    pIntCur->skipNext = SQLITE_ABORT;
    pIntCur->bCatalogGone = 1;
    pIdxCur->eState = CURSOR_FAULT;
    pIdxCur->skipNext = SQLITE_ABORT;
    pIdxCur->bCatalogGone = 1;

    check("fault: bCatalogGone Count",
          sqlite3BtreeCount(db, pIntCur, &cnt)==SQLITE_ABORT);
    check("fault: bCatalogGone CountRange",
          sqlite3BtreeCountRange(db, pIntCur, 1, 3, &cnt)==SQLITE_ABORT);
    check("fault: bCatalogGone CountIndexRange",
          sqlite3BtreeCountIndexRange(db, pIdxCur, &rLo, &rHi, &cnt)==SQLITE_ABORT);
    check("fault: bCatalogGone RowCountEst",
          sqlite3BtreeRowCountEst(pIntCur)==0);
    check("fault: bCatalogGone SumRange",
          doltliteBtreeSumRange(db, pIntCur, 1, 1, 3, 0, 0, 0, 0, 2,
                                &sum, &nNonNull)==SQLITE_ABORT);
    check("fault: bCatalogGone CountLike",
          doltliteBtreeCountLike(db, pIntCur, 3, (const u8*)"needle", 6, 1,
                                 &nMatch, &nTested)==SQLITE_ABORT);

    /* Restore cursor state and test !pTE (missing TableEntry) in SumRange. */
    pIntCur->eState = CURSOR_INVALID;
    pIntCur->skipNext = 0;
    pIntCur->bCatalogGone = 0;
    {
      Pgno savedRoot = pIntCur->pgnoRoot;
      pIntCur->pgnoRoot = 999999;
      sum = 42; nNonNull = 42;
      check("fault: missing pTE SumRange",
            doltliteBtreeSumRange(db, pIntCur, 1, 1, 3, 0, 0, 0, 0, 2,
                                  &sum, &nNonNull)==SQLITE_OK);
      checkI64("fault: missing pTE sum", sum, 0);
      checkI64("fault: missing pTE nNonNull", nNonNull, 0);
      pIntCur->pgnoRoot = savedRoot;
    }

    sqlite3BtreeCloseCursor(pIdxCur);
    sqlite3BtreeCloseCursor(pIntCur);
  }
  sqlite3_free(pIntCur);
  sqlite3_free(pIdxCur);
  sqlite3KeyInfoUnref(pKeyInfo);
  sqlite3BtreeLeaveAll(db);
  sqlite3_mutex_leave(db->mutex);

  check("fault: rollback", dlExecSql(db, "ROLLBACK;")==SQLITE_OK);

  /* Direct inverted-bounds call to doltliteBtreeSumRange on committed table. */
  sqlite3_mutex_enter(db->mutex);
  sqlite3BtreeEnterAll(db);
  pBt = db->aDb[0].pBt;
  pTab = sqlite3FindTable(db, "tf", "main");
  pIntCur = (BtCursor*)sqlite3_malloc(sqlite3BtreeCursorSize());
  if( pBt && pTab && pIntCur ){
    memset(pIntCur, 0, (size_t)sqlite3BtreeCursorSize());
    check("fault: begin read", sqlite3BtreeBeginTrans(pBt, 0, 0)==SQLITE_OK);
    check("fault: open int cur 2", sqlite3BtreeCursor(pBt, pTab->tnum, 0, 0, pIntCur)==SQLITE_OK);
    check("fault: direct inverted int SumRange",
          doltliteBtreeSumRange(db, pIntCur, 1, 10, 5, 0, 0, 0, 0, 2,
                                &sum, &nNonNull)==SQLITE_OK
          && sum==0 && nNonNull==0);
    sqlite3BtreeCloseCursor(pIntCur);
    sqlite3BtreeCommit(pBt);
  }
  sqlite3_free(pIntCur);
  sqlite3BtreeLeaveAll(db);
  sqlite3_mutex_leave(db->mutex);

  sqlite3_close(db);
  dlTestRemoveDb(zDb);
}

/* -------------------------------------------------------------------------
** 8. Legacy v1 interior nodes (without PROLLY_NODE_SUBTREE_COUNTS) and
**    corrupt subtree count detection in countCursorLeftSiblings and
**    estimateBlobRank.
** ------------------------------------------------------------------------- */
static int buildAndPutLeafInt(
  ChunkStore *pStore,
  const i64 *aKeys,
  int nKeys,
  ProllyHash *pHashOut
){
  ProllyNodeBuilder b;
  u8 *pData = 0;
  int nData = 0;
  int i, rc;
  static const u8 aDummyVal[3] = { 0x02, 0x08, 0x00 }; /* 1-col record: int 0 */
  prollyNodeBuilderInit(&b, 0, PROLLY_NODE_INTKEY);
  for(i=0; i<nKeys; i++){
    u8 aKey[8];
    prollyEncodeIntKey(aKeys[i], aKey);
    rc = prollyNodeBuilderAdd(&b, aKey, 8, aDummyVal, (int)sizeof(aDummyVal));
    if( rc!=SQLITE_OK ){ prollyNodeBuilderFree(&b); return rc; }
  }
  rc = prollyNodeBuilderFinish(&b, &pData, &nData);
  prollyNodeBuilderFree(&b);
  if( rc!=SQLITE_OK ) return rc;
  rc = chunkStorePut(pStore, pData, nData, pHashOut);
  sqlite3_free(pData);
  return rc;
}

static int buildAndPutLeafBlob(
  ChunkStore *pStore,
  const i64 *aVals,
  int nVals,
  ProllyHash *pHashOut
){
  ProllyNodeBuilder b;
  u8 *pData = 0;
  int nData = 0;
  int i, rc;
  prollyNodeBuilderInit(&b, 0, PROLLY_NODE_BLOBKEY);
  for(i=0; i<nVals; i++){
    u8 aKey[18];
    int nKey = 0;
    rc = sortKeyFromInt64(aVals[i], aKey, &nKey);
    if( rc!=SQLITE_OK ){ prollyNodeBuilderFree(&b); return rc; }
    rc = prollyNodeBuilderAdd(&b, aKey, nKey, 0, 0);
    if( rc!=SQLITE_OK ){ prollyNodeBuilderFree(&b); return rc; }
  }
  rc = prollyNodeBuilderFinish(&b, &pData, &nData);
  prollyNodeBuilderFree(&b);
  if( rc!=SQLITE_OK ) return rc;
  rc = chunkStorePut(pStore, pData, nData, pHashOut);
  sqlite3_free(pData);
  return rc;
}

static void testLegacyV1AndCorruptSubtreeCounts(void){
  char zDb[256];
  sqlite3 *db = 0;
  Btree *pBt;
  Table *pTab;
  Index *pIdx;
  BtCursor *pIntCur = 0;
  struct TableEntry *pTEInt, *pTEIdx;
  ProllyHash savedIntRoot, savedIdxRoot;
  ChunkStore *pStore;
  ProllyHash leaf0, leaf1, v1IntRoot;
  ProllyHash bLeaf0, bLeaf1, v1BlobL1, v1BlobL2;
  ProllyHash badOverflowRoot, badRankExceedRoot, badLeafExceedRoot;
  ProllyNodeBuilder b;
  u8 *pData = 0;
  int nData = 0;
  u8 k0[18], k1[18];
  int nk0 = 0, nk1 = 0;
  i64 cnt = 0, less = 0, lessEq = 0, total = 0, pending = 0;

  snprintf(zDb, sizeof(zDb), "%s/prolly_scan_v1_%d.db",
           DOLTLITE_TEST_TMPDIR, (int)getpid());
  dlTestRemoveDb(zDb);
  check("v1: open", sqlite3_open(zDb, &db)==SQLITE_OK);
  if( !db ) return;

  check("v1: schema+seed",
        dlExecSql(db,
          "CREATE TABLE tv(id INTEGER PRIMARY KEY, k INTEGER);"
          "CREATE INDEX idx_tv_k ON tv(k);"
          "INSERT INTO tv VALUES(1, 10),(2, 20);")==SQLITE_OK);

  sqlite3_mutex_enter(db->mutex);
  sqlite3BtreeEnterAll(db);
  pBt = db->aDb[0].pBt;
  pStore = pBt->pBt->pStore;
  pTab = sqlite3FindTable(db, "tv", "main");
  pIdx = sqlite3FindIndex(db, "idx_tv_k", "main");
  pIntCur = (BtCursor*)sqlite3_malloc(sqlite3BtreeCursorSize());
  check("v1: setup", pBt!=0 && pStore!=0 && pTab!=0 && pIdx!=0 && pIntCur!=0);

  if( pBt && pStore && pTab && pIdx && pIntCur ){
    check("v1: begin read", sqlite3BtreeBeginTrans(pBt, 0, 0)==SQLITE_OK);
    pTEInt = findTable(pBt, pTab->tnum);
    pTEIdx = findTable(pBt, pIdx->tnum);
    check("v1: found table entries", pTEInt!=0 && pTEIdx!=0);
    if( pTEInt && pTEIdx ){
      static const i64 aInt0[3] = { 1, 2, 3 };
      static const i64 aInt1[3] = { 4, 5, 6 };
      static const i64 aBlob0[3] = { 10, 20, 30 };
      static const i64 aBlob1[3] = { 40, 50, 60 };
      u8 ek0[8], ek1[8];

      savedIntRoot = pTEInt->root;
      savedIdxRoot = pTEIdx->root;

      /* 8a. Legacy v1 2-level intkey tree WITHOUT PROLLY_NODE_SUBTREE_COUNTS.
      **     Seeking into child 1 exercises countCursorLeftSiblings fallback! */
      check("v1: build int leaf0", buildAndPutLeafInt(pStore, aInt0, 3, &leaf0)==SQLITE_OK);
      check("v1: build int leaf1", buildAndPutLeafInt(pStore, aInt1, 3, &leaf1)==SQLITE_OK);
      prollyEncodeIntKey(3, ek0);
      prollyEncodeIntKey(6, ek1);
      prollyNodeBuilderInit(&b, 1, PROLLY_NODE_INTKEY);
      check("v1: add int child0", prollyNodeBuilderAdd(&b, ek0, 8, leaf0.data, PROLLY_HASH_SIZE)==SQLITE_OK);
      check("v1: add int child1", prollyNodeBuilderAdd(&b, ek1, 8, leaf1.data, PROLLY_HASH_SIZE)==SQLITE_OK);
      check("v1: finish v1 int root", prollyNodeBuilderFinish(&b, &pData, &nData)==SQLITE_OK);
      prollyNodeBuilderFree(&b);
      check("v1: put v1 int root", chunkStorePut(pStore, pData, nData, &v1IntRoot)==SQLITE_OK);
      sqlite3_free(pData); pData = 0;

      pTEInt->root = v1IntRoot;
      memset(pIntCur, 0, (size_t)sqlite3BtreeCursorSize());
      check("v1: open int cur", sqlite3BtreeCursor(pBt, pTab->tnum, 0, 0, pIntCur)==SQLITE_OK);
      check("v1: CountRange on v1 int tree",
            sqlite3BtreeCountRange(db, pIntCur, 2, 5, &cnt)==SQLITE_OK);
      checkI64("v1: CountRange result", cnt, 4);
      sqlite3BtreeCloseCursor(pIntCur);
      pTEInt->root = savedIntRoot;

      /* 8b. Blobkey leaves for estimateBlobRank tests. */
      check("v1: build blob leaf0", buildAndPutLeafBlob(pStore, aBlob0, 3, &bLeaf0)==SQLITE_OK);
      check("v1: build blob leaf1", buildAndPutLeafBlob(pStore, aBlob1, 3, &bLeaf1)==SQLITE_OK);
      check("v1: sortkey 30", sortKeyFromInt64(30, k0, &nk0)==SQLITE_OK);
      check("v1: sortkey 60", sortKeyFromInt64(60, k1, &nk1)==SQLITE_OK);

      /* 8b-i. 2-level blobkey tree WITHOUT subtree counts on root -> SQLITE_NOTFOUND. */
      prollyNodeBuilderInit(&b, 1, PROLLY_NODE_BLOBKEY);
      check("v1: add blob child0", prollyNodeBuilderAdd(&b, k0, nk0, bLeaf0.data, PROLLY_HASH_SIZE)==SQLITE_OK);
      check("v1: add blob child1", prollyNodeBuilderAdd(&b, k1, nk1, bLeaf1.data, PROLLY_HASH_SIZE)==SQLITE_OK);
      check("v1: finish v1 blob L1", prollyNodeBuilderFinish(&b, &pData, &nData)==SQLITE_OK);
      prollyNodeBuilderFree(&b);
      check("v1: put v1 blob L1", chunkStorePut(pStore, pData, nData, &v1BlobL1)==SQLITE_OK);
      sqlite3_free(pData); pData = 0;

      pTEIdx->root = v1BlobL1;
      check("v1: RangeRank rejects v1 root without counts",
            sqlite3BtreeProllyRangeRank(pBt, pIdx->tnum, 40,
                                        &less, &lessEq, &total, &pending)==SQLITE_NOTFOUND);

      /* 8b-ii. 3-level blobkey tree: L2 root HAS counts, L1 child does NOT -> SQLITE_NOTFOUND. */
      prollyNodeBuilderInit(&b, 2, PROLLY_NODE_BLOBKEY | PROLLY_NODE_SUBTREE_COUNTS);
      check("v1: add L2 child", prollyNodeBuilderAddWithCount(&b, k1, nk1, v1BlobL1.data, PROLLY_HASH_SIZE, 6)==SQLITE_OK);
      check("v1: finish v1 blob L2", prollyNodeBuilderFinish(&b, &pData, &nData)==SQLITE_OK);
      prollyNodeBuilderFree(&b);
      check("v1: put v1 blob L2", chunkStorePut(pStore, pData, nData, &v1BlobL2)==SQLITE_OK);
      sqlite3_free(pData); pData = 0;

      pTEIdx->root = v1BlobL2;
      check("v1: RangeRank rejects missing counts at inner level",
            sqlite3BtreeProllyRangeRank(pBt, pIdx->tnum, 40,
                                        &less, &lessEq, &total, &pending)==SQLITE_NOTFOUND);

      /* 8b-iii. Corrupt subtree counts: root total overflows LARGEST_INT64 -> SQLITE_CORRUPT. */
      prollyNodeBuilderInit(&b, 1, PROLLY_NODE_BLOBKEY | PROLLY_NODE_SUBTREE_COUNTS);
      check("v1: add ovf child0",
            prollyNodeBuilderAddWithCount(&b, k0, nk0, bLeaf0.data, PROLLY_HASH_SIZE, (u64)LARGEST_INT64)==SQLITE_OK);
      check("v1: add ovf child1",
            prollyNodeBuilderAddWithCount(&b, k1, nk1, bLeaf1.data, PROLLY_HASH_SIZE, (u64)LARGEST_INT64)==SQLITE_OK);
      check("v1: finish ovf root", prollyNodeBuilderFinish(&b, &pData, &nData)==SQLITE_OK);
      prollyNodeBuilderFree(&b);
      check("v1: put ovf root", chunkStorePut(pStore, pData, nData, &badOverflowRoot)==SQLITE_OK);
      sqlite3_free(pData); pData = 0;

      pTEIdx->root = badOverflowRoot;
      check("v1: RangeRank detects total overflow",
            sqlite3BtreeProllyRangeRank(pBt, pIdx->tnum, 40,
                                        &less, &lessEq, &total, &pending)==SQLITE_CORRUPT);

      /* 8b-iv. Corrupt subtree counts: inner child count exceeds total -> SQLITE_CORRUPT. */
      {
        ProllyHash badL1;
        prollyNodeBuilderInit(&b, 1, PROLLY_NODE_BLOBKEY | PROLLY_NODE_SUBTREE_COUNTS);
        check("v1: add badL1 c0",
              prollyNodeBuilderAddWithCount(&b, k0, nk0, bLeaf0.data, PROLLY_HASH_SIZE, 100)==SQLITE_OK);
        check("v1: add badL1 c1",
              prollyNodeBuilderAddWithCount(&b, k1, nk1, bLeaf1.data, PROLLY_HASH_SIZE, 3)==SQLITE_OK);
        check("v1: finish badL1", prollyNodeBuilderFinish(&b, &pData, &nData)==SQLITE_OK);
        prollyNodeBuilderFree(&b);
        check("v1: put badL1", chunkStorePut(pStore, pData, nData, &badL1)==SQLITE_OK);
        sqlite3_free(pData); pData = 0;

        prollyNodeBuilderInit(&b, 2, PROLLY_NODE_BLOBKEY | PROLLY_NODE_SUBTREE_COUNTS);
        check("v1: add badL2 c0",
              prollyNodeBuilderAddWithCount(&b, k1, nk1, badL1.data, PROLLY_HASH_SIZE, 5)==SQLITE_OK);
        check("v1: finish badL2", prollyNodeBuilderFinish(&b, &pData, &nData)==SQLITE_OK);
        prollyNodeBuilderFree(&b);
        check("v1: put badL2", chunkStorePut(pStore, pData, nData, &badRankExceedRoot)==SQLITE_OK);
        sqlite3_free(pData); pData = 0;

        pTEIdx->root = badRankExceedRoot;
        check("v1: RangeRank detects inner rank > total",
              sqlite3BtreeProllyRangeRank(pBt, pIdx->tnum, 50,
                                          &less, &lessEq, &total, &pending)==SQLITE_CORRUPT);
      }

      /* 8b-v. Corrupt subtree counts: leaf idx pushes rank > total -> SQLITE_CORRUPT. */
      prollyNodeBuilderInit(&b, 1, PROLLY_NODE_BLOBKEY | PROLLY_NODE_SUBTREE_COUNTS);
      check("v1: add leafOvf c0",
            prollyNodeBuilderAddWithCount(&b, k0, nk0, bLeaf0.data, PROLLY_HASH_SIZE, 0)==SQLITE_OK);
      check("v1: add leafOvf c1",
            prollyNodeBuilderAddWithCount(&b, k1, nk1, bLeaf1.data, PROLLY_HASH_SIZE, 1)==SQLITE_OK);
      check("v1: finish leafOvf", prollyNodeBuilderFinish(&b, &pData, &nData)==SQLITE_OK);
      prollyNodeBuilderFree(&b);
      check("v1: put leafOvf", chunkStorePut(pStore, pData, nData, &badLeafExceedRoot)==SQLITE_OK);
      sqlite3_free(pData); pData = 0;

      pTEIdx->root = badLeafExceedRoot;
      check("v1: RangeRank detects leaf rank > total",
            sqlite3BtreeProllyRangeRank(pBt, pIdx->tnum, 60,
                                        &less, &lessEq, &total, &pending)==SQLITE_CORRUPT);

      /* 8b-vi. Valid 0-item leaf nodes: seeking returns PROLLY_CURSOR_EOF,
      **        covering !PROLLY_CURSOR_VALID guards in countKeysBeforeOrUpTo
      **        and estimateBlobRank. */
      {
        ProllyHash emptyIntLeaf, emptyBlobLeaf;
        prollyNodeBuilderInit(&b, 0, PROLLY_NODE_INTKEY);
        check("v1: finish empty int leaf", prollyNodeBuilderFinish(&b, &pData, &nData)==SQLITE_OK);
        prollyNodeBuilderFree(&b);
        check("v1: put empty int leaf", chunkStorePut(pStore, pData, nData, &emptyIntLeaf)==SQLITE_OK);
        sqlite3_free(pData); pData = 0;

        pTEInt->root = emptyIntLeaf;
        memset(pIntCur, 0, (size_t)sqlite3BtreeCursorSize());
        check("v1: open empty int cur", sqlite3BtreeCursor(pBt, pTab->tnum, 0, 0, pIntCur)==SQLITE_OK);
        check("v1: CountRange on 0-item leaf",
              sqlite3BtreeCountRange(db, pIntCur, 1, 10, &cnt)==SQLITE_OK && cnt==0);
        sqlite3BtreeCloseCursor(pIntCur);
        pTEInt->root = savedIntRoot;

        prollyNodeBuilderInit(&b, 0, PROLLY_NODE_BLOBKEY);
        check("v1: finish empty blob leaf", prollyNodeBuilderFinish(&b, &pData, &nData)==SQLITE_OK);
        prollyNodeBuilderFree(&b);
        check("v1: put empty blob leaf", chunkStorePut(pStore, pData, nData, &emptyBlobLeaf)==SQLITE_OK);
        sqlite3_free(pData); pData = 0;

        pTEIdx->root = emptyBlobLeaf;
        check("v1: RangeRank on 0-item blob leaf",
              sqlite3BtreeProllyRangeRank(pBt, pIdx->tnum, 10,
                                          &less, &lessEq, &total, &pending)==SQLITE_OK
              && less==0 && lessEq==0 && total==0);
      }

      pTEIdx->root = savedIdxRoot;
    }
    sqlite3BtreeCommit(pBt);
  }
  sqlite3_free(pIntCur);
  sqlite3BtreeLeaveAll(db);
  sqlite3_mutex_leave(db->mutex);

  sqlite3_close(db);
  dlTestRemoveDb(zDb);
}

/* -------------------------------------------------------------------------
** 9. OOM during flushPendingForCount with active savepoint exercises
**    undoSnapshotPendingForFlush() recovery without losing pending edits.
** ------------------------------------------------------------------------- */
static void testFlushPendingForCountOom(void){
  char zDb[256];
  sqlite3 *db = 0;
  Btree *pBt;
  Table *pTab;
  BtCursor *pCur = 0;
  int failAt;
  int hitOom = 0;

  snprintf(zDb, sizeof(zDb), "%s/prolly_scan_oom_%d.db",
           DOLTLITE_TEST_TMPDIR, (int)getpid());
  dlTestRemoveDb(zDb);
  check("oom: open", sqlite3_open(zDb, &db)==SQLITE_OK);
  if( !db ) return;

  check("oom: schema+seed",
        dlExecSql(db,
          "CREATE TABLE toom(id INTEGER PRIMARY KEY, v TEXT);"
          "INSERT INTO toom VALUES(1, 'a'), (2, 'b');")==SQLITE_OK);

  /* Inside BEGIN + SAVEPOINT, insert a row so snapshotPendingForFlush sets
  ** captured=1; sweep failAt so both snapshotPendingForFlush OOM and
  ** applyMutMapToTableRoot OOM (which calls undoSnapshotPendingForFlush) run. */
  for(failAt=1; failAt<=40; failAt++){
    i64 cnt = 0;
    int rc;
    check("oom: begin+sp+insert",
          dlExecSql(db,
            "BEGIN;"
            "SAVEPOINT sp1;"
            "INSERT INTO toom VALUES(3, 'pending_row_data');")==SQLITE_OK);

    sqlite3_mutex_enter(db->mutex);
  sqlite3BtreeEnterAll(db);
    pBt = db->aDb[0].pBt;
    pTab = sqlite3FindTable(db, "toom", "main");
    pCur = (BtCursor*)sqlite3_malloc(sqlite3BtreeCursorSize());
    if( pBt && pTab && pCur ){
      memset(pCur, 0, (size_t)sqlite3BtreeCursorSize());
      if( sqlite3BtreeCursor(pBt, pTab->tnum, 0, 0, pCur)==SQLITE_OK ){
        gFailNextAlloc = failAt;
        rc = sqlite3BtreeCount(db, pCur, &cnt);
        gFailNextAlloc = 0;
        if( rc==SQLITE_NOMEM ){
          hitOom++;
          /* Verify undo restored pending edits cleanly: retrying count succeeds! */
          rc = sqlite3BtreeCount(db, pCur, &cnt);
          check("oom: retry count after undo ok", rc==SQLITE_OK);
          checkI64("oom: retry count sees 3 rows", cnt, 3);
        }else{
          check("oom: succeeded count sees 3 rows", rc==SQLITE_OK && cnt==3);
          sqlite3BtreeCloseCursor(pCur);
          sqlite3_free(pCur);
          sqlite3BtreeLeaveAll(db);
  sqlite3_mutex_leave(db->mutex);
          check("oom: rollback", dlExecSql(db, "ROLLBACK;")==SQLITE_OK);
          break;
        }
        sqlite3BtreeCloseCursor(pCur);
      }
    }
    sqlite3_free(pCur);
    sqlite3BtreeLeaveAll(db);
  sqlite3_mutex_leave(db->mutex);

    check("oom: rollback", dlExecSql(db, "ROLLBACK;")==SQLITE_OK);
  }
  check("oom: exercised OOM recovery path", hitOom>=2);

  sqlite3_close(db);
  dlTestRemoveDb(zDb);
}

static void testCountEqPrefixInLeaf(void){
  const char *zDb = DOLTLITE_TEST_TMPDIR "/test_scan_eqprefix.db";
  sqlite3 *db = 0;
  char sql[256];
  int i;

  dlTestRemoveDb(zDb);
  check("eqp: open", dlOpenDb(zDb, &db, 5000)==SQLITE_OK);
  check("eqp: schema", dlExecSql(db,
    "CREATE TABLE a(id INTEGER PRIMARY KEY, k INTEGER, s TEXT);"
    "CREATE TABLE b(id INTEGER PRIMARY KEY, k INTEGER, s TEXT);"
    "CREATE INDEX b_k ON b(k);"
    "CREATE INDEX b_k_desc ON b(k DESC);"
    "CREATE INDEX b_s_nc ON b(s COLLATE NOCASE);"
    "CREATE TABLE w(k INTEGER, id INTEGER, v TEXT, PRIMARY KEY(k, id)) WITHOUT ROWID;"
  )==SQLITE_OK);

  /* Empty table equi-join */
  checkI64("eqp: empty join",
           dlQueryInt64(db, "SELECT count(*) FROM a JOIN b ON a.k=b.k;", -1), 0);

  check("eqp: begin seed", dlExecSql(db, "BEGIN;")==SQLITE_OK);
  /* Multi-leaf run: 600 rows with k=42, plus singletons, NULLs, wide 9B/18B ints */
  for(i=1; i<=600; i++){
    sqlite3_snprintf(sizeof(sql), sql,
      "INSERT INTO b VALUES(%d, 42, 'v%04d');", i, i);
    check("eqp: ins b 42", dlExecSql(db, sql)==SQLITE_OK);
  }
  for(i=1; i<=20; i++){
    sqlite3_snprintf(sizeof(sql), sql,
      "INSERT INTO b VALUES(%d, %d, 's%d');", 1000+i, i, i);
    check("eqp: ins b single", dlExecSql(db, sql)==SQLITE_OK);
  }
  check("eqp: ins b special", dlExecSql(db,
    "INSERT INTO b VALUES"
    " (2001, NULL, 'Alpha'), (2002, NULL, 'ALPHA'), (2003, NULL, 'alpha'),"
    " (2004, 9007199254740992, 'w1'), (2005, 9007199254740992, 'w2'),"
    " (2006, 9007199254740993, 'w3'),"
    " (2007, -9007199254740992, 'w4'), (2008, -9007199254740992, 'w5'),"
    " (2009, -9007199254740993, 'w6');"
    "INSERT INTO a VALUES"
    " (1, 1, 'alpha'), (2, 42, 'ALPHA'), (3, 999, 'missing'),"
    " (4, NULL, 'alpha'), (5, 9007199254740992, 'w'),"
    " (6, 9007199254740993, 'w'), (7, -9007199254740992, 'w'),"
    " (8, -9007199254740993, 'w'), (9, 42, 'dup');"
  )==SQLITE_OK);
  for(i=1; i<=200; i++){
    sqlite3_snprintf(sizeof(sql), sql,
      "INSERT INTO w VALUES(%d, %d, 'w%d');", (i<=150 ? 42 : i), i, i);
    check("eqp: ins w", dlExecSql(db, sql)==SQLITE_OK);
  }
  check("eqp: commit seed", dlExecSql(db, "COMMIT;")==SQLITE_OK);

  /* Clean committed index: exercises multi-leaf + singleton + miss + wide int */
  checkI64("eqp: join all",
           dlQueryInt64(db, "SELECT count(*) FROM a JOIN b INDEXED BY b_k ON a.k=b.k;", -1),
           1 + 600 + 0 + 0 + 2 + 1 + 2 + 1 + 600);
  checkI64("eqp: join IS NULL",
           dlQueryInt64(db, "SELECT count(*) FROM a JOIN b INDEXED BY b_k ON a.k IS b.k;", -1),
           1 + 600 + 0 + 3 + 2 + 1 + 2 + 1 + 600);
  checkI64("eqp: join wide 2^53",
           dlQueryInt64(db, "SELECT count(*) FROM a JOIN b INDEXED BY b_k ON a.k=b.k WHERE a.id=5;", -1), 2);
  checkI64("eqp: join wide 2^53+1",
           dlQueryInt64(db, "SELECT count(*) FROM a JOIN b INDEXED BY b_k ON a.k=b.k WHERE a.id=6;", -1), 1);
  checkI64("eqp: join wide -2^53",
           dlQueryInt64(db, "SELECT count(*) FROM a JOIN b INDEXED BY b_k ON a.k=b.k WHERE a.id=7;", -1), 2);
  checkI64("eqp: join wide -2^53-1",
           dlQueryInt64(db, "SELECT count(*) FROM a JOIN b INDEXED BY b_k ON a.k=b.k WHERE a.id=8;", -1), 1);
  checkI64("eqp: join DESC idx",
           dlQueryInt64(db, "SELECT count(*) FROM a JOIN b INDEXED BY b_k_desc ON a.k=b.k;", -1),
           1 + 600 + 2 + 1 + 2 + 1 + 600);
  checkI64("eqp: join NOCASE idx",
           dlQueryInt64(db, "SELECT count(*) FROM a JOIN b INDEXED BY b_s_nc ON a.s=b.s COLLATE NOCASE WHERE a.id=1;", -1),
           3);
  checkI64("eqp: join WITHOUT ROWID prefix",
           dlQueryInt64(db, "SELECT count(*) FROM a JOIN w ON a.k=w.k WHERE a.id IN (2,9);", -1),
           300);

  /* Non-BTREE_SEEK_EQ SeekGE + IdxGT miss skip (range lower/upper) */
  checkI64("eqp: range miss",
           dlQueryInt64(db, "SELECT count(*) FROM b INDEXED BY b_k WHERE k>=500 AND k<=500;", -1), 0);

  /* Uncommitted mutation on b forces SQLITE_NOTFOUND fallback and exact count */
  check("eqp: begin mut", dlExecSql(db,
    "BEGIN; INSERT INTO b VALUES(9999, 42, 'pending');")==SQLITE_OK);
  checkI64("eqp: join with pending",
           dlQueryInt64(db, "SELECT count(*) FROM a JOIN b INDEXED BY b_k ON a.k=b.k WHERE a.id=2;", -1),
           601);
  check("eqp: rollback mut", dlExecSql(db, "ROLLBACK;")==SQLITE_OK);

  /* Direct C API unit tests for sqlite3BtreeProllyCountEqPrefixInLeaf */
  {
    Btree *pBt = db->aDb[0].pBt;
    Table *pTabB = 0;
    Index *pIdxK = 0;
    BtCursor *pCur = 0;
    i64 cnt = -1;
    int bDone = -1;
    int rc;

    /* NULL cursor */
    check("eqp: null cur", sqlite3BtreeProllyCountEqPrefixInLeaf(0, &cnt, &bDone)==SQLITE_NOTFOUND);

    sqlite3_mutex_enter(db->mutex);
    sqlite3BtreeEnterAll(db);
    pTabB = sqlite3FindTable(db, "b", "main");
    if( pTabB ){
      for(pIdxK=pTabB->pIndex; pIdxK; pIdxK=pIdxK->pNext){
        if( sqlite3StrICmp(pIdxK->zName, "b_k")==0 ) break;
      }
    }
    pCur = (BtCursor*)sqlite3_malloc(sqlite3BtreeCursorSize());
    check("eqp: found b_k", pTabB!=0 && pIdxK!=0 && pCur!=0);
    if( pTabB && pIdxK && pCur ){
      /* IntKey cursor must return SQLITE_NOTFOUND */
      memset(pCur, 0, (size_t)sqlite3BtreeCursorSize());
      rc = sqlite3BtreeCursor(pBt, pTabB->tnum, 0, 0, pCur);
      check("eqp: open int cur", rc==SQLITE_OK);
      check("eqp: int cur notfound",
            sqlite3BtreeProllyCountEqPrefixInLeaf(pCur, &cnt, &bDone)==SQLITE_NOTFOUND);
      sqlite3BtreeCloseCursor(pCur);

      /* Clean index cursor: without hint -> SQLITE_NOTFOUND; with hint -> full multi-leaf count */
      {
        KeyInfo *pKI = (KeyInfo*)sqlite3DbMallocZero(db, sizeof(KeyInfo) + 2*sizeof(CollSeq*));
        UnpackedRecord *pRec = 0;
        if( pKI ){
          pKI->db = db;
          pKI->enc = SQLITE_UTF8;
          pKI->nKeyField = 1;
          pKI->nAllField = 2;
          pKI->aSortFlags = (u8*)sqlite3DbMallocZero(db, 2);
          memset(pCur, 0, (size_t)sqlite3BtreeCursorSize());
          rc = sqlite3BtreeCursor(pBt, pIdxK->tnum, 0, pKI, pCur);
          check("eqp: open idx cur", rc==SQLITE_OK);
          /* Unpositioned cursor -> SQLITE_NOTFOUND */
          check("eqp: invalid cur notfound",
                sqlite3BtreeProllyCountEqPrefixInLeaf(pCur, &cnt, &bDone)==SQLITE_NOTFOUND);
          /* Seek with BTREE_SEEK_EQ on k=42 and walk all leaves */
          sqlite3BtreeCursorHintFlags(pCur, BTREE_SEEK_EQ);
          pRec = sqlite3VdbeAllocUnpackedRecord(pKI);
          if( pRec ){
            int res = 0;
            i64 total = 0;
            int nLeaves = 0;
            pRec->nField = 1;
            pRec->default_rc = 1;
            pRec->aMem[0].flags = MEM_Int;
            pRec->aMem[0].u.i = 42;
            pRec->eqSeen = 0;
            rc = sqlite3BtreeIndexMoveto(pCur, pRec, &res);
            check("eqp: seek 42 ok", rc==SQLITE_OK && pRec->eqSeen==1);
            for(;;){
              i64 nLeaf = 0;
              bDone = 0;
              rc = sqlite3BtreeProllyCountEqPrefixInLeaf(pCur, &nLeaf, &bDone);
              check("eqp: leaf count ok", rc==SQLITE_OK);
              total += nLeaf;
              nLeaves++;
              if( bDone ) break;
              rc = sqlite3BtreeNext(pCur, 0);
              if( rc==SQLITE_DONE ) break;
              check("eqp: next leaf ok", rc==SQLITE_OK);
            }
            checkI64("eqp: direct 600 count", total, 600);
            check("eqp: spanned >1 leaf", nLeaves>=2);
            /* Calling again on the now-positioned non-matching entry returns count=0, bDone=1 */
            rc = sqlite3BtreeProllyCountEqPrefixInLeaf(pCur, &cnt, &bDone);
            check("eqp: nonmatch ok", rc==SQLITE_OK && cnt==0 && bDone==1);
            sqlite3DbFree(db, pRec);
          }
          sqlite3BtreeCloseCursor(pCur);
          sqlite3DbFree(db, pKI->aSortFlags);
          sqlite3DbFree(db, pKI);
        }
      }
    }
    sqlite3_free(pCur);
    sqlite3BtreeLeaveAll(db);
    sqlite3_mutex_leave(db->mutex);
  }

  sqlite3_close(db);
  dlTestRemoveDb(zDb);
}

static void runSorterSuiteOnDb(sqlite3 *db, const char *zTag, int bForceSpill){
  char sql[256];
  char label[64];
  int i;

  if( bForceSpill ){
    check("sort: small cache", dlExecSql(db,
      "PRAGMA temp_store=FILE; PRAGMA cache_size=5;")==SQLITE_OK);
  }
  check("sort: schema", dlExecSql(db,
    "CREATE TABLE st(id INTEGER PRIMARY KEY, k INTEGER, r REAL, s TEXT, b BLOB, m);"
    "CREATE TABLE st_u(id INTEGER PRIMARY KEY, v TEXT);"
  )==SQLITE_OK);

  check("sort: begin", dlExecSql(db, "BEGIN;")==SQLITE_OK);
  for(i=0; i<320; i++){
    int kVal = (i % 17) - 5;
    sqlite3_snprintf(sizeof(sql), sql,
      "INSERT INTO st VALUES(%d, %d, %d.25, printf('row_%%04d_%%080c', %d, 'x'), zeroblob(%d), %s);",
      i + 1, kVal, (i % 9) - 4, (i % 40), (i % 12),
      (i % 7)==0 ? "NULL" : ((i % 7)==1 ? "0" : ((i % 7)==2 ? "1" :
      ((i % 7)==3 ? "100000" : ((i % 7)==4 ? "5000000000" :
      ((i % 7)==5 ? "3.14159" : "'mixtxt'"))))));
    check("sort: ins st", dlExecSql(db, sql)==SQLITE_OK);
    sqlite3_snprintf(sizeof(sql), sql,
      "INSERT INTO st_u VALUES(%d, 'uniq_%04d');", i + 1, 500 - i);
    check("sort: ins st_u", dlExecSql(db, sql)==SQLITE_OK);
  }
  /* Edge serial types: empty string, >200B text (2B varint), >17KB text (3B varint), large ints, NULL */
  check("sort: ins edges", dlExecSql(db,
    "INSERT INTO st VALUES"
    " (901, NULL, NULL, NULL, NULL, NULL),"
    " (902, 0, 0.0, '', X'', 0),"
    " (903, 1, -1.5, replace(hex(zeroblob(150)),'0','a'), X'010203', 1),"
    " (904, 127, 2.5, replace(hex(zeroblob(9000)),'0','z'), X'ff', -9223372036854775807),"
    " (905, 32767, 3.5, 'short', X'', 9223372036854775807);"
  )==SQLITE_OK);
  check("sort: commit", dlExecSql(db, "COMMIT;")==SQLITE_OK);

  sqlite3_snprintf(sizeof(label), label, "sort[%s]: order s", zTag);
  checkI64(label, dlQueryInt64(db,
    "SELECT count(*) FROM (SELECT s FROM st ORDER BY s);", -1), 325);
  sqlite3_snprintf(sizeof(label), label, "sort[%s]: order k", zTag);
  checkI64(label, dlQueryInt64(db,
    "SELECT count(*) FROM (SELECT k FROM st ORDER BY k);", -1), 325);
  sqlite3_snprintf(sizeof(label), label, "sort[%s]: order m mixed", zTag);
  checkI64(label, dlQueryInt64(db,
    "SELECT count(*) FROM (SELECT m FROM st ORDER BY m);", -1), 325);
  sqlite3_snprintf(sizeof(label), label, "sort[%s]: order r real", zTag);
  checkI64(label, dlQueryInt64(db,
    "SELECT count(*) FROM (SELECT r FROM st ORDER BY r);", -1), 325);
  sqlite3_snprintf(sizeof(label), label, "sort[%s]: distinct s", zTag);
  checkI64(label, dlQueryInt64(db,
    "SELECT count(*) FROM (SELECT DISTINCT s FROM st ORDER BY s);", -1), 45);
  sqlite3_snprintf(sizeof(label), label, "sort[%s]: distinct b", zTag);
  checkI64(label, dlQueryInt64(db,
    "SELECT count(*) FROM (SELECT DISTINCT b FROM st ORDER BY b);", -1), 15);
  sqlite3_snprintf(sizeof(label), label, "sort[%s]: groupby k", zTag);
  checkI64(label, dlQueryInt64(db,
    "SELECT sum(c) FROM (SELECT k, count(*) AS c FROM st GROUP BY k ORDER BY k);", -1), 325);
  sqlite3_snprintf(sizeof(label), label, "sort[%s]: groupby s", zTag);
  checkI64(label, dlQueryInt64(db,
    "SELECT sum(c) FROM (SELECT s, count(*) AS c FROM st GROUP BY s ORDER BY s);", -1), 325);
  /* Correlated subquery with GROUP BY sorter reset */
  sqlite3_snprintf(sizeof(label), label, "sort[%s]: corr subq", zTag);
  checkI64(label, dlQueryInt64(db,
    "SELECT sum((SELECT count(*) FROM (SELECT DISTINCT s FROM st WHERE id BETWEEN a.id AND a.id+5 ORDER BY s)))"
    " FROM st a WHERE a.id<=10;", -1), 60);

  /* CREATE UNIQUE INDEX: tests OP_SorterCompare reading previous regRecord after SorterNext */
  sqlite3_snprintf(sizeof(label), label, "sort[%s]: uniq idx ok", zTag);
  check(label, dlExecSql(db, "CREATE UNIQUE INDEX st_u_v ON st_u(v);")==SQLITE_OK);
  sqlite3_snprintf(sizeof(label), label, "sort[%s]: uniq idx dup", zTag);
  check(label, dlExecSql(db, "CREATE UNIQUE INDEX st_s_dup ON st(s);")==SQLITE_CONSTRAINT);
}

static void testSorterDirectAndZeroCopy(void){
  const char *zDb = DOLTLITE_TEST_TMPDIR "/test_scan_sorter.db";
  const char *zSpillDb = DOLTLITE_TEST_TMPDIR "/test_scan_sorter_spill.db";
  sqlite3 *db = 0;

  /* 1. :memory: (bump-slab pSlabs path) */
  check("sort_mem: open", dlOpenDb(":memory:", &db, 0)==SQLITE_OK);
  runSorterSuiteOnDb(db, "mem", 0);
  sqlite3_close(db);

  /* 2. On-disk file DB (aMemory arena path) */
  dlTestRemoveDb(zDb);
  check("sort_file: open", dlOpenDb(zDb, &db, 5000)==SQLITE_OK);
  runSorterSuiteOnDb(db, "file", 0);
  sqlite3_close(db);
  dlTestRemoveDb(zDb);

  /* 3. On-disk file DB with tiny cache_size forcing PMA spill (bUsePMA=1 fallback) */
  dlTestRemoveDb(zSpillDb);
  check("sort_spill: open", dlOpenDb(zSpillDb, &db, 5000)==SQLITE_OK);
  runSorterSuiteOnDb(db, "spill", 1);
  sqlite3_close(db);
  dlTestRemoveDb(zSpillDb);
}

static void checkRealSortMatches(
  sqlite3 *db,
  const char *zTag,
  const char *zSql,
  const char *zRefSql
){
  sqlite3_stmt *pA = 0;
  sqlite3_stmt *pB = 0;
  int rcA, rcB;
  int row = 0;
  int ok = 1;
  if( sqlite3_prepare_v2(db, zSql, -1, &pA, 0)!=SQLITE_OK
   || sqlite3_prepare_v2(db, zRefSql, -1, &pB, 0)!=SQLITE_OK ){
    sqlite3_finalize(pA);
    sqlite3_finalize(pB);
    check(zTag, 0);
    return;
  }
  for(;;){
    rcA = sqlite3_step(pA);
    rcB = sqlite3_step(pB);
    if( rcA!=rcB ){ ok = 0; break; }
    if( rcA!=SQLITE_ROW ) break;
    {
      int tA = sqlite3_column_type(pA, 0);
      int tB = sqlite3_column_type(pB, 0);
      if( tA!=tB ){ ok = 0; break; }
      if( tA==SQLITE_INTEGER ){
        if( sqlite3_column_int64(pA, 0)!=sqlite3_column_int64(pB, 0) ){
          ok = 0; break;
        }
      }else if( tA==SQLITE_FLOAT ){
        if( sqlite3_column_double(pA, 0)!=sqlite3_column_double(pB, 0) ){
          ok = 0; break;
        }
      }else if( tA!=SQLITE_NULL ){
        const char *sA = (const char*)sqlite3_column_text(pA, 0);
        const char *sB = (const char*)sqlite3_column_text(pB, 0);
        if( !sA || !sB || strcmp(sA, sB)!=0 ){ ok = 0; break; }
      }
      if( sqlite3_column_count(pA)>1
       && sqlite3_column_int64(pA, 1)!=sqlite3_column_int64(pB, 1) ){
        ok = 0; break;
      }
    }
    row++;
  }
  sqlite3_finalize(pA);
  sqlite3_finalize(pB);
  if( rcA!=SQLITE_DONE ) ok = 0;
  check(zTag, ok && row>0);
}

static void runRealSorterOnDb(sqlite3 *db, const char *zTag){
  sqlite3_stmt *pIns = 0;
  int i;
  char label[128];
  static const double aSpecial[] = {
    -1e308, -1e15, -9007199254740992.0, -100.5, -1.0, -1e-308, -5e-324,
    -0.0, 0.0, 5e-324, 1e-308, 0.5, 1.0, 1.5, 100.5, 9007199254740992.0,
    9007199254740996.0, 1e15, 1e308
  };
  static const i64 aBigInts[] = {
    -9223372036854775807LL - 1, -9223372036854775807LL,
    -9007199254740996LL, -9007199254740995LL, -9007199254740993LL,
    -9007199254740992LL, -1000000000000LL, -5000000000LL, -70000, -100,
    -1, 0, 1, 42, 70000, 5000000000LL, 1000000000000LL,
    9007199254740992LL, 9007199254740993LL, 9007199254740994LL,
    9007199254740995LL, 9007199254740996LL,
    9223372036854775806LL, 9223372036854775807LL
  };
  double posInf = 1e308 * 10.0;
  double negInf = -posInf;

  check("rsort: schema", dlExecSql(db,
    "CREATE TABLE rf(id INTEGER PRIMARY KEY, v REAL, c2 INT);"
    "CREATE TABLE rm(id INTEGER PRIMARY KEY, v, c2 INT);"
    "CREATE TABLE rsmall(id INTEGER PRIMARY KEY, v REAL);"
    "CREATE TABLE rmed(id INTEGER PRIMARY KEY, v REAL);"
    "CREATE TABLE rconst(id INTEGER PRIMARY KEY, v REAL, c2 INT);"
    "CREATE TABLE rnull(id INTEGER PRIMARY KEY, v, c2 INT);"
    "CREATE TABLE rmix(id INTEGER PRIMARY KEY, v, c2 INT);"
    "CREATE INDEX rf_ref ON rf(v, c2 DESC);"
    "CREATE INDEX rm_ref ON rm(v, c2 DESC);"
    "CREATE INDEX rm_v ON rm(v);"
    "CREATE INDEX rnull_ref ON rnull(v, c2);"
  )==SQLITE_OK);

  /* Populate rf (> 128 rows for heap + MSD radix) with specials, +/-Inf, dups */
  check("rsort: begin", dlExecSql(db, "BEGIN;")==SQLITE_OK);
  check("rsort: prep rf",
    sqlite3_prepare_v2(db, "INSERT INTO rf VALUES(?,?,?);", -1, &pIns, 0)==SQLITE_OK);
  for(i=0; i<(int)(sizeof(aSpecial)/sizeof(aSpecial[0])); i++){
    sqlite3_bind_int(pIns, 1, i+1);
    sqlite3_bind_double(pIns, 2, aSpecial[i]);
    sqlite3_bind_int(pIns, 3, (i*7)%19);
    sqlite3_step(pIns); sqlite3_reset(pIns);
  }
  sqlite3_bind_int(pIns, 1, 100); sqlite3_bind_double(pIns, 2, negInf);
  sqlite3_bind_int(pIns, 3, 5); sqlite3_step(pIns); sqlite3_reset(pIns);
  sqlite3_bind_int(pIns, 1, 101); sqlite3_bind_double(pIns, 2, posInf);
  sqlite3_bind_int(pIns, 3, 3); sqlite3_step(pIns); sqlite3_reset(pIns);
  sqlite3_bind_int(pIns, 1, 102); sqlite3_bind_double(pIns, 2, negInf);
  sqlite3_bind_int(pIns, 3, 1); sqlite3_step(pIns); sqlite3_reset(pIns);
  sqlite3_bind_int(pIns, 1, 103); sqlite3_bind_double(pIns, 2, posInf);
  sqlite3_bind_int(pIns, 3, 9); sqlite3_step(pIns); sqlite3_reset(pIns);
  for(i=0; i<220; i++){
    double val = ((i%3)==0) ? (double)((i*37)%11 - 5) : (((i*131)%997) - 500) * 0.125;
    sqlite3_bind_int(pIns, 1, 200+i);
    sqlite3_bind_double(pIns, 2, val);
    sqlite3_bind_int(pIns, 3, 500 - i);
    sqlite3_step(pIns); sqlite3_reset(pIns);
  }
  sqlite3_finalize(pIns);

  /* Populate rm: mixed int (including >2^53 ties!) + real, >= 160 rows */
  check("rsort: prep rm",
    sqlite3_prepare_v2(db, "INSERT INTO rm VALUES(?,?,?);", -1, &pIns, 0)==SQLITE_OK);
  for(i=0; i<(int)(sizeof(aBigInts)/sizeof(aBigInts[0])); i++){
    sqlite3_bind_int(pIns, 1, i+1);
    sqlite3_bind_int64(pIns, 2, aBigInts[i]);
    sqlite3_bind_int(pIns, 3, 100 - i);
    sqlite3_step(pIns); sqlite3_reset(pIns);
  }
  for(i=0; i<(int)(sizeof(aSpecial)/sizeof(aSpecial[0])); i++){
    sqlite3_bind_int(pIns, 1, 100+i);
    sqlite3_bind_double(pIns, 2, aSpecial[i]);
    sqlite3_bind_int(pIns, 3, i);
    sqlite3_step(pIns); sqlite3_reset(pIns);
  }
  for(i=0; i<140; i++){
    sqlite3_bind_int(pIns, 1, 200+i);
    if( i%2==0 ){
      sqlite3_bind_int64(pIns, 2, 9007199254740992LL + (i%5));
    }else{
      sqlite3_bind_double(pIns, 2, 9007199254740992.0 + (double)((i%3)*2));
    }
    sqlite3_bind_int(pIns, 3, 300 - i);
    sqlite3_step(pIns); sqlite3_reset(pIns);
  }
  sqlite3_finalize(pIns);

  /* Small (<=24 insert), medium (25..48 merge), constant (diff==0), NULLs, mixed TEXT/BLOB */
  for(i=0; i<15; i++){
    char q[128];
    sqlite3_snprintf(sizeof(q), q, "INSERT INTO rsmall VALUES(%d, %f);", i+1, (double)(15-i)*0.5 - 3.25);
    dlExecSql(db, q);
  }
  for(i=0; i<36; i++){
    char q[128];
    sqlite3_snprintf(sizeof(q), q, "INSERT INTO rmed VALUES(%d, %f);", i+1, (double)((i*17)%36) - 10.5);
    dlExecSql(db, q);
  }
  for(i=0; i<60; i++){
    char q[128];
    sqlite3_snprintf(sizeof(q), q, "INSERT INTO rconst VALUES(%d, 42.5, %d);", i+1, 60-i);
    dlExecSql(db, q);
  }
  check("rsort: prep rnull",
    sqlite3_prepare_v2(db, "INSERT INTO rnull VALUES(?,?,?);", -1, &pIns, 0)==SQLITE_OK);
  for(i=0; i<90; i++){
    sqlite3_bind_int(pIns, 1, i+1);
    if( i%4==0 ) sqlite3_bind_null(pIns, 2);
    else if( i%4==1 ) sqlite3_bind_int64(pIns, 2, 9007199254740992LL + (i%4));
    else sqlite3_bind_double(pIns, 2, (double)(i%17) - 8.25);
    sqlite3_bind_int(pIns, 3, 200 - i);
    sqlite3_step(pIns); sqlite3_reset(pIns);
  }
  sqlite3_finalize(pIns);

  check("rsort: rmix", dlExecSql(db,
    "INSERT INTO rmix VALUES(1, 3.5, 1),(2, 'abc', 2),(3, X'0102', 3),"
    "(4, NULL, 4),(5, -2.5, 5),(6, 10, 6);")==SQLITE_OK);
  check("rsort: commit", dlExecSql(db, "COMMIT;")==SQLITE_OK);

  /* Compare unsorted-table ORDER BY (forces sorter) against index scan order */
  sqlite3_snprintf(sizeof(label), label, "rsort[%s]: rf asc 1col", zTag);
  checkRealSortMatches(db, label,
    "SELECT v FROM rf NOT INDEXED ORDER BY v ASC",
    "SELECT v FROM rf INDEXED BY rf_ref ORDER BY v ASC");
  sqlite3_snprintf(sizeof(label), label, "rsort[%s]: rf desc 1col", zTag);
  checkRealSortMatches(db, label,
    "SELECT v FROM rf NOT INDEXED ORDER BY v DESC",
    "SELECT v FROM rf INDEXED BY rf_ref ORDER BY v DESC");
  sqlite3_snprintf(sizeof(label), label, "rsort[%s]: rf multi asc/desc", zTag);
  checkRealSortMatches(db, label,
    "SELECT v, c2 FROM rf NOT INDEXED ORDER BY v ASC, c2 DESC",
    "SELECT v, c2 FROM rf INDEXED BY rf_ref ORDER BY v ASC, c2 DESC");
  sqlite3_snprintf(sizeof(label), label, "rsort[%s]: rf multi desc/asc", zTag);
  checkRealSortMatches(db, label,
    "SELECT v, c2 FROM rf NOT INDEXED ORDER BY v DESC, c2 ASC",
    "SELECT v, c2 FROM rf INDEXED BY rf_ref ORDER BY v DESC, c2 ASC");

  sqlite3_snprintf(sizeof(label), label, "rsort[%s]: rm int64>2^53 asc", zTag);
  checkRealSortMatches(db, label,
    "SELECT v, c2 FROM rm NOT INDEXED ORDER BY v ASC, c2 DESC",
    "SELECT v, c2 FROM rm INDEXED BY rm_ref ORDER BY v ASC, c2 DESC");
  sqlite3_snprintf(sizeof(label), label, "rsort[%s]: rm int64>2^53 desc", zTag);
  checkRealSortMatches(db, label,
    "SELECT v, c2 FROM rm NOT INDEXED ORDER BY v DESC, c2 ASC",
    "SELECT v, c2 FROM rm INDEXED BY rm_ref ORDER BY v DESC, c2 ASC");
  sqlite3_snprintf(sizeof(label), label, "rsort[%s]: rm 1col >2^53 asc", zTag);
  checkRealSortMatches(db, label,
    "SELECT v FROM rm NOT INDEXED ORDER BY v ASC",
    "SELECT v FROM rm INDEXED BY rm_v ORDER BY v ASC");

  sqlite3_snprintf(sizeof(label), label, "rsort[%s]: rnull asc nulls first", zTag);
  checkRealSortMatches(db, label,
    "SELECT v, c2 FROM rnull NOT INDEXED ORDER BY v ASC NULLS FIRST, c2 ASC",
    "SELECT v, c2 FROM rnull INDEXED BY rnull_ref ORDER BY v ASC, c2 ASC");
  sqlite3_snprintf(sizeof(label), label, "rsort[%s]: rnull asc nulls last", zTag);
  checkI64(label, dlQueryInt64(db,
    "SELECT count(*) FROM (SELECT v, c2 FROM rnull NOT INDEXED ORDER BY v ASC NULLS LAST, c2 ASC);", -1), 90);
  sqlite3_snprintf(sizeof(label), label, "rsort[%s]: rnull desc nulls first", zTag);
  checkI64(label, dlQueryInt64(db,
    "SELECT count(*) FROM (SELECT v, c2 FROM rnull NOT INDEXED ORDER BY v DESC NULLS FIRST, c2 DESC);", -1), 90);
  sqlite3_snprintf(sizeof(label), label, "rsort[%s]: rnull desc nulls last", zTag);
  checkI64(label, dlQueryInt64(db,
    "SELECT count(*) FROM (SELECT v, c2 FROM rnull NOT INDEXED ORDER BY v DESC NULLS LAST, c2 DESC);", -1), 90);
  /* Verify NULL placement for NULLS LAST / NULLS FIRST */
  check("rsort: asc nulls last ends null",
    queryIsNull(db, "SELECT v FROM (SELECT v FROM rnull NOT INDEXED ORDER BY v ASC NULLS LAST LIMIT 1 OFFSET 89)")==1);
  check("rsort: desc nulls first starts null",
    queryIsNull(db, "SELECT v FROM (SELECT v FROM rnull NOT INDEXED ORDER BY v DESC NULLS FIRST LIMIT 1)")==1);

  /* Small (insert), medium (merge), constant (diff==0), mixed fallback, CREATE INDEX */
  checkI64("rsort: small", dlQueryInt64(db,
    "SELECT count(*) FROM (SELECT v FROM rsmall ORDER BY v);", -1), 15);
  checkI64("rsort: med", dlQueryInt64(db,
    "SELECT count(*) FROM (SELECT v FROM rmed ORDER BY v DESC);", -1), 36);
  checkI64("rsort: const", dlQueryInt64(db,
    "SELECT c2 FROM rconst ORDER BY v, c2 LIMIT 1;", -1), 1);
  checkI64("rsort: mix fallback", dlQueryInt64(db,
    "SELECT count(*) FROM (SELECT v FROM rmix ORDER BY v);", -1), 6);
  check("rsort: create index real",
    dlExecSql(db, "CREATE INDEX rf_idx2 ON rf(v);")==SQLITE_OK);
  check("rsort: integrity_check",
    dlExecSql(db, "PRAGMA integrity_check;")==SQLITE_OK);

  /* Multi-col INT tie-break (covers keyKind==0 bMultiCol path) */
  checkI64("rsort: int multi tie", dlQueryInt64(db,
    "SELECT count(*) FROM (SELECT c2, id FROM rf NOT INDEXED ORDER BY c2, id DESC);", -1), 243);
}

static void testRealSorterRadix(void){
  const char *zDb = DOLTLITE_TEST_TMPDIR "/test_scan_rsort.db";
  const char *zSpillDb = DOLTLITE_TEST_TMPDIR "/test_scan_rsort_spill.db";
  sqlite3 *db = 0;

  check("rsort_mem: open", dlOpenDb(":memory:", &db, 0)==SQLITE_OK);
  runRealSorterOnDb(db, "mem");
  /* Exercise OOM fallback on aHeap alloc in vdbeSorterSortFast (>128 rows) */
  {
    int k;
    for(k=1; k<=12; k++){
      sqlite3_stmt *pQ = 0;
      gFailNextAlloc = k;
      if( sqlite3_prepare_v2(db, "SELECT v FROM rf NOT INDEXED ORDER BY v ASC;", -1, &pQ, 0)==SQLITE_OK ){
        while( sqlite3_step(pQ)==SQLITE_ROW ){}
        sqlite3_finalize(pQ);
      }
      gFailNextAlloc = 0;
    }
    checkI64("rsort_mem: post-oom ok", dlQueryInt64(db,
      "SELECT count(*) FROM (SELECT v FROM rf NOT INDEXED ORDER BY v ASC);", -1), 243);
  }
  sqlite3_close(db);

  dlTestRemoveDb(zDb);
  check("rsort_file: open", dlOpenDb(zDb, &db, 5000)==SQLITE_OK);
  runRealSorterOnDb(db, "file");
  sqlite3_close(db);
  dlTestRemoveDb(zDb);

  /* PMA spill on real sorter (covers bUsePMA path in vdbeSorterSortFast) */
  dlTestRemoveDb(zSpillDb);
  check("rsort_spill: open", dlOpenDb(zSpillDb, &db, 5000)==SQLITE_OK);
  check("rsort_spill: cache", dlExecSql(db, "PRAGMA temp_store=FILE; PRAGMA cache_size=2;")==SQLITE_OK);
  runRealSorterOnDb(db, "spill");
  check("rsort_spill: big table", dlExecSql(db,
    "CREATE TABLE rsp(id INTEGER PRIMARY KEY, v REAL, pad TEXT);"
    "WITH RECURSIVE c(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM c WHERE n<600)"
    " INSERT INTO rsp SELECT n, ((n*97)%503)*0.25 - 50.0, printf('%02500d', n) FROM c;")==SQLITE_OK);
  check("rsort_spill: big create index",
    dlExecSql(db, "CREATE INDEX rsp_idx ON rsp(v, pad);")==SQLITE_OK);
  sqlite3_close(db);
  dlTestRemoveDb(zSpillDb);
}

static void testRenderNumFastIntDouble(void){
  sqlite3 *db = 0;
  sqlite3_stmt *pStmt = 0;
  double posInf = 1e308 * 10.0;
  double negInf = -posInf;
  double zero = 0.0;
  double negZero = -zero;
  double aVals[30];
  int aDigits[] = { 17, 15, 14, 6 };
  int nVals = 0, dIdx, i;

  aVals[nVals++] = 0.0;
  aVals[nVals++] = negZero;
  aVals[nVals++] = 1.0;
  aVals[nVals++] = -1.0;
  aVals[nVals++] = 10.0;
  aVals[nVals++] = -10.0;
  aVals[nVals++] = 123456.0;
  aVals[nVals++] = -123456.0;
  aVals[nVals++] = 1e6;
  aVals[nVals++] = -1e6;
  aVals[nVals++] = 1e13;
  aVals[nVals++] = -1e13;
  aVals[nVals++] = 99999999999999.0;
  aVals[nVals++] = -99999999999999.0;
  aVals[nVals++] = 1e14;
  aVals[nVals++] = -1e14;
  aVals[nVals++] = 999999999999999.0;
  aVals[nVals++] = -999999999999999.0;
  aVals[nVals++] = 1e15;
  aVals[nVals++] = -1e15;
  aVals[nVals++] = 9007199254740992.0;
  aVals[nVals++] = -9007199254740992.0;
  aVals[nVals++] = 1e16;
  aVals[nVals++] = 1e20;
  aVals[nVals++] = 0.5;
  aVals[nVals++] = -0.25;
  aVals[nVals++] = 1e-5;
  aVals[nVals++] = 5e-324;
  aVals[nVals++] = posInf;
  aVals[nVals++] = negInf;

  check("render: open", dlOpenDb(":memory:", &db, 0)==SQLITE_OK);
  check("render: prep",
    sqlite3_prepare_v2(db, "SELECT CAST(?1 AS TEXT);", -1, &pStmt, 0)==SQLITE_OK);

  for(dIdx=0; dIdx<(int)(sizeof(aDigits)/sizeof(aDigits[0])); dIdx++){
    int nDigit = aDigits[dIdx];
    db->nFpDigit = (u8)nDigit;
    for(i=0; i<nVals; i++){
      char zRef[100];
      StrAccum acc;
      const char *zGot;
      int nGot;
      sqlite3StrAccumInit(&acc, 0, zRef, sizeof(zRef), 0);
      sqlite3_str_appendf(&acc, "%!.*g", nDigit, aVals[i]);
      zRef[acc.nChar] = 0;

      sqlite3_bind_double(pStmt, 1, aVals[i]);
      check("render: step", sqlite3_step(pStmt)==SQLITE_ROW);
      zGot = (const char*)sqlite3_column_text(pStmt, 0);
      nGot = sqlite3_column_bytes(pStmt, 0);
      if( !zGot || nGot!=acc.nChar || memcmp(zGot, zRef, (size_t)acc.nChar)!=0 ){
        fprintf(stderr, "FAIL render nDigit=%d i=%d got='%s' want='%s'\n",
                nDigit, i, zGot ? zGot : "(null)", zRef);
        check("render: match", 0);
      }else{
        nPass++;
      }
      sqlite3_reset(pStmt);
    }
  }
  sqlite3_finalize(pStmt);
  sqlite3_close(db);
}

static void testSingleLeafIndexMovetoFast(void){
  const char *zDb = DOLTLITE_TEST_TMPDIR "/test_scan_single_leaf.db";
  sqlite3 *db = 0;
  int i;

  dlTestRemoveDb(zDb);
  check("sl_seek: open", dlOpenDb(zDb, &db, 5000)==SQLITE_OK);
  check("sl_seek: schema", dlExecSql(db,
    "CREATE TABLE dfix(k INT, v INT);"
    "CREATE INDEX ifix ON dfix(k);"
    "CREATE TABLE dvar(k INT, s TEXT, v INT);"
    "CREATE INDEX ivar ON dvar(k, s);"
    "CREATE TABLE dmix(k, v INT);"
    "CREATE INDEX imix ON dmix(k);"
    "CREATE TABLE dmixv(k, s TEXT, v INT);"
    "CREATE INDEX imixv ON dmixv(k, s);"
    "CREATE TABLE dbig(k INT, v INT);"
    "CREATE INDEX ibig ON dbig(k);"
    "CREATE TABLE ddesc(k INT, v INT);"
    "CREATE INDEX idesc ON ddesc(k DESC);"
    "CREATE TABLE dwr(pk TEXT PRIMARY KEY, k, v INT) WITHOUT ROWID;"
    "CREATE INDEX iwr ON dwr(k);"
    "CREATE TABLE probes(p INT);"
  )==SQLITE_OK);

  check("sl_seek: populate", dlExecSql(db,
    "INSERT INTO dfix VALUES(0,1),(0,2),(2,3),(2,4),(5,5),(10,6);"
    "INSERT INTO dvar VALUES(0,'a',1),(0,'b',2),(2,'cc',3),(5,'ddd',4),(10,'e',5);"
    "INSERT INTO dmix VALUES(NULL,1),(0,2),(2,3),(5,4),('text',5),(X'0102',6);"
    "INSERT INTO dmixv VALUES(NULL,'n',1),(0,'a',2),(2,'b',3),('z','c',4),(X'01','d',5);"
    "INSERT INTO dbig VALUES(-9007199254740993,1),(-9007199254740992,2),"
      "(0,3),(9007199254740992,4),(9007199254740993,5),(9007199254740994,6);"
    "INSERT INTO ddesc VALUES(0,1),(2,2),(5,3),(10,4);"
    "INSERT INTO dwr VALUES('a',NULL,1),('b',NULL,1),('c',NULL,1),('d',NULL,1),"
      "('e',0,2),('f',2,3),('g','x',4),('h','y',4),('i','z',4),('j',X'01',5);"
    "INSERT INTO probes VALUES(-5),(0),(1),(2),(3),(5),(10),(99);"
  )==SQLITE_OK);

  /* Repeated seeks on fixed-key (all numeric, FIRST_BYTE set), var-key,
  ** mixed NULL+INT+TEXT+BLOB (both fixed and var), past-end, after EOF, and DESC. */
  checkI64("sl_seek: dfix join", dlQueryInt64(db,
    "SELECT sum(v) FROM probes JOIN dfix INDEXED BY ifix ON dfix.k=probes.p;", -1), 21);
  checkI64("sl_seek: dfix range >=", dlQueryInt64(db,
    "SELECT sum((SELECT count(*) FROM dfix INDEXED BY ifix WHERE k>=p)) FROM probes;", -1), 25);
  checkI64("sl_seek: dfix range <=", dlQueryInt64(db,
    "SELECT sum((SELECT count(*) FROM dfix INDEXED BY ifix WHERE k<=p)) FROM probes;", -1), 29);
  checkI64("sl_seek: dvar join", dlQueryInt64(db,
    "SELECT sum(v) FROM probes JOIN dvar INDEXED BY ivar ON dvar.k=probes.p;", -1), 15);
  checkI64("sl_seek: dmix join", dlQueryInt64(db,
    "SELECT sum(v) FROM probes JOIN dmix INDEXED BY imix ON dmix.k=probes.p;", -1), 9);
  checkI64("sl_seek: dmixv join", dlQueryInt64(db,
    "SELECT sum(v) FROM probes JOIN dmixv INDEXED BY imixv ON dmixv.k=probes.p;", -1), 5);
  checkI64("sl_seek: ddesc join", dlQueryInt64(db,
    "SELECT sum(v) FROM probes JOIN ddesc INDEXED BY idesc ON ddesc.k=probes.p;", -1), 10);
  checkI64("sl_seek: dwr short keys", dlQueryInt64(db,
    "SELECT sum(v) FROM probes JOIN dwr INDEXED BY iwr ON dwr.k=probes.p;", -1), 5);

  /* > 2^53 boundary: seeking 9007199254740992 and -9007199254740992 on a leaf
  ** that also holds 9007199254740993 / -9007199254740993 exercises prefix guard. */
  checkI64("sl_seek: dbig +2^53", dlQueryInt64(db,
    "WITH q(p) AS (VALUES(9007199254740992),(-9007199254740992),(0))"
    " SELECT sum(v) FROM q JOIN dbig INDEXED BY ibig ON dbig.k=q.p;", -1), 9);
  checkI64("sl_seek: dbig +2^53+1", dlQueryInt64(db,
    "WITH q(p) AS (VALUES(9007199254740993),(-9007199254740993))"
    " SELECT sum(v) FROM q JOIN dbig INDEXED BY ibig ON dbig.k=q.p;", -1), 6);

  /* Dirty pending mutmap fallback: uncommitted insert/delete visible during seeks */
  check("sl_seek: begin dirty", dlExecSql(db,
    "BEGIN; INSERT INTO dfix VALUES(3,100); DELETE FROM dfix WHERE k=10;")==SQLITE_OK);
  checkI64("sl_seek: dirty join", dlQueryInt64(db,
    "SELECT sum(v) FROM probes JOIN dfix INDEXED BY ifix ON dfix.k=probes.p;", -1), 115);
  check("sl_seek: rollback dirty", dlExecSql(db, "ROLLBACK;")==SQLITE_OK);

  /* Seek after hitting EOF repeatedly */
  for(i=0; i<3; i++){
    checkI64("sl_seek: post-eof", dlQueryInt64(db,
      "WITH q(p) AS (VALUES(99),(10),(99),(0),(99))"
      " SELECT sum(v) FROM q JOIN dfix INDEXED BY ifix ON dfix.k=q.p;", -1), 9);
  }

  sqlite3_close(db);
  dlTestRemoveDb(zDb);
}

/* -------------------------------------------------------------------------
** 12. Repeated stationary SortKey OP_Column, ephemeral autoindex OR-index
**     queries (including overflow keys), BtCursor cache-line-0 layout,
**     sqlite3BtreeCursorHasMoved on Prolly/Orig/fake cursors, and
**     sqlite3BtreePayloadFetchWithSize (both cold nSize==0 and warm nSize!=0).
** ------------------------------------------------------------------------- */
static void testOrIndexSortKeyAndCursorLayout(void){
  char zDb[256];
  char zStockDb[256];
  sqlite3 *db = 0;
  int i;

  /* 12a. Verify BtCursor cache-line-0 layout invariants. */
  check("layout: eState at offset 0", offsetof(BtCursor, eState)==0);
  check("layout: pCurOps in cache line 0",
        offsetof(BtCursor, pCurOps) + sizeof(void*) <= 64);
  check("layout: pOrigCursor in cache line 0",
        offsetof(BtCursor, pOrigCursor) + sizeof(void*) <= 64);
  check("hasMoved: NULL returns 0", sqlite3BtreeCursorHasMoved(0)==0);
  check("hasMoved: fake valid cursor returns 0",
        sqlite3BtreeCursorHasMoved(sqlite3BtreeFakeValidCursor())==0);
  {
    u32 amt = 99, sz = 99;
    check("fetchWithSize: NULL returns 0",
          sqlite3BtreePayloadFetchWithSize(0, &amt, &sz)==0);
  }

  snprintf(zDb, sizeof(zDb), "%s/prolly_scan_orindex_%d.db",
           DOLTLITE_TEST_TMPDIR, (int)getpid());
  snprintf(zStockDb, sizeof(zStockDb), "%s/prolly_scan_stock_%d.db",
           DOLTLITE_TEST_TMPDIR, (int)getpid());
  dlTestRemoveDb(zDb);
  dlTestRemoveDb(zStockDb);
  check("oridx: open", dlOpenDb(zDb, &db, 0)==SQLITE_OK);
  if( !db ) return;

  /* 12b. OR-index + ephemeral OpenAutoindex + stationary SortKey outer cursor. */
  check("oridx: schema", dlExecSql(db,
    "CREATE TABLE t1(a INT, b INT, c TEXT, d BLOB, e REAL);"
    "CREATE INDEX t1ac ON t1(a, c);"
    "CREATE INDEX t1ad ON t1(a DESC, b);"
    "CREATE TABLE x1(p INT, q INT);"
    "CREATE TABLE x2(u INT);"
    "CREATE TABLE x3(v INT);"
    "BEGIN;")==SQLITE_OK);
  for(i=1; i<=80; i++){
    char zSql[256];
    snprintf(zSql, sizeof(zSql),
      "INSERT INTO t1 VALUES(%d, %d, 's%03d', X'%04x', %d.5);"
      "INSERT INTO x1 VALUES(%d, %d);",
      i%20, i%10, i, i, i, i%20, i%10);
    check("oridx: seed t1/x1", dlExecSql(db, zSql)==SQLITE_OK);
  }
  check("oridx: seed x2/x3", dlExecSql(db,
    "INSERT INTO x2 VALUES(1),(3),(5),(7),(9);"
    "INSERT INTO x3 VALUES(2),(3),(6),(7),(11);"
    "INSERT INTO t1 VALUES(NULL, 1, NULL, NULL, NULL);"
    "COMMIT;")==SQLITE_OK);

  /* Query using ephemeral autoindex + stationary SortKey OP_Column repeated
  ** across every inner iteration; compare against NOT INDEXED full scan. */
  {
    const char *zQIdx =
      "SELECT count(*) FROM t1, x1, x2, x3 "
      "WHERE t1.a=x1.p AND t1.b=x1.q "
      "AND (t1.a=x2.u OR t1.a=x3.v);";
    const char *zQScan =
      "SELECT count(*) FROM t1 NOT INDEXED, x1 NOT INDEXED, x2, x3 "
      "WHERE t1.a=x1.p AND t1.b=x1.q "
      "AND (t1.a=x2.u OR t1.a=x3.v);";
    i64 cIdx = dlQueryInt64(db, zQIdx, -1);
    i64 cScan = dlQueryInt64(db, zQScan, -2);
    checkI64("oridx: indexed == scan", cIdx, cScan);
    check("oridx: non-zero count", cIdx > 0);
  }

  /* 12c. Multi-access stationary SortKey covering index: 1st (SortKey),
  ** 2nd (reconstruct+cache), 3rd+ (cache hit), plus typeof() / OP_IsType. */
  {
    const char *zQ =
      "SELECT sum(t1.a + t1.a + t1.a + length(t1.c) + (typeof(t1.a)='integer') "
      "           + (typeof(t1.c)='text')) "
      "FROM t1 INDEXED BY t1ac WHERE t1.a BETWEEN 1 AND 15;";
    const char *zRef =
      "SELECT sum(t1.a + t1.a + t1.a + length(t1.c) + (typeof(t1.a)='integer') "
      "           + (typeof(t1.c)='text')) "
      "FROM t1 NOT INDEXED WHERE t1.a BETWEEN 1 AND 15;";
    checkI64("sortkey multi-col: indexed == ref",
             dlQueryInt64(db, zQ, -1), dlQueryInt64(db, zRef, -2));
    checkI64("sortkey desc multi-col",
             dlQueryInt64(db,
               "SELECT sum(a+b+a+b) FROM t1 INDEXED BY t1ad WHERE a>=5;", -1),
             dlQueryInt64(db,
               "SELECT sum(a+b+a+b) FROM t1 NOT INDEXED WHERE a>=5;", -2));
  }

  /* 12d. Large overflow keys (>4KB) on ephemeral autoindex (OP_IdxGT/GE/LT/LE
  ** overflow helper doltliteVdbeIdxKeyCompareOverflow) AND Prolly index. */
  check("ovf_idx: setup", dlExecSql(db,
    "CREATE TABLE ovf_a(k TEXT, v INT);"
    "CREATE TABLE ovf_b(k TEXT, w INT);"
    "INSERT INTO ovf_a VALUES"
    " (printf('k1_%05000d', 1), 10),"
    " (printf('k2_%05000d', 2), 20),"
    " (printf('k3_%05000d', 3), 30);"
    "INSERT INTO ovf_b VALUES"
    " (printf('k1_%05000d', 1), 100),"
    " (printf('k2_%05000d', 2), 200),"
    " (printf('k4_%05000d', 4), 400);")==SQLITE_OK);
  {
    const char *zOvfAuto =
      "SELECT sum(ovf_a.v + ovf_b.w) FROM ovf_a JOIN ovf_b ON ovf_a.k=ovf_b.k;";
    check("ovf_idx: uses OpenAutoindex",
          explainHasOpcode(db, zOvfAuto, "OpenAutoindex")==1);
    checkI64("ovf_idx: autoindex join sum", dlQueryInt64(db, zOvfAuto, -1), 330);
    check("ovf_idx: create prolly idx",
          dlExecSql(db, "CREATE INDEX ovf_ak ON ovf_a(k);")==SQLITE_OK);
    checkI64("ovf_idx: prolly idx range",
             dlQueryInt64(db,
               "SELECT sum(v) FROM ovf_a INDEXED BY ovf_ak "
               "WHERE k>=printf('k1_%05000d', 1) AND k<=printf('k2_%05000d', 2);", -1),
             30);
  }

  /* 12e. TEMP table (origBtreeVtOps) exercises origCursor paths for
  ** HasMoved, PayloadFetchWithSize (nSize==0 cold & nSize!=0 warm, plus
  ** overflow row), IntegerKey, SqlRowid, PayloadSize, Payload, PayloadFetch. */
  check("orig_cur: temp table", dlExecSql(db,
    "CREATE TEMP TABLE tt(id INTEGER PRIMARY KEY, big TEXT);"
    "INSERT INTO tt VALUES(1, 'hello'), (2, printf('%06000d', 2)), (3, 'world');"
    "CREATE INDEX temp.tt_big ON tt(big);")==SQLITE_OK);
  checkI64("orig_cur: temp idx query",
           dlQueryInt64(db,
             "SELECT sum(id) FROM temp.tt INDEXED BY tt_big WHERE big>='a';", -1),
           4);

  /* Direct BtCursor API probe on BOTH main (Prolly) and temp (Orig) btrees. */
  sqlite3_mutex_enter(db->mutex);
  sqlite3BtreeEnterAll(db);
  {
    int iDb;
    for(iDb=0; iDb<2; iDb++){
      Btree *pBt = db->aDb[iDb].pBt;
      Table *pTab = sqlite3FindTable(db, iDb==0 ? "t1" : "tt",
                                     iDb==0 ? "main" : "temp");
      BtCursor *pC1 = 0, *pC2 = 0;
      int res = 0, rc;
      u32 amt1 = 0, sz1 = 0, amt2 = 0, sz2 = 0;
      const void *p1 = 0, *p2 = 0;
      u8 buf[32];
      char tag[32];
      sqlite3_snprintf(sizeof(tag), tag, iDb==0 ? "prolly" : "orig");
      check(tag, pBt!=0 && pTab!=0);
      if( !pBt || !pTab ) continue;
      pC1 = sqlite3_malloc(sqlite3BtreeCursorSize());
      pC2 = sqlite3_malloc(sqlite3BtreeCursorSize());
      check(tag, pC1!=0 && pC2!=0);
      if( !pC1 || !pC2 ){
        sqlite3_free(pC1);
        sqlite3_free(pC2);
        continue;
      }
      rc = sqlite3BtreeBeginTrans(pBt, 1, 0);
      check(tag, rc==SQLITE_OK);
      sqlite3BtreeCursorZero(pC1);
      sqlite3BtreeCursorZero(pC2);
      rc = sqlite3BtreeCursor(pBt, pTab->tnum, BTREE_WRCSR, 0, pC1);
      check(tag, rc==SQLITE_OK);
      rc = sqlite3BtreeCursor(pBt, pTab->tnum, BTREE_WRCSR, 0, pC2);
      check(tag, rc==SQLITE_OK);
      /* Before positioning: HasMoved must be true (CURSOR_INVALID). */
      check(tag, sqlite3BtreeCursorHasMoved(pC1)!=0);

      rc = sqlite3BtreeFirst(pC1, &res);
      check(tag, rc==SQLITE_OK && res==0);
      check(tag, sqlite3BtreeCursorHasMoved(pC1)==0);
      check(tag, sqlite3BtreeIntegerKey(pC1) >= 1);
      check(tag, sqlite3BtreeSqlRowid(pC1) == sqlite3BtreeIntegerKey(pC1));

      /* 1st PayloadFetchWithSize: cold (Prolly slow / Orig info.nSize==0). */
      p1 = sqlite3BtreePayloadFetchWithSize(pC1, &amt1, &sz1);
      check(tag, p1!=0 && sz1>0 && amt1>0 && amt1<=sz1);
      /* 2nd PayloadFetchWithSize on same row: warm (Prolly cached / Orig nSize!=0). */
      p2 = sqlite3BtreePayloadFetchWithSize(pC1, &amt2, &sz2);
      check(tag, p2!=0 && sz2==sz1 && amt2==amt1);
      check(tag, sqlite3BtreePayloadSize(pC1)==sz1);
      {
        u32 amt3 = 0;
        const void *p3 = sqlite3BtreePayloadFetch(pC1, &amt3);
        check(tag, p3!=0 && amt3==amt1);
      }
      memset(buf, 0, sizeof(buf));
      check(tag, sqlite3BtreePayload(pC1, 0, amt1<sizeof(buf)?amt1:sizeof(buf), buf)==SQLITE_OK);
      check(tag, memcmp(buf, p1, amt1<sizeof(buf)?amt1:sizeof(buf))==0);

      /* Advance to row 2 (for temp.tt this is the 6000-byte overflow row!). */
      rc = sqlite3BtreeNext(pC1, 0);
      check(tag, rc==SQLITE_OK);
      p1 = sqlite3BtreePayloadFetchWithSize(pC1, &amt1, &sz1);
      check(tag, p1!=0 && sz1>0 && amt1>0 && amt1<=sz1);
      if( iDb==1 ){
        check("orig: overflow row amt < sz", amt1 < sz1 && sz1 > 5000);
      }

      /* Mutate via pC2 so pC1 moves (CURSOR_REQUIRESEEK) -> HasMoved != 0. */
      rc = sqlite3BtreeFirst(pC2, &res);
      check(tag, rc==SQLITE_OK && res==0);
      rc = sqlite3BtreeDelete(pC2, 0);
      check(tag, rc==SQLITE_OK);
      check(tag, sqlite3BtreeCursorHasMoved(pC1)!=0);

      sqlite3BtreeCloseCursor(pC2);
      sqlite3BtreeCloseCursor(pC1);
      sqlite3_free(pC2);
      sqlite3_free(pC1);
      sqlite3BtreeRollback(pBt, SQLITE_OK, 0);
    }
  }
  sqlite3BtreeLeaveAll(db);
  sqlite3_mutex_leave(db->mutex);

  /* 12f. OOM during OP_IdxGT overflow comparison and stationary SortKey fallback. */
  {
    int failAt;
    int hitOom = 0;
    for(failAt=1; failAt<=40; failAt++){
      int rc;
      gFailNextAlloc = failAt;
      rc = stepErrorCode(db,
        "SELECT count(*) FROM ovf_a JOIN ovf_b ON ovf_a.k=ovf_b.k;");
      gFailNextAlloc = 0;
      if( rc==SQLITE_NOMEM ){
        hitOom = 1;
      }else if( rc==SQLITE_DONE ){
        break;
      }
    }
    check("oridx_oom: hit NOMEM and recovered", hitOom);
    checkI64("oridx_oom: intact after OOM",
             dlQueryInt64(db,
               "SELECT sum(ovf_a.v + ovf_b.w) FROM ovf_a JOIN ovf_b ON ovf_a.k=ovf_b.k;",
               -1),
             330);
  }

  /* 12g. OP_IdxGT fallback to PayloadFetchWithSize under OOM (NOCASE + NUL
  ** forces Prolly CachedIndexKeyCompare -> SQLITE_NOTFOUND, then OOM hits
  ** pPay==0 -> SQLITE_NOMEM cleanly). */
  check("idx_oom: setup", dlExecSql(db,
    "CREATE TABLE tn(id INT PRIMARY KEY, s TEXT COLLATE NOCASE);"
    "CREATE INDEX tns ON tn(s);"
    "INSERT INTO tn VALUES(1, 'a'||char(0)||'b'), (2, 'a'||char(0)||'c'),"
    " (3, 'b'||char(0)||'d');")==SQLITE_OK);
  {
    int failAt;
    int hitOom = 0;
    for(failAt=1; failAt<=30; failAt++){
      int rc;
      gFailNextAlloc = failAt;
      rc = stepErrorCode(db,
        "SELECT id FROM tn INDEXED BY tns "
        "WHERE s>=('a'||char(0)||'a') AND s<=('b'||char(0)||'z');");
      gFailNextAlloc = 0;
      if( rc==SQLITE_NOMEM ){
        hitOom = 1;
      }else if( rc==SQLITE_DONE ){
        break;
      }
    }
    check("idx_oom: hit NOMEM and recovered", hitOom);
    checkI64("idx_oom: exact rows after OOM",
             dlQueryInt64(db,
               "SELECT count(*) FROM tn INDEXED BY tns "
               "WHERE s>=('a'||char(0)||'a') AND s<=('b'||char(0)||'z');", -1),
             3);
  }

  sqlite3_close(db);
  dlTestRemoveDb(zDb);
  dlTestRemoveDb(zStockDb);
}

static void udfAggStep(sqlite3_context *ctx, int argc, sqlite3_value **argv){
  int *pSum = (int*)sqlite3_aggregate_context(ctx, (int)sizeof(int));
  (void)argc;
  if( pSum && sqlite3_value_type(argv[0])!=SQLITE_NULL ){
    *pSum += sqlite3_value_bytes(argv[0]);
  }
}
static void udfAggFinal(sqlite3_context *ctx){
  int *pSum = (int*)sqlite3_aggregate_context(ctx, 0);
  sqlite3_result_int(ctx, pSum ? *pSum : 0);
}

static int w3bQueryRow(sqlite3 *db, const char *zSql, char *zBuf, int nBuf){
  sqlite3_stmt *pStmt = 0;
  int rc = sqlite3_prepare_v2(db, zSql, -1, &pStmt, 0);
  int pos = 0, i, nCol;
  zBuf[0] = 0;
  if( rc!=SQLITE_OK ) return rc;
  rc = sqlite3_step(pStmt);
  if( rc==SQLITE_ROW ){
    nCol = sqlite3_column_count(pStmt);
    for(i=0; i<nCol && pos<nBuf-1; i++){
      const char *z = (const char*)sqlite3_column_text(pStmt, i);
      if( i>0 && pos<nBuf-1 ) zBuf[pos++] = '|';
      sqlite3_snprintf(nBuf - pos, zBuf + pos, "%s", z ? z : "<NULL>");
      pos += (int)strlen(zBuf + pos);
    }
    rc = SQLITE_OK;
  }else if( rc==SQLITE_DONE ){
    rc = SQLITE_OK;
  }
  sqlite3_finalize(pStmt);
  return rc;
}

static void testWave3bDdlAndSingleLeafAndEphemAgg(void){
  const char *zDb = DOLTLITE_TEST_TMPDIR "/test_prolly_wave3b.db";
  sqlite3 *db = 0;
  char aBuf[512], bBuf[512];

  dlTestRemoveDb(zDb);
  check("w3b: open", sqlite3_open(zDb, &db)==SQLITE_OK);

  /* 1. In-place DDL tnum remap + unchanged schemaHash reuse + ALTER/DROP. */
  check("w3b: ddl create t1..t3", dlExecSql(db,
    "CREATE TABLE t1(id INTEGER PRIMARY KEY, a INT, s TEXT);"
    "CREATE INDEX t1_a ON t1(a, s);"
    "INSERT INTO t1 VALUES(1, 10, 'alpha'), (2, 20, 'beta');"
    "CREATE TABLE t2(k TEXT PRIMARY KEY, v INT) WITHOUT ROWID;"
    "CREATE INDEX t2_v ON t2(v);"
    "INSERT INTO t2 VALUES('k1', 100), ('k2', 200);"
    "CREATE TABLE t3(id INTEGER PRIMARY KEY AUTOINCREMENT, x TEXT);"
    "INSERT INTO t3(x) VALUES('one'), ('two');"
    "CREATE VIEW v1 AS SELECT a, s FROM t1 WHERE a>=10;"
    "CREATE INDEX t1_s ON t1(s);")==SQLITE_OK);
  checkI64("w3b: ddl t1 count", dlQueryInt64(db, "SELECT count(*) FROM t1 INDEXED BY t1_a WHERE a>=10;", -1), 2);
  checkI64("w3b: ddl t2 sum", dlQueryInt64(db, "SELECT sum(v) FROM t2 INDEXED BY t2_v WHERE v>=100;", -1), 300);
  checkI64("w3b: ddl t3 seq", dlQueryInt64(db, "SELECT seq FROM sqlite_sequence WHERE name='t3';", -1), 2);
  checkI64("w3b: ddl v1 count", dlQueryInt64(db, "SELECT count(*) FROM v1;", -1), 2);

  /* ALTER TABLE exercises schemaHash mismatch + re-canonicalization + remap,
  ** including non-canonical whitespace SQL where addColOffset shifts or falls back. */
  check("w3b: alter add col", dlExecSql(db,
    "ALTER TABLE t1 ADD COLUMN z TEXT DEFAULT 'hi';"
    "ALTER TABLE t1 RENAME TO t1r;")==SQLITE_OK);
  check("w3b: alter data",
    w3bQueryRow(db, "SELECT s||':'||z FROM t1r INDEXED BY t1_a WHERE a=20;", aBuf, sizeof(aBuf))==SQLITE_OK
    && strcmp(aBuf, "beta:hi")==0);
  check("w3b: noncanon addColOffset sync", dlExecSql(db,
    "CREATE TABLE  t_nc1 ( a   INT ,  b   TEXT );"
    "INSERT INTO t_nc1 VALUES(1, 'x');"
    "ALTER TABLE t_nc1 ADD COLUMN c INT DEFAULT 7;"
    "CREATE TABLE  t_nc2 ( k  INT  PRIMARY KEY )  WITHOUT  ROWID;"
    "INSERT INTO t_nc2 VALUES(2);"
    "ALTER TABLE t_nc2 ADD COLUMN v INT DEFAULT 9;"
    "CREATE INDEX t_nc1_z ON t_nc1(b);"
    "CREATE INDEX t_nc1_a ON t_nc1(a);")==SQLITE_OK);
  check("w3b: noncanon alter values",
    w3bQueryRow(db, "SELECT a,b,c FROM t_nc1;", aBuf, sizeof(aBuf))==SQLITE_OK
    && strcmp(aBuf, "1|x|7")==0
    && w3bQueryRow(db, "SELECT k,v FROM t_nc2;", bBuf, sizeof(bBuf))==SQLITE_OK
    && strcmp(bBuf, "2|9")==0);
  check("w3b: drop view/idx/tab", dlExecSql(db,
    "DROP VIEW v1; DROP INDEX t1_s; DROP TABLE t3; DROP TABLE t_nc1; DROP TABLE t_nc2;")==SQLITE_OK);
  check("w3b: integrity after ddl",
    w3bQueryRow(db, "PRAGMA integrity_check;", aBuf, sizeof(aBuf))==SQLITE_OK
    && strcmp(aBuf, "ok")==0);

  /* Fallback paths for commitPhaseTwoRemapSchemaInPlace:
  ** writable_schema, PRAGMA schema_version, virtual table, ATTACH (nDb>2). */
  check("w3b: writable_schema fallback", dlExecSql(db,
    "PRAGMA writable_schema=ON;"
    "CREATE TABLE t_ws(id INT);"
    "PRAGMA writable_schema=OFF;")==SQLITE_OK);
  check("w3b: schema_version fallback", dlExecSql(db,
    "PRAGMA schema_version=999;"
    "CREATE TABLE t_sv(id INT);")==SQLITE_OK);
  check("w3b: attach nDb>2 fallback", dlExecSql(db,
    "ATTACH ':memory:' AS aux;"
    "CREATE TABLE t_aux(id INT);"
    "DETACH aux;")==SQLITE_OK);
  check("w3b: vtab fallback", dlExecSql(db,
    "CREATE VIRTUAL TABLE vt1 USING fts5(body);"
    "INSERT INTO vt1 VALUES('hello world');"
    "CREATE TABLE t_after_vt(id INT);"
    "DROP TABLE vt1;")==SQLITE_OK);
  check("w3b: integrity after fallbacks",
    w3bQueryRow(db, "PRAGMA integrity_check;", aBuf, sizeof(aBuf))==SQLITE_OK
    && strcmp(aBuf, "ok")==0);

  /* 2. Direct tableMovetoSingleLeafInt probe (hit, miss <first, between, >last,
  ** non-autocommit recordAppendSeekFloor, and pending-mutation fallback). */
  check("w3b: single-leaf tbl setup", dlExecSql(db,
    "CREATE TABLE sl_t(id INTEGER PRIMARY KEY, val TEXT);"
    "INSERT INTO sl_t VALUES(10,'a'),(20,'b'),(30,'c'),(40,'d'),(50,'e');")==SQLITE_OK);
  sqlite3_mutex_enter(db->mutex);
  sqlite3BtreeEnterAll(db);
  {
    Btree *pBt = db->aDb[0].pBt;
    Table *pTab = sqlite3FindTable(db, "sl_t", "main");
    BtCursor *pCur = sqlite3_malloc(sqlite3BtreeCursorSize());
    int res = 0;
    check("w3b: sl_t lookup", pBt!=0 && pTab!=0 && pCur!=0);
    if( pBt && pTab && pCur ){
      sqlite3BtreeCursorZero(pCur);
      check("w3b: sl_t begin", sqlite3BtreeBeginTrans(pBt, 0, 0)==SQLITE_OK);
      check("w3b: sl_t open", sqlite3BtreeCursor(pBt, pTab->tnum, 0, 0, pCur)==SQLITE_OK);
      /* Prime single leaf via First, then probe single-leaf fast path. */
      check("w3b: sl_t first", sqlite3BtreeFirst(pCur, &res)==SQLITE_OK && res==0);
      check("w3b: sl_t hit 10", sqlite3BtreeTableMoveto(pCur, 10, 0, &res)==SQLITE_OK && res==0 && sqlite3BtreeIntegerKey(pCur)==10);
      check("w3b: sl_t hit 30", sqlite3BtreeTableMoveto(pCur, 30, 0, &res)==SQLITE_OK && res==0 && sqlite3BtreeIntegerKey(pCur)==30);
      check("w3b: sl_t hit 50", sqlite3BtreeTableMoveto(pCur, 50, 0, &res)==SQLITE_OK && res==0 && sqlite3BtreeIntegerKey(pCur)==50);
      check("w3b: sl_t miss <first", sqlite3BtreeTableMoveto(pCur, 5, 0, &res)==SQLITE_OK && res==1 && sqlite3BtreeIntegerKey(pCur)==10);
      check("w3b: sl_t miss mid", sqlite3BtreeTableMoveto(pCur, 25, 0, &res)==SQLITE_OK && res==1 && sqlite3BtreeIntegerKey(pCur)==30);
      check("w3b: sl_t miss >last", sqlite3BtreeTableMoveto(pCur, 60, 0, &res)==SQLITE_OK && res==-1 && sqlite3BtreeIntegerKey(pCur)==50);
      sqlite3BtreeCloseCursor(pCur);
      sqlite3BtreeCommit(pBt);
    }
    sqlite3_free(pCur);
  }
  sqlite3BtreeLeaveAll(db);
  sqlite3_mutex_leave(db->mutex);
  /* Non-autocommit >last miss (hits recordAppendSeekFloor) + pending fallback. */
  check("w3b: sl_t txn miss+mut", dlExecSql(db,
    "BEGIN;"
    "SELECT count(*) FROM sl_t WHERE id IN (10, 60);"
    "INSERT INTO sl_t VALUES(60, 'f');"
    "COMMIT;")==SQLITE_OK);
  checkI64("w3b: sl_t count after insert", dlQueryInt64(db, "SELECT count(*) FROM sl_t WHERE id=60;", -1), 1);

  /* 3. Variable-length indexMovetoSingleLeafInt1, 9B SORTKEY_NUM compare,
  ** iField==0||1 SortKey extraction, trailing-rowid IdxRowid, and mixed types. */
  check("w3b: varlen+fp+star setup", dlExecSql(db,
    "CREATE TABLE d1(beta INT, content TEXT, rate REAL, bin BLOB);"
    "CREATE INDEX d1_bc ON d1(beta, content);"
    "CREATE INDEX d1_bb ON d1(beta, bin);"
    "CREATE INDEX d1_desc ON d1(beta, content DESC);"
    "CREATE TABLE d2(beta INT, content TEXT, rate REAL, bin BLOB);"
    "CREATE INDEX d2_b ON d2(beta);"
    "INSERT INTO d1 VALUES"
    " (1, 'c-01', 1.5, X'0102'),"
    " (2, '', 2.25, X'0003'),"
    " (2, 'c-02-z', 3.75, X'AABBCC'),"
    " (3, NULL, 4.0, X''),"
    " (4, 'nul'||char(0)||'mid', 5.5, X'FFEE'),"
    " (9007199254740992, 'pow53', 6.0, X'11'),"
    " (9007199254740993, 'pow53p1', 7.0, X'22');"
    "INSERT INTO d2 VALUES"
    " (1, 't-01', 10.5, X'1020'),"
    " (2, 't-02-a', 20.25, X'0001'),"
    " (2, 't-02-z', 30.75, X'CAFE'),"
    " (3, NULL, 40.0, X''),"
    " (4, 't-04', 50.5, X'BEEF');"
    "CREATE TABLE fact(k1 INT, k2 INT);"
    "INSERT INTO fact VALUES (0,0),(1,1),(2,2),(3,3),(4,4),(99,99),"
    " (9007199254740992,1),(9007199254740993,1);"
    "CREATE TABLE fp_t(a, b);"
    "CREATE INDEX fp_ab ON fp_t(a, b);"
    "INSERT INTO fp_t VALUES"
    " (NULL, 1.0), (1, 10), (1.5, 2.5), (2.25, NULL), (3.5, 4.5),"
    " ('str', 9.0), (X'AA', 10.0);")==SQLITE_OK);

  /* Multi-aggregate join: exercises reused temp reg + OP_CollSeq + zero-copy
  ** SortKey TEXT/BLOB + table row TEXT/BLOB + trailing-rowid OP_IdxRowid. */
  {
    const char *zStar =
      "SELECT count(*), max(d1.content), min(d2.content), "
      "       sum(d1.rate), avg(d2.rate), total(d1.rate), count(d1.content) "
      "FROM fact, d1 INDEXED BY d1_bc, d2 INDEXED BY d2_b "
      "WHERE fact.k1=d1.beta AND fact.k2=d2.beta;";
    const char *zStarRef =
      "SELECT count(*), max(d1.content), min(d2.content), "
      "       sum(d1.rate), avg(d2.rate), total(d1.rate), count(d1.content) "
      "FROM fact NOT INDEXED, d1 NOT INDEXED, d2 NOT INDEXED "
      "WHERE fact.k1=d1.beta AND fact.k2=d2.beta;";
    check("w3b: star agg indexed == ref",
      w3bQueryRow(db, zStar, aBuf, sizeof(aBuf))==SQLITE_OK
      && w3bQueryRow(db, zStarRef, bBuf, sizeof(bBuf))==SQLITE_OK
      && strcmp(aBuf, bBuf)==0);
  }
  /* Covering BLOB aggregate + DESC index fallback. */
  check("w3b: blob agg indexed == ref",
    w3bQueryRow(db,
      "SELECT hex(max(d1.bin)), hex(min(d2.bin)) "
      "FROM fact, d1 INDEXED BY d1_bb, d2 INDEXED BY d2_b "
      "WHERE fact.k1=d1.beta AND fact.k2=d2.beta;", aBuf, sizeof(aBuf))==SQLITE_OK
    && w3bQueryRow(db,
      "SELECT hex(max(d1.bin)), hex(min(d2.bin)) "
      "FROM fact NOT INDEXED, d1 NOT INDEXED, d2 NOT INDEXED "
      "WHERE fact.k1=d1.beta AND fact.k2=d2.beta;", bBuf, sizeof(bBuf))==SQLITE_OK
    && strcmp(aBuf, bBuf)==0);
  check("w3b: desc index max",
    w3bQueryRow(db, "SELECT max(content) FROM d1 INDEXED BY d1_desc WHERE beta=2;", aBuf, sizeof(aBuf))==SQLITE_OK
    && strcmp(aBuf, "c-02-z")==0);
  /* Wide int 2^53 and 2^53+1 must not falsely match each other! */
  check("w3b: wide int exact 2^53",
    w3bQueryRow(db, "SELECT content FROM d1 INDEXED BY d1_bc WHERE beta=9007199254740992;", aBuf, sizeof(aBuf))==SQLITE_OK
    && strcmp(aBuf, "pow53")==0);
  check("w3b: wide int exact 2^53+1",
    w3bQueryRow(db, "SELECT content FROM d1 INDEXED BY d1_bc WHERE beta=9007199254740993;", aBuf, sizeof(aBuf))==SQLITE_OK
    && strcmp(aBuf, "pow53p1")==0);

  /* fp_t: 9B SORTKEY_NUM compare with mixed types (NULL < NUM < TEXT/BLOB),
  ** mixed-type single-leaf indexMovetoSingleLeafInt1 (IN probes),
  ** multi-agg same-reg OP_AggStep, and non-SEEKEQ SeekGE+IdxGT miss. */
  check("w3b: fp between + istype",
    w3bQueryRow(db,
      "SELECT sum(a), sum(b), sum(typeof(a)='real'), sum(typeof(b)='real'), "
      "       sum(b IS NULL) "
      "FROM fp_t INDEXED BY fp_ab WHERE a BETWEEN 1 AND 3.5;", aBuf, sizeof(aBuf))==SQLITE_OK
    && w3bQueryRow(db,
      "SELECT sum(a), sum(b), sum(typeof(a)='real'), sum(typeof(b)='real'), "
      "       sum(b IS NULL) "
      "FROM fp_t NOT INDEXED WHERE a BETWEEN 1 AND 3.5;", bBuf, sizeof(bBuf))==SQLITE_OK
    && strcmp(aBuf, bBuf)==0);
  check("w3b: fp mixed-type single-leaf IN",
    w3bQueryRow(db,
      "SELECT count(*), sum(b) FROM fp_t INDEXED BY fp_ab WHERE a IN (0, 1, 2, 99);",
      aBuf, sizeof(aBuf))==SQLITE_OK
    && w3bQueryRow(db,
      "SELECT count(*), sum(b) FROM fp_t NOT INDEXED WHERE a IN (0, 1, 2, 99);",
      bBuf, sizeof(bBuf))==SQLITE_OK
    && strcmp(aBuf, bBuf)==0);
  /* Zero-value mixed-type single-leaf (NULL + INT + TEXT, no REAL) hits
  ** indexMovetoSingleLeafInt1's generic mixed-first-byte binary search. */
  check("w3b: mx_t mixed zero-val single-leaf", dlExecSql(db,
    "CREATE TABLE mx_t(a, b);"
    "CREATE INDEX mx_ab ON mx_t(a, b);"
    "INSERT INTO mx_t VALUES (NULL, 1), (1, 10), (3, 30), ('z', 99);")==SQLITE_OK);
  check("w3b: mx_t IN probes",
    w3bQueryRow(db,
      "SELECT count(*), sum(b) FROM mx_t INDEXED BY mx_ab WHERE a IN (0, 1, 2, 3, 99);",
      aBuf, sizeof(aBuf))==SQLITE_OK
    && w3bQueryRow(db,
      "SELECT count(*), sum(b) FROM mx_t NOT INDEXED WHERE a IN (0, 1, 2, 3, 99);",
      bBuf, sizeof(bBuf))==SQLITE_OK
    && strcmp(aBuf, bBuf)==0);
  /* DISTINCT/MIN omits OPFLAG_SEEKEQ so SeekGE+IdxGT fusion handles r.eqSeen==0. */
  checkI64("w3b: non-seekeq distinct miss",
    dlQueryInt64(db, "SELECT count(*) FROM (SELECT DISTINCT content FROM d1 INDEXED BY d1_bc WHERE beta=99);", -1), 0);
  check("w3b: multi-agg same-col + non-seekeq miss",
    w3bQueryRow(db,
      "SELECT min(content), max(content), count(content) "
      "FROM d1 INDEXED BY d1_bc WHERE beta BETWEEN 1 AND 4;", aBuf, sizeof(aBuf))==SQLITE_OK
    && w3bQueryRow(db,
      "SELECT min(content), max(content), count(content) "
      "FROM d1 NOT INDEXED WHERE beta BETWEEN 1 AND 4;", bBuf, sizeof(bBuf))==SQLITE_OK
    && strcmp(aBuf, bBuf)==0);
  {
    sqlite3_stmt *pStmt = 0;
    check("w3b: non-seekeq SeekGE+IdxGT prep",
      sqlite3_prepare_v2(db,
        "SELECT count(*) FROM d1 INDEXED BY d1_bc WHERE beta>=?1 AND beta<=?1;",
        -1, &pStmt, 0)==SQLITE_OK && pStmt!=0);
    if( pStmt ){
      sqlite3_bind_int(pStmt, 1, 99);
      check("w3b: non-seekeq miss", sqlite3_step(pStmt)==SQLITE_ROW && sqlite3_column_int(pStmt, 0)==0);
      sqlite3_reset(pStmt);
      sqlite3_bind_int(pStmt, 1, 2);
      check("w3b: non-seekeq hit", sqlite3_step(pStmt)==SQLITE_ROW && sqlite3_column_int(pStmt, 0)==2);
      sqlite3_finalize(pStmt);
    }
  }

  /* Non-whitelisted UDF aggregate + window function (OP_AggInverse). */
  check("w3b: register udf agg",
        sqlite3_create_function(db, "my_agg", 1, SQLITE_UTF8, 0,
                                0, udfAggStep, udfAggFinal)==SQLITE_OK);
  checkI64("w3b: udf agg covering",
           dlQueryInt64(db, "SELECT my_agg(content) FROM d1 INDEXED BY d1_bc WHERE beta BETWEEN 1 AND 4;", -1),
           dlQueryInt64(db, "SELECT my_agg(content) FROM d1 NOT INDEXED WHERE beta BETWEEN 1 AND 4;", -2));
  check("w3b: window agg inverse",
    w3bQueryRow(db,
      "SELECT group_concat(m, ',') FROM ("
      "  SELECT max(content) OVER (ORDER BY beta, content ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS m "
      "  FROM d1 INDEXED BY d1_bc WHERE beta BETWEEN 1 AND 4"
      ");", aBuf, sizeof(aBuf))==SQLITE_OK
    && w3bQueryRow(db,
      "SELECT group_concat(m, ',') FROM ("
      "  SELECT max(content) OVER (ORDER BY beta, content ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS m "
      "  FROM d1 NOT INDEXED WHERE beta BETWEEN 1 AND 4"
      ");", bBuf, sizeof(bBuf))==SQLITE_OK
    && strcmp(aBuf, bBuf)==0);

  sqlite3_close(db);
  dlTestRemoveDb(zDb);
}

static int w4AbsentAlwaysNull(void *pCtx, int iCol){
  (void)pCtx; (void)iCol;
  return 1;
}
static int w4AbsentNeverNull(void *pCtx, int iCol){
  (void)pCtx; (void)iCol;
  return 0;
}

static void testWave4DiffRecordsFastPath(void){
  int eq = 0, rc;
  /* 1. Cross-width equal ints, +0.0 vs -0.0, int vs real, text vs blob. */
  static const u8 rIntZeroShort[] = { 2, 8 };
  static const u8 rIntZero1B[]    = { 2, 1, 0x00 };
  static const u8 rIntOneShort[]  = { 2, 9 };
  static const u8 rIntOne2B[]     = { 2, 2, 0x00, 0x01 };
  static const u8 rIntTwo1B[]     = { 2, 1, 0x02 };
  static const u8 rPosZero[]      = { 2, 7, 0,0,0,0,0,0,0,0 };
  static const u8 rNegZero[]      = { 2, 7, 0x80,0,0,0,0,0,0,0 };
  static const u8 rRealOne[]      = { 2, 7, 0x3f,0xf0,0,0,0,0,0,0 };
  static const u8 rTxtAbc[]       = { 2, 19, 'a','b','c' };
  static const u8 rBlobAbc[]      = { 2, 18, 'a','b','c' };
  static const u8 rPrefDiffA[]    = { 4, 1, 1, 19, 10, 20, 'a','b','c' };
  static const u8 rPrefDiffB[]    = { 4, 1, 2, 19, 10, 0, 21, 'x','y','z' };
  static const u8 rPrefDiffC[]    = { 4, 1, 2, 19, 10, 0, 20, 'a','b','c' };
  static const u8 rShort1[]       = { 2, 1, 7 };
  static const u8 rLongNull[]     = { 3, 1, 0, 7 };
  static const u8 rLongNonNull[]  = { 3, 1, 9, 7 };
  static const u8 rBadSt10[]      = { 3, 1, 10, 7 };
  static const u8 rBadSt11[]      = { 3, 1, 11, 7 };
  static const u8 rBadTrunc[]     = { 3, 1, 19, 7, 'a' };
  static const u8 rBadExtra[]     = { 3, 1, 15, 7, 'a', 'z' };
  static const u8 rBadVarint[]    = { 2, 0x81 };

  rc = prollyValuesEqual(rIntZeroShort, sizeof(rIntZeroShort),
                         rIntZero1B, sizeof(rIntZero1B), &eq);
  check("w4diff: int 0 cross-width eq", rc==SQLITE_OK && eq==1);
  rc = prollyValuesEqual(rIntOneShort, sizeof(rIntOneShort),
                         rIntOne2B, sizeof(rIntOne2B), &eq);
  check("w4diff: int 1 cross-width eq", rc==SQLITE_OK && eq==1);
  rc = prollyValuesEqual(rIntOne2B, sizeof(rIntOne2B),
                         rIntTwo1B, sizeof(rIntTwo1B), &eq);
  check("w4diff: int cross-width neq", rc==SQLITE_OK && eq==0);
  rc = prollyValuesEqual(rPosZero, sizeof(rPosZero),
                         rNegZero, sizeof(rNegZero), &eq);
  check("w4diff: +0.0 vs -0.0 neq", rc==SQLITE_OK && eq==0);
  rc = prollyValuesEqual(rIntOneShort, sizeof(rIntOneShort),
                         rRealOne, sizeof(rRealOne), &eq);
  check("w4diff: int 1 vs real 1.0 neq", rc==SQLITE_OK && eq==0);
  rc = prollyValuesEqual(rTxtAbc, sizeof(rTxtAbc),
                         rBlobAbc, sizeof(rBlobAbc), &eq);
  check("w4diff: text vs blob neq", rc==SQLITE_OK && eq==0);
  rc = prollyValuesEqual(rPrefDiffA, sizeof(rPrefDiffA),
                         rPrefDiffB, sizeof(rPrefDiffB), &eq);
  check("w4diff: diff prefix early break", rc==SQLITE_OK && eq==0);
  rc = prollyValuesEqual(rPrefDiffA, sizeof(rPrefDiffA),
                         rPrefDiffC, sizeof(rPrefDiffC), &eq);
  check("w4diff: diff width equal vals", rc==SQLITE_OK && eq==1);

  /* Trailing NULL / absent fields in both directions. */
  rc = prollyValuesInterchangeable(rShort1, sizeof(rShort1),
                                   rLongNull, sizeof(rLongNull),
                                   0, w4AbsentAlwaysNull, 0, &eq);
  check("w4diff: short->long trailing null ok", rc==SQLITE_OK && eq==1);
  rc = prollyValuesInterchangeable(rLongNull, sizeof(rLongNull),
                                   rShort1, sizeof(rShort1),
                                   2, w4AbsentAlwaysNull, 0, &eq);
  check("w4diff: long->short trailing null schema ok", rc==SQLITE_OK && eq==1);
  rc = prollyValuesInterchangeable(rLongNonNull, sizeof(rLongNonNull),
                                   rShort1, sizeof(rShort1),
                                   2, w4AbsentAlwaysNull, 0, &eq);
  check("w4diff: long->short trailing non-null neq", rc==SQLITE_OK && eq==0);
  rc = prollyValuesInterchangeable(rShort1, sizeof(rShort1),
                                   rLongNull, sizeof(rLongNull),
                                   0, w4AbsentNeverNull, 0, &eq);
  check("w4diff: absent never null neq", rc==SQLITE_OK && eq==0);
  rc = prollyValuesInterchangeable(rShort1, sizeof(rShort1),
                                   rLongNull, sizeof(rLongNull),
                                   0, 0, 0, &eq);
  check("w4diff: no callback different len neq", rc==SQLITE_OK && eq==0);

  /* Corrupt record validation on both A and B, including after an early mismatch. */
  check("w4diff: corrupt st10 A",
        prollyValuesEqual(rBadSt10, sizeof(rBadSt10), rShort1, sizeof(rShort1), &eq)==SQLITE_CORRUPT);
  check("w4diff: corrupt st11 B",
        prollyValuesEqual(rShort1, sizeof(rShort1), rBadSt11, sizeof(rBadSt11), &eq)==SQLITE_CORRUPT);
  check("w4diff: corrupt trunc B",
        prollyValuesEqual(rPrefDiffA, sizeof(rPrefDiffA), rBadTrunc, sizeof(rBadTrunc), &eq)==SQLITE_CORRUPT);
  check("w4diff: corrupt extra tail A after diff",
        prollyValuesEqual(rBadExtra, sizeof(rBadExtra), rPrefDiffB, sizeof(rPrefDiffB), &eq)==SQLITE_CORRUPT);
  check("w4diff: corrupt extra tail B after diff",
        prollyValuesEqual(rPrefDiffB, sizeof(rPrefDiffB), rBadExtra, sizeof(rBadExtra), &eq)==SQLITE_CORRUPT);
  check("w4diff: corrupt truncated varint",
        prollyValuesEqual(rBadVarint, sizeof(rBadVarint), rShort1, sizeof(rShort1), &eq)==SQLITE_CORRUPT);

  /* Multi-byte varint serial type inside a small (<128B) header (>64B text). */
  {
    u8 recA[260], recB[260];
    int nA = 0, nB = 0;
    /* hdrSize=4: [4, 1, varint(12 + 2*200 + 1 = 413 -> 0x83, 0x1d)] */
    recA[nA++] = 4; recA[nA++] = 1; recA[nA++] = 0x83; recA[nA++] = 0x1d;
    recA[nA++] = 42;
    memset(recA + nA, 'A', 200); nA += 200;
    recB[nB++] = 4; recB[nB++] = 2; recB[nB++] = 0x83; recB[nB++] = 0x1d;
    recB[nB++] = 0; recB[nB++] = 42;
    memset(recB + nB, 'A', 200); nB += 200;
    rc = prollyValuesEqual(recA, nA, recB, nB, &eq);
    check("w4diff: small hdr 2-byte varint equal", rc==SQLITE_OK && eq==1);
    recB[nB - 1] = 'B';
    rc = prollyValuesEqual(recA, nA, recB, nB, &eq);
    check("w4diff: small hdr 2-byte varint neq", rc==SQLITE_OK && eq==0);
  }

  /* Large header (>=128B) and empty records exercising diffRecordsEqualSlow. */
  {
    u8 bigA[200], bigB[200];
    int i;
    /* hdrSize = 132 (2-byte varint: 0x81, 0x04), 130 NULL fields -> total 132B */
    bigA[0] = 0x81; bigA[1] = 0x04;
    for(i=2; i<132; i++) bigA[i] = 0;
    memcpy(bigB, bigA, 132);
    rc = prollyValuesEqual(bigA, 132, bigB, 132, &eq);
    check("w4diff: slow path large hdr equal", rc==SQLITE_OK && eq==1);
    bigB[131] = 8;
    rc = prollyValuesEqual(bigA, 132, bigB, 132, &eq);
    check("w4diff: slow path large hdr neq", rc==SQLITE_OK && eq==0);
    rc = prollyValuesInterchangeable(0, 0, rLongNull, sizeof(rLongNull),
                                     0, w4AbsentAlwaysNull, 0, &eq);
    check("w4diff: slow path empty vs non-null", rc==SQLITE_OK && eq==0);
    rc = prollyValuesInterchangeable(0, 0, 0, 0, 0, 0, 0, &eq);
    check("w4diff: slow path empty vs empty", rc==SQLITE_OK && eq==1);
  }
}

static void testWave4NodeSearchBlobAndInt(void){
  /* Exercise searchBlobFixed, searchBlobVar, and prollyNodeSearchInt across
  ** empty, 1, 2, 7, 8, 9, 24 items, exact/miss/boundary, ties, short & long. */
  int nCounts[] = { 0, 1, 2, 7, 8, 9, 24 };
  int ci, i;
  ProllyStats stats;

  /* 1. prollyNodeSearchInt */
  for(ci=0; ci<(int)(sizeof(nCounts)/sizeof(nCounts[0])); ci++){
    int n = nCounts[ci];
    ProllyNodeBuilder b;
    u8 *pData = 0;
    int nData = 0;
    ProllyNode node;
    prollyNodeBuilderInit(&b, 0, PROLLY_NODE_INTKEY);
    for(i=0; i<n; i++){
      i64 k = (i64)i * 10 - 50;
      u8 kb[8];
      u8 v = (u8)i;
      prollyEncodeIntKey(k, kb);
      check("w4node: int add", prollyNodeBuilderAdd(&b, kb, 8, &v, 1)==SQLITE_OK);
    }
    check("w4node: int finish", prollyNodeBuilderFinish(&b, &pData, &nData)==SQLITE_OK);
    check("w4node: int parse", prollyNodeParse(&node, pData, nData)==SQLITE_OK);
    memset(&stats, 0, sizeof(stats));
    for(i=0; i<n; i++){
      int res = 99;
      int idx = prollyNodeSearchInt(&node, (i64)i * 10 - 50, &res, &stats);
      check("w4node: int exact", idx==i && res==0);
      idx = prollyNodeSearchInt(&node, (i64)i * 10 - 51, &res, &stats);
      check("w4node: int before", idx==i && res==-1);
    }
    {
      int res = 99;
      int idx = prollyNodeSearchInt(&node, 999999, &res, &stats);
      if( n==0 ) check("w4node: int empty", idx==0 && res==-1);
      else check("w4node: int after-last", idx==n-1 && res==1);
    }
    sqlite3_free(pData);
    prollyNodeBuilderFree(&b);
  }

  /* 2. Fixed-length blob keys: 6B (nMin<8), 10B (nCmp<=8), 18B (nCmp>8 w/ ties). */
  {
    int lens[] = { 6, 10, 18 };
    int li;
    for(li=0; li<3; li++){
      int klen = lens[li];
      ProllyNodeBuilder b;
      u8 *pData = 0;
      int nData = 0;
      ProllyNode node;
      u8 key[24];
      prollyNodeBuilderInit(&b, 0, PROLLY_NODE_BLOBKEY);
      for(i=0; i<20; i++){
        memset(key, 'p', (size_t)klen);
        /* Force common prefix on first 2 bytes + ties on bytes 2..9 for 18B! */
        key[0] = 0x15; key[1] = 0x40;
        if( klen==18 ){
          key[2] = (u8)('A' + (i / 4));
          key[10] = (u8)('a' + (i % 4) * 2);
          key[17] = (u8)i;
        }else{
          key[klen - 2] = (u8)('A' + i);
          key[klen - 1] = (u8)(i * 3);
        }
        check("w4node: fix add", prollyNodeBuilderAdd(&b, key, klen, 0, 0)==SQLITE_OK);
      }
      check("w4node: fix finish", prollyNodeBuilderFinish(&b, &pData, &nData)==SQLITE_OK);
      check("w4node: fix parse", prollyNodeParse(&node, pData, nData)==SQLITE_OK);
      for(i=0; i<20; i++){
        const u8 *pK; int nK, res = 99, idx;
        prollyNodeKey(&node, i, &pK, &nK);
        idx = prollyNodeSearchBlob(&node, pK, nK, &res, &stats);
        check("w4node: fix exact", idx==i && res==0);
        /* Longer probe (ltThresh==1) */
        memcpy(key, pK, (size_t)nK);
        key[nK] = 0x01;
        idx = prollyNodeSearchBlob(&node, key, nK + 1, &res, &stats);
        if( i + 1 < 20 ) check("w4node: fix longer probe", idx==i+1 && res==-1);
        else check("w4node: fix longer after-last", idx==19 && res==1);
        /* Shorter probe (nKey < stride) */
        idx = prollyNodeSearchBlob(&node, pK, nK - 1, &res, &stats);
        check("w4node: fix shorter probe", res==-1 && idx>=0 && idx<=i);
      }
      /* Prefix mismatch before and after */
      {
        u8 lo[2] = { 0x05, 0x00 }, hi[2] = { 0x45, 0x00 };
        int res = 99;
        check("w4node: fix prefix lo", prollyNodeSearchBlob(&node, lo, 2, &res, &stats)==0 && res==-1);
        check("w4node: fix prefix hi", prollyNodeSearchBlob(&node, hi, 2, &res, &stats)==19 && res==1);
      }
      sqlite3_free(pData);
      prollyNodeBuilderFree(&b);
    }
  }

  /* 3. Variable-length blob keys covering all 4 searchBlobVar branches. */
  {
    int mode;
    for(mode=0; mode<2; mode++){
      /* mode 0: minKeyLen >= 16 (hits 8B exact, masked <=8B, >8B w/ ties)
      ** mode 1: minKeyLen = 3 (hits short general fallback with 1st-byte cmp) */
      ProllyNodeBuilder b;
      u8 *pData = 0;
      int nData = 0;
      ProllyNode node;
      u8 key[32];
      prollyNodeBuilderInit(&b, 0, PROLLY_NODE_BLOBKEY);
      for(i=0; i<20; i++){
        int klen = mode==0 ? (16 + (i % 7)) : (3 + (i % 14));
        memset(key, 'x', (size_t)klen);
        key[0] = 0x35;
        if( mode==0 ){
          key[1] = (u8)('A' + (i / 4));
          key[9] = (u8)('a' + (i % 4) * 3);
          key[klen - 1] = (u8)i;
        }else{
          key[1] = (u8)('A' + i);
          key[2] = (u8)('0' + (i % 10));
        }
        check("w4node: var add", prollyNodeBuilderAdd(&b, key, klen, 0, 0)==SQLITE_OK);
      }
      check("w4node: var finish", prollyNodeBuilderFinish(&b, &pData, &nData)==SQLITE_OK);
      check("w4node: var parse", prollyNodeParse(&node, pData, nData)==SQLITE_OK);
      for(i=0; i<20; i++){
        const u8 *pK; int nK, res = 99, idx;
        prollyNodeKey(&node, i, &pK, &nK);
        idx = prollyNodeSearchBlob(&node, pK, nK, &res, &stats);
        check("w4node: var exact", idx==i && res==0);
        if( mode==0 ){
          /* Probe with nKeyTail <= 8 (masked path) and nKey == 9 (nKey >= 8 && minKeyLen >= nKey) */
          u8 shortP[9];
          memcpy(shortP, pK, 9);
          idx = prollyNodeSearchBlob(&node, shortP, 9, &res, &stats);
          check("w4node: var 9B prefix", res==-1 && idx>=0 && idx<=i);
          idx = prollyNodeSearchBlob(&node, shortP, 5, &res, &stats);
          check("w4node: var 5B masked prefix", res==-1 && idx>=0 && idx<=i);
        }
      }
      {
        u8 afterKey[24];
        int res = 99;
        memset(afterKey, 0xFE, sizeof(afterKey));
        afterKey[0] = 0x35;
        check("w4node: var after-last long",
              prollyNodeSearchBlob(&node, afterKey, 20, &res, &stats)==19 && res==1);
        check("w4node: var after-last 9B",
              prollyNodeSearchBlob(&node, afterKey, 9, &res, &stats)==19 && res==1);
        check("w4node: var after-last 5B",
              prollyNodeSearchBlob(&node, afterKey, 5, &res, &stats)==19 && res==1);
      }
      sqlite3_free(pData);
      prollyNodeBuilderFree(&b);
    }
  }
}

static void testWave4OrigBtreeSortKeyCacheAndAnalyze(void){
  char zDb[256];
  sqlite3 *db = 0;
  char aBuf[256], bBuf[256];
  int i;

  snprintf(zDb, sizeof(zDb), "%s/prolly_scan_w4_%d.db",
           DOLTLITE_TEST_TMPDIR, (int)getpid());
  dlTestRemoveDb(zDb);
  check("w4: open", sqlite3_open(zDb, &db)==SQLITE_OK);
  if( !db ) return;

  /* 1. origBtree direct fast-path via ephemeral tables, autoindexes, CTEs,
  **    forward + reverse (ORDER BY DESC), empty & single-row ephemeral scans. */
  check("w4: orig table setup", dlExecSql(db,
    "CREATE TABLE oi(id INTEGER PRIMARY KEY, a INT, b INT, s TEXT);"
    "CREATE INDEX oi_a ON oi(a);"
    "CREATE INDEX oi_b ON oi(b);"
    "CREATE TEMP TABLE tmp_e(k INT PRIMARY KEY, v TEXT);")==SQLITE_OK);
  for(i=1; i<=120; i++){
    char sql[160];
    snprintf(sql, sizeof(sql),
             "INSERT INTO oi VALUES(%d, %d, %d, 'row_%04d_payload');",
             i, i % 17, (i * 7) % 19, i);
    check("w4: orig ins", dlExecSql(db, sql)==SQLITE_OK);
  }
  /* OR-index uses an ephemeral RowSet/autoindex + OP_Next/PayloadFetch. */
  check("w4: orindex fwd",
    w3bQueryRow(db, "SELECT count(*), sum(id) FROM oi WHERE a=3 OR b=5;", aBuf, sizeof(aBuf))==SQLITE_OK
    && w3bQueryRow(db, "SELECT count(*), sum(id) FROM oi NOT INDEXED WHERE a=3 OR b=5;", bBuf, sizeof(bBuf))==SQLITE_OK
    && strcmp(aBuf, bBuf)==0);
  check("w4: orindex rev",
    w3bQueryRow(db,
      "SELECT group_concat(id, ',') FROM (SELECT id FROM oi WHERE a=3 OR b=5 ORDER BY id DESC);",
      aBuf, sizeof(aBuf))==SQLITE_OK
    && w3bQueryRow(db,
      "SELECT group_concat(id, ',') FROM (SELECT id FROM oi NOT INDEXED WHERE a=3 OR b=5 ORDER BY id DESC);",
      bBuf, sizeof(bBuf))==SQLITE_OK
    && strcmp(aBuf, bBuf)==0);
  /* Empty, single-row, and multi-row TEMP table (origBtree) forward + reverse. */
  checkI64("w4: temp empty", dlQueryInt64(db, "SELECT count(*) FROM tmp_e;", -1), 0);
  check("w4: temp single", dlExecSql(db, "INSERT INTO tmp_e VALUES(42, 'solo');")==SQLITE_OK);
  checkI64("w4: temp single fwd", dlQueryInt64(db, "SELECT k FROM tmp_e ORDER BY k ASC;", -1), 42);
  checkI64("w4: temp single rev", dlQueryInt64(db, "SELECT k FROM tmp_e ORDER BY k DESC;", -1), 42);
  check("w4: temp multi", dlExecSql(db,
    "WITH RECURSIVE c(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM c WHERE x<40) "
    "INSERT OR IGNORE INTO tmp_e SELECT x, 'v_'||x FROM c;")==SQLITE_OK);
  check("w4: temp fwd+rev+except",
    w3bQueryRow(db,
      "SELECT count(*), min(k), max(k) FROM ("
      "  SELECT k FROM tmp_e EXCEPT SELECT k FROM tmp_e WHERE k%5=0"
      ");", aBuf, sizeof(aBuf))==SQLITE_OK
    && strcmp(aBuf, "33|1|42")==0);
  check("w4: temp desc scan",
    w3bQueryRow(db, "SELECT k, v FROM tmp_e ORDER BY k DESC LIMIT 1;", aBuf, sizeof(aBuf))==SQLITE_OK
    && strcmp(aBuf, "42|solo")==0);

  /* Null-cursor safety on fast dispatch wrappers. */
  {
    int res = 0;
    check("w4: null first", sqlite3BtreeFirst(0, &res)==SQLITE_OK);
    check("w4: null last", sqlite3BtreeLast(0, &res)==SQLITE_OK);
    check("w4: null next", sqlite3BtreeNext(0, 0)==SQLITE_DONE);
    check("w4: null prev", sqlite3BtreePrevious(0, 0)==SQLITE_DONE);
    check("w4: null eof", sqlite3BtreeEof(0)==1);
    check("w4: null empty", sqlite3BtreeIsEmpty(0, &res)==SQLITE_OK && res==1);
  }

  /* 2. Sequential & non-sequential SortKey OP_Column offset cache:
  **    NULL, exact INT, REAL, wide INT64_MAX/MIN, ASC & DESC long TEXT,
  **    and BLOB with embedded 0x00 bytes (ASC and DESC). */
  check("w4: sk table setup", dlExecSql(db,
    "CREATE TABLE skm(id INTEGER PRIMARY KEY, c0, c1, c2, c3, c4);"
    "CREATE INDEX skm_asc  ON skm(c0, c1, c2, c3, c4);"
    "CREATE INDEX skm_desc ON skm(c0 DESC, c1 DESC, c2 DESC, c3 DESC, c4 DESC);"
    "CREATE INDEX skm_mix  ON skm(c2 DESC, c0 ASC, c3 DESC, c1 ASC);")==SQLITE_OK);
  check("w4: sk insert edge rows", dlExecSql(db,
    "INSERT INTO skm VALUES"
    " (1, NULL, 3.25, 'alpha_long_text_string_0123456789', X'0001000200', 9223372036854775807),"
    " (2, 10, -2.5, 'beta_long_text_string_abcdefghij', X'AABBCCDD', -9223372036854775808),"
    " (3, 10, NULL, 'gamma_short', NULL, 0),"
    " (4, -5, 0.0, 'delta_long_text_string_zyxwvutsrq', X'00000000000000000001', 42),"
    " (5, 9223372036854775807, 1.5, 'epsilon_long_text_0123456789abcdef', X'FF00FF00', -1),"
    " (6, 42, 42, '', X'', 1);")==SQLITE_OK);

  /* ANALYZE scans every index sequentially col 0, 1, 2, 3, 4, rowid. */
  check("w4: ANALYZE", dlExecSql(db, "ANALYZE;")==SQLITE_OK);
  checkI64("w4: sqlite_stat1 populated",
    dlQueryInt64(db, "SELECT count(*) FROM sqlite_stat1 WHERE tbl='skm';", -1), 3);

  /* Sequential, non-sequential, skipped-column, and cursor-moved scans on all 3 indexes. */
  {
    const char *aQueries[] = {
      "SELECT group_concat(coalesce(c0,'N')||':'||coalesce(c1,'N')||':'||coalesce(c2,'N')||':'||coalesce(hex(c3),'N')||':'||coalesce(c4,'N')||':'||id, '|') FROM (SELECT c0,c1,c2,c3,c4,id FROM skm INDEXED BY skm_asc ORDER BY c0,c1,c2,c3,c4,id);",
      "SELECT group_concat(coalesce(c0,'N')||':'||coalesce(c1,'N')||':'||coalesce(c2,'N')||':'||coalesce(hex(c3),'N')||':'||coalesce(c4,'N')||':'||id, '|') FROM (SELECT c0,c1,c2,c3,c4,id FROM skm NOT INDEXED ORDER BY c0,c1,c2,c3,c4,id);",
      "SELECT group_concat(coalesce(c4,'N')||':'||coalesce(c0,'N')||':'||coalesce(c2,'N')||':'||coalesce(hex(c3),'N')||':'||coalesce(c1,'N'), '|') FROM (SELECT c4,c0,c2,c3,c1 FROM skm INDEXED BY skm_desc ORDER BY c0 DESC,c1 DESC,c2 DESC,c3 DESC,c4 DESC);",
      "SELECT group_concat(coalesce(c4,'N')||':'||coalesce(c0,'N')||':'||coalesce(c2,'N')||':'||coalesce(hex(c3),'N')||':'||coalesce(c1,'N'), '|') FROM (SELECT c4,c0,c2,c3,c1 FROM skm NOT INDEXED ORDER BY c0 DESC,c1 DESC,c2 DESC,c3 DESC,c4 DESC);",
      "SELECT group_concat(coalesce(c2,'N')||':'||coalesce(hex(c3),'N')||':'||coalesce(c1,'N'), '|') FROM (SELECT c2,c3,c1 FROM skm INDEXED BY skm_mix ORDER BY c2 DESC,c0 ASC,c3 DESC,c1 ASC);",
      "SELECT group_concat(coalesce(c2,'N')||':'||coalesce(hex(c3),'N')||':'||coalesce(c1,'N'), '|') FROM (SELECT c2,c3,c1 FROM skm NOT INDEXED ORDER BY c2 DESC,c0 ASC,c3 DESC,c1 ASC);"
    };
    for(i=0; i<6; i+=2){
      check("w4: sk scan eq",
        w3bQueryRow(db, aQueries[i], aBuf, sizeof(aBuf))==SQLITE_OK
        && w3bQueryRow(db, aQueries[i+1], bBuf, sizeof(bBuf))==SQLITE_OK
        && strcmp(aBuf, bBuf)==0);
    }
  }
  /* Also exercise uncommitted pending edits in ProllyMutMap (including
  ** zero-value sortkey-only entries with no REAL column) during index scan. */
  check("w4: sk pending begin", dlExecSql(db,
    "BEGIN;"
    "INSERT INTO skm VALUES(7, 15, 7.5, 'zeta_pending_long_text_0123456789', X'010002', 99);"
    "INSERT INTO skm VALUES(8, 25, 100, 'eta_pending_no_real_0123456789', X'0304', 88);"
    "UPDATE skm SET c2='updated_long_text_string_9876543210' WHERE id=2;")==SQLITE_OK);
  check("w4: sk pending scan desc",
    w3bQueryRow(db,
      "SELECT group_concat(c2||':'||coalesce(c1,'N')||':'||id, '|') "
      "FROM (SELECT c2,c1,id FROM skm INDEXED BY skm_desc ORDER BY c0 DESC,c1 DESC,c2 DESC);",
      aBuf, sizeof(aBuf))==SQLITE_OK
    && w3bQueryRow(db,
      "SELECT group_concat(c2||':'||coalesce(c1,'N')||':'||id, '|') "
      "FROM (SELECT c2,c1,id FROM skm NOT INDEXED ORDER BY c0 DESC,c1 DESC,c2 DESC);",
      bBuf, sizeof(bBuf))==SQLITE_OK
    && strcmp(aBuf, bBuf)==0);
  check("w4: sk pending commit", dlExecSql(db, "COMMIT;")==SQLITE_OK);

  /* Direct sortKeyFieldAtFrom edge cases: resume, reset when iField<iStart,
  ** iField<0 last field, out-of-range, invalid startPos/nSortKey. */
  {
    u8 aKey[40];
    int n0 = 0, n1 = 0, n2 = 0, nextPos = 0;
    SortKeyField f;
    u32 aSer[3] = { 99, 99, 99 };
    sortKeyFromInt64(11, aKey, &n0);
    sortKeyFromInt64(22, aKey + n0, &n1);
    sortKeyFromInt64(33, aKey + n0 + n1, &n2);
    check("w4sk: from 0->0",
          sortKeyFieldAtFrom(aKey, n0+n1+n2, 0, 0, 0, 0, &f, aSer, &nextPos, 0)==SQLITE_OK
          && f.iVal==11 && nextPos==n0 && aSer[0]==6);
    check("w4sk: resume 1->1",
          sortKeyFieldAtFrom(aKey, n0+n1+n2, 0, 1, nextPos, 1, &f, aSer, &nextPos, 0)==SQLITE_OK
          && f.iVal==22 && nextPos==n0+n1 && aSer[1]==6);
    check("w4sk: resume 2->2",
          sortKeyFieldAtFrom(aKey, n0+n1+n2, 0, 2, nextPos, 2, &f, aSer, &nextPos, 0)==SQLITE_OK
          && f.iVal==33 && nextPos==n0+n1+n2 && aSer[2]==6);
    check("w4sk: reset when iField<iStart",
          sortKeyFieldAtFrom(aKey, n0+n1+n2, 0, 2, n0+n1, 0, &f, 0, &nextPos, 0)==SQLITE_OK
          && f.iVal==11 && nextPos==n0);
    check("w4sk: notfound past end",
          sortKeyFieldAtFrom(aKey, n0+n1+n2, 0, 3, n0+n1+n2, 3, &f, 0, 0, 0)==SQLITE_NOTFOUND);
    check("w4sk: corrupt bad start",
          sortKeyFieldAtFrom(aKey, n0+n1+n2, 0, 0, -1, 0, &f, 0, 0, 0)==SQLITE_CORRUPT);
    check("w4sk: corrupt start>len",
          sortKeyFieldAtFrom(aKey, n0+n1+n2, 0, 0, n0+n1+n2+1, 0, &f, 0, 0, 0)==SQLITE_CORRUPT);
    /* REAL fast-decode path in sortKeyDecodeFastField. */
    {
      u8 aRecR[12];
      double dVal = 3.25;
      u64 uVal = 0;
      u8 *pSkR = 0;
      int nSkR = 0, nextR = 0;
      u32 serR = 0;
      memcpy(&uVal, &dVal, 8);
      aRecR[0] = 2; aRecR[1] = 7;
      sortKeyStoreBE64(aRecR + 2, uVal);
      check("w4sk: real encode",
            sortKeyFromRecordPrefixColl(aRecR, 10, 0, 0, &pSkR, &nSkR)==SQLITE_OK);
      check("w4sk: real fast decode",
            sortKeyFieldAtFrom(pSkR, nSkR, 0, 0, 0, 0, &f, &serR, &nextR, 0)==SQLITE_OK
            && f.eType==SORTKEY_NUM && f.isReal==1 && f.rVal==3.25
            && serR==7 && nextR==nSkR);
      sqlite3_free(pSkR);
    }
  }

  /* 3. End-to-end UPDATE exercising diffRecordsEqualFieldwise fast path. */
  check("w4: upd setup", dlExecSql(db,
    "CREATE TABLE up(id INTEGER PRIMARY KEY, a INT, b INT, c TEXT);"
    "INSERT INTO up VALUES(1, 10, 20, 'hello_world_unchanged'), (2, 100, 200, 'second_row');")==SQLITE_OK);
  check("w4: upd noop", dlExecSql(db, "UPDATE up SET a=10, b=20 WHERE id=1;")==SQLITE_OK);
  check("w4: upd widen int", dlExecSql(db, "UPDATE up SET b=50000 WHERE id=1;")==SQLITE_OK);
  check("w4: upd text len", dlExecSql(db, "UPDATE up SET c='changed_longer_text_value' WHERE id=2;")==SQLITE_OK);
  check("w4: upd verify",
    w3bQueryRow(db, "SELECT id, a, b, c FROM up WHERE id=1;", aBuf, sizeof(aBuf))==SQLITE_OK
    && strcmp(aBuf, "1|10|50000|hello_world_unchanged")==0
    && w3bQueryRow(db, "SELECT id, a, b, c FROM up WHERE id=2;", bBuf, sizeof(bBuf))==SQLITE_OK
    && strcmp(bBuf, "2|100|200|changed_longer_text_value")==0);

  sqlite3_close(db);
  dlTestRemoveDb(zDb);
}

/* -------------------------------------------------------------------------
** 20. ST1-Wave 5 PR-1: VDBE direct origBtree cursor dispatch, cached
**     pCursorState fast HasMoved check, outlined OPFLAG_SORTER_DIRECT,
**     OP_OpenDup / OP_OpenAutoindex / OP_OpenEphemeral / OP_OpenPseudo /
**     OP_NullRow / shared-cache orig fallback, and mid-scan cursor moves.
** ------------------------------------------------------------------------- */
static void testWave5OrigMultiPageAndMoved(void){
  sqlite3 *memDb = 0;
  sqlite3 *shDb = 0;
  sqlite3_stmt *pScan = 0;
  sqlite3_stmt *pRev = 0;
  i64 cnt = 0;
  i64 sum = 0;
  int rc;

  /* Direct NULL safety check on sqlite3BtreeOrigHeadCursor. */
  check("w5: head cursor null", sqlite3BtreeOrigHeadCursor(0)==0);

  /* :memory: uses non-sharable origBtree -> pOrigCur != 0 & pCursorState != 0. */
  check("w5: open :memory:", sqlite3_open(":memory:", &memDb)==SQLITE_OK);
  if( !memDb ) return;
  check("w5: mem setup", dlExecSql(memDb,
    "PRAGMA page_size=1024;"
    "CREATE TABLE tm(id INTEGER PRIMARY KEY, k INT, v TEXT, big BLOB);"
    "CREATE INDEX tm_k ON tm(k, v);"
    "WITH RECURSIVE c(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM c WHERE i<800) "
    "INSERT INTO tm SELECT i, (i*37)%100, printf('val_%04d_%060d', i, i), "
    "  CASE WHEN i%50=0 THEN zeroblob(9000) ELSE zeroblob(16) END FROM c;"
  )==SQLITE_OK);

  /* Forward + reverse index range scans crossing leaf & interior nodes
  ** (exercises sqlite3BtreeOrigNextFast leaf/boundary/moveToLeftmost,
  ** sqlite3BtreeOrigPreviousFast fast/slow, sqlite3BtreeOrigPayloadFetchWithSize
  ** both nSize==0 and nSize!=0, and OP_IdxGT/OP_IdxLT/OP_IdxGE/OP_IdxLE). */
  checkI64("w5: mem idx fwd",
    dlQueryInt64(memDb, "SELECT count(*) FROM tm WHERE k>=10 AND k<=80;", -1), 568);
  check("w5: mem idx interior next",
    dlQueryInt64(memDb,
      "SELECT sum(length(v)) FROM tm INDEXED BY tm_k WHERE k>=0 AND k<=99;", -1)>0);
  checkI64("w5: mem idx rev",
    dlQueryInt64(memDb,
      "SELECT sum(k) FROM (SELECT k, v FROM tm WHERE k>=10 AND k<=80 ORDER BY k DESC, v DESC);", -1),
    dlQueryInt64(memDb, "SELECT sum(k) FROM tm WHERE k>=10 AND k<=80;", -1));
  /* Overflow payload read + OP_Column on :memory: orig table. */
  checkI64("w5: mem overflow",
    dlQueryInt64(memDb, "SELECT sum(length(big)) FROM tm WHERE id%50=0;", -1),
    16 * 9000);

  /* Mid-scan mutation on :memory: table: invalidates *pCursorState so
  ** doltliteVdbeCursorHasMoved sees *pState != CURSOR_VALID and restores,
  ** and sqlite3BtreeOrigNextFast / PreviousFast see eState != CURSOR_VALID. */
  rc = sqlite3_prepare_v2(memDb, "SELECT id, k, v FROM tm ORDER BY id;", -1, &pScan, 0);
  check("w5: mem moved prep", rc==SQLITE_OK);
  if( pScan ){
    cnt = 0;
    while( sqlite3_step(pScan)==SQLITE_ROW ){
      i64 id = sqlite3_column_int64(pScan, 0);
      cnt++;
      if( id==10 ){
        /* Delete current + insert rows to force page split / cursor save. */
        check("w5: mem moved mutate", dlExecSql(memDb,
          "DELETE FROM tm WHERE id=10;"
          "INSERT INTO tm VALUES(10001, 5, 'extra', zeroblob(4096));"
        )==SQLITE_OK);
      }
    }
    sqlite3_finalize(pScan);
    check("w5: mem moved count", cnt>=799);
  }

  /* Mid-scan mutation during reverse scan (OP_Prev with moved cursor). */
  rc = sqlite3_prepare_v2(memDb, "SELECT id, k FROM tm ORDER BY id DESC;", -1, &pRev, 0);
  check("w5: mem rev moved prep", rc==SQLITE_OK);
  if( pRev ){
    cnt = 0;
    while( sqlite3_step(pRev)==SQLITE_ROW ){
      i64 id = sqlite3_column_int64(pRev, 0);
      cnt++;
      if( id==500 ){
        check("w5: mem rev mutate", dlExecSql(memDb,
          "DELETE FROM tm WHERE id=500;")==SQLITE_OK);
      }
    }
    sqlite3_finalize(pRev);
    check("w5: mem rev count", cnt>=798);
  }

  /* Shared-cache :memory: URI -> p->sharable != 0 -> sqlite3BtreeOrigHeadCursor
  ** returns 0 -> exercises pCursorState==0 & pOrigCur==0 fallback paths! */
  rc = sqlite3_open_v2(
    "file:w5_shared_mem?mode=memory&cache=shared", &shDb,
    SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_URI
      | SQLITE_OPEN_SHAREDCACHE, 0);
  check("w5: open shared-cache mem", rc==SQLITE_OK && shDb!=0);
  if( shDb ){
    check("w5: shared setup", dlExecSql(shDb,
      "CREATE TABLE ts(id INTEGER PRIMARY KEY, a INT, b TEXT);"
      "CREATE INDEX ts_a ON ts(a);"
      "WITH RECURSIVE c(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM c WHERE i<200) "
      "INSERT INTO ts SELECT i, i%25, printf('row_%d', i) FROM c;"
    )==SQLITE_OK);
    sum = dlQueryInt64(shDb,
      "SELECT sum(length(b)) FROM ts WHERE a>=5 AND a<=15;", -1);
    check("w5: shared fwd idx", sum>0);
    sum = dlQueryInt64(shDb,
      "SELECT count(*) FROM (SELECT a, b FROM ts WHERE a>=5 AND a<=15 ORDER BY a DESC);", -1);
    checkI64("w5: shared rev idx", sum, 88);
    sqlite3_close(shDb);
  }

  sqlite3_close(memDb);
}

static void testWave5VdbeEphemeralAndOpColumn(void){
  char zDb[256];
  sqlite3 *db = 0;
  sqlite3_stmt *pStmt = 0;
  int rc;
  int oldLimit;
  int oomHit = 0;
  int i;

  testWave5OrigMultiPageAndMoved();

  snprintf(zDb, sizeof(zDb), "%s/prolly_scan_w5_vdbe_%d.db",
           DOLTLITE_TEST_TMPDIR, (int)getpid());
  dlTestRemoveDb(zDb);
  check("w5: open prolly db", sqlite3_open(zDb, &db)==SQLITE_OK);
  if( !db ) return;

  check("w5: prolly setup", dlExecSql(db,
    "CREATE TABLE t1(id INTEGER PRIMARY KEY, a INT, b INT, r REAL, s TEXT);"
    "CREATE INDEX t1_a ON t1(a);"
    "CREATE INDEX t1_b ON t1(b);"
    "WITH RECURSIVE c(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM c WHERE i<400) "
    "INSERT INTO t1 SELECT i, (i*13)%60, (i*29)%60, i*1.25, printf('s_%04d', i) FROM c;"
    "CREATE TABLE t2(x INT, y INT, z TEXT);"
    "WITH RECURSIVE c(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM c WHERE i<120) "
    "INSERT INTO t2 SELECT i%40, i, printf('t2_%03d', i) FROM c;"
  )==SQLITE_OK);

  /* 1. OP_OpenAutoindex + OP_IdxGT/OP_Column/OP_Next on OR-index & unindexed join. */
  checkI64("w5: orindex count",
    dlQueryInt64(db,
      "SELECT count(*) FROM t1 WHERE (a BETWEEN 5 AND 20) OR (b BETWEEN 10 AND 25);", -1),
    dlQueryInt64(db,
      "SELECT count(*) FROM t1 WHERE +(a BETWEEN 5 AND 20) OR +(b BETWEEN 10 AND 25);", -1));
  checkI64("w5: autoindex join",
    dlQueryInt64(db,
      "SELECT count(*) FROM t1 JOIN t2 ON t1.a = t2.x WHERE t1.id<=200;", -1),
    dlQueryInt64(db,
      "SELECT count(*) FROM t1 JOIN t2 ON +t1.a = +t2.x WHERE t1.id<=200;", -1));

  /* 2. OP_OpenDup (materialized CTE self-join) + OP_NullRow (LEFT JOIN) +
  **    OP_OpenEphemeral reuse (correlated IN subquery) + OP_OpenPseudo (ORDER BY). */
  check("w5: opendup plan",
    explainHasOpcode(db,
      "WITH m AS MATERIALIZED (SELECT id, a, s FROM t1 WHERE id<=40) "
      "SELECT count(*) FROM m m1 LEFT JOIN m m2 ON m1.a=m2.a+50;",
      "OpenDup")>=0);
  checkI64("w5: opendup + nullrow",
    dlQueryInt64(db,
      "WITH m AS MATERIALIZED (SELECT id, a, s FROM t1 WHERE id<=40) "
      "SELECT count(*) FROM m m1 LEFT JOIN m m2 ON m1.a=m2.a+50;", -1),
    40);
  /* Force OP_NullRow creating a fresh null pseudo-cursor (pC==0 path). */
  checkI64("w5: nullrow unopened",
    dlQueryInt64(db,
      "SELECT count(*) FROM t2 LEFT JOIN t1 ON 0 WHERE t1.s IS NULL;", -1),
    120);
  check("w5: nullrow empty agg",
    queryIsNull(db, "SELECT s FROM (SELECT max(a), s FROM t1 WHERE 0);")==1);
  checkI64("w5: ephem reuse",
    dlQueryInt64(db,
      "SELECT count(*) FROM t2 WHERE x IN (SELECT a FROM t1 WHERE b=t2.x%20);", -1),
    dlQueryInt64(db,
      "SELECT count(*) FROM t2 WHERE EXISTS (SELECT 1 FROM t1 WHERE a=t2.x AND b=t2.x%20);", -1));

  /* 3. Prolly cursor mid-scan mutation: triggers *pCursorState != CURSOR_VALID
  **    on a Prolly BtCursor! */
  rc = sqlite3_prepare_v2(db, "SELECT id, a, s FROM t1 ORDER BY id;", -1, &pStmt, 0);
  check("w5: prolly moved prep", rc==SQLITE_OK);
  if( pStmt ){
    i64 seen = 0;
    while( sqlite3_step(pStmt)==SQLITE_ROW ){
      i64 id = sqlite3_column_int64(pStmt, 0);
      seen++;
      if( id==25 ){
        check("w5: prolly moved del",
          dlExecSql(db, "DELETE FROM t1 WHERE id IN (25, 26);")==SQLITE_OK);
      }
    }
    sqlite3_finalize(pStmt);
    checkI64("w5: prolly moved seen", seen, 399);
    /* Re-read remaining rows (398 left). */
    checkI64("w5: prolly after del",
      dlQueryInt64(db, "SELECT count(*) FROM t1;", -1), 398);
  }

  /* 4. Outlined doltliteColumnSorterDirect: hit (INT/TEXT) + fallbacks
  **    (REAL t==7, small SQLITE_LIMIT_LENGTH, overflow, and OOM). */
  checkI64("w5: sorter direct int",
    dlQueryInt64(db, "SELECT count(*) FROM (SELECT a FROM t1 ORDER BY a);", -1), 398);
  checkI64("w5: sorter direct text",
    dlQueryInt64(db, "SELECT count(*) FROM (SELECT s FROM t1 ORDER BY s);", -1), 398);
  checkI64("w5: sorter direct real fallback",
    dlQueryInt64(db, "SELECT count(*) FROM (SELECT r FROM t1 ORDER BY r);", -1), 398);

  /* Overflow + SQLITE_LIMIT_LENGTH fallback inside doltliteColumnSorterDirect. */
  check("w5: big sorter table", dlExecSql(db,
    "CREATE TEMP TABLE tbig(s TEXT);"
    "INSERT INTO tbig VALUES(printf('%09000d', 1)), (printf('%09000d', 2));"
    "CREATE TABLE tlim(s TEXT);"
    "INSERT INTO tlim VALUES('abcdefghijkl'), ('mnopqrstuvwx');"
  )==SQLITE_OK);
  checkI64("w5: sorter direct overflow fallback",
    dlQueryInt64(db, "SELECT count(*) FROM (SELECT s FROM tbig ORDER BY s);", -1), 2);

  /* With limit=16 set after prepare, 16-6=10 < strlen(12) so doltliteColumnSorterDirect
  ** falls back to normal OP_Column -> MakeRecord -> SorterInsert (record fits in 16B). */
  rc = sqlite3_prepare_v2(db, "SELECT s FROM tlim ORDER BY s;", -1, &pStmt, 0);
  check("w5: sorter direct limit prep", rc==SQLITE_OK && pStmt!=0);
  if( pStmt ){
    int nRow = 0;
    oldLimit = sqlite3_limit(db, SQLITE_LIMIT_LENGTH, 16);
    while( sqlite3_step(pStmt)==SQLITE_ROW ) nRow++;
    sqlite3_limit(db, SQLITE_LIMIT_LENGTH, oldLimit);
    sqlite3_finalize(pStmt);
    check("w5: sorter direct limit fallback", nRow==2);
  }

  /* Trigger OOM inside doltliteColumnSorterDirect -> sqlite3VdbeSorterWriteSingleField
  ** by preparing first, then failing allocations during step on a large sort. */
  check("w5: big sort for oom", dlExecSql(db,
    "CREATE TABLE tsoom(s TEXT);"
    "WITH RECURSIVE c(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM c WHERE i<2000) "
    "INSERT INTO tsoom SELECT printf('oom_row_%04d_%0100d', i, i) FROM c;"
  )==SQLITE_OK);
  for(i=1; i<=60; i++){
    sqlite3_stmt *pS = 0;
    if( sqlite3_prepare_v2(db, "SELECT s FROM tsoom ORDER BY s;", -1, &pS, 0)==SQLITE_OK ){
      gFailNextAlloc = i;
      while( (rc = sqlite3_step(pS))==SQLITE_ROW ){}
      gFailNextAlloc = 0;
      if( rc==SQLITE_NOMEM ) oomHit = 1;
      sqlite3_finalize(pS);
    }
  }
  check("w5: sorter direct oom handled", oomHit==1);

  sqlite3_close(db);
  dlTestRemoveDb(zDb);
}

static void testWave7DiffAndStagingPool(void){
  int eq = -1;
  int rc;

  /* 1. diffRecordsEqualFieldwise fast mismatch & cross-width int & corrupt paths */
  {
    /* Same header: last-byte mismatch vs earlier-byte mismatch */
    static const u8 rSameA[]     = { 4, 1, 17, 1, 10, 'x', 'y', 5 };
    static const u8 rSameEnd[]   = { 4, 1, 17, 1, 10, 'x', 'y', 6 };
    static const u8 rSameMid[]   = { 4, 1, 17, 1, 10, 'z', 'y', 5 };
    /* Cross-width ints: st=8(0), st=9(1), st=1(1B), st=2(2B) */
    static const u8 rIntZero8[]  = { 3, 8, 15, 'a' };
    static const u8 rIntZero1[]  = { 3, 1, 15, 0, 'a' };
    static const u8 rIntOne9[]   = { 3, 9, 15, 'a' };
    static const u8 rIntOne2[]   = { 3, 2, 15, 0, 1, 'a' };
    static const u8 rIntOne2B[]  = { 3, 2, 15, 0, 1, 'b' };
    static const u8 rIntTwo1[]   = { 3, 1, 15, 2, 'a' };
    /* Trailing absent fields: short vs long with NULL / non-NULL / diff payload */
    static const u8 rShortA[]    = { 3, 1, 15, 7, 'a' };
    static const u8 rLongNullA[] = { 4, 1, 15, 0, 7, 'a' };
    static const u8 rLongNullB[] = { 4, 1, 15, 0, 7, 'b' };
    static const u8 rLongNonN[]  = { 4, 1, 15, 1, 7, 'a', 99 };
    /* Corrupt records on !bValidateOnDiff path */
    static const u8 rBadStA[]    = { 2, 10 };
    static const u8 rBadStB[]    = { 2, 11 };
    static const u8 rBadTrailA[] = { 4, 1, 15, 10, 7, 'a' };
    static const u8 rBadTrailB[] = { 4, 1, 15, 11, 7, 'a' };
    static const u8 rBadExtraB[] = { 3, 1, 15, 7, 'a', 0xee };

    rc = prollyValuesInterchangeable(rSameA, sizeof(rSameA),
                                     rSameEnd, sizeof(rSameEnd), 0, 0, 0, &eq);
    check("w7diff: same hdr last-byte neq", rc==SQLITE_OK && eq==0);
    rc = prollyValuesInterchangeable(rSameA, sizeof(rSameA),
                                     rSameMid, sizeof(rSameMid), 0, 0, 0, &eq);
    check("w7diff: same hdr mid-byte neq", rc==SQLITE_OK && eq==0);

    rc = prollyValuesInterchangeable(rIntZero8, sizeof(rIntZero8),
                                     rIntZero1, sizeof(rIntZero1), 0, 0, 0, &eq);
    check("w7diff: cross-width int 0 eq", rc==SQLITE_OK && eq==1);
    rc = prollyValuesInterchangeable(rIntOne9, sizeof(rIntOne9),
                                     rIntOne2, sizeof(rIntOne2), 0, 0, 0, &eq);
    check("w7diff: cross-width int 1 eq", rc==SQLITE_OK && eq==1);
    rc = prollyValuesInterchangeable(rIntOne9, sizeof(rIntOne9),
                                     rIntOne2B, sizeof(rIntOne2B), 0, 0, 0, &eq);
    check("w7diff: cross-width int eq but text neq", rc==SQLITE_OK && eq==0);
    rc = prollyValuesInterchangeable(rIntOne9, sizeof(rIntOne9),
                                     rIntTwo1, sizeof(rIntTwo1), 0, 0, 0, &eq);
    check("w7diff: cross-width int neq early exit", rc==SQLITE_OK && eq==0);
    rc = prollyValuesEqual(rIntZero8, sizeof(rIntZero8),
                           rIntZero1, sizeof(rIntZero1), &eq);
    check("w7diff: valuesEqual cross-width int 0 eq", rc==SQLITE_OK && eq==1);
    rc = prollyValuesEqual(rIntOne9, sizeof(rIntOne9),
                           rIntTwo1, sizeof(rIntTwo1), &eq);
    check("w7diff: valuesEqual cross-width int neq", rc==SQLITE_OK && eq==0);

    rc = prollyValuesInterchangeable(rShortA, sizeof(rShortA),
                                     rLongNullB, sizeof(rLongNullB),
                                     0, w4AbsentAlwaysNull, 0, &eq);
    check("w7diff: trailing null but payload neq", rc==SQLITE_OK && eq==0);
    rc = prollyValuesInterchangeable(rLongNullA, sizeof(rLongNullA),
                                     rShortA, sizeof(rShortA),
                                     3, w4AbsentAlwaysNull, 0, &eq);
    check("w7diff: long->short trailing null eq", rc==SQLITE_OK && eq==1);
    rc = prollyValuesInterchangeable(rLongNullA, sizeof(rLongNullA),
                                     rShortA, sizeof(rShortA),
                                     0, 0, 0, &eq);
    check("w7diff: long->short no callback neq", rc==SQLITE_OK && eq==0);
    rc = prollyValuesInterchangeable(rShortA, sizeof(rShortA),
                                     rLongNonN, sizeof(rLongNonN),
                                     0, w4AbsentAlwaysNull, 0, &eq);
    check("w7diff: short->long non-null neq", rc==SQLITE_OK && eq==0);
    rc = prollyValuesInterchangeable(rLongNonN, sizeof(rLongNonN),
                                     rShortA, sizeof(rShortA),
                                     3, w4AbsentAlwaysNull, 0, &eq);
    check("w7diff: long->short non-null neq", rc==SQLITE_OK && eq==0);

    check("w7diff: inter corrupt stA",
          prollyValuesInterchangeable(rBadStA, sizeof(rBadStA),
                                      rShortA, sizeof(rShortA), 0, 0, 0, &eq)==SQLITE_CORRUPT);
    check("w7diff: inter corrupt stB",
          prollyValuesInterchangeable(rShortA, sizeof(rShortA),
                                      rBadStB, sizeof(rBadStB), 0, 0, 0, &eq)==SQLITE_CORRUPT);
    check("w7diff: inter corrupt trailing A",
          prollyValuesInterchangeable(rBadTrailA, sizeof(rBadTrailA),
                                      rShortA, sizeof(rShortA),
                                      0, w4AbsentAlwaysNull, 0, &eq)==SQLITE_CORRUPT);
    check("w7diff: inter corrupt trailing B",
          prollyValuesInterchangeable(rShortA, sizeof(rShortA),
                                      rBadTrailB, sizeof(rBadTrailB),
                                      0, w4AbsentAlwaysNull, 0, &eq)==SQLITE_CORRUPT);
    check("w7diff: inter corrupt extra byte",
          prollyValuesInterchangeable(rLongNullA, sizeof(rLongNullA),
                                      rBadExtraB, sizeof(rBadExtraB),
                                      0, w4AbsentAlwaysNull, 0, &eq)==SQLITE_CORRUPT);
    /* prollyValuesEqual (bValidateOnDiff==1): corrupt trailing header after early diff */
    {
      static const u8 rDiffBadTailA[] = { 4, 15, 10, 0, 'a' };
      static const u8 rDiffGoodB[]    = { 2, 1, 7 };
      check("w7diff: valuesEqual corrupt tail A after diff",
            prollyValuesEqual(rDiffBadTailA, sizeof(rDiffBadTailA),
                              rDiffGoodB, sizeof(rDiffGoodB), &eq)==SQLITE_CORRUPT);
      check("w7diff: valuesEqual corrupt tail B after diff",
            prollyValuesEqual(rDiffGoodB, sizeof(rDiffGoodB),
                              rDiffBadTailA, sizeof(rDiffBadTailA), &eq)==SQLITE_CORRUPT);
    }
  }

  /* 2. Reusable file staging segment pool: multi-segment commits, pool reuse,
  **    pool cap (>4 MiB), heap-limit drain, and leak-free close, plus memdb
  **    direct 8-byte borrow-pad zero store. */
  {
    char zDb[256];
    sqlite3 *db = 0;
    sqlite3_int64 memBefore, memAfter;
    sqlite3_int64 oldSoft;

    snprintf(zDb, sizeof(zDb), "%s/prolly_w7_segpool_%d.db",
             DOLTLITE_TEST_TMPDIR, (int)getpid());
    dlTestRemoveDb(zDb);
    memBefore = sqlite3_memory_used();
    check("w7seg: open file db", sqlite3_open(zDb, &db)==SQLITE_OK && db!=0);
    if( db ){
      /* Commit 1: >2.5 MiB of unique blobs -> seals >=2 1 MiB segments,
      ** then csFileSegReset pools them. */
      check("w7seg: create table", dlExecSql(db,
        "CREATE TABLE tb(id INTEGER PRIMARY KEY, b BLOB);")==SQLITE_OK);
      check("w7seg: commit1 >2.5MB", dlExecSql(db,
        "BEGIN;"
        "WITH RECURSIVE c(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM c WHERE i<800) "
        "INSERT INTO tb SELECT i, CAST(printf('%06d_%03500d', i, i*17) AS BLOB) FROM c;"
        "COMMIT;")==SQLITE_OK);
      /* Commit 2: >5.5 MiB -> pops pooled segments AND exceeds 4-segment pool cap. */
      check("w7seg: commit2 >5.5MB", dlExecSql(db,
        "BEGIN;"
        "WITH RECURSIVE c(i) AS (VALUES(801) UNION ALL SELECT i+1 FROM c WHERE i<2500) "
        "INSERT INTO tb SELECT i, CAST(printf('%06d_%03500d', i, i*31) AS BLOB) FROM c;"
        "COMMIT;")==SQLITE_OK);
      /* Commit 3: reuse pooled segments again, then set soft heap limit so
      ** csFileSegReset drains the pool immediately. */
      oldSoft = sqlite3_soft_heap_limit64(64 * 1024 * 1024);
      check("w7seg: commit3 under heap limit", dlExecSql(db,
        "BEGIN;"
        "WITH RECURSIVE c(i) AS (VALUES(2501) UNION ALL SELECT i+1 FROM c WHERE i<3200) "
        "INSERT INTO tb SELECT i, CAST(printf('%06d_%03500d', i, i*47) AS BLOB) FROM c;"
        "COMMIT;")==SQLITE_OK);
      sqlite3_soft_heap_limit64(oldSoft);
      checkI64("w7seg: row count", dlQueryInt64(db, "SELECT count(*) FROM tb;", -1), 3200);
      /* Commit 4: refill pool with 1 MiB segments, then write an oversized
      ** >2.2 MiB blob in Commit 5 so csFileSegReset frees pWriteBuf (>2 MiB)
      ** and rejects oversized sealed segments from the pool while keeping 1 MiB
      ** pooled segments, then Commit 6 pops a pooled 1 MiB segment into
      ** pWriteBuf==0! */
      check("w7seg: commit4 refill pool", dlExecSql(db,
        "BEGIN;"
        "WITH RECURSIVE c(i) AS (VALUES(3201) UNION ALL SELECT i+1 FROM c WHERE i<3900) "
        "INSERT INTO tb SELECT i, CAST(printf('%06d_%03500d', i, i*53) AS BLOB) FROM c;"
        "COMMIT;")==SQLITE_OK);
      check("w7seg: commit5 oversized >2.2MB blob", dlExecSql(db,
        "BEGIN;"
        "INSERT INTO tb VALUES(5001, CAST(replace(hex(zeroblob(1150000)), '0', 'A') AS BLOB));"
        "INSERT INTO tb VALUES(5002, CAST(replace(hex(zeroblob(1150000)), '0', 'B') AS BLOB));"
        "COMMIT;")==SQLITE_OK);
      check("w7seg: commit6 pop pooled into null pWriteBuf", dlExecSql(db,
        "BEGIN;"
        "INSERT INTO tb VALUES(5003, CAST(replace(hex(zeroblob(350000)), '0', 'C') AS BLOB));"
        "COMMIT;")==SQLITE_OK);
      check("w7seg: close file db", sqlite3_close(db)==SQLITE_OK);
    }
    dlTestRemoveDb(zDb);
    memAfter = sqlite3_memory_used();
    check("w7seg: no leak after close", memAfter <= memBefore);

    /* In-memory DB exercising direct 8-byte borrow pad store across commits. */
    db = 0;
    check("w7seg: open memdb", sqlite3_open(":memory:", &db)==SQLITE_OK && db!=0);
    if( db ){
      check("w7seg: memdb write", dlExecSql(db,
        "CREATE TABLE tm(id INTEGER PRIMARY KEY, t TEXT);"
        "WITH RECURSIVE c(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM c WHERE i<500) "
        "INSERT INTO tm SELECT i, printf('row_%06d_%080d', i, i) FROM c;")==SQLITE_OK);
      checkI64("w7seg: memdb count", dlQueryInt64(db, "SELECT count(*) FROM tm;", -1), 500);
      check("w7seg: close memdb", sqlite3_close(db)==SQLITE_OK);
    }
  }
}

int main(void){
  sqlite3_mem_methods wrapMem;
  if( sqlite3_config(SQLITE_CONFIG_GETMALLOC, &gRealMem)==SQLITE_OK ){
    wrapMem = gRealMem;
    wrapMem.xMalloc = oomMalloc;
    wrapMem.xRealloc = oomRealloc;
    sqlite3_config(SQLITE_CONFIG_MALLOC, &wrapMem);
  }

  testSumIntRangeEdges();
  testSumBlobRangeEdges();
  testCountLikeEdges();
  testScanInterruptAndProgress();
  testScanSparseLeafFallback();
  testCountRangeRankAndRowCountEst();
  testFaultDeferredVerifyAndMissingTable();
  testLegacyV1AndCorruptSubtreeCounts();
  testFlushPendingForCountOom();
  testCountEqPrefixInLeaf();
  testSorterDirectAndZeroCopy();
  testOrIndexSortKeyAndCursorLayout();
  testRealSorterRadix();
  testRenderNumFastIntDouble();
  testSingleLeafIndexMovetoFast();
  testWave3bDdlAndSingleLeafAndEphemAgg();
  testWave4DiffRecordsFastPath();
  testWave4NodeSearchBlobAndInt();
  testWave4OrigBtreeSortKeyCacheAndAnalyze();
  testWave5VdbeEphemeralAndOpColumn();
  testWave7DiffAndStagingPool();

  return dlTestSummary();
}
