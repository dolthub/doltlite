#ifndef DOLTLITE_VTAB_UTIL_H
#define DOLTLITE_VTAB_UTIL_H

#include "sqliteInt.h"
#include "prolly_hash.h"
#include "prolly_cursor.h"
#include "prolly_cache.h"
#include "chunk_store.h"
#include "doltlite_record.h"
#include "doltlite_internal.h"

int sqlite3DoltliteVtabConstraintIsCorrelated(sqlite3_index_info *pIdxInfo,
                                              int iConstraint);
int sqlite3DoltliteVtabConstraintIsParam(sqlite3_index_info *pIdxInfo,
                                         int iConstraint);

/* Shared (db, zTableName, cols) prefix; AtVtab and HistVtab start with this. */
typedef struct DoltliteVtabCommon DoltliteVtabCommon;
struct DoltliteVtabCommon {
  sqlite3_vtab base;
  sqlite3 *db;
  char *zTableName;
  DoltliteColInfo cols;
};

/* Shared cursor prefix (prolly cursor, intKey, pVal/nVal, hasRow, iRowid). */
typedef struct DoltliteVtabCursorCommon DoltliteVtabCursorCommon;
struct DoltliteVtabCursorCommon {
  sqlite3_vtab_cursor base;
  ProllyCursor tblCur;
  int tblCurOpen;
  u8 rootIntKey;
  i64 intKey;
  u8 *pVal;
  int nVal;
  int hasRow;
  i64 iRowid;
  u64 keyHash;
};

typedef struct DoltlitePkRange DoltlitePkRange;
struct DoltlitePkRange {
  i64 pkLo;
  i64 pkHi;
  int hasPkLo;
  int hasPkHi;
  int pkLoStrict;
  int pkHiStrict;
  int isEmpty;            /* NULL bound: scan matches nothing. */
};

typedef struct DoltlitePkScan DoltlitePkScan;
struct DoltlitePkScan {
  DoltlitePkRange pkRange;
  u8 *pPkBlob;
  int nPkBlob;
  int idxNum;
  int pkSeekable;
  int pkBlobSeekable;
};

void doltliteVtabCommonReset(DoltliteVtabCursorCommon *c);
int doltliteVtabCommonCaptureRowSide(
  DoltliteVtabCursorCommon *c, sqlite3 *db, const char *zTableName,
  const DoltliteSideCols *pSide
);
int doltliteSideColsMatchIntPk(
  const DoltliteSideCols *pSide,
  const DoltliteColInfo *pDeclared
);
int doltliteBestIndexClusteredPkEq(
  sqlite3_index_info *pInfo,
  const DoltliteColInfo *ci,
  const Index *pPk,
  int idxEq,
  int *pnArg
);
void doltlitePkScanClear(DoltlitePkScan *p);
int doltlitePkScanParseArgs(
  DoltlitePkScan *pScan,
  sqlite3 *db,
  const char *zTableName,
  int bIntPk,
  int nPkCols,
  int idxNum,
  int idxEq, int idxGe, int idxLe, int idxGt, int idxLt,
  int argc, sqlite3_value **argv,
  int bBuildBlob,
  int *piArg,
  int *pEmpty
);
int doltliteVtabParsePkArgs(
  DoltlitePkScan *pScan,
  const DoltliteVtabCommon *v,
  int idxNum,
  int idxEq, int idxGe, int idxLe, int idxGt, int idxLt,
  int argc, sqlite3_value **argv,
  int bBuildBlob,
  int *piArg,
  int *pEmpty
);
int doltlitePkCursorOpen(
  ProllyCursor *pCur,
  int *pCurOpen,
  DoltlitePkScan *pScan,
  ChunkStore *cs,
  ProllyCache *pCache,
  const ProllyHash *pTableRoot,
  u8 flags,
  int bAllowIntSeek,
  int bAllowBlobSeek,
  int idxEq,
  int idxAny
);
int doltlitePkCursorNext(
  ProllyCursor *pCur,
  int *pCurOpen,
  const DoltlitePkScan *pScan,
  int idxEq
);
int doltliteVtabOpenPkScan(
  DoltliteVtabCursorCommon *c,
  DoltlitePkScan *pScan,
  const DoltliteVtabCommon *v,
  const DoltliteSideCols *pSide,
  ChunkStore *cs,
  ProllyCache *pCache,
  const ProllyHash *pTableRoot,
  u8 flags,
  Table *pLiveTab,
  int idxEq,
  int idxAny
);
int doltliteVtabCommonDisconnect(sqlite3_vtab *pVtab);
int doltliteVtabCommonEof(sqlite3_vtab_cursor *cur);
int doltliteVtabCommonRowid(sqlite3_vtab_cursor *cur, sqlite3_int64 *r);

/* Allocates nByte (>= sizeof(DoltliteVtabCommon)); caller fills trailing fields. */
int doltliteLoadHistoricalTableColumns(sqlite3*, const char*, const char*,
                                       DoltliteColInfo*, char**);
int doltliteVtabConnectTable(
  sqlite3 *db, int argc, const char *const *argv,
  const char *zPrefix, int nByte,
  char *(*xBuildSchema)(const DoltliteColInfo*),
  int historical,
  sqlite3_vtab **ppVtab, char **pzErr
);
int doltliteVtabArgText2(
  sqlite3_vtab *pVtab,
  sqlite3_value *pVal,
  const char *zPrefix,
  const char *zSuffix,
  const char **pzOut
);
int doltliteVtabSetNotFoundError(
  sqlite3_vtab *pVtab,
  sqlite3 *db,
  int rc,
  const char *zFmt,
  ...
);

int doltliteBestIndexIntPkRange(
  sqlite3_index_info *pInfo,
  int iPkCol,
  int idxEq,
  int idxGe,
  int idxLe,
  int idxGt,
  int idxLt,
  double fullCost,
  sqlite3_int64 fullRows,
  double eqCost,
  sqlite3_int64 eqRows,
  double rangeCost,
  sqlite3_int64 rangeRows,
  int *pnArg
);
int doltliteDeclareVtab(sqlite3 *db, const char *zSchema);

/* The name doltliteAppendDisambiguatedColumnList gives column iName: the
** prefixed name, suffixed with _1, _2, ... while it collides with another
** column or a reserved name. NULL on OOM; the caller frees it. */
char *doltliteDisambiguatedColumnName(
  char *const *azName,
  int nName,
  int iName,
  const char *zPrefix,
  const char *const *azReserved,
  int nReserved
);
int doltliteAppendDisambiguatedColumnList(
  sqlite3_str *pStr,
  char *const *azName,
  int nName,
  const char *zPrefix,
  const char *zSep,
  const char *const *azReserved,
  int nReserved,
  int iIntegerPk,
  char *const *azDecl
);

#define DOLTLITE_LOAD_ROOT_EXACT   0x01
#define DOLTLITE_LOAD_ROOT_WORKING 0x02

int doltliteVtabLoadTableRootOrEmpty(
  sqlite3_vtab *pVtab,
  sqlite3 *db,
  const ProllyHash *pCatHash,
  const char *zTableName,
  int loadFlags,
  ProllyHash *pRoot,
  u8 *pFlags,
  ProllyHash *pSchemaHash,
  int *pFound
);
const sqlite3_module *doltliteHistoryTableModule(void);

#endif
