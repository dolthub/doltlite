
#ifndef DOLTLITE_CONSTRAINT_VIOLATIONS_H
#define DOLTLITE_CONSTRAINT_VIOLATIONS_H

#include "sqliteInt.h"

#define DOLTLITE_CV_FOREIGN_KEY      1
#define DOLTLITE_CV_UNIQUE_INDEX     2
#define DOLTLITE_CV_CHECK_CONSTRAINT 3
#define DOLTLITE_CV_NOT_NULL         4
#define DOLTLITE_CV_STRICT_TYPE      5

typedef struct ConstraintViolationRow ConstraintViolationRow;
struct ConstraintViolationRow {
  u8 violationType;
  i64 intKey;
  u8 *pKey;  int nKey;
  u8 *pVal;  int nVal;
  char *zInfo;
};

typedef struct ConstraintViolationTable ConstraintViolationTable;
struct ConstraintViolationTable {
  char *zName;
  int nRows;
  ConstraintViolationRow *aRows;
};


int doltliteAppendConstraintViolation(
  sqlite3 *db,
  const char *zTable,
  u8 violationType,
  i64 intKey,
  const u8 *pKey, int nKey,
  const u8 *pVal, int nVal,
  const char *zInfoJson
);

int doltliteClearAllConstraintViolations(sqlite3 *db);

/* Begin loads; appends accumulate; End persists if commit!=0. Not nestable. */
int doltliteConstraintViolationBatchBegin(sqlite3 *db);
int doltliteConstraintViolationBatchEnd(sqlite3 *db, int commit);
int doltliteConstraintViolationBatchActive(sqlite3 *db);
int doltliteConstraintViolationBatchDropTables(
  sqlite3 *db,
  const char *const *azTables,
  int nNames
);

int doltliteConstraintViolationsRegister(sqlite3 *db);

void *doltliteGetCvBatch(sqlite3 *db);
void doltliteSetCvBatch(sqlite3 *db, void *pBatch);

int doltliteMergeMainTableExists(sqlite3 *db, const char *zTable, int *pExists);

typedef int (*DlFramedStoreBytes)(
  sqlite3 *db, ChunkStore *cs, const u8 *pData, int nData, int nTables
);
typedef int (*DlCatalogGetHash)(sqlite3 *db, ProllyHash *pHash);
typedef int (*DlCatalogSetHash)(sqlite3 *db, const ProllyHash *pHash);

int dlFramedLoadAllHash(
  ChunkStore *cs,
  const ProllyHash *pHash,
  const DlFramedCodec *pCodec,
  size_t szTable,
  size_t offName,
  size_t offNRows,
  size_t offARows,
  void **ppTables, int *pnTables,
  void (*xFreeTables)(void *aTables, int nTables)
);
int dlFramedLoadNamedHash(
  ChunkStore *cs,
  const ProllyHash *pHash,
  const DlFramedCodec *pCodec,
  const char *zTableName,
  char **pzName, int *pnRows, void **ppRows, int *pFound
);
int dlFramedApplyRowDeletes(
  sqlite3 *db,
  ChunkStore *cs,
  const ProllyHash *pHash,
  const DlFramedCodec *pCodec,
  const char *zTableName,
  const i64 *aRowid, int nRowid,
  DlFramedStoreBytes xStoreBytes
);
void dlRowDeletesFinishStatement(
  Vdbe *pStmt,
  void **ppDeletes,
  const DlFramedCodec *pCodec,
  DlCatalogGetHash xGetCatalog,
  DlCatalogSetHash xSetCatalog,
  DlFramedStoreBytes xStoreBytes
);
int dlRowDeletesVtabUpdate(
  sqlite3_vtab *pVtab,
  sqlite3 *db,
  const char *zTableName,
  int bViolations,
  const char *zErrMsg,
  int nArg,
  sqlite3_value **apArg
);
int dlRowVtabBestIndexCost10(sqlite3_vtab *v, sqlite3_index_info *p);

#endif
