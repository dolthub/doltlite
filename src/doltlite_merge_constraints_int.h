#ifndef DOLTLITE_MERGE_CONSTRAINTS_INT_H
#define DOLTLITE_MERGE_CONSTRAINTS_INT_H

#include "sqliteInt.h"
#include "prolly_hash.h"
#include "prolly_cursor.h"
#include "prolly_cache.h"
#include "chunk_store.h"
#include "doltlite_internal.h"
#include "doltlite_record.h"
#include "doltlite_constraint_violations.h"
#include "prolly_diff.h"

#include <string.h>

typedef struct MergePkInfo MergePkInfo;
struct MergePkInfo {
  int nPk;
  char **azPk;
  char *zPkCols;
};

typedef struct MergeConstraintWalk MergeConstraintWalk;
struct MergeConstraintWalk {
  char **pzErrMsg;
  int *pnFound;
  int bAllowMissingParent;
};

void freeMergePkInfo(MergePkInfo *pPk);
int loadMergePkInfo(sqlite3 *db, const char *zTable, MergePkInfo *pPk);
int finishConstraintStmt(sqlite3_stmt *pStmt, int rc);
void setConstraintError(sqlite3 *db, char **pzErrMsg, int rc);
void doltliteMergeAppendJsonString(sqlite3_str *pJson, const char *z);
int mergeConstraintStoredField(Table *pTab, int iColumn);

int catalogTableChanged(
  struct TableEntry *aAnc, int nAnc,
  struct TableEntry *aCur, int nCur,
  const char *zTable
);
int catalogTableSchemaMatches(
  struct TableEntry *aAnc, int nAnc,
  struct TableEntry *aCur, int nCur,
  const char *zTable
);
int mergeConstraintPrepareNoStrict(
  sqlite3 *db,
  const char *zTable1,
  const char *zSchema2,
  const char *zTable2,
  const char *zSql,
  int bStoredSql,
  sqlite3_stmt **ppStmt
);
typedef int (*MergeUserTableWalk)(
  sqlite3 *db,
  const char *zTable,
  const char *zSql,
  struct TableEntry *aAnc, int nAnc,
  struct TableEntry *aCur, int nCur,
  void *pCtx
);
int walkMergeUserTables(
  sqlite3 *db,
  const ProllyHash *pAncCatHash,
  char **pzErrMsg,
  const char **azTables,
  int nTables,
  int skipUnchanged,
  int wantSql,
  MergeUserTableWalk xWalk,
  void *pCtx
);
u8 *buildRecordFromStmtCols(
  sqlite3_stmt *pStmt, int iStart, int nField, int *pnOut
);
int tableHasRowid(sqlite3 *db, const char *zTable, int *pHasRowid);
int loadMergeRowidSql(sqlite3 *db, const char *zTable,
    char **pzSql, char **pzErrMsg);
int fetchOrphanRow(
  sqlite3 *db, const char *zTable, i64 rowid,
  u8 **ppKey, int *pnKey, u8 **ppVal, int *pnVal
);
int fetchRowByPkFromTable(
  sqlite3 *db, const char *zTable,
  const u8 *pPkRec, int nPkRec, int nPkField,
  u8 **ppKey, int *pnKey, u8 **ppVal, int *pnVal
);
int doltliteDetectMergeColumnFlagViolations(
  sqlite3 *db, const ProllyHash *pAncCatHash, char **pzErrMsg,
  int *pnFound, const char **azTables, int nTables, int bStrict
);
typedef struct MergeChangedRows MergeChangedRows;
struct MergeChangedRows {
  int bUsable;
  int bIntKey;
  int nRow;
  int nAlloc;
  i64 *aRowid;
  u8 **apRec;
  int *anRec;
  int nPk;
  int *aiField;
  char *zKeyPred;
};

typedef struct MergeConstraintTableState MergeConstraintTableState;
struct MergeConstraintTableState {
  int hasRowid;
  int bSchemaUnchanged;
  MergePkInfo pkInfo;
  MergeChangedRows rows;
  char *zRowid;
};

int mergeConstraintTableStateInit(
  sqlite3 *db,
  const char *zTable,
  const char *zAlias,
  struct TableEntry *aAnc, int nAnc,
  struct TableEntry *aCur, int nCur,
  int bLoadChangedRows,
  int bLoadRowidSql,
  char **pzErrMsg,
  MergeConstraintTableState *pState
);
void mergeConstraintTableStateClear(MergeConstraintTableState *pState);

typedef int (*MergeConstraintRowCb)(
  sqlite3_stmt *pStmt,
  int preExisting,
  const char **pzInfo,
  int *pbFreeInfo,
  void *pCtx
);
int mergeConstraintScanViolationStmt(
  sqlite3 *db,
  sqlite3_stmt *pStmt,
  const char *zTable,
  u8 cvType,
  int hasRowid,
  const MergePkInfo *pPk,
  MergeChangedRows *pRows,
  struct TableEntry *aAnc,
  int nAnc,
  int bSchemaUnchanged,
  int bDeferPreExisting,
  MergeConstraintRowCb xRow,
  void *pCtx,
  int *pnFound
);

int mergeParentKeysKept(
  sqlite3 *db, const char *zParent, char **azTo, int nCol,
  struct TableEntry *aAnc, int nAnc,
  struct TableEntry *aCur, int nCur,
  int *pbKept
);

#endif /* DOLTLITE_MERGE_CONSTRAINTS_INT_H */
