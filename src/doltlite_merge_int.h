
#ifndef DOLTLITE_MERGE_INT_H
#define DOLTLITE_MERGE_INT_H

#include "sqliteInt.h"
#include "prolly_hash.h"
#include "chunk_store.h"
#include "doltlite_commit.h"
#include "prolly_three_way_diff.h"
#include "prolly_three_way_merge.h"
#include "prolly_mutmap.h"
#include "prolly_mutate.h"
#include "prolly_cursor.h"
#include "prolly_cache.h"
#include "doltlite_record.h"
#include "doltlite_internal.h"
#include "sortkey.h"

#include <string.h>
#include <ctype.h>

/* Everything about a partial index that does not change per row. Callers that
** walk many rows build one and hand it to the index delta. */
typedef struct DoltlitePartialIndex DoltlitePartialIndex;
struct DoltlitePartialIndex {
  char *zWhere;
  DoltliteColInfo cols;
  sqlite3_stmt *pStmt;
  int colsInit;
};

typedef struct MergeIndexInfo MergeIndexInfo;
struct MergeIndexInfo {
  Pgno iTable;
  ProllyHash oursRoot;
  ProllyHash mergedRoot;
  ProllyMutMap *pEdits;
  int nColumn;
  i16 *aiColumn;
  KeyInfo *pKeyInfo;
  int iPKey;          /* IPK column, -1 if none */
  Index *pIdx;
  DoltlitePartialIndex part;
};

typedef struct ParsedColumn ParsedColumn;
struct ParsedColumn {
  char *zName;
  char *zDef;
};

typedef DoltliteConflictTable MergeConflictTable;

#define MERGE_SCHEMA_CONFLICT_NONTRIGGER 0x01
#define MERGE_SCHEMA_CONFLICT_TRIGGER    0x02

typedef struct MergeLiftedIndex MergeLiftedIndex;
struct MergeLiftedIndex {
  int isTheirs;
  SchemaEntry se;
  int hasEnt;
  struct TableEntry ent;
};

#define SCHEMA_MERGE_DEFAULT 0
#define SCHEMA_MERGE_OURS    1
#define SCHEMA_MERGE_THEIRS  2

typedef struct SchemaRootpageRemap SchemaRootpageRemap;
struct SchemaRootpageRemap {
  Pgno oldPg;
  Pgno newPg;
};

typedef struct IndexMergePatch IndexMergePatch;
struct IndexMergePatch {
  Pgno iTable;
  ProllyHash mergedRoot;
};

typedef struct MergePass1Ctx MergePass1Ctx;
struct MergePass1Ctx {
  sqlite3 *db;
  struct TableEntry *aAnc; int nAnc;
  struct TableEntry *aOurs; int nOurs;
  struct TableEntry *aTheirs; int nTheirs;
  SchemaEntry *aAncSchema; int nAncSchema;
  SchemaEntry *aOursSchema; int nOursSchema;
  SchemaEntry *aTheirsSchema; int nTheirsSchema;
  struct TableEntry *aMerged; int *pnMerged;
  MergeConflictTable **ppConflictTables; int *pnConflictTables;
  int *pTotalConflicts;
  char **pzErrMsg;
  const ProllyHash *pCatAnc;
  const ProllyHash *pCatOurs;
  const ProllyHash *pCatTheirs;
  SchemaMergeAction **ppSchemaActions; int *pnSchemaActions;
  int bDisjointSchemaChanges;
  int bPreferOurMaster;
  /* Branch merge, not revert/cherry-pick/rebase. Dolt merge refusals
  ** apply only here. */
  int bBranchMerge;
  char ***pazReindex; int *pnReindex;
  IndexMergePatch *aPatches;
  int nPatches;
  int nPatchesAlloc;
};

int mergePass1RunChecks(MergePass1Ctx *c);
int mergeShadowHasVtabSchemaConflict(
  sqlite3 *db,
  SchemaEntry *aSchema,
  int nSchema,
  MergeConflictTable *aConflictTables,
  int nConflictTables,
  const char *zShadow
);
int mergeNoteAuxSchemaConflicts(MergePass1Ctx *c);
int mergeNoteRedefinedIndex(MergePass1Ctx *c, const char *zIndex);
int mergeTriggerIsInsteadOf(const char *zSql);
int mergeTriggerTargetSurvives(
  struct TableEntry *aMerged, int nMerged,
  SchemaEntry *aAncSchema, int nAncSchema,
  SchemaEntry *aOursSchema, int nOursSchema,
  SchemaEntry *aTheirsSchema, int nTheirsSchema,
  MergeConflictTable *aConflictTables, int nConflictTables,
  const char *zTblName,
  const char *zTriggerSql
);
int rebuildDisjointSchemaRows(
  sqlite3 *db,
  struct TableEntry *aMerged, int nMerged,
  SchemaEntry *aTheirsSchema, int nTheirsSchema,
  SchemaEntry *aAncSchema, int nAncSchema,
  SchemaEntry *aOursSchema, int nOursSchema,
  MergeConflictTable *aConflictTables, int nConflictTables,
  SchemaRootpageRemap *aRemap, int nRemap,
  const ProllyHash *pOurCatalog, const ProllyHash *pTheirCatalog,
  SchemaMergeAction *aActions, int nActions,
  char ***pazReindex, int *pnReindex
);
int mergeIndexOverDivergentAdd(
  SchemaEntry *aAnc, int nAnc, SchemaEntry *aNew, int nNew,
  SchemaEntry *aOther, int nOther, int iFrom, char **pzCol, int *pbMixed);
int mergePreNormalizeRenamedDependents(
  sqlite3 *db,
  struct TableEntry *aAnc, int nAnc,
  struct TableEntry *aOurs, int nOurs,
  struct TableEntry *aTheirs, int nTheirs,
  SchemaEntry *aAncSchema, int nAncSchema,
  SchemaEntry *aOursSchema, int nOursSchema,
  SchemaEntry *aTheirsSchema, int nTheirsSchema,
  SchemaMergeAction **ppActions, int *pnActions,
  int bTableRenames,
  char **pzErrMsg
);

/* One side column: its stored field (-1 for VIRTUAL), the ancestor slot
** holding its name (-1 if none), and whether ADD COLUMN would fill it
** with NULL. */
typedef struct MergeLayoutCol MergeLayoutCol;
struct MergeLayoutCol {
  int iField;
  int iSrcSlot;
  u8 bAddsAsNull;
};

typedef struct MergeLayout MergeLayout;
struct MergeLayout {
  const MergeLayoutCol *aCol;
  int nCol;
  const int *aAncField;
  int nAnc;
};

/* 1 when z[0..n) ends with a -- line comment (so appending SQL without a
** newline would comment it out). */
int dlEndsWithLineComment(const char *z, int n);

/* Side dropped a column and renamed another onto that name. *pzReused is
** a malloc'd copy of the reused name, or NULL when the kept rows still
** match the names. aSideAnc, when non-NULL, receives the ancestor column
** each side column still holds. */
int mergeRenameHoldingDroppedName(
  sqlite3 *db,
  const ProllyHash *pAncRoot,
  const ProllyHash *pSideRoot,
  u8 ancFlags,
  u8 sideFlags,
  const char *zAncSql,
  const char *zSideSql,
  const char *zTable,
  int *aSideAnc,
  int nSide,
  char **pzReused
);

void mergeMapColumnsToAncestor(
  ParsedColumn *aAnc, int nAnc,
  ParsedColumn *aSide, int nSide,
  int *aSideAnc
);

int mergeStoredFieldsEqual(
  const u8 *pA, int nA, const DoltliteRecordInfo *pAi, int iA,
  const u8 *pB, int nB, const DoltliteRecordInfo *pBi, int iB
);
int mergeLoadReaderColumns(const char *zSql, const char *zTable, DoltliteColInfo *ci);
int mergeReaderRecordSlot(const DoltliteColInfo *ci, int i);

int mergeRenamedValuesLost(
  sqlite3 *db,
  const ProllyHash *pAncRoot,
  const ProllyHash *pSideRoot,
  u8 ancFlags, u8 sideFlags,
  const char *zAncSql, const char *zSideSql, const char *zTable,
  const int *aGuess, u8 *aLost, int *pbLost
);

int mergeMapUnmatchedColumns(
  sqlite3 *db,
  const ProllyHash *pAncRoot,
  const ProllyHash *pSideRoot,
  u8 ancFlags, u8 sideFlags,
  const char *zAncSql, const char *zSideSql, const char *zTable,
  int *aSideAnc, int nSide, char **pzErrMsg
);

int mergeSchemaReusesColumnSlots(
  sqlite3 *db,
  const ProllyHash *pAncRoot, const ProllyHash *pSideRoot,
  u8 ancFlags, u8 sideFlags,
  const char *zAncSql, const char *zSideSql, const char *zTable,
  int bOtherUnchanged, int *pbReuses
);

int mergePass1CheckRenameReusingColumnName(MergePass1Ctx *c);

typedef struct RecField RecField;
struct RecField { u64 st; int off; int len; };

typedef struct MergeDefaultFields MergeDefaultFields;
struct MergeDefaultFields {
  u8 *pRec;
  int nRec;
  RecField *aFields;
  int nFields;
};

int mergeDefaultRecordInitFromColInfo(
  const DoltliteColInfo *ci, u8 **ppRec, int *pnRec
);
int mergeDefaultFieldsInitFromColInfo(
  const DoltliteColInfo *ci, MergeDefaultFields *pOut
);
void mergeDefaultFieldsFree(MergeDefaultFields *p);

int mergeRowEditsColumn(
  sqlite3 *db,
  const ProllyHash *pAncRoot,
  const ProllyHash *pOtherRoot,
  u8 ancFlags,
  u8 otherFlags,
  int iAncField,
  int iOtherField,
  const MergeDefaultFields *pAncDef,
  const MergeDefaultFields *pOtherDef,
  int bNonNullOnly,
  int *pbEdited
);

int canFastMerge(
  sqlite3 *db,
  const char *zName,
  int schemaUnchangedBothSides
);

int mergeRowTable(
  MergePass1Ctx *c, const char *zName, int schemaChanged, int useTheirs,
  sqlite3 **ppSchemaDb, Table **ppTab
);
int mergeDefaultRecordInit(sqlite3 *db, Table *pTab, u8 **ppRec, int *pnRec);
int mergeRebindIndexes(
  MergePass1Ctx *c, MergeIndexInfo *aIdxInfo, int nIdxInfo,
  sqlite3 *pSchemaDb, Table *pTab
);
int mergeFinishRecord(
  sqlite3 *db, Table *pTab, Table *pGenerated, sqlite3_stmt **ppStmt,
  int bIntKey, i64 intKey, u8 **ppRecord, int *pnRecord
);
int mergeCanonicalRows(sqlite3 *db, Table *pTab, u8 flags, ProllyHash *pRoot);
int mergeGeneratedSideRow(
  sqlite3 *db, Table *pTab, sqlite3_stmt **ppStmt, i64 intKey,
  const u8 **ppVal, int *pnVal, u8 **ppOwned
);

/* azRenameOverDrop: ancestor names one side renamed and the other
** dropped. Resolve to the survivor, matching Dolt.
** azDualRename: both sides renamed differently. Not a user conflict;
** pass 2 keeps both. Resolve in row merge so the root stays canonical. */
typedef struct MergeRowPolicy MergeRowPolicy;
struct MergeRowPolicy {
  const char **azRenameOverDrop;
  int nRenameOverDrop;
  const char **azDualRename;
  int nDualRename;
  int nDeleteCompareFields;
  int *aiDeleteCompareFields;
  int bSchemaIsTheirs;
  int nDropFields;
  int *aiDropFields;
  int nUnknownBaseFields;
  int *aiUnknownBaseFields;
  int nInsertFields;
  u8 *aInsertSides;
};

int mergeRowAddedDefaults(
  MergePass1Ctx *c, const char *zName, sqlite3 *pSchemaDb,
  const struct TableEntry *pOurs, const struct TableEntry *pAnc,
  const ProllyHash *pTheirsRoot, int useTheirs,
  ProllyHash *pOurOut, ProllyHash *pAncOut, ProllyHash *pTheirOut
);
int mergeRowPolicy(
  MergePass1Ctx *c, const char *zName, sqlite3 *pSchemaDb, Table *pTab,
  int useTheirs, MergeRowPolicy *pPolicy
);

int mergeTableRows(
  sqlite3 *db,
  Table *pTab,
  const ProllyHash *pAncRoot,
  const ProllyHash *pOursRoot,
  const ProllyHash *pTheirsRoot,
  u8 flags,
  u8 ancFlags,
  u8 theirsFlags,
  ProllyHash *pMergedRoot,
  int *pnConflicts,
  DoltliteConflictRow **ppConflicts,
  MergeIndexInfo *aIndexes,
  int nIndexes,
  const MergeRowPolicy *pPolicy
);

int parseColumns(
  const char *zSql,
  ParsedColumn **ppCols, int *pnCols
);
void freeColumns(ParsedColumn *aCols, int nCols);
int mergeIndexRenamedOnly(SchemaEntry *aAnc, int nAnc,
                          SchemaEntry *aSide, int nSide, const char *zIndex);
int parsedColumnIndexByName(
  ParsedColumn *aCols,
  int nCols,
  const char *zName
);
int parsedColumnDefinitionsMatch(
  const ParsedColumn *pA,
  const ParsedColumn *pB
);
int parsedColumnIsVirtual(const ParsedColumn *pCol);
int parsedColumnAddsAsNull(const ParsedColumn *pCol);
int columnRenamedAt(
  ParsedColumn *aSide, int nSide,
  ParsedColumn *aAnc, int nAnc,
  int iAnc,
  ParsedColumn *aOther, int nOther
);

int trySchemaColumnMerge(
  const char *zAncSql,
  const char *zOursSql,
  const char *zTheirsSql,
  char ***ppAddCols, int *pnAddCols,
  char ***ppDropCols, int *pnDropCols,
  char ***ppRenameCols, int *pnRenameCols,
  int *pSchemaChoice,
  int *pResolvedDivergence,
  char **pzErrDetail
);

int schemaDefinitionsEquivalent(const char *zLeft, const char *zRight);
int schemaColumnWithoutChecks(const char *zDef, char **pzOut);
int schemaColumnNonCheckTextMatches(
  const char *zA, const char *zB, int *pbMatch
);
int schemaNonCheckTextMatches(const char *zA, const char *zB, int *pbMatch);
int schemaApplyDisjointCheckUnions(
  SchemaEntry *aAnc, int nAnc,
  SchemaEntry *aOurs, int nOurs,
  SchemaEntry *aTheirs, int nTheirs
);
int schemaTableChecksUnified(
  SchemaEntry *aAnc, int nAnc,
  SchemaEntry *aOurs, int nOurs,
  SchemaEntry *aTheirs, int nTheirs,
  const char *zName,
  int *pbUnion
);
int schemaRetainedClauseConflict(
  const char *zAnc, const char *zOurs, const char *zTheirs,
  int schemaChoice, char **pzErr
);
int schemaAdoptMergedTableSql(
  SchemaEntry *aAnc, int nAnc,
  SchemaEntry *aOurs, int nOurs,
  SchemaEntry *aTheirs, int nTheirs,
  const char *zName, const char *zFallback, int iTable,
  int schemaChoice, char **pzOursPrev,
  SchemaMergeAction *aAct, int nAct
);
int schemaInstallDeferredClauses(
  sqlite3 *db, const char *zTable, char **azClauses, int nClauses
);

/* Table-level FOREIGN KEY text collected while composing a merge. */
typedef struct DlFk DlFk;
struct DlFk {
  char *zName;
  char *zRaw;
  char *zCols;
};

int dlColsContain(const char *zCols, const char *zName);
int dlCoresMatch(const char *zA, const char *zB, int bStripUnique);
int schemaAddedTablesEquivalent(const SchemaEntry *pA, const SchemaEntry *pB);
int schemaUniqueSideChoice(
  const char *zAnc, const char *zOurs, const char *zTheirs, int *pChoice
);
int dlNeutralSame(const char *zA, const char *zB, int *pb);
int dlMergedNames(
  ParsedColumn *aAnc, int nAnc,
  ParsedColumn *aWin, int nWin,
  ParsedColumn *aOth, int nOth,
  char ***paz, int *pn
);
int dlUnionCols(
  ParsedColumn *a, int na, ParsedColumn *b, int nb, ParsedColumn *c, int nc,
  ParsedColumn **pp, int *pn
);
int dlRefClass(
  const char *zCols, char **azMerged, int nMerged,
  ParsedColumn *aWin, int nWin
);
int dlCutSpan(char **pzSql, const char *hit, const char *end);
int dlCutRaw(char **pzSql, const char *zRaw);
const char *dlFindClause(const char *zSql, const char *zRaw);
int dlRewriteColumns(
  const char *zSql, char **azName, char **azDef, int nRep,
  char **pzOut, int *pChanged
);
int dlDeferRaw(
  SchemaMergeAction *a, int n, const char *zTable, const char *zRaw
);
void dlFksFree(DlFk *a, int n);
int dlCollectFks(const char *zSql, DlFk **pp, int *pn);
int dlFkSame(const DlFk *a, const DlFk *b);
int dlFkCorresponds(const DlFk *a, const DlFk *b);
int dlPushRaw(char ***paz, int *pn, int *pAlloc, const char *z);
int mergePromoteMasterSchemaConflicts(
  struct TableEntry *aAnc, int nAnc,
  SchemaEntry *aAncSchema, int nAncSchema,
  SchemaEntry *aOursSchema, int nOursSchema,
  SchemaEntry *aTheirsSchema, int nTheirsSchema,
  MergeConflictTable **ppConflictTables,
  int *pnConflictTables,
  int *pTotalConflicts
);

void freeConflictRows(DoltliteConflictRow *aRows, int nRows);
void freeAddedColumns(char **azCols, int nCols);

int appendConflictTable(
  MergeConflictTable **ppConflictTables,
  int *pnConflictTables,
  const char *zName,
  int nConflicts,
  DoltliteConflictRow *aConflictRows
);

int appendSchemaConflict(
  MergeConflictTable **ppConflictTables,
  int *pnConflictTables,
  const char *zTable,
  const char *zObject,
  int *pAddedTable
);

int recordSchemaColumnChanges(
  SchemaMergeAction **ppSchemaActions,
  int *pnSchemaActions,
  const char *zName,
  char **azAddCols,
  int nAddCols,
  char **azDropCols,
  int nDropCols,
  char **azRenameCols,
  int nRenameCols
);

int recordSchemaAddColumns(
  SchemaMergeAction **ppSchemaActions,
  int *pnSchemaActions,
  const char *zName,
  char **azAddCols,
  int nAddCols
);

int schemaEntryChangedByName(
  SchemaEntry *aAnc, int nAnc,
  SchemaEntry *aSide, int nSide,
  const char *zName
);

int schemaEntryChangedByType(
  SchemaEntry *aAnc, int nAnc,
  SchemaEntry *aSide, int nSide,
  const char *zType,
  const char *zName
);

int hasSchemaConflictObject(
  MergeConflictTable *aConflictTables,
  int nConflictTables,
  const char *zObject
);

int hasTriggerSchemaConflict(
  MergeConflictTable *aConflictTables,
  int nConflictTables,
  const char *zTrigger
);

int hasSchemaConflictTable(
  MergeConflictTable *aConflictTables,
  int nConflictTables,
  const char *zTable
);

int hasAnySchemaConflict(
  MergeConflictTable *aConflictTables,
  int nConflictTables
);

int mergePreLiftIndexOverAddedColumn(
  struct TableEntry *aOurs, int *pnOurs,
  struct TableEntry *aTheirs, int *pnTheirs,
  SchemaEntry *aAncSchema, int nAncSchema,
  SchemaEntry *aOursSchema, int *pnOursSchema,
  SchemaEntry *aTheirsSchema, int *pnTheirsSchema,
  SchemaMergeAction **ppActions, int *pnActions,
  MergeLiftedIndex **paLifted, int *pnLifted
);

int mergeReconcileLiftedIndexes(
  MergeLiftedIndex *aLifted, int nLifted,
  struct TableEntry **paOurs, int *pnOurs,
  SchemaEntry **paOursSchema, int *pnOursSchema,
  struct TableEntry *aMerged, int *pnMerged,
  MergeConflictTable **ppConflictTables, int *pnConflictTables,
  SchemaMergeAction **ppActions, int *pnActions
);

void mergeFreeLiftedIndexes(MergeLiftedIndex *aLifted, int nLifted);

int mergePreDetectDualIndexOverlap(
  SchemaEntry *aAnc, int nAnc,
  SchemaEntry *aOurs, int nOurs,
  SchemaEntry *aTheirs, int nTheirs,
  MergeConflictTable **ppConflictTables,
  int *pnConflictTables,
  int *pTotalConflicts
);

int mergeIndexNamesColumn(const char *zSql, const char *zName, int *pbFound);
int mergeIndexColumnRenamedAway(
  const char *zIndexSql,
  const char *zAncTableSql,
  const char *zSideTableSql,
  char **pzColumn
);

int mergeIndexOverGoneColumn(
  SchemaEntry *aAnc, int nAnc,
  SchemaEntry *aOurs, int nOurs,
  SchemaEntry *aTheirs, int nTheirs,
  const char *zIndex,
  const char *zTable
);
int mergeIndexColumnGoneFrom(
  const char *zIndexSql,
  const char *zAncTableSql,
  const char *zSideTableSql,
  char **pzColumn
);

int mergeIndexFollowsDualRename(
  SchemaEntry *aAnc, int nAnc,
  SchemaEntry *aOurs, int nOurs,
  SchemaEntry *aTheirs, int nTheirs,
  const SchemaEntry *pAnc,
  const SchemaEntry *pOurs,
  const SchemaEntry *pTheirs
);

int replayDropsDisjointSchemaObject(
  SchemaEntry *aAncSchema, int nAncSchema,
  SchemaEntry *aTheirsSchema, int nTheirsSchema
);

SchemaEntry *findSchemaEntryByRootpage(
  SchemaEntry *aSchema,
  int nSchema,
  Pgno iRootpage
);

int mergeTableRenameOtherDrop(
  struct TableEntry *aAnc, int nAnc,
  struct TableEntry *aDropped, int nDropped,
  struct TableEntry *aRenamed, int nRenamed,
  SchemaEntry *aAncSchema, int nAncSchema,
  SchemaEntry *aRenamedSchema, int nRenamedSchema,
  struct TableEntry *pRenamed,
  const char **pzAncName
);


struct TableEntry *findCatalogEntryBySchemaObject(
  struct TableEntry *aCat,
  int nCat,
  SchemaEntry *aSchema,
  int nSchema,
  const char *zType,
  const char *zName,
  const char *zTblName
);

typedef struct MergeColDefaults MergeColDefaults;
struct MergeColDefaults {
  DoltliteSerialValue *aVal;
  u8 **apOwned;
  u8 *aKnown;
  int nCol;
};
void mergeColDefaultsFree(MergeColDefaults *p);
int mergeColDefaultsLoad(const char *zSql, const char *zTable,
                         int bTrackKnown, MergeColDefaults *pOut);
int mergeColBackfillKnown(sqlite3 *db, Table *pTab, int iCol, int *pbKnown);
int doltliteColumnIsVirtual(const Table *pTab, int iCol);
int doltliteSerialValueFromSqliteValue(
  sqlite3_value *pVal,
  u8 aff,
  int bCopyBytes,
  DoltliteSerialValue *pOut,
  u8 **ppOwned
);
int doltliteColumnDefaultSerialValue(sqlite3 *db, Table *pTab, int iCol,
                                     DoltliteSerialValue *pOut, u8 **ppKeep);
int doltlitePrepareIndexExpr(sqlite3 *db, Table *pTab, Expr *pExpr,
                              int iGenerated, sqlite3_stmt **ppStmt);
int doltliteBindRecordToExprStmt(
  sqlite3 *db,
  sqlite3_stmt *pStmt,
  Table *pTab,
  const u8 *pRec, int nRec,
  const DoltliteRecordInfo *pInfo,
  const DoltliteColInfo *pCols,
  int iPKey,
  int bBindRowid,
  i64 intKey
);
int doltliteStepExprToSerialValue(
  sqlite3_stmt *pStmt,
  int bFinalize,
  DoltliteSerialValue *pOut,
  u8 **ppKeep
);
int doltlitePartialIndexWhereSql(sqlite3 *db, Index *pIdx, char **pzWhere);
int doltlitePartialIndexMatchesRecord(sqlite3 *db, Index *pIdx,
                                      const char *zWhere,
                                      const u8 *pRec, int nRec,
                                      i64 intKey,
                                      const DoltliteColInfo *pCols,
                                      sqlite3_stmt **ppCached,
                                      int *pMatch);

int doltlitePartialIndexLoad(sqlite3 *db, Index *pIdx,
                             DoltlitePartialIndex *pOut);
void doltlitePartialIndexClear(DoltlitePartialIndex *p);

int doltliteIndexMutMapRowDelta(
  sqlite3 *db,
  Index *pIdx,
  ProllyMutMap *pMap,
  const i16 *aiColumn, int nIdxCol,
  KeyInfo *pKeyInfo,
  int iPKey, i64 intKey,
  const u8 *pTreeKey, int nTreeKey,
  const u8 *pOldVal, int nOldVal,
  const u8 *pNewVal, int nNewVal,
  DoltlitePartialIndex *pPart
);

int normalizeSideToMergedLayout(
  sqlite3 *db,
  const char *zTable,
  const ProllyHash *pOursRoot,
  const ProllyHash *pTheirsRoot,
  u8 flags,
  u8 srcFlags,
  const char *zAncSql,
  const char *zOursSql,
  const char *zTheirsSql,
  int bFillSharedDefaults,
  const char *zSharedSql,
  const ProllyHash *pAncRoot,
  u8 ancFlags,
  ProllyHash *pOutRoot,
  char **pzErrMsg
);

int tryResolveSchemaDivergence(
  sqlite3 *db,
  const char *zName,
  const struct TableEntry *pAnc,
  const struct TableEntry *pOurs,
  const struct TableEntry *pTheirs,
  const ProllyHash *pCatAnc,
  const ProllyHash *pCatOurs,
  const ProllyHash *pCatTheirs,
  SchemaMergeAction **ppSchemaActions,
  int *pnSchemaActions,
  int *pSkipRowMerge,
  int *pSchemaChoice,
  char **pzErrMsg
);

int mergeAppendReindexName(char ***paz, int *pn, const char *zName);
int mergeFilterDerivedShadowConflicts(sqlite3 *db,
    struct TableEntry *aMerged, int nMerged,
    MergeConflictTable *aConflictTables, int *pnConflictTables,
    int *pTotalConflicts, char ***pazRebuild, int *pnRebuild,
    char **pzRefuse);
int mergeScheduleChangedDerivedShadows(sqlite3 *db,
    struct TableEntry *aAnc, int nAnc,
    struct TableEntry *aOurs, int nOurs,
    struct TableEntry *aTheirs, int nTheirs,
    struct TableEntry *aMerged, int nMerged,
    const MergeConflictTable *aConflictTables, int nConflictTables,
    char ***pazRebuild, int *pnRebuild, char **pzRefuse);

int mergeCatalogPass1(
  sqlite3 *db,
  struct TableEntry *aAnc, int nAnc,
  struct TableEntry *aOurs, int nOurs,
  struct TableEntry *aTheirs, int nTheirs,
  SchemaEntry *aAncSchema, int nAncSchema,
  SchemaEntry *aOursSchema, int nOursSchema,
  SchemaEntry *aTheirsSchema, int nTheirsSchema,
  struct TableEntry *aMerged, int *pnMerged,
  MergeConflictTable **ppConflictTables, int *pnConflictTables,
  int *pTotalConflicts,
  char **pzErrMsg,
  const ProllyHash *pCatAnc,
  const ProllyHash *pCatOurs,
  const ProllyHash *pCatTheirs,
  SchemaMergeAction **ppSchemaActions, int *pnSchemaActions,
  int bDisjointSchemaChanges,
  int bPreferOurMaster,
  int bBranchMerge,
  char ***pazReindex, int *pnReindex
);

int mergeCatalogPass2(
  sqlite3 *db,
  struct TableEntry *aAnc, int nAnc,
  struct TableEntry *aOurs, int nOurs,
  struct TableEntry *aTheirs, int nTheirs,
  SchemaEntry *aAncSchema, int nAncSchema,
  SchemaEntry *aOursSchema, int nOursSchema,
  SchemaEntry *aTheirsSchema, int nTheirsSchema,
  struct TableEntry *aMerged, int *pnMerged,
  Pgno *piNextMerged,
  int bDisjointSchemaChanges,
  int bBranchMerge,
  MergeConflictTable *aConflictTables,
  int nConflictTables,
  SchemaRootpageRemap **ppaRemap,
  int *pnRemap,
  char ***pazReindex,
  int *pnReindex,
  char **pzErrMsg
);

/* Cells where the merge bases of a virtual merge base conflicted. The base
** keeps the older value there, so a merge against it must treat each such
** cell as changed on both sides. */
typedef struct VirtualBaseCells VirtualBaseCells;
typedef struct VirtualBaseMerge VirtualBaseMerge;
struct VirtualBaseMerge {
  VirtualBaseCells *pCheck;
  VirtualBaseCells *pCollect;
  int bRefuse;
};
VirtualBaseCells *doltliteVirtualBaseCellsNew(void);
void doltliteVirtualBaseCellsFree(VirtualBaseCells *p);
int doltliteVirtualBaseCellsAdd(VirtualBaseCells **ppDst, VirtualBaseCells *pSrc);
int doltliteVirtualBaseMergeChecks(sqlite3 *db, const char *zTable);
int doltliteVirtualBaseMergeTouches(sqlite3 *db, const char *zTable);

typedef struct VbRow VbRow;
typedef struct VbTable VbTable;
typedef struct MergeVbSides MergeVbSides;
struct MergeVbSides {
  int bBase, bL, bR;
  const u8 *pL, *pR;
  int nL, nR;
};
const VbRow *mergeVbFindRow(VbTable *pTab, const ThreeWayChange *pChange);
int mergeVbRowForces(const VbRow *pRow, int iField);
int mergeVbRowWhole(const VbRow *pRow);
int mergeVbCollect(
  VirtualBaseCells *p, const char *zTable, const ThreeWayChange *pChange,
  int bWholeRow, const int *aiField, int nField
);
int mergeVbBind(
  sqlite3 *db, const char *zTable, int bSchemaChanged,
  VbTable **ppCheck, VirtualBaseCells **ppCollect
);
int mergeVbOneSided(const ThreeWayChange *p, MergeVbSides *pSides);
int mergeWithKeyRecords(sqlite3*, const char *zTable, int bDropPolicy,
                        int bVbCheck, const ThreeWayChange*,
                        ThreeWayDiffCallback, void*);
void mergeVbConflictChange(
  const ThreeWayChange *p, const MergeVbSides *pSides, ThreeWayChange *pOut
);

#define MERGE_WALK_RAW           0
#define MERGE_WALK_PARSE_LENIENT 1
#define MERGE_WALK_PARSE_STRICT  2

typedef int (*MergeSharedRowCb)(
  const u8 *pAncVal, int nAncVal, const DoltliteRecordInfo *pAncInfo,
  const u8 *pSideVal, int nSideVal, const DoltliteRecordInfo *pSideInfo,
  void *pCtx
);
int mergeWalkSharedRows(
  sqlite3 *db,
  const ProllyHash *pAncRoot,
  const ProllyHash *pSideRoot,
  u8 ancFlags,
  u8 sideFlags,
  int parseMode,
  MergeSharedRowCb xRow,
  void *pCtx
);

int mergeSqlNamesColumn(const char *zSql, const char *zType,
                        const char *zColumn);
int mergeSqlNamesTable(const char *zSql, const char *zType,
                       const char *zTable);
int mergeTextsEqualModuloRenames(
  const char *zAnc, const char *zSide, char **azPairs, int nPairs
);
char *mergeRewriteInverse(
  const char *zSql, const char *zType, char **az, int n
);
char *mergeRewriteIdent(const char *zSql, const char *zOld, const char *zNew);

static SQLITE_INLINE int doltliteMergeNextSqlToken(
  const char **pp,
  int *pType
){
  int n;
  *pType = 0;
  while( **pp ){
    n = sqlite3GetToken((const u8*)*pp, pType);
    if( n<=0 ) return 0;
    if( *pType!=TK_SPACE && *pType!=TK_COMMENT ) return n;
    *pp += n;
  }
  return 0;
}

char *doltliteQualifyCreateObjectMain(const char *zSql, int wantTok);
int doltliteMergeRejectActiveOpState(
  sqlite3_context *ctx,
  const char *zVerb,
  int bRebaseStyleMessages
);
int doltliteMergeRejectLifecycleArgs(
  sqlite3_context *ctx,
  int isAbort,
  int isContinue,
  int hasOtherArgs,
  const char *zOtherErr
);

void doltliteAbortInternalTxn(sqlite3 *db, int *pRc);

#define DOLTLITE_POST_MERGE_WRAP_TXN              0x01
#define DOLTLITE_POST_MERGE_IGNORE_MISSING_INDEX  0x02
#define DOLTLITE_POST_MERGE_ANALYZE               0x04
#define DOLTLITE_POST_MERGE_REINDEX_BEFORE_SCHEMA 0x08

int doltliteApplyPostMergeCatalogActions(
  sqlite3 *db,
  const ProllyHash *pAncCat,
  const ProllyHash *pTheirCat,
  ProllyHash *pCatalogHash,
  SchemaMergeAction *aSchemaActions,
  int nSchemaActions,
  char **azReindex,
  int nReindex,
  char **azRebuildVtabs,
  int nRebuildVtabs,
  int flags,
  char **pzErr
);

#endif /* DOLTLITE_MERGE_INT_H */
