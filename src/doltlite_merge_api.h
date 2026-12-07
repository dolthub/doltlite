#ifndef DOLTLITE_MERGE_API_H
#define DOLTLITE_MERGE_API_H

#include "doltlite_internal.h"

int doltliteDetectConstraintViolationsInTxn(
  sqlite3 *db,
  const ProllyHash *pAncCat,
  int *pnViolations,
  char **pzErr
);
int doltliteDetectConstraintViolationsFiltered(
  sqlite3 *db,
  const ProllyHash *pAncCatHash,
  const char **azTables,
  int nTables,
  int bPersist,
  int bAllowMissingParent,
  int *pnViolations,
  char **pzErr
);

int doltliteMergeRef(
  sqlite3 *db,
  sqlite3_context *context,
  const char *zBranch,
  const char *zMessage,
  const char *zAuthorName,
  const char *zAuthorEmail,
  int noFastForward,
  int fastForwardOnly,
  int noCommit,
  int squash
);

/* *pDirty is set when a pull must refuse. Tables matched by dolt_ignore are
** omitted; *pIgnored is their catalog so a fast-forward can put them back. */
int doltliteSeparateIgnoredChanges(
  sqlite3 *db,
  int *pDirty,
  ProllyHash *pIgnored,
  char **pzErr
);
int doltliteAttachIgnoredCatalog(
  sqlite3 *db,
  const ProllyHash *pTarget,
  const ProllyHash *pIgnored,
  ProllyHash *pWorking,
  char **pzErr
);

/* nTables<=0 scans every user table. */
int doltliteDetectMergeFkViolations(sqlite3 *db, const ProllyHash *pAncCatHash,
                                    char **pzErrMsg, int *pnFound,
                                    const char **azTables, int nTables,
                                    int bAllowMissingParent);
int doltliteIndexHasNonBinaryCollation(const Index *pIdx);
int doltliteDetectMergeUniqueViolations(sqlite3 *db, const ProllyHash *pAncCatHash,
                                        char **pzErrMsg, int *pnFound,
                                        const char **azTables, int nTables);
int doltliteDetectMergeCheckViolations(sqlite3 *db, const ProllyHash *pAncCatHash,
                                       char **pzErrMsg, int *pnFound,
                                       const char **azTables, int nTables);
int doltliteDetectMergeColumnFlagViolations(
  sqlite3 *db, const ProllyHash *pAncCatHash, char **pzErrMsg,
  int *pnFound, const char **azTables, int nTables, int bStrict
);
int doltliteTableHasRowConstraints(
  Table *pTab, int bIncludeFk, int bIncludePkCollation
);
int doltliteDetectRowConstraintViolationsBatch(
  sqlite3 *db,
  const ProllyHash *pAncCatHash,
  const char **azTables,
  int nTables,
  int bIncludeFk,
  int bPersist,
  int bAllowMissingParent,
  int *pnViolations,
  char **pzErr
);

int doltliteLoadFirstParentCommit(
  sqlite3 *db, const DoltliteCommit *pCommit, DoltliteCommit *pParentCommit
);
int doltliteLoadHeadAndParentedCommit(
  sqlite3 *db,
  const ProllyHash *pTargetHash,
  ProllyHash *pOurHead,
  DoltliteCommit *pTargetCommit,
  DoltliteCommit *pParentCommit,
  DoltliteCommit *pOurCommit
);

typedef struct DoltliteApplyMergeOpts DoltliteApplyMergeOpts;
struct DoltliteApplyMergeOpts {
  sqlite3_context *context;
  const ProllyHash *ancCatHash;
  const ProllyHash *ourCatHash;
  const ProllyHash *theirCatHash;
  const ProllyHash *ourHead;
  const ProllyHash *pCommitOurCatHash;
  const char *zMessage;
  const char *zAuthorName;
  const char *zAuthorEmail;
  const ProllyHash *pTheirCommit;
  int bPreferOurMaster;
  int bRejectUnchanged;
  int noSeal;
  int *pnConflicts;
  int *pnViolations;
  char **pzApplyErr;
  char *hexBuf;
};
int applyMergedCatalogAndCommit(
  sqlite3 *db,
  const DoltliteApplyMergeOpts *pOpts
);

void doltliteConflictRowFree(DoltliteConflictRow *pRow);
void doltliteReplayFinish(sqlite3_context*, int, int, const char*, const char*);
int doltliteCommitValidateForeignKeyParents(
  sqlite3*, sqlite3_context*, const ProllyHash*
);
int doltliteCommitInternalTxn(sqlite3 *db);
int doltliteMergeAutocommitTxnBegin(sqlite3 *db, int *pbBegan);
int doltliteMergeAutocommitTxnEnd(sqlite3 *db, int bBegan, int rc);

typedef struct SchemaMergeAction SchemaMergeAction;
struct SchemaMergeAction {
  char *zTableName;
  char **azAddColumns;
  int nAddColumns;
  char **azDropColumns;
  int nDropColumns;
  /* Flat old,new rename pairs the merged layout still needs. */
  char **azRenameColumns;
  int nRenameColumns;
  /* Table constraints applied after ADD COLUMN, once those columns exist. */
  char **azClauses;
  int nClauses;
  /* Rename the whole table to this name, before any column action runs. */
  char *zRenameTable;
  /* Flat name,sql pairs the rename must leave as written: views and trigger
  ** bodies the renaming branch never held keep the old table name. */
  char **azKeepText;
  int nKeepText;
  /* CREATE INDEX statements run after every column action: indexes one
  ** branch added over a column the adopted table text does not have yet. */
  char **azCreateIndexes;
  int nCreateIndexes;
};

void freeSchemaMergeActions(SchemaMergeAction *a, int n);
int doltliteMergeRenameKeepText(SchemaMergeAction *pAct,
    SchemaEntry *aSide, int nSide, SchemaEntry *aOther, int nOther);
int doltliteApplyMergeSchemaActions(sqlite3 *db,
    const ProllyHash *pAncCatHash, const ProllyHash *pTheirCatHash,
    SchemaMergeAction *aSchemaActions, int nSchemaActions,
    ProllyHash *pMergedCatHash, char **pzErr);

int doltliteMergeCatalogs(sqlite3 *db,
    const ProllyHash *ancestor, const ProllyHash *ours,
    const ProllyHash *theirs, ProllyHash *pMergedHash,
    int *pnConflicts, char **pzErrMsg,
    SchemaMergeAction **ppActions, int *pnActions,
    int bPreferOurMaster,
    int bBranchMerge,
    char ***pazReindex, int *pnReindex,
    char ***pazRebuildVtabs, int *pnRebuildVtabs);
int doltliteFtsIsContentless(Table *pTab);
int doltliteRebuildVirtualTables(sqlite3 *db, char **azRebuild, int nRebuild);
int doltliteReindexNamedIndexes(sqlite3 *db, char **az, int n,
                                int bSkipMissing);
int doltliteTableSchemaConflictDetail(const char *zAncestorSql,
    const char *zOurSql, const char *zTheirSql, char **pzDetail);
int doltliteSessionHasSchemaConflicts(sqlite3 *db, int *pHas);
int doltliteRenameConflictTables(sqlite3 *db,
    const SchemaMergeAction *aActions, int nActions);
int doltliteForEachConflict(sqlite3 *db,
    int (*xConflict)(void*, const char*, int), void *pCtx);

#endif /* DOLTLITE_MERGE_API_H */
