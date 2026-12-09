#ifndef PROLLY_BTREE_BRIDGE_H
#define PROLLY_BTREE_BRIDGE_H

#include "sqliteInt.h"
#include "prolly_hash.h"
#include "chunk_store.h"
#include "doltlite_catalog_types.h"

struct BtShared;
struct ProllyCache;
struct ProllyMutMap;
struct DoltliteRawRow;
struct DoltliteNonlocal;

/* Store / B-tree accessors (prolly_btree.c) */
ChunkStore *doltliteGetChunkStore(sqlite3 *db);
ChunkStore *doltliteBtreeChunkStore(Btree *p);
struct ProllyCache *doltliteBtreeCache(Btree *p);
struct BtShared *doltliteGetBtShared(sqlite3 *db);
int doltliteIsStockSqliteDb(sqlite3 *db);
struct ProllyCache *doltliteGetCache(sqlite3 *db);

/* Online backup hooks (prolly_btree.c, prolly_btree_session.c) */
void doltliteBtreeBackupStart(Btree *p);
void doltliteBtreeBackupFinish(Btree *p);
void doltliteInvalidateBtreeWorkingState(Btree *p);
int doltliteBtreePrepareBackupBranch(Btree *p, ChunkStore *cs,
                                     char **pzPrepared, ProllyHash *pTip);
void doltliteBtreeInstallBackupBranch(Btree *p, char *zPrepared);
void doltliteFreeSessionIdentity(Btree *p);

/* Command transaction & sibling coordination (prolly_btree_txn_coord.c,
** prolly_btree_savepoint.c) */
int doltliteBtreeBeginCommandTxn(Btree*, int bWait);
int doltliteBtreeBeginJoinedCommand(Btree*);
int doltliteBtreePrepareJoinedCatalog(Btree*, const ProllyHash*, void**);
void doltliteBtreeFinishJoinedCommand(Btree*, const ProllyHash*, void*);
void doltliteBtreeEndJoinedCommand(Btree*);
int doltliteStageStoreSiblings(Btree*, void**);
int doltliteBtreeBranchSnapshot(Btree*, ProllyHash*, ProllyHash*, ProllyHash*);
void doltliteBtreeBranchCommitted(Btree*, const ProllyHash*);
int doltliteBtreeTxnWrote(Btree*);
void doltliteEndBranchCommits(sqlite3*, int bPublished);
void doltliteFinishStoreSiblings(Btree*, void*, int bPublished);
int doltliteBtreeEndCommandTxn(Btree*, int bFailed, int bPublished);
void doltliteCommandKeepEffects(sqlite3*);
struct DoltliteNonlocal **doltliteNonlocalSlot(sqlite3 *db);
int doltliteBtreeTableLiveRoot(Btree *p, Pgno iTable, ProllyHash *pRoot,
                               u8 *pFlags);
const char *doltliteBtreeBranchName(Btree *p);
void doltliteStoreBranchMoved(sqlite3 *db, const char *zBranch);
int doltliteBtreeTableStamp(Btree *p, Pgno iTable, ProllyHash *pRoot,
                            int *pbPending);
int doltliteSavepointsNoteCheckout(sqlite3 *db);

/* Catalog load, lookup, serialize, switch & reset (prolly_btree_catalog*.c) */
int doltliteLoadCatalogFromStore(ChunkStore *cs, const ProllyHash *catHash,
                                 struct TableEntry **ppTables, int *pnTables,
                                 Pgno *piNextTable);
int doltliteLoadCatalog(sqlite3 *db, const ProllyHash *catHash,
                        struct TableEntry **ppTables, int *pnTables,
                        Pgno *piNextTable);
void doltliteFreeCatalog(struct TableEntry *a, int n);
int doltliteMaterializeEmptyCatalog(sqlite3 *db, ProllyHash *pCatHash);
int doltliteLoadTableRootByName(
  sqlite3 *db,
  const ProllyHash *pCatHash,
  const char *zTableName,
  ProllyHash *pRoot,
  u8 *pFlags,
  ProllyHash *pSchemaHash
);
int doltliteLoadTableRootByNameExact(
  sqlite3 *db,
  const ProllyHash *pCatHash,
  const char *zTableName,
  ProllyHash *pRoot,
  u8 *pFlags,
  ProllyHash *pSchemaHash
);
int doltliteLoadTableRootById(
  sqlite3 *db,
  const ProllyHash *pCatHash,
  Pgno iTable,
  ProllyHash *pRoot,
  u8 *pFlags,
  ProllyHash *pSchemaHash
);
int doltliteGetWorkingTableState(sqlite3 *db, const char *zTable,
                                 ProllyHash *pRoot, u8 *pFlags,
                                 ProllyHash *pSchemaHash);
int doltliteCatalogReadMeta(sqlite3*, const ProllyHash*, u32*, u32*);
int doltliteResolveTableName(sqlite3 *db, const char *zTable, Pgno *piTable);
char *doltliteResolveTableNumber(sqlite3 *db, Pgno iTable);
int doltliteFlushAndSerializeCatalog(sqlite3 *db, u8 **ppOut, int *pnOut);
int doltliteSerializeCatalogEntries(sqlite3 *db, struct TableEntry *aTables,
                                    int nTables, u8 **ppOut, int *pnOut);
int doltliteSerializeCatalogEntriesFromCatalog(sqlite3*, struct TableEntry*,
    int, const ProllyHash*, u8**, int*);
int doltliteSerializeCatalogEntriesWithFallbackSchema(
    sqlite3 *db, struct TableEntry *aTables, int nTables,
    SchemaEntry *aFallbackSchema, int nFallbackSchema,
    const ProllyHash *pMetaCatalog,
    u8 **ppOut, int *pnOut);
int doltliteSerializeCatalogEntriesForeignDomain(
    sqlite3 *db, struct TableEntry *aTables, int nTables,
    SchemaEntry *aFallbackSchema, int nFallbackSchema,
    u8 **ppOut, int *pnOut);
int doltliteSerializeCatalogEntriesKeepVirtual(
    sqlite3 *db, struct TableEntry *aTables, int nTables,
    SchemaEntry *aFallbackSchema, int nFallbackSchema,
    u8 **ppOut, int *pnOut);
int doltliteDisjoinCatalogEntries(sqlite3 *db,
  struct TableEntry *aWorking, int nWorking,
  struct TableEntry *aStaged, int nStaged, Pgno *pOffset);
int doltliteBuildNamedStageMasterRoot(sqlite3 *db,
    const ProllyHash *pWorkingMaster, u8 workingFlags,
    const ProllyHash *pOldMaster, u8 oldFlags,
    const char **azTouched, int nTouched,
    struct TableEntry *aFinal, int nFinal,
    int bEntrylessFromWorking,
    ProllyHash *pNewRoot, char **pzErr);
int doltliteSwitchCatalog(sqlite3 *db, const ProllyHash *catHash);
int doltliteHardReset(sqlite3 *db, const ProllyHash *catHash);
int doltliteApplyHardReset(sqlite3 *db, const ProllyHash *catHash);
int doltliteVacuumResetCurrentBranch(sqlite3 *db, int iDb, char **pzErrMsg);
int doltliteUpdateBranchWorkingState(sqlite3 *db, const char *zBranch,
                                     const ProllyHash *pCatHash,
                                     const ProllyHash *pCommitHash);
int doltliteWriteBranchCleanWorkingState(sqlite3 *db, const char *zBranch,
                                         const ProllyHash *pCatHash,
                                         const ProllyHash *pCommitHash);
int doltliteConfirmBranchWorkingCatalog(sqlite3 *db, const char *zBranch,
                                         const ProllyHash *pCatHash,
                                         const ProllyHash *pCommitHash);

/* Row & index mutation helpers (prolly_btree_row.c) */
int doltliteBtreeIdxDeleteExact(BtCursor *pCur, Mem *aKeyMem, int nField,
                                int bCanDefer, int *pRes);
void doltliteBtreeBindSyncParent(BtCursor *pCur, Index *pIdx);
void doltliteBtreeBindSyncParentFromSchema(BtCursor *pCur, sqlite3 *db, int iDb);
void doltliteBtreeClearIdxSync(BtCursor *pCur);
void doltliteBtreeMarkNextInsertLockstep(BtCursor *pCur);
void doltliteBtreeReserveMutMap(BtCursor *pCur, int nAddEntries, int bWantHash);
int doltliteBtreeVerifyIdxDeletes(Btree *p);
int doltliteBtreeVerifyAllIdxDeletes(sqlite3 *db);
int doltliteBtreeVerifyCursorIdxDeletes(BtCursor *pCur);
int doltliteEnsureWriteTxnAndSavepoints(sqlite3 *db);
int doltliteCanonicalRowValue(sqlite3 *db, Table *pTab, int bIntKey,
                              u8 **ppRec, int *pnRec);
int doltliteApplyRawRowMutations(sqlite3 *db, const char *zTable,
                                 const struct DoltliteRawRow *aRow, int nRow,
                                 int checkUnique, Index **ppUniqueViolation);
int doltliteIndexAccumRowDelta(
  sqlite3 *db,
  Index *pIdx,
  struct ProllyMutMap *pMap,
  int iPKey, i64 intKey,
  const u8 *pOldVal, int nOldVal,
  const u8 *pNewVal, int nNewVal
);
int doltliteIndexFlushDelta(
  sqlite3 *db,
  ChunkStore *cs,
  struct ProllyCache *cache,
  ProllyHash *pIdxRoot,
  u8 idxFlags,
  Index *pIdx,
  struct ProllyMutMap *pMap,
  int checkUnique
);

/* Session, branch & working-set state (prolly_btree_state.c) */
int doltliteBtreeGetHeadCatalogHash(Btree *p, ProllyHash *pCatHash);
int doltliteGetHeadCatalogHash(sqlite3 *db, ProllyHash *pCatHash);
void doltliteBtreeGetHead(Btree *p, ProllyHash *pHead);
/* Branch catalog: working-set catalog wins if recorded against this commit. */
int doltliteResolveBranchEffectiveCatalog(
  ChunkStore *cs,
  const char *zBranch,
  const ProllyHash *pBranchCommit,
  const ProllyHash *pCommittedCatHash,
  ProllyHash *pCatHash
);
int doltliteReadBranchCommitState(sqlite3*, const char*,
                                  DoltliteBranchCommitState*);
int doltliteWriteBranchCommitState(sqlite3*, const char*,
    const DoltliteBranchCommitState*, const ProllyHash*);
const char *doltliteGetSessionBranch(sqlite3 *db);
int doltliteIsDetached(sqlite3 *db);
void doltliteSetSessionDetached(sqlite3 *db, int isDetached);
int doltlitePrepareSessionBranch(sqlite3 *db, const char *zBranch,
                                 char **pzPrepared);
void doltliteInstallPreparedSessionBranch(sqlite3 *db, char *zPrepared);
int doltliteSetSessionBranch(sqlite3 *db, const char *zBranch);
void doltliteGetSessionHead(sqlite3 *db, ProllyHash *pHead);
void doltliteSetSessionHead(sqlite3 *db, const ProllyHash *pHead);
void doltliteInvalidateSessionWorkingState(sqlite3 *db);
void doltliteInvalidateStoreWorkingState(sqlite3 *db, ChunkStore *cs);
int doltliteReloadSessionWorkingState(sqlite3 *db);
int doltliteRefreshAutocommitWorkingState(sqlite3 *db);
int doltliteBeginReadSnapshot(sqlite3 *db);
void doltliteEndReadSnapshot(sqlite3 *db);
void doltliteGetSessionStaged(sqlite3 *db, ProllyHash *pStaged);
int doltliteSetSessionStaged(sqlite3 *db, const ProllyHash *pStaged);
void doltliteGetSessionMergeState(sqlite3 *db, u8 *pIsMerging,
                                  ProllyHash *pMergeCommit,
                                  ProllyHash *pConflictsCatalog);
int doltliteSetSessionMergeState(sqlite3 *db, u8 isMerging,
                                 const ProllyHash *pMergeCommit,
                                 const ProllyHash *pConflictsCatalog);
int doltliteClearSessionMergeState(sqlite3 *db);
int doltliteSetSessionPendingReplayCommit(sqlite3 *db, u8 pending);
int doltliteSessionHasPendingReplayCommit(sqlite3 *db);
void doltliteGetSessionReplayState(
  sqlite3*, u8*, ProllyHash*, ProllyHash*, ProllyHash*, ProllyHash*
);
void doltliteGetSessionReplaySeries(sqlite3*, DoltliteReplaySeries*);
int doltliteSetSessionReplaySeries(sqlite3*, const DoltliteReplaySeries*);
void doltliteSaveSessionVcSnapshot(sqlite3*, DoltliteSessionVcSnapshot*);
int doltliteRestoreSessionVcSnapshot(sqlite3*, const DoltliteSessionVcSnapshot*);
int doltliteSetSessionReplayState(
  sqlite3*, u8, const ProllyHash*, const ProllyHash*, const ProllyHash*,
  const ProllyHash*
);
int doltliteSetSessionMergeSourceSpec(sqlite3 *db, const char *zSpec,
                                      const ProllyHash *pMergeCommit);
const char *doltliteGetSessionMergeSourceSpec(sqlite3 *db,
                                              const ProllyHash *pMergeCommit);
void doltliteGetSessionRebaseState(sqlite3 *db, u8 *pIsRebasing,
                                   ProllyHash *pPreRebaseCat,
                                   ProllyHash *pRebaseOnto,
                                   const char **pzOrigBranch,
                                   const char **pzReturnBranch);
u8 doltliteGetSessionRebaseFlags(sqlite3 *db);
int doltliteSessionOnRebasePlan(sqlite3 *db);
int doltliteSetSessionRebaseState(sqlite3 *db, u8 isRebasing,
                                  const ProllyHash *pPreRebaseCat,
                                  const ProllyHash *pRebaseOnto,
                                  const char *zOrigBranch,
                                  const char *zReturnBranch);
int doltliteClearSessionRebaseState(sqlite3 *db);
void doltliteGetSessionRebaseEditCommit(sqlite3 *db, ProllyHash *pCommit);
void doltliteSetSessionRebaseEditCommit(sqlite3 *db, const ProllyHash *pCommit);
int doltliteBranchWorkingSetRebaseFlags(sqlite3 *db, const char *zBranch,
                                        u8 *pFlags);
int doltliteBranchWorkingSetRebaseOrig(sqlite3 *db, const char *zBranch,
                                       u8 *pFlags, char **pzOrig,
                                       char **pzReturn);
int doltliteClearBranchRebaseMetadata(sqlite3 *db, const char *zBranch);
int doltliteWriteBranchRebaseMetadata(sqlite3*, const char*, u8,
                                      const ProllyHash*, const ProllyHash*,
                                      const char*, const char*);
int doltliteGetSessionConflictsCatalog(sqlite3 *db, ProllyHash *pHash);
int doltliteSessionHasUnresolvedConflicts(sqlite3 *db);
void *doltliteVirtualBaseMerge(sqlite3 *db);
void *doltliteSetVirtualBaseMerge(sqlite3 *db, void *pMerge);
int doltliteSetSessionConflictsCatalog(sqlite3 *db, const ProllyHash *pHash);
int doltliteSetSessionConflictsTheirCatalog(sqlite3 *db,
                                            const ProllyHash *pHash);
void doltliteGetSessionConflictsTheirCatalog(sqlite3 *db, ProllyHash *pHash);
int doltliteSetSessionConflictsBaseCatalog(sqlite3 *db,
                                           const ProllyHash *pHash);
void doltliteGetSessionConflictsBaseCatalog(sqlite3 *db, ProllyHash *pHash);
int doltliteSetSessionConflictsSourceCommit(sqlite3 *db,
                                            const ProllyHash *pHash);
void doltliteGetSessionConflictsSourceCommit(sqlite3 *db, ProllyHash *pHash);
void doltliteGetSessionConstraintViolationsCatalog(sqlite3 *db,
                                                   ProllyHash *pHash);
int doltliteSetSessionConstraintViolationsCatalog(sqlite3 *db,
                                                  const ProllyHash *pHash);
int doltliteSessionHasConstraintViolations(sqlite3 *db);
int doltliteSeedSessionHashes(sqlite3 *db, ChunkStore *cs,
                              int (*xPush)(void*, const ProllyHash*),
                              void *pCtx);
int doltliteGetSessionTableRoot(sqlite3 *db, Pgno iTable,
                                 ProllyHash *pRoot, u8 *pFlags);
int doltliteSaveWorkingSet(sqlite3 *db);
int doltliteSaveWorkingSetWithHash(sqlite3 *db,
                                   const ProllyHash *pWorkingCatHash);
int doltlitePersistWorkingSet(sqlite3 *db);
int doltlitePersistWorkingSetWithHash(sqlite3 *db,
                                      const ProllyHash *pWorkingCatHash);
int doltliteCommitWorkingSetWithHash(sqlite3 *db,
                                     const ProllyHash *pWorkingCatHash);
void doltliteAdoptRollbackBaseline(sqlite3 *db, const ProllyHash *pCatalogHash);
int doltliteNoteTxnLeaving(sqlite3 *db);
int doltliteMarkTxnCheckout(sqlite3 *db,
                            const ProllyHash *pLeftCatalog,
                            const ProllyHash *pArrival);
int doltliteTxnCheckoutSplitsCommit(sqlite3 *db);
int doltliteTxnCheckoutLeftOtherDirty(sqlite3 *db);
int doltliteTxnCheckoutOwnsGraphLock(sqlite3 *db);
int doltliteLoadWorkingSet(sqlite3 *db, const char *zBranch);
int doltliteBranchWorkingSetIsRebasing(sqlite3 *db, const char *zBranch,
                                       int *pActive);
int doltliteGetPersistedWorkingCatalogHash(sqlite3 *db, ProllyHash *pCatHash);
const char *doltliteGetAuthorName(sqlite3 *db);
int doltliteSetAuthorName(sqlite3 *db, const char *zName);
const char *doltliteGetSigningKey(sqlite3 *db);
int doltliteSetSigningKey(sqlite3 *db, const char *zKey);
void doltliteSetSignNext(sqlite3 *db, int bSign, const char *zKey);
char *doltliteTakeSignError(sqlite3 *db);
const char *doltliteGetAuthorEmail(sqlite3 *db);
int doltliteSetAuthorEmail(sqlite3 *db, const char *zEmail);

/* DoltLite callbacks invoked from prolly_btree*.c and pager_shim.c */
void doltliteVcCommandInstalled(sqlite3*);
void doltliteTestPause(const char *zEnv);
int doltliteSeedStoreIfNeeded(sqlite3*, ChunkStore*, const char*,
                              ProllyHash*, int*);
char *doltliteCanonicalizeSchemaSql(const char *zSql, const char *zName);
int doltliteLoadLiveSchemaSql(sqlite3 *db, const char *zType, const char *zDb,
                              const char *zName, const char *zTblName,
                              char **pzSql);
int doltliteGcCompactStore(sqlite3 *db, ChunkStore *cs);

#endif /* PROLLY_BTREE_BRIDGE_H */
