
#ifndef DOLTLITE_INTERNAL_H
#define DOLTLITE_INTERNAL_H

#include "sqliteInt.h"
#include "prolly_hash.h"
#include "prolly_hashset.h"
#include "doltlite_commit.h"
#include "doltlite_name_index.h"
#include "chunk_store.h"
#include "doltlite_catalog_types.h"
#include "prolly_btree_bridge.h"
#include <time.h>
#include <limits.h>
#include <string.h>

typedef struct ProllyCache ProllyCache;
typedef struct ProllyMutMap ProllyMutMap;
typedef struct DoltliteTxnState DoltliteTxnState;
typedef struct DoltliteCommitQueue DoltliteCommitQueue;

#define DOLTLITE_RANGE_NONE      0
#define DOLTLITE_RANGE_TWO_DOT   2
#define DOLTLITE_RANGE_THREE_DOT 3

int doltliteLockAndRefreshBusy(sqlite3*, ChunkStore*);
/* Registers pInner behind a shield: every method runs with the user's
** authorizer detached, because each one issues internal SQL. */
int doltliteNonlocalMatches(sqlite3 *db, const char *zName);
int doltliteNonlocalCatalogClaims(sqlite3*, const ProllyHash*, const char*,
                                  int*);
int doltliteNonlocalFkParent(sqlite3 *db, const char *zTo,
                             const char **pzSchema, const char **pzTable);
int doltliteTablePatternMatch(const char *zPat, const char *zStr);
int doltliteCreateShieldedModule(
  sqlite3 *db,
  const char *zName,
  const sqlite3_module *pInner,
  void *pAux
);

/* Refs and table names are C strings; text past an embedded NUL would be
** silently dropped and the value read as its prefix. */
static SQLITE_INLINE int doltliteValueHasNul(sqlite3_value *pValue){
  const char *z = (const char*)sqlite3_value_text(pValue);
  return z && memchr(z, 0, (size_t)sqlite3_value_bytes(pValue))!=0;
}

/* Extract a UTF-8 C string from pVal, distinguishing SQL NULL (*pzOut = 0,
** SQLITE_OK) from OOM during encoding conversion (SQLITE_NOMEM). */
static SQLITE_INLINE int doltliteValueText(
  sqlite3_value *pVal,
  const char **pzOut
){
  const char *z;
  if( !pVal || sqlite3_value_type(pVal)==SQLITE_NULL ){
    *pzOut = 0;
    return SQLITE_OK;
  }
  z = (const char*)sqlite3_value_text(pVal);
  if( !z ) return SQLITE_NOMEM;
  *pzOut = z;
  return SQLITE_OK;
}

/* Extract raw bytes of a SQLITE_TEXT or SQLITE_BLOB value, returning
** SQLITE_NOMEM if text conversion or blob materialization fails on OOM. */
static SQLITE_INLINE int doltliteValueTextOrBlob(
  sqlite3_value *pVal,
  int eType,
  const void **ppOut,
  int *pnOut
){
  const void *p;
  int n;
  if( eType==SQLITE_TEXT ){
    p = (const void*)sqlite3_value_text(pVal);
    if( !p ) return SQLITE_NOMEM;
    n = sqlite3_value_bytes(pVal);
  }else{
    p = sqlite3_value_blob(pVal);
    n = sqlite3_value_bytes(pVal);
    if( n>0 && !p ) return SQLITE_NOMEM;
  }
  *ppOut = p;
  *pnOut = n;
  return SQLITE_OK;
}

int doltliteSplitRevisionRange(
  const char *zSpec,
  char **pzLeft,
  char **pzRight,
  int *pRangeType
);

struct DoltliteCommitQueue {
  ProllyHash *aQueue;
  int qHead, qTail, qAlloc;
  ProllyHashSet visited, queued;
  int visitedInit, queuedInit;
};

void doltliteCommitQueueClear(DoltliteCommitQueue *q);
int doltliteCommitQueueEnqueue(DoltliteCommitQueue *q, const ProllyHash *pHash);
int doltliteCommitQueueInit(DoltliteCommitQueue *q, const ProllyHash *pHead);
int doltliteCommitQueueNext(DoltliteCommitQueue *q, ProllyHash *pHash, int *pHas);
int doltliteCommitQueueEnqueueParents(
  DoltliteCommitQueue *q,
  const DoltliteCommit *pCommit
);

static SQLITE_INLINE unsigned doltliteHashSlot(
  const ProllyHash *pHash,
  int nSlot
){
  unsigned h = ((unsigned)pHash->data[0])
             | ((unsigned)pHash->data[1] << 8)
             | ((unsigned)pHash->data[2] << 16)
             | ((unsigned)pHash->data[3] << 24);
  return h & (unsigned)(nSlot - 1);
}

typedef enum DoltliteVcTxnMode DoltliteVcTxnMode;
enum DoltliteVcTxnMode {
  DOLTLITE_VC_TXN_PLAIN = 0,
  DOLTLITE_VC_TXN_AUTOCOMMIT_LIKE = 1,
  DOLTLITE_VC_TXN_NESTED_SAVEPOINT = 2
};

#define DOLTLITE_FNV1A_OFFSET 1469598103934665603ULL
#define DOLTLITE_FNV1A_PRIME  1099511628211ULL

static SQLITE_INLINE u64 doltliteFnv1aBytes(u64 h, const u8 *p, int n){
  int i;
  if( p ){
    for(i=0; i<n; i++){ h ^= (u64)p[i]; h *= DOLTLITE_FNV1A_PRIME; }
  }
  return h;
}

static SQLITE_INLINE u64 doltliteFnv1aI64(u64 h, i64 v){
  u64 k = (u64)v;
  int i;
  for(i=0; i<8; i++){ h ^= (k >> (i*8)) & 0xff; h *= DOLTLITE_FNV1A_PRIME; }
  return h;
}

static SQLITE_INLINE u64 doltliteFnv1aStr(u64 h, const char *z){
  if( z ){
    int i;
    for(i=0; z[i]; i++){ h ^= (u64)(u8)z[i]; h *= DOLTLITE_FNV1A_PRIME; }
  }
  return h;
}

static SQLITE_INLINE u64 doltliteFnv1aSep(u64 h){
  return h * DOLTLITE_FNV1A_PRIME;
}

/* Vtab rowids must name the same row in every scan: RIGHT JOIN records
** matches by rowid on a constrained pass and replays them on a full one. */
static SQLITE_INLINE i64 doltliteFnv1aRowid(u64 h){
  return (i64)(h >> 1);
}

struct DoltliteTxnState {
  ProllyHash refsHash;
  ProllyHash committedRefsHash;
  char *zSessionBranch;
  ProllyHash sessionHead;
  ProllyHash sessionStaged;
  ProllyHash sessionMergeCommit;
  ProllyHash sessionConflictsCatalog;
  ProllyHash sessionConflictsBaseCatalog;
  ProllyHash sessionConstraintViolationsCatalog;
  ProllyHash sessionCatalogHash;
  ProllyHash wsBasis;
  u8 sessionIsMerging;
  u8 sessionPendingReplay;
  u8 sessionReplayKind;
  ProllyHash sessionReplaySnapshot;
  ProllyHash sessionReplayStaged;
  ProllyHash sessionReplayViolations;
  ProllyHash sessionReplayWorkingSetBasis;
  DoltliteReplaySeries sessionReplaySeries;
};

static SQLITE_INLINE struct TableEntry *doltliteFindTableByNumber(
  struct TableEntry *a, int n, Pgno iTable
){
  int i;
  for(i=0; i<n; i++){
    if( a[i].iTable==iTable ) return &a[i];
  }
  return 0;
}

/* The entry of another catalog that is the same object as p. A table's
** number follows its name, so a renamed table is found by its identity; an
** index, which has none, by its number. */
static SQLITE_INLINE struct TableEntry *doltliteFindSameObject(
  struct TableEntry *a, int n, const struct TableEntry *p
){
  int i;
  if( !p->zName || p->iIdent==0 ){
    return doltliteFindTableByNumber(a, n, p->iTable);
  }
  for(i=0; i<n; i++){
    if( a[i].iIdent==p->iIdent && a[i].zName ) return &a[i];
  }
  return 0;
}

static SQLITE_INLINE struct TableEntry *doltliteFindTableByName(
  struct TableEntry *a, int n, const char *zName
){
  int i;
  if( !zName ) return 0;
  for(i=0; i<n; i++){
    if( a[i].zName && strcmp(a[i].zName, zName)==0 ) return &a[i];
  }
  return 0;
}

static SQLITE_INLINE struct TableEntry *doltliteFindTableByNameNoCase(
  struct TableEntry *a, int n, const char *zName
){
  int i;
  if( !zName ) return 0;
  for(i=0; i<n; i++){
    if( a[i].zName && sqlite3_stricmp(a[i].zName, zName)==0 ) return &a[i];
  }
  return 0;
}

static SQLITE_INLINE Pgno doltliteNextTableNumber(
  const struct TableEntry *a, int n
){
  Pgno iNext = 2;
  int i;
  for(i=0; i<n; i++){
    if( a[i].iTable>=iNext ) iNext = a[i].iTable + 1;
  }
  return iNext;
}

void doltliteCatalogRemoveAt(struct TableEntry *a, int *pn, int idx);
void doltliteCatalogRemoveByNameNoCase(
  struct TableEntry *a, int *pn, const char *zName
);
int doltliteCatalogReplaceEntry(
  struct TableEntry *pDst, const struct TableEntry *pSrc
);
int doltliteCatalogAppendEntry(
  struct TableEntry **pa, int *pn, const struct TableEntry *pSrc
);

int doltliteVtabConstraintIsBinary(
  sqlite3_index_info *pInfo,
  int iConstraint
);
int doltliteVtabArgUsable(sqlite3_index_info *pInfo, int iColumn);
int doltliteBestIndexRefs(
  sqlite3_index_info *pInfo,
  int iFromCol,
  int iToCol,
  int iTableCol
);
int doltliteBestIndexEq(sqlite3_index_info *pInfo, int iColumn);
int doltliteExactInt64Arg(sqlite3_value *pArg, i64 *pValue);

void doltliteResultTimestamp(sqlite3_context *ctx, i64 timestamp);
void doltliteRefResultError(
  sqlite3_context *ctx,
  int rc,
  const char *zNotFound,
  const char *zExists
);

/* A failed lookup is "not found" only when the store answered; an I/O or
** memory failure must surface as itself. */
static SQLITE_INLINE int doltliteLookupRcIsStoreError(int rc){
  return rc!=SQLITE_OK && rc!=SQLITE_ERROR && rc!=SQLITE_NOTFOUND;
}

void doltliteLookupResultError(
  sqlite3_context *ctx,
  int rc,
  const char *zNotFound
);

int doltliteVtabDisconnect(sqlite3_vtab *pVtab);
int doltliteVtabClose(sqlite3_vtab_cursor *pCur);
int doltliteVtabZeroRowid(sqlite3_vtab_cursor *pCursor, sqlite3_int64 *pRowid);
int doltliteVtabOpenCursor(sqlite3_vtab_cursor **ppCursor, int nByte);
int doltliteVtabConnectSimple(
  sqlite3 *db,
  const char *zSchema,
  int nByte,
  sqlite3_vtab **ppVtab
);

typedef struct DoltliteSimpleVtabSpec DoltliteSimpleVtabSpec;
struct DoltliteSimpleVtabSpec {
  const char *zSchema;
  int szCursor;
};

typedef struct DoltliteSimpleVtab DoltliteSimpleVtab;
struct DoltliteSimpleVtab {
  sqlite3_vtab base;
  sqlite3 *db;
  int szCursor;
};

int doltliteVtabConnectSpec(
  sqlite3 *db, void *pAux, int argc, const char *const *argv,
  sqlite3_vtab **ppVtab, char **pzErr
);
int doltliteVtabOpenSpec(sqlite3_vtab *pVtab, sqlite3_vtab_cursor **ppCursor);

typedef struct DoltliteRowCursor DoltliteRowCursor;
struct DoltliteRowCursor {
  sqlite3_vtab_cursor base;
  int iRow;
  int nRows;
};

int doltliteRowCursorNext(sqlite3_vtab_cursor *pCur);
int doltliteRowCursorEof(sqlite3_vtab_cursor *pCur);
int doltliteRowCursorRowid0(sqlite3_vtab_cursor *pCur, sqlite3_int64 *pRowid);
int doltliteRowCursorRowid1(sqlite3_vtab_cursor *pCur, sqlite3_int64 *pRowid);

static SQLITE_INLINE void doltliteFreeStringArray(char **az, int n){
  int i;
  if( !az ) return;
  for(i=0; i<n; i++) sqlite3_free(az[i]);
  sqlite3_free(az);
}

static SQLITE_INLINE int doltliteDupBytes(const u8 *pIn, int nIn, u8 **ppOut){
  u8 *pCopy;
  *ppOut = 0;
  if( !pIn || nIn<=0 ) return SQLITE_OK;
  pCopy = sqlite3_malloc(nIn);
  if( !pCopy ) return SQLITE_NOMEM;
  memcpy(pCopy, pIn, nIn);
  *ppOut = pCopy;
  return SQLITE_OK;
}

int doltliteGcCompactDbWithPhase(sqlite3 *db, int iDb, const char **pzPhase);
int doltliteGcVacuumInto(sqlite3 *db, int iDb, const char *zOut,
                         const char **pzPhase);
int doltliteFlushCatalogToHash(sqlite3 *db, ProllyHash *pHash);
int doltliteLoadEffectiveStagedHash(sqlite3 *db, ProllyHash *pOut);
int doltliteCreateSeedCommit(sqlite3 *db, ChunkStore *cs, ProllyHash *pHash);
int doltliteCreateAndStoreCommit(
  sqlite3 *db,
  const ProllyHash *pParent,
  const ProllyHash *pCatalog,
  const char *zMessage,
  const char *zAuthorName,
  const char *zAuthorEmail,
  const ProllyHash *aExtraParents,
  int nExtraParents,
  ProllyHash *pCommitHash
);
int doltliteCreateAndStoreCommitWithTime(
  sqlite3 *db,
  const ProllyHash *pParent,
  const ProllyHash *pCatalog,
  const char *zMessage,
  const char *zAuthorName,
  const char *zAuthorEmail,
  const ProllyHash *aExtraParents,
  int nExtraParents,
  int hasExplicitTimestamp,
  i64 explicitTimestamp,
  ProllyHash *pCommitHash
);
int doltliteAdvanceBranch(
  sqlite3 *db,
  const ProllyHash *pNewHead,
  const ProllyHash *pCatalogHash,
  const ProllyHash *pWorkingCatHash
);
int doltliteCompareAndAdvanceBranch(
  sqlite3 *db,
  const ProllyHash *pExpectedHead,
  const ProllyHash *pExpectedWorkingSet,
  const ProllyHash *pNewHead,
  const ProllyHash *pCatalogHash,
  const ProllyHash *pWorkingCatHash
);
void doltliteGetSessionWorkingSetBasis(sqlite3 *db, ProllyHash *pHash);
int doltliteBranchWorkingSetUnmoved(
  ChunkStore *cs,
  const char *zBranch,
  const ProllyHash *pExpected
);
int doltliteConfirmWorkingSet(
  sqlite3 *db,
  ChunkStore *cs,
  const ProllyHash *pExpectedWorkingSet
);
int doltliteCompareAndAdvanceBranchCurrentCatalog(
  sqlite3 *db,
  const ProllyHash *pExpectedHead,
  const ProllyHash *pNewHead,
  const ProllyHash *pCatalogHash,
  const ProllyHash *pWorkingCatHash
);
int doltlitePersistOrSaveWorkingSet(sqlite3 *db);
int doltlitePersistOrSaveWorkingSetAs(sqlite3 *db, DoltliteVcTxnMode mode);
int doltliteSessionBranchGone(sqlite3 *db);
int doltliteVtabMapChunkSourceError(
  sqlite3_vtab *pVtab, sqlite3 *db, int sourceRc, int mappedRc
);

int doltliteVtabSetErr(
  sqlite3_vtab *pVtab,
  int rc,
  const char *zFmt,
  ...
);
int doltliteVtabSetErrmsgFromDb(
  sqlite3_vtab *pVtab,
  sqlite3 *db,
  int rc
);

static SQLITE_INLINE const char *doltliteVcUnavailableMessage(sqlite3 *db){
  if( doltliteIsStockSqliteDb(db) ){
    return "dolt version-control features are not available on stock SQLite databases";
  }
  return "no database open";
}

int doltliteVtabRejectStockSqlite(sqlite3_vtab *pVtab, sqlite3 *db);

typedef struct DoltliteLazyTableSpec DoltliteLazyTableSpec;
struct DoltliteLazyTableSpec {
  const char *zTable;
  const char *zVtabSchema;
  const char *zCreateSql;
  int nCol;
  int bConstraintSupport;
  int (*xAfterCreate)(sqlite3_vtab *pBase, sqlite3 *db);
  const char *zDeleteSql;
  const char *zUpdateFmt;
  const char *zInsertFmt;
};

const sqlite3_module *doltliteLazyTableModule(void);
int doltliteLazyTableUpdate(
  sqlite3_vtab *pBase,
  sqlite3 *db,
  const DoltliteLazyTableSpec *pSpec,
  int argc,
  sqlite3_value **argv,
  sqlite3_int64 *pRowid
);

static SQLITE_INLINE int doltliteTableEntryDiffers(
  const struct TableEntry *a,
  const struct TableEntry *b
){
  if( !a && !b ) return 0;
  if( !a || !b ) return 1;
  if( prollyHashCompare(&a->root, &b->root)!=0 ) return 1;
  if( prollyHashCompare(&a->schemaHash, &b->schemaHash)!=0 ) return 1;
  return 0;
}

static SQLITE_INLINE int doltliteSchemaEntriesSame(
  const SchemaEntry *pA,
  const SchemaEntry *pB
){
  if( !pA && !pB ) return 1;
  if( !pA || !pB ) return 0;
  if( sqlite3_stricmp(pA->zType ? pA->zType : "",
                      pB->zType ? pB->zType : "")!=0 ) return 0;
  if( sqlite3_stricmp(pA->zTblName ? pA->zTblName : "",
                      pB->zTblName ? pB->zTblName : "")!=0 ) return 0;
  if( (pA->zSql==0)!=(pB->zSql==0) ) return 0;
  return !pA->zSql || strcmp(pA->zSql, pB->zSql)==0;
}

int doltliteRefreshAndConfirmHead(
  sqlite3 *db, ChunkStore *cs, const ProllyHash *pExpectedHead
);
int doltliteRestoreTxnStateOnFailure(
  sqlite3 *db, DoltliteTxnState *pSaved, int opRc
);
int doltlitePrimeSchemaCache(sqlite3 *db);
int doltliteExecStoredSql(sqlite3 *db, const char *zSql);
int doltliteExecStoredSqlErr(sqlite3 *db, const char *zSql, char **pzErr);
int doltlitePrepareStoredSql(
  sqlite3 *db, const char *zSql, sqlite3_stmt **ppStmt
);

typedef DoltliteNameIndex AddNameIndex;
int addNameIndexInit(
  AddNameIndex *pIdx, struct TableEntry *aEntry, int nEntry
);
void addNameIndexFree(AddNameIndex *pIdx);
static SQLITE_INLINE struct TableEntry *addNameIndexFind(
  const DoltliteNameIndex *pIdx, const char *zName
){
  int r = doltliteNameIndexFind(pIdx, zName);
  return r<0 ? 0 : (struct TableEntry*)(pIdx->aBase + (size_t)r*(size_t)pIdx->stride);
}
int doltliteSchemaSqlIsVirtualTable(const char *zSql);
int doltliteSchemaEntryIsVtab(const SchemaEntry *p);
int doltliteVtabShadowNameMatch(
  sqlite3 *db, const SchemaEntry *pVtab, const char *zShadow
);
const SchemaEntry *doltliteFindShadowOwner(
  sqlite3 *db, const SchemaEntry *aSchema, int nSchema, const char *zShadow
);
const SchemaEntry *doltliteFindVtabSchemaByName(
  const SchemaEntry *aSchema, int nSchema, const char *zName
);
int doltliteSuspendForeignKeys(sqlite3 *db, int *pWasOn);
int doltliteResumeForeignKeys(sqlite3 *db, int wasOn, int rc);
int doltliteRefuseShadowTableArg(sqlite3_context*, sqlite3*, const char*);
int doltliteCatalogRenameMate(
  sqlite3 *db,
  const struct TableEntry *aBase, int nBase,
  struct TableEntry *aFrom, int nFrom,
  struct TableEntry *aTo, int nTo,
  const struct TableEntry *pKnown,
  int bKnownIsFrom,
  struct TableEntry **ppMate
);

const sqlite3_module *doltliteBlameTableModule(void);
const sqlite3_module *doltliteDiffTableModule(void);
const sqlite3_module *doltliteShieldInner(Module*);
Module *doltliteShieldGetOrCreateAltModule(sqlite3*, Module*,
                                           const sqlite3_module*, void*);
const sqlite3_module *doltliteWorkspaceTableModule(void);
int doltliteRefreshConstraintViolationTables(sqlite3 *db);
const sqlite3_module *doltliteConstraintViolationTableModule(void);

int doltliteSqlHasRow(sqlite3 *db, const char *zSql, int *pFound);

int doltliteHasUncommittedChanges(sqlite3 *db, int *pDirty);
void doltliteTxnStateClear(DoltliteTxnState *p);
int doltliteSaveTxnState(sqlite3 *db, DoltliteTxnState *p);
int doltliteRestoreTxnState(sqlite3 *db, DoltliteTxnState *p);

int doltliteResolveRef(sqlite3 *db, const char *zRef, ProllyHash *pCommit);
int doltliteResolveRefForMutation(
  sqlite3 *db, const char *zRef, ProllyHash *pCommit
);
int doltliteUserRefNameIsValid(const char *zName);

typedef struct DoltliteCommit DoltliteCommit;
int doltliteLoadCommit(sqlite3 *db, const ProllyHash *pHash,
                       DoltliteCommit *pCommit);

int doltliteCommitCatalogHash(sqlite3 *db, const ProllyHash *pCommit,
                              ProllyHash *pCatHash);

int doltliteRefIsWorking(const char *zRef);
int doltliteRefIsStaged(const char *zRef);

/* NULL ref is HEAD. WORKING is uncommitted edits; STAGED falls back to HEAD. */
int doltliteResolveCatalogHashForRef(sqlite3 *db, const char *zRef,
                                     ProllyHash *pCatHash);

int doltliteForEachUserTable(sqlite3 *db, const char *zPrefix,
                             const sqlite3_module *pModule);
int doltliteForEachUserTableMissing(sqlite3 *db, const char *zPrefix,
                                    const sqlite3_module *pModule);
int doltliteForEachUserTableInCatalog(sqlite3 *db, const char *zPrefix,
                                    const sqlite3_module *pModule,
                                    const ProllyHash *pCatalog);

typedef struct DoltliteRawRow DoltliteRawRow;

typedef struct DoltliteConflictRow DoltliteConflictRow;
struct DoltliteConflictRow {
  i64 intKey;
  u8 *pKey; int nKey;
  u8 *pBaseVal; int nBaseVal;
  u8 *pOurVal; int nOurVal;
  u8 *pTheirVal; int nTheirVal;
};

typedef struct DoltliteConflictTable DoltliteConflictTable;
/* nConflicts==0 marks a schema-conflict table (azSchemaObjects), not an
** empty data-conflict table. Data conflicts always have nConflicts>0. */
struct DoltliteConflictTable {
  char *zName;
  int nConflicts;
  DoltliteConflictRow *aRows;
  char **azSchemaObjects;
  u8 *aSchemaObjectMasks;
  int nSchemaObjects;
};

int doltliteSerializeConflicts(ChunkStore *cs,
                               DoltliteConflictTable *aTables,
                               int nTables, ProllyHash *pHash);

/* Index keys must match VDBE (NOCASE/RTRIM/DESC). */
KeyInfo *doltliteKeyInfoOfIndex(sqlite3 *db, Index *pIdx);
int doltliteSortKeyFromPkValues(sqlite3 *db, const char *zTable,
    int nVal, sqlite3_value **apVal, u8 **ppKey, int *pnKey);
int doltliteLoadLiveTableSql(sqlite3 *db, const char *zName,
                             int *pFound, char **pzSql);
int doltliteDropViewsAndTriggers(sqlite3 *db);
int doltliteRestoreViewsAndTriggers(sqlite3 *db,
                                    struct SchemaEntry *aSourceSchema,
                                    int nSourceSchema);
int doltliteSchemaHasViewOrTrigger(const struct SchemaEntry *aSchema,
                                   int nSchema);
int doltliteAdvanceSqlToken(const char **pp, int prevLen, int *pType);
char *doltliteQualifyCreateMain(const char *zSql, int wantTok);

int doltliteSyncSessionToBranchTip(sqlite3 *db);
void doltliteNoteSessionMissedDiskTip(sqlite3 *db);
#define DOLTLITE_REPLAY_CHERRY_PICK 1
#define DOLTLITE_REPLAY_REVERT 2

typedef int (*DoltliteRefsMutation)(sqlite3 *db, ChunkStore *cs, void *pArg);
typedef struct DoltliteBranchExpectation DoltliteBranchExpectation;
struct DoltliteBranchExpectation {
  const char *zBranch;
  const ProllyHash *pTip;
};
int doltliteMutateRefsExpected(
  sqlite3 *db,
  const DoltliteBranchExpectation *aExpected,
  int nExpected,
  DoltliteRefsMutation xMutate,
  void *pArg
);
int doltliteMutateRefs(sqlite3 *db, DoltliteRefsMutation xMutate, void *pArg);
int doltliteSetBranchUpstream(sqlite3 *db, const char *zBranch,
                              const char *zRemote, const char *zRemoteBranch);
int doltliteCopyBranchUpstream(sqlite3 *db, const char *zBranch,
                               char **pzRemote, char **pzRemoteBranch);
int doltliteCommitSignIfAsked(sqlite3 *db, DoltliteCommit *c);
void doltliteResultCommitSignature(sqlite3_context *ctx, sqlite3 *db,
                                   const DoltliteCommit *c);

int loadSchemaFromCatalog(sqlite3 *db, ChunkStore *cs, ProllyCache *pCache,
                          const ProllyHash *pCatHash,
                          SchemaEntry **ppEntries, int *pnEntries);
int loadSchemaFromCatalogUnfiltered(sqlite3 *db, ChunkStore *cs,
                                    ProllyCache *pCache,
                                    const ProllyHash *pCatHash,
                                    SchemaEntry **ppEntries, int *pnEntries);
int loadSchemaEntryFromCatalog(sqlite3 *db, ChunkStore *cs, ProllyCache *pCache,
                               const ProllyHash *pCatHash, const char *zName,
                               SchemaEntry *pEntry, int *pFound);
int loadSchemaEntryFromMaster(ChunkStore *cs, ProllyCache *pCache,
                              const ProllyHash *pMasterRoot, u8 masterFlags,
                              const char *zName, SchemaEntry *pEntry,
                              int *pFound);
SchemaEntry *findSchemaEntry(SchemaEntry *a, int n, const char *zName);
int doltliteSchemaDefaultsAlterRows(const char *zFromTable, const char *zFromSql, const char *zToTable,
                                    const char *zToSql, int *pbAlter);
SchemaEntry *findSchemaEntryByType(SchemaEntry *a, int n, const char *zType,
                                   const char *zName);
SchemaEntry *findSchemaEntryInNamespace(SchemaEntry *a, int n, const char *zType,
                                        const char *zName);
void clearSchemaEntry(SchemaEntry *pEntry);
void freeSchemaEntries(SchemaEntry *a, int n);

int doltliteOpenSchemaScratchDb(sqlite3 *db, sqlite3 **ppTmp);
int doltliteOpenScratchTable(sqlite3 *pSrcDb, const char *zSql,
                             const char *zTable, sqlite3 **ppTmp,
                             Table **ppTab);
int doltliteTablePkSignature(sqlite3 *db, const char *zSql,
                             const char *zTableName, char **pzSig);
int doltliteIndexSchemaRowsDifferForTable(SchemaEntry *aA, int nA,
    SchemaEntry *aB, int nB, const char *zTable);
int doltliteForEachConstraintViolationTable(sqlite3 *db,
  int (*xTable)(void*, const char*, int), void *pCtx);
int doltliteForEachConflictAsDolt(sqlite3 *db,
    int (*xConflict)(void*, const char*, int), void *pCtx);

int doltliteGrowArrayImpl(
  void **ppArr, int *pnAlloc, int nNeeded, int elemSize, int seed
);

#define DOLTLITE_GROW_ARRAY(ppArr, pnAlloc, nNeeded, seed) \
  doltliteGrowArrayImpl((void**)(ppArr), (pnAlloc), (nNeeded), \
                        (int)sizeof(**(ppArr)), (seed))

static SQLITE_INLINE int doltliteNameInListNoCase(
  char *const *az, int n, const char *zName
){
  int i;
  if( !zName ) return 0;
  for(i=0; i<n; i++){
    if( az[i] && sqlite3_stricmp(az[i], zName)==0 ) return 1;
  }
  return 0;
}

int doltliteAppendUniqueName(
  char ***paz, int *pn, int *pnAlloc, const char *zName
);

#endif
