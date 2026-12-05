
#ifndef DOLTLITE_INTERNAL_H
#define DOLTLITE_INTERNAL_H

#include "sqliteInt.h"
#include "prolly_hash.h"
#include "prolly_hashset.h"
#include "doltlite_commit.h"
#include "doltlite_name_index.h"
#include "chunk_store.h"
#include "doltlite_catalog_types.h"
#include <time.h>
#include <limits.h>
#include <string.h>

typedef struct BtShared BtShared;
typedef struct ProllyCache ProllyCache;
u64 doltliteBtreeSqlRowidScanCountForTest(Btree*);
i64 doltliteBtreeSqlRowidCacheBytesForTest(Btree*);
typedef struct ProllyMutMap ProllyMutMap;
typedef struct DoltliteTxnState DoltliteTxnState;
typedef struct DoltlitePkRange DoltlitePkRange;
typedef struct DoltliteCommitQueue DoltliteCommitQueue;

#define DOLTLITE_RANGE_NONE      0
#define DOLTLITE_RANGE_TWO_DOT   2
#define DOLTLITE_RANGE_THREE_DOT 3

#define DOLTLITE_RANGE_F_TABLE_ARG  0x01
#define DOLTLITE_RANGE_F_TIMESTAMPS 0x02
#define DOLTLITE_RANGE_F_LABELS     0x04
#define DOLTLITE_RANGE_F_MAP_CS_ERR 0x08

#define DOLTLITE_RANGE_ERR_DIFF_STAT   0
#define DOLTLITE_RANGE_ERR_SCHEMA_DIFF 1
#define DOLTLITE_RANGE_ERR_PATCH       2
#define DOLTLITE_RANGE_ERR_DIFF_TABLE  3
#define DOLTLITE_RANGE_ERR_SCHEMAS     4

typedef struct DoltliteRefEnd DoltliteRefEnd;
struct DoltliteRefEnd {
  ProllyHash catHash;
  ProllyHash commitHash;
  char zLabel[PROLLY_HASH_SIZE*2+1];
  i64 date;
  u8 isWorking;
  u8 isStaged;
  u8 hasDate;
};

typedef struct DoltliteRefRange DoltliteRefRange;
struct DoltliteRefRange {
  DoltliteRefEnd from;
  DoltliteRefEnd to;
  const char *zTableFilter;
  int rangeType;
};

typedef struct DoltliteRefRangeOpts DoltliteRefRangeOpts;
struct DoltliteRefRangeOpts {
  const char *zVtabPrefix;
  const char *zVtabSuffix;
  int eErrStyle;
  int flags;
};

int doltliteResolveRefRange(
  sqlite3 *db,
  sqlite3_vtab *pVtab,
  int idxMask,
  int argc,
  sqlite3_value **argv,
  const DoltliteRefRangeOpts *pOpts,
  DoltliteRefRange *pOut
);

/* Commands must not run from persistent schema objects. */
#define DOLTLITE_COMMAND_FUNC_FLAGS (SQLITE_UTF8 | SQLITE_DIRECTONLY)

void doltliteVcCommandInstalled(sqlite3*);
int doltliteBtreeBeginCommandTxn(Btree*, int bWait);
int doltliteBtreeBeginJoinedCommand(Btree*);
int doltliteBtreePrepareJoinedCatalog(Btree*, const ProllyHash*, void**);
void doltliteBtreeFinishJoinedCommand(Btree*, const ProllyHash*, void*);
int doltliteDeferJoinedCommandSeal(sqlite3*);
int doltliteDeferJoinedCommandSealOnError(sqlite3*);
int doltlitePrepareJoinedCommit(sqlite3*);
int doltliteVcSealPrecheck(sqlite3_context*, int*);
int doltliteInAtomicCommand(sqlite3*);
int doltliteAtomicCommandIsTopLevelSavepoint(sqlite3*);
int doltliteCommandHasUserSavepoint(sqlite3*);
int doltliteDeferJoinedSavepointRelease(sqlite3*);
void *doltliteSaveRollbackBaseline(sqlite3*);
void doltliteRestoreRollbackBaseline(sqlite3*, void*);
int doltliteLockAndRefreshBusy(sqlite3*, ChunkStore*);
void doltliteBtreeEndJoinedCommand(Btree*);
int doltliteStageStoreSiblings(Btree*, void**);
int doltliteBtreeBranchSnapshot(Btree*, ProllyHash*, ProllyHash*, ProllyHash*);
void doltliteBtreeBranchCommitted(Btree*, const ProllyHash*);
int doltliteBtreeTxnWrote(Btree*);
void doltliteEndBranchCommits(sqlite3*, int bPublished);
void doltliteFinishStoreSiblings(Btree*, void*, int bPublished);
int doltliteBtreeEndCommandTxn(Btree*, int bFailed, int bPublished);
typedef struct DoltliteCmdScope DoltliteCmdScope;
struct DoltliteCmdScope {
  u8 bScope;
  u8 bJoined;
  u8 bInBegin;
  u8 bAtomic;
};
int doltliteCommandScopeEnter(sqlite3_context*, DoltliteCmdScope*);
void doltliteCommandScopeLeave(sqlite3_context*, DoltliteCmdScope*);
void doltliteCommandKeepEffects(sqlite3*);
int doltliteCreateCommandFunc(
  sqlite3 *db,
  const char *zName,
  int nArg,
  void (*xFunc)(sqlite3_context*,int,sqlite3_value**)
);
int doltliteCreateShieldedFunc(
  sqlite3 *db,
  const char *zName,
  int nArg,
  int eTextRep,
  void (*xFunc)(sqlite3_context*,int,sqlite3_value**)
);
/* Registers pInner behind a shield: every method runs with the user's
** authorizer detached, because each one issues internal SQL. */
struct DoltliteNonlocal **doltliteNonlocalSlot(sqlite3 *db);
int doltliteNonlocalRegister(sqlite3 *db);
int doltliteNonlocalMatches(sqlite3 *db, const char *zName);
int doltliteBtreeTableLiveRoot(Btree *p, Pgno iTable, ProllyHash *pRoot,
                               u8 *pFlags);
int doltliteNonlocalCatalogClaims(sqlite3*, const ProllyHash*, const char*,
                                  int*);
int doltliteNonlocalFkParent(sqlite3 *db, const char *zTo,
                             const char **pzSchema, const char **pzTable);
int doltliteTablePatternMatch(const char *zPat, const char *zStr);
const char *doltliteBtreeBranchName(Btree *p);
void doltliteStoreBranchMoved(sqlite3 *db, const char *zBranch);
int doltliteBtreeTableStamp(Btree *p, Pgno iTable, ProllyHash *pRoot,
                            int *pbPending);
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

struct DoltlitePkRange {
  i64 pkLo;
  i64 pkHi;
  int hasPkLo;
  int hasPkHi;
  int pkLoStrict;
  int pkHiStrict;
  int isEmpty;            /* NULL bound: scan matches nothing. */
};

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

void doltliteCatalogRemoveAt(struct TableEntry *a, int *pn, int idx);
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
int doltliteDeclareVtab(sqlite3 *db, const char *zSchema);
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

int doltliteVtabConnectSchema(
  sqlite3 *db, void *pAux, int argc, const char *const *argv,
  sqlite3_vtab **ppVtab, char **pzErr
);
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

/* Branch catalog: working-set catalog wins if recorded against this commit. */
int doltliteResolveBranchEffectiveCatalog(
  ChunkStore *cs,
  const char *zBranch,
  const ProllyHash *pBranchCommit,
  const ProllyHash *pCommittedCatHash,
  ProllyHash *pCatHash
);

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

ChunkStore *doltliteGetChunkStore(sqlite3 *db);
ChunkStore *doltliteBtreeChunkStore(Btree *p);
ProllyCache *doltliteBtreeCache(Btree *p);
int doltliteGcCompactStore(sqlite3 *db, ChunkStore *cs);
int doltliteGcCompactDbWithPhase(sqlite3 *db, int iDb, const char **pzPhase);
int doltliteGcVacuumInto(sqlite3 *db, int iDb, const char *zOut,
                         const char **pzPhase);
BtShared *doltliteGetBtShared(sqlite3 *db);
int doltliteIsStockSqliteDb(sqlite3 *db);
ProllyCache *doltliteGetCache(sqlite3 *db);
int doltliteSerializeCatalogEntries(sqlite3 *db, struct TableEntry *aTables,
                                    int nTables, u8 **ppOut, int *pnOut);
int doltliteSerializeCatalogEntriesFromCatalog(sqlite3*, struct TableEntry*, int,
    const ProllyHash*, u8**, int*);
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
int doltliteBtreeGetHeadCatalogHash(Btree *p, ProllyHash *pCatHash);
int doltliteGetHeadCatalogHash(sqlite3 *db, ProllyHash *pCatHash);
int doltliteFlushAndSerializeCatalog(sqlite3 *db, u8 **ppOut, int *pnOut);
int doltliteDeserializeCatalogForTest(sqlite3 *db, const u8 *data, int nData);
int doltliteDeserializeConflictsForTest(const u8 *data, int nData);
int doltliteDeserializeConstraintViolationsForTest(
  const u8 *data, int nData
);
int doltliteRecordHasNocaseNulForTest(
  const u8 *pRec, int nRec, int nKeyCol, const char *const *azColl, int *pHas
);
int doltliteFlushCatalogToHash(sqlite3 *db, ProllyHash *pHash);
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
int doltliteDetectConstraintViolationsInTxn(
  sqlite3 *db,
  const ProllyHash *pAncCat,
  int *pnViolations,
  char **pzErr
);
#define DOLTLITE_CMD_OPTION_FLAG 0
#define DOLTLITE_CMD_OPTION_VALUE 1
#define DOLTLITE_CMD_PARSE_SHORT_GROUPS 0x01
#define DOLTLITE_CMD_PARSE_IGNORE_NULLS 0x02

typedef struct DoltliteCmdOption DoltliteCmdOption;
struct DoltliteCmdOption {
  const char *zLong;
  char shortName;
  u8 eType;
  int *pSeen;
  const char **pzValue;
};

typedef struct DoltliteCmdArgs DoltliteCmdArgs;
struct DoltliteCmdArgs {
  sqlite3_value **apPositional;
  const char **azPositional;
  int nPositional;
  /* Count of positional arguments before `--`, or -1 when `--` is absent.
  ** Zero means `--` preceded every name. */
  int iEndOptions;
};

int doltliteCmdParseArgs(
  sqlite3_context *ctx, int argc, sqlite3_value **argv,
  DoltliteCmdOption *aOption, int nOption, int flags,
  DoltliteCmdArgs *pArgs
);
void doltliteCmdArgsClear(DoltliteCmdArgs *pArgs);
int doltliteCmdRejectDetached(sqlite3_context *ctx);
int doltliteCmdRejectReadOnly(sqlite3_context *ctx);
int doltliteCmdRejectInWriteStatement(sqlite3_context *ctx, const char *zVerb);

int doltliteCmdParseAuthor(
  sqlite3_context *ctx, const char *zAuthor,
  char **pzName, char **pzEmail
);
void doltliteCmdResultPeerBranchBusy(sqlite3_context *ctx, const char *zOp);
int doltliteSessionBranchGone(sqlite3 *db);
void doltliteCmdResultWriteTxnError(sqlite3_context *ctx, sqlite3 *db, int rc);
void doltliteCmdResultBranchBusyOrGone(
  sqlite3_context *ctx, sqlite3 *db, const char *zOp
);
int doltliteCmdSourceResultError(
  sqlite3_context *ctx, ChunkStore *cs, int *pRc
);
void doltliteCmdSourceResultErrorOrCode(
  sqlite3_context *ctx, ChunkStore *cs, int rc
);
void doltliteCmdReportInvalidCommitHash(
  sqlite3_context *ctx, ChunkStore *cs, int rc
);
int doltliteVtabMapChunkSourceError(
  sqlite3_vtab *pVtab, sqlite3 *db, int sourceRc, int mappedRc
);
int doltliteCmdReportLoadParentedCommitError(
  sqlite3_context *ctx, ChunkStore *cs, int rc,
  DoltliteCommit *pTarget, DoltliteCommit *pParent, DoltliteCommit *pOurs,
  const char *zInitialMsg
);
void doltliteCmdFinishApplyMerged(
  sqlite3_context *ctx, ChunkStore *cs, int rc, int nConflicts,
  char *zApplyErr, const char *zOp, const char *zRef,
  const char *zDoneMsg, const char *zFailFmt, const char *zFailFallback,
  const char *hexBuf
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
int doltliteCmdFinishWithConflicts(
  sqlite3 *db, sqlite3_context *ctx, DoltliteTxnState *pSaved,
  int nConflicts, const char *zOp, int bSealOnPlain
);
int doltliteCmdFinishWithConstraintViolations(
  sqlite3 *db, sqlite3_context *ctx, DoltliteTxnState *pSaved,
  const char *zOp, int bSealOnPlain, const char *zNestedMsg
);
int doltliteCmdFinishWithConflictsAndConstraintViolations(
  sqlite3 *db, sqlite3_context *ctx, DoltliteTxnState *pSaved,
  int nConflicts, const char *zOp, int bSealOnPlain,
  const char *zNestedMsg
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
int doltliteVerifyConstraintsRegister(sqlite3 *db);
void doltliteTestPause(const char *zEnv);
int doltliteRefreshAndConfirmHead(
  sqlite3 *db, ChunkStore *cs, const ProllyHash *pExpectedHead
);
int doltliteRestoreTxnStateOnFailure(
  sqlite3 *db, DoltliteTxnState *pSaved, int opRc
);
int doltlitePrimeSchemaCache(sqlite3 *db);
int doltliteSavepointIsTopLevelTxn(sqlite3 *db);
void doltliteFinishAutocommitWrite(sqlite3 *db);
int doltliteVcSealTopLevelSavepointTxn(sqlite3 *db);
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
/* Shallow copies of the virtual-table rows of aSchema: the strings stay owned
** by aSchema, so release *paVtab with sqlite3_free() before aSchema. */
int doltliteSchemaVtabView(
  const SchemaEntry *aSchema, int nSchema, SchemaEntry **paVtab, int *pnVtab
);
const SchemaEntry *doltliteFindShadowOwner(
  sqlite3 *db, const SchemaEntry *aSchema, int nSchema, const char *zShadow
);
const SchemaEntry *doltliteFindVtabSchemaByName(
  const SchemaEntry *aSchema, int nSchema, const char *zName
);
void doltliteVtabCompareShadows(
  sqlite3 *db,
  const SchemaEntry *pFromVtab, struct TableEntry *aFrom, int nFrom,
  const SchemaEntry *pToVtab, struct TableEntry *aTo, int nTo,
  int *pbDataChanged, int *pbSchemaChanged
);
int doltliteVtabShadowsHaveRows(
  sqlite3 *db,
  const SchemaEntry *pVtab,
  struct TableEntry *aTables,
  int nTables,
  int *pHasRows
);
int doltliteMasterHasViewOrTrigger(
  sqlite3 *db,
  const ProllyHash *pMasterRoot,
  u8 masterFlags,
  int *pFound
);
void addRemoveIndexEntriesOfTable(
  struct TableEntry *aStaged, int *pnStaged,
  SchemaEntry *aStagedSchema, int nStagedSchema, const char *zTable
);
int addAppendIndexEntriesOfTable(
  sqlite3_context *context,
  struct TableEntry **paStaged, int *pnStaged,
  struct TableEntry *aWorking, int nWorking,
  SchemaEntry *aWorkSchema, int nWorkSchema,
  const char *zTable
);
int doltliteStageNamedTables(
  sqlite3 *db, sqlite3_context *context, ChunkStore *cs,
  const ProllyHash *pWorkingHash, int argc, sqlite3_value **argv,
  int bForce, int bStageDrop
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
int doltliteCatalogRenamePartner(
  sqlite3 *db,
  const struct TableEntry *aBase, int nBase,
  struct TableEntry *aFrom, int nFrom,
  struct TableEntry *aTo, int nTo,
  const struct TableEntry *pKnown,
  int bKnownIsFrom,
  struct TableEntry **ppMate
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

int doltliteAddRegister(sqlite3 *db);
int doltliteAddStageAll(sqlite3 *db, sqlite3_context *context, int bForce);
int doltliteCleanRegister(sqlite3 *db);
int doltliteCommitCmdRegister(sqlite3 *db);
int doltliteResetRegister(sqlite3 *db);
int doltliteMergeCmdRegister(sqlite3 *db);
int doltliteCherryPickRegister(sqlite3 *db);
int doltliteRevertRegister(sqlite3 *db);
int doltliteRebaseRegister(sqlite3 *db);
int doltliteConfigRegister(sqlite3 *db);
int doltliteLogRegister(sqlite3 *db);
int doltliteCommitAncestorsRegister(sqlite3 *db);
int doltliteStatusRegister(sqlite3 *db);
int doltliteMergeStatusRegister(sqlite3 *db);
int doltliteDiffRegister(sqlite3 *db);
int doltliteSchemasRegister(sqlite3 *db);
int doltliteDiffStatRegister(sqlite3 *db);
int doltliteBranchRegister(sqlite3 *db);
int doltliteConflictsRegister(sqlite3 *db);
int doltliteTagRegister(sqlite3 *db);
int doltliteGcRegister(sqlite3 *db);
int doltliteAncestorRegister(sqlite3 *db);
int doltliteSchemaDiffRegister(sqlite3 *db);
int doltlitePatchRegister(sqlite3 *db);
int doltliteDumpRegister(sqlite3 *db);
int doltliteCatalogReadMeta(sqlite3*, const ProllyHash*, u32*, u32*);
int doltliteRemoteSqlRegister(sqlite3 *db);
int doltliteHashofRegister(sqlite3 *db);
int doltliteEngineStatsRegister(sqlite3 *db);
int doltliteDocsRegister(sqlite3 *db);
int doltliteTestsRegister(sqlite3 *db);
int doltliteMaybeSeedRepo(sqlite3 *db);
int doltliteSeedStoreIfNeeded(sqlite3*, ChunkStore*, const char*,
                              ProllyHash*, int*);

int doltliteRegisterConflictTables(sqlite3 *db);
int doltliteRegisterWorkspaceTables(sqlite3 *db);
int doltliteRegisterBlameTables(sqlite3 *db);
const sqlite3_module *doltliteBlameTableModule(void);
const sqlite3_module *doltliteDiffTableModule(void);
const sqlite3_module *doltliteShieldInner(Module*);
void doltliteShieldSetInner(Module*, const sqlite3_module*);
const sqlite3_module *doltliteHistoryTableModule(void);
const sqlite3_module *doltliteWorkspaceTableModule(void);
int doltliteRefreshConstraintViolationTables(sqlite3 *db);
const sqlite3_module *doltliteConstraintViolationTableModule(void);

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
int doltliteSqlHasRow(sqlite3 *db, const char *zSql, int *pFound);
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

int doltliteGetWorkingTableState(sqlite3 *db, const char *zTable,
                                 ProllyHash *pRoot, u8 *pFlags,
                                 ProllyHash *pSchemaHash);
int doltliteHasUncommittedChanges(sqlite3 *db, int *pDirty);
int doltliteBranchRefIsDirty(sqlite3 *db, ChunkStore *cs, const BranchRef *br,
                             int *pDirty);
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
int applyMergedCatalogAndCommit(
  sqlite3 *db,
  sqlite3_context *context,
  const ProllyHash *ancCatHash,
  const ProllyHash *ourCatHash,
  const ProllyHash *theirCatHash,
  const ProllyHash *ourHead,
  const ProllyHash *pCommitOurCatHash,
  const char *zMessage,
  const char *zAuthorName,
  const char *zAuthorEmail,
  int bPreferOurMaster,
  int bRejectUnchanged,
  const ProllyHash *pTheirCommit,
  int *pnConflicts,
  int *pnViolations,
  char **pzApplyErr,
  char *hexBuf
);
int applyMergedCatalogAndCommitNoSeal(
  sqlite3 *db,
  sqlite3_context *context,
  const ProllyHash *ancCatHash,
  const ProllyHash *ourCatHash,
  const ProllyHash *theirCatHash,
  const ProllyHash *ourHead,
  const ProllyHash *pCommitOurCatHash,
  const char *zMessage,
  const char *zAuthorName,
  const char *zAuthorEmail,
  int bPreferOurMaster,
  int bRejectUnchanged,
  const ProllyHash *pTheirCommit,
  int *pnConflicts,
  int *pnViolations,
  char **pzApplyErr,
  char *hexBuf
);

int doltliteCommitCatalogHash(sqlite3 *db, const ProllyHash *pCommit,
                              ProllyHash *pCatHash);

int doltliteRefIsWorking(const char *zRef);
int doltliteRefIsStaged(const char *zRef);

/* NULL ref is HEAD. WORKING is uncommitted edits; STAGED falls back to HEAD. */
int doltliteResolveCatalogHashForRef(sqlite3 *db, const char *zRef,
                                     ProllyHash *pCatHash);

int doltliteForEachUserTable(sqlite3 *db, const char *zPrefix,
                             const sqlite3_module *pModule);
int doltliteForEachUserTableInCatalog(sqlite3 *db, const char *zPrefix,
                                    const sqlite3_module *pModule,
                                    const ProllyHash *pCatalog);

int doltliteResolveTableName(sqlite3 *db, const char *zTable, Pgno *piTable);
char *doltliteResolveTableNumber(sqlite3 *db, Pgno iTable);
int doltliteCanonicalRowValue(Table *pTab, int bIntKey,
                              u8 **ppRec, int *pnRec);
typedef struct DoltliteRawRow DoltliteRawRow;
int doltliteApplyRawRowMutations(sqlite3 *db, const char *zTable,
                                 const DoltliteRawRow *aRow, int nRow,
                                 int checkUnique, Index **ppUniqueViolation);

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

void doltliteConflictRowFree(DoltliteConflictRow *pRow);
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
int doltliteMasterViewTriggerRowsDiffer(sqlite3 *db, const ProllyHash *pOldRoot,
                                        const ProllyHash *pNewRoot, u8 flags,
                                        int *pDiffer);
int doltliteSchemasRowDiff(
  sqlite3 *db,
  const ProllyHash *pOldRoot, u8 oldFlags,
  const ProllyHash *pNewRoot, u8 newFlags,
  int *pOldCount, int *pNewCount,
  int *pAdded, int *pDeleted, int *pModified
);
int doltliteIndexAccumRowDelta(
  sqlite3 *db,
  Index *pIdx,
  ProllyMutMap *pMap,
  int iPKey, i64 intKey,
  const u8 *pOldVal, int nOldVal,
  const u8 *pNewVal, int nNewVal
);
int doltliteIndexFlushDelta(
  sqlite3 *db,
  ChunkStore *cs,
  ProllyCache *cache,
  ProllyHash *pIdxRoot,
  u8 idxFlags,
  Index *pIdx,
  ProllyMutMap *pMap,
  int checkUnique
);
int doltliteEnsureWriteTxnAndSavepoints(sqlite3 *db);
int doltliteMaterializeDefaultColumn(sqlite3*, const char*, const char*,
                                       const char*);
int doltliteSwitchCatalog(sqlite3 *db, const ProllyHash *catHash);
int doltliteHardReset(sqlite3 *db, const ProllyHash *catHash);
int doltliteApplyHardReset(sqlite3 *db, const ProllyHash *catHash);
int doltliteVacuumResetCurrentBranch(sqlite3 *db, int iDb, char **pzErrMsg);
int doltliteReadBranchCommitState(sqlite3*, const char*, DoltliteBranchCommitState*);
int doltliteWriteBranchCommitState(sqlite3*, const char*,
    const DoltliteBranchCommitState*, const ProllyHash*);
int doltliteComposeStageAll(sqlite3*, sqlite3_context*, const ProllyHash*,
    const ProllyHash*, const ProllyHash*, int, ProllyHash*);
int doltliteUpdateBranchWorkingState(sqlite3 *db, const char *zBranch,
                                     const ProllyHash *pCatHash,
                                     const ProllyHash *pCommitHash);
int doltliteWriteBranchCleanWorkingState(sqlite3 *db, const char *zBranch,
                                         const ProllyHash *pCatHash,
                                         const ProllyHash *pCommitHash);
int doltliteConfirmBranchWorkingCatalog(sqlite3 *db, const char *zBranch,
                                         const ProllyHash *pCatHash,
                                         const ProllyHash *pCommitHash);

const char *doltliteGetSessionBranch(sqlite3 *db);
int doltliteIsDetached(sqlite3 *db);
void doltliteSetSessionDetached(sqlite3 *db, int isDetached);
int doltlitePrepareSessionBranch(sqlite3 *db, const char *zBranch,
                                 char **pzPrepared);
void doltliteInstallPreparedSessionBranch(sqlite3 *db, char *zPrepared);
int doltliteSetSessionBranch(sqlite3 *db, const char *zBranch);
void doltliteBtreeGetHead(Btree *p, ProllyHash *pHead);
void doltliteGetSessionHead(sqlite3 *db, ProllyHash *pHead);
void doltliteSetSessionHead(sqlite3 *db, const ProllyHash *pHead);
void doltliteInvalidateSessionWorkingState(sqlite3 *db);
void doltliteInvalidateStoreWorkingState(sqlite3 *db, ChunkStore *cs);
int doltliteReloadSessionWorkingState(sqlite3 *db);
int doltliteRefreshAutocommitWorkingState(sqlite3 *db);
int doltliteBeginReadSnapshot(sqlite3 *db);
void doltliteEndReadSnapshot(sqlite3 *db);
int doltliteSyncSessionToBranchTip(sqlite3 *db);
void doltliteNoteSessionMissedDiskTip(sqlite3 *db);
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
#define DOLTLITE_REPLAY_CHERRY_PICK 1
#define DOLTLITE_REPLAY_REVERT 2
void doltliteGetSessionReplayState(
  sqlite3*, u8*, ProllyHash*, ProllyHash*, ProllyHash*, ProllyHash*
);
void doltliteGetSessionReplaySeries(sqlite3*, DoltliteReplaySeries*);
int doltliteSetSessionReplaySeries(sqlite3*, const DoltliteReplaySeries*);
void doltliteSaveSessionVcSnapshot(sqlite3*, DoltliteSessionVcSnapshot*);
int doltliteRestoreSessionVcSnapshot(sqlite3*, const DoltliteSessionVcSnapshot*);
int doltliteCheckpointCommand(sqlite3_context*);
int doltliteSetSessionReplayState(
  sqlite3*, u8, const ProllyHash*, const ProllyHash*, const ProllyHash*,
  const ProllyHash*
);
void doltliteReplayFinish(sqlite3_context*, int, int, const char*, const char*);
int doltliteCommitValidateForeignKeyParents(
  sqlite3*, sqlite3_context*, const ProllyHash*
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
int doltliteBranchWorkingSetRebaseFlags(sqlite3 *db, const char *zBranch, u8 *pFlags);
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
int doltliteSetSessionConflictsTheirCatalog(sqlite3 *db, const ProllyHash *pHash);
void doltliteGetSessionConflictsTheirCatalog(sqlite3 *db, ProllyHash *pHash);
int doltliteSetSessionConflictsBaseCatalog(sqlite3 *db, const ProllyHash *pHash);
void doltliteGetSessionConflictsBaseCatalog(sqlite3 *db, ProllyHash *pHash);
int doltliteSetSessionConflictsSourceCommit(sqlite3 *db, const ProllyHash *pHash);
void doltliteGetSessionConflictsSourceCommit(sqlite3 *db, ProllyHash *pHash);
void doltliteGetSessionConstraintViolationsCatalog(sqlite3 *db, ProllyHash *pHash);
int doltliteSetSessionConstraintViolationsCatalog(sqlite3 *db, const ProllyHash *pHash);
int doltliteSessionHasConstraintViolations(sqlite3 *db);
int doltliteSeedSessionHashes(sqlite3 *db, ChunkStore *cs,
                              int (*xPush)(void*, const ProllyHash*),
                              void *pCtx);
int doltliteGetSessionTableRoot(sqlite3 *db, Pgno iTable,
                                 ProllyHash *pRoot, u8 *pFlags);
int doltliteSaveWorkingSet(sqlite3 *db);
int doltliteSaveWorkingSetWithHash(sqlite3 *db, const ProllyHash *pWorkingCatHash);
int doltlitePersistWorkingSet(sqlite3 *db);
int doltlitePersistWorkingSetWithHash(sqlite3 *db, const ProllyHash *pWorkingCatHash);
int doltliteCommitWorkingSetWithHash(sqlite3 *db, const ProllyHash *pWorkingCatHash);
void doltliteAdoptRollbackBaseline(sqlite3 *db, const ProllyHash *pCatalogHash);
int doltliteNoteTxnLeaving(sqlite3 *db);
int doltliteMarkTxnCheckout(sqlite3 *db,
                            const ProllyHash *pLeftCatalog,
                            const ProllyHash *pArrival);
int doltliteTxnCheckoutSplitsCommit(sqlite3 *db);
int doltliteTxnCheckoutLeftOtherDirty(sqlite3 *db);
int doltliteSavepointsNoteCheckout(sqlite3 *db);
int doltliteTxnCheckoutOwnsGraphLock(sqlite3 *db);
int doltliteLoadWorkingSet(sqlite3 *db, const char *zBranch);
int doltliteBranchWorkingSetIsRebasing(sqlite3 *db, const char *zBranch,
                                       int *pActive);
int doltliteGetPersistedWorkingCatalogHash(sqlite3 *db, ProllyHash *pCatHash);
int doltliteCheckoutBranchForRebase(sqlite3 *db, const char *zBranch);
int doltliteCheckoutPersistedRebase(sqlite3 *db, const char *zBranch);
int doltliteCheckoutBranchForRebaseWithOldCatalog(
  sqlite3 *db,
  const char *zBranch,
  const ProllyHash *pOldCatHash
);
DoltliteVcTxnMode doltliteVcTxnMode(sqlite3 *db);
int doltliteVcSealActiveSavepoints(sqlite3 *db);
int doltliteVcSealEnclosingTxn(sqlite3 *db);
int doltliteVcSealAutocommitSavepoint(sqlite3 *db);
int doltliteVcSealSavepointError(sqlite3 *db);
void doltliteVcResultError(sqlite3_context *ctx, sqlite3 *db, const char *zMsg);
void doltliteVcResultSealError(sqlite3_context *ctx, sqlite3 *db, int rc);
void doltliteVcResultErrorCode(sqlite3_context *ctx, sqlite3 *db,
                               const char *zMsg, int rc);
int doltliteVcSealBranchStyleTxn(sqlite3 *db);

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
void doltliteTestCrashFinalize(const char *zOperation);
void doltliteTestFailNextVcSeal(void);
void doltliteTestSetBeforeRefInstallHook(void (*xHook)(void*), void *pArg);
void doltliteTestRunBeforeRefInstallHook(void);
void doltliteTestSetBeforeCloneRefsHook(void (*xHook)(void*), void *pArg);
void doltliteTestRunBeforeCloneRefsHook(void);
void doltliteTestFailNextHeadConfirm(void);
void doltliteTestFailNextRestore(void);
void doltliteTestFailNextCreateCommit(void);
void doltliteTestFailPersistAtCall(int n);
void doltliteTestClearFaults(void);
void doltliteTestFailNextGetBranchWorkingSet(void);
void doltliteTestSetMergeInstallHook(void (*xHook)(void*), void *pArg);
void doltliteTestFailMergeInstallStepAt(int n);
int doltliteMergeInstallStepFails(void);
int doltliteCommitInternalTxn(sqlite3 *db);
int doltliteMergeAutocommitTxnBegin(sqlite3 *db, int *pbBegan);
int doltliteMergeAutocommitTxnEnd(sqlite3 *db, int bBegan, int rc);

const char *doltliteGetAuthorName(sqlite3 *db);
int doltliteSetAuthorName(sqlite3 *db, const char *zName);
const char *doltliteGetAuthorEmail(sqlite3 *db);
int doltliteSetAuthorEmail(sqlite3 *db, const char *zEmail);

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
SchemaEntry *findSchemaEntryByType(SchemaEntry *a, int n, const char *zType,
                                   const char *zName);
SchemaEntry *findSchemaEntryInNamespace(SchemaEntry *a, int n, const char *zType,
                                        const char *zName);
void clearSchemaEntry(SchemaEntry *pEntry);
void freeSchemaEntries(SchemaEntry *a, int n);
char *doltliteCanonicalizeSchemaSql(const char *zSql, const char *zName);
int doltliteLoadLiveSchemaSql(sqlite3 *db, const char *zType, const char *zDb,
                              const char *zName, const char *zTblName,
                              char **pzSql);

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
int doltliteOpenSchemaScratchDb(sqlite3 *db, sqlite3 **ppTmp);
int doltliteOpenScratchTable(sqlite3 *pSrcDb, const char *zSql,
                             const char *zTable, sqlite3 **ppTmp,
                             Table **ppTab);
#define DOLTLITE_VTAB_MODE_NONE         0
#define DOLTLITE_VTAB_MODE_RTREE        1
#define DOLTLITE_VTAB_MODE_FTS_CONTENT  2
#define DOLTLITE_VTAB_MODE_FTS_EXTERNAL 3
#define DOLTLITE_VTAB_MODE_SHADOW       4
#define DOLTLITE_VTAB_MODE_OTHER        5
int doltliteTextIsUtf8(const unsigned char *z, int n);
int doltliteVtabContentMode(const Table *t);
char *doltliteFormatStatement(const char *zSql, int bTrailingNewline);
const char *doltlitePickRowidAlias(Table *t);
int doltliteExportVtabInserts(
  sqlite3 *db,
  const char *zName,
  int bIncludeRowid,
  const char *zInsertPrefixFmt,
  int (*xEmitRow)(void *pCtx, const char *zPrefix, sqlite3_stmt *pStmt, int nCol),
  void *pCtx
);
int doltliteTablePkSignature(sqlite3 *db, const char *zSql,
                             const char *zTableName, char **pzSig);
int doltliteIndexSchemaRowsDifferForTable(SchemaEntry *aA, int nA,
    SchemaEntry *aB, int nB, const char *zTable);
int doltliteDisjoinCatalogEntries(sqlite3 *db,
  struct TableEntry *aWorking, int nWorking,
  struct TableEntry *aStaged, int nStaged, Pgno *pOffset);
int doltliteDisjoinCatalogWithSchema(sqlite3 *db,
  struct TableEntry *aWorking, int nWorking,
  struct TableEntry *aStaged, int nStaged,
  SchemaEntry *aStagedSchema, int nStagedSchema);
int doltliteComposeAndInstallMaster(sqlite3 *db,
  struct TableEntry *aSrc, int nSrc,
  struct TableEntry **paDst, int *pnDst,
  const char **azTouched, int nTouched,
  int bSchemas, int bAlignToSrc, int bAllowEmptySrcMaster,
  char **pzErr);
int doltliteWriteCatalogEntries(sqlite3 *db, ChunkStore *cs,
  struct TableEntry *aEntries, int nEntries,
  const ProllyHash *pMetaSource, ProllyHash *pHashOut);
int doltliteBuildNamedStageMasterRoot(sqlite3 *db,
    const ProllyHash *pWorkingMaster, u8 workingFlags,
    const ProllyHash *pOldMaster, u8 oldFlags,
    const char **azTouched, int nTouched,
    struct TableEntry *aFinal, int nFinal,
    int bEntrylessFromWorking,
    ProllyHash *pNewRoot, char **pzErr);
int doltliteReindexNamedIndexes(sqlite3 *db, char **az, int n,
                                int bSkipMissing);
int doltliteTableSchemaConflictDetail(const char *zAncestorSql,
    const char *zOurSql, const char *zTheirSql, char **pzDetail);
int doltliteSessionHasSchemaConflicts(sqlite3 *db, int *pHas);
int doltliteRenameConflictTables(sqlite3 *db,
    const SchemaMergeAction *aActions, int nActions);
int doltliteForEachConstraintViolationTable(sqlite3 *db,
  int (*xTable)(void*, const char*, int), void *pCtx);
int doltliteForEachConflict(sqlite3 *db,
    int (*xConflict)(void*, const char*, int), void *pCtx);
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
