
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

static SQLITE_INLINE int doltliteSplitRevisionRange(
  const char *zSpec,
  char **pzLeft,
  char **pzRight,
  int *pRangeType
){
  const char *zSep;
  int nLeft;
  int nSep;

  *pzLeft = 0;
  *pzRight = 0;
  *pRangeType = DOLTLITE_RANGE_NONE;
  if( !zSpec ) return SQLITE_MISMATCH;

  zSep = strstr(zSpec, "...");
  nSep = 3;
  if( !zSep ){
    zSep = strstr(zSpec, "..");
    nSep = 2;
  }
  if( !zSep ) return SQLITE_NOTFOUND;
  if( strstr(zSep + nSep, "..") ) return SQLITE_ERROR;

  nLeft = (int)(zSep - zSpec);
  if( nLeft==0 || zSep[nSep]==0 ) return SQLITE_ERROR;
  *pzLeft = sqlite3_mprintf("%.*s", nLeft, zSpec);
  *pzRight = sqlite3_mprintf("%s", zSep + nSep);
  if( !*pzLeft || !*pzRight ){
    sqlite3_free(*pzLeft);
    sqlite3_free(*pzRight);
    *pzLeft = 0;
    *pzRight = 0;
    return SQLITE_NOMEM;
  }
  *pRangeType = nSep==3 ? DOLTLITE_RANGE_THREE_DOT : DOLTLITE_RANGE_TWO_DOT;
  return SQLITE_OK;
}

struct DoltlitePkRange {
  i64 pkLo;
  i64 pkHi;
  int hasPkLo;
  int hasPkHi;
  int pkLoStrict;
  int pkHiStrict;
  int isEmpty;            /* NULL bound: scan matches nothing. */
};

static SQLITE_INLINE int doltlitePkRangeIsEmptyIntKey(
  const DoltlitePkRange *pRange
){
  if( pRange->isEmpty ) return 1;
  if( pRange->hasPkLo && pRange->pkLoStrict && pRange->pkLo==LARGEST_INT64 ){
    return 1;
  }
  if( pRange->hasPkHi && pRange->pkHiStrict && pRange->pkHi==SMALLEST_INT64 ){
    return 1;
  }
  return 0;
}

static SQLITE_INLINE int doltlitePkRangeMatchesUpper(
  const DoltlitePkRange *pRange,
  i64 k
){
  if( !pRange->hasPkHi ) return 1;
  if( pRange->pkHiStrict ) return k < pRange->pkHi;
  return k <= pRange->pkHi;
}

struct DoltliteCommitQueue {
  ProllyHash *aQueue;
  int qHead, qTail, qAlloc;
  ProllyHashSet visited, queued;
  int visitedInit, queuedInit;
};

static SQLITE_INLINE void doltliteCommitQueueClear(DoltliteCommitQueue *q){
  sqlite3_free(q->aQueue);
  q->aQueue = 0;
  q->qHead = q->qTail = q->qAlloc = 0;
  if( q->visitedInit ){
    prollyHashSetFree(&q->visited);
    q->visitedInit = 0;
  }
  if( q->queuedInit ){
    prollyHashSetFree(&q->queued);
    q->queuedInit = 0;
  }
}

static SQLITE_INLINE int doltliteCommitQueueEnqueue(
  DoltliteCommitQueue *q,
  const ProllyHash *pHash
){
  int rc;
  if( !pHash || prollyHashIsEmpty(pHash) ) return SQLITE_OK;
  if( prollyHashSetContains(&q->visited, pHash) ) return SQLITE_OK;
  if( prollyHashSetContains(&q->queued, pHash) ) return SQLITE_OK;
  if( q->qTail >= q->qAlloc ){
    i64 nNew = q->qAlloc ? (i64)q->qAlloc * 2 : (i64)16;
    ProllyHash *tmp;
    if( nNew > (i64)0x7fffffff/(i64)sizeof(ProllyHash) ) return SQLITE_NOMEM;
    tmp = sqlite3_realloc(q->aQueue, (int)(nNew * (i64)sizeof(ProllyHash)));
    if( !tmp ) return SQLITE_NOMEM;
    q->aQueue = tmp;
    q->qAlloc = (int)nNew;
  }
  q->aQueue[q->qTail++] = *pHash;
  rc = prollyHashSetAdd(&q->queued, pHash);
  return rc;
}

static SQLITE_INLINE int doltliteCommitQueueInit(
  DoltliteCommitQueue *q,
  const ProllyHash *pHead
){
  int rc;
  doltliteCommitQueueClear(q);
  rc = prollyHashSetInit(&q->visited, 64);
  if( rc!=SQLITE_OK ) return rc;
  q->visitedInit = 1;
  rc = prollyHashSetInit(&q->queued, 64);
  if( rc!=SQLITE_OK ){
    doltliteCommitQueueClear(q);
    return rc;
  }
  q->queuedInit = 1;
  rc = doltliteCommitQueueEnqueue(q, pHead);
  if( rc!=SQLITE_OK ) doltliteCommitQueueClear(q);
  return rc;
}

static SQLITE_INLINE int doltliteCommitQueueNext(
  DoltliteCommitQueue *q,
  ProllyHash *pHash,
  int *pHas
){
  int rc;
  *pHas = 0;
  while( q->qHead < q->qTail ){
    ProllyHash cur = q->aQueue[q->qHead++];
    if( prollyHashSetContains(&q->visited, &cur) ) continue;
    rc = prollyHashSetAdd(&q->visited, &cur);
    if( rc!=SQLITE_OK ) return rc;
    *pHash = cur;
    *pHas = 1;
    return SQLITE_OK;
  }
  return SQLITE_OK;
}

static SQLITE_INLINE int doltliteCommitQueueEnqueueParents(
  DoltliteCommitQueue *q,
  const DoltliteCommit *pCommit
){
  int i, rc;
  for(i=0; i<doltliteCommitParentCount(pCommit); i++){
    const ProllyHash *pParent = doltliteCommitParentHash(pCommit, i);
    rc = doltliteCommitQueueEnqueue(q, pParent);
    if( rc!=SQLITE_OK ) return rc;
  }
  return SQLITE_OK;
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

static SQLITE_INLINE void doltliteCatalogRemoveAt(
  struct TableEntry *a, int *pn, int idx
){
  assert( a!=0 && pn!=0 && idx>=0 && idx<*pn );
  sqlite3_free(a[idx].zName);
  if( idx+1 < *pn ){
    memmove(&a[idx], &a[idx+1],
            (size_t)(*pn - idx - 1) * sizeof(struct TableEntry));
  }
  (*pn)--;
}

static SQLITE_INLINE int doltliteCatalogReplaceEntry(
  struct TableEntry *pDst, const struct TableEntry *pSrc
){
  char *zDup = 0;
  if( pSrc->zName ){
    zDup = sqlite3_mprintf("%s", pSrc->zName);
    if( !zDup ) return SQLITE_NOMEM;
  }
  sqlite3_free(pDst->zName);
  *pDst = *pSrc;
  pDst->zName = zDup;
  return SQLITE_OK;
}

static SQLITE_INLINE int doltliteCatalogAppendEntry(
  struct TableEntry **pa, int *pn, const struct TableEntry *pSrc
){
  struct TableEntry *aNew;
  char *zDup = 0;
  if( pSrc->zName ){
    zDup = sqlite3_mprintf("%s", pSrc->zName);
    if( !zDup ) return SQLITE_NOMEM;
  }
  aNew = sqlite3_realloc(*pa, (*pn + 1) * (int)sizeof(struct TableEntry));
  if( !aNew ){
    sqlite3_free(zDup);
    return SQLITE_NOMEM;
  }
  *pa = aNew;
  (*pa)[*pn] = *pSrc;
  (*pa)[*pn].zName = zDup;
  (*pn)++;
  return SQLITE_OK;
}

static SQLITE_INLINE int doltliteVtabConstraintMatchesCollation(
  sqlite3_index_info *pInfo,
  int iConstraint,
  const char *zExpected
){
  const char *zColl = sqlite3_vtab_collation(pInfo, iConstraint);
  return zColl && zExpected && sqlite3_stricmp(zColl, zExpected)==0;
}

static SQLITE_INLINE int doltliteVtabConstraintIsBinary(
  sqlite3_index_info *pInfo,
  int iConstraint
){
  return doltliteVtabConstraintMatchesCollation(pInfo, iConstraint, "BINARY");
}

static SQLITE_INLINE int doltliteVtabArgUsable(
  sqlite3_index_info *pInfo,
  int iColumn
){
  int i, found = 0;
  for(i=0; i<pInfo->nConstraint; i++){
    const struct sqlite3_index_constraint *pC = &pInfo->aConstraint[i];
    if( pC->iColumn!=iColumn || pC->op!=SQLITE_INDEX_CONSTRAINT_EQ ) continue;
    if( pC->usable ) return 1;
    found = 1;
  }
  return !found;
}

static SQLITE_INLINE int doltliteBestIndexRefs(
  sqlite3_index_info *pInfo,
  int iFromCol,
  int iToCol,
  int iTableCol
){
  int i;
  int iFrom = -1;
  int iTo = -1;
  int iTbl = -1;
  int argvIdx = 1;

  if( !doltliteVtabArgUsable(pInfo, iFromCol)
   || !doltliteVtabArgUsable(pInfo, iToCol)
   || !doltliteVtabArgUsable(pInfo, iTableCol) ) return SQLITE_CONSTRAINT;

  for(i=0; i<pInfo->nConstraint; i++){
    if( !pInfo->aConstraint[i].usable ) continue;
    if( pInfo->aConstraint[i].op!=SQLITE_INDEX_CONSTRAINT_EQ ) continue;
    if( pInfo->aConstraint[i].iColumn==iFromCol ){
      iFrom = i;
    }else if( pInfo->aConstraint[i].iColumn==iToCol ){
      iTo = i;
    }else if( pInfo->aConstraint[i].iColumn==iTableCol ){
      iTbl = i;
    }
  }

  if( iFrom>=0 ){
    pInfo->aConstraintUsage[iFrom].argvIndex = argvIdx++;
    pInfo->aConstraintUsage[iFrom].omit = 1;
  }
  if( iTo>=0 ){
    pInfo->aConstraintUsage[iTo].argvIndex = argvIdx++;
    pInfo->aConstraintUsage[iTo].omit = 1;
  }
  if( iTbl>=0 ){
    pInfo->aConstraintUsage[iTbl].argvIndex = argvIdx++;
    pInfo->aConstraintUsage[iTbl].omit = 1;
  }

  pInfo->idxNum = (iFrom>=0 ? 1 : 0) | (iTo>=0 ? 2 : 0) | (iTbl>=0 ? 4 : 0);
  pInfo->estimatedCost = 1000.0;
  return SQLITE_OK;
}

static SQLITE_INLINE int doltliteBestIndexEq(
  sqlite3_index_info *pInfo,
  int iColumn
){
  int i;
  for(i=0; i<pInfo->nConstraint; i++){
    if( !pInfo->aConstraint[i].usable ) continue;
    if( pInfo->aConstraint[i].op!=SQLITE_INDEX_CONSTRAINT_EQ ) continue;
    if( pInfo->aConstraint[i].iColumn!=iColumn ) continue;
    if( !doltliteVtabConstraintIsBinary(pInfo, i) ) continue;
    pInfo->aConstraintUsage[i].argvIndex = 1;
    pInfo->aConstraintUsage[i].omit = 0;
    pInfo->idxNum = 1;
    pInfo->estimatedCost = 1.0;
    pInfo->estimatedRows = 1;
    return SQLITE_OK;
  }
  pInfo->idxNum = 0;
  return SQLITE_OK;
}

static SQLITE_INLINE int doltliteBestIndexIntPkRange(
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
){
  int iEq = -1, iGe = -1, iLe = -1, iGt = -1, iLt = -1;
  int i, nArg, idxNum = 0;

  pInfo->estimatedCost = fullCost;
  pInfo->estimatedRows = fullRows;

  if( iPkCol < 0 ){
    if( !pnArg ) pInfo->idxNum = 0;
    return SQLITE_OK;
  }

  nArg = (pnArg && *pnArg > 1) ? (*pnArg - 1) : 0;

  for(i=0; i<pInfo->nConstraint; i++){
    const struct sqlite3_index_constraint *pC = &pInfo->aConstraint[i];
    if( !pC->usable ) continue;
    if( pC->iColumn != iPkCol ) continue;
    switch( pC->op ){
      case SQLITE_INDEX_CONSTRAINT_EQ: if( iEq<0 ) iEq = i; break;
      case SQLITE_INDEX_CONSTRAINT_GE: if( iGe<0 ) iGe = i; break;
      case SQLITE_INDEX_CONSTRAINT_LE: if( iLe<0 ) iLe = i; break;
      case SQLITE_INDEX_CONSTRAINT_GT: if( iGt<0 ) iGt = i; break;
      case SQLITE_INDEX_CONSTRAINT_LT: if( iLt<0 ) iLt = i; break;
      default: break;
    }
  }

  if( iEq >= 0 ){
    pInfo->aConstraintUsage[iEq].argvIndex = ++nArg;
    /* Apply to rendered values: visited key shape may not match the
    ** declared rowid alias. Seek stays a pushdown fast path. */
    pInfo->aConstraintUsage[iEq].omit = 0;
    idxNum |= idxEq;
    pInfo->estimatedCost = eqCost;
    pInfo->estimatedRows = eqRows;
  }else{
    if( iGe >= 0 ){
      pInfo->aConstraintUsage[iGe].argvIndex = ++nArg;
      pInfo->aConstraintUsage[iGe].omit = 0;
      idxNum |= idxGe;
    }
    if( iGt >= 0 ){
      pInfo->aConstraintUsage[iGt].argvIndex = ++nArg;
      pInfo->aConstraintUsage[iGt].omit = 0;
      idxNum |= idxGt;
    }
    if( iLe >= 0 ){
      pInfo->aConstraintUsage[iLe].argvIndex = ++nArg;
      pInfo->aConstraintUsage[iLe].omit = 0;
      idxNum |= idxLe;
    }
    if( iLt >= 0 ){
      pInfo->aConstraintUsage[iLt].argvIndex = ++nArg;
      pInfo->aConstraintUsage[iLt].omit = 0;
      idxNum |= idxLt;
    }
    if( idxNum != 0 ){
      pInfo->estimatedCost = rangeCost;
      pInfo->estimatedRows = rangeRows;
    }
  }

  if( pnArg ){
    *pnArg = nArg + 1;
    pInfo->idxNum |= idxNum;
  }else{
    pInfo->idxNum = idxNum;
  }
  return SQLITE_OK;
}

static SQLITE_INLINE int doltliteExactInt64Arg(
  sqlite3_value *pArg,
  i64 *pValue
){
  if( sqlite3_value_type(pArg)==SQLITE_NULL ) return -1;
  if( sqlite3_value_numeric_type(pArg)!=SQLITE_INTEGER ) return 0;
  *pValue = sqlite3_value_int64(pArg);
  return 1;
}

static SQLITE_INLINE void doltlitePkRangeFromArgs(
  int idxNum,
  int idxEq,
  int idxGe,
  int idxLe,
  int idxGt,
  int idxLt,
  int argc,
  sqlite3_value **argv,
  DoltlitePkRange *pRange
){
  int iArg = 0;
  int eArg;
  i64 v;
  memset(pRange, 0, sizeof(*pRange));

  if( idxNum & idxEq ){
    if( iArg < argc ){
      eArg = doltliteExactInt64Arg(argv[iArg++], &v);
      if( eArg<0 ){
        pRange->isEmpty = 1;
        return;
      }
      if( eArg>0 ){
        pRange->pkLo = v;
        pRange->hasPkLo = 1;
      }
    }
  }else{
    if( idxNum & idxGe ){
      if( iArg < argc ){
        eArg = doltliteExactInt64Arg(argv[iArg++], &v);
        if( eArg<0 ){
          pRange->isEmpty = 1;
          return;
        }
        if( eArg>0 ){
          pRange->pkLo = v;
          pRange->hasPkLo = 1;
          pRange->pkLoStrict = 0;
        }
      }
    }
    if( idxNum & idxGt ){
      if( iArg < argc ){
        eArg = doltliteExactInt64Arg(argv[iArg++], &v);
        if( eArg<0 ){
          pRange->isEmpty = 1;
          return;
        }
        if( eArg>0 ){
          if( !pRange->hasPkLo || v >= pRange->pkLo ){
            pRange->pkLo = v;
            pRange->hasPkLo = 1;
            pRange->pkLoStrict = 1;
          }
        }
      }
    }
    if( idxNum & idxLe ){
      if( iArg < argc ){
        eArg = doltliteExactInt64Arg(argv[iArg++], &v);
        if( eArg<0 ){
          pRange->isEmpty = 1;
          return;
        }
        if( eArg>0 ){
          pRange->pkHi = v;
          pRange->hasPkHi = 1;
          pRange->pkHiStrict = 0;
        }
      }
    }
    if( idxNum & idxLt ){
      if( iArg < argc ){
        eArg = doltliteExactInt64Arg(argv[iArg++], &v);
        if( eArg<0 ){
          pRange->isEmpty = 1;
          return;
        }
        if( eArg>0 ){
          if( !pRange->hasPkHi || v <= pRange->pkHi ){
            pRange->pkHi = v;
            pRange->hasPkHi = 1;
            pRange->pkHiStrict = 1;
          }
        }
      }
    }
  }
}

static SQLITE_INLINE const char *doltliteDiffTypeNameFromPresence(
  int baseHas,
  int sideHas
){
  if( !sideHas ) return "removed";
  if( !baseHas ) return "added";
  return "modified";
}

/* Proleptic Gregorian arithmetic: the C library cannot convert the full
** range of commit dates on every platform. */
static SQLITE_INLINE void doltliteResultTimestamp(sqlite3_context *ctx, i64 timestamp){
  i64 days = timestamp/86400;
  i64 sec = timestamp - days*86400;
  i64 z, era, doe, yoe, doy, mp, y;
  int m, d;
  char buf[48];
  if( sec<0 ){ sec += 86400; days--; }
  z = days + 719468;
  era = (z>=0 ? z : z-146096)/146097;
  doe = z - era*146097;
  yoe = (doe - doe/1460 + doe/36524 - doe/146096)/365;
  doy = doe - (365*yoe + yoe/4 - yoe/100);
  mp = (5*doy + 2)/153;
  d = (int)(doy - (153*mp + 2)/5 + 1);
  m = (int)(mp<10 ? mp+3 : mp-9);
  y = yoe + era*400 + (m<=2);
  sqlite3_snprintf(sizeof(buf), buf, "%04lld-%02d-%02d %02d:%02d:%02d",
                   y, m, d, (int)(sec/3600), (int)(sec/60%60), (int)(sec%60));
  sqlite3_result_text(ctx, buf, -1, SQLITE_TRANSIENT);
}

static SQLITE_INLINE void doltliteRefResultError(
  sqlite3_context *ctx,
  int rc,
  const char *zNotFound,
  const char *zExists
){
  if( rc==SQLITE_NOTFOUND ){
    sqlite3_result_error(ctx, zNotFound, -1);
  }else if( rc==SQLITE_ERROR && zExists ){
    sqlite3_result_error(ctx, zExists, -1);
  }else{
    /* Order matters: result_error_code only supplies text when the result is
    ** still NULL, so it keeps the message and corrects the code a caller
    ** tests with sqlite3_errcode(). */
    sqlite3_result_error(ctx, sqlite3_errstr(rc), -1);
    sqlite3_result_error_code(ctx, rc);
  }
}

/* A failed lookup is "not found" only when the store answered; an I/O or
** memory failure must surface as itself. */
static SQLITE_INLINE int doltliteLookupRcIsStoreError(int rc){
  return rc!=SQLITE_OK && rc!=SQLITE_ERROR && rc!=SQLITE_NOTFOUND;
}

static SQLITE_INLINE void doltliteLookupResultError(
  sqlite3_context *ctx,
  int rc,
  const char *zNotFound
){
  if( doltliteLookupRcIsStoreError(rc) ){
    sqlite3_result_error(ctx, sqlite3_errstr(rc), -1);
    sqlite3_result_error_code(ctx, rc);
  }else{
    sqlite3_result_error(ctx, zNotFound, -1);
  }
}

static SQLITE_INLINE int doltliteVtabDisconnect(sqlite3_vtab *pVtab){
  sqlite3_free(pVtab);
  return SQLITE_OK;
}

static SQLITE_INLINE int doltliteVtabClose(sqlite3_vtab_cursor *pCur){
  sqlite3_free(pCur);
  return SQLITE_OK;
}

static SQLITE_INLINE int doltliteVtabBestIndexEmpty(
  sqlite3_vtab *pVtab,
  sqlite3_index_info *pInfo
){
  (void)pVtab;
  pInfo->estimatedCost = 10.0;
  pInfo->estimatedRows = 0;
  return SQLITE_OK;
}

static SQLITE_INLINE int doltliteVtabEmptyFilter(
  sqlite3_vtab_cursor *pCursor,
  int idxNum,
  const char *idxStr,
  int argc,
  sqlite3_value **argv
){
  (void)pCursor; (void)idxNum; (void)idxStr; (void)argc; (void)argv;
  return SQLITE_OK;
}

static SQLITE_INLINE int doltliteVtabEmptyNext(sqlite3_vtab_cursor *pCursor){
  (void)pCursor;
  return SQLITE_OK;
}

static SQLITE_INLINE int doltliteVtabEofAlways(sqlite3_vtab_cursor *pCursor){
  (void)pCursor;
  return 1;
}

static SQLITE_INLINE int doltliteVtabEmptyColumn(
  sqlite3_vtab_cursor *pCursor,
  sqlite3_context *ctx,
  int iCol
){
  (void)pCursor; (void)ctx; (void)iCol;
  return SQLITE_OK;
}

static SQLITE_INLINE int doltliteVtabZeroRowid(
  sqlite3_vtab_cursor *pCursor,
  sqlite3_int64 *pRowid
){
  (void)pCursor;
  *pRowid = 0;
  return SQLITE_OK;
}

static SQLITE_INLINE int doltliteVtabOpenCursor(
  sqlite3_vtab_cursor **ppCursor,
  int nByte
){
  sqlite3_vtab_cursor *pCur;
  pCur = sqlite3_malloc(nByte);
  if( !pCur ) return SQLITE_NOMEM;
  memset(pCur, 0, nByte);
  *ppCursor = pCur;
  return SQLITE_OK;
}

/* The placeholder table in a declared schema does not exist, so authorizing
** reads of it only gives a sandbox a way to fail the constructor. */
static SQLITE_INLINE int doltliteDeclareVtab(sqlite3 *db, const char *zSchema){
  DoltliteAuthShield shield;
  int nColumnLimit = db->aLimit[SQLITE_LIMIT_COLUMN];
  int rc;
  doltliteAuthShieldEnter(db, &shield);
  /* dolt_conflicts_<t> carries three copies of the table's columns and
  ** dolt_diff_<t> two, so a table at the column limit needs more. */
  db->aLimit[SQLITE_LIMIT_COLUMN] = 3*nColumnLimit + 16;
  rc = sqlite3_declare_vtab(db, zSchema);
  db->aLimit[SQLITE_LIMIT_COLUMN] = nColumnLimit;
  doltliteAuthShieldLeave(&shield);
  return rc;
}

static SQLITE_INLINE int doltliteVtabConnectSimple(
  sqlite3 *db,
  const char *zSchema,
  int nByte,
  sqlite3_vtab **ppVtab
){
  sqlite3_vtab *pVtab;
  int rc = doltliteDeclareVtab(db, zSchema);
  if( rc!=SQLITE_OK ) return rc;
  sqlite3_vtab_config(db, SQLITE_VTAB_INNOCUOUS);
  pVtab = sqlite3_malloc(nByte);
  if( !pVtab ) return SQLITE_NOMEM;
  memset(pVtab, 0, nByte);
  *ppVtab = pVtab;
  return SQLITE_OK;
}

typedef struct DoltliteSimpleVtab DoltliteSimpleVtab;
struct DoltliteSimpleVtab {
  sqlite3_vtab base;
  sqlite3 *db;
};

static SQLITE_INLINE int doltliteVtabConnectSchema(
  sqlite3 *db, void *pAux, int argc, const char *const *argv,
  sqlite3_vtab **ppVtab, char **pzErr
){
  DoltliteSimpleVtab *pVtab;
  int rc;
  (void)argc; (void)argv; (void)pzErr;
  rc = doltliteVtabConnectSimple(db, (const char*)pAux,
                                 sizeof(*pVtab), ppVtab);
  if( rc!=SQLITE_OK ) return rc;
  pVtab = (DoltliteSimpleVtab*)*ppVtab;
  pVtab->db = db;
  return SQLITE_OK;
}

/* Branch catalog: working-set catalog wins if recorded against this commit. */
int doltliteResolveBranchEffectiveCatalog(
  ChunkStore *cs,
  const char *zBranch,
  const ProllyHash *pBranchCommit,
  const ProllyHash *pCommittedCatHash,
  ProllyHash *pCatHash
);

static SQLITE_INLINE int doltliteVtabColumnNameUsed(
  char *const *azName,
  int nName,
  int iName,
  const char *zPrefix,
  const char *const *azReserved,
  int nReserved,
  const char *zCandidate
){
  int i;
  int nPrefix = (int)strlen(zPrefix);
  if( (int)strlen(zCandidate)>=nPrefix
   && sqlite3_strnicmp(zCandidate,zPrefix,nPrefix)==0 ){
    for(i=0; i<nName; i++){
      if( i!=iName
       && sqlite3_stricmp(zCandidate+nPrefix,azName[i])==0 ){
        return 1;
      }
    }
  }
  for(i=0; i<nReserved; i++){
    if( sqlite3_stricmp(zCandidate,azReserved[i])==0 ) return 1;
  }
  return 0;
}

/* The name doltliteAppendDisambiguatedColumnList gives column iName: the
** prefixed name, suffixed with _1, _2, ... while it collides with another
** column or a reserved name. NULL on OOM; the caller frees it. */
static SQLITE_INLINE char *doltliteDisambiguatedColumnName(
  char *const *azName,
  int nName,
  int iName,
  const char *zPrefix,
  const char *const *azReserved,
  int nReserved
){
  char *zBase;
  char *zColumn;
  int iSuffix = 1;
  if( !zPrefix ) zPrefix = "";
  zBase = sqlite3_mprintf("%s%s",zPrefix,azName[iName]);
  zColumn = zBase;
  if( !zBase ) return 0;
  while( doltliteVtabColumnNameUsed(azName,nName,iName,zPrefix,
                                    azReserved,nReserved,zColumn) ){
    if( zColumn!=zBase ) sqlite3_free(zColumn);
    zColumn = sqlite3_mprintf("%s_%d",zBase,iSuffix++);
    if( !zColumn ){
      sqlite3_free(zBase);
      return 0;
    }
  }
  if( zColumn!=zBase ) sqlite3_free(zBase);
  return zColumn;
}

static SQLITE_INLINE int doltliteAppendDisambiguatedColumnList(
  sqlite3_str *pStr,
  char *const *azName,
  int nName,
  const char *zPrefix,
  const char *zSep,
  const char *const *azReserved,
  int nReserved,
  int iIntegerPk,
  char *const *azDecl
){
  int i;
  if( !zSep ) zSep = ", ";
  for(i=0; i<nName; i++){
    char *zColumn = doltliteDisambiguatedColumnName(azName,nName,i,zPrefix,
                                                    azReserved,nReserved);
    if( !zColumn ) return SQLITE_NOMEM;
    if( i>0 ) sqlite3_str_appendall(pStr,zSep);
    sqlite3_str_appendf(pStr,"\"%w\"%s",zColumn,
                        azDecl ? azDecl[i]
                          : i==iIntegerPk ? " INTEGER" : "");
    sqlite3_free(zColumn);
    if( sqlite3_str_errcode(pStr)!=SQLITE_OK ) return sqlite3_str_errcode(pStr);
  }
  return SQLITE_OK;
}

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

typedef struct DlByteReader { const u8 *p; const u8 *end; int err; } DlByteReader;

static SQLITE_INLINE void dlReaderInit(DlByteReader *r, const u8 *data, int n){
  r->p = data; r->end = data + n; r->err = 0;
}
static SQLITE_INLINE u8 dlReadU8(DlByteReader *r){
  if( r->err || r->p+1 > r->end ){ r->err = 1; return 0; }
  return *r->p++;
}
static SQLITE_INLINE int dlReadU16(DlByteReader *r){
  if( r->err || r->p+2 > r->end ){ r->err = 1; return 0; }
  { int v = r->p[0] | (r->p[1]<<8); r->p += 2; return v; }
}
static SQLITE_INLINE int dlReadU32(DlByteReader *r){
  if( r->err || r->p+4 > r->end ){ r->err = 1; return 0; }
  { int v = r->p[0] | (r->p[1]<<8) | (r->p[2]<<16) | (r->p[3]<<24);
    r->p += 4; return v; }
}
static SQLITE_INLINE i64 dlReadI64(DlByteReader *r){
  if( r->err || r->p+8 > r->end ){ r->err = 1; return 0; }
  { i64 v = (i64)((u64)r->p[0] | ((u64)r->p[1]<<8) | ((u64)r->p[2]<<16)
                | ((u64)r->p[3]<<24) | ((u64)r->p[4]<<32) | ((u64)r->p[5]<<40)
                | ((u64)r->p[6]<<48) | ((u64)r->p[7]<<56));
    r->p += 8; return v; }
}
static SQLITE_INLINE int dlReadU32Blob(DlByteReader *r, u8 **pp, int *pn){
  int n = dlReadU32(r);
  *pp = 0; *pn = 0;
  if( r->err ) return SQLITE_CORRUPT;
  if( n<0 || (size_t)n > (size_t)(r->end - r->p) ){ r->err = 1; return SQLITE_CORRUPT; }
  if( n>0 ){
    *pp = sqlite3_malloc(n);
    if( !*pp ) return SQLITE_NOMEM;
    memcpy(*pp, r->p, n);
    *pn = n;
  }
  r->p += n;
  return SQLITE_OK;
}
static SQLITE_INLINE int dlSkipU32Blob(DlByteReader *r){
  int n = dlReadU32(r);
  if( r->err ) return SQLITE_CORRUPT;
  if( n<0 || (size_t)n > (size_t)(r->end - r->p) ){
    r->err = 1;
    return SQLITE_CORRUPT;
  }
  r->p += n;
  return SQLITE_OK;
}
static SQLITE_INLINE int dlReadU16Name(DlByteReader *r, char **pz){
  int n = dlReadU16(r);
  *pz = 0;
  if( r->err ) return SQLITE_CORRUPT;
  if( n<0 || (size_t)n > (size_t)(r->end - r->p) ){ r->err = 1; return SQLITE_CORRUPT; }
  *pz = sqlite3_malloc(n+1);
  if( !*pz ) return SQLITE_NOMEM;
  memcpy(*pz, r->p, n);
  (*pz)[n] = 0;
  r->p += n;
  return SQLITE_OK;
}
static SQLITE_INLINE int dlReadU32Str(DlByteReader *r, char **pz){
  int n = dlReadU32(r);
  *pz = 0;
  if( r->err ) return SQLITE_CORRUPT;
  if( n<0 || (size_t)n > (size_t)(r->end - r->p) ){ r->err = 1; return SQLITE_CORRUPT; }
  if( n>0 ){
    *pz = sqlite3_malloc(n+1);
    if( !*pz ) return SQLITE_NOMEM;
    memcpy(*pz, r->p, n);
    (*pz)[n] = 0;
    r->p += n;
  }
  return SQLITE_OK;
}

static SQLITE_INLINE int dlAddSize(sqlite3_int64 *pnTotal, sqlite3_int64 nAdd){
  if( nAdd<0 || nAdd>SQLITE_MAX_LENGTH
   || *pnTotal<0 || *pnTotal>SQLITE_MAX_LENGTH-nAdd
   || *pnTotal>INT_MAX-nAdd
  ){
    return SQLITE_TOOBIG;
  }
  *pnTotal += nAdd;
  return SQLITE_OK;
}

typedef struct DlByteWriter {
  u8 *p;
  u8 *end;
  int err;
} DlByteWriter;
static SQLITE_INLINE void dlWriterInit(DlByteWriter *w, u8 *p, int n){
  w->p = p;
  w->end = p + n;
  w->err = 0;
}
static SQLITE_INLINE int dlWriterReserve(DlByteWriter *w, int n){
  if( w->err || n<0 || (size_t)n>(size_t)(w->end-w->p) ){
    w->err = 1;
    return 0;
  }
  return 1;
}
static SQLITE_INLINE void dlWriteU8(DlByteWriter *w, u8 v){
  if( dlWriterReserve(w, 1) ) *w->p++ = v;
}
static SQLITE_INLINE void dlWriteU16(DlByteWriter *w, int v){
  if( dlWriterReserve(w, 2) ){
    w->p[0]=(u8)v; w->p[1]=(u8)(v>>8); w->p+=2;
  }
}
static SQLITE_INLINE void dlWriteU32(DlByteWriter *w, int v){
  if( dlWriterReserve(w, 4) ){
    w->p[0]=(u8)v; w->p[1]=(u8)(v>>8); w->p[2]=(u8)(v>>16); w->p[3]=(u8)(v>>24);
    w->p+=4;
  }
}
static SQLITE_INLINE void dlWriteI64(DlByteWriter *w, i64 v){
  u64 k = (u64)v; int i;
  if( dlWriterReserve(w, 8) ){
    for(i=0; i<8; i++) w->p[i] = (u8)(k >> (i*8));
    w->p += 8;
  }
}
static SQLITE_INLINE void dlWriteU32Blob(DlByteWriter *w, const u8 *p, int n){
  dlWriteU32(w, n);
  if( dlWriterReserve(w, n) ){
    if( n>0 ) memcpy(w->p, p, n);
    w->p += n;
  }
}
static SQLITE_INLINE void dlWriteU16Name(DlByteWriter *w, const char *z, int n){
  dlWriteU16(w, n);
  if( dlWriterReserve(w, n) ){
    if( n>0 ) memcpy(w->p, z, n);
    w->p += n;
  }
}
static SQLITE_INLINE void dlWriteBytes(DlByteWriter *w, const u8 *p, int n){
  if( dlWriterReserve(w, n) ){
    if( n>0 ) memcpy(w->p, p, n);
    w->p += n;
  }
}

static SQLITE_INLINE void dlWriteFramedHeader(DlByteWriter *w, u8 m0, u8 m1,
                                              u8 m2, u8 ver, int nTables){
  dlWriteU8(w, m0);
  dlWriteU8(w, m1);
  dlWriteU8(w, m2);
  dlWriteU8(w, ver);
  dlWriteU16(w, nTables);
}

static SQLITE_INLINE int dlReadFramedHeader(DlByteReader *r, u8 m0, u8 m1,
                                            u8 m2, u8 ver, int *pnTables){
  int a = dlReadU8(r), b = dlReadU8(r), c = dlReadU8(r), v = dlReadU8(r);
  int n = dlReadU16(r);
  if( r->err || a!=m0 || b!=m1 || c!=m2 || v!=ver ) return SQLITE_CORRUPT;
  *pnTables = n;
  return SQLITE_OK;
}

typedef int (*DlRowIO)(DlByteReader *r, void *pRow);
typedef void (*DlRowFree)(void *pRow);

static SQLITE_INLINE void dlFreeRowArray(
  void *aRows,
  int nRows,
  size_t szRow,
  DlRowFree xFree
){
  int k;
  if( aRows && xFree ){
    for(k=0; k<nRows; k++){
      xFree((char*)aRows + (size_t)k * szRow);
    }
  }
  sqlite3_free(aRows);
}

static SQLITE_INLINE int dlReadNamedRowTable(
  DlByteReader *r,
  char **pzName,
  int *pnRows,
  void **ppRows,
  size_t szRow,
  int bAllocEmpty,
  DlRowIO xRead,
  DlRowFree xFree
){
  int nr, j, rc;
  void *aRows = 0;

  *pzName = 0;
  *pnRows = 0;
  *ppRows = 0;
  rc = dlReadU16Name(r, pzName);
  if( rc!=SQLITE_OK ) return rc;
  nr = dlReadU32(r);
  if( r->err || nr<0 ){
    sqlite3_free(*pzName);
    *pzName = 0;
    return SQLITE_CORRUPT;
  }
  if( (sqlite3_uint64)nr > (sqlite3_uint64)(r->end - r->p) ){
    sqlite3_free(*pzName);
    *pzName = 0;
    return SQLITE_CORRUPT;
  }
  if( nr>0 || bAllocEmpty ){
    aRows = sqlite3_malloc64(nr ? (sqlite3_uint64)nr * szRow : 1);
    if( !aRows ){
      sqlite3_free(*pzName);
      *pzName = 0;
      return SQLITE_NOMEM;
    }
    memset(aRows, 0, nr ? (sqlite3_uint64)nr * szRow : 1);
  }
  for(j=0; j<nr; j++){
    rc = xRead(r, (char*)aRows + (size_t)j * szRow);
    if( rc!=SQLITE_OK ){
      dlFreeRowArray(aRows, j+1, szRow, xFree);
      sqlite3_free(*pzName);
      *pzName = 0;
      return rc;
    }
  }
  *pnRows = nr;
  *ppRows = aRows;
  return SQLITE_OK;
}

static SQLITE_INLINE int dlMatchOrSkipNamedTable(
  DlByteReader *r,
  const char *zWant,
  int *pFound,
  char **pzName,
  int *pnRows,
  void **ppRows,
  size_t szRow,
  int bAllocEmpty,
  DlRowIO xRead,
  DlRowIO xSkip,
  DlRowFree xFree
){
  char *zName = 0;
  int nr, j, rc;
  int isMatch;

  rc = dlReadU16Name(r, &zName);
  if( rc!=SQLITE_OK ) return rc;
  nr = dlReadU32(r);
  if( r->err || nr<0 ){
    sqlite3_free(zName);
    return SQLITE_CORRUPT;
  }
  if( (sqlite3_uint64)nr > (sqlite3_uint64)(r->end - r->p) ){
    sqlite3_free(zName);
    return SQLITE_CORRUPT;
  }
  isMatch = (*pFound==0 && zName && sqlite3_stricmp(zName, zWant)==0);
  if( isMatch ){
    void *aRows = 0;
    if( nr>0 || bAllocEmpty ){
      aRows = sqlite3_malloc64(nr ? (sqlite3_uint64)nr * szRow : 1);
      if( !aRows ){
        sqlite3_free(zName);
        return SQLITE_NOMEM;
      }
      memset(aRows, 0, nr ? (sqlite3_uint64)nr * szRow : 1);
    }
    for(j=0; j<nr; j++){
      rc = xRead(r, (char*)aRows + (size_t)j * szRow);
      if( rc!=SQLITE_OK ){
        dlFreeRowArray(aRows, j+1, szRow, xFree);
        sqlite3_free(zName);
        return rc;
      }
    }
    *pzName = zName;
    *pnRows = nr;
    *ppRows = aRows;
    *pFound = 1;
    return SQLITE_OK;
  }
  sqlite3_free(zName);
  for(j=0; j<nr; j++){
    rc = xSkip(r, 0);
    if( rc!=SQLITE_OK ) return rc;
  }
  return SQLITE_OK;
}

typedef struct DlFramedCodec DlFramedCodec;
struct DlFramedCodec {
  u8 m0, m1, m2, ver;
  size_t szRow;
  int bAllocEmpty;
  int bNameNocase;
  int iPutFaultSim;
  DlRowIO xRead;
  DlRowIO xSkip;
  DlRowFree xFree;
  int (*xMeasureRow)(const void *pRow, sqlite3_int64 *pSz);
  void (*xWriteRow)(DlByteWriter *w, const void *pRow);
  i64 (*xRowid)(const void *pRow);
};

#define DL_FRAMED_TABLE(type, nameF, nRowsF, aRowsF) \
  sizeof(type), offsetof(type, nameF), offsetof(type, nRowsF), offsetof(type, aRowsF)

int dlFramedSerialize(
  ChunkStore *cs,
  ProllyHash *pHash,
  const DlFramedCodec *pCodec,
  int nTables,
  size_t szTable,
  size_t offName,
  size_t offNRows,
  size_t offARows,
  const void *aTables
);
int dlFramedDeserialize(
  const u8 *data, int nData,
  const DlFramedCodec *pCodec,
  size_t szTable,
  size_t offName,
  size_t offNRows,
  size_t offARows,
  void **ppTables, int *pnTables,
  void (*xFreeTables)(void *aTables, int nTables)
);
typedef struct DlRowDeleteBatch DlRowDeleteBatch;
struct DlRowDeleteBatch {
  char *zTableName;
  i64 *aRowid;
  int nRowid;
  int nAlloc;
};
typedef struct DlRowDeletes DlRowDeletes;
struct DlRowDeletes {
  DlRowDeleteBatch *a;
  int n;
};
int dlFramedDropTable(
  const u8 *data, int nData,
  const DlFramedCodec *pCodec,
  const char *zTableName,
  u8 **ppOut, int *pnOut, int *pnOutTables, int *pFound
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

static SQLITE_INLINE int doltliteVtabSetErrmsgFromDb(
  sqlite3_vtab *pVtab,
  sqlite3 *db,
  int rc
){
  sqlite3_free(pVtab->zErrMsg);
  pVtab->zErrMsg = sqlite3_mprintf("%s", sqlite3_errmsg(db));
  return rc;
}

static SQLITE_INLINE int doltliteVtabExecBound(
  sqlite3_vtab *pVtab,
  sqlite3 *db,
  const char *zSql,
  sqlite3_value *pArg1,
  sqlite3_value *pArg2,
  sqlite3_value *pArg3
){
  sqlite3_stmt *pStmt = 0;
  int rc = sqlite3_prepare_v3(db, zSql, -1, SQLITE_PREPARE_NO_VTAB, &pStmt, 0);
  if( rc!=SQLITE_OK ) return doltliteVtabSetErrmsgFromDb(pVtab, db, rc);
  if( pArg1 ) sqlite3_bind_value(pStmt, 1, pArg1);
  if( pArg2 ) sqlite3_bind_value(pStmt, 2, pArg2);
  if( pArg3 ) sqlite3_bind_value(pStmt, 3, pArg3);
  sqlite3_step(pStmt);
  rc = sqlite3_finalize(pStmt);
  if( rc!=SQLITE_OK ) return doltliteVtabSetErrmsgFromDb(pVtab, db, rc);
  return SQLITE_OK;
}

static SQLITE_INLINE const char *doltliteVtabOnConflictClause(sqlite3 *db){
  switch( sqlite3_vtab_on_conflict(db) ){
    case SQLITE_REPLACE: return " OR REPLACE";
    case SQLITE_IGNORE: return " OR IGNORE";
    case SQLITE_FAIL: return " OR FAIL";
    case SQLITE_ROLLBACK: return " OR ROLLBACK";
    default: return "";
  }
}

static SQLITE_INLINE const char *doltliteVcUnavailableMessage(sqlite3 *db){
  if( doltliteIsStockSqliteDb(db) ){
    return "dolt version-control features are not available on stock SQLite databases";
  }
  return "no database open";
}

static SQLITE_INLINE int doltliteVtabRejectStockSqlite(
  sqlite3_vtab *pVtab,
  sqlite3 *db
){
  if( !doltliteIsStockSqliteDb(db) ) return SQLITE_OK;
  sqlite3_free(pVtab->zErrMsg);
  pVtab->zErrMsg = sqlite3_mprintf("%s", doltliteVcUnavailableMessage(db));
  return pVtab->zErrMsg ? SQLITE_ERROR : SQLITE_NOMEM;
}

static SQLITE_INLINE int doltliteLazyCreateTable(
  sqlite3_vtab *pBase,
  sqlite3 *db,
  const char *zName,
  const char *zCreate
){
  char *zErr = 0;
  int rc = doltliteVtabRejectStockSqlite(pBase, db);
  if( rc!=SQLITE_OK ) return rc;
  if( sqlite3FindTable(db, zName, "main") ) return SQLITE_OK;
  rc = sqlite3_exec(db, zCreate, 0, 0, &zErr);
  if( rc!=SQLITE_OK ){
    sqlite3_free(pBase->zErrMsg);
    pBase->zErrMsg = sqlite3_mprintf("%s", zErr ? zErr : sqlite3_errstr(rc));
    sqlite3_free(zErr);
  }
  return rc;
}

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
int doltliteCheckoutTables(
  sqlite3 *db, sqlite3_context *context, const char *zSourceRef,
  sqlite3_value **argv, int iFirstName, int nNames,
  char **pzMissing, int bSourceHead, int bDropIfAbsent
);
int doltliteSuspendForeignKeys(sqlite3 *db, int *pWasOn);
int doltliteResumeForeignKeys(sqlite3 *db, int wasOn, int rc);
int doltliteRefuseShadowTableArg(sqlite3_context*, sqlite3*, const char*);
int doltliteRefuseShadowTableArgs(sqlite3_context*, sqlite3*, sqlite3_value**,
                                  int, int);
int doltliteRefuseShadowTableArgsFromRef(sqlite3_context*, sqlite3*,
                                         const char*, sqlite3_value**,
                                         int, int);
int doltliteCheckoutRebuildTable(sqlite3 *db, const char *zName,
                                 int hasCurrent, const char *zSourceSql);
int doltliteCheckoutDot(
  sqlite3 *db, sqlite3_context *context, const char *zSourceRef,
  char **pzMissing
);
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
int doltliteDetectMergeNotNullViolations(sqlite3 *db, const ProllyHash *pAncCatHash,
                                       char **pzErrMsg, int *pnFound,
                                       const char **azTables, int nTables);
int doltliteDetectMergeStrictViolations(sqlite3 *db, const ProllyHash *pAncCatHash,
                                       char **pzErrMsg, int *pnFound,
                                       const char **azTables, int nTables);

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
int doltliteCheckoutDropSchemas(sqlite3 *db, sqlite3_context *context);
int doltliteCheckoutRestoreSchemas(sqlite3 *db, sqlite3_context *context,
                                   struct SchemaEntry *aSourceSchema,
                                   int nSourceSchema);
int doltliteCheckoutReconcileTableIndexes(
  sqlite3 *db,
  struct SchemaEntry *aSourceSchema,
  int nSourceSchema,
  const char *zTable
);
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
int doltliteSetBranchUpstream(sqlite3 *db, const char *zBranch,
                              const char *zRemote, const char *zRemoteBranch);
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
const char *doltliteGetSigningKey(sqlite3 *db);
int doltliteSetSigningKey(sqlite3 *db, const char *zKey);
void doltliteSetSignNext(sqlite3 *db, int bSign);
char *doltliteTakeSignError(sqlite3 *db);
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
void doltliteFreeNameList(char **az, int n);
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

static SQLITE_INLINE int doltliteGrowArrayImpl(
  void **ppArr, int *pnAlloc, int nNeeded, int elemSize, int seed
){
  i64 nNew;
  void *pNew;
  if( nNeeded <= *pnAlloc ) return SQLITE_OK;
  if( elemSize <= 0 || nNeeded < 0 || seed <= 0 ) return SQLITE_NOMEM;
  nNew = *pnAlloc>0 ? (i64)*pnAlloc * 2 : (i64)seed;
  while( nNew < (i64)nNeeded ){
    if( nNew > (i64)0x7fffffff/2 ){ nNew = (i64)0x7fffffff; break; }
    nNew *= 2;
  }
  if( nNew < (i64)nNeeded ) return SQLITE_NOMEM;
  if( nNew > (i64)0x7fffffff/(i64)elemSize ) return SQLITE_NOMEM;
  pNew = sqlite3_realloc(*ppArr, (int)(nNew * (i64)elemSize));
  if( !pNew ) return SQLITE_NOMEM;
  *ppArr = pNew;
  *pnAlloc = (int)nNew;
  return SQLITE_OK;
}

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

static SQLITE_INLINE int doltliteAppendUniqueName(
  char ***paz, int *pn, int *pnAlloc, const char *zName
){
  char *zCopy;
  if( !paz || !zName ) return SQLITE_OK;
  if( doltliteNameInListNoCase(*paz, *pn, zName) ) return SQLITE_OK;
  zCopy = sqlite3_mprintf("%s", zName);
  if( !zCopy ) return SQLITE_NOMEM;
  if( pnAlloc ){
    int rc = DOLTLITE_GROW_ARRAY(paz, pnAlloc, *pn + 1, 8);
    if( rc!=SQLITE_OK ){
      sqlite3_free(zCopy);
      return rc;
    }
  }else{
    char **aNew = sqlite3_realloc64(*paz, (sqlite3_uint64)(*pn + 1) * sizeof(char*));
    if( !aNew ){
      sqlite3_free(zCopy);
      return SQLITE_NOMEM;
    }
    *paz = aNew;
  }
  (*paz)[(*pn)++] = zCopy;
  return SQLITE_OK;
}

#endif
