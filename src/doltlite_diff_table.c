
#ifdef DOLTLITE_PROLLY

#include "doltlite_vtab_util.h"
#include "prolly_hashset.h"
#include "prolly_diff.h"
#include "doltlite_commit.h"
#include "doltlite_ancestor.h"
#include "doltlite_internal.h"

#include <assert.h>
#include <string.h>
#include <time.h>

static char *buildDiffSchema(const DoltliteColInfo *ci){
  static const char *const azReserved[] = {
    "to_commit", "to_commit_date", "from_commit", "from_commit_date",
    "diff_type", "from_ref", "to_ref"
  };
  sqlite3_str *pStr = sqlite3_str_new(0);
  char *z;
  if( !pStr ) return 0;

  sqlite3_str_appendall(pStr, "CREATE TABLE x(");
  if( doltliteAppendDisambiguatedColumnList(
          pStr,ci->azName,ci->nCol,"to_",", ",
          azReserved,ArraySize(azReserved),-1,ci->azDecl)!=SQLITE_OK ){
    sqlite3_free(sqlite3_str_finish(pStr));
    return 0;
  }
  sqlite3_str_appendall(pStr, ", to_commit TEXT, to_commit_date TEXT");
  if( ci->nCol>0 ){
    sqlite3_str_appendall(pStr, ", ");
    if( doltliteAppendDisambiguatedColumnList(
            pStr,ci->azName,ci->nCol,"from_",", ",
            azReserved,ArraySize(azReserved),-1,ci->azDecl)!=SQLITE_OK ){
      sqlite3_free(sqlite3_str_finish(pStr));
      return 0;
    }
  }
  sqlite3_str_appendall(pStr, ", from_commit TEXT, from_commit_date TEXT"
                              ", diff_type TEXT"
                              ", from_ref TEXT HIDDEN"
                              ", to_ref TEXT HIDDEN)");
  z = sqlite3_str_finish(pStr);
  return z;
}

typedef struct AuditRow AuditRow;
struct AuditRow {
  u8 diffType;
  i64 intKey;
  u8 keyIsIntKey;
  const u8 *pKey; int nKey;
  const u8 *pOldVal; int nOldVal;
  const u8 *pNewVal; int nNewVal;
  /* Owned records rebuilt from a clustered key, one per side's PK definition. */
  u8 *pKeyRec; int nKeyRec;
  u8 *pOldKeyRec; int nOldKeyRec;
  char zFromCommit[PROLLY_HASH_SIZE*2+1];
  char zToCommit[PROLLY_HASH_SIZE*2+1];
  i64 fromDate;
  i64 toDate;
};

typedef struct DiffTblVtab DiffTblVtab;
struct DiffTblVtab {
  sqlite3_vtab base;
  sqlite3 *db;
  char *zTableName;
  DoltliteColInfo cols;
};

typedef struct DiffPair DiffPair;
struct DiffPair {

  char       zFromCommit[PROLLY_HASH_SIZE*2+1];
  ProllyHash fromTblRoot;
  ProllyHash fromCatHash;
  ProllyHash fromSchemaHash;
  u8         fromFlags;
  i64        fromDate;

  char       zToCommit[PROLLY_HASH_SIZE*2+1];
  ProllyHash toTblRoot;
  ProllyHash toCatHash;
  ProllyHash toSchemaHash;
  u8         toFlags;
  i64        toDate;
};

typedef struct CmTblInfo CmTblInfo;
struct CmTblInfo {
  ProllyHash key;
  ProllyHash tblRoot;
  ProllyHash catHash;
  ProllyHash schemaHash;
  u8         flags;
  i64        date;
  char       zHexName[PROLLY_HASH_SIZE*2+1];
};

typedef struct DiffTblCursor DiffTblCursor;
struct DiffTblCursor {
  sqlite3_vtab_cursor base;

  DiffPair *aPairs;
  int nPairs;
  int nPairsAlloc;
  char *zSliceFromTable;
  char *zSliceToTable;
  int iPair;
  int pairsDone;
  int isHistory;
  i64 sliceTime;

  int walkActive;
  CmTblInfo *aWalkStack;
  int nWalkStack;
  int nWalkStackAlloc;
  ProllyHashSet walkSeen;
  int walkSeenInit;
  CmTblInfo walkCurr;
  int walkCurrInited;
  char zFromFilter[PROLLY_HASH_SIZE*2+1];
  char zToFilter[PROLLY_HASH_SIZE*2+1];

  ProllyDiffIter diffIter;
  int diffIterOpen;

  /* Invalid side renders with the vtab's declared layout. */
  DoltliteSideCols fromSide;
  DoltliteSideCols toSide;
  DoltliteDiffLayout layout;
  int    needFilter;
  int    pkEq;
  i64    pkKey;

  AuditRow row;
  int hasRow;
  int sourceError;
  int tableMissing;
};

static int dtMapChunkSourceError(
  DiffTblCursor *pCur,
  sqlite3 *db,
  int sourceRc,
  int mappedRc
){
  int rc = doltliteVtabMapChunkSourceError(
      pCur->base.pVtab, db, sourceRc, mappedRc);
  if( rc!=mappedRc ) pCur->sourceError = 1;
  return rc;
}

static int dtLoadTableRootOrEmpty(
  DiffTblCursor *pCur,
  sqlite3 *db,
  const ProllyHash *pCatHash,
  const char *zTableName,
  ProllyHash *pRoot,
  u8 *pFlags,
  ProllyHash *pSchemaHash
){
  int rc = doltliteLoadTableRootByName(
      db, pCatHash, zTableName, pRoot, pFlags, pSchemaHash);
  if( rc==SQLITE_NOTFOUND ){
    rc = dtMapChunkSourceError(pCur, db, rc, SQLITE_OK);
  }
  return rc;
}

#define DT_IDX_TO_COMMIT_EQ   0x01
#define DT_IDX_SLICE          0x02
#define DT_IDX_RANGE_SPEC     0x04
#define DT_IDX_FROM_COMMIT_EQ 0x10
#define DT_IDX_PK_EQ          0x20

static int dtRefError(DiffTblVtab *pVtab, const char *zRef, int rc){
  const char *zKind;
  if( rc!=SQLITE_NOTFOUND && rc!=SQLITE_ERROR ) return rc;
  zKind = rc==SQLITE_NOTFOUND ? "ref not found" : "invalid ref";
  sqlite3_free(pVtab->base.zErrMsg);
  pVtab->base.zErrMsg = sqlite3_mprintf(
      "dolt_diff_%s: %s: %s", pVtab->zTableName, zKind, zRef ? zRef : "");
  return pVtab->base.zErrMsg ? SQLITE_ERROR : SQLITE_NOMEM;
}

static int dtArgText(
  DiffTblVtab *pVtab,
  sqlite3_value *pValue,
  const char **pzValue
){
  if( sqlite3_value_type(pValue)==SQLITE_NULL ){
    sqlite3_free(pVtab->base.zErrMsg);
    pVtab->base.zErrMsg = sqlite3_mprintf(
        "dolt_diff_%s: invalid argument: NULL", pVtab->zTableName);
    return pVtab->base.zErrMsg ? SQLITE_ERROR : SQLITE_NOMEM;
  }
  if( doltliteValueHasNul(pValue) ){
    sqlite3_free(pVtab->base.zErrMsg);
    pVtab->base.zErrMsg = sqlite3_mprintf(
        "dolt_diff_%s: invalid argument: contains a NUL byte",
        pVtab->zTableName);
    return pVtab->base.zErrMsg ? SQLITE_ERROR : SQLITE_NOMEM;
  }
  *pzValue = (const char*)sqlite3_value_text(pValue);
  return *pzValue ? SQLITE_OK : SQLITE_NOMEM;
}

static void clearAuditRow(AuditRow *r){
  sqlite3_free(r->pKeyRec);
  sqlite3_free(r->pOldKeyRec);
  memset(r, 0, sizeof(*r));
}

static void closeDiffIter(DiffTblCursor *pCur){
  if( pCur->diffIterOpen ){
    prollyDiffIterClose(&pCur->diffIter);
    pCur->diffIterOpen = 0;
  }
}

static void setChildInfo(
  CmTblInfo *pInfo, const ProllyHash *pParent,
  const ProllyHash *pTblRoot, const ProllyHash *pCatHash,
  const ProllyHash *pSchemaHash, u8 flags, const char *zName, i64 date
){
  pInfo->key = *pParent;
  pInfo->tblRoot = *pTblRoot;
  pInfo->catHash = *pCatHash;
  pInfo->schemaHash = *pSchemaHash;
  pInfo->flags = flags;
  pInfo->date = date;
  memcpy(pInfo->zHexName, zName, PROLLY_HASH_SIZE*2+1);
}

static int pairsAppend(DiffTblCursor *pCur,
                       const char *zFromHex,
                       const ProllyHash *pFromTblRoot,
                       const ProllyHash *pFromCatHash,
                       const ProllyHash *pFromSchemaHash,
                       u8 fromFlags, i64 fromDate,
                       const char *zToHex,
                       const ProllyHash *pToTblRoot,
                       const ProllyHash *pToCatHash,
                       const ProllyHash *pToSchemaHash,
                       u8 toFlags, i64 toDate){
  DiffPair *aNew, *r;
  int nNew;
  if( (pCur->zFromFilter[0] && strcmp(pCur->zFromFilter,zFromHex)!=0)
   || (pCur->zToFilter[0] && strcmp(pCur->zToFilter,zToHex)!=0) ){
    return SQLITE_OK;
  }
  if( pCur->nPairs>=pCur->nPairsAlloc ){
    nNew = pCur->nPairsAlloc ? pCur->nPairsAlloc*2 : 16;
    aNew = sqlite3_realloc(pCur->aPairs,
                           nNew*(int)sizeof(DiffPair));
    if( !aNew ) return SQLITE_NOMEM;
    pCur->aPairs = aNew;
    pCur->nPairsAlloc = nNew;
  }
  r = &pCur->aPairs[pCur->nPairs++];
  memset(r, 0, sizeof(*r));
  memcpy(r->zFromCommit, zFromHex, PROLLY_HASH_SIZE*2+1);
  r->fromTblRoot    = *pFromTblRoot;
  r->fromCatHash    = *pFromCatHash;
  r->fromSchemaHash = *pFromSchemaHash;
  r->fromFlags      = fromFlags;
  r->fromDate       = fromDate;
  memcpy(r->zToCommit, zToHex, PROLLY_HASH_SIZE*2+1);
  r->toTblRoot      = *pToTblRoot;
  r->toCatHash      = *pToCatHash;
  r->toSchemaHash   = *pToSchemaHash;
  r->toFlags        = toFlags;
  r->toDate         = toDate;
  return SQLITE_OK;
}

static int seedWorkingChildInfo(
  DiffTblCursor *pCur,
  sqlite3 *db,
  const ProllyHash *pHeadHash,
  const char *zTableName,
  CmTblInfo *pInfo
){
  ProllyHash workingCat;
  ProllyHash workingTblRoot;
  ProllyHash workingSchemaHash;
  u8 workingFlags;
  char zWorking[PROLLY_HASH_SIZE*2+1];
  int rc;

  memset(&workingCat, 0, sizeof(workingCat));
  memset(&workingTblRoot, 0, sizeof(workingTblRoot));
  memset(&workingSchemaHash, 0, sizeof(workingSchemaHash));
  memset(zWorking, 0, sizeof(zWorking));
  memcpy(zWorking, "WORKING", 7);

  /* Flushing serializes and hashes every table's schema, a cost a diff of
  ** one table should not pay. Outside a write transaction the live roots
  ** and schema hashes are already current; the catalog itself is needed only
  ** to decode a working schema that differs from HEAD's. */
  if( sqlite3_txn_state(db, "main")!=SQLITE_TXN_WRITE ){
    DoltliteCommit head;
    ProllyHash headTblRoot, headSchemaHash;
    u8 headFlags = 0;
    rc = doltliteGetWorkingTableState(db, zTableName, &workingTblRoot,
                                      &workingFlags, &workingSchemaHash);
    if( rc==SQLITE_NOTFOUND ) rc = SQLITE_OK;
    if( rc!=SQLITE_OK ) return rc;
    memset(&head, 0, sizeof(head));
    rc = doltliteLoadCommit(db, pHeadHash, &head);
    if( rc==SQLITE_OK ){
      rc = dtLoadTableRootOrEmpty(pCur, db, &head.catalogHash, zTableName,
                                  &headTblRoot, &headFlags, &headSchemaHash);
    }
    doltliteCommitClear(&head);
    if( rc!=SQLITE_OK ) return rc;
    if( prollyHashCompare(&headSchemaHash, &workingSchemaHash)==0 ){
      setChildInfo(pInfo, pHeadHash, &workingTblRoot, &workingCat,
                    &workingSchemaHash, workingFlags, zWorking, 0);
      return SQLITE_OK;
    }
  }

  rc = doltliteFlushCatalogToHash(db, &workingCat);
  if( rc!=SQLITE_OK ) return rc;
  rc = dtLoadTableRootOrEmpty(pCur, db, &workingCat, zTableName,
                              &workingTblRoot, &workingFlags,
                              &workingSchemaHash);
  if( rc!=SQLITE_OK ) return rc;
  setChildInfo(pInfo, pHeadHash, &workingTblRoot, &workingCat,
                &workingSchemaHash, workingFlags, zWorking, 0);
  return SQLITE_OK;
}

static int appendCurrentDiffPair(
  DiffTblCursor *pCur,
  const ProllyHash *pCurr,
  const DoltliteCommit *pCommit,
  const ProllyHash *pCurTblRoot,
  const ProllyHash *pCurSchemaHash,
  u8 curFlags,
  const CmTblInfo *pInfo
){
  int rootsDiffer;
  int schemasDiffer;
  u8 fromFlags;

  rootsDiffer = prollyHashCompare(&pInfo->tblRoot, pCurTblRoot)!=0;
  schemasDiffer = prollyHashCompare(&pInfo->schemaHash, pCurSchemaHash)!=0;
  if( !rootsDiffer && !schemasDiffer ) return SQLITE_OK;

  fromFlags = curFlags;
  if( fromFlags==0 ) fromFlags = pInfo->flags;
  {
    char zFromHex[PROLLY_HASH_SIZE*2+1];
    doltliteHashToHex(pCurr, zFromHex);
    return pairsAppend(pCur, zFromHex, pCurTblRoot, &pCommit->catalogHash,
                       pCurSchemaHash, fromFlags, pCommit->timestamp,
                       pInfo->zHexName, &pInfo->tblRoot, &pInfo->catHash,
                       &pInfo->schemaHash, pInfo->flags, pInfo->date);
  }
}

static int registerCommitParents(
  DiffTblCursor *pCur,
  const DoltliteCommit *pCommit,
  const ProllyHash *pCurTblRoot,
  const ProllyHash *pCurSchemaHash,
  u8 curFlags,
  const char *zCurHex
){
  int i;
  int nParent = doltliteCommitParentCount(pCommit);
  int nNeeded = pCur->nWalkStack + nParent;
  if( nNeeded>pCur->nWalkStackAlloc ){
    int nNew = pCur->nWalkStackAlloc ? pCur->nWalkStackAlloc*2 : 16;
    CmTblInfo *aNew;
    if( nNew<nNeeded ) nNew = nNeeded;
    aNew = sqlite3_realloc64(pCur->aWalkStack,
                            (sqlite3_uint64)nNew*sizeof(CmTblInfo));
    if( !aNew ) return SQLITE_NOMEM;
    pCur->aWalkStack = aNew;
    pCur->nWalkStackAlloc = nNew;
  }
  for(i=0; i<nParent; i++){
    const ProllyHash *pParent = doltliteCommitParentHash(pCommit, i);
    if( !pParent ) continue;
    setChildInfo(&pCur->aWalkStack[pCur->nWalkStack++], pParent,
                  pCurTblRoot, &pCommit->catalogHash, pCurSchemaHash,
                  curFlags, zCurHex, pCommit->timestamp);
  }
  return SQLITE_OK;
}

static void clearHistoryWalk(DiffTblCursor *pCur){
  sqlite3_free(pCur->aWalkStack);
  pCur->aWalkStack = 0;
  pCur->nWalkStack = 0;
  pCur->nWalkStackAlloc = 0;
  if( pCur->walkSeenInit ){
    prollyHashSetFree(&pCur->walkSeen);
    pCur->walkSeenInit = 0;
  }
  pCur->walkActive = 0;
  pCur->walkCurrInited = 0;
}

static int startHistoryWalk(DiffTblCursor *pCur, sqlite3 *db,
                            const char *zTableName){
  ChunkStore *cs = doltliteGetChunkStore(db);
  ProllyHash headHash;
  int rc = SQLITE_OK;

  clearHistoryWalk(pCur);
  if( !cs ) return SQLITE_OK;

  doltliteGetSessionHead(db, &headHash);
  if( prollyHashIsEmpty(&headHash) ) return SQLITE_OK;
  rc = seedWorkingChildInfo(pCur, db, &headHash, zTableName, &pCur->walkCurr);
  if( rc!=SQLITE_OK ){
    clearHistoryWalk(pCur);
    return rc;
  }

  rc = prollyHashSetInit(&pCur->walkSeen, 64);
  if( rc!=SQLITE_OK ){
    clearHistoryWalk(pCur);
    return rc;
  }
  pCur->walkSeenInit = 1;

  pCur->walkCurrInited = 1;
  pCur->walkActive = 1;
  return SQLITE_OK;
}

static int walkNextDiffPair(DiffTblCursor *pCur, sqlite3 *db,
                            const char *zTableName){
  int rc = SQLITE_OK;

  while( pCur->walkCurrInited ){
    DoltliteCommit commit;
    ProllyHash curTblRoot;
    ProllyHash curSchemaHash;
    u8 curFlags = 0;
    char curHex[PROLLY_HASH_SIZE*2+1];
    int nBefore = pCur->nPairs;
    int filterHit = 0;

    memset(&commit, 0, sizeof(commit));
    memset(&curTblRoot, 0, sizeof(curTblRoot));
    memset(&curSchemaHash, 0, sizeof(curSchemaHash));

    rc = doltliteLoadCommit(db, &pCur->walkCurr.key, &commit);
    if( rc!=SQLITE_OK ) break;

    rc = dtLoadTableRootOrEmpty(pCur, db, &commit.catalogHash,
                                zTableName, &curTblRoot,
                                &curFlags, &curSchemaHash);
    if( rc!=SQLITE_OK ){
      doltliteCommitClear(&commit);
      break;
    }

    doltliteHashToHex(&pCur->walkCurr.key, curHex);
    filterHit = pCur->zFromFilter[0]
             && strcmp(curHex, pCur->zFromFilter)==0;
    if( !pCur->zFromFilter[0] || filterHit ){
      rc = appendCurrentDiffPair(pCur, &pCur->walkCurr.key, &commit, &curTblRoot,
                                 &curSchemaHash, curFlags, &pCur->walkCurr);
    }
    if( rc==SQLITE_OK
     && !prollyHashSetContains(&pCur->walkSeen, &pCur->walkCurr.key) ){
      rc = prollyHashSetAdd(&pCur->walkSeen, &pCur->walkCurr.key);
      if( rc==SQLITE_OK && !filterHit
       && (!prollyHashIsEmpty(&curSchemaHash)
           || prollyHashIsEmpty(&pCur->walkCurr.schemaHash)) ){
        rc = registerCommitParents(pCur, &commit, &curTblRoot,
                                    &curSchemaHash, curFlags, curHex);
      }
    }
    doltliteCommitClear(&commit);
    if( rc!=SQLITE_OK ) break;

    if( pCur->nWalkStack==0
     || strcmp(pCur->zToFilter,"WORKING")==0 ){
      pCur->walkCurrInited = 0;
    }else{
      pCur->walkCurr = pCur->aWalkStack[pCur->nWalkStack-1];
      pCur->nWalkStack--;
    }
    if( pCur->nPairs > nBefore ) return SQLITE_OK;
  }

  pCur->walkCurrInited = 0;
  return rc;
}

typedef struct DtSliceEnd DtSliceEnd;
struct DtSliceEnd {
  ProllyHash catHash;
  ProllyHash tblRoot;
  ProllyHash schemaHash;
  u8 flags;
  i64 date;
  char zLabel[PROLLY_HASH_SIZE*2+1];
};

static int dtResolveSliceEnd(
  DiffTblCursor *pCur, sqlite3 *db, const char *zRef,
  const char *zTableName, DtSliceEnd *pEnd,
  int *pbRefError
){
  int rc;
  *pbRefError = 0;
  memset(pEnd, 0, sizeof(*pEnd));

  rc = doltliteResolveCatalogHashForRef(db, zRef, &pEnd->catHash);
  if( rc!=SQLITE_OK ){
    *pbRefError = 1;
    return rc;
  }

  if( doltliteRefIsWorking(zRef) || doltliteRefIsStaged(zRef) ){
    if( !pCur->sliceTime ){
      rc = sqlite3OsCurrentTimeInt64(db->pVfs, &pCur->sliceTime);
      if( rc!=SQLITE_OK ) return rc;
    }
    pEnd->date = pCur->sliceTime/1000 - 10000*(i64)21086676;
  }

  if( doltliteRefIsWorking(zRef) ){
    rc = doltliteGetWorkingTableState(db, zTableName, &pEnd->tblRoot,
                                      &pEnd->flags, &pEnd->schemaHash);
    if( rc==SQLITE_NOTFOUND ){
      rc = dtMapChunkSourceError(pCur, db, rc, SQLITE_OK);
    }
    if( rc!=SQLITE_OK ) return rc;
    memcpy(pEnd->zLabel, "WORKING", 8);
    return SQLITE_OK;
  }

  rc = dtLoadTableRootOrEmpty(pCur, db, &pEnd->catHash, zTableName,
                              &pEnd->tblRoot, &pEnd->flags,
                              &pEnd->schemaHash);
  if( rc!=SQLITE_OK ) return rc;

  if( doltliteRefIsStaged(zRef) ){
    memcpy(pEnd->zLabel, "STAGED", 7);
    return SQLITE_OK;
  }

  {
    ProllyHash commitHash;
    DoltliteCommit commit;
    memset(&commit, 0, sizeof(commit));
    rc = doltliteResolveRef(db, zRef, &commitHash);
    if( rc!=SQLITE_OK ){
      *pbRefError = 1;
      return rc;
    }
    rc = doltliteLoadCommit(db, &commitHash, &commit);
    if( rc!=SQLITE_OK ) return rc;
    pEnd->date = commit.timestamp;
    doltliteCommitClear(&commit);
    doltliteHashToHex(&commitHash, pEnd->zLabel);
  }
  return SQLITE_OK;
}

/* The table under its other name at the end of the range where this name
** is missing, paired as dolt_diff_stat pairs it: by content, mutually. */
static int dtSliceRenameMate(
  sqlite3 *db,
  const ProllyHash *pFromCat,
  const ProllyHash *pToCat,
  const char *zName,
  int bNameIsTo,
  char **pzMate
){
  struct TableEntry *aFrom = 0, *aTo = 0;
  struct TableEntry *pKnown = 0, *pMate = 0, *pBack = 0;
  int nFrom = 0, nTo = 0;
  int i;
  int rc;
  *pzMate = 0;
  rc = doltliteLoadCatalog(db, pFromCat, &aFrom, &nFrom, 0);
  if( rc==SQLITE_OK ) rc = doltliteLoadCatalog(db, pToCat, &aTo, &nTo, 0);
  if( rc!=SQLITE_OK ) goto mate_done;
  for(i=0; i<(bNameIsTo ? nTo : nFrom); i++){
    struct TableEntry *pE = bNameIsTo ? &aTo[i] : &aFrom[i];
    if( pE->zName && sqlite3_stricmp(pE->zName, zName)==0 ){
      pKnown = pE;
      break;
    }
  }
  if( !pKnown ) goto mate_done;
  rc = doltliteCatalogRenameMate(db, aFrom, nFrom, aFrom, nFrom, aTo, nTo,
                                 pKnown, !bNameIsTo, &pMate);
  if( rc!=SQLITE_OK || !pMate ) goto mate_done;
  rc = doltliteCatalogRenameMate(db, aFrom, nFrom, aFrom, nFrom, aTo, nTo,
                                 pMate, bNameIsTo, &pBack);
  if( rc==SQLITE_OK && pBack==pKnown && pMate->zName ){
    *pzMate = sqlite3_mprintf("%s", pMate->zName);
    if( !*pzMate ) rc = SQLITE_NOMEM;
  }
mate_done:
  doltliteFreeCatalog(aFrom, nFrom);
  doltliteFreeCatalog(aTo, nTo);
  return rc;
}

static int buildSliceDiffPair(
  DiffTblCursor *pCur,
  sqlite3 *db,
  const char *zTableName,
  const char *zFromRef,
  const char *zToRef,
  const char **pzBadRef
){
  DtSliceEnd from, to;
  int bRefError = 0;
  int rc;

  *pzBadRef = 0;
  if( !zFromRef || !zToRef ) return SQLITE_OK;

  rc = dtResolveSliceEnd(
      pCur, db, zFromRef, zTableName, &from, &bRefError);
  if( bRefError ) *pzBadRef = zFromRef;
  if( rc!=SQLITE_OK ) return rc;
  rc = dtResolveSliceEnd(
      pCur, db, zToRef, zTableName, &to, &bRefError);
  if( bRefError ) *pzBadRef = zToRef;
  if( rc!=SQLITE_OK ) return rc;

  if( prollyHashIsEmpty(&from.schemaHash)!=prollyHashIsEmpty(&to.schemaHash) ){
    int bMissingFrom = prollyHashIsEmpty(&from.schemaHash);
    char *zMate = 0;
    rc = dtSliceRenameMate(db, &from.catHash, &to.catHash, zTableName,
                           bMissingFrom, &zMate);
    if( rc!=SQLITE_OK ) return rc;
    if( zMate ){
      rc = dtResolveSliceEnd(pCur, db, bMissingFrom ? zFromRef : zToRef,
                             zMate, bMissingFrom ? &from : &to, &bRefError);
      if( rc!=SQLITE_OK ){
        sqlite3_free(zMate);
        return rc;
      }
      if( bMissingFrom ){
        sqlite3_free(pCur->zSliceFromTable);
        pCur->zSliceFromTable = zMate;
      }else{
        sqlite3_free(pCur->zSliceToTable);
        pCur->zSliceToTable = zMate;
      }
    }
  }

  if( prollyHashIsEmpty(&from.schemaHash) && prollyHashIsEmpty(&to.schemaHash) ){
    pCur->tableMissing = 1;
    return SQLITE_OK;
  }
  if( prollyHashCompare(&from.tblRoot, &to.tblRoot)==0
   && prollyHashCompare(&from.schemaHash, &to.schemaHash)==0 ){
    return SQLITE_OK;
  }

  if( !from.flags ) from.flags = to.flags;
  if( !to.flags ) to.flags = from.flags;
  return pairsAppend(pCur, from.zLabel, &from.tblRoot, &from.catHash,
                     &from.schemaHash, from.flags, from.date,
                     to.zLabel, &to.tblRoot, &to.catHash, &to.schemaHash,
                     to.flags, to.date);
}

static int buildRangeSpecDiffPair(
  DiffTblCursor *pCur,
  sqlite3 *db,
  const char *zTableName,
  const char *zSpec
){
  char *zLeft = 0;
  char *zRight = 0;
  const char *zBadRef = 0;
  int rangeType = DOLTLITE_RANGE_NONE;
  int rc;

  rc = doltliteSplitRevisionRange(zSpec, &zLeft, &zRight, &rangeType);
  if( rc==SQLITE_NOTFOUND ) return SQLITE_MISMATCH;
  if( rc!=SQLITE_OK ) return rc;
  if( rangeType==DOLTLITE_RANGE_THREE_DOT ){
    ProllyHash leftHash, rightHash, ancestor;
    char zAncestor[PROLLY_HASH_SIZE*2+1];
    rc = doltliteResolveRef(db, zLeft, &leftHash);
    if( rc==SQLITE_OK ) rc = doltliteResolveRef(db, zRight, &rightHash);
    if( rc==SQLITE_OK ){
      rc = doltliteFindAncestor(db, &leftHash, &rightHash, &ancestor);
    }
    if( rc==SQLITE_OK ){
      doltliteHashToHex(&ancestor, zAncestor);
      rc = buildSliceDiffPair(
          pCur, db, zTableName, zAncestor, zRight, &zBadRef);
    }
  }else{
    rc = buildSliceDiffPair(
        pCur, db, zTableName, zLeft, zRight, &zBadRef);
  }
  sqlite3_free(zLeft);
  sqlite3_free(zRight);
  return rc;
}

static void freePairCols(DiffTblCursor *pCur){
  doltliteDiffLayoutClear(&pCur->layout);
  doltliteSideColsClear(&pCur->fromSide);
  doltliteSideColsClear(&pCur->toSide);
  pCur->needFilter = 0;
}

static int changeIsSchemaOnly(
  const u8 *pFromRec, int nFromRec,
  const u8 *pToRec,   int nToRec,
  const DoltliteColInfo *pFromCi,
  const DoltliteColInfo *pToCi
){
  DoltliteRecordInfo fromRi = {0}, toRi = {0};
  int i;

  if( !pFromRec || nFromRec<=0 || !pToRec || nToRec<=0 ) return 0;
  if( !pFromCi || !pToCi ) return 0;
  doltliteParseRecord(pFromRec, nFromRec, &fromRi);
  doltliteParseRecord(pToRec,   nToRec,   &toRi);

  for(i=0; i<pToCi->nCol; i++){
    int fromIdx;
    int toRec = pToCi->aColToRec ? pToCi->aColToRec[i] : i;
    int fromRec;
    for(fromIdx=0; fromIdx<pFromCi->nCol; fromIdx++){
      if( strcmp(pFromCi->azName[fromIdx], pToCi->azName[i])==0 ) break;
    }
    if( fromIdx>=pFromCi->nCol ){
      /* A new VIRTUAL column is not stored, and neither is a trailing
      ** NULL. A NULL stored ahead of a later value is a real field, as
      ** for a column only the from side has. */
      if( toRec>=0 && toRec<toRi.nField ) goto changed;
      continue;
    }
    fromRec = pFromCi->aColToRec ? pFromCi->aColToRec[fromIdx] : fromIdx;
    /* Both unstored (VIRTUAL): not a row change. A negative index is
    ** not a record field. */
    if( toRec<0 && fromRec<0 ) continue;
    if( toRec<0 ){
      if( fromRec<fromRi.nField && fromRi.aType[fromRec]!=0 ) goto changed;
      continue;
    }
    if( fromRec<0 ){
      if( toRec<toRi.nField && toRi.aType[toRec]!=0 ) goto changed;
      continue;
    }
    if( toRec>=toRi.nField ){
      if( fromRec<fromRi.nField && fromRi.aType[fromRec]!=0 ) goto changed;
      continue;
    }
    if( fromRec>=fromRi.nField ){
      if( toRi.aType[toRec]!=0 ) goto changed;
      continue;
    }
    if( !doltliteFieldValuesEqual(
            fromRi.aType[fromRec], pFromRec, nFromRec, fromRi.aOffset[fromRec],
            toRi.aType[toRec],     pToRec,   nToRec,   toRi.aOffset[toRec]) ){
      goto changed;
    }
  }

  for(i=0; i<pFromCi->nCol; i++){
    int toIdx;
    int fromRec;
    for(toIdx=0; toIdx<pToCi->nCol; toIdx++){
      if( strcmp(pToCi->azName[toIdx], pFromCi->azName[i])==0 ) break;
    }
    if( toIdx<pToCi->nCol ) continue;
    fromRec = pFromCi->aColToRec ? pFromCi->aColToRec[i] : i;
    /* Trailing NULLs are omitted, so a dropped all-NULL tail is not a
    ** row change. A NULL stored ahead of a later value is a real field;
    ** removing it rewrites the row. A dropped VIRTUAL column was never
    ** stored. */
    if( fromRec>=0 && fromRec<fromRi.nField ) goto changed;
  }
  doltliteRecordInfoClear(&fromRi);
  doltliteRecordInfoClear(&toRi);
  return 1;
changed:
  doltliteRecordInfoClear(&fromRi);
  doltliteRecordInfoClear(&toRi);
  return 0;
}

static int openNextPairIter(DiffTblCursor *pCur, sqlite3 *db){
  ChunkStore *cs = doltliteGetChunkStore(db);
  ProllyCache *pCache = doltliteGetCache(db);
  DiffTblVtab *pVtab = (DiffTblVtab*)pCur->base.pVtab;
  int rc;

  pCur->needFilter = 0;
  doltliteDiffLayoutClear(&pCur->layout);

  if( !cs ) return SQLITE_OK;

  if( pCur->iPair >= pCur->nPairs ){
    if( pCur->walkActive && pCur->walkCurrInited ){
      rc = walkNextDiffPair(pCur, db, pVtab->zTableName);
      if( rc!=SQLITE_OK ) return rc;
    }
    if( pCur->iPair >= pCur->nPairs ){
      pCur->pairsDone = 1;
      return SQLITE_OK;
    }
  }

  {
    DiffPair *p;
    u8 fromFlags;
    u8 toFlags;
    p = &pCur->aPairs[pCur->iPair++];
    fromFlags = p->fromFlags ? p->fromFlags : p->toFlags;
    toFlags = p->toFlags ? p->toFlags : p->fromFlags;
    memcpy(pCur->row.zFromCommit, p->zFromCommit, PROLLY_HASH_SIZE*2+1);
    pCur->row.fromDate = p->fromDate;
    memcpy(pCur->row.zToCommit, p->zToCommit, PROLLY_HASH_SIZE*2+1);
    pCur->row.toDate = p->toDate;
    rc = doltliteSideColsLoad(db, &p->fromCatHash, &p->fromSchemaHash,
                              pCur->zSliceFromTable ? pCur->zSliceFromTable
                                                    : pVtab->zTableName,
                              &pVtab->cols,
                              !prollyHashIsEmpty(&p->fromTblRoot),
                              &pCur->fromSide);
    if( rc==SQLITE_OK ){
      rc = doltliteSideColsLoad(db, &p->toCatHash, &p->toSchemaHash,
                                pCur->zSliceToTable ? pCur->zSliceToTable
                                                    : pVtab->zTableName,
                                &pVtab->cols,
                                !prollyHashIsEmpty(&p->toTblRoot),
                                &pCur->toSide);
    }
    if( rc!=SQLITE_OK ) return rc;

    pCur->needFilter = pCur->fromSide.valid && pCur->toSide.valid
        && prollyHashCompare(&p->fromSchemaHash, &p->toSchemaHash)!=0;
    if( pCur->needFilter ){
      rc = doltliteDiffLayoutInit(&pCur->layout, &pCur->fromSide.ci,
                                  &pCur->toSide.ci);
      if( rc!=SQLITE_OK ) return rc;
    }
    /* A row keeps its key across the pair only while both sides store the
    ** declared INTEGER PRIMARY KEY as the tree key. */
    if( pCur->pkEq
     && (fromFlags & PROLLY_NODE_INTKEY) && (toFlags & PROLLY_NODE_INTKEY)
     && doltliteSideColsMatchIntPk(&pCur->fromSide, &pVtab->cols)
     && doltliteSideColsMatchIntPk(&pCur->toSide, &pVtab->cols) ){
      rc = prollyDiffIterOpenIntKey(&pCur->diffIter, cs, pCache,
            &p->fromTblRoot, &p->toTblRoot,
            pCur->layout.nSlot ? doltliteDiffRecordsEqual : 0, &pCur->layout,
            pCur->pkKey);
    }else{
      rc = prollyDiffIterOpenCompare(&pCur->diffIter, cs, pCache,
            &p->fromTblRoot, &p->toTblRoot, fromFlags, toFlags,
            pCur->layout.nSlot ? doltliteDiffRecordsEqual : 0, &pCur->layout);
    }
    pCur->diffIterOpen = 1;
    return rc;
  }
}

static int advanceToNextRow(DiffTblCursor *pCur, sqlite3 *db){
  int rc;

  pCur->hasRow = 0;

  for(;;){
    if( pCur->diffIterOpen ){
      ProllyDiffChange *pChange = 0;
      rc = prollyDiffIterStep(&pCur->diffIter, &pChange);
      if( rc==SQLITE_ROW && pChange ){

        pCur->row.pOldVal = 0;
        pCur->row.nOldVal = 0;
        pCur->row.pNewVal = 0;
        pCur->row.nNewVal = 0;

        pCur->row.diffType = pChange->type;
        pCur->row.intKey = pChange->intKey;
        pCur->row.keyIsIntKey = pChange->keyIsIntKey;
        pCur->row.pKey = pChange->pKey;
        pCur->row.nKey = pChange->nKey;

        pCur->row.pOldVal = pChange->pOldVal;
        pCur->row.nOldVal = pChange->pOldVal ? pChange->nOldVal : 0;
        pCur->row.pNewVal = pChange->pNewVal;
        pCur->row.nNewVal = pChange->pNewVal ? pChange->nNewVal : 0;

        /* Clustered empty value: decode each side with that side's PK definition. */
        if( (pCur->row.nOldVal==0 && pChange->type!=PROLLY_DIFF_ADD)
         || (pCur->row.nNewVal==0 && pChange->type!=PROLLY_DIFF_DELETE) ){
          DiffTblVtab *pV = (DiffTblVtab*)pCur->base.pVtab;
          if( pCur->row.nOldVal==0 && pChange->type!=PROLLY_DIFF_ADD ){
            sqlite3_free(pCur->row.pOldKeyRec);
            pCur->row.pOldKeyRec = 0;
            pCur->row.nOldKeyRec = 0;
            rc = pCur->fromSide.valid
              ? doltliteRecordFromClusteredKeyCols(db, &pCur->fromSide.ci,
                    pChange->pKey, pChange->nKey,
                    &pCur->row.pOldKeyRec, &pCur->row.nOldKeyRec)
              : doltliteRecordFromClusteredKey(db, pV->zTableName,
                    pChange->pKey, pChange->nKey,
                    &pCur->row.pOldKeyRec, &pCur->row.nOldKeyRec);
            if( rc!=SQLITE_OK ) return rc;
            if( pCur->row.pOldKeyRec ){
              pCur->row.pOldVal = pCur->row.pOldKeyRec;
              pCur->row.nOldVal = pCur->row.nOldKeyRec;
            }
          }
          if( pCur->row.nNewVal==0 && pChange->type!=PROLLY_DIFF_DELETE ){
            sqlite3_free(pCur->row.pKeyRec);
            pCur->row.pKeyRec = 0;
            pCur->row.nKeyRec = 0;
            rc = pCur->toSide.valid
              ? doltliteRecordFromClusteredKeyCols(db, &pCur->toSide.ci,
                    pChange->pKey, pChange->nKey,
                    &pCur->row.pKeyRec, &pCur->row.nKeyRec)
              : doltliteRecordFromClusteredKey(db, pV->zTableName,
                    pChange->pKey, pChange->nKey,
                    &pCur->row.pKeyRec, &pCur->row.nKeyRec);
            if( rc!=SQLITE_OK ) return rc;
            if( pCur->row.pKeyRec ){
              pCur->row.pNewVal = pCur->row.pKeyRec;
              pCur->row.nNewVal = pCur->row.nKeyRec;
            }
          }
        }

        if( pCur->needFilter
         && pChange->type==PROLLY_DIFF_MODIFY
         && changeIsSchemaOnly(pCur->row.pOldVal, pCur->row.nOldVal,
                               pCur->row.pNewVal, pCur->row.nNewVal,
                               &pCur->fromSide.ci, &pCur->toSide.ci) ){
          sqlite3_free(pCur->row.pOldKeyRec);
          pCur->row.pOldKeyRec = 0;
          pCur->row.nOldKeyRec = 0;
          sqlite3_free(pCur->row.pKeyRec);
          pCur->row.pKeyRec = 0;
          pCur->row.nKeyRec = 0;
          pCur->row.pOldVal = 0;
          pCur->row.nOldVal = 0;
          pCur->row.pNewVal = 0;
          pCur->row.nNewVal = 0;
          continue;
        }

        pCur->hasRow = 1;
        return SQLITE_OK;
      }
      if( rc!=SQLITE_DONE && rc!=SQLITE_ROW ){

        return rc;
      }

      closeDiffIter(pCur);
    }

    if( pCur->pairsDone ){
      return SQLITE_OK;
    }

    rc = openNextPairIter(pCur, db);
    if( rc!=SQLITE_OK ) return rc;
  }
}

static int dtConnect(sqlite3 *db, void *pAux, int argc,
    const char *const*argv, sqlite3_vtab **ppVtab, char **pzErr){
  (void)pAux;
  return doltliteVtabConnectHistoricalTable(db, argc, argv, "dolt_diff_",
                                            sizeof(DiffTblVtab),
                                            buildDiffSchema, ppVtab, pzErr);
}

static int dtBestIndex(sqlite3_vtab *pVtab, sqlite3_index_info *pInfo){
  DiffTblVtab *p = (DiffTblVtab*)pVtab;
  int i;
  int iToCommitEq = -1;
  int iFromCommitEq = -1;
  int iFromRefEq = -1;
  int iToRefEq = -1;
  int iPkEq = -1;
  int nArg;
  int nUser = p->cols.nCol;
  int toCommitCol = nUser;
  int fromCommitCol = 2*nUser + 2;
  int fromRefCol  = 2*nUser + 5;
  int toRefCol    = 2*nUser + 6;

  if( !doltliteVtabArgUsable(pInfo, fromRefCol)
   || !doltliteVtabArgUsable(pInfo, toRefCol) ) return SQLITE_CONSTRAINT;

  for(i=0; i<pInfo->nConstraint; i++){
    if( !pInfo->aConstraint[i].usable ) continue;
    if( pInfo->aConstraint[i].op!=SQLITE_INDEX_CONSTRAINT_EQ ) continue;
    if( (pInfo->aConstraint[i].iColumn==toCommitCol
      || pInfo->aConstraint[i].iColumn==fromCommitCol)
     && sqlite3_stricmp(sqlite3_vtab_collation(pInfo,i),"BINARY")!=0 ){
      continue;
    }
    if( p->cols.iPkCol>=0 && iPkEq<0
     && (pInfo->aConstraint[i].iColumn==p->cols.iPkCol
      || pInfo->aConstraint[i].iColumn==nUser+2+p->cols.iPkCol) ){
      iPkEq = i;
    }else if( pInfo->aConstraint[i].iColumn==toCommitCol ){
      iToCommitEq = i;
    }else if( pInfo->aConstraint[i].iColumn==fromCommitCol ){
      iFromCommitEq = i;
    }else if( pInfo->aConstraint[i].iColumn==fromRefCol ){
      iFromRefEq = i;
    }else if( pInfo->aConstraint[i].iColumn==toRefCol ){
      iToRefEq = i;
    }
  }

  if( iFromRefEq>=0 && iToRefEq>=0 ){
    pInfo->idxNum = DT_IDX_SLICE;
    pInfo->aConstraintUsage[iFromRefEq].argvIndex = 1;
    pInfo->aConstraintUsage[iFromRefEq].omit = 1;
    pInfo->aConstraintUsage[iToRefEq].argvIndex = 2;
    pInfo->aConstraintUsage[iToRefEq].omit = 1;
    pInfo->estimatedCost = 10.0;
    nArg = 2;
  }else if( iFromRefEq>=0 ){
    pInfo->idxNum = DT_IDX_RANGE_SPEC;
    pInfo->aConstraintUsage[iFromRefEq].argvIndex = 1;
    pInfo->aConstraintUsage[iFromRefEq].omit = 1;
    pInfo->estimatedCost = 10.0;
    nArg = 1;
  }else if( iFromCommitEq>=0 && iToCommitEq>=0 ){
    pInfo->idxNum = DT_IDX_FROM_COMMIT_EQ | DT_IDX_TO_COMMIT_EQ;
    pInfo->aConstraintUsage[iFromCommitEq].argvIndex = 1;
    pInfo->aConstraintUsage[iToCommitEq].argvIndex = 2;
    pInfo->estimatedCost = 10.0;
    nArg = 2;
  }else if( iToCommitEq>=0 ){
    pInfo->idxNum = DT_IDX_TO_COMMIT_EQ;
    pInfo->aConstraintUsage[iToCommitEq].argvIndex = 1;
    pInfo->estimatedCost = 100.0;
    nArg = 1;
  }else if( iFromCommitEq>=0 ){
    pInfo->idxNum = DT_IDX_FROM_COMMIT_EQ;
    pInfo->aConstraintUsage[iFromCommitEq].argvIndex = 1;
    pInfo->estimatedCost = 500.0;
    nArg = 1;
  }else{
    pInfo->idxNum = 0;
    pInfo->estimatedCost = 10000.0;
    nArg = 0;
  }
  /* The seek is a fast path over pairs whose key is the declared rowid
  ** alias; the constraint still applies to the rendered value. */
  if( iPkEq>=0 ){
    pInfo->idxNum |= DT_IDX_PK_EQ;
    pInfo->aConstraintUsage[iPkEq].argvIndex = nArg+1;
    pInfo->aConstraintUsage[iPkEq].omit = 0;
    pInfo->estimatedCost /= 2;
  }
  return SQLITE_OK;
}

static int dtOpen(sqlite3_vtab *pVtab, sqlite3_vtab_cursor **pp){
  (void)pVtab;
  return doltliteVtabOpenCursor(pp, sizeof(DiffTblCursor));
}

static int dtClose(sqlite3_vtab_cursor *cur){
  DiffTblCursor *c = (DiffTblCursor*)cur;
  closeDiffIter(c);
  clearAuditRow(&c->row);
  freePairCols(c);
  clearHistoryWalk(c);
  sqlite3_free(c->aPairs);
  sqlite3_free(c->zSliceFromTable);
  sqlite3_free(c->zSliceToTable);
  sqlite3_free(c);
  return SQLITE_OK;
}

static int dtCopyCommitFilter(sqlite3_value *pValue, char *zFilter){
  const char *z;
  int n;
  if( sqlite3_value_type(pValue)==SQLITE_NULL
   || sqlite3_value_type(pValue)==SQLITE_BLOB ) return SQLITE_DONE;
  z = (const char*)sqlite3_value_text(pValue);
  if( !z ) return SQLITE_NOMEM;
  n = sqlite3_value_bytes(pValue);
  if( n<=0 || n>PROLLY_HASH_SIZE*2 || memchr(z,0,n) ) return SQLITE_DONE;
  memcpy(zFilter, z, n);
  zFilter[n] = 0;
  return SQLITE_OK;
}

static int dtFilter(sqlite3_vtab_cursor *cur,
    int idxNum, const char *idxStr, int argc, sqlite3_value **argv){
  DiffTblCursor *c = (DiffTblCursor*)cur;
  DiffTblVtab *pVtab = (DiffTblVtab*)cur->pVtab;
  sqlite3 *db = pVtab->db;
  int rc;
  (void)idxStr;

  closeDiffIter(c);
  clearAuditRow(&c->row);
  freePairCols(c);
  clearHistoryWalk(c);
  sqlite3_free(c->aPairs);
  c->aPairs = 0;
  c->nPairs = 0;
  sqlite3_free(c->zSliceFromTable);
  sqlite3_free(c->zSliceToTable);
  c->zSliceFromTable = 0;
  c->zSliceToTable = 0;
  c->nPairsAlloc = 0;
  c->iPair = 0;
  c->pairsDone = 0;
  c->hasRow = 0;
  c->sourceError = 0;
  c->tableMissing = 0;
  c->sliceTime = 0;
  c->zFromFilter[0] = 0;
  c->zToFilter[0] = 0;
  c->pkEq = 0;
  c->isHistory = (idxNum & (DT_IDX_SLICE|DT_IDX_RANGE_SPEC))==0;

  {
    ChunkStore *cs = doltliteGetChunkStore(db);
    void *pBt = doltliteGetBtShared(db);
    if( !cs || !pBt ){
      c->pairsDone = 1;
      return SQLITE_OK;
    }
  }

  if( (idxNum & DT_IDX_PK_EQ)!=0 && argc>=1
   && doltliteExactInt64Arg(argv[argc-1], &c->pkKey)>0 ){
    c->pkEq = 1;
  }

  if( (idxNum & DT_IDX_SLICE)!=0 && argc>=2 ){
    const char *zFromRef;
    const char *zToRef;
    const char *zBadRef = 0;
    rc = dtArgText(pVtab, argv[0], &zFromRef);
    if( rc==SQLITE_OK ) rc = dtArgText(pVtab, argv[1], &zToRef);
    if( rc==SQLITE_OK ){
      rc = buildSliceDiffPair(
          c, db, pVtab->zTableName, zFromRef, zToRef, &zBadRef);
    }
    if( zBadRef ) rc = dtRefError(pVtab, zBadRef, rc);
  }else if( (idxNum & DT_IDX_RANGE_SPEC)!=0 && argc>=1 ){
    const char *zSpec = 0;
    int bNul = 0;
    rc = doltliteValueText(argv[0], &zSpec);
    if( rc==SQLITE_OK ){
      bNul = doltliteValueHasNul(argv[0]);
      rc = bNul ? dtArgText(pVtab, argv[0], &zSpec)
                : buildRangeSpecDiffPair(c, db, pVtab->zTableName, zSpec);
    }
    if( bNul ){
      /* dtArgText reported the argument. */
    }else if( rc==SQLITE_MISMATCH ){
      sqlite3_free(pVtab->base.zErrMsg);
      pVtab->base.zErrMsg = sqlite3_mprintf(
          "dolt_diff_%s requires a '..' or '...' revision range",
          pVtab->zTableName);
    }else if( !c->sourceError
           && (rc==SQLITE_ERROR || rc==SQLITE_NOTFOUND) ){
      sqlite3_free(pVtab->base.zErrMsg);
      pVtab->base.zErrMsg = sqlite3_mprintf(
          "dolt_diff_%s: invalid revision range '%s'",
          pVtab->zTableName, zSpec ? zSpec : "");
      rc = pVtab->base.zErrMsg ? SQLITE_ERROR : SQLITE_NOMEM;
    }
  }else{
    int iArg = 0;
    rc = SQLITE_OK;
    if( (idxNum & DT_IDX_FROM_COMMIT_EQ)!=0 ){
      rc = dtCopyCommitFilter(argv[iArg++], c->zFromFilter);
    }
    if( rc==SQLITE_OK && (idxNum & DT_IDX_TO_COMMIT_EQ)!=0 ){
      rc = dtCopyCommitFilter(argv[iArg++], c->zToFilter);
    }
    if( rc==SQLITE_DONE ){
      c->pairsDone = 1;
      return SQLITE_OK;
    }
    if( rc==SQLITE_OK ) rc = startHistoryWalk(c, db, pVtab->zTableName);
  }
  if( rc!=SQLITE_OK ) return rc;
  if( c->tableMissing ){
    sqlite3_free(pVtab->base.zErrMsg);
    pVtab->base.zErrMsg = sqlite3_mprintf("table not found: %s",
                                          pVtab->zTableName);
    return pVtab->base.zErrMsg ? SQLITE_ERROR : SQLITE_NOMEM;
  }
  if( c->nPairs==0 && !c->walkActive ){
    c->pairsDone = 1;
    return SQLITE_OK;
  }

  return advanceToNextRow(c, db);
}

static int dtNext(sqlite3_vtab_cursor *cur){
  DiffTblCursor *c = (DiffTblCursor*)cur;
  DiffTblVtab *pVtab = (DiffTblVtab*)cur->pVtab;
  return advanceToNextRow(c, pVtab->db);
}

static int dtEof(sqlite3_vtab_cursor *cur){
  DiffTblCursor *c = (DiffTblCursor*)cur;
  return !c->hasRow;
}

static int dtColumn(sqlite3_vtab_cursor *cur, sqlite3_context *ctx, int col){
  DiffTblCursor *c = (DiffTblCursor*)cur;
  DiffTblVtab *pVtab = (DiffTblVtab*)cur->pVtab;
  AuditRow *r = &c->row;
  int nCols = pVtab->cols.nCol;

  if( nCols > 0 && col < nCols ){
    doltliteResultHistoricalCol(ctx, &c->toSide, &pVtab->cols,
                                r->pNewVal, r->nNewVal,
                                r->intKey, r->keyIsIntKey, col,
                                doltliteHistoricalColAffinity(&c->toSide,
                                                              &pVtab->cols,
                                                              col));
  }else if( nCols > 0 && col == nCols ){

    sqlite3_result_text(ctx, r->zToCommit, -1, SQLITE_TRANSIENT);
  }else if( nCols > 0 && col == nCols+1 ){
    if( c->isHistory && doltliteRefIsWorking(r->zToCommit) ){
      sqlite3_result_null(ctx);
    }else{
      doltliteResultTimestamp(ctx, r->toDate);
    }
  }else if( nCols > 0 && col < 2*nCols+2 ){
    int colIdx = col - nCols - 2;
    doltliteResultHistoricalCol(ctx, &c->fromSide, &pVtab->cols,
                                r->pOldVal, r->nOldVal,
                                r->intKey, r->keyIsIntKey, colIdx,
                                doltliteHistoricalColAffinity(&c->fromSide,
                                                              &pVtab->cols,
                                                              colIdx));
  }else if( nCols > 0 && col == 2*nCols+2 ){

    sqlite3_result_text(ctx, r->zFromCommit, -1, SQLITE_TRANSIENT);
  }else if( nCols > 0 && col == 2*nCols+3 ){
    doltliteResultTimestamp(ctx, r->fromDate);
  }else if( nCols > 0 && col == 2*nCols+4 ){
    const char *zType = prollyDiffTypeName(r->diffType);
    if( zType ) sqlite3_result_text(ctx, zType, -1, SQLITE_STATIC);
    else sqlite3_result_null(ctx);
  }else{
    sqlite3_result_null(ctx);
  }

  return SQLITE_OK;
}

static int dtRowid(sqlite3_vtab_cursor *cur, sqlite3_int64 *r){
  AuditRow *row = &((DiffTblCursor*)cur)->row;
  u64 h = doltliteFnv1aStr(DOLTLITE_FNV1A_OFFSET, row->zFromCommit);
  h = doltliteFnv1aSep(h);
  h = doltliteFnv1aStr(h, row->zToCommit);
  h = doltliteFnv1aSep(h);
  h = doltliteFnv1aI64(h, row->keyIsIntKey ? 1 : 0);
  h = doltliteFnv1aSep(h);
  if( row->keyIsIntKey ){
    h = doltliteFnv1aI64(h, row->intKey);
  }else{
    h = doltliteFnv1aBytes(h, row->pKey, row->nKey);
  }
  *r = doltliteFnv1aRowid(h);
  return SQLITE_OK;
}

static sqlite3_module diffTableModule = {
  0, dtConnect, dtConnect, dtBestIndex,
  doltliteVtabCommonDisconnect, doltliteVtabCommonDisconnect,
  dtOpen, dtClose, dtFilter, dtNext, dtEof, dtColumn, dtRowid,
  0,0,0,0,0,0,0,0,0,0,0,0
};

const sqlite3_module *doltliteDiffTableModule(void){
  return &diffTableModule;
}

#endif
