#ifdef DOLTLITE_PROLLY

#include "doltlite_merge_int.h"
#include "doltlite_ancestor.h"

struct VbRow {
  i64 intKey;
  u8 *pKey;
  int nKey;
  u8 bWholeRow;
  int nField;
  int *aiField;
};

struct VbTable {
  char *zName;
  VbRow *aRow;
  int nRow;
  int nRowAlloc;
  u8 bSorted;
};

struct VirtualBaseCells {
  VbTable *aTable;
  int nTable;
};

static int vbKeyCmp(i64 iA, const u8 *pA, int nA, i64 iB, const u8 *pB, int nB){
  int c;
  if( !pA && !pB ) return iA<iB ? -1 : iA>iB;
  if( !pA || !pB ) return pA ? 1 : -1;
  c = memcmp(pA, pB, nA<nB ? nA : nB);
  return c ? c : nA - nB;
}

static int vbRowCmp(const void *a, const void *b){
  const VbRow *x = (const VbRow*)a, *y = (const VbRow*)b;
  return vbKeyCmp(x->intKey, x->pKey, x->nKey, y->intKey, y->pKey, y->nKey);
}

static void vbRowClear(VbRow *pRow){
  sqlite3_free(pRow->pKey);
  sqlite3_free(pRow->aiField);
  memset(pRow, 0, sizeof(*pRow));
}

static VirtualBaseCells *doltliteVirtualBaseCellsNew(void){
  VirtualBaseCells *p = sqlite3_malloc(sizeof(*p));
  if( p ) memset(p, 0, sizeof(*p));
  return p;
}

void doltliteVirtualBaseCellsFree(VirtualBaseCells *p){
  int i, j;
  if( !p ) return;
  for(i=0; i<p->nTable; i++){
    for(j=0; j<p->aTable[i].nRow; j++) vbRowClear(&p->aTable[i].aRow[j]);
    sqlite3_free(p->aTable[i].aRow);
    sqlite3_free(p->aTable[i].zName);
  }
  sqlite3_free(p->aTable);
  sqlite3_free(p);
}

static VbTable *mergeVbFindTable(VirtualBaseCells *p, const char *zName){
  int i;
  if( !p || !zName ) return 0;
  for(i=0; i<p->nTable; i++){
    if( p->aTable[i].nRow>0
     && sqlite3_stricmp(p->aTable[i].zName, zName)==0 ){
      return &p->aTable[i];
    }
  }
  return 0;
}

static int vbTable(VirtualBaseCells *p, const char *zName, VbTable **ppTab){
  VbTable *aNew;
  int i;
  for(i=0; i<p->nTable; i++){
    if( sqlite3_stricmp(p->aTable[i].zName, zName)==0 ){
      *ppTab = &p->aTable[i];
      return SQLITE_OK;
    }
  }
  aNew = sqlite3_realloc64(p->aTable, (p->nTable+1)*sizeof(VbTable));
  if( !aNew ) return SQLITE_NOMEM;
  p->aTable = aNew;
  memset(&aNew[p->nTable], 0, sizeof(VbTable));
  aNew[p->nTable].zName = sqlite3_mprintf("%s", zName);
  if( !aNew[p->nTable].zName ) return SQLITE_NOMEM;
  *ppTab = &aNew[p->nTable++];
  return SQLITE_OK;
}

static int vbAddRow(
  VbTable *pTab, i64 intKey, const u8 *pKey, int nKey,
  int bWholeRow, const int *aiField, int nField
){
  VbRow *pRow;
  int rc = DOLTLITE_GROW_ARRAY(&pTab->aRow, &pTab->nRowAlloc, pTab->nRow+1, 16);
  if( rc!=SQLITE_OK ) return rc;
  pRow = &pTab->aRow[pTab->nRow];
  memset(pRow, 0, sizeof(*pRow));
  pRow->intKey = intKey;
  pRow->bWholeRow = (u8)bWholeRow;
  if( pKey ){
    rc = doltliteDupBytes(pKey, nKey, &pRow->pKey);
    if( rc!=SQLITE_OK ) return rc;
    pRow->nKey = nKey;
  }
  if( nField>0 ){
    pRow->aiField = sqlite3_malloc64(nField*sizeof(int));
    if( !pRow->aiField ){
      sqlite3_free(pRow->pKey);
      return SQLITE_NOMEM;
    }
    memcpy(pRow->aiField, aiField, nField*sizeof(int));
    pRow->nField = nField;
  }
  pTab->nRow++;
  pTab->bSorted = 0;
  return SQLITE_OK;
}

static int mergeVbTableSort(VbTable *pTab){
  int i, n = 0;
  if( pTab->bSorted ) return SQLITE_OK;
  qsort(pTab->aRow, pTab->nRow, sizeof(VbRow), vbRowCmp);
  for(i=0; i<pTab->nRow; i++){
    VbRow *pDst;
    if( n==0 || vbRowCmp(&pTab->aRow[n-1], &pTab->aRow[i])!=0 ){
      if( n!=i ){
        pTab->aRow[n] = pTab->aRow[i];
        memset(&pTab->aRow[i], 0, sizeof(VbRow));
      }
      n++;
      continue;
    }
    pDst = &pTab->aRow[n-1];
    if( pTab->aRow[i].nField>0 ){
      int *aNew = sqlite3_realloc64(pDst->aiField,
          (pDst->nField + pTab->aRow[i].nField)*sizeof(int));
      if( !aNew ){
        int nRem = pTab->nRow - i;
        if( n<i ){
          memmove(&pTab->aRow[n], &pTab->aRow[i], nRem*sizeof(VbRow));
        }
        pTab->nRow = n + nRem;
        return SQLITE_NOMEM;
      }
      memcpy(&aNew[pDst->nField], pTab->aRow[i].aiField,
             pTab->aRow[i].nField*sizeof(int));
      pDst->aiField = aNew;
      pDst->nField += pTab->aRow[i].nField;
    }
    pDst->bWholeRow |= pTab->aRow[i].bWholeRow;
    vbRowClear(&pTab->aRow[i]);
  }
  pTab->nRow = n;
  pTab->bSorted = 1;
  return SQLITE_OK;
}

const VbRow *mergeVbFindRow(VbTable *pTab, const ThreeWayChange *pChange){
  int lo = 0, hi;
  if( !pTab ) return 0;
  hi = pTab->nRow - 1;
  while( lo<=hi ){
    int mid = (lo+hi)/2;
    VbRow *pRow = &pTab->aRow[mid];
    int c = vbKeyCmp(pRow->intKey, pRow->pKey, pRow->nKey,
                     pChange->intKey, pChange->nKey>0 ? pChange->pKey : 0,
                     pChange->nKey);
    if( c==0 ) return pRow;
    if( c<0 ) lo = mid+1; else hi = mid-1;
  }
  return 0;
}

static int doltliteVirtualBaseCellsAdd(VirtualBaseCells **ppDst, VirtualBaseCells *pSrc){
  int i, j, rc = SQLITE_OK;
  if( !pSrc ) return SQLITE_OK;
  if( !*ppDst ){
    *ppDst = pSrc;
    return SQLITE_OK;
  }
  for(i=0; i<pSrc->nTable && rc==SQLITE_OK; i++){
    VbTable *pDst = 0;
    rc = vbTable(*ppDst, pSrc->aTable[i].zName, &pDst);
    for(j=0; j<pSrc->aTable[i].nRow && rc==SQLITE_OK; j++){
      VbRow *pRow = &pSrc->aTable[i].aRow[j];
      rc = vbAddRow(pDst, pRow->intKey, pRow->pKey, pRow->nKey,
                    pRow->bWholeRow, pRow->aiField, pRow->nField);
    }
  }
  doltliteVirtualBaseCellsFree(pSrc);
  return rc;
}

int doltliteVirtualBaseMergeChecks(sqlite3 *db, const char *zTable){
  VirtualBaseMerge *pVb = (VirtualBaseMerge*)doltliteVirtualBaseMerge(db);
  return pVb && mergeVbFindTable(pVb->pCheck, zTable)!=0;
}

int doltliteVirtualBaseMergeTouches(sqlite3 *db, const char *zTable){
  VirtualBaseMerge *pVb = (VirtualBaseMerge*)doltliteVirtualBaseMerge(db);
  if( !pVb ) return 0;
  return pVb->pCollect!=0 || mergeVbFindTable(pVb->pCheck, zTable)!=0;
}

int mergeVbRowForces(const VbRow *pRow, int iField){
  int i;
  if( !pRow ) return 0;
  if( pRow->bWholeRow ) return 1;
  for(i=0; i<pRow->nField; i++){
    if( pRow->aiField[i]==iField ) return 1;
  }
  return 0;
}

int mergeVbRowWhole(const VbRow *pRow){
  return pRow && pRow->bWholeRow;
}

int mergeVbCollect(
  VirtualBaseCells *p, const char *zTable, const ThreeWayChange *pChange,
  int bWholeRow, const int *aiField, int nField
){
  VbTable *pTab = 0;
  int rc = vbTable(p, zTable, &pTab);
  if( rc!=SQLITE_OK ) return rc;
  return vbAddRow(pTab, pChange->intKey,
                  pChange->nKey>0 ? pChange->pKey : 0, pChange->nKey,
                  bWholeRow, aiField, nField);
}

/* The two sides a one-sided change compares: the unchanged side holds the
** base row. Returns 0 for a change that is not one-sided. */
int mergeVbOneSided(const ThreeWayChange *p, MergeVbSides *pSides){
  memset(pSides, 0, sizeof(*pSides));
  switch( p->type ){
    case THREE_WAY_LEFT_ADD:
      pSides->bL = 1; pSides->pL = p->pOurVal; pSides->nL = p->nOurVal;
      break;
    case THREE_WAY_LEFT_MODIFY:
      pSides->bBase = 1;
      pSides->bL = 1; pSides->pL = p->pOurVal; pSides->nL = p->nOurVal;
      pSides->bR = 1; pSides->pR = p->pBaseVal; pSides->nR = p->nBaseVal;
      break;
    case THREE_WAY_LEFT_DELETE:
      pSides->bBase = 1;
      pSides->bR = 1; pSides->pR = p->pBaseVal; pSides->nR = p->nBaseVal;
      break;
    case THREE_WAY_RIGHT_ADD:
      pSides->bR = 1; pSides->pR = p->pTheirVal; pSides->nR = p->nTheirVal;
      break;
    case THREE_WAY_RIGHT_MODIFY:
      pSides->bBase = 1;
      pSides->bL = 1; pSides->pL = p->pBaseVal; pSides->nL = p->nBaseVal;
      pSides->bR = 1; pSides->pR = p->pTheirVal; pSides->nR = p->nTheirVal;
      break;
    case THREE_WAY_RIGHT_DELETE:
      pSides->bBase = 1;
      pSides->bL = 1; pSides->pL = p->pBaseVal; pSides->nL = p->nBaseVal;
      break;
    default:
      return 0;
  }
  return 1;
}

/* Absent rows carry a null pointer, so a present row with an empty record
** points at aEmpty. */
void mergeVbConflictChange(
  const ThreeWayChange *p, const MergeVbSides *pSides, ThreeWayChange *pOut
){
  static const u8 aEmpty[1] = { 0 };
  memset(pOut, 0, sizeof(*pOut));
  pOut->type = pSides->bL && pSides->bR
      ? THREE_WAY_CONFLICT_MM : THREE_WAY_CONFLICT_DM;
  pOut->pKey = p->pKey;
  pOut->nKey = p->nKey;
  pOut->intKey = p->intKey;
  if( pSides->bBase ){
    pOut->pBaseVal = p->pBaseVal ? p->pBaseVal : aEmpty;
    pOut->nBaseVal = p->nBaseVal;
  }
  if( pSides->bL ){
    pOut->pOurVal = pSides->pL ? pSides->pL : aEmpty;
    pOut->nOurVal = pSides->nL;
  }
  if( pSides->bR ){
    pOut->pTheirVal = pSides->pR ? pSides->pR : aEmpty;
    pOut->nTheirVal = pSides->nR;
  }
}


/* Conflicted cells are numbered in the base's layout, so a table whose
** schema the merge changes cannot be checked against them. */
int mergeVbBind(
  sqlite3 *db, const char *zTable, int bSchemaChanged,
  VbTable **ppCheck, VirtualBaseCells **ppCollect
){
  VirtualBaseMerge *pVb = (VirtualBaseMerge*)doltliteVirtualBaseMerge(db);
  *ppCheck = 0;
  *ppCollect = 0;
  if( !pVb ) return SQLITE_OK;
  *ppCollect = pVb->pCollect;
  *ppCheck = mergeVbFindTable(pVb->pCheck, zTable);
  if( !*ppCheck ) return SQLITE_OK;
  if( bSchemaChanged ){
    pVb->bRefuse = 1;
    return SQLITE_ERROR;
  }
  return mergeVbTableSort(*ppCheck);
}

/* A clustered row whose columns outside the key are all NULL is stored with
** no value, which the row merge would read as a missing row. Give each such
** side the record of its key for the changes the merge compares by cell. */
int mergeWithKeyRecords(
  sqlite3 *db, const char *zTable, int bDropPolicy, int bVbCheck,
  const ThreeWayChange *p, ThreeWayDiffCallback xChange, void *pCtx
){
  ThreeWayChange keyed;
  u8 *pRec = 0;
  int nRec = 0;
  int rc;
  int bEmpty = ((p->mPresent & THREE_WAY_HAS_BASE) && p->nBaseVal<=0)
            || ((p->mPresent & THREE_WAY_HAS_OURS) && p->nOurVal<=0)
            || ((p->mPresent & THREE_WAY_HAS_THEIRS) && p->nTheirVal<=0);
  int bCompared = p->type==THREE_WAY_CONFLICT_MM
               || p->type==THREE_WAY_CONFLICT_DM
               || (bDropPolicy && (p->type==THREE_WAY_LEFT_MODIFY
                                || p->type==THREE_WAY_RIGHT_MODIFY
                                || p->type==THREE_WAY_CONVERGENT))
               || (bVbCheck && (p->type==THREE_WAY_LEFT_ADD
                             || p->type==THREE_WAY_LEFT_MODIFY
                             || p->type==THREE_WAY_LEFT_DELETE
                             || p->type==THREE_WAY_RIGHT_ADD
                             || p->type==THREE_WAY_RIGHT_MODIFY
                             || p->type==THREE_WAY_RIGHT_DELETE));
  if( !zTable || !bEmpty || !bCompared ) return xChange(pCtx, p);
  rc = doltliteRecordFromClusteredKey(db, zTable, p->pKey, p->nKey,
                                      &pRec, &nRec);
  if( rc!=SQLITE_OK || nRec<=0 ){
    sqlite3_free(pRec);
    return rc!=SQLITE_OK ? rc : xChange(pCtx, p);
  }
  keyed = *p;
  if( (p->mPresent & THREE_WAY_HAS_BASE) && p->nBaseVal<=0 ){
    keyed.pBaseVal = pRec;
    keyed.nBaseVal = nRec;
  }
  if( (p->mPresent & THREE_WAY_HAS_OURS) && p->nOurVal<=0 ){
    keyed.pOurVal = pRec;
    keyed.nOurVal = nRec;
  }
  if( (p->mPresent & THREE_WAY_HAS_THEIRS) && p->nTheirVal<=0 ){
    keyed.pTheirVal = pRec;
    keyed.nTheirVal = nRec;
  }
  rc = xChange(pCtx, &keyed);
  sqlite3_free(pRec);
  return rc;
}

int mergeWalkSharedRows(
  sqlite3 *db,
  const ProllyHash *pAncRoot,
  const ProllyHash *pSideRoot,
  u8 ancFlags,
  u8 sideFlags,
  int parseMode,
  MergeSharedRowCb xRow,
  void *pCtx
){
  ChunkStore *cs = doltliteGetChunkStore(db);
  ProllyCache *pCache = doltliteGetCache(db);
  ProllyCursor ancCur, sideCur;
  DoltliteRecordInfo ancInfo, sideInfo;
  int res = 0, rc;

  if( !cs || !pCache || !pAncRoot || !pSideRoot
   || prollyHashIsEmpty(pAncRoot) || prollyHashIsEmpty(pSideRoot)
   || ((ancFlags ^ sideFlags) & PROLLY_NODE_INTKEY)!=0 ){
    return SQLITE_OK;
  }
  doltliteRecordInfoInit(&ancInfo);
  doltliteRecordInfoInit(&sideInfo);
  prollyCursorInit(&ancCur, cs, pCache, pAncRoot, ancFlags);
  prollyCursorInit(&sideCur, cs, pCache, pSideRoot, sideFlags);
  rc = prollyCursorFirst(&ancCur, &res);
  while( rc==SQLITE_OK && !res && prollyCursorIsValid(&ancCur) ){
    const u8 *pAncVal = 0, *pSideVal = 0, *pKey = 0;
    int nAncVal = 0, nSideVal = 0, nKey = 0, sideRes = 0;
    if( ancFlags & PROLLY_NODE_INTKEY ){
      rc = prollyCursorSeekInt(&sideCur, prollyCursorIntKey(&ancCur), &sideRes);
    }else{
      prollyCursorKey(&ancCur, &pKey, &nKey);
      rc = prollyCursorSeekBlob(&sideCur, pKey, nKey, &sideRes);
    }
    if( rc!=SQLITE_OK ) break;
    if( sideRes==0 && prollyCursorIsValid(&sideCur) ){
      const DoltliteRecordInfo *pAInfo = 0, *pSInfo = 0;
      rc = prollyCursorValueFull(&ancCur, &pAncVal, &nAncVal);
      if( rc==SQLITE_OK ){
        rc = prollyCursorValueFull(&sideCur, &pSideVal, &nSideVal);
      }
      if( rc!=SQLITE_OK ) break;
      if( parseMode!=MERGE_WALK_RAW ){
        doltliteRecordInfoClear(&ancInfo);
        doltliteRecordInfoClear(&sideInfo);
        if( parseMode==MERGE_WALK_PARSE_STRICT ){
          if( nAncVal>0 ) rc = doltliteParseRecordStrict(pAncVal, nAncVal, &ancInfo);
          if( rc==SQLITE_OK && nSideVal>0 ){
            rc = doltliteParseRecordStrict(pSideVal, nSideVal, &sideInfo);
          }
          if( rc!=SQLITE_OK ) break;
        }else{
          doltliteParseRecord(pAncVal, nAncVal, &ancInfo);
          doltliteParseRecord(pSideVal, nSideVal, &sideInfo);
        }
        pAInfo = &ancInfo;
        pSInfo = &sideInfo;
      }
      rc = xRow(pAncVal, nAncVal, pAInfo, pSideVal, nSideVal, pSInfo, pCtx);
      if( rc==SQLITE_DONE ){ rc = SQLITE_OK; break; }
      if( rc!=SQLITE_OK ) break;
    }
    rc = prollyCursorNext(&ancCur);
  }
  prollyCursorClose(&ancCur);
  prollyCursorClose(&sideCur);
  doltliteRecordInfoClear(&ancInfo);
  doltliteRecordInfoClear(&sideInfo);
  return rc;
}

typedef struct VirtualBaseCandidate VirtualBaseCandidate;
struct VirtualBaseCandidate {
  ProllyHash hash;
  i64 timestamp;
};

static int mergeRefFoldVirtualBase(
  sqlite3 *db, const ProllyHash *pLeft, const ProllyHash *pRight,
  int depth, ProllyHash *pOut, VirtualBaseCells **ppCells, char **pzErr
){
  DoltliteCommit left, right, base;
  DoltliteTxnState saved;
  ProllyHash ancestor, merged;
  MergePostActions act = {0};
  int nConflicts = 0, bSaved = 0, bBegan = 0;
  int rc, restoreRc;
  VirtualBaseMerge vb;
  void *pPrevVb;

  memset(&left, 0, sizeof(left));
  memset(&right, 0, sizeof(right));
  memset(&base, 0, sizeof(base));
  memset(&vb, 0, sizeof(vb));
  *ppCells = 0;
  vb.pCollect = doltliteVirtualBaseCellsNew();
  if( !vb.pCollect ) return SQLITE_NOMEM;
  rc = mergeRefVirtualBase(db, pLeft, pRight, depth+1, &ancestor,
                           &vb.pCheck, pzErr);
  if( rc==SQLITE_OK ) rc = doltliteLoadCommit(db, pLeft, &left);
  if( rc==SQLITE_OK ) rc = doltliteLoadCommit(db, pRight, &right);
  if( rc==SQLITE_OK ) rc = doltliteLoadCommit(db, &ancestor, &base);
  /* fts5 buffers writes until xSync, outside any catalog: flush the
  ** caller's into its own tree before switching away, and the fold's into
  ** the virtual base before it is hashed. */
  if( rc==SQLITE_OK ) rc = sqlite3VtabSync(db, db->pVcCommand);
  if( rc==SQLITE_OK ) rc = doltliteSaveTxnState(db, &saved);
  if( rc!=SQLITE_OK ) goto done;
  bSaved = 1;
  rc = doltliteMergeAutocommitTxnBegin(db, &bBegan);
  if( rc==SQLITE_OK ) rc = doltliteSwitchCatalog(db, &left.catalogHash);
  if( rc==SQLITE_OK ) rc = doltlitePrimeSchemaCache(db);
  if( rc==SQLITE_OK ){
    pPrevVb = doltliteSetVirtualBaseMerge(db, &vb);
    rc = doltliteMergeCatalogs(db, &base.catalogHash,
        &left.catalogHash, &right.catalogHash, &merged, &nConflicts, pzErr,
        &act.aSchema, &act.nSchema, 0, 1, &act.azReindex, &act.nReindex,
        &act.azRebuild, &act.nRebuild);
    doltliteSetVirtualBaseMerge(db, pPrevVb);
  }
  if( (rc==SQLITE_OK && nConflicts>0) || vb.bRefuse ){
    sqlite3_free(*pzErr);
    *pzErr = sqlite3_mprintf(
        "cannot merge: common ancestors conflict while building virtual merge base");
    rc = *pzErr ? SQLITE_ERROR : SQLITE_NOMEM;
  }
  if( rc==SQLITE_OK ) rc = doltliteSwitchCatalog(db, &merged);
  if( rc==SQLITE_OK ) rc = doltlitePrimeSchemaCache(db);
  if( rc==SQLITE_OK ){
    rc = doltliteApplyPostMergeCatalogActions(db, &base.catalogHash,
        &right.catalogHash, &merged, act.aSchema, act.nSchema,
        act.azReindex, act.nReindex, act.azRebuild, act.nRebuild, 0, pzErr);
  }
  if( rc==SQLITE_OK ) rc = sqlite3VtabSync(db, db->pVcCommand);
  if( rc==SQLITE_OK ) rc = doltliteFlushCatalogToHash(db, &merged);
  if( rc==SQLITE_OK ){
    i64 timestamp = left.timestamp>right.timestamp
        ? left.timestamp : right.timestamp;
    rc = doltliteCreateAndStoreCommitWithTime(db, pLeft, &merged,
        "virtual merge base", "DoltLite", "virtual-merge-base@dolthub.com",
        pRight, 1, 1, timestamp, pOut);
  }
done:
  doltliteVirtualBaseCellsFree(vb.pCheck);
  mergePostActionsClear(&act);
  if( bSaved ){
    restoreRc = doltliteRestoreTxnState(db, &saved);
    doltliteTxnStateClear(&saved);
    if( restoreRc!=SQLITE_OK ) rc = restoreRc;
    /* Restore clears the parsed schema. The caller's merge binds secondary
    ** indexes from it, so reload it before returning. */
    else if( rc==SQLITE_OK ) rc = doltlitePrimeSchemaCache(db);
    rc = doltliteMergeAutocommitTxnEnd(db, bBegan, rc);
  }
  if( rc==SQLITE_OK ){
    *ppCells = vb.pCollect;
    vb.pCollect = 0;
  }
  doltliteVirtualBaseCellsFree(vb.pCollect);
  doltliteCommitClear(&left);
  doltliteCommitClear(&right);
  doltliteCommitClear(&base);
  return rc;
}

int mergeRefVirtualBase(
  sqlite3 *db, const ProllyHash *pLeft, const ProllyHash *pRight,
  int depth, ProllyHash *pBase, VirtualBaseCells **ppCells, char **pzErr
){
  ProllyHash *aBase = 0;
  VirtualBaseCandidate *aCandidate = 0;
  int nBase = 0, i, rc;

  *ppCells = 0;
  if( depth>128 ){
    *pzErr = sqlite3_mprintf("cannot merge: virtual merge base recursion limit");
    return *pzErr ? SQLITE_ERROR : SQLITE_NOMEM;
  }
  rc = doltliteFindAncestors(db, pLeft, pRight, &aBase, &nBase);
  if( rc!=SQLITE_OK ) goto done;
  if( nBase==1 ){
    *pBase = aBase[0];
    goto done;
  }
  aCandidate = sqlite3_malloc64((sqlite3_uint64)nBase*sizeof(*aCandidate));
  if( !aCandidate ){ rc = SQLITE_NOMEM; goto done; }
  for(i=0; i<nBase; i++){
    DoltliteCommit commit;
    VirtualBaseCandidate candidate;
    int j;
    memset(&commit, 0, sizeof(commit));
    rc = doltliteLoadCommit(db, &aBase[i], &commit);
    if( rc!=SQLITE_OK ) goto done;
    candidate.hash = aBase[i];
    candidate.timestamp = commit.timestamp*1000 + commit.iMillis;
    doltliteCommitClear(&commit);
    for(j=i; j>0; j--){
      if( aCandidate[j-1].timestamp<candidate.timestamp
       || (aCandidate[j-1].timestamp==candidate.timestamp
           && prollyHashCompare(&aCandidate[j-1].hash, &candidate.hash)<0) ){
        break;
      }
      aCandidate[j] = aCandidate[j-1];
    }
    aCandidate[j] = candidate;
  }
  *pBase = aCandidate[0].hash;
  for(i=1; i<nBase && rc==SQLITE_OK; i++){
    ProllyHash merged;
    VirtualBaseCells *pFold = 0;
    rc = mergeRefFoldVirtualBase(db, pBase, &aCandidate[i].hash,
                                depth, &merged, &pFold, pzErr);
    if( rc==SQLITE_OK ) rc = doltliteVirtualBaseCellsAdd(ppCells, pFold);
    if( rc==SQLITE_OK ) *pBase = merged;
  }
done:
  if( rc!=SQLITE_OK ){
    doltliteVirtualBaseCellsFree(*ppCells);
    *ppCells = 0;
  }
  sqlite3_free(aBase);
  sqlite3_free(aCandidate);
  return rc;
}

#endif
