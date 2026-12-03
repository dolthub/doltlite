#ifdef DOLTLITE_PROLLY

#include "prolly_btree_int.h"

static void btreeTakeCatalogCache(Btree *p, u8 **ppData, int nData,
                                  const ProllyHash *pHash){
  sqlite3_free(p->pCatalogCache);
  p->pCatalogCache = *ppData;
  *ppData = 0;
  p->nCatalogCache = nData;
  if( pHash ){
    p->catalogCacheHash = *pHash;
  }else{
    memset(&p->catalogCacheHash, 0, sizeof(p->catalogCacheHash));
  }
}

static int findITableIndex(const void *a, int n, int stride, Pgno iTable);
static int restoreFromCommitted(Btree *p);
static void btreeDiscardAllSavepoints(Btree *p);

void freeSavepointTables(struct SavepointTableState *pState){
  sqlite3_free(pState->zBranch);
  pState->zBranch = 0;
  if( pState->bRefs ){
    chunkStoreDiscardRefsSnapshot(&pState->refs);
    pState->bRefs = 0;
  }
  csFreeSequenceArray(pState->aSequences, pState->nSequences);
  pState->aSequences = 0;
  pState->nSequences = 0;
  pState->bSequences = 0;
  sqlite3_free(pState->zRebaseOrigBranch);
  pState->zRebaseOrigBranch = 0;
  sqlite3_free(pState->zRebaseReturnBranch);
  pState->zRebaseReturnBranch = 0;
  if( pState->aCatalogSnapshot ){
    int i;
    for(i=0; i<pState->nTables; i++){
      sqlite3_free(pState->aCatalogSnapshot[i].zName);
    }
    sqlite3_free(pState->aCatalogSnapshot);
    pState->aCatalogSnapshot = 0;
    pState->bCatalogSnapshot = 0;
  }
  if( pState->aPendingSnapshot ){
    int i;
    for(i=0; i<pState->nPendingSnapshot; i++){
      if( pState->aPendingSnapshot[i].pPending ){
        prollyMutMapFree(pState->aPendingSnapshot[i].pPending);
        sqlite3_free(pState->aPendingSnapshot[i].pPending);
      }
    }
    sqlite3_free(pState->aPendingSnapshot);
    pState->aPendingSnapshot = 0;
    pState->nPendingSnapshot = 0;
    pState->nPendingSnapshotAlloc = 0;
  }
  if( pState->aTables ){
    int i;
    for(i=0; i<pState->nTables; i++){
      if( pState->aTables[i].pPending ){
        prollyMutMapFree(pState->aTables[i].pPending);
        sqlite3_free(pState->aTables[i].pPending);
      }
    }
    sqlite3_free(pState->aTables);
    pState->aTables = 0;
  }
  memset(&pState->vc, 0, sizeof(pState->vc));
  pState->isRebasing = 0;
  pState->bSchemaChangedTxn = 0;
  pState->bMasterRootChangedTxn = 0;
  memset(&pState->preRebaseWorkingCat, 0, sizeof(pState->preRebaseWorkingCat));
  memset(&pState->rebaseOntoCommit, 0, sizeof(pState->rebaseOntoCommit));
  memset(&pState->rebaseEditCommit, 0, sizeof(pState->rebaseEditCommit));
}

static int captureSavepointCatalogSnapshot(
  Btree *pBtree,
  struct SavepointTableState *pState
){
  int i;
  int n = pBtree->cat.n;
  SavepointCatalogEntry *aSnapshot = 0;

  if( n<=0 ) return SQLITE_OK;
  aSnapshot = sqlite3_malloc64((sqlite3_uint64)n * sizeof(SavepointCatalogEntry));
  if( !aSnapshot ) return SQLITE_NOMEM;
  memset(aSnapshot, 0, (size_t)n * sizeof(SavepointCatalogEntry));

  for(i=0; i<n; i++){
    struct TableEntry *pSrc = &pBtree->cat.a[i];
    SavepointCatalogEntry *pDst = &aSnapshot[i];
    pDst->iTable = pSrc->iTable;
    pDst->root = pSrc->root;
    pDst->schemaHash = pSrc->schemaHash;
    pDst->flags = pSrc->flags;
    pDst->pendingFlushSeekEdits = pSrc->pendingFlushSeekEdits;
    pDst->tableRootKnown = pSrc->tableRootKnown;
    pDst->isTableRoot = pSrc->isTableRoot;
    if( pSrc->zName ){
      pDst->zName = sqlite3_mprintf("%s", pSrc->zName);
      if( !pDst->zName ){
        int j;
        for(j=0; j<=i; j++){
          sqlite3_free(aSnapshot[j].zName);
        }
        sqlite3_free(aSnapshot);
        return SQLITE_NOMEM;
      }
    }
  }

  pState->aCatalogSnapshot = aSnapshot;
  pState->bCatalogSnapshot = 1;
  pState->nTables = n;
  return SQLITE_OK;
}

static int captureSavepointSessionState(
  Btree *pBtree,
  struct SavepointTableState *pState
){
  char *zOrigBranch = 0;
  char *zReturnBranch = 0;
  if( pBtree->zRebaseOrigBranch ){
    zOrigBranch = sqlite3_mprintf("%s", pBtree->zRebaseOrigBranch);
    if( !zOrigBranch ) return SQLITE_NOMEM;
  }
  if( pBtree->zRebaseReturnBranch ){
    zReturnBranch = sqlite3_mprintf("%s", pBtree->zRebaseReturnBranch);
    if( !zReturnBranch ){
      sqlite3_free(zOrigBranch);
      return SQLITE_NOMEM;
    }
  }
  {
    int rc = csCopySequences(pBtree->pBt->pStore, &pState->aSequences,
                             &pState->nSequences);
    if( rc!=SQLITE_OK ){
      sqlite3_free(zOrigBranch);
      sqlite3_free(zReturnBranch);
      return rc;
    }
    pState->bSequences = 1;
  }
  pState->iNextTable = pBtree->cat.iNextTable;
  pState->iLargestRootPage = pBtree->aMeta[BTREE_LARGEST_ROOT_PAGE];
  memcpy(pState->aMeta, pBtree->aMeta, sizeof(pState->aMeta));
  pState->vc = pBtree->vc;
  pState->isRebasing = pBtree->isRebasing;
  pState->preRebaseWorkingCat = pBtree->preRebaseWorkingCat;
  pState->rebaseOntoCommit = pBtree->rebaseOntoCommit;
  pState->rebaseEditCommit = pBtree->rebaseEditCommit;
  pState->zRebaseOrigBranch = zOrigBranch;
  pState->zRebaseReturnBranch = zReturnBranch;
  return SQLITE_OK;
}

static void restoreSavepointSessionState(
  Btree *pBtree,
  struct SavepointTableState *pState
){
  if( pState->bSequences ){
    csInstallSequences(pBtree->pBt->pStore, pState->aSequences,
                       pState->nSequences);
    pState->aSequences = 0;
    pState->nSequences = 0;
    pState->bSequences = 0;
  }
  pBtree->vc = pState->vc;
  memcpy(pBtree->aMeta, pState->aMeta, sizeof(pBtree->aMeta));
  pBtree->aMeta[BTREE_LARGEST_ROOT_PAGE] = pState->iLargestRootPage;
  pBtree->isRebasing = pState->isRebasing;
  pBtree->preRebaseWorkingCat = pState->preRebaseWorkingCat;
  pBtree->rebaseOntoCommit = pState->rebaseOntoCommit;
  pBtree->rebaseEditCommit = pState->rebaseEditCommit;
  sqlite3_free(pBtree->zRebaseOrigBranch);
  pBtree->zRebaseOrigBranch = pState->zRebaseOrigBranch;
  pState->zRebaseOrigBranch = 0;
  sqlite3_free(pBtree->zRebaseReturnBranch);
  pBtree->zRebaseReturnBranch = pState->zRebaseReturnBranch;
  pState->zRebaseReturnBranch = 0;
}

static int captureSavepointTables(
  Btree *pBtree,
  struct SavepointTableState *pState
){
  int k;
  int rc;
  if( pState->bTablesCaptured ) return SQLITE_OK;
  if( pState->aCatalogSnapshot ){
    for(k=0; k<pState->nTables; k++){
      sqlite3_free(pState->aCatalogSnapshot[k].zName);
    }
    sqlite3_free(pState->aCatalogSnapshot);
    pState->aCatalogSnapshot = 0;
    pState->bCatalogSnapshot = 0;
  }
  /* Snapshot live entries: the commit serializer renumbers iTable. */
  rc = captureSavepointCatalogSnapshot(pBtree, pState);
  if( rc!=SQLITE_OK ) return rc;
  if( pBtree->cat.n<=0 ){
    pState->bTablesCaptured = 1;
    return SQLITE_OK;
  }
  pState->aTables = sqlite3_malloc(
      pBtree->cat.n * (int)sizeof(SavepointTableEntry));
  if( !pState->aTables ){
    if( pState->aCatalogSnapshot ){
      for(k=0; k<pBtree->cat.n; k++){
        sqlite3_free(pState->aCatalogSnapshot[k].zName);
      }
      sqlite3_free(pState->aCatalogSnapshot);
      pState->aCatalogSnapshot = 0;
      pState->bCatalogSnapshot = 0;
    }
    return SQLITE_NOMEM;
  }
  for(k=0; k<pBtree->cat.n; k++){
    pState->aTables[k].iTable = pBtree->cat.a[k].iTable;
    pState->aTables[k].pendingFlushSeekEdits =
        pBtree->cat.a[k].pendingFlushSeekEdits;
    pState->aTables[k].pPending = 0;
  }
  pState->nTables = pBtree->cat.n;
  pState->bTablesCaptured = 1;
  return SQLITE_OK;
}

static int ensureSavepointTablesCaptured(
  Btree *pBtree,
  struct SavepointTableState *pState
){
  if( pState->bTablesCaptured ) return SQLITE_OK;
  return captureSavepointTables(pBtree, pState);
}

int ensureStatementSavepointsCaptured(Btree *pBtree){
  int i;
  assert( pBtree!=0 );
  assert( pBtree->nSavepoint==0 || pBtree->aSavepointTables!=0 );
  for(i=0; i<pBtree->nSavepoint; i++){
    struct SavepointTableState *pState = &pBtree->aSavepointTables[i];
    if( pState->bStatement && !pState->bTablesCaptured ){
      int rc = ensureSavepointTablesCaptured(pBtree, pState);
      if( rc!=SQLITE_OK ) return rc;
    }
  }
  return SQLITE_OK;
}

static void pushSavepointOnMutMaps(Btree *pBtree, int level){
  int k;
  assert( pBtree!=0 );
  assert( level>=0 );
  for(k=0; k<pBtree->cat.n; k++){
    ProllyMutMap *pMap = (ProllyMutMap*)pBtree->cat.a[k].pPending;
    if( pMap ) prollyMutMapPushSavepoint(pMap, level);
  }
}

static int savepointSameBranch(const char *zA, const char *zB){
  if( !zA ) zA = "main";
  if( !zB ) zB = "main";
  return strcmp(zA, zB)==0;
}

static int findPendingSnapshotIndex(
  struct SavepointTableState *pState,
  Pgno iTable
){
  int i;
  for(i=0; i<pState->nPendingSnapshot; i++){
    if( pState->aPendingSnapshot[i].iTable==iTable ){
      return i;
    }
  }
  return -1;
}

static ProllyMutMap *findPendingSnapshot(Btree *pBtree, int iFromSavepoint,
                                          Pgno iTable, const char *zBranch,
                                          int *piSavepoint, int *piSnapshot){
  int i;
  if( piSavepoint ) *piSavepoint = -1;
  if( piSnapshot ) *piSnapshot = -1;
  for(i=iFromSavepoint; i<pBtree->nSavepoint; i++){
    struct SavepointTableState *pState = &pBtree->aSavepointTables[i];
    int j;
    if( !pState->aPendingSnapshot ) continue;
    if( !savepointSameBranch(pState->zBranch, zBranch) ) continue;
    j = findPendingSnapshotIndex(pState, iTable);
    if( j >= 0 ){
      if( piSavepoint ) *piSavepoint = i;
      if( piSnapshot ) *piSnapshot = j;
      return pState->aPendingSnapshot[j].pPending;
    }
  }
  return 0;
}

static int allocEmptyPendingLike(ProllyMutMap *pSrc, ProllyMutMap **ppOut){
  ProllyMutMap *pNew;
  int rc;
  *ppOut = 0;
  pNew = sqlite3_malloc(sizeof(ProllyMutMap));
  if( !pNew ) return SQLITE_NOMEM;
  rc = prollyMutMapInitMode(pNew, pSrc->isIntKey, pSrc->keepSorted);
  if( rc!=SQLITE_OK ){
    sqlite3_free(pNew);
    return rc;
  }
  pNew->currentSavepointLevel = pSrc->currentSavepointLevel;
  pNew->pStats = pSrc->pStats;
  *ppOut = pNew;
  return SQLITE_OK;
}

static int appendPendingSnapshot(
  struct SavepointTableState *pState,
  Pgno iTable,
  ProllyMutMap *pPending
){
  if( pState->nPendingSnapshot >= pState->nPendingSnapshotAlloc ){
    i64 nNew = pState->nPendingSnapshotAlloc
                 ? (i64)pState->nPendingSnapshotAlloc * 2 : (i64)4;
    SavepointPendingSnapshot *aNew;
    if( nNew > (i64)0x7fffffff/(i64)sizeof(SavepointPendingSnapshot) ){
      return SQLITE_NOMEM;
    }
    aNew = sqlite3_realloc(pState->aPendingSnapshot,
        (int)(nNew * (i64)sizeof(SavepointPendingSnapshot)));
    if( !aNew ) return SQLITE_NOMEM;
    pState->aPendingSnapshot = aNew;
    pState->nPendingSnapshotAlloc = (int)nNew;
  }
  pState->aPendingSnapshot[pState->nPendingSnapshot].iTable = iTable;
  pState->aPendingSnapshot[pState->nPendingSnapshot].pPending = pPending;
  pState->nPendingSnapshot++;
  return SQLITE_OK;
}

static int inheritPendingSnapshots(
  struct SavepointTableState *pParent,
  struct SavepointTableState *pChild
){
  int i;
  if( !pParent || !pChild ) return SQLITE_OK;
  if( !savepointSameBranch(pParent->zBranch, pChild->zBranch) ){
    for(i=0; i<pChild->nPendingSnapshot; i++){
      SavepointPendingSnapshot *pSnap = &pChild->aPendingSnapshot[i];
      if( pSnap->pPending ){
        prollyMutMapFree(pSnap->pPending);
        sqlite3_free(pSnap->pPending);
        pSnap->pPending = 0;
      }
    }
    return SQLITE_OK;
  }
  for(i=0; i<pChild->nPendingSnapshot; i++){
    SavepointPendingSnapshot *pSnap = &pChild->aPendingSnapshot[i];
    int iParent;
    if( !pSnap->pPending ) continue;
    iParent = findITableIndex(pParent->aTables, pParent->nTables,
                              (int)sizeof(pParent->aTables[0]), pSnap->iTable);
    if( iParent < 0
     || (pParent->bCatalogSnapshot
         && pSnap->pPending->isIntKey
            != ((pParent->aCatalogSnapshot[iParent].flags & PROLLY_NODE_INTKEY)!=0)) ){
      prollyMutMapFree(pSnap->pPending);
      sqlite3_free(pSnap->pPending);
      pSnap->pPending = 0;
      continue;
    }
    if( findPendingSnapshotIndex(pParent, pSnap->iTable) >= 0 ){
      prollyMutMapFree(pSnap->pPending);
      sqlite3_free(pSnap->pPending);
      pSnap->pPending = 0;
      continue;
    }
    if( appendPendingSnapshot(pParent, pSnap->iTable, pSnap->pPending)!=SQLITE_OK ){
      return SQLITE_NOMEM;
    }
    pSnap->pPending = 0;
  }
  return SQLITE_OK;
}

static int rollbackMutMapsToSavepoint(Btree *pBtree, int level,
                                       int iFromSavepoint){
  int k, rc;
  doltliteBtreeDropOrderMemos(pBtree);
  for(k=0; k<pBtree->cat.n; k++){
    struct TableEntry *pTE = &pBtree->cat.a[k];
    ProllyMutMap *pMap = (ProllyMutMap*)pTE->pPending;
    int iSavepoint = -1;
    int iSnapshot = -1;
    int bIntKey = (pTE->flags & PROLLY_NODE_INTKEY) != 0;
    ProllyMutMap *pSnap = findPendingSnapshot(pBtree, iFromSavepoint,
                                               pTE->iTable, pBtree->zBranch,
                                               &iSavepoint, &iSnapshot);
    if( pSnap ){
      assert( pSnap->isIntKey == bIntKey );
      if( pSnap->isIntKey != bIntKey ){
        pBtree->aSavepointTables[iSavepoint].aPendingSnapshot[iSnapshot].pPending = 0;
        prollyMutMapFree(pSnap);
        sqlite3_free(pSnap);
        if( pMap ){
          assert( pMap->isIntKey == bIntKey );
          rc = prollyMutMapRollbackToSavepoint(pMap, level);
          if( rc!=SQLITE_OK ) return rc;
        }
        continue;
      }
      if( pMap ){
        prollyMutMapFree(pMap);
        sqlite3_free(pMap);
      }
      pTE->pPending = pSnap;
      pBtree->aSavepointTables[iSavepoint].aPendingSnapshot[iSnapshot].pPending = 0;
      rc = prollyMutMapRollbackToSavepoint(pSnap, level);
      if( rc!=SQLITE_OK ) return rc;
    }else if( pMap ){
      assert( pMap->isIntKey == bIntKey );
      rc = prollyMutMapRollbackToSavepoint(pMap, level);
      if( rc!=SQLITE_OK ) return rc;
    }
  }
  return SQLITE_OK;
}

static void releaseMutMapsToSavepoint(Btree *pBtree, int level){
  int k;
  for(k=0; k<pBtree->cat.n; k++){
    ProllyMutMap *pMap = (ProllyMutMap*)pBtree->cat.a[k].pPending;
    if( pMap ) prollyMutMapReleaseSavepoint(pMap, level);
  }
}

/* Move a flushed map into the savepoint snapshot; rollback restores it. */
int snapshotPendingForFlush(Btree *pBtree, Pgno iTable,
                                   ProllyMutMap **ppPending,
                                   ProllyMutMap **ppFlushMap,
                                   int *pCaptured){
  int i;
  int rc;
  ProllyMutMap *pPending;
  if( pCaptured ) *pCaptured = 0;
  if( !ppFlushMap ) return SQLITE_MISUSE;
  *ppFlushMap = 0;
  if( !pBtree || !ppPending || !*ppPending ) return SQLITE_OK;
  assert( pBtree->inTrans==TRANS_WRITE );
  pPending = *ppPending;
  *ppFlushMap = pPending;
  if( pBtree->nSavepoint <= 0 ) return SQLITE_OK;
  if( prollyMutMapIsEmpty(pPending) ) return SQLITE_OK;

  rc = ensureStatementSavepointsCaptured(pBtree);
  if( rc!=SQLITE_OK ) return rc;

  for(i = pBtree->nSavepoint - 1; i >= 0; i--){
    struct SavepointTableState *pState = &pBtree->aSavepointTables[i];
    int j;
    if( !savepointSameBranch(pState->zBranch, pBtree->zBranch) ) continue;
    j = findITableIndex(pState->aTables, pState->nTables,
                        (int)sizeof(pState->aTables[0]), iTable);
    if( j < 0 ) continue;
    if( pState->bCatalogSnapshot
     && pPending->isIntKey
        != ((pState->aCatalogSnapshot[j].flags & PROLLY_NODE_INTKEY)!=0) ){
      continue;
    }
    if( findPendingSnapshotIndex(pState, iTable) >= 0 ) return SQLITE_OK;
    {
      ProllyMutMap *pNewPending = 0;
      rc = allocEmptyPendingLike(pPending, &pNewPending);
      if( rc!=SQLITE_OK ) return rc;
      rc = appendPendingSnapshot(pState, iTable, pPending);
      if( rc!=SQLITE_OK ){
        prollyMutMapFree(pNewPending);
        sqlite3_free(pNewPending);
        return rc;
      }
      *ppPending = pNewPending;
      if( pCaptured ) *pCaptured = 1;
    }
    return SQLITE_OK;
  }
  return SQLITE_OK;
}

void undoSnapshotPendingForFlush(Btree *pBtree, Pgno iTable,
                                 ProllyMutMap **ppPending,
                                 ProllyMutMap *pFlushMap){
  int i;
  assert( pBtree!=0 && ppPending!=0 && pFlushMap!=0 );
  for(i = pBtree->nSavepoint - 1; i >= 0; i--){
    struct SavepointTableState *pState = &pBtree->aSavepointTables[i];
    int j = findPendingSnapshotIndex(pState, iTable);
    if( j >= 0 && pState->aPendingSnapshot[j].pPending==pFlushMap ){
      pState->nPendingSnapshot--;
      if( j < pState->nPendingSnapshot ){
        pState->aPendingSnapshot[j] =
            pState->aPendingSnapshot[pState->nPendingSnapshot];
      }
      break;
    }
  }
  if( *ppPending && *ppPending!=pFlushMap ){
    prollyMutMapFree(*ppPending);
    sqlite3_free(*ppPending);
  }
  *ppPending = pFlushMap;
}

static int findITableIndex(
  const void *a,
  int n,
  int stride,
  Pgno iTable
){
  const unsigned char *p = (const unsigned char*)a;
  int lo = 0;
  int hi = n;
  if( !a || n<=0 || stride<=0 ) return -1;
  while( lo < hi ){
    int mid = lo + ((hi - lo) / 2);
    Pgno midTable = *(const Pgno*)(p + (size_t)mid * (size_t)stride);
    if( midTable==iTable ){
      return mid;
    }
    if( midTable < iTable ){
      lo = mid + 1;
    }else{
      hi = mid;
    }
  }
  return -1;
}

static int restoreTablesFromSavepoint(
  Btree *pBtree,
  struct SavepointTableState *pState
){
  int k;
  int rc;
  struct TableEntry *aCurrent = pBtree->cat.a;
  int nCurrent = pBtree->cat.n;
  int bRestoredCatalogInPlace = 0;
  int bSameBranch = savepointSameBranch(pBtree->zBranch, pState->zBranch);

  if( pState->nTables>0 ){
    if( pBtree->cat.nAlloc < pState->nTables ){
      struct TableEntry *aNew = sqlite3_realloc(
          pBtree->cat.a, pState->nTables * (int)sizeof(struct TableEntry));
      if( !aNew ){
        return SQLITE_NOMEM;
      }
      pBtree->cat.a = aNew;
      pBtree->cat.nAlloc = pState->nTables;
      aCurrent = pBtree->cat.a;
    }
  }

  for(k=0; k<nCurrent; k++){
    ProllyMutMap *pMap = aCurrent[k].pPending;
    int iSaved;
    if( !pMap ){
      continue;
    }
    iSaved = bSameBranch
        ? findITableIndex(pState->aTables, pState->nTables,
                          (int)sizeof(pState->aTables[0]), aCurrent[k].iTable)
        : -1;
    if( iSaved>=0
     && (!pState->bCatalogSnapshot
         || pMap->isIntKey
            == ((pState->aCatalogSnapshot[iSaved].flags & PROLLY_NODE_INTKEY)!=0)) ){
      pState->aTables[iSaved].pPending = pMap;
    }else{
      prollyMutMapFree(pMap);
      sqlite3_free(pMap);
    }
    aCurrent[k].pPending = 0;
  }

  if( pState->bCatalogSnapshot ){
    if( pBtree->cat.n==pState->nTables ){
      int bSameShape = 1;
      for(k=0; k<pState->nTables; k++){
        if( pBtree->cat.a[k].iTable!=pState->aCatalogSnapshot[k].iTable
         || (pBtree->cat.a[k].zName==0)!=(pState->aCatalogSnapshot[k].zName==0)
         || (pBtree->cat.a[k].zName
             && strcmp(pBtree->cat.a[k].zName,
                       pState->aCatalogSnapshot[k].zName)!=0) ){
          bSameShape = 0;
          break;
        }
      }
      if( bSameShape ){
        for(k=0; k<pState->nTables; k++){
          struct TableEntry *pDst = &pBtree->cat.a[k];
          SavepointCatalogEntry *pSrc = &pState->aCatalogSnapshot[k];
          pDst->root = pSrc->root;
          pDst->schemaHash = pSrc->schemaHash;
          pDst->flags = pSrc->flags;
          pDst->pendingFlushSeekEdits = pSrc->pendingFlushSeekEdits;
          pDst->tableRootKnown = pSrc->tableRootKnown;
          pDst->isTableRoot = pSrc->isTableRoot;
        }
        bRestoredCatalogInPlace = 1;
      }
    }
    if( !bRestoredCatalogInPlace ){
      btreeFreeCatalogTables(pBtree);
      initDefaultMeta(pBtree);
      if( pState->nTables>0 ){
        if( pBtree->cat.nAlloc < pState->nTables ){
          struct TableEntry *aNew = sqlite3_realloc(
              pBtree->cat.a, pState->nTables * (int)sizeof(struct TableEntry));
          if( !aNew ){
            return SQLITE_NOMEM;
          }
          pBtree->cat.a = aNew;
          pBtree->cat.nAlloc = pState->nTables;
        }
        memset(pBtree->cat.a, 0, pState->nTables * sizeof(struct TableEntry));
        for(k=0; k<pState->nTables; k++){
          struct TableEntry *pDst = &pBtree->cat.a[k];
          SavepointCatalogEntry *pSrc = &pState->aCatalogSnapshot[k];
          pDst->iTable = pSrc->iTable;
          pDst->root = pSrc->root;
          pDst->schemaHash = pSrc->schemaHash;
          pDst->flags = pSrc->flags;
          pDst->pendingFlushSeekEdits = pSrc->pendingFlushSeekEdits;
          pDst->tableRootKnown = pSrc->tableRootKnown;
          pDst->isTableRoot = pSrc->isTableRoot;
          if( pSrc->zName ){
            pDst->zName = sqlite3_mprintf("%s", pSrc->zName);
            if( !pDst->zName ){
              pBtree->cat.n = k;
              btreeFreeCatalogTables(pBtree);
              initDefaultMeta(pBtree);
              return SQLITE_NOMEM;
            }
          }
        }
      }
      pBtree->cat.n = pState->nTables;
    }
    pBtree->cat.iNextTable = pState->iNextTable;
  }else{
    btreeFreeCatalogTables(pBtree);
    initDefaultMeta(pBtree);
    pBtree->cat.iNextTable = 2;
  }

  if( pState->nTables>0 ){
    for(k=0; k<pState->nTables; k++){
      int idx = findITableIndex(
          pBtree->cat.a, pBtree->cat.n,
          (int)sizeof(pBtree->cat.a[0]), pState->aTables[k].iTable);
      if( idx < 0 ){
        return SQLITE_CORRUPT;
      }
      pBtree->cat.a[idx].pendingFlushSeekEdits =
          pState->aTables[k].pendingFlushSeekEdits;
      if( pState->aTables[k].pPending==0 ){
        int iThis = (int)(pState - pBtree->aSavepointTables);
        int iSp = -1, iSnap = -1;
        ProllyMutMap *pSnap = findPendingSnapshot(
            pBtree, iThis, pState->aTables[k].iTable, pState->zBranch,
            &iSp, &iSnap);
        if( pSnap ){
          int bIntKey = (pBtree->cat.a[idx].flags & PROLLY_NODE_INTKEY) != 0;
          pBtree->aSavepointTables[iSp].aPendingSnapshot[iSnap].pPending = 0;
          assert( pSnap->isIntKey == bIntKey );
          if( pSnap->isIntKey != bIntKey ){
            prollyMutMapFree(pSnap);
            sqlite3_free(pSnap);
          }else{
            rc = prollyMutMapRollbackToSavepoint(pSnap, iThis + 1);
            if( rc!=SQLITE_OK ){
              prollyMutMapFree(pSnap);
              sqlite3_free(pSnap);
              return rc;
            }
            pState->aTables[k].pPending = pSnap;
          }
        }
      }
      if( pState->aTables[k].pPending ){
        assert( ((ProllyMutMap*)pState->aTables[k].pPending)->isIntKey
                == ((pBtree->cat.a[idx].flags & PROLLY_NODE_INTKEY)!=0) );
      }
      pBtree->cat.a[idx].pPending = pState->aTables[k].pPending;
      pState->aTables[k].pPending = 0;
    }
  }

  pBtree->cat.iNextTable = pState->iNextTable;
  return SQLITE_OK;
}

int pushSavepoint(Btree *pBtree, int bStatement){
  struct SavepointTableState *pState;
  int rc;

  assert( pBtree!=0 );
  PROLLY_ASSERT_WRITE_TXN(pBtree);
  if( pBtree->nSavepoint>=pBtree->nSavepointAlloc ){
    i64 nNew = pBtree->nSavepointAlloc
                 ? (i64)pBtree->nSavepointAlloc * 2 : (i64)8;
    struct SavepointTableState *aNewT;
    if( nNew > (i64)0x7fffffff/(i64)sizeof(struct SavepointTableState) ){
      return SQLITE_NOMEM;
    }
    aNewT = sqlite3_realloc(pBtree->aSavepointTables,
        (int)(nNew * (i64)sizeof(struct SavepointTableState)));
    if( !aNewT ) return SQLITE_NOMEM;
    pBtree->aSavepointTables = aNewT;
    pBtree->nSavepointAlloc = (int)nNew;
  }

  pState = &pBtree->aSavepointTables[pBtree->nSavepoint];
  pState->aTables = 0;
  pState->aCatalogSnapshot = 0;
  pState->bCatalogSnapshot = 0;
  pState->aSequences = 0;
  pState->nSequences = 0;
  pState->bSequences = 0;
  pState->aPendingSnapshot = 0;
  pState->nPendingSnapshot = 0;
  pState->nPendingSnapshotAlloc = 0;
  pState->bStatement = (u8)bStatement;
  pState->bTablesCaptured = 0;
  pState->bSchemaChangedTxn = pBtree->bSchemaChangedTxn;
  pState->bMasterRootChangedTxn = pBtree->bMasterRootChangedTxn;
  pState->bTxnWrote = pBtree->bTxnWrote;
  pState->nTables = 0;
  pState->iLargestRootPage = 0;
  pState->isRebasing = 0;
  memset(&pState->preRebaseWorkingCat, 0, sizeof(pState->preRebaseWorkingCat));
  memset(&pState->rebaseOntoCommit, 0, sizeof(pState->rebaseOntoCommit));
  memset(&pState->rebaseEditCommit, 0, sizeof(pState->rebaseEditCommit));
  pState->zRebaseOrigBranch = 0;
  pState->zRebaseReturnBranch = 0;
  pState->bRefs = 0;
  pState->zBranch = sqlite3_mprintf("%s",
      pBtree->zBranch ? pBtree->zBranch : "main");
  if( !pState->zBranch ) return SQLITE_NOMEM;
  rc = captureSavepointSessionState(pBtree, pState);
  if( rc!=SQLITE_OK ){
    freeSavepointTables(pState);
    return rc;
  }
  if( !bStatement ){
    rc = captureSavepointTables(pBtree, pState);
    if( rc!=SQLITE_OK ){
      freeSavepointTables(pState);
      return rc;
    }
  }

  pBtree->nSavepoint++;
  pushSavepointOnMutMaps(pBtree, pBtree->nSavepoint);
  assert( pBtree->nSavepoint<=pBtree->nSavepointAlloc );
  return SQLITE_OK;
}


static void btreeUnpinSnapshot(BtShared *pBt);
static void commitJoinedForget(Btree *p);

static int btreeStoreSiblingReadOnly(BtShared *pBt){
  sqlite3 *db = pBt->db;
  int bRead = 0;
  int i;
  for(i=0; db && i<db->nDb; i++){
    Btree *q = db->aDb[i].pBt;
    if( !q || !q->pBt || q->pBt==pBt || q->pBt->pStore!=pBt->pStore ) continue;
    if( q->inTrans==TRANS_WRITE ) return 0;
    if( q->inTrans==TRANS_READ ) bRead = 1;
  }
  return bRead;
}

/* The refresh that adopted a peer's refs spent the change signal the
** store's other views would have reloaded on. */
static void btreeMarkStaleSiblings(BtShared *pBt){
  sqlite3 *db = pBt->db;
  int i;
  for(i=0; db && i<db->nDb; i++){
    Btree *q = db->aDb[i].pBt;
    const char *zBranch;
    ProllyHash tip;
    if( !q || !q->pBt || q->pBt==pBt || q->pBt->pStore!=pBt->pStore
     || q->isDetached ) continue;
    zBranch = q->zBranch ? q->zBranch : "main";
    if( (chunkStoreFindBranch(pBt->pStore, zBranch, &tip)==SQLITE_OK
         && prollyHashCompare(&tip, &q->headCommit)!=0)
     || chunkStoreWorkingSetMovedFromBasis(pBt->pStore, zBranch) ){
      q->iLoadedWorkingStateVersion = q->pBt->iWorkingStateVersion - 1;
    }
  }
}

int prollyBtreeBeginTrans(Btree *p, int wrFlag, int *pSchemaVersion){
  BtShared *pBt = p->pBt;
  int rc;

  doltliteBtreeSyncPresence(p);
  p->bBeginTransBranchMissing = 0;
  p->bReadBranchMissing = 0;
  if( pSchemaVersion ){
    *pSchemaVersion = (int)p->aMeta[BTREE_SCHEMA_VERSION];
  }

  /* A restored byte does not change the file size. Reload before the
  ** not-a-database refusal so the repaired image is the one we judge. */
  if( pBt->pStore->bDamageFinger && p->inTrans==TRANS_NONE ){
    rc = btreeRefreshFromDisk(p);
    if( rc!=SQLITE_OK ) return rc;
    if( pSchemaVersion ){
      *pSchemaVersion = (int)p->aMeta[BTREE_SCHEMA_VERSION];
    }
  }

  /* Open succeeds on garbage (stock timing); first use is SQLITE_NOTADB. */
  if( pBt->pStore->notADatabase ) return SQLITE_NOTADB;

  if( p->bDeferredOpen ){
    rc = doltliteBtreeHydrateDeferred(p);
    if( rc!=SQLITE_OK ) return rc;
    if( pSchemaVersion ){
      *pSchemaVersion = (int)p->aMeta[BTREE_SCHEMA_VERSION];
    }
  }

  if( p->inTrans==TRANS_WRITE ){
    if( p->bCommandTxn && p->db && !p->db->autoCommit ){
      doltliteNestedTxnCapture(p->db);
    }
    return SQLITE_OK;
  }
  if( p->inTrans==TRANS_READ && !wrFlag ){
    /* Another statement still reading keeps this snapshot, as in stock WAL:
    ** a refresh under it would let a write computed from its rows pass the
    ** stale-snapshot check. Schema initialization also owns a read snapshot:
    ** its cookie and sqlite_schema rows must come from the same catalog. */
    if( p->db && p->db->autoCommit && !p->db->pSavepoint
     && p->db->nVdbeRead<=1 && !p->db->init.busy
     && p->nReadSnapshot==0 ){
      p->inTrans = TRANS_NONE;
      p->inTransaction = TRANS_NONE;
      btreeUnpinSnapshot(pBt);
    }else{
      return SQLITE_OK;
    }
  }

  if( p->inTrans==TRANS_READ
   && wrFlag
   && p->iLoadedWorkingStateVersion!=pBt->iWorkingStateVersion ){
    return SQLITE_BUSY_SNAPSHOT;
  }

  prollyBtreeRefreshIndexBudget(p);

  if( !wrFlag ){
    /* BUSY: a peer replaced the file and holds the lock the replacement
    ** proof needs. */
    do {
      rc = btreeRefreshFromDisk(p);
    }while( rc==SQLITE_BUSY && prollyInvokeBusyHandler(pBt) );
    if( rc!=SQLITE_OK ) return rc;
    if( p->inTrans==TRANS_NONE ){
      rc = btreeRefreshSharedWorkingState(p);
      if( rc!=SQLITE_OK ) return rc;
    }
    if( pSchemaVersion ){
      *pSchemaVersion = (int)p->aMeta[BTREE_SCHEMA_VERSION];
    }
  }else if( p->inTrans==TRANS_NONE ){
    rc = btreeRefreshSharedWorkingState(p);
    if( rc!=SQLITE_OK ) return rc;
  }

  if( wrFlag ){
    int bStoreChanged = 0;
    int nSavepointStart = p->nSavepoint;
    u32 oldReloadGen = pBt->pStore->reloadGen;
    if( p->isDetached || (pBt->btsFlags & BTS_READ_ONLY)
     || (p->db && (p->db->flags & SQLITE_QueryOnly)!=0) ){
      return SQLITE_READONLY;
    }

    do {
      rc = chunkStoreLockAndRefreshChanged(pBt->pStore, &bStoreChanged);
    }while( rc==SQLITE_BUSY && prollyInvokeBusyHandler(pBt) );
    if( rc!=SQLITE_OK ) return rc;

    if( p->inTrans==TRANS_READ ){
      int bChanged = 0;
      rc = chunkStoreHasExternalChanges(pBt->pStore, &bChanged);
      if( rc==SQLITE_OK && bChanged ){
        const char *zBranch = p->zBranch ? p->zBranch : "main";
        ProllyHash head, workingSet, basis;
        int foundHead = 0, foundWorkingSet = 0;
        chunkStorePeekWorkingSetBasis(pBt->pStore, zBranch, &basis);
        rc = chunkStoreReadDiskBranchTip(
            pBt->pStore, zBranch, &head, &foundHead);
        if( rc==SQLITE_OK ){
          rc = chunkStoreReadDiskBranchWorkingSet(
              pBt->pStore, zBranch, &workingSet, &foundWorkingSet);
        }
        if( rc==SQLITE_OK && foundHead
         && prollyHashCompare(&head, &p->headCommit)==0
         && prollyHashCompare(&workingSet, &basis)==0 ){
          rc = chunkStoreForceRefresh(pBt->pStore);
          if( rc==SQLITE_OK ) bChanged = 0;
        }
      }
      if( rc!=SQLITE_OK ){
        chunkStoreUnlock(pBt->pStore);
        return rc;
      }
      /* A VC command's refresh consumes the external-change signal; a
      ** peer-moved working set still means the snapshot is stale. */
      if( bChanged
       || btreeWorkingSetMoved(p)
       || chunkStoreWorkingSetMovedFromBasis(pBt->pStore,
                                             p->zBranch ? p->zBranch : "main") ){
        chunkStoreUnlock(pBt->pStore);
        /* The lock's refresh consumed the store-changed signal; without
        ** this the next read after the snapshot ends never reloads. */
        p->iLoadedWorkingStateVersion = pBt->iWorkingStateVersion - 1;
        p->bForceCatalogReload = 1;
        return SQLITE_BUSY_SNAPSHOT;
      }
    }

    /* A sibling view reading this store pinned its snapshot, so the lock
    ** did not refresh. Committing from here would republish the pinned refs
    ** over a peer's root. This view has read nothing in the transaction, so
    ** it adopts the peer's refs; the sibling's own write is still checked
    ** against the working set it read. */
    if( p->inTrans==TRANS_NONE && btreeStoreSiblingReadOnly(pBt) ){
      rc = chunkStoreForceRefresh(pBt->pStore);
      if( rc!=SQLITE_OK ){
        chunkStoreUnlock(pBt->pStore);
        return rc;
      }
      btreeMarkStaleSiblings(pBt);
      bStoreChanged = 1;
    }

    /* A refresh can adopt a peer tip and spend the change signal without
    ** reloading this session. The next version-control command then
    ** confirms the head it still holds. Pick up that tip before the
    ** command reads it. An open transaction keeps its snapshot, and a
    ** commit that lands after this point still fails the confirm. */
    if( p->inTrans==TRANS_NONE && p->db && p->db->pVcCommand
     && p->db->autoCommit && !p->db->pSavepoint && !p->isDetached
     && pBt->pStore->staging.nRecentUncommitted==0
     && pBt->pStore->staging.nPending==0
     && prollyHashCompare(&pBt->pStore->refs.refsHash,
                          &pBt->pStore->refs.committedRefsHash)==0 ){
      rc = chunkStoreForceRefresh(pBt->pStore);
      if( rc!=SQLITE_OK ){
        chunkStoreUnlock(pBt->pStore);
        return rc;
      }
    }

    /* bStoreChanged is any refresh, including another branch. Only a peer
    ** write to this branch's working set changes the data version: a cached
    ** vtab index otherwise keeps the old cookie and writes into the new
    ** catalog. The basis is captured before the reload, which adopts it.
    ** bStaleHead is that same peer tip already in memory while this session
    ** still names the previous one, which is what a spent signal leaves. */
    {
      const char *zBranch = p->zBranch ? p->zBranch : "main";
      int bPeerWrite;
      int bStaleHead;
      ProllyHash loadedCatHash;
      ProllyHash branchTip;
      bPeerWrite = btreeWorkingSetMoved(p)
          || chunkStoreWorkingSetMovedFromBasis(pBt->pStore, zBranch);
      bStaleHead = 0;
      memset(&branchTip, 0, sizeof(branchTip));
      if( p->inTrans==TRANS_NONE && p->db && p->db->autoCommit
       && !p->db->pSavepoint && !p->isDetached
       && chunkStoreFindBranch(pBt->pStore, zBranch, &branchTip)==SQLITE_OK
       && prollyHashCompare(&branchTip, &p->headCommit)!=0 ){
        bStaleHead = 1;
      }
      if( bStaleHead ) p->bForceCatalogReload = 1;
      /* A reload still owed from before this transaction (gc, a refused
      ** command) is paid here; left pending, the command's own end would
      ** discard everything it wrote. */
      if( p->inTrans==TRANS_READ
       || bStoreChanged
       || bPeerWrite
       || p->bForceCatalogReload
       || (prollyHashIsEmpty(&p->committedCatalogHash) && p->cat.n>1) ){
        ProllyHash oldHead = p->headCommit;
        ProllyHash oldCat = p->committedCatalogHash;
        memset(&loadedCatHash, 0, sizeof(loadedCatHash));
        rc = btreeReloadBranchWorkingStateInto(p, 1, &loadedCatHash);
        if( rc!=SQLITE_OK ){
          chunkStoreUnlock(pBt->pStore);
          return rc;
        }
        btreeStoreCommittedFromCurrent(p, &loadedCatHash);
        p->bCatalogDropped = 0;
        if( bPeerWrite || bStaleHead ){
          p->bForceCatalogReload = 0;
          p->iLoadedWorkingStateVersion = pBt->iWorkingStateVersion;
          btreeBumpExternalDataVersion(p);
        }
        btreeMaybeResetPeerSchema(p, &oldHead, &oldCat,
                                  oldReloadGen!=pBt->pStore->reloadGen);
      }
    }
    btreeStoreCommittedFromCurrent(p, 0);

    /* Refuse writes onto a peer-deleted branch: persist would resurrect it.
    ** Last safe refusal point before phase two. Empty refs/head are seeding. */
    if( !prollyHashIsEmpty(&p->headCommit)
     && !p->isDetached
     && pBt->pStore->refs.nBranches>0 ){
      const char *zBranchName = p->zBranch ? p->zBranch : "main";
      if( chunkStoreFindBranch(pBt->pStore, zBranchName, 0)==SQLITE_NOTFOUND ){
        p->bBeginTransBranchMissing = 1;
        chunkStoreUnlock(pBt->pStore);
        return SQLITE_BUSY_SNAPSHOT;
      }
    }

    /* Become a write before pushSavepoint, which asserts TRANS_WRITE. */
    {
      u8 inTransBefore = p->inTrans;
      u8 inTransactionBefore = p->inTransaction;
      if( inTransBefore!=TRANS_WRITE ) p->bTxnWrote = 0;
      p->inTrans = TRANS_WRITE;
      p->inTransaction = TRANS_WRITE;
      if( p->db ){
        while( p->nSavepoint < p->db->nSavepoint ){
          int rc2 = pushSavepoint(p, 0);
          if( rc2!=SQLITE_OK ){
            while( p->nSavepoint > nSavepointStart ){
              p->nSavepoint--;
              freeSavepointTables(&p->aSavepointTables[p->nSavepoint]);
            }
            p->inTrans = inTransBefore;
            p->inTransaction = inTransactionBefore;
            chunkStoreUnlock(pBt->pStore);
            return rc2;
          }
        }
      }
    }
    PROLLY_ASSERT_GRAPH_LOCKED(pBt);
    pBt->bOwnsGraphLock = 1;
  } else {
    if( p->inTrans==TRANS_NONE ){
      p->inTrans = TRANS_READ;
      if( p->inTransaction==TRANS_NONE ){
        p->inTransaction = TRANS_READ;
      }
    }
  }

  if( pSchemaVersion ){
    *pSchemaVersion = (int)p->aMeta[BTREE_SCHEMA_VERSION];
  }
  pBt->pStore->snapshotPinned = 1;

  return SQLITE_OK;
}

static int btreeIsProlly(Btree *p){
  return p && p->pOps==&prollyBtreeOps && p->pBt;
}

struct DoltliteNonlocal **doltliteNonlocalSlot(sqlite3 *db){
  Btree *p = db && db->nDb>0 ? db->aDb[0].pBt : 0;
  if( !btreeIsProlly(p) ) return 0;
  return &p->pNonlocal;
}

/* Only after doltliteNonlocalSlot found the main Btree. */
DoltliteNoRules *doltliteNonlocalNoRules(sqlite3 *db){
  return &db->aDb[0].pBt->nonlocalNoRules;
}

static int btreePresenceOpen(Btree *p){
  ChunkStore *cs = p->pBt->pStore;
  DoltliteBranchPresence x = {DOLTLITE_PRESENCE_PROBE,0x50000000,0};
  int rc;
  if( p->pPresenceFile ) return SQLITE_OK;
  if( !cs || cs->isMemory || cs->isBuffer || cs->noReadLock
   || !cs->file.pFile || cs->notADatabase ){
    return SQLITE_NOTFOUND;
  }
  rc = sqlite3OsFileControl(cs->file.pFile,
      SQLITE_FCNTL_DOLTLITE_BRANCH_PRESENCE,&x);
  if( rc!=SQLITE_OK ) return rc;
  return chunkStoreGetLockFile(cs,&p->pPresenceFile);
}

/* Slots live after the replacement proof in the lock sidecar. A name can
** change only while its slot has no holders and the registry lock is held. */
static int btreePresenceFind(Btree *p, int eOp, const char *zBranch, int *pbInUse){
  sqlite3_file *file = p->pPresenceFile;
  sqlite3_int64 size, pos = 4+2*PROLLY_HASH_SIZE, freeSlot = -1;
  DoltliteBranchPresence x = {DOLTLITE_PRESENCE_PROBE,0,0};
  int nName = sqlite3Strlen30(zBranch)+1;
  char *zName = sqlite3_malloc(nName+4);
  int rc;
  if( !zName ) return SQLITE_NOMEM;
  rc = sqlite3OsFileSize(file,&size);
  while( rc==SQLITE_OK && pos<size ){
    u8 aSize[4];
    u32 capacity;
    if( size-pos<4 ) break;
    rc = sqlite3OsRead(file,aSize,4,pos);
    if( rc!=SQLITE_OK ) break;
    capacity = sqlite3Get4byte(aSize);
    if( capacity==0 || (sqlite3_int64)capacity>size-pos-4 ) break;
    x.iOffset = 0x60000000 + pos;
    if( capacity>=(u32)nName ){
      rc = sqlite3OsRead(file,zName,nName,pos+4);
      if( rc!=SQLITE_OK ) break;
      if( memcmp(zName,zBranch,nName)==0 ){
        x.eOp = eOp;
        rc = sqlite3OsFileControl(file,SQLITE_FCNTL_DOLTLITE_BRANCH_PRESENCE,&x);
        if( rc!=SQLITE_OK ) break;
        if( eOp==DOLTLITE_PRESENCE_HOLD ){
          p->iPresenceOffset = x.iOffset;
          sqlite3_free(zName);
          return SQLITE_OK;
        }
        if( x.bInUse ){
          *pbInUse = 1;
          sqlite3_free(zName);
          return SQLITE_OK;
        }
      }else if( eOp==DOLTLITE_PRESENCE_HOLD && freeSlot<0 ){
        x.eOp = DOLTLITE_PRESENCE_PROBE;
        rc = sqlite3OsFileControl(file,SQLITE_FCNTL_DOLTLITE_BRANCH_PRESENCE,&x);
        if( rc==SQLITE_OK && !x.bInUse ) freeSlot = pos;
      }
    }
    pos += 4 + (sqlite3_int64)capacity;
  }
  if( rc==SQLITE_OK && eOp==DOLTLITE_PRESENCE_HOLD ){
    if( freeSlot>=0 ){
      pos = freeSlot;
      rc = sqlite3OsWrite(file,zBranch,nName,pos+4);
    }else{
      if( size>pos ) rc = sqlite3OsTruncate(file,pos);
      sqlite3Put4byte((u8*)zName,(u32)nName);
      memcpy(zName+4,zBranch,nName);
      if( rc==SQLITE_OK ) rc = sqlite3OsWrite(file,zName,nName+4,pos);
    }
    if( rc==SQLITE_OK ){
      x.eOp = DOLTLITE_PRESENCE_HOLD;
      x.iOffset = 0x60000000 + pos;
      rc = sqlite3OsFileControl(file,SQLITE_FCNTL_DOLTLITE_BRANCH_PRESENCE,&x);
      if( rc==SQLITE_OK ) p->iPresenceOffset = x.iOffset;
    }
  }
  sqlite3_free(zName);
  return rc;
}

static int btreePresenceOp(Btree *p, int eOp, const char *zBranch, int *pbInUse){
  DoltliteBranchPresence x;
  int locked = 1, unlock = 0;
  int rc, rc2, retries = 0;
  if( eOp==DOLTLITE_PRESENCE_RELEASE ){
    if( !p->pPresenceFile ) return SQLITE_OK;
    x.eOp = eOp;
    x.iOffset = p->iPresenceOffset;
    x.bInUse = 0;
    sqlite3OsFileControlHint(p->pPresenceFile,
        SQLITE_FCNTL_DOLTLITE_BRANCH_PRESENCE,&x);
    return SQLITE_OK;
  }
  rc = btreePresenceOpen(p);
  if( rc!=SQLITE_OK ) return rc;
  do{
    rc = sqlite3OsFileControl(p->pPresenceFile,
        SQLITE_FCNTL_DOLTLITE_GRAPH_LOCK,&locked);
    if( rc!=SQLITE_BUSY || retries++>=100 ) break;
    sqlite3_sleep(1);
  }while( rc==SQLITE_BUSY );
  if( rc!=SQLITE_OK ) return rc;
  rc = btreePresenceFind(p,eOp,zBranch,pbInUse);
  rc2 = sqlite3OsFileControl(p->pPresenceFile,
      SQLITE_FCNTL_DOLTLITE_GRAPH_LOCK,&unlock);
  if( rc2!=SQLITE_OK ){
    sqlite3OsFileControlHint(p->pPresenceFile,
        SQLITE_FCNTL_DOLTLITE_GRAPH_LOCK,&unlock);
    if( rc==SQLITE_OK && eOp==DOLTLITE_PRESENCE_HOLD ){
      (void)btreePresenceOp(p,DOLTLITE_PRESENCE_RELEASE,zBranch,0);
    }
  }
  return rc!=SQLITE_OK ? rc : rc2;
}

void doltliteBtreeReleasePresence(Btree *p){
  sqlite3BeginBenignMalloc();
  if( p->zPresenceBranch ){
    (void)btreePresenceOp(p,DOLTLITE_PRESENCE_RELEASE,p->zPresenceBranch,0);
  }
  p->pPresenceFile = 0;
  sqlite3EndBenignMalloc();
  sqlite3_free(p->zPresenceBranch);
  p->zPresenceBranch = 0;
}

/* The connection's own branch, as Dolt's "active in another session"
** sees it: only the main database's checked-out branch counts. */
void doltliteBtreeSyncPresence(Btree *p){
  const char *zWant;
  if( !btreeIsProlly(p) || !p->db || p->db->nDb<1 || p->db->aDb[0].pBt!=p ){
    return;
  }
  zWant = p->isDetached ? 0 : (p->zBranch ? p->zBranch : "main");
  if( zWant && p->zPresenceBranch && strcmp(zWant, p->zPresenceBranch)==0 ){
    return;
  }
  if( !zWant && !p->zPresenceBranch ) return;
  doltliteBtreeReleasePresence(p);
  if( !zWant ) return;
  /* Presence is advisory: a connection that cannot advertise its branch
  ** only lets a peer's -d or -m through, as before presence existed. */
  sqlite3BeginBenignMalloc();
  p->zPresenceBranch = sqlite3_mprintf("%s", zWant);
  if( p->zPresenceBranch ){
    int rc = btreePresenceOp(p, DOLTLITE_PRESENCE_HOLD, p->zPresenceBranch, 0);
    if( rc!=SQLITE_OK ){
      p->pPresenceFile = 0;
      /* A store with no presence file (in-memory, buffer, nolock/immutable)
      ** or a read-only/unwritable sidecar location cannot hold one: keeping
      ** the name stops every transaction retrying. */
      if( rc!=SQLITE_NOTFOUND
       && (rc&0xff)!=SQLITE_READONLY
       && (rc&0xff)!=SQLITE_PERM
       && (rc&0xff)!=SQLITE_CANTOPEN ){
        sqlite3_free(p->zPresenceBranch);
        p->zPresenceBranch = 0;
      }
    }
  }
  sqlite3EndBenignMalloc();
}

/* Whether another connection has zBranch checked out. SQLITE_NOTFOUND
** when the VFS cannot tell. */
int doltliteBranchInUseElsewhere(sqlite3 *db, const char *zBranch,
                                 int *pbInUse){
  Btree *p = db->nDb>0 ? db->aDb[0].pBt : 0;
  *pbInUse = 0;
  if( !btreeIsProlly(p) ) return SQLITE_NOTFOUND;
  return btreePresenceOp(p, DOLTLITE_PRESENCE_PROBE, zBranch,
                         pbInUse);
}

const char *doltliteBtreeBranchName(Btree *p){
  return p->zBranch ? p->zBranch : "main";
}

int doltliteBtreeTableLiveRoot(
  Btree *p,
  Pgno iTable,
  ProllyHash *pRoot,
  u8 *pFlags
){
  struct TableEntry *pTE;
  ProllyMutMap *pMap;
  if( !btreeIsProlly(p) ) return SQLITE_NOTFOUND;
  pTE = findTable(p, iTable);
  if( !pTE ) return SQLITE_NOTFOUND;
  *pFlags = pTE->flags;
  pMap = (ProllyMutMap*)pTE->pPending;
  if( pMap && !prollyMutMapIsEmpty(pMap) ){
    ProllyMutator mut;
    int rc;
    memset(&mut, 0, sizeof(mut));
    mut.pStore = p->pBt->pStore;
    mut.pCache = &p->pBt->cache;
    mut.oldRoot = pTE->root;
    mut.pEdits = pMap;
    mut.flags = pTE->flags;
    rc = prollyMutateFlush(&mut);
    if( rc!=SQLITE_OK ) return rc;
    *pRoot = mut.newRoot;
    return SQLITE_OK;
  }
  *pRoot = pTE->root;
  return SQLITE_OK;
}

int doltliteBtreeTableStamp(Btree *p, Pgno iTable, ProllyHash *pRoot,
                            int *pbPending){
  struct TableEntry *pTE;
  if( !btreeIsProlly(p) ) return SQLITE_NOTFOUND;
  pTE = findTable(p, iTable);
  if( !pTE ) return SQLITE_NOTFOUND;
  *pRoot = pTE->root;
  *pbPending = pTE->pPending
      && !prollyMutMapIsEmpty((ProllyMutMap*)pTE->pPending);
  return SQLITE_OK;
}

int doltliteBtreeSameStore(Btree *a, Btree *b){
  return btreeIsProlly(a) && btreeIsProlly(b) && a->pBt->pStore==b->pBt->pStore;
}

/* Commits through phase two's write path. A command's transaction ends
** with the command, not here. */
static int btreeCommitsHere(Btree *p){
  return btreeIsProlly(p) && p->inTrans==TRANS_WRITE && !p->bCommandTxn;
}

/* Before a multi-database commit: branches of one store writing in this
** transaction publish together. */
void doltliteJoinStoreCommits(sqlite3 *db){
  int i, j;
  for(i=0; i<db->nDb; i++){
    Btree *p = db->aDb[i].pBt;
    if( !btreeCommitsHere(p) ) continue;
    for(j=0; j<db->nDb; j++){
      Btree *q = db->aDb[j].pBt;
      if( q!=p && btreeCommitsHere(q) && doltliteBtreeSameStore(p, q) ){
        p->bJoinedPublish = 1;
        break;
      }
    }
  }
}

void doltliteEndStoreCommits(sqlite3 *db){
  int i;
  for(i=0; i<db->nDb; i++){
    Btree *p = db->aDb[i].pBt;
    if( !btreeIsProlly(p) ) continue;
    p->bJoinedPublish = 0;
    commitJoinedForget(p);
  }
}

/* Another branch of the main database's store open in this connection:
** the one with uncommitted writes in the current transaction, else
** (zBranch set) the one on that branch. */
const char *doltliteStoreSiblingBranch(
  sqlite3 *db,
  const char *zBranch,
  int bSkipIdleNonlocal
){
  Btree *pMain = db->nDb>0 ? db->aDb[0].pBt : 0;
  int i;
  for(i=1; btreeIsProlly(pMain) && i<db->nDb; i++){
    Btree *q = db->aDb[i].pBt;
    const char *zQ;
    if( !doltliteBtreeSameStore(pMain, q) ) continue;
    /* A nonlocal attachment the session leaves for its own branch is
    ** released before the next statement. */
    if( bSkipIdleNonlocal && doltliteNonlocalIsSchema(db->aDb[i].zDbSName)
     && q->inTrans==TRANS_NONE ){
      continue;
    }
    zQ = q->zBranch ? q->zBranch : "main";
    if( zBranch ){
      if( strcmp(zQ, zBranch)==0 ) return zQ;
    }else if( q->inTrans==TRANS_WRITE && sqlite3BtreeHasPendingChanges(q) ){
      return zQ;
    }
  }
  return 0;
}

/* This connection moved zBranch's ref outside the branch's own Btree. An
** attachment still holding the old head would publish its next write as a
** working set of that superseded commit, which readers then discard. */
void doltliteStoreBranchMoved(sqlite3 *db, const char *zBranch){
  Btree *pMain = db->nDb>0 ? db->aDb[0].pBt : 0;
  int i;
  for(i=1; btreeIsProlly(pMain) && i<db->nDb; i++){
    Btree *q = db->aDb[i].pBt;
    if( !doltliteBtreeSameStore(pMain, q) || q->isDetached
     || strcmp(doltliteBtreeBranchName(q), zBranch)!=0 ) continue;
    q->iLoadedWorkingStateVersion = q->pBt->iWorkingStateVersion - 1;
  }
}

const char *doltliteBtreeMissingWriteBranch(Btree *p){
  if( !p || !p->bBeginTransBranchMissing ) return 0;
  return p->zBranch ? p->zBranch : "main";
}

const char *doltliteBtreeMissingReadRef(Btree *p, int *pDetached){
  if( !p || !p->bReadBranchMissing ) return 0;
  *pDetached = p->isDetached;
  p->bReadBranchMissing = 0;
  return p->zBranch ? p->zBranch : "main";
}

void doltliteBtreeNoteMissingWriteBranch(Btree *p){
  if( p ) p->bBeginTransBranchMissing = 1;
}

void doltliteBtreeClearMissingWriteBranch(Btree *p){
  if( p ) p->bBeginTransBranchMissing = 0;
}

int sqlite3BtreeBeginTrans(Btree *p, int wrFlag, int *pSchemaVersion){
  if( wrFlag && p && p->db && p->db->nDb>0 && p->db->aDb[0].pBt
   && p->db->aDb[0].pBt->isDetached ){
    int i;
    for(i=0; i<p->db->nDb; i++){
      if( p->db->aDb[i].pBt==p ) return SQLITE_READONLY;
    }
  }
  if( !p ) return SQLITE_OK;
  {
    int rc = doltliteBtreeCheckEmptyEngine(p);
    if( rc!=SQLITE_OK ) return rc;
  }
  return btreeReadResult(p,
      p->pOps->xBeginTrans(p, wrFlag, pSchemaVersion));
}

/* Conflicts are in-txn only. Veto here (phase two already writes). Nested
** VdbeExec>1 is inner SQL inside dolt_* and must not be refused. */
int prollyBtreeCommitPhaseOne(Btree *p, const char *zSuperJrnl){
  (void)zSuperJrnl;
  if( !p || p->inTrans!=TRANS_WRITE ) return SQLITE_OK;
  if( p->pBt && p->pBt->inCatalogSerialize ) return SQLITE_OK;
  if( p->bCommandTxn ) return SQLITE_OK;
  if( p->db->nVdbeExec>1 ) return SQLITE_OK;
  if( !prollyHashIsEmpty(&p->vc.conflictsCatalogHash) ){
    sqlite3ErrorWithMsg(p->db, SQLITE_CONSTRAINT,
      "cannot merge: unresolved conflicts cannot be committed");
    return SQLITE_CONSTRAINT;
  }
  return SQLITE_OK;
}
int sqlite3BtreeCommitPhaseOne(Btree *p, const char *zSuperJrnl){
  if( !p ) return SQLITE_OK;
  return p->pOps->xCommitPhaseOne(p, zSuperJrnl);
}

int btreeStoreSiblingInTxn(BtShared *pBt){
  sqlite3 *db = pBt->db;
  int i;
  for(i=0; db && i<db->nDb; i++){
    Btree *q = db->aDb[i].pBt;
    if( q && q->pBt && q->pBt!=pBt && q->pBt->pStore==pBt->pStore
     && q->inTrans!=TRANS_NONE ){
      return 1;
    }
  }
  return 0;
}

/* The pin is the store's; a sibling still in a transaction keeps it. */
static void btreeUnpinSnapshot(BtShared *pBt){
  if( !btreeStoreSiblingInTxn(pBt) ) pBt->pStore->snapshotPinned = 0;
}

static void btreeReleaseTxnGraphLock(BtShared *pBt){
  if( pBt->bOwnsGraphLock ){
    pBt->bOwnsGraphLock = 0;
    chunkStoreUnlock(pBt->pStore);
  }
}

static void commitPhaseTwoReleaseGraph(Btree *p, BtShared *pBt){
  btreeReleaseTxnGraphLock(pBt);
  if( p && p->inTrans!=TRANS_NONE ){
    pBt->pStore->snapshotPinned = 1;
  }else{
    btreeUnpinSnapshot(pBt);
  }
}

static void commitPhaseTwoAbort(
  Btree *p,
  BtShared *pBt,
  u8 **ppCatData,
  Btree *pReload,
  int *pbHaveReload,
  int commitRc
){
  if( pbHaveReload && *pbHaveReload && pReload ){
    catFree(&pReload->cat);
    *pbHaveReload = 0;
  }
  if( ppCatData ){
    sqlite3_free(*ppCatData);
    *ppCatData = 0;
  }
  if( commitRc==SQLITE_BUSY ) return;
  chunkStoreRollback(pBt->pStore);
  commitPhaseTwoReleaseGraph(p, pBt);
}

static int commitPhaseTwoStageCatalog(
  Btree *p,
  BtShared *pBt,
  u8 **ppCatData,
  int *pnCatData,
  ProllyHash *pCatHash
){
  int rc;
  const char *zBr;

  pBt->inCatalogSerialize = 1;
  rc = serializeCatalogForCommit(p, ppCatData, pnCatData);
  pBt->inCatalogSerialize = 0;
  if( rc==SQLITE_OK ){
    rc = chunkStorePut(pBt->pStore, *ppCatData, *pnCatData, pCatHash);
  }
  if( rc!=SQLITE_OK ) return rc;

  zBr = p->zBranch ? p->zBranch : "main";
  rc = btreeStoreWorkingSetBlob(pBt->pStore, zBr, pCatHash,
                                &p->headCommit,
                                &p->vc.stagedCatalog, p->vc.isMerging,
                                &p->vc.mergeCommitHash,
                                &p->vc.conflictsCatalogHash,
                                p->isRebasing,
                                &p->preRebaseWorkingCat,
                                &p->rebaseOntoCommit,
                                p->zRebaseOrigBranch,
                                p->zRebaseReturnBranch,
                                &p->vc.constraintViolationsHash);
  if( rc!=SQLITE_OK ) return rc;
  return chunkStoreSerializeRefs(pBt->pStore);
}

static int commitPhaseTwoPrepSchemaReload(
  Btree *p,
  BtShared *pBt,
  const u8 *catData,
  int nCatData,
  Btree *pReload
){
  BtCursor *pC;
  int rc;

  memcpy(pReload->aMeta, p->aMeta, sizeof(pReload->aMeta));
  rc = deserializeCatalog(pReload, catData, nCatData);
  if( rc!=SQLITE_OK ){
    catFree(&pReload->cat);
    return rc;
  }
  for(pC = pBt->pCursor; pC; pC = pC->pNext){
    if( pC->pBtree==p ){
      if( (pC->eState==CURSOR_VALID || pC->eState==CURSOR_SKIPNEXT)
       && saveCursorPosition(pC)!=SQLITE_OK ){
        pC->eState = CURSOR_FAULT;
        pC->skipNext = SQLITE_ABORT;
        prollyCursorReleaseAll(&pC->pCur);
      }
      pC->pMutMap = 0;
      CLEAR_CACHED_PAYLOAD(pC);
      clearMergeCursorState(pC);
    }else{
      pC->eState = CURSOR_FAULT;
      pC->skipNext = SQLITE_ABORT;
      pC->pMutMap = 0;
      CLEAR_CACHED_PAYLOAD(pC);
      clearMergeCursorState(pC);
      prollyCursorReleaseAll(&pC->pCur);
    }
  }
  return SQLITE_OK;
}

static void commitPhaseTwoRemapReaders(Btree *p, Btree *pReload){
  BtCursor *pC;
  Vdbe *pV;
  int i;

  for(pV=p->db ? p->db->pVdbe : 0; pV; pV=pV->pVNext){
    if( pV->eVdbeState!=VDBE_RUN_STATE || pV->pc<0 ) continue;
    if( pV->readOnly ){
      for(i=0; i<pV->nOp; i++){
        Op *pOp = &pV->aOp[i];
        TableEntry *pTE;
        if( pOp->opcode!=OP_OpenRead && pOp->opcode!=OP_ReopenIdx ) continue;
        if( pV->db->aDb[pOp->p3].pBt!=p ) continue;
        pTE = findTable(p, (Pgno)pOp->p2);
        if( pTE && findTable(pReload, pTE->iCommitTable) ){
          pOp->p2 = (int)pTE->iCommitTable;
        }else{
          pV->expired = 1;
        }
      }
    }
    for(i=0; i<pV->nCursor; i++){
      VdbeCursor *pVC = pV->apCsr[i];
      TableEntry *pTE;
      if( !pVC || pVC->eCurType!=CURTYPE_BTREE || pVC->isEphemeral
       || pVC->uc.pCursor->pBtree!=p ) continue;
      pTE = findTable(p, pVC->pgnoRoot);
      if( pTE ) pVC->pgnoRoot = pTE->iCommitTable;
      pVC->cacheStatus = CACHE_STALE;
      pVC->aRow = 0;
      pVC->idxRowidCacheValid = 0;
    }
  }
  for(pC=p->pBt->pCursor; pC; pC=pC->pNext){
    TableEntry *pTE;
    if( pC->pBtree!=p || pC->eState==CURSOR_FAULT ) continue;
    pTE = findTable(p, pC->pgnoRoot);
    if( pTE && findTable(pReload, pTE->iCommitTable) ){
      pC->pgnoRoot = pTE->iCommitTable;
    }else{
      pC->eState = CURSOR_FAULT;
      pC->skipNext = SQLITE_ABORT;
      pC->pMutMap = 0;
      CLEAR_CACHED_PAYLOAD(pC);
      clearMergeCursorState(pC);
      prollyCursorReleaseAll(&pC->pCur);
    }
  }
}

static void commitPhaseTwoAdoptReloadedCatalog(
  Btree *p,
  Btree *pReload,
  int *pbHaveReload
){
  if( p->db ) sqlite3ExpirePreparedStatements(p->db, 1);
  if( *pbHaveReload ){
    commitPhaseTwoRemapReaders(p, pReload);
    btreeFreeCatalogTables(p);
    p->cat = pReload->cat;
    memcpy(p->aMeta, pReload->aMeta, sizeof(p->aMeta));
    p->committedAMeta[BTREE_SCHEMA_VERSION] = p->aMeta[BTREE_SCHEMA_VERSION];
    memset(&pReload->cat, 0, sizeof(pReload->cat));
    *pbHaveReload = 0;
  }
  if( p->db ){
    doltliteResetSchemasPreserveExpiry(p->db);
    /* Next load is this commit's schema refresh, not a peer schema change. */
    if( p->db->nSchemaLock==0 ){
      p->bPreserveDeferFks = 1;
      p->preserveDeferFkCatalog = p->committedCatalogHash;
    }
  }else{
    invalidateSchema(p);
  }
}

static void commitPhaseTwoEndWriteTxn(Btree *p){
  /* Nested VC SQL must release its snapshot for later steps to refresh. */
  if( p->inTrans>TRANS_NONE && p->db && p->db->nVdbeRead>1
   && p->db->nVdbeExec<=1 ){
    p->inTrans = TRANS_READ;
  }else{
    p->inTrans = TRANS_NONE;
  }
  p->inTransaction = p->inTrans;
  btreeDiscardAllSavepoints(p);
  p->bSchemaChangedTxn = 0;
  p->bMasterRootChangedTxn = 0;
  p->bTxnCheckout = 0;
  sqlite3_free(p->zTxnLeftDirty);
  p->zTxnLeftDirty = 0;
}

static int commitPhaseTwoFailRestore(
  Btree *p,
  BtShared *pBt,
  int commitRc,
  u8 **ppCatData,
  Btree *pReload,
  int *pbHaveReload
){
  int rc2;

  if( *pbHaveReload ){
    catFree(&pReload->cat);
    *pbHaveReload = 0;
  }
  sqlite3_free(*ppCatData);
  *ppCatData = 0;
  if( commitRc==SQLITE_BUSY ) return commitRc;
  /* Null map aliases before restoreFromCommitted frees them (UAF). */
  {
    BtCursor *pC;
    for(pC = pBt->pCursor; pC; pC = pC->pNext){
      if( pC->pBtree!=p ) continue;
      pC->pMutMap = 0;
      CLEAR_CACHED_PAYLOAD(pC);
      clearMergeCursorState(pC);
    }
  }
  rc2 = restoreFromCommitted(p);
  if( rc2!=SQLITE_OK ){
    /* Restore OOM'd; discard partial state so autocommit cannot publish it. */
    btreeFreeCatalogTables(p);
    memset(&p->committedCatalogHash, 0, sizeof(p->committedCatalogHash));
    p->bCatalogDropped = 1;
    p->iLoadedWorkingStateVersion = pBt->iWorkingStateVersion - 1;
    resetConnectionSchema(p);
    chunkStoreRollback(pBt->pStore);
    commitPhaseTwoEndWriteTxn(p);
    commitPhaseTwoReleaseGraph(p, pBt);
    return commitRc;
  }
  invalidateCursors(pBt, 0, commitRc);
  resetConnectionSchema(p);
  chunkStoreRollback(pBt->pStore);
  commitPhaseTwoEndWriteTxn(p);
  commitPhaseTwoReleaseGraph(p, pBt);
  return commitRc;
}

/* Publish staged chunks. The connection busy handler covers the
** publication lock, so a reader still holding the shared lock waits
** out inside the busy timeout. Sequences end with the batch. */
static int commitChunkStore(BtShared *pBt, int retryBusy){
  int rc;
  if( retryBusy ){
    rc = chunkStoreCommitRetryable(pBt->pStore, prollyInvokeBusyHandler, pBt);
  }else{
    rc = chunkStoreCommitWithBusyHandler(
        pBt->pStore, prollyInvokeBusyHandler, pBt);
  }
  if( !retryBusy || rc!=SQLITE_BUSY ) csDropTxnSequences(pBt->pStore);
  return rc;
}

static void commitJoinedForget(Btree *p){
  sqlite3_free(p->pJoinedCat);
  p->pJoinedCat = 0;
  p->nJoinedCat = 0;
  p->bJoinedStaged = 0;
}

/* A joined sibling of p that has not staged yet: it commits later and
** publishes for both. */
static int commitJoinedPending(Btree *p){
  sqlite3 *db = p->db;
  int i;
  for(i=0; db && i<db->nDb; i++){
    Btree *q = db->aDb[i].pBt;
    if( q && q!=p && q->pBt && q->pBt->pStore==p->pBt->pStore
     && q->bJoinedPublish && !q->bJoinedStaged ){
      return 1;
    }
  }
  return 0;
}

static int commitJoinedStage(Btree *p, BtShared *pBt){
  int rc;
  commitJoinedForget(p);
  PROLLY_ASSERT_GRAPH_LOCKED(pBt);
  if( pBt->pStore->bRefsStale ){
    rc = chunkStoreEnsureRefsFresh(pBt->pStore);
    if( rc!=SQLITE_OK ) return rc;
  }
  rc = flushAllPending(p, pBt, 0);
  if( rc==SQLITE_OK ){
    rc = commitPhaseTwoStageCatalog(p, pBt, &p->pJoinedCat, &p->nJoinedCat,
                                    &p->joinedCatHash);
  }
  if( rc!=SQLITE_OK ){
    commitJoinedForget(p);
    return rc;
  }
  p->bJoinedStaged = 1;
  return SQLITE_OK;
}

typedef struct JoinedReload JoinedReload;
struct JoinedReload {
  Btree *p;
  Btree reload;
  int bHave;
};

static int joinedPrepare(Btree *pAny, JoinedReload **pa, int *pn){
  sqlite3 *db = pAny->db;
  JoinedReload *a;
  int n = 0, i, rc = SQLITE_OK;
  *pa = 0;
  *pn = 0;
  a = sqlite3_malloc64(sizeof(*a)*(sqlite3_uint64)db->nDb);
  if( !a ) return SQLITE_NOMEM;
  for(i=0; rc==SQLITE_OK && i<db->nDb; i++){
    Btree *q = db->aDb[i].pBt;
    if( !q || !q->pBt || q->pBt->pStore!=pAny->pBt->pStore
     || !q->bJoinedStaged ){
      continue;
    }
    memset(&a[n], 0, sizeof(a[n]));
    a[n].p = q;
    if( q->bSchemaChangedTxn ){
      rc = commitPhaseTwoPrepSchemaReload(q, q->pBt, q->pJoinedCat,
                                          q->nJoinedCat, &a[n].reload);
      if( rc==SQLITE_OK ) a[n].bHave = 1;
    }
    n++;
  }
  *pa = a;
  *pn = n;
  return rc;
}

static void joinedFail(Btree *pAny, JoinedReload *a, int n, int rc){
  sqlite3 *db = pAny->db;
  int i;
  for(i=0; db && i<db->nDb; i++){
    Btree *q = db->aDb[i].pBt;
    Btree *pReload = 0;
    int noReload = 0;
    int *pbHave = &noReload;
    int j;
    if( !doltliteBtreeSameStore(pAny, q)
     || (!q->bJoinedPublish && !q->bJoinedStaged) ){
      continue;
    }
    for(j=0; j<n; j++){
      if( a[j].p==q ){
        pReload = &a[j].reload;
        pbHave = &a[j].bHave;
        break;
      }
    }
    (void)commitPhaseTwoFailRestore(q, q->pBt, rc, &q->pJoinedCat,
                                    pReload, pbHave);
    commitJoinedForget(q);
    if( rc!=SQLITE_BUSY ) q->bJoinedPublish = 0;
  }
  for(i=0; i<n; i++){
    if( a[i].bHave ){
      catFree(&a[i].reload.cat);
      a[i].bHave = 0;
    }
  }
  sqlite3_free(a);
}

static void joinedFinish(JoinedReload *a, int n){
  int i;
  for(i=0; i<n; i++){
    Btree *q = a[i].p;
    q->committedCatalogHash = q->joinedCatHash;
    q->committedVc = q->vc;
    memcpy(q->committedAMeta, q->aMeta, sizeof(q->committedAMeta));
    btreeMarkWorkingStateChanged(q, 1);
    if( q->bSchemaChangedTxn ){
      commitPhaseTwoAdoptReloadedCatalog(q, &a[i].reload, &a[i].bHave);
    }
    commitPhaseTwoEndWriteTxn(q);
    btreeTakeCatalogCache(q, &q->pJoinedCat, q->nJoinedCat, &q->joinedCatHash);
    commitJoinedForget(q);
    q->bJoinedPublish = 0;
  }
  for(i=0; i<n; i++) commitPhaseTwoReleaseGraph(a[i].p, a[i].p->pBt);
  sqlite3_free(a);
}

/* Every joined sibling has staged into the shared refs: publish them as
** one root, then finish each as an ordinary commit would. A failed
** publish restores all of them. */
static int commitJoinedPublish(Btree *pLast){
  JoinedReload *a;
  int n, rc;
  rc = joinedPrepare(pLast, &a, &n);
  if( rc==SQLITE_OK ) rc = commitChunkStore(pLast->pBt, 1);
  if( rc!=SQLITE_OK ){
    joinedFail(pLast, a, n, rc);
    return rc;
  }
  doltliteVcCommandInstalled(pLast->db);
  joinedFinish(a, n);
  return SQLITE_OK;
}

/* Another branch written in this transaction: its head, staged catalog,
** and working catalog as the transaction has it. */
int doltliteBtreeBranchSnapshot(
  Btree *q,
  ProllyHash *pHead,
  ProllyHash *pStaged,
  ProllyHash *pWorking
){
  u8 *data = 0;
  int nData = 0;
  int rc;
  if( !btreeIsProlly(q) || q->inTrans!=TRANS_WRITE ) return SQLITE_MISUSE;
  rc = flushAllPending(q, q->pBt, 0);
  if( rc==SQLITE_OK ){
    q->pBt->inCatalogSerialize = 1;
    rc = serializeCatalogForCommit(q, &data, &nData);
    q->pBt->inCatalogSerialize = 0;
  }
  if( rc==SQLITE_OK ) rc = chunkStorePut(q->pBt->pStore, data, nData, pWorking);
  sqlite3_free(data);
  *pHead = q->headCommit;
  *pStaged = q->vc.stagedCatalog;
  return rc;
}

/* BEGIN IMMEDIATE opens a write transaction on every attached database;
** only a write makes the branch dirty, as in Dolt. */
int doltliteBtreeTxnWrote(Btree *q){
  return btreeIsProlly(q) && q->inTrans==TRANS_WRITE
      && (q->bTxnWrote || btreeTxnStateChanged(q));
}

/* Branches of the main database's store this transaction wrote; *ppOnly is
** set when there is exactly one. */
int doltliteStoreDirtyBranches(sqlite3 *db, Btree **ppOnly){
  Btree *pMain = db->nDb>0 ? db->aDb[0].pBt : 0;
  int i, n = 0;
  *ppOnly = 0;
  for(i=0; btreeIsProlly(pMain) && i<db->nDb; i++){
    Btree *q = db->aDb[i].pBt;
    if( i==1 || !doltliteBtreeSameStore(pMain, q) || !doltliteBtreeTxnWrote(q) ){
      continue;
    }
    *ppOnly = n++ ? 0 : q;
  }
  return n;
}

/* The branch now has pCommit as its head; its working set records that when
** the command's publish stages it. A command that does not publish puts
** the old head back. */
void doltliteBtreeBranchCommitted(Btree *q, const ProllyHash *pCommit){
  if( !q->bCommitAllSaved ){
    q->commitAllHead = q->headCommit;
    q->commitAllStaged = q->vc.stagedCatalog;
    q->commitAllMerge = q->vc.mergeCommitHash;
    q->commitAllMerging = q->vc.isMerging;
    q->bCommitAllSaved = 1;
  }
  q->headCommit = *pCommit;
  memset(&q->vc.stagedCatalog, 0, sizeof(ProllyHash));
  memset(&q->vc.mergeCommitHash, 0, sizeof(ProllyHash));
  q->vc.isMerging = 0;
}

void doltliteEndBranchCommits(sqlite3 *db, int bPublished){
  int i;
  for(i=0; i<db->nDb; i++){
    Btree *q = db->aDb[i].pBt;
    if( !btreeIsProlly(q) || !q->bCommitAllSaved ) continue;
    if( !bPublished ){
      q->headCommit = q->commitAllHead;
      q->vc.stagedCatalog = q->commitAllStaged;
      q->vc.mergeCommitHash = q->commitAllMerge;
      q->vc.isMerging = q->commitAllMerging;
    }
    q->bCommitAllSaved = 0;
  }
}

typedef struct SiblingStage SiblingStage;
struct SiblingStage {
  JoinedReload *a;
  int n;
};

/* A failed publish leaves the caller's transaction open: each sibling
** keeps its flushed writes, whose chunks stay pending, and stages again
** when that transaction commits. */
static void siblingsUnstage(Btree *p, JoinedReload *a, int n){
  sqlite3 *db = p->db;
  int i;
  for(i=0; i<n; i++){
    if( a[i].bHave ) catFree(&a[i].reload.cat);
  }
  sqlite3_free(a);
  for(i=0; i<db->nDb; i++){
    Btree *q = db->aDb[i].pBt;
    if( q && q!=p && btreeIsProlly(q) && q->bJoinedStaged ){
      commitJoinedForget(q);
    }
  }
}

/* For a command that publishes the caller's transaction itself: the other
** branches of this store written in that transaction stage into the same
** refs, so the command's publish carries them. */
int doltliteStageStoreSiblings(Btree *p, void **ppStage){
  sqlite3 *db = p->db;
  SiblingStage *s;
  int i, rc = SQLITE_OK;
  *ppStage = 0;
  if( !btreeIsProlly(p) || !doltliteStoreSiblingBranch(db, 0, 0) ){
    return SQLITE_OK;
  }
  s = sqlite3_malloc64(sizeof(*s));
  if( !s ) return SQLITE_NOMEM;
  memset(s, 0, sizeof(*s));
  for(i=0; rc==SQLITE_OK && i<db->nDb; i++){
    Btree *q = db->aDb[i].pBt;
    if( q==p || !doltliteBtreeSameStore(p, q) || q->inTrans!=TRANS_WRITE
     || !sqlite3BtreeHasPendingChanges(q) ){
      continue;
    }
    rc = commitJoinedStage(q, q->pBt);
  }
  if( rc==SQLITE_OK ) rc = joinedPrepare(p, &s->a, &s->n);
  if( rc!=SQLITE_OK ){
    siblingsUnstage(p, s->a, s->n);
    sqlite3_free(s);
    return rc;
  }
  *ppStage = s;
  return SQLITE_OK;
}

void doltliteFinishStoreSiblings(Btree *p, void *pStage, int bPublished){
  SiblingStage *s = pStage;
  if( !s ) return;
  if( bPublished ){
    joinedFinish(s->a, s->n);
  }else{
    siblingsUnstage(p, s->a, s->n);
  }
  sqlite3_free(s);
}

static SQLITE_NOINLINE int commitPhaseTwoWrite(Btree *p, BtShared *pBt){
  int rc = SQLITE_OK;
  u8 *catData = 0;
  int nCatData = 0;
  ProllyHash catHash;
  Btree reloadBtree;
  int bReloadSchema = 0;
  int bHaveReloadCatalog = 0;
  memset(&reloadBtree, 0, sizeof(reloadBtree));

  if( p->bJoinedPublish ){
    rc = commitJoinedStage(p, pBt);
    if( rc!=SQLITE_OK ){
      joinedFail(p, 0, 0, rc);
      return rc;
    }
    if( commitJoinedPending(p) ) return SQLITE_OK;
    return commitJoinedPublish(p);
  }

  PROLLY_ASSERT_GRAPH_LOCKED(pBt);
  /* A failed refs restore discarded the in-memory refs; publishing them
  ** would write an empty ref list. Reload under the lock or refuse. */
  if( pBt->pStore->bRefsStale ){
    rc = chunkStoreEnsureRefsFresh(pBt->pStore);
    if( rc!=SQLITE_OK ){
      commitPhaseTwoAbort(p, pBt, 0, 0, 0, rc);
      return rc;
    }
  }
  rc = flushAllPending(p, pBt, 0);
  if( rc!=SQLITE_OK ){
    commitPhaseTwoAbort(p, pBt, 0, 0, 0, rc);
    return rc;
  }

  rc = commitPhaseTwoStageCatalog(p, pBt, &catData, &nCatData, &catHash);
  if( rc!=SQLITE_OK ){
    commitPhaseTwoAbort(p, pBt, &catData, 0, 0, rc);
    return rc;
  }

  /* Schema commits adopt the canonical catalog (live == persisted). */
  bReloadSchema = p->bSchemaChangedTxn;
  if( bReloadSchema ){
    rc = commitPhaseTwoPrepSchemaReload(
        p, pBt, catData, nCatData, &reloadBtree);
    if( rc!=SQLITE_OK ){
      commitPhaseTwoAbort(p, pBt, &catData, 0, 0, rc);
      return rc;
    }
    bHaveReloadCatalog = 1;
  }

  /* Nested dolt_* statement commit: leave conflicted chunks pending. */
  if( !prollyHashIsEmpty(&p->vc.conflictsCatalogHash) ){
    if( bHaveReloadCatalog ){
      catFree(&reloadBtree.cat);
      bHaveReloadCatalog = 0;
    }
    sqlite3_free(catData);
    p->inTrans = TRANS_READ;
    commitPhaseTwoReleaseGraph(p, pBt);
    return SQLITE_OK;
  }

  rc = commitChunkStore(pBt, 1);
  if( rc!=SQLITE_OK ){
    return commitPhaseTwoFailRestore(
        p, pBt, rc, &catData, &reloadBtree, &bHaveReloadCatalog);
  }

  doltliteVcCommandInstalled(p->db);
  p->committedCatalogHash = catHash;
  p->committedVc = p->vc;
  memcpy(p->committedAMeta, p->aMeta, sizeof(p->committedAMeta));
  btreeMarkWorkingStateChanged(p, 1);
  if( bReloadSchema ){
    commitPhaseTwoAdoptReloadedCatalog(
        p, &reloadBtree, &bHaveReloadCatalog);
  }
  commitPhaseTwoEndWriteTxn(p);

  btreeTakeCatalogCache(p, &catData, nCatData, &catHash);
  assert( p->nCatalogCache==nCatData );
  assert( prollyHashCompare(&p->catalogCacheHash, &catHash)==0 );
  sqlite3_free(catData);
  commitPhaseTwoReleaseGraph(p, pBt);
  return SQLITE_OK;
}

int prollyBtreeCommitPhaseTwo(Btree *p, int bCleanup){
  BtShared *pBt = p->pBt;
  (void)bCleanup;

  /* Nested commit from catalog-serialize SELECT finalize: no-op. */
  if( pBt->inCatalogSerialize ) return SQLITE_OK;
  if( p->bCommandTxn && p->inTrans==TRANS_WRITE ){
    if( p->db ) doltliteNestedTxnDrop(p->db);
    return SQLITE_OK;
  }

  if( p->inTrans!=TRANS_WRITE ){
    if( p->nReadSnapshot>0 ) return SQLITE_OK;
    commitPhaseTwoEndWriteTxn(p);
    commitPhaseTwoReleaseGraph(p, pBt);
    return SQLITE_OK;
  }
  return commitPhaseTwoWrite(p, pBt);
}
static void commandForgetBranch(Btree *p){
  sqlite3_free(p->zCommandBranch);
  p->zCommandBranch = 0;
  sqlite3_free(p->zCommandParkedBranch);
  p->zCommandParkedBranch = 0;
  p->bCommandBranchSaved = 0;
}

/* Stage the command under one lock and publish once at its end. Take
** the lock before reading so the current holder can publish. A command
** that may do nothing waits only if it writes. */
int doltliteBtreeBeginCommandTxn(Btree *p, int bWait){
  BusyHandler saved;
  int rc;
  if( !p || p->pOps!=&prollyBtreeOps || p->bCommandTxn
   || p->inTrans==TRANS_WRITE || !p->db ){
    return SQLITE_DONE;
  }
  saved = p->db->busyHandler;
  if( !bWait ) p->db->busyHandler.xBusyHandler = 0;
  rc = sqlite3BtreeBeginTrans(p, 1, 0);
  p->db->busyHandler = saved;
  if( rc!=SQLITE_OK ){
    /* A refresh that failed partway may have spent the change signal. */
    if( (rc&0xff)!=SQLITE_BUSY && (rc&0xff)!=SQLITE_READONLY ){
      p->iLoadedWorkingStateVersion = p->pBt->iWorkingStateVersion - 1;
      p->bForceCatalogReload = 1;
    }
    return rc;
  }
  p->bCommandTxn = 1;
  p->bCommandWritesRows = 0;
  p->bCommandKeep = 0;
  p->nCommandBranchInstall = p->nBranchInstall;
  commandForgetBranch(p);
  p->pBt->pStore->bDeferPublish = 1;
  p->pBt->pStore->bPublishDeferred = 0;
  return SQLITE_OK;
}

/* A command inside an explicit transaction runs in the caller's
** transaction, which publishes as it always has. The command holds the
** graph lock from start to end, so no peer writes between the steps of one
** command; the steps nest inside this lock, so only this refresh reloads. */
int doltliteBtreeBeginJoinedCommand(Btree *p){
  if( !p || p->pOps!=&prollyBtreeOps || p->bCommandTxn || p->bCommandJoined
   || !p->db ){
    return SQLITE_DONE;
  }
  if( p->isDetached || (p->pBt->btsFlags & BTS_READ_ONLY)
   || (p->db->flags & SQLITE_QueryOnly)!=0 ){
    return SQLITE_READONLY;
  }
  p->bCommandJoined = 1;
  return SQLITE_OK;
}

void doltliteBtreeEndJoinedCommand(Btree *p){
  if( p ) p->bCommandJoined = 0;
}

typedef struct JoinedCatalog JoinedCatalog;
struct JoinedCatalog {
  Btree reload;
};

int doltliteBtreePrepareJoinedCatalog(
  Btree *p, const ProllyHash *pCatalog, void **ppPrepared
){
  JoinedCatalog *s;
  u8 *data = 0;
  int nData = 0;
  int rc;
  *ppPrepared = 0;
  if( !p->bSchemaChangedTxn ) return SQLITE_OK;
  s = sqlite3_malloc64(sizeof(*s));
  if( !s ) return SQLITE_NOMEM;
  memset(s, 0, sizeof(*s));
  rc = chunkStoreGet(p->pBt->pStore, pCatalog, &data, &nData);
  if( rc==SQLITE_OK ){
    rc = commitPhaseTwoPrepSchemaReload(
        p, p->pBt, data, nData, &s->reload);
  }
  sqlite3_free(data);
  if( rc!=SQLITE_OK ){
    catFree(&s->reload.cat);
    sqlite3_free(s);
  }else{
    *ppPrepared = s;
  }
  return rc;
}

void doltliteBtreeFinishJoinedCommand(
  Btree *p, const ProllyHash *pCatalog, void *pPrepared
){
  JoinedCatalog *s = pPrepared;
  if( pCatalog ){
    btreeStoreCommittedFromCurrent(p, pCatalog);
    btreeMarkWorkingStateChanged(p, 1);
    if( s ){
      int haveReload = 1;
      commitPhaseTwoAdoptReloadedCatalog(
          p, &s->reload, &haveReload);
    }
    csDropTxnSequences(p->pBt->pStore);
    commitPhaseTwoEndWriteTxn(p);
    commitPhaseTwoReleaseGraph(p, p->pBt);
  }
  if( s ){
    catFree(&s->reload.cat);
    sqlite3_free(s);
  }
  commandForgetBranch(p);
}

static int commandPublishStaged(BtShared *pBt){
  int rc = chunkStoreCommitWithBusyHandler(
      pBt->pStore, prollyInvokeBusyHandler, pBt);
  if( rc==SQLITE_OK ) csDropTxnSequences(pBt->pStore);
  return rc;
}

/* Drop what the command staged and reload the session from disk. The
** command began under the lock with the session equal to disk, so disk is
** the snapshot it started from. */
static void commandDiscard(Btree *p, BtShared *pBt){
  chunkStoreRollback(pBt->pStore);
  if( p->bCommandBranchSaved ){
    sqlite3_free(p->zBranch);
    p->zBranch = p->zCommandBranch;
    p->zCommandBranch = 0;
    p->bCommandBranchSaved = 0;
    p->nBranchInstall++;
    chunkStoreFollowWorkingSetBasis(pBt->pStore,
                                    p->zBranch ? p->zBranch : "main");
  }
  if( p->inTrans==TRANS_WRITE ){
    btreeDiscardAllSavepoints(p);
    p->inTrans = TRANS_NONE;
    p->inTransaction = TRANS_NONE;
    btreeReleaseTxnGraphLock(pBt);
    btreeUnpinSnapshot(pBt);
  }
  p->iLoadedWorkingStateVersion = pBt->iWorkingStateVersion - 1;
  p->bForceCatalogReload = 1;
  resetConnectionSchema(p);
  (void)btreeRefreshSharedWorkingState(p);
}

/* Discard a failed command before publication. An invalidated or deleted
** session branch has no working set to save. Ref-only commands fire
** neither SQL transaction hook. */
static int commandEnd(Btree *p, int bFailed, int bPublished);

int doltliteBtreeEndCommandTxn(Btree *p, int bFailed, int bPublished){
  int rc;
  if( p && p->db ) doltliteNestedTxnDrop(p->db);
  rc = commandEnd(p, bFailed, bPublished);
  if( p ) commandForgetBranch(p);
  return rc;
}

static int commandEnd(Btree *p, int bFailed, int bPublished){
  BtShared *pBt;
  sqlite3 *db;
  int bHooks;
  int bStaged;
  int bSwitched;
  int rc;
  (void)bPublished;
  if( !p || !p->bCommandTxn ) return SQLITE_OK;
  p->bCommandTxn = 0;
  pBt = p->pBt;
  pBt->pStore->bDeferPublish = 0;
  bStaged = pBt->pStore->bPublishDeferred;
  /* Past this point reads of the published refs must see disk again; a
  ** staged view left set would outlive the chunks it names. */
  pBt->pStore->bPublishDeferred = 0;
  db = p->db;
  bHooks = p->bCommandWritesRows && db;
  if( bFailed && !p->bCommandKeep ){
    /* A command that already rolled its transaction back fired the hook. */
    int bOpen = p->inTrans==TRANS_WRITE;
    commandDiscard(p, pBt);
    if( bHooks && bOpen && db->xRollbackCallback ){
      db->xRollbackCallback(db->pRollbackArg);
    }
    return SQLITE_OK;
  }
  if( p->inTrans!=TRANS_WRITE ){
    rc = bStaged ? commandPublishStaged(pBt) : SQLITE_OK;
    if( rc!=SQLITE_OK ) commandDiscard(p, pBt);
    return rc;
  }
  bSwitched = p->nCommandBranchInstall!=p->nBranchInstall;
  if( p->bForceCatalogReload
   || (!prollyHashIsEmpty(&p->headCommit) && !p->isDetached
       && pBt->pStore->refs.nBranches>0
       && chunkStoreFindBranch(pBt->pStore,
                               p->zBranch ? p->zBranch : "main", 0)
          ==SQLITE_NOTFOUND) ){
    rc = bStaged ? commandPublishStaged(pBt) : SQLITE_OK;
    commandDiscard(p, pBt);
    return rc;
  }
  if( bHooks && db->xCommitCallback && db->xCommitCallback(db->pCommitArg) ){
    commandDiscard(p, pBt);
    if( db->xRollbackCallback ) db->xRollbackCallback(db->pRollbackArg);
    return SQLITE_CONSTRAINT_COMMITHOOK;
  }
  /* A command that switched branches (checkout, rebase) leaves the session
  ** on the branch it switched to, with whatever its statements wrote there;
  ** commit that onto the new branch. */
  if( !p->bCommandWritesRows && !bSwitched ){
    rc = bStaged ? commandPublishStaged(pBt) : SQLITE_OK;
    if( rc!=SQLITE_OK ){
      commandDiscard(p, pBt);
      return rc;
    }
    if( pBt->pStore->staging.nPending==0
     && prollyHashCompare(&pBt->pStore->refs.refsHash,
                          &pBt->pStore->refs.committedRefsHash)==0 ){
      btreeDiscardAllSavepoints(p);
      commitPhaseTwoEndWriteTxn(p);
      commitPhaseTwoReleaseGraph(p, pBt);
      return SQLITE_OK;
    }
  }
  /* A rollback here would write back the in-transaction baseline, which
  ** names chunks the command only staged; discarding drops them, so the
  ** failed commit is only discarded. */
  rc = sqlite3BtreeCommit(p);
  if( rc!=SQLITE_OK ) commandDiscard(p, pBt);
  return rc;
}

/* A command that reports failure but whose recovery is itself the outcome,
** such as a rebase it had to abort, publishes what it did instead of being
** discarded. */
void doltliteCommandKeepEffects(sqlite3 *db){
  Btree *p = (db && db->nDb>0) ? db->aDb[0].pBt : 0;
  if( p && p->pOps==&prollyBtreeOps && p->bCommandTxn ) p->bCommandKeep = 1;
}

int doltliteInCommandTxn(sqlite3 *db){
  Btree *p = (db && db->nDb>0) ? db->aDb[0].pBt : 0;
  return p && p->pOps==&prollyBtreeOps && p->bCommandTxn
      && p->inTrans==TRANS_WRITE;
}

int sqlite3BtreeCommitPhaseTwo(Btree *p, int bCleanup){
  if( !p ) return SQLITE_OK;
  return btreeReadResult(p, p->pOps->xCommitPhaseTwo(p, bCleanup));
}

int prollyBtreeCommit(Btree *p){
  int rc;
  rc = p->pOps->xCommitPhaseOne(p, 0);
  if( rc==SQLITE_OK ){
    rc = p->pOps->xCommitPhaseTwo(p, 0);
  }
  return rc;
}
int sqlite3BtreeCommit(Btree *p){
  if( !p ) return SQLITE_OK;
  return btreeReadResult(p, p->pOps->xCommit(p));
}

static int restoreFromCommitted(Btree *p){
  assert( p!=0 && p->pBt!=0 );
  if( p->bTxnCheckout ){
    ProllyHash catalog;
    int rc;
    /* A revisited branch may have this transaction's edits in its refs. */
    chunkStoreRollback(p->pBt->pStore);
    p->bForceCatalogReload = 1;
    rc = btreeReloadBranchWorkingStateInto(p, 1, &catalog);
    if( rc==SQLITE_OK ) btreeStoreCommittedFromCurrent(p, &catalog);
    p->bTxnCheckout = 0;
    sqlite3_free(p->zTxnLeftDirty);
    p->zTxnLeftDirty = 0;
    return rc;
  }
  if( prollyHashIsEmpty(&p->committedCatalogHash) ){
    if( p->bCatalogDropped ){
      /* OOM drop: do not install an empty catalog over real tables. Reload. */
      ProllyHash loadedCatHash;
      int rc;
      memset(&loadedCatHash, 0, sizeof(loadedCatHash));
      rc = btreeReloadBranchWorkingStateInto(p, 1, &loadedCatHash);
      if( rc!=SQLITE_OK ) return rc;
      memcpy(p->aMeta, p->committedAMeta, sizeof(p->aMeta));
      btreeStoreCommittedFromCurrent(p, &loadedCatHash);
      p->bCatalogDropped = 0;
      return SQLITE_OK;
    }
    btreeFreeCatalogTables(p);
    initDefaultMeta(p);
    p->cat.iNextTable = 2;
  }else{
    u8 *catData = 0;
    int nCatData = 0;
    int rc = SQLITE_NOTFOUND;
    if( p->pCatalogCache
     && p->nCatalogCache>0
     && !p->bSchemaChangedTxn
     && !p->bMasterRootChangedTxn
     && prollyHashCompare(&p->catalogCacheHash,
                          &p->committedCatalogHash)==0 ){
      const u8 *q;
      int nTables = 0;
      int iFormat = 0;
      int i;
      if( catalogParseHeaderEx(p->pCatalogCache, p->nCatalogCache,
                               &iFormat, &nTables, &q)
       && nTables==p->cat.n ){
        rc = SQLITE_OK;
        for(i=0; i<nTables; i++){
          Pgno iTable;
          u8 flags;
          int nSkip;
          struct TableEntry *pTE;
          if( q + CAT_ENTRY_ITABLE_SIZE + CAT_ENTRY_FLAGS_SIZE
              + PROLLY_HASH_SIZE + PROLLY_HASH_SIZE
              > p->pCatalogCache + p->nCatalogCache ){
            rc = SQLITE_CORRUPT;
            break;
          }
          iTable = (Pgno)prollyBtreeGetU32LE(q);
          pTE = &p->cat.a[i];
          if( pTE->iTable!=iTable ){
            rc = SQLITE_NOTFOUND;
            break;
          }
          if( pTE->pPending ){
            prollyMutMapFree(pTE->pPending);
            sqlite3_free(pTE->pPending);
            pTE->pPending = 0;
          }
          q += CAT_ENTRY_ITABLE_SIZE;
          flags = *q++;
          pTE->flags = flags;
          memcpy(pTE->root.data, q, PROLLY_HASH_SIZE);
          q += PROLLY_HASH_SIZE;
          memcpy(pTE->schemaHash.data, q, PROLLY_HASH_SIZE);
          q += PROLLY_HASH_SIZE;
          if( iFormat!=CATALOG_FORMAT_V3 ){
            int nType, nName, nTbl;
            if( q + 6 > p->pCatalogCache + p->nCatalogCache ){
              rc = SQLITE_CORRUPT;
              break;
            }
            nType = q[0] | (q[1]<<8);
            nName = q[2] | (q[3]<<8);
            nTbl = q[4] | (q[5]<<8);
            q += 6;
            nSkip = nType + nName + nTbl;
          }else{
            if( q + 2 > p->pCatalogCache + p->nCatalogCache ){
              rc = SQLITE_CORRUPT;
              break;
            }
            nSkip = q[0] | (q[1]<<8);
            q += 2;
          }
          if( nSkip<0 || q + nSkip > p->pCatalogCache + p->nCatalogCache ){
            rc = SQLITE_CORRUPT;
            break;
          }
          q += nSkip;
        }
        if( rc==SQLITE_OK && q!=p->pCatalogCache+p->nCatalogCache ){
          rc = SQLITE_CORRUPT;
        }
        if( rc==SQLITE_OK ) doltliteBtreeDropOrderMemos(p);
      }
    }
    if( rc==SQLITE_NOTFOUND ){
      rc = chunkStoreGet(p->pBt->pStore, &p->committedCatalogHash,
                         &catData, &nCatData);
      if( rc!=SQLITE_OK ) return rc;
      rc = deserializeCatalog(p, catData, nCatData);
      sqlite3_free(catData);
    }
    if( rc!=SQLITE_OK ) return rc;
  }
  p->vc = p->committedVc;
  memcpy(p->aMeta, p->committedAMeta, sizeof(p->aMeta));
  return SQLITE_OK;
}

/* Clear TRANS_WRITE before unlocking; sqlite3RollbackAll discards rc. */
static void rollbackAbandonWriteTxn(Btree *p, BtShared *pBt){
  p->inTrans = TRANS_NONE;
  p->inTransaction = TRANS_NONE;
  btreeDiscardAllSavepoints(p);
  p->bSchemaChangedTxn = 0;
  p->bMasterRootChangedTxn = 0;
  p->bTxnCheckout = 0;
  sqlite3_free(p->zTxnLeftDirty);
  p->zTxnLeftDirty = 0;
  btreeReleaseTxnGraphLock(pBt);
  btreeUnpinSnapshot(pBt);
}

static void rollbackResetSchema(Btree *p, int bImmediate){
  if( p->db ){
    Vdbe *pV;
    u32 schemaChange = p->db->mDbFlags & DBFLAG_SchemaChange;
    for(pV=p->db->pVdbe; pV; pV=pV->pVNext){
      if( bImmediate || pV->expired==1 ){
        pV->expired = 1;
      }else{
        pV->expired = 2;
      }
    }
    doltliteResetSchemasPreserveExpiry(p->db);
    p->db->mDbFlags |= schemaChange;
  }else{
    invalidateSchema(p);
  }
}

/* A rollback inside a command's transaction undoes the nested SQL
** transaction the command's code opened, or, with none, everything the
** command did so far; the command's transaction and lock stay. */
static int commandRollback(Btree *p, BtShared *pBt, int tripCode){
  BtCursor *pC;
  int rc;
  for(pC=pBt->pCursor; pC; pC=pC->pNext){
    if( pC->pBtree!=p ) continue;
    if( pC->eState!=CURSOR_FAULT ){
      pC->eState = CURSOR_FAULT;
      pC->skipNext = tripCode ? tripCode : SQLITE_ABORT;
    }
    pC->pMutMap = 0;
    CLEAR_CACHED_PAYLOAD(pC);
    clearMergeCursorState(pC);
    prollyCursorReleaseAll(&pC->pCur);
  }
  rc = p->db ? doltliteNestedTxnRestore(p->db) : SQLITE_NOTFOUND;
  if( rc==SQLITE_NOTFOUND ){
    ProllyHash loadedCatHash;
    chunkStoreRollback(pBt->pStore);
    pBt->pStore->bPublishDeferred = 0;
    if( p->bCommandBranchSaved ){
      sqlite3_free(p->zCommandParkedBranch);
      p->zCommandParkedBranch = p->zBranch;
      p->zBranch = p->zCommandBranch;
      p->zCommandBranch = 0;
      p->bCommandBranchSaved = 0;
      p->nBranchInstall++;
      chunkStoreFollowWorkingSetBasis(pBt->pStore,
                                      p->zBranch ? p->zBranch : "main");
    }
    memset(&loadedCatHash, 0, sizeof(loadedCatHash));
    p->bForceCatalogReload = 1;
    rc = btreeReloadBranchWorkingStateInto(p, 1, &loadedCatHash);
    if( rc==SQLITE_OK ) btreeStoreCommittedFromCurrent(p, &loadedCatHash);
  }
  resetConnectionSchema(p);
  return rc;
}

int prollyBtreeRollback(Btree *p, int tripCode, int writeOnly){
  BtShared *pBt = p->pBt;
  int rc = SQLITE_OK;
  int cursorRc = SQLITE_OK;
  int bSchemaChangedRollback = p->bTxnCheckout || rollbackNeedsSchemaReset(p);
  int bAutocommitOomRollback = writeOnly
      && p->db
      && p->db->autoCommit
      && p->db->mallocFailed;

  sqlite3BtreeClearSqlRowidCache(p, 0);

  if( pBt->inCatalogSerialize ) return SQLITE_OK;
  if( p->bCommandTxn && p->inTrans==TRANS_WRITE ){
    return commandRollback(p, pBt, tripCode);
  }

  if( p->inTrans==TRANS_WRITE ){
    /* A commit that aborted before publishing already released the lock;
    ** the rollback SQLite answers it with still has to undo the txn. */
    if( pBt->bOwnsGraphLock ) PROLLY_ASSERT_GRAPH_LOCKED(pBt);
    {
      BtCursor *pC;
      if( tripCode==SQLITE_OK || writeOnly ){
        for(pC=pBt->pCursor; pC; pC=pC->pNext){
          if( pC->pBtree!=p ) continue;
          if( tripCode && (pC->curFlags & BTCF_WriteFlag)!=0 ) continue;
          if( pC->eState==CURSOR_VALID || pC->eState==CURSOR_SKIPNEXT ){
            cursorRc = saveCursorPosition(pC);
            if( cursorRc!=SQLITE_OK ){
              tripCode = cursorRc;
              writeOnly = 0;
              break;
            }
          }
        }
      }
      for(pC = pBt->pCursor; pC; pC = pC->pNext){
        if( pC->pBtree!=p ) continue;
        if( tripCode && (!writeOnly || (pC->curFlags & BTCF_WriteFlag)!=0) ){
          pC->eState = CURSOR_FAULT;
          pC->skipNext = tripCode;
          pC->bCatalogGone = 1;
          prollyCursorReleaseAll(&pC->pCur);
        }
        pC->pMutMap = 0;
        CLEAR_CACHED_PAYLOAD(pC);
        clearMergeCursorState(pC);
      }
    }
    rc = restoreFromCommitted(p);
    if( rc!=SQLITE_OK ){
      BtCursor *pC;
      for(pC=pBt->pCursor; pC; pC=pC->pNext){
        if( pC->pBtree!=p ) continue;
        if( pC->eState!=CURSOR_FAULT ){
          pC->eState = CURSOR_FAULT;
          pC->skipNext = rc;
        }
        pC->bCatalogGone = 1;
        pC->pMutMap = 0;
        CLEAR_CACHED_PAYLOAD(pC);
        clearMergeCursorState(pC);
        prollyCursorReleaseAll(&pC->pCur);
      }
      btreeFreeCatalogTables(p);
      memset(&p->committedCatalogHash, 0, sizeof(p->committedCatalogHash));
      p->bCatalogDropped = 1;
      p->iLoadedWorkingStateVersion = pBt->iWorkingStateVersion - 1;
      resetConnectionSchema(p);
      chunkStoreRollback(pBt->pStore);
      rollbackAbandonWriteTxn(p, pBt);
      return rc;
    }
    if( bSchemaChangedRollback ){
      rollbackResetSchema(p, p->db && p->db->init.busy==0
        && (p->db->mDbFlags & DBFLAG_SchemaChange)!=0);
    }
    chunkStoreRollback(pBt->pStore);
    if( bAutocommitOomRollback ){
      p->bFilterSchemaPlaceholders = 1;
    }
    /* Autocommit OOM: do not persist a failed DDL as the new baseline. */
    if( !bAutocommitOomRollback && !p->bCatalogDropped
     && !pBt->pStore->bRefsStale ){
      u8 *catData = 0;
      int nCatData = 0;
      ProllyHash catHash = p->committedCatalogHash;
      ProllyHash wsHashWouldBe;
      ProllyHash wsHashOnDisk;
      u8 wsBuf[WS_TOTAL_SIZE];
      int bMatchesDisk = 0;
      const char *zBr = p->zBranch ? p->zBranch : "main";

      rc = sqlite3FaultSim(957) ? SQLITE_NOMEM : SQLITE_OK;
      if( rc==SQLITE_OK && prollyHashIsEmpty(&catHash) ){
        pBt->inCatalogSerialize = 1;
        rc = serializeCatalog(p, &catData, &nCatData);
        pBt->inCatalogSerialize = 0;
        if( rc==SQLITE_OK ){
          prollyHashCompute(catData, nCatData, &catHash);
        }
      }
      if( rc!=SQLITE_OK ){
        rollbackAbandonWriteTxn(p, pBt);
        return rc;
      }
      rc = btreeFillWorkingSetBlob(wsBuf, &catHash, &p->headCommit,
                                   &p->vc.stagedCatalog, p->vc.isMerging,
                                   &p->vc.mergeCommitHash,
                                   &p->vc.conflictsCatalogHash,
                                   p->isRebasing, &p->preRebaseWorkingCat,
                                   &p->rebaseOntoCommit,
                                   p->zRebaseOrigBranch,
                                   p->zRebaseReturnBranch,
                                   &p->vc.constraintViolationsHash);
      if( rc!=SQLITE_OK ){
        sqlite3_free(catData);
        rollbackAbandonWriteTxn(p, pBt);
        return rc;
      }
      prollyHashCompute(wsBuf, WS_TOTAL_SIZE, &wsHashWouldBe);

      if( chunkStoreGetBranchWorkingSet(pBt->pStore, zBr, &wsHashOnDisk)
          ==SQLITE_OK
       && prollyHashCompare(&wsHashWouldBe, &wsHashOnDisk)==0 ){
        bMatchesDisk = 1;
      }

      if( !bMatchesDisk ){
        if( catData ){
          rc = chunkStorePut(pBt->pStore, catData, nCatData, &catHash);
        }
        if( rc==SQLITE_OK ){
          rc = btreeStoreWorkingSetBlob(pBt->pStore, zBr, &catHash,
                                        &p->headCommit, &p->vc.stagedCatalog,
                                        p->vc.isMerging, &p->vc.mergeCommitHash,
                                        &p->vc.conflictsCatalogHash,
                                        p->isRebasing,
                                        &p->preRebaseWorkingCat,
                                        &p->rebaseOntoCommit,
                                        p->zRebaseOrigBranch,
                                        p->zRebaseReturnBranch,
                                        &p->vc.constraintViolationsHash);
        }
        if( rc==SQLITE_OK ){
          rc = chunkStoreSerializeRefs(pBt->pStore);
        }
        if( rc==SQLITE_OK ){
          rc = commitChunkStore(pBt, 0);
        }
      }
      sqlite3_free(catData);
      if( rc!=SQLITE_OK ){
        chunkStoreRollback(pBt->pStore);
        rollbackAbandonWriteTxn(p, pBt);
        return rc;
      }
    }
  }

  commitPhaseTwoEndWriteTxn(p);

  btreeReleaseTxnGraphLock(pBt);
  if( p->inTrans==TRANS_READ ){
    pBt->pStore->snapshotPinned = 1;
  }else{
    btreeUnpinSnapshot(pBt);
  }

  return rc==SQLITE_OK ? cursorRc : rc;
}
int sqlite3BtreeRollback(Btree *p, int tripCode, int writeOnly){
  if( !p ) return SQLITE_OK;
  return btreeReadResult(p, p->pOps->xRollback(p, tripCode, writeOnly));
}

int prollyBtreeBeginStmt(Btree *p, int iStatement){
  if( p->inTrans!=TRANS_WRITE ){
    return SQLITE_ERROR;
  }

  /* First nSavepoint slots are named SAVEPOINTs and must capture tables. */
  while( p->nSavepoint < iStatement ){
    int bStatement = 1;
    if( p->db && p->nSavepoint < p->db->nSavepoint ){
      bStatement = 0;
    }
    {
      int rc = pushSavepoint(p, bStatement);
      if( rc!=SQLITE_OK ) return rc;
    }
  }
  return SQLITE_OK;
}
int sqlite3BtreeBeginStmt(Btree *p, int iStatement){
  if( !p ) return SQLITE_OK;
  return p->pOps->xBeginStmt(p, iStatement);
}

int doltliteBtreeCaptureStatement(void *pArg){
  Btree *p = (Btree*)pArg;
  if( !p || p->pOps!=&prollyBtreeOps ) return SQLITE_OK;
  return ensureStatementSavepointsCaptured(p);
}

static int rollbackCommittedState(Btree *p, BtShared *pBt, int bKeepReaders){
  BtCursor *pC;
  int bSchemaChangedRollback = p->bTxnCheckout || rollbackNeedsSchemaReset(p);
  int rc;
  if( !bKeepReaders || bSchemaChangedRollback
   || (p->db && p->db->mallocFailed)
   || saveAllCursors(p, pBt, 0, 0)!=SQLITE_OK ){
    bKeepReaders = 0;
  }
  rc = restoreFromCommitted(p);
  if( rc!=SQLITE_OK ){
    /* Reload OOM: drop pointers into chunks rollback is about to discard. */
    btreeFreeCatalogTables(p);
    memset(&p->committedCatalogHash, 0, sizeof(p->committedCatalogHash));
    p->bCatalogDropped = 1;
    p->iLoadedWorkingStateVersion = pBt->iWorkingStateVersion - 1;
    for(pC=pBt->pCursor; pC; pC=pC->pNext){
      if( pC->pBtree!=p ) continue;
      if( pC->eState!=CURSOR_FAULT ){
        pC->eState = CURSOR_FAULT;
        pC->skipNext = SQLITE_ABORT;
      }
      pC->bCatalogGone = 1;
      pC->pMutMap = 0;
      CLEAR_CACHED_PAYLOAD(pC);
      clearMergeCursorState(pC);
      prollyCursorReleaseAll(&pC->pCur);
    }
    resetConnectionSchema(p);
    return rc;
  }
  /* Keep an existing fault code; do not clobber SQLITE_ABORT_ROLLBACK. */
  for(pC=pBt->pCursor; pC; pC=pC->pNext){
    if( pC->pBtree!=p ) continue;
    pC->pMutMap = 0;
    CLEAR_CACHED_PAYLOAD(pC);
    clearMergeCursorState(pC);
    if( bKeepReaders && pC->eState!=CURSOR_FAULT ){
      continue;
    }
    if( pC->eState!=CURSOR_FAULT ){
      pC->eState = CURSOR_FAULT;
      pC->skipNext = SQLITE_ABORT;
    }
    pC->bCatalogGone = 1;
    prollyCursorReleaseAll(&pC->pCur);
  }
  if( bSchemaChangedRollback ) resetConnectionSchema(p);
  return SQLITE_OK;
}

static int persistRolledBackSessionState(Btree *p, BtShared *pBt){
  u8 *catData = 0;
  int nCatData = 0;
  ProllyHash catHash = p->committedCatalogHash;
  ProllyHash wsHashWouldBe;
  ProllyHash wsHashOnDisk;
  u8 wsBuf[WS_TOTAL_SIZE];
  const char *zBr = p->zBranch ? p->zBranch : "main";
  int rc = SQLITE_OK;

  PROLLY_ASSERT_GRAPH_LOCKED(pBt);

  if( prollyHashIsEmpty(&catHash) ){
    pBt->inCatalogSerialize = 1;
    rc = serializeCatalog(p, &catData, &nCatData);
    pBt->inCatalogSerialize = 0;
    if( rc!=SQLITE_OK ) return rc;
    prollyHashCompute(catData, nCatData, &catHash);
  }
  rc = btreeFillWorkingSetBlob(wsBuf, &catHash, &p->headCommit,
                               &p->vc.stagedCatalog, p->vc.isMerging,
                               &p->vc.mergeCommitHash,
                               &p->vc.conflictsCatalogHash,
                               p->isRebasing,
                               &p->preRebaseWorkingCat,
                               &p->rebaseOntoCommit,
                               p->zRebaseOrigBranch,
                               p->zRebaseReturnBranch,
                               &p->vc.constraintViolationsHash);
  if( rc!=SQLITE_OK ){
    sqlite3_free(catData);
    return rc;
  }
  prollyHashCompute(wsBuf, WS_TOTAL_SIZE, &wsHashWouldBe);
  if( chunkStoreGetBranchWorkingSet(pBt->pStore, zBr, &wsHashOnDisk)
      ==SQLITE_OK
   && prollyHashCompare(&wsHashWouldBe, &wsHashOnDisk)==0 ){
    sqlite3_free(catData);
    return SQLITE_OK;
  }
  if( catData ){
    rc = chunkStorePut(pBt->pStore, catData, nCatData, &catHash);
  }
  sqlite3_free(catData);
  if( rc!=SQLITE_OK ) return rc;
  rc = btreeStoreWorkingSetBlob(pBt->pStore, zBr, &catHash,
                                &p->headCommit, &p->vc.stagedCatalog,
                                p->vc.isMerging, &p->vc.mergeCommitHash,
                                &p->vc.conflictsCatalogHash,
                                p->isRebasing,
                                &p->preRebaseWorkingCat,
                                &p->rebaseOntoCommit,
                                p->zRebaseOrigBranch,
                                p->zRebaseReturnBranch,
                                &p->vc.constraintViolationsHash);
  if( rc!=SQLITE_OK ) return rc;
  rc = chunkStoreSerializeRefs(pBt->pStore);
  if( rc!=SQLITE_OK ) return rc;
  rc = commitChunkStore(pBt, 0);
  if( rc!=SQLITE_OK ){
    chunkStoreRollback(pBt->pStore);
  }
  return rc;
}

static void btreeDiscardAllSavepoints(Btree *p){
  int j;
  for(j=0; j<p->nSavepoint; j++){
    freeSavepointTables(&p->aSavepointTables[j]);
  }
  p->nSavepoint = 0;
}

static int rollbackAllSavepoints(Btree *p, BtShared *pBt){
  int rc;
  SequenceRef *aTxnSeq = 0;
  int nTxnSeq = 0;
  int bHasTxnSeq = 0;
  /* The savepoint that opened the transaction pushed no btree level, so the
  ** store's copy is what puts the id counters back. */
  if( pBt->pStore->bTxnSequences ){
    aTxnSeq = pBt->pStore->aTxnSequences;
    nTxnSeq = pBt->pStore->nTxnSequences;
    pBt->pStore->aTxnSequences = 0;
    pBt->pStore->nTxnSequences = 0;
    pBt->pStore->bTxnSequences = 0;
    bHasTxnSeq = 1;
  }
  btreeDiscardAllSavepoints(p);
  rc = rollbackCommittedState(p, pBt, 1);
  if( rc!=SQLITE_OK ){
    if( bHasTxnSeq ) csFreeSequenceArray(aTxnSeq, nTxnSeq);
    return rc;
  }
  p->bTxnWrote = 0;
  p->bSchemaChangedTxn = 0;
  p->bMasterRootChangedTxn = 0;
  chunkStoreRollback(pBt->pStore);
  if( pBt->pStore->bRefsStale ){
    if( bHasTxnSeq ) csFreeSequenceArray(aTxnSeq, nTxnSeq);
    return SQLITE_NOMEM;
  }
  if( bHasTxnSeq ){
    pBt->pStore->aTxnSequences = aTxnSeq;
    pBt->pStore->nTxnSequences = nTxnSeq;
    pBt->pStore->bTxnSequences = 1;
    csRestoreTxnSequences(pBt->pStore);
  }
  if( p->db && p->db->isTransactionSavepoint && !p->bCatalogDropped ){
    return persistRolledBackSessionState(p, pBt);
  }
  return SQLITE_OK;
}

/* A checkout is about to move the session off its branch. Each open
** savepoint keeps the refs as they stand, so a rollback to it can put the
** other branches' working sets back as well as its own tables. */
int doltliteSavepointsNoteCheckout(sqlite3 *db){
  Btree *p = db && db->nDb>0 ? db->aDb[0].pBt : 0;
  int i;
  if( !p || p->pOps!=&prollyBtreeOps || p->inTrans!=TRANS_WRITE ){
    return SQLITE_OK;
  }
  for(i=0; i<p->nSavepoint; i++){
    struct SavepointTableState *pState = &p->aSavepointTables[i];
    int rc;
    if( pState->bStatement || pState->bRefs ) continue;
    rc = chunkStoreSnapshotRefs(p->pBt->pStore, &pState->refs);
    if( rc!=SQLITE_OK ) return rc;
    pState->bRefs = 1;
  }
  return SQLITE_OK;
}

/* The tables just restored are those of the savepoint's branch. When the
** session has since moved to another branch, hand them to that branch's
** working set and load the session's branch as the savepoint knew it. */
static int rollbackSavepointBranches(
  Btree *p,
  struct SavepointTableState *pState,
  int *pbReload
){
  ChunkStore *cs = p->pBt->pStore;
  const char *zCur = p->zBranch ? p->zBranch : "main";
  ProllyHash catHash, head;
  u8 *catData = 0;
  int nCatData = 0;
  int rc;

  chunkStoreRestoreSnapshotWorkingSets(cs, &pState->refs);
  pState->bRefs = 0;
  if( strcmp(zCur, pState->zBranch)==0 ){
    chunkStoreAdoptWorkingSetBasis(cs, zCur);
    memset(&p->loadedWorkingSet, 0, sizeof(p->loadedWorkingSet));
    chunkStoreGetBranchWorkingSet(cs, zCur, &p->loadedWorkingSet);
    return SQLITE_OK;
  }

  rc = chunkStoreFindBranch(cs, pState->zBranch, &head);
  if( rc==SQLITE_OK ){
    DoltliteAuthShield shield;
    if( p->db ) doltliteAuthShieldEnter(p->db, &shield);
    rc = doltliteFlushAndSerializeBtreeCatalog(p, &catData, &nCatData);
    if( p->db ) doltliteAuthShieldLeave(&shield);
    if( rc==SQLITE_OK ){
      rc = chunkStorePut(cs, catData, nCatData, &catHash);
    }
    sqlite3_free(catData);
    if( rc==SQLITE_OK ){
      rc = btreeStoreWorkingSetBlob(cs, pState->zBranch, &catHash, &head,
                                    &p->vc.stagedCatalog, p->vc.isMerging,
                                    &p->vc.mergeCommitHash,
                                    &p->vc.conflictsCatalogHash,
                                    p->isRebasing,
                                    &p->preRebaseWorkingCat,
                                    &p->rebaseOntoCommit,
                                    p->zRebaseOrigBranch,
                                    p->zRebaseReturnBranch,
                                    &p->vc.constraintViolationsHash);
    }
  }else if( rc==SQLITE_NOTFOUND ){
    rc = SQLITE_OK;
  }
  if( rc!=SQLITE_OK ) return rc;
  p->bForceCatalogReload = 1;
  *pbReload = 1;
  return btreeReloadBranchWorkingStateInto(p, 1, &catHash);
}

static void detachSavepointRollbackCursors(
  Btree *p,
  BtShared *pBt,
  int faultRc
){
  BtCursor *pC;
  for(pC=pBt->pCursor; pC; pC=pC->pNext){
    if( pC->pBtree!=p ) continue;
    pC->pMutMap = 0;
    CLEAR_CACHED_PAYLOAD(pC);
    clearMergeCursorState(pC);
    if( faultRc!=SQLITE_OK ){
      if( pC->eState!=CURSOR_FAULT ){
        pC->eState = CURSOR_FAULT;
        pC->skipNext = faultRc;
      }
      pC->bCatalogGone = 1;
      prollyCursorReleaseAll(&pC->pCur);
    }
  }
}

static int rollbackNamedSavepoint(Btree *p, BtShared *pBt, int iSavepoint){
  struct SavepointTableState *pState = &p->aSavepointTables[iSavepoint];
  BtCursor *pC;
  int j;
  int rc;
  int bSchemaChangedRollback = rollbackNeedsSchemaReset(p);
  int bStatement = pState->bStatement;
  if( p->db && p->db->mallocFailed ){
    detachSavepointRollbackCursors(p, pBt, SQLITE_NOMEM);
  }else{
    rc = saveAllCursors(p, pBt, 0, 0);
    if( rc!=SQLITE_OK ) return rc;
    detachSavepointRollbackCursors(p, pBt, SQLITE_OK);
  }

  rc = rollbackMutMapsToSavepoint(p, iSavepoint + 1, iSavepoint);
  if( rc!=SQLITE_OK ){
    detachSavepointRollbackCursors(p, pBt, rc);
    return rc;
  }
  if( pState->bTablesCaptured ){
    rc = restoreTablesFromSavepoint(p, pState);
    if( rc!=SQLITE_OK ){
      detachSavepointRollbackCursors(p, pBt, rc);
      return rc;
    }
  }
  restoreSavepointSessionState(p, pState);
  p->bSchemaChangedTxn = pState->bSchemaChangedTxn;
  p->bMasterRootChangedTxn = pState->bMasterRootChangedTxn;
  p->bTxnWrote = pState->bTxnWrote;
  if( pState->bRefs ){
    rc = rollbackSavepointBranches(p, pState, &bSchemaChangedRollback);
    if( rc!=SQLITE_OK ){
      detachSavepointRollbackCursors(p, pBt, rc);
      return rc;
    }
  }
  freeSavepointTables(pState);
  for(j=iSavepoint+1; j<p->nSavepoint; j++){
    freeSavepointTables(&p->aSavepointTables[j]);
  }
  p->nSavepoint = iSavepoint;
  for(pC=pBt->pCursor; pC; pC=pC->pNext){
    struct TableEntry *pTE;
    if( pC->pBtree!=p ) continue;
    pTE = findTable(p, pC->pgnoRoot);
    CLEAR_CACHED_PAYLOAD(pC);
    clearMergeCursorState(pC);
    if( !pTE ){
      pC->pMutMap = 0;
      if( pC->eState!=CURSOR_FAULT ){
        pC->eState = CURSOR_FAULT;
        pC->skipNext = SQLITE_ABORT_ROLLBACK;
      }
      pC->bCatalogGone = 1;
      prollyCursorReleaseAll(&pC->pCur);
    }else{
      pC->pMutMap = (pC->eState!=CURSOR_FAULT)
                      ? (ProllyMutMap*)pTE->pPending : 0;
    }
  }
  if( bSchemaChangedRollback ){
    rollbackResetSchema(p, !bStatement);
  }
  /* Schema was not changed. Leave the cache in place. Clearing it drops an
  ** in-transaction virtual table while that transaction is still open, and
  ** the next use connects a second instance that never sees xRollback. */
  return SQLITE_OK;
}

static int releaseSavepointsFrom(Btree *p, int iSavepoint){
  int j;
  releaseMutMapsToSavepoint(p, iSavepoint + 1);
  if( iSavepoint > 0 ){
    for(j=iSavepoint; j<p->nSavepoint; j++){
      if( p->aSavepointTables[j].nPendingSnapshot>0
       && savepointSameBranch(p->aSavepointTables[iSavepoint-1].zBranch,
                              p->aSavepointTables[j].zBranch)
       && !p->aSavepointTables[iSavepoint-1].bTablesCaptured ){
        int rc = ensureSavepointTablesCaptured(
            p, &p->aSavepointTables[iSavepoint-1]);
        if( rc!=SQLITE_OK ) return rc;
      }
    }
    for(j=iSavepoint; j<p->nSavepoint; j++){
      int rc = inheritPendingSnapshots(&p->aSavepointTables[iSavepoint-1],
                                       &p->aSavepointTables[j]);
      if( rc!=SQLITE_OK ) return rc;
    }
  }
  for(j=iSavepoint; j<p->nSavepoint; j++){
    freeSavepointTables(&p->aSavepointTables[j]);
  }
  p->nSavepoint = iSavepoint;
  return SQLITE_OK;
}

int prollyBtreeSavepoint(Btree *p, int op, int iSavepoint){
  BtShared *pBt;

  if( op==SAVEPOINT_ROLLBACK ) sqlite3BtreeClearSqlRowidCache(p, 0);
  pBt = p->pBt;
  if( pBt==0 || p->inTrans!=TRANS_WRITE ){
    return SQLITE_OK;
  }

  if( op==SAVEPOINT_BEGIN ){
    while( p->nSavepoint < iSavepoint ){
      int rc = pushSavepoint(p, 0);
      if( rc!=SQLITE_OK ) return rc;
    }
    return SQLITE_OK;
  }

  if( op==SAVEPOINT_ROLLBACK ){

    if( iSavepoint>=0 && iSavepoint<p->nSavepoint
     && p->aSavepointTables ){
      return rollbackNamedSavepoint(p, pBt, iSavepoint);
    } else if( iSavepoint>=0 && iSavepoint>=p->nSavepoint ){
      return SQLITE_OK;
    } else if( iSavepoint<0 ){
      return rollbackAllSavepoints(p, pBt);
    }
  } else {

    if( iSavepoint>=0 && iSavepoint<p->nSavepoint ){
      return releaseSavepointsFrom(p, iSavepoint);
    }
  }

  return SQLITE_OK;
}
int sqlite3BtreeSavepoint(Btree *p, int op, int iSavepoint){
  if( !p ) return SQLITE_OK;
  return btreeReadResult(p, p->pOps->xSavepoint(p, op, iSavepoint));
}


#endif /* DOLTLITE_PROLLY */
