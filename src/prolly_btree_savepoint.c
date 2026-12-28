#ifdef DOLTLITE_PROLLY

#include "prolly_btree_int.h"

static void freePendingMap(ProllyMutMap **ppMap){
  if( *ppMap ){
    prollyMutMapFree(*ppMap);
    sqlite3_free(*ppMap);
    *ppMap = 0;
  }
}

static void freeSavepointCatalogSnapshot(struct SavepointTableState *pState){
  if( pState->aCatalogSnapshot ){
    int i;
    for(i=0; i<pState->nTables; i++){
      sqlite3_free(pState->aCatalogSnapshot[i].zName);
    }
    sqlite3_free(pState->aCatalogSnapshot);
    pState->aCatalogSnapshot = 0;
    pState->bCatalogSnapshot = 0;
  }
}

static void copySavepointCatalogEntryFields(
  struct TableEntry *pDst,
  const SavepointCatalogEntry *pSrc
){
  pDst->iTable = pSrc->iTable;
  pDst->iIdent = pSrc->iIdent;
  pDst->root = pSrc->root;
  pDst->schemaHash = pSrc->schemaHash;
  pDst->flags = pSrc->flags;
  pDst->pendingFlushSeekEdits = pSrc->pendingFlushSeekEdits;
  pDst->tableRootKnown = pSrc->tableRootKnown;
  pDst->isTableRoot = pSrc->isTableRoot;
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
  freeSavepointCatalogSnapshot(pState);
  if( pState->aPendingSnapshot ){
    int i;
    for(i=0; i<pState->nPendingSnapshot; i++){
      freePendingMap(&pState->aPendingSnapshot[i].pPending);
    }
    sqlite3_free(pState->aPendingSnapshot);
    pState->aPendingSnapshot = 0;
    pState->nPendingSnapshot = 0;
    pState->nPendingSnapshotAlloc = 0;
  }
  if( pState->aTables ){
    int i;
    for(i=0; i<pState->nTables; i++){
      freePendingMap(&pState->aTables[i].pPending);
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
    pDst->iIdent = pSrc->iIdent;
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
  freeSavepointCatalogSnapshot(pState);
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
    freeSavepointCatalogSnapshot(pState);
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
      freePendingMap(&pChild->aPendingSnapshot[i].pPending);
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
      freePendingMap(&pSnap->pPending);
      continue;
    }
    if( findPendingSnapshotIndex(pParent, pSnap->iTable) >= 0 ){
      freePendingMap(&pSnap->pPending);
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
        freePendingMap(&pSnap);
        if( pMap ){
          assert( pMap->isIntKey == bIntKey );
          rc = prollyMutMapRollbackToSavepoint(pMap, level);
          if( rc!=SQLITE_OK ) return rc;
        }
        continue;
      }
      freePendingMap(&pMap);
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
      pNewPending->clearEpoch = pPending->clearEpoch + 1;
      rc = appendPendingSnapshot(pState, iTable, pPending);
      if( rc!=SQLITE_OK ){
        freePendingMap(&pNewPending);
        return rc;
      }
      *ppPending = pNewPending;
      tableEntryBumpFlushEpoch(findTable(pBtree, iTable));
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
    freePendingMap(ppPending);
  }
  *ppPending = pFlushMap;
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
      freePendingMap(&pMap);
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
          copySavepointCatalogEntryFields(
              &pBtree->cat.a[k], &pState->aCatalogSnapshot[k]);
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
          copySavepointCatalogEntryFields(pDst, pSrc);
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
            freePendingMap(&pSnap);
          }else{
            rc = prollyMutMapRollbackToSavepoint(pSnap, iThis + 1);
            if( rc!=SQLITE_OK ){
              freePendingMap(&pSnap);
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
  memset(pState, 0, sizeof(*pState));
  pState->bStatement = (u8)bStatement;
  pState->bSchemaChangedTxn = pBtree->bSchemaChangedTxn;
  pState->bMasterRootChangedTxn = pBtree->bMasterRootChangedTxn;
  pState->bTxnWrote = pBtree->bTxnWrote;
  pState->zBranch = sqlite3_mprintf("%s",
      pBtree->zBranch ? pBtree->zBranch : "main");
  if( !pState->zBranch ) return SQLITE_NOMEM;
  rc = doltliteBtreeFlushPendingSequences(pBtree);
  if( rc!=SQLITE_OK ){
    freeSavepointTables(pState);
    return rc;
  }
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
    dropCatalogAfterRestoreOom(p, pBt, SQLITE_ABORT);
    return rc;
  }
  /* Keep an existing fault code; do not clobber SQLITE_ABORT_ROLLBACK. */
  if( bKeepReaders ){
    for(pC=pBt->pCursor; pC; pC=pC->pNext){
      if( pC->pBtree!=p ) continue;
      if( pC->eState==CURSOR_FAULT ){
        faultBtreeCursor(pC, SQLITE_ABORT, 1, 1);
      }else{
        resetCursorTransientState(pC);
      }
    }
  }else{
    detachBtreeCursors(p, pBt, SQLITE_ABORT, 1, 1);
  }
  if( bSchemaChangedRollback ) resetConnectionSchema(p);
  return SQLITE_OK;
}

void btreeDiscardAllSavepoints(Btree *p){
  int j;
  for(j=0; j<p->nSavepoint; j++){
    freeSavepointTables(&p->aSavepointTables[j]);
  }
  p->nSavepoint = 0;
  doltliteBtreeClearPendingSequence(p, 0);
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
    return persistRolledBackSessionState(p, pBt, 0);
  }
  return SQLITE_OK;
}

/* A checkout is about to move the session off its branch. Each open
** savepoint keeps the refs as they stand, so a rollback to it can put the
** other branches' working sets back as well as its own tables. */
int doltliteSavepointsNoteCheckout(sqlite3 *db){
  Btree *p = db && db->nDb>0 ? db->aDb[0].pBt : 0;
  int i;
  if( !btreeIsProlly(p) || p->inTrans!=TRANS_WRITE ){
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
      rc = chunkStorePutCatalog(cs, catData, nCatData, &catHash);
    }
    sqlite3_free(catData);
    if( rc==SQLITE_OK ){
      BtreeBranchState ws;
      btreeSessionWorkingSetState(p, &catHash, &head, &ws);
      rc = btreeStoreWorkingSetState(cs, pState->zBranch, &ws);
    }
  }else if( rc==SQLITE_NOTFOUND ){
    rc = SQLITE_OK;
  }
  if( rc!=SQLITE_OK ) return rc;
  p->bForceCatalogReload = 1;
  *pbReload = 1;
  return btreeReloadBranchWorkingStateInto(p, 1, &catHash);
}

static int rollbackNamedSavepoint(Btree *p, BtShared *pBt, int iSavepoint){
  struct SavepointTableState *pState = &p->aSavepointTables[iSavepoint];
  BtCursor *pC;
  int j;
  int rc;
  int bSchemaChangedRollback = rollbackNeedsSchemaReset(p);
  int bStatement = pState->bStatement;
  if( p->db && p->db->mallocFailed ){
    detachBtreeCursors(p, pBt, SQLITE_NOMEM, 1, 1);
  }else{
    rc = saveAllCursors(p, pBt, 0, 0);
    if( rc!=SQLITE_OK ) return rc;
    detachBtreeCursors(p, pBt, SQLITE_OK, 1, 1);
  }

  rc = rollbackMutMapsToSavepoint(p, iSavepoint + 1, iSavepoint);
  if( rc!=SQLITE_OK ){
    detachBtreeCursors(p, pBt, rc, 1, 1);
    return rc;
  }
  if( pState->bTablesCaptured ){
    rc = restoreTablesFromSavepoint(p, pState);
    if( rc!=SQLITE_OK ){
      detachBtreeCursors(p, pBt, rc, 1, 1);
      return rc;
    }
  }
  restoreSavepointSessionState(p, pState);
  doltliteBtreeClearPendingSequence(p, 0);
  p->bSchemaChangedTxn = pState->bSchemaChangedTxn;
  p->bMasterRootChangedTxn = pState->bMasterRootChangedTxn;
  p->bTxnWrote = pState->bTxnWrote;
  if( pState->bRefs ){
    rc = rollbackSavepointBranches(p, pState, &bSchemaChangedRollback);
    if( rc!=SQLITE_OK ){
      detachBtreeCursors(p, pBt, rc, 1, 1);
      return rc;
    }
  }
  freeSavepointTables(pState);
  for(j=iSavepoint+1; j<p->nSavepoint; j++){
    freeSavepointTables(&p->aSavepointTables[j]);
  }
  p->nSavepoint = iSavepoint;
  {
    int k, bAny = 0;
    for(k=0; k<p->cat.n; k++){
      ProllyMutMap *pM = (ProllyMutMap*)p->cat.a[k].pPending;
      tableEntryBumpFlushEpoch(&p->cat.a[k]);
      if( pM ){
        pM->syncTableRoot = 0;
        pM->seekMissKind = 0;
        pM->probeMissKind = 0;
        if( pM->nNeedVerify>0 ) bAny = 1;
      }
    }
    if( p->bHasDeferredVerify ) p->bHasDeferredVerify = (u8)bAny;
  }
  for(pC=pBt->pCursor; pC; pC=pC->pNext){
    struct TableEntry *pTE;
    if( pC->pBtree!=p ) continue;
    pTE = findTable(p, pC->pgnoRoot);
    if( !pTE ){
      faultBtreeCursor(pC, SQLITE_ABORT_ROLLBACK, 1, 1);
    }else{
      resetCursorTransientState(pC);
      if( pC->eState!=CURSOR_FAULT ){
        pC->pMutMap = (ProllyMutMap*)pTE->pPending;
      }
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
  if( p->bHasDeferredVerify ){
    int k, bAny = 0;
    for(k=0; k<p->cat.n; k++){
      ProllyMutMap *pM = (ProllyMutMap*)p->cat.a[k].pPending;
      if( pM && pM->nNeedVerify>0 ){ bAny = 1; break; }
    }
    p->bHasDeferredVerify = (u8)bAny;
  }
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

void doltliteBtreeBindSyncParent(BtCursor *pCur, Index *pIdx){
  Table *pTab;
  if( !pCur || pCur->pCurOps!=&prollyCursorOps || pCur->syncParentChecked ) return;
  pCur->syncParentChecked = 1; pCur->syncParentRoot = 0;
  if( !pIdx || !pIdx->pTable || IsPrimaryKeyIndex(pIdx)
   || pIdx->bHasExpr || pIdx->pPartIdxWhere || pIdx->uniqNotNull ) return;
  pTab = pIdx->pTable;
  if( HasRowid(pTab) ){
    if( pIdx->nColumn<1 || pIdx->aiColumn[pIdx->nColumn-1]!=XN_ROWID ) return;
    pCur->syncParentRoot = pTab->tnum; pCur->syncParentIsInt = 1;
    pCur->syncParentPkCol = 1; pCur->aSyncPkColIdx[0] = (u8)(pIdx->nColumn - 1);
  }else{
    Index *pPk = sqlite3PrimaryKeyIndex(pTab);
    int j, nPk;
    if( !pPk || pPk->nKeyCol<=0 || pPk->nKeyCol>4 || pIdx->nColumn>8 ) return;
    nPk = pPk->nKeyCol;
    for(j=0; j<nPk; j++){
      int m, found = -1;
      if( pPk->aSortOrder[j]!=SQLITE_SO_ASC
       || (pPk->azColl[j] && sqlite3StrICmp(pPk->azColl[j], sqlite3StrBINARY)!=0) ) return;
      for(m=0; m<pIdx->nColumn; m++){
        if( pIdx->aiColumn[m]==pPk->aiColumn[j] ){
          if( pIdx->aSortOrder[m]!=SQLITE_SO_ASC
           || (pIdx->azColl[m] && sqlite3StrICmp(pIdx->azColl[m], sqlite3StrBINARY)!=0) ) return;
          found = m; break;
        }
      }
      if( found<0 ) return;
      pCur->aSyncPkColIdx[j] = (u8)found;
    }
    pCur->syncParentRoot = pPk->tnum; pCur->syncParentIsInt = 0;
    pCur->syncParentPkCol = (u8)nPk;
  }
}

void doltliteBtreeBindSyncParentFromSchema(BtCursor *pCur, sqlite3 *db, int iDb){
  HashElem *pElem;
  Schema *pSchema;
  if( !pCur || pCur->pCurOps!=&prollyCursorOps || pCur->syncParentChecked ) return;
  if( !db || iDb<0 || iDb>=db->nDb || !db->aDb[iDb].pSchema ){ pCur->syncParentChecked = 1; return; }
  pSchema = db->aDb[iDb].pSchema;
  for(pElem=sqliteHashFirst(&pSchema->idxHash); pElem; pElem=sqliteHashNext(pElem)){
    Index *pIdx = (Index*)sqliteHashData(pElem);
    if( pIdx && pIdx->tnum==pCur->pgnoRoot ){ doltliteBtreeBindSyncParent(pCur, pIdx); return; }
  }
  pCur->syncParentChecked = 1;
}
void doltliteBtreeClearIdxSync(BtCursor *pCur){
  struct TableEntry *pTE;
  if( !pCur || pCur->pCurOps!=&prollyCursorOps ) return;
  pCur->bNextInsertLockstep = 0; pCur->syncParentRoot = 0;
  pTE = cursorTableEntry(pCur);
  if( pTE && pTE->pPending ) ((ProllyMutMap*)pTE->pPending)->syncTableRoot = 0;
}
void doltliteBtreeMarkNextInsertLockstep(BtCursor *pCur){
  if( pCur && pCur->pCurOps==&prollyCursorOps ) pCur->bNextInsertLockstep = 1;
}
int prollyTrySyncedIndexDelete(
  BtCursor *pCur, struct TableEntry *pTE, const Mem *aKeyMem, int nField,
  const u8 *aKey, int nKey, const u16 *aOff, int bCanDefer, int *pbDone, int *pRes
){
  struct TableEntry *pTabTE;
  ProllyMutMap *pTabMap, *pMap;
  ProllyMutMapEntry *pDelEntry = 0;
  int rc;
  *pbDone = 0;
  if( !pCur->syncParentRoot || !pTE || !bCanDefer || pCur->isTableRoot || pCur->pgnoRoot<=1 ) return SQLITE_OK;
  pTabTE = syncParentTableEntry(pCur);
  if( !pTabTE ) return SQLITE_OK;
  if( pTabTE->flushEpoch==0 ) pTabTE->flushEpoch = 1;
  pTabMap = (ProllyMutMap*)pTabTE->pPending;
  pMap = (ProllyMutMap*)pTE->pPending;
  if( !pMap || pMap->nEntries==0 || !pTabMap
   || pMap->syncTableRoot!=pTabTE->iTable || pMap->syncTableEpoch!=pTabTE->flushEpoch
   || pMap->syncTabClearEpoch!=pTabMap->clearEpoch
   || pTabMap->seekMissKind==0 || pTabMap->seekMissGen!=pTabMap->generation
   || pMap->lastSyncDelToken==pTabMap->seekMissToken
   || !syncPkMatchesKey(pCur, aKeyMem, nField, aKey, aOff,
                        pTabMap->aSeekMissKey, (int)pTabMap->nSeekMissKey,
                        pTabMap->seekMissIntKey) ) return SQLITE_OK;
  if( prollyHashIsEmpty(&pTE->root) ){ *pRes = 1; *pbDone = 1; return SQLITE_OK; }
  pCur->pBtree->bTxnWrote = 1;
  rc = prollyPrepareCursorWrite(pCur);
  if( rc!=SQLITE_OK ) return btreeReadResult(pCur->pBtree, rc);
  if( pCur->pBt->nIncrblobCur ){
    prollyInvalidateIncrblobCursorsByKey(pCur->pBt, pCur->pgnoRoot, aKey, nKey);
  }
  pMap = pCur->pMutMap;
  rc = prollyMutMapAppendAbsentUnhashed(pMap, aKey, nKey, 0, 0, 0, PROLLY_EDIT_DELETE, &pDelEntry);
  if( rc!=SQLITE_OK ) return btreeReadResult(pCur->pBtree, rc);
  if( pDelEntry && !pDelEntry->bNeedVerify ){
    pDelEntry->bNeedVerify = 1; pMap->nNeedVerify++; pCur->pBtree->bHasDeferredVerify = 1;
    if( pCur->pBtree->db ) pCur->pBtree->db->bHasDeferredIdxVerify = 1;
  }
  pMap->lastSyncDelToken = pTabMap->seekMissToken;
  *pbDone = 1; *pRes = 0;
  return SQLITE_OK;
}
int prollyTrySyncedIndexInsert(
  BtCursor *pCur, const BtreePayload *pPayload, const u8 *pSortKey, int nSortKey,
  const u16 *aOff, int nOffField, const u8 *pVal, int nVal,
  ProllyMutMapEntry **ppEntry, int *pbDone
){
  struct TableEntry *pTabTE;
  ProllyMutMap *pTabMap, *pMap = pCur->pMutMap;
  int rc;
  *pbDone = 0;
  if( !pMap || !pCur->syncParentRoot ) return SQLITE_OK;
  pTabTE = syncParentTableEntry(pCur);
  if( !pTabTE ) return SQLITE_OK;
  if( pTabTE->flushEpoch==0 ) pTabTE->flushEpoch = 1;
  pTabMap = (ProllyMutMap*)pTabTE->pPending;
  if( pMap->nEntries==0 ){
    prollyBindSyncedIndexMap(pCur, pMap);
    rc = prollyMutMapAppendAbsentUnhashed(pMap, pSortKey, nSortKey, 0, pVal, nVal, PROLLY_EDIT_INSERT, ppEntry);
    if( rc==SQLITE_OK && pTabMap && pTabMap->probeMissKind ) pMap->lastSyncInsToken = pTabMap->probeMissToken;
    *pbDone = 1; return rc;
  }
  if( !pTabMap || pMap->syncTableRoot!=pTabTE->iTable || pMap->syncTableEpoch!=pTabTE->flushEpoch
   || pMap->syncTabClearEpoch!=pTabMap->clearEpoch
   || pTabMap->probeMissKind==0 || pTabMap->probeMissGen!=pTabMap->generation
   || pMap->lastSyncInsToken==pTabMap->probeMissToken
   || !syncPkMatchesKey(pCur, pPayload->aMem, nOffField, pSortKey, aOff,
                        pTabMap->aProbeMissKey, (int)pTabMap->nProbeMissKey,
                        pTabMap->probeMissIntKey) ) return SQLITE_OK;
  rc = prollyMutMapAppendAbsentUnhashed(pMap, pSortKey, nSortKey, 0, pVal, nVal, PROLLY_EDIT_INSERT, ppEntry);
  if( rc==SQLITE_OK ) pMap->lastSyncInsToken = pTabMap->probeMissToken;
  *pbDone = 1;
  return rc;
}
void doltliteBtreeReserveMutMap(BtCursor *pCur, int nAddEntries, int bWantHash){
  ProllyMutMap *pMap;
  if( !pCur || pCur->pCurOps!=&prollyCursorOps || !pCur->pBtree
   || pCur->pBtree->inTrans!=TRANS_WRITE || !(pCur->curFlags & BTCF_WriteFlag)
   || pCur->pgnoRoot<=1 || nAddEntries<32 ) return;
  if( prollyPrepareCursorWrite(pCur)!=SQLITE_OK ) return;
  pMap = pCur->pMutMap;
  if( pMap ) (void)prollyMutMapReserve(pMap, pMap->nEntries + nAddEntries, bWantHash);
}

#endif /* DOLTLITE_PROLLY */
