#ifdef DOLTLITE_PROLLY

#include "prolly_btree_int.h"
void btreeTakeCatalogCache(Btree *p, u8 **ppData, int nData,
                           const ProllyHash *pHash){
  if( p->pCatalogCache ){
    if( p->pCatalogScratch ) sqlite3_free(p->pCatalogScratch);
    p->pCatalogScratch = p->pCatalogCache;
    p->nCatalogScratchCap = p->nCatalogCache;
  }
  p->pCatalogCache = *ppData;
  *ppData = 0;
  p->nCatalogCache = nData;
  if( pHash ){
    p->catalogCacheHash = *pHash;
  }else{
    memset(&p->catalogCacheHash, 0, sizeof(p->catalogCacheHash));
  }
}
int btreeBranchDeletedByPeer(Btree *p, BtShared *pBt){
  const char *zBranchName;
  if( prollyHashIsEmpty(&p->headCommit)
   || p->isDetached
   || pBt->pStore->refs.nBranches<=0 ){
    return 0;
  }
  zBranchName = p->zBranch ? p->zBranch : "main";
  return chunkStoreFindBranch(pBt->pStore, zBranchName, 0)==SQLITE_NOTFOUND;
}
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
static int btreeCheckReadUpgradeSnapshot(Btree *p, BtShared *pBt){
  int bChanged = 0;
  int rc;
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
  return SQLITE_OK;
}
static int btreeRefreshWriteWorkingState(
  Btree *p,
  BtShared *pBt,
  int bStoreChanged,
  u32 oldReloadGen
){
  const char *zBranch = p->zBranch ? p->zBranch : "main";
  int bPeerWrite;
  int bStaleHead = 0;
  ProllyHash loadedCatHash;
  ProllyHash branchTip;
  int rc;
  /* bStoreChanged is any refresh, including another branch. Only a peer
  ** write to this branch's working set changes the data version: a cached
  ** vtab index otherwise keeps the old cookie and writes into the new
  ** catalog. The basis is captured before the reload, which adopts it.
  ** bStaleHead is that same peer tip already in memory while this session
  ** still names the previous one, which is what a spent signal leaves. */
  bPeerWrite = btreeWorkingSetMoved(p)
      || chunkStoreWorkingSetMovedFromBasis(pBt->pStore, zBranch);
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
  btreeStoreCommittedFromCurrent(p, 0);
  return SQLITE_OK;
}
static int btreeBeginWriteTrans(Btree *p, BtShared *pBt){
  int bStoreChanged = 0;
  int nSavepointStart = p->nSavepoint;
  u32 oldReloadGen = pBt->pStore->reloadGen;
  int rc;
  if( p->isDetached || (pBt->btsFlags & BTS_READ_ONLY)
   || (p->db && (p->db->flags & SQLITE_QueryOnly)!=0) ){
    return SQLITE_READONLY;
  }
  pBt->pStore->bLockWaitOnBusy = 0;
  do {
    rc = chunkStoreLockAndRefreshChanged(pBt->pStore, &bStoreChanged);
    pBt->pStore->bLockWaitOnBusy = 1;
  }while( rc==SQLITE_BUSY && prollyInvokeBusyHandler(pBt) );
  pBt->pStore->bLockWaitOnBusy = 0;
  if( rc!=SQLITE_OK ) return rc;
  if( p->inTrans==TRANS_READ ){
    rc = btreeCheckReadUpgradeSnapshot(p, pBt);
    if( rc!=SQLITE_OK ) return rc;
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
  rc = btreeRefreshWriteWorkingState(p, pBt, bStoreChanged, oldReloadGen);
  if( rc!=SQLITE_OK ) return rc;
  /* Refuse writes onto a peer-deleted branch: persist would resurrect it.
  ** Last safe refusal point before phase two. Empty refs/head are seeding. */
  if( btreeBranchDeletedByPeer(p, pBt) ){
    p->bBeginTransBranchMissing = 1;
    chunkStoreUnlock(pBt->pStore);
    return SQLITE_BUSY_SNAPSHOT;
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
  return SQLITE_OK;
}
int prollyBtreeBeginTrans(Btree *p, int wrFlag, int *pSchemaVersion){
  BtShared *pBt = p->pBt;
  int rc;
  if( p->inTrans==TRANS_WRITE && p->bPresenceSynced && !p->bDeferredOpen
   && !pBt->pStore->notADatabase && !p->bCommandTxn ){
    p->bBeginTransBranchMissing = 0; p->bReadBranchMissing = 0;
    if( pSchemaVersion ) *pSchemaVersion = (int)p->aMeta[BTREE_SCHEMA_VERSION];
    return SQLITE_OK;
  }
  doltliteBtreeSyncPresence(p);
  p->bBeginTransBranchMissing = 0; p->bReadBranchMissing = 0;
  if( pSchemaVersion ) *pSchemaVersion = (int)p->aMeta[BTREE_SCHEMA_VERSION];
  if( pBt->pStore->bDamageFinger && p->inTrans==TRANS_NONE ){
    rc = btreeRefreshFromDisk(p);
    if( rc!=SQLITE_OK ) return rc;
    if( pSchemaVersion ) *pSchemaVersion = (int)p->aMeta[BTREE_SCHEMA_VERSION];
  }
  if( pBt->pStore->notADatabase ) return SQLITE_NOTADB;
  if( p->bDeferredOpen ){
    rc = doltliteBtreeHydrateDeferred(p);
    if( rc!=SQLITE_OK ) return rc;
    if( pSchemaVersion ) *pSchemaVersion = (int)p->aMeta[BTREE_SCHEMA_VERSION];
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
    rc = btreeBeginWriteTrans(p, pBt);
    if( rc!=SQLITE_OK ) return rc;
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
int sqlite3BtreeBeginTrans(Btree *p, int wrFlag, int *pSchemaVersion){
  int rc;
  if( !p ) return SQLITE_OK;
  if( p->inTrans==TRANS_WRITE && p->pOps==&prollyBtreeOps && p->bPresenceSynced
   && !p->bDeferredOpen && !p->bCommandTxn && !p->pBt->pStore->notADatabase
   && (!wrFlag || !p->db || p->db->nDb<=0 || !p->db->aDb[0].pBt || !p->db->aDb[0].pBt->isDetached) ){
    p->bBeginTransBranchMissing = 0; p->bReadBranchMissing = 0;
    if( pSchemaVersion ) *pSchemaVersion = (int)p->aMeta[BTREE_SCHEMA_VERSION];
    return SQLITE_OK;
  }
  if( wrFlag && p->db && p->db->nDb>0 && p->db->aDb[0].pBt && p->db->aDb[0].pBt->isDetached ){
    int i;
    for(i=0; i<p->db->nDb; i++) if( p->db->aDb[i].pBt==p ) return SQLITE_READONLY;
  }
  if( (rc = doltliteBtreeCheckEmptyEngine(p))!=SQLITE_OK ) return rc;
  return btreeReadResult(p, p->pOps->xBeginTrans(p, wrFlag, pSchemaVersion));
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
void btreeUnpinSnapshot(BtShared *pBt){
  if( !btreeStoreSiblingInTxn(pBt) ) pBt->pStore->snapshotPinned = 0;
}
void btreeReleaseTxnGraphLock(BtShared *pBt){
  if( pBt->bOwnsGraphLock ){
    pBt->bOwnsGraphLock = 0;
    chunkStoreUnlock(pBt->pStore);
  }
}
void commitPhaseTwoReleaseGraph(Btree *p, BtShared *pBt){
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
void faultBtreeCursor(
  BtCursor *pC,
  int faultRc,
  int bCatalogGone,
  int bPreserveExistingFault
){
  if( !bPreserveExistingFault || pC->eState!=CURSOR_FAULT ){
    pC->eState = CURSOR_FAULT;
    pC->skipNext = faultRc;
  }
  if( bCatalogGone ) pC->bCatalogGone = 1;
  resetCursorTransientState(pC);
  prollyCursorReleaseAll(&pC->pCur);
}
void detachBtreeCursors(
  Btree *p,
  BtShared *pBt,
  int faultRc,
  int bCatalogGone,
  int bPreserveExistingFault
){
  BtCursor *pC;
  for(pC=pBt->pCursor; pC; pC=pC->pNext){
    if( pC->pBtree!=p ) continue;
    if( faultRc!=SQLITE_OK ){
      faultBtreeCursor(pC, faultRc, bCatalogGone, bPreserveExistingFault);
    }else{
      resetCursorTransientState(pC);
    }
  }
}
void dropCatalogAfterRestoreOom(Btree *p, BtShared *pBt, int faultRc){
  if( faultRc!=SQLITE_OK ){
    detachBtreeCursors(p, pBt, faultRc, 1, 1);
  }
  btreeFreeCatalogTables(p);
  memset(&p->committedCatalogHash, 0, sizeof(p->committedCatalogHash));
  p->bCatalogDropped = 1;
  p->iLoadedWorkingStateVersion = pBt->iWorkingStateVersion - 1;
  resetConnectionSchema(p);
}
static void clearWriteTxnMeta(Btree *p){
  btreeDiscardAllSavepoints(p);
  p->bSchemaChangedTxn = 0;
  p->bMasterRootChangedTxn = 0;
  p->bHasDeferredVerify = 0;
  p->bTxnCheckout = 0;
  sqlite3_free(p->zTxnLeftDirty);
  p->zTxnLeftDirty = 0;
}
int commitPhaseTwoStageCatalog(
  Btree *p,
  BtShared *pBt,
  u8 **ppCatData,
  int *pnCatData,
  ProllyHash *pCatHash
){
  BtreeBranchState ws;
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
  btreeSessionWorkingSetState(p, pCatHash, &p->headCommit, &ws);
  rc = btreeStoreWorkingSetState(pBt->pStore, zBr, &ws);
  if( rc!=SQLITE_OK ) return rc;
  return chunkStoreSerializeRefs(pBt->pStore);
}
int commitPhaseTwoPrepSchemaReload(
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
        faultBtreeCursor(pC, SQLITE_ABORT, 0, 0);
      }else{
        resetCursorTransientState(pC);
      }
    }else{
      faultBtreeCursor(pC, SQLITE_ABORT, 0, 0);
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
      pVC->cacheStatus = CACHE_STALE; pVC->aRow = 0; pVC->idxRowidCacheValid = 0;
    }
  }
  for(pC=p->pBt->pCursor; pC; pC=pC->pNext){
    TableEntry *pTE;
    if( pC->pBtree!=p || pC->eState==CURSOR_FAULT ) continue;
    pTE = findTable(p, pC->pgnoRoot);
    if( pTE && findTable(pReload, pTE->iCommitTable) ){
      pC->pgnoRoot = pTE->iCommitTable;
    }else{
      faultBtreeCursor(pC, SQLITE_ABORT, 0, 0);
    }
  }
}
/* Remap main's in-memory Schema tnums in place across canonical DDL commits
** instead of discarding and reparsing sqlite_master; fall back on any hazard. */
static int commitPhaseTwoRemapSchemaInPlace(Btree *p, Btree *pReload){
  sqlite3 *db = p->db;
  Schema *pSchema;
  HashElem *pElem;
  u8 aSeen[256];
  int nMatched = 0, nReloadRoots = 0, i;
  if( !db || db->nDb!=2 || db->aDb[0].pBt!=p
   || (pSchema = db->aDb[0].pSchema)==0
   || db->nSchemaLock!=0 || db->bPendingSchemaReset!=0 || db->init.busy!=0
   || db->pVcCommand!=0 || db->pDisconnect!=0 || p->bTxnCheckout
   || p->bJoinedPublish || p->bCommandTxn
   || (db->flags & (SQLITE_WriteSchema|SQLITE_ResetDatabase))!=0
   || !DbHasProperty(db, 0, DB_SchemaLoaded)
   || DbHasProperty(db, 0, DB_ResetWanted)
   || pSchema->schema_cookie!=(int)p->aMeta[BTREE_SCHEMA_VERSION]
   || pSchema->file_format!=(u8)pReload->aMeta[BTREE_FILE_FORMAT]
   || pSchema->enc!=(u8)pReload->aMeta[BTREE_TEXT_ENCODING]
   || pReload->cat.n>(int)sizeof(aSeen) ){
    return 0;
  }
  memset(aSeen, 0, (size_t)pReload->cat.n);
  for(i=0; i<pReload->cat.n; i++){
    if( pReload->cat.a[i].iTable>=2 ) nReloadRoots++;
  }
  for(pElem=sqliteHashFirst(&pSchema->tblHash); pElem; pElem=sqliteHashNext(pElem)){
    Table *pTab = (Table*)sqliteHashData(pElem);
    TableEntry *pOld, *pNew;
    Index *pIdx;
    int idx;
    if( IsVirtual(pTab) ) return 0;
    if( IsView(pTab) ){ if( pTab->tnum!=0 ) return 0; continue; }
    if( pTab->tnum==1 && sqlite3_stricmp(pTab->zName, "sqlite_master")==0 ) continue;
    if( pTab->tnum<2 || (pOld = findTable(p, pTab->tnum))==0
     || pOld->iCommitTable<2 || pOld->iRenameTable==(Pgno)0xffffffffU
     || (pNew = findTable(pReload, pOld->iCommitTable))==0 ){
      return 0;
    }
    idx = (int)(pNew - pReload->cat.a);
    if( aSeen[idx] ) return 0;
    aSeen[idx] = 1; nMatched++;
    for(pIdx=pTab->pIndex; pIdx; pIdx=pIdx->pNext){
      if( sqlite3HashFind(&pSchema->idxHash, pIdx->zName)!=pIdx ) return 0;
    }
  }
  for(pElem=sqliteHashFirst(&pSchema->idxHash); pElem; pElem=sqliteHashNext(pElem)){
    Index *pIdx = (Index*)sqliteHashData(pElem);
    TableEntry *pOld, *pNew;
    int idx;
    if( pIdx->tnum<2 || (pOld = findTable(p, pIdx->tnum))==0
     || pOld->iCommitTable<2 || (pNew = findTable(pReload, pOld->iCommitTable))==0 ){
      return 0;
    }
    idx = (int)(pNew - pReload->cat.a);
    if( pIdx->pTable && !HasRowid(pIdx->pTable) && IsPrimaryKeyIndex(pIdx) ){
      if( pIdx->tnum!=pIdx->pTable->tnum || !aSeen[idx] ) return 0;
    }else{
      if( aSeen[idx] ) return 0;
      aSeen[idx] = 1; nMatched++;
    }
  }
  if( nMatched!=nReloadRoots ) return 0;
  for(pElem=sqliteHashFirst(&pSchema->idxHash); pElem; pElem=sqliteHashNext(pElem)){
    Index *pIdx = (Index*)sqliteHashData(pElem);
    pIdx->tnum = findTable(p, pIdx->tnum)->iCommitTable;
  }
  for(pElem=sqliteHashFirst(&pSchema->tblHash); pElem; pElem=sqliteHashNext(pElem)){
    Table *pTab = (Table*)sqliteHashData(pElem);
    if( IsOrdinaryTable(pTab) && pTab->tnum>=2 ){
      TableEntry *pOld = findTable(p, pTab->tnum);
      pTab->tnum = pOld->iCommitTable;
      if( pOld->iRenameTable ) pTab->u.tab.addColOffset = (int)pOld->iRenameTable;
    }
  }
  pSchema->schema_cookie = (int)pReload->aMeta[BTREE_SCHEMA_VERSION];
  pSchema->iGeneration++;
  db->mDbFlags &= ~(DBFLAG_SchemaChange|DBFLAG_SchemaKnownOk);
  return 1;
}
void commitPhaseTwoAdoptReloadedCatalog(Btree *p, Btree *pReload, int *pbHaveReload){
  int bRemappedSchema = 0;
  u64 aNewTrusted[BTREE_TRUSTED_CLEAN_WORDS];
  if( p->db ) sqlite3ExpirePreparedStatements(p->db, 1);
  if( *pbHaveReload ){
    btreeRemapTrustedCleanForReload(p, pReload, aNewTrusted);
    commitPhaseTwoRemapReaders(p, pReload);
    if( p->db ) bRemappedSchema = commitPhaseTwoRemapSchemaInPlace(p, pReload);
    btreeFreeCatalogTables(p);
    p->cat = pReload->cat;
    memcpy(p->aTrustedClean, aNewTrusted, sizeof(p->aTrustedClean));
    memcpy(p->aMeta, pReload->aMeta, sizeof(p->aMeta));
    p->committedAMeta[BTREE_SCHEMA_VERSION] = p->aMeta[BTREE_SCHEMA_VERSION];
    memset(&pReload->cat, 0, sizeof(pReload->cat));
    *pbHaveReload = 0;
  }
  if( p->db ){
    if( !bRemappedSchema ){
      doltliteResetSchemasPreserveExpiry(p->db);
      /* Next load is this commit's schema refresh, not a peer schema change. */
      if( p->db->nSchemaLock==0 ){
        p->bPreserveDeferFks = 1;
        p->preserveDeferFkCatalog = p->committedCatalogHash;
      }
    }
  }else{
    invalidateSchema(p);
  }
}
void commitPhaseTwoEndWriteTxn(Btree *p){
  /* Nested VC SQL must release its snapshot for later steps to refresh,
  ** whereas nested virtual-table / trigger SQL (e.g. FTS5 shadow-table reads)
  ** must keep the outer reader's snapshot pinned across internal queries. */
  if( p->inTrans>TRANS_NONE && p->db && p->db->nVdbeRead>1
   && (p->db->nVdbeExec<=1 || !p->db->pVcCommand) ){
    p->inTrans = TRANS_READ;
  }else{
    p->inTrans = TRANS_NONE;
  }
  p->inTransaction = p->inTrans;
  clearWriteTxnMeta(p);
}
int commitPhaseTwoFailRestore(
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
  detachBtreeCursors(p, pBt, SQLITE_OK, 0, 0);
  rc2 = restoreFromCommitted(p);
  if( rc2!=SQLITE_OK ){
    /* Restore OOM'd; discard partial state so autocommit cannot publish it. */
    dropCatalogAfterRestoreOom(p, pBt, SQLITE_OK);
  }else{
    invalidateCursors(pBt, 0, commitRc);
    resetConnectionSchema(p);
  }
  chunkStoreRollback(pBt->pStore);
  commitPhaseTwoEndWriteTxn(p);
  commitPhaseTwoReleaseGraph(p, pBt);
  return commitRc;
}
/* Publish staged chunks. The connection busy handler covers the
** publication lock, so a reader still holding the shared lock waits
** out inside the busy timeout. Sequences end with the batch. */
int commitChunkStore(BtShared *pBt, int retryBusy){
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
    return btreeCommitJoinedWrite(p, pBt);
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
    if( rc==SQLITE_CORRUPT_INDEX ){
      btreeClearTrustedClean(p);
      rc = sqlite3ReportError(SQLITE_CORRUPT_INDEX, __LINE__, "index corruption");
    }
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
  if( pBt->bOwnsGraphLock && !bReloadSchema && pBt->pStore->lockDepth==1
   && !pBt->pStore->isMemory && !pBt->pStore->isBuffer ){
    pBt->pStore->bCoalesceUnlock = 1;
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
  if( !btreeCommitKeepsTrustedClean(p) ) btreeClearTrustedClean(p);
  if( bReloadSchema ){
    commitPhaseTwoAdoptReloadedCatalog(
        p, &reloadBtree, &bHaveReloadCatalog);
  }
  commitPhaseTwoEndWriteTxn(p);
  btreeTakeCatalogCache(p, &catData, nCatData, &catHash);
  assert( p->nCatalogCache==nCatData );
  assert( prollyHashCompare(&p->catalogCacheHash, &catHash)==0 );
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
int restoreFromCommitted(Btree *p){
  assert( p!=0 && p->pBt!=0 );
  p->bHasDeferredVerify = 0;
  btreeClearTrustedClean(p);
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
        const u8 *pEnd = p->pCatalogCache + p->nCatalogCache;
        rc = SQLITE_OK;
        for(i=0; i<nTables; i++){
          CatalogRawEntry e;
          struct TableEntry *pTE;
          if( !catalogReadEntry(&q, pEnd, iFormat, &e) ){
            rc = SQLITE_CORRUPT;
            break;
          }
          pTE = &p->cat.a[i];
          if( pTE->iTable!=(Pgno)e.iTable ){
            rc = SQLITE_NOTFOUND;
            break;
          }
          tableEntryFreePending(pTE);
          pTE->flags = e.flags;
          memcpy(pTE->root.data, e.pRoot, PROLLY_HASH_SIZE);
          memcpy(pTE->schemaHash.data, e.pSchemaHash, PROLLY_HASH_SIZE);
        }
        if( rc==SQLITE_OK && q!=pEnd ){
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
  clearWriteTxnMeta(p);
  btreeReleaseTxnGraphLock(pBt);
  btreeUnpinSnapshot(pBt);
}
void rollbackResetSchema(Btree *p, int bImmediate){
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
static int stageRolledBackSessionState(
  Btree *p,
  BtShared *pBt,
  int *pbDirty
){
  u8 *catData = 0;
  int nCatData = 0;
  ProllyHash catHash = p->committedCatalogHash;
  ProllyHash wsHashWouldBe;
  ProllyHash wsHashOnDisk;
  BtreeBranchState ws;
  u8 wsBuf[WS_TOTAL_SIZE];
  const char *zBr = p->zBranch ? p->zBranch : "main";
  int rc = SQLITE_OK;
  *pbDirty = 0;
  if( pBt->bOwnsGraphLock ) PROLLY_ASSERT_GRAPH_LOCKED(pBt);
  if( prollyHashIsEmpty(&catHash) ){
    pBt->inCatalogSerialize = 1;
    rc = serializeCatalog(p, &catData, &nCatData);
    pBt->inCatalogSerialize = 0;
    if( rc!=SQLITE_OK ) return rc;
    prollyHashCompute(catData, nCatData, &catHash);
  }
  btreeSessionWorkingSetState(p, &catHash, &p->headCommit, &ws);
  rc = btreeFillWorkingSetState(wsBuf, &ws);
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
    ws.catalog = catHash;
  }
  sqlite3_free(catData);
  if( rc==SQLITE_OK ){
    rc = btreeStoreWorkingSetState(pBt->pStore, zBr, &ws);
  }
  if( rc!=SQLITE_OK ){
    chunkStoreRollback(pBt->pStore);
    return rc;
  }
  *pbDirty = 1;
  return SQLITE_OK;
}
int persistRolledBackSessionState(Btree *p, BtShared *pBt, int bFaultSim){
  int bDirty = 0;
  int rc = (bFaultSim && sqlite3FaultSim(957))
      ? SQLITE_NOMEM
      : stageRolledBackSessionState(p, pBt, &bDirty);
  if( rc==SQLITE_OK && bDirty ){
    rc = chunkStoreSerializeRefs(pBt->pStore);
    if( rc==SQLITE_OK ) rc = commitChunkStore(pBt, 0);
    if( rc!=SQLITE_OK ) chunkStoreRollback(pBt->pStore);
  }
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
    return btreeCommandRollback(p, pBt, tripCode);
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
          faultBtreeCursor(pC, tripCode, 1, 0);
        }else{
          resetCursorTransientState(pC);
        }
      }
    }
    rc = restoreFromCommitted(p);
    if( rc!=SQLITE_OK ){
      dropCatalogAfterRestoreOom(p, pBt, rc);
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
      rc = persistRolledBackSessionState(p, pBt, 1);
      if( rc!=SQLITE_OK ){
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
static int prollyIdxDeleteStage(
  BtCursor *pCur, const u8 *pKeyBuf, int nKey,
  u32 keyHash, int hashSlot, u32 hashGen, ProllyMutMapEntry **ppDel
){
  int rc;
  pCur->pBtree->bTxnWrote = 1;
  if( (rc = prollyPrepareCursorWrite(pCur))!=SQLITE_OK ) return rc;
  if( pCur->pBt->nIncrblobCur ) prollyInvalidateIncrblobCursorsByKey(pCur->pBt, pCur->pgnoRoot, pKeyBuf, nKey);
  return prollyMutMapDeleteAbsentEntryHint(
      pCur->pMutMap, pKeyBuf, nKey, 0, keyHash, hashSlot, hashGen, ppDel);
}
int doltliteBtreeIdxDeleteExact(
  BtCursor *pCur, Mem *aKeyMem, int nField, int bCanDefer, int *pRes
){
  u8 aKey[128], kiFlags;
  u16 aOff[9];
  const u8 *pKeyBuf = aKey;
  int bAllAsc, nKey = 0, rc, hashSlot = -1, bSyncedDone = 0, bWasEmpty = 0;
  u32 keyHash = 0, hashGen = 0;
  struct TableEntry *pTE;
  ProllyMutMap *pMap;
  ProllyMutMapEntry *pFound = 0, *pDelEntry = 0;
  *pRes = 0;
  if( !pCur || pCur->pCurOps!=&prollyCursorOps || pCur->curIntKey || !pCur->pKeyInfo
   || nField!=(int)pCur->pKeyInfo->nAllField || pCur->eState==CURSOR_FAULT ) return SQLITE_NOTFOUND;
  kiFlags = cursorKeyInfoFlags(pCur);
  bAllAsc = (kiFlags & CUR_KI_ALL_BINARY_ASC)!=0;
  if( bAllAsc ){
    rc = sortKeyFromMemBinaryAscOffs(aKeyMem, nField, pCur->pKeyInfo->enc,
        aKey, (int)sizeof(aKey), &nKey, (pCur->syncParentRoot && nField<=8) ? aOff : 0);
    if( rc!=SQLITE_OK ) return SQLITE_NOTFOUND;
  }else if( (kiFlags & (CUR_KI_HAS_UNSUPPORTED_COLL|CUR_KI_HAS_NOCASE))!=0 ){
    return SQLITE_NOTFOUND;
  }else if( (rc = prollyEncodeIdxDeleteDescKey(pCur, aKeyMem, nField, &pKeyBuf, &nKey))!=SQLITE_OK ){
    return rc;
  }
  pTE = cursorTableEntry(pCur);
  if( !pTE ) return SQLITE_NOTFOUND;
  if( !bCanDefer && !pCur->isTableRoot && pCur->pgnoRoot>1
   && btreeCanDeferCleanIdxOp(pCur->pBtree->db, pCur->pBtree, pTE->iTable) ) bCanDefer = 1;
  if( bAllAsc && pCur->syncParentRoot ){
    rc = prollyTrySyncedIndexDelete(pCur, pTE, aKeyMem, nField, pKeyBuf, nKey,
        nField<=8 ? aOff : 0, bCanDefer, &bSyncedDone, pRes);
    if( rc!=SQLITE_OK ) return rc;
    if( bSyncedDone ){ if( *pRes ) return SQLITE_OK; goto finish_delete; }
  }
  pMap = (ProllyMutMap*)pTE->pPending;
  bWasEmpty = (pMap==0 || prollyMutMapIsEmpty(pMap));
  if( !bWasEmpty ){
    rc = prollyMutMapFindHintRc(pMap, pKeyBuf, nKey, 0, &pFound, &keyHash, &hashSlot, &hashGen);
    if( rc!=SQLITE_OK ) return btreeReadResult(pCur->pBtree, rc);
    if( pFound ){
      if( pFound->op==PROLLY_EDIT_DELETE ){ *pRes = 1; return SQLITE_OK; }
      pCur->pBtree->bTxnWrote = 1;
      if( (rc = prollyPrepareCursorWrite(pCur))!=SQLITE_OK ) return btreeReadResult(pCur->pBtree, rc);
      if( pCur->pBt->nIncrblobCur ) prollyInvalidateIncrblobCursorsByKey(pCur->pBt, pCur->pgnoRoot, pKeyBuf, nKey);
      if( (rc = prollyMutMapDeleteEntry(pCur->pMutMap, pFound))!=SQLITE_OK ) return btreeReadResult(pCur->pBtree, rc);
      goto finish_delete;
    }
  }
  if( prollyHashIsEmpty(&pTE->root) ){ *pRes = 1; return SQLITE_OK; }
  if( bCanDefer && !pCur->isTableRoot && pCur->pgnoRoot>1 ){
    rc = prollyIdxDeleteStage(pCur, pKeyBuf, nKey, keyHash, hashSlot, hashGen, &pDelEntry);
    if( rc!=SQLITE_OK ) return btreeReadResult(pCur->pBtree, rc);
    pMap = pCur->pMutMap;
    if( pDelEntry && !pDelEntry->bNeedVerify ){
      pDelEntry->bNeedVerify = 1; pMap->nNeedVerify++; pCur->pBtree->bHasDeferredVerify = 1;
      if( pCur->pBtree->db ) pCur->pBtree->db->bHasDeferredIdxVerify = 1;
    }
    if( bWasEmpty && bAllAsc && pCur->syncParentRoot ) prollyBindSyncedIndexMap(pCur, pMap);
  }else{
    int treeRes = 0;
    if( prollyHashCompare(&pCur->pCur.root, &pTE->root)!=0 ){
      prollyCursorClose(&pCur->pCur);
      prollyCursorInit(&pCur->pCur, pCur->pBt->pStore, &pCur->pBt->cache,
                       &pTE->root, pTE->flags);
      prollyCursorAllowSparse(&pCur->pCur, 1);
      pCur->pCur.bAllowPrefix = 1;
    }
    rc = prollyCursorSeekBlob(&pCur->pCur, pKeyBuf, nKey, &treeRes);
    if( rc!=SQLITE_OK ) return btreeReadResult(pCur->pBtree, rc);
    if( treeRes!=0 ){ *pRes = 1; return SQLITE_OK; }
    rc = prollyIdxDeleteStage(pCur, pKeyBuf, nKey, keyHash, hashSlot, hashGen, &pDelEntry);
    if( rc!=SQLITE_OK ) return btreeReadResult(pCur->pBtree, rc);
    pMap = pCur->pMutMap;
    if( pDelEntry && pMap==pTE->pPending ) prollyMutMapNoteInTree(pMap, pDelEntry, &pTE->root);
    if( bWasEmpty && bAllAsc && pCur->syncParentRoot ) prollyBindSyncedIndexMap(pCur, pMap);
  }
finish_delete:
  if( !pCur->syncParentRoot && pCur->pMutMap ) pCur->pMutMap->syncTableRoot = 0;
  pCur->deferredMergedSeek = 0; CLEAR_CACHED_PAYLOAD(pCur); CLEAR_CACHED_SEEK_KEY(pCur);
  pCur->curFlags &= ~(BTCF_ValidNKey|BTCF_AtLast);
  pCur->mmActive = 0; pCur->eState = CURSOR_INVALID;
  if( pCur->pgnoRoot<=1 || mutMapShouldDrain(pCur) ){
    rc = prollyFlushAndRebindAfterDelete(pCur);
    if( rc!=SQLITE_OK ) return btreeReadResult(pCur->pBtree, rc);
  }
  *pRes = 0;
  return SQLITE_OK;
}
int doltliteBtreeVerifyIdxDeletes(Btree *p){
  int i, rc;
  if( !btreeIsProlly(p) || !p->bHasDeferredVerify ) return SQLITE_OK;
  for(i=0; i<p->cat.n; i++){
    struct TableEntry *pTE = &p->cat.a[i];
    ProllyMutMap *pMap = (ProllyMutMap*)pTE->pPending;
    if( pMap && pMap->nNeedVerify>0 ){
      rc = prollyVerifyMutMapDeletes(p->pBt, &pTE->root, pTE->flags, pMap);
      if( rc==SQLITE_CORRUPT_INDEX ) btreeClearTrustedClean(p);
      if( rc!=SQLITE_OK ) return btreeReadResult(p, rc);
    }
  }
  p->bHasDeferredVerify = 0;
  return SQLITE_OK;
}
int doltliteBtreeVerifyAllIdxDeletes(sqlite3 *db){
  int i, rc, bAnyLeft = 0;
  if( !db ) return SQLITE_OK;
  for(i=0; i<db->nDb; i++){
    Btree *pBt = db->aDb[i].pBt;
    if( pBt && btreeIsProlly(pBt) && pBt->bHasDeferredVerify ){
      if( i==0 && btreeCanDeferVerifyToCommit(db, pBt) ){
        bAnyLeft = 1;
        continue;
      }
      if( (rc = doltliteBtreeVerifyIdxDeletes(pBt))!=SQLITE_OK ) return rc;
    }
  }
  db->bHasDeferredIdxVerify = (u8)bAnyLeft;
  return SQLITE_OK;
}
int doltliteBtreeVerifyCursorIdxDeletes(BtCursor *pCur){
  struct TableEntry *pTE;
  ProllyMutMap *pMap;
  int rc;
  if( !pCur || pCur->pCurOps!=&prollyCursorOps || !pCur->pBtree
   || !pCur->pBtree->bHasDeferredVerify || pCur->curIntKey || pCur->isTableRoot ){
    return SQLITE_OK;
  }
  pTE = cursorTableEntry(pCur);
  pMap = pTE ? (ProllyMutMap*)pTE->pPending : 0;
  if( !pMap || pMap->nNeedVerify<=0 ) return SQLITE_OK;
  if( (cursorKeyInfoFlags(pCur) & (CUR_KI_HAS_UNSUPPORTED_COLL|CUR_KI_HAS_NOCASE))==0
   && btreeCanDeferCleanIdxOp(pCur->pBtree->db, pCur->pBtree, pTE->iTable) ) return SQLITE_OK;
  rc = prollyVerifyMutMapDeletes(pCur->pBt, &pTE->root, pTE->flags, pMap);
  if( rc==SQLITE_CORRUPT_INDEX ) btreeClearTrustedClean(pCur->pBtree);
  return btreeReadResult(pCur->pBtree, rc);
}

#endif /* DOLTLITE_PROLLY */
