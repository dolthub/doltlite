#ifdef DOLTLITE_PROLLY

#include "prolly_btree_int.h"

static Btree *sessionMainBtree(sqlite3 *db){
  return (db && db->nDb>0) ? db->aDb[0].pBt : 0;
}

const char *doltliteGetSessionBranch(sqlite3 *db){
  Btree *p = sessionMainBtree(db);
  return (p && p->zBranch) ? p->zBranch : "main";
}

int doltliteBtreePrepareBackupBranch(
  Btree *p,
  ChunkStore *cs,
  char **pzPrepared,
  ProllyHash *pTip
){
  const char *zDef;
  int rc;
  if( !pzPrepared ) return SQLITE_MISUSE;
  *pzPrepared = 0;
  if( !p || !p->pBt || !cs || p->isDetached ) return SQLITE_OK;
  rc = chunkStoreFindBranch(cs, p->zBranch ? p->zBranch : "main", pTip);
  if( rc==SQLITE_OK ) return SQLITE_OK;
  if( rc!=SQLITE_NOTFOUND ) return rc;
  zDef = chunkStoreGetDefaultBranch(cs);
  if( !zDef ) zDef = "main";
  if( sqlite3FaultSim(962) ) return SQLITE_NOMEM;
  *pzPrepared = sqlite3_mprintf("%s", zDef);
  if( !*pzPrepared ) return SQLITE_NOMEM;
  if( !pTip ) return SQLITE_OK;
  rc = chunkStoreFindBranch(cs, zDef, pTip);
  if( rc==SQLITE_NOTFOUND && refsTableBranchCount(&cs->refs)==0 ){
    memset(pTip, 0, sizeof(*pTip));
    return SQLITE_OK;
  }
  if( rc!=SQLITE_OK ){
    sqlite3_free(*pzPrepared);
    *pzPrepared = 0;
  }
  return rc;
}

void doltliteBtreeInstallBackupBranch(Btree *p, char *zPrepared){
  if( !p || !zPrepared ) return;
  sqlite3_free(p->zBranch);
  p->zBranch = zPrepared;
  p->bPresenceSynced = 0;
}

int doltliteIsDetached(sqlite3 *db){
  Btree *p = sessionMainBtree(db);
  return p && p->isDetached;
}

void doltliteSetSessionDetached(sqlite3 *db, int isDetached){
  Btree *p = sessionMainBtree(db);
  if( p ){ p->isDetached = isDetached!=0; p->bPresenceSynced = 0; }
}

void doltliteFreeSessionIdentity(Btree *p){
  sqlite3_free(p->zAuthorName);
  sqlite3_free(p->zAuthorEmail);
  sqlite3_free(p->zSigningKey);
  sqlite3_free(p->zSignErr);
}

static int replaceSessionString(char **pzDest, const char *zValue){
  char *zNew = 0;
  if( zValue ){
    if( sqlite3FaultSim(955) ) return SQLITE_NOMEM;
    zNew = sqlite3_mprintf("%s", zValue);
    if( !zNew ) return SQLITE_NOMEM;
  }
  sqlite3_free(*pzDest);
  *pzDest = zNew;
  return SQLITE_OK;
}

int doltlitePrepareSessionBranch(
  sqlite3 *db,
  const char *zBranch,
  char **pzPrepared
){
  if( !sessionMainBtree(db) || !zBranch || !pzPrepared ){
    return SQLITE_MISUSE;
  }
  *pzPrepared = 0;
  if( strcmp(doltliteGetSessionBranch(db), zBranch)==0 ){
    return SQLITE_OK;
  }
  if( sqlite3FaultSim(955) ) return SQLITE_NOMEM;
  *pzPrepared = sqlite3_mprintf("%s", zBranch);
  return *pzPrepared ? SQLITE_OK : SQLITE_NOMEM;
}

void doltliteInstallPreparedSessionBranch(
  sqlite3 *db,
  char *zPrepared
){
  Btree *p;
  assert( db!=0 && db->nDb>0 && db->aDb[0].pBt!=0 );
  assert( zPrepared!=0 );
  p = db->aDb[0].pBt;
  if( !p->zBranch || strcmp(p->zBranch, zPrepared)!=0 ) p->nBranchInstall++;
  if( p->bCommandTxn && !p->bCommandBranchSaved
   && p->nBranchInstall!=p->nCommandBranchInstall ){
    p->bCommandBranchSaved = 1;
    p->zCommandBranch = p->zBranch;
  }else{
    sqlite3_free(p->zBranch);
  }
  p->zBranch = zPrepared;
  p->bPresenceSynced = 0;
  chunkStoreFollowWorkingSetBasis(p->pBt->pStore, zPrepared);
}

int doltliteSetSessionBranch(sqlite3 *db, const char *zBranch){
  char *zPrepared = 0;
  int rc = doltlitePrepareSessionBranch(db, zBranch, &zPrepared);
  if( rc==SQLITE_OK && zPrepared ){
    doltliteInstallPreparedSessionBranch(db, zPrepared);
  }
  return rc;
}

const char *doltliteGetAuthorName(sqlite3 *db){
  Btree *p = sessionMainBtree(db);
  return (p && p->zAuthorName) ? p->zAuthorName : "doltlite";
}

int doltliteSetAuthorName(sqlite3 *db, const char *zName){
  Btree *p = sessionMainBtree(db);
  if( !p ) return SQLITE_MISUSE;
  if( (p->zAuthorName==0 && zName==0)
   || (p->zAuthorName && zName && strcmp(p->zAuthorName, zName)==0) ){
    return SQLITE_OK;
  }
  return replaceSessionString(&p->zAuthorName, zName);
}

const char *doltliteGetAuthorEmail(sqlite3 *db){
  Btree *p = sessionMainBtree(db);
  return (p && p->zAuthorEmail) ? p->zAuthorEmail : "";
}

int doltliteSetAuthorEmail(sqlite3 *db, const char *zEmail){
  Btree *p = sessionMainBtree(db);
  if( !p ) return SQLITE_MISUSE;
  if( (p->zAuthorEmail==0 && zEmail==0)
   || (p->zAuthorEmail && zEmail && strcmp(p->zAuthorEmail, zEmail)==0) ){
    return SQLITE_OK;
  }
  return replaceSessionString(&p->zAuthorEmail, zEmail);
}

void doltliteBtreeGetHead(Btree *p, ProllyHash *pHead){
  if( p && sqlite3BtreeIsDoltliteFormat(p) ){
    memcpy(pHead, &p->headCommit, sizeof(ProllyHash));
  }else{
    memset(pHead, 0, sizeof(ProllyHash));
  }
}

int doltliteBtreeGetHeadCatalogHash(Btree *p, ProllyHash *pCatHash){
  ChunkStore *cs;
  ProllyHash headHash;
  u8 *data = 0;
  int nData = 0;
  int rc;
  DoltliteCommit commit;

  if( !p || !sqlite3BtreeIsDoltliteFormat(p) ) return SQLITE_ERROR;
  cs = doltliteBtreeChunkStore(p);
  if( !cs ) return SQLITE_ERROR;

  memcpy(&headHash, &p->headCommit, sizeof(ProllyHash));
  if( prollyHashIsEmpty(&headHash) ){
    memset(pCatHash, 0, sizeof(ProllyHash));
    return SQLITE_OK;
  }

  rc = chunkStoreGet(cs, &headHash, &data, &nData);
  if( rc==SQLITE_NOTFOUND && !p->isDetached ){
    rc = chunkStoreEnsureRefsFresh(cs);
    if( rc!=SQLITE_OK ) return rc;
    if( chunkStoreFindBranch(cs, p->zBranch ? p->zBranch : "main", 0)
        ==SQLITE_NOTFOUND ){
      sqlite3_free(chunkStoreSourceTakeError(cs, 0));
      doltliteBtreeNoteMissingWriteBranch(p);
      return SQLITE_BUSY;
    }
    return SQLITE_NOTFOUND;
  }
  if( rc!=SQLITE_OK ) return rc;

  rc = doltliteCommitDeserialize(data, nData, &commit);
  sqlite3_free(data);
  if( rc!=SQLITE_OK ) return rc;

  memcpy(pCatHash, &commit.catalogHash, sizeof(ProllyHash));
  doltliteCommitClear(&commit);
  return SQLITE_OK;
}

int doltliteGetHeadCatalogHash(sqlite3 *db, ProllyHash *pCatHash){
  if( !db || db->nDb<=0 ) return SQLITE_ERROR;
  return doltliteBtreeGetHeadCatalogHash(db->aDb[0].pBt, pCatHash);
}

void doltliteGetSessionHead(sqlite3 *db, ProllyHash *pHead){
  Btree *p = sessionMainBtree(db);
  if( p ) doltliteBtreeGetHead(p, pHead);
  else memset(pHead, 0, sizeof(ProllyHash));
}

void doltliteSetSessionHead(sqlite3 *db, const ProllyHash *pHead){
  Btree *p = sessionMainBtree(db);
  if( p ) memcpy(&p->headCommit, pHead, sizeof(ProllyHash));
}

static void btreeInvalidateWorkingState(Btree *p){
  if( p && sqlite3BtreeIsDoltliteFormat(p) && p->pBt && !p->isDetached ){
    p->iLoadedWorkingStateVersion = p->pBt->iWorkingStateVersion - 1;
    /* A refresh may have advanced committedCatalogHash to the peer's catalog
    ** while the live one stayed stale; the reload must not skip it as equal. */
    p->bForceCatalogReload = 1;
  }
}

void doltliteInvalidateSessionWorkingState(sqlite3 *db){
  btreeInvalidateWorkingState(sessionMainBtree(db));
}

void doltliteInvalidateStoreWorkingState(sqlite3 *db, ChunkStore *cs){
  int i;
  if( !db || !cs ) return;
  for(i=0; i<db->nDb; i++){
    Btree *p = db->aDb[i].pBt;
    if( p && sqlite3BtreeIsDoltliteFormat(p) && p->pBt && p->pBt->pStore==cs ){
      btreeInvalidateWorkingState(p);
    }
  }
}

int doltliteReloadSessionWorkingState(sqlite3 *db){
  Btree *p = sessionMainBtree(db);
  if( !p ) return SQLITE_OK;
  return btreeRefreshSharedWorkingState(p);
}

int doltliteRefreshAutocommitWorkingState(sqlite3 *db){
  Btree *p = sessionMainBtree(db);
  int rc;
  if( !p ) return SQLITE_OK;
  if( !db->autoCommit || db->pSavepoint || p->inTrans!=TRANS_NONE ){
    return SQLITE_OK;
  }
  do {
    rc = btreeRefreshFromDisk(p);
  }while( rc==SQLITE_BUSY && prollyInvokeBusyHandler(p->pBt) );
  if( rc!=SQLITE_OK ) return rc;
  return btreeRefreshSharedWorkingState(p);
}

int doltliteBeginReadSnapshot(sqlite3 *db){
  Btree *p = db->aDb[0].pBt;
  int rc = SQLITE_OK;
  if( p->inTrans==TRANS_NONE ) rc = sqlite3BtreeBeginTrans(p, 0, 0);
  if( rc==SQLITE_OK ) p->nReadSnapshot++;
  return rc;
}

void doltliteEndReadSnapshot(sqlite3 *db){
  Btree *p = db->aDb[0].pBt;
  assert( p->nReadSnapshot>0 );
  p->nReadSnapshot--;
}

/* VC mutations are writes; push lazy savepoints first so ROLLBACK TO restores. */
static int sessionStateSyncSavepoints(Btree *p){
  if( p->inTrans==TRANS_WRITE ) return syncBtreeSavepoints(p);
  return SQLITE_OK;
}

static int sessionSetVcHash(Btree *p, ProllyHash *pDst, const ProllyHash *pSrc){
  int rc = sessionStateSyncSavepoints(p);
  if( rc!=SQLITE_OK ) return rc;
  if( pSrc ) *pDst = *pSrc;
  else memset(pDst, 0, sizeof(*pDst));
  return SQLITE_OK;
}

static void sessionClearReplayPayload(Btree *p){
  memset(&p->vc.replaySnapshot, 0, sizeof(ProllyHash));
  memset(&p->vc.replayStaged, 0, sizeof(ProllyHash));
  memset(&p->vc.replayViolations, 0, sizeof(ProllyHash));
  memset(&p->vc.replayWorkingSetBasis, 0, sizeof(ProllyHash));
}

void doltliteGetSessionStaged(sqlite3 *db, ProllyHash *pStaged){
  Btree *p = sessionMainBtree(db);
  if( p ) *pStaged = p->vc.stagedCatalog;
  else memset(pStaged, 0, sizeof(*pStaged));
}

int doltliteSetSessionStaged(sqlite3 *db, const ProllyHash *pStaged){
  Btree *p = sessionMainBtree(db);
  return p ? sessionSetVcHash(p, &p->vc.stagedCatalog, pStaged) : SQLITE_OK;
}

void doltliteGetSessionMergeState(sqlite3 *db, u8 *pIsMerging,
                                   ProllyHash *pMergeCommit,
                                   ProllyHash *pConflictsCatalog){
  Btree *p = sessionMainBtree(db);
  if( p ){
    if( pIsMerging ) *pIsMerging = p->vc.isMerging;
    if( pMergeCommit ) *pMergeCommit = p->vc.mergeCommitHash;
    if( pConflictsCatalog ) *pConflictsCatalog = p->vc.conflictsCatalogHash;
  }else{
    if( pIsMerging ) *pIsMerging = 0;
    if( pMergeCommit ) memset(pMergeCommit, 0, sizeof(ProllyHash));
    if( pConflictsCatalog ) memset(pConflictsCatalog, 0, sizeof(ProllyHash));
  }
}

int doltliteSetSessionMergeState(sqlite3 *db, u8 isMerging,
                                  const ProllyHash *pMergeCommit,
                                  const ProllyHash *pConflictsCatalog){
  Btree *p = sessionMainBtree(db);
  if( p ){
    int rc = sessionStateSyncSavepoints(p);
    if( rc!=SQLITE_OK ) return rc;
    p->vc.isMerging = isMerging;
    if( pMergeCommit ) p->vc.mergeCommitHash = *pMergeCommit;
    else memset(&p->vc.mergeCommitHash, 0, sizeof(ProllyHash));
    if( pConflictsCatalog ) p->vc.conflictsCatalogHash = *pConflictsCatalog;
    else memset(&p->vc.conflictsCatalogHash, 0, sizeof(ProllyHash));
  }
  return SQLITE_OK;
}

int doltliteClearSessionMergeState(sqlite3 *db){
  return doltliteSetSessionMergeState(db, 0, 0, 0);
}

int doltliteSetSessionPendingReplayCommit(sqlite3 *db, u8 pending){
  Btree *p = sessionMainBtree(db);
  if( p ){
    int rc = sessionStateSyncSavepoints(p);
    if( rc!=SQLITE_OK ) return rc;
    if( !pending || !p->vc.pendingReplayCommit ){
      p->vc.replayKind = 0;
      sessionClearReplayPayload(p);
    }
    if( !pending ) memset(&p->vc.replaySeries, 0, sizeof(p->vc.replaySeries));
    p->vc.pendingReplayCommit = pending ? 1 : 0;
  }
  return SQLITE_OK;
}

int doltliteSessionHasPendingReplayCommit(sqlite3 *db){
  Btree *p = sessionMainBtree(db);
  return p && p->vc.pendingReplayCommit!=0;
}

void doltliteGetSessionReplayState(
  sqlite3 *db, u8 *pKind, ProllyHash *pSnapshot,
  ProllyHash *pStaged, ProllyHash *pViolations, ProllyHash *pWorkingSetBasis
){
  Btree *p = sessionMainBtree(db);
  int active = p && p->vc.pendingReplayCommit;
  if( pKind ) *pKind = active ? p->vc.replayKind : 0;
  if( pSnapshot ){
    if( active ) *pSnapshot = p->vc.replaySnapshot;
    else memset(pSnapshot, 0, sizeof(*pSnapshot));
  }
  if( pStaged ){
    if( active ) *pStaged = p->vc.replayStaged;
    else memset(pStaged, 0, sizeof(*pStaged));
  }
  if( pViolations ){
    if( active ) *pViolations = p->vc.replayViolations;
    else memset(pViolations, 0, sizeof(*pViolations));
  }
  if( pWorkingSetBasis ){
    if( active ) *pWorkingSetBasis = p->vc.replayWorkingSetBasis;
    else memset(pWorkingSetBasis, 0, sizeof(*pWorkingSetBasis));
  }
}

int doltliteSetSessionReplayState(
  sqlite3 *db, u8 kind, const ProllyHash *pSnapshot,
  const ProllyHash *pStaged, const ProllyHash *pViolations,
  const ProllyHash *pWorkingSetBasis
){
  Btree *p = sessionMainBtree(db);
  int rc;
  if( !p ) return SQLITE_ERROR;
  rc = sessionStateSyncSavepoints(p);
  if( rc!=SQLITE_OK ) return rc;
  p->vc.pendingReplayCommit = kind!=0;
  p->vc.replayKind = kind;
  sessionClearReplayPayload(p);
  if( kind ){
    if( pSnapshot ) p->vc.replaySnapshot = *pSnapshot;
    if( pStaged ) p->vc.replayStaged = *pStaged;
    if( pViolations ) p->vc.replayViolations = *pViolations;
    if( pWorkingSetBasis ) p->vc.replayWorkingSetBasis = *pWorkingSetBasis;
  }
  return SQLITE_OK;
}

void doltliteGetSessionReplaySeries(sqlite3 *db, DoltliteReplaySeries *pSeries){
  Btree *p = sessionMainBtree(db);
  memset(pSeries, 0, sizeof(*pSeries));
  if( p ) *pSeries = p->vc.replaySeries;
}

int doltliteSetSessionReplaySeries(sqlite3 *db, const DoltliteReplaySeries *pSeries){
  Btree *p = sessionMainBtree(db);
  int rc;
  if( !p ) return SQLITE_ERROR;
  rc = sessionStateSyncSavepoints(p);
  if( rc!=SQLITE_OK ) return rc;
  if( pSeries ) p->vc.replaySeries = *pSeries;
  else memset(&p->vc.replaySeries, 0, sizeof(p->vc.replaySeries));
  return SQLITE_OK;
}

int doltliteSetSessionMergeSourceSpec(sqlite3 *db, const char *zSpec,
                                      const ProllyHash *pMergeCommit){
  Btree *p = sessionMainBtree(db);
  char *zNew = 0;
  if( !p ) return SQLITE_OK;
  if( zSpec && pMergeCommit ){
    zNew = sqlite3_mprintf("%s", zSpec);
    if( !zNew ) return SQLITE_NOMEM;
  }
  sqlite3_free(p->zMergeSourceSpec);
  p->zMergeSourceSpec = zNew;
  if( zNew ){
    memcpy(&p->mergeSourceSpecCommit, pMergeCommit, sizeof(ProllyHash));
  }else{
    memset(&p->mergeSourceSpecCommit, 0, sizeof(ProllyHash));
  }
  return SQLITE_OK;
}

const char *doltliteGetSessionMergeSourceSpec(sqlite3 *db,
                                              const ProllyHash *pMergeCommit){
  Btree *p = sessionMainBtree(db);
  if( !p || !pMergeCommit || !p->zMergeSourceSpec ) return 0;
  if( prollyHashCompare(&p->mergeSourceSpecCommit, pMergeCommit)!=0 ) return 0;
  return p->zMergeSourceSpec;
}

void doltliteGetSessionRebaseState(sqlite3 *db, u8 *pIsRebasing,
                                    ProllyHash *pPreRebaseCat,
                                    ProllyHash *pRebaseOnto,
                                    const char **pzOrigBranch,
                                    const char **pzReturnBranch){
  Btree *p = sessionMainBtree(db);
  if( p ){
    /* Callers want a boolean; META_MIRROR is persist-mode only. */
    if( pIsRebasing ) *pIsRebasing = p->isRebasing & WS_REBASE_FLAG_ACTIVE;
    if( pPreRebaseCat ) *pPreRebaseCat = p->preRebaseWorkingCat;
    if( pRebaseOnto ) *pRebaseOnto = p->rebaseOntoCommit;
    if( pzOrigBranch ) *pzOrigBranch = p->zRebaseOrigBranch;
    if( pzReturnBranch ) *pzReturnBranch = p->zRebaseReturnBranch;
  }else{
    if( pIsRebasing ) *pIsRebasing = 0;
    if( pPreRebaseCat ) memset(pPreRebaseCat, 0, sizeof(ProllyHash));
    if( pRebaseOnto ) memset(pRebaseOnto, 0, sizeof(ProllyHash));
    if( pzOrigBranch ) *pzOrigBranch = 0;
    if( pzReturnBranch ) *pzReturnBranch = 0;
  }
}

u8 doltliteGetSessionRebaseFlags(sqlite3 *db){
  Btree *p = sessionMainBtree(db);
  return p ? p->isRebasing : 0;
}

/* True on dolt_rebase_<orig>, where dolt_rebase is the plan rather than a
** user table of the same name. */
int doltliteSessionOnRebasePlan(sqlite3 *db){
  u8 rebasing = 0;
  const char *zOrig = 0;
  const char *zBranch;

  doltliteGetSessionRebaseState(db, &rebasing, 0, 0, &zOrig, 0);
  if( !rebasing || !zOrig || !zOrig[0] ) return 0;
  zBranch = doltliteGetSessionBranch(db);
  if( !zBranch || !zBranch[0] ) return 0;
  return sqlite3_strnicmp(zBranch, "dolt_rebase_", 12)==0
      && sqlite3_stricmp(zBranch+12, zOrig)==0;
}

int doltliteSetSessionRebaseState(sqlite3 *db, u8 isRebasing,
                                   const ProllyHash *pPreRebaseCat,
                                   const ProllyHash *pRebaseOnto,
                                   const char *zOrigBranch,
                                   const char *zReturnBranch){
  Btree *p = sessionMainBtree(db);
  if( p ){
    char *zNewOrigBranch = 0;
    char *zNewReturnBranch = 0;
    int rc;
    if( (zOrigBranch && strlen(zOrigBranch)>=WS_REBASE_BRANCH_LEN)
     || (zReturnBranch && strlen(zReturnBranch)>=WS_REBASE_BRANCH_LEN) ){
      return SQLITE_TOOBIG;
    }
    if( zOrigBranch ){
      zNewOrigBranch = sqlite3_mprintf("%s", zOrigBranch);
      if( !zNewOrigBranch ) return SQLITE_NOMEM;
    }
    if( zReturnBranch ){
      zNewReturnBranch = sqlite3_mprintf("%s", zReturnBranch);
      if( !zNewReturnBranch ){
        sqlite3_free(zNewOrigBranch);
        return SQLITE_NOMEM;
      }
    }
    rc = sessionStateSyncSavepoints(p);
    if( rc!=SQLITE_OK ){
      sqlite3_free(zNewOrigBranch);
      sqlite3_free(zNewReturnBranch);
      return rc;
    }
    p->isRebasing = isRebasing;
    if( (isRebasing & WS_REBASE_FLAG_EDIT)==0 ){
      memset(&p->rebaseEditCommit, 0, sizeof(p->rebaseEditCommit));
    }
    if( pPreRebaseCat ) p->preRebaseWorkingCat = *pPreRebaseCat;
    else memset(&p->preRebaseWorkingCat, 0, sizeof(ProllyHash));
    if( pRebaseOnto ) p->rebaseOntoCommit = *pRebaseOnto;
    else memset(&p->rebaseOntoCommit, 0, sizeof(ProllyHash));
    sqlite3_free(p->zRebaseOrigBranch);
    p->zRebaseOrigBranch = zNewOrigBranch;
    sqlite3_free(p->zRebaseReturnBranch);
    p->zRebaseReturnBranch = zNewReturnBranch;
  }
  return SQLITE_OK;
}

int doltliteClearSessionRebaseState(sqlite3 *db){
  return doltliteSetSessionRebaseState(db, 0, 0, 0, 0, 0);
}

void doltliteGetSessionRebaseEditCommit(sqlite3 *db, ProllyHash *pCommit){
  Btree *p = sessionMainBtree(db);
  if( !pCommit ) return;
  if( p ) *pCommit = p->rebaseEditCommit;
  else memset(pCommit, 0, sizeof(ProllyHash));
}

void doltliteSetSessionRebaseEditCommit(sqlite3 *db, const ProllyHash *pCommit){
  Btree *p = sessionMainBtree(db);
  if( p ){
    if( pCommit ) p->rebaseEditCommit = *pCommit;
    else memset(&p->rebaseEditCommit, 0, sizeof(ProllyHash));
  }
}

int doltliteSessionHasUnresolvedConflicts(sqlite3 *db){
  Btree *p = sessionMainBtree(db);
  return p && !prollyHashIsEmpty(&p->vc.conflictsCatalogHash);
}

int doltliteGetSessionConflictsCatalog(sqlite3 *db, ProllyHash *pHash){
  Btree *p = sessionMainBtree(db);
  ChunkStore *pStore;
  const char *zBr;
  int rc;
  if( pHash ) memset(pHash, 0, sizeof(*pHash));
  if( !p || !pHash ) return SQLITE_ERROR;
  /* Nested SQL can end the B-tree read while an outer reader is still active. */
  if( db->nVdbeRead>0 || !db->autoCommit
   || sqlite3_txn_state(db, "main")!=SQLITE_TXN_NONE || db->pSavepoint ){
    /* Cherry-pick/revert record conflicts without isMerging. */
    memcpy(pHash, &p->vc.conflictsCatalogHash, sizeof(*pHash));
    return SQLITE_OK;
  }
  if( db->autoCommit && sqlite3_txn_state(db, "main")==SQLITE_TXN_NONE ){
    /* Idle: refresh so the in-memory read sees the durable working set.
    ** The graph lock is exclusive, so a read-only connection taking it here
    ** would stall writers to do a read it never needs to serialize. */
    pStore = p->pBt->pStore;
    if( !pStore->readOnly && chunkStoreLockAndRefresh(pStore)==SQLITE_OK ){
      (void)chunkStoreForceRefresh(pStore);
      chunkStoreUnlock(pStore);
    }
  }
  zBr = p->zBranch ? p->zBranch : "main";
  {
    BtreeBranchState ws;
    rc = btreeLoadWorkingSetState(p->pBt->pStore, zBr, 0, &ws);
    if( rc==SQLITE_EMPTY ) rc = SQLITE_OK;
    if( rc==SQLITE_OK && ws.isMerging ){
      *pHash = ws.conflictsCatalog;
    }else{
      memset(pHash, 0, sizeof(*pHash));
    }
  }
  return rc;
}

void *doltliteVirtualBaseMerge(sqlite3 *db){
  Btree *p = sessionMainBtree(db);
  return p ? p->pVirtualBaseMerge : 0;
}

void *doltliteSetVirtualBaseMerge(sqlite3 *db, void *pMerge){
  Btree *p = sessionMainBtree(db);
  void *pPrev = 0;
  if( p ){
    pPrev = p->pVirtualBaseMerge;
    p->pVirtualBaseMerge = pMerge;
  }
  return pPrev;
}

int doltliteSetSessionConflictsCatalog(sqlite3 *db, const ProllyHash *pHash){
  Btree *p = sessionMainBtree(db);
  return p ? sessionSetVcHash(p, &p->vc.conflictsCatalogHash, pHash) : SQLITE_OK;
}

int doltliteSetSessionConflictsTheirCatalog(sqlite3 *db, const ProllyHash *pHash){
  Btree *p = sessionMainBtree(db);
  return p ? sessionSetVcHash(p, &p->vc.conflictsTheirCatalog, pHash) : SQLITE_OK;
}

int doltliteSetSessionConflictsBaseCatalog(sqlite3 *db, const ProllyHash *pHash){
  Btree *p = sessionMainBtree(db);
  return p ? sessionSetVcHash(p, &p->vc.conflictsBaseCatalog, pHash) : SQLITE_OK;
}

void doltliteGetSessionConflictsBaseCatalog(sqlite3 *db, ProllyHash *pHash){
  Btree *p = sessionMainBtree(db);
  if( p ) *pHash = p->vc.conflictsBaseCatalog;
  else memset(pHash, 0, sizeof(*pHash));
}

int doltliteSetSessionConflictsSourceCommit(sqlite3 *db, const ProllyHash *pHash){
  Btree *p = sessionMainBtree(db);
  return p ? sessionSetVcHash(p, &p->vc.conflictsSourceCommit, pHash) : SQLITE_OK;
}

void doltliteGetSessionConflictsSourceCommit(sqlite3 *db, ProllyHash *pHash){
  Btree *p = sessionMainBtree(db);
  if( p ) *pHash = p->vc.conflictsSourceCommit;
  else memset(pHash, 0, sizeof(*pHash));
}

void doltliteGetSessionConflictsTheirCatalog(sqlite3 *db, ProllyHash *pHash){
  Btree *p = sessionMainBtree(db);
  if( p ) *pHash = p->vc.conflictsTheirCatalog;
  else memset(pHash, 0, sizeof(*pHash));
}

void doltliteGetSessionConstraintViolationsCatalog(sqlite3 *db, ProllyHash *pHash){
  Btree *p = sessionMainBtree(db);
  if( !pHash ) return;
  if( p ) *pHash = p->vc.constraintViolationsHash;
  else memset(pHash, 0, sizeof(*pHash));
}

int doltliteGetSessionTableRoot(
  sqlite3 *db, Pgno iTable, ProllyHash *pRoot, u8 *pFlags
){
  Btree *pBtree = sessionMainBtree(db);
  struct TableEntry *pTE;
  if( pRoot ) memset(pRoot, 0, sizeof(*pRoot));
  if( pFlags ) *pFlags = 0;
  if( !pBtree ) return SQLITE_ERROR;
  pTE = catFind(&pBtree->cat, iTable);
  if( !pTE ) return SQLITE_NOTFOUND;
  if( pRoot ) memcpy(pRoot, &pTE->root, sizeof(ProllyHash));
  if( pFlags ) *pFlags = pTE->flags;
  return SQLITE_OK;
}

int doltliteSetSessionConstraintViolationsCatalog(sqlite3 *db, const ProllyHash *pHash){
  Btree *p = sessionMainBtree(db);
  return p ? sessionSetVcHash(p, &p->vc.constraintViolationsHash, pHash) : SQLITE_OK;
}

void doltliteSaveSessionVcSnapshot(
  sqlite3 *db,
  DoltliteSessionVcSnapshot *pOut
){
  memset(pOut, 0, sizeof(*pOut));
  doltliteGetSessionStaged(db, &pOut->stagedCatalog);
  doltliteGetSessionMergeState(db, &pOut->isMerging,
                               &pOut->mergeCommitHash,
                               &pOut->conflictsCatalogHash);
  doltliteGetSessionConstraintViolationsCatalog(
      db, &pOut->constraintViolationsHash);
  pOut->pendingReplayCommit = doltliteSessionHasPendingReplayCommit(db)!=0;
  doltliteGetSessionReplayState(db, &pOut->replayKind,
                                &pOut->replaySnapshot,
                                &pOut->replayStaged,
                                &pOut->replayViolations,
                                &pOut->replayWorkingSetBasis);
  doltliteGetSessionReplaySeries(db, &pOut->replaySeries);
}

int doltliteRestoreSessionVcSnapshot(
  sqlite3 *db,
  const DoltliteSessionVcSnapshot *pIn
){
  int rc = doltliteSetSessionStaged(db, &pIn->stagedCatalog);
  if( rc==SQLITE_OK ){
    rc = doltliteSetSessionMergeState(db, pIn->isMerging,
                                      &pIn->mergeCommitHash,
                                      &pIn->conflictsCatalogHash);
  }
  if( rc==SQLITE_OK ){
    rc = doltliteSetSessionConstraintViolationsCatalog(
        db, &pIn->constraintViolationsHash);
  }
  if( rc==SQLITE_OK ){
    if( pIn->pendingReplayCommit ){
      if( pIn->replayKind ){
        rc = doltliteSetSessionReplayState(db, pIn->replayKind,
                                           &pIn->replaySnapshot,
                                           &pIn->replayStaged,
                                           &pIn->replayViolations,
                                           &pIn->replayWorkingSetBasis);
      }else{
        rc = doltliteSetSessionPendingReplayCommit(db, 1);
      }
      if( rc==SQLITE_OK ){
        rc = doltliteSetSessionReplaySeries(db, &pIn->replaySeries);
      }
    }else{
      rc = doltliteSetSessionPendingReplayCommit(db, 0);
    }
  }
  return rc;
}

int doltliteSessionHasConstraintViolations(sqlite3 *db){
  Btree *p = sessionMainBtree(db);
  return p && !prollyHashIsEmpty(&p->vc.constraintViolationsHash);
}

void *doltliteGetCvBatch(sqlite3 *db){
  Btree *p = sessionMainBtree(db);
  return p ? p->pCvBatch : 0;
}

void doltliteSetCvBatch(sqlite3 *db, void *pBatch){
  Btree *p = sessionMainBtree(db);
  if( p ) p->pCvBatch = pBatch;
}

int doltliteSeedSessionHashes(
  sqlite3 *db,
  ChunkStore *cs,
  int (*xPush)(void*, const ProllyHash*),
  void *pCtx
){
  int i, rc = SQLITE_OK;
  if( !db || !cs || !xPush ) return SQLITE_OK;
  for(i=0; rc==SQLITE_OK && i<db->nDb; i++){
    Btree *pBt = db->aDb[i].pBt;
    if( !pBt || pBt->pOps!=&prollyBtreeOps || !pBt->pBt ) continue;
    if( pBt->pBt->pStore!=cs ) continue;
    /* Detached heads are not reachable from any ref. */
    rc = xPush(pCtx, &pBt->headCommit);
    if( rc==SQLITE_OK ) rc = xPush(pCtx, &pBt->vc.stagedCatalog);
    if( rc==SQLITE_OK ) rc = xPush(pCtx, &pBt->vc.mergeCommitHash);
    if( rc==SQLITE_OK ) rc = xPush(pCtx, &pBt->vc.conflictsCatalogHash);
    if( rc==SQLITE_OK && !prollyHashIsEmpty(&pBt->vc.conflictsCatalogHash) ){
      rc = xPush(pCtx, &pBt->vc.conflictsTheirCatalog);
      if( rc==SQLITE_OK ) rc = xPush(pCtx, &pBt->vc.conflictsBaseCatalog);
      if( rc==SQLITE_OK ) rc = xPush(pCtx, &pBt->vc.conflictsSourceCommit);
    }
    if( rc==SQLITE_OK && pBt->vc.pendingReplayCommit && pBt->vc.replayKind ){
      rc = xPush(pCtx, &pBt->vc.replaySnapshot);
      if( rc==SQLITE_OK ) rc = xPush(pCtx, &pBt->vc.replayStaged);
      if( rc==SQLITE_OK ) rc = xPush(pCtx, &pBt->vc.replayViolations);
    }
    if( rc==SQLITE_OK ) rc = xPush(pCtx, &pBt->vc.replaySeries.snapshot);
    if( rc==SQLITE_OK ) rc = xPush(pCtx, &pBt->vc.replaySeries.staged);
    if( rc==SQLITE_OK ) rc = xPush(pCtx, &pBt->vc.replaySeries.violations);
    if( rc==SQLITE_OK ) rc = xPush(pCtx, &pBt->vc.replaySeries.remaining);
    if( rc==SQLITE_OK ) rc = xPush(pCtx, &pBt->preRebaseWorkingCat);
    if( rc==SQLITE_OK ) rc = xPush(pCtx, &pBt->rebaseOntoCommit);
    if( rc==SQLITE_OK ) rc = xPush(pCtx, &pBt->vc.constraintViolationsHash);
    /* Amend replaces this commit; the session still needs its message. */
    if( rc==SQLITE_OK ) rc = xPush(pCtx, &pBt->rebaseEditCommit);
    /* Live catalog roots, including a runtime master root GC would otherwise drop. */
    {
      int k;
      for(k=0; rc==SQLITE_OK && k<pBt->cat.n; k++){
        rc = xPush(pCtx, &pBt->cat.a[k].root);
      }
    }
  }
  return rc;
}

/* The session's branch name does not outlive the checkout that leaves it,
** and the checkout itself writes. */
int doltliteNoteTxnLeaving(sqlite3 *db){
  Btree *p = sessionMainBtree(db);
  if( !p ) return SQLITE_OK;
  sqlite3_free(p->zTxnLeaving);
  p->bTxnLeavingWrote = (u8)doltliteBtreeTxnWrote(p);
  p->txnLeavingBase = p->committedCatalogHash;
  p->zTxnLeaving = sqlite3_mprintf("%s", p->zBranch ? p->zBranch : "main");
  return p->zTxnLeaving ? SQLITE_OK : SQLITE_NOMEM;
}

static const char *txnLeftFind(Btree *p, const char *zName){
  char *zKey;
  const char *z;
  if( !p->zTxnLeftDirty ) return 0;
  zKey = sqlite3_mprintf("\n%s\t", zName);
  if( !zKey ) return 0;
  z = strstr(p->zTxnLeftDirty, zKey);
  if( z ) z += strlen(zKey);
  sqlite3_free(zKey);
  return z;
}

static void txnLeftBase(const char *zHex, ProllyHash *pBase){
  int i;
  memset(pBase, 0, sizeof(*pBase));
  for(i=0; i<PROLLY_HASH_SIZE && zHex[2*i] && zHex[2*i+1]; i++){
    pBase->data[i] = (u8)((sqlite3HexToInt(zHex[2*i])<<4)
                          | sqlite3HexToInt(zHex[2*i+1]));
  }
}

int doltliteMarkTxnCheckout(
  sqlite3 *db,
  const ProllyHash *pLeftCatalog,
  const ProllyHash *pArrival
){
  Btree *p = sessionMainBtree(db);
  const char *zLeft;
  const ProllyHash *pBase;
  int bDirty;
  if( !p ) return SQLITE_OK;
  zLeft = p->zTxnLeaving;
  pBase = p->bTxnCheckout ? &p->txnArrivalCatalog : &p->txnLeavingBase;
  bDirty = pLeftCatalog
      ? prollyHashCompare(pLeftCatalog, pBase)!=0
      : (!p->bTxnCheckout && p->bTxnLeavingWrote);
  if( bDirty && zLeft && !txnLeftFind(p, zLeft) ){
    static const char zHexDigits[] = "0123456789abcdef";
    char zHex[2*PROLLY_HASH_SIZE+1];
    char *zNew;
    int i;
    for(i=0; i<PROLLY_HASH_SIZE; i++){
      zHex[2*i] = zHexDigits[pBase->data[i]>>4];
      zHex[2*i+1] = zHexDigits[pBase->data[i]&15];
    }
    zHex[2*PROLLY_HASH_SIZE] = 0;
    zNew = sqlite3_mprintf("%s%s\t%s\n",
        p->zTxnLeftDirty ? p->zTxnLeftDirty : "\n", zLeft, zHex);
    if( !zNew ) return SQLITE_NOMEM;
    sqlite3_free(p->zTxnLeftDirty);
    p->zTxnLeftDirty = zNew;
  }
  p->txnArrivalCatalog = *pArrival;
  p->txnArrivalStaged = p->vc.stagedCatalog;
  p->bTxnCheckout = 1;
  return SQLITE_OK;
}

/* A branch stays listed after ROLLBACK TO undoes what was written on it.
** It still holds this transaction's writes only while its working set
** differs from the catalog it had before them. */
static int txnLeftStillDirty(Btree *p, const char *zName, int nName,
                             const char *zHex){
  ProllyHash base, cur;
  char *z = sqlite3_mprintf("%.*s", nName, zName);
  int rc;
  if( !z ) return 1;
  txnLeftBase(zHex, &base);
  rc = btreeReadWorkingCatalog(p->pBt->pStore, z, &cur, 0);
  sqlite3_free(z);
  if( rc==SQLITE_NOTFOUND ) return 0;
  if( rc!=SQLITE_OK ) return 1;
  return prollyHashCompare(&cur, &base)!=0;
}

static int txnLeftOtherDirty(Btree *p){
  const char *zCur = p->zBranch ? p->zBranch : "main";
  const char *z;
  int nOther = 0;
  for(z=p->zTxnLeftDirty+1; *z; ){
    const char *zTab = strchr(z, '\t');
    const char *zEnd = zTab ? strchr(zTab, '\n') : 0;
    if( !zEnd ) break;
    if( ((size_t)(zTab-z)!=strlen(zCur) || memcmp(z, zCur, zTab-z)!=0)
     && txnLeftStillDirty(p, z, (int)(zTab-z), zTab+1) ){
      nOther++;
    }
    z = zEnd+1;
  }
  return nOther;
}

/* As in Dolt, dolt_commit commits one branch. True when the transaction
** checked out and holds uncommitted writes on more than one branch, counting
** those it left and the one it is on. */
int doltliteTxnCheckoutSplitsCommit(sqlite3 *db){
  Btree *p = sessionMainBtree(db);
  const char *zCurBase;
  ProllyHash live, base;
  int nOther;
  if( !p || !p->bTxnCheckout || !p->zTxnLeftDirty ) return 0;
  nOther = txnLeftOtherDirty(p);
  if( nOther==0 ) return 0;
  if( nOther>1 ) return 1;
  /* Staging is a write to this branch's working set too. */
  if( prollyHashCompare(&p->vc.stagedCatalog, &p->txnArrivalStaged)!=0 ){
    return 1;
  }
  {
    u8 *data = 0;
    int nData = 0;
    int rc = doltliteFlushAndSerializeBtreeCatalog(p, &data, &nData);
    if( rc==SQLITE_OK ){
      rc = chunkStorePutCatalog(p->pBt->pStore, data, nData, &live);
    }
    sqlite3_free(data);
    if( rc!=SQLITE_OK ) return 0;
  }
  /* Back on a branch it left dirty, the arrival catalog already holds
  ** this transaction's writes. */
  zCurBase = txnLeftFind(p, p->zBranch ? p->zBranch : "main");
  if( zCurBase ){
    txnLeftBase(zCurBase, &base);
    return prollyHashCompare(&live, &base)!=0;
  }
  return prollyHashCompare(&live, &p->txnArrivalCatalog)!=0;
}

/* The transaction left uncommitted writes on a branch other than the one
** it is on. */
int doltliteTxnCheckoutLeftOtherDirty(sqlite3 *db){
  Btree *p = sessionMainBtree(db);
  if( !p || !p->bTxnCheckout || !p->zTxnLeftDirty ) return 0;
  return txnLeftOtherDirty(p)>0;
}

int doltliteTxnCheckoutOwnsGraphLock(sqlite3 *db){
  Btree *p = sessionMainBtree(db);
  return p && p->bTxnCheckout && p->inTrans==TRANS_WRITE
      && p->pBt->bOwnsGraphLock;
}

void doltliteAdoptRollbackBaseline(
  sqlite3 *db,
  const ProllyHash *pCatalogHash
){
  Btree *pBtree = sessionMainBtree(db);
  if( !pBtree || !pCatalogHash ) return;
  btreeStoreCommittedFromCurrent(pBtree, pCatalogHash);
}

int doltliteEnsureWriteTxnAndSavepoints(sqlite3 *db){
  Btree *pBtree;
  int rc = SQLITE_OK;
  int target;

  if( !db || db->nDb<=0 || !db->aDb[0].pBt ) return SQLITE_ERROR;
  pBtree = db->aDb[0].pBt;
  if( pBtree->bCommandTxn ) pBtree->bCommandWritesRows = 1;
  /* Explicit txn: take a read first so a stale snapshot refuses the upgrade.
  ** Autocommit: begin the write directly (the read would stick BUSY forever). */
  if( pBtree->inTrans==TRANS_NONE && !db->autoCommit ){
    rc = sqlite3BtreeBeginTrans(pBtree, 0, 0);
    if( rc!=SQLITE_OK ) return rc;
  }
  if( pBtree->inTrans!=TRANS_WRITE ){
    rc = sqlite3BtreeBeginTrans(pBtree, 2, 0);
    if( rc!=SQLITE_OK ) return rc;
  }

  /* VC writes may skip SQL tables; mirror the savepoint stack first. */
  target = db->nSavepoint;
  while( pBtree->nSavepoint < target ){
    rc = pushSavepoint(pBtree, 0);
    if( rc!=SQLITE_OK ) return rc;
  }
  return SQLITE_OK;
}

#endif /* DOLTLITE_PROLLY */
