#ifdef DOLTLITE_PROLLY

#include "prolly_btree_int.h"

static int wsExtractFixedStr(const u8 *pSrc, char **pzOut){
  const char *src = (const char*)pSrc;
  int n = 0;
  char *z;
  *pzOut = 0;
  while( n < WS_REBASE_BRANCH_LEN && src[n] ) n++;
  if( n == 0 ) return SQLITE_OK;
  z = sqlite3_malloc(n + 1);
  if( !z ) return SQLITE_NOMEM;
  memcpy(z, src, n);
  z[n] = 0;
  *pzOut = z;
  return SQLITE_OK;
}

int btreeParseWorkingSetState(
  const u8 *data,
  int nData,
  int bAllocStrings,
  BtreeBranchState *pState
){
  int rc;
  u8 version;

  memset(pState, 0, sizeof(*pState));
  rc = chunkStoreValidateWorkingSetBlob(data, nData);
  if( rc!=SQLITE_OK ) return rc;
  version = data[0];

  memcpy(pState->catalog.data, data + WS_WORKING_CAT_OFF, PROLLY_HASH_SIZE);
  memcpy(pState->headCommit.data, data + WS_WORKING_COMMIT_OFF, PROLLY_HASH_SIZE);
  memcpy(pState->stagedCatalog.data, data + WS_STAGED_OFF, PROLLY_HASH_SIZE);
  pState->isMerging = data[WS_MERGING_OFF];
  memcpy(pState->mergeCommit.data, data + WS_MERGE_COMMIT_OFF, PROLLY_HASH_SIZE);
  memcpy(pState->conflictsCatalog.data, data + WS_CONFLICTS_OFF, PROLLY_HASH_SIZE);

  if( (version == WS_FORMAT_VERSION_V3
    || version == WS_FORMAT_VERSION_V4
    || version == WS_FORMAT_VERSION_V5)
   && nData >= WS_TOTAL_SIZE_V3 ){
    pState->isRebasing = data[WS_REBASING_OFF];
    memcpy(pState->preRebaseCatalog.data,
           data + WS_PRE_REBASE_CAT_OFF, PROLLY_HASH_SIZE);
    memcpy(pState->rebaseOnto.data,
           data + WS_REBASE_ONTO_OFF, PROLLY_HASH_SIZE);
    if( bAllocStrings ){
      rc = wsExtractFixedStr(data + WS_REBASE_BRANCH_OFF,
                             &pState->zRebaseOrigBranch);
      if( rc!=SQLITE_OK ) return rc;
    }
  }
  if( version == WS_FORMAT_VERSION_V4 && nData >= WS_TOTAL_SIZE_V4 ){
    memcpy(pState->constraintViolations.data,
           data + WS_CONSTRAINT_VIOLATIONS_OFF_V4, PROLLY_HASH_SIZE);
  }else if( version == WS_FORMAT_VERSION_V5 && nData >= WS_TOTAL_SIZE ){
    if( bAllocStrings ){
      rc = wsExtractFixedStr(data + WS_REBASE_RETURN_BRANCH_OFF,
                             &pState->zRebaseReturnBranch);
      if( rc!=SQLITE_OK ){
        btreeClearBranchState(pState);
        return rc;
      }
    }
    memcpy(pState->constraintViolations.data,
           data + WS_CONSTRAINT_VIOLATIONS_OFF, PROLLY_HASH_SIZE);
  }
  return SQLITE_OK;
}

static int btreeLoadWorkingSetRaw(
  ChunkStore *cs,
  const char *zBranch,
  u8 **ppData,
  int *pnData
){
  ProllyHash wsHash;
  int rc;

  assert( cs!=0 && zBranch!=0 );
  *ppData = 0;
  *pnData = 0;
  rc = chunkStoreGetBranchWorkingSet(cs, zBranch, &wsHash);
  if( rc==SQLITE_NOTFOUND ) return SQLITE_EMPTY;
  if( rc!=SQLITE_OK ) return rc;
  if( prollyHashIsEmpty(&wsHash) ) return SQLITE_EMPTY;
  return chunkStoreGet(cs, &wsHash, ppData, pnData);
}

int btreeLoadWorkingSetState(
  ChunkStore *cs,
  const char *zBranch,
  int bAllocStrings,
  BtreeBranchState *pState
){
  u8 *data = 0;
  int nData = 0;
  int rc;

  memset(pState, 0, sizeof(*pState));
  rc = btreeLoadWorkingSetRaw(cs, zBranch, &data, &nData);
  if( rc!=SQLITE_OK ) return rc;
  rc = btreeParseWorkingSetState(data, nData, bAllocStrings, pState);
  sqlite3_free(data);
  return rc;
}

static int btreeLoadBranchHeadCatalog(
  ChunkStore *cs,
  const char *zBranch,
  ProllyHash *pCatHash,
  ProllyHash *pHeadCommit
){
  ProllyHash headCommit;
  u8 *pData = 0;
  int nData = 0;
  DoltliteCommit c;
  int rc;

  if( pCatHash ) memset(pCatHash, 0, sizeof(*pCatHash));
  if( pHeadCommit ) memset(pHeadCommit, 0, sizeof(*pHeadCommit));
  if( !cs || !zBranch ) return SQLITE_ERROR;

  rc = chunkStoreFindBranch(cs, zBranch, &headCommit);
  if( rc!=SQLITE_OK ) return rc;
  rc = chunkStoreGet(cs, &headCommit, &pData, &nData);
  if( rc!=SQLITE_OK ) return rc;

  memset(&c, 0, sizeof(c));
  rc = doltliteCommitDeserialize(pData, nData, &c);
  sqlite3_free(pData);
  if( rc!=SQLITE_OK ){
    doltliteCommitClear(&c);
    return rc;
  }

  if( pCatHash ) memcpy(pCatHash, &c.catalogHash, sizeof(*pCatHash));
  if( pHeadCommit ) memcpy(pHeadCommit, &headCommit, sizeof(*pHeadCommit));
  doltliteCommitClear(&c);
  return SQLITE_OK;
}

void btreeClearBranchState(BtreeBranchState *pState){
  if( !pState ) return;
  sqlite3_free(pState->zRebaseOrigBranch);
  sqlite3_free(pState->zRebaseReturnBranch);
  memset(pState, 0, sizeof(*pState));
}

int btreeLoadBranchState(
  ChunkStore *cs,
  const char *zBranch,
  int bSeedRepair,
  BtreeBranchState *pState
){
  ProllyHash committedCatalog;
  ProllyHash headCommit;
  ProllyHash workingCommit;
  ProllyHash workingSetRef;
  int hasWorkingSetRef;
  int useWorkingState;
  int rc;

  assert( cs!=0 && zBranch!=0 && pState!=0 );
  memset(pState, 0, sizeof(*pState));
  memset(&committedCatalog, 0, sizeof(committedCatalog));
  memset(&headCommit, 0, sizeof(headCommit));
  memset(&workingCommit, 0, sizeof(workingCommit));
  memset(&workingSetRef, 0, sizeof(workingSetRef));

  rc = chunkStoreFindBranch(cs, zBranch, &headCommit);
  if( rc==SQLITE_NOTFOUND ) rc = SQLITE_OK;
  if( rc!=SQLITE_OK ) return rc;

  rc = chunkStoreGetBranchWorkingSet(cs, zBranch, &workingSetRef);
  if( rc==SQLITE_NOTFOUND ){
    hasWorkingSetRef = 0;
  }else if( rc!=SQLITE_OK ){
    return rc;
  }else{
    hasWorkingSetRef = !prollyHashIsEmpty(&workingSetRef);
  }
  if( hasWorkingSetRef ){
    rc = btreeLoadWorkingSetState(cs, zBranch, 1, pState);
    if( rc!=SQLITE_OK ){
      btreeClearBranchState(pState);
      return rc;
    }
    workingCommit = pState->headCommit;
  }else{
    rc = SQLITE_NOTFOUND;
  }
  useWorkingState = rc==SQLITE_OK
    && (prollyHashCompare(&workingCommit, &headCommit)==0
        || (bSeedRepair && prollyHashIsEmpty(&headCommit)));
  if( !useWorkingState ){
    btreeClearBranchState(pState);
  }
  if( !useWorkingState || prollyHashIsEmpty(&pState->catalog) ){
    if( !prollyHashIsEmpty(&headCommit) ){
      rc = btreeLoadBranchHeadCatalog(cs, zBranch, &committedCatalog, 0);
      if( rc!=SQLITE_OK ){
        btreeClearBranchState(pState);
        return rc;
      }
    }
    pState->catalog = committedCatalog;
  }
  pState->headCommit = headCommit;
  return SQLITE_OK;
}

int btreeFillWorkingSetState(u8 *buf, const BtreeBranchState *pState){
  int nOrig = pState->zRebaseOrigBranch
      ? (int)strlen(pState->zRebaseOrigBranch) : 0;
  int nReturn = pState->zRebaseReturnBranch
      ? (int)strlen(pState->zRebaseReturnBranch) : 0;

  if( nOrig >= WS_REBASE_BRANCH_LEN
   || nReturn >= WS_REBASE_BRANCH_LEN ){
    return SQLITE_TOOBIG;
  }

  memset(buf, 0, WS_TOTAL_SIZE);
  buf[0] = WS_FORMAT_VERSION;
  memcpy(buf + WS_WORKING_CAT_OFF, pState->catalog.data, PROLLY_HASH_SIZE);
  memcpy(buf + WS_WORKING_COMMIT_OFF, pState->headCommit.data, PROLLY_HASH_SIZE);
  memcpy(buf + WS_STAGED_OFF, pState->stagedCatalog.data, PROLLY_HASH_SIZE);
  buf[WS_MERGING_OFF] = pState->isMerging;
  memcpy(buf + WS_MERGE_COMMIT_OFF, pState->mergeCommit.data, PROLLY_HASH_SIZE);
  memcpy(buf + WS_CONFLICTS_OFF, pState->conflictsCatalog.data, PROLLY_HASH_SIZE);
  buf[WS_REBASING_OFF] = pState->isRebasing;
  memcpy(buf + WS_PRE_REBASE_CAT_OFF,
         pState->preRebaseCatalog.data, PROLLY_HASH_SIZE);
  memcpy(buf + WS_REBASE_ONTO_OFF, pState->rebaseOnto.data, PROLLY_HASH_SIZE);
  if( nOrig > 0 ){
    memcpy(buf + WS_REBASE_BRANCH_OFF, pState->zRebaseOrigBranch, nOrig);
  }
  if( nReturn > 0 ){
    memcpy(buf + WS_REBASE_RETURN_BRANCH_OFF,
           pState->zRebaseReturnBranch, nReturn);
  }
  memcpy(buf + WS_CONSTRAINT_VIOLATIONS_OFF,
         pState->constraintViolations.data, PROLLY_HASH_SIZE);
  return SQLITE_OK;
}

static int btreeStoreWorkingSetBlob(
  ChunkStore *cs,
  const char *zBranch,
  const ProllyHash *pWorkingCommit,
  const u8 *buf
){
  ProllyHash wsHash;
  int rc;

  rc = chunkStorePut(cs, buf, WS_TOTAL_SIZE, &wsHash);
  if( rc != SQLITE_OK ) return rc;
  rc = chunkStoreSetBranchWorkingSet(cs, zBranch, &wsHash);
  if( rc == SQLITE_NOTFOUND ){
    rc = chunkStoreAddBranch(cs, zBranch, pWorkingCommit);
    if( rc == SQLITE_OK ){
      rc = chunkStoreSetBranchWorkingSet(cs, zBranch, &wsHash);
    }
  }
  return rc;
}

int btreeStoreWorkingSetState(
  ChunkStore *cs,
  const char *zBranch,
  const BtreeBranchState *pState
){
  u8 buf[WS_TOTAL_SIZE];
  int rc = btreeFillWorkingSetState(buf, pState);
  if( rc!=SQLITE_OK ) return rc;
  return btreeStoreWorkingSetBlob(cs, zBranch, &pState->headCommit, buf);
}

void btreeSessionWorkingSetState(
  const Btree *p,
  const ProllyHash *pCat,
  const ProllyHash *pCommit,
  BtreeBranchState *pOut
){
  memset(pOut, 0, sizeof(*pOut));
  if( pCat ) pOut->catalog = *pCat;
  if( pCommit ) pOut->headCommit = *pCommit;
  pOut->stagedCatalog = p->vc.stagedCatalog;
  pOut->isMerging = p->vc.isMerging;
  pOut->mergeCommit = p->vc.mergeCommitHash;
  pOut->conflictsCatalog = p->vc.conflictsCatalogHash;
  pOut->isRebasing = p->isRebasing;
  pOut->preRebaseCatalog = p->preRebaseWorkingCat;
  pOut->rebaseOnto = p->rebaseOntoCommit;
  pOut->zRebaseOrigBranch = p->zRebaseOrigBranch;
  pOut->zRebaseReturnBranch = p->zRebaseReturnBranch;
  pOut->constraintViolations = p->vc.constraintViolationsHash;
}

static int btreePutRebaseMetadataOnBranch(
  ChunkStore *cs,
  const char *zBranch,
  u8 rebaseFlags,
  const ProllyHash *pPreRebaseCat,
  const ProllyHash *pRebaseOnto,
  const char *zOrig,
  const char *zReturn
){
  BtreeBranchState ws;
  int rc;

  if( !cs || !zBranch || !zBranch[0] ) return SQLITE_OK;
  rc = btreeLoadWorkingSetState(cs, zBranch, 0, &ws);
  if( rc==SQLITE_EMPTY ){
    memset(&ws, 0, sizeof(ws));
    rc = btreeLoadBranchHeadCatalog(cs, zBranch, &ws.catalog, &ws.headCommit);
    if( rc!=SQLITE_OK ) return rc;
  }else if( rc!=SQLITE_OK ){
    return rc;
  }
  ws.isRebasing = rebaseFlags;
  if( pPreRebaseCat ){
    ws.preRebaseCatalog = *pPreRebaseCat;
  }else{
    memset(&ws.preRebaseCatalog, 0, sizeof(ws.preRebaseCatalog));
  }
  if( pRebaseOnto ){
    ws.rebaseOnto = *pRebaseOnto;
  }else{
    memset(&ws.rebaseOnto, 0, sizeof(ws.rebaseOnto));
  }
  ws.zRebaseOrigBranch = (char*)zOrig;
  ws.zRebaseReturnBranch = (char*)zReturn;
  return btreeStoreWorkingSetState(cs, zBranch, &ws);
}

static int btreeClearRebaseMetadataOnBranch(ChunkStore *cs, const char *zBranch){
  BtreeBranchState ws;
  int rc;

  if( !cs || !zBranch || !zBranch[0] ) return SQLITE_OK;
  rc = btreeLoadWorkingSetState(cs, zBranch, 0, &ws);
  if( rc==SQLITE_EMPTY ) return SQLITE_OK;
  if( rc!=SQLITE_OK ) return rc;
  if( (ws.isRebasing & WS_REBASE_FLAG_META_MIRROR)==0 ) return SQLITE_OK;
  ws.isRebasing = 0;
  memset(&ws.preRebaseCatalog, 0, sizeof(ws.preRebaseCatalog));
  memset(&ws.rebaseOnto, 0, sizeof(ws.rebaseOnto));
  ws.zRebaseOrigBranch = 0;
  ws.zRebaseReturnBranch = 0;
  return btreeStoreWorkingSetState(cs, zBranch, &ws);
}

int btreeReadWorkingCatalog(
  ChunkStore *cs,
  const char *zBranch,
  ProllyHash *pCatHash,
  ProllyHash *pCommitHash
){
  BtreeBranchState ws;
  int rc = btreeLoadWorkingSetState(cs, zBranch, 0, &ws);
  if( pCatHash ) *pCatHash = ws.catalog;
  if( pCommitHash ) *pCommitHash = ws.headCommit;
  return rc==SQLITE_EMPTY ? SQLITE_NOTFOUND : rc;
}

int doltliteResolveBranchEffectiveCatalog(
  ChunkStore *cs,
  const char *zBranch,
  const ProllyHash *pBranchCommit,
  const ProllyHash *pCommittedCatHash,
  ProllyHash *pCatHash
){
  ProllyHash wsHash, wsCatHash, wsCommitHash;
  int rc;

  memset(&wsHash, 0, sizeof(wsHash));
  memset(&wsCatHash, 0, sizeof(wsCatHash));
  memset(&wsCommitHash, 0, sizeof(wsCommitHash));
  rc = chunkStoreGetBranchWorkingSet(cs, zBranch, &wsHash);
  if( rc==SQLITE_NOTFOUND ){
    memcpy(pCatHash, pCommittedCatHash, sizeof(ProllyHash));
    return SQLITE_OK;
  }
  if( rc!=SQLITE_OK ) return rc;
  if( prollyHashIsEmpty(&wsHash) ){
    memcpy(pCatHash, pCommittedCatHash, sizeof(ProllyHash));
    return SQLITE_OK;
  }
  rc = btreeReadWorkingCatalog(cs, zBranch, &wsCatHash, &wsCommitHash);
  if( rc!=SQLITE_OK ) return rc;
  /* Unborn branch: working set matches the all-zero commit hash. */
  if( (!prollyHashIsEmpty(&wsCommitHash) || prollyHashIsEmpty(pBranchCommit))
   && memcmp(wsCommitHash.data, pBranchCommit->data, PROLLY_HASH_SIZE)==0
   && memcmp(wsCatHash.data, pCommittedCatHash->data, PROLLY_HASH_SIZE)!=0 ){
    memcpy(pCatHash, &wsCatHash, sizeof(ProllyHash));
  }else{
    memcpy(pCatHash, pCommittedCatHash, sizeof(ProllyHash));
  }
  return SQLITE_OK;
}

int doltliteReadBranchCommitState(
  sqlite3 *db,
  const char *zBranch,
  DoltliteBranchCommitState *pState
){
  ChunkStore *cs = doltliteGetChunkStore(db);
  BtreeBranchState ws;
  int rc;
  memset(pState, 0, sizeof(*pState));
  rc = btreeLoadBranchHeadCatalog(cs, zBranch,
      &pState->headCatalog, &pState->head);
  if( rc!=SQLITE_OK ) return rc;
  rc = chunkStoreGetBranchWorkingSet(cs, zBranch, &pState->workingSet);
  if( rc==SQLITE_NOTFOUND ) rc = SQLITE_OK;
  if( rc!=SQLITE_OK ) return rc;
  rc = btreeLoadWorkingSetState(cs, zBranch, 1, &ws);
  if( rc==SQLITE_OK
   && prollyHashCompare(&ws.headCommit, &pState->head)==0 ){
    pState->working = ws.catalog;
    pState->staged = ws.stagedCatalog;
    pState->merging = ws.isMerging;
    pState->merge = ws.mergeCommit;
    pState->conflicts = ws.conflictsCatalog;
    pState->rebaseFlags = ws.isRebasing;
    pState->violations = ws.constraintViolations;
    if( ws.isRebasing && ws.zRebaseOrigBranch ){
      pState->onRebasePlan = sqlite3_strnicmp(zBranch, "dolt_rebase_", 12)==0
        && sqlite3_stricmp(zBranch+12, ws.zRebaseOrigBranch)==0;
    }
  }else if( rc==SQLITE_EMPTY || rc==SQLITE_OK ){
    pState->working = pState->headCatalog;
    rc = SQLITE_OK;
  }
  btreeClearBranchState(&ws);
  return rc;
}

int doltliteWriteBranchCommitState(
  sqlite3 *db,
  const char *zBranch,
  const DoltliteBranchCommitState *pState,
  const ProllyHash *pCommit
){
  ChunkStore *cs = doltliteGetChunkStore(db);
  BtreeBranchState prev;
  int rc;
  rc = btreeLoadWorkingSetState(cs, zBranch, 1, &prev);
  if( rc==SQLITE_EMPTY ){
    memset(&prev, 0, sizeof(prev));
    rc = SQLITE_OK;
  }
  if( rc==SQLITE_OK ){
    BtreeBranchState ws;
    memset(&ws, 0, sizeof(ws));
    ws.catalog = pState->working;
    if( pCommit ) ws.headCommit = *pCommit;
    ws.isRebasing = pState->rebaseFlags;
    ws.preRebaseCatalog = prev.preRebaseCatalog;
    ws.rebaseOnto = prev.rebaseOnto;
    ws.zRebaseOrigBranch = prev.zRebaseOrigBranch;
    ws.zRebaseReturnBranch = prev.zRebaseReturnBranch;
    ws.constraintViolations = pState->violations;
    rc = btreeStoreWorkingSetState(cs, zBranch, &ws);
  }
  btreeClearBranchState(&prev);
  return rc;
}

int btreeWriteWorkingState(
  ChunkStore *cs,
  const char *zBranch,
  const ProllyHash *pCatHash,
  const ProllyHash *pCommitHash
){
  BtreeBranchState ws;
  int rc;

  /* NULL pCommitHash writes the empty hash; hard-reset relies on that. */
  assert( cs!=0 && zBranch!=0 && pCatHash!=0 );
  rc = btreeLoadWorkingSetState(cs, zBranch, 1, &ws);
  if( rc!=SQLITE_OK && rc!=SQLITE_EMPTY ){
    btreeClearBranchState(&ws);
    return rc;
  }
  if( rc==SQLITE_EMPTY ){
    memset(&ws, 0, sizeof(ws));
  }
  ws.catalog = *pCatHash;
  if( pCommitHash ){
    ws.headCommit = *pCommitHash;
  }else{
    memset(&ws.headCommit, 0, sizeof(ws.headCommit));
  }
  rc = btreeStoreWorkingSetState(cs, zBranch, &ws);
  btreeClearBranchState(&ws);
  return rc;
}

static int btreeTracksLoadedWorkingSet(Btree *p){
  return !p->isDetached && p->db && p->db->nDb>=1 && p!=p->db->aDb[0].pBt
      && doltliteBtreeSameStore(p, p->db->aDb[0].pBt);
}

static void btreeRememberWorkingSet(Btree *p){
  if( !btreeTracksLoadedWorkingSet(p) ) return;
  memset(&p->loadedWorkingSet, 0, sizeof(p->loadedWorkingSet));
  chunkStoreGetBranchWorkingSet(p->pBt->pStore,
      p->zBranch ? p->zBranch : "main", &p->loadedWorkingSet);
}

int btreeWorkingSetMoved(Btree *p){
  ProllyHash workingSet;
  /* Store rollback can readopt peer refs without reloading this handle. */
  if( !btreeTracksLoadedWorkingSet(p) ) return 0;
  memset(&workingSet, 0, sizeof(workingSet));
  chunkStoreGetBranchWorkingSet(p->pBt->pStore,
      p->zBranch ? p->zBranch : "main", &workingSet);
  return prollyHashCompare(&workingSet, &p->loadedWorkingSet)!=0;
}

static void btreeClearReplayState(Btree *p){
  p->vc.pendingReplayCommit = 0;
  p->vc.replayKind = 0;
  memset(&p->vc.replaySnapshot, 0, sizeof(ProllyHash));
  memset(&p->vc.replayStaged, 0, sizeof(ProllyHash));
  memset(&p->vc.replayViolations, 0, sizeof(ProllyHash));
  memset(&p->vc.replayWorkingSetBasis, 0, sizeof(ProllyHash));
  memset(&p->vc.replaySeries, 0, sizeof(p->vc.replaySeries));
}

void btreeApplyBranchStateToSession(
  Btree *p,
  BtreeBranchState *pState,
  int bPreserveReplay
){
  p->vc.stagedCatalog = pState->stagedCatalog;
  p->vc.isMerging = pState->isMerging;
  if( !bPreserveReplay ){
    btreeClearTrustedClean(p);
    btreeClearReplayState(p);
  }
  p->vc.mergeCommitHash = pState->mergeCommit;
  p->vc.conflictsCatalogHash = pState->conflictsCatalog;
  p->isRebasing = pState->isRebasing;
  p->preRebaseWorkingCat = pState->preRebaseCatalog;
  p->rebaseOntoCommit = pState->rebaseOnto;
  sqlite3_free(p->zRebaseOrigBranch);
  p->zRebaseOrigBranch = pState->zRebaseOrigBranch;
  pState->zRebaseOrigBranch = 0;
  sqlite3_free(p->zRebaseReturnBranch);
  p->zRebaseReturnBranch = pState->zRebaseReturnBranch;
  pState->zRebaseReturnBranch = 0;
  p->vc.constraintViolationsHash = pState->constraintViolations;
  if( (pState->isRebasing & WS_REBASE_FLAG_EDIT)==0 ){
    memset(&p->rebaseEditCommit, 0, sizeof(p->rebaseEditCommit));
  }
}

int btreeReloadBranchWorkingStateInto(
  Btree *p,
  int bLoadCatalog,
  ProllyHash *pLoadedCatHash
){
  BtShared *pBt;
  BtreeBranchState state;
  const char *zBr;
  int bPeerMoved;
  int bPreserveReplay;
  int rc;

  assert( p!=0 && p->pBt!=0 );
  pBt = p->pBt;
  zBr = p->zBranch ? p->zBranch : "main";

  rc = chunkStoreEnsureRefsFresh(pBt->pStore);
  if( rc!=SQLITE_OK ) return rc;
  rc = btreeLoadBranchState(pBt->pStore, zBr, 0, &state);
  if( rc!=SQLITE_OK ) return rc;
  bPeerMoved = btreeWorkingSetMoved(p)
      || chunkStoreWorkingSetMovedFromBasis(pBt->pStore, zBr);
  chunkStoreAdoptWorkingSetBasis(pBt->pStore, zBr);
  bPreserveReplay = !bPeerMoved
      && !p->bCatalogDropped
      && !p->bForceCatalogReload
      && !prollyHashIsEmpty(&p->committedCatalogHash)
      && prollyHashCompare(&state.headCommit, &p->headCommit)==0
      && prollyHashCompare(&state.catalog, &p->committedCatalogHash)==0
      && prollyHashCompare(&state.stagedCatalog, &p->vc.stagedCatalog)==0
      && state.isMerging==p->vc.isMerging
      && prollyHashCompare(&state.mergeCommit, &p->vc.mergeCommitHash)==0
      && prollyHashCompare(&state.conflictsCatalog,
                           &p->vc.conflictsCatalogHash)==0
      && prollyHashCompare(&state.constraintViolations,
                           &p->vc.constraintViolationsHash)==0
      && state.isRebasing==p->isRebasing;

  if( bLoadCatalog
   && !prollyHashIsEmpty(&state.catalog)
   && (p->bCatalogDropped
       || p->bForceCatalogReload
       || prollyHashIsEmpty(&p->committedCatalogHash)
       || prollyHashCompare(&state.catalog, &p->committedCatalogHash)!=0) ){
    u8 *catData = 0;
    int nCatData = 0;
    rc = chunkStoreGet(pBt->pStore, &state.catalog, &catData, &nCatData);
    if( rc==SQLITE_OK && catData ){
      rc = deserializeCatalog(p, catData, nCatData);
      sqlite3_free(catData);
      if( rc!=SQLITE_OK ){
        btreeClearBranchState(&state);
        return rc;
      }
      p->bForceCatalogReload = 0;
    }else{
      sqlite3_free(catData);
      if( rc!=SQLITE_OK ){
        btreeClearBranchState(&state);
        return rc;
      }
    }
  }
  /* Adopt head with catalog. A stale head is persisted into later working
  ** sets, then discarded by the load gate. An empty tip means the branch is
  ** gone; do not zero a live head into a brand-new session. */
  if( !prollyHashIsEmpty(&state.headCommit)
   || prollyHashIsEmpty(&p->headCommit) ){
    p->headCommit = state.headCommit;
  }
  if( pLoadedCatHash ){
    *pLoadedCatHash = state.catalog;
  }

  btreeApplyBranchStateToSession(p, &state, bPreserveReplay);
  if( bLoadCatalog ){
    btreeRememberWorkingSet(p);
    p->iLoadedRefreshGen = pBt->pStore->refreshGen;
  }
  return SQLITE_OK;
}

void btreeStoreCommittedFromCurrent(Btree *p, const ProllyHash *pCatHash){
  assert( p!=0 );
  if( pCatHash ){
    p->committedCatalogHash = *pCatHash;
  }
  p->committedVc = p->vc;
  memcpy(p->committedAMeta, p->aMeta, sizeof(p->committedAMeta));
  btreeCaptureCommittedCatalogShape(p);
}

void btreeBumpExternalDataVersion(Btree *p){
  assert( p!=0 && p->pBt!=0 );
  if( p->pBt->pPagerShim ){
    p->pBt->pPagerShim->iDataVersion++;
  }else{
    p->iBDataVersion++;
  }
}

void btreeBumpLocalDataVersion(Btree *p){
  assert( p!=0 && p->pBt!=0 );
  if( p->pBt->pPagerShim ){
    p->pBt->pPagerShim->iDataVersion++;
    p->iBDataVersion--;
  }else{
    p->iBDataVersion++;
  }
}

void btreeMarkWorkingStateChanged(Btree *p, int bLocal){
  BtShared *pBt;
  assert( p!=0 && p->pBt!=0 );
  pBt = p->pBt;
  pBt->iWorkingStateVersion++;
  if( pBt->iWorkingStateVersion==0 ){
    pBt->iWorkingStateVersion = 1;
  }
  p->iLoadedWorkingStateVersion = pBt->iWorkingStateVersion;
  if( bLocal ){
    btreeRememberWorkingSet(p);
    btreeBumpLocalDataVersion(p);
  }else{
    btreeBumpExternalDataVersion(p);
  }
  assert( p->iLoadedWorkingStateVersion==pBt->iWorkingStateVersion );
}

static int btreeReadRefPresent(Btree *p, int bDisk, int *pFound){
  ChunkStore *cs = p->pBt->pStore;
  ProllyHash tip;
  if( p->isDetached ) return chunkStoreHas(cs,&p->headCommit,pFound);
  if( bDisk ){
    return chunkStoreReadDiskBranchTip(cs,
        p->zBranch ? p->zBranch : "main", &tip, pFound);
  }
  *pFound = chunkStoreFindBranch(cs,p->zBranch ? p->zBranch : "main",0)
      !=SQLITE_NOTFOUND;
  return SQLITE_OK;
}

int btreeReadResult(Btree *p, int rc){
  ChunkStore *cs;
  int found = 1;
  int changed = 0;
  int readRc;
  if( rc!=SQLITE_NOTFOUND || !p || p->pOrigBtree || !p->pBt
   || prollyHashIsEmpty(&p->headCommit) ) return rc;
  cs = p->pBt->pStore;
  if( cs->corruptMidStream || cs->corruptHeader ) return rc;
  /* BeginTrans refuses a new write on a deleted branch. A write already
  ** in progress can still read a swept chunk; that miss is the deletion. */
  if( p->inTrans==TRANS_WRITE ){
    readRc = btreeReadRefPresent(p, 0, &found);
    if( readRc!=SQLITE_OK ) return readRc;
    if( found ) return rc;
    p->bBeginTransBranchMissing = 1;
    return SQLITE_BUSY;
  }
  if( cs->lockDepth>0 ){
    readRc = btreeReadRefPresent(p,0,&found);
    if( readRc!=SQLITE_OK ) return readRc;
    if( !found ) p->bReadBranchMissing = 1;
    return found ? rc : SQLITE_BUSY_SNAPSHOT;
  }
  readRc = chunkStoreLockAndRefreshChanged(cs, &changed);
  if( readRc!=SQLITE_OK ) return readRc;
  readRc = btreeReadRefPresent(p,1,&found);
  if( changed ){
    btreeMarkWorkingStateChanged(p, 0);
    p->iLoadedWorkingStateVersion = p->pBt->iWorkingStateVersion - 1;
    p->bForceCatalogReload = 1;
  }
  chunkStoreUnlock(cs);
  if( readRc!=SQLITE_OK ) return readRc;
  if( !found ) p->bReadBranchMissing = 1;
  return !found ? SQLITE_BUSY_SNAPSHOT : rc;
}

static int btreeHasConnectedVtab(Btree *p){
#ifndef SQLITE_OMIT_VIRTUALTABLE
  Schema *pSchema = p ? (Schema*)p->pSchema : 0;
  HashElem *pElem;
  if( !pSchema ) return 0;
  for(pElem=sqliteHashFirst(&pSchema->tblHash);
      pElem; pElem=sqliteHashNext(pElem)){
    Table *pTab = (Table*)sqliteHashData(pElem);
    if( pTab && IsVirtual(pTab) && pTab->u.vtab.p!=0 ) return 1;
  }
#else
  (void)p;
#endif
  return 0;
}

void btreeMaybeResetPeerSchema(
  Btree *p,
  const ProllyHash *pOldHead,
  const ProllyHash *pOldCat,
  int bFullReload
){
  int bHeadMoved;
  int bCatUnchanged;
  if( !p || !p->db || p->db->init.busy ) return;
  if( !btreeHasConnectedVtab(p) ) return;
  bHeadMoved = pOldHead && !prollyHashIsEmpty(pOldHead)
            && prollyHashCompare(pOldHead, &p->headCommit)!=0;
  bCatUnchanged = pOldCat && !prollyHashIsEmpty(pOldCat)
               && !prollyHashIsEmpty(&p->committedCatalogHash)
               && prollyHashCompare(pOldCat, &p->committedCatalogHash)==0;
  if( bFullReload || (bHeadMoved && !bCatUnchanged) ){
    resetConnectionSchema(p);
  }
}

int btreeIsMainSchemaVtabCursor(sqlite3 *db, VdbeCursor *pC){
#ifndef SQLITE_OMIT_VIRTUALTABLE
  Schema *pSchema;
  HashElem *pElem;
  sqlite3_vtab *pVtab;
  if( !db || db->nDb<=0 || !pC || pC->eCurType!=CURTYPE_VTAB
   || !pC->uc.pVCur ){
    return 0;
  }
  pVtab = pC->uc.pVCur->pVtab;
  pSchema = db->aDb[0].pSchema;
  if( !pVtab || !pSchema ) return 0;
  for(pElem=sqliteHashFirst(&pSchema->tblHash);
      pElem; pElem=sqliteHashNext(pElem)){
    Table *pTab = (Table*)sqliteHashData(pElem);
    VTable *pV;
    if( !pTab || !IsVirtual(pTab) ) continue;
    for(pV=pTab->u.vtab.p; pV; pV=pV->pNext){
      if( pV->db==db && pV->pVtab==pVtab ) return 1;
    }
  }
#else
  (void)db;
  (void)pC;
#endif
  return 0;
}

int btreeRefreshSharedWorkingState(Btree *p){
  BtShared *pBt;
  ProllyHash loadedCatHash;
  ProllyHash oldHead, oldCat;
  int rc;
  assert( p!=0 && p->pBt!=0 );
  if( p->isDetached ) return SQLITE_OK;
  pBt = p->pBt;
  if( p->iLoadedWorkingStateVersion==pBt->iWorkingStateVersion
   && !p->bCatalogDropped
   && (p->inTrans!=TRANS_NONE || !btreeWorkingSetMoved(p)) ){
    return SQLITE_OK;
  }
  oldHead = p->headCommit;
  oldCat = p->committedCatalogHash;
  memset(&loadedCatHash, 0, sizeof(loadedCatHash));
  rc = btreeReloadBranchWorkingStateInto(p, 1, &loadedCatHash);
  if( rc!=SQLITE_OK ) return rc;
  btreeStoreCommittedFromCurrent(p, &loadedCatHash);
  p->bCatalogDropped = 0;
  p->iLoadedWorkingStateVersion = pBt->iWorkingStateVersion;
  btreeBumpExternalDataVersion(p);
  btreeMaybeResetPeerSchema(p, &oldHead, &oldCat, 0);
  return SQLITE_OK;
}

int doltliteBtreeHydrateDeferred(Btree *p){
  ProllyHash loadedCatHash;
  ChunkStore *cs;
  char *zPrepared = 0;
  char *zOldBranch = 0;
  int rc;

  if( !p || !p->pBt ) return SQLITE_MISUSE;
  if( !p->bDeferredOpen ) return SQLITE_OK;
  if( p->inTrans!=TRANS_NONE || p->inTransaction!=TRANS_NONE ){
    return SQLITE_BUSY;
  }

  cs = p->pBt->pStore;
  do {
    rc = chunkStoreEnsureRefsFresh(cs);
  }while( rc==SQLITE_BUSY && cs->openPending
       && prollyInvokeBusyHandler(p->pBt) );
  if( rc!=SQLITE_OK ) return rc;
  memset(&loadedCatHash, 0, sizeof(loadedCatHash));
  if( p->bDeferredRevision ){
    ProllyHash commit;
    int eMissing = OPEN_REVISION_MISSING_NONE;
    memset(&commit, 0, sizeof(commit));
    rc = doltliteResolveOpenRevision(cs, p->zBranch, &commit,
                                     &loadedCatHash, &zPrepared, &eMissing);
    if( rc!=SQLITE_OK ){
      sqlite3_free(zPrepared);
      if( rc!=SQLITE_NOTFOUND ) return rc;
      if( eMissing==OPEN_REVISION_MISSING_CHUNK
       || (eMissing==OPEN_REVISION_MISSING_HASH
           && !chunkStoreSourceEnabled(cs)
           && doltliteStoreLacksRefCommit(cs)) ){
        return SQLITE_CORRUPT;
      }
      return SQLITE_CANTOPEN;
    }
    if( !zPrepared ){
      u8 *data = 0;
      int nData = 0;
      if( !prollyHashIsEmpty(&loadedCatHash) ){
        rc = chunkStoreGet(cs, &loadedCatHash, &data, &nData);
        if( rc==SQLITE_OK ) rc = deserializeCatalog(p, data, nData);
        sqlite3_free(data);
        if( rc!=SQLITE_OK ) return rc;
      }
      p->headCommit = commit;
      p->vc.stagedCatalog = loadedCatHash;
      p->isDetached = 1;
    }
  }else if( p->bDeferredDefaultBranch ){
    const char *zDef = chunkStoreGetDefaultBranch(cs);
    zPrepared = sqlite3_mprintf("%s", zDef ? zDef : "main");
    rc = zPrepared ? SQLITE_OK : SQLITE_NOMEM;
  }else{
    rc = doltliteBtreePrepareBackupBranch(p, cs, &zPrepared, 0);
  }
  if( rc!=SQLITE_OK ) return rc;
  if( zPrepared ){
    zOldBranch = p->zBranch;
    p->zBranch = zPrepared;
  }

  if( !p->bDeferredRevision || zPrepared ){
    rc = btreeReloadBranchWorkingStateInto(p, 1, &loadedCatHash);
  }
  if( rc!=SQLITE_OK ){
    if( zPrepared ){
      p->zBranch = zOldBranch;
      sqlite3_free(zPrepared);
    }
    return rc;
  }
  if( zPrepared ) sqlite3_free(zOldBranch);
  btreeStoreCommittedFromCurrent(p, &loadedCatHash);
  p->bCatalogDropped = 0;
  p->bDeferredOpen = 0;
  p->bDeferredDefaultBranch = 0;
  p->bDeferredRevision = 0;
  if( p->db && p->db->nDb>0 && p->db->aDb[0].pBt==p ){
    p->bDeferredRegister = 1;
    p->db->mDoltlitePending |= DOLTLITE_PEND_DEFERRED_WORK;
  }
  btreeMarkWorkingStateChanged(p, 0);
  if( p->db && !p->db->init.busy && p->db->nVdbeExec==0 ){
    resetConnectionSchema(p);
  }
  return SQLITE_OK;
}

int btreeRefreshFromDisk(Btree *p){
  BtShared *pBt;
  int bChanged = 0;
  u8 snapshotPinned;
  int bAutocommitBoundary;
  ProllyHash loadedCatHash;
  ProllyHash oldTip, oldWs;
  int hadOldTip = 0;
  u32 oldReloadGen;
  u64 oldRefreshGen;
  int rc;

  assert( p!=0 && p->pBt!=0 );
  pBt = p->pBt;
  oldRefreshGen = pBt->pStore->refreshGen;
  if( p->iLoadedRefreshGen==oldRefreshGen
   && chunkStoreSnapshotUnchangedFast(pBt->pStore) ){
    return SQLITE_OK;
  }
  snapshotPinned = pBt->pStore->snapshotPinned;
  bAutocommitBoundary = p->inTrans==TRANS_NONE
    && p->db && p->db->autoCommit && !p->db->pSavepoint
    && !btreeStoreSiblingInTxn(pBt);

  memset(&oldTip, 0, sizeof(oldTip));
  memset(&oldWs, 0, sizeof(oldWs));
  oldReloadGen = pBt->pStore->reloadGen;
  if( !p->isDetached ){
    const char *zBr = p->zBranch ? p->zBranch : "main";
    if( chunkStoreFindBranch(pBt->pStore, zBr, &oldTip)==SQLITE_OK ){
      hadOldTip = 1;
      (void)chunkStoreGetBranchWorkingSet(pBt->pStore, zBr, &oldWs);
    }
  }

  if( bAutocommitBoundary ){
    pBt->pStore->snapshotPinned = 0;
  }
  rc = chunkStoreRefreshIfChangedOrBusy(pBt->pStore, &bChanged);
  if( bAutocommitBoundary ){
    pBt->pStore->snapshotPinned = snapshotPinned;
  }
  if( rc!=SQLITE_OK ) return rc;
  if( !bChanged && p->iLoadedRefreshGen==pBt->pStore->refreshGen ){
    return SQLITE_OK;
  }
  if( p->isDetached ){
    p->iLoadedRefreshGen = pBt->pStore->refreshGen;
    return SQLITE_OK;
  }

  /* Peers moved other branches only: this session's view is intact, so
  ** keep its catalog and prepared statements undisturbed. Only sound
  ** after an incremental refresh (a full reload replaced the store
  ** wholesale) and while the view really is loaded — a failed statement
  ** drops the catalog without moving the tip, and skipping then would
  ** latch the empty catalog. */
  if( p->iLoadedRefreshGen==oldRefreshGen
   && hadOldTip && pBt->pStore->reloadGen==oldReloadGen
   && !p->bCatalogDropped ){
    const char *zBr = p->zBranch ? p->zBranch : "main";
    ProllyHash newTip, newWs;
    memset(&newTip, 0, sizeof(newTip));
    memset(&newWs, 0, sizeof(newWs));
    if( chunkStoreFindBranch(pBt->pStore, zBr, &newTip)==SQLITE_OK
     && prollyHashCompare(&newTip, &oldTip)==0 ){
      (void)chunkStoreGetBranchWorkingSet(pBt->pStore, zBr, &newWs);
      if( prollyHashCompare(&newWs, &oldWs)==0 ){
        /* The refs dolt_branches and dolt_tags read still changed. */
        p->iLoadedRefreshGen = pBt->pStore->refreshGen;
        btreeBumpExternalDataVersion(p);
        return SQLITE_OK;
      }
    }
  }

  {
    ProllyHash oldHead = p->headCommit;
    ProllyHash oldCat = p->committedCatalogHash;
    memset(&loadedCatHash, 0, sizeof(loadedCatHash));
    rc = btreeReloadBranchWorkingStateInto(p, 1, &loadedCatHash);
    if( rc!=SQLITE_OK ){
      /* The store adopted the change but this session's view did not load.
      ** The change signal is spent, so leave the version marker behind:
      ** the next shared-working-state refresh retries the load once the
      ** failure (OOM, transient IO) clears. */
      p->iLoadedWorkingStateVersion = pBt->iWorkingStateVersion - 1;
      return rc;
    }

    btreeStoreCommittedFromCurrent(p, &loadedCatHash);
    btreeMarkWorkingStateChanged(p, 0);
    btreeMaybeResetPeerSchema(p, &oldHead, &oldCat,
                              oldReloadGen!=pBt->pStore->reloadGen);
  }

  return SQLITE_OK;
}

int doltliteBranchWorkingSetRebaseFlags(
  sqlite3 *db,
  const char *zBranch,
  u8 *pFlags
){
  ChunkStore *cs = doltliteGetChunkStore(db);
  BtreeBranchState ws;
  int rc;

  if( pFlags ) *pFlags = 0;
  if( !cs || !zBranch || !zBranch[0] ) return SQLITE_OK;
  rc = btreeLoadWorkingSetState(cs, zBranch, 0, &ws);
  if( rc==SQLITE_EMPTY ) return SQLITE_OK;
  if( rc==SQLITE_OK && pFlags ) *pFlags = ws.isRebasing;
  return rc;
}

/* *pzOrig is the original-branch field, set even when the flags are clear:
** a continue's claim clears the flags but keeps the fields. */
int doltliteBranchWorkingSetRebaseOrig(
  sqlite3 *db,
  const char *zBranch,
  u8 *pFlags,
  char **pzOrig,
  char **pzReturn
){
  ChunkStore *cs = doltliteGetChunkStore(db);
  BtreeBranchState ws;
  int rc;

  *pFlags = 0;
  *pzOrig = 0;
  if( pzReturn ) *pzReturn = 0;
  if( !cs || !zBranch || !zBranch[0] ) return SQLITE_OK;
  rc = btreeLoadWorkingSetState(cs, zBranch, 1, &ws);
  if( rc==SQLITE_EMPTY ) return SQLITE_OK;
  if( rc==SQLITE_OK ){
    *pFlags = ws.isRebasing;
    *pzOrig = ws.zRebaseOrigBranch;
    ws.zRebaseOrigBranch = 0;
    if( pzReturn ){
      *pzReturn = ws.zRebaseReturnBranch;
      ws.zRebaseReturnBranch = 0;
    }
  }
  btreeClearBranchState(&ws);
  return rc;
}

int doltliteClearBranchRebaseMetadata(sqlite3 *db, const char *zBranch){
  ChunkStore *cs = doltliteGetChunkStore(db);
  if( !cs ) return SQLITE_ERROR;
  return btreeClearRebaseMetadataOnBranch(cs, zBranch);
}

int doltliteWriteBranchRebaseMetadata(
  sqlite3 *db,
  const char *zBranch,
  u8 flags,
  const ProllyHash *pPreRebaseCat,
  const ProllyHash *pOrigHead,
  const char *zOrig,
  const char *zReturn
){
  ChunkStore *cs = doltliteGetChunkStore(db);
  if( !cs ) return SQLITE_ERROR;
  return btreePutRebaseMetadataOnBranch(cs, zBranch, flags,
                                       pPreRebaseCat, pOrigHead, zOrig, zReturn);
}

int doltliteConfirmBranchWorkingCatalog(
  sqlite3 *db,
  const char *zBranch,
  const ProllyHash *pCatHash,
  const ProllyHash *pCommitHash
){
  ChunkStore *cs = doltliteGetChunkStore(db);
  BtreeBranchState state;
  int rc;

  if( !cs ) return SQLITE_ERROR;
  rc = btreeLoadBranchState(cs, zBranch, 0, &state);
  if( rc!=SQLITE_OK ) return rc;
  if( prollyHashCompare(&state.headCommit, pCommitHash)!=0
   || prollyHashCompare(&state.catalog, pCatHash)!=0
   || (!prollyHashIsEmpty(&state.stagedCatalog)
       && prollyHashCompare(&state.stagedCatalog, pCatHash)!=0) ){
    rc = SQLITE_BUSY;
  }
  btreeClearBranchState(&state);
  return rc;
}

int doltliteSaveWorkingSetWithHash(sqlite3 *db, const ProllyHash *pWorkingCatHash){
  ChunkStore *cs = doltliteGetChunkStore(db);
  Btree *pBtree;
  u8 *catData = 0;
  int nCatData = 0;
  ProllyHash workingCatHash;
  const char *zBranch;
  int mirrorReturn = 0;
  int rc;

  if( !db || db->nDb<=0 || !db->aDb[0].pBt ) return SQLITE_ERROR;
  pBtree = db->aDb[0].pBt;
  if( pBtree->isDetached ) return SQLITE_READONLY;
  if( !cs ) return SQLITE_ERROR;

  zBranch = pBtree->zBranch ? pBtree->zBranch : "main";

  if( pWorkingCatHash ){
    workingCatHash = *pWorkingCatHash;
  }else{
    rc = serializeCatalog(pBtree, &catData, &nCatData);
    if( rc != SQLITE_OK ) return rc;
    rc = chunkStorePut(cs, catData, nCatData, &workingCatHash);
    sqlite3_free(catData);
    if( rc != SQLITE_OK ) return rc;
  }

  /* The plan table lives on the working branch. Copying that working-set
  ** blob onto the return branch publishes it in the default branch catalog. */
  mirrorReturn = (pBtree->isRebasing & WS_REBASE_FLAG_ACTIVE)
   && pBtree->zRebaseReturnBranch
   && pBtree->zRebaseReturnBranch[0]
   && sqlite3_stricmp(zBranch, pBtree->zRebaseReturnBranch)!=0;
  if( mirrorReturn ){
    pBtree->isRebasing = (u8)(pBtree->isRebasing | WS_REBASE_FLAG_META_MIRROR);
  }

  {
    BtreeBranchState ws;
    btreeSessionWorkingSetState(pBtree, &workingCatHash, &pBtree->headCommit, &ws);
    rc = btreeStoreWorkingSetState(cs, zBranch, &ws);
  }
  if( rc!=SQLITE_OK ) return rc;

  if( mirrorReturn ){
    rc = btreePutRebaseMetadataOnBranch(
        cs, pBtree->zRebaseReturnBranch,
        (u8)(WS_REBASE_FLAG_ACTIVE | WS_REBASE_FLAG_META_MIRROR),
        &pBtree->preRebaseWorkingCat, &pBtree->rebaseOntoCommit,
        pBtree->zRebaseOrigBranch, pBtree->zRebaseReturnBranch);
    if( rc!=SQLITE_OK ) return rc;
  }

  return SQLITE_OK;
}

int doltliteSaveWorkingSet(sqlite3 *db){
  return doltliteSaveWorkingSetWithHash(db, 0);
}

int doltlitePersistWorkingSetWithHash(sqlite3 *db, const ProllyHash *pWorkingCatHash){
  ChunkStore *cs = doltliteGetChunkStore(db);
  Btree *p;
  int rc;

  if( !cs ) return SQLITE_ERROR;
  rc = doltliteSaveWorkingSetWithHash(db, pWorkingCatHash);
  if( rc!=SQLITE_OK ) return rc;
  /* Conflicts may sit in the pending set; do not commit them durable. */
  p = (db && db->nDb>0) ? db->aDb[0].pBt : 0;
  if( p && !prollyHashIsEmpty(&p->vc.conflictsCatalogHash) ) return SQLITE_OK;
  rc = chunkStoreSerializeRefs(cs);
  if( rc!=SQLITE_OK ) return rc;
  if( AtomicLoad(&db->u1.isInterrupted)
   && !doltliteVcInterruptDeferred(db, 0) ) return SQLITE_INTERRUPT;
  doltliteTestPause("DOLTLITE_PAUSE_BEFORE_PERSIST");
  rc = chunkStoreCommitWithBusyHandler(cs, prollyInvokeBusyHandler, p->pBt);
  if( rc==SQLITE_OK ) doltliteVcCommandInstalled(db);
  return rc;
}

int doltlitePersistWorkingSet(sqlite3 *db){
  return doltlitePersistWorkingSetWithHash(db, 0);
}

int doltliteCommitWorkingSetWithHash(sqlite3 *db, const ProllyHash *pWorkingCatHash){
  if( doltliteSessionHasUnresolvedConflicts(db) ) return SQLITE_BUSY;
  return doltlitePersistWorkingSetWithHash(db, pWorkingCatHash);
}

int doltliteGetPersistedWorkingCatalogHash(sqlite3 *db, ProllyHash *pCatHash){
  ChunkStore *cs = doltliteGetChunkStore(db);
  Btree *pBtree;
  const char *zBranch;

  if( pCatHash ) memset(pCatHash, 0, sizeof(*pCatHash));
  if( !db || db->nDb<=0 || !db->aDb[0].pBt ) return SQLITE_ERROR;
  pBtree = db->aDb[0].pBt;
  if( !cs ) return SQLITE_ERROR;
  zBranch = pBtree->zBranch ? pBtree->zBranch : "main";
  return btreeReadWorkingCatalog(cs, zBranch, pCatHash, 0);
}

int doltliteBranchWorkingSetIsRebasing(
  sqlite3 *db,
  const char *zBranch,
  int *pActive
){
  u8 flags = 0;
  int rc = doltliteBranchWorkingSetRebaseFlags(db, zBranch, &flags);
  if( pActive ) *pActive = (rc==SQLITE_OK && flags!=0);
  return rc;
}

int doltliteLoadWorkingSet(sqlite3 *db, const char *zBranch){
  ChunkStore *cs = doltliteGetChunkStore(db);
  Btree *pBtree;
  BtreeBranchState state;
  int rc;

  if( !db || db->nDb<=0 || !db->aDb[0].pBt ) return SQLITE_ERROR;
  pBtree = db->aDb[0].pBt;
  if( !cs ) return SQLITE_ERROR;

  rc = btreeLoadWorkingSetState(cs, zBranch, 1, &state);
  if( rc==SQLITE_EMPTY ) rc = SQLITE_OK;
  if( rc==SQLITE_OK ){
    btreeApplyBranchStateToSession(pBtree, &state, 0);
  }else{
    btreeClearBranchState(&state);
  }
  return rc;
}

static const char *sharedSeqTableName(Btree *pBtree, const struct TableEntry *pTE){
  sqlite3 *db;
  int i;
  if( !pBtree || !pTE || pTE->iTable<=1 ) return 0;
  db = pBtree->db;
  if( db ){
    for(i=0; i<db->nDb; i++){
      Schema *pSchema;
      HashElem *k;
      if( db->aDb[i].pBt!=pBtree ) continue;
      if( i==1 ) return 0;
      pSchema = db->aDb[i].pSchema;
      if( !pSchema ) break;
      for(k=sqliteHashFirst(&pSchema->tblHash); k; k=sqliteHashNext(k)){
        Table *pTab = (Table*)sqliteHashData(k);
        if( pTab && pTab->tnum>0 && pTab->tnum==(Pgno)pTE->iTable ){
          if( (pTab->tabFlags & TF_Autoincrement)!=0 || !HasRowid(pTab)
           || IsVirtual(pTab) || IsView(pTab)
           || sqlite3StrNICmp(pTab->zName, "sqlite_", 7)==0 ) return 0;
          return pTab->zName;
        }
      }
      break;
    }
  }
  if( pTE->zName && sqlite3StrNICmp(pTE->zName, "sqlite_", 7)!=0 ){
    return pTE->zName;
  }
  return 0;
}

i64 doltliteBtreeSharedSeqMax(BtCursor *pCur){
  Btree *pBtree;
  struct TableEntry *pTE;
  Schema *pBtreeSchema;
  ChunkStore *cs;
  const char *zName;
  i64 maxSeq = 0, storeSeq = 0;
  sqlite3 *db;
  int bSingleDb;
  if( !pCur || pCur->pCurOps!=&prollyCursorOps || pCur->pgnoRoot<=1 ) return 0;
  pBtree = pCur->pBtree;
  pTE = cursorTableEntry(pCur);
  if( !pTE ) return 0;
  if( pTE->bHasMaxInsertedRowid ) maxSeq = pTE->iMaxInsertedRowid;
  cs = pCur->pBt ? pCur->pBt->pStore : 0;
  db = pBtree->db;
  bSingleDb = (!db || db->nDb<=2);
  if( (!cs || cs->refs.nSequences==0) && bSingleDb ) return maxSeq;
  pBtreeSchema = (Schema*)pBtree->pSchema;
  if( cs && bSingleDb
   && btreeSharedSeqCacheHit(pBtree, pCur, cs, pBtreeSchema, &storeSeq) ){
    return storeSeq > maxSeq ? storeSeq : maxSeq;
  }
  zName = btreeSharedSeqCachedTabName(pCur, pBtreeSchema);
  if( !zName ) zName = sharedSeqTableName(pBtree, pTE);
  if( !zName || sqlite3StrNICmp(zName, "sqlite_", 7)==0 ) return maxSeq;
  if( cs ){
    storeSeq = btreeSharedSeqStoreLookup(pBtree, pCur, cs, pBtreeSchema, zName, bSingleDb);
    if( storeSeq > maxSeq ) maxSeq = storeSeq;
  }
  if( !bSingleDb && cs ){
    int i, j;
    for(i=0; i<db->nDb; i++){
      Btree *q = db->aDb[i].pBt;
      if( !q || q==pBtree || !btreeIsProlly(q) || !q->pBt || q->pBt->pStore!=cs ) continue;
      for(j=0; j<q->cat.n; j++){
        const struct TableEntry *pOther = &q->cat.a[j];
        const char *zOther;
        if( !pOther->bHasMaxInsertedRowid ) continue;
        zOther = sharedSeqTableName(q, pOther);
        if( zOther && sqlite3StrICmp(zOther, zName)==0 && pOther->iMaxInsertedRowid > maxSeq ){
          maxSeq = pOther->iMaxInsertedRowid;
        }
      }
    }
  }
  return maxSeq;
}

void doltliteBtreeNoteSharedSeq(BtCursor *pCur, i64 iRowid){
  sqlite3 *db;
  struct TableEntry *pTE;
  if( !pCur || pCur->pCurOps!=&prollyCursorOps || pCur->pgnoRoot<=1 || iRowid<=0 ) return;
  db = pCur->pBtree ? pCur->pBtree->db : 0;
  if( db && (db->mDbFlags & DBFLAG_Vacuum)!=0 ) return;
  pTE = cursorTableEntry(pCur);
  if( pTE && (!pTE->bHasMaxInsertedRowid || iRowid > pTE->iMaxInsertedRowid) ){
    pTE->iMaxInsertedRowid = iRowid;
    pTE->bHasMaxInsertedRowid = 1;
    pCur->pBtree->bHasPendingSeq = 1;
  }
}

int doltliteBtreeFlushPendingSequences(Btree *pBtree){
  ChunkStore *cs;
  int i;
  if( !pBtree || !btreeIsProlly(pBtree) || !pBtree->pBt ) return SQLITE_OK;
  btreeInvalidateSharedSeqCache(pBtree);
  if( !pBtree->bHasPendingSeq && !pBtree->bTxnWrote ){ btreeAssertNoPendingSeq(pBtree); return SQLITE_OK; }
  cs = pBtree->pBt->pStore;
  if( !cs ) return SQLITE_OK;
  for(i=0; i<pBtree->cat.n; i++){
    struct TableEntry *pTE = &pBtree->cat.a[i];
    const char *zName;
    if( !pTE->bHasMaxInsertedRowid ) continue;
    zName = sharedSeqTableName(pBtree, pTE);
    if( zName ){
      int rc = chunkStoreBumpSequence(cs, zName, pTE->iMaxInsertedRowid);
      if( rc!=SQLITE_OK ) return rc;
    }
    pTE->bHasMaxInsertedRowid = 0;
    pTE->iMaxInsertedRowid = 0;
  }
  pBtree->bHasPendingSeq = 0;
  return SQLITE_OK;
}

void doltliteBtreeClearPendingSequence(Btree *pBtree, const char *zName){
  int i, bAnyLeft = 0;
  if( !pBtree || !btreeIsProlly(pBtree) ) return;
  btreeInvalidateSharedSeqCache(pBtree);
  if( !pBtree->bHasPendingSeq && !pBtree->bTxnWrote ){ btreeAssertNoPendingSeq(pBtree); return; }
  for(i=0; i<pBtree->cat.n; i++){
    struct TableEntry *pTE = &pBtree->cat.a[i];
    if( !pTE->bHasMaxInsertedRowid ) continue;
    if( !zName ){
      pTE->bHasMaxInsertedRowid = 0;
      pTE->iMaxInsertedRowid = 0;
    }else{
      const char *zEntry = sharedSeqTableName(pBtree, pTE);
      if( (zEntry && sqlite3StrICmp(zEntry, zName)==0)
       || (pTE->zName && sqlite3StrICmp(pTE->zName, zName)==0) ){
        pTE->bHasMaxInsertedRowid = 0;
        pTE->iMaxInsertedRowid = 0;
      }else{
        bAnyLeft = 1;
      }
    }
  }
  if( !bAnyLeft ) pBtree->bHasPendingSeq = 0;
}

#endif /* DOLTLITE_PROLLY */
