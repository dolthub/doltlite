#ifdef DOLTLITE_PROLLY

#include "prolly_btree_int.h"

int btreeParseWorkingSetBlob(
  const u8 *data,
  int nData,
  ProllyHash *pWorkingCat,
  ProllyHash *pWorkingCommit,
  ProllyHash *pStaged,
  u8 *pIsMerging,
  ProllyHash *pMergeCommit,
  ProllyHash *pConflicts,
  u8 *pIsRebasing,
  ProllyHash *pPreRebaseCat,
  ProllyHash *pRebaseOnto,
  char **pzRebaseOrigBranch,
  char **pzRebaseReturnBranch,
  ProllyHash *pConstraintViolations
){
  int rc;
  u8 version;

  if( pWorkingCat ) memset(pWorkingCat, 0, sizeof(ProllyHash));
  if( pWorkingCommit ) memset(pWorkingCommit, 0, sizeof(ProllyHash));
  if( pStaged ) memset(pStaged, 0, sizeof(ProllyHash));
  if( pIsMerging ) *pIsMerging = 0;
  if( pMergeCommit ) memset(pMergeCommit, 0, sizeof(ProllyHash));
  if( pConflicts ) memset(pConflicts, 0, sizeof(ProllyHash));
  if( pIsRebasing ) *pIsRebasing = 0;
  if( pPreRebaseCat ) memset(pPreRebaseCat, 0, sizeof(ProllyHash));
  if( pRebaseOnto ) memset(pRebaseOnto, 0, sizeof(ProllyHash));
  if( pzRebaseOrigBranch ) *pzRebaseOrigBranch = 0;
  if( pzRebaseReturnBranch ) *pzRebaseReturnBranch = 0;
  if( pConstraintViolations ) memset(pConstraintViolations, 0, sizeof(ProllyHash));

  rc = chunkStoreValidateWorkingSetBlob(data, nData);
  if( rc!=SQLITE_OK ) return rc;
  version = data[0];

  if( pWorkingCat ) memcpy(pWorkingCat->data, data + WS_WORKING_CAT_OFF, PROLLY_HASH_SIZE);
  if( pWorkingCommit ) memcpy(pWorkingCommit->data, data + WS_WORKING_COMMIT_OFF, PROLLY_HASH_SIZE);
  if( pStaged ) memcpy(pStaged->data, data + WS_STAGED_OFF, PROLLY_HASH_SIZE);
  if( pIsMerging ) *pIsMerging = data[WS_MERGING_OFF];
  if( pMergeCommit ) memcpy(pMergeCommit->data, data + WS_MERGE_COMMIT_OFF, PROLLY_HASH_SIZE);
  if( pConflicts ) memcpy(pConflicts->data, data + WS_CONFLICTS_OFF, PROLLY_HASH_SIZE);

  if( (version == WS_FORMAT_VERSION_V3
    || version == WS_FORMAT_VERSION_V4
    || version == WS_FORMAT_VERSION_V5)
   && nData >= WS_TOTAL_SIZE_V3 ){
    if( pIsRebasing ) *pIsRebasing = data[WS_REBASING_OFF];
    if( pPreRebaseCat ) memcpy(pPreRebaseCat->data,
                                data + WS_PRE_REBASE_CAT_OFF, PROLLY_HASH_SIZE);
    if( pRebaseOnto ) memcpy(pRebaseOnto->data,
                              data + WS_REBASE_ONTO_OFF, PROLLY_HASH_SIZE);
    if( pzRebaseOrigBranch ){
      const char *src = (const char*)(data + WS_REBASE_BRANCH_OFF);
      int n = 0;
      char *z;
      while( n < WS_REBASE_BRANCH_LEN && src[n] ) n++;
      if( n > 0 ){
        z = sqlite3_malloc(n + 1);
        if( !z ) return SQLITE_NOMEM;
        memcpy(z, src, n);
        z[n] = 0;
        *pzRebaseOrigBranch = z;
      }
    }
  }
  if( version == WS_FORMAT_VERSION_V4 && nData >= WS_TOTAL_SIZE_V4 ){
    if( pConstraintViolations ){
      memcpy(pConstraintViolations->data,
             data + WS_CONSTRAINT_VIOLATIONS_OFF_V4, PROLLY_HASH_SIZE);
    }
  }else if( version == WS_FORMAT_VERSION_V5 && nData >= WS_TOTAL_SIZE ){
    if( pzRebaseReturnBranch ){
      const char *src = (const char*)(data + WS_REBASE_RETURN_BRANCH_OFF);
      int n = 0;
      char *z;
      while( n < WS_REBASE_BRANCH_LEN && src[n] ) n++;
      if( n > 0 ){
        z = sqlite3_malloc(n + 1);
        if( !z ){
          if( pzRebaseOrigBranch ){
            sqlite3_free(*pzRebaseOrigBranch);
            *pzRebaseOrigBranch = 0;
          }
          return SQLITE_NOMEM;
        }
        memcpy(z, src, n);
        z[n] = 0;
        *pzRebaseReturnBranch = z;
      }
    }
    if( pConstraintViolations ){
      memcpy(pConstraintViolations->data,
             data + WS_CONSTRAINT_VIOLATIONS_OFF, PROLLY_HASH_SIZE);
    }
  }
  return SQLITE_OK;
}

int btreeLoadWorkingSetBlob(
  ChunkStore *cs,
  const char *zBranch,
  ProllyHash *pWorkingCat,
  ProllyHash *pWorkingCommit,
  ProllyHash *pStaged,
  u8 *pIsMerging,
  ProllyHash *pMergeCommit,
  ProllyHash *pConflicts,
  u8 *pIsRebasing,
  ProllyHash *pPreRebaseCat,
  ProllyHash *pRebaseOnto,
  char **pzRebaseOrigBranch,
  char **pzRebaseReturnBranch,
  ProllyHash *pConstraintViolations
){
  ProllyHash wsHash;
  u8 *data = 0;
  int nData = 0;
  int rc;

  assert( cs!=0 && zBranch!=0 );
  if( pWorkingCat ) memset(pWorkingCat, 0, sizeof(ProllyHash));
  if( pWorkingCommit ) memset(pWorkingCommit, 0, sizeof(ProllyHash));
  if( pStaged ) memset(pStaged, 0, sizeof(ProllyHash));
  if( pIsMerging ) *pIsMerging = 0;
  if( pMergeCommit ) memset(pMergeCommit, 0, sizeof(ProllyHash));
  if( pConflicts ) memset(pConflicts, 0, sizeof(ProllyHash));
  if( pIsRebasing ) *pIsRebasing = 0;
  if( pPreRebaseCat ) memset(pPreRebaseCat, 0, sizeof(ProllyHash));
  if( pRebaseOnto ) memset(pRebaseOnto, 0, sizeof(ProllyHash));
  if( pzRebaseOrigBranch ) *pzRebaseOrigBranch = 0;
  if( pzRebaseReturnBranch ) *pzRebaseReturnBranch = 0;
  if( pConstraintViolations ) memset(pConstraintViolations, 0, sizeof(ProllyHash));

  rc = chunkStoreGetBranchWorkingSet(cs, zBranch, &wsHash);
  if( rc==SQLITE_NOTFOUND ) return SQLITE_EMPTY;
  if( rc!=SQLITE_OK ) return rc;
  if( prollyHashIsEmpty(&wsHash) ) return SQLITE_EMPTY;

  rc = chunkStoreGet(cs, &wsHash, &data, &nData);
  if( rc!=SQLITE_OK ) return rc;
  rc = btreeParseWorkingSetBlob(
      data, nData, pWorkingCat, pWorkingCommit, pStaged, pIsMerging,
      pMergeCommit, pConflicts, pIsRebasing, pPreRebaseCat, pRebaseOnto,
      pzRebaseOrigBranch, pzRebaseReturnBranch, pConstraintViolations);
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
    rc = btreeLoadWorkingSetBlob(
        cs, zBranch, &pState->catalog, &workingCommit,
        &pState->stagedCatalog, &pState->isMerging,
        &pState->mergeCommit, &pState->conflictsCatalog,
        &pState->isRebasing, &pState->preRebaseCatalog,
        &pState->rebaseOnto, &pState->zRebaseOrigBranch,
        &pState->zRebaseReturnBranch, &pState->constraintViolations);
    if( rc!=SQLITE_OK ){
      btreeClearBranchState(pState);
      return rc;
    }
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

int btreeFillWorkingSetBlob(
  u8 *buf,
  const ProllyHash *pWorkingCat,
  const ProllyHash *pWorkingCommit,
  const ProllyHash *pStaged,
  u8 isMerging,
  const ProllyHash *pMergeCommit,
  const ProllyHash *pConflicts,
  u8 isRebasing,
  const ProllyHash *pPreRebaseCat,
  const ProllyHash *pRebaseOnto,
  const char *zRebaseOrigBranch,
  const char *zRebaseReturnBranch,
  const ProllyHash *pConstraintViolations
){
  static const ProllyHash emptyHash = {{0}};
  int nOrig = zRebaseOrigBranch ? (int)strlen(zRebaseOrigBranch) : 0;
  int nReturn = zRebaseReturnBranch ? (int)strlen(zRebaseReturnBranch) : 0;

  if( nOrig >= WS_REBASE_BRANCH_LEN
   || nReturn >= WS_REBASE_BRANCH_LEN ){
    return SQLITE_TOOBIG;
  }

  memset(buf, 0, WS_TOTAL_SIZE);
  buf[0] = WS_FORMAT_VERSION;
  memcpy(buf + WS_WORKING_CAT_OFF,
         (pWorkingCat ? pWorkingCat : &emptyHash)->data, PROLLY_HASH_SIZE);
  memcpy(buf + WS_WORKING_COMMIT_OFF,
         (pWorkingCommit ? pWorkingCommit : &emptyHash)->data, PROLLY_HASH_SIZE);
  memcpy(buf + WS_STAGED_OFF,
         (pStaged ? pStaged : &emptyHash)->data, PROLLY_HASH_SIZE);
  buf[WS_MERGING_OFF] = isMerging;
  memcpy(buf + WS_MERGE_COMMIT_OFF,
         (pMergeCommit ? pMergeCommit : &emptyHash)->data, PROLLY_HASH_SIZE);
  memcpy(buf + WS_CONFLICTS_OFF,
         (pConflicts ? pConflicts : &emptyHash)->data, PROLLY_HASH_SIZE);
  buf[WS_REBASING_OFF] = isRebasing;
  memcpy(buf + WS_PRE_REBASE_CAT_OFF,
         (pPreRebaseCat ? pPreRebaseCat : &emptyHash)->data, PROLLY_HASH_SIZE);
  memcpy(buf + WS_REBASE_ONTO_OFF,
         (pRebaseOnto ? pRebaseOnto : &emptyHash)->data, PROLLY_HASH_SIZE);
  if( zRebaseOrigBranch ){
    memcpy(buf + WS_REBASE_BRANCH_OFF, zRebaseOrigBranch, nOrig);
  }
  if( zRebaseReturnBranch ){
    memcpy(buf + WS_REBASE_RETURN_BRANCH_OFF, zRebaseReturnBranch, nReturn);
  }
  memcpy(buf + WS_CONSTRAINT_VIOLATIONS_OFF,
         (pConstraintViolations ? pConstraintViolations : &emptyHash)->data,
         PROLLY_HASH_SIZE);
  return SQLITE_OK;
}

int btreeStoreWorkingSetBlob(
  ChunkStore *cs,
  const char *zBranch,
  const ProllyHash *pWorkingCat,
  const ProllyHash *pWorkingCommit,
  const ProllyHash *pStaged,
  u8 isMerging,
  const ProllyHash *pMergeCommit,
  const ProllyHash *pConflicts,
  u8 isRebasing,
  const ProllyHash *pPreRebaseCat,
  const ProllyHash *pRebaseOnto,
  const char *zRebaseOrigBranch,
  const char *zRebaseReturnBranch,
  const ProllyHash *pConstraintViolations
){
  u8 buf[WS_TOTAL_SIZE];
  ProllyHash wsHash;
  int rc;

  rc = btreeFillWorkingSetBlob(buf, pWorkingCat, pWorkingCommit, pStaged,
                               isMerging, pMergeCommit, pConflicts,
                               isRebasing, pPreRebaseCat, pRebaseOnto,
                               zRebaseOrigBranch, zRebaseReturnBranch,
                               pConstraintViolations);
  if( rc!=SQLITE_OK ) return rc;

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

static int btreePutRebaseMetadataOnBranch(
  ChunkStore *cs,
  const char *zBranch,
  u8 rebaseFlags,
  const ProllyHash *pPreRebaseCat,
  const ProllyHash *pRebaseOnto,
  const char *zOrig,
  const char *zReturn
){
  ProllyHash cat, commit, staged, mergeC, conflicts, cvs;
  char *zIgnoreOrig = 0;
  char *zIgnoreReturn = 0;
  u8 merging = 0;
  u8 oldFlags = 0;
  int rc;

  if( !cs || !zBranch || !zBranch[0] ) return SQLITE_OK;
  rc = btreeLoadWorkingSetBlob(cs, zBranch, &cat, &commit, &staged, &merging,
                               &mergeC, &conflicts, &oldFlags, 0, 0,
                               &zIgnoreOrig, &zIgnoreReturn, &cvs);
  sqlite3_free(zIgnoreOrig);
  sqlite3_free(zIgnoreReturn);
  if( rc==SQLITE_EMPTY ){
    rc = btreeLoadBranchHeadCatalog(cs, zBranch, &cat, &commit);
    if( rc!=SQLITE_OK ) return rc;
    memset(&staged, 0, sizeof(staged));
    memset(&mergeC, 0, sizeof(mergeC));
    memset(&conflicts, 0, sizeof(conflicts));
    memset(&cvs, 0, sizeof(cvs));
    merging = 0;
  }else if( rc!=SQLITE_OK ){
    return rc;
  }
  return btreeStoreWorkingSetBlob(cs, zBranch, &cat, &commit, &staged, merging,
                                  &mergeC, &conflicts, rebaseFlags,
                                  pPreRebaseCat, pRebaseOnto, zOrig, zReturn,
                                  &cvs);
}

static int btreeClearRebaseMetadataOnBranch(ChunkStore *cs, const char *zBranch){
  ProllyHash cat, commit, staged, mergeC, conflicts, cvs;
  char *zIgnoreOrig = 0;
  char *zIgnoreReturn = 0;
  u8 merging = 0;
  u8 oldFlags = 0;
  int rc;

  if( !cs || !zBranch || !zBranch[0] ) return SQLITE_OK;
  rc = btreeLoadWorkingSetBlob(cs, zBranch, &cat, &commit, &staged, &merging,
                               &mergeC, &conflicts, &oldFlags, 0, 0,
                               &zIgnoreOrig, &zIgnoreReturn, &cvs);
  sqlite3_free(zIgnoreOrig);
  sqlite3_free(zIgnoreReturn);
  if( rc==SQLITE_EMPTY ) return SQLITE_OK;
  if( rc!=SQLITE_OK ) return rc;
  if( (oldFlags & WS_REBASE_FLAG_META_MIRROR)==0 ) return SQLITE_OK;
  return btreeStoreWorkingSetBlob(cs, zBranch, &cat, &commit, &staged, merging,
                                  &mergeC, &conflicts, 0, 0, 0, 0, 0, &cvs);
}

int btreeReadWorkingCatalog(
  ChunkStore *cs,
  const char *zBranch,
  ProllyHash *pCatHash,
  ProllyHash *pCommitHash
){
  int rc = btreeLoadWorkingSetBlob(cs, zBranch, pCatHash, pCommitHash,
                                   0, 0, 0, 0, 0, 0, 0, 0, 0, 0);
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
  ProllyHash workingCommit;
  char *zOrig = 0;
  int rc;
  memset(pState, 0, sizeof(*pState));
  rc = btreeLoadBranchHeadCatalog(cs, zBranch,
      &pState->headCatalog, &pState->head);
  if( rc!=SQLITE_OK ) return rc;
  rc = chunkStoreGetBranchWorkingSet(cs, zBranch, &pState->workingSet);
  if( rc==SQLITE_NOTFOUND ) rc = SQLITE_OK;
  if( rc!=SQLITE_OK ) return rc;
  rc = btreeLoadWorkingSetBlob(cs, zBranch, &pState->working, &workingCommit,
      &pState->staged, &pState->merging, &pState->merge, &pState->conflicts,
      &pState->rebaseFlags, 0, 0, &zOrig, 0, &pState->violations);
  if( rc==SQLITE_OK && pState->rebaseFlags && zOrig ){
    pState->onRebasePlan = sqlite3_strnicmp(zBranch, "dolt_rebase_", 12)==0
      && sqlite3_stricmp(zBranch+12, zOrig)==0;
  }
  sqlite3_free(zOrig);
  if( rc==SQLITE_EMPTY || (rc==SQLITE_OK
   && prollyHashCompare(&workingCommit, &pState->head)!=0) ){
    pState->working = pState->headCatalog;
    memset(&pState->staged, 0, sizeof(ProllyHash));
    memset(&pState->merge, 0, sizeof(ProllyHash));
    memset(&pState->conflicts, 0, sizeof(ProllyHash));
    memset(&pState->violations, 0, sizeof(ProllyHash));
    pState->merging = pState->rebaseFlags = pState->onRebasePlan = 0;
    rc = SQLITE_OK;
  }
  return rc;
}

int doltliteWriteBranchCommitState(
  sqlite3 *db,
  const char *zBranch,
  const DoltliteBranchCommitState *pState,
  const ProllyHash *pCommit
){
  ChunkStore *cs = doltliteGetChunkStore(db);
  ProllyHash preRebase, onto;
  char *zOrig = 0, *zReturn = 0;
  int rc;
  rc = btreeLoadWorkingSetBlob(cs, zBranch, 0, 0, 0, 0, 0, 0, 0,
      &preRebase, &onto, &zOrig, &zReturn, 0);
  if( rc==SQLITE_EMPTY ) rc = SQLITE_OK;
  if( rc==SQLITE_OK ){
    rc = btreeStoreWorkingSetBlob(cs, zBranch, &pState->working, pCommit,
        0, 0, 0, 0, pState->rebaseFlags, &preRebase, &onto,
        zOrig, zReturn, &pState->violations);
  }
  sqlite3_free(zOrig);
  sqlite3_free(zReturn);
  return rc;
}

int btreeWriteWorkingState(
  ChunkStore *cs,
  const char *zBranch,
  const ProllyHash *pCatHash,
  const ProllyHash *pCommitHash
){
  ProllyHash stagedCatalog;
  ProllyHash mergeCommitHash;
  ProllyHash conflictsCatalogHash;
  ProllyHash preRebaseCat;
  ProllyHash rebaseOnto;
  ProllyHash constraintViolationsHash;
  char *zRebaseOrigBranch = 0;
  char *zRebaseReturnBranch = 0;
  u8 isMerging = 0;
  u8 isRebasing = 0;
  int rc;

  /* NULL pCommitHash writes the empty hash; hard-reset relies on that. */
  assert( cs!=0 && zBranch!=0 && pCatHash!=0 );
  rc = btreeLoadWorkingSetBlob(cs, zBranch, 0, 0, &stagedCatalog, &isMerging,
                               &mergeCommitHash, &conflictsCatalogHash,
                               &isRebasing, &preRebaseCat, &rebaseOnto,
                               &zRebaseOrigBranch, &zRebaseReturnBranch,
                               &constraintViolationsHash);
  if( rc!=SQLITE_OK && rc!=SQLITE_EMPTY ){
    sqlite3_free(zRebaseOrigBranch);
    sqlite3_free(zRebaseReturnBranch);
    return rc;
  }
  if( rc==SQLITE_EMPTY ){
    memset(&stagedCatalog, 0, sizeof(ProllyHash));
    memset(&mergeCommitHash, 0, sizeof(ProllyHash));
    memset(&conflictsCatalogHash, 0, sizeof(ProllyHash));
    memset(&preRebaseCat, 0, sizeof(ProllyHash));
    memset(&rebaseOnto, 0, sizeof(ProllyHash));
    memset(&constraintViolationsHash, 0, sizeof(ProllyHash));
    isMerging = 0;
    isRebasing = 0;
  }

  rc = btreeStoreWorkingSetBlob(cs, zBranch, pCatHash, pCommitHash,
                                &stagedCatalog, isMerging,
                                &mergeCommitHash, &conflictsCatalogHash,
                                isRebasing, &preRebaseCat, &rebaseOnto,
                                zRebaseOrigBranch, zRebaseReturnBranch,
                                &constraintViolationsHash);
  sqlite3_free(zRebaseOrigBranch);
  sqlite3_free(zRebaseReturnBranch);
  return rc;
}

static void btreeRememberWorkingSet(Btree *p){
  if( p->isDetached || !p->db || p->db->nDb<1 || p==p->db->aDb[0].pBt
   || !doltliteBtreeSameStore(p, p->db->aDb[0].pBt) ) return;
  memset(&p->loadedWorkingSet, 0, sizeof(p->loadedWorkingSet));
  chunkStoreGetBranchWorkingSet(p->pBt->pStore,
      p->zBranch ? p->zBranch : "main", &p->loadedWorkingSet);
}

int btreeWorkingSetMoved(Btree *p){
  ProllyHash workingSet;
  /* Store rollback can readopt peer refs without reloading this handle. */
  if( p->isDetached || !p->db || p->db->nDb<1 || p==p->db->aDb[0].pBt
   || !doltliteBtreeSameStore(p, p->db->aDb[0].pBt) ) return 0;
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

  p->vc.stagedCatalog = state.stagedCatalog;
  p->vc.isMerging = state.isMerging;
  if( !bPreserveReplay ){
    btreeClearReplayState(p);
  }
  p->vc.mergeCommitHash = state.mergeCommit;
  p->vc.conflictsCatalogHash = state.conflictsCatalog;
  p->isRebasing = state.isRebasing;
  p->preRebaseWorkingCat = state.preRebaseCatalog;
  p->rebaseOntoCommit = state.rebaseOnto;
  sqlite3_free(p->zRebaseOrigBranch);
  p->zRebaseOrigBranch = state.zRebaseOrigBranch;
  sqlite3_free(p->zRebaseReturnBranch);
  p->zRebaseReturnBranch = state.zRebaseReturnBranch;
  p->vc.constraintViolationsHash = state.constraintViolations;
  if( (state.isRebasing & WS_REBASE_FLAG_EDIT)==0 ){
    memset(&p->rebaseEditCommit, 0, sizeof(p->rebaseEditCommit));
  }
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


const char *doltliteGetSessionBranch(sqlite3 *db){
  if( db && db->nDb>0 && db->aDb[0].pBt ){
    Btree *p = db->aDb[0].pBt;
    return p->zBranch ? p->zBranch : "main";
  }
  return "main";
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
}

int doltliteIsDetached(sqlite3 *db){
  return db && db->nDb>0 && db->aDb[0].pBt
      && db->aDb[0].pBt->isDetached;
}

void doltliteSetSessionDetached(sqlite3 *db, int isDetached){
  if( db && db->nDb>0 && db->aDb[0].pBt ){
    db->aDb[0].pBt->isDetached = isDetached!=0;
  }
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
  if( !db || db->nDb<=0 || !db->aDb[0].pBt
   || !zBranch || !pzPrepared ){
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
  if( db && db->nDb>0 && db->aDb[0].pBt ){
    Btree *p = db->aDb[0].pBt;
    return p->zAuthorName ? p->zAuthorName : "doltlite";
  }
  return "doltlite";
}

int doltliteSetAuthorName(sqlite3 *db, const char *zName){
  Btree *p;
  if( !db || db->nDb<=0 || !db->aDb[0].pBt ){
    return SQLITE_MISUSE;
  }
  p = db->aDb[0].pBt;
  if( (p->zAuthorName==0 && zName==0)
   || (p->zAuthorName && zName && strcmp(p->zAuthorName, zName)==0) ){
    return SQLITE_OK;
  }
  return replaceSessionString(&p->zAuthorName, zName);
}

const char *doltliteGetAuthorEmail(sqlite3 *db){
  if( db && db->nDb>0 && db->aDb[0].pBt ){
    Btree *p = db->aDb[0].pBt;
    return p->zAuthorEmail ? p->zAuthorEmail : "";
  }
  return "";
}

int doltliteSetAuthorEmail(sqlite3 *db, const char *zEmail){
  Btree *p;
  if( !db || db->nDb<=0 || !db->aDb[0].pBt ){
    return SQLITE_MISUSE;
  }
  p = db->aDb[0].pBt;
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
  if( db && db->nDb>0 && db->aDb[0].pBt ){
    doltliteBtreeGetHead(db->aDb[0].pBt, pHead);
  }else{
    memset(pHead, 0, sizeof(ProllyHash));
  }
}

void doltliteSetSessionHead(sqlite3 *db, const ProllyHash *pHead){
  if( db && db->nDb>0 && db->aDb[0].pBt ){
    memcpy(&db->aDb[0].pBt->headCommit, pHead, sizeof(ProllyHash));
  }
}

void doltliteInvalidateSessionWorkingState(sqlite3 *db){
  if( db && db->nDb>0 ){
    Btree *p = db->aDb[0].pBt;
    if( p && sqlite3BtreeIsDoltliteFormat(p) && p->pBt && !p->isDetached ){
      p->iLoadedWorkingStateVersion = p->pBt->iWorkingStateVersion - 1;
      /* A refresh may have advanced committedCatalogHash to the peer's catalog
      ** while the live one stayed stale; the reload must not skip it as equal. */
      p->bForceCatalogReload = 1;
    }
  }
}

void doltliteInvalidateStoreWorkingState(sqlite3 *db, ChunkStore *cs){
  int i;
  if( !db || !cs ) return;
  for(i=0; i<db->nDb; i++){
    Btree *p = db->aDb[i].pBt;
    if( !p || !sqlite3BtreeIsDoltliteFormat(p) || !p->pBt ) continue;
    if( p->pBt->pStore!=cs || p->isDetached ) continue;
    p->iLoadedWorkingStateVersion = p->pBt->iWorkingStateVersion - 1;
    /* A refresh may have advanced committedCatalogHash to the peer's catalog
    ** while the live one stayed stale; the reload must not skip it as equal. */
    p->bForceCatalogReload = 1;
  }
}

int doltliteReloadSessionWorkingState(sqlite3 *db){
  if( !db || db->nDb<1 || !db->aDb[0].pBt ) return SQLITE_OK;
  return btreeRefreshSharedWorkingState(db->aDb[0].pBt);
}

int doltliteRefreshAutocommitWorkingState(sqlite3 *db){
  Btree *p;
  int rc;
  if( !db || db->nDb<1 || !db->aDb[0].pBt ) return SQLITE_OK;
  p = db->aDb[0].pBt;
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

void doltliteGetSessionStaged(sqlite3 *db, ProllyHash *pStaged){
  if( db && db->nDb>0 && db->aDb[0].pBt ){
    memcpy(pStaged, &db->aDb[0].pBt->vc.stagedCatalog, sizeof(ProllyHash));
  }else{
    memset(pStaged, 0, sizeof(ProllyHash));
  }
}

/* VC mutations are writes; push lazy savepoints first so ROLLBACK TO restores. */
static int sessionStateSyncSavepoints(Btree *p){
  if( p->inTrans==TRANS_WRITE ) return syncBtreeSavepoints(p);
  return SQLITE_OK;
}

int doltliteSetSessionStaged(sqlite3 *db, const ProllyHash *pStaged){
  if( db && db->nDb>0 && db->aDb[0].pBt ){
    Btree *p = db->aDb[0].pBt;
    int rc = sessionStateSyncSavepoints(p);
    if( rc!=SQLITE_OK ) return rc;
    memcpy(&p->vc.stagedCatalog, pStaged, sizeof(ProllyHash));
  }
  return SQLITE_OK;
}

void doltliteGetSessionMergeState(sqlite3 *db, u8 *pIsMerging,
                                   ProllyHash *pMergeCommit,
                                   ProllyHash *pConflictsCatalog){
  if( db && db->nDb>0 && db->aDb[0].pBt ){
    Btree *p = db->aDb[0].pBt;
    if( pIsMerging ) *pIsMerging = p->vc.isMerging;
    if( pMergeCommit ) memcpy(pMergeCommit, &p->vc.mergeCommitHash, sizeof(ProllyHash));
    if( pConflictsCatalog ) memcpy(pConflictsCatalog, &p->vc.conflictsCatalogHash, sizeof(ProllyHash));
  }else{
    if( pIsMerging ) *pIsMerging = 0;
    if( pMergeCommit ) memset(pMergeCommit, 0, sizeof(ProllyHash));
    if( pConflictsCatalog ) memset(pConflictsCatalog, 0, sizeof(ProllyHash));
  }
}

int doltliteSetSessionMergeState(sqlite3 *db, u8 isMerging,
                                  const ProllyHash *pMergeCommit,
                                  const ProllyHash *pConflictsCatalog){
  if( db && db->nDb>0 && db->aDb[0].pBt ){
    Btree *p = db->aDb[0].pBt;
    int rc = sessionStateSyncSavepoints(p);
    if( rc!=SQLITE_OK ) return rc;
    p->vc.isMerging = isMerging;
    if( pMergeCommit ) memcpy(&p->vc.mergeCommitHash, pMergeCommit, sizeof(ProllyHash));
    else memset(&p->vc.mergeCommitHash, 0, sizeof(ProllyHash));
    if( pConflictsCatalog ) memcpy(&p->vc.conflictsCatalogHash, pConflictsCatalog, sizeof(ProllyHash));
    else memset(&p->vc.conflictsCatalogHash, 0, sizeof(ProllyHash));
  }
  return SQLITE_OK;
}

int doltliteClearSessionMergeState(sqlite3 *db){
  return doltliteSetSessionMergeState(db, 0, 0, 0);
}

int doltliteSetSessionPendingReplayCommit(sqlite3 *db, u8 pending){
  if( db && db->nDb>0 && db->aDb[0].pBt ){
    Btree *p = db->aDb[0].pBt;
    int rc = sessionStateSyncSavepoints(p);
    if( rc!=SQLITE_OK ) return rc;
    if( !pending || !p->vc.pendingReplayCommit ){
      p->vc.replayKind = 0;
      memset(&p->vc.replaySnapshot, 0, sizeof(ProllyHash));
      memset(&p->vc.replayStaged, 0, sizeof(ProllyHash));
      memset(&p->vc.replayViolations, 0, sizeof(ProllyHash));
      memset(&p->vc.replayWorkingSetBasis, 0, sizeof(ProllyHash));
    }
    if( !pending ) memset(&p->vc.replaySeries, 0, sizeof(p->vc.replaySeries));
    p->vc.pendingReplayCommit = pending ? 1 : 0;
  }
  return SQLITE_OK;
}

int doltliteSessionHasPendingReplayCommit(sqlite3 *db){
  if( !db || db->nDb<=0 || !db->aDb[0].pBt ) return 0;
  return db->aDb[0].pBt->vc.pendingReplayCommit!=0;
}

void doltliteGetSessionReplayState(
  sqlite3 *db, u8 *pKind, ProllyHash *pSnapshot,
  ProllyHash *pStaged, ProllyHash *pViolations, ProllyHash *pWorkingSetBasis
){
  Btree *p = db && db->nDb>0 ? db->aDb[0].pBt : 0;
  if( pKind ) *pKind = p && p->vc.pendingReplayCommit ? p->vc.replayKind : 0;
  if( pSnapshot ){
    memset(pSnapshot, 0, sizeof(*pSnapshot));
    if( p && p->vc.pendingReplayCommit ) *pSnapshot = p->vc.replaySnapshot;
  }
  if( pStaged ){
    memset(pStaged, 0, sizeof(*pStaged));
    if( p && p->vc.pendingReplayCommit ) *pStaged = p->vc.replayStaged;
  }
  if( pViolations ){
    memset(pViolations, 0, sizeof(*pViolations));
    if( p && p->vc.pendingReplayCommit ) *pViolations = p->vc.replayViolations;
  }
  if( pWorkingSetBasis ){
    memset(pWorkingSetBasis, 0, sizeof(*pWorkingSetBasis));
    if( p && p->vc.pendingReplayCommit ){
      *pWorkingSetBasis = p->vc.replayWorkingSetBasis;
    }
  }
}

int doltliteSetSessionReplayState(
  sqlite3 *db, u8 kind, const ProllyHash *pSnapshot,
  const ProllyHash *pStaged, const ProllyHash *pViolations,
  const ProllyHash *pWorkingSetBasis
){
  Btree *p = db && db->nDb>0 ? db->aDb[0].pBt : 0;
  int rc;
  if( !p ) return SQLITE_ERROR;
  rc = sessionStateSyncSavepoints(p);
  if( rc!=SQLITE_OK ) return rc;
  p->vc.pendingReplayCommit = kind!=0;
  p->vc.replayKind = kind;
  memset(&p->vc.replaySnapshot, 0, sizeof(ProllyHash));
  memset(&p->vc.replayStaged, 0, sizeof(ProllyHash));
  memset(&p->vc.replayViolations, 0, sizeof(ProllyHash));
  memset(&p->vc.replayWorkingSetBasis, 0, sizeof(ProllyHash));
  if( kind ){
    if( pSnapshot ) p->vc.replaySnapshot = *pSnapshot;
    if( pStaged ) p->vc.replayStaged = *pStaged;
    if( pViolations ) p->vc.replayViolations = *pViolations;
    if( pWorkingSetBasis ) p->vc.replayWorkingSetBasis = *pWorkingSetBasis;
  }
  return SQLITE_OK;
}

void doltliteGetSessionReplaySeries(sqlite3 *db, DoltliteReplaySeries *pSeries){
  Btree *p = db && db->nDb>0 ? db->aDb[0].pBt : 0;
  memset(pSeries, 0, sizeof(*pSeries));
  if( p ) *pSeries = p->vc.replaySeries;
}

int doltliteSetSessionReplaySeries(sqlite3 *db, const DoltliteReplaySeries *pSeries){
  Btree *p = db && db->nDb>0 ? db->aDb[0].pBt : 0;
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
  Btree *p;
  char *zNew = 0;
  if( !db || db->nDb<=0 || db->aDb[0].pBt==0 ) return SQLITE_OK;
  p = db->aDb[0].pBt;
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
  Btree *p;
  if( !db || db->nDb<=0 || db->aDb[0].pBt==0 || !pMergeCommit ) return 0;
  p = db->aDb[0].pBt;
  if( !p->zMergeSourceSpec ) return 0;
  if( prollyHashCompare(&p->mergeSourceSpecCommit, pMergeCommit)!=0 ) return 0;
  return p->zMergeSourceSpec;
}

void doltliteGetSessionRebaseState(sqlite3 *db, u8 *pIsRebasing,
                                    ProllyHash *pPreRebaseCat,
                                    ProllyHash *pRebaseOnto,
                                    const char **pzOrigBranch,
                                    const char **pzReturnBranch){
  if( db && db->nDb>0 && db->aDb[0].pBt ){
    Btree *p = db->aDb[0].pBt;
    /* Callers want a boolean; META_MIRROR is persist-mode only. */
    if( pIsRebasing ) *pIsRebasing = p->isRebasing & WS_REBASE_FLAG_ACTIVE;
    if( pPreRebaseCat ) memcpy(pPreRebaseCat, &p->preRebaseWorkingCat, sizeof(ProllyHash));
    if( pRebaseOnto ) memcpy(pRebaseOnto, &p->rebaseOntoCommit, sizeof(ProllyHash));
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
  if( db && db->nDb>0 && db->aDb[0].pBt ) return db->aDb[0].pBt->isRebasing;
  return 0;
}

/* True on dolt_rebase_<orig>, where dolt_rebase is the plan rather than a
** user table of the same name. */
int doltliteSessionOnRebasePlan(sqlite3 *db){
  u8 rebasing = 0;
  const char *zOrig = 0;
  const char *zBranch;
  char *zWorking;
  int onPlan = 0;

  doltliteGetSessionRebaseState(db, &rebasing, 0, 0, &zOrig, 0);
  if( !rebasing || !zOrig || !zOrig[0] ) return 0;
  zBranch = doltliteGetSessionBranch(db);
  if( !zBranch || !zBranch[0] ) return 0;
  zWorking = sqlite3_mprintf("dolt_rebase_%s", zOrig);
  if( !zWorking ) return 0;
  onPlan = sqlite3_stricmp(zBranch, zWorking)==0;
  sqlite3_free(zWorking);
  return onPlan;
}

int doltliteSetSessionRebaseState(sqlite3 *db, u8 isRebasing,
                                   const ProllyHash *pPreRebaseCat,
                                   const ProllyHash *pRebaseOnto,
                                   const char *zOrigBranch,
                                   const char *zReturnBranch){
  if( db && db->nDb>0 && db->aDb[0].pBt ){
    Btree *p = db->aDb[0].pBt;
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
    if( pPreRebaseCat ) memcpy(&p->preRebaseWorkingCat, pPreRebaseCat, sizeof(ProllyHash));
    else memset(&p->preRebaseWorkingCat, 0, sizeof(ProllyHash));
    if( pRebaseOnto ) memcpy(&p->rebaseOntoCommit, pRebaseOnto, sizeof(ProllyHash));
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
  if( db && db->nDb>0 && db->aDb[0].pBt && pCommit ){
    memcpy(pCommit, &db->aDb[0].pBt->rebaseEditCommit, sizeof(ProllyHash));
  }else if( pCommit ){
    memset(pCommit, 0, sizeof(ProllyHash));
  }
}

void doltliteSetSessionRebaseEditCommit(sqlite3 *db, const ProllyHash *pCommit){
  if( db && db->nDb>0 && db->aDb[0].pBt ){
    if( pCommit ){
      memcpy(&db->aDb[0].pBt->rebaseEditCommit, pCommit, sizeof(ProllyHash));
    }else{
      memset(&db->aDb[0].pBt->rebaseEditCommit, 0, sizeof(ProllyHash));
    }
  }
}

int doltliteBranchWorkingSetRebaseFlags(
  sqlite3 *db,
  const char *zBranch,
  u8 *pFlags
){
  ChunkStore *cs = doltliteGetChunkStore(db);
  int rc;

  if( pFlags ) *pFlags = 0;
  if( !cs || !zBranch || !zBranch[0] ) return SQLITE_OK;
  rc = btreeLoadWorkingSetBlob(cs, zBranch, 0, 0, 0, 0, 0, 0,
                               pFlags, 0, 0, 0, 0, 0);
  if( rc==SQLITE_EMPTY ){
    if( pFlags ) *pFlags = 0;
    return SQLITE_OK;
  }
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
  int rc;

  *pFlags = 0;
  *pzOrig = 0;
  if( pzReturn ) *pzReturn = 0;
  if( !cs || !zBranch || !zBranch[0] ) return SQLITE_OK;
  rc = btreeLoadWorkingSetBlob(cs, zBranch, 0, 0, 0, 0, 0, 0,
                               pFlags, 0, 0, pzOrig, pzReturn, 0);
  if( rc==SQLITE_EMPTY ){
    *pFlags = 0;
    return SQLITE_OK;
  }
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

int doltliteSessionHasUnresolvedConflicts(sqlite3 *db){
  Btree *p;
  if( !db || db->nDb<=0 || !db->aDb[0].pBt ) return 0;
  p = db->aDb[0].pBt;
  return !prollyHashIsEmpty(&p->vc.conflictsCatalogHash);
}

int doltliteGetSessionConflictsCatalog(sqlite3 *db, ProllyHash *pHash){
  Btree *p;
  ChunkStore *pStore;
  const char *zBr;
  u8 isMerging = 0;
  int rc;
  if( pHash ) memset(pHash, 0, sizeof(*pHash));
  if( !db || db->nDb<=0 || !db->aDb[0].pBt || !pHash ){
    return SQLITE_ERROR;
  }
  p = db->aDb[0].pBt;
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
  rc = btreeLoadWorkingSetBlob(p->pBt->pStore, zBr,
                               0, 0, 0, &isMerging,
                               0, pHash, 0, 0, 0, 0, 0, 0);
  if( rc==SQLITE_EMPTY ) rc = SQLITE_OK;
  if( rc!=SQLITE_OK || !isMerging ){
    memset(pHash, 0, sizeof(*pHash));
  }
  return rc;
}

void *doltliteVirtualBaseMerge(sqlite3 *db){
  if( db && db->nDb>0 && db->aDb[0].pBt ){
    return db->aDb[0].pBt->pVirtualBaseMerge;
  }
  return 0;
}

void *doltliteSetVirtualBaseMerge(sqlite3 *db, void *pMerge){
  void *pPrev = 0;
  if( db && db->nDb>0 && db->aDb[0].pBt ){
    pPrev = db->aDb[0].pBt->pVirtualBaseMerge;
    db->aDb[0].pBt->pVirtualBaseMerge = pMerge;
  }
  return pPrev;
}

int doltliteSetSessionConflictsCatalog(sqlite3 *db, const ProllyHash *pHash){
  if( db && db->nDb>0 && db->aDb[0].pBt ){
    Btree *p = db->aDb[0].pBt;
    int rc = sessionStateSyncSavepoints(p);
    if( rc!=SQLITE_OK ) return rc;
    memcpy(&p->vc.conflictsCatalogHash, pHash, sizeof(ProllyHash));
  }
  return SQLITE_OK;
}

int doltliteSetSessionConflictsTheirCatalog(sqlite3 *db, const ProllyHash *pHash){
  if( db && db->nDb>0 && db->aDb[0].pBt ){
    Btree *p = db->aDb[0].pBt;
    int rc = sessionStateSyncSavepoints(p);
    if( rc!=SQLITE_OK ) return rc;
    memcpy(&p->vc.conflictsTheirCatalog, pHash, sizeof(ProllyHash));
  }
  return SQLITE_OK;
}

int doltliteSetSessionConflictsBaseCatalog(sqlite3 *db, const ProllyHash *pHash){
  if( db && db->nDb>0 && db->aDb[0].pBt ){
    Btree *p = db->aDb[0].pBt;
    int rc = sessionStateSyncSavepoints(p);
    if( rc!=SQLITE_OK ) return rc;
    p->vc.conflictsBaseCatalog = *pHash;
  }
  return SQLITE_OK;
}

void doltliteGetSessionConflictsBaseCatalog(sqlite3 *db, ProllyHash *pHash){
  memset(pHash, 0, sizeof(*pHash));
  if( db && db->nDb>0 && db->aDb[0].pBt ){
    *pHash = db->aDb[0].pBt->vc.conflictsBaseCatalog;
  }
}

int doltliteSetSessionConflictsSourceCommit(sqlite3 *db, const ProllyHash *pHash){
  if( db && db->nDb>0 && db->aDb[0].pBt ){
    Btree *p = db->aDb[0].pBt;
    int rc = sessionStateSyncSavepoints(p);
    if( rc!=SQLITE_OK ) return rc;
    memcpy(&p->vc.conflictsSourceCommit, pHash, sizeof(ProllyHash));
  }
  return SQLITE_OK;
}

void doltliteGetSessionConflictsSourceCommit(sqlite3 *db, ProllyHash *pHash){
  memset(pHash, 0, sizeof(*pHash));
  if( db && db->nDb>0 && db->aDb[0].pBt ){
    memcpy(pHash, &db->aDb[0].pBt->vc.conflictsSourceCommit, sizeof(*pHash));
  }
}

void doltliteGetSessionConflictsTheirCatalog(sqlite3 *db, ProllyHash *pHash){
  memset(pHash, 0, sizeof(*pHash));
  if( db && db->nDb>0 && db->aDb[0].pBt ){
    memcpy(pHash, &db->aDb[0].pBt->vc.conflictsTheirCatalog, sizeof(*pHash));
  }
}

void doltliteGetSessionConstraintViolationsCatalog(sqlite3 *db, ProllyHash *pHash){
  if( pHash ) memset(pHash, 0, sizeof(*pHash));
  if( db && db->nDb>0 && db->aDb[0].pBt && pHash ){
    memcpy(pHash, &db->aDb[0].pBt->vc.constraintViolationsHash, sizeof(ProllyHash));
  }
}

int doltliteGetSessionTableRoot(
  sqlite3 *db, Pgno iTable, ProllyHash *pRoot, u8 *pFlags
){
  Btree *pBtree;
  struct TableEntry *pTE;
  if( pRoot ) memset(pRoot, 0, sizeof(*pRoot));
  if( pFlags ) *pFlags = 0;
  if( !db || db->nDb<=0 || !db->aDb[0].pBt ) return SQLITE_ERROR;
  pBtree = db->aDb[0].pBt;
  pTE = catFind(&pBtree->cat, iTable);
  if( !pTE ) return SQLITE_NOTFOUND;
  if( pRoot ) memcpy(pRoot, &pTE->root, sizeof(ProllyHash));
  if( pFlags ) *pFlags = pTE->flags;
  return SQLITE_OK;
}

int doltliteSetSessionConstraintViolationsCatalog(sqlite3 *db, const ProllyHash *pHash){
  static const ProllyHash emptyHash = {{0}};
  if( db && db->nDb>0 && db->aDb[0].pBt ){
    Btree *p = db->aDb[0].pBt;
    int rc = sessionStateSyncSavepoints(p);
    if( rc!=SQLITE_OK ) return rc;
    memcpy(&p->vc.constraintViolationsHash,
           pHash ? pHash : &emptyHash, sizeof(ProllyHash));
  }
  return SQLITE_OK;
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
  if( !db || db->nDb<=0 || !db->aDb[0].pBt ) return 0;
  return !prollyHashIsEmpty(&db->aDb[0].pBt->vc.constraintViolationsHash);
}

void *doltliteGetCvBatch(sqlite3 *db){
  if( !db || db->nDb<=0 || !db->aDb[0].pBt ) return 0;
  return db->aDb[0].pBt->pCvBatch;
}

void doltliteSetCvBatch(sqlite3 *db, void *pBatch){
  if( db && db->nDb>0 && db->aDb[0].pBt ){
    db->aDb[0].pBt->pCvBatch = pBatch;
  }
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

  rc = btreeStoreWorkingSetBlob(cs, zBranch, &workingCatHash,
                                &pBtree->headCommit, &pBtree->vc.stagedCatalog,
                                pBtree->vc.isMerging, &pBtree->vc.mergeCommitHash,
                                &pBtree->vc.conflictsCatalogHash,
                                pBtree->isRebasing,
                                &pBtree->preRebaseWorkingCat,
                                &pBtree->rebaseOntoCommit,
                                pBtree->zRebaseOrigBranch,
                                pBtree->zRebaseReturnBranch,
                                &pBtree->vc.constraintViolationsHash);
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

/* The session's branch name does not outlive the checkout that leaves it,
** and the checkout itself writes. */
int doltliteNoteTxnLeaving(sqlite3 *db){
  Btree *p = db && db->nDb>0 ? db->aDb[0].pBt : 0;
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
  Btree *p = db && db->nDb>0 ? db->aDb[0].pBt : 0;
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
  Btree *p = db && db->nDb>0 ? db->aDb[0].pBt : 0;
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
      rc = chunkStorePut(p->pBt->pStore, data, nData, &live);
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
  Btree *p = db && db->nDb>0 ? db->aDb[0].pBt : 0;
  if( !p || !p->bTxnCheckout || !p->zTxnLeftDirty ) return 0;
  return txnLeftOtherDirty(p)>0;
}

int doltliteTxnCheckoutOwnsGraphLock(sqlite3 *db){
  Btree *p = db && db->nDb>0 ? db->aDb[0].pBt : 0;
  return p && p->bTxnCheckout && p->inTrans==TRANS_WRITE
      && p->pBt->bOwnsGraphLock;
}

void doltliteAdoptRollbackBaseline(
  sqlite3 *db,
  const ProllyHash *pCatalogHash
){
  Btree *pBtree;
  if( !db || db->nDb<=0 || !pCatalogHash ) return;
  pBtree = db->aDb[0].pBt;
  if( !pBtree ) return;
  btreeStoreCommittedFromCurrent(pBtree, pCatalogHash);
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
  ChunkStore *cs = doltliteGetChunkStore(db);
  u8 isRebasing = 0;
  int rc;

  if( pActive ) *pActive = 0;
  if( !cs || !zBranch || !zBranch[0] ) return SQLITE_OK;
  rc = btreeLoadWorkingSetBlob(cs, zBranch, 0, 0, 0, 0, 0, 0,
                               &isRebasing, 0, 0, 0, 0, 0);
  if( rc==SQLITE_EMPTY ) return SQLITE_OK;
  if( rc!=SQLITE_OK ) return rc;
  if( pActive ) *pActive = isRebasing!=0;
  return SQLITE_OK;
}

int doltliteLoadWorkingSet(sqlite3 *db, const char *zBranch){
  ChunkStore *cs = doltliteGetChunkStore(db);
  Btree *pBtree;
  ProllyHash stagedCatalog;
  ProllyHash mergeCommitHash;
  ProllyHash conflictsCatalogHash;
  ProllyHash preRebaseWorkingCat;
  ProllyHash rebaseOntoCommit;
  ProllyHash constraintViolationsHash;
  char *zNewRebaseOrigBranch = 0;
  char *zNewRebaseReturnBranch = 0;
  u8 isMerging = 0;
  u8 isRebasing = 0;
  int rc;

  if( !db || db->nDb<=0 || !db->aDb[0].pBt ) return SQLITE_ERROR;
  pBtree = db->aDb[0].pBt;
  if( !cs ) return SQLITE_ERROR;

  rc = btreeLoadWorkingSetBlob(cs, zBranch, 0, 0,
                               &stagedCatalog,
                               &isMerging, &mergeCommitHash,
                               &conflictsCatalogHash,
                               &isRebasing,
                               &preRebaseWorkingCat,
                               &rebaseOntoCommit,
                               &zNewRebaseOrigBranch,
                               &zNewRebaseReturnBranch,
                               &constraintViolationsHash);
  if( rc == SQLITE_EMPTY ){
    memset(&pBtree->vc.stagedCatalog, 0, sizeof(ProllyHash));
    pBtree->vc.isMerging = 0;
    btreeClearReplayState(pBtree);
    memset(&pBtree->vc.mergeCommitHash, 0, sizeof(ProllyHash));
    memset(&pBtree->vc.conflictsCatalogHash, 0, sizeof(ProllyHash));
    pBtree->isRebasing = 0;
    memset(&pBtree->rebaseEditCommit, 0, sizeof(pBtree->rebaseEditCommit));
    memset(&pBtree->preRebaseWorkingCat, 0, sizeof(ProllyHash));
    memset(&pBtree->rebaseOntoCommit, 0, sizeof(ProllyHash));
    sqlite3_free(pBtree->zRebaseOrigBranch);
    pBtree->zRebaseOrigBranch = 0;
    sqlite3_free(pBtree->zRebaseReturnBranch);
    pBtree->zRebaseReturnBranch = 0;
    memset(&pBtree->vc.constraintViolationsHash, 0, sizeof(ProllyHash));
    return SQLITE_OK;
  }
  if( rc==SQLITE_OK ){
    pBtree->vc.stagedCatalog = stagedCatalog;
    pBtree->vc.isMerging = isMerging;
    pBtree->vc.mergeCommitHash = mergeCommitHash;
    pBtree->vc.conflictsCatalogHash = conflictsCatalogHash;
    pBtree->isRebasing = isRebasing;
    pBtree->preRebaseWorkingCat = preRebaseWorkingCat;
    pBtree->rebaseOntoCommit = rebaseOntoCommit;
    pBtree->vc.constraintViolationsHash = constraintViolationsHash;
    btreeClearReplayState(pBtree);
    sqlite3_free(pBtree->zRebaseOrigBranch);
    pBtree->zRebaseOrigBranch = zNewRebaseOrigBranch;
    sqlite3_free(pBtree->zRebaseReturnBranch);
    pBtree->zRebaseReturnBranch = zNewRebaseReturnBranch;
    if( (isRebasing & WS_REBASE_FLAG_EDIT)==0 ){
      memset(&pBtree->rebaseEditCommit, 0, sizeof(pBtree->rebaseEditCommit));
    }
  }else{
    sqlite3_free(zNewRebaseOrigBranch);
    sqlite3_free(zNewRebaseReturnBranch);
  }
  return rc;
}


#endif /* DOLTLITE_PROLLY */
