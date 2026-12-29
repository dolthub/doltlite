#ifdef DOLTLITE_PROLLY

#include "doltlite_rebase_int.h"
#include "doltlite_cmd.h"
#include "doltlite_merge_api.h"
#include "doltlite_test_hooks.h"

#include <string.h>

typedef struct RebaseFinalizeRefsCtx RebaseFinalizeRefsCtx;
struct RebaseFinalizeRefsCtx {
  const char *zOrigBranch;
  const char *zReturnBranch;
  const char *zWorkingBranch;
  const ProllyHash *pExpectedOrigHead;
  const ProllyHash *pExpectedOrigCat;
  const ProllyHash *pCurHead;
  const ProllyHash *pCurCat;
};

typedef struct RebaseCreateRefsCtx RebaseCreateRefsCtx;
struct RebaseCreateRefsCtx {
  const char *zWorkingBranch;
  const ProllyHash *pHead;
  const ProllyHash *pCatalog;
  const char *zOrigBranch;
  const char *zReturnBranch;
  const ProllyHash *pOrigHead;
  const ProllyHash *pOrigCatalog;
  u8 flags;
};

int rebaseRestoreReturnBranchWorkingState(
  sqlite3 *db,
  const char *zBranch
){
  ChunkStore *cs = doltliteGetChunkStore(db);
  DoltliteCommit c;
  ProllyHash headHash;
  u8 flags = 0;
  int rc;

  if( !cs || !zBranch || !zBranch[0] ) return SQLITE_OK;
  rc = doltliteBranchWorkingSetRebaseFlags(db, zBranch, &flags);
  if( rc!=SQLITE_OK ) return rc;
  if( flags & WS_REBASE_FLAG_META_MIRROR ){
    return doltliteClearBranchRebaseMetadata(db, zBranch);
  }
  if( (flags & WS_REBASE_FLAG_ACTIVE)==0 ) return SQLITE_OK;
  rc = chunkStoreFindBranch(cs, zBranch, &headHash);
  if( rc!=SQLITE_OK ) return rc;
  memset(&c, 0, sizeof(c));
  rc = doltliteLoadCommit(db, &headHash, &c);
  if( rc==SQLITE_OK ){
    rc = doltliteWriteBranchCleanWorkingState(db, zBranch, &c.catalogHash, &headHash);
  }
  doltliteCommitClear(&c);
  return rc;
}

static int rebaseCreateWorkingBranchRefs(
  sqlite3 *db,
  ChunkStore *cs,
  void *pArg
){
  RebaseCreateRefsCtx *p = (RebaseCreateRefsCtx*)pArg;
  ProllyHash probe;
  int rc;
  rc = chunkStoreFindBranch(cs, p->zWorkingBranch, &probe);
  if( rc==SQLITE_OK ) return SQLITE_CONSTRAINT;
  if( rc!=SQLITE_NOTFOUND ) return rc;
  rc = chunkStoreAddBranch(cs, p->zWorkingBranch, p->pHead);
  if( rc!=SQLITE_OK ) return rc;
  rc = doltliteWriteBranchCleanWorkingState(
      db, p->zWorkingBranch, p->pCatalog, p->pHead);
  if( rc!=SQLITE_OK ) return rc;
  rc = doltliteWriteBranchRebaseMetadata(
      db, p->zWorkingBranch, p->flags,
      p->pOrigCatalog, p->pOrigHead, p->zOrigBranch, p->zReturnBranch);
  if( rc!=SQLITE_OK ) return rc;
  if( (p->flags & WS_REBASE_FLAG_META_MIRROR)==0
   || sqlite3_stricmp(p->zReturnBranch, p->zWorkingBranch)==0 ){
    return SQLITE_OK;
  }
  return doltliteWriteBranchRebaseMetadata(
      db, p->zReturnBranch,
      (u8)(WS_REBASE_FLAG_ACTIVE | WS_REBASE_FLAG_META_MIRROR),
      p->pOrigCatalog, p->pOrigHead, p->zOrigBranch, p->zReturnBranch);
}

static char *rebaseWorkingBranchExistsMsg(sqlite3 *db, const char *zWorking){
  char *zOrig = 0;
  u8 flags = 0;
  int abortable = 0;
  if( doltliteBranchWorkingSetRebaseOrig(db, zWorking, &flags, &zOrig, 0)
        ==SQLITE_OK ){
    abortable = flags!=0
        || (zOrig && strncmp(zWorking, "dolt_rebase_", 12)==0
            && sqlite3_stricmp(zWorking+12, zOrig)==0);
  }
  sqlite3_free(zOrig);
  if( abortable ){
    return sqlite3_mprintf("rebase working branch already exists: %s; a rebase "
        "is in progress there, run dolt_rebase('--abort') to discard it",
        zWorking);
  }
  return sqlite3_mprintf("rebase working branch already exists: %s", zWorking);
}

int rebaseAbortLinearRefs(
  sqlite3 *db,
  ChunkStore *cs,
  void *pArg
){
  RebaseAbortRefsCtx *p = (RebaseAbortRefsCtx*)pArg;
  int rc;
  rc = doltliteClearBranchRebaseMetadata(db, p->zOrigBranch);
  if( rc!=SQLITE_OK ) return rc;
  if( p->zReturnBranch && p->zReturnBranch[0]
   && sqlite3_stricmp(p->zReturnBranch, p->zOrigBranch)!=0 ){
    rc = rebaseRestoreReturnBranchWorkingState(db, p->zReturnBranch);
    if( rc!=SQLITE_OK ) return rc;
  }
  rc = chunkStoreDeleteBranch(cs, p->zWorkingBranch);
  return rc==SQLITE_NOTFOUND ? SQLITE_OK : rc;
}

static int rebaseFinalizeContinueRefs(sqlite3 *db, ChunkStore *cs, void *pArg){
  RebaseFinalizeRefsCtx *p = (RebaseFinalizeRefsCtx*)pArg;
  ProllyHash origHead;
  int rc;
  rc = chunkStoreFindBranch(cs, p->zOrigBranch, &origHead);
  if( rc!=SQLITE_OK ) return rc;
  if( prollyHashCompare(&origHead, p->pExpectedOrigHead)!=0 ){
    return SQLITE_BUSY;
  }
  rc = doltliteConfirmBranchWorkingCatalog(
      db, p->zOrigBranch, p->pExpectedOrigCat, p->pExpectedOrigHead);
  if( rc!=SQLITE_OK ) return rc;
  rc = chunkStoreUpdateBranch(cs, p->zOrigBranch, p->pCurHead);
  if( rc!=SQLITE_OK ) return rc;
  rc = doltliteWriteBranchCleanWorkingState(
      db, p->zOrigBranch, p->pCurCat, p->pCurHead);
  if( rc!=SQLITE_OK ) return rc;
  return SQLITE_OK;
}

static int rebaseFinalizeLinearRefs(sqlite3 *db, ChunkStore *cs, void *pArg){
  RebaseFinalizeRefsCtx *p = (RebaseFinalizeRefsCtx*)pArg;
  int rc;
  rc = rebaseFinalizeContinueRefs(db, cs, pArg);
  if( rc!=SQLITE_OK ) return rc;
  if( p->zReturnBranch && p->zReturnBranch[0]
   && sqlite3_stricmp(p->zReturnBranch, p->zOrigBranch)!=0 ){
    rc = rebaseRestoreReturnBranchWorkingState(db, p->zReturnBranch);
    if( rc!=SQLITE_OK ) return rc;
  }
  rc = chunkStoreDeleteBranch(cs, p->zWorkingBranch);
  return rc==SQLITE_NOTFOUND ? SQLITE_OK : rc;
}

int rebaseMutateFinalizeRefs(
  sqlite3 *db,
  const char *zOrigBranch,
  const char *zReturnBranch,
  const char *zWorkingBranch,
  const ProllyHash *pExpectedOrigHead,
  const ProllyHash *pExpectedOrigCat,
  const ProllyHash *pCurHead,
  const ProllyHash *pCurCat,
  int bLinear
){
  RebaseFinalizeRefsCtx refsCtx;
  DoltliteBranchExpectation expected[2];

  memset(&refsCtx, 0, sizeof(refsCtx));
  refsCtx.zOrigBranch = zOrigBranch;
  refsCtx.zReturnBranch = zReturnBranch;
  refsCtx.zWorkingBranch = zWorkingBranch;
  refsCtx.pExpectedOrigHead = pExpectedOrigHead;
  refsCtx.pExpectedOrigCat = pExpectedOrigCat;
  refsCtx.pCurHead = pCurHead;
  refsCtx.pCurCat = pCurCat;

  expected[0].zBranch = zOrigBranch;
  expected[0].pTip = pExpectedOrigHead;
  expected[1].zBranch = zWorkingBranch;
  expected[1].pTip = pCurHead;
  doltliteTestCrashFinalize("rebase");
  return doltliteMutateRefsExpected(
      db, expected, 2,
      bLinear ? rebaseFinalizeLinearRefs : rebaseFinalizeContinueRefs,
      &refsCtx);
}

int rebaseDeleteWorkingBranchRefs(sqlite3 *db, ChunkStore *cs, void *pArg){
  const char *zWorkingBranch = (const char*)pArg;
  int rc;
  UNUSED_PARAMETER(db);
  rc = chunkStoreDeleteBranch(cs, zWorkingBranch);
  return rc==SQLITE_NOTFOUND ? SQLITE_OK : rc;
}

int rebaseResetWorkingBranchRefs(sqlite3 *db, ChunkStore *cs, void *pArg){
  RebaseResetWorkingCtx *p = (RebaseResetWorkingCtx*)pArg;
  int rc;
  rc = chunkStoreUpdateBranch(cs, p->zWorkingBranch, p->pHead);
  if( rc!=SQLITE_OK ) return rc;
  return doltliteWriteBranchCleanWorkingState(
      db, p->zWorkingBranch, p->pCatalog, p->pHead);
}

int rebaseRejectAttachedBranch(
  sqlite3_context *context,
  sqlite3 *db,
  const char *zBranch
){
  if( zBranch && zBranch[0] && doltliteStoreSiblingBranch(db, zBranch, 1) ){
    char *zErr = sqlite3_mprintf(
        "branch '%s' is attached in this connection", zBranch);
    sqlite3_result_error(context, zErr ? zErr : "branch is attached", -1);
    sqlite3_free(zErr);
    return 1;
  }
  return 0;
}

int rebaseLoadBranchState(
  sqlite3 *db,
  const char *zBranch,
  int bRestore
){
  ChunkStore *cs = doltliteGetChunkStore(db);
  ProllyHash headHash;
  ProllyHash targetCat;
  ProllyHash emptyHash;
  DoltliteCommit headCommit;
  int rc;

  if( !cs || !zBranch || !zBranch[0] ) return SQLITE_ERROR;
  if( doltliteStoreSiblingBranch(db, zBranch, 1) ) return SQLITE_LOCKED;
  if( bRestore && sqlite3FaultSim(952) ) return SQLITE_IOERR;
  rc = chunkStoreFindBranch(cs, zBranch, &headHash);
  if( rc!=SQLITE_OK ) return rc;
  memset(&headCommit, 0, sizeof(headCommit));
  rc = doltliteLoadCommit(db, &headHash, &headCommit);
  if( rc!=SQLITE_OK ) return rc;
  if( bRestore ){
    rc = doltliteResolveBranchEffectiveCatalog(
        cs, zBranch, &headHash, &headCommit.catalogHash, &targetCat);
  }else{
    targetCat = headCommit.catalogHash;
  }
  if( rc==SQLITE_OK ) rc = doltliteSwitchCatalog(db, &targetCat);
  if( rc==SQLITE_OK ) rc = doltliteSetSessionBranch(db, zBranch);
  if( rc==SQLITE_OK ){
    doltliteSetSessionHead(db, &headHash);
    rc = doltliteSetSessionStaged(db, &headCommit.catalogHash);
  }
  if( rc==SQLITE_OK ) rc = doltliteClearSessionMergeState(db);
  memset(&emptyHash, 0, sizeof(emptyHash));
  if( rc==SQLITE_OK ){
    rc = doltliteSetSessionConstraintViolationsCatalog(db, &emptyHash);
  }
  if( rc==SQLITE_OK ) rc = doltliteLoadWorkingSet(db, zBranch);
  if( bRestore && rc==SQLITE_OK && !doltliteSessionHasUnresolvedConflicts(db)
   && prollyHashCompare(&targetCat, &headCommit.catalogHash)==0 ){
    doltliteAdoptRollbackBaseline(db, &headCommit.catalogHash);
  }
  doltliteCommitClear(&headCommit);
  return rc;
}

void rebaseStartSetupClear(RebaseStartSetup *p){
  sqlite3_free(p->aReplay);
  sqlite3_free(p->zOrig);
  sqlite3_free(p->zReturnBranch);
  sqlite3_free(p->zWorking);
  memset(p, 0, sizeof(*p));
}

static int rebaseLockAndVerifyOrigBranch(
  sqlite3 *db,
  ChunkStore *cs,
  RebaseStartSetup *pOut,
  int *pWorkingExists
){
  ProllyHash lockedHead;
  ProllyHash probe;
  int rc;

  memset(&lockedHead, 0, sizeof(lockedHead));
  rc = doltliteLockAndRefreshBusy(db, cs);
  if( rc!=SQLITE_OK ) return rc;
  pOut->graphLocked = 1;
  rc = chunkStoreForceRefresh(cs);
  if( rc!=SQLITE_OK ) return rc;
  rc = chunkStoreFindBranch(cs, pOut->zOrig, &lockedHead);
  if( rc!=SQLITE_OK ) return rc;
  if( prollyHashCompare(&lockedHead, &pOut->headHash)!=0 ){
    return SQLITE_BUSY;
  }
  rc = doltliteConfirmBranchWorkingCatalog(
      db, pOut->zOrig, &pOut->origCat, &pOut->headHash);
  if( rc!=SQLITE_OK ) return rc;
  rc = chunkStoreFindBranch(cs, pOut->zWorking, &probe);
  if( rc==SQLITE_OK ){
    *pWorkingExists = 1;
    return SQLITE_BUSY;
  }
  return rc==SQLITE_NOTFOUND ? SQLITE_OK : rc;
}

static void rebaseReportStartFailure(
  sqlite3 *db,
  sqlite3_context *context,
  ChunkStore *cs,
  int bInteractive,
  int workingExists,
  int rc,
  RebaseStartSetup *pOut
){
  if( bInteractive ){
    if( rc==SQLITE_CONSTRAINT ){
      doltliteVcResultErrorCode(context, db,
        "rebase working branch already exists", rc);
    }else{
      sqlite3_result_error_code(context, rc);
    }
    return;
  }
  {
    int restoreRc = rebaseLoadBranchState(db, pOut->zOrig, 1);
    char *zErr;
    if( pOut->graphLocked ){
      chunkStoreUnlock(cs);
      pOut->graphLocked = 0;
    }
    if( restoreRc!=SQLITE_OK ){
      zErr = sqlite3_mprintf(
          "rebase recovery failed; pre-rebase state may not have been fully restored");
      rc = restoreRc;
    }else if( workingExists ){
      zErr = rebaseWorkingBranchExistsMsg(db, pOut->zWorking);
    }else{
      zErr = sqlite3_mprintf("could not start rebase");
    }
    if( zErr ){
      doltliteVcResultErrorCode(context, db, zErr, rc);
      sqlite3_free(zErr);
    }else{
      sqlite3_result_error_code(context, rc);
    }
  }
}

int rebasePrepareStart(
  sqlite3 *db,
  sqlite3_context *context,
  const char *zUpstream,
  int bInteractive,
  u8 createFlags,
  RebaseStartSetup *pOut
){
  ChunkStore *cs = doltliteGetChunkStore(db);
  DoltliteCommit upstreamCommit;
  DoltliteCommit origCommit;
  RebaseCreateRefsCtx createCtx;
  DoltliteBranchExpectation expected;
  ProllyHash probe;
  int dirty = 0;
  int workingExists = 0;
  int rc;

  memset(pOut, 0, sizeof(*pOut));
  memset(&upstreamCommit, 0, sizeof(upstreamCommit));
  memset(&origCommit, 0, sizeof(origCommit));

  if( bInteractive ){
    rc = doltliteEnsureWriteTxnAndSavepoints(db);
    if( rc!=SQLITE_OK ){
      sqlite3_result_error_code(context, rc);
      return rc;
    }
  }

  rc = doltliteHasUncommittedChanges(db, &dirty);
  if( rc!=SQLITE_OK ){
    sqlite3_result_error_code(context, rc);
    return rc;
  }
  if( dirty ){
    sqlite3_result_error(context,
      "cannot start a rebase with uncommitted changes", -1);
    return SQLITE_ERROR;
  }

  pOut->zOrig = sqlite3_mprintf("%s", doltliteGetSessionBranch(db));
  pOut->zWorking = rebaseBuildWorkingBranchName(pOut->zOrig);
  if( bInteractive ){
    pOut->zReturnBranch = sqlite3_mprintf("%s", chunkStoreGetDefaultBranch(cs));
  }
  if( !pOut->zOrig || !pOut->zWorking || (bInteractive && !pOut->zReturnBranch) ){
    sqlite3_result_error_code(context, SQLITE_NOMEM);
    rc = SQLITE_NOMEM;
    goto fail_early;
  }
  if( strlen(pOut->zOrig)>=WS_REBASE_BRANCH_LEN ){
    sqlite3_result_error(context,
      bInteractive
        ? "cannot start interactive rebase: current branch name exceeds "
          "the 63-byte persisted-state limit"
        : "cannot start rebase: current branch name exceeds "
          "the 63-byte persisted-state limit", -1);
    rc = SQLITE_ERROR;
    goto fail_early;
  }
  if( rebaseRejectAttachedBranch(context, db, pOut->zWorking) ){
    rc = SQLITE_ERROR;
    goto fail_early;
  }

  rc = doltliteResolveRef(db, zUpstream, &pOut->upstreamHash);
  if( rc!=SQLITE_OK ){
    char *zErr = sqlite3_mprintf("branch not found: %s", zUpstream);
    doltliteLookupResultError(context, rc, zErr ? zErr : "branch not found");
    sqlite3_free(zErr);
    rc = doltliteLookupRcIsStoreError(rc) ? rc : SQLITE_ERROR;
    goto fail_early;
  }

  doltliteGetSessionHead(db, &pOut->headHash);
  if( prollyHashIsEmpty(&pOut->headHash) ){
    sqlite3_result_error(context, "no commits on current branch", -1);
    rc = SQLITE_ERROR;
    goto fail_early;
  }

  rc = doltliteRebaseCollectReplaySet(db, &pOut->headHash, &pOut->upstreamHash,
                                      &pOut->aReplay, &pOut->nReplay);
  if( rc!=SQLITE_OK ){
    sqlite3_result_error_code(context, rc);
    goto fail_early;
  }
  if( pOut->nReplay==0 ){
    sqlite3_result_error(context, "didn't identify any commits!", -1);
    rc = SQLITE_ERROR;
    goto fail_early;
  }

  if( bInteractive ){
    if( chunkStoreFindBranch(cs, pOut->zWorking, &probe)==SQLITE_OK ){
      char *zMsg = rebaseWorkingBranchExistsMsg(db, pOut->zWorking);
      if( zMsg ){
        sqlite3_result_error(context, zMsg, -1);
        sqlite3_free(zMsg);
      }else{
        sqlite3_result_error_nomem(context);
      }
      rc = SQLITE_ERROR;
      goto fail_early;
    }
    if( strlen(pOut->zReturnBranch)>=WS_REBASE_BRANCH_LEN ){
      sqlite3_result_error(context,
        "cannot start interactive rebase: default branch name exceeds "
        "the 63-byte persisted-state limit", -1);
      rc = SQLITE_ERROR;
      goto fail_early;
    }
    rc = doltliteFlushCatalogToHash(db, &pOut->origCat);
    if( rc!=SQLITE_OK ) goto fail_start;
  }else{
    rc = doltliteLoadCommit(db, &pOut->headHash, &origCommit);
    if( rc!=SQLITE_OK ) goto fail_start;
    pOut->origCat = origCommit.catalogHash;
    doltliteCommitClear(&origCommit);
    memset(&origCommit, 0, sizeof(origCommit));
  }

  rc = doltliteLoadCommit(db, &pOut->upstreamHash, &upstreamCommit);
  if( rc!=SQLITE_OK ) goto fail_start;

  if( !bInteractive ){
    rc = rebaseLockAndVerifyOrigBranch(db, cs, pOut, &workingExists);
    if( rc!=SQLITE_OK ) goto fail_start;
  }

  /* The branch is durable with its rebase metadata in one write, so a crash
  ** before the session state is persisted leaves a rebase --abort finds. */
  memset(&createCtx, 0, sizeof(createCtx));
  createCtx.zWorkingBranch = pOut->zWorking;
  createCtx.pHead = &pOut->upstreamHash;
  createCtx.pCatalog = &upstreamCommit.catalogHash;
  createCtx.zOrigBranch = pOut->zOrig;
  createCtx.zReturnBranch = bInteractive ? pOut->zReturnBranch : pOut->zOrig;
  createCtx.pOrigHead = &pOut->headHash;
  createCtx.pOrigCatalog = &pOut->origCat;
  createCtx.flags = createFlags;
  expected.zBranch = pOut->zWorking;
  expected.pTip = 0;
  rc = doltliteMutateRefsExpected(
      db, &expected, 1, rebaseCreateWorkingBranchRefs, &createCtx);
  doltliteCommitClear(&upstreamCommit);
  memset(&upstreamCommit, 0, sizeof(upstreamCommit));
  if( rc!=SQLITE_OK ) goto fail_start;
  return SQLITE_OK;

fail_start:
  doltliteCommitClear(&upstreamCommit);
  doltliteCommitClear(&origCommit);
  rebaseReportStartFailure(db, context, cs, bInteractive, workingExists, rc, pOut);
  rebaseStartSetupClear(pOut);
  return SQLITE_ERROR;

fail_early:
  rebaseStartSetupClear(pOut);
  return rc;
}

/* BeginTrans pins the pre-pause catalog as the rollback snapshot. Pin the
** plan instead, and put the conflict hash back only on the live session,
** so ROLLBACK keeps the rebase and still drops the conflicts. ROLLBACK
** then discards chunks still staged in this transaction and saves a
** working set that names the pinned catalog, so those chunks have to be
** on disk before the pin. */
static int rebaseAnchorPauseBaseline(sqlite3 *db){
  ProllyHash savedConflicts;
  ProllyHash savedViolations;
  ProllyHash empty;
  ProllyHash cleanCat;
  ChunkStore *cs;
  int rc;
  int rc2;

  if( db->autoCommit ) return SQLITE_OK;
  memset(&savedConflicts, 0, sizeof(savedConflicts));
  memset(&savedViolations, 0, sizeof(savedViolations));
  memset(&empty, 0, sizeof(empty));
  memset(&cleanCat, 0, sizeof(cleanCat));
  rc = doltliteGetSessionConflictsCatalog(db, &savedConflicts);
  if( rc!=SQLITE_OK ) return rc;
  doltliteGetSessionConstraintViolationsCatalog(db, &savedViolations);
  rc = doltliteSetSessionConflictsCatalog(db, &empty);
  if( rc==SQLITE_OK ){
    rc = doltliteSetSessionConstraintViolationsCatalog(db, &empty);
  }
  if( rc!=SQLITE_OK ){
    if( !prollyHashIsEmpty(&savedConflicts) ){
      (void)doltliteSetSessionConflictsCatalog(db, &savedConflicts);
    }
    return rc;
  }
  rc = doltliteFlushCatalogToHash(db, &cleanCat);
  cs = doltliteGetChunkStore(db);
  if( rc==SQLITE_OK && !cs ) rc = SQLITE_ERROR;
  if( rc==SQLITE_OK ){
    rc = chunkStoreCommit(cs);
  }
  if( rc==SQLITE_OK ) doltliteAdoptRollbackBaseline(db, &cleanCat);
  if( !prollyHashIsEmpty(&savedConflicts) ){
    rc2 = doltliteSetSessionConflictsCatalog(db, &savedConflicts);
    if( rc==SQLITE_OK ) rc = rc2;
  }
  if( !prollyHashIsEmpty(&savedViolations) ){
    rc2 = doltliteSetSessionConstraintViolationsCatalog(db, &savedViolations);
    if( rc==SQLITE_OK ) rc = rc2;
  }
  return rc;
}

static int rebaseApplyPauseState(
  sqlite3 *db,
  int bAlreadyPaused,
  int bPersistOnAutoCommit,
  u8 flags,
  const RebasePlanRow *aRows,
  const ProllyHash *aReplay,
  int nRows,
  const ProllyHash *pOrigCat,
  const ProllyHash *pOrigHead,
  const char *zOrig,
  const char *zReturn
){
  int rc;

  if( !bAlreadyPaused
   && (!zOrig || !zOrig[0] || strlen(zOrig)>=WS_REBASE_BRANCH_LEN
    || !zReturn || !zReturn[0] || strlen(zReturn)>=WS_REBASE_BRANCH_LEN) ){
    return SQLITE_TOOBIG;
  }
  rc = doltliteSetSessionPendingReplayCommit(db, 0);
  if( rc==SQLITE_OK ){
    rc = aReplay
       ? rebaseCreateAndPopulatePlanTable(db, aReplay, nRows)
       : rebaseWritePlanRows(db, aRows, nRows);
  }
  if( !bAlreadyPaused && rc==SQLITE_OK ){
    rc = doltliteSetSessionRebaseState(
        db, flags, pOrigCat, pOrigHead, zOrig, zReturn);
  }
  /* An open BEGIN already holds the plan and the flag. Persisting here
  ** races the in-transaction catalog and the later COMMIT reloads a
  ** working set from before this pause. Autocommit has no such txn, so
  ** edit pause has to be saved before the statement ends. */
  if( rc==SQLITE_OK && bPersistOnAutoCommit && db->autoCommit ){
    rc = doltlitePersistWorkingSet(db);
    if( rc==SQLITE_OK ) rc = doltliteVcSealBranchStyleTxn(db);
  }else if( rc==SQLITE_OK ){
    rc = rebaseAnchorPauseBaseline(db);
  }
  return rc;
}

static void rebaseResultDataConflict(
  sqlite3_context *context,
  const char *zHash,
  const char *zMessage
){
  char *zErr = sqlite3_mprintf(
      "data conflict detected while rebasing commit %s (%s). \n\n"
      "Resolve the conflicts and remove them from the "
      "dolt_conflicts_<table> tables, "
      "then continue the rebase by calling dolt_rebase('--continue')",
      zHash ? zHash : "", zMessage ? zMessage : "");
  if( zErr ){
    sqlite3_result_error(context, zErr, -1);
    sqlite3_free(zErr);
  }else{
    sqlite3_result_error_nomem(context);
  }
}

/* Leave the rebase paused at the conflicting commit, as Dolt does inside a
** transaction: the plan from that step on, the working branch, and the
** conflict or violation tables stay for the user to resolve and --continue. */
static int rebaseEnterPause(
  sqlite3 *db,
  sqlite3_context *context,
  int bAlreadyPaused,
  const RebasePlanRow *aRows,
  const ProllyHash *aReplay,
  int nRows,
  const ProllyHash *pOrigCat,
  const ProllyHash *pOrigHead,
  const char *zOrig,
  const char *zReturn,
  const char *zConflictMsg,
  int keepEmpty
){
  char zHex[PROLLY_HASH_SIZE*2+1];
  const ProllyHash *pConflictHash = aRows ? &aRows[0].commitHash : &aReplay[0];
  u8 flags = (u8)(WS_REBASE_FLAG_ACTIVE | WS_REBASE_FLAG_PAUSED
                  | WS_REBASE_FLAG_META_MIRROR
                  | (keepEmpty ? WS_REBASE_FLAG_EMPTY_KEEP : 0));
  int rc;

  rc = rebaseApplyPauseState(db, bAlreadyPaused, 0, flags,
                             aRows, aReplay, nRows,
                             pOrigCat, pOrigHead, zOrig, zReturn);
  if( rc!=SQLITE_OK ){
    if( !bAlreadyPaused ) (void)doltliteClearSessionRebaseState(db);
    return rc;
  }
  doltliteHashToHex(pConflictHash, zHex);
  rebaseResultDataConflict(context, zHex, zConflictMsg ? zConflictMsg : "");
  return SQLITE_OK;
}

/* Data conflict inside BEGIN. Leave the working branch, plan, and
** conflict tables in place. META_MIRROR keeps a later save from copying
** the conflicted catalog onto the return branch. */
static int rebasePauseLinearConflict(
  sqlite3 *db,
  sqlite3_context *context,
  ChunkStore *cs,
  const ProllyHash *aReplay,
  int iConflict,
  int nReplay,
  const ProllyHash *pOrigCat,
  const ProllyHash *pOrigHead,
  const char *zOrig,
  const char *zMessage,
  int keepEmpty,
  int *pGraphLocked
){
  char *zReturn;
  int rc;

  if( !zOrig || !zOrig[0] || strlen(zOrig)>=WS_REBASE_BRANCH_LEN ){
    return SQLITE_TOOBIG;
  }
  zReturn = sqlite3_mprintf("%s",
      cs ? chunkStoreGetDefaultBranch(cs) : "");
  if( !zReturn ) return SQLITE_NOMEM;
  rc = rebaseEnterPause(db, context, 0, 0,
                        aReplay + iConflict, nReplay - iConflict,
                        pOrigCat, pOrigHead, zOrig, zReturn,
                        zMessage, keepEmpty);
  sqlite3_free(zReturn);
  if( rc==SQLITE_OK && pGraphLocked && *pGraphLocked && cs ){
    chunkStoreUnlock(cs);
    *pGraphLocked = 0;
  }
  return rc;
}

/* Load a commit, its first parent, and the current session HEAD, then
** replay the commit onto HEAD via applyMergedCatalogAndCommit (noSeal=1).
** When bInteractive is set, reject merge commits (parentCount!=1) with an
** error message in *pzErr and short-circuit empty commits when !keepEmpty.
** Otherwise require parentCount>0 and capture the commit message summary in
** *pzFailedMsg when requested. If pReplayOut/pHeadOut are non-NULL and the
** apply produces a clean commit, ownership of replayC/headC transfers to them.
** Returns SQLITE_DONE when the commit was skipped as empty. */
static int rebaseLoadAndApplyCommit(
  sqlite3 *db,
  sqlite3_context *context,
  const ProllyHash *pCommitHash,
  const char *zMsgOverride,
  int keepEmpty,
  int bInteractive,
  int *pnConflicts,
  int *pnViolations,
  char **pzErr,
  char **pzFailedMsg,
  DoltliteCommit *pReplayOut,
  DoltliteCommit *pHeadOut
){
  DoltliteCommit replayC, parentC, headC;
  ProllyHash curHead;
  const char *zMsg;
  char hexBuf[PROLLY_HASH_SIZE*2+1];
  int nParents;
  int rc;

  *pnConflicts = 0;
  *pnViolations = 0;
  memset(&replayC, 0, sizeof(replayC));
  memset(&parentC, 0, sizeof(parentC));
  memset(&headC, 0, sizeof(headC));

  rc = doltliteLoadCommit(db, pCommitHash, &replayC);
  if( rc!=SQLITE_OK ) return rc;

  if( pzFailedMsg ){
    sqlite3_free(*pzFailedMsg);
    *pzFailedMsg = sqlite3_mprintf("%.200s",
        replayC.zMessage ? replayC.zMessage : "");
  }

  nParents = doltliteCommitParentCount(&replayC);
  if( bInteractive ? (nParents!=1) : (nParents==0) ){
    if( bInteractive && pzErr ){
      *pzErr = sqlite3_mprintf(
          nParents==0
            ? "cannot rebase the initial commit"
            : "rebasing a merge commit is not supported");
    }
    rc = SQLITE_ERROR;
    goto done;
  }

  rc = doltliteLoadFirstParentCommit(db, &replayC, &parentC);
  if( rc!=SQLITE_OK ) goto done;

  if( bInteractive && !keepEmpty
   && prollyHashCompare(&parentC.catalogHash, &replayC.catalogHash)==0 ){
    rc = SQLITE_DONE;
    goto done;
  }

  doltliteGetSessionHead(db, &curHead);
  rc = doltliteLoadCommit(db, &curHead, &headC);
  if( rc!=SQLITE_OK ) goto done;

  zMsg = (zMsgOverride && zMsgOverride[0]) ? zMsgOverride : replayC.zMessage;
  {
    DoltliteApplyMergeOpts opts;
    memset(&opts, 0, sizeof(opts));
    opts.context = context;
    opts.ancCatHash = &parentC.catalogHash;
    opts.ourCatHash = &headC.catalogHash;
    opts.theirCatHash = &replayC.catalogHash;
    opts.ourHead = &curHead;
    opts.zMessage = zMsg ? zMsg : "";
    opts.bRejectUnchanged = keepEmpty ? 0 : 1;
    opts.noSeal = 1;
    opts.pTheirCommit = pCommitHash;
    opts.pnConflicts = pnConflicts;
    opts.pnViolations = pnViolations;
    opts.pzApplyErr = pzErr;
    opts.hexBuf = hexBuf;
    rc = applyMergedCatalogAndCommit(db, &opts);
  }

  if( rc==SQLITE_OK && *pnConflicts==0 && *pnViolations==0 ){
    if( pReplayOut ){
      *pReplayOut = replayC;
      memset(&replayC, 0, sizeof(replayC));
    }
    if( pHeadOut ){
      *pHeadOut = headC;
      memset(&headC, 0, sizeof(headC));
    }
  }

done:
  doltliteCommitClear(&replayC);
  doltliteCommitClear(&parentC);
  doltliteCommitClear(&headC);
  return rc;
}

static void rebaseLinearRollbackAndReport(
  sqlite3 *db,
  sqlite3_context *context,
  ChunkStore *cs,
  RebaseStartSetup *pSetup,
  DoltliteTxnState *pSavedCaller,
  int *pHaveSavedCaller,
  void **ppSavedBaseline,
  int workingCreated,
  int finalized,
  int rc,
  int bConflict,
  int bViolation,
  const char *zFailedMsg,
  const char *zApplyErr
){
  RebaseAbortRefsCtx abortCtx;
  int recoveryRc = SQLITE_OK;
  int restoreRc;
  char *zErr = 0;

  if( workingCreated ){
    memset(&abortCtx, 0, sizeof(abortCtx));
    abortCtx.zOrigBranch = pSetup->zOrig;
    abortCtx.zWorkingBranch = pSetup->zWorking;
    recoveryRc = doltliteMutateRefs(db, rebaseAbortLinearRefs, &abortCtx);
  }
  if( !finalized && *pHaveSavedCaller && !db->autoCommit ){
    pSavedCaller->refsHash = cs->refs.refsHash;
    restoreRc = doltliteRestoreTxnState(db, pSavedCaller);
    doltliteTxnStateClear(pSavedCaller);
    *pHaveSavedCaller = 0;
    if( *ppSavedBaseline ){
      if( restoreRc==SQLITE_OK ){
        doltliteRestoreRollbackBaseline(db, *ppSavedBaseline);
      }else{
        sqlite3_free(*ppSavedBaseline);
      }
      *ppSavedBaseline = 0;
    }
  }else{
    if( *pHaveSavedCaller ){
      doltliteTxnStateClear(pSavedCaller);
      *pHaveSavedCaller = 0;
    }
    sqlite3_free(*ppSavedBaseline);
    *ppSavedBaseline = 0;
    restoreRc = rebaseLoadBranchState(db, pSetup->zOrig, 1);
  }
  if( pSetup->graphLocked ) chunkStoreUnlock(cs);

  if( recoveryRc!=SQLITE_OK ){
    zErr = sqlite3_mprintf(
        "rebase cleanup failed; resolve the error and retry dolt_rebase('--abort')");
    rc = recoveryRc;
  }else if( restoreRc!=SQLITE_OK ){
    zErr = sqlite3_mprintf(finalized ?
        "rebase completed but restoring the session failed" :
        "rebase recovery failed; pre-rebase state may not have been fully restored");
    rc = restoreRc;
  }else if( finalized ){
    zErr = sqlite3_mprintf("rebase completed; session restoration encountered an error");
  }else if( zApplyErr ){
    doltliteVcResultErrorCode(context, db, zApplyErr, rc);
    return;
  }else if( bConflict && zFailedMsg && zFailedMsg[0] ){
    zErr = sqlite3_mprintf(
        "conflict rebasing \"%s\"; rebase aborted, branch restored to pre-rebase state",
        zFailedMsg);
  }else if( bViolation && zFailedMsg && zFailedMsg[0] ){
    zErr = sqlite3_mprintf(
        "constraint violations rebasing \"%s\"; rebase aborted, "
        "branch restored to pre-rebase state",
        zFailedMsg);
  }else if( zFailedMsg && zFailedMsg[0] ){
    zErr = sqlite3_mprintf(
        "error rebasing \"%s\"; rebase aborted, branch restored to pre-rebase state",
        zFailedMsg);
  }else{
    zErr = sqlite3_mprintf(
        "rebase aborted, branch restored to pre-rebase state");
  }
  if( zErr ){
    doltliteVcResultErrorCode(context, db, zErr, rc);
    sqlite3_free(zErr);
  }else{
    sqlite3_result_error_code(context, rc);
  }
}

int doltliteRebaseLinearReplay(
  sqlite3 *db,
  sqlite3_context *context,
  const char *zUpstream,
  int keepEmpty,
  char **pzFinalMessage,
  int *pbPaused
){
  ChunkStore *cs;
  RebaseStartSetup setup;
  ProllyHash curHead, curCat;
  DoltliteCommit finalCommit;
  int workingCreated = 0;
  int finalized = 0;
  int rc;
  int i;
  char *zFailedMsg = 0;
  char *zApplyErr = 0;
  int bConflict = 0;
  int bViolation = 0;
  DoltliteTxnState savedCaller;
  int haveSavedCaller = 0;
  void *pSavedBaseline = 0;
  assert( db!=0 && context!=0 && zUpstream!=0 && pzFinalMessage!=0 );
  assert( pbPaused!=0 );
  cs = doltliteGetChunkStore(db);

  *pzFinalMessage = 0;
  *pbPaused = 0;
  memset(&setup, 0, sizeof(setup));
  memset(&savedCaller, 0, sizeof(savedCaller));
  memset(&finalCommit, 0, sizeof(finalCommit));
  memset(&curHead, 0, sizeof(curHead));
  memset(&curCat, 0, sizeof(curCat));

  rc = rebasePrepareStart(db, context, zUpstream, 0,
                          WS_REBASE_FLAG_ACTIVE, &setup);
  if( rc!=SQLITE_OK ) return rc;
  workingCreated = 1;

  if( !db->autoCommit ){
    rc = doltliteEnsureWriteTxnAndSavepoints(db);
    if( rc==SQLITE_OK ) rc = doltliteSaveTxnState(db, &savedCaller);
    if( rc==SQLITE_OK ){
      haveSavedCaller = 1;
      pSavedBaseline = doltliteSaveRollbackBaseline(db);
      if( !pSavedBaseline ) rc = SQLITE_NOMEM;
    }
    if( rc!=SQLITE_OK ) goto rollback;
  }

  rc = rebaseLoadBranchState(db, setup.zWorking, 0);
  if( rc!=SQLITE_OK ) goto rollback;

  for(i=0; i<setup.nReplay; i++){
    int nConflicts = 0;
    int nViolations = 0;

    rc = rebaseLoadAndApplyCommit(db, context, &setup.aReplay[i], 0,
        keepEmpty, 0, &nConflicts, &nViolations, &zApplyErr, &zFailedMsg,
        0, 0);
    if( rc==SQLITE_DONE ){
      sqlite3_free(zApplyErr);
      zApplyErr = 0;
      continue;
    }
    if( rc!=SQLITE_OK ) goto rollback;
    /* Inside BEGIN conflicts and violations pause for resolution, as in
    ** Dolt; autocommit and a nested savepoint abort. */
    if( nViolations>0 && doltliteVcTxnMode(db)!=DOLTLITE_VC_TXN_PLAIN ){
      bViolation = 1;
      rc = SQLITE_ERROR;
      goto rollback;
    }
    if( nConflicts>0 || nViolations>0 ){
      if( doltliteVcTxnMode(db)==DOLTLITE_VC_TXN_PLAIN ){
        int pauseRc = rebasePauseLinearConflict(
            db, context, cs, setup.aReplay, i, setup.nReplay,
            &setup.origCat, &setup.headHash, setup.zOrig,
            zFailedMsg, keepEmpty, &setup.graphLocked);
        if( pauseRc==SQLITE_OK ){
          *pbPaused = 1;
          if( haveSavedCaller ) doltliteTxnStateClear(&savedCaller);
          sqlite3_free(pSavedBaseline);
          doltliteCommitClear(&finalCommit);
          sqlite3_free(zFailedMsg);
          sqlite3_free(zApplyErr);
          rebaseStartSetupClear(&setup);
          return SQLITE_ERROR;
        }
      }
      bConflict = 1;
      rc = SQLITE_ERROR;
      goto rollback;
    }
  }

  doltliteGetSessionHead(db, &curHead);
  rc = doltliteLoadCommit(db, &curHead, &finalCommit);
  if( rc!=SQLITE_OK ) goto rollback;
  curCat = finalCommit.catalogHash;
  doltliteCommitClear(&finalCommit);
  memset(&finalCommit, 0, sizeof(finalCommit));

  rc = rebaseMutateFinalizeRefs(
      db, setup.zOrig, 0, setup.zWorking,
      &setup.headHash, &setup.origCat, &curHead, &curCat, 1);
  if( rc!=SQLITE_OK ) goto rollback;
  workingCreated = 0;
  finalized = 1;

  rc = rebaseLoadBranchState(db, setup.zOrig, 1);
  if( rc!=SQLITE_OK ) goto rollback;

  chunkStoreUnlock(cs);
  setup.graphLocked = 0;
  if( haveSavedCaller ){
    doltliteTxnStateClear(&savedCaller);
    haveSavedCaller = 0;
  }
  sqlite3_free(pSavedBaseline);
  pSavedBaseline = 0;
  sqlite3_free(zFailedMsg);
  sqlite3_free(zApplyErr);
  rc = doltliteVcSealEnclosingTxn(db);
  if( rc!=SQLITE_OK ){
    doltliteVcResultSealError(context, db, rc);
    rebaseStartSetupClear(&setup);
    return rc;
  }
  *pzFinalMessage = sqlite3_mprintf(
    "Successfully rebased and updated refs/heads/%s",
    setup.zOrig);
  rebaseStartSetupClear(&setup);
  return SQLITE_OK;

rollback:
  doltliteCommitClear(&finalCommit);
  rebaseLinearRollbackAndReport(
      db, context, cs, &setup, &savedCaller, &haveSavedCaller, &pSavedBaseline,
      workingCreated, finalized, rc, bConflict, bViolation,
      zFailedMsg, zApplyErr);
  sqlite3_free(zFailedMsg);
  sqlite3_free(zApplyErr);
  rebaseStartSetupClear(&setup);
  return SQLITE_ERROR;
}

/* Refresh now at lockDepth==1. A post-CreateAndStoreCommit ForceRefresh
** would drop the pending commit; CompareAndAdvance's reentrant refresh is
** a no-op. */
int rebaseRefreshWorkingRefs(sqlite3 *db){
  ChunkStore *cs = doltliteGetChunkStore(db);
  if( !cs ) return SQLITE_ERROR;
  return chunkStoreForceRefresh(cs);
}

int rebaseAdvanceWorkingBranch(
  sqlite3 *db,
  const ProllyHash *pExpectedHead,
  const ProllyHash *pNewHead,
  const ProllyHash *pCatalogHash,
  const ProllyHash *pWorkingCatHash
){
  return doltliteCompareAndAdvanceBranch(
      db, pExpectedHead, 0, pNewHead, pCatalogHash, pWorkingCatHash);
}

/* Squash and fixup rewrite the commit before them, as Dolt's cherry-pick
** --amend does: same parents, the step's catalog, and for squash both
** messages. pStepHead is the commit the step just made on top of it. */
int rebaseAmendStep(
  sqlite3 *db,
  const ProllyHash *pStepHead,
  const ProllyHash *pCatalog,
  const ProllyHash *pWorkingCat,
  const DoltliteCommit *pPrev,
  const char *zSquashMsg
){
  ProllyHash newCommit;
  char *zMsg;
  int nParents = doltliteCommitParentCount(pPrev);
  int rc;
  if( nParents==0 ) return SQLITE_ERROR;
  zMsg = zSquashMsg
       ? sqlite3_mprintf("%s\n\n%s", pPrev->zMessage ? pPrev->zMessage : "",
                         zSquashMsg)
       : sqlite3_mprintf("%s", pPrev->zMessage ? pPrev->zMessage : "");
  if( !zMsg ) return SQLITE_NOMEM;
  rc = doltliteCreateAndStoreCommit(db, doltliteCommitParentHash(pPrev, 0),
                                    pCatalog, zMsg, NULL, NULL,
                                    nParents>1 ? &pPrev->aParents[1] : 0,
                                    nParents-1, &newCommit);
  sqlite3_free(zMsg);
  if( rc==SQLITE_OK ){
    rc = rebaseAdvanceWorkingBranch(db, pStepHead, &newCommit,
                                    pCatalog, pWorkingCat);
  }
  return rc;
}

/* One plan step, the way Dolt runs it: a cherry-pick of the commit, amended
** into the previous one for squash and fixup. Conflicts and violations are
** left for the caller to pause on or abort over. The cherry-pick commit ends
** the SQL transaction; bKeepTxn opens a new one, as Dolt does, so a later
** step still pauses inside a transaction. */
static int rebaseReplayStep(
  sqlite3 *db,
  sqlite3_context *context,
  const RebasePlanRow *pRow,
  int keepEmpty,
  int allowAmend,
  int *pnConflicts,
  int *pnViolations,
  char **pzErr
){
  DoltliteCommit replayC, headC;
  const char *zMsgOverride = 0;
  int bAmend;
  int rc;

  *pnConflicts = 0;
  *pnViolations = 0;
  if( strcmp(pRow->zAction, "drop")==0 ) return SQLITE_OK;
  bAmend = allowAmend
        && (strcmp(pRow->zAction, "squash")==0
         || strcmp(pRow->zAction, "fixup")==0);
  if( strcmp(pRow->zAction, "reword")==0 && pRow->zCommitMessage[0] ){
    zMsgOverride = pRow->zCommitMessage;
  }
  memset(&replayC, 0, sizeof(replayC));
  memset(&headC, 0, sizeof(headC));
  rc = rebaseLoadAndApplyCommit(db, context, &pRow->commitHash,
      zMsgOverride, keepEmpty, 1, pnConflicts, pnViolations, pzErr, 0,
      bAmend ? &replayC : 0, bAmend ? &headC : 0);
  if( rc==SQLITE_DONE ) return SQLITE_OK;
  if( rc==SQLITE_OK && *pnConflicts==0 && *pnViolations==0 && bAmend ){
    ProllyHash stepHead, stepCat;
    doltliteGetSessionHead(db, &stepHead);
    rc = doltliteFlushCatalogToHash(db, &stepCat);
    if( rc==SQLITE_OK ){
      rc = rebaseAmendStep(db, &stepHead, &stepCat, 0, &headC,
          strcmp(pRow->zAction, "squash")==0
            ? (replayC.zMessage ? replayC.zMessage : "") : 0);
    }
  }
  doltliteCommitClear(&replayC);
  doltliteCommitClear(&headC);
  return rc;
}

/* The edit step is already a commit on the working branch. Save the plan
** rows after it and stay active, without the conflict-pause bit, so the
** next --continue replays the rest and dolt_commit --amend can rewrite
** this commit. */
int rebaseEnterEditPause(
  sqlite3 *db,
  sqlite3_context *context,
  const RebasePlanRow *aRest,
  int nRest,
  const RebasePlanRow *pEdited,
  const ProllyHash *pOrigCat,
  const ProllyHash *pOrigHead,
  const char *zOrig,
  const char *zReturn,
  int keepEmpty
){
  char zHex[PROLLY_HASH_SIZE*2+1];
  char *zMsg;
  u8 flags = (u8)(WS_REBASE_FLAG_ACTIVE | WS_REBASE_FLAG_META_MIRROR
                  | WS_REBASE_FLAG_EDIT
                  | (keepEmpty ? WS_REBASE_FLAG_EMPTY_KEEP : 0));
  int rc;

  doltliteHashToHex(&pEdited->commitHash, zHex);
  zMsg = sqlite3_mprintf(
      "edit action paused at commit %s (%s). \n\n"
      "You can now modify the working directory and stage changes. "
      "When ready, continue the rebase by calling dolt_rebase('--continue')",
      zHex,
      pEdited->zCommitMessage ? pEdited->zCommitMessage : "");
  if( !zMsg ) return SQLITE_NOMEM;
  rc = rebaseApplyPauseState(db, 0, 1, flags,
                             aRest, 0, nRest,
                             pOrigCat, pOrigHead, zOrig, zReturn);
  if( rc!=SQLITE_OK ){
    sqlite3_free(zMsg);
    return rc;
  }
  {
    ProllyHash headNow;
    memset(&headNow, 0, sizeof(headNow));
    doltliteGetSessionHead(db, &headNow);
    /* Staged changes at the next continue reuse this step's message. */
    doltliteSetSessionRebaseEditCommit(db, &headNow);
  }
  sqlite3ExpirePreparedStatements(db, 0);
  sqlite3ResetAllSchemasOfConnection(db);
  sqlite3_result_text(context, zMsg, -1, sqlite3_free);
  return SQLITE_OK;
}

static int rebasePauseIfEdit(
  sqlite3 *db,
  sqlite3_context *context,
  const RebasePlanRow *pRow,
  const RebasePlanRow *aRest,
  int nRest,
  const ProllyHash *pHeadBefore,
  const ProllyHash *pOrigCat,
  const ProllyHash *pOrigHead,
  const char *zOrig,
  const char *zReturn,
  int keepEmpty,
  int *pbPaused
){
  ProllyHash headAfter;
  int rc;
  *pbPaused = 0;
  if( !pRow->zAction || strcmp(pRow->zAction, "edit")!=0 ) return SQLITE_OK;
  memset(&headAfter, 0, sizeof(headAfter));
  doltliteGetSessionHead(db, &headAfter);
  if( prollyHashCompare(pHeadBefore, &headAfter)==0 ) return SQLITE_OK;
  rc = rebaseEnterEditPause(db, context, aRest, nRest, pRow,
                            pOrigCat, pOrigHead, zOrig, zReturn, keepEmpty);
  if( rc==SQLITE_OK ) *pbPaused = 1;
  return rc;
}

/* Replay plan rows [iStart..nPlan). A conflict or violation inside BEGIN
** pauses (or stays paused when bAlreadyPaused); outside BEGIN it sets
** *pbConflict so the caller aborts. */
int rebaseReplayPlanLoop(
  sqlite3 *db,
  sqlite3_context *context,
  RebasePlanRow *aPlan,
  int iStart,
  int nPlan,
  int keepEmpty,
  int hasReplayedCommit,
  int bAlreadyPaused,
  const ProllyHash *pOrigCat,
  const ProllyHash *pOrigHead,
  const char *zOrig,
  const char *zReturn,
  char **pzReplayErr,
  int *pbPaused,
  int *pbConflict
){
  int i;

  *pbPaused = 0;
  *pbConflict = 0;
  for(i=iStart; i<nPlan; i++){
    int nConflicts = 0;
    int nViolations = 0;
    ProllyHash headBefore;
    ProllyHash headAfter;
    char *zLocalErr = 0;
    char **ppErr = pzReplayErr ? pzReplayErr : &zLocalErr;
    int rc;

    memset(&headBefore, 0, sizeof(headBefore));
    memset(&headAfter, 0, sizeof(headAfter));
    if( pzReplayErr ){
      sqlite3_free(*pzReplayErr);
      *pzReplayErr = 0;
    }
    doltliteGetSessionHead(db, &headBefore);
    rc = rebaseReplayStep(db, context, &aPlan[i], keepEmpty,
                          hasReplayedCommit,
                          &nConflicts, &nViolations, ppErr);
    if( !pzReplayErr ) sqlite3_free(zLocalErr);
    if( rc!=SQLITE_OK ) return rc;
    if( nConflicts>0 || nViolations>0 ){
      if( doltliteVcTxnMode(db)!=DOLTLITE_VC_TXN_PLAIN ){
        *pbConflict = 1;
        return SQLITE_OK;
      }
      if( !hasReplayedCommit
       && (strcmp(aPlan[i].zAction, "squash")==0
        || strcmp(aPlan[i].zAction, "fixup")==0) ){
        char *zPick = sqlite3_mprintf("pick");
        if( !zPick ) return SQLITE_NOMEM;
        sqlite3_free(aPlan[i].zAction);
        aPlan[i].zAction = zPick;
      }
      rc = rebaseEnterPause(db, context, bAlreadyPaused,
                            aPlan+i, 0, nPlan-i,
                            pOrigCat, pOrigHead, zOrig, zReturn,
                            aPlan[i].zCommitMessage, keepEmpty);
      if( rc!=SQLITE_OK ) return rc;
      *pbPaused = 1;
      return SQLITE_OK;
    }
    doltliteGetSessionHead(db, &headAfter);
    if( prollyHashCompare(&headBefore, &headAfter)!=0 ){
      hasReplayedCommit = 1;
    }
    if( strcmp(aPlan[i].zAction, "edit")==0 ){
      int bEditPause = 0;
      rc = rebasePauseIfEdit(db, context, &aPlan[i], aPlan+i+1, nPlan-i-1,
                             &headBefore, pOrigCat, pOrigHead, zOrig, zReturn,
                             keepEmpty, &bEditPause);
      /* Claim already cleared rebase state. A failed pause may have put it
      ** back; drop that so recovery does not publish it onto the branch. */
      if( rc!=SQLITE_OK ){
        if( !bAlreadyPaused ) (void)doltliteClearSessionRebaseState(db);
        return rc;
      }
      if( bEditPause ){
        *pbPaused = 1;
        return SQLITE_OK;
      }
    }
  }
  return SQLITE_OK;
}

#endif
