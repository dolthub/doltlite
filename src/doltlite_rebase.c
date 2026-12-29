#ifdef DOLTLITE_PROLLY

#include "doltlite_rebase_int.h"
#include "doltlite_register.h"
#include "doltlite_cmd.h"
#include "doltlite_checkout_int.h"
#include "doltlite_merge_int.h"

#include <string.h>

static int rebaseHasUncommittedChanges(sqlite3 *db, int *pDirty){
  sqlite3_stmt *pStmt = 0;
  int rc;
  int rc2;
  *pDirty = 0;
  rc = sqlite3_prepare_v2(db,
      "SELECT 1 FROM main.dolt_status WHERE table_name<>'dolt_rebase' LIMIT 1",
      -1, &pStmt, 0);
  if( rc!=SQLITE_OK ) return rc;
  rc = sqlite3_step(pStmt);
  if( rc==SQLITE_ROW ){
    *pDirty = 1;
    rc = SQLITE_OK;
  }else if( rc==SQLITE_DONE ){
    rc = SQLITE_OK;
  }
  rc2 = sqlite3_finalize(pStmt);
  return rc==SQLITE_OK ? rc2 : rc;
}

/* CAS reject must not delete the plan or working branch; --abort still
** needs them, matching Dolt. Reset the working branch back to its
** pre-replay tip so a later --continue does not double-replay steps, and
** preserve WS_REBASE_FLAG_EDIT so an edit pause keeps its anchor. */
static int rebaseRestoreInProgress(
  sqlite3 *db,
  const char *zWorkingBranch,
  const ProllyHash *pPreReplayHead,
  const ProllyHash *pPreReplayCat,
  const RebasePlanRow *aPlan,
  int nPlan,
  const ProllyHash *pPreRebaseCat,
  const ProllyHash *pExpectedOrigHead,
  const char *zOrigBranch,
  const char *zReturnBranch,
  int keepEmpty,
  int wasEdit,
  const ProllyHash *pEditCommit
){
  int rc = SQLITE_OK;
  if( zWorkingBranch && zWorkingBranch[0]
   && pPreReplayHead && !prollyHashIsEmpty(pPreReplayHead)
   && pPreReplayCat && !prollyHashIsEmpty(pPreReplayCat) ){
    RebaseResetWorkingCtx resetCtx;
    memset(&resetCtx, 0, sizeof(resetCtx));
    resetCtx.zWorkingBranch = zWorkingBranch;
    resetCtx.pHead = pPreReplayHead;
    resetCtx.pCatalog = pPreReplayCat;
    rc = doltliteMutateRefs(db, rebaseResetWorkingBranchRefs, &resetCtx);
    if( rc==SQLITE_OK ){
      rc = rebaseLoadBranchState(db, zWorkingBranch, 0);
    }
    if( rc!=SQLITE_OK ) return rc;
  }
  rc = rebaseWritePlanRows(db, aPlan, nPlan);
  if( rc==SQLITE_OK ){
    /* Persist overlays metadata on the return branch and keeps its catalog. */
    u8 flags = (u8)(WS_REBASE_FLAG_ACTIVE | WS_REBASE_FLAG_META_MIRROR
                    | (keepEmpty ? WS_REBASE_FLAG_EMPTY_KEEP : 0)
                    | (wasEdit ? WS_REBASE_FLAG_EDIT : 0));
    rc = doltliteSetSessionRebaseState(db, flags, pPreRebaseCat, pExpectedOrigHead,
                                       zOrigBranch, zReturnBranch);
    if( rc==SQLITE_OK && wasEdit && pEditCommit
     && !prollyHashIsEmpty(pEditCommit) ){
      doltliteSetSessionRebaseEditCommit(db, pEditCommit);
    }
  }
  if( rc==SQLITE_OK ) rc = doltlitePersistWorkingSet(db);
  if( rc==SQLITE_OK ) rc = doltliteVcSealBranchStyleTxn(db);
  if( rc==SQLITE_OK ){
    sqlite3ExpirePreparedStatements(db, 0);
    sqlite3ResetAllSchemasOfConnection(db);
  }
  return rc;
}

static void rebaseKeepFirstError(int *pRc, int rc){
  if( *pRc==SQLITE_OK && rc!=SQLITE_OK ) *pRc = rc;
}

static void rebaseResultRecoveryFailure(sqlite3_context *context, int rc){
  sqlite3_result_error(context,
    "rebase recovery failed — pre-rebase state may not have been fully restored",
    -1);
  sqlite3_result_error_code(context, rc);
}

static int rebaseReadActive(
  sqlite3 *db,
  const char *zWorkingBranch,
  int *pActive
){
  ChunkStore *cs = doltliteGetChunkStore(db);
  u8 isRebasing = 0;
  int rc;

  *pActive = 0;
  rc = doltliteLockAndRefreshBusy(db, cs);
  if( rc!=SQLITE_OK ) return rc;
  rc = chunkStoreForceRefresh(cs);
  if( rc==SQLITE_OK ) rc = doltliteLoadWorkingSet(db, zWorkingBranch);
  if( rc==SQLITE_OK ){
    doltliteGetSessionRebaseState(db, &isRebasing, 0, 0, 0, 0);
    *pActive = isRebasing!=0;
  }
  chunkStoreUnlock(cs);
  return rc;
}

/* Restore claim ownership for a later abort/continue. Rollback persist
** must not share the claim-commit fault point. */
static int rebaseUnclaimActiveEnd(
  sqlite3 *db,
  u8 flags,
  const ProllyHash *pPreRebaseCat,
  const ProllyHash *pRebaseOnto,
  const char *zOrigBranch,
  const char *zReturnBranch
){
  ChunkStore *cs = doltliteGetChunkStore(db);
  int rc;

  if( !cs ) return SQLITE_ERROR;
  rc = doltliteSetSessionRebaseState(db, flags, pPreRebaseCat, pRebaseOnto,
                                     zOrigBranch, zReturnBranch);
  if( rc!=SQLITE_OK ) return rc;
  rc = doltliteSaveWorkingSet(db);
  if( rc!=SQLITE_OK ) return rc;
  rc = chunkStoreSerializeRefs(cs);
  if( rc!=SQLITE_OK ) return rc;
  return chunkStoreCommit(cs);
}

/* The working branch and original branch for the session: on the working
** branch itself, or on the branch it was cut from. */
static int rebaseSessionWorkingNames(
  sqlite3 *db,
  char **pzWorking,
  char **pzOrig
){
  const char *zCur = doltliteGetSessionBranch(db);
  static const char zPrefix[] = "dolt_rebase_";
  int nPrefix = (int)sizeof(zPrefix)-1;

  *pzWorking = 0;
  *pzOrig = 0;
  if( !zCur || !zCur[0] ) return SQLITE_OK;
  if( strncmp(zCur, zPrefix, nPrefix)==0 && zCur[nPrefix] ){
    *pzWorking = sqlite3_mprintf("%s", zCur);
    *pzOrig = sqlite3_mprintf("%s", zCur+nPrefix);
  }else{
    *pzWorking = sqlite3_mprintf("%s%s", zPrefix, zCur);
    *pzOrig = sqlite3_mprintf("%s", zCur);
  }
  if( !*pzWorking || !*pzOrig ){
    sqlite3_free(*pzWorking);
    sqlite3_free(*pzOrig);
    *pzWorking = *pzOrig = 0;
    return SQLITE_NOMEM;
  }
  return SQLITE_OK;
}

/* A claimed rebase: the working branch exists with its flags clear but its
** original-branch field still naming zOrig. */
static int rebaseWorkingBranchClaimed(
  sqlite3 *db,
  const char *zWorking,
  const char *zOrig,
  int *pClaimed
){
  ChunkStore *cs = doltliteGetChunkStore(db);
  char *zField = 0;
  u8 flags = 0;
  int rc;

  *pClaimed = 0;
  if( !cs || chunkStoreFindBranch(cs, zWorking, 0)!=SQLITE_OK ) return SQLITE_OK;
  rc = doltliteBranchWorkingSetRebaseOrig(db, zWorking, &flags, &zField, 0);
  if( rc==SQLITE_OK ){
    *pClaimed = flags==0 && zField && sqlite3_stricmp(zField, zOrig)==0;
  }
  sqlite3_free(zField);
  return rc;
}

/* Exclusive claim to end the rebase. DONE if isRebasing already clear;
** OK after this connection clears it. Storage failure restores ownership. */
static int rebaseClaimActiveEnd(
  sqlite3 *db,
  const char *zWorkingBranch
){
  ChunkStore *cs = doltliteGetChunkStore(db);
  const char *zBranch;
  const char *zReturnBranchConst = 0;
  const char *zOrigBranchConst = 0;
  char *zReturnBranch = 0;
  char *zSavedOrig = 0;
  ProllyHash savedPre;
  ProllyHash savedOnto;
  u8 isRebasing = 0;
  u8 savedFlags = 0;
  int rc;
  int locked = 0;
  int mutated = 0;

  memset(&savedPre, 0, sizeof(savedPre));
  memset(&savedOnto, 0, sizeof(savedOnto));
  if( !cs || !db || !zWorkingBranch || !zWorkingBranch[0] ){
    return SQLITE_ERROR;
  }
  zBranch = doltliteGetSessionBranch(db);
  if( !zBranch || !zBranch[0] ) zBranch = "main";

  rc = doltliteLockAndRefreshBusy(db, cs);
  if( rc!=SQLITE_OK ) return rc;
  locked = 1;
  rc = chunkStoreForceRefresh(cs);
  if( rc!=SQLITE_OK ) goto claim_done;
  /* Return branch is a reopen mirror; the temp working branch owns terminal ops.
  ** Inside a transaction the session can be ahead of that blob: claim cleared
  ** it, then an edit pause put the flag back without a COMMIT. Loading here
  ** would drop that pause. */
  {
    int diskActive = 0;
    int sessionActive = (doltliteGetSessionRebaseFlags(db) & WS_REBASE_FLAG_ACTIVE)!=0;
    int onWorking = sqlite3_stricmp(zBranch, zWorkingBranch)==0;
    rc = doltliteBranchWorkingSetIsRebasing(db, zWorkingBranch, &diskActive);
    if( rc==SQLITE_OK && !diskActive && sessionActive && onWorking && !db->autoCommit ){
      rc = SQLITE_OK;
    }else if( rc==SQLITE_OK ){
      rc = doltliteLoadWorkingSet(db, zWorkingBranch);
    }
  }
  if( rc!=SQLITE_OK ) goto claim_done;
  savedFlags = doltliteGetSessionRebaseFlags(db);
  doltliteGetSessionRebaseState(db, &isRebasing, &savedPre, &savedOnto,
                                &zOrigBranchConst, &zReturnBranchConst);
  if( !isRebasing ){
    rc = SQLITE_DONE;
    goto claim_done;
  }
  zReturnBranch = sqlite3_mprintf("%s", zReturnBranchConst ? zReturnBranchConst : "");
  zSavedOrig = sqlite3_mprintf("%s", zOrigBranchConst ? zOrigBranchConst : "");
  if( !zReturnBranch || !zSavedOrig ){
    rc = SQLITE_NOMEM;
    goto claim_done;
  }

  /* Clear the flags but keep the fields: if this connection dies before it
  ** finishes, --abort can still tell an interrupted rebase from a branch
  ** that merely carries the working-branch name. */
  rc = doltliteSetSessionRebaseState(db, 0, &savedPre, &savedOnto,
                                     zSavedOrig, zReturnBranch);
  if( rc!=SQLITE_OK ) goto claim_done;
  mutated = 1;
  rc = doltliteSaveWorkingSet(db);
  if( rc!=SQLITE_OK ) goto claim_done;
  if( zReturnBranch[0]
   && sqlite3_stricmp(zBranch, zReturnBranch)!=0 ){
    rc = rebaseRestoreReturnBranchWorkingState(db, zReturnBranch);
    if( rc!=SQLITE_OK ) goto claim_done;
  }
  if( zWorkingBranch[0] && sqlite3_stricmp(zBranch, zWorkingBranch)!=0 ){
    rc = rebaseRestoreReturnBranchWorkingState(db, zWorkingBranch);
    if( rc!=SQLITE_OK ) goto claim_done;
  }
  rc = chunkStoreSerializeRefs(cs);
  if( rc==SQLITE_OK && sqlite3FaultSim(961) ) rc = SQLITE_IOERR;
  if( rc==SQLITE_OK ) rc = chunkStoreCommit(cs);

claim_done:
  if( mutated && rc!=SQLITE_OK ){
    (void)rebaseUnclaimActiveEnd(db, savedFlags, &savedPre, &savedOnto,
                                 zSavedOrig, zReturnBranch);
  }
  if( locked ) chunkStoreUnlock(cs);
  sqlite3_free(zReturnBranch);
  sqlite3_free(zSavedOrig);
  return rc;
}

/* Checkout original and drop the temp working branch (ok if missing).
** Assumes claim already cleared isRebasing and the plan table. */
static int rebaseCleanupAfterClaim(
  sqlite3 *db,
  const char *zOrigBranch,
  const char *zWorkingBranch,
  int *pOrigMissing
){
  ChunkStore *cs = doltliteGetChunkStore(db);
  const char *zSession = doltliteGetSessionBranch(db);
  int rc = SQLITE_OK;
  int rc2;
  /* A start that failed before its checkout never left the original
  ** branch; that branch's working set may be a peer's write since. */
  int bOnOrig = zOrigBranch && zSession
      && sqlite3_stricmp(zSession, zOrigBranch)==0;

  if( pOrigMissing ) *pOrigMissing = 0;
  if( zOrigBranch && zOrigBranch[0] && !bOnOrig ){
    rc2 = doltliteCheckoutBranchForRebase(db, zOrigBranch);
    if( rc2!=SQLITE_OK ){
      rc2 = rebaseLoadBranchState(db, zOrigBranch, 1);
    }
    if( rc2==SQLITE_NOTFOUND && cs ){
      char *zDefault = sqlite3_mprintf("%s", chunkStoreGetDefaultBranch(cs));
      if( !zDefault ) return SQLITE_NOMEM;
      rc2 = doltliteCheckoutBranchForRebase(db, zDefault);
      sqlite3_free(zDefault);
      if( rc2!=SQLITE_OK ) return rc2;
      if( pOrigMissing ) *pOrigMissing = 1;
    }
    rebaseKeepFirstError(&rc, rc2);
  }
  if( cs && zWorkingBranch && zWorkingBranch[0] ){
    rc2 = doltliteMutateRefs(db, rebaseDeleteWorkingBranchRefs,
                             (void*)zWorkingBranch);
    rebaseKeepFirstError(&rc, rc2);
    if( !bOnOrig ){
      rc2 = doltlitePersistWorkingSet(db);
      rebaseKeepFirstError(&rc, rc2);
    }
  }
  return rc;
}

static int rebaseDiscardWorkingBranch(
  sqlite3 *db,
  const char *zOrigBranch,
  const char *zWorkingBranch
){
  int rc;

  rc = rebaseClaimActiveEnd(db, zWorkingBranch);
  if( rc!=SQLITE_OK && rc!=SQLITE_DONE ) return rc;
  rc = rebaseDropPlan(db);
  if( rc!=SQLITE_OK ) return rc;
  return rebaseCleanupAfterClaim(db, zOrigBranch, zWorkingBranch, 0);
}

static int rebaseAbortConflictedContinue(
  sqlite3 *db,
  const char *zOrigBranch,
  const char *zReturnBranch,
  const char *zWorkingBranch
){
  ChunkStore *cs = doltliteGetChunkStore(db);
  int rc = SQLITE_OK;
  int rc2;

  rc2 = doltliteClearSessionMergeState(db);
  rebaseKeepFirstError(&rc, rc2);
  if( zOrigBranch && zOrigBranch[0] ){
    rc2 = rebaseLoadBranchState(db, zOrigBranch, 1);
    rebaseKeepFirstError(&rc, rc2);
    rc2 = doltliteClearSessionRebaseState(db);
    rebaseKeepFirstError(&rc, rc2);
  }
  if( cs && zReturnBranch && zReturnBranch[0] ){
    rc2 = rebaseRestoreReturnBranchWorkingState(db, zReturnBranch);
    rebaseKeepFirstError(&rc, rc2);
  }
  if( cs && zWorkingBranch && zWorkingBranch[0] ){
    rc2 = doltliteMutateRefs(db, rebaseDeleteWorkingBranchRefs,
                             (void*)zWorkingBranch);
    rebaseKeepFirstError(&rc, rc2);
    rc2 = doltlitePersistWorkingSet(db);
    rebaseKeepFirstError(&rc, rc2);
  }
  return rc;
}

static void doltliteRebaseInteractiveStart(
  sqlite3_context *context,
  sqlite3 *db,
  const char *zUpstream,
  int keepEmpty
){
  RebaseStartSetup setup;
  u8 rebaseFlags = (u8)(WS_REBASE_FLAG_ACTIVE | WS_REBASE_FLAG_META_MIRROR
                        | (keepEmpty ? WS_REBASE_FLAG_EMPTY_KEEP : 0));
  const char *zFailMsg = 0;
  int rc;

  rc = rebasePrepareStart(db, context, zUpstream, 1, rebaseFlags, &setup);
  if( rc!=SQLITE_OK ) return;

  if( sqlite3FaultSim(960) ){
    rc = SQLITE_BUSY;
    goto fail;
  }
  rc = doltliteCheckoutBranchForRebase(db, setup.zWorking);
  if( rc!=SQLITE_OK ) goto fail;

  rc = rebaseCreateAndPopulatePlanTable(db, setup.aReplay, setup.nReplay);
  if( rc!=SQLITE_OK ){
    zFailMsg = "failed to create dolt_rebase table";
    goto fail;
  }

  rc = doltliteSetSessionRebaseState(db, rebaseFlags, &setup.origCat,
                                     &setup.headHash, setup.zOrig,
                                     setup.zReturnBranch);
  if( rc==SQLITE_OK ) rc = doltlitePersistWorkingSet(db);
  if( rc!=SQLITE_OK ) goto fail;
  rc = doltliteVcSealBranchStyleTxn(db);
  if( rc!=SQLITE_OK ) goto fail;
  sqlite3ExpirePreparedStatements(db, 0);
  sqlite3ResetAllSchemasOfConnection(db);

  {
    char *zMsg = sqlite3_mprintf(
      "interactive rebase started on branch %s; adjust the rebase plan "
      "in the dolt_rebase table, then continue rebasing by calling "
      "dolt_rebase('--continue')", setup.zWorking);
    rebaseStartSetupClear(&setup);
    if( zMsg ) sqlite3_result_text(context, zMsg, -1, sqlite3_free);
    else sqlite3_result_text(context, "interactive rebase started", -1, SQLITE_STATIC);
  }
  return;

fail:
  {
    int recoveryRc = rebaseDiscardWorkingBranch(db, setup.zOrig, setup.zWorking);
    if( recoveryRc!=SQLITE_OK ){
      rc = recoveryRc;
      zFailMsg = 0;
    }
  }
  rebaseStartSetupClear(&setup);
  if( zFailMsg ){
    doltliteVcResultErrorCode(context, db, zFailMsg, rc);
  }else{
    sqlite3_result_error_code(context, rc);
  }
}

/* Reopen of $db lands on the default branch; continue/abort must run on
** dolt_rebase_<orig> so replay CASes that tip, not feat. */
static int rebaseAdoptPersistedRebase(sqlite3_context *context, sqlite3 *db){
  const char *zCur;
  const char *zOrig = 0;
  char *zWorking = 0;
  u8 isRebasing = 0;
  int active = 0;
  int onWorking;
  int rc;

  zCur = doltliteGetSessionBranch(db);
  doltliteGetSessionRebaseState(db, &isRebasing, 0, 0, &zOrig, 0);
  if( isRebasing && zOrig && zOrig[0] ){
    zWorking = rebaseBuildWorkingBranchName(zOrig);
  }else if( zCur && zCur[0] ){
    zWorking = rebaseBuildWorkingBranchName(zCur);
  }else{
    return SQLITE_OK;
  }
  if( !zWorking ) return SQLITE_NOMEM;
  onWorking = zCur && sqlite3_stricmp(zCur, zWorking)==0;
  rc = doltliteBranchWorkingSetIsRebasing(db, zWorking, &active);
  /* Claim clears the blob before replay. An edit pause inside the open
  ** transaction puts the flag back in the session before COMMIT writes
  ** the blob, so this connection is still the rebase. */
  if( rc==SQLITE_OK && !active && !(isRebasing && onWorking) ){
    rc = SQLITE_DONE;
  }
  if( rc==SQLITE_OK
   && (!zCur || sqlite3_stricmp(zCur, zWorking)!=0) ){
    if( rebaseRejectAttachedBranch(context, db, zWorking) ){
      sqlite3_free(zWorking);
      return SQLITE_LOCKED;
    }
    rc = doltliteCheckoutPersistedRebase(db, zWorking);
  }
  if( rc==SQLITE_NOTFOUND ) rc = SQLITE_DONE;
  sqlite3_free(zWorking);
  return rc;
}

static int rebaseSessionIsPaused(sqlite3 *db){
  u8 flags = doltliteGetSessionRebaseFlags(db);
  return (flags & (WS_REBASE_FLAG_ACTIVE|WS_REBASE_FLAG_PAUSED))
      == (u8)(WS_REBASE_FLAG_ACTIVE|WS_REBASE_FLAG_PAUSED);
}

static int rebaseFormatConflictTables(sqlite3 *db, char **pzNames){
  sqlite3_stmt *pStmt = 0;
  sqlite3_str *pStr;
  int rc;
  int err;
  int n = 0;

  *pzNames = 0;
  rc = sqlite3_prepare_v2(db, "SELECT \"table\" FROM main.dolt_conflicts",
                          -1, &pStmt, 0);
  if( rc!=SQLITE_OK ) return rc;
  pStr = sqlite3_str_new(db);
  if( !pStr ){
    sqlite3_finalize(pStmt);
    return SQLITE_NOMEM;
  }
  while( (rc = sqlite3_step(pStmt))==SQLITE_ROW ){
    const char *z = (const char*)sqlite3_column_text(pStmt, 0);
    if( !z || !z[0] ) continue;
    if( n ) sqlite3_str_appendall(pStr, ", ");
    sqlite3_str_appendall(pStr, z);
    n++;
  }
  if( rc==SQLITE_DONE ) rc = SQLITE_OK;
  {
    int frc = sqlite3_finalize(pStmt);
    if( rc==SQLITE_OK ) rc = frc;
  }
  err = sqlite3_str_errcode(pStr);
  *pzNames = sqlite3_str_finish(pStr);
  if( rc!=SQLITE_OK ){
    sqlite3_free(*pzNames);
    *pzNames = 0;
    return rc;
  }
  if( err!=SQLITE_OK ) return err;
  if( !*pzNames ) *pzNames = sqlite3_mprintf("");
  return *pzNames ? SQLITE_OK : SQLITE_NOMEM;
}

static int rebaseHasUnstagedResolution(sqlite3 *db, int *pUnstaged){
  sqlite3_stmt *pStmt = 0;
  int rc;

  *pUnstaged = 0;
  rc = sqlite3_prepare_v2(db,
      "SELECT staged, status FROM main.dolt_status "
      "WHERE table_name<>'dolt_rebase'",
      -1, &pStmt, 0);
  if( rc!=SQLITE_OK ) return rc;
  while( (rc = sqlite3_step(pStmt))==SQLITE_ROW ){
    const char *zStatus = (const char*)sqlite3_column_text(pStmt, 1);
    int staged = sqlite3_column_int(pStmt, 0);
    if( zStatus
     && (sqlite3_stricmp(zStatus, "conflict")==0
      || sqlite3_stricmp(zStatus, "schema conflict")==0) ){
      continue;
    }
    if( !staged ){
      *pUnstaged = 1;
      break;
    }
  }
  if( rc==SQLITE_ROW || rc==SQLITE_DONE ) rc = SQLITE_OK;
  {
    int frc = sqlite3_finalize(pStmt);
    if( rc==SQLITE_OK ) rc = frc;
  }
  return rc;
}

/* Drop the conflicted working-set blob, then delete the temp branch and
** return the session to the pre-rebase branch. */
static int rebaseAbortPausedSession(sqlite3 *db){
  const char *zOrigConst = 0;
  const char *zReturnConst = 0;
  char *zOrig = 0;
  char *zReturn = 0;
  char *zWorking = 0;
  ProllyHash head;
  ProllyHash empty;
  DoltliteCommit c;
  RebaseAbortRefsCtx abortCtx;
  int rc;

  memset(&head, 0, sizeof(head));
  memset(&empty, 0, sizeof(empty));
  memset(&c, 0, sizeof(c));
  doltliteGetSessionRebaseState(db, 0, 0, 0, &zOrigConst, &zReturnConst);
  if( !zOrigConst || !zOrigConst[0] ) return SQLITE_ERROR;
  zOrig = sqlite3_mprintf("%s", zOrigConst);
  if( zReturnConst && zReturnConst[0] ){
    zReturn = sqlite3_mprintf("%s", zReturnConst);
    if( !zReturn ){
      sqlite3_free(zOrig);
      return SQLITE_NOMEM;
    }
  }
  zWorking = rebaseBuildWorkingBranchName(zOrig);
  if( !zOrig || !zWorking ){
    sqlite3_free(zOrig);
    sqlite3_free(zReturn);
    sqlite3_free(zWorking);
    return SQLITE_NOMEM;
  }

  doltliteGetSessionHead(db, &head);
  rc = doltliteLoadCommit(db, &head, &c);
  if( rc==SQLITE_OK ){
    rc = doltliteWriteBranchCleanWorkingState(
        db, zWorking, &c.catalogHash, &head);
  }
  doltliteCommitClear(&c);
  if( rc==SQLITE_OK ) rc = doltliteSetSessionConflictsCatalog(db, &empty);
  if( rc==SQLITE_OK ) rc = doltliteSetSessionPendingReplayCommit(db, 0);
  if( rc==SQLITE_OK ) rc = doltliteClearSessionMergeState(db);
  if( rc==SQLITE_OK ) rc = doltliteClearSessionRebaseState(db);
  if( rc==SQLITE_OK ){
    memset(&abortCtx, 0, sizeof(abortCtx));
    abortCtx.zOrigBranch = zOrig;
    abortCtx.zReturnBranch = zReturn;
    abortCtx.zWorkingBranch = zWorking;
    rc = doltliteMutateRefs(db, rebaseAbortLinearRefs, &abortCtx);
  }
  if( rc==SQLITE_OK ) rc = rebaseLoadBranchState(db, zOrig, 1);
  sqlite3_free(zOrig);
  sqlite3_free(zReturn);
  sqlite3_free(zWorking);
  return rc;
}

/* Commit what the user resolved for the paused step. Squash and fixup
** amend the commit before it, as the step itself would have. */
static int rebaseCommitResolvedStep(
  sqlite3 *db,
  sqlite3_context *context,
  const RebasePlanRow *pRow,
  int keepEmpty,
  int *pCommitted,
  int *pbErrReported
){
  ProllyHash cat;
  ProllyHash workingCat;
  ProllyHash headCat;
  ProllyHash curHead;
  ProllyHash newCommit;
  int rc;

  *pCommitted = 0;
  if( pbErrReported ) *pbErrReported = 0;
  memset(&cat, 0, sizeof(cat));
  memset(&workingCat, 0, sizeof(workingCat));
  memset(&headCat, 0, sizeof(headCat));
  memset(&curHead, 0, sizeof(curHead));
  memset(&newCommit, 0, sizeof(newCommit));
  rc = doltliteFlushCatalogToHash(db, &workingCat);
  if( rc!=SQLITE_OK ) return rc;
  rc = doltliteGetHeadCatalogHash(db, &headCat);
  if( rc!=SQLITE_OK ) return rc;
  doltliteGetSessionStaged(db, &cat);
  if( prollyHashIsEmpty(&cat) ){
    cat = headCat;
  }
  rc = rebaseStripPlanFromCatalog(db, &workingCat, &cat);
  if( rc!=SQLITE_OK ) return rc;
  if( prollyHashIsEmpty(&cat)
   || (!keepEmpty && prollyHashCompare(&cat, &headCat)==0) ){
    return SQLITE_OK;
  }
  rc = doltliteCommitValidateForeignKeyParents(db, context, &cat);
  if( rc!=SQLITE_OK ){
    if( pbErrReported ) *pbErrReported = 1;
    return rc;
  }
  doltliteGetSessionHead(db, &curHead);
  if( strcmp(pRow->zAction, "squash")==0
   || strcmp(pRow->zAction, "fixup")==0 ){
    DoltliteCommit prev, replay;
    memset(&prev, 0, sizeof(prev));
    memset(&replay, 0, sizeof(replay));
    rc = doltliteLoadCommit(db, &curHead, &prev);
    if( rc==SQLITE_OK && strcmp(pRow->zAction, "squash")==0 ){
      rc = doltliteLoadCommit(db, &pRow->commitHash, &replay);
    }
    if( rc==SQLITE_OK ){
      rc = rebaseAmendStep(db, &curHead, &cat, &workingCat, &prev,
          strcmp(pRow->zAction, "squash")==0
            ? (replay.zMessage ? replay.zMessage : "") : 0);
    }
    doltliteCommitClear(&prev);
    doltliteCommitClear(&replay);
    if( rc==SQLITE_OK ) *pCommitted = 1;
    return rc;
  }
  {
    DoltliteCommit replayC;
    const char *zMsg = pRow->zCommitMessage;
    memset(&replayC, 0, sizeof(replayC));
    if( !prollyHashIsEmpty(&pRow->commitHash) ){
      rc = doltliteLoadCommit(db, &pRow->commitHash, &replayC);
      if( rc!=SQLITE_OK ){
        doltliteCommitClear(&replayC);
        return rc;
      }
      zMsg = replayC.zMessage;
      if( pRow->zAction && strcmp(pRow->zAction, "reword")==0
       && pRow->zCommitMessage && pRow->zCommitMessage[0] ){
        zMsg = pRow->zCommitMessage;
      }
    }
    rc = doltliteCreateAndStoreCommit(
        db, &curHead, &cat, zMsg ? zMsg : "",
        0, 0, 0, 0, &newCommit);
    doltliteCommitClear(&replayC);
  }
  if( rc!=SQLITE_OK ) return rc;
  rc = rebaseAdvanceWorkingBranch(db, &curHead, &newCommit, &cat, &workingCat);
  if( rc==SQLITE_OK ) *pCommitted = 1;
  return rc;
}

/* The edited step is no longer in the plan. Commit staged work as a new
** commit with that step's message, then let continue replay the rest.
** A clean tree, including one just amended, commits nothing. */
static int rebaseCommitEditedStaged(
  sqlite3 *db,
  sqlite3_context *context,
  int *pbErrReported
){
  DoltliteCommit src;
  RebasePlanRow row;
  ProllyHash srcHash;
  ProllyHash curHead;
  int committed = 0;
  int rc;

  if( pbErrReported ) *pbErrReported = 0;
  memset(&src, 0, sizeof(src));
  memset(&row, 0, sizeof(row));
  memset(&srcHash, 0, sizeof(srcHash));
  memset(&curHead, 0, sizeof(curHead));
  doltliteGetSessionRebaseEditCommit(db, &srcHash);
  if( prollyHashIsEmpty(&srcHash) ){
    doltliteGetSessionHead(db, &srcHash);
  }
  rc = doltliteLoadCommit(db, &srcHash, &src);
  if( rc!=SQLITE_OK ){
    doltliteCommitClear(&src);
    doltliteGetSessionHead(db, &curHead);
    if( prollyHashCompare(&curHead, &srcHash)==0 ) return rc;
    rc = doltliteLoadCommit(db, &curHead, &src);
    if( rc!=SQLITE_OK ){
      doltliteCommitClear(&src);
      return rc;
    }
  }
  row.zAction = "pick";
  row.zCommitMessage = src.zMessage ? src.zMessage : "";
  rc = rebaseCommitResolvedStep(db, context, &row, 0, &committed, pbErrReported);
  doltliteCommitClear(&src);
  (void)committed;
  return rc;
}

static void rebaseResultSuccess(
  sqlite3_context *context,
  const char *zOrigBranch
){
  char *zMsg = sqlite3_mprintf(
      "Successfully rebased and updated refs/heads/%s", zOrigBranch);
  if( zMsg ) sqlite3_result_text(context, zMsg, -1, sqlite3_free);
  else sqlite3_result_text(context, "Successfully rebased", -1, SQLITE_STATIC);
}

static int rebaseCheckContinueClean(
  sqlite3 *db,
  sqlite3_context *context,
  int bCheckUnstaged
){
  int rc;

  if( doltliteSessionHasUnresolvedConflicts(db) ){
    char *zNames = 0;
    char *zErr = 0;
    rc = rebaseFormatConflictTables(db, &zNames);
    if( rc!=SQLITE_OK ){
      sqlite3_result_error_code(context, rc);
      return rc;
    }
    zErr = sqlite3_mprintf(
        "conflicts detected in tables %s; resolve conflicts before "
        "continuing the rebase",
        (zNames && zNames[0]) ? zNames : "?");
    sqlite3_free(zNames);
    if( zErr ){
      sqlite3_result_error(context, zErr, -1);
      sqlite3_free(zErr);
    }else{
      sqlite3_result_error_nomem(context);
    }
    return SQLITE_ERROR;
  }

  if( doltliteSessionHasConstraintViolations(db) ){
    sqlite3_result_error(context,
        "constraint violations remain; resolve them and remove them from "
        "the dolt_constraint_violations_<table> tables before continuing "
        "the rebase", -1);
    return SQLITE_ERROR;
  }

  if( bCheckUnstaged ){
    int unstaged = 0;
    rc = rebaseHasUnstagedResolution(db, &unstaged);
    if( rc!=SQLITE_OK ){
      sqlite3_result_error_code(context, rc);
      return rc;
    }
    if( unstaged ){
      sqlite3_result_error(context,
          "cannot continue a rebase with unstaged changes. "
          "Use dolt_add() to stage tables and then continue the rebase",
          -1);
      return SQLITE_ERROR;
    }
  }
  return SQLITE_OK;
}

static int rebaseCheckContinueCleanAndLoadPlan(
  sqlite3 *db,
  sqlite3_context *context,
  int bPaused,
  int bCheckUnstaged,
  const char *zWorking,
  const char *zPrevBranch,
  int seenAnchor,
  RebasePlanRow **paPlan,
  int *pnPlan,
  int *pbErrReported
){
  char *zPlanErr = 0;
  int rc;

  *paPlan = 0;
  *pnPlan = 0;
  if( pbErrReported ) *pbErrReported = 0;

  if( bPaused ){
    rc = rebaseCheckContinueClean(db, context, bCheckUnstaged);
    if( rc!=SQLITE_OK ){
      if( pbErrReported ) *pbErrReported = 1;
      return rc;
    }
  }else{
    (void)sqlite3_exec(db, "SELECT 1 FROM main.dolt_rebase LIMIT 0", 0, 0, 0);
  }

  rc = doltliteValidateRebasePlanTable(db, &zPlanErr);
  if( rc!=SQLITE_OK ){
    if( !bPaused && rc==SQLITE_NOTFOUND ){
      /* A rebase without a plan (an interrupted start or a non-interactive
      ** leftover) can only be aborted; leave the session where it was. */
      char *zMsg = sqlite3_mprintf("rebase on %s has no plan to continue; "
          "run dolt_rebase('--abort') to discard it", zWorking);
      if( zPrevBranch
       && sqlite3_stricmp(zPrevBranch, doltliteGetSessionBranch(db))!=0 ){
        (void)doltliteCheckoutBranchForRebase(db, zPrevBranch);
      }
      if( zMsg ){
        sqlite3_result_error(context, zMsg, -1);
        sqlite3_free(zMsg);
      }else{
        sqlite3_result_error_nomem(context);
      }
    }else if( zPlanErr ){
      sqlite3_result_error(context, zPlanErr, -1);
    }else{
      sqlite3_result_error_code(context, rc);
    }
    sqlite3_free(zPlanErr);
    if( pbErrReported ) *pbErrReported = 1;
    return rc;
  }

  rc = rebaseReadPlan(db, paPlan, pnPlan);
  if( rc!=SQLITE_OK ){
    if( rc==SQLITE_CONSTRAINT_NOTNULL ){
      sqlite3_result_error(context,
        "dolt_rebase.commit_message must not be NULL", -1);
      if( pbErrReported ) *pbErrReported = 1;
    }else if( rc==SQLITE_CONSTRAINT_DATATYPE ){
      sqlite3_result_error(context,
        "dolt_rebase.rebase_order must be a number", -1);
      if( pbErrReported ) *pbErrReported = 1;
    }else if( bPaused ){
      sqlite3_result_error_code(context, rc);
      if( pbErrReported ) *pbErrReported = 1;
    }
    return rc;
  }

  if( bPaused && *pnPlan==0 ){
    int dirty = 0;
    rc = rebaseHasUncommittedChanges(db, &dirty);
    if( rc!=SQLITE_OK ){
      sqlite3_result_error_code(context, rc);
    }else if( dirty ){
      sqlite3_result_error(context,
        "cannot continue a paused rebase with an empty plan while staged "
        "changes remain", -1);
      rc = SQLITE_ERROR;
    }
  }else{
    rc = rebaseValidatePlan(db, context, *paPlan, *pnPlan, seenAnchor, bPaused);
  }
  if( rc==SQLITE_OK && !bPaused ){
    rc = rebaseCheckContinueClean(db, context, bCheckUnstaged);
  }
  if( rc!=SQLITE_OK ){
    rebaseFreePlan(*paPlan, *pnPlan);
    *paPlan = 0;
    *pnPlan = 0;
    if( pbErrReported ) *pbErrReported = 1;
    return rc;
  }
  return SQLITE_OK;
}

static int rebaseFinishPaused(
  sqlite3 *db,
  const char *zOrig,
  const char *zReturn,
  const char *zWorking
){
  ProllyHash expectedOrig;
  ProllyHash expectedOrigCat;
  ProllyHash curHead;
  ProllyHash curCat;
  ProllyHash empty;
  int rc;

  memset(&expectedOrig, 0, sizeof(expectedOrig));
  memset(&expectedOrigCat, 0, sizeof(expectedOrigCat));
  memset(&curHead, 0, sizeof(curHead));
  memset(&curCat, 0, sizeof(curCat));
  memset(&empty, 0, sizeof(empty));
  doltliteGetSessionRebaseState(db, 0, &expectedOrigCat, &expectedOrig, 0, 0);
  doltliteGetSessionHead(db, &curHead);
  rc = doltliteFlushCatalogToHash(db, &curCat);
  if( rc!=SQLITE_OK ) return rc;
  rc = doltliteWriteBranchCleanWorkingState(db, zWorking, &curCat, &curHead);
  if( rc!=SQLITE_OK ) return rc;

  rc = rebaseMutateFinalizeRefs(
      db, zOrig, zReturn, zWorking,
      &expectedOrig, &expectedOrigCat, &curHead, &curCat, 1);
  if( rc!=SQLITE_OK ) return rc;
  rc = doltliteSetSessionConflictsCatalog(db, &empty);
  if( rc==SQLITE_OK ) rc = doltliteSetSessionPendingReplayCommit(db, 0);
  if( rc==SQLITE_OK ) rc = doltliteClearSessionRebaseState(db);
  if( rc==SQLITE_OK ) rc = rebaseLoadBranchState(db, zOrig, 1);
  if( rc!=SQLITE_OK ) return rc;
  return doltliteVcSealEnclosingTxn(db);
}

static void doltliteRebasePausedAbort(
  sqlite3_context *context,
  sqlite3 *db
){
  const char *zOrigConst = 0;
  int rc;
  doltliteGetSessionRebaseState(db, 0, 0, 0, &zOrigConst, 0);
  if( rebaseRejectAttachedBranch(context, db, zOrigConst) ) return;
  rc = rebaseAbortPausedSession(db);
  if( rc!=SQLITE_OK ){
    rebaseResultRecoveryFailure(context, rc);
  }else{
    sqlite3_result_text(context,
        "Interactive rebase aborted", -1, SQLITE_STATIC);
  }
}

/* Copy the active session's rebase identity (orig, return, working branch
** names and optional pre-rebase hashes) before replay/claim can clear the
** session strings, and reject an orig branch that is ATTACHed. Reports the
** SQL error on context and returns non-OK on failure. */
static int rebaseCopySessionContext(
  sqlite3_context *context,
  sqlite3 *db,
  int bRequireActive,
  ProllyHash *pPreRebaseCat,
  ProllyHash *pExpectedOrigHead,
  char **pzOrig,
  char **pzReturn,
  char **pzWorking
){
  u8 isRebasing = 0;
  const char *zOrigConst = 0;
  const char *zReturnConst = 0;
  char *zOrig = 0;
  char *zReturn = 0;
  char *zWorking = 0;

  *pzOrig = 0;
  *pzReturn = 0;
  *pzWorking = 0;
  doltliteGetSessionRebaseState(db, bRequireActive ? &isRebasing : 0,
                                pPreRebaseCat, pExpectedOrigHead,
                                &zOrigConst, &zReturnConst);
  if( (bRequireActive && !isRebasing)
   || !zOrigConst || (!bRequireActive && !zOrigConst[0])
   || !zReturnConst || (!bRequireActive && !zReturnConst[0]) ){
    sqlite3_result_error(context, "no rebase in progress", -1);
    return SQLITE_ERROR;
  }
  zOrig = sqlite3_mprintf("%s", zOrigConst);
  zReturn = sqlite3_mprintf("%s", zReturnConst);
  zWorking = rebaseBuildWorkingBranchName(zOrigConst);
  if( !zOrig || !zReturn || !zWorking ){
    sqlite3_free(zOrig);
    sqlite3_free(zReturn);
    sqlite3_free(zWorking);
    sqlite3_result_error_nomem(context);
    return SQLITE_NOMEM;
  }
  if( rebaseRejectAttachedBranch(context, db, zOrig) ){
    sqlite3_free(zOrig);
    sqlite3_free(zReturn);
    sqlite3_free(zWorking);
    return SQLITE_ERROR;
  }
  *pzOrig = zOrig;
  *pzReturn = zReturn;
  *pzWorking = zWorking;
  return SQLITE_OK;
}

static void rebaseReportAbortOutcome(
  sqlite3_context *context,
  sqlite3 *db,
  int recoveryRc,
  int rc,
  int bConflict,
  const char *zDetail
){
  if( recoveryRc!=SQLITE_OK ){
    rebaseResultRecoveryFailure(context, recoveryRc);
    return;
  }
  doltliteCommandKeepEffects(db);
  if( bConflict ){
    doltliteVcResultErrorCode(context, db,
        "data conflicts from rebase — rebase has been aborted", rc);
  }else if( zDetail ){
    char *zMsg = sqlite3_mprintf(
        "rebase failed — %s — branch restored to pre-rebase state", zDetail);
    if( zMsg ){
      doltliteVcResultErrorCode(context, db, zMsg, rc);
      sqlite3_free(zMsg);
    }else{
      sqlite3_result_error_nomem(context);
    }
  }else{
    doltliteVcResultErrorCode(context, db,
        "rebase failed — branch restored to pre-rebase state", rc);
  }
}

static void doltliteRebasePausedContinue(
  sqlite3_context *context,
  sqlite3 *db
){
  char *zPauseOrig = 0;
  char *zPauseReturn = 0;
  char *zWorking = 0;
  RebasePlanRow *aPlan = 0;
  int nPlan = 0;
  int bDropped = 0;
  int committed = 0;
  int pausedAgain = 0;
  int bConflict = 0;
  int keepEmpty = 0;
  int hasReplayedCommit = 0;
  int rc;
  ProllyHash pauseCat;
  ProllyHash pauseHead;

  memset(&pauseCat, 0, sizeof(pauseCat));
  memset(&pauseHead, 0, sizeof(pauseHead));
  if( rebaseCopySessionContext(context, db, 0, &pauseCat, &pauseHead,
                               &zPauseOrig, &zPauseReturn, &zWorking)!=SQLITE_OK ){
    goto done;
  }

  rc = rebaseCheckContinueCleanAndLoadPlan(
      db, context, 1, 1, zWorking, 0, 0, &aPlan, &nPlan, 0);
  if( rc!=SQLITE_OK ) goto done;

  keepEmpty = (doltliteGetSessionRebaseFlags(db) & WS_REBASE_FLAG_EMPTY_KEEP)!=0;

  {
    int bErrReported = 0;
    rc = rebaseDropPlan(db);
    if( rc==SQLITE_OK ) bDropped = 1;
    if( rc==SQLITE_OK && nPlan>0 ){
      rc = rebaseCommitResolvedStep(db, context, &aPlan[0], keepEmpty,
                                    &committed, &bErrReported);
    }
    if( rc!=SQLITE_OK ){
      if( bDropped ) (void)rebaseWritePlanRows(db, aPlan, nPlan);
      if( !bErrReported ) sqlite3_result_error_code(context, rc);
      goto done;
    }
  }

  if( nPlan>0 && committed
   && aPlan[0].zAction && strcmp(aPlan[0].zAction, "edit")==0 ){
    rc = rebaseEnterEditPause(
        db, context, aPlan + 1, nPlan - 1, &aPlan[0],
        &pauseCat, &pauseHead, zPauseOrig, zPauseReturn, keepEmpty);
    if( rc!=SQLITE_OK ) goto abort_paused;
    goto done;
  }

  hasReplayedCommit = committed
      || (nPlan>0 && (strcmp(aPlan[0].zAction, "squash")==0
                   || strcmp(aPlan[0].zAction, "fixup")==0));

  rc = rebaseReplayPlanLoop(
      db, context, aPlan, nPlan>0 ? 1 : 0, nPlan,
      keepEmpty, hasReplayedCommit, 1,
      &pauseCat, &pauseHead, zPauseOrig, zPauseReturn,
      0, &pausedAgain, &bConflict);
  if( pausedAgain ) goto done;
  if( bConflict || rc!=SQLITE_OK ) goto abort_paused;

  rc = rebaseFinishPaused(db, zPauseOrig, zPauseReturn, zWorking);
  if( rc!=SQLITE_OK ){
    if( rebaseSessionIsPaused(db) ){
      (void)rebaseWritePlanRows(db, 0, 0);
    }
    sqlite3_result_error_code(context, rc);
    goto done;
  }
  rebaseResultSuccess(context, zPauseOrig);
  goto done;

abort_paused:
  rebaseReportAbortOutcome(context, db, rebaseAbortPausedSession(db),
                           bConflict ? SQLITE_CONSTRAINT : rc, bConflict, 0);

done:
  rebaseFreePlan(aPlan, nPlan);
  sqlite3_free(zPauseOrig);
  sqlite3_free(zPauseReturn);
  sqlite3_free(zWorking);
}

static int rebaseFinishAbortCleanup(
  sqlite3 *db,
  const char *zOrigBranch,
  const char *zReturnBranch,
  const char *zWorkingBranch,
  int *pOrigMissing
){
  int rc = rebaseCleanupAfterClaim(db, zOrigBranch, zWorkingBranch, pOrigMissing);
  int rc2;
  if( zReturnBranch && zReturnBranch[0] ){
    rc2 = rebaseRestoreReturnBranchWorkingState(db, zReturnBranch);
    rebaseKeepFirstError(&rc, rc2);
  }
  rc2 = doltlitePersistWorkingSet(db);
  rebaseKeepFirstError(&rc, rc2);
  rc2 = doltliteVcSealBranchStyleTxn(db);
  rebaseKeepFirstError(&rc, rc2);
  return rc;
}

/* A --continue that died after its claim left the working branch with its
** flags clear and nothing else will ever finish or discard it. A live
** continue holds the graph lock this command holds, so a claim seen here
** was abandoned. DONE when there is nothing to recover. */
static int rebaseAbortAbandonedClaim(sqlite3 *db){
  char *zWorking = 0;
  char *zOrig = 0;
  char *zReturn = 0;
  u8 flags = 0;
  int claimed = 0;
  int origMissing = 0;
  int rc;

  rc = rebaseSessionWorkingNames(db, &zWorking, &zOrig);
  if( rc==SQLITE_OK && zWorking ){
    rc = rebaseWorkingBranchClaimed(db, zWorking, zOrig, &claimed);
  }
  if( rc!=SQLITE_OK || !claimed ) goto abandon_done;
  {
    char *zField = 0;
    rc = doltliteBranchWorkingSetRebaseOrig(db, zWorking, &flags, &zField,
                                            &zReturn);
    sqlite3_free(zField);
  }
  if( rc!=SQLITE_OK ) goto abandon_done;
  rc = rebaseFinishAbortCleanup(db, zOrig, zReturn, zWorking, &origMissing);

abandon_done:
  sqlite3_free(zWorking);
  sqlite3_free(zOrig);
  sqlite3_free(zReturn);
  if( rc==SQLITE_OK && !claimed ) rc = SQLITE_DONE;
  return rc;
}

static void doltliteRebaseInteractiveAbort(
  sqlite3_context *context,
  sqlite3 *db
){
  char *zReturnBranch = 0;
  char *zOrigBranch = 0;
  char *zWorking = 0;
  int rc;
  int origMissing = 0;

  if( rebaseSessionIsPaused(db) ){
    doltliteRebasePausedAbort(context, db);
    return;
  }

  rc = rebaseAdoptPersistedRebase(context, db);
  if( rc==SQLITE_LOCKED ) return;
  if( rc==SQLITE_DONE ){
    rc = rebaseAbortAbandonedClaim(db);
    if( rc==SQLITE_OK ){
      sqlite3_result_text(context, "Interactive rebase aborted", -1,
                          SQLITE_STATIC);
    }else if( rc==SQLITE_DONE ){
      sqlite3_result_error(context, "no rebase in progress", -1);
    }else{
      rebaseResultRecoveryFailure(context, rc);
    }
    return;
  }
  if( rc!=SQLITE_OK ){
    sqlite3_result_error_code(context, rc);
    return;
  }
  if( rebaseCopySessionContext(context, db, 1, 0, 0,
                               &zOrigBranch, &zReturnBranch, &zWorking)!=SQLITE_OK ){
    goto done;
  }

  /* Names before claim clears session rebase state. */
  rc = rebaseClaimActiveEnd(db, zWorking);
  if( rc==SQLITE_DONE ){
    sqlite3_result_error(context, "no rebase in progress", -1);
    goto done;
  }
  /* Only claim returns DONE when a durable read showed isRebasing clear.
  ** Any other error is recovery failure. */
  if( rc==SQLITE_OK ) rc = rebaseDropPlan(db);
  if( rc==SQLITE_OK ){
    rc = rebaseFinishAbortCleanup(
        db, zOrigBranch, zReturnBranch, zWorking, &origMissing);
  }
  if( rc!=SQLITE_OK ){
    rebaseResultRecoveryFailure(context, rc);
    goto done;
  }

  if( origMissing ){
    char *zErr = sqlite3_mprintf(
        "branch not found: %s; interactive rebase aborted", zOrigBranch);
    doltliteCommandKeepEffects(db);
    if( zErr ) sqlite3_result_error(context, zErr, -1);
    else sqlite3_result_error_nomem(context);
    sqlite3_free(zErr);
  }else{
    sqlite3_result_text(context, "Interactive rebase aborted", -1, SQLITE_STATIC);
  }

done:
  sqlite3_free(zReturnBranch);
  sqlite3_free(zWorking);
  sqlite3_free(zOrigBranch);
}

static int rebasePrepareContinueEditAndClaim(
  sqlite3 *db,
  sqlite3_context *context,
  const char *zWorking,
  const RebasePlanRow *aPlan,
  int nPlan,
  int wasEdit,
  ProllyHash *pPreReplayHead,
  ProllyHash *pPreReplayCat,
  int *pbPlanDropped,
  int *pbErrReported
){
  int bEditPlanDropped = 0;
  int dirty = 0;
  int rc;

  *pbPlanDropped = 0;
  *pbErrReported = 0;
  if( wasEdit ){
    int bEditErrReported = 0;
    /* Drop the plan before the commit so the new commit does not contain
    ** dolt_rebase. Replay still has aPlan. Put the plan back on failure. */
    rc = rebaseDropPlan(db);
    if( rc!=SQLITE_OK ){
      sqlite3_result_error_code(context, rc);
      *pbErrReported = 1;
      return rc;
    }
    bEditPlanDropped = 1;
    rc = rebaseCommitEditedStaged(db, context, &bEditErrReported);
    if( rc!=SQLITE_OK ){
      (void)rebaseWritePlanRows(db, aPlan, nPlan);
      if( !bEditErrReported ){
        sqlite3_result_error_code(context, rc);
      }
      *pbErrReported = 1;
      return rc;
    }
  }

  rc = rebaseHasUncommittedChanges(db, &dirty);
  if( rc!=SQLITE_OK ){
    if( bEditPlanDropped ) (void)rebaseWritePlanRows(db, aPlan, nPlan);
    sqlite3_result_error_code(context, rc);
    *pbErrReported = 1;
    return rc;
  }
  if( dirty ){
    if( bEditPlanDropped ) (void)rebaseWritePlanRows(db, aPlan, nPlan);
    sqlite3_result_error(context,
      "cannot start a rebase with uncommitted changes", -1);
    *pbErrReported = 1;
    return SQLITE_ERROR;
  }

  /* Claim before replay so a concurrent --abort loses with "no rebase
  ** in progress" rather than both failing mid-recovery. */
  rc = rebaseClaimActiveEnd(db, zWorking);
  if( rc==SQLITE_DONE ){
    sqlite3_result_error(context, "no rebase in progress", -1);
    *pbErrReported = 1;
    return rc;
  }
  if( rc!=SQLITE_OK ){
    if( bEditPlanDropped ) (void)rebaseWritePlanRows(db, aPlan, nPlan);
    return rc;
  }
  *pbPlanDropped = 1;

  /* Peer may still read main.dolt_rebase; a transient lock on DROP must
  ** not abort a claimed rebase. rebaseCleanupAfterClaim drops it this way. */
  rc = rebaseDropPlan(db);
  if( rc!=SQLITE_OK ) return rc;

  /* Seal savepoints and enclosing BEGIN: replay constraint detection needs
  ** claim/plan-drop committed. Releasing savepoints alone leaves BEGIN open. */
  rc = doltliteVcSealActiveSavepoints(db);
  if( rc==SQLITE_OK ) rc = doltliteVcSealBranchStyleTxn(db);
  if( rc==SQLITE_OK ) rc = doltliteEnsureWriteTxnAndSavepoints(db);
  if( rc==SQLITE_OK ) rc = rebaseRefreshWorkingRefs(db);
  if( rc==SQLITE_OK ) rc = doltliteFlushCatalogToHash(db, pPreReplayCat);
  if( rc!=SQLITE_OK ) return rc;
  doltliteGetSessionHead(db, pPreReplayHead);
  return SQLITE_OK;
}

static int rebaseFinishInteractiveContinue(
  sqlite3 *db,
  const char *zOrigBranch,
  const char *zReturnBranch,
  char *zWorking,
  const ProllyHash *pCurCat
){
  int rc;
  /* Claim already cleared durable isRebasing; finish checkout, working-branch
  ** delete, and return-branch restore. The working branch keeps the claim's
  ** fields until it is deleted, so a crash before then is still abortable. */
  rc = doltlitePersistWorkingSet(db);
  if( rc==SQLITE_OK && sqlite3FaultSim(965) ) rc = SQLITE_IOERR;
  if( rc!=SQLITE_OK ) return rc;

  /* pCurCat is the flushed catalog just persisted; do not re-serialize the
  ** discarded branch while schema is transitional. */
  rc = doltliteCheckoutBranchForRebaseWithOldCatalog(db, zOrigBranch, pCurCat);
  if( rc==SQLITE_OK ){
    rc = doltliteMutateRefs(db, rebaseDeleteWorkingBranchRefs, zWorking);
  }
  if( rc==SQLITE_OK ){
    rc = rebaseRestoreReturnBranchWorkingState(db, zReturnBranch);
  }
  if( rc==SQLITE_OK ) rc = doltlitePersistWorkingSet(db);
  if( rc==SQLITE_OK ) rc = doltliteVcSealBranchStyleTxn(db);
  return rc;
}

static void rebaseHandleContinueAbortError(
  sqlite3_context *context,
  sqlite3 *db,
  ChunkStore *cs,
  const char *zOrigBranch,
  const char *zReturnBranch,
  const char *zWorking,
  const char *zReplayErr,
  int bPlanDropped,
  int rc
){
  int recoveryRc;
  if( !bPlanDropped ){
    int rebaseActive = 1;
    int stateRc = zWorking ?
        rebaseReadActive(db, zWorking, &rebaseActive) : SQLITE_MISUSE;
    if( (stateRc==SQLITE_OK && !rebaseActive) || rc==SQLITE_NOTFOUND ){
      sqlite3_result_error(context, "no rebase in progress", -1);
    }else{
      doltliteVcResultErrorCode(context, db, "rebase failed", rc);
    }
    return;
  }
  recoveryRc = rebaseCleanupAfterClaim(
      db, zOrigBranch ? zOrigBranch : "main", zWorking, 0);
  if( cs && zReturnBranch && zReturnBranch[0] ){
    int rc2 = rebaseRestoreReturnBranchWorkingState(db, zReturnBranch);
    rebaseKeepFirstError(&recoveryRc, rc2);
  }
  rebaseReportAbortOutcome(context, db, recoveryRc, rc, 0, zReplayErr);
}

static void doltliteRebaseInteractiveContinue(
  sqlite3_context *context,
  sqlite3 *db
){
  ChunkStore *cs = doltliteGetChunkStore(db);
  char *zReturnBranch = 0;
  char *zOrigBranch = 0;
  char *zWorking = 0;
  RebasePlanRow *aPlan = 0;
  int nPlan = 0;
  int rc;
  int recoveryRc;
  int bPlanDropped = 0;
  int bErrReported = 0;
  int bPaused = 0;
  int bConflict = 0;
  int keepEmpty = 0;
  int wasEdit = 0;
  ProllyHash curCat;
  ProllyHash curHead;
  ProllyHash preReplayHead;
  ProllyHash preReplayCat;
  ProllyHash savedEditCommit;
  ProllyHash expectedOrigHead;
  ProllyHash preRebaseCat;
  char *zReplayErr = 0;
  char *zPrevBranch = 0;

  if( rebaseSessionIsPaused(db) ){
    doltliteRebasePausedContinue(context, db);
    return;
  }

  memset(&curCat, 0, sizeof(curCat));
  memset(&curHead, 0, sizeof(curHead));
  memset(&preReplayHead, 0, sizeof(preReplayHead));
  memset(&preReplayCat, 0, sizeof(preReplayCat));
  memset(&savedEditCommit, 0, sizeof(savedEditCommit));
  memset(&expectedOrigHead, 0, sizeof(expectedOrigHead));
  memset(&preRebaseCat, 0, sizeof(preRebaseCat));

  zPrevBranch = sqlite3_mprintf("%s", doltliteGetSessionBranch(db));
  if( !zPrevBranch ){
    sqlite3_result_error_nomem(context);
    return;
  }
  rc = rebaseAdoptPersistedRebase(context, db);
  if( rc==SQLITE_LOCKED ) goto abort_err_silent;
  if( rc==SQLITE_DONE ){
    sqlite3_result_error(context, "no rebase in progress", -1);
    goto abort_err_silent;
  }
  if( rc!=SQLITE_OK ){
    sqlite3_result_error_code(context, rc);
    goto abort_err_silent;
  }
  if( rebaseSessionIsPaused(db) ){
    sqlite3_free(zPrevBranch);
    doltliteRebasePausedContinue(context, db);
    return;
  }
  if( rebaseCopySessionContext(context, db, 1, &preRebaseCat, &expectedOrigHead,
                               &zOrigBranch, &zReturnBranch, &zWorking)!=SQLITE_OK ){
    goto abort_err_silent;
  }
  keepEmpty = (doltliteGetSessionRebaseFlags(db) & WS_REBASE_FLAG_EMPTY_KEEP)!=0;
  wasEdit = (doltliteGetSessionRebaseFlags(db) & WS_REBASE_FLAG_EDIT)!=0;
  if( wasEdit ) doltliteGetSessionRebaseEditCommit(db, &savedEditCommit);

  rc = rebaseCheckContinueCleanAndLoadPlan(
      db, context, 0, wasEdit, zWorking, zPrevBranch, wasEdit,
      &aPlan, &nPlan, &bErrReported);
  if( rc!=SQLITE_OK ){
    if( bErrReported ) goto abort_err_silent;
    goto abort_err;
  }
  sqlite3_free(zPrevBranch);
  zPrevBranch = 0;

  rc = rebasePrepareContinueEditAndClaim(
      db, context, zWorking, aPlan, nPlan, wasEdit,
      &preReplayHead, &preReplayCat, &bPlanDropped, &bErrReported);
  if( rc!=SQLITE_OK ){
    if( bErrReported ) goto abort_err_silent;
    goto abort_err;
  }

  rc = rebaseReplayPlanLoop(
      db, context, aPlan, 0, nPlan,
      keepEmpty, wasEdit ? 1 : 0, 0,
      &preRebaseCat, &expectedOrigHead, zOrigBranch, zReturnBranch,
      &zReplayErr, &bPaused, &bConflict);
  if( bPaused ) goto abort_err_silent;
  if( bConflict ) goto abort_err_conflict;
  if( rc==SQLITE_BUSY ) goto abort_err_cas;
  if( rc!=SQLITE_OK ) goto abort_err;

  doltliteGetSessionHead(db, &curHead);
  rc = doltliteFlushCatalogToHash(db, &curCat);
  if( rc!=SQLITE_OK ) goto abort_err;

  rc = rebaseMutateFinalizeRefs(
      db, zOrigBranch, 0, zWorking,
      &expectedOrigHead, &preRebaseCat, &curHead, &curCat, 0);
  if( rc==SQLITE_BUSY ) goto abort_err_cas;
  if( rc!=SQLITE_OK ) goto abort_err;

  rc = rebaseFinishInteractiveContinue(
      db, zOrigBranch, zReturnBranch, zWorking, &curCat);
  if( rc!=SQLITE_OK ){
    /* The original branch already names the rebased commits, so the abort
    ** cleanup would delete the working branch while reporting a restore that
    ** did not happen. Leave it: a command transaction discards the whole
    ** --continue, and otherwise the working branch keeps the claim to abort. */
    doltliteVcResultErrorCode(context, db,
      "rebase failed while finishing; the rebase is still in progress", rc);
    goto abort_err_silent;
  }

  rebaseResultSuccess(context, zOrigBranch);
  goto abort_err_silent;

abort_err_conflict:
  recoveryRc = rebaseAbortConflictedContinue(
      db, zOrigBranch, zReturnBranch, zWorking);
  if( !db->autoCommit
   && doltliteVcTxnMode(db)==DOLTLITE_VC_TXN_AUTOCOMMIT_LIKE ){
    (void)sqlite3_exec(db, "COMMIT", 0, 0, 0);
  }
  rebaseReportAbortOutcome(context, db, recoveryRc, rc, 1, 0);
  goto abort_err_silent;

abort_err_cas:
  recoveryRc = rebaseRestoreInProgress(
      db, zWorking, &preReplayHead, &preReplayCat,
      aPlan, nPlan, &preRebaseCat, &expectedOrigHead,
      zOrigBranch, zReturnBranch, keepEmpty, wasEdit, &savedEditCommit);
  if( recoveryRc!=SQLITE_OK ){
    rebaseResultRecoveryFailure(context, recoveryRc);
  }else{
    char *zMsg = sqlite3_mprintf(
        "rebase aborted due to changes in branch %s",
        zOrigBranch ? zOrigBranch : "main");
    if( zMsg ){
      doltliteVcResultErrorCode(context, db, zMsg, rc);
      sqlite3_free(zMsg);
    }else{
      doltliteVcResultErrorCode(context, db,
        "rebase aborted due to changes in the source branch", SQLITE_NOMEM);
    }
  }
  goto abort_err_silent;

abort_err:
  rebaseHandleContinueAbortError(
      context, db, cs, zOrigBranch, zReturnBranch, zWorking,
      zReplayErr, bPlanDropped, rc);

abort_err_silent:
  sqlite3_free(zPrevBranch);
  rebaseFreePlan(aPlan, nPlan);
  sqlite3_free(zReplayErr);
  sqlite3_free(zOrigBranch);
  sqlite3_free(zReturnBranch);
  sqlite3_free(zWorking);
}

static void doltliteRebaseFunc(
  sqlite3_context *context,
  int argc,
  sqlite3_value **argv
){
  sqlite3 *db = sqlite3_context_db_handle(context);
  ChunkStore *cs = doltliteGetChunkStore(db);
  DoltliteCmdArgs args;
  const char *zArg0 = 0;
  const char *zEmpty = 0;
  int isAbort = 0, isContinue = 0, isInteractive = 0;
  int keepEmpty = 0;
  DoltliteCmdOption aOption[] = {
    { "abort", 0, DOLTLITE_CMD_OPTION_FLAG, &isAbort, 0 },
    { "continue", 0, DOLTLITE_CMD_OPTION_FLAG, &isContinue, 0 },
    { "interactive", 'i', DOLTLITE_CMD_OPTION_FLAG, &isInteractive, 0 },
    { "empty", 0, DOLTLITE_CMD_OPTION_VALUE, 0, &zEmpty }
  };
  int sealTopLevel = db->pSavepoint!=0 && db->nSavepoint==0;
  int keepTopLevelSavepoint = 0;
  int rc;

  if( doltliteCmdRejectInWriteStatement(context, "rebase") ) return;
  memset(&args, 0, sizeof(args));

  if( doltliteCmdRejectDetached(context) ) return;
  if( doltliteCmdRejectReadOnly(context) ) return;
  if( !cs ){ sqlite3_result_error(context, "no database", -1); goto rebase_cleanup; }
  if( argc<1 ){
    sqlite3_result_error(context, "usage: dolt_rebase('upstream_branch')", -1);
    goto rebase_cleanup;
  }

  rc = doltliteCmdParseArgs(context, argc, argv, aOption, ArraySize(aOption),
                            0, &args);
  if( rc!=SQLITE_OK ) goto rebase_cleanup;
  if( zEmpty ){
    if( strcmp(zEmpty, "keep")==0 ){
      keepEmpty = 1;
    }else if( strcmp(zEmpty, "drop")!=0 ){
      sqlite3_result_error(context,
          "invalid value for --empty: expected \"keep\" or \"drop\"", -1);
      goto rebase_cleanup;
    }
  }
  if( isAbort + isContinue + isInteractive > 1 ){
    sqlite3_result_error(context, "conflicting flags", -1);
    goto rebase_cleanup;
  }
  if( args.nPositional>0 ) zArg0 = args.azPositional[0];

  if( doltliteMergeRejectLifecycleArgs(context, isAbort, isContinue,
      args.nPositional!=0 || zEmpty!=0, 0) ){
    goto rebase_cleanup;
  }
  if( isAbort ){
    doltliteRebaseInteractiveAbort(context, db);
    goto rebase_cleanup;
  }
  if( isContinue ){
    keepTopLevelSavepoint = 1;
    doltliteRebaseInteractiveContinue(context, db);
    goto rebase_cleanup;
  }
  if( doltliteMergeRejectActiveOpState(context, "rebase", 1) ){
    keepTopLevelSavepoint = 1;
    goto rebase_cleanup;
  }
  if( isInteractive ){
    const char *zUpstream;
    keepTopLevelSavepoint = 1;
    if( args.nPositional<1 ){
      sqlite3_result_error(context,
        "interactive rebase requires upstream branch: "
        "dolt_rebase('-i', 'upstream')", -1);
      goto rebase_cleanup;
    }
    if( args.nPositional!=1 ){
      sqlite3_result_error(context,
        "interactive rebase takes exactly one upstream branch", -1);
      goto rebase_cleanup;
    }
    zUpstream = args.azPositional[0];
    doltliteRebaseInteractiveStart(context, db, zUpstream, keepEmpty);
    goto rebase_cleanup;
  }

  if( !zArg0 ){
    sqlite3_result_error(context, "upstream ref required", -1);
    goto rebase_cleanup;
  }
  if( args.nPositional!=1 ){
    sqlite3_result_error(context,
      "too many positional arguments to dolt_rebase", -1);
    goto rebase_cleanup;
  }

  {
    char *zFinalMessage = 0;
    int paused = 0;
    int rc = doltliteRebaseLinearReplay(
        db, context, zArg0, keepEmpty, &zFinalMessage, &paused);
    if( paused ) keepTopLevelSavepoint = 1;
    if( rc==SQLITE_OK && zFinalMessage ){
      sqlite3_result_text(context, zFinalMessage, -1, sqlite3_free);
    }
  }

rebase_cleanup:
  doltliteCmdArgsClear(&args);
  if( sealTopLevel && !keepTopLevelSavepoint ){
    (void)doltliteVcSealTopLevelSavepointTxn(db);
  }
}

/* Plan edits must name an existing commit at write time, as in Dolt, so a
** bad hash is refused before --continue rather than during it. */
static void doltliteRebaseCommitCheckFunc(
  sqlite3_context *context,
  int argc,
  sqlite3_value **argv
){
  sqlite3 *db = sqlite3_context_db_handle(context);
  const char *zHex;
  ProllyHash h;
  DoltliteCommit commit;
  char *zMsg;
  int rc;

  (void)argc;
  if( sqlite3_value_type(argv[0])==SQLITE_NULL ){
    sqlite3_result_int(context, 1);
    return;
  }
  zHex = (const char*)sqlite3_value_text(argv[0]);
  if( !zHex ){
    sqlite3_result_error_nomem(context);
    return;
  }
  if( strlen(zHex)!=PROLLY_HASH_SIZE*2 || doltliteHexToHash(zHex, &h)!=SQLITE_OK ){
    zMsg = sqlite3_mprintf("invalid commit hash: %s", zHex);
  }else{
    memset(&commit, 0, sizeof(commit));
    rc = doltliteLoadCommit(db, &h, &commit);
    doltliteCommitClear(&commit);
    if( rc==SQLITE_OK ){
      sqlite3_result_int(context, 1);
      return;
    }
    if( rc!=SQLITE_NOTFOUND && rc!=SQLITE_CORRUPT ){
      sqlite3_result_error_code(context, rc);
      return;
    }
    zMsg = sqlite3_mprintf(
        "unable to resolve commit hash %s: target commit not found", zHex);
  }
  if( !zMsg ){
    sqlite3_result_error_nomem(context);
    return;
  }
  sqlite3_result_error(context, zMsg, -1);
  sqlite3_free(zMsg);
}

void doltliteRebaseRegisterBuiltins(void){
  static FuncDef aDef[2];
  doltliteRegisterBuiltinScalarFunc(&aDef[0], "dolt_rebase_commit_check", 1,
      SQLITE_UTF8|SQLITE_INNOCUOUS, 0, doltliteRebaseCommitCheckFunc);
  doltliteRegisterBuiltinCommandFunc(&aDef[1], "dolt_rebase", -1,
                                     doltliteRebaseFunc);
}

#endif
