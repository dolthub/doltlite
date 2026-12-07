#ifndef DOLTLITE_ENABLE_REMOTES
#define DOLTLITE_ENABLE_REMOTES 1
#endif

#if defined(DOLTLITE_PROLLY) && DOLTLITE_ENABLE_REMOTES

#include "sqliteInt.h"
#include "prolly_hash.h"
#include "chunk_store.h"
#include "doltlite_ancestor.h"
#include "doltlite_remote.h"
#include "doltlite_commit.h"
#include "doltlite_internal.h"
#include "doltlite_cmd.h"
#include "doltlite_merge_api.h"
#include "doltlite_remote_sql_int.h"
#include <string.h>

static const char *remoteSqlFetchMsg(DoltliteRemote *pRemote, int rc){
  if( rc==SQLITE_BUSY_SNAPSHOT && !(pRemote && pRemote->xErrMsg
                                    && pRemote->xErrMsg(pRemote)
                                    && pRemote->xErrMsg(pRemote)[0]) ){
    return "fetch failed (another connection collected the fetched data; "
           "retry the fetch)";
  }
  return remoteSqlRemoteMsg(pRemote, rc);
}

static void remoteSqlClearAndSucceed(
  sqlite3_context *ctx,
  DoltliteTxnState *pSavedState
){
  doltliteTxnStateClear(pSavedState);
  sqlite3_result_int(ctx, 0);
}

typedef struct PushTrackingMutation PushTrackingMutation;
struct PushTrackingMutation {
  const char *zRemote;
  const char *zBranch;
  ProllyHash commit;
  int bDelete;
};

static int mutatePushTracking(sqlite3 *db, ChunkStore *cs, void *pArg){
  PushTrackingMutation *p = (PushTrackingMutation*)pArg;
  (void)db;
  if( p->bDelete ) return chunkStoreDeleteTracking(cs, p->zRemote, p->zBranch);
  return chunkStoreUpdateTracking(cs, p->zRemote, p->zBranch, &p->commit);
}

/* Hold the local graph lock for a branch push before the remote changes.
** A read-only or query_only connection fails here, so the remote stays put.
** The lock is recursive: the later tracking update reuses this view. */
static int pushAcquireLocal(sqlite3 *db, ChunkStore *cs){
  int rc;
  if( chunkStoreWriteRefused(cs) ) return SQLITE_READONLY;
  do {
    rc = chunkStoreLockAndRefresh(cs);
  }while( rc==SQLITE_BUSY && remoteSqlBusyHandler(db) );
  return rc;
}

static int pushBranch(
  ChunkStore *cs,
  DoltliteRemote *pRemote,
  const PushTrackingMutation *p,
  const char *zRef,
  int bForce,
  int bLease
){
  ProllyHash expected = {{0}};
  if( bLease ) chunkStoreFindTracking(cs, p->zRemote, p->zBranch, &expected);
  return doltlitePushAs(cs, pRemote, 0, zRef, bForce,
                       p->bDelete ? 0 : &p->commit, bLease ? &expected : 0);
}

static int remoteSqlRefreshLocal(sqlite3 *db, ChunkStore *cs){
  int changed = 0;
  int rc;
  do {
    rc = chunkStoreRefreshIfChangedOrBusy(cs, &changed);
  }while( rc==SQLITE_BUSY && remoteSqlBusyHandler(db) );
  if( rc==SQLITE_OK && changed ) doltliteNoteSessionMissedDiskTip(db);
  return rc;
}

#define REMOTE_HEADS_PREFIX "refs/heads/"
#define REMOTE_TAGS_PREFIX  "refs/tags/"

static const char *remoteSqlStripPrefix(const char *z, const char *zPrefix){
  int n = (int)strlen(zPrefix);
  return strncmp(z, zPrefix, n)==0 ? z + n : z;
}

static int remoteSqlIsSelfFileUrl(
  sqlite3 *db,
  ChunkStore *cs,
  const char *zUrl,
  int *pbSame
){
  *pbSame = 0;
  if( !cs || !zUrl || strncmp(zUrl, "file://", 7)!=0 ) return SQLITE_OK;
  if( cs->isMemory || cs->isBuffer || cs->isSharedMemory
   || !cs->file.zFilename || !cs->file.zFilename[0] ){
    return SQLITE_OK;
  }
  return chunkStorePathsAreSameFile(chunkFileGetVfs(&cs->file),
                                    cs->file.zFilename,
                                    doltliteRemoteFileVfs(db, cs),
                                    zUrl + 7, pbSame);
}

static int remoteSqlCopyNamedRefs(
  const void *aBase,
  int nItems,
  int stride,
  char ***pazNames,
  int *pnNames
){
  char **azNames = 0;
  int i;
  *pazNames = 0;
  *pnNames = 0;
  if( nItems<=0 ) return SQLITE_OK;
  azNames = sqlite3_malloc64((sqlite3_uint64)nItems * sizeof(char*));
  if( !azNames ) return SQLITE_NOMEM;
  memset(azNames, 0, (size_t)nItems * sizeof(char*));
  for(i=0; i<nItems; i++){
    const char *zName = *(const char *const*)((const char*)aBase + (size_t)i * stride);
    azNames[i] = sqlite3_mprintf("%s", zName);
    if( !azNames[i] ){
      doltliteFreeStringArray(azNames, nItems);
      return SQLITE_NOMEM;
    }
  }
  *pazNames = azNames;
  *pnNames = nItems;
  return SQLITE_OK;
}

static int pushResolveSrcCommit(
  sqlite3 *db,
  ChunkStore *cs,
  const char *zSrc,
  ProllyHash *pCommit
){
  int bHeadRef = strncmp(zSrc, REMOTE_HEADS_PREFIX,
                         strlen(REMOTE_HEADS_PREFIX))==0;
  const char *zSrcName = bHeadRef ? zSrc + strlen(REMOTE_HEADS_PREFIX) : zSrc;
  int rc;
  memset(pCommit, 0, sizeof(*pCommit));
  if( strcmp(zSrcName, "HEAD")==0 ){
    const char *zHead = doltliteGetSessionBranch(db);
    if( doltliteIsDetached(db) || !zHead || !zHead[0]
     || chunkStoreFindBranch(cs, zHead, pCommit)!=SQLITE_OK
     || prollyHashIsEmpty(pCommit) ){
      return SQLITE_NOTFOUND;
    }
    return SQLITE_OK;
  }
  if( bHeadRef ){
    rc = chunkStoreFindBranch(cs, zSrcName, pCommit);
    if( rc!=SQLITE_OK || prollyHashIsEmpty(pCommit) ) return SQLITE_NOTFOUND;
    return SQLITE_OK;
  }
  rc = doltliteResolveRef(db, zSrcName, pCommit);
  if( rc==SQLITE_NOMEM ) return SQLITE_NOMEM;
  if( rc!=SQLITE_OK || prollyHashIsEmpty(pCommit) ) return SQLITE_NOTFOUND;
  return SQLITE_OK;
}

typedef struct PushRefSpec PushRefSpec;
struct PushRefSpec {
  const char *zRef;
  char *zSrc;
  char *zDelete;
  int bHeadRef;
  int bTagRef;
  int bTagDelete;
};

static int pushParseRefSpec(
  sqlite3_context *ctx,
  sqlite3 *db,
  const char *zRefSpec,
  PushRefSpec *p
){
  const char *zColon = zRefSpec ? strchr(zRefSpec, ':') : 0;

  memset(p, 0, sizeof(*p));
  p->zRef = zRefSpec;

  /* ":refs/tags/<tag>" deletes a remote tag, as in git. Dolt refuses it as an
  ** unsupported mapping; mapping a source onto a tag is still refused. */
  if( zColon==zRefSpec && zColon
   && strncmp(zColon+1, REMOTE_TAGS_PREFIX, strlen(REMOTE_TAGS_PREFIX))==0 ){
    p->bTagDelete = 1;
    p->zRef = zColon + 1 + strlen(REMOTE_TAGS_PREFIX);
    if( !p->zRef[0] ){
      remoteSqlSealAndReport(ctx, db, SQLITE_MISUSE,
                             "push failed: tag name required after ':refs/tags/'");
      return SQLITE_MISUSE;
    }
  }else if( zColon
   && strncmp(zColon+1, REMOTE_TAGS_PREFIX, strlen(REMOTE_TAGS_PREFIX))==0 ){
    char *zMsg = sqlite3_mprintf("unsupported mapping: '%s'", zRefSpec);
    if( !zMsg ){ sqlite3_result_error_nomem(ctx); return SQLITE_NOMEM; }
    doltliteVcResultError(ctx, db, zMsg);
    sqlite3_free(zMsg);
    return SQLITE_ERROR;
  }
  if( zColon && zColon>zRefSpec ){
    const char *zDst = zColon + 1;
    p->zSrc = sqlite3_mprintf("%.*s", (int)(zColon - zRefSpec), zRefSpec);
    if( !p->zSrc ){ sqlite3_result_error_nomem(ctx); return SQLITE_NOMEM; }
    p->zRef = remoteSqlStripPrefix(zDst, REMOTE_HEADS_PREFIX);
    /* Destination uses the same rules as dolt_branch. */
    if( !doltliteUserRefNameIsValid(p->zRef) ){
      sqlite3_free(p->zSrc);
      p->zSrc = 0;
      doltliteVcResultError(ctx, db, "invalid branch name");
      return SQLITE_ERROR;
    }
  }else if( p->zRef && !p->bTagDelete ){
    if( p->zRef[0]==':' ){
      const char *zBranch = remoteSqlStripPrefix(p->zRef+1, REMOTE_HEADS_PREFIX);
      if( zBranch!=p->zRef+1 ){
        p->zDelete = sqlite3_mprintf(":%s", zBranch);
        if( !p->zDelete ){ sqlite3_result_error_nomem(ctx); return SQLITE_NOMEM; }
        p->zRef = p->zDelete;
      }
    }else if( strncmp(p->zRef, REMOTE_TAGS_PREFIX, strlen(REMOTE_TAGS_PREFIX))==0 ){
      p->bTagRef = 1;
      p->zRef += strlen(REMOTE_TAGS_PREFIX);
    }else if( strncmp(p->zRef, REMOTE_HEADS_PREFIX, strlen(REMOTE_HEADS_PREFIX))==0 ){
      p->bHeadRef = 1;
      p->zRef += strlen(REMOTE_HEADS_PREFIX);
    }
  }
  return SQLITE_OK;
}

static int pushAllTags(ChunkStore *cs, DoltliteRemote *pRemote, int bLease){
  const TagRef *aTag = 0;
  char **azTag = 0;
  int nTag = 0;
  int bStale = 0;
  int i, rc;
  refsTableGetTags(&cs->refs, &nTag, &aTag);
  rc = remoteSqlCopyNamedRefs(aTag, nTag, (int)sizeof(TagRef), &azTag, &nTag);
  for(i=0; i<nTag && rc==SQLITE_OK; i++){
    rc = doltlitePushTag(cs, pRemote, azTag[i], bLease);
    if( bLease && rc==SQLITE_MISMATCH ){
      bStale = 1;
      rc = SQLITE_OK;
    }
  }
  doltliteFreeStringArray(azTag, nTag);
  if( rc==SQLITE_OK && bStale ) rc = SQLITE_MISMATCH;
  return rc;
}

static int pushReportError(
  sqlite3_context *ctx,
  sqlite3 *db,
  ChunkStore *cs,
  DoltliteRemote **ppRemote,
  const char *zRemoteName,
  const PushRefSpec *pSpec,
  const PushTrackingMutation *pMutation,
  int bBranch,
  int bLease,
  int *pbRejected,
  int *pbLocalLock,
  int rc
){
  const char *zMsg = remoteSqlRemoteMsg(*ppRemote, rc);
  char *zOwned;
  int bStale = bLease && rc==SQLITE_MISMATCH;
  int bRejected = pbRejected && (bStale ||
      (bBranch && !pMutation->bDelete && rc==SQLITE_CONSTRAINT));
  if( bStale ){
    zMsg = "push rejected (stale info)";
  }else if( bBranch && pMutation->bDelete && rc==SQLITE_CONSTRAINT ){
    zMsg = "cannot delete the remote default branch";
  }else if( bBranch && pMutation->bDelete && rc==SQLITE_MISUSE ){
    zMsg = "push failed: branch name required after ':'";
  }
  if( !zMsg && rc==SQLITE_ERROR ){
    zMsg = "push failed (not a fast-forward?)";
  }else if( !zMsg && rc==SQLITE_NOTFOUND ){
    zMsg = "push failed: branch or tag not found";
  }
  if( bBranch && pMutation->bDelete && rc==SQLITE_NOTFOUND ){
    zOwned = sqlite3_mprintf(
        "failed to delete remote; 'refs/heads/%s' from remote '%s'; "
        "branch not found", pMutation->zBranch, zRemoteName);
    if( !zOwned ) rc = SQLITE_NOMEM;
  }else if( pSpec->bTagDelete && rc==SQLITE_NOTFOUND ){
    zOwned = sqlite3_mprintf(
        "failed to delete remote; 'refs/tags/%s' from remote '%s'; "
        "tag not found", pSpec->zRef, zRemoteName);
    if( !zOwned ) rc = SQLITE_NOMEM;
  }else{
    zOwned = zMsg && !bRejected ? sqlite3_mprintf("%s", zMsg) : 0;
  }
  if( *pbLocalLock ){
    chunkStoreUnlock(cs);
    *pbLocalLock = 0;
  }
  (*ppRemote)->xClose(*ppRemote);
  *ppRemote = 0;
  if( bRejected ){
    *pbRejected = 1;
    return rc;
  }
  remoteSqlSealAndReport(ctx, db, bStale ? SQLITE_CONSTRAINT : rc, zOwned);
  sqlite3_free(zOwned);
  return rc;
}

/* zRef is a branch, tag, ":branch", ":refs/tags/tag", or "src:dst" refspec.
** src may be any revision, not only a branch name. */
static int doltPushParsedFunc(
  sqlite3_context *ctx,
  const char *zRemoteName,
  const char *zRefSpec,
  int bForce,
  int bLease,
  int bTags,
  int *pbRejected
){
  sqlite3 *db = sqlite3_context_db_handle(ctx);
  ChunkStore *cs = doltliteGetChunkStore(db);
  DoltliteRemote *pRemote = 0;
  const char *zUrl = 0;
  PushRefSpec spec;
  ProllyHash srcCommit;
  PushTrackingMutation mutation;
  int bBranch = 0;
  int bLocalLock = 0;
  int bPrecondition = 0;
  int rc;

  if( pbRejected ) *pbRejected = 0;
  if( !cs ){ doltliteVcResultError(ctx, db, "no database"); return SQLITE_ERROR; }
  memset(&srcCommit, 0, sizeof(srcCommit));
  memset(&mutation, 0, sizeof(mutation));

  rc = pushParseRefSpec(ctx, db, zRefSpec, &spec);
  if( rc!=SQLITE_OK ) return rc;

  rc = remoteSqlRefreshLocal(db, cs);
  if( rc!=SQLITE_OK ){
    remoteSqlSealAndReport(ctx, db, rc, 0);
    goto push_cleanup;
  }

  if( spec.zSrc ){
    rc = pushResolveSrcCommit(db, cs, spec.zSrc, &srcCommit);
    if( rc==SQLITE_NOMEM ){
      sqlite3_result_error_nomem(ctx);
      goto push_cleanup;
    }
    if( rc!=SQLITE_OK ){
      doltliteVcResultError(ctx, db, "push failed: branch or tag not found");
      rc = SQLITE_NOTFOUND;
      goto push_cleanup;
    }
  }

  if( chunkStoreFindRemote(cs, zRemoteName, &zUrl)==SQLITE_OK && zUrl ){
    int bSameFile = 0;
    rc = remoteSqlIsSelfFileUrl(db, cs, zUrl, &bSameFile);
    if( rc!=SQLITE_OK ){
      remoteSqlSealAndReport(ctx, db, rc, 0);
      goto push_cleanup;
    }
    if( bSameFile ){
      doltliteVcResultError(ctx, db,
          "cannot push to remote pointing to the same database");
      rc = SQLITE_ERROR;
      goto push_cleanup;
    }
  }

  rc = remoteSqlOpenNamedRemote(db, cs, zRemoteName, 1, &zUrl, &pRemote);
  if( remoteSqlReportOpenError(ctx, db, rc, 0) ){
    if( !rc ) rc = SQLITE_ERROR;
    goto push_cleanup;
  }

  if( spec.bTagDelete ){
    rc = doltliteDeleteRemoteTag(pRemote, spec.zRef, bLease);
  }else if( bTags ){
    rc = pushAllTags(cs, pRemote, bLease);
  }else if( spec.zSrc
         || (!spec.bTagRef
             && (spec.zRef[0]==':'
                 || chunkStoreFindBranch(cs, spec.zRef, 0)==SQLITE_OK)) ){
    mutation.zRemote = zRemoteName;
    mutation.bDelete = !spec.zSrc && spec.zRef[0]==':';
    mutation.zBranch = spec.zRef + mutation.bDelete;
    bBranch = 1;
    rc = pushAcquireLocal(db, cs);
    if( rc!=SQLITE_OK ){
      bPrecondition = 1;
    }else{
      bLocalLock = 1;
      doltliteNoteSessionMissedDiskTip(db);
      if( spec.zSrc ){
        rc = pushResolveSrcCommit(db, cs, spec.zSrc, &mutation.commit);
      }else if( !mutation.bDelete ){
        rc = chunkStoreFindBranch(cs, spec.zRef, &mutation.commit);
      }
      if( rc==SQLITE_OK ){
        rc = pushBranch(cs, pRemote, &mutation, spec.zRef, bForce, bLease);
      }
    }
  }else if( spec.bHeadRef ){
    rc = SQLITE_NOTFOUND;
  }else{
    rc = doltlitePushTag(cs, pRemote, spec.zRef, bLease);
  }
  if( bPrecondition ){
    pRemote->xClose(pRemote);
    pRemote = 0;
    remoteSqlSealAndReport(ctx, db, rc, 0);
    goto push_cleanup;
  }
  if( bBranch && mutation.bDelete && rc==SQLITE_NOTFOUND
   && ((bLease && spec.zDelete)
    || chunkStoreFindTracking(cs, zRemoteName, mutation.zBranch, 0)==SQLITE_OK) ){
    rc = SQLITE_OK;
  }
  if( rc!=SQLITE_OK ){
    rc = pushReportError(ctx, db, cs, &pRemote, zRemoteName, &spec, &mutation,
                         bBranch, bLease, pbRejected, &bLocalLock, rc);
    goto push_cleanup;
  }
  pRemote->xClose(pRemote);
  pRemote = 0;
  if( bBranch ){
    rc = doltliteMutateRefs(db, mutatePushTracking, &mutation);
    /* The remote already moved. A missing tracking row on delete, or a
    ** local lock that appeared after the remote accepted the push, does
    ** not make the push a failure. Other errors still do. */
    if( rc==SQLITE_BUSY || rc==SQLITE_READONLY || rc==SQLITE_NOTFOUND ){
      rc = SQLITE_OK;
    }
  }
  if( bLocalLock ){
    chunkStoreUnlock(cs);
    bLocalLock = 0;
  }
  if( rc!=SQLITE_OK ){
    remoteSqlSealAndReport(ctx, db, rc, 0);
  }

push_cleanup:
  if( bLocalLock ) chunkStoreUnlock(cs);
  if( pRemote ) pRemote->xClose(pRemote);
  sqlite3_free(spec.zSrc);
  sqlite3_free(spec.zDelete);
  return rc;
}

static int pushRefList(
  sqlite3_context *ctx,
  sqlite3 *db,
  ChunkStore *cs,
  const char *zRemoteName,
  const char **azRefs,
  int nRefs,
  int bForce,
  int bLease
){
  char *zRejected = 0;
  int i;
  int rc = SQLITE_OK;

  for(i=0; i<nRefs; i++){
    int bRejected = 0;
    int pushRc = doltPushParsedFunc(
        ctx, zRemoteName, azRefs[i], bForce, bLease, 0,
        nRefs>1 ? &bRejected : 0);
    if( pushRc==SQLITE_OK ) continue;
    if( !bRejected ){
      rc = pushRc;
      break;
    }
    zRejected = sqlite3_mprintf("%z%s%s%s", zRejected,
        zRejected ? ", " : "", azRefs[i],
        pushRc==SQLITE_MISMATCH ? " (stale info)" : "");
    if( !zRejected ){
      rc = SQLITE_NOMEM;
      sqlite3_result_error_nomem(ctx);
      break;
    }
  }
  if( rc==SQLITE_OK && zRejected ){
    const char *zUrl = 0;
    char *zErr;
    chunkStoreFindRemote(cs, zRemoteName, &zUrl);
    zErr = sqlite3_mprintf(
        "error: failed to push some refs to '%s' (rejected: %s)",
        zUrl ? zUrl : zRemoteName, zRejected);
    rc = zErr ? SQLITE_CONSTRAINT : SQLITE_NOMEM;
    remoteSqlSealAndReport(ctx, db, rc, zErr);
    sqlite3_free(zErr);
  }
  sqlite3_free(zRejected);
  return rc;
}

/* Push every local branch. A non-fast-forward among several branches is
** reported with the others that were rejected, matching a multi-ref push. */
static int pushEveryLocalBranch(
  sqlite3_context *ctx,
  const char *zRemoteName,
  int bForce,
  int bLease
){
  sqlite3 *db = sqlite3_context_db_handle(ctx);
  ChunkStore *cs = doltliteGetChunkStore(db);
  const BranchRef *aBr = 0;
  char **azBranch = 0;
  int nBr = 0;
  int rc = SQLITE_OK;

  if( !cs ){
    doltliteVcResultError(ctx, db, "no database");
    return SQLITE_ERROR;
  }
  rc = remoteSqlRefreshLocal(db, cs);
  if( rc!=SQLITE_OK ){
    remoteSqlSealAndReport(ctx, db, rc, 0);
    return rc;
  }
  refsTableGetBranches(&cs->refs, &nBr, &aBr);
  if( nBr<=0 ){
    doltliteVcResultError(ctx, db, "push failed: branch or tag not found");
    return SQLITE_NOTFOUND;
  }
  rc = remoteSqlCopyNamedRefs(aBr, nBr, (int)sizeof(BranchRef),
                              &azBranch, &nBr);
  if( rc==SQLITE_NOMEM ){
    sqlite3_result_error_nomem(ctx);
    return SQLITE_NOMEM;
  }
  rc = pushRefList(ctx, db, cs, zRemoteName,
                   (const char**)azBranch, nBr, bForce, bLease);
  doltliteFreeStringArray(azBranch, nBr);
  return rc;
}

static int pushSetUpstream(
  sqlite3_context *ctx,
  sqlite3 *db,
  const DoltliteCmdArgs *pArgs
){
  const char *zSpec = pArgs->azPositional[1];
  const char *zColon = strchr(zSpec, ':');
  char *zLocal = zColon ? sqlite3_mprintf("%.*s", (int)(zColon-zSpec), zSpec) : 0;
  int rc;
  if( zColon && !zLocal ){
    rc = SQLITE_NOMEM;
  }else{
    rc = doltliteSetBranchUpstream(db, zLocal ? zLocal : zSpec,
        pArgs->azPositional[0], zColon ? zColon+1 : zSpec);
  }
  sqlite3_free(zLocal);
  if( rc!=SQLITE_OK ){
    (void)doltliteVcSealSavepointError(db);
    remoteSqlResultError(ctx, rc,
        rc==SQLITE_NOTFOUND ? "--set-upstream needs a local branch" : 0);
  }
  return rc;
}

static void doltPushFunc(sqlite3_context *ctx, int argc, sqlite3_value **argv){
  sqlite3 *db = sqlite3_context_db_handle(ctx);
  DoltliteCmdArgs args;
  int bForce = 0;
  int bLease = 0;
  int bTags = 0;
  int bAll = 0;
  int bSetUpstream = 0;
  DoltliteCmdOption aOption[] = {
    { "force", 0, DOLTLITE_CMD_OPTION_FLAG, &bForce, 0 },
    { "force-with-lease", 0, DOLTLITE_CMD_OPTION_FLAG, &bLease, 0 },
    { "tags", 0, DOLTLITE_CMD_OPTION_FLAG, &bTags, 0 },
    { "all", 0, DOLTLITE_CMD_OPTION_FLAG, &bAll, 0 },
    { "set-upstream", 'u', DOLTLITE_CMD_OPTION_FLAG, &bSetUpstream, 0 }
  };
  char *zUpRemote = 0;
  char *zUpSpec = 0;
  const char *zArgErr = 0;
  int rc;

  if( remoteSqlCmdPreamble(ctx, "push", 0, 0) ) return;
  rc = doltliteCmdParseArgs(ctx, argc, argv, aOption, ArraySize(aOption),
                            0, &args);
  if( rc!=SQLITE_OK ){
    (void)doltliteVcSealSavepointError(db);
    return;
  }
  if( bSetUpstream && (bAll || bTags || args.nPositional!=2
                       || args.azPositional[1][0]==':') ){
    doltliteCmdArgsClear(&args);
    doltliteVcResultError(ctx, db,
        "--set-upstream requires a remote and one branch");
    return;
  }
  if( !bAll && !bTags && args.nPositional<2
   && doltlitePushResolveUpstream(ctx, db, &args, &zUpRemote, &zUpSpec) ){
    doltliteCmdArgsClear(&args);
    return;
  }
  if( bAll && bTags ) zArgErr = "--all cannot be combined with --tags";
  else if( bAll && args.nPositional>1 ){
    zArgErr = "fatal: --all can't be combined with refspecs";
  }else if( bAll && args.nPositional<1 ){
    zArgErr = "remote required";
  }else if( !bAll && !zUpSpec && args.nPositional<(bTags ? 1 : 2) ){
    zArgErr = bTags ? "remote required" : "remote and branch required";
  }else if( bTags && args.nPositional>1 ){
    zArgErr = "--tags cannot be combined with a branch";
  }
  if( zArgErr ){
    doltliteCmdArgsClear(&args);
    sqlite3_free(zUpRemote);
    sqlite3_free(zUpSpec);
    doltliteVcResultError(ctx, db, zArgErr);
    return;
  }
  if( bForce ) bLease = 0;
  if( zUpSpec ){
    rc = doltPushParsedFunc(ctx, zUpRemote, zUpSpec, bForce, bLease, 0, 0);
  }else if( bAll ){
    rc = pushEveryLocalBranch(ctx, args.azPositional[0], bForce, bLease);
  }else if( bTags ){
    rc = doltPushParsedFunc(ctx, args.azPositional[0], 0,
                           bForce, bLease, bTags, 0);
  }else{
    rc = pushRefList(ctx, db, doltliteGetChunkStore(db), args.azPositional[0],
                     args.azPositional + 1, args.nPositional - 1,
                     bForce, bLease);
  }
  if( rc==SQLITE_OK && bSetUpstream ) rc = pushSetUpstream(ctx, db, &args);
  sqlite3_free(zUpRemote);
  sqlite3_free(zUpSpec);
  if( rc==SQLITE_OK ) remoteSqlSealAutocommitResult(ctx, db);
  doltliteCmdArgsClear(&args);
}

int parseRemoteBranchNames(
  DoltliteRemote *pRemote,
  char ***pazNames,
  int *pnNames
){
  u8 *refsData = 0;
  int nRefsData = 0;
  int rc;
  ChunkStore refsView;
  int nBr = 0;
  const BranchRef *aBr = 0;

  *pazNames = 0;
  *pnNames = 0;

  rc = pRemote->xGetRefs(pRemote, &refsData, &nRefsData);
  if( rc!=SQLITE_OK ) return rc;
  if( !refsData || nRefsData <= 0 ){
    sqlite3_free(refsData);
    return SQLITE_CORRUPT;
  }

  memset(&refsView, 0, sizeof(refsView));
  rc = chunkStoreLoadRefsFromBlob(&refsView, refsData, nRefsData);
  sqlite3_free(refsData);
  if( rc!=SQLITE_OK ){
    chunkStoreClose(&refsView);
    return rc;
  }
  refsTableGetBranches(&refsView.refs, &nBr, &aBr);
  if( nBr > nRefsData / 44 ){
    chunkStoreClose(&refsView);
    return SQLITE_CORRUPT;
  }
  rc = remoteSqlCopyNamedRefs(aBr, nBr, (int)sizeof(BranchRef),
                              pazNames, pnNames);
  chunkStoreClose(&refsView);
  return rc;
}

int fetchSpecNamePresent(char **azNames, int nNames, const char *zBranch){
  int k;
  if( !zBranch || zBranch[0]==0 ) return 0;
  for(k=0; k<nNames; k++){
    if( azNames[k] && strcmp(azNames[k], zBranch)==0 ) return 1;
  }
  return 0;
}

/* Read remote branch names; on error closes *ppRemote (setting it to NULL)
** and reports the error (restoring pSaved if non-NULL). */
static int remoteSqlReadRemoteBranches(
  sqlite3_context *ctx,
  sqlite3 *db,
  DoltliteRemote **ppRemote,
  DoltliteTxnState *pSaved,
  char ***pazNames,
  int *pnNames
){
  DoltliteRemote *pRemote = *ppRemote;
  int rc = parseRemoteBranchNames(pRemote, pazNames, pnNames);
  if( rc!=SQLITE_OK ){
    const char *zMsg = remoteSqlRemoteMsg(pRemote, rc);
    char *zOwned = zMsg ? sqlite3_mprintf("%s", zMsg) : 0;
    const char *zErr = zOwned ? zOwned
        : (rc==SQLITE_CORRUPT || rc==SQLITE_NOTFOUND
           ? "failed to read remote refs" : 0);
    pRemote->xClose(pRemote);
    *ppRemote = 0;
    remoteSqlRestoreAndReport(ctx, db, pSaved, rc, zErr);
    sqlite3_free(zOwned);
  }
  return rc;
}

typedef struct PruneTrackingCtx PruneTrackingCtx;
struct PruneTrackingCtx {
  const char *zRemote;
  char **azKeep;
  int nKeep;
};

/* Drop zRemote's tracking refs whose branch is no longer on the remote. */
static int mutatePruneTracking(sqlite3 *db, ChunkStore *cs, void *pArg){
  PruneTrackingCtx *p = (PruneTrackingCtx*)pArg;
  int rc = SQLITE_OK;
  (void)db;
  for(;;){
    const TrackingBranch *aTrk = 0;
    int nTrk = 0, i;
    refsTableGetTracking(&cs->refs, &nTrk, &aTrk);
    for(i=0; i<nTrk; i++){
      if( strcmp(aTrk[i].zRemote, p->zRemote)!=0 ) continue;
      if( !fetchSpecNamePresent(p->azKeep, p->nKeep, aTrk[i].zBranch) ) break;
    }
    if( i>=nTrk ) return rc;
    rc = chunkStoreDeleteTracking(cs, p->zRemote, aTrk[i].zBranch);
    if( rc!=SQLITE_OK ) return rc;
  }
}

static int remoteSqlPruneTracking(
  sqlite3_context *ctx,
  sqlite3 *db,
  const char *zRemoteName,
  char **azKeep,
  int nKeep,
  DoltliteTxnState *pSaved
){
  PruneTrackingCtx prune;
  int rc;
  prune.zRemote = zRemoteName;
  prune.azKeep = azKeep;
  prune.nKeep = nKeep;
  rc = doltliteMutateRefs(db, mutatePruneTracking, &prune);
  if( rc!=SQLITE_OK ){
    remoteSqlRestoreAndReport(ctx, db, pSaved, rc, 0);
  }
  return rc;
}

/* One fetch of zBranch into zRemoteName/zTrack over pOpen, or over a fresh
** connection to zUrl when pOpen is NULL. On failure *pzErr is a message the
** caller frees, or NULL when the caller should use its own generic text.
** Does not set the SQL result. */
static int remoteSqlFetchBranch(
  sqlite3 *db,
  ChunkStore *cs,
  DoltliteRemote *pOpen,
  const char *zUrl,
  const char *zRemoteName,
  const char *zBranch,
  const char *zTrack,
  int *pbMissingBranch,
  char **pzErr
){
  DoltliteRemote *pRemote = pOpen ? pOpen
      : openRemoteByUrl(db, doltliteRemoteFileVfs(db, cs), zUrl, 0);
  int rc;
  int missingBranch = 0;
  if( pbMissingBranch ) *pbMissingBranch = 0;
  if( pzErr ) *pzErr = 0;
  if( !pRemote ){
    if( pzErr ) *pzErr = sqlite3_mprintf("failed to open remote");
    return SQLITE_CANTOPEN;
  }
  rc = doltliteFetchInto(cs, pRemote, zRemoteName, zBranch, zTrack,
                         &missingBranch);
  if( pbMissingBranch ) *pbMissingBranch = missingBranch;
  if( rc!=SQLITE_OK && pzErr ){
    const char *zMsg = remoteSqlFetchMsg(pRemote, rc);
    if( missingBranch ){
      *pzErr = sqlite3_mprintf("fetch failed: branch not found on remote");
    }else if( zMsg ){
      *pzErr = sqlite3_mprintf("%s", zMsg);
    }else{
      *pzErr = sqlite3_mprintf("fetch failed");
    }
  }
  if( !pOpen ) pRemote->xClose(pRemote);
  return rc;
}

/* One fetch of zBranch into zRemoteName/zTrack. On failure the error is
** already the result. */
static int remoteSqlFetchOne(
  sqlite3_context *ctx,
  sqlite3 *db,
  ChunkStore *cs,
  DoltliteRemote *pOpen,
  const char *zUrl,
  const char *zRemoteName,
  const char *zBranch,
  const char *zTrack,
  int *pbMissingBranch
){
  char *zErr = 0;
  int rc = remoteSqlFetchBranch(db, cs, pOpen, zUrl, zRemoteName, zBranch,
                                zTrack, pbMissingBranch, &zErr);
  if( rc!=SQLITE_OK && !(pbMissingBranch && *pbMissingBranch) ){
    remoteSqlSealAndReport(ctx, db, rc, zErr ? zErr
        : (rc==SQLITE_CANTOPEN ? "failed to open remote"
                               : "fetch failed"));
  }
  sqlite3_free(zErr);
  return rc;
}

static int fetchSpecStars(const char *z){
  int n = 0;
  if( !z ) return 0;
  for(; *z; z++) if( *z=='*' ) n++;
  return n;
}

/* zPat is an exact name or prefix*suffix. On a match, pzCap and pnCap are
** the span the star consumed. */
static int fetchPatMatch(
  const char *zPat,
  const char *zName,
  const char **pzCap,
  int *pnCap
){
  const char *zStar = strchr(zPat, '*');
  int nPre, nSuf, nName;
  if( !zStar ){
    if( strcmp(zPat, zName)!=0 ) return 0;
    *pzCap = zName;
    *pnCap = 0;
    return 1;
  }
  nPre = (int)(zStar - zPat);
  nSuf = (int)strlen(zStar + 1);
  nName = (int)strlen(zName);
  if( nName < nPre + nSuf ) return 0;
  if( nPre && memcmp(zName, zPat, (size_t)nPre)!=0 ) return 0;
  if( nSuf && memcmp(zName + nName - nSuf, zStar + 1, (size_t)nSuf)!=0 ){
    return 0;
  }
  *pzCap = zName + nPre;
  *pnCap = nName - nPre - nSuf;
  return 1;
}

static char *fetchPatApply(const char *zPat, const char *zCap, int nCap){
  const char *zStar = strchr(zPat, '*');
  if( !zStar ) return sqlite3_mprintf("%s", zPat);
  return sqlite3_mprintf("%.*s%.*s%s",
      (int)(zStar - zPat), zPat, nCap, zCap, zStar + 1);
}

/* A colon fetch spec maps a branch pattern onto a remote-tracking pattern.
** refs/heads/ on the source and refs/remotes/ or remotes/ on the destination
** are optional. One star on each side is a glob. main:mm is not a mapping.
** On SQLITE_OK the three outputs are new strings the caller frees. */
static int fetchSpecParseColon(
  const char *zSpec,
  int *pbGlob,
  char **pzRemote,
  char **pzSrcPat,
  char **pzDstPat
){
  const char *zColon;
  const char *zDst;
  const char *zPat;
  const char *zRemoteStart;
  const char *zBranch;
  char *zSrc = 0;
  int nRemote;
  int nSrcStar, nDstStar;

  *pbGlob = 0;
  *pzRemote = 0;
  *pzSrcPat = 0;
  *pzDstPat = 0;
  zColon = strchr(zSpec, ':');
  if( !zColon || strchr(zColon + 1, ':') ) return SQLITE_ERROR;
  if( zColon==zSpec || zColon[1]==0 ) return SQLITE_ERROR;
  zSrc = sqlite3_mprintf("%.*s", (int)(zColon - zSpec), zSpec);
  if( !zSrc ) return SQLITE_NOMEM;
  zDst = zColon + 1;

  if( strncmp(zSrc, "refs/", 5)==0 ){
    if( strncmp(zSrc, REMOTE_HEADS_PREFIX, strlen(REMOTE_HEADS_PREFIX))!=0 ){
      sqlite3_free(zSrc);
      return SQLITE_ERROR;
    }
    zPat = zSrc + strlen(REMOTE_HEADS_PREFIX);
  }else{
    zPat = zSrc;
  }
  if( zPat[0]==0 ){
    sqlite3_free(zSrc);
    return SQLITE_ERROR;
  }

  if( strncmp(zDst, "refs/remotes/", 13)==0 ){
    zRemoteStart = zDst + 13;
  }else if( strncmp(zDst, "remotes/", 8)==0 ){
    zRemoteStart = zDst + 8;
  }else{
    sqlite3_free(zSrc);
    return SQLITE_ERROR;
  }
  zBranch = strchr(zRemoteStart, '/');
  if( !zBranch || zBranch==zRemoteStart || zBranch[1]==0
   || memchr(zRemoteStart, '*', (size_t)(zBranch - zRemoteStart)) ){
    sqlite3_free(zSrc);
    return SQLITE_ERROR;
  }
  nRemote = (int)(zBranch - zRemoteStart);
  zBranch++;
  nSrcStar = fetchSpecStars(zPat);
  nDstStar = fetchSpecStars(zBranch);
  if( nSrcStar!=nDstStar || nSrcStar>1 ){
    sqlite3_free(zSrc);
    return SQLITE_ERROR;
  }

  *pzRemote = sqlite3_mprintf("%.*s", nRemote, zRemoteStart);
  *pzSrcPat = sqlite3_mprintf("%s", zPat);
  *pzDstPat = sqlite3_mprintf("%s", zBranch);
  sqlite3_free(zSrc);
  if( !*pzRemote || !*pzSrcPat || !*pzDstPat
   || !remoteSqlNameIsValid(*pzRemote) ){
    int failRc = (!*pzRemote || !*pzSrcPat || !*pzDstPat)
               ? SQLITE_NOMEM : SQLITE_ERROR;
    sqlite3_free(*pzRemote);
    sqlite3_free(*pzSrcPat);
    sqlite3_free(*pzDstPat);
    *pzRemote = *pzSrcPat = *pzDstPat = 0;
    return failRc;
  }
  *pbGlob = nSrcStar==1;
  return SQLITE_OK;
}

/* zFmt takes one %s, the spec or the source branch name. */
static int fetchSpecResultInvalid(
  sqlite3_context *ctx,
  sqlite3 *db,
  const char *zFmt,
  const char *zArg
){
  char *zMsg = sqlite3_mprintf(zFmt, zArg);
  if( !zMsg ){
    sqlite3_result_error_nomem(ctx);
    return SQLITE_NOMEM;
  }
  (void)doltliteVcSealSavepointError(db);
  doltliteVcResultError(ctx, db, zMsg);
  sqlite3_free(zMsg);
  return SQLITE_ERROR;
}

/* No upstream is stored. origin wins when it is configured. Otherwise the
** only configured remote is the one clone recorded under another name. */
static int remoteSqlCopyDefaultName(ChunkStore *cs, char **pzName){
  const RemoteRef *aRm = 0;
  int nRm = 0;
  int i;
  const char *z = 0;
  *pzName = 0;
  refsTableGetRemotes(&cs->refs, &nRm, &aRm);
  for(i=0; i<nRm; i++){
    if( aRm[i].zName && strcmp(aRm[i].zName, "origin")==0 ){
      z = "origin";
      break;
    }
  }
  if( !z && nRm==1 && aRm[0].zName && aRm[0].zName[0] ) z = aRm[0].zName;
  if( !z ) z = "origin";
  *pzName = sqlite3_mprintf("%s", z);
  return *pzName ? SQLITE_OK : SQLITE_NOMEM;
}

static int remoteSqlRefreshAndResolveRemote(
  sqlite3_context *ctx,
  sqlite3 *db,
  ChunkStore *cs,
  const char *zExplicitRemote,
  const char **pzRemote,
  char **pzOwned
){
  int rc;
  *pzRemote = 0;
  *pzOwned = 0;
  rc = remoteSqlRefreshLocal(db, cs);
  if( rc!=SQLITE_OK ){
    remoteSqlSealAndReport(ctx, db, rc, 0);
    return rc;
  }
  if( zExplicitRemote ){
    *pzRemote = zExplicitRemote;
    return SQLITE_OK;
  }
  rc = remoteSqlCopyDefaultName(cs, pzOwned);
  if( rc!=SQLITE_OK ){
    sqlite3_result_error_nomem(ctx);
    return rc;
  }
  *pzRemote = *pzOwned;
  return SQLITE_OK;
}

typedef struct FetchPlanItem FetchPlanItem;
struct FetchPlanItem {
  char *zTrackRemote;
  char *zSrcBranch;
  char *zTrackBranch;
  int bIgnoreMissing;
};

static void fetchPlanFree(FetchPlanItem *aPlan, int nPlan){
  int i;
  for(i=0; i<nPlan; i++){
    sqlite3_free(aPlan[i].zTrackRemote);
    sqlite3_free(aPlan[i].zSrcBranch);
    sqlite3_free(aPlan[i].zTrackBranch);
  }
  sqlite3_free(aPlan);
}

static int fetchPlanAppend(
  FetchPlanItem **paPlan,
  int *pnPlan,
  int *pnAlloc,
  const char *zTrackRemote,
  const char *zSrcBranch,
  const char *zTrackBranch,
  int bIgnoreMissing
){
  FetchPlanItem item;
  int rc = DOLTLITE_GROW_ARRAY(paPlan, pnAlloc, *pnPlan + 1, 8);
  if( rc!=SQLITE_OK ) return rc;
  memset(&item, 0, sizeof(item));
  item.zTrackRemote = sqlite3_mprintf("%s", zTrackRemote);
  item.zSrcBranch = sqlite3_mprintf("%s", zSrcBranch);
  item.zTrackBranch = sqlite3_mprintf("%s", zTrackBranch);
  item.bIgnoreMissing = bIgnoreMissing;
  if( !item.zTrackRemote || !item.zSrcBranch || !item.zTrackBranch ){
    sqlite3_free(item.zTrackRemote);
    sqlite3_free(item.zSrcBranch);
    sqlite3_free(item.zTrackBranch);
    return SQLITE_NOMEM;
  }
  (*paPlan)[(*pnPlan)++] = item;
  return SQLITE_OK;
}

static void doltFetchFunc(sqlite3_context *ctx, int argc, sqlite3_value **argv){
  sqlite3 *db = sqlite3_context_db_handle(ctx);
  ChunkStore *cs = doltliteGetChunkStore(db);
  DoltliteRemote *pRemote = 0;
  DoltliteCmdArgs args;
  int bPrune = 0;
  DoltliteCmdOption aOption[] = {
    { "prune", 'p', DOLTLITE_CMD_OPTION_FLAG, &bPrune, 0 }
  };
  const char *zUrl = 0;
  const char *zRemoteName = 0;
  char *zRemoteOwned = 0;
  char *zUrlOwned = 0;
  char **azNames = 0;
  int nNames = 0;
  int rc;
  int i;

  if( remoteSqlCmdPreamble(ctx, "fetch", 0, &cs) ) return;
  /* A NULL branch has always meant fetch everything. */
  while( argc>1 && sqlite3_value_type(argv[argc-1])==SQLITE_NULL ) argc--;
  rc = doltliteCmdParseArgs(ctx, argc, argv, aOption, ArraySize(aOption),
                            0, &args);
  if( rc!=SQLITE_OK ){
    (void)doltliteVcSealSavepointError(db);
    return;
  }
  if( bPrune && args.nPositional>1 ){
    doltliteCmdArgsClear(&args);
    doltliteVcResultError(ctx, db,
        "--prune option cannot be provided with a ref spec");
    return;
  }
  if( remoteSqlRefreshAndResolveRemote(
        ctx, db, cs, args.nPositional>0 ? args.azPositional[0] : 0,
        &zRemoteName, &zRemoteOwned)!=SQLITE_OK ){
    doltliteCmdArgsClear(&args);
    return;
  }

  rc = remoteSqlOpenNamedRemote(db, cs, zRemoteName, 0, &zUrl, &pRemote);
  if( remoteSqlReportOpenError(ctx, db, rc, 0) ){
    sqlite3_free(zRemoteOwned);
    doltliteCmdArgsClear(&args);
    return;
  }
  /* Explicit refspecs are matched against this list before any fetch. */
  if( remoteSqlReadRemoteBranches(ctx, db, &pRemote, 0,
                                  &azNames, &nNames)!=SQLITE_OK ){
    sqlite3_free(zRemoteOwned);
    doltliteCmdArgsClear(&args);
    return;
  }

  /* zUrl points into cs->refs.aRemotes, which a fetch may reallocate. */
  zUrlOwned = sqlite3_mprintf("%s", zUrl);
  if( !zUrlOwned ){
    rc = SQLITE_NOMEM;
    sqlite3_result_error_nomem(ctx);
    goto fetch_done;
  }

  if( args.nPositional>1 ){
    FetchPlanItem *aPlan = 0;
    int nPlan = 0;
    int nPlanAlloc = 0;
    for(i=1; i<args.nPositional && rc==SQLITE_OK; i++){
      const char *zSpec = args.azPositional[i];
      int bGlob = 0;
      char *zTrackRemote = 0;
      char *zSrcPat = 0;
      char *zDstPat = 0;
      int prc;
      int k;
      /* A name with no colon is one branch. Reject it here so a later
      ** invalid spec cannot leave this one already installed. */
      if( !strchr(zSpec, ':') ){
        const char *zBranch = remoteSqlStripPrefix(zSpec, REMOTE_HEADS_PREFIX);
        if( !fetchSpecNamePresent(azNames, nNames, zBranch) ){
          rc = fetchSpecResultInvalid(ctx, db,
              "fetch failed: invalid ref spec: '%s'", zBranch);
        }else{
          rc = fetchPlanAppend(&aPlan, &nPlan, &nPlanAlloc,
                               zRemoteName, zBranch, zBranch, 0);
          if( rc==SQLITE_NOMEM ) sqlite3_result_error_nomem(ctx);
        }
        continue;
      }
      prc = fetchSpecParseColon(zSpec, &bGlob, &zTrackRemote, &zSrcPat, &zDstPat);
      if( prc==SQLITE_NOMEM ){
        rc = SQLITE_NOMEM;
        sqlite3_result_error_nomem(ctx);
      }else if( prc!=SQLITE_OK ){
        rc = fetchSpecResultInvalid(ctx, db, "invalid fetch spec: '%s'", zSpec);
      }else if( bGlob ){
        int bSeen = 0;
        for(k=0; k<nNames && rc==SQLITE_OK; k++){
          const char *zCap = 0;
          int nCap = 0;
          if( fetchPatMatch(zSrcPat, azNames[k], &zCap, &nCap) ){
            char *zTrack = fetchPatApply(zDstPat, zCap, nCap);
            if( !zTrack ){
              rc = SQLITE_NOMEM;
              sqlite3_result_error_nomem(ctx);
            }else if( !doltliteUserRefNameIsValid(zTrack) ){
              rc = fetchSpecResultInvalid(ctx, db,
                  "invalid fetch spec: '%s'", zSpec);
            }else{
              bSeen = 1;
              rc = fetchPlanAppend(&aPlan, &nPlan, &nPlanAlloc,
                                   zTrackRemote, azNames[k], zTrack, 1);
              if( rc==SQLITE_NOMEM ) sqlite3_result_error_nomem(ctx);
            }
            sqlite3_free(zTrack);
          }
        }
        if( rc==SQLITE_OK && !bSeen ){
          rc = fetchSpecResultInvalid(ctx, db, "invalid fetch spec: '%s'", zSpec);
        }
      }else if( !doltliteUserRefNameIsValid(zDstPat) ){
        rc = fetchSpecResultInvalid(ctx, db, "invalid fetch spec: '%s'", zSpec);
      }else if( !fetchSpecNamePresent(azNames, nNames, zSrcPat) ){
        rc = fetchSpecResultInvalid(ctx, db,
            "fetch failed: invalid ref spec: '%s'", zSrcPat);
      }else{
        rc = fetchPlanAppend(&aPlan, &nPlan, &nPlanAlloc,
                             zTrackRemote, zSrcPat, zDstPat, 0);
        if( rc==SQLITE_NOMEM ) sqlite3_result_error_nomem(ctx);
      }
      sqlite3_free(zTrackRemote);
      sqlite3_free(zSrcPat);
      sqlite3_free(zDstPat);
    }
    for(i=0; i<nPlan && rc==SQLITE_OK; i++){
      int missing = 0;
      rc = remoteSqlFetchOne(ctx, db, cs, pRemote, zUrlOwned,
                             aPlan[i].zTrackRemote, aPlan[i].zSrcBranch,
                             aPlan[i].zTrackBranch,
                             aPlan[i].bIgnoreMissing ? &missing : 0);
      if( aPlan[i].bIgnoreMissing && missing ) rc = SQLITE_OK;
    }
    fetchPlanFree(aPlan, nPlan);
  }else{
    for(i=0; i<nNames && rc==SQLITE_OK; i++){
      int missing = 0;
      rc = remoteSqlFetchOne(ctx, db, cs, pRemote, zUrlOwned, zRemoteName,
                             azNames[i], azNames[i], &missing);
      if( missing ){
        sqlite3_free(azNames[i]);
        azNames[i] = 0;
        rc = SQLITE_OK;
      }
    }
  }

  if( rc==SQLITE_OK && bPrune ){
    rc = remoteSqlPruneTracking(ctx, db, zRemoteName, azNames, nNames, 0);
  }
  if( rc==SQLITE_OK ) remoteSqlSealAutocommitResult(ctx, db);

fetch_done:
  pRemote->xClose(pRemote);
  /* installFetchedRefs reloaded disk under the lock. A peer commit on
  ** this branch is in that reload, and the change signal is gone. */
  doltliteNoteSessionMissedDiskTip(db);
  doltliteFreeStringArray(azNames, nNames);
  sqlite3_free(zRemoteOwned);
  sqlite3_free(zUrlOwned);
  doltliteCmdArgsClear(&args);
}

static int pullCheckNotDirty(
  sqlite3_context *ctx,
  sqlite3 *db,
  DoltliteTxnState *pSavedState,
  ProllyHash *pIgnoredCat
){
  char *zErr = 0;
  int dirty = 0;
  int rc = doltliteSeparateIgnoredChanges(db, &dirty, pIgnoredCat, &zErr);
  if( rc!=SQLITE_OK ){
    remoteSqlRestoreAndReport(ctx, db, pSavedState, rc, zErr);
    sqlite3_free(zErr);
    return rc;
  }
  sqlite3_free(zErr);
  if( dirty ){
    remoteSqlRestoreAndReport(ctx, db, pSavedState, SQLITE_ERROR,
                              "cannot merge with uncommitted changes");
    return SQLITE_ERROR;
  }
  return SQLITE_OK;
}

static void pullIntegrateMerge(
  sqlite3_context *ctx,
  sqlite3 *db,
  ChunkStore *cs,
  const char *zRemoteName,
  const char *zRemoteBranch,
  const char *zLocalBranch,
  const ProllyHash *pTrackingCommit,
  int bFfOnly,
  int bNoFf,
  int bSquash,
  DoltliteTxnState *pSavedState,
  ProllyHash *pIgnoredCat
){
  char zTrackingHash[PROLLY_HASH_SIZE*2+1];
  const char *zMergeUrl = 0;
  char *zMergeMsg;
  int rc;

  if( strcmp(zRemoteName, "origin")==0
   && chunkStoreOriginSourceEnabled(cs) ){
    remoteSqlRestoreAndReport(
      ctx, db, pSavedState, SQLITE_ERROR,
      "cannot merge a non-fast-forward pull in a lazy store; "
      "materialize the store first");
    return;
  }
  if( pullCheckNotDirty(ctx, db, pSavedState, pIgnoredCat)!=SQLITE_OK ){
    return;
  }
  /* Merge owns txn save/restore; drop pull's snapshot first. */
  doltliteTxnStateClear(pSavedState);
  /* Fetch already stored this commit on the tracking ref. Merging the
  ** "<remote>/<branch>" name would prefer a local branch of that name
  ** and leave the fetched commit out. The message names the remote
  ** branch and the remote URL, not the tracking ref. */
  chunkStoreFindRemote(cs, zRemoteName, &zMergeUrl);
  doltliteHashToHex(pTrackingCommit, zTrackingHash);
  zMergeMsg = sqlite3_mprintf("Merge branch '%s' of %s into %s",
                              zRemoteBranch,
                              zMergeUrl ? zMergeUrl : zRemoteName,
                              zLocalBranch);
  if( !zMergeMsg ){
    sqlite3_result_error_nomem(ctx);
    return;
  }
  rc = doltliteMergeRef(db, ctx, zTrackingHash, zMergeMsg, 0, 0,
                        bNoFf, bFfOnly, 0, bSquash);
  sqlite3_free(zMergeMsg);
  if( rc!=SQLITE_OK ){
    return;
  }
  /* Pull returns 0 on success, not the merge commit hash. */
  doltliteNoteSessionMissedDiskTip(db);
  sqlite3_result_int(ctx, 0);
}

static void pullIntegrateFastForward(
  sqlite3_context *ctx,
  sqlite3 *db,
  ChunkStore *cs,
  const char *zLocalBranch,
  const ProllyHash *pLocalCommit,
  const ProllyHash *pTrackingCommit,
  DoltliteTxnState *pSavedState,
  ProllyHash *pIgnoredCat
){
  ProllyHash cleanWorkingSet, commitCat, workingCat, tip;
  char *zErr = 0;
  int found = 0;
  int rc;

  doltliteGetSessionWorkingSetBasis(db, &cleanWorkingSet);
  if( pullCheckNotDirty(ctx, db, pSavedState, pIgnoredCat)!=SQLITE_OK ){
    return;
  }

  rc = doltliteEnsureWriteTxnAndSavepoints(db);
  if( rc!=SQLITE_OK ){
    remoteSqlRestoreAndReport(ctx, db, pSavedState, rc, 0);
    return;
  }

  /* Graft ignored tables onto the pulled commit before the branch moves.
  ** The tip and that working catalog commit together. The staged catalog
  ** stays the commit's, so an ignored table is not staged. A failure before
  ** that commit leaves the branch at its old tip. */
  memset(&commitCat, 0, sizeof(commitCat));
  memset(&workingCat, 0, sizeof(workingCat));
  rc = doltliteCommitCatalogHash(db, pTrackingCommit, &commitCat);
  if( rc==SQLITE_OK ){
    rc = doltliteAttachIgnoredCatalog(db, &commitCat, pIgnoredCat,
                                      &workingCat, &zErr);
  }
  if( rc!=SQLITE_OK ){
    remoteSqlRestoreAndReport(ctx, db, pSavedState, rc,
        zErr ? zErr : "failed to update working tree from branch");
    sqlite3_free(zErr);
    return;
  }
  sqlite3_free(zErr);
  rc = doltliteCompareAndAdvanceBranch(
      db, pLocalCommit, &cleanWorkingSet, pTrackingCommit,
      &commitCat, &workingCat);
  if( rc!=SQLITE_OK ){
    int tipRc = chunkStoreReadDiskBranchTip(
        cs, zLocalBranch, &tip, &found);
    if( tipRc==SQLITE_OK && found
     && prollyHashCompare(&tip, pTrackingCommit)==0 ){
      /* The tip and working catalog are already durable. Restoring the
      ** saved session would point this connection at the old head. */
      doltliteTxnStateClear(pSavedState);
      remoteSqlResultError(ctx, rc,
                           "failed to update working tree from branch");
      return;
    }
    if( rc==SQLITE_BUSY ){
      doltliteCmdResultPeerBranchBusy(ctx, "pull");
      (void)doltliteRestoreTxnStateOnFailure(db, pSavedState, rc);
    }else{
      remoteSqlRestoreAndReport(ctx, db, pSavedState, rc,
                                "failed to update working tree from branch");
    }
    return;
  }
  doltliteTxnStateClear(pSavedState);
  rc = doltliteVcSealBranchStyleTxn(db);
  if( rc!=SQLITE_OK ){
    doltliteVcResultSealError(ctx, db, rc);
    return;
  }
  doltliteNoteSessionMissedDiskTip(db);
  sqlite3_result_int(ctx, 0);
}

/* The local half of a pull: fast-forward or merge the fetched tracking
** commit into the session branch. It runs as a scoped command does. */
static void doltPullIntegrate(
  sqlite3_context *ctx,
  const char *zRemoteName,
  const char *zRemoteBranch,
  int bFfOnly,
  int bNoFf,
  int bSquash,
  DoltliteTxnState *pSavedState
){
  sqlite3 *db = sqlite3_context_db_handle(ctx);
  ChunkStore *cs = doltliteGetChunkStore(db);
  const char *zLocalBranch;
  ProllyHash trackingCommit, localCommit, ancestor, ignoredCat;
  int rc;

  memset(&ignoredCat, 0, sizeof(ignoredCat));
  rc = chunkStoreFindTracking(
      cs, zRemoteName, zRemoteBranch, &trackingCommit);
  if( rc!=SQLITE_OK || prollyHashIsEmpty(&trackingCommit) ){
    remoteSqlRestoreAndReport(ctx, db, pSavedState, SQLITE_ERROR,
                              "tracking branch not found after fetch");
    return;
  }

  zLocalBranch = doltliteGetSessionBranch(db);
  if( !zLocalBranch ){
    remoteSqlRestoreAndReport(ctx, db, pSavedState, SQLITE_ERROR,
                              "cannot pull in detached head");
    return;
  }
  rc = chunkStoreFindBranch(cs, zLocalBranch, &localCommit);
  if( rc!=SQLITE_OK ){
    remoteSqlRestoreAndReport(ctx, db, pSavedState, rc,
                              "current branch not found after fetch");
    return;
  }

  {
    u8 activeMerge = 0;
    u8 isRebasing = 0;
    const char *zBlock = 0;
    doltliteGetSessionMergeState(db, &activeMerge, 0, 0);
    doltliteGetSessionRebaseState(db, &isRebasing, 0, 0, 0, 0);
    if( doltliteSessionHasConstraintViolations(db) ){
      zBlock = "cannot merge with unresolved constraint violations";
    }else if( doltliteSessionHasPendingReplayCommit(db) ){
      zBlock = "a replay is already in progress";
    }else if( doltliteSessionHasUnresolvedConflicts(db) ){
      zBlock = "cannot merge with unresolved conflicts";
    }else if( activeMerge ){
      zBlock = "cannot merge while a merge is in progress";
    }else if( isRebasing ){
      zBlock = "cannot merge while a rebase is in progress";
    }
    if( zBlock ){
      remoteSqlRestoreAndReport(ctx, db, pSavedState, SQLITE_ERROR, zBlock);
      return;
    }
  }

  if( prollyHashCompare(&localCommit, &trackingCommit)==0 ){
    /* Nothing new to merge. A dirty working set is still refused.
    ** A branch that is ahead of the remote is not this case: that pull
    ** returns 0 and keeps the uncommitted edits. An ignored untracked
    ** table is not a change. */
    if( pullCheckNotDirty(ctx, db, pSavedState, &ignoredCat)!=SQLITE_OK ){
      return;
    }
    doltliteNoteSessionMissedDiskTip(db);
    remoteSqlClearAndSucceed(ctx, pSavedState);
    return;
  }

  rc = doltliteFindAncestor(db, &trackingCommit, &localCommit, &ancestor);
  if( rc!=SQLITE_OK ){
    remoteSqlRestoreAndReport(ctx, db, pSavedState, rc, 0);
    return;
  }
  if( prollyHashCompare(&ancestor, &trackingCommit)==0 ){
    doltliteNoteSessionMissedDiskTip(db);
    remoteSqlClearAndSucceed(ctx, pSavedState);
    return;
  }
  if( prollyHashCompare(&ancestor, &localCommit)!=0 && bFfOnly ){
    remoteSqlRestoreAndReport(ctx, db, pSavedState, SQLITE_ERROR,
                              "fatal: Not possible to fast-forward, aborting");
    return;
  }
  if( prollyHashCompare(&ancestor, &localCommit)!=0 || bNoFf || bSquash ){
    pullIntegrateMerge(ctx, db, cs, zRemoteName, zRemoteBranch, zLocalBranch,
                       &trackingCommit, bFfOnly, bNoFf, bSquash,
                       pSavedState, &ignoredCat);
    return;
  }

  pullIntegrateFastForward(ctx, db, cs, zLocalBranch, &localCommit,
                           &trackingCommit, pSavedState, &ignoredCat);
}


static void doltPullParsed(
  sqlite3_context *ctx,
  const char *zRemoteName,
  const char *zRemoteBranch,
  int bFfOnly,
  int bNoFf,
  int bSquash,
  int bFetchAll,
  int bPrune
){
  sqlite3 *db = sqlite3_context_db_handle(ctx);
  ChunkStore *cs = doltliteGetChunkStore(db);
  DoltliteRemote *pRemote = 0;
  const char *zUrl = 0;
  DoltliteTxnState savedState;
  char **azKeep = 0;
  int nKeep = 0;
  int rc;

  memset(&savedState, 0, sizeof(savedState));

  rc = doltliteSaveTxnState(db, &savedState);
  if( rc!=SQLITE_OK ){
    (void)doltliteVcSealSavepointError(db);
    sqlite3_result_error_code(ctx, rc);
    return;
  }

  rc = remoteSqlOpenNamedRemote(db, cs, zRemoteName, 0, &zUrl, &pRemote);
  if( remoteSqlReportOpenError(ctx, db, rc, &savedState) ) return;

  /* No branch argument fetches every remote branch, as dolt_fetch does,
  ** then merges this branch's upstream. An explicit branch fetches only
  ** that one. Tags ride along with the commits those fetches install.
  ** --prune needs the remote's branch list either way, and unlike fetch
  ** it is allowed together with a branch. */
  if( bFetchAll || bPrune ){
    if( remoteSqlReadRemoteBranches(ctx, db, &pRemote, &savedState,
                                    &azKeep, &nKeep)!=SQLITE_OK ){
      return;
    }
  }
  if( bFetchAll ){
    char *zUrlOwned = 0;
    int i;
    /* zUrl points into cs->refs.aRemotes, which a fetch may reallocate. */
    zUrlOwned = sqlite3_mprintf("%s", zUrl);
    if( !zUrlOwned ){
      pRemote->xClose(pRemote);
      doltliteFreeStringArray(azKeep, nKeep);
      remoteSqlRestoreAndReport(ctx, db, &savedState, SQLITE_NOMEM, 0);
      return;
    }
    pRemote->xClose(pRemote);
    pRemote = 0;
    for(i=0; i<nKeep && rc==SQLITE_OK; i++){
      char *zFetchErr = 0;
      int missing = 0;
      if( !azKeep[i] ) continue;
      rc = remoteSqlFetchBranch(db, cs, 0, zUrlOwned, zRemoteName,
                                azKeep[i], azKeep[i], &missing, &zFetchErr);
      if( missing && strcmp(azKeep[i], zRemoteBranch)!=0 ){
        sqlite3_free(zFetchErr);
        sqlite3_free(azKeep[i]);
        azKeep[i] = 0;
        rc = SQLITE_OK;
        continue;
      }
      if( rc!=SQLITE_OK ){
        remoteSqlRestoreAndReport(ctx, db, &savedState, rc,
            zFetchErr ? zFetchErr : "fetch failed");
        sqlite3_free(zFetchErr);
        sqlite3_free(zUrlOwned);
        doltliteFreeStringArray(azKeep, nKeep);
        return;
      }
    }
    sqlite3_free(zUrlOwned);
  }else{
    char *zFetchErr = 0;
    int missingBranch = 0;
    rc = remoteSqlFetchBranch(db, cs, pRemote, zUrl, zRemoteName,
                              zRemoteBranch, zRemoteBranch,
                              &missingBranch, &zFetchErr);
    pRemote->xClose(pRemote);
    pRemote = 0;
    if( rc!=SQLITE_OK ){
      doltliteFreeStringArray(azKeep, nKeep);
      remoteSqlRestoreAndReport(ctx, db, &savedState, rc,
          zFetchErr ? zFetchErr : "fetch failed");
      sqlite3_free(zFetchErr);
      return;
    }
  }
  if( rc==SQLITE_OK && bPrune ){
    rc = remoteSqlPruneTracking(ctx, db, zRemoteName, azKeep, nKeep,
                                &savedState);
    if( rc!=SQLITE_OK ){
      doltliteFreeStringArray(azKeep, nKeep);
      return;
    }
  }
  /* Fetch-all only visits branches the remote still lists. The branch
  ** this pull would merge can be gone, and its old tracking ref must
  ** not be fast-forwarded into the session. */
  if( rc==SQLITE_OK && bFetchAll
   && !fetchSpecNamePresent(azKeep, nKeep, zRemoteBranch) ){
    doltliteFreeStringArray(azKeep, nKeep);
    remoteSqlRestoreAndReport(ctx, db, &savedState, SQLITE_NOTFOUND,
        "fetch failed: branch not found on remote");
    return;
  }
  doltliteFreeStringArray(azKeep, nKeep);
  azKeep = 0;

  {
    DoltliteCmdScope scope;
    rc = doltliteCommandScopeEnter(ctx, &scope);
    if( rc!=SQLITE_OK ){
      (void)doltliteRestoreTxnStateOnFailure(db, &savedState, rc);
      return;
    }
    doltPullIntegrate(ctx, zRemoteName, zRemoteBranch, bFfOnly, bNoFf,
                      bSquash, &savedState);
    doltliteCommandScopeLeave(ctx, &scope);
  }
}

static void doltPullFunc(sqlite3_context *ctx, int argc, sqlite3_value **argv){
  sqlite3 *db = sqlite3_context_db_handle(ctx);
  ChunkStore *cs = 0;
  DoltliteCmdArgs args;
  int bFfOnly = 0, bNoFf = 0, bSquash = 0, bPrune = 0;
  DoltliteCmdOption aOption[] = {
    { "ff-only", 0, DOLTLITE_CMD_OPTION_FLAG, &bFfOnly, 0 },
    { "no-ff", 0, DOLTLITE_CMD_OPTION_FLAG, &bNoFf, 0 },
    { "squash", 0, DOLTLITE_CMD_OPTION_FLAG, &bSquash, 0 },
    { "prune", 'p', DOLTLITE_CMD_OPTION_FLAG, &bPrune, 0 }
  };
  const char *zBranch = 0;
  const char *zRemote;
  char *zRemoteOwned = 0;
  char *zUpRemote = 0;
  char *zUpBranch = 0;
  const char *zArgErr = 0;
  int rc;

  if( remoteSqlCmdPreamble(ctx, "pull", 0, &cs) ) return;
  rc = doltliteCmdParseArgs(ctx, argc, argv, aOption, ArraySize(aOption),
                            0, &args);
  if( rc!=SQLITE_OK ){
    (void)doltliteVcSealSavepointError(db);
    return;
  }
  if( args.nPositional>2 ) zArgErr = "too many arguments";
  else if( bFfOnly && (bNoFf || bSquash) ){
    zArgErr = "--ff-only cannot be combined with --no-ff or --squash";
  }else if( bSquash && bNoFf ){
    zArgErr = "flags '--squash' and '--no-ff' cannot be used together";
  }else{
    /* The current branch's upstream decides an unnamed remote and branch.
    ** Without one, prefer origin; otherwise use the only configured remote,
    ** which is what dolt_clone('--remote', name) recorded. With no branch
    ** argument every remote branch is fetched first. */
    if( args.nPositional<2 ){
      rc = doltliteCopyBranchUpstream(db, doltliteGetSessionBranch(db),
                                 &zUpRemote, &zUpBranch);
      if( rc==SQLITE_NOMEM ){
        doltliteCmdArgsClear(&args);
        sqlite3_result_error_nomem(ctx);
        return;
      }
      if( rc==SQLITE_OK && args.nPositional==1
       && strcmp(zUpRemote, args.azPositional[0])!=0 ){
        sqlite3_free(zUpRemote);
        sqlite3_free(zUpBranch);
        zUpRemote = 0;
        zUpBranch = 0;
      }
    }
    zBranch = args.nPositional>1 ? args.azPositional[1]
            : zUpBranch ? zUpBranch : doltliteGetSessionBranch(db);
    if( !zBranch ) zArgErr = "cannot pull in detached head";
  }
  if( zArgErr ){
    doltliteCmdArgsClear(&args);
    sqlite3_free(zUpRemote);
    sqlite3_free(zUpBranch);
    doltliteVcResultError(ctx, db, zArgErr);
    return;
  }
  if( remoteSqlRefreshAndResolveRemote(
        ctx, db, cs,
        args.nPositional>0 ? args.azPositional[0] : zUpRemote,
        &zRemote, &zRemoteOwned)==SQLITE_OK ){
    doltPullParsed(ctx, zRemote, zBranch, bFfOnly, bNoFf, bSquash,
                   args.nPositional<=1, bPrune);
    sqlite3_free(zRemoteOwned);
  }
  sqlite3_free(zUpRemote);
  sqlite3_free(zUpBranch);
  doltliteCmdArgsClear(&args);
}

int doltliteRemoteSyncSqlRegister(sqlite3 *db){
  int rc;
  rc = doltliteCreateCommandFunc(db, "dolt_push", -1, doltPushFunc);
  if( rc==SQLITE_OK ) rc = doltliteCreateCommandFunc(db, "dolt_fetch", -1,
                                 doltFetchFunc);
  if( rc==SQLITE_OK ) rc = doltliteCreateCommandFunc(db, "dolt_pull", -1,
                                 doltPullFunc);
  return rc;
}

#endif
