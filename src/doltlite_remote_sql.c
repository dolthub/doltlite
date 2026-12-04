
#ifdef DOLTLITE_PROLLY

#include "sqliteInt.h"
#include "prolly_hash.h"
#include "chunk_store.h"
#include "doltlite_ancestor.h"
#include "doltlite_remote.h"
#include "doltlite_commit.h"
#include "doltlite_internal.h"
#include "doltlite_creds.h"
#include "prolly_btree_int.h"
#include <string.h>
#include <stdlib.h>

#if DOLTLITE_ENABLE_REMOTES

typedef struct RemoteMutationCtx RemoteMutationCtx;
struct RemoteMutationCtx {
  const char *zName;
  const char *zUrl;
  int isDelete;
  int originRequired;
};

static const char *remoteSqlNormalizeName(
  sqlite3_context *ctx,
  const char *zName,
  char **pzOwned
){
  const char *zInput = zName;
  const char *zEnd;
  *pzOwned = 0;
  while( sqlite3Isspace(*zName) ) zName++;
  zEnd = zName + strlen(zName);
  while( zEnd>zName && sqlite3Isspace(zEnd[-1]) ) zEnd--;
  if( zName==zInput && zEnd[0]==0 ) return zName;
  *pzOwned = sqlite3_mprintf("%.*s", (int)(zEnd-zName), zName);
  if( !*pzOwned ) sqlite3_result_error_nomem(ctx);
  return *pzOwned;
}

static int remoteSqlNameIsValid(const char *zName){
  return zName && zName[0]!=0 && strpbrk(zName,
    " \t\n\r./\\!@#$%^&*(){}[],.<>'\"?=+|")==0;
}

static int mutateRemoteRef(sqlite3 *db, ChunkStore *cs, void *pArg){
  RemoteMutationCtx *p = (RemoteMutationCtx*)pArg;
  (void)db;
  if( p->isDelete ){
    const char *zUrl = 0;
    if( strcmp(p->zName, "origin")==0
     && chunkStoreFindRemote(cs, "origin", &zUrl)==SQLITE_OK ){
      int bMissing = 0;
      int rc;
      if( chunkStoreOriginSourceEnabled(cs) ){
        p->originRequired = 1;
        return SQLITE_ERROR;
      }
      rc = doltliteStoreGraphIncomplete(cs, &bMissing);
      if( rc!=SQLITE_OK ) return rc;
      if( bMissing ){
        p->originRequired = 2;
        return SQLITE_ERROR;
      }
    }
    return chunkStoreDeleteRemote(cs, p->zName);
  }
  return chunkStoreAddRemote(cs, p->zName, p->zUrl);
}

/* Lock waits inside a remote belong to the statement that asked for them, so
** they wait exactly as long as this connection's busy_timeout allows. */
static int remoteSqlBusyHandler(void *pArg){
  sqlite3 *db = (sqlite3*)pArg;
  if( sqlite3_is_interrupted(db) && !doltliteVcInterruptDeferred(db, 0) ){
    return 0;
  }
  return sqlite3InvokeBusyHandler(&db->busyHandler);
}

static DoltliteRemote *openRemoteByUrl(
  sqlite3 *db,
  sqlite3_vfs *pVfs,
  const char *zUrl,
  int bWrite
){
  DoltliteRemote *pRemote = 0;
  if( strncmp(zUrl, "file://", 7)==0 ){
    pRemote = bWrite ? doltliteFsRemoteOpen(pVfs, zUrl + 7)
                    : doltliteRemoteOpenReadOnly(pVfs, zUrl);
  }else if( sqlite3_strnicmp(zUrl, "http://", 7)==0
         || sqlite3_strnicmp(zUrl, "https://", 8)==0 ){
    pRemote = doltliteHttpRemoteOpen(zUrl);
    doltliteHttpRemoteSetConnection(pRemote, db);
  }
  if( pRemote ){
    pRemote->db = db;
    doltliteRemoteSetBusyHandler(pRemote, remoteSqlBusyHandler, db);
  }
  return pRemote;
}

static int remoteSqlOpenErrorCode(const char *zUrl){
  return strncmp(zUrl, "file://", 7)==0
      || sqlite3_strnicmp(zUrl, "http://", 7)==0
      || sqlite3_strnicmp(zUrl, "https://", 8)==0 ? SQLITE_CANTOPEN : SQLITE_ERROR;
}

static int remoteSqlPathIsAbs(const char *z){
  if( z[0]=='/' ) return 1;
  if( ((z[0]>='A' && z[0]<='Z') || (z[0]>='a' && z[0]<='z'))
   && z[1]==':' && (z[2]=='/' || z[2]=='\\') ) return 1;
  return 0;
}

/* Drop "." and ".." and repeated slashes. A relative ".." that would leave
** the string stays. The caller frees the result. */
static char *remoteSqlCleanPath(const char *zIn){
  char *zOut;
  char *pWrite;
  const char *z;
  int abs;

  zOut = sqlite3_malloc((int)strlen(zIn) + 2);
  if( !zOut ) return 0;
  pWrite = zOut;
  if( zIn[0]=='/' ){
    abs = 1;
    *pWrite++ = '/';
  }else if( ((zIn[0]>='A' && zIn[0]<='Z') || (zIn[0]>='a' && zIn[0]<='z'))
         && zIn[1]==':' && zIn[2]=='/' ){
    abs = 3;
    memcpy(pWrite, zIn, 3);
    pWrite += 3;
  }else{
    abs = 0;
  }
  z = zIn + abs;
  while( *z ){
    const char *zStart;
    int n;
    while( *z=='/' ) z++;
    if( !*z ) break;
    zStart = z;
    while( *z && *z!='/' ) z++;
    n = (int)(z - zStart);
    if( n==1 && zStart[0]=='.' ) continue;
    if( n==2 && zStart[0]=='.' && zStart[1]=='.' ){
      int bLastDotDot = (pWrite - zOut >= abs + 2
                      && pWrite[-2]=='.' && pWrite[-1]=='.'
                      && (pWrite - zOut == abs + 2 || pWrite[-3]=='/'));
      if( pWrite > zOut + abs && !bLastDotDot ){
        while( pWrite>zOut+abs && pWrite[-1]!='/' ) pWrite--;
        if( pWrite>zOut+abs && pWrite[-1]=='/' ) pWrite--;
      }else if( !abs ){
        if( pWrite>zOut ) *pWrite++ = '/';
        memcpy(pWrite, "..", 2);
        pWrite += 2;
      }
      continue;
    }
    if( pWrite > zOut + abs ) *pWrite++ = '/';
    memcpy(pWrite, zStart, (size_t)n);
    pWrite += n;
  }
  if( pWrite==zOut ) *pWrite++ = '.';
  *pWrite = 0;
  return zOut;
}

/* file://rel.db is stored as file:// plus the directory it was added from,
** so a later push, fetch, or pull does not follow the process's cwd.
** An absolute file URL is only cleaned. The caller frees the result. */
static char *remoteSqlAbsoluteFileUrl(sqlite3_vfs *pVfs, const char *zUrl){
  const char *zRest;
  const char *zSlash;
  const char *zHost;
  const char *zPath;
  char *zHostOwned = 0;
  char *zPathOwned = 0;
  char *zJoined = 0;
  char *zClean = 0;
  char *zCwd = 0;
  char *zAbs = 0;
  char *zOut = 0;
  char *p;
  int nHost;
  int nFull;
  int rc;

  zRest = zUrl + 7;
  zSlash = strchr(zRest, '/');
  if( !zSlash ){
    zHost = zRest;
    zPath = "";
  }else{
    nHost = (int)(zSlash - zRest);
    zHostOwned = sqlite3_mprintf("%.*s", nHost, zRest);
    if( !zHostOwned ) return 0;
    zHost = zHostOwned;
    zPath = zSlash;
  }
  if( zHost[0]=='.' ){
    char *zMoved = sqlite3_mprintf("%s%s", zHost, zPath);
    sqlite3_free(zHostOwned);
    zHostOwned = 0;
    if( !zMoved ) return 0;
    sqlite3_free(zPathOwned);
    zPathOwned = zMoved;
    zHost = "";
    zPath = zPathOwned;
  }
  if( zPath[0]==0 || (zPath[0]!='/' && zPath[0]!='.') ){
    char *zPrefixed = sqlite3_mprintf("/%s", zPath);
    if( !zPrefixed ){
      sqlite3_free(zHostOwned);
      sqlite3_free(zPathOwned);
      return 0;
    }
    sqlite3_free(zPathOwned);
    zPathOwned = zPrefixed;
    zPath = zPathOwned;
  }
  zJoined = sqlite3_mprintf("%s%s", zHost, zPath);
  sqlite3_free(zHostOwned);
  sqlite3_free(zPathOwned);
  zHostOwned = 0;
  zPathOwned = 0;
  if( !zJoined ) return 0;
  for(p=zJoined; *p; p++){
    if( *p=='\\' ) *p = '/';
  }
  zClean = remoteSqlCleanPath(zJoined);
  sqlite3_free(zJoined);
  if( !zClean ) return 0;
  if( !remoteSqlPathIsAbs(zClean) ){
    if( !pVfs ) pVfs = sqlite3_vfs_find(0);
    nFull = pVfs ? pVfs->mxPathname + 1 : 0;
    if( nFull<2 ){
      sqlite3_free(zClean);
      return 0;
    }
    zCwd = sqlite3_malloc(nFull);
    if( !zCwd ){
      sqlite3_free(zClean);
      return 0;
    }
    rc = sqlite3OsFullPathname(pVfs, ".", nFull, zCwd);
    if( rc!=SQLITE_OK && rc!=SQLITE_OK_SYMLINK ){
      sqlite3_free(zCwd);
      sqlite3_free(zClean);
      return 0;
    }
    for(p=zCwd; *p; p++){
      if( *p=='\\' ) *p = '/';
    }
    if( strcmp(zClean, ".")==0 ){
      zAbs = zCwd;
      zCwd = 0;
    }else{
      zAbs = sqlite3_mprintf("%s/%s", zCwd, zClean);
      sqlite3_free(zCwd);
      zCwd = 0;
      if( !zAbs ){
        sqlite3_free(zClean);
        return 0;
      }
    }
    sqlite3_free(zClean);
    zClean = remoteSqlCleanPath(zAbs);
    sqlite3_free(zAbs);
    if( !zClean ) return 0;
  }
  zOut = sqlite3_mprintf("file://%s", zClean);
  sqlite3_free(zClean);
  return zOut;
}

static void remoteSqlResultError(
  sqlite3_context *ctx,
  int rc,
  const char *zMsg
){
  if( rc==SQLITE_INTERRUPT ) zMsg = 0;
  /* NOTFOUND is how this file reports a missing remote or branch to itself.
  ** It is not a result code, and callers test for SQLITE_ERROR. */
  if( rc==SQLITE_NOTFOUND ) rc = SQLITE_ERROR;
  if( zMsg ){
    sqlite3_result_error(ctx, zMsg, -1);
    sqlite3_result_error_code(ctx, rc);
  }else{
    sqlite3_result_error_code(ctx, rc);
  }
}

static const char *remoteSqlRemoteMsg(DoltliteRemote *pRemote, int rc){
  const char *z;
  if( pRemote && pRemote->zMissingChunkError[0] ){
    return pRemote->zMissingChunkError;
  }
  if( pRemote && pRemote->xErrMsg ){
    z = pRemote->xErrMsg(pRemote);
    if( z && z[0] ) return z;
  }
  if( rc==SQLITE_BUSY ) return "database is locked by another connection";
  if( rc==SQLITE_BUSY_SNAPSHOT ) return "push failed (remote refs changed)";
  if( rc==SQLITE_LOCKED ){
    return "remote branch has uncommitted changes and cannot be overwritten by push";
  }
  if( rc==SQLITE_CONSTRAINT ){
    return "not a fast-forward of the remote branch (use force to overwrite)";
  }
  if( rc==SQLITE_AUTH ) return "remote unauthorized";
  if( rc==SQLITE_TOOBIG ) return "remote payload too large";
  return 0;
}

static const char *remoteSqlFetchMsg(DoltliteRemote *pRemote, int rc){
  if( rc==SQLITE_BUSY_SNAPSHOT && !(pRemote && pRemote->xErrMsg
                                    && pRemote->xErrMsg(pRemote)
                                    && pRemote->xErrMsg(pRemote)[0]) ){
    return "fetch failed (another connection collected the fetched data; "
           "retry the fetch)";
  }
  return remoteSqlRemoteMsg(pRemote, rc);
}

static const char *remoteSqlCloneMsg(DoltliteRemote *pRemote, int rc){
  if( rc==SQLITE_BUSY_SNAPSHOT && !(pRemote && pRemote->xErrMsg
                                    && pRemote->xErrMsg(pRemote)
                                    && pRemote->xErrMsg(pRemote)[0]) ){
    return "clone failed (graph changed during install; retry)";
  }
  return remoteSqlRemoteMsg(pRemote, rc);
}

static void remoteSqlRestoreAndReport(
  sqlite3_context *ctx,
  sqlite3 *db,
  ChunkStore *cs,
  DoltliteTxnState *pSavedState,
  int opRc,
  const char *zMsg
){
  int restoreRc;
  (void)cs;
  db->nVcInterruptMask++;
  restoreRc = doltliteRestoreTxnState(db, pSavedState);
  db->nVcInterruptMask--;
  doltliteTxnStateClear(pSavedState);
  if( restoreRc!=SQLITE_OK ){
    sqlite3_result_error_code(ctx, restoreRc);
    return;
  }
  (void)doltliteVcSealSavepointError(db);
  remoteSqlResultError(ctx, opRc, zMsg);
}

static void remoteSqlClearAndSucceed(
  sqlite3_context *ctx,
  DoltliteTxnState *pSavedState
){
  doltliteTxnStateClear(pSavedState);
  sqlite3_result_int(ctx, 0);
}

static void remoteSqlExpireCurrentStatement(sqlite3 *db){
  sqlite3ExpirePreparedStatements(db, 1);
}

static int remoteSqlOpenNamedRemote(
  sqlite3 *db,
  ChunkStore *cs,
  const char *zRemoteName,
  int bWrite,
  const char **pzUrl,
  DoltliteRemote **ppRemote
){
  int rc = chunkStoreFindRemote(cs, zRemoteName, pzUrl);
  if( rc!=SQLITE_OK || !*pzUrl ){
    return SQLITE_NOTFOUND;
  }

  *ppRemote = openRemoteByUrl(db, doltliteRemoteFileVfs(db, cs), *pzUrl, bWrite);
  if( !*ppRemote ){
    return remoteSqlOpenErrorCode(*pzUrl);
  }
  return SQLITE_OK;
}

static int remoteSqlReportOpenError(
  sqlite3_context *ctx,
  sqlite3 *db,
  int rc,
  DoltliteTxnState *pSaved
){
  if( rc==SQLITE_OK ) return 0;
  (void)doltliteVcSealSavepointError(db);
  if( pSaved ) doltliteTxnStateClear(pSaved);
  remoteSqlResultError(ctx, rc,
    rc==SQLITE_NOTFOUND ? "remote not found"
      : rc==SQLITE_CANTOPEN ? "failed to open remote"
      : "failed to open remote (URL must start with file:// or http://)");
  return 1;
}

static int remoteSqlResetSessionToCommit(
  sqlite3 *db,
  const char *zBranch,
  const ProllyHash *pCommitHash,
  ProllyHash *pOutCatHash
){
  ChunkStore *cs = doltliteGetChunkStore(db);
  ProllyHash catHash;
  int rc;

  if( pOutCatHash ) memset(pOutCatHash, 0, sizeof(*pOutCatHash));
  if( !cs ) return SQLITE_ERROR;
  rc = doltliteCommitCatalogHash(db, pCommitHash, &catHash);
  if( rc!=SQLITE_OK ) return rc;

  if( zBranch ){
    rc = doltliteSetSessionBranch(db, zBranch);
    if( rc!=SQLITE_OK ) return rc;
  }
  rc = doltliteHardReset(db, &catHash);
  if( rc==SQLITE_OK ){
    doltliteSetSessionHead(db, pCommitHash);
    rc = doltliteSetSessionStaged(db, &catHash);
  }
  if( rc==SQLITE_OK && pOutCatHash ){
    *pOutCatHash = catHash;
  }
  return rc;
}

/* The clone commit is already durable. Put the saved refs back and commit
** them under the store lock: a refresh with nothing pending would reload the
** clone and the undo would not land. SQLITE_OK means disk matches the
** pre-clone snapshot. Any other code means that clone is still the root. */
static int remoteSqlUndoInstalledClone(
  ChunkStore *cs,
  const DoltliteTxnState *pSaved
){
  u8 *pData;
  int nData;
  int locked;
  int rc;

  pData = 0;
  nData = 0;
  locked = 0;
  if( prollyHashCompare(&cs->refs.committedRefsHash,
                        &pSaved->committedRefsHash)==0
   && prollyHashCompare(refsTableGetHash(&cs->refs), &pSaved->refsHash)==0 ){
    return SQLITE_OK;
  }

  rc = chunkStoreLockAndRefresh(cs);
  if( rc!=SQLITE_OK ) return rc;
  locked = 1;
  if( cs->staging.nPending>0 || cs->staging.nRecentUncommitted>0 ){
    chunkStoreRollback(cs);
  }
  if( prollyHashCompare(&cs->refs.committedRefsHash,
                        &pSaved->committedRefsHash)==0
   && prollyHashCompare(refsTableGetHash(&cs->refs), &pSaved->refsHash)==0 ){
    chunkStoreUnlock(cs);
    return SQLITE_OK;
  }

  /* An empty refs root over chunks already stored will not open. */
  if( prollyHashIsEmpty(&pSaved->refsHash) ){
    rc = SQLITE_ERROR;
  }else{
    rc = chunkStoreGet(cs, &pSaved->refsHash, &pData, &nData);
    if( rc==SQLITE_OK ){
      rc = chunkStoreInstallRefsBlob(cs, pData, nData);
    }
    sqlite3_free(pData);
  }
  if( rc==SQLITE_OK ) rc = chunkStoreCommit(cs);
  if( rc!=SQLITE_OK ) chunkStoreRollback(cs);
  if( locked ) chunkStoreUnlock(cs);
  return rc;
}

/* Undo a committed clone, then restore the saved session. If that commit
** cannot land, leave the clone in place: restoring the saved session would
** acknowledge later writes against a catalog disk no longer has. */
static void remoteSqlFailAfterCloneCommit(
  sqlite3_context *ctx,
  sqlite3 *db,
  ChunkStore *cs,
  DoltliteTxnState *pSaved,
  int opRc,
  const char *zMsg
){
  int undoRc;
  undoRc = remoteSqlUndoInstalledClone(cs, pSaved);
  if( undoRc==SQLITE_OK ){
    remoteSqlRestoreAndReport(ctx, db, cs, pSaved, opRc, zMsg);
    return;
  }
  doltliteTxnStateClear(pSaved);
  doltliteInvalidateSessionWorkingState(db);
  (void)doltliteVcSealSavepointError(db);
  remoteSqlResultError(ctx, opRc, zMsg);
}

static int remoteSqlSelectLazyRevision(
  sqlite3 *db,
  Btree *pBtree,
  ChunkStore *cs,
  const char *zRevision
){
  ProllyHash commitHash;
  ProllyHash catalogHash;
  char *zBranch = 0;
  int rc;

  memset(&commitHash, 0, sizeof(commitHash));
  memset(&catalogHash, 0, sizeof(catalogHash));
  rc = doltliteResolveOpenRevision(
      cs, zRevision, &commitHash, &catalogHash, &zBranch, 0);
  if( rc!=SQLITE_OK ){
    sqlite3_free(zBranch);
    return rc;
  }

  if( zBranch ){
    rc = doltliteSetSessionBranch(db, zBranch);
    sqlite3_free(zBranch);
    if( rc!=SQLITE_OK ) return rc;
    pBtree->headCommit = commitHash;
    pBtree->isDetached = 0;
    pBtree->bDeferredOpen = 1;
    return SQLITE_OK;
  }

  rc = doltliteSwitchCatalog(db, &catalogHash);
  if( rc!=SQLITE_OK ) return rc;
  pBtree->headCommit = commitHash;
  memset(&pBtree->vc, 0, sizeof(pBtree->vc));
  pBtree->vc.stagedCatalog = catalogHash;
  pBtree->isRebasing = 0;
  memset(&pBtree->preRebaseWorkingCat, 0,
         sizeof(pBtree->preRebaseWorkingCat));
  memset(&pBtree->rebaseOntoCommit, 0,
         sizeof(pBtree->rebaseOntoCommit));
  sqlite3_free(pBtree->zRebaseOrigBranch);
  pBtree->zRebaseOrigBranch = 0;
  sqlite3_free(pBtree->zRebaseReturnBranch);
  pBtree->zRebaseReturnBranch = 0;
  pBtree->isDetached = 1;
  pBtree->bDeferredOpen = 0;
  pBtree->bCatalogDropped = 0;
  btreeStoreCommittedFromCurrent(pBtree, &catalogHash);
  btreeMarkWorkingStateChanged(pBtree, 0);
  return SQLITE_OK;
}

static void doltRemoteFunc(sqlite3_context *ctx, int argc, sqlite3_value **argv){
  sqlite3 *db = sqlite3_context_db_handle(ctx);
  ChunkStore *cs = doltliteGetChunkStore(db);
  RemoteMutationCtx m;
  const char *zAction;
  const char *zName;
  int rc;

  if( doltliteCmdRejectInWriteStatement(ctx, "remote") ) return;
  if( doltliteCmdRejectDetached(ctx) ) return;
  if( doltliteCmdRejectReadOnly(ctx) ) return;
  if( !cs ){
    doltliteVcResultError(ctx, db, doltliteIsStockSqliteDb(db)
        ? doltliteVcUnavailableMessage(db) : "no database");
    return;
  }
  if( argc<2 ){
    doltliteVcResultError(ctx, db, "usage: dolt_remote(action, name [, url])");
    return;
  }

  memset(&m, 0, sizeof(m));

  rc = doltliteValueText(argv[0], &zAction);
  if( rc==SQLITE_OK ) rc = doltliteValueText(argv[1], &zName);
  if( rc!=SQLITE_OK ){
    sqlite3_result_error_code(ctx, rc);
    return;
  }
  if( !zAction || !zName ){
    doltliteVcResultError(ctx, db, "action and name required");
    return;
  }

  if( strcmp(zAction, "add")==0 ){
    const char *zUrl;
    const char *zNormalizedName;
    char *zOwnedName;
    char *zUrlOwned = 0;
    if( argc<3 ){
      doltliteVcResultError(ctx, db, "url required for add");
      return;
    }
    if( argc>3 ){
      doltliteVcResultError(ctx, db, "too many arguments");
      return;
    }
    rc = doltliteValueText(argv[2], &zUrl);
    if( rc!=SQLITE_OK ){
      sqlite3_result_error_code(ctx, rc);
      return;
    }
    if( !zUrl ){
      doltliteVcResultError(ctx, db, "url required for add");
      return;
    }
    zNormalizedName = remoteSqlNormalizeName(ctx, zName, &zOwnedName);
    if( !zNormalizedName ) return;
    if( !remoteSqlNameIsValid(zNormalizedName) ){
      sqlite3_free(zOwnedName);
      doltliteVcResultError(ctx, db, "remote name invalid");
      return;
    }
    if( strncmp(zUrl, "file://", 7)==0 ){
      zUrlOwned = remoteSqlAbsoluteFileUrl(doltliteRemoteFileVfs(db, cs), zUrl);
      if( !zUrlOwned ){
        sqlite3_free(zOwnedName);
        doltliteVcResultError(ctx, db, "failed to resolve remote URL");
        return;
      }
      zUrl = zUrlOwned;
    }
    m.zName = zNormalizedName;
    m.zUrl = zUrl;
    rc = doltliteMutateRefs(db, mutateRemoteRef, &m);
    sqlite3_free(zOwnedName);
    sqlite3_free(zUrlOwned);
    if( rc!=SQLITE_OK ){
      (void)doltliteVcSealSavepointError(db);
      remoteSqlResultError(ctx, rc,
        rc==SQLITE_ERROR ? "remote already exists" : 0);
      return;
    }
  }else if( strcmp(zAction, "remove")==0 || strcmp(zAction, "rm")==0 ){
    const char *zNormalizedName;
    char *zOwnedName;
    if( argc>2 ){
      doltliteVcResultError(ctx, db, "too many arguments");
      return;
    }
    zNormalizedName = remoteSqlNormalizeName(ctx, zName, &zOwnedName);
    if( !zNormalizedName ) return;
    m.zName = zNormalizedName;
    m.isDelete = 1;
    rc = doltliteMutateRefs(db, mutateRemoteRef, &m);
    sqlite3_free(zOwnedName);
    if( rc!=SQLITE_OK ){
      (void)doltliteVcSealSavepointError(db);
      remoteSqlResultError(ctx, rc,
        m.originRequired==1 ? "cannot remove origin while lazy origin is enabled"
        : m.originRequired ? "cannot remove origin: this lazy clone still reads missing chunks from it"
        : rc==SQLITE_NOTFOUND ? "remote not found" : 0);
      return;
    }
  }else{
    doltliteVcResultError(ctx, db, "unknown action: use 'add' or 'remove'");
    return;
  }

  rc = doltliteVcSealAutocommitSavepoint(db);
  if( rc!=SQLITE_OK ){
    doltliteVcResultSealError(ctx, db, rc);
    return;
  }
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

typedef struct UpstreamMutation UpstreamMutation;
struct UpstreamMutation {
  const char *zBranch;
  const char *zRemote;
  const char *zRemoteBranch;
};

static int mutateUpstream(sqlite3 *db, ChunkStore *cs, void *pArg){
  UpstreamMutation *p = (UpstreamMutation*)pArg;
  (void)db;
  if( chunkStoreFindBranch(cs, p->zBranch, 0)!=SQLITE_OK ) return SQLITE_NOTFOUND;
  if( !p->zRemote ){
    int rc = chunkStoreDeleteUpstream(cs, p->zBranch);
    return rc==SQLITE_NOTFOUND ? SQLITE_OK : rc;
  }
  return chunkStoreSetUpstream(cs, p->zBranch, p->zRemote, p->zRemoteBranch);
}

/* A null zRemote clears the upstream. */
int doltliteSetBranchUpstream(
  sqlite3 *db,
  const char *zBranch,
  const char *zRemote,
  const char *zRemoteBranch
){
  UpstreamMutation m;
  m.zBranch = zBranch;
  m.zRemote = zRemote;
  m.zRemoteBranch = zRemoteBranch;
  return doltliteMutateRefs(db, mutateUpstream, &m);
}

/* Copies, because a fetch or push may reallocate the refs arrays. */
static int remoteSqlCopyUpstream(
  sqlite3 *db,
  const char *zBranch,
  char **pzRemote,
  char **pzRemoteBranch
){
  const char *zRemote = 0;
  const char *zRemoteBranch = 0;
  *pzRemote = 0;
  *pzRemoteBranch = 0;
  /* A stock SQLite file has no chunk store. */
  if( !zBranch || !doltliteGetChunkStore(db)
   || chunkStoreFindUpstream(doltliteGetChunkStore(db), zBranch,
                             &zRemote, &zRemoteBranch)!=SQLITE_OK ){
    return SQLITE_NOTFOUND;
  }
  *pzRemote = sqlite3_mprintf("%s", zRemote);
  *pzRemoteBranch = sqlite3_mprintf("%s", zRemoteBranch);
  if( !*pzRemote || !*pzRemoteBranch ){
    sqlite3_free(*pzRemote);
    sqlite3_free(*pzRemoteBranch);
    *pzRemote = 0;
    *pzRemoteBranch = 0;
    return SQLITE_NOMEM;
  }
  return SQLITE_OK;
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
  const char *zRef = zRefSpec;
  const char *zColon = zRefSpec ? strchr(zRefSpec, ':') : 0;
  char *zSrc = 0;
  char *zDelete = 0;
  ProllyHash srcCommit;
  PushTrackingMutation mutation;
  int bBranch = 0;
  int bHeadRef = 0;
  int bTagRef = 0;
  int bTagDelete = 0;
  int bLocalLock = 0;
  int bPrecondition = 0;
  int rc;

  if( pbRejected ) *pbRejected = 0;
  if( !cs ){ doltliteVcResultError(ctx, db, "no database"); return SQLITE_ERROR; }
  memset(&srcCommit, 0, sizeof(srcCommit));

  /* ":refs/tags/<tag>" deletes a remote tag, as in git. Dolt refuses it as an
  ** unsupported mapping; mapping a source onto a tag is still refused. */
  if( zColon==zRefSpec && zColon
   && strncmp(zColon+1, REMOTE_TAGS_PREFIX, strlen(REMOTE_TAGS_PREFIX))==0 ){
    bTagDelete = 1;
    zRef = zColon + 1 + strlen(REMOTE_TAGS_PREFIX);
    if( !zRef[0] ){
      (void)doltliteVcSealSavepointError(db);
      remoteSqlResultError(ctx, SQLITE_MISUSE,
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
    zSrc = sqlite3_mprintf("%.*s", (int)(zColon - zRefSpec), zRefSpec);
    if( !zSrc ){ sqlite3_result_error_nomem(ctx); return SQLITE_NOMEM; }
    zRef = remoteSqlStripPrefix(zDst, REMOTE_HEADS_PREFIX);
    /* Destination uses the same rules as dolt_branch. */
    if( !doltliteUserRefNameIsValid(zRef) ){
      sqlite3_free(zSrc);
      doltliteVcResultError(ctx, db, "invalid branch name");
      return SQLITE_ERROR;
    }
  }else if( zRef && !bTagDelete ){
    if( zRef[0]==':' ){
      const char *zBranch = remoteSqlStripPrefix(zRef+1, REMOTE_HEADS_PREFIX);
      if( zBranch!=zRef+1 ){
        zDelete = sqlite3_mprintf(":%s", zBranch);
        if( !zDelete ){ sqlite3_result_error_nomem(ctx); return SQLITE_NOMEM; }
        zRef = zDelete;
      }
    }else if( strncmp(zRef, REMOTE_TAGS_PREFIX, strlen(REMOTE_TAGS_PREFIX))==0 ){
      bTagRef = 1;
      zRef += strlen(REMOTE_TAGS_PREFIX);
    }else if( strncmp(zRef, REMOTE_HEADS_PREFIX, strlen(REMOTE_HEADS_PREFIX))==0 ){
      bHeadRef = 1;
      zRef += strlen(REMOTE_HEADS_PREFIX);
    }
  }

  rc = remoteSqlRefreshLocal(db, cs);
  if( rc!=SQLITE_OK ){
    sqlite3_free(zSrc);
    sqlite3_free(zDelete);
    (void)doltliteVcSealSavepointError(db);
    remoteSqlResultError(ctx, rc, 0);
    return rc;
  }

  if( zSrc ){
    rc = pushResolveSrcCommit(db, cs, zSrc, &srcCommit);
    if( rc==SQLITE_NOMEM ){
      sqlite3_free(zSrc);
      sqlite3_result_error_nomem(ctx);
      return SQLITE_NOMEM;
    }
    if( rc!=SQLITE_OK ){
      sqlite3_free(zSrc);
      doltliteVcResultError(ctx, db, "push failed: branch or tag not found");
      return SQLITE_NOTFOUND;
    }
  }

  if( chunkStoreFindRemote(cs, zRemoteName, &zUrl)==SQLITE_OK && zUrl ){
    int bSameFile = 0;
    rc = remoteSqlIsSelfFileUrl(db, cs, zUrl, &bSameFile);
    if( rc!=SQLITE_OK ){
      sqlite3_free(zSrc);
      sqlite3_free(zDelete);
      (void)doltliteVcSealSavepointError(db);
      remoteSqlResultError(ctx, rc, 0);
      return rc;
    }
    if( bSameFile ){
      sqlite3_free(zSrc);
      sqlite3_free(zDelete);
      doltliteVcResultError(ctx, db,
          "cannot push to remote pointing to the same database");
      return SQLITE_ERROR;
    }
  }

  rc = remoteSqlOpenNamedRemote(db, cs, zRemoteName, 1, &zUrl, &pRemote);
  if( remoteSqlReportOpenError(ctx, db, rc, 0) ){
    sqlite3_free(zSrc);
    sqlite3_free(zDelete);
    return rc ? rc : SQLITE_ERROR;
  }

  if( bTagDelete ){
    rc = doltliteDeleteRemoteTag(pRemote, zRef, bLease);
  }else if( bTags ){
    const TagRef *aTag = 0;
    char **azTag = 0;
    int nTag = 0;
    int bStale = 0;
    int i;
    refsTableGetTags(&cs->refs, &nTag, &aTag);
    rc = SQLITE_OK;
    if( nTag>0 ){
      azTag = sqlite3_malloc64((sqlite3_uint64)nTag * sizeof(char*));
      if( !azTag ){
        rc = SQLITE_NOMEM;
      }else{
        memset(azTag, 0, (size_t)nTag * sizeof(char*));
        for(i=0; i<nTag; i++){
          azTag[i] = sqlite3_mprintf("%s", aTag[i].zName);
          if( !azTag[i] ){
            rc = SQLITE_NOMEM;
            break;
          }
        }
      }
    }
    for(i=0; i<nTag && rc==SQLITE_OK; i++){
      rc = doltlitePushTag(cs, pRemote, azTag[i], bLease);
      if( bLease && rc==SQLITE_MISMATCH ){
        bStale = 1;
        rc = SQLITE_OK;
      }
    }
    doltliteFreeStringArray(azTag, nTag);
    if( rc==SQLITE_OK && bStale ) rc = SQLITE_MISMATCH;
  }else if( zSrc ){
    mutation.zRemote = zRemoteName;
    mutation.bDelete = 0;
    mutation.zBranch = zRef;
    bBranch = 1;
    rc = pushAcquireLocal(db, cs);
    if( rc!=SQLITE_OK ){
      bPrecondition = 1;
    }else{
      bLocalLock = 1;
      doltliteNoteSessionMissedDiskTip(db);
      rc = pushResolveSrcCommit(db, cs, zSrc, &srcCommit);
      if( rc==SQLITE_OK ){
        memcpy(&mutation.commit, &srcCommit, sizeof(mutation.commit));
        rc = pushBranch(cs, pRemote, &mutation, zRef, bForce, bLease);
      }
    }
  }else if( !bTagRef
         && (zRef[0]==':' || chunkStoreFindBranch(cs, zRef, 0)==SQLITE_OK) ){
    mutation.zRemote = zRemoteName;
    mutation.bDelete = zRef[0]==':';
    mutation.zBranch = zRef + mutation.bDelete;
    bBranch = 1;
    rc = pushAcquireLocal(db, cs);
    if( rc!=SQLITE_OK ){
      bPrecondition = 1;
    }else{
      bLocalLock = 1;
      doltliteNoteSessionMissedDiskTip(db);
      if( !mutation.bDelete ){
        rc = chunkStoreFindBranch(cs, zRef, &mutation.commit);
      }
      if( rc==SQLITE_OK ){
        rc = pushBranch(cs, pRemote, &mutation, zRef, bForce, bLease);
      }
    }
  }else if( bHeadRef ){
    rc = SQLITE_NOTFOUND;
  }else{
    rc = doltlitePushTag(cs, pRemote, zRef, bLease);
  }
  if( bPrecondition ){
    pRemote->xClose(pRemote);
    sqlite3_free(zSrc);
    sqlite3_free(zDelete);
    (void)doltliteVcSealSavepointError(db);
    remoteSqlResultError(ctx, rc, 0);
    return rc;
  }
  if( bBranch && mutation.bDelete && rc==SQLITE_NOTFOUND
   && ((bLease && zDelete)
    || chunkStoreFindTracking(cs, zRemoteName, mutation.zBranch, 0)==SQLITE_OK) ){
    rc = SQLITE_OK;
  }
  if( rc!=SQLITE_OK ){
    const char *zMsg = remoteSqlRemoteMsg(pRemote, rc);
    char *zOwned;
    int bStale = bLease && rc==SQLITE_MISMATCH;
    int bRejected = pbRejected && (bStale ||
        (bBranch && !mutation.bDelete && rc==SQLITE_CONSTRAINT));
    if( bStale ){
      zMsg = "push rejected (stale info)";
    }else if( bBranch && mutation.bDelete && rc==SQLITE_CONSTRAINT ){
      zMsg = "cannot delete the remote default branch";
    }else if( bBranch && mutation.bDelete && rc==SQLITE_MISUSE ){
      zMsg = "push failed: branch name required after ':'";
    }
    if( !zMsg && rc==SQLITE_ERROR ){
      zMsg = "push failed (not a fast-forward?)";
    }else if( !zMsg && rc==SQLITE_NOTFOUND ){
      zMsg = "push failed: branch or tag not found";
    }
    if( bBranch && mutation.bDelete && rc==SQLITE_NOTFOUND ){
      zOwned = sqlite3_mprintf(
          "failed to delete remote; 'refs/heads/%s' from remote '%s'; "
          "branch not found", mutation.zBranch, zRemoteName);
      if( !zOwned ) rc = SQLITE_NOMEM;
    }else if( bTagDelete && rc==SQLITE_NOTFOUND ){
      zOwned = sqlite3_mprintf(
          "failed to delete remote; 'refs/tags/%s' from remote '%s'; "
          "tag not found", zRef, zRemoteName);
      if( !zOwned ) rc = SQLITE_NOMEM;
    }else{
      zOwned = zMsg && !bRejected ? sqlite3_mprintf("%s", zMsg) : 0;
    }
    if( bLocalLock ) chunkStoreUnlock(cs);
    pRemote->xClose(pRemote);
    sqlite3_free(zSrc);
    sqlite3_free(zDelete);
    if( bRejected ){
      *pbRejected = 1;
      return rc;
    }
    (void)doltliteVcSealSavepointError(db);
    remoteSqlResultError(ctx, bStale ? SQLITE_CONSTRAINT : rc, zOwned);
    sqlite3_free(zOwned);
    return rc;
  }
  pRemote->xClose(pRemote);
  if( bBranch ){
    rc = doltliteMutateRefs(db, mutatePushTracking, &mutation);
    /* The remote already moved. A missing tracking row on delete, or a
    ** local lock that appeared after the remote accepted the push, does
    ** not make the push a failure. Other errors still do. */
    if( rc==SQLITE_BUSY || rc==SQLITE_READONLY || rc==SQLITE_NOTFOUND ){
      rc = SQLITE_OK;
    }
  }
  sqlite3_free(zSrc);
  sqlite3_free(zDelete);
  if( bLocalLock ) chunkStoreUnlock(cs);
  if( rc!=SQLITE_OK ){
    (void)doltliteVcSealSavepointError(db);
    remoteSqlResultError(ctx, rc, 0);
    return rc;
  }
  return SQLITE_OK;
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
    (void)doltliteVcSealSavepointError(db);
    rc = zErr ? SQLITE_CONSTRAINT : SQLITE_NOMEM;
    remoteSqlResultError(ctx, rc, zErr);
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
  int i;
  int rc = SQLITE_OK;

  if( !cs ){
    doltliteVcResultError(ctx, db, "no database");
    return SQLITE_ERROR;
  }
  rc = remoteSqlRefreshLocal(db, cs);
  if( rc!=SQLITE_OK ){
    (void)doltliteVcSealSavepointError(db);
    remoteSqlResultError(ctx, rc, 0);
    return rc;
  }
  refsTableGetBranches(&cs->refs, &nBr, &aBr);
  if( nBr<=0 ){
    doltliteVcResultError(ctx, db, "push failed: branch or tag not found");
    return SQLITE_NOTFOUND;
  }
  azBranch = sqlite3_malloc(nBr * (int)sizeof(char*));
  if( !azBranch ){
    sqlite3_result_error_nomem(ctx);
    return SQLITE_NOMEM;
  }
  memset(azBranch, 0, nBr * sizeof(char*));
  for(i=0; i<nBr; i++){
    azBranch[i] = sqlite3_mprintf("%s", aBr[i].zName);
    if( !azBranch[i] ){
      doltliteFreeStringArray(azBranch, nBr);
      sqlite3_result_error_nomem(ctx);
      return SQLITE_NOMEM;
    }
  }
  rc = pushRefList(ctx, db, cs, zRemoteName,
                   (const char**)azBranch, nBr, bForce, bLease);
  doltliteFreeStringArray(azBranch, nBr);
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
  int rc;

  if( doltliteCmdRejectInWriteStatement(ctx, "push") ) return;
  if( doltliteCmdRejectDetached(ctx) ) return;
  if( doltliteCmdRejectReadOnly(ctx) ) return;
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
  /* With no branch named, push the current branch to its upstream. A remote
  ** named alone must be the upstream's remote. */
  if( !bAll && !bTags && args.nPositional<2 ){
    const char *zCur = doltliteGetSessionBranch(db);
    char *zUpBranch = 0;
    rc = remoteSqlCopyUpstream(db, zCur, &zUpRemote, &zUpBranch);
    if( rc==SQLITE_NOMEM ){
      doltliteCmdArgsClear(&args);
      sqlite3_result_error_nomem(ctx);
      return;
    }
    if( rc==SQLITE_OK && args.nPositional==1
     && strcmp(zUpRemote, args.azPositional[0])!=0 ){
      sqlite3_free(zUpRemote);
      zUpRemote = 0;
      rc = SQLITE_NOTFOUND;
    }
    if( rc==SQLITE_OK ){
      zUpSpec = sqlite3_mprintf("%s:%s", zCur, zUpBranch);
      sqlite3_free(zUpBranch);
      if( !zUpSpec ){
        sqlite3_free(zUpRemote);
        doltliteCmdArgsClear(&args);
        sqlite3_result_error_nomem(ctx);
        return;
      }
    }else{
      sqlite3_free(zUpBranch);
      if( args.nPositional==0 ){
        char *zErr = sqlite3_mprintf(
            "fatal: The current branch %s has no upstream branch.\n"
            "To push the current branch and set the remote as upstream, use\n\n"
            "    dolt_push('--set-upstream', 'origin', '%s')",
            zCur ? zCur : "", zCur ? zCur : "");
        doltliteCmdArgsClear(&args);
        if( zErr ) doltliteVcResultError(ctx, db, zErr);
        else sqlite3_result_error_nomem(ctx);
        sqlite3_free(zErr);
        return;
      }
    }
  }
  if( bAll && bTags ){
    doltliteCmdArgsClear(&args);
    doltliteVcResultError(ctx, db, "--all cannot be combined with --tags");
    return;
  }
  if( bAll && args.nPositional>1 ){
    doltliteCmdArgsClear(&args);
    doltliteVcResultError(ctx, db,
        "fatal: --all can't be combined with refspecs");
    return;
  }
  if( bAll && args.nPositional<1 ){
    doltliteCmdArgsClear(&args);
    doltliteVcResultError(ctx, db, "remote required");
    return;
  }
  if( !bAll && !zUpSpec && args.nPositional<(bTags ? 1 : 2) ){
    doltliteCmdArgsClear(&args);
    doltliteVcResultError(ctx, db,
        bTags ? "remote required" : "remote and branch required");
    return;
  }
  if( bTags && args.nPositional>1 ){
    doltliteCmdArgsClear(&args);
    doltliteVcResultError(ctx, db, "--tags cannot be combined with a branch");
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
  if( rc==SQLITE_OK && bSetUpstream ){
    const char *zSpec = args.azPositional[1];
    const char *zColon = strchr(zSpec, ':');
    char *zLocal = zColon ? sqlite3_mprintf("%.*s", (int)(zColon-zSpec), zSpec) : 0;
    if( zColon && !zLocal ){
      rc = SQLITE_NOMEM;
    }else{
      rc = doltliteSetBranchUpstream(db, zLocal ? zLocal : zSpec,
          args.azPositional[0], zColon ? zColon+1 : zSpec);
    }
    sqlite3_free(zLocal);
    if( rc!=SQLITE_OK ){
      (void)doltliteVcSealSavepointError(db);
      remoteSqlResultError(ctx, rc,
          rc==SQLITE_NOTFOUND ? "--set-upstream needs a local branch" : 0);
    }
  }
  sqlite3_free(zUpRemote);
  sqlite3_free(zUpSpec);
  if( rc==SQLITE_OK ){
    rc = doltliteVcSealAutocommitSavepoint(db);
    if( rc!=SQLITE_OK ){
      doltliteVcResultSealError(ctx, db, rc);
    }else{
      sqlite3_result_int(ctx, 0);
    }
  }
  doltliteCmdArgsClear(&args);
}

static int parseRemoteBranchNames(
  DoltliteRemote *pRemote,
  char ***pazNames,
  int *pnNames
){
  u8 *refsData = 0;
  int nRefsData = 0;
  int rc;
  ChunkStore refsView;
  char **azNames = 0;
  int nNames = 0;
  int i;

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
  {
    int nBr;
    const BranchRef *aBr;
    refsTableGetBranches(&refsView.refs, &nBr, &aBr);
    if( nBr > nRefsData / 44 ){
      chunkStoreClose(&refsView);
      return SQLITE_CORRUPT;
    }
    if( nBr>0 ){
      azNames = sqlite3_malloc(nBr * sizeof(char*));
      if( !azNames ){
        chunkStoreClose(&refsView);
        return SQLITE_NOMEM;
      }
      memset(azNames, 0, nBr * sizeof(char*));
      for(i=0; i<nBr; i++){
        azNames[nNames] = sqlite3_mprintf("%s", aBr[i].zName);
        if( !azNames[nNames] ){
          doltliteFreeStringArray(azNames, nNames);
          chunkStoreClose(&refsView);
          return SQLITE_NOMEM;
        }
        nNames++;
      }
    }
  }
  chunkStoreClose(&refsView);
  *pazNames = azNames;
  *pnNames = nNames;
  return SQLITE_OK;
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
    int nTrk = 0, i, j;
    refsTableGetTracking(&cs->refs, &nTrk, &aTrk);
    for(i=0; i<nTrk; i++){
      if( strcmp(aTrk[i].zRemote, p->zRemote)!=0 ) continue;
      for(j=0; j<p->nKeep; j++){
        if( p->azKeep[j] && strcmp(aTrk[i].zBranch, p->azKeep[j])==0 ) break;
      }
      if( j>=p->nKeep ) break;
    }
    if( i>=nTrk ) return rc;
    rc = chunkStoreDeleteTracking(cs, p->zRemote, aTrk[i].zBranch);
    if( rc!=SQLITE_OK ) return rc;
  }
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
    (void)doltliteVcSealSavepointError(db);
    remoteSqlResultError(ctx, rc, zErr ? zErr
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
  if( !*pzRemote || !*pzSrcPat || !*pzDstPat ){
    sqlite3_free(*pzRemote);
    sqlite3_free(*pzSrcPat);
    sqlite3_free(*pzDstPat);
    *pzRemote = 0;
    *pzSrcPat = 0;
    *pzDstPat = 0;
    return SQLITE_NOMEM;
  }
  if( !remoteSqlNameIsValid(*pzRemote) ){
    sqlite3_free(*pzRemote);
    sqlite3_free(*pzSrcPat);
    sqlite3_free(*pzDstPat);
    *pzRemote = 0;
    *pzSrcPat = 0;
    *pzDstPat = 0;
    return SQLITE_ERROR;
  }
  *pbGlob = nSrcStar==1;
  return SQLITE_OK;
}

static int fetchSpecNamePresent(char **azNames, int nNames, const char *zBranch){
  int k;
  if( !zBranch || zBranch[0]==0 ) return 0;
  for(k=0; k<nNames; k++){
    if( strcmp(azNames[k], zBranch)==0 ) return 1;
  }
  return 0;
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

  if( doltliteCmdRejectInWriteStatement(ctx, "fetch") ) return;
  if( doltliteCmdRejectDetached(ctx) ) return;
  if( doltliteCmdRejectReadOnly(ctx) ) return;
  if( !cs ){ doltliteVcResultError(ctx, db, "no database"); return; }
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
  rc = remoteSqlRefreshLocal(db, cs);
  if( rc!=SQLITE_OK ){
    doltliteCmdArgsClear(&args);
    (void)doltliteVcSealSavepointError(db);
    remoteSqlResultError(ctx, rc, 0);
    return;
  }
  if( args.nPositional>0 ){
    zRemoteName = args.azPositional[0];
  }else{
    rc = remoteSqlCopyDefaultName(cs, &zRemoteOwned);
    if( rc!=SQLITE_OK ){
      doltliteCmdArgsClear(&args);
      sqlite3_result_error_nomem(ctx);
      return;
    }
    zRemoteName = zRemoteOwned;
  }

  rc = remoteSqlOpenNamedRemote(db, cs, zRemoteName, 0, &zUrl, &pRemote);
  if( remoteSqlReportOpenError(ctx, db, rc, 0) ){
    sqlite3_free(zRemoteOwned);
    doltliteCmdArgsClear(&args);
    return;
  }
  /* Explicit refspecs are matched against this list before any fetch. */
  rc = parseRemoteBranchNames(pRemote, &azNames, &nNames);
  if( rc!=SQLITE_OK ){
    const char *zMsg = remoteSqlRemoteMsg(pRemote, rc);
    char *zOwned = zMsg ? sqlite3_mprintf("%s", zMsg) : 0;
    pRemote->xClose(pRemote);
    sqlite3_free(zRemoteOwned);
    doltliteCmdArgsClear(&args);
    (void)doltliteVcSealSavepointError(db);
    remoteSqlResultError(ctx, rc, zOwned ? zOwned
        : (rc==SQLITE_CORRUPT || rc==SQLITE_NOTFOUND
           ? "failed to read remote refs" : 0));
    sqlite3_free(zOwned);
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
    PruneTrackingCtx prune;
    prune.zRemote = zRemoteName;
    prune.azKeep = azNames;
    prune.nKeep = nNames;
    rc = doltliteMutateRefs(db, mutatePruneTracking, &prune);
    if( rc!=SQLITE_OK ){
      (void)doltliteVcSealSavepointError(db);
      remoteSqlResultError(ctx, rc, 0);
    }
  }
  if( rc==SQLITE_OK ){
    rc = doltliteVcSealAutocommitSavepoint(db);
    if( rc!=SQLITE_OK ){
      doltliteVcResultSealError(ctx, db, rc);
    }else{
      sqlite3_result_int(ctx, 0);
    }
  }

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
  ChunkStore *cs,
  DoltliteTxnState *pSavedState,
  ProllyHash *pIgnoredCat
){
  char *zErr = 0;
  int dirty = 0;
  int rc = doltliteSeparateIgnoredChanges(db, &dirty, pIgnoredCat, &zErr);
  if( rc!=SQLITE_OK ){
    remoteSqlRestoreAndReport(ctx, db, cs, pSavedState, rc, zErr);
    sqlite3_free(zErr);
    return rc;
  }
  sqlite3_free(zErr);
  if( dirty ){
    remoteSqlRestoreAndReport(ctx, db, cs, pSavedState, SQLITE_ERROR,
                              "cannot merge with uncommitted changes");
    return SQLITE_ERROR;
  }
  return SQLITE_OK;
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
  ProllyHash trackingCommit, localCommit;
  ProllyHash cleanWorkingSet, ignoredCat;
  int rc;

  memset(&ignoredCat, 0, sizeof(ignoredCat));
  rc = chunkStoreFindTracking(
      cs, zRemoteName, zRemoteBranch, &trackingCommit);
  if( rc!=SQLITE_OK || prollyHashIsEmpty(&trackingCommit) ){
    remoteSqlRestoreAndReport(ctx, db, cs, pSavedState, SQLITE_ERROR,
                              "tracking branch not found after fetch");
    return;
  }

  zLocalBranch = doltliteGetSessionBranch(db);
  if( !zLocalBranch ){
    remoteSqlRestoreAndReport(ctx, db, cs, pSavedState, SQLITE_ERROR,
                              "cannot pull in detached head");
    return;
  }
  rc = chunkStoreFindBranch(cs, zLocalBranch, &localCommit);
  if( rc!=SQLITE_OK ){
    remoteSqlRestoreAndReport(ctx, db, cs, pSavedState, rc,
                              "current branch not found after fetch");
    return;
  }

  {
    u8 activeMerge = 0;
    u8 isRebasing = 0;
    doltliteGetSessionMergeState(db, &activeMerge, 0, 0);
    doltliteGetSessionRebaseState(db, &isRebasing, 0, 0, 0, 0);
    if( doltliteSessionHasConstraintViolations(db) ){
      remoteSqlRestoreAndReport(ctx, db, cs, pSavedState, SQLITE_ERROR,
          "cannot merge with unresolved constraint violations");
      return;
    }
    if( doltliteSessionHasPendingReplayCommit(db) ){
      remoteSqlRestoreAndReport(ctx, db, cs, pSavedState, SQLITE_ERROR,
          "a replay is already in progress");
      return;
    }
    if( doltliteSessionHasUnresolvedConflicts(db) ){
      remoteSqlRestoreAndReport(ctx, db, cs, pSavedState, SQLITE_ERROR,
          "cannot merge with unresolved conflicts");
      return;
    }
    if( activeMerge ){
      remoteSqlRestoreAndReport(ctx, db, cs, pSavedState, SQLITE_ERROR,
          "cannot merge while a merge is in progress");
      return;
    }
    if( isRebasing ){
      remoteSqlRestoreAndReport(ctx, db, cs, pSavedState, SQLITE_ERROR,
          "cannot merge while a rebase is in progress");
      return;
    }
  }

  if( prollyHashCompare(&localCommit, &trackingCommit)==0 ){
    /* Nothing new to merge. A dirty working set is still refused.
    ** A branch that is ahead of the remote is not this case: that pull
    ** returns 0 and keeps the uncommitted edits. An ignored untracked
    ** table is not a change. */
    if( pullCheckNotDirty(ctx, db, cs, pSavedState, &ignoredCat)!=SQLITE_OK ){
      return;
    }
    doltliteNoteSessionMissedDiskTip(db);
    remoteSqlClearAndSucceed(ctx, pSavedState);
    return;
  }

  {
    ProllyHash ancestor;
    rc = doltliteFindAncestor(db, &trackingCommit, &localCommit, &ancestor);
    if( rc!=SQLITE_OK ){
      remoteSqlRestoreAndReport(ctx, db, cs, pSavedState, rc, 0);
      return;
    }
    if( prollyHashCompare(&ancestor, &trackingCommit)==0 ){
      doltliteNoteSessionMissedDiskTip(db);
      remoteSqlClearAndSucceed(ctx, pSavedState);
      return;
    }
    if( prollyHashCompare(&ancestor, &localCommit)!=0 && bFfOnly ){
      remoteSqlRestoreAndReport(ctx, db, cs, pSavedState, SQLITE_ERROR,
                                "fatal: Not possible to fast-forward, aborting");
      return;
    }
    if( prollyHashCompare(&ancestor, &localCommit)!=0 || bNoFf || bSquash ){
      char zTrackingHash[PROLLY_HASH_SIZE*2+1];
      char *zMergeMsg;
      if( strcmp(zRemoteName, "origin")==0
       && chunkStoreOriginSourceEnabled(cs) ){
        remoteSqlRestoreAndReport(
          ctx, db, cs, pSavedState, SQLITE_ERROR,
          "cannot merge a non-fast-forward pull in a lazy store; "
          "materialize the store first");
        return;
      }
      /* A fast-forward refuses a dirty working set below. Merge would
      ** keep unconflicted local edits and commit them, so refuse here
      ** too, including --no-ff and --squash. An ignored table is not
      ** one of those edits; merge puts it back. */
      if( pullCheckNotDirty(ctx, db, cs, pSavedState, &ignoredCat)!=SQLITE_OK ){
        return;
      }
      /* Merge owns txn save/restore; drop pull's snapshot first. */
      doltliteTxnStateClear(pSavedState);
      /* Fetch already stored this commit on the tracking ref. Merging the
      ** "<remote>/<branch>" name would prefer a local branch of that name
      ** and leave the fetched commit out. The message names the remote
      ** branch and the remote URL, not the tracking ref. */
      {
        const char *zMergeUrl = 0;
        chunkStoreFindRemote(cs, zRemoteName, &zMergeUrl);
        doltliteHashToHex(&trackingCommit, zTrackingHash);
        zMergeMsg = sqlite3_mprintf("Merge branch '%s' of %s into %s",
                                    zRemoteBranch,
                                    zMergeUrl ? zMergeUrl : zRemoteName,
                                    zLocalBranch);
      }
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
      return;
    }
  }

  doltliteGetSessionWorkingSetBasis(db, &cleanWorkingSet);
  if( pullCheckNotDirty(ctx, db, cs, pSavedState, &ignoredCat)!=SQLITE_OK ){
    return;
  }

  rc = doltliteEnsureWriteTxnAndSavepoints(db);
  if( rc!=SQLITE_OK ){
    remoteSqlRestoreAndReport(ctx, db, cs, pSavedState, rc, 0);
    return;
  }

  /* Graft ignored tables onto the pulled commit before the branch moves.
  ** The tip and that working catalog commit together. The staged catalog
  ** stays the commit's, so an ignored table is not staged. A failure before
  ** that commit leaves the branch at its old tip. */
  {
    ProllyHash commitCat, workingCat, tip;
    char *zErr = 0;
    int found = 0;
    memset(&commitCat, 0, sizeof(commitCat));
    memset(&workingCat, 0, sizeof(workingCat));
    rc = doltliteCommitCatalogHash(db, &trackingCommit, &commitCat);
    if( rc==SQLITE_OK ){
      rc = doltliteAttachIgnoredCatalog(db, &commitCat, &ignoredCat,
                                        &workingCat, &zErr);
    }
    if( rc!=SQLITE_OK ){
      remoteSqlRestoreAndReport(ctx, db, cs, pSavedState, rc,
          zErr ? zErr : "failed to update working tree from branch");
      sqlite3_free(zErr);
      return;
    }
    sqlite3_free(zErr);
    rc = doltliteCompareAndAdvanceBranch(
        db, &localCommit, &cleanWorkingSet, &trackingCommit,
        &commitCat, &workingCat);
    if( rc!=SQLITE_OK ){
      int tipRc = chunkStoreReadDiskBranchTip(
          cs, zLocalBranch, &tip, &found);
      if( tipRc==SQLITE_OK && found
       && prollyHashCompare(&tip, &trackingCommit)==0 ){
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
        remoteSqlRestoreAndReport(ctx, db, cs, pSavedState, rc,
                                  "failed to update working tree from branch");
      }
      return;
    }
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
    rc = parseRemoteBranchNames(pRemote, &azKeep, &nKeep);
    if( rc!=SQLITE_OK ){
      const char *zMsg = remoteSqlRemoteMsg(pRemote, rc);
      char *zOwned = zMsg ? sqlite3_mprintf("%s", zMsg) : 0;
      pRemote->xClose(pRemote);
      remoteSqlRestoreAndReport(ctx, db, cs, &savedState, rc,
          zOwned ? zOwned
          : (rc==SQLITE_CORRUPT || rc==SQLITE_NOTFOUND
             ? "failed to read remote refs" : 0));
      sqlite3_free(zOwned);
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
      remoteSqlRestoreAndReport(ctx, db, cs, &savedState, SQLITE_NOMEM, 0);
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
        remoteSqlRestoreAndReport(ctx, db, cs, &savedState, rc,
            zFetchErr ? zFetchErr : "fetch failed");
        sqlite3_free(zFetchErr);
        sqlite3_free(zUrlOwned);
        doltliteFreeStringArray(azKeep, nKeep);
        return;
      }
    }
    sqlite3_free(zUrlOwned);
  }else{
    int missingBranch = 0;
    rc = doltliteFetchInto(cs, pRemote, zRemoteName, zRemoteBranch,
                            zRemoteBranch, &missingBranch);
    if( rc!=SQLITE_OK ){
      /* The message lives in the remote; copy it before closing. */
      const char *zMsg = remoteSqlFetchMsg(pRemote, rc);
      char *zOwned = zMsg ? sqlite3_mprintf("%s", zMsg) : 0;
      pRemote->xClose(pRemote);
      doltliteFreeStringArray(azKeep, nKeep);
      remoteSqlRestoreAndReport(ctx, db, cs, &savedState, rc,
        missingBranch ? "fetch failed: branch not found on remote"
                      : zOwned ? zOwned : "fetch failed");
      sqlite3_free(zOwned);
      return;
    }
    pRemote->xClose(pRemote);
  }
  if( rc==SQLITE_OK && bPrune ){
    PruneTrackingCtx prune;
    prune.zRemote = zRemoteName;
    prune.azKeep = azKeep;
    prune.nKeep = nKeep;
    rc = doltliteMutateRefs(db, mutatePruneTracking, &prune);
    if( rc!=SQLITE_OK ){
      doltliteFreeStringArray(azKeep, nKeep);
      remoteSqlRestoreAndReport(ctx, db, cs, &savedState, rc, 0);
      return;
    }
  }
  /* Fetch-all only visits branches the remote still lists. The branch
  ** this pull would merge can be gone, and its old tracking ref must
  ** not be fast-forwarded into the session. */
  if( rc==SQLITE_OK && bFetchAll ){
    int i;
    int foundUpstream = 0;
    for(i=0; i<nKeep; i++){
      if( azKeep[i] && strcmp(azKeep[i], zRemoteBranch)==0 ){
        foundUpstream = 1;
        break;
      }
    }
    if( !foundUpstream ){
      doltliteFreeStringArray(azKeep, nKeep);
      remoteSqlRestoreAndReport(ctx, db, cs, &savedState, SQLITE_NOTFOUND,
          "fetch failed: branch not found on remote");
      return;
    }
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
  DoltliteCmdArgs args;
  int bFfOnly = 0, bNoFf = 0, bSquash = 0, bPrune = 0;
  DoltliteCmdOption aOption[] = {
    { "ff-only", 0, DOLTLITE_CMD_OPTION_FLAG, &bFfOnly, 0 },
    { "no-ff", 0, DOLTLITE_CMD_OPTION_FLAG, &bNoFf, 0 },
    { "squash", 0, DOLTLITE_CMD_OPTION_FLAG, &bSquash, 0 },
    { "prune", 'p', DOLTLITE_CMD_OPTION_FLAG, &bPrune, 0 }
  };
  const char *zBranch;
  const char *zRemote;
  char *zRemoteOwned = 0;
  char *zUpRemote = 0;
  char *zUpBranch = 0;
  int rc;

  if( doltliteCmdRejectInWriteStatement(ctx, "pull") ) return;
  if( doltliteCmdRejectDetached(ctx) ) return;
  if( doltliteCmdRejectReadOnly(ctx) ) return;
  if( !doltliteGetChunkStore(db) ){
    doltliteVcResultError(ctx, db, "no database");
    return;
  }
  rc = doltliteCmdParseArgs(ctx, argc, argv, aOption, ArraySize(aOption),
                            0, &args);
  if( rc!=SQLITE_OK ){
    (void)doltliteVcSealSavepointError(db);
    return;
  }
  if( args.nPositional>2 ){
    doltliteCmdArgsClear(&args);
    doltliteVcResultError(ctx, db, "too many arguments");
    return;
  }
  if( bFfOnly && (bNoFf || bSquash) ){
    doltliteCmdArgsClear(&args);
    doltliteVcResultError(ctx, db,
        "--ff-only cannot be combined with --no-ff or --squash");
    return;
  }
  if( bSquash && bNoFf ){
    doltliteCmdArgsClear(&args);
    doltliteVcResultError(ctx, db,
        "flags '--squash' and '--no-ff' cannot be used together");
    return;
  }
  /* The current branch's upstream decides an unnamed remote and branch.
  ** Without one, prefer origin; otherwise use the only configured remote,
  ** which is what dolt_clone('--remote', name) recorded. With no branch
  ** argument every remote branch is fetched first. */
  if( args.nPositional<2 ){
    rc = remoteSqlCopyUpstream(db, doltliteGetSessionBranch(db),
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
  if( !zBranch ){
    doltliteCmdArgsClear(&args);
    doltliteVcResultError(ctx, db, "cannot pull in detached head");
    sqlite3_free(zUpRemote);
    sqlite3_free(zUpBranch);
    return;
  }
  rc = remoteSqlRefreshLocal(db, doltliteGetChunkStore(db));
  if( rc!=SQLITE_OK ){
    doltliteCmdArgsClear(&args);
    (void)doltliteVcSealSavepointError(db);
    remoteSqlResultError(ctx, rc, 0);
    sqlite3_free(zUpRemote);
    sqlite3_free(zUpBranch);
    return;
  }
  if( args.nPositional>0 ){
    zRemote = args.azPositional[0];
  }else if( zUpRemote ){
    zRemote = zUpRemote;
  }else{
    rc = remoteSqlCopyDefaultName(doltliteGetChunkStore(db), &zRemoteOwned);
    if( rc!=SQLITE_OK ){
      doltliteCmdArgsClear(&args);
      sqlite3_result_error_nomem(ctx);
      sqlite3_free(zUpRemote);
    sqlite3_free(zUpBranch);
    return;
    }
    zRemote = zRemoteOwned;
  }
  doltPullParsed(ctx, zRemote, zBranch, bFfOnly, bNoFf, bSquash,
                 args.nPositional<=1, bPrune);
  sqlite3_free(zRemoteOwned);
  sqlite3_free(zUpRemote);
  sqlite3_free(zUpBranch);
  doltliteCmdArgsClear(&args);
}

static int clonePruneOtherBranches(ChunkStore *cs, const char *zKeepBranch){
  int rc = SQLITE_OK;
  while( rc==SQLITE_OK ){
    int k;
    int nBr = 0;
    const BranchRef *aBr = 0;
    refsTableGetBranches(&cs->refs, &nBr, &aBr);
    for(k=0; k<nBr && strcmp(aBr[k].zName, zKeepBranch)==0; k++){}
    if( k>=nBr ) break;
    rc = chunkStoreDeleteBranch(cs, aBr[k].zName);
  }
  return rc;
}

static void doltCloneFunc(sqlite3_context *ctx, int argc, sqlite3_value **argv){
  sqlite3 *db = sqlite3_context_db_handle(ctx);
  ChunkStore *cs = doltliteGetChunkStore(db);
  DoltliteRemote *pRemote = 0;
  DoltliteCmdArgs args;
  DoltliteCmdOption aOption[] = {
    { "lazy", 0, DOLTLITE_CMD_OPTION_FLAG, 0, 0 },
    { "revision", 0, DOLTLITE_CMD_OPTION_VALUE, 0, 0 },
    { "branch", 'b', DOLTLITE_CMD_OPTION_VALUE, 0, 0 },
    { "remote", 0, DOLTLITE_CMD_OPTION_VALUE, 0, 0 },
    { "single-branch", 0, DOLTLITE_CMD_OPTION_FLAG, 0, 0 }
  };
  const char *zUrl;
  char *zUrlOwned = 0;
  const char *zRevision = 0;
  const char *zBranchOpt = 0;
  const char *zRemoteOpt = 0;
  const char *zRemoteName = "origin";
  char *zRemoteOwned = 0;
  DoltliteTxnState savedState;
  ProllyHash clonedCatHash;
  int bLazy = 0;
  int bEnabledOrigin = 0;
  int bSingle = 0;
  int dirty = 0;
  int branchMissing = 0;
  int occupied = 0;
  int rc;

  memset(&clonedCatHash, 0, sizeof(clonedCatHash));
  if( doltliteCmdRejectInWriteStatement(ctx, "clone") ) return;
  if( doltliteCmdRejectDetached(ctx) ) return;
  if( doltliteCmdRejectReadOnly(ctx) ) return;
  if( !cs ){ doltliteVcResultError(ctx, db, "no database"); return; }
  if( argc<1 ){
    doltliteVcResultError(ctx, db,
      "usage: dolt_clone(['--lazy'] ['--revision' rev] ['--branch' name] "
      "['--remote' name] ['--single-branch'], url)");
    return;
  }

  aOption[0].pSeen = &bLazy;
  aOption[1].pzValue = &zRevision;
  aOption[2].pzValue = &zBranchOpt;
  aOption[3].pzValue = &zRemoteOpt;
  aOption[4].pSeen = &bSingle;
  rc = doltliteCmdParseArgs(ctx, argc, argv, aOption, ArraySize(aOption),
                            0, &args);
  if( rc!=SQLITE_OK ){
    (void)doltliteVcSealSavepointError(db);
    return;
  }
  if( args.nPositional<1 ){
    doltliteCmdArgsClear(&args);
    doltliteVcResultError(ctx, db, "url required");
    return;
  }
  if( args.nPositional>1 ){
    doltliteCmdArgsClear(&args);
    doltliteVcResultError(ctx, db, "too many arguments");
    return;
  }
  if( zBranchOpt && zRevision ){
    doltliteCmdArgsClear(&args);
    doltliteVcResultError(ctx, db, "--branch cannot be combined with --revision");
    return;
  }
  if( zBranchOpt && bLazy ){
    zRevision = zBranchOpt;
  }
  if( zRevision && !bLazy ){
    doltliteCmdArgsClear(&args);
    doltliteVcResultError(ctx, db, "--revision requires --lazy");
    return;
  }
  if( zRemoteOpt ){
    zRemoteName = remoteSqlNormalizeName(ctx, zRemoteOpt, &zRemoteOwned);
    if( !zRemoteName ){
      doltliteCmdArgsClear(&args);
      return;
    }
    if( !remoteSqlNameIsValid(zRemoteName) ){
      sqlite3_free(zRemoteOwned);
      doltliteCmdArgsClear(&args);
      doltliteVcResultError(ctx, db, "remote name invalid");
      return;
    }
    if( bLazy && strcmp(zRemoteName, "origin")!=0 ){
      sqlite3_free(zRemoteOwned);
      doltliteCmdArgsClear(&args);
      doltliteVcResultError(ctx, db, "--lazy requires the remote to be named origin");
      return;
    }
  }
  zUrl = args.azPositional[0];
  doltliteCmdArgsClear(&args);
  memset(&savedState, 0, sizeof(savedState));

  rc = doltliteHasUncommittedChanges(db, &dirty);
  if( rc!=SQLITE_OK ){
    sqlite3_free(zRemoteOwned);
    sqlite3_result_error_code(ctx, rc);
    return;
  }
  if( dirty ){
    sqlite3_free(zRemoteOwned);
    doltliteVcResultError(ctx, db,
      "database has uncommitted changes — clone into a fresh database");
    return;
  }

  occupied = doltliteCloneTargetOccupied(cs);
  if( occupied ){
    sqlite3_free(zRemoteOwned);
    doltliteVcResultError(ctx, db, occupied==2
      ? "database has uncommitted changes — clone into a fresh database"
      : "database is not empty — clone into a fresh database");
    return;
  }

  rc = doltliteSaveTxnState(db, &savedState);
  if( rc!=SQLITE_OK ){
    sqlite3_free(zRemoteOwned);
    (void)doltliteVcSealSavepointError(db);
    sqlite3_result_error_code(ctx, rc);
    return;
  }

  if( zUrl && strncmp(zUrl, "file://", 7)==0 ){
    zUrlOwned = remoteSqlAbsoluteFileUrl(doltliteRemoteFileVfs(db, cs), zUrl);
    if( !zUrlOwned ){
      sqlite3_free(zRemoteOwned);
      remoteSqlRestoreAndReport(ctx, db, cs, &savedState, SQLITE_CANTOPEN,
                                "failed to resolve remote URL");
      return;
    }
    zUrl = zUrlOwned;
  }

  pRemote = openRemoteByUrl(db, doltliteRemoteFileVfs(db, cs), zUrl, 0);
  if( !pRemote ){
    int openRc = remoteSqlOpenErrorCode(zUrl);
    const char *zMsg = openRc==SQLITE_CANTOPEN ? "failed to open remote"
      : "failed to open remote (URL must start with file:// or http://)";
    sqlite3_free(zRemoteOwned);
    sqlite3_free(zUrlOwned);
    remoteSqlRestoreAndReport(ctx, db, cs, &savedState, openRc, zMsg);
    return;
  }

  /* Refuse a missing --branch before the clone installs anything. */
  if( zBranchOpt ){
    char **azNames = 0;
    int nNames = 0, found = 0, k;
    rc = parseRemoteBranchNames(pRemote, &azNames, &nNames);
    for(k=0; rc==SQLITE_OK && k<nNames; k++){
      if( strcmp(azNames[k], zBranchOpt)==0 ) found = 1;
    }
    doltliteFreeStringArray(azNames, nNames);
    if( rc!=SQLITE_OK || !found ){
      pRemote->xClose(pRemote);
      sqlite3_free(zRemoteOwned);
      sqlite3_free(zUrlOwned);
      remoteSqlRestoreAndReport(ctx, db, cs, &savedState,
          rc!=SQLITE_OK ? rc : SQLITE_ERROR,
          rc!=SQLITE_OK ? 0 : "branch not found on remote");
      return;
    }
  }

  if( !chunkStoreIsEmpty(cs) ){
    chunkStoreClearRefs(cs);
  }

  if( bLazy ){
    int wasOriginEnabled = doltliteOriginSourceIsEnabled(cs);
    rc = doltliteOriginSourceEnable(cs, db, 0);
    if( rc!=SQLITE_OK ){
      pRemote->xClose(pRemote);
      sqlite3_free(zRemoteOwned);
      sqlite3_free(zUrlOwned);
      remoteSqlRestoreAndReport(ctx, db, cs, &savedState, rc,
                                "failed to initialize lazy clone");
      return;
    }
    bEnabledOrigin = !wasOriginEnabled;
  }
  branchMissing = 0;
  occupied = 0;
  rc = bLazy ? doltliteCloneLazy(cs, pRemote, zUrl, zRevision,
                                 zRemoteName, bSingle, &occupied)
             : doltliteClone(cs, pRemote, zUrl, zBranchOpt,
                             zRemoteName, bSingle,
                             &branchMissing, &occupied);
  /* The clone copied the name into the remote row. */
  sqlite3_free(zRemoteOwned);
  if( rc!=SQLITE_OK ){
    const char *zMsg = remoteSqlCloneMsg(pRemote, rc);
    char *zOwned = 0;
    if( occupied==1 ){
      zMsg = "database is not empty — clone into a fresh database";
      rc = SQLITE_ERROR;
    }else if( occupied==2 ){
      zMsg = "database has uncommitted changes — clone into a fresh database";
      rc = SQLITE_ERROR;
    }else if( branchMissing ){
      zMsg = zBranchOpt ? "branch not found on remote"
                        : "default branch missing from cloned refs";
      rc = SQLITE_ERROR;
    }
    zOwned = zMsg ? sqlite3_mprintf("%s", zMsg) : 0;
    pRemote->xClose(pRemote);
    if( bEnabledOrigin ) doltliteOriginSourceDisable(cs);
    /* Keep the post-refresh refs. The saved hash is the pre-clone root, and
    ** restoring it would publish that over a peer on the next commit. */
    if( occupied ){
      memcpy(&savedState.refsHash, refsTableGetHash(&cs->refs),
             sizeof(ProllyHash));
      memcpy(&savedState.committedRefsHash, &cs->refs.committedRefsHash,
             sizeof(ProllyHash));
    }
    remoteSqlRestoreAndReport(ctx, db, cs, &savedState, rc,
                              zOwned ? zOwned : "clone failed");
    if( occupied ) doltliteInvalidateSessionWorkingState(db);
    sqlite3_free(zOwned);
    sqlite3_free(zUrlOwned);
    return;
  }
  pRemote->xClose(pRemote);
  sqlite3_free(zUrlOwned);
  zUrlOwned = 0;

  if( bLazy ){
    Btree *pBtree = sqlite3DbNameToBtree(db, 0);
    char *zPreparedBranch = 0;
    u8 savedDeferredOpen = 0;
    if( !pBtree || !sqlite3BtreeIsDoltliteFormat(pBtree) ){
      if( bEnabledOrigin ) doltliteOriginSourceDisable(cs);
      remoteSqlFailAfterCloneCommit(ctx, db, cs, &savedState, SQLITE_ERROR,
                                    "failed to initialize lazy clone");
      return;
    }
    savedDeferredOpen = pBtree->bDeferredOpen;
    pBtree->bDeferredOpen = 1;
    if( zRevision ){
      rc = remoteSqlSelectLazyRevision(db, pBtree, cs, zRevision);
    }else{
      rc = doltliteBtreePrepareBackupBranch(
          pBtree, cs, &zPreparedBranch, 0);
    }
    if( rc==SQLITE_OK && zPreparedBranch ){
      doltliteBtreeInstallBackupBranch(pBtree, zPreparedBranch);
      zPreparedBranch = 0;
    }
    sqlite3_free(zPreparedBranch);
    if( rc==SQLITE_OK && zBranchOpt ){
      rc = chunkStoreSetDefaultBranch(cs, zBranchOpt);
      if( rc==SQLITE_OK ){
        rc = clonePruneOtherBranches(cs, zBranchOpt);
      }
      if( rc==SQLITE_OK ){
        rc = doltliteRemotePersistRefs(cs);
      }
    }
    if( rc!=SQLITE_OK ){
      pBtree->bDeferredOpen = savedDeferredOpen;
      if( bEnabledOrigin ) doltliteOriginSourceDisable(cs);
      remoteSqlFailAfterCloneCommit(ctx, db, cs, &savedState, rc,
                                    "failed to initialize lazy clone");
      return;
    }
    if( pBtree->bDeferredOpen
     && (pBtree->inTrans!=TRANS_NONE || pBtree->inTransaction!=TRANS_NONE) ){
      /* Already inside an active transaction/savepoint: leaving bDeferredOpen=1
      ** would cause doltliteBtreeHydrateDeferred() to fail with SQLITE_BUSY on
      ** every subsequent statement (including ROLLBACK). Hydrate the cloned
      ** branch catalog in memory now and adopt it as the rollback baseline. */
      ProllyHash lazyCommit;
      const char *zBr = pBtree->zBranch ? pBtree->zBranch
                                        : chunkStoreGetDefaultBranch(cs);
      memset(&lazyCommit, 0, sizeof(lazyCommit));
      if( zBr ) rc = chunkStoreFindBranch(cs, zBr, &lazyCommit);
      if( rc==SQLITE_OK && zBr && !prollyHashIsEmpty(&lazyCommit) ){
        pBtree->bDeferredOpen = 0;
        rc = doltliteCommitCatalogHash(db, &lazyCommit, &clonedCatHash);
        if( rc==SQLITE_OK ) rc = doltliteSetSessionBranch(db, zBr);
        if( rc==SQLITE_OK ) rc = doltliteSwitchCatalog(db, &clonedCatHash);
        if( rc==SQLITE_OK ){
          doltliteSetSessionHead(db, &lazyCommit);
          rc = doltliteSetSessionStaged(db, &clonedCatHash);
        }
        if( rc==SQLITE_OK && !prollyHashIsEmpty(&clonedCatHash) ){
          doltliteAdoptRollbackBaseline(db, &clonedCatHash);
        }
        if( rc==SQLITE_OK ){
          chunkStoreAdoptWorkingSetBasis(cs, zBr);
        }
      }
      if( rc!=SQLITE_OK ){
        pBtree->bDeferredOpen = savedDeferredOpen;
        if( bEnabledOrigin ) doltliteOriginSourceDisable(cs);
        remoteSqlFailAfterCloneCommit(ctx, db, cs, &savedState, rc,
                                      "failed to initialize lazy clone");
        return;
      }
    }
    remoteSqlExpireCurrentStatement(db);
    doltliteTxnStateClear(&savedState);
    sqlite3_result_int(ctx, 0);
    return;
  }

  {
    const char *zDefault = zBranchOpt ? zBranchOpt
                                      : chunkStoreGetDefaultBranch(cs);
    ProllyHash branchCommit;
    int nBr;
    const BranchRef *aBr;
    refsTableGetBranches(&cs->refs, &nBr, &aBr);

    if( !zDefault && nBr > 0 ){
      zDefault = aBr[0].zName;
    }

    if( zDefault ){
      rc = chunkStoreFindBranch(cs, zDefault, &branchCommit);
      if( rc!=SQLITE_OK || prollyHashIsEmpty(&branchCommit) ){
        remoteSqlFailAfterCloneCommit(
            ctx, db, cs, &savedState,
            rc!=SQLITE_OK ? rc : SQLITE_ERROR,
            zBranchOpt ? "branch not found on remote"
                       : "default branch missing from cloned refs");
        return;
      }
      rc = remoteSqlResetSessionToCommit(db, zDefault, &branchCommit,
                                         &clonedCatHash);
      if( rc!=SQLITE_OK ){
        remoteSqlFailAfterCloneCommit(
            ctx, db, cs, &savedState, rc,
            "failed to initialize working tree from default branch");
        return;
      }
      rc = chunkStoreSetDefaultBranch(cs, zDefault);
      /* --branch makes only that branch local, as in Dolt. */
      if( rc==SQLITE_OK && zBranchOpt ){
        rc = clonePruneOtherBranches(cs, zBranchOpt);
      }
      if( rc!=SQLITE_OK ){
        remoteSqlFailAfterCloneCommit(ctx, db, cs, &savedState, rc,
                                      "failed to record default branch");
        return;
      }
    }
  }

  rc = doltliteRemotePersistRefs(cs);
  if( rc!=SQLITE_OK ){
    remoteSqlFailAfterCloneCommit(ctx, db, cs, &savedState, rc, 0);
    return;
  }
  if( !prollyHashIsEmpty(&clonedCatHash) ){
    doltliteAdoptRollbackBaseline(db, &clonedCatHash);
  }
  remoteSqlExpireCurrentStatement(db);
  doltliteTxnStateClear(&savedState);
  sqlite3_result_int(ctx, 0);
}

typedef struct RemVtab RemVtab;
struct RemVtab { sqlite3_vtab base; sqlite3 *db; };
typedef struct RemCur RemCur;
struct RemCur {
  sqlite3_vtab_cursor base;
  int iRow;
  /* Cursor-owned copy at xFilter: dolt_remote() in the same statement may reallocate cs->refs. */
  int nRows;
  RemoteRef *aSnap;
};

static void remCurClearSnapshot(RemCur *pCur){
  int i;
  for(i=0; i<pCur->nRows; i++){
    sqlite3_free(pCur->aSnap[i].zName);
    sqlite3_free(pCur->aSnap[i].zUrl);
  }
  sqlite3_free(pCur->aSnap);
  pCur->aSnap = 0;
  pCur->nRows = 0;
  pCur->iRow = 0;
}

static int remCurSnapshot(RemCur *pCur, const RemoteRef *aRm, int nRm){
  int i;
  remCurClearSnapshot(pCur);
  if( nRm<=0 ) return SQLITE_OK;
  pCur->aSnap = (RemoteRef*)sqlite3_malloc64((sqlite3_uint64)nRm*sizeof(RemoteRef));
  if( !pCur->aSnap ) return SQLITE_NOMEM;
  memset(pCur->aSnap, 0, (size_t)nRm*sizeof(RemoteRef));
  for(i=0; i<nRm; i++){
    RemoteRef *pDst = &pCur->aSnap[i];
    const RemoteRef *pSrc = &aRm[i];
    pCur->nRows = i+1;
    pDst->zName = sqlite3_mprintf("%s", pSrc->zName ? pSrc->zName : "");
    pDst->zUrl = sqlite3_mprintf("%s", pSrc->zUrl ? pSrc->zUrl : "");
    if( !pDst->zName || !pDst->zUrl ){
      remCurClearSnapshot(pCur);
      return SQLITE_NOMEM;
    }
  }
  return SQLITE_OK;
}

static int remClose(sqlite3_vtab_cursor *c){
  RemCur *pCur = (RemCur*)c;
  remCurClearSnapshot(pCur);
  sqlite3_free(pCur);
  return SQLITE_OK;
}

static int remConnect(sqlite3 *db, void *pAux, int argc,
    const char *const*argv, sqlite3_vtab **ppVtab, char **pzErr){
  RemVtab *p; int rc;
  (void)pAux; (void)argc; (void)argv; (void)pzErr;
  rc = doltliteVtabConnectSimple(db,
    "CREATE TABLE x("
      "name TEXT, "
      "url TEXT, "
      "fetch_specs TEXT, "
      "params TEXT"
    ")",
    sizeof(*p), ppVtab);
  if( rc!=SQLITE_OK ) return rc;
  p = (RemVtab*)*ppVtab;
  p->db = db;
  return SQLITE_OK;
}
static int remOpen(sqlite3_vtab *v, sqlite3_vtab_cursor **pp){
  (void)v;
  return doltliteVtabOpenCursor(pp, sizeof(RemCur));
}
static int remFilter(sqlite3_vtab_cursor *c, int n, const char *s, int a, sqlite3_value **v){
  RemVtab *pVtab = (RemVtab*)c->pVtab;
  RemCur *pCur = (RemCur*)c;
  ChunkStore *cs = doltliteGetChunkStore(pVtab->db);
  int nRm = 0;
  const RemoteRef *aRm = 0;
  (void)s;
  remCurClearSnapshot(pCur);
  if( !cs ) return SQLITE_OK;
  refsTableGetRemotes(&cs->refs, &nRm, &aRm);
  if( n==1 && a==1 ){
    const char *zName;
    int i;
    if( sqlite3_value_type(v[0])==SQLITE_NULL ) return SQLITE_OK;
    zName = (const char*)sqlite3_value_text(v[0]);
    if( !zName ) return SQLITE_NOMEM;
    i = csFindNamedRef(aRm, nRm, (int)sizeof(RemoteRef), zName);
    if( i<0 ) return SQLITE_OK;
    aRm += i;
    nRm = 1;
  }
  return remCurSnapshot(pCur, aRm, nRm);
}
static int remNext(sqlite3_vtab_cursor *c){ ((RemCur*)c)->iRow++; return SQLITE_OK; }
static int remEof(sqlite3_vtab_cursor *c){
  RemCur *pCur = (RemCur*)c;
  return pCur->iRow >= pCur->nRows;
}
static int remColumn(sqlite3_vtab_cursor *c, sqlite3_context *ctx, int col){
  RemCur *pCur = (RemCur*)c;
  const RemoteRef *rem;
  if( pCur->iRow >= pCur->nRows ) return SQLITE_OK;
  rem = &pCur->aSnap[pCur->iRow];
  switch(col){
    case 0:
      sqlite3_result_text(ctx, rem->zName, -1, SQLITE_TRANSIENT);
      break;
    case 1:
      sqlite3_result_text(ctx, rem->zUrl, -1, SQLITE_TRANSIENT);
      break;
    case 2: {

      char *zSpec = sqlite3_mprintf(
          "[\"refs/heads/*:refs/remotes/%s/*\"]", rem->zName);
      if( zSpec ){
        sqlite3_result_text(ctx, zSpec, -1, SQLITE_TRANSIENT);
        sqlite3_free(zSpec);
      }else{
        sqlite3_result_null(ctx);
      }
      break;
    }
    case 3:

      sqlite3_result_text(ctx, "{}", -1, SQLITE_STATIC);
      break;
  }
  return SQLITE_OK;
}
static int remRowid(sqlite3_vtab_cursor *c, sqlite3_int64 *r){
  *r=((RemCur*)c)->iRow; return SQLITE_OK;
}
static int remBestIndex(sqlite3_vtab *v, sqlite3_index_info *p){
  (void)v;
  p->estimatedCost=10;
  p->estimatedRows=5;
  return doltliteBestIndexEq(p, 0);
}

static sqlite3_module remotesModule = {
  0,0,remConnect,remBestIndex,doltliteVtabDisconnect,0,
  remOpen,remClose,remFilter,remNext,remEof,remColumn,remRowid,
  0,0,0,0,0,0,0,0,0,0,0,0
};

#define DOLTLITE_DEFAULT_LOGIN_URL "https://dolthub.com/settings/credentials"

#ifdef DOLTLITE_HAVE_AUTH
static DoltliteCreds *credsSqlCurrent(sqlite3 *db){
  const char *session = sqlite3_get_clientdata(db, DOLTLITE_CREDS_SESSION);
  DoltliteCreds *cred = 0;
  if( session ){
    char *error = 0;
    doltliteCredsResolve(0, session, 0, &cred, 0, &error);
    sqlite3_free(error);
  }else{
    doltliteCredsLoadDefault(0, &cred);
  }
  return cred;
}

static int credsSqlSelectDefault(DoltliteCreds *cred){
  char *kid = doltliteCredsKid(cred);
  int rc = kid ? doltliteCredsConfigSet(0, "user.creds", kid, 1) : 1;
  sqlite3_free(kid);
  return rc;
}

static char *credsSqlResolveKidArg(sqlite3_context *ctx, const char *name){
  DoltliteCreds *cred = 0;
  char *kid;
  if( strcmp(name, "anonymous")==0 ){
    kid = sqlite3_mprintf("anonymous");
    if( !kid ) sqlite3_result_error_nomem(ctx);
    return kid;
  }
  if( doltliteCredsLoadNamed(0, name, &cred) ){
    sqlite3_result_error(ctx, "no such credential or invalid private key", -1);
    return 0;
  }
  kid = doltliteCredsKid(cred);
  doltliteCredsFree(cred);
  if( !kid ) sqlite3_result_error_nomem(ctx);
  return kid;
}

static void doltCredsUseFunc(sqlite3_context *ctx, int argc, sqlite3_value **argv){
  sqlite3 *db = sqlite3_context_db_handle(ctx);
  const char *name, *scope = 0;
  char *kid;
  int rc;
  if( argc<1 || argc>2 || sqlite3_value_type(argv[0])!=SQLITE_TEXT
   || (argc==2 && sqlite3_value_type(argv[1])!=SQLITE_TEXT) ){
    sqlite3_result_error(ctx, "usage: dolt_creds_use(key [, 'session'])", -1);
    return;
  }
  name = (const char*)sqlite3_value_text(argv[0]);
  if( argc==2 ) scope = (const char*)sqlite3_value_text(argv[1]);
  if( !name || (argc==2 && !scope) ){ sqlite3_result_error_nomem(ctx); return; }
  if( scope && strcmp(scope, "session") ){
    sqlite3_result_error(ctx, "credential scope must be 'session'", -1);
    return;
  }
  kid = credsSqlResolveKidArg(ctx, name);
  if( !kid ) return;
  if( scope ){
    rc = sqlite3_set_clientdata(db, DOLTLITE_CREDS_SESSION, kid, sqlite3_free);
    if( rc!=SQLITE_OK ) sqlite3_result_error_code(ctx, rc);
    else sqlite3_result_int(ctx, 0);
  }else{
    rc = doltliteCredsConfigSet(0, "user.creds", kid, 0);
    sqlite3_free(kid);
    if( rc ) sqlite3_result_error(ctx, "failed to save credential selection", -1);
    else sqlite3_result_int(ctx, 0);
  }
}

static void doltCredsImportFunc(sqlite3_context *ctx, int argc, sqlite3_value **argv){
  const char *path;
  DoltliteCreds *cred = 0;
  if( argc==2 && sqlite3_value_type(argv[0])==SQLITE_TEXT ){
    const char *opt = (const char*)sqlite3_value_text(argv[0]);
    if( !opt ){ sqlite3_result_error_nomem(ctx); return; }
    if( sqlite3_stricmp(opt, "--no-profile")==0 ){
      argc--;
      argv++;
    }
  }
  if( argc!=1 || sqlite3_value_type(argv[0])!=SQLITE_TEXT ){
    sqlite3_result_error(ctx, "usage: dolt_creds_import(['--no-profile',] jwk_filename)", -1);
    return;
  }
  path = (const char*)sqlite3_value_text(argv[0]);
  if( !path ){ sqlite3_result_error_nomem(ctx); return; }
  if( doltliteCredsImport(path, &cred) ){
    sqlite3_result_error(ctx, "could not read a valid private JWK credential", -1);
  }else if( doltliteCredsSave(cred, 0) || credsSqlSelectDefault(cred) ){
    sqlite3_result_error(ctx, "failed to save imported credential or selection", -1);
  }else{
    sqlite3_result_int(ctx, 0);
  }
  doltliteCredsFree(cred);
}

static void doltCredsRmFunc(sqlite3_context *ctx, int argc, sqlite3_value **argv){
  int i;
  if( argc<1 ){
    sqlite3_result_error(ctx, "usage: dolt_creds_rm(key [, key ...])", -1);
    return;
  }
  for(i=0; i<argc; i++){
    const char *name = 0;
    int rc = doltliteValueText(argv[i], &name);
    if( rc!=SQLITE_OK ){
      sqlite3_result_error_code(ctx, rc);
      return;
    }
    if( !name || doltliteCredsExists(0, name) ){
      sqlite3_result_error(ctx, "no such credential or failed to remove credential", -1);
      return;
    }
  }
  for(i=0; i<argc; i++){
    const char *name = (const char*)sqlite3_value_text(argv[i]);
    if( doltliteCredsRemove(0, name) && doltliteCredsExists(0, name)==0 ){
      sqlite3_result_error(ctx, "no such credential or failed to remove credential", -1);
      return;
    }
  }
  sqlite3_result_int(ctx, 0);
}

static const char *credsSqlRemoteUrl(sqlite3 *db, const char *name){
  const char *url = 0;
  ChunkStore *cs;
  if( !name ) return 0;
  if( sqlite3_strnicmp(name, "https://", 8)==0 ) return name;
  cs = doltliteGetChunkStore(db);
  if( cs && chunkStoreFindRemote(cs, name, &url)==SQLITE_OK
   && url && sqlite3_strnicmp(url, "https://", 8)==0 ) return url;
  return 0;
}

static void doltCredsBindFunc(sqlite3_context *ctx, int argc, sqlite3_value **argv){
  sqlite3 *db = sqlite3_context_db_handle(ctx);
  const char *url, *name;
  char *key, *kid = 0;
  int rc;
  if( argc!=2 || sqlite3_value_type(argv[0])!=SQLITE_TEXT
   || sqlite3_value_type(argv[1])!=SQLITE_TEXT ){
    sqlite3_result_error(ctx, "usage: dolt_creds_bind(remote_or_https_url, key)", -1);
    return;
  }
  name = (const char*)sqlite3_value_text(argv[0]);
  if( !name ){ sqlite3_result_error_nomem(ctx); return; }
  url = credsSqlRemoteUrl(db, name);
  if( !url ){
    sqlite3_result_error(ctx, "unknown remote or HTTPS URL required", -1);
    return;
  }
  name = (const char*)sqlite3_value_text(argv[1]);
  if( !name ){ sqlite3_result_error_nomem(ctx); return; }
  kid = credsSqlResolveKidArg(ctx, name);
  if( !kid ) return;
  key = doltliteCredsRemoteKey(url);
  rc = key ? doltliteCredsConfigSet(0, key, kid, 0) : 1;
  sqlite3_free(key);
  sqlite3_free(kid);
  if( rc ) sqlite3_result_error(ctx, "failed to save remote credential binding", -1);
  else sqlite3_result_int(ctx, 0);
}

typedef struct CredsRow CredsRow;
struct CredsRow {
  char *kid;
  char *pub;
  int active;
};
typedef struct CredsVtab CredsVtab;
struct CredsVtab { sqlite3_vtab base; sqlite3 *db; };
typedef struct CredsCur CredsCur;
struct CredsCur {
  sqlite3_vtab_cursor base;
  CredsRow *rows;
  int n;
  int i;
};

static void credsRowsClear(CredsCur *c){
  int i;
  for(i=0; i<c->n; i++){
    sqlite3_free(c->rows[i].kid);
    sqlite3_free(c->rows[i].pub);
  }
  sqlite3_free(c->rows);
  c->rows = 0;
  c->n = c->i = 0;
}
static int credsConnect(sqlite3 *db, void *aux, int n, const char *const*a,
                        sqlite3_vtab **out, char **err){
  int rc;
  (void)aux; (void)n; (void)a; (void)err;
  rc = doltliteVtabConnectSimple(db,
      "CREATE TABLE x(kid TEXT, public_key TEXT, active BOOLEAN, error TEXT)",
      sizeof(CredsVtab), out);
  if( rc==SQLITE_OK ){
    ((CredsVtab*)*out)->db = db;
    sqlite3_vtab_config(db, SQLITE_VTAB_DIRECTONLY);
  }
  return rc;
}
static int credsBestIndex(sqlite3_vtab *v, sqlite3_index_info *p){
  (void)v;
  p->estimatedCost = 10;
  p->estimatedRows = 10;
  return SQLITE_OK;
}
static int credsOpen(sqlite3_vtab *v, sqlite3_vtab_cursor **out){
  (void)v;
  return doltliteVtabOpenCursor(out, sizeof(CredsCur));
}
static int credsClose(sqlite3_vtab_cursor *cur){
  credsRowsClear((CredsCur*)cur);
  sqlite3_free(cur);
  return SQLITE_OK;
}
static int credsFilter(sqlite3_vtab_cursor *cur, int idx, const char *str,
                       int argc, sqlite3_value **argv){
  CredsCur *c = (CredsCur*)cur;
  sqlite3 *db = ((CredsVtab*)cur->pVtab)->db;
  DoltliteCreds *active = 0;
  char *activeKid = 0;
  char **kids = 0;
  int n = 0, i, rc = SQLITE_OK;
  (void)idx; (void)str; (void)argc; (void)argv;
  credsRowsClear(c);
  if( doltliteCredsList(0, &kids, &n) ) return SQLITE_IOERR;
  active = credsSqlCurrent(db);
  if( active ) activeKid = doltliteCredsKid(active);
  doltliteCredsFree(active);
  if( n ){
    c->rows = sqlite3_malloc64(n * sizeof(CredsRow));
    if( !c->rows ){ rc = SQLITE_NOMEM; goto done; }
    memset(c->rows, 0, n * sizeof(CredsRow));
    c->n = n;
  }
  for(i=0; i<n; i++){
    DoltliteCreds *cred = 0;
    c->rows[i].kid = kids[i];
    kids[i] = 0;
    if( !doltliteCredsLoad(0, c->rows[i].kid, &cred) ){
      c->rows[i].pub = doltliteCredsPubKeyB32(cred);
      doltliteCredsFree(cred);
      if( !c->rows[i].pub ){ rc = SQLITE_NOMEM; break; }
      c->rows[i].active = activeKid && strcmp(activeKid, c->rows[i].kid)==0;
    }
  }
done:
  sqlite3_free(activeKid);
  doltliteCredsFreeList(kids, n);
  return rc;
}
static int credsNext(sqlite3_vtab_cursor *c){ ((CredsCur*)c)->i++; return SQLITE_OK; }
static int credsEof(sqlite3_vtab_cursor *c){ return ((CredsCur*)c)->i>=((CredsCur*)c)->n; }
static int credsColumn(sqlite3_vtab_cursor *cur, sqlite3_context *ctx, int col){
  CredsCur *c = (CredsCur*)cur;
  CredsRow *r = &c->rows[c->i];
  if( col==0 ) sqlite3_result_text(ctx, r->kid, -1, SQLITE_TRANSIENT);
  else if( col==1 ) sqlite3_result_text(ctx, r->pub, -1, SQLITE_TRANSIENT);
  else if( col==2 ) sqlite3_result_int(ctx, r->active);
  else if( !r->pub ) sqlite3_result_text(ctx, "unreadable or invalid credential", -1, SQLITE_STATIC);
  return SQLITE_OK;
}
static int credsRowid(sqlite3_vtab_cursor *c, sqlite3_int64 *rowid){
  *rowid = ((CredsCur*)c)->i;
  return SQLITE_OK;
}
static sqlite3_module credsModule = {
  0,0,credsConnect,credsBestIndex,doltliteVtabDisconnect,0,
  credsOpen,credsClose,credsFilter,credsNext,credsEof,credsColumn,credsRowid,
  0,0,0,0,0,0,0,0,0,0,0,0
};

static void doltCredsNewFunc(sqlite3_context *ctx, int argc, sqlite3_value **argv){
  sqlite3 *db = sqlite3_context_db_handle(ctx);
  DoltliteCreds *cred = 0;
  char *kid = 0, *pub = 0, *msg = 0, *dir = 0;
  const char *loginUrl;
  (void)argv;
  if( argc!=0 ){
    sqlite3_result_error(ctx, "dolt_creds_new() takes no arguments", -1);
    return;
  }

  if( doltliteCredsGenerate(&cred)!=0 ){
    doltliteVcResultError(ctx, db, "failed to generate credential");
    return;
  }
  dir = doltliteCredsDir();
  if( !dir || doltliteCredsSave(cred, dir)!=0 ){
    doltliteCredsFree(cred);
    msg = sqlite3_mprintf("failed to save credential under %s",
        dir ? dir : "DOLTLITE_CREDS_DIR or HOME (not set)");
    if( msg ) doltliteVcResultError(ctx, db, msg);
    else sqlite3_result_error_nomem(ctx);
    sqlite3_free(msg);
    sqlite3_free(dir);
    return;
  }
  sqlite3_free(dir);

  if( credsSqlSelectDefault(cred) ){
    kid = doltliteCredsKid(cred);
    if( kid ) (void)doltliteCredsRemove(0, kid);
    sqlite3_free(kid);
    doltliteCredsFree(cred);
    sqlite3_result_error(ctx, "failed to save credential selection", -1);
    return;
  }
  kid = doltliteCredsKid(cred);
  pub = doltliteCredsPubKeyB32(cred);
  loginUrl = getenv("DOLTLITE_LOGIN_URL");
  if( !loginUrl || !*loginUrl ) loginUrl = DOLTLITE_DEFAULT_LOGIN_URL;

  if( kid && pub ){
    msg = sqlite3_mprintf(
        "Created credential %s\n"
        "Add this public key to your DoltHub account, then push:\n"
        "  %s#%s\n"
        "(public key: %s)",
        kid, loginUrl, pub, pub);
  }
  if( msg ){
    sqlite3_result_text(ctx, msg, -1, SQLITE_TRANSIENT);
    sqlite3_free(msg);
  }else{
    doltliteVcResultError(ctx, db, "out of memory");
  }

  sqlite3_free(kid);
  sqlite3_free(pub);
  doltliteCredsFree(cred);
}

static void doltCredsExportFunc(sqlite3_context *ctx, int argc, sqlite3_value **argv){
  sqlite3 *db = sqlite3_context_db_handle(ctx);
  const char *kid = 0;
  const char *dir = 0;
  DoltliteCreds *cred = 0;
  int rc;
  if( argc<1 || argc>2 ){
    doltliteVcResultError(ctx, db,
        "usage: dolt_creds('export', <kid> [, <authorized-keys-dir>])");
    return;
  }
  rc = doltliteValueText(argv[0], &kid);
  if( rc==SQLITE_OK && argc==2 ) rc = doltliteValueText(argv[1], &dir);
  if( rc!=SQLITE_OK ){
    sqlite3_result_error_code(ctx, rc);
    return;
  }
  if( !kid || (argc==2 && !dir) ){
    doltliteVcResultError(ctx, db,
        "usage: dolt_creds('export', <kid> [, <authorized-keys-dir>])");
    return;
  }
  if( doltliteCredsLoadNamed(0, kid, &cred)!=0 ){
    doltliteVcResultError(ctx, db, "no such credential");
    return;
  }
  if( argc==1 ){
    char *json = doltliteCredsToPublicJwk(cred);
    if( json ){
      sqlite3_result_text(ctx, json, -1, SQLITE_TRANSIENT);
      sqlite3_free(json);
    }else{
      doltliteVcResultError(ctx, db, "out of memory");
    }
  }else{
    if( doltliteCredsSavePublic(cred, dir)!=0 ){
      doltliteVcResultError(ctx, db, "failed to export public credential");
    }else{
      char *msg = sqlite3_mprintf(
          "Exported public credential %s to %s", kid, dir);
      if( msg ){
        sqlite3_result_text(ctx, msg, -1, SQLITE_TRANSIENT);
        sqlite3_free(msg);
      }else{
        doltliteVcResultError(ctx, db, "out of memory");
      }
    }
  }
  doltliteCredsFree(cred);
}

static void doltCredsFunc(sqlite3_context *ctx, int argc, sqlite3_value **argv){
  sqlite3 *db = sqlite3_context_db_handle(ctx);
  const char *action = "list";

  if( argc>=1 && sqlite3_value_type(argv[0])!=SQLITE_NULL ){
    action = (const char*)sqlite3_value_text(argv[0]);
    if( !action ){ sqlite3_result_error_nomem(ctx); return; }
  }

  if( strcmp(action, "use")==0 ){
    doltCredsUseFunc(ctx, argc-1, argv+1);
    return;
  }else if( strcmp(action, "import")==0 ){
    doltCredsImportFunc(ctx, argc-1, argv+1);
    return;
  }else if( strcmp(action, "bind")==0 ){
    doltCredsBindFunc(ctx, argc-1, argv+1);
    return;
  }
  if( strcmp(action, "list")==0 || strcmp(action, "ls")==0 ){
    char **kids = 0;
    int n = 0, i;
    char *msg, *activeKid = 0;
    DoltliteCreds *active = 0;
    if( doltliteCredsList(0, &kids, &n)!=0 ){
      doltliteVcResultError(ctx, db, "failed to read ~/.doltlite/creds");
      return;
    }
    if( n==0 ){
      sqlite3_result_text(ctx, "no credentials; run SELECT dolt_creds_new()", -1,
                          SQLITE_STATIC);
      doltliteCredsFreeList(kids, n);
      return;
    }
    active = credsSqlCurrent(db);
    if( active ) activeKid = doltliteCredsKid(active);
    doltliteCredsFree(active);
    msg = sqlite3_mprintf("%d credential(s):", n);
    for(i=0; i<n && msg; i++){
      char *nx = sqlite3_mprintf("%s\n%s %s", msg,
          activeKid && strcmp(activeKid, kids[i])==0 ? "*" : " ", kids[i]);
      sqlite3_free(msg);
      msg = nx;
    }
    if( msg ){
      sqlite3_result_text(ctx, msg, -1, SQLITE_TRANSIENT);
      sqlite3_free(msg);
    }else{
      doltliteVcResultError(ctx, db, "out of memory");
    }
    sqlite3_free(activeKid);
    doltliteCredsFreeList(kids, n);
  }else if( strcmp(action, "rm")==0 || strcmp(action, "remove")==0 ){
    const char *kid = 0;
    int rc;
    if( argc<2 ){
      doltliteVcResultError(ctx, db, "usage: dolt_creds('rm', <kid>)");
      return;
    }
    rc = doltliteValueText(argv[1], &kid);
    if( rc!=SQLITE_OK ){
      sqlite3_result_error_code(ctx, rc);
      return;
    }
    if( !kid ){
      doltliteVcResultError(ctx, db, "usage: dolt_creds('rm', <kid>)");
      return;
    }
    if( doltliteCredsRemove(0, kid)!=0 ){
      doltliteVcResultError(ctx, db, "no such credential");
    }else{
      char *msg = sqlite3_mprintf("Removed credential %s", kid);
      if( msg ){
        sqlite3_result_text(ctx, msg, -1, SQLITE_TRANSIENT);
        sqlite3_free(msg);
      }else{
        sqlite3_result_int(ctx, 0);
      }
    }
  }else if( strcmp(action, "export")==0 ){
    doltCredsExportFunc(ctx, argc-1, argv+1);
  }else{
    doltliteVcResultError(ctx, db,
        "usage: dolt_creds(['list'] | 'rm', <kid> | 'export', <kid> "
        "[, <authorized-keys-dir>]); use SELECT dolt_creds_new() to create");
  }
}
#endif

int doltliteRemoteSqlRegister(sqlite3 *db){
  int rc;
  rc = doltliteCreateCommandFunc(db, "dolt_remote", -1,
                                 doltRemoteFunc);
  if( rc==SQLITE_OK ) rc = doltliteCreateCommandFunc(db, "dolt_push", -1,
                                 doltPushFunc);
  if( rc==SQLITE_OK ) rc = doltliteCreateCommandFunc(db, "dolt_fetch", -1,
                                 doltFetchFunc);
  if( rc==SQLITE_OK ) rc = doltliteCreateCommandFunc(db, "dolt_pull", -1,
                                 doltPullFunc);
  if( rc==SQLITE_OK ) rc = doltliteCreateCommandFunc(db, "dolt_clone", -1,
                                 doltCloneFunc);
#ifdef DOLTLITE_HAVE_AUTH
  if( rc==SQLITE_OK ) rc = doltliteCreateCommandFunc(db, "dolt_creds_new", -1,
                                 doltCredsNewFunc);
  if( rc==SQLITE_OK ) rc = doltliteCreateCommandFunc(db, "dolt_creds", -1,
                                 doltCredsFunc);
  if( rc==SQLITE_OK ) rc = doltliteCreateCommandFunc(db, "dolt_creds_use", -1, doltCredsUseFunc);
  if( rc==SQLITE_OK ) rc = doltliteCreateCommandFunc(db, "dolt_creds_import", -1, doltCredsImportFunc);
  if( rc==SQLITE_OK ) rc = doltliteCreateCommandFunc(db, "dolt_creds_rm", -1, doltCredsRmFunc);
  if( rc==SQLITE_OK ) rc = doltliteCreateCommandFunc(db, "dolt_creds_export", -1, doltCredsExportFunc);
  if( rc==SQLITE_OK ) rc = doltliteCreateCommandFunc(db, "dolt_creds_bind", -1, doltCredsBindFunc);
  if( rc==SQLITE_OK ) rc = doltliteCreateShieldedModule(db, "dolt_creds_ls", &credsModule, 0);
#endif
  if( rc==SQLITE_OK ) rc = doltliteCreateShieldedModule(db, "dolt_remotes", &remotesModule, 0);
  return rc;
}

#else

static void doltliteRemotesDisabled(
  sqlite3_context *ctx,
  int argc,
  sqlite3_value **argv
){
  (void)argc;
  (void)argv;
  sqlite3_result_error(ctx,
      "DoltLite remotes are disabled in this build", -1);
}

int doltliteRemoteSqlRegister(sqlite3 *db){
  static const char *azName[] = {
    "dolt_remote", "dolt_push", "dolt_fetch", "dolt_pull", "dolt_clone"
  };
  int i;
  int rc = SQLITE_OK;
  for(i=0; i<ArraySize(azName) && rc==SQLITE_OK; i++){
    rc = doltliteCreateCommandFunc(db, azName[i], -1, doltliteRemotesDisabled);
  }
  return rc;
}

#endif

#endif
