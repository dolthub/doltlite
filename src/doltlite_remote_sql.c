#ifndef DOLTLITE_ENABLE_REMOTES
#define DOLTLITE_ENABLE_REMOTES 1
#endif

#ifdef DOLTLITE_PROLLY

#include "sqliteInt.h"
#include "prolly_hash.h"
#include "chunk_store.h"
#include "doltlite_remote.h"
#include "doltlite_commit.h"
#include "doltlite_internal.h"
#include "doltlite_register.h"
#include "doltlite_cmd.h"
#include "doltlite_creds.h"
#include "doltlite_remote_sql_int.h"
#include "doltlite_remote_int.h"
#include "prolly_btree_int.h"
#include <string.h>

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

int remoteSqlNameIsValid(const char *zName){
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
int remoteSqlBusyHandler(void *pArg){
  sqlite3 *db = (sqlite3*)pArg;
  if( sqlite3_is_interrupted(db) && !doltliteVcInterruptDeferred(db, 0) ){
    return 0;
  }
  return sqlite3InvokeBusyHandler(&db->busyHandler);
}

DoltliteRemote *openRemoteByUrl(
  sqlite3 *db,
  sqlite3_vfs *pVfs,
  const char *zUrl,
  int bWrite
){
  DoltliteRemote *pRemote = 0;
  if( !zUrl ) return 0;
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
  if( !zUrl ) return SQLITE_ERROR;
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

void remoteSqlResultError(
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

const char *remoteSqlRemoteMsg(DoltliteRemote *pRemote, int rc){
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

static const char *remoteSqlCloneMsg(DoltliteRemote *pRemote, int rc){
  if( rc==SQLITE_BUSY_SNAPSHOT && !(pRemote && pRemote->xErrMsg
                                    && pRemote->xErrMsg(pRemote)
                                    && pRemote->xErrMsg(pRemote)[0]) ){
    return "clone failed (graph changed during install; retry)";
  }
  return remoteSqlRemoteMsg(pRemote, rc);
}

void remoteSqlRestoreAndReport(
  sqlite3_context *ctx,
  sqlite3 *db,
  DoltliteTxnState *pSavedState,
  int opRc,
  const char *zMsg
){
  if( pSavedState ){
    int restoreRc;
    db->nVcInterruptMask++;
    restoreRc = doltliteRestoreTxnState(db, pSavedState);
    db->nVcInterruptMask--;
    doltliteTxnStateClear(pSavedState);
    if( restoreRc!=SQLITE_OK ){
      sqlite3_result_error_code(ctx, restoreRc);
      return;
    }
  }
  (void)doltliteVcSealSavepointError(db);
  remoteSqlResultError(ctx, opRc, zMsg);
}

int remoteSqlCmdPreamble(
  sqlite3_context *ctx,
  const char *zCmd,
  int bCheckStockMsg,
  ChunkStore **ppCs
){
  sqlite3 *db = sqlite3_context_db_handle(ctx);
  if( doltliteCmdRejectInWriteStatement(ctx, zCmd) ) return 1;
  if( doltliteCmdRejectDetached(ctx) ) return 1;
  if( doltliteCmdRejectReadOnly(ctx) ) return 1;
  if( ppCs ){
    *ppCs = doltliteGetChunkStore(db);
    if( !*ppCs ){
      doltliteVcResultError(ctx, db,
          (bCheckStockMsg && doltliteIsStockSqliteDb(db))
          ? doltliteVcUnavailableMessage(db) : "no database");
      return 1;
    }
  }
  return 0;
}

void remoteSqlSealAutocommitResult(sqlite3_context *ctx, sqlite3 *db){
  int rc = doltliteVcSealAutocommitSavepoint(db);
  if( rc!=SQLITE_OK ){
    doltliteVcResultSealError(ctx, db, rc);
  }else{
    sqlite3_result_int(ctx, 0);
  }
}

static void remoteSqlExpireCurrentStatement(sqlite3 *db){
  sqlite3ExpirePreparedStatements(db, 1);
}

int remoteSqlOpenNamedRemote(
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

int remoteSqlReportOpenError(
  sqlite3_context *ctx,
  sqlite3 *db,
  int rc,
  DoltliteTxnState *pSaved
){
  if( rc==SQLITE_OK ) return 0;
  if( pSaved ) doltliteTxnStateClear(pSaved);
  remoteSqlSealAndReport(ctx, db, rc,
    rc==SQLITE_NOTFOUND ? "remote not found"
      : rc==SQLITE_CANTOPEN ? "failed to open remote"
      : "failed to open remote (URL must start with file:// or http://)");
  return 1;
}

static int remoteSqlResetSessionToCommit(
  sqlite3 *db,
  const char *zBranch,
  const ProllyHash *pCommitHash,
  int bHardReset,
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
  rc = bHardReset ? doltliteHardReset(db, &catHash)
                  : doltliteSwitchCatalog(db, &catHash);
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
    rc = chunkStoreGetRefsBlob(cs, &pSaved->refsHash, &pData, &nData);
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
    remoteSqlRestoreAndReport(ctx, db, pSaved, opRc, zMsg);
    return;
  }
  doltliteTxnStateClear(pSaved);
  doltliteInvalidateSessionWorkingState(db);
  remoteSqlSealAndReport(ctx, db, opRc, zMsg);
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
    pBtree->bPresenceSynced = 0;
    pBtree->bDeferredOpen = 1;
    if( db ) db->mDoltlitePending |= DOLTLITE_PEND_DEFERRED_WORK;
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
  pBtree->bPresenceSynced = 0;
  pBtree->bDeferredOpen = 0;
  pBtree->bCatalogDropped = 0;
  btreeStoreCommittedFromCurrent(pBtree, &catalogHash);
  btreeMarkWorkingStateChanged(pBtree, 0);
  return SQLITE_OK;
}

static void doltRemoteFunc(sqlite3_context *ctx, int argc, sqlite3_value **argv){
  sqlite3 *db = sqlite3_context_db_handle(ctx);
  ChunkStore *cs = 0;
  RemoteMutationCtx m;
  const char *zAction;
  const char *zName;
  int rc;

  if( remoteSqlCmdPreamble(ctx, "remote", 1, &cs) ) return;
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
    if( argc!=3 ){
      doltliteVcResultError(ctx, db,
          argc<3 ? "url required for add" : "too many arguments");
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
      remoteSqlSealAndReport(ctx, db, rc,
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
    rc = strcmp(zNormalizedName, "origin")==0
       ? chunkStoreSourceHydrateClosures(cs, db) : SQLITE_OK;
    if( rc==SQLITE_OK ) rc = doltliteMutateRefs(db, mutateRemoteRef, &m);
    sqlite3_free(zOwnedName);
    if( rc!=SQLITE_OK ){
      remoteSqlSealAndReport(ctx, db, rc,
        m.originRequired==1 ? "cannot remove origin while lazy origin is enabled"
        : m.originRequired ? "cannot remove origin: this lazy clone still reads missing chunks from it"
        : rc==SQLITE_NOTFOUND ? "remote not found" : 0);
      return;
    }
  }else{
    doltliteVcResultError(ctx, db, "unknown action: use 'add' or 'remove'");
    return;
  }

  remoteSqlSealAutocommitResult(ctx, db);
}

static const char *remoteSqlCloneOccupiedMsg(int occupied){
  return occupied==2
    ? "database has uncommitted changes — clone into a fresh database"
    : "database is not empty — clone into a fresh database";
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

typedef struct CloneCmdOpts CloneCmdOpts;
struct CloneCmdOpts {
  const char *zUrl;
  const char *zRevision;
  const char *zBranchOpt;
  const char *zRemoteName;
  char *zRemoteOwned;
  int bLazy;
  int bSingle;
};

static int cloneParseArgs(
  sqlite3_context *ctx,
  sqlite3 *db,
  int argc,
  sqlite3_value **argv,
  CloneCmdOpts *pOpts
){
  DoltliteCmdArgs args;
  const char *zRemoteOpt = 0;
  const char *zArgErr = 0;
  DoltliteCmdOption aOption[] = {
    { "lazy", 0, DOLTLITE_CMD_OPTION_FLAG, 0, 0 },
    { "revision", 0, DOLTLITE_CMD_OPTION_VALUE, 0, 0 },
    { "branch", 'b', DOLTLITE_CMD_OPTION_VALUE, 0, 0 },
    { "remote", 0, DOLTLITE_CMD_OPTION_VALUE, 0, 0 },
    { "single-branch", 0, DOLTLITE_CMD_OPTION_FLAG, 0, 0 }
  };
  int rc;

  memset(pOpts, 0, sizeof(*pOpts));
  pOpts->zRemoteName = "origin";
  if( argc<1 ){
    doltliteVcResultError(ctx, db,
      "usage: dolt_clone(['--lazy'] ['--revision' rev] ['--branch' name] "
      "['--remote' name] ['--single-branch'], url)");
    return SQLITE_ERROR;
  }

  aOption[0].pSeen = &pOpts->bLazy;
  aOption[1].pzValue = &pOpts->zRevision;
  aOption[2].pzValue = &pOpts->zBranchOpt;
  aOption[3].pzValue = &zRemoteOpt;
  aOption[4].pSeen = &pOpts->bSingle;
  rc = doltliteCmdParseArgs(ctx, argc, argv, aOption, ArraySize(aOption),
                            0, &args);
  if( rc!=SQLITE_OK ){
    (void)doltliteVcSealSavepointError(db);
    return rc;
  }
  if( args.nPositional<1 ) zArgErr = "url required";
  else if( args.nPositional>1 ) zArgErr = "too many arguments";
  else if( pOpts->zBranchOpt && pOpts->zRevision ){
    zArgErr = "--branch cannot be combined with --revision";
  }else if( pOpts->zRevision && !pOpts->bLazy ){
    zArgErr = "--revision requires --lazy";
  }
  if( !zArgErr && pOpts->zBranchOpt && pOpts->bLazy ){
    pOpts->zRevision = pOpts->zBranchOpt;
  }
  if( !zArgErr && zRemoteOpt ){
    pOpts->zRemoteName = remoteSqlNormalizeName(ctx, zRemoteOpt,
                                                &pOpts->zRemoteOwned);
    if( !pOpts->zRemoteName ){
      doltliteCmdArgsClear(&args);
      return SQLITE_ERROR;
    }
    if( !remoteSqlNameIsValid(pOpts->zRemoteName) ){
      zArgErr = "remote name invalid";
    }else if( pOpts->bLazy && strcmp(pOpts->zRemoteName, "origin")!=0 ){
      zArgErr = "--lazy requires the remote to be named origin";
    }
  }
  if( zArgErr ){
    sqlite3_free(pOpts->zRemoteOwned);
    pOpts->zRemoteOwned = 0;
    doltliteCmdArgsClear(&args);
    doltliteVcResultError(ctx, db, zArgErr);
    return SQLITE_ERROR;
  }
  pOpts->zUrl = args.azPositional[0];
  doltliteCmdArgsClear(&args);
  return SQLITE_OK;
}

static int cloneOpenAndValidateRemote(
  sqlite3 *db,
  ChunkStore *cs,
  const CloneCmdOpts *pOpts,
  const char **pzUrl,
  char **pzUrlOwned,
  DoltliteRemote **ppRemote,
  const char **pzErr
){
  const char *zUrl = pOpts->zUrl;
  DoltliteRemote *pRemote = 0;
  int rc;

  *pzUrl = zUrl;
  *pzUrlOwned = 0;
  *ppRemote = 0;
  *pzErr = 0;

  if( zUrl && strncmp(zUrl, "file://", 7)==0 ){
    *pzUrlOwned = remoteSqlAbsoluteFileUrl(doltliteRemoteFileVfs(db, cs), zUrl);
    if( !*pzUrlOwned ){
      *pzErr = "failed to resolve remote URL";
      return SQLITE_CANTOPEN;
    }
    zUrl = *pzUrlOwned;
    *pzUrl = zUrl;
  }

  pRemote = openRemoteByUrl(db, doltliteRemoteFileVfs(db, cs), zUrl, 0);
  if( !pRemote ){
    rc = remoteSqlOpenErrorCode(zUrl);
    *pzErr = rc==SQLITE_CANTOPEN ? "failed to open remote"
      : "failed to open remote (URL must start with file:// or http://)";
    return rc;
  }

  /* Refuse a missing --branch before the clone installs anything. */
  if( pOpts->zBranchOpt ){
    char **azNames = 0;
    int nNames = 0, found = 0;
    rc = parseRemoteBranchNames(pRemote, &azNames, &nNames);
    if( rc==SQLITE_OK ){
      found = fetchSpecNamePresent(azNames, nNames, pOpts->zBranchOpt);
    }
    doltliteFreeStringArray(azNames, nNames);
    if( rc!=SQLITE_OK || !found ){
      pRemote->xClose(pRemote);
      if( rc==SQLITE_OK ){
        rc = SQLITE_ERROR;
        *pzErr = "branch not found on remote";
      }
      return rc;
    }
  }

  *ppRemote = pRemote;
  return SQLITE_OK;
}

static void cloneFinalizeLazy(
  sqlite3_context *ctx,
  sqlite3 *db,
  ChunkStore *cs,
  DoltliteTxnState *pSavedState,
  const CloneCmdOpts *pOpts,
  int bEnabledOrigin
){
  Btree *pBtree = sqlite3DbNameToBtree(db, 0);
  char *zPreparedBranch = 0;
  ProllyHash clonedCatHash;
  u8 savedDeferredOpen = 0;
  int bSavedDeferred = 0;
  int rc = SQLITE_OK;

  memset(&clonedCatHash, 0, sizeof(clonedCatHash));
  if( !pBtree || !sqlite3BtreeIsDoltliteFormat(pBtree) ){
    rc = SQLITE_ERROR;
    goto lazy_fail;
  }
  savedDeferredOpen = pBtree->bDeferredOpen;
  bSavedDeferred = 1;
  pBtree->bDeferredOpen = 1;
  db->mDoltlitePending |= DOLTLITE_PEND_DEFERRED_WORK;
  if( pOpts->zRevision ){
    rc = remoteSqlSelectLazyRevision(db, pBtree, cs, pOpts->zRevision);
  }else{
    rc = doltliteBtreePrepareBackupBranch(pBtree, cs, &zPreparedBranch, 0);
  }
  if( rc==SQLITE_OK && zPreparedBranch ){
    doltliteBtreeInstallBackupBranch(pBtree, zPreparedBranch);
    zPreparedBranch = 0;
  }
  sqlite3_free(zPreparedBranch);
  if( rc==SQLITE_OK && pOpts->zBranchOpt ){
    rc = chunkStoreSetDefaultBranch(cs, pOpts->zBranchOpt);
    if( rc==SQLITE_OK ){
      rc = clonePruneOtherBranches(cs, pOpts->zBranchOpt);
    }
    if( rc==SQLITE_OK ){
      rc = doltliteRemotePersistRefs(cs);
    }
  }
  if( rc!=SQLITE_OK ) goto lazy_fail;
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
      rc = remoteSqlResetSessionToCommit(db, zBr, &lazyCommit, 0,
                                         &clonedCatHash);
      if( rc==SQLITE_OK && !prollyHashIsEmpty(&clonedCatHash) ){
        doltliteAdoptRollbackBaseline(db, &clonedCatHash);
      }
      if( rc==SQLITE_OK ){
        chunkStoreAdoptWorkingSetBasis(cs, zBr);
      }
    }
    if( rc!=SQLITE_OK ) goto lazy_fail;
  }
  remoteSqlExpireCurrentStatement(db);
  doltliteTxnStateClear(pSavedState);
  sqlite3_result_int(ctx, 0);
  return;

lazy_fail:
  if( bSavedDeferred ){
    pBtree->bDeferredOpen = savedDeferredOpen;
    if( savedDeferredOpen ){
      db->mDoltlitePending |= DOLTLITE_PEND_DEFERRED_WORK;
    }
  }
  if( bEnabledOrigin ) doltliteOriginSourceDisable(cs);
  remoteSqlFailAfterCloneCommit(ctx, db, cs, pSavedState, rc,
                                "failed to initialize lazy clone");
}

static int clonePrepareEagerBranch(
  sqlite3_context *ctx,
  sqlite3 *db,
  ChunkStore *cs,
  DoltliteTxnState *pSavedState,
  const char *zBranchOpt,
  const char **pzDefault,
  ProllyHash *pClonedCatHash
){
  const char *zDefault = zBranchOpt ? zBranchOpt
                                    : chunkStoreGetDefaultBranch(cs);
  ProllyHash branchCommit;
  int nBr;
  const BranchRef *aBr;
  int rc;

  *pzDefault = 0;
  refsTableGetBranches(&cs->refs, &nBr, &aBr);

  if( !zDefault && nBr > 0 ){
    zDefault = aBr[0].zName;
  }

  if( zDefault ){
    rc = chunkStoreFindBranch(cs, zDefault, &branchCommit);
    if( rc!=SQLITE_OK || prollyHashIsEmpty(&branchCommit) ){
      remoteSqlFailAfterCloneCommit(
          ctx, db, cs, pSavedState,
          rc!=SQLITE_OK ? rc : SQLITE_ERROR,
          zBranchOpt ? "branch not found on remote"
                     : "default branch missing from cloned refs");
      return SQLITE_ERROR;
    }
    rc = remoteSqlResetSessionToCommit(db, zDefault, &branchCommit, 1,
                                       pClonedCatHash);
    if( rc!=SQLITE_OK ){
      remoteSqlFailAfterCloneCommit(
          ctx, db, cs, pSavedState, rc,
          "failed to initialize working tree from default branch");
      return rc;
    }
  }
  *pzDefault = zDefault;
  return SQLITE_OK;
}

static void doltCloneFunc(sqlite3_context *ctx, int argc, sqlite3_value **argv){
  sqlite3 *db = sqlite3_context_db_handle(ctx);
  ChunkStore *cs = 0;
  DoltliteRemote *pRemote = 0;
  CloneCmdOpts opts;
  const char *zUrl = 0;
  char *zUrlOwned = 0;
  const char *zArgErr = 0;
  DoltliteTxnState savedState;
  int bEnabledOrigin = 0;
  int dirty = 0;
  int branchMissing = 0;
  int occupied = 0;
  int rc;

  if( remoteSqlCmdPreamble(ctx, "clone", 0, &cs) ) return;
  if( cloneParseArgs(ctx, db, argc, argv, &opts)!=SQLITE_OK ) return;
  memset(&savedState, 0, sizeof(savedState));

  rc = doltliteHasUncommittedChanges(db, &dirty);
  if( rc!=SQLITE_OK ){
    sqlite3_free(opts.zRemoteOwned);
    sqlite3_result_error_code(ctx, rc);
    return;
  }
  if( dirty || (occupied = doltliteCloneTargetOccupied(cs))!=0 ){
    sqlite3_free(opts.zRemoteOwned);
    doltliteVcResultError(ctx, db, remoteSqlCloneOccupiedMsg(dirty ? 2 : occupied));
    return;
  }

  rc = doltliteSaveTxnState(db, &savedState);
  if( rc!=SQLITE_OK ){
    sqlite3_free(opts.zRemoteOwned);
    (void)doltliteVcSealSavepointError(db);
    sqlite3_result_error_code(ctx, rc);
    return;
  }

  rc = cloneOpenAndValidateRemote(db, cs, &opts, &zUrl, &zUrlOwned,
                                  &pRemote, &zArgErr);
  if( rc!=SQLITE_OK ) goto clone_pre_fail;

  if( !chunkStoreIsEmpty(cs) ){
    chunkStoreClearRefs(cs);
  }

  if( opts.bLazy ){
    int wasOriginEnabled = doltliteOriginSourceIsEnabled(cs);
    rc = doltliteOriginSourceEnable(cs, db, 0);
    if( rc!=SQLITE_OK ){
      zArgErr = "failed to initialize lazy clone";
      goto clone_pre_fail;
    }
    bEnabledOrigin = !wasOriginEnabled;
  }
  branchMissing = 0;
  occupied = 0;
  rc = opts.bLazy ? doltliteCloneLazy(cs, pRemote, zUrl, opts.zRevision,
                                      opts.zRemoteName, opts.bSingle, &occupied)
                  : doltliteClone(cs, pRemote, zUrl, opts.zBranchOpt,
                                  opts.zRemoteName, opts.bSingle,
                                  &branchMissing, &occupied);
  /* The clone copied the name into the remote row. */
  sqlite3_free(opts.zRemoteOwned);
  opts.zRemoteOwned = 0;
  if( rc!=SQLITE_OK ){
    const char *zMsg = remoteSqlCloneMsg(pRemote, rc);
    char *zOwned = 0;
    if( occupied ){
      zMsg = remoteSqlCloneOccupiedMsg(occupied);
      rc = SQLITE_ERROR;
    }else if( branchMissing ){
      zMsg = opts.zBranchOpt ? "branch not found on remote"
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
    remoteSqlRestoreAndReport(ctx, db, &savedState, rc,
                              zOwned ? zOwned : "clone failed");
    if( occupied ) doltliteInvalidateSessionWorkingState(db);
    sqlite3_free(zOwned);
    sqlite3_free(zUrlOwned);
    return;
  }
  pRemote->xClose(pRemote);
  sqlite3_free(zUrlOwned);
  zUrlOwned = 0;

  if( opts.bLazy ){
    cloneFinalizeLazy(ctx, db, cs, &savedState, &opts, bEnabledOrigin);
    return;
  }
  {
    const char *zDefault = 0;
    ProllyHash clonedCatHash;
    memset(&clonedCatHash, 0, sizeof(clonedCatHash));
    if( clonePrepareEagerBranch(ctx, db, cs, &savedState, opts.zBranchOpt,
                                &zDefault, &clonedCatHash)!=SQLITE_OK ){
      return;
    }
    if( zDefault ){
      rc = chunkStoreSetDefaultBranch(cs, zDefault);
      /* --branch makes only that branch local, as in Dolt. */
      if( rc==SQLITE_OK && opts.zBranchOpt ){
        rc = clonePruneOtherBranches(cs, opts.zBranchOpt);
      }
      if( rc!=SQLITE_OK ){
        remoteSqlFailAfterCloneCommit(ctx, db, cs, &savedState, rc,
                                      "failed to record default branch");
        return;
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
  return;

clone_pre_fail:
  if( pRemote ) pRemote->xClose(pRemote);
  sqlite3_free(opts.zRemoteOwned);
  sqlite3_free(zUrlOwned);
  remoteSqlRestoreAndReport(ctx, db, &savedState, rc, zArgErr);
}

typedef struct RemCur RemCur;
struct RemCur {
  DoltliteRowCursor row;
  /* Cursor-owned copy at xFilter: dolt_remote() in the same statement may reallocate cs->refs. */
  RemoteRef *aSnap;
};

static const DoltliteSimpleVtabSpec remotesSpec = {
  "CREATE TABLE x("
    "name TEXT, "
    "url TEXT, "
    "fetch_specs TEXT, "
    "params TEXT"
  ")",
  sizeof(RemCur)
};

static void remCurClearSnapshot(RemCur *pCur){
  int i;
  for(i=0; i<pCur->row.nRows; i++){
    sqlite3_free(pCur->aSnap[i].zName);
    sqlite3_free(pCur->aSnap[i].zUrl);
  }
  sqlite3_free(pCur->aSnap);
  pCur->aSnap = 0;
  pCur->row.nRows = 0;
  pCur->row.iRow = 0;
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
    pCur->row.nRows = i+1;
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

static int remFilter(sqlite3_vtab_cursor *c, int n, const char *s, int a, sqlite3_value **v){
  DoltliteSimpleVtab *pVtab = (DoltliteSimpleVtab*)c->pVtab;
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
static int remColumn(sqlite3_vtab_cursor *c, sqlite3_context *ctx, int col){
  RemCur *pCur = (RemCur*)c;
  const RemoteRef *rem;
  if( pCur->row.iRow >= pCur->row.nRows ) return SQLITE_OK;
  rem = &pCur->aSnap[pCur->row.iRow];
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
static int remBestIndex(sqlite3_vtab *v, sqlite3_index_info *p){
  (void)v;
  p->estimatedCost=10;
  p->estimatedRows=5;
  return doltliteBestIndexEq(p, 0);
}

static sqlite3_module remotesModule = {
  0,0,doltliteVtabConnectSpec,remBestIndex,doltliteVtabDisconnect,0,
  doltliteVtabOpenSpec,remClose,remFilter,doltliteRowCursorNext,
  doltliteRowCursorEof,remColumn,doltliteRowCursorRowid0,
  0,0,0,0,0,0,0,0,0,0,0,0
};

void doltliteRemoteSqlRegisterBuiltins(void){
  static FuncDef aDef[2];
  doltliteRegisterBuiltinCommandFunc(&aDef[0], "dolt_remote", -1,
                                     doltRemoteFunc);
  doltliteRemoteSyncSqlRegisterBuiltins();
  doltliteRegisterBuiltinCommandFunc(&aDef[1], "dolt_clone", -1,
                                     doltCloneFunc);
#ifdef DOLTLITE_HAVE_AUTH
  doltliteCredsSqlRegisterBuiltins();
#endif
}

int doltliteRemotesModuleRegister(sqlite3 *db){
  return doltliteCreateShieldedModule(db, "dolt_remotes",
                                      &remotesModule, (void*)&remotesSpec);
}

int doltliteCredsModuleRegister(sqlite3 *db){
#ifdef DOLTLITE_HAVE_AUTH
  return doltliteCredsSqlRegister(db);
#else
  (void)db;
  return SQLITE_OK;
#endif
}

int remoteLoadRefsView(const u8 *pData, int nData, ChunkStore *pRefs){
  memset(pRefs, 0, sizeof(*pRefs));
  if( !pData || nData<=0 ) return SQLITE_NOTFOUND;
  return chunkStoreLoadRefsFromBlob(pRefs, pData, nData);
}

const char *remoteScopedTagName(const char *zRef){
  int nPrefix = (int)sizeof(REMOTE_TAG_SCOPE_PREFIX) - 1;
  if( !zRef || strncmp(zRef, REMOTE_TAG_SCOPE_PREFIX, nPrefix)!=0 ) return 0;
  return zRef[nPrefix] ? zRef + nPrefix : 0;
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

void doltliteRemoteSqlRegisterBuiltins(void){
  static const char *azName[] = {
    "dolt_remote", "dolt_push", "dolt_fetch", "dolt_pull", "dolt_clone"
  };
  static FuncDef aDef[5];
  int i;
  for(i=0; i<ArraySize(azName); i++){
    doltliteRegisterBuiltinCommandFunc(&aDef[i], azName[i], -1,
                                       doltliteRemotesDisabled);
  }
}

int doltliteRemotesModuleRegister(sqlite3 *db){
  (void)db;
  return SQLITE_OK;
}

int doltliteCredsModuleRegister(sqlite3 *db){
  (void)db;
  return SQLITE_OK;
}

#endif

#endif
