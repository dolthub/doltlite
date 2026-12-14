
#ifdef DOLTLITE_PROLLY

#include "doltlite_branch_int.h"
#include "sqliteInt.h"
#include "prolly_hash.h"
#include "chunk_store.h"
#include "doltlite_ancestor.h"
#include "doltlite_commit.h"
#include "doltlite_internal.h"
#include "doltlite_register.h"
#include "doltlite_cmd.h"
#include "doltlite_record.h"
#include "prolly_cursor.h"
#include <string.h>
#include <time.h>

int doltliteRefreshBranchScopedTables(sqlite3 *db){
  int rc;
  doltliteHistoricalModulesReset(db);
  rc = doltliteRegisterWorkspaceTables(db);
  if( rc!=SQLITE_OK ) return rc;
  rc = doltliteRegisterBlameTables(db);
  if( rc!=SQLITE_OK ) return rc;
  return doltliteRefreshConstraintViolationTables(db);
}

static void activeBranchFunc(sqlite3_context *ctx, int argc, sqlite3_value **argv){
  sqlite3 *db = sqlite3_context_db_handle(ctx);
  (void)argc; (void)argv;
  if( doltliteIsStockSqliteDb(db) ){
    sqlite3_result_error(ctx, doltliteVcUnavailableMessage(db), -1);
    return;
  }
  if( doltliteIsDetached(db) ){
    sqlite3_result_null(ctx);
  }else{
    sqlite3_result_text(ctx, doltliteGetSessionBranch(db), -1, SQLITE_TRANSIENT);
  }
}

int branchNameEmpty(const char *zName){
  return zName==0 || zName[0]==0;
}

static void branchSealSavepointsOnError(sqlite3_context *ctx, int bHadSavepoint){
  if( bHadSavepoint ){
    sqlite3 *db = sqlite3_context_db_handle(ctx);
    (void)doltliteVcSealSavepointError(db);
  }
}

static void branchError(sqlite3_context *ctx, int bHadSavepoint, const char *zErr){
  (void)bHadSavepoint;
  doltliteVcResultError(ctx, sqlite3_context_db_handle(ctx), zErr);
}

static int branchHeldBySibling(
  sqlite3_context *ctx,
  int bHadSavepoint,
  const char *zName
){
  char *zMsg;
  if( !doltliteStoreSiblingBranch(sqlite3_context_db_handle(ctx), zName, 1) ){
    return 0;
  }
  zMsg = sqlite3_mprintf("branch '%s' is attached in this connection", zName);
  branchError(ctx, bHadSavepoint, zMsg ? zMsg : "branch is attached");
  sqlite3_free(zMsg);
  return 1;
}

static void branchErrorCode(sqlite3_context *ctx, int bHadSavepoint, int rc){
  branchSealSavepointsOnError(ctx, bHadSavepoint);
  sqlite3_result_error_code(ctx, rc);
}

static void branchNamedResultError(
  sqlite3_context *ctx,
  int bHadSavepoint,
  int rc,
  const char *zNotFound,
  const char *zExists
){
  sqlite3 *db = sqlite3_context_db_handle(ctx);
  if( rc==SQLITE_CONSTRAINT && doltliteSessionHasUnresolvedConflicts(db) ){
    branchError(ctx, bHadSavepoint,
      "cannot update refs: unresolved merge conflicts");
    return;
  }
  branchSealSavepointsOnError(ctx, bHadSavepoint);
  doltliteRefResultError(ctx, rc, zNotFound, zExists);
}

static int resetBranchRef(sqlite3 *db, ChunkStore *cs, const char *zName,
                          const ProllyHash *pCommit, int dryRun){
  ProllyHash catalog;
  int rc = doltliteCommitCatalogHash(db, pCommit, &catalog);
  if( dryRun ) return rc;
  if( rc==SQLITE_OK ) rc = chunkStoreUpdateBranch(cs, zName, pCommit);
  if( rc==SQLITE_OK ){
    rc = doltliteWriteBranchCleanWorkingState(db, zName, &catalog, pCommit);
  }
  return rc;
}

/* Dolt refuses to create a branch whose name differs from an existing one only
** by case, while every lookup stays exact. An exact match is left to the
** caller's own duplicate handling, and a rename may re-case its own name. */
static int branchNameTakenIgnoringCase(
  ChunkStore *cs,
  const char *zName,
  const char *zSelf
){
  const BranchRef *aBranch = 0;
  int nBranch = 0;
  int i;
  refsTableGetBranches(&cs->refs, &nBranch, &aBranch);
  for(i=0; i<nBranch; i++){
    const char *zHave = aBranch[i].zName;
    if( !zHave ) continue;
    if( strcmp(zHave, zName)==0 ) continue;
    if( zSelf && strcmp(zHave, zSelf)==0 ) continue;
    if( sqlite3_stricmp(zHave, zName)==0 ) return 1;
  }
  return 0;
}

int mutateBranchRef(sqlite3 *db, ChunkStore *cs, void *pArg){
  BranchMutationCtx *p = (BranchMutationCtx*)pArg;

  if( p->isDelete ){
    const char *zDefault = chunkStoreGetDefaultBranch(cs);
    (void)db;
    if( zDefault && strcmp(p->zName, zDefault)==0 ) return SQLITE_CONSTRAINT;
    return chunkStoreDeleteBranch(cs, p->zName);
  }

  if( !doltliteUserRefNameIsValid(p->zName) ) return SQLITE_CONSTRAINT;
  {
    int rc;
    if( p->force && chunkStoreFindBranch(cs, p->zName, 0)==SQLITE_OK ){
      rc = resetBranchRef(db, cs, p->zName, &p->head, p->dryRun);
    }else if( branchNameTakenIgnoringCase(cs, p->zName, 0) ){
      return SQLITE_ERROR;
    }else{
      rc = chunkStoreAddBranch(cs, p->zName, &p->head);
    }
    if( rc==SQLITE_OK && p->zTrackRemote && !p->dryRun ){
      rc = chunkStoreSetUpstream(cs, p->zName, p->zTrackRemote,
                                 p->zTrackBranch);
    }
    return rc;
  }
}

typedef struct BranchCreateCtx BranchCreateCtx;
struct BranchCreateCtx {
  BranchMutationCtx ref;
  const char *zStart;
  int resolveRc;
};

/* No start point, and HEAD, name the session commit. Inside a transaction
** that commit is the in-memory head, so it still resolves after a peer
** deletes the branch and gc sweeps the working set. */
static int branchStartUsesSessionHead(const char *zStart){
  if( !zStart ) return 1;
  if( sqlite3_strnicmp(zStart, "HEAD", 4)!=0 ) return 0;
  return zStart[4]==0 || zStart[4]=='~' || zStart[4]=='^';
}

static int mutateBranchCreate(sqlite3 *db, ChunkStore *cs, void *pArg){
  BranchCreateCtx *p = (BranchCreateCtx*)pArg;
  const char *zSession = doltliteGetSessionBranch(db);
  /* Publishing the parked head recreates the deleted branch. The session
  ** catalog still names chunks gc swept, and the next write reports the
  ** database corrupt. */
  p->resolveRc = SQLITE_OK;
  if( doltliteSessionBranchGone(db)
   && (branchStartUsesSessionHead(p->zStart)
       || (zSession && p->ref.zName && strcmp(p->ref.zName, zSession)==0)) ){
    doltliteBtreeNoteMissingWriteBranch(db->aDb[0].pBt);
    p->resolveRc = SQLITE_BUSY;
    return SQLITE_BUSY;
  }
  p->resolveRc = doltliteResolveRefForMutation(db, p->zStart, &p->ref.head);
  if( p->resolveRc!=SQLITE_OK ) return p->resolveRc;
  return mutateBranchRef(db, cs, &p->ref);
}

typedef struct BranchCopyCtx BranchCopyCtx;
struct BranchCopyCtx {
  const char *zSrc;
  const char *zDest;
  int force;
  int dryRun;
};

static int mutateBranchCopy(sqlite3 *db, ChunkStore *cs, void *pArg){
  BranchCopyCtx *p = (BranchCopyCtx*)pArg;
  BranchMutationCtx ref;
  int rc;

  memset(&ref, 0, sizeof(ref));
  rc = chunkStoreFindBranch(cs, p->zSrc, &ref.head);
  if( rc!=SQLITE_OK ) return rc;
  ref.zName = p->zDest;
  ref.force = p->force;
  ref.dryRun = p->dryRun;
  return mutateBranchRef(db, cs, &ref);
}

static const char zBranchInUse[] = "unsafe to delete or rename branches in use "
    "in other sessions; use --force to force the change";

typedef struct BranchMoveCtx BranchMoveCtx;
struct BranchMoveCtx {
  const char *zSrc;
  const char *zDest;
  int force;
  int inUse;
};

static int mutateBranchMove(sqlite3 *db, ChunkStore *cs, void *pArg){
  BranchMoveCtx *p = (BranchMoveCtx*)pArg;
  ProllyHash srcCommit, srcWorkingSet;
  const char *zDefault;
  int srcIsDefault;
  int rc;
  (void)db;
  /* Same name is a no-op when the branch exists. Deleting it here would
  ** remove the branch. A missing name is not a destination collision. */
  if( strcmp(p->zSrc, p->zDest)==0 ){
    rc = chunkStoreFindBranch(cs, p->zSrc, 0);
    return rc==SQLITE_OK ? SQLITE_OK : rc;
  }
  if( !doltliteUserRefNameIsValid(p->zDest) ) return SQLITE_CONSTRAINT;
  rc = chunkStoreFindBranch(cs, p->zSrc, &srcCommit);
  if( rc!=SQLITE_OK ) return rc;
  if( !p->force ){
    rc = doltliteBranchInUseElsewhere(db, p->zSrc, &p->inUse);
    if( rc==SQLITE_NOTFOUND ) rc = SQLITE_OK;
    if( rc!=SQLITE_OK ) return rc;
    if( p->inUse ) return SQLITE_CONSTRAINT;
  }
  if( branchNameTakenIgnoringCase(cs, p->zDest, p->zSrc) ) return SQLITE_ERROR;
  zDefault = chunkStoreGetDefaultBranch(cs);
  srcIsDefault = zDefault && strcmp(p->zSrc, zDefault)==0;
  rc = chunkStoreGetBranchWorkingSet(cs, p->zSrc, &srcWorkingSet);
  if( rc==SQLITE_NOTFOUND ){
    memset(&srcWorkingSet, 0, sizeof(srcWorkingSet));
  }else if( rc!=SQLITE_OK ){
    return rc;
  }
  rc = chunkStoreFindBranch(cs, p->zDest, 0);
  if( rc==SQLITE_OK ){
    if( !p->force ) return SQLITE_ERROR;
    rc = chunkStoreUpdateBranch(cs, p->zDest, &srcCommit);
  }else if( rc==SQLITE_NOTFOUND ){
    rc = chunkStoreAddBranch(cs, p->zDest, &srcCommit);
  }
  if( rc!=SQLITE_OK ) return rc;
  rc = chunkStoreSetBranchWorkingSet(cs, p->zDest, &srcWorkingSet);
  if( rc!=SQLITE_OK ){
    return rc;
  }
  if( srcIsDefault ){
    rc = chunkStoreSetDefaultBranch(cs, p->zDest);
    if( rc!=SQLITE_OK ){
      return rc;
    }
  }
  {
    const char *zRemote = 0;
    const char *zBranch = 0;
    if( chunkStoreFindUpstream(cs, p->zSrc, &zRemote, &zBranch)==SQLITE_OK ){
      rc = chunkStoreSetUpstream(cs, p->zDest, zRemote, zBranch);
      if( rc!=SQLITE_OK ) return rc;
    }
  }
  rc = chunkStoreDeleteBranch(cs, p->zSrc);
  return rc;
}

enum DoltliteBranchMode {
  MODE_CREATE, MODE_DELETE, MODE_COPY, MODE_MOVE
};

typedef struct BranchDeleteCtx BranchDeleteCtx;
struct BranchDeleteCtx {
  int nName;
  const char **azName;
  int force;
  int notMerged;
  int isDefault;
  int isDirty;
  int inUse;
};

static int mutateBranchDelete(sqlite3 *db, ChunkStore *cs, void *pArg){
  BranchDeleteCtx *p = (BranchDeleteCtx*)pArg;
  ProllyHash currentHead;
  const char *zDefault = chunkStoreGetDefaultBranch(cs);
  int i, j;
  int rc;

  if( !p->force ) doltliteGetSessionHead(db, &currentHead);
  for(i=0; i<p->nName; i++){
    ProllyHash branchHead, ancestor;
    if( zDefault && strcmp(p->azName[i], zDefault)==0 ){
      p->isDefault = 1;
      return SQLITE_CONSTRAINT;
    }
    rc = chunkStoreFindBranch(cs, p->azName[i], &branchHead);
    if( rc!=SQLITE_OK ) return rc;
    if( !p->force ){
      /* Another connection may be working on it; deleting the branch
      ** discards its uncommitted rows. Where the VFS cannot tell whether
      ** a connection has it checked out, uncommitted changes stand in. */
      int inUse = 0;
      rc = doltliteBranchInUseElsewhere(db, p->azName[i], &inUse);
      if( rc==SQLITE_NOTFOUND ){
        int iRef = csFindNamedRef(cs->refs.aBranches, cs->refs.nBranches,
                                  (int)sizeof(BranchRef), p->azName[i]);
        if( iRef>=0 ){
          rc = doltliteBranchRefIsDirty(db, cs, &cs->refs.aBranches[iRef],
                                        &p->isDirty);
          if( rc!=SQLITE_OK ) return rc;
        }
        if( p->isDirty ) return SQLITE_CONSTRAINT;
      }else if( rc!=SQLITE_OK ){
        return rc;
      }else if( inUse ){
        p->inUse = 1;
        return SQLITE_CONSTRAINT;
      }
      {
        /* A branch with an upstream is merged when its upstream has it. */
        const char *zRemote = 0, *zUp = 0;
        ProllyHash target = currentHead;
        if( chunkStoreFindUpstream(cs, p->azName[i], &zRemote, &zUp)
              ==SQLITE_OK ){
          ProllyHash up;
          if( chunkStoreFindTracking(cs, zRemote, zUp, &up)==SQLITE_OK ){
            target = up;
          }
        }
        rc = doltliteFindAncestor(db, &target, &branchHead, &ancestor);
      }
      if( rc!=SQLITE_OK && rc!=SQLITE_NOTFOUND ) return rc;
      if( rc==SQLITE_NOTFOUND
       || prollyHashCompare(&ancestor, &branchHead)!=0 ){
        p->notMerged = 1;
        return SQLITE_CONSTRAINT;
      }
    }
  }
  for(i=0; i<p->nName; i++){
    int isDup = 0;
    for(j=0; j<i; j++){
      if( strcmp(p->azName[j], p->azName[i])==0 ){
        isDup = 1;
        break;
      }
    }
    if( isDup ) continue;
    rc = chunkStoreDeleteBranch(cs, p->azName[i]);
    if( rc!=SQLITE_OK ) return rc;
  }
  return SQLITE_OK;
}

typedef struct BranchCmdState BranchCmdState;
struct BranchCmdState {
  sqlite3_context *ctx;
  sqlite3 *db;
  ChunkStore *cs;
  int force;
  int nPositional;
  const char **aPositional;
  const char *zTrackRemote;
  const char *zTrackBranch;
  int hadExplicitTxn;
  int hadSavepoint;
  int bHookApproved;
};

static int branchExecDelete(BranchCmdState *p){
  BranchDeleteCtx m;
  int bPrecheckFailed = 0;
  int i, rc;
  if( p->nPositional<1 ){
    branchError(p->ctx, p->hadSavepoint, "branch name required");
    return SQLITE_ERROR;
  }
  for(i=0; i<p->nPositional; i++){
    if( branchNameEmpty(p->aPositional[i]) ){
      branchError(p->ctx, p->hadSavepoint, "branch name required");
      return SQLITE_ERROR;
    }
    if( strcmp(p->aPositional[i], doltliteGetSessionBranch(p->db))==0 ){
      branchError(p->ctx, p->hadSavepoint, "cannot delete the current branch");
      return SQLITE_ERROR;
    }
    if( branchHeldBySibling(p->ctx, p->hadSavepoint, p->aPositional[i]) ){
      return SQLITE_ERROR;
    }
  }
  memset(&m, 0, sizeof(m));
  m.nName = p->nPositional;
  m.azName = p->aPositional;
  m.force = p->force;
  rc = doltliteRunRefPrecheck(
      p->ctx, p->hadExplicitTxn, &p->bHookApproved, &bPrecheckFailed,
      mutateBranchDelete, &m, 0);
  if( bPrecheckFailed ) return SQLITE_ERROR;
  if( rc==SQLITE_OK ) rc = doltliteMutateRefs(p->db, mutateBranchDelete, &m);
  if( rc==SQLITE_CONSTRAINT ){
    if( doltliteSessionHasUnresolvedConflicts(p->db) ){
      branchError(p->ctx, p->hadSavepoint,
        "cannot update refs: unresolved merge conflicts");
    }else if( m.isDefault ){
      branchError(p->ctx, p->hadSavepoint,
        "cannot delete the default branch; "
        "call dolt_default_branch(<other>) first");
    }else if( m.notMerged ){
      branchError(p->ctx, p->hadSavepoint, "branch is not fully merged");
    }else if( m.inUse ){
      branchError(p->ctx, p->hadSavepoint, zBranchInUse);
    }else if( m.isDirty ){
      branchError(p->ctx, p->hadSavepoint,
        "branch has uncommitted changes; use --force to delete it");
    }else{
      branchErrorCode(p->ctx, p->hadSavepoint, rc);
    }
    return SQLITE_ERROR;
  }
  if( m.notMerged ){
    branchError(p->ctx, p->hadSavepoint, "branch is not fully merged");
    return SQLITE_ERROR;
  }
  if( rc!=SQLITE_OK ){
    branchNamedResultError(p->ctx, p->hadSavepoint, rc, "branch not found", 0);
    return SQLITE_ERROR;
  }
  return SQLITE_OK;
}

static int branchExecCopy(BranchCmdState *p){
  BranchCopyCtx m;
  int bPrecheckFailed = 0;
  int rc;
  if( p->nPositional>2 ){
    branchError(p->ctx, p->hadSavepoint, "too many arguments");
    return SQLITE_ERROR;
  }
  if( p->nPositional<2 ){
    branchError(p->ctx, p->hadSavepoint, "copy requires source and destination");
    return SQLITE_ERROR;
  }
  if( branchNameEmpty(p->aPositional[0]) || branchNameEmpty(p->aPositional[1]) ){
    branchError(p->ctx, p->hadSavepoint, "branch name required");
    return SQLITE_ERROR;
  }
  if( !doltliteUserRefNameIsValid(p->aPositional[1]) ){
    branchError(p->ctx, p->hadSavepoint, "invalid branch name");
    return SQLITE_ERROR;
  }
  if( p->force
   && strcmp(p->aPositional[0], p->aPositional[1])!=0
   && strcmp(p->aPositional[1], doltliteGetSessionBranch(p->db))==0 ){
    branchError(p->ctx, p->hadSavepoint,
      "cannot force-update the current branch");
    return SQLITE_ERROR;
  }
  if( p->force && strcmp(p->aPositional[0], p->aPositional[1])!=0
   && branchHeldBySibling(p->ctx, p->hadSavepoint, p->aPositional[1]) ){
    return SQLITE_ERROR;
  }
  memset(&m, 0, sizeof(m));
  m.zSrc = p->aPositional[0];
  m.zDest = p->aPositional[1];
  m.force = p->force;
  rc = doltliteRunRefPrecheck(
      p->ctx, p->hadExplicitTxn, &p->bHookApproved, &bPrecheckFailed,
      mutateBranchCopy, &m, &m.dryRun);
  if( bPrecheckFailed ) return SQLITE_ERROR;
  if( rc==SQLITE_OK ) rc = doltliteMutateRefs(p->db, mutateBranchCopy, &m);
  if( rc!=SQLITE_OK ){
    branchNamedResultError(p->ctx, p->hadSavepoint, rc,
      "source branch not found", "branch already exists");
    return SQLITE_ERROR;
  }
  if( p->force && strcmp(p->aPositional[1], doltliteGetSessionBranch(p->db))==0 ){
    doltliteInvalidateSessionWorkingState(p->db);
    rc = doltliteReloadSessionWorkingState(p->db);
    if( rc!=SQLITE_OK ){
      branchErrorCode(p->ctx, p->hadSavepoint, rc);
      return SQLITE_ERROR;
    }
  }
  return SQLITE_OK;
}

static int branchExecMove(BranchCmdState *p){
  BranchMoveCtx m;
  int renamingCurrent;
  int bPrecheckFailed = 0;
  char *zPreparedBranch = 0;
  int rc;
  if( p->nPositional>2 ){
    branchError(p->ctx, p->hadSavepoint, "too many arguments");
    return SQLITE_ERROR;
  }
  if( p->nPositional<2 ){
    branchError(p->ctx, p->hadSavepoint, "move requires source and destination");
    return SQLITE_ERROR;
  }
  if( branchNameEmpty(p->aPositional[0]) || branchNameEmpty(p->aPositional[1]) ){
    branchError(p->ctx, p->hadSavepoint, "branch name required");
    return SQLITE_ERROR;
  }
  /* Checked before the destination-name rules. A missing self-move is
  ** branch not found, including a name that would otherwise be invalid,
  ** and an existing branch stays where it is. */
  if( strcmp(p->aPositional[0], p->aPositional[1])==0 ){
    rc = chunkStoreFindBranch(p->cs, p->aPositional[0], 0);
    if( rc==SQLITE_NOTFOUND ){
      branchNamedResultError(p->ctx, p->hadSavepoint, rc, "branch not found", 0);
      return SQLITE_ERROR;
    }
    if( rc!=SQLITE_OK ){
      branchErrorCode(p->ctx, p->hadSavepoint, rc);
      return SQLITE_ERROR;
    }
    return SQLITE_OK;
  }
  if( !doltliteUserRefNameIsValid(p->aPositional[1]) ){
    branchError(p->ctx, p->hadSavepoint, "invalid branch name");
    return SQLITE_ERROR;
  }
  if( p->force
   && strcmp(p->aPositional[0], doltliteGetSessionBranch(p->db))!=0
   && strcmp(p->aPositional[1], doltliteGetSessionBranch(p->db))==0 ){
    branchError(p->ctx, p->hadSavepoint,
      "cannot force-update the current branch");
    return SQLITE_ERROR;
  }
  if( branchHeldBySibling(p->ctx, p->hadSavepoint, p->aPositional[0])
   || (p->force && branchHeldBySibling(p->ctx, p->hadSavepoint, p->aPositional[1])) ){
    return SQLITE_ERROR;
  }
  memset(&m, 0, sizeof(m));
  m.zSrc = p->aPositional[0];
  m.zDest = p->aPositional[1];
  m.force = p->force;
  renamingCurrent = strcmp(m.zSrc, doltliteGetSessionBranch(p->db))==0;
  if( renamingCurrent ){
    rc = doltlitePrepareSessionBranch(p->db, m.zDest, &zPreparedBranch);
    if( rc!=SQLITE_OK ){
      branchErrorCode(p->ctx, p->hadSavepoint, rc);
      return SQLITE_ERROR;
    }
  }
  rc = doltliteRunRefPrecheck(
      p->ctx, p->hadExplicitTxn, &p->bHookApproved, &bPrecheckFailed,
      mutateBranchMove, &m, 0);
  if( bPrecheckFailed ){
    sqlite3_free(zPreparedBranch);
    return SQLITE_ERROR;
  }
  if( rc==SQLITE_OK ) rc = doltliteMutateRefs(p->db, mutateBranchMove, &m);
  if( rc!=SQLITE_OK && m.inUse ){
    sqlite3_free(zPreparedBranch);
    branchError(p->ctx, p->hadSavepoint, zBranchInUse);
    return SQLITE_ERROR;
  }
  if( rc!=SQLITE_OK ){
    sqlite3_free(zPreparedBranch);
    branchNamedResultError(p->ctx, p->hadSavepoint, rc,
      "source branch not found", "destination already exists");
    return SQLITE_ERROR;
  }
  if( renamingCurrent ){
    assert( zPreparedBranch!=0 );
    doltliteInstallPreparedSessionBranch(p->db, zPreparedBranch);
  }
  return SQLITE_OK;
}

static int branchExecCreate(BranchCmdState *p){
  BranchCreateCtx m;
  const char *zName, *zStart;
  int bPrecheckFailed = 0;
  int rc;
  if( p->nPositional>2 ){
    branchError(p->ctx, p->hadSavepoint, "too many arguments");
    return SQLITE_ERROR;
  }
  if( p->nPositional<1 ){
    branchError(p->ctx, p->hadSavepoint, "branch name required");
    return SQLITE_ERROR;
  }
  zName = p->aPositional[0];
  if( branchNameEmpty(zName) ){
    branchError(p->ctx, p->hadSavepoint, "branch name required");
    return SQLITE_ERROR;
  }
  if( !doltliteUserRefNameIsValid(zName) ){
    branchError(p->ctx, p->hadSavepoint, "invalid branch name");
    return SQLITE_ERROR;
  }
  zStart = p->nPositional>=2 ? p->aPositional[1] : 0;
  memset(&m, 0, sizeof(m));
  m.zStart = zStart;
  m.ref.zName = zName;
  m.ref.force = p->force;
  m.ref.zTrackRemote = p->zTrackRemote;
  m.ref.zTrackBranch = p->zTrackBranch;
  if( p->force
   && strcmp(zName, doltliteGetSessionBranch(p->db))==0
   && chunkStoreFindBranch(p->cs, zName, 0)==SQLITE_OK ){
    branchError(p->ctx, p->hadSavepoint,
      "cannot force-update the current branch");
    return SQLITE_ERROR;
  }
  if( p->force && branchHeldBySibling(p->ctx, p->hadSavepoint, zName) ){
    return SQLITE_ERROR;
  }
  rc = doltliteRunRefPrecheck(
      p->ctx, p->hadExplicitTxn, &p->bHookApproved, &bPrecheckFailed,
      mutateBranchCreate, &m, &m.ref.dryRun);
  if( bPrecheckFailed ) return SQLITE_ERROR;
  if( rc==SQLITE_OK ) rc = doltliteMutateRefs(p->db, mutateBranchCreate, &m);
  if( rc!=SQLITE_OK ){
    if( (rc&0xff)==SQLITE_BUSY && (m.resolveRc&0xff)==SQLITE_BUSY
     && p->db->nDb>0
     && (doltliteBtreeMissingWriteBranch(p->db->aDb[0].pBt)
         || doltliteSessionBranchGone(p->db)) ){
      branchSealSavepointsOnError(p->ctx, p->hadSavepoint);
      doltliteCmdResultWriteTxnError(p->ctx, p->db, SQLITE_BUSY);
      return SQLITE_ERROR;
    }
    if( m.resolveRc!=SQLITE_OK ){
      branchNamedResultError(p->ctx, p->hadSavepoint, m.resolveRc,
        "start point not found", "start point not found");
      return SQLITE_ERROR;
    }
    branchNamedResultError(p->ctx, p->hadSavepoint, rc,
      "branch not found", "branch already exists");
    return SQLITE_ERROR;
  }
  return SQLITE_OK;
}

static void doltBranchParsedFunc(
  sqlite3_context *ctx,
  enum DoltliteBranchMode mode,
  int force,
  int nPositional,
  const char **aPositional,
  const char *zTrackRemote,
  const char *zTrackBranch
){
  BranchCmdState st;
  int rc = SQLITE_OK;

  memset(&st, 0, sizeof(st));
  st.ctx = ctx;
  st.db = sqlite3_context_db_handle(ctx);
  st.cs = doltliteGetChunkStore(st.db);
  st.force = force;
  st.nPositional = nPositional;
  st.aPositional = aPositional;
  st.zTrackRemote = zTrackRemote;
  st.zTrackBranch = zTrackBranch;
  st.hadExplicitTxn = !st.db->autoCommit;
  st.hadSavepoint = st.db->pSavepoint!=0;

  if( !st.cs ){
    branchError(ctx, st.hadSavepoint, doltliteVcUnavailableMessage(st.db));
    return;
  }

  switch( mode ){
    case MODE_DELETE: rc = branchExecDelete(&st); break;
    case MODE_COPY:   rc = branchExecCopy(&st); break;
    case MODE_MOVE:   rc = branchExecMove(&st); break;
    case MODE_CREATE: rc = branchExecCreate(&st); break;
  }
  if( rc!=SQLITE_OK ) return;

  if( doltliteVcSealRefMutationTxn(ctx, st.hadExplicitTxn, st.bHookApproved)!=SQLITE_OK ){
    branchSealSavepointsOnError(ctx, st.hadSavepoint);
    return;
  }
  sqlite3_result_int(ctx, 0);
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

static void doltBranchFunc(sqlite3_context *ctx, int argc, sqlite3_value **argv){
  sqlite3 *db = sqlite3_context_db_handle(ctx);
  DoltliteCmdArgs args;
  enum DoltliteBranchMode mode = MODE_CREATE;
  int isDelete = 0, isForceDelete = 0, isCopy = 0, isMove = 0, force = 0;
  int track = 0, setUpstream = 0, unsetUpstream = 0;
  const char *zTrack = 0;
  const char *zSetUpstream = 0;
  int hadSavepoint = db->pSavepoint!=0;
  DoltliteCmdOption aOption[] = {
    { "track", 't', DOLTLITE_CMD_OPTION_VALUE, &track, &zTrack },
    { "set-upstream-to", 'u', DOLTLITE_CMD_OPTION_VALUE, &setUpstream, &zSetUpstream },
    { "unset-upstream", 0, DOLTLITE_CMD_OPTION_FLAG, &unsetUpstream, 0 },
    { "delete", 'd', DOLTLITE_CMD_OPTION_FLAG, &isDelete, 0 },
    { 0, 'D', DOLTLITE_CMD_OPTION_FLAG, &isForceDelete, 0 },
    { "copy", 'c', DOLTLITE_CMD_OPTION_FLAG, &isCopy, 0 },
    { "move", 'm', DOLTLITE_CMD_OPTION_FLAG, &isMove, 0 },
    { "force", 'f', DOLTLITE_CMD_OPTION_FLAG, &force, 0 }
  };
  int rc;

  if( doltliteCmdRejectInWriteStatement(ctx, "branch") ) return;
  if( doltliteCmdRejectDetached(ctx) ) return;
  if( doltliteCmdRejectReadOnly(ctx) ) return;
  if( argc<1 ){
    branchError(ctx, hadSavepoint, "dolt_branch requires arguments");
    return;
  }
  rc = doltliteCmdParseArgs(ctx, argc, argv, aOption, ArraySize(aOption),
                            0, &args);
  if( rc!=SQLITE_OK ){
    (void)doltliteVcSealSavepointError(db);
    return;
  }
  if( track + setUpstream + unsetUpstream > 1
   || ((track || setUpstream || unsetUpstream)
       && (isDelete || isForceDelete || isCopy || isMove)) ){
    doltliteCmdArgsClear(&args);
    branchError(ctx, hadSavepoint, "conflicting flags");
    return;
  }
  if( setUpstream || unsetUpstream ){
    /* The branch defaults to the current one. */
    const char *zName = args.nPositional>0 ? args.azPositional[0]
                                           : doltliteGetSessionBranch(db);
    const char *zSlash = zSetUpstream ? strchr(zSetUpstream, '/') : 0;
    ChunkStore *cs = doltliteGetChunkStore(db);
    char *zRemote = zSlash
        ? sqlite3_mprintf("%.*s", (int)(zSlash-zSetUpstream), zSetUpstream) : 0;
    char *zErr = 0;
    if( args.nPositional>1 || !zName || !cs ){
      zErr = sqlite3_mprintf("too many arguments");
    }else if( setUpstream && (!zSlash || !zRemote || zSlash[1]==0
           || chunkStoreFindTracking(cs, zRemote, zSlash+1, 0)!=SQLITE_OK) ){
      zErr = sqlite3_mprintf("branch not found: %s", zSetUpstream);
    }else{
      rc = doltliteSetBranchUpstream(db, zName, zRemote,
                                     zSlash ? zSlash+1 : 0);
      if( rc==SQLITE_NOTFOUND ){
        zErr = sqlite3_mprintf("branch not found: %s", zName);
      }else if( rc!=SQLITE_OK ){
        zErr = sqlite3_mprintf("%s", sqlite3ErrStr(rc));
      }
    }
    sqlite3_free(zRemote);
    doltliteCmdArgsClear(&args);
    if( zErr ){
      branchError(ctx, hadSavepoint, zErr);
      sqlite3_free(zErr);
      return;
    }
    rc = doltliteVcSealAutocommitSavepoint(db);
    if( rc!=SQLITE_OK ){
      doltliteVcResultSealError(ctx, db, rc);
      return;
    }
    sqlite3_result_int(ctx, 0);
    return;
  }
  if( track ){
    /* --track name remote/branch, or --track direct name remote/branch. */
    int bDirect = zTrack && strcmp(zTrack, "direct")==0;
    const char *azCreate[2];
    const char *zSlash;
    ChunkStore *cs = doltliteGetChunkStore(db);
    char *zRemote = 0;
    char *zErr = 0;
    azCreate[0] = bDirect && args.nPositional>0 ? args.azPositional[0] : zTrack;
    azCreate[1] = args.nPositional>(bDirect ? 1 : 0)
                ? args.azPositional[bDirect ? 1 : 0] : 0;
    zSlash = azCreate[1] ? strchr(azCreate[1], '/') : 0;
    if( zTrack && strcmp(zTrack, "inherit")==0 ){
      zErr = sqlite3_mprintf("--track='inherit' is not supported yet");
    }else if( args.nPositional!=(bDirect ? 2 : 1) ){
      zErr = sqlite3_mprintf("invalid arguments");
    }else if( !zSlash || zSlash==azCreate[1] || zSlash[1]==0 || !cs ){
      zErr = sqlite3_mprintf("branch not found: %s", azCreate[1] ? azCreate[1] : "");
    }else{
      zRemote = sqlite3_mprintf("%.*s", (int)(zSlash-azCreate[1]), azCreate[1]);
      if( zRemote
       && chunkStoreFindTracking(cs, zRemote, zSlash+1, 0)!=SQLITE_OK ){
        zErr = sqlite3_mprintf("branch not found: %s", azCreate[1]);
      }
    }
    if( zErr ){
      branchError(ctx, hadSavepoint, zErr);
    }else if( !zRemote ){
      sqlite3_result_error_nomem(ctx);
    }else{
      doltBranchParsedFunc(ctx, MODE_CREATE, force, 2, azCreate,
                           zRemote, zSlash+1);
    }
    sqlite3_free(zErr);
    sqlite3_free(zRemote);
    doltliteCmdArgsClear(&args);
    return;
  }
  if( isDelete + isForceDelete + isCopy + isMove > 1 ){
    doltliteCmdArgsClear(&args);
    branchError(ctx, hadSavepoint, "conflicting flags");
    return;
  }
  if( isDelete || isForceDelete ) mode = MODE_DELETE;
  else if( isCopy ) mode = MODE_COPY;
  else if( isMove ) mode = MODE_MOVE;
  if( isForceDelete ) force = 1;
  doltBranchParsedFunc(ctx, mode, force, args.nPositional,
                       args.azPositional, 0, 0);
  doltliteCmdArgsClear(&args);
}


void doltliteBranchRegisterBuiltins(void){
  static FuncDef aDef[4];
  doltliteRegisterBuiltinCommandFunc(&aDef[0], "dolt_branch", -1,
                                     doltBranchFunc);
  doltliteRegisterBuiltinCommandFunc(&aDef[1], "dolt_checkout", -1,
                                     doltCheckoutFunc);
  doltliteRegisterBuiltinScalarFunc(&aDef[2], "active_branch", 0,
      SQLITE_UTF8, 0, activeBranchFunc);
  doltliteRegisterBuiltinCommandFunc(&aDef[3], "dolt_connect_branch", 1,
                                     doltConnectBranchFunc);
}

/* Copies, because a fetch or push may reallocate the refs arrays. */
int doltliteCopyBranchUpstream(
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

/* With no branch named, push the current branch to its upstream. A remote
** named alone must be the upstream's remote. Returns nonzero once it has
** reported an error. */
int doltlitePushResolveUpstream(
  sqlite3_context *ctx,
  sqlite3 *db,
  const DoltliteCmdArgs *pArgs,
  char **pzUpRemote,
  char **pzUpSpec
){
  const char *zCur = doltliteGetSessionBranch(db);
  char *zUpBranch = 0;
  int rc = doltliteCopyBranchUpstream(db, zCur, pzUpRemote, &zUpBranch);
  if( rc==SQLITE_OK && pArgs->nPositional==1
   && strcmp(*pzUpRemote, pArgs->azPositional[0])!=0 ){
    rc = SQLITE_NOTFOUND;
  }
  if( rc==SQLITE_OK ){
    *pzUpSpec = sqlite3_mprintf("%s:%s", zCur, zUpBranch);
    if( !*pzUpSpec ) rc = SQLITE_NOMEM;
  }
  sqlite3_free(zUpBranch);
  if( rc==SQLITE_OK ) return 0;
  sqlite3_free(*pzUpRemote);
  *pzUpRemote = 0;
  if( rc==SQLITE_NOMEM ){
    sqlite3_result_error_nomem(ctx);
    return 1;
  }
  if( pArgs->nPositional==0 ){
    char *zErr = sqlite3_mprintf(
        "fatal: The current branch %s has no upstream branch.\n"
        "To push the current branch and set the remote as upstream, use\n\n"
        "    dolt_push('--set-upstream', 'origin', '%s')",
        zCur ? zCur : "", zCur ? zCur : "");
    if( zErr ) doltliteVcResultError(ctx, db, zErr);
    else sqlite3_result_error_nomem(ctx);
    sqlite3_free(zErr);
    return 1;
  }
  return 0;
}

#endif
