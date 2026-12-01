#ifdef DOLTLITE_PROLLY

#include "doltlite_branch_int.h"
#include "sqliteInt.h"
#include "prolly_hash.h"
#include "chunk_store.h"
#include "doltlite_ancestor.h"
#include "doltlite_commit.h"
#include "doltlite_internal.h"
#include "doltlite_record.h"
#include "prolly_cursor.h"
#include <string.h>
#include <time.h>

typedef struct CheckoutSchemaInfo CheckoutSchemaInfo;
struct CheckoutSchemaInfo {
  int hasCurrent;
  int hasSource;
  int fromHead;
  int rebuilt;
  int isSchemas;
  int isDatabase;
  char *zCurrentSql;
  char *zSourceSql;
};

#define CHECKOUT_SCHEMAS_NAME "dolt_schemas"

static void checkoutSchemaInfoClear(CheckoutSchemaInfo *aInfo, int nInfo){
  int i;
  if( !aInfo ) return;
  for(i=0; i<nInfo; i++){
    sqlite3_free(aInfo[i].zCurrentSql);
    sqlite3_free(aInfo[i].zSourceSql);
  }
  sqlite3_free(aInfo);
}

static int checkoutSchemaTextField(
  const u8 *pVal, int nVal,
  const DoltliteRecordInfo *pRi,
  int iField,
  char **pzOut
){
  int st, off, n;
  *pzOut = 0;
  if( iField<0 || iField>=pRi->nField ) return SQLITE_CORRUPT;
  st = pRi->aType[iField];
  off = pRi->aOffset[iField];
  if( off<0 || off>nVal ) return SQLITE_CORRUPT;
  if( st==0 ){
    *pzOut = sqlite3_mprintf("");
    return *pzOut ? SQLITE_OK : SQLITE_NOMEM;
  }
  if( st<13 || (st&1)==0 ) return SQLITE_CORRUPT;
  n = (st - 13) / 2;
  if( n<0 || off+n>nVal ) return SQLITE_CORRUPT;
  *pzOut = sqlite3_malloc(n + 1);
  if( !*pzOut ) return SQLITE_NOMEM;
  memcpy(*pzOut, pVal + off, n);
  (*pzOut)[n] = 0;
  return SQLITE_OK;
}


static int checkoutLoadSourceTableSql(
  sqlite3 *db,
  struct TableEntry *aSource,
  int nSource,
  const char *zName,
  int *pFound,
  char **pzSql
){
  ChunkStore *cs = doltliteGetChunkStore(db);
  ProllyCache *pCache = doltliteGetCache(db);
  ProllyHash masterRoot;
  u8 masterFlags = 0;
  ProllyCursor cur;
  int i, rc, res;

  *pFound = 0;
  *pzSql = 0;
  memset(&masterRoot, 0, sizeof(masterRoot));
  for(i=0; i<nSource; i++){
    if( aSource[i].iTable==1 ){
      memcpy(&masterRoot, &aSource[i].root, sizeof(masterRoot));
      masterFlags = aSource[i].flags;
      break;
    }
  }
  if( !cs || !pCache || prollyHashIsEmpty(&masterRoot) ) return SQLITE_OK;

  prollyCursorInit(&cur, cs, pCache, &masterRoot, masterFlags);
  rc = prollyCursorFirst(&cur, &res);
  if( rc!=SQLITE_OK || res ){
    prollyCursorClose(&cur);
    return rc;
  }
  while( prollyCursorIsValid(&cur) ){
    const u8 *pVal = 0;
    int nVal = 0;
    DoltliteRecordInfo ri = {0};
    char *zType = 0;
    char *zEntryName = 0;

    prollyCursorValue(&cur, &pVal, &nVal);
    doltliteParseRecord(pVal, nVal, &ri);
    if( ri.nField >= 5 ){
      rc = checkoutSchemaTextField(pVal, nVal, &ri, 0, &zType);
      if( rc==SQLITE_OK ) rc = checkoutSchemaTextField(pVal, nVal, &ri, 1, &zEntryName);
      if( rc!=SQLITE_OK ){
        sqlite3_free(zType);
        sqlite3_free(zEntryName);
        doltliteRecordInfoClear(&ri);
        prollyCursorClose(&cur);
        return rc;
      }
      if( strcmp(zType, "table")==0
       && sqlite3_stricmp(zEntryName, zName)==0 ){
        *pFound = 1;
        rc = checkoutSchemaTextField(pVal, nVal, &ri, 4, pzSql);
        sqlite3_free(zType);
        sqlite3_free(zEntryName);
        doltliteRecordInfoClear(&ri);
        prollyCursorClose(&cur);
        return rc;
      }
    }
    sqlite3_free(zType);
    sqlite3_free(zEntryName);
    doltliteRecordInfoClear(&ri);
    rc = prollyCursorNext(&cur);
    if( rc!=SQLITE_OK ){
      prollyCursorClose(&cur);
      return rc;
    }
  }
  prollyCursorClose(&cur);
  return SQLITE_OK;
}

static int checkoutLoadAndApply(
  sqlite3 *db,
  ChunkStore *cs,
  const char *zBranch,
  ProllyHash *pCommitHash,
  ProllyHash *pCatHash
){
  int rc;
  ProllyHash committedCatHash;

  if( prollyHashIsEmpty(pCommitHash) ){
    /* Unborn branch: catalog baseline is empty. */
    memset(&committedCatHash, 0, sizeof(committedCatHash));
  }else{
    rc = doltliteCommitCatalogHash(db, pCommitHash, &committedCatHash);
    if( rc!=SQLITE_OK ) return rc;
  }

  rc = doltliteResolveBranchEffectiveCatalog(
      cs, zBranch, pCommitHash, &committedCatHash, pCatHash);
  if( rc==SQLITE_OK ) rc = doltliteMaterializeEmptyCatalog(db, pCatHash);
  if( rc==SQLITE_OK ) rc = doltliteSwitchCatalog(db, pCatHash);
  /* The target catalog was loaded from the branch, not from this
  ** transaction. Pending vtab terms must not flush into it at commit. */
  if( rc==SQLITE_OK ) sqlite3VtabRollback(db);
  return rc;
}

typedef struct CheckoutMutationCtx CheckoutMutationCtx;
struct CheckoutMutationCtx {
  BranchMutationCtx *pCreate;
  int createRc;
  const char *zTargetBranch;
  const char *zCurrentBranch;
  ProllyHash savedSessionHead;
  DoltliteSessionVcSnapshot savedVc;
  ProllyHash savedPreRebaseCat;
  ProllyHash savedRebaseOnto;
  ProllyHash oldCatHash;
  ProllyHash oldWorkingSet;
  ProllyHash oldCommitHash;
  ProllyHash targetCommit;
  ProllyHash targetCatHash;
  u8 savedIsRebasing;
  char *zSavedRebaseOrigBranch;
  char *zSavedRebaseReturnBranch;
  u8 savedRebaseOom;
  u8 savedWasDetached;
  u8 requireActiveRebase;
  u8 targetRebaseInactive;
  u8 oldBranchExists;
  u8 oldBranchMissing;
  u8 oldWorkingSetMoved;
  u8 allowRemoteTracking;
  u8 createdFromTracking;
  int haveOldState;
  /* Top-level branch-connection checkout must persist despite a savepoint
  ** frame; nested savepoint checkout remains rollbackable. */
  int bPersistUnderSavepoint;
};

/* Write open vtab transactions into the live catalog. A null command
** Vdbe still runs the sync; only the error-text import needs it. */
static int checkoutSyncOpenVtabs(sqlite3 *db){
#ifndef SQLITE_OMIT_VIRTUALTABLE
  int i;
  int rc = SQLITE_OK;
  VTable **aVTrans;
  if( !db->aVTrans || db->nVTrans<=0 ) return SQLITE_OK;
  aVTrans = db->aVTrans;
  db->aVTrans = 0;
  for(i=0; rc==SQLITE_OK && i<db->nVTrans; i++){
    int (*x)(sqlite3_vtab *);
    sqlite3_vtab *pVtab = aVTrans[i]->pVtab;
    if( pVtab && (x = pVtab->pModule->xSync)!=0 ){
      rc = x(pVtab);
      if( db->pVcCommand ) sqlite3VtabImportErrmsg(db->pVcCommand, pVtab);
      else if( pVtab->zErrMsg ){
        sqlite3_free(pVtab->zErrMsg);
        pVtab->zErrMsg = 0;
      }
    }
  }
  db->aVTrans = aVTrans;
  return rc;
#else
  (void)db;
  return SQLITE_OK;
#endif
}

/* Snapshot the current working catalog into *pOldCatHash: serialize
** uncommitted changes, else the persisted working hash (else HEAD). */
static int checkoutCaptureOldCatalog(sqlite3 *db, ChunkStore *cs,
                                     ProllyHash *pOldCatHash, ProllyHash *pWs,
                                     u8 *pMissing){
  int dirty;
  int rc;
  /* Terms still in a vtab hash are part of the branch being left. Flush
  ** them before the snapshot, or that branch keeps the content row and
  ** loses the index. */
  rc = checkoutSyncOpenVtabs(db);
  if( rc!=SQLITE_OK ) return rc;
  doltliteGetSessionWorkingSetBasis(db, pWs);
  if( doltliteIsDetached(db) ){
    ProllyHash head;
    int has;
    doltliteGetSessionHead(db, &head);
    rc = chunkStoreHas(cs,&head,&has);
    if( rc!=SQLITE_OK ) return rc;
    if( !has && !chunkStoreSourceEnabled(cs) ){
      return doltliteMaterializeEmptyCatalog(db,pOldCatHash);
    }
    return doltliteCommitCatalogHash(db, &head, pOldCatHash);
  }
  if( cs->refs.nBranches>0
   && chunkStoreFindBranch(cs, doltliteGetSessionBranch(db), 0)
      ==SQLITE_NOTFOUND ){
    u64 corruptRdOnly = db->flags & SQLITE_CorruptRdOnly;
    *pMissing = 1;
    rc = doltliteFlushCatalogToHash(db, pOldCatHash);
    if( rc==SQLITE_BUSY
     && sqlite3_extended_errcode(db)==SQLITE_BUSY_SNAPSHOT ){
      rc = SQLITE_BUSY_SNAPSHOT;
    }
    if( rc!=SQLITE_NOTFOUND && rc!=SQLITE_BUSY_SNAPSHOT
     && (rc&0xff)!=SQLITE_CORRUPT ) return rc;
    /* A collected source is disposable; its probe must not poison the
    ** target transaction. Preserve any corruption predating the probe. */
    db->flags = (db->flags & ~(u64)SQLITE_CorruptRdOnly) | corruptRdOnly;
    memset(pOldCatHash, 0, sizeof(*pOldCatHash));
    return doltliteMaterializeEmptyCatalog(db, pOldCatHash);
  }
  rc = doltliteHasUncommittedChanges(db, &dirty);
  if( rc!=SQLITE_OK ) return rc;
  if( dirty ){
    u8 *oldCatData = 0;
    int nOldCat = 0;
    rc = doltliteFlushAndSerializeCatalog(db, &oldCatData, &nOldCat);
    if( rc!=SQLITE_OK ) return rc;
    rc = chunkStorePut(cs, oldCatData, nOldCat, pOldCatHash);
    sqlite3_free(oldCatData);
    return rc;
  }else{
    /* Clean means the live catalog equals HEAD. The persisted working
    ** catalog can still be the dirty one from before this transaction. */
    int rc = doltliteGetHeadCatalogHash(db, pOldCatHash);
    if( rc==SQLITE_OK && prollyHashIsEmpty(pOldCatHash) ){
      rc = doltliteGetPersistedWorkingCatalogHash(db, pOldCatHash);
      if( rc==SQLITE_NOTFOUND ) rc = SQLITE_OK;
    }
    return rc;
  }
}

static void checkoutSaveSession(sqlite3 *db, CheckoutMutationCtx *p){
  const char *zOrig = 0;
  const char *zReturn = 0;
  p->savedWasDetached = doltliteIsDetached(db);
  doltliteGetSessionHead(db, &p->savedSessionHead);
  doltliteSaveSessionVcSnapshot(db, &p->savedVc);
  p->savedIsRebasing = doltliteGetSessionRebaseFlags(db);
  doltliteGetSessionRebaseState(db, 0,
                                &p->savedPreRebaseCat,
                                &p->savedRebaseOnto,
                                &zOrig, &zReturn);
  /* Copies: reloading the session frees the strings it handed out. */
  p->zSavedRebaseOrigBranch = zOrig ? sqlite3_mprintf("%s", zOrig) : 0;
  p->zSavedRebaseReturnBranch = zReturn ? sqlite3_mprintf("%s", zReturn) : 0;
  p->savedRebaseOom = (zOrig && !p->zSavedRebaseOrigBranch)
                   || (zReturn && !p->zSavedRebaseReturnBranch);
}

static void checkoutFreeSavedSession(CheckoutMutationCtx *p){
  sqlite3_free(p->zSavedRebaseOrigBranch);
  sqlite3_free(p->zSavedRebaseReturnBranch);
  p->zSavedRebaseOrigBranch = 0;
  p->zSavedRebaseReturnBranch = 0;
}

static int checkoutRestoreSession(sqlite3 *db, CheckoutMutationCtx *p){
  int rc;
  if( p->savedRebaseOom ) return SQLITE_NOMEM;
  doltliteSetSessionDetached(db, 0);
  rc = doltliteSetSessionBranch(db, p->zCurrentBranch);
  if( rc==SQLITE_OK ){
    doltliteSetSessionHead(db, &p->savedSessionHead);
    rc = doltliteSetSessionRebaseState(db, p->savedIsRebasing,
                                       &p->savedPreRebaseCat,
                                       &p->savedRebaseOnto,
                                       p->zSavedRebaseOrigBranch,
                                       p->zSavedRebaseReturnBranch);
  }
  if( rc==SQLITE_OK ){
    rc = doltliteRestoreSessionVcSnapshot(db, &p->savedVc);
  }
  if( rc==SQLITE_OK && p->haveOldState ){
    rc = doltliteSwitchCatalog(db, &p->oldCatHash);
  }
  doltliteSetSessionDetached(db, p->savedWasDetached);
  return rc;
}

static int checkoutRestoreDurableState(
  sqlite3 *db,
  ChunkStore *cs,
  void *pArg
){
  CheckoutMutationCtx *p = (CheckoutMutationCtx*)pArg;
  int rc = SQLITE_OK;
  /* A peer that rewrote the branch being left owns its state now. */
  if( p->haveOldState && !p->savedWasDetached && p->oldBranchExists
   && doltliteBranchWorkingSetUnmoved(cs, p->zCurrentBranch,
                                      &p->oldWorkingSet)==SQLITE_OK ){
    rc = doltliteUpdateBranchWorkingState(db, p->zCurrentBranch,
                                          &p->oldCatHash, &p->oldCommitHash);
    if( rc!=SQLITE_OK ) return rc;
  }
  return SQLITE_OK;
}

static int checkoutRestoreOnFailure(sqlite3 *db, CheckoutMutationCtx *p, int rc){
  int restoreRc;
  if( p->oldWorkingSetMoved ){
    doltliteInvalidateSessionWorkingState(db);
    return rc;
  }
  restoreRc = checkoutRestoreSession(db, p);
  if( restoreRc!=SQLITE_OK ) rc = restoreRc;
  if( !p->savedWasDetached && !p->targetRebaseInactive ){
    restoreRc = doltliteMutateRefs(db, checkoutRestoreDurableState, p);
    if( restoreRc!=SQLITE_OK ) rc = restoreRc;
  }
  return rc;
}

/* Checkout must not create a local branch whose name is a tracking ref.
** origin/feature/x is that ref; feature/x is the remote's branch name. */
static int trackingRefNameEquals(
  const char *zRemote,
  const char *zBranchName,
  const char *zName
){
  int nRemote;
  if( !zRemote || !zBranchName || !zName ) return 0;
  nRemote = (int)strlen(zRemote);
  if( strncmp(zName, zRemote, (size_t)nRemote)!=0 ) return 0;
  if( zName[nRemote]!='/' ) return 0;
  return strcmp(zName + nRemote + 1, zBranchName)==0;
}

static int checkoutResolveRemoteTracking(
  ChunkStore *cs,
  const char *zBranch,
  ProllyHash *pCommitHash
){
  const TrackingBranch *aTk = 0;
  int nTk = 0;
  int i;
  int iMatch = -1;

  if( !cs ) return SQLITE_NOTFOUND;
  refsTableGetTracking(&cs->refs, &nTk, &aTk);
  for(i=0; i<nTk; i++){
    if( trackingRefNameEquals(aTk[i].zRemote, aTk[i].zBranch, zBranch) ){
      return SQLITE_NOTFOUND;
    }
  }
  for(i=0; i<nTk; i++){
    if( aTk[i].zBranch && strcmp(aTk[i].zBranch, zBranch)==0 ){
      if( iMatch>=0 ) return SQLITE_NOTFOUND;
      iMatch = i;
    }
  }
  if( iMatch<0 ) return SQLITE_NOTFOUND;
  if( prollyHashIsEmpty(&aTk[iMatch].commitHash) ) return SQLITE_NOTFOUND;
  memcpy(pCommitHash, &aTk[iMatch].commitHash, sizeof(ProllyHash));
  return SQLITE_OK;
}

static int checkoutMutateRefs(sqlite3 *db, ChunkStore *cs, void *pArg){
  CheckoutMutationCtx *p = (CheckoutMutationCtx*)pArg;
  int bSavepoint = doltliteCommandHasUserSavepoint(db);
  int rc;

  if( p->oldBranchMissing
   && chunkStoreFindBranch(cs, p->zCurrentBranch, 0)==SQLITE_OK ){
    p->oldWorkingSetMoved = 1;
    return db->autoCommit ? SQLITE_BUSY : SQLITE_BUSY_SNAPSHOT;
  }
  if( p->pCreate ){
    p->createRc = mutateBranchRef(db, cs, p->pCreate);
    if( p->createRc!=SQLITE_OK ) return p->createRc;
  }
  rc = chunkStoreFindBranch(cs, p->zTargetBranch, &p->targetCommit);
  if( rc==SQLITE_NOTFOUND && p->allowRemoteTracking ){
    BranchMutationCtx create;
    memset(&create, 0, sizeof(create));
    rc = checkoutResolveRemoteTracking(cs, p->zTargetBranch, &create.head);
    if( rc==SQLITE_OK ){
      create.zName = p->zTargetBranch;
      p->createRc = mutateBranchRef(db, cs, &create);
      if( p->createRc!=SQLITE_OK ) return p->createRc;
      p->createdFromTracking = 1;
      rc = chunkStoreFindBranch(cs, p->zTargetBranch, &p->targetCommit);
    }
  }
  if( rc!=SQLITE_OK ) return rc;
  if( !p->savedWasDetached && !p->oldBranchMissing ){
    p->oldBranchExists =
        chunkStoreFindBranch(cs, p->zCurrentBranch, 0)==SQLITE_OK;
  }
  /* A prior checkout in this write transaction left only our own refs. */
  rc = doltliteTxnCheckoutOwnsGraphLock(db) ? SQLITE_OK
     : doltliteBranchWorkingSetUnmoved(cs, p->zCurrentBranch,
         p->oldBranchExists ? &p->oldWorkingSet : 0);
  if( rc!=SQLITE_OK ){
    if( rc!=SQLITE_BUSY ) return rc;
    p->oldWorkingSetMoved = 1;
    /* Retrying inside the transaction re-reads the same stale snapshot. */
    return db->autoCommit ? SQLITE_BUSY : SQLITE_BUSY_SNAPSHOT;
  }

  rc = doltliteSavepointsNoteCheckout(db);
  if( rc!=SQLITE_OK ) return rc;
  rc = checkoutLoadAndApply(db, cs, p->zTargetBranch,
                            &p->targetCommit, &p->targetCatHash);
  if( rc!=SQLITE_OK ) return rc;

  doltliteSetSessionDetached(db, 0);
  rc = doltliteSetSessionBranch(db, p->zTargetBranch);
  if( rc!=SQLITE_OK ) return rc;
  doltliteSetSessionHead(db, &p->targetCommit);

  rc = doltliteLoadWorkingSet(db, p->zTargetBranch);
  if( rc!=SQLITE_OK ) return rc;
  if( p->requireActiveRebase ){
    u8 isRebasing = 0;
    doltliteGetSessionRebaseState(db, &isRebasing, 0, 0, 0, 0);
    if( !isRebasing ){
      p->targetRebaseInactive = 1;
      return SQLITE_NOTFOUND;
    }
  }

  {
    ProllyHash staged;
    doltliteGetSessionStaged(db, &staged);
    if( prollyHashIsEmpty(&staged) ){
      if( prollyHashIsEmpty(&p->targetCommit) ){
        memcpy(&staged, &p->targetCatHash, sizeof(staged));
      }else{
        rc = doltliteCommitCatalogHash(db, &p->targetCommit, &staged);
        if( rc!=SQLITE_OK ) return rc;
      }
      rc = doltliteSetSessionStaged(db, &staged);
      if( rc!=SQLITE_OK ) return rc;
    }
  }

  rc = doltliteRefreshBranchScopedTables(db);
  if( rc!=SQLITE_OK ) return rc;

  if( !bSavepoint || p->bPersistUnderSavepoint ){
    rc = doltliteSaveWorkingSetWithHash(db, &p->targetCatHash);
    if( rc!=SQLITE_OK ) return rc;
  }

  if( p->haveOldState && !p->savedWasDetached && p->oldBranchExists
   && strcmp(p->zCurrentBranch, p->zTargetBranch)!=0 ){
    rc = doltliteUpdateBranchWorkingState(db, p->zCurrentBranch,
                                          &p->oldCatHash, &p->oldCommitHash);
    if( rc!=SQLITE_OK ){
      int restoreRc = checkoutRestoreSession(db, p);
      if( restoreRc!=SQLITE_OK ) rc = restoreRc;
      return rc;
    }
  }

  if( !bSavepoint || p->bPersistUnderSavepoint ){
    rc = doltliteUpdateBranchWorkingState(db, p->zTargetBranch,
                                          &p->targetCatHash, &p->targetCommit);
    if( rc!=SQLITE_OK ){
      int restoreRc = checkoutRestoreSession(db, p);
      if( restoreRc!=SQLITE_OK ) rc = restoreRc;
    }
  }
  return rc;
}

static int checkoutApplyRefs(sqlite3 *db, CheckoutMutationCtx *p){
  int rc = doltliteMutateRefs(db, checkoutMutateRefs, p);
  if( rc==SQLITE_OK
   && (!doltliteCommandHasUserSavepoint(db) || p->bPersistUnderSavepoint) ){
    doltliteAdoptRollbackBaseline(db, &p->targetCatHash);
  }
  return rc;
}

/* True when some remote tracks a branch of this name. */
static int checkoutTrackingNameExists(ChunkStore *cs, const char *zBranch){
  const TrackingBranch *aTk = 0;
  int nTk = 0;
  int i;
  if( !cs || !zBranch ) return 0;
  refsTableGetTracking(&cs->refs, &nTk, &aTk);
  for(i=0; i<nTk; i++){
    if( aTk[i].zBranch && strcmp(aTk[i].zBranch, zBranch)==0 ) return 1;
  }
  return 0;
}

void doltConnectBranchFunc(
  sqlite3_context *ctx,
  int argc,
  sqlite3_value **argv
){
  sqlite3 *db = sqlite3_context_db_handle(ctx);
  ChunkStore *cs = doltliteGetChunkStore(db);
  CheckoutMutationCtx m;
  const char *zBranch;
  char *zCurrentBranch = 0;
  ProllyHash targetCommit;
  ProllyHash targetCatHash;
  int rc;

  (void)argc;
  memset(&m, 0, sizeof(m));
  if( doltliteCmdRejectInWriteStatement(ctx, "connect_branch") ) return;
  if( doltliteCmdRejectDetached(ctx) ) return;
  if( doltliteCmdRejectReadOnly(ctx) ) return;
  if( !cs ){
    sqlite3_result_error(ctx, doltliteVcUnavailableMessage(db), -1);
    return;
  }
  rc = doltliteValueText(argv[0], &zBranch);
  if( rc!=SQLITE_OK ){ sqlite3_result_error_code(ctx, rc); return; }
  if( branchNameEmpty(zBranch) ){
    sqlite3_result_error(ctx, "branch name required", -1);
    return;
  }

  rc = chunkStoreFindBranch(cs, zBranch, &targetCommit);
  if( rc!=SQLITE_OK || prollyHashIsEmpty(&targetCommit) ){
    sqlite3_result_error(ctx, "branch not found", -1);
    return;
  }

  if( doltliteStoreSiblingBranch(db, zBranch, 1) ){
    char *zErr = sqlite3_mprintf(
        "branch '%s' is attached in this connection", zBranch);
    sqlite3_result_error(ctx, zErr ? zErr : "branch is attached", -1);
    sqlite3_free(zErr);
    return;
  }

  zCurrentBranch = sqlite3_mprintf("%s", doltliteGetSessionBranch(db));
  if( !zCurrentBranch ){
    sqlite3_result_error_code(ctx, SQLITE_NOMEM);
    return;
  }
  m.zCurrentBranch = zCurrentBranch;
  m.haveOldState = 1;
  checkoutSaveSession(db, &m);
  rc = checkoutCaptureOldCatalog(db, cs, &m.oldCatHash, &m.oldWorkingSet,
                                 &m.oldBranchMissing);
  if( rc!=SQLITE_OK ){
    checkoutFreeSavedSession(&m);
    sqlite3_free(zCurrentBranch);
    sqlite3_result_error_code(ctx, rc);
    return;
  }

  rc = checkoutLoadAndApply(db, cs, zBranch, &targetCommit, &targetCatHash);
  if( rc!=SQLITE_OK ){
    checkoutFreeSavedSession(&m);
    sqlite3_free(zCurrentBranch);
    sqlite3_result_error_code(ctx, rc);
    return;
  }

  rc = doltliteSetSessionBranch(db, zBranch);
  if( rc==SQLITE_OK ){
    doltliteSetSessionHead(db, &targetCommit);
    rc = doltliteLoadWorkingSet(db, zBranch);
  }
  if( rc!=SQLITE_OK ){
    int restoreRc = checkoutRestoreSession(db, &m);
    if( restoreRc!=SQLITE_OK ) rc = restoreRc;
    checkoutFreeSavedSession(&m);
    sqlite3_free(zCurrentBranch);
    sqlite3_result_error_code(ctx, rc);
    return;
  }
  rc = doltliteRefreshBranchScopedTables(db);
  if( rc!=SQLITE_OK ){
    int restoreRc = checkoutRestoreSession(db, &m);
    if( restoreRc!=SQLITE_OK ) rc = restoreRc;
    checkoutFreeSavedSession(&m);
    sqlite3_free(zCurrentBranch);
    sqlite3_result_error_code(ctx, rc);
    return;
  }
  checkoutFreeSavedSession(&m);
  sqlite3_free(zCurrentBranch);
  sqlite3_result_int(ctx, 0);
}

static int checkoutBranchForRebase(
  sqlite3 *db,
  const char *zBranch,
  const ProllyHash *pKnownOldCatHash,
  int requireActiveRebase
){
  ChunkStore *cs = doltliteGetChunkStore(db);
  CheckoutMutationCtx m;
  char *zCurrentBranch = 0;
  int rc;

  assert( db!=0 && zBranch!=0 && zBranch[0]!=0 );
  if( !cs || !zBranch || branchNameEmpty(zBranch) ) return SQLITE_ERROR;
  memset(&m, 0, sizeof(m));

  doltliteGetSessionHead(db, &m.oldCommitHash);
  zCurrentBranch = sqlite3_mprintf("%s", doltliteGetSessionBranch(db));
  if( !zCurrentBranch ) return SQLITE_NOMEM;

  if( pKnownOldCatHash ){
    memcpy(&m.oldCatHash, pKnownOldCatHash, sizeof(ProllyHash));
    doltliteGetSessionWorkingSetBasis(db, &m.oldWorkingSet);
  }else{
    rc = checkoutCaptureOldCatalog(db, cs, &m.oldCatHash, &m.oldWorkingSet,
                                   &m.oldBranchMissing);
    if( rc!=SQLITE_OK ){
      sqlite3_free(zCurrentBranch);
      return rc;
    }
  }

  m.haveOldState = 1;
  m.zTargetBranch = zBranch;
  m.zCurrentBranch = zCurrentBranch;
  m.bPersistUnderSavepoint = 1;
  m.requireActiveRebase = requireActiveRebase;
  checkoutSaveSession(db, &m);

  rc = checkoutApplyRefs(db, &m);
  if( rc!=SQLITE_OK ) rc = checkoutRestoreOnFailure(db, &m, rc);
  checkoutFreeSavedSession(&m);
  sqlite3_free(zCurrentBranch);
  return rc;
}

int doltliteCheckoutBranchForRebase(sqlite3 *db, const char *zBranch){
  return checkoutBranchForRebase(db, zBranch, 0, 0);
}

int doltliteCheckoutPersistedRebase(sqlite3 *db, const char *zBranch){
  return checkoutBranchForRebase(db, zBranch, 0, 1);
}

int doltliteCheckoutBranchForRebaseWithOldCatalog(
  sqlite3 *db,
  const char *zBranch,
  const ProllyHash *pOldCatHash
){
  if( !pOldCatHash ) return SQLITE_MISUSE;
  return checkoutBranchForRebase(db, zBranch, pOldCatHash, 0);
}

/* Restored table indexes follow it: drop working-only named indexes,
** (re)create the source's, replace differing defs. Entry roots after flush. */
static int checkoutReconcileTableIndexes(
  sqlite3 *db,
  SchemaEntry *aSourceSchema,
  int nSourceSchema,
  const char *zTable
){
  sqlite3_stmt *pStmt = 0;
  char **azDrop = 0;
  int nDrop = 0;
  int i, j, rc;

  rc = sqlite3_prepare_v2(db,
      "SELECT name, sql FROM main.sqlite_master"
      " WHERE type='index' AND tbl_name=?1 COLLATE NOCASE AND sql IS NOT NULL",
      -1, &pStmt, 0);
  if( rc!=SQLITE_OK ) return rc;
  sqlite3_bind_text(pStmt, 1, zTable, -1, SQLITE_STATIC);
  while( sqlite3_step(pStmt)==SQLITE_ROW ){
    const char *zName = (const char*)sqlite3_column_text(pStmt, 0);
    const char *zSql = (const char*)sqlite3_column_text(pStmt, 1);
    int keep = 0;
    if( !zName ) continue;
    for(j=0; j<nSourceSchema; j++){
      if( aSourceSchema[j].zType && strcmp(aSourceSchema[j].zType, "index")==0
       && aSourceSchema[j].zTblName
       && sqlite3_stricmp(aSourceSchema[j].zTblName, zTable)==0
       && aSourceSchema[j].zName
       && sqlite3_stricmp(aSourceSchema[j].zName, zName)==0
       && aSourceSchema[j].zSql ){
        char *zLiveCanon = doltliteCanonicalizeSchemaSql(zSql ? zSql : "", zName);
        char *zSrcCanon = doltliteCanonicalizeSchemaSql(aSourceSchema[j].zSql, zName);
        keep = zLiveCanon && zSrcCanon && strcmp(zLiveCanon, zSrcCanon)==0;
        sqlite3_free(zLiveCanon);
        sqlite3_free(zSrcCanon);
        break;
      }
    }
    if( !keep ){
      char **azNew = sqlite3_realloc((void*)azDrop, (nDrop+1)*(int)sizeof(char*));
      char *zOwn = azNew ? sqlite3_mprintf("%s", zName) : 0;
      if( azNew ) azDrop = azNew;
      if( !azNew || !zOwn ){
        sqlite3_finalize(pStmt);
        doltliteFreeNameList(azDrop, nDrop);
        return SQLITE_NOMEM;
      }
      azDrop[nDrop++] = zOwn;
    }
  }
  rc = sqlite3_finalize(pStmt);
  if( rc!=SQLITE_OK ){
    doltliteFreeNameList(azDrop, nDrop);
    return rc;
  }

  for(i=0; i<nDrop && rc==SQLITE_OK; i++){
    char *zSql = sqlite3_mprintf("DROP INDEX main.\"%w\"", azDrop[i]);
    if( !zSql ){ rc = SQLITE_NOMEM; break; }
    rc = sqlite3_exec(db, zSql, 0, 0, 0);
    sqlite3_free(zSql);
  }
  doltliteFreeNameList(azDrop, nDrop);
  if( rc!=SQLITE_OK ) return rc;

  for(j=0; j<nSourceSchema; j++){
    int exists;
    if( !aSourceSchema[j].zType || strcmp(aSourceSchema[j].zType, "index")!=0 ) continue;
    if( !aSourceSchema[j].zTblName
     || sqlite3_stricmp(aSourceSchema[j].zTblName, zTable)!=0 ) continue;
    if( !aSourceSchema[j].zName || !aSourceSchema[j].zSql ) continue;
    rc = doltliteCheckoutIndexOwner(db, zTable, aSourceSchema[j].zName,
                                    &exists);
    if( rc!=SQLITE_OK ) return rc;
    if( !exists ){
      char *zCreate = doltliteCheckoutQualifyCreateMain(
          aSourceSchema[j].zSql, TK_INDEX);
      if( !zCreate ) return SQLITE_NOMEM;
      rc = doltliteExecStoredSql(db, zCreate);
      sqlite3_free(zCreate);
      if( rc!=SQLITE_OK ) return rc;
    }
  }
  return SQLITE_OK;
}

/* Shadow-table named indexes need the same DDL reconcile: adoption only
** swaps storage roots. */
static int checkoutReconcileVtabShadowIndexes(
  sqlite3 *db,
  SchemaEntry *aSourceSchema,
  int nSourceSchema,
  const char *zVtab
){
  Table *pTab = sqlite3FindTable(db, zVtab, "main");
  char **azShadow = 0;
  int nShadow = 0;
  int i, rc = SQLITE_OK;

  if( !pTab || !IsVirtual(pTab) ) return SQLITE_OK;

  /* Collect shadow names first: DROP/CREATE INDEX schema reset frees pTab
  ** out from under sqlite3IsShadowTableOf. */
  for(i=0; i<nSourceSchema; i++){
    char **azNew;
    char *zDup;
    if( !aSourceSchema[i].zName || !aSourceSchema[i].zType
     || strcmp(aSourceSchema[i].zType, "table")!=0
     || sqlite3_stricmp(aSourceSchema[i].zName, zVtab)==0
     || !sqlite3IsShadowTableOf(db, pTab, aSourceSchema[i].zName) ){
      continue;
    }
    azNew = sqlite3_realloc(azShadow, (nShadow+1)*(int)sizeof(char*));
    zDup = azNew ? sqlite3_mprintf("%s", aSourceSchema[i].zName) : 0;
    if( azNew ) azShadow = azNew;
    if( !azNew || !zDup ){
      doltliteFreeNameList(azShadow, nShadow);
      return SQLITE_NOMEM;
    }
    azShadow[nShadow++] = zDup;
  }

  for(i=0; i<nShadow && rc==SQLITE_OK; i++){
    rc = checkoutReconcileTableIndexes(db, aSourceSchema, nSourceSchema,
                                       azShadow[i]);
  }
  doltliteFreeNameList(azShadow, nShadow);
  return rc;
}

/* Point flushed working index entries at source trees via each side's schema. */
static void checkoutAdoptSourceIndexRoots(
  struct TableEntry *aWorking, int nWorking,
  SchemaEntry *aWorkSchema, int nWorkSchema,
  struct TableEntry *aSource, int nSource,
  SchemaEntry *aSourceSchema, int nSourceSchema,
  const char *zTable
){
  int j, k;
  for(j=0; j<nSourceSchema; j++){
    struct TableEntry *pSrcEntry, *pWorkEntry;
    if( !aSourceSchema[j].zType || strcmp(aSourceSchema[j].zType, "index")!=0 ) continue;
    if( !aSourceSchema[j].zTblName
     || sqlite3_stricmp(aSourceSchema[j].zTblName, zTable)!=0 ) continue;
    if( !aSourceSchema[j].zName ) continue;
    pSrcEntry = doltliteFindTableByNumber(aSource, nSource,
                                          aSourceSchema[j].iRootpage);
    if( !pSrcEntry ) continue;
    for(k=0; k<nWorkSchema; k++){
      if( aWorkSchema[k].zType && strcmp(aWorkSchema[k].zType, "index")==0
       && aWorkSchema[k].zName
       && sqlite3_stricmp(aWorkSchema[k].zName, aSourceSchema[j].zName)==0 ){
        break;
      }
    }
    if( k>=nWorkSchema ) continue;
    pWorkEntry = doltliteFindTableByNumber(aWorking, nWorking,
                                           aWorkSchema[k].iRootpage);
    if( !pWorkEntry || pWorkEntry->iTable<=1 ) continue;
    pWorkEntry->root = pSrcEntry->root;
    pWorkEntry->schemaHash = pSrcEntry->schemaHash;
    pWorkEntry->flags = pSrcEntry->flags;
  }
}

static Pgno checkoutNextTableNumber(const struct TableEntry *a, int n){
  Pgno iNext = 2;
  int i;
  for(i=0; i<n; i++){
    if( a[i].iTable>=iNext ) iNext = a[i].iTable + 1;
  }
  return iNext;
}

static int checkoutInstallSourceEntry(
  struct TableEntry **paWorking, int *pnWorking,
  const struct TableEntry *pSource,
  const char *zName,
  int workIdx
){
  char *zDup;
  if( !pSource || !zName ) return SQLITE_MISUSE;
  zDup = sqlite3_mprintf("%s", zName);
  if( !zDup ) return SQLITE_NOMEM;
  if( workIdx<0 ){
    struct TableEntry *aNew = sqlite3_realloc(*paWorking,
        (*pnWorking+1)*(int)sizeof(struct TableEntry));
    if( !aNew ){
      sqlite3_free(zDup);
      return SQLITE_NOMEM;
    }
    *paWorking = aNew;
    workIdx = *pnWorking;
    (*pnWorking)++;
    (*paWorking)[workIdx] = *pSource;
    (*paWorking)[workIdx].zName = zDup;
    (*paWorking)[workIdx].iTable = checkoutNextTableNumber(*paWorking, workIdx);
  }else{
    Pgno iKeep = (*paWorking)[workIdx].iTable;
    sqlite3_free((*paWorking)[workIdx].zName);
    (*paWorking)[workIdx] = *pSource;
    (*paWorking)[workIdx].iTable = iKeep;
    (*paWorking)[workIdx].zName = zDup;
  }
  return SQLITE_OK;
}

/* Table-level checkout of a vtab swaps shadow catalog entries. Shadow
** numbers stay in the working domain; only content roots come from source. */
static int checkoutAdoptVtabShadows(
  sqlite3 *db,
  struct TableEntry **paWorking, int *pnWorking,
  struct TableEntry *aSource, int nSource,
  SchemaEntry *aWorkSchema, int nWorkSchema,
  SchemaEntry *aSourceSchema, int nSourceSchema,
  const char *zVtab
){
  Table *pTab = sqlite3FindTable(db, zVtab, "main");
  SchemaEntry *aList[2];
  int aN[2];
  int pass, i, j;

  if( !pTab || !IsVirtual(pTab) ) return SQLITE_OK;
  aList[0] = aSourceSchema; aN[0] = nSourceSchema;
  aList[1] = aWorkSchema;   aN[1] = nWorkSchema;

  for(pass=0; pass<2; pass++){
    for(i=0; i<aN[pass]; i++){
      const char *zName = aList[pass][i].zName;
      int srcIdx = -1, workIdx = -1;
      if( !zName || !aList[pass][i].zType
       || strcmp(aList[pass][i].zType, "table")!=0
       || sqlite3_stricmp(zName, zVtab)==0
       || !sqlite3IsShadowTableOf(db, pTab, zName) ){
        continue;
      }
      if( pass==1 && findSchemaEntry(aSourceSchema, nSourceSchema, zName) ){
        continue;  /* already handled from the source list */
      }
      for(j=0; j<nSource; j++){
        if( aSource[j].zName && sqlite3_stricmp(aSource[j].zName, zName)==0 ){
          srcIdx = j; break;
        }
      }
      for(j=0; j<*pnWorking; j++){
        if( (*paWorking)[j].zName
         && sqlite3_stricmp((*paWorking)[j].zName, zName)==0 ){
          workIdx = j; break;
        }
      }
      if( srcIdx<0 && workIdx<0 ) continue;

      if( srcIdx<0 ){
        sqlite3_free((*paWorking)[workIdx].zName);
        if( workIdx+1<*pnWorking ){
          memmove(&(*paWorking)[workIdx], &(*paWorking)[workIdx+1],
                  (*pnWorking-workIdx-1)*(int)sizeof(struct TableEntry));
        }
        (*pnWorking)--;
      }else{
        int rcInstall = checkoutInstallSourceEntry(paWorking, pnWorking,
                                                  &aSource[srcIdx], zName,
                                                  workIdx);
        if( rcInstall!=SQLITE_OK ) return rcInstall;
      }
      checkoutAdoptSourceIndexRoots(*paWorking, *pnWorking,
                                    aWorkSchema, nWorkSchema,
                                    aSource, nSource,
                                    aSourceSchema, nSourceSchema, zName);
    }
  }
  return SQLITE_OK;
}

static int vtabCollectNamed(
  sqlite3 *db,
  sqlite3_value **argv,
  int iFirst,
  int nNames,
  VTable ***pap,
  int *pn
){
  int i;
  VTable **ap = 0;
  *pap = 0;
  *pn = 0;
#ifndef SQLITE_OMIT_VIRTUALTABLE
  if( nNames<=0 || db->nVTrans<=0 ) return SQLITE_OK;
  ap = sqlite3_malloc64((sqlite3_int64)nNames * (sqlite3_int64)sizeof(VTable *));
  if( !ap ) return SQLITE_NOMEM;
  for(i=0; i<nNames; i++){
    const char *zName = (const char *)sqlite3_value_text(argv[iFirst + i]);
    Table *pTab;
    VTable *pVTab;
    if( !zName ) continue;
    pTab = sqlite3FindTable(db, zName, "main");
    if( !pTab || !IsVirtual(pTab) ) continue;
    pVTab = sqlite3GetVTable(db, pTab);
    if( pVTab ) ap[(*pn)++] = pVTab;
  }
  *pap = ap;
#else
  (void)db; (void)argv; (void)iFirst; (void)nNames; (void)i; (void)ap;
#endif
  return SQLITE_OK;
}

static void vtabRollbackInstance(sqlite3 *db, VTable *pVTab){
#ifndef SQLITE_OMIT_VIRTUALTABLE
  int i;
  sqlite3_vtab *p;
  if( !pVTab || !db->aVTrans ) return;
  for(i=0; i<db->nVTrans; i++){
    if( db->aVTrans[i]==pVTab ) break;
  }
  if( i>=db->nVTrans ) return;
  p = pVTab->pVtab;
  if( p && p->pModule->xRollback ) (void)p->pModule->xRollback(p);
  pVTab->iSavepoint = 0;
  db->nVTrans--;
  if( i<db->nVTrans ){
    memmove(&db->aVTrans[i], &db->aVTrans[i+1],
            (size_t)(db->nVTrans - i) * sizeof(db->aVTrans[0]));
  }
  sqlite3VtabUnlock(pVTab);
#else
  (void)db; (void)pVTab;
#endif
}

static void vtabRollbackNamed(sqlite3 *db, VTable **ap, int n){
  int i;
  for(i=0; i<n; i++) vtabRollbackInstance(db, ap[i]);
}

static int checkoutSetMissing(char **pzMissing, const char *zName){
  if( !pzMissing ) return SQLITE_NOTFOUND;
  sqlite3_free(*pzMissing);
  *pzMissing = sqlite3_mprintf("%s", zName);
  return *pzMissing ? SQLITE_NOTFOUND : SQLITE_NOMEM;
}

static int checkoutTablesInTxn(
  sqlite3 *db,
  sqlite3_context *context,
  const char *zSourceRef,
  sqlite3_value **argv,
  int iFirstName,
  int nNames,
  char **pzMissing,
  int bSourceHead,
  int bDropIfAbsent
){
  ChunkStore *cs = doltliteGetChunkStore(db);
  ProllyHash workingHash, headCatHash, stagedHash;
  ProllyHash sourceCatHash;
  ProllyHash newWorkingHash;
  CheckoutSchemaInfo *aSchema = 0;
  struct TableEntry *aWorking = 0, *aSource = 0;
  struct TableEntry *aHeadSource = 0;
  SchemaEntry *aSourceSchema = 0, *aWorkSchema = 0;
  SchemaEntry *aHeadSchema = 0;
  int nWorking = 0, nSource = 0;
  int nSourceSchema = 0, nWorkSchema = 0;
  int nHeadSource = 0, nHeadSchema = 0;
  int sourceIsStaged = 0, headLoaded = 0;
  int fkeys = 0;
  int restoreDatabase = 0, restoreSchemas = 0;
  DoltliteTxnState savedState;
  int hasSavedState = 0;
  int i, j;
  int rc;

  if( pzMissing ) *pzMissing = 0;
  if( !cs ) return SQLITE_ERROR;
  if( nNames<=0 ) return SQLITE_NOTFOUND;
  if( nNames==1 ){
    const char *zOnly = (const char*)sqlite3_value_text(argv[iFirstName]);
    if( zOnly && strcmp(zOnly, ".")==0 ){
      return doltliteCheckoutDot(db, context, zSourceRef, pzMissing);
    }
  }
  rc = doltliteEnsureWriteTxnAndSavepoints(db);
  /* The dispatcher's refresh consumed the store-changed signal. */
  if( rc==SQLITE_BUSY_SNAPSHOT ) doltliteInvalidateSessionWorkingState(db);
  if( rc!=SQLITE_OK ) return rc;

  if( zSourceRef ){
    ProllyHash sourceCommit;
    rc = doltliteResolveRef(db, zSourceRef, &sourceCommit);
    if( rc!=SQLITE_OK ) return SQLITE_NOTFOUND;
    rc = doltliteCommitCatalogHash(db, &sourceCommit, &sourceCatHash);
    if( rc!=SQLITE_OK ) return rc;
  }else if( bSourceHead ){
    rc = doltliteGetHeadCatalogHash(db, &headCatHash);
    if( rc!=SQLITE_OK ) return rc;
    if( prollyHashIsEmpty(&headCatHash) ) return SQLITE_NOTFOUND;
    memcpy(&sourceCatHash, &headCatHash, sizeof(ProllyHash));
  }else{
    doltliteGetSessionStaged(db, &stagedHash);
    if( !prollyHashIsEmpty(&stagedHash) ){
      sourceIsStaged = 1;
      memcpy(&sourceCatHash, &stagedHash, sizeof(ProllyHash));
    }else{
      rc = doltliteGetHeadCatalogHash(db, &headCatHash);
      if( rc!=SQLITE_OK ) return rc;
      memcpy(&sourceCatHash, &headCatHash, sizeof(ProllyHash));
    }
    if( prollyHashIsEmpty(&sourceCatHash) ){
      for(i=0; i<nNames; i++){
        const char *zName = (const char*)sqlite3_value_text(argv[iFirstName+i]);
        if( !zName || sqlite3_stricmp(zName, "dolt_database")!=0 ){
          return SQLITE_NOTFOUND;
        }
      }
    }
  }

  rc = doltliteLoadCatalog(db, &sourceCatHash, &aSource, &nSource, 0);
  if( rc!=SQLITE_OK ) goto checkout_tables_done;

  if( zSourceRef ){
    for(i=0; i<nNames; i++){
      const char *zName = (const char*)sqlite3_value_text(argv[iFirstName + i]);
      int srcIdx = -1;
      if( !zName ) continue;
      if( sqlite3_stricmp(zName, CHECKOUT_SCHEMAS_NAME)==0
       || sqlite3_stricmp(zName, "dolt_database")==0 ) continue;
      for(j=0; j<nSource; j++){
        if( aSource[j].zName && sqlite3_stricmp(aSource[j].zName, zName)==0 ){
          srcIdx = j;
          break;
        }
      }
      if( srcIdx<0 ){
        int hasVtab = 0;
        char *zSql = 0;
        rc = checkoutLoadSourceTableSql(db, aSource, nSource, zName,
                                        &hasVtab, &zSql);
        if( rc==SQLITE_OK && !doltliteCheckoutSqlIsVtab(zSql) ) hasVtab = 0;
        sqlite3_free(zSql);
        if( rc!=SQLITE_OK ) goto checkout_tables_done;
        if( !hasVtab && !bDropIfAbsent ){
          rc = checkoutSetMissing(pzMissing, zName);
          goto checkout_tables_done;
        }
      }
    }
  }

  aSchema = sqlite3_malloc64((sqlite3_uint64)nNames * sizeof(CheckoutSchemaInfo));
  if( !aSchema ){
    rc = SQLITE_NOMEM;
    goto checkout_tables_done;
  }
  memset(aSchema, 0, (size_t)nNames * sizeof(CheckoutSchemaInfo));

  for(i=0; i<nNames; i++){
    const char *zName = (const char*)sqlite3_value_text(argv[iFirstName + i]);
    if( !zName ) continue;
    if( sqlite3_stricmp(zName, "dolt_database")==0 ){
      aSchema[i].isDatabase = restoreDatabase = 1;
      continue;
    }
    if( sqlite3_stricmp(zName, CHECKOUT_SCHEMAS_NAME)==0 ){
      aSchema[i].isSchemas = restoreSchemas = 1;
      continue;
    }
    rc = doltliteLoadLiveTableSql(db, zName,
                                  &aSchema[i].hasCurrent,
                                  &aSchema[i].zCurrentSql);
    if( rc==SQLITE_OK ){
      rc = checkoutLoadSourceTableSql(db, aSource, nSource, zName,
                                      &aSchema[i].hasSource,
                                      &aSchema[i].zSourceSql);
    }
    if( rc==SQLITE_OK && sourceIsStaged && !bDropIfAbsent
     && !aSchema[i].hasSource ){
      if( !headLoaded ){
        rc = doltliteGetHeadCatalogHash(db, &headCatHash);
        if( rc==SQLITE_OK ){
          rc = doltliteLoadCatalog(db, &headCatHash,
                                   &aHeadSource, &nHeadSource, 0);
        }
        if( rc==SQLITE_OK ){
          rc = loadSchemaFromCatalog(db, cs, doltliteGetCache(db),
                                      &headCatHash, &aHeadSchema, &nHeadSchema);
        }
        headLoaded = 1;
      }
      if( rc==SQLITE_OK ){
        rc = checkoutLoadSourceTableSql(db, aHeadSource, nHeadSource, zName,
                                        &aSchema[i].hasSource,
                                        &aSchema[i].zSourceSql);
        aSchema[i].fromHead = aSchema[i].hasSource;
      }
    }
    if( rc==SQLITE_OK && !bDropIfAbsent
     && !aSchema[i].hasCurrent && !aSchema[i].hasSource ){
      rc = checkoutSetMissing(pzMissing, zName);
    }
    if( rc!=SQLITE_OK ) goto checkout_tables_done;
  }

  rc = loadSchemaFromCatalog(db, cs, doltliteGetCache(db), &sourceCatHash,
                             &aSourceSchema, &nSourceSchema);
  if( rc!=SQLITE_OK ) goto checkout_tables_done;

  rc = doltliteSaveTxnState(db, &savedState);
  if( rc!=SQLITE_OK ) goto checkout_tables_done;
  hasSavedState = 1;

  rc = doltliteSuspendForeignKeys(db, &fkeys);
  if( rc==SQLITE_OK && restoreSchemas ){
    rc = doltliteCheckoutDropSchemas(db, context);
  }
  /* Virtual tables go first: they create and drop their own shadow tables,
  ** which the rebuild of a named shadow then leaves alone. */
  for(j=0; rc==SQLITE_OK && j<2*nNames; j++){
    const char *zName;
    SchemaEntry *aRestoreSchema;
    int nRestoreSchema;
    int bSchemaChanged;
    i = j % nNames;
    aRestoreSchema = aSchema[i].fromHead ? aHeadSchema : aSourceSchema;
    nRestoreSchema = aSchema[i].fromHead ? nHeadSchema : nSourceSchema;
    zName = (const char*)sqlite3_value_text(argv[iFirstName + i]);
    if( !zName || aSchema[i].isDatabase || aSchema[i].isSchemas ) continue;
    if( (j<nNames)!=(doltliteCheckoutSqlIsVtab(aSchema[i].zSourceSql)
                  || doltliteCheckoutSqlIsVtab(aSchema[i].zCurrentSql)) ) continue;
    bSchemaChanged =
      (aSchema[i].hasCurrent != aSchema[i].hasSource)
      || (aSchema[i].hasCurrent && aSchema[i].hasSource
          && strcmp(aSchema[i].zCurrentSql ? aSchema[i].zCurrentSql : "",
                    aSchema[i].zSourceSql ? aSchema[i].zSourceSql : "")!=0);
    if( bSchemaChanged ){
      rc = doltliteCheckoutRebuildTable(db, zName, aSchema[i].hasCurrent,
               aSchema[i].hasSource ? aSchema[i].zSourceSql : 0);
      if( rc!=SQLITE_OK ) break;
      aSchema[i].rebuilt = 1;
    }
    if( aSchema[i].hasSource ){
      rc = checkoutReconcileTableIndexes(db, aRestoreSchema, nRestoreSchema, zName);
      if( rc==SQLITE_OK ){
        rc = checkoutReconcileVtabShadowIndexes(db, aRestoreSchema,
                                                nRestoreSchema, zName);
      }
      if( rc!=SQLITE_OK ){
        if( rc==SQLITE_ERROR ){
          sqlite3_result_error(context, sqlite3_errmsg(db), -1);
        }
        break;
      }
    }
  }
  if( rc==SQLITE_OK && restoreSchemas ){
    rc = doltliteCheckoutRestoreSchemas(db, context, aSourceSchema,
                                        nSourceSchema);
  }
  rc = doltliteResumeForeignKeys(db, fkeys, rc);
  if( rc!=SQLITE_OK ) goto checkout_tables_done;

  rc = doltliteFlushCatalogToHash(db, &workingHash);
  if( rc!=SQLITE_OK ) goto checkout_tables_done;
  rc = doltliteLoadCatalog(db, &workingHash, &aWorking, &nWorking, 0);
  if( rc!=SQLITE_OK ) goto checkout_tables_done;

  for(i=0; i<nNames; i++){
    const char *zName = (const char*)sqlite3_value_text(argv[iFirstName + i]);
    struct TableEntry *aRestore = aSchema[i].fromHead ? aHeadSource : aSource;
    int nRestore = aSchema[i].fromHead ? nHeadSource : nSource;
    int srcIdx = -1, workIdx = -1;
    if( !zName ) continue;
    if( aSchema[i].isSchemas || aSchema[i].isDatabase ) continue;

    for(j=0; j<nRestore; j++){
      if( aRestore[j].zName && sqlite3_stricmp(aRestore[j].zName, zName)==0 ){
        srcIdx = j; break;
      }
    }
    for(j=0; j<nWorking; j++){
      if( aWorking[j].zName && sqlite3_stricmp(aWorking[j].zName, zName)==0 ){
        workIdx = j; break;
      }
    }

    if( srcIdx<0 && workIdx<0 ){
      if( (aSchema[i].rebuilt || bDropIfAbsent) && !aSchema[i].hasSource ){
        continue;
      }
      if( doltliteCheckoutSqlIsVtab(aSchema[i].zSourceSql)
       || doltliteCheckoutSqlIsVtab(aSchema[i].zCurrentSql) ) continue;
      rc = checkoutSetMissing(pzMissing, zName);
      goto checkout_tables_done;
    }

    if( srcIdx<0 ){
      sqlite3_free(aWorking[workIdx].zName);
      if( workIdx+1<nWorking ){
        memmove(&aWorking[workIdx], &aWorking[workIdx+1],
                (nWorking-workIdx-1)*(int)sizeof(struct TableEntry));
      }
      nWorking--;
    }else{
      rc = checkoutInstallSourceEntry(&aWorking, &nWorking,
                                      &aRestore[srcIdx],
                                      aRestore[srcIdx].zName, workIdx);
      if( rc!=SQLITE_OK ) goto checkout_tables_done;
    }
  }

  rc = loadSchemaFromCatalog(db, cs, doltliteGetCache(db), &workingHash,
                             &aWorkSchema, &nWorkSchema);
  if( rc!=SQLITE_OK ) goto checkout_tables_done;
  for(i=0; i<nNames; i++){
    const char *zName = (const char*)sqlite3_value_text(argv[iFirstName + i]);
    struct TableEntry *aRestore = aSchema[i].fromHead ? aHeadSource : aSource;
    int nRestore = aSchema[i].fromHead ? nHeadSource : nSource;
    SchemaEntry *aRestoreSchema = aSchema[i].fromHead ? aHeadSchema : aSourceSchema;
    int nRestoreSchema = aSchema[i].fromHead ? nHeadSchema : nSourceSchema;
    if( !zName ) continue;
    checkoutAdoptSourceIndexRoots(aWorking, nWorking,
                                  aWorkSchema, nWorkSchema,
                                  aRestore, nRestore,
                                  aRestoreSchema, nRestoreSchema, zName);
    rc = checkoutAdoptVtabShadows(db, &aWorking, &nWorking,
                                  aRestore, nRestore,
                                  aWorkSchema, nWorkSchema,
                                  aRestoreSchema, nRestoreSchema,
                                  zName);
    if( rc!=SQLITE_OK ) goto checkout_tables_done;
  }

  {
    u8 *buf = 0;
    int nBuf = 0;
    rc = restoreDatabase
       ? doltliteSerializeCatalogEntriesFromCatalog(db, aWorking, nWorking,
           &sourceCatHash, &buf, &nBuf)
       : doltliteSerializeCatalogEntries(db, aWorking, nWorking, &buf, &nBuf);
    if( rc==SQLITE_OK ){
      rc = chunkStorePut(cs, buf, nBuf, &newWorkingHash);
    }
    sqlite3_free(buf);
    if( rc==SQLITE_OK ){
      VTable **apRb = 0;
      int nRb = 0;
      rc = vtabCollectNamed(db, argv, iFirstName, nNames, &apRb, &nRb);
      if( rc==SQLITE_OK ){
        rc = doltliteSwitchCatalog(db, &newWorkingHash);
        if( rc==SQLITE_OK && zSourceRef ){
          rc = doltliteStageNamedTables(db, context, cs, &newWorkingHash,
                                        nNames, argv+iFirstName, 0, bDropIfAbsent);
        }
        if( rc==SQLITE_OK ) rc = doltlitePersistWorkingSet(db);
        if( rc==SQLITE_OK ){
          /* Adopted shadows replace this table's storage. Pending terms
          ** from before the swap must not be written into them. */
          vtabRollbackNamed(db, apRb, nRb);
        }
      }
      sqlite3_free(apRb);
    }
  }

checkout_tables_done:
  if( hasSavedState ){
    if( rc!=SQLITE_OK ){
      rc = doltliteRestoreTxnStateOnFailure(db, &savedState, rc);
    }else{
      doltliteTxnStateClear(&savedState);
    }
  }
  freeSchemaEntries(aHeadSchema, nHeadSchema);
  doltliteFreeCatalog(aHeadSource, nHeadSource);
  freeSchemaEntries(aSourceSchema, nSourceSchema);
  freeSchemaEntries(aWorkSchema, nWorkSchema);
  checkoutSchemaInfoClear(aSchema, nNames);
  doltliteFreeCatalog(aWorking, nWorking);
  doltliteFreeCatalog(aSource, nSource);
  return rc;
}

int doltliteCheckoutTables(
  sqlite3 *db,
  sqlite3_context *context,
  const char *zSourceRef,
  sqlite3_value **argv,
  int iFirstName,
  int nNames,
  char **pzMissing,
  int bSourceHead,
  int bDropIfAbsent
){
  return checkoutTablesInTxn(db, context, zSourceRef, argv, iFirstName, nNames,
                             pzMissing, bSourceHead, bDropIfAbsent);
}

static void checkoutTablesResult(
  sqlite3_context *ctx,
  sqlite3 *db,
  int rc,
  const char *zMissing,
  const char *zName
){
  if( rc==SQLITE_NOTFOUND ){
    char *zErr = sqlite3_mprintf("no such branch or table: %s",
                                 zMissing ? zMissing : zName);
    doltliteVcResultError(ctx, db, zErr ? zErr : "no such branch or table");
    sqlite3_free(zErr);
    return;
  }
  if( rc!=SQLITE_OK ){
    (void)doltliteVcSealSavepointError(db);
    sqlite3_result_error_code(ctx, rc);
    return;
  }
  if( !db->autoCommit || db->pSavepoint ){
    rc = doltliteVcSealBranchStyleTxn(db);
    if( rc!=SQLITE_OK ){
      doltliteVcResultSealError(ctx, db, rc);
      return;
    }
  }
  sqlite3_result_int(ctx, 0);
}

static void checkoutDetachedHeadError(sqlite3_context *ctx, sqlite3 *db){
  doltliteVcResultError(ctx, db,
      "dolt does not support a detached head state. To create a branch at "
      "this commit instead, run SELECT dolt_checkout(<start_point>, '-b', "
      "<new_branch_name>)");
}

static void doltCheckoutParsedFunc(
  sqlite3_context *ctx,
  int argc,
  sqlite3_value **argv,
  const char *zNewBranch,
  int forceBranch, int iEndOptions
){
  sqlite3 *db = sqlite3_context_db_handle(ctx);
  ChunkStore *cs = doltliteGetChunkStore(db);
  CheckoutMutationCtx m;
  BranchMutationCtx branchCreate;
  const char *zBranch;
  char *zMissing = 0;
  char *zCurrentBranch = 0;
  int createBranch = zNewBranch!=0;
  int isCreateAndSwitch = 0;
  int hadExplicitTxn = !db->autoCommit;
  int rc;

  if( doltliteCmdRejectReadOnly(ctx) ) return;
  if( !cs ){ doltliteVcResultError(ctx, db, doltliteVcUnavailableMessage(db)); return; }
  rc = doltliteRefreshAutocommitWorkingState(db);
  if( rc==SQLITE_OK ) rc = doltliteSyncSessionToBranchTip(db);
  if( rc!=SQLITE_OK ){ sqlite3_result_error_code(ctx, rc); return; }
  if( argc<1 && !createBranch ){
    doltliteVcResultError(ctx, db, "branch name required");
    return;
  }
  zBranch = createBranch ? zNewBranch : (const char*)sqlite3_value_text(argv[0]);
  if( !zBranch ){ doltliteVcResultError(ctx, db, "branch name required"); return; }

  if( !createBranch && iEndOptions>=2 ){
    char *zErr = sqlite3_mprintf("only one reference expected, %d given", iEndOptions);
    doltliteVcResultError(ctx, db, zErr ? zErr : "only one reference expected");
    sqlite3_free(zErr);
    return;
  }

  memset(&m, 0, sizeof(m));
  memset(&branchCreate, 0, sizeof(branchCreate));
  if( hadExplicitTxn && doltliteNoteTxnLeaving(db) ){ sqlite3_result_error_nomem(ctx); return; }

  if( doltliteIsDetached(db) ){
    ProllyHash probe;
    if( createBranch ){
      doltliteVcResultError(ctx, db,
          "unable to create new branch in a read-only database");
      return;
    }
    if( argc!=1 || iEndOptions==0 ){
      doltliteVcResultError(ctx, db, "no current branch");
      return;
    }
    if( chunkStoreFindTag(cs, zBranch, &probe)==SQLITE_OK
     && !prollyHashIsEmpty(&probe) ){
      checkoutDetachedHeadError(ctx, db);
      return;
    }
    if( chunkStoreFindBranch(cs, zBranch, &probe)!=SQLITE_OK ){
      if( doltliteResolveRef(db, zBranch, &probe)==SQLITE_OK ){
        checkoutDetachedHeadError(ctx, db);
      }else{
        char *zErr = sqlite3_mprintf("no such branch or table: %s", zBranch);
        doltliteVcResultError(ctx, db,
            zErr ? zErr : "no such branch or table");
        sqlite3_free(zErr);
      }
      return;
    }
  }

  {
    u8 isMerging = 0; ProllyHash mergeCommit;
    doltliteGetSessionMergeState(db, &isMerging, &mergeCommit, 0);
    if( isMerging ){ doltliteVcResultError(ctx, db, "unresolved merge conflicts \xe2\x80\x94 commit or abort first"); return; }
    if( doltliteSessionHasUnresolvedConflicts(db) ){ doltliteVcResultError(ctx, db, "unresolved conflicts \xe2\x80\x94 resolve them or roll back first"); return; }
    if( !prollyHashIsEmpty(&mergeCommit) && doltliteSessionHasConstraintViolations(db) ){ doltliteVcResultError(ctx, db, "unresolved constraint violations \xe2\x80\x94 resolve them or abort first"); return; }
    if( doltliteSessionHasPendingReplayCommit(db) ){
      u8 replayKind = 0;
      doltliteGetSessionReplayState(db, &replayKind, 0, 0, 0, 0);
      doltliteVcResultError(ctx, db,
        replayKind==DOLTLITE_REPLAY_REVERT
          ? "revert in progress \xe2\x80\x94 commit, continue, or abort first"
          : "cherry-pick in progress \xe2\x80\x94 commit, continue, or abort first");
      return;
    }
  }

  if( createBranch ){
    const char *zNeedName = forceBranch ? "branch name required after -B"
                                        : "branch name required after -b";
    if( argc>1 ){ doltliteVcResultError(ctx, db, "too many arguments"); return; }
    if( branchNameEmpty(zBranch) ){ doltliteVcResultError(ctx, db, zNeedName); return; }
    if( !doltliteUserRefNameIsValid(zBranch) ){
      doltliteVcResultError(ctx, db, "invalid branch name");
      return;
    }

    if( argc>=1 ){
      const char *zStart = (const char*)sqlite3_value_text(argv[0]);
      if( !zStart ){
        doltliteVcResultError(ctx, db, "start point not found");
        return;
      }
      rc = doltliteResolveRef(db, zStart, &branchCreate.head);
      if( rc!=SQLITE_OK ){
        doltliteVcResultError(ctx, db, "start point not found");
        return;
      }
    }else{
      rc = doltliteSyncSessionToBranchTip(db);
      if( rc!=SQLITE_OK ){
        (void)doltliteVcSealSavepointError(db);
        sqlite3_result_error_code(ctx, rc);
        return;
      }
      doltliteGetSessionHead(db, &branchCreate.head);
      if( prollyHashIsEmpty(&branchCreate.head) ){
        doltliteVcResultError(ctx, db, "no commits yet — commit first");
        return;
      }
    }
    branchCreate.zName = zBranch;
    branchCreate.force = forceBranch;
    m.pCreate = &branchCreate;
    isCreateAndSwitch = 1;
  }

  if( !createBranch && argc==1 ){
    ProllyHash probe;
    if( chunkStoreFindTag(cs, zBranch, &probe)==SQLITE_OK
     && !prollyHashIsEmpty(&probe) ){
      checkoutDetachedHeadError(ctx, db);
      return;
    }
    if( iEndOptions!=0
     && chunkStoreFindBranch(cs, zBranch, &probe)!=SQLITE_OK
     && doltliteResolveRef(db, zBranch, &probe)==SQLITE_OK ){
      checkoutDetachedHeadError(ctx, db);
      return;
    }
  }

  if( !createBranch && !doltliteIsDetached(db)
   && strcmp(zBranch, doltliteGetSessionBranch(db))==0 && argc==1 ){
    sqlite3_result_int(ctx, 0);
    return;
  }

  if( (argc>1 || iEndOptions==0) && !isCreateAndSwitch ){
    ProllyHash sourceRef;
    if( iEndOptions!=0
     && doltliteResolveRef(db, zBranch, &sourceRef)==SQLITE_OK ){
      if( doltliteRefuseShadowTableArgsFromRef(ctx, db, zBranch, argv,
                                               1, argc-1) ) return;
      rc = doltliteCheckoutTables(db, ctx, zBranch, argv, 1, argc-1,
                                  &zMissing, 0, 0);
    }else{
      if( doltliteRefuseShadowTableArgs(ctx, db, argv, 0, argc) ) return;
      rc = doltliteCheckoutTables(db, ctx, 0, argv, 0, argc, &zMissing, 0, 0);
    }
    checkoutTablesResult(ctx, db, rc, zMissing, zBranch);
    sqlite3_free(zMissing);
    return;
  }

  /* A table and a tracking branch of the same name is ambiguous.
  ** `name --` chooses the branch; `-- name` already checked out the table. */
  if( !createBranch && argc==1 && iEndOptions<0 ){
    ProllyHash probe;
    if( chunkStoreFindBranch(cs, zBranch, &probe)!=SQLITE_OK ){
      int hasTable = 0;
      char *zLiveSql = 0;
      int trc = doltliteLoadLiveTableSql(db, zBranch, &hasTable, &zLiveSql);
      sqlite3_free(zLiveSql);
      if( trc!=SQLITE_OK ){
        (void)doltliteVcSealSavepointError(db);
        sqlite3_result_error_code(ctx, trc);
        return;
      }
      if( hasTable && checkoutTrackingNameExists(cs, zBranch) ){
        char *zErr = sqlite3_mprintf(
            "'%s' could be both a local table and a tracking branch.\n"
            "Please use -- to disambiguate.", zBranch);
        doltliteVcResultError(ctx, db, zErr ? zErr
            : "could be both a local table and a tracking branch");
        sqlite3_free(zErr);
        return;
      }
    }
  }

  if( doltliteStoreSiblingBranch(db, zBranch, 1) ){
    char *zErr = sqlite3_mprintf(
        "branch '%s' is attached in this connection", zBranch);
    doltliteVcResultError(ctx, db, zErr ? zErr : "branch is attached");
    sqlite3_free(zErr);
    return;
  }
  doltliteGetSessionHead(db, &m.oldCommitHash);
  zCurrentBranch = sqlite3_mprintf("%s", doltliteGetSessionBranch(db));
  if( !zCurrentBranch ){
    (void)doltliteVcSealSavepointError(db);
    sqlite3_result_error_nomem(ctx);
    return;
  }
  rc = checkoutCaptureOldCatalog(db, cs, &m.oldCatHash, &m.oldWorkingSet,
                                 &m.oldBranchMissing);
  if( rc!=SQLITE_OK ){
    sqlite3_free(zCurrentBranch);
    doltliteVcResultErrorCode(ctx, db,
        "failed to snapshot current branch state", rc);
    return;
  }
  if( hadExplicitTxn && !isCreateAndSwitch && !m.oldBranchMissing
   && !doltliteSavepointIsTopLevelTxn(db) ){
    rc = doltliteEnsureWriteTxnAndSavepoints(db);
    if( rc!=SQLITE_OK ){
      sqlite3_free(zCurrentBranch);
      goto checkout_done;
    }
  }
  m.haveOldState = 1;
  checkoutSaveSession(db, &m);

  m.zTargetBranch = zBranch;
  m.zCurrentBranch = zCurrentBranch;
  m.allowRemoteTracking = !createBranch;
  doltliteSetSessionDetached(db, 0);
  rc = checkoutApplyRefs(db, &m);
  if( rc!=SQLITE_OK ) rc = checkoutRestoreOnFailure(db, &m, rc);
  checkoutFreeSavedSession(&m);
  sqlite3_free(zCurrentBranch);
  zCurrentBranch = 0;
  if( m.createRc!=SQLITE_OK ){
    (void)doltliteVcSealSavepointError(db);
    doltliteRefResultError(ctx, m.createRc, "start point not found",
                           "branch already exists");
    return;
  }
  if( rc==SQLITE_NOTFOUND ){
    if( doltliteRefuseShadowTableArgs(ctx, db, argv, 0, argc) ) return;
    rc = doltliteCheckoutTables(db, ctx, 0, argv, 0, argc, &zMissing, 0, 0);
    checkoutTablesResult(ctx, db, rc, zMissing, zBranch);
    sqlite3_free(zMissing);
    return;
  }
checkout_done:
  if( rc==SQLITE_EMPTY ){
    doltliteVcResultError(ctx, db, "target branch has no commits");
    return;
  }
  if( rc==SQLITE_BUSY_SNAPSHOT ){
    (void)doltliteVcSealSavepointError(db);
    sqlite3_result_error(ctx, "cannot checkout: another connection changed "
        "this branch after the transaction began; roll back and retry", -1);
    sqlite3_result_error_code(ctx, SQLITE_BUSY_SNAPSHOT);
    return;
  }
  if( rc==SQLITE_BUSY ){
    /* Keep SQLITE_BUSY so clients/busy_timeout treat peer lock as retryable. */
    (void)doltliteVcSealSavepointError(db);
    if( doltliteSessionBranchGone(db) ){
      doltliteCmdResultWriteTxnError(ctx, db, SQLITE_BUSY);
      return;
    }
    sqlite3_result_error(ctx, "database is locked by another connection", -1);
    sqlite3_result_error_code(ctx, SQLITE_BUSY);
    return;
  }
  if( rc==SQLITE_NOMEM ){
    (void)doltliteVcSealSavepointError(db);
    sqlite3_result_error_nomem(ctx);
    return;
  }
  if( rc!=SQLITE_OK ){
    (void)doltliteVcSealSavepointError(db);
    doltliteVcResultErrorCode(ctx, db, "checkout failed", rc);
    return;
  }
  if( hadExplicitTxn
   && (isCreateAndSwitch || m.createdFromTracking || m.oldBranchMissing
       || doltliteSavepointIsTopLevelTxn(db)) ){
    rc = doltliteVcSealBranchStyleTxn(db);
    if( rc!=SQLITE_OK ){
      doltliteVcResultSealError(ctx, db, rc);
      return;
    }
    doltliteAdoptRollbackBaseline(db, &m.targetCatHash);
  }else if( hadExplicitTxn ){
    if( doltliteMarkTxnCheckout(db, m.haveOldState ? &m.oldCatHash : 0,
                                &m.targetCatHash)!=SQLITE_OK ){
      sqlite3_result_error_nomem(ctx);
      return;
    }
  }
  sqlite3_result_int(ctx, 0);
}

void doltCheckoutFunc(sqlite3_context *ctx, int argc, sqlite3_value **argv){
  sqlite3 *db = sqlite3_context_db_handle(ctx);
  DoltliteCmdArgs args;
  int createBranch = 0;
  int forceBranch = 0;
  int force = 0;
  int overwriteIgnore = 0;
  int noOverwriteIgnore = 0;
  const char *zCreateBranch = 0;
  const char *zForceBranch = 0;
  DoltliteCmdOption aOption[] = {
    { 0, 'b', DOLTLITE_CMD_OPTION_VALUE, &createBranch, &zCreateBranch },
    { 0, 'B', DOLTLITE_CMD_OPTION_VALUE, &forceBranch, &zForceBranch },
    { "force", 'f', DOLTLITE_CMD_OPTION_FLAG, &force, 0 },
    { "overwrite-ignore", 0, DOLTLITE_CMD_OPTION_FLAG, &overwriteIgnore, 0 },
    { "no-overwrite-ignore", 0, DOLTLITE_CMD_OPTION_FLAG, &noOverwriteIgnore, 0 }
  };
  int rc;

  if( db->nVdbeWrite>0 ){
    doltliteVcResultError(ctx, db,
        "cannot checkout while a write statement is active");
    return;
  }
  rc = doltliteCmdParseArgs(ctx, argc, argv, aOption, ArraySize(aOption),
                            0, &args);
  if( rc!=SQLITE_OK ){
    (void)doltliteVcSealSavepointError(sqlite3_context_db_handle(ctx));
    return;
  }
  if( overwriteIgnore && noOverwriteIgnore ){
    doltliteVcResultError(ctx, db,
        "--overwrite-ignore and --no-overwrite-ignore are mutually exclusive");
  }else if( createBranch && forceBranch ){
    doltliteVcResultError(ctx, db,
        "Improper usage. Cannot use both -b and -B.");
  }else{
    doltCheckoutParsedFunc(ctx, args.nPositional, args.apPositional,
                           forceBranch ? zForceBranch : zCreateBranch,
                           forceBranch, args.iEndOptions);
  }
  doltliteCmdArgsClear(&args);
}

#endif
