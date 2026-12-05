#ifdef DOLTLITE_PROLLY

#include "sqliteInt.h"
#include "prolly_btree_int.h"
#include "prolly_hash.h"
#include "prolly_hashset.h"
#include "chunk_store.h"
#include "prolly_cursor.h"
#include "prolly_cache.h"
#include "prolly_diff.h"
#include "doltlite_commit.h"
#include "doltlite_record.h"
#include "doltlite_internal.h"
#include "doltlite_branch_int.h"
#include "doltlite_remote.h"
#include "doltlite_constraint_violations.h"
#include <stddef.h>
#include "doltlite_ignore.h"

#include <string.h>
#include <stdlib.h>
#include <ctype.h>
#include <time.h>

int sqlite3IndexIsUniqueForQuery(sqlite3 *db, Index *pIdx){
  int iDb;
  if( !IsUniqueIndex(pIdx) ) return 0;
  if( IsPrimaryKeyIndex(pIdx) || pIdx->idxType==SQLITE_IDXTYPE_IPK ) return 1;
  iDb = sqlite3SchemaToIndex(db, pIdx->pSchema);
  /* Conflict resolution can retain duplicate secondary keys. */
  return iDb<0 || !db->aDb[iDb].pBt
      || sqlite3BtreeUsesOrig(db->aDb[iDb].pBt);
}

void doltliteTestCrashFinalize(const char *zOperation){
#ifdef SQLITE_TEST
  const char *zCrash = getenv("DOLTLITE_CRASH_FINALIZE");
  if( zCrash && strcmp(zCrash, zOperation)==0 ) _Exit(99);
#else
  UNUSED_PARAMETER(zOperation);
#endif
}

static int failNextVcSeal = 0;
static int failNextHeadConfirm = 0;
static int failNextRestore = 0;
static int failNextCreateCommit = 0;
static int failPersistAtCall = 0;
static int nPersistCalls = 0;

void doltliteTestFailNextVcSeal(void){
  failNextVcSeal = 1;
}

void doltliteTestFailNextHeadConfirm(void){
  failNextHeadConfirm = 1;
}

void doltliteTestFailNextRestore(void){
  failNextRestore = 1;
}

void doltliteTestFailNextCreateCommit(void){
  failNextCreateCommit = 1;
}

void doltliteTestFailPersistAtCall(int n){
  failPersistAtCall = n;
  nPersistCalls = 0;
}

void doltliteTestClearFaults(void){
  failNextVcSeal = 0;
  failNextHeadConfirm = 0;
  failNextRestore = 0;
  failNextCreateCommit = 0;
  failPersistAtCall = 0;
  nPersistCalls = 0;
}

static void (*xTestBeforeRefInstall)(void*) = 0;
static void *pTestBeforeRefInstallArg = 0;

/* Unlocked hook after fetch commits chunks but before a tracking ref roots
** them — the window a concurrent gc can empty. */
void doltliteTestSetBeforeRefInstallHook(void (*xHook)(void*), void *pArg){
  xTestBeforeRefInstall = xHook;
  pTestBeforeRefInstallArg = pArg;
}

void doltliteTestRunBeforeRefInstallHook(void){
  void (*xHook)(void*) = xTestBeforeRefInstall;
  if( xHook ){
    xTestBeforeRefInstall = 0;
    xHook(pTestBeforeRefInstallArg);
  }
}

static void (*xTestBeforeCloneRefs)(void*) = 0;
static void *pTestBeforeCloneRefsArg = 0;

/* One-shot hook before clone reads the remote refs. A test deletes a branch
** here, after the caller's existence check and before that read. */
void doltliteTestSetBeforeCloneRefsHook(void (*xHook)(void*), void *pArg){
  xTestBeforeCloneRefs = xHook;
  pTestBeforeCloneRefsArg = pArg;
}

void doltliteTestRunBeforeCloneRefsHook(void){
  void (*xHook)(void*) = xTestBeforeCloneRefs;
  if( xHook ){
    xTestBeforeCloneRefs = 0;
    xHook(pTestBeforeCloneRefsArg);
  }
}

void doltliteTxnStateClear(DoltliteTxnState *p){
  assert( p!=0 );
  sqlite3_free(p->zSessionBranch);
  memset(p, 0, sizeof(*p));
}

int doltliteSaveTxnState(sqlite3 *db, DoltliteTxnState *p){
  ChunkStore *cs;
  int rc;
  assert( db!=0 && p!=0 );
  cs = doltliteGetChunkStore(db);

  memset(p, 0, sizeof(*p));
  if( !cs ) return SQLITE_ERROR;

  memcpy(&p->refsHash, refsTableGetHash(&cs->refs), sizeof(ProllyHash));
  memcpy(&p->committedRefsHash, &cs->refs.committedRefsHash,
         sizeof(ProllyHash));

  p->zSessionBranch = sqlite3_mprintf("%s", doltliteGetSessionBranch(db));
  if( !p->zSessionBranch ){
    doltliteTxnStateClear(p);
    return SQLITE_NOMEM;
  }
  doltliteGetSessionHead(db, &p->sessionHead);
  doltliteGetSessionStaged(db, &p->sessionStaged);
  doltliteGetSessionMergeState(db, &p->sessionIsMerging,
                               &p->sessionMergeCommit,
                               &p->sessionConflictsCatalog);
  doltliteGetSessionConflictsBaseCatalog(db, &p->sessionConflictsBaseCatalog);
  p->sessionPendingReplay = doltliteSessionHasPendingReplayCommit(db);
  doltliteGetSessionReplayState(db, &p->sessionReplayKind,
      &p->sessionReplaySnapshot, &p->sessionReplayStaged,
      &p->sessionReplayViolations, &p->sessionReplayWorkingSetBasis);
  doltliteGetSessionReplaySeries(db, &p->sessionReplaySeries);
  doltliteGetSessionConstraintViolationsCatalog(
      db, &p->sessionConstraintViolationsCatalog);
  chunkStorePeekWorkingSetBasis(cs, p->zSessionBranch, &p->wsBasis);

  rc = doltliteFlushCatalogToHash(db, &p->sessionCatalogHash);
  if( rc!=SQLITE_OK ){
    doltliteTxnStateClear(p);
  }
  return rc;
}

int doltliteRestoreSessionFields(
  sqlite3 *db,
  const DoltliteTxnState *p,
  int bSetWsBasis
){
  int rc;
  rc = doltliteSetSessionBranch(db, p->zSessionBranch);
  if( rc==SQLITE_OK ){
    if( bSetWsBasis ){
      ChunkStore *cs = doltliteGetChunkStore(db);
      /* The restored catalog belongs to its saved snapshot, even if the refs
      ** reload picked up a peer's newer working set. */
      if( cs ) chunkStoreSetWorkingSetBasis(cs, p->zSessionBranch, &p->wsBasis);
    }
    doltliteSetSessionHead(db, &p->sessionHead);
    rc = doltliteSetSessionStaged(db, &p->sessionStaged);
  }
  if( rc==SQLITE_OK ){
    rc = doltliteSetSessionMergeState(db, p->sessionIsMerging,
                                      &p->sessionMergeCommit,
                                      &p->sessionConflictsCatalog);
  }
  if( rc==SQLITE_OK ){
    rc = doltliteSetSessionConflictsBaseCatalog(
        db, &p->sessionConflictsBaseCatalog);
  }
  if( rc==SQLITE_OK ){
    rc = doltliteSetSessionConstraintViolationsCatalog(
        db, &p->sessionConstraintViolationsCatalog);
  }
  if( rc==SQLITE_OK ){
    rc = doltliteSetSessionReplayState(db, p->sessionReplayKind,
        &p->sessionReplaySnapshot, &p->sessionReplayStaged,
        &p->sessionReplayViolations, &p->sessionReplayWorkingSetBasis);
  }
  if( rc==SQLITE_OK ){
    rc = doltliteSetSessionPendingReplayCommit(db, p->sessionPendingReplay);
  }
  if( rc==SQLITE_OK ){
    rc = doltliteSetSessionReplaySeries(db, &p->sessionReplaySeries);
  }
  return rc;
}

int doltliteRestoreTxnState(sqlite3 *db, DoltliteTxnState *p){
  ChunkStore *cs;
  int rc;
  int rcFirst;
  int bRefsMoved;
  int bSwept = 0;
  assert( db!=0 && p!=0 );
  assert( p->zSessionBranch!=0 );
  if( failNextRestore ){
    failNextRestore = 0;
    return SQLITE_IOERR;
  }
  cs = doltliteGetChunkStore(db);

  if( !cs ) return SQLITE_ERROR;

  bRefsMoved = prollyHashCompare(&p->committedRefsHash,
                                 &cs->refs.committedRefsHash)!=0;
  if( !bRefsMoved ){
    refsTableSetHash(&cs->refs, &p->refsHash);
  }else{
    csRestoreCommittedRefsHash(cs);
  }
  /* A step that cannot read the store (an I/O error, a failed commit's root
  ** still awaiting its scrub) must not leave the rest of the operation's
  ** state live: restore what memory allows and reload the rest from disk,
  ** or the session's next write publishes what the operation reported as
  ** failed. */
  rcFirst = SQLITE_OK;
  if( prollyHashIsEmpty(&cs->refs.refsHash) ){
    chunkStoreClearRefs(cs);
  }else{
    rcFirst = chunkStoreReloadRefs(cs);
  }

  /* Unpublished work stays pending, so a saved catalog that is gone was
  ** stale garbage a peer's gc swept: reload the session from disk instead. */
  {
    int bHas = 1;
    rc = prollyHashIsEmpty(&p->sessionCatalogHash) ? SQLITE_OK
       : chunkStoreHas(cs, &p->sessionCatalogHash, &bHas);
    if( rc==SQLITE_OK && !bHas ){
      bSwept = 1;
    }else{
      rc = doltliteSwitchCatalog(db, &p->sessionCatalogHash);
    }
  }
  if( rcFirst==SQLITE_OK ) rcFirst = rc;

  rc = doltliteRestoreSessionFields(db, p, 1);
  if( rcFirst==SQLITE_OK ) rcFirst = rc;
  if( rcFirst!=SQLITE_OK || bSwept || (bRefsMoved && db->autoCommit) ){
    doltliteInvalidateSessionWorkingState(db);
  }
  return rcFirst;
}

/* Inside a command's write transaction, an SQL transaction the command's
** own code opens is a savepoint of the command: rolling it back restores
** the session as it stood when that transaction began and leaves the
** command's transaction, and its lock, in place. The staged view of the
** published refs is part of that state. */
typedef struct DoltliteNestedTxn DoltliteNestedTxn;
struct DoltliteNestedTxn {
  DoltliteTxnState state;
  u8 bPublishDeferred;
  ProllyHash deferredRefsHash;
};

/* Saving flushes the catalog, whose own statements begin here again and can
** fail and roll back; this stands in for the snapshot meanwhile, and a
** rollback that consumes it leaves the half-saved state unusable. */
static u8 nestedTxnCapturing;
#define NESTED_TXN_CAPTURING ((void*)&nestedTxnCapturing)

void doltliteNestedTxnCapture(sqlite3 *db){
  DoltliteNestedTxn *p;
  ChunkStore *cs;
  int rc;
  if( db->pVcNestedTxn ) return;
  cs = doltliteGetChunkStore(db);
  if( !cs ) return;
  p = sqlite3_malloc(sizeof(*p));
  if( !p ) return;
  db->pVcNestedTxn = NESTED_TXN_CAPTURING;
  p->bPublishDeferred = cs->bPublishDeferred;
  p->deferredRefsHash = cs->deferredRefsHash;
  rc = doltliteSaveTxnState(db, &p->state);
  if( db->pVcNestedTxn!=NESTED_TXN_CAPTURING ){
    if( rc==SQLITE_OK ) doltliteTxnStateClear(&p->state);
    sqlite3_free(p);
    return;
  }
  if( rc!=SQLITE_OK ){
    db->pVcNestedTxn = 0;
    sqlite3_free(p);
    return;
  }
  db->pVcNestedTxn = p;
}

void doltliteNestedTxnDrop(sqlite3 *db){
  DoltliteNestedTxn *p = (DoltliteNestedTxn*)db->pVcNestedTxn;
  if( !p || p==NESTED_TXN_CAPTURING ) return;
  db->pVcNestedTxn = 0;
  doltliteTxnStateClear(&p->state);
  sqlite3_free(p);
}

/* SQLITE_NOTFOUND when no nested transaction was captured. */
int doltliteNestedTxnRestore(sqlite3 *db){
  DoltliteNestedTxn *p = (DoltliteNestedTxn*)db->pVcNestedTxn;
  ChunkStore *cs = doltliteGetChunkStore(db);
  int rc;
  if( !p ) return SQLITE_NOTFOUND;
  db->pVcNestedTxn = 0;
  if( p==NESTED_TXN_CAPTURING ) return SQLITE_NOTFOUND;
  rc = doltliteRestoreTxnState(db, &p->state);
  if( cs ){
    cs->bPublishDeferred = p->bPublishDeferred;
    cs->deferredRefsHash = p->deferredRefsHash;
  }
  doltliteTxnStateClear(&p->state);
  sqlite3_free(p);
  return rc;
}

int doltliteRestoreTxnStateOnFailure(
  sqlite3 *db,
  DoltliteTxnState *pSaved,
  int opRc
){
  int rc;
  db->nVcInterruptMask++;
  rc = doltliteRestoreTxnState(db, pSaved);
  db->nVcInterruptMask--;
  doltliteTxnStateClear(pSaved);
  return rc==SQLITE_OK ? opRc : rc;
}

/* Test hook: while the file named by zEnv exists, signal "<file>.ready" and
** wait, so a peer can act at this point of an operation. */
void doltliteTestPause(const char *zEnv){
  const char *zPause = getenv(zEnv);
  sqlite3_vfs *pVfs;
  char zReady[512];
  int exists = 1;
  if( !zPause || !zPause[0] ) return;
  pVfs = sqlite3_vfs_find(0);
  if( !pVfs ) return;
  /* A main-db open needs the name double-nul terminated. */
  memset(zReady, 0, sizeof(zReady));
  sqlite3_snprintf(sizeof(zReady)-1, zReady, "%s.ready", zPause);
  {
    sqlite3_file *pReady = 0;
    int openRc = sqlite3OsOpenMalloc(pVfs, zReady, &pReady,
        SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_MAIN_DB, 0);
    if( openRc==SQLITE_OK ){
      /* xAccess reports an empty file as missing. */
      sqlite3OsWrite(pReady, "x", 1, 0);
      sqlite3OsCloseFree(pReady);
    }
  }
  while( sqlite3OsAccess(pVfs, zPause, SQLITE_ACCESS_EXISTS, &exists)==SQLITE_OK
      && exists ){
    sqlite3_sleep(20);
  }
}

/* After the handler agrees to retry, ride out one short graph-lock hold
** before asking it again. Process close re-takes the lock to append its
** clean-close marker, and a one-shot handler will not wait a second time. */
int doltliteLockAndRefreshBusy(sqlite3 *db, ChunkStore *cs){
  int rc;
  int i;
  int rode;
  rc = chunkStoreLockAndRefresh(cs);
  rode = 0;
  while( rc==SQLITE_BUSY && sqlite3InvokeBusyHandler(&db->busyHandler) ){
    if( rode ){
      rc = chunkStoreLockAndRefresh(cs);
      continue;
    }
    rode = 1;
    for( i=0; i<140; i++ ){
      if( i>=8 ) sqlite3_sleep(1);
      rc = chunkStoreLockAndRefresh(cs);
      if( rc!=SQLITE_BUSY ) return rc;
    }
  }
  return rc;
}

int doltliteRefreshAndConfirmHead(
  sqlite3 *db,
  ChunkStore *cs,
  const ProllyHash *pExpectedHead
){
  const char *zBranch;
  ProllyHash branchTip;
  int found = 0;
  int rc;
  assert( db!=0 && cs!=0 && pExpectedHead!=0 );

  if( failNextHeadConfirm ){
    failNextHeadConfirm = 0;
    return SQLITE_BUSY;
  }
  doltliteTestPause("DOLTLITE_PAUSE_BEFORE_HEAD_CONFIRM");

  rc = doltliteLockAndRefreshBusy(db, cs);
  if( rc!=SQLITE_OK ) return rc;

  /* Refresh in-memory state. No-op under a reentrant lock, so not a CAS basis. */
  rc = chunkStoreForceRefresh(cs);
  if( rc!=SQLITE_OK ){
    chunkStoreUnlock(cs);
    doltliteInvalidateSessionWorkingState(db);
    return rc;
  }

  /* Compare the on-disk tip, not in-memory refs. Force-refresh is a no-op
  ** under a reentrant lock, and WAL reuse can hide a peer commit. */
  zBranch = doltliteGetSessionBranch(db);
  rc = chunkStoreReadDiskBranchTip(cs, zBranch, &branchTip, &found);
  if( rc==SQLITE_OK && found ){
    doltliteBtreeClearMissingWriteBranch(db->aDb[0].pBt);
    if( prollyHashCompare(&branchTip, pExpectedHead)!=0 ) rc = SQLITE_BUSY;
  }else if( rc==SQLITE_OK && !prollyHashIsEmpty(pExpectedHead) ){
    /* A non-empty expected tip requires the branch to exist on disk.
    ** The branch is gone, so this is not a peer commit to retry. */
    sqlite3_free(chunkStoreSourceTakeError(cs, 0));
    doltliteBtreeNoteMissingWriteBranch(db->aDb[0].pBt);
    rc = SQLITE_BUSY;
  }
  if( rc==SQLITE_OK ){
    int bSwept = 0;
    rc = chunkStoreStoredHitSwept(cs, &bSwept);
    if( rc==SQLITE_OK && bSwept ) rc = SQLITE_BUSY;
  }
  if( rc!=SQLITE_OK ){
    /* The refresh above consumed the store-changed signal, so the next write
    ** transaction would not reload and would persist the working set under
    ** the superseded head, which every loader then discards. */
    chunkStoreUnlock(cs);
    doltliteInvalidateSessionWorkingState(db);
  }
  return rc;
}

static int doltliteSqlHasRow(sqlite3 *db, const char *zSql, int *pFound){
  sqlite3_stmt *pStmt = 0;
  int rc, finRc;
  if( pFound ) *pFound = 0;
  rc = sqlite3_prepare_v2(db, zSql, -1, &pStmt, 0);
  if( rc!=SQLITE_OK ) return rc;
  rc = sqlite3_step(pStmt);
  if( rc==SQLITE_ROW ){
    if( pFound ) *pFound = 1;
    rc = SQLITE_OK;
  }else if( rc==SQLITE_DONE ){
    rc = SQLITE_OK;
  }
  finRc = sqlite3_finalize(pStmt);
  return rc==SQLITE_OK ? finRc : rc;
}

int doltliteHasUncommittedChanges(sqlite3 *db, int *pDirty){
  ProllyHash headCatHash, stagedHash, workingCatHash;
  u8 *wCatData = 0; int nWCat = 0;
  int rc;

  if( !db || !pDirty ) return SQLITE_MISUSE;
  *pDirty = 0;

  rc = doltliteGetHeadCatalogHash(db, &headCatHash);
  if( rc!=SQLITE_OK ) return rc;
  if( prollyHashIsEmpty(&headCatHash) ){
    const char *zSql;
    doltliteGetSessionStaged(db, &stagedHash);
    if( !prollyHashIsEmpty(&stagedHash) ){
      *pDirty = 1;
      return SQLITE_OK;
    }
    zSql = doltliteSessionOnRebasePlan(db)
      ? "SELECT 1 FROM main.sqlite_master "
        "WHERE type IN ('table','view','trigger') "
        "AND substr(lower(name),1,7)!='sqlite_' "
        "AND lower(name)!='dolt_rebase' "
        "LIMIT 1"
      : "SELECT 1 FROM main.sqlite_master "
        "WHERE type IN ('table','view','trigger') "
        "AND substr(lower(name),1,7)!='sqlite_' "
        "LIMIT 1";
    return doltliteSqlHasRow(db, zSql, pDirty);
  }

  doltliteGetSessionStaged(db, &stagedHash);
  if( !prollyHashIsEmpty(&stagedHash)
   && prollyHashCompare(&headCatHash, &stagedHash)!=0 ){
    *pDirty = 1;
    return SQLITE_OK;
  }

  {
    ChunkStore *cs = doltliteGetChunkStore(db);
    if( !cs ) return SQLITE_ERROR;
    rc = doltliteFlushAndSerializeCatalog(db, &wCatData, &nWCat);
    if( rc!=SQLITE_OK ){
      sqlite3_free(wCatData);
      return rc;
    }
    rc = chunkStorePut(cs, wCatData, nWCat, &workingCatHash);
    sqlite3_free(wCatData);
    if( rc!=SQLITE_OK ) return rc;
    if( prollyHashCompare(&headCatHash, &workingCatHash)!=0 ){
      *pDirty = 1;
    }
    return SQLITE_OK;
  }
}

int doltliteUpdateSchemaHashesForBtree(Btree *pBtree){
  sqlite3 *db;
  sqlite3_stmt *pStmt = 0;
  char *zSql = 0;
  const char *zSchema = 0;
  int i;
  int rc;
  int rc2;
  /* One sqlite_master scan for tables and indexes, keyed by rootpage.
  ** Virtual tables have rootpage 0 and no catalog entry. */
  if( !pBtree ) return SQLITE_MISUSE;
  db = pBtree->db;
  if( !db ) return SQLITE_MISUSE;
  for(i=0; i<db->nDb; i++){
    if( db->aDb[i].pBt==pBtree ){
      zSchema = db->aDb[i].zDbSName;
      break;
    }
  }
  if( !zSchema ) zSchema = "main";
  zSql = sqlite3_mprintf(
      "SELECT name, rootpage, sql "
      "FROM \"%w\".sqlite_master "
      "WHERE type IN ('table','index') AND sql IS NOT NULL AND rootpage>0",
      zSchema);
  if( !zSql ) return SQLITE_NOMEM;
  rc = sqlite3_prepare_v2(db, zSql, -1, &pStmt, 0);
  sqlite3_free(zSql);
  if( rc!=SQLITE_OK ){
    sqlite3_finalize(pStmt);
    return rc;
  }
  while( (rc = sqlite3_step(pStmt))==SQLITE_ROW ){
    const char *zName = (const char*)sqlite3_column_text(pStmt, 0);
    i64 iRoot = sqlite3_column_int64(pStmt, 1);
    const char *zCreate = (const char*)sqlite3_column_text(pStmt, 2);
    ProllyHash h;
    char *zCanon;
    int j;
    int found = 0;
    if( !zName || !zCreate ){
      rc = db->mallocFailed ? SQLITE_NOMEM : SQLITE_CORRUPT;
      break;
    }
    if( iRoot<=0 || iRoot>(i64)0xffffffff ){
      rc = SQLITE_CORRUPT;
      break;
    }
    if( sqlite3FaultSim(954) ){
      rc = SQLITE_NOMEM;
      break;
    }
    zCanon = doltliteCanonicalizeSchemaSql(zCreate, zName);
    if( !zCanon ){
      rc = SQLITE_NOMEM;
      break;
    }
    prollyHashCompute(zCanon, (int)strlen(zCanon), &h);
    sqlite3_free(zCanon);
    for(j=0; j<pBtree->cat.n; j++){
      if( pBtree->cat.a[j].iTable==(Pgno)iRoot ){
        memcpy(&pBtree->cat.a[j].schemaHash, &h, sizeof(ProllyHash));
        found = 1;
        break;
      }
    }
    rc = found ? SQLITE_OK : SQLITE_NOTFOUND;
    if( rc==SQLITE_NOTFOUND ){
      rc = SQLITE_CORRUPT;
    }
    if( rc!=SQLITE_OK ){
      break;
    }
  }
  if( rc==SQLITE_DONE ) rc = SQLITE_OK;
  rc2 = sqlite3_finalize(pStmt);
  if( rc==SQLITE_OK ) rc = rc2;
  return rc;
}

static int loadLiveSchemaSql(
  sqlite3 *db,
  const char *zType,
  const char *zDb,
  const char *zName,
  const char *zTblName,
  int bNullAsEmpty,
  int *pFound,
  char **pzSql
){
  sqlite3_stmt *pStmt = 0;
  char *zQuery = 0;
  int rc;
  int rcFinal;

  if( pFound ) *pFound = 0;
  *pzSql = 0;
  if( !db || !zType || !zName ) return SQLITE_OK;

  if( zTblName && zTblName[0] ){
    zQuery = sqlite3_mprintf(
      "SELECT sql FROM \"%w\".sqlite_master "
      "WHERE type=%Q AND name=%Q COLLATE NOCASE AND tbl_name=%Q COLLATE NOCASE",
      zDb ? zDb : "main", zType, zName, zTblName
    );
  }else{
    zQuery = sqlite3_mprintf(
      "SELECT sql FROM \"%w\".sqlite_master "
      "WHERE type=%Q AND name=%Q COLLATE NOCASE",
      zDb ? zDb : "main", zType, zName
    );
  }
  if( !zQuery ) return SQLITE_NOMEM;

  rc = sqlite3_prepare_v2(db, zQuery, -1, &pStmt, 0);
  sqlite3_free(zQuery);
  if( rc!=SQLITE_OK ) return rc;

  rc = sqlite3_step(pStmt);
  if( rc==SQLITE_ROW ){
    const char *zSql = (const char*)sqlite3_column_text(pStmt, 0);
    if( zSql || bNullAsEmpty ){
      *pzSql = sqlite3_mprintf("%s", zSql ? zSql : "");
      if( !*pzSql ){
        sqlite3_finalize(pStmt);
        return SQLITE_NOMEM;
      }
    }
    if( pFound ) *pFound = 1;
    rc = SQLITE_OK;
  }else if( rc==SQLITE_DONE ){
    rc = SQLITE_OK;
  }
  rcFinal = sqlite3_finalize(pStmt);
  if( rc==SQLITE_OK && rcFinal!=SQLITE_OK ){
    rc = rcFinal;
    sqlite3_free(*pzSql);
    *pzSql = 0;
    if( pFound ) *pFound = 0;
  }
  return rc;
}

int doltliteLoadLiveSchemaSql(
  sqlite3 *db,
  const char *zType,
  const char *zDb,
  const char *zName,
  const char *zTblName,
  char **pzSql
){
  return loadLiveSchemaSql(db, zType, zDb, zName, zTblName, 0, 0, pzSql);
}

int doltliteLoadLiveTableSql(
  sqlite3 *db,
  const char *zName,
  int *pFound,
  char **pzSql
){
  return loadLiveSchemaSql(db, "table", "main", zName, 0, 1, pFound, pzSql);
}

int doltliteCheckLandingWorkingSetConflicts(ChunkStore *cs){
  const BranchRef *aBr = 0;
  u8 *aLands = 0;
  int nBr = 0;
  int iBr;
  int rc = chunkStoreWorkingSetsToLand(cs, &aLands);
  if( rc==SQLITE_OK ){
    refsTableGetBranches(&cs->refs, &nBr, &aBr);
    for(iBr=0; rc==SQLITE_OK && iBr<nBr; iBr++){
      ProllyHash conflicts;
      int loadRc;
      if( !aBr[iBr].zName || !aLands[iBr] ) continue;
      loadRc = btreeLoadWorkingSetBlob(cs, aBr[iBr].zName, 0, 0, 0, 0, 0,
                                       &conflicts, 0, 0, 0, 0, 0, 0);
      if( loadRc==SQLITE_EMPTY ) continue;
      if( loadRc!=SQLITE_OK ){
        rc = loadRc;
      }else if( !prollyHashIsEmpty(&conflicts) ){
        rc = SQLITE_CONSTRAINT;
      }
    }
  }
  sqlite3_free(aLands);
  return rc;
}

static int sessionBranchMoved(
  sqlite3 *db,
  ChunkStore *cs,
  int bReadDisk,
  int *pbMoved
){
  const char *zBranch = doltliteGetSessionBranch(db);
  ProllyHash head, tip;
  int found = 0;
  int rc = SQLITE_OK;

  *pbMoved = 0;
  memset(&head, 0, sizeof(head));
  memset(&tip, 0, sizeof(tip));
  if( bReadDisk ){
    rc = chunkStoreReadDiskBranchTip(cs, zBranch, &tip, &found);
    if( rc!=SQLITE_OK ) return rc;
  }else if( chunkStoreFindBranch(cs, zBranch, &tip)==SQLITE_OK ){
    found = 1;
  }
  doltliteGetSessionHead(db, &head);
  if( (found && prollyHashCompare(&tip, &head)!=0)
   || chunkStoreWorkingSetMovedFromBasis(cs, zBranch) ){
    *pbMoved = 1;
  }
  return SQLITE_OK;
}

/* Lock, force-refresh, snapshot refs, check expected tips, run xMutate,
** and verify landing working-set conflicts. On SQLITE_OK returns with cs
** locked and *pHaveSnapshot==1; otherwise unlocks and restores before
** returning. */
static int mutateRefsLockAndRun(
  sqlite3 *db,
  ChunkStore *cs,
  const DoltliteBranchExpectation *aExpected,
  int nExpected,
  DoltliteRefsMutation xMutate,
  void *pArg,
  int bMask,
  ChunkStoreRefsSnapshot *pSnapshot,
  int *pHaveSnapshot,
  CsWorkingSetMask **paMask,
  int *pnMask
){
  int i;
  int rc;

  memset(pSnapshot, 0, sizeof(*pSnapshot));
  *pHaveSnapshot = 0;
  if( paMask ) *paMask = 0;
  if( pnMask ) *pnMask = 0;

  if( !cs || !xMutate || nExpected<0 || (nExpected>0 && !aExpected) ){
    return SQLITE_MISUSE;
  }
  if( doltliteIsDetached(db) ) return SQLITE_READONLY;

  rc = doltliteLockAndRefreshBusy(db, cs);
  if( rc!=SQLITE_OK ) return rc;

  /* xMutate + serializeRefs rewrite the whole refs blob; reload persisted
  ** refs rather than trusting the lock-time size heuristic. */
  rc = chunkStoreForceRefresh(cs);
  if( rc!=SQLITE_OK ){
    chunkStoreUnlock(cs);
    doltliteInvalidateSessionWorkingState(db);
    return rc;
  }
  {
    /* The refresh consumed the store-changed signal; a peer that moved this
    ** session's branch would otherwise leave its head stale for good. */
    int moved = 0;
    if( sessionBranchMoved(db, cs, 1, &moved)!=SQLITE_OK || moved ){
      doltliteInvalidateSessionWorkingState(db);
    }
  }

  rc = chunkStoreSnapshotRefs(cs, pSnapshot);
  if( rc==SQLITE_OK ) *pHaveSnapshot = 1;
  for(i=0; rc==SQLITE_OK && i<nExpected; i++){
    ProllyHash tip;
    int found = 0;
    rc = chunkStoreReadDiskBranchTip(
        cs, aExpected[i].zBranch, &tip, &found);
    if( rc==SQLITE_OK ){
      if( aExpected[i].pTip ){
        if( !found || prollyHashCompare(&tip, aExpected[i].pTip)!=0 ){
          rc = SQLITE_BUSY;
        }
      }else if( found ){
        rc = SQLITE_BUSY;
      }
    }
  }

  if( rc==SQLITE_OK && bMask && paMask && pnMask ){
    rc = chunkStoreCaptureWorkingSets(cs, paMask, pnMask);
  }
  if( rc==SQLITE_OK ) rc = xMutate(db, cs, pArg);
  /* PersistWorkingSet refuses a conflicted working set. Walk the refs about
  ** to land, not the session hash, so abort helpers can still finish. */
  if( rc==SQLITE_OK ) rc = doltliteCheckLandingWorkingSetConflicts(cs);
  if( rc!=SQLITE_OK ){
    if( paMask && pnMask ){
      chunkStoreFreeWorkingSetMask(*paMask, *pnMask);
      *paMask = 0;
      *pnMask = 0;
    }
    if( *pHaveSnapshot ){
      chunkStoreRestoreRefsSnapshot(cs, pSnapshot);
      *pHaveSnapshot = 0;
    }
    chunkStoreUnlock(cs);
  }
  return rc;
}

int doltliteMutateRefsExpected(
  sqlite3 *db,
  const DoltliteBranchExpectation *aExpected,
  int nExpected,
  DoltliteRefsMutation xMutate,
  void *pArg
){
  ChunkStore *cs = doltliteGetChunkStore(db);
  ChunkStoreRefsSnapshot snapshot;
  CsWorkingSetMask *aMask = 0;
  int nMask = 0;
  int nMasked = 0;
  int bMask;
  int haveSnapshot = 0;
  int rc;

  bMask = cs && !cs->bDeferPublish
       && (!db->autoCommit || doltliteTxnCheckoutOwnsGraphLock(db));
  rc = mutateRefsLockAndRun(db, cs, aExpected, nExpected, xMutate, pArg,
                            bMask, &snapshot, &haveSnapshot, &aMask, &nMask);
  if( rc!=SQLITE_OK ) return rc;

  if( bMask ){
    rc = chunkStoreMaskDeferredWorkingSets(cs, aMask, nMask, &nMasked);
  }
  if( rc==SQLITE_OK ){
    rc = chunkStoreSerializeRefs(cs);
    if( rc==SQLITE_OK && AtomicLoad(&db->u1.isInterrupted)
     && !doltliteVcInterruptDeferred(db, 0) ) rc = SQLITE_INTERRUPT;
    if( rc==SQLITE_OK ){
      rc = chunkStoreCommit(cs);
      if( rc==SQLITE_OK ) doltliteVcCommandInstalled(db);
    }
  }
  /* The transaction still owns the working sets held back above. */
  if( rc==SQLITE_OK && nMasked>0 ){
    chunkStoreUnmaskWorkingSets(cs, aMask, nMask);
    rc = chunkStoreSerializeRefs(cs);
  }
  chunkStoreFreeWorkingSetMask(aMask, nMask);
  if( haveSnapshot ){
    if( rc==SQLITE_OK ){
      chunkStoreDiscardRefsSnapshot(&snapshot);
    }else{
      chunkStoreRestoreRefsSnapshot(cs, &snapshot);
    }
  }

  chunkStoreUnlock(cs);
  return rc;
}

/* A command that names no start point binds HEAD. It must be the branch's
** tip once the peer it waited on is done, not the head this session read
** before the wait; inside a transaction the snapshot's head stands. */
int doltliteSyncSessionToBranchTip(sqlite3 *db){
  ChunkStore *cs = doltliteGetChunkStore(db);
  int moved = 0;
  int rc;
  if( !cs || !db->autoCommit || doltliteIsDetached(db)
   || sqlite3_txn_state(db, "main")!=SQLITE_TXN_NONE ){
    return SQLITE_OK;
  }
  rc = doltliteLockAndRefreshBusy(db, cs);
  if( rc!=SQLITE_OK ) return rc;
  rc = chunkStoreForceRefresh(cs);
  if( rc==SQLITE_OK ) rc = sessionBranchMoved(db, cs, 1, &moved);
  if( rc==SQLITE_OK && moved ){
    doltliteInvalidateSessionWorkingState(db);
    rc = doltliteReloadSessionWorkingState(db);
  }
  chunkStoreUnlock(cs);
  return rc;
}

/* A refresh in this statement already adopted disk and spent the change
** signal. The open snapshot keeps its rows; the next autocommit read
** reloads when the marker says this session missed that tip. */
void doltliteNoteSessionMissedDiskTip(sqlite3 *db){
  ChunkStore *cs;
  int moved = 0;

  if( !db || doltliteIsDetached(db) ) return;
  cs = doltliteGetChunkStore(db);
  if( !cs ) return;
  (void)sessionBranchMoved(db, cs, 0, &moved);
  if( moved ){
    doltliteInvalidateSessionWorkingState(db);
  }
}

int doltliteMutateRefs(sqlite3 *db, DoltliteRefsMutation xMutate, void *pArg){
  return doltliteMutateRefsExpected(db, 0, 0, xMutate, pArg);
}

/* Validate ref preconditions before invoking doltliteVcSealPrecheck(), so
** invalid ref commands inside BEGIN never fire sqlite3_commit_hook or roll
** back the caller's transaction. */
static int doltlitePrecheckRefMutation(
  sqlite3_context *ctx,
  int hadExplicitTxn,
  int *pbHookApproved,
  int *pbPrecheckFailed,
  DoltliteRefsMutation xValidate,
  void *pArg
){
  sqlite3 *db = sqlite3_context_db_handle(ctx);
  ChunkStore *cs = doltliteGetChunkStore(db);
  ChunkStoreRefsSnapshot snapshot;
  int haveSnapshot = 0;
  int rc;
  if( pbHookApproved ) *pbHookApproved = 0;
  if( pbPrecheckFailed ) *pbPrecheckFailed = 0;
  if( !hadExplicitTxn ) return SQLITE_OK;
  rc = mutateRefsLockAndRun(db, cs, 0, 0, xValidate, pArg,
                            0, &snapshot, &haveSnapshot, 0, 0);
  if( rc==SQLITE_OK ){
    if( haveSnapshot ) chunkStoreRestoreRefsSnapshot(cs, &snapshot);
    chunkStoreUnlock(cs);
  }
  if( rc!=SQLITE_OK ) return rc;
  rc = doltliteVcSealPrecheck(ctx, pbHookApproved);
  if( rc!=SQLITE_OK && pbPrecheckFailed ){
    *pbPrecheckFailed = 1;
  }
  return rc;
}

int doltliteRunRefPrecheck(
  sqlite3_context *ctx,
  int hadExplicitTxn,
  int *pbHookApproved,
  int *pbPrecheckFailed,
  DoltliteRefsMutation xValidate,
  void *pArg,
  int *pDryRun
){
  sqlite3 *db = sqlite3_context_db_handle(ctx);
  int bPrecheckFailed = 0;
  int rc;
  if( pDryRun ) *pDryRun = 1;
  rc = doltlitePrecheckRefMutation(
      ctx, hadExplicitTxn, pbHookApproved, &bPrecheckFailed, xValidate, pArg);
  if( pDryRun ) *pDryRun = 0;
  if( pbPrecheckFailed ) *pbPrecheckFailed = bPrecheckFailed;
  if( bPrecheckFailed ){
    (void)doltliteVcSealSavepointError(db);
  }
  return rc;
}

int doltliteVcSealRefMutationTxn(
  sqlite3_context *ctx,
  int hadExplicitTxn,
  int bHookApproved
){
  sqlite3 *db = sqlite3_context_db_handle(ctx);
  int rc;
  if( hadExplicitTxn ){
    int (*xHook)(void*) = db->xCommitCallback;
    if( bHookApproved ) db->xCommitCallback = 0;
    rc = doltliteVcSealBranchStyleTxn(db);
    db->xCommitCallback = xHook;
  }else{
    rc = doltliteVcSealAutocommitSavepoint(db);
  }
  if( rc!=SQLITE_OK ){
    doltliteVcResultSealError(ctx, db, rc);
  }
  return rc;
}

static int doltliteFlushBtreeCatalogToHash(Btree *pBtree, ProllyHash *pHash){
  ChunkStore *cs = doltliteBtreeChunkStore(pBtree);
  u8 *catData = 0;
  int nCatData = 0;
  int rc;
  if( !cs ) return SQLITE_ERROR;
  rc = doltliteFlushAndSerializeBtreeCatalog(pBtree, &catData, &nCatData);
  if( rc!=SQLITE_OK ){
    sqlite3_free(catData);
    return rc;
  }
  rc = chunkStorePut(cs, catData, nCatData, pHash);
  sqlite3_free(catData);
  return rc;
}

int doltliteFlushCatalogToHash(sqlite3 *db, ProllyHash *pHash){
  if( !db || db->nDb<=0 || !db->aDb[0].pBt ) return SQLITE_ERROR;
  return doltliteFlushBtreeCatalogToHash(db->aDb[0].pBt, pHash);
}

int doltliteSerializeDb(sqlite3 *db, Btree *pBt,
                        unsigned char **ppData, sqlite3_int64 *pnData){
  const char *zBranch = 0;
  u8 *catData = 0;
  int nCatData = 0;
  int rc;
  if( pBt && sqlite3BtreeIsDoltliteFormat(pBt)
   && pBt->inTrans==TRANS_WRITE && !pBt->isDetached
   && sqlite3BtreeHasPendingChanges(pBt) ){
    DoltliteAuthShield shield;
    if( db ) doltliteAuthShieldEnter(db, &shield);
    rc = doltliteFlushAndSerializeBtreeCatalog(pBt, &catData, &nCatData);
    if( db ) doltliteAuthShieldLeave(&shield);
    if( rc!=SQLITE_OK ){
      sqlite3_free(catData);
      return rc;
    }
    zBranch = pBt->zBranch ? pBt->zBranch : "main";
  }
  rc = doltliteBtreeSerialize(pBt, zBranch, catData, nCatData, ppData, pnData);
  sqlite3_free(catData);
  return rc;
}

void freeSchemaMergeActions(SchemaMergeAction *a, int n){
  int i;
  for(i=0; i<n; i++){
    doltliteFreeStringArray(a[i].azAddColumns, a[i].nAddColumns);
    doltliteFreeStringArray(a[i].azDropColumns, a[i].nDropColumns);
    doltliteFreeStringArray(a[i].azRenameColumns, a[i].nRenameColumns);
    doltliteFreeStringArray(a[i].azClauses, a[i].nClauses);
    doltliteFreeStringArray(a[i].azKeepText, a[i].nKeepText);
    doltliteFreeStringArray(a[i].azCreateIndexes, a[i].nCreateIndexes);
    sqlite3_free(a[i].zRenameTable);
    sqlite3_free(a[i].zTableName);
  }
  sqlite3_free(a);
}

static int doltliteCreateAndStoreCommitOnStore(
  sqlite3 *db,
  ChunkStore *cs,
  const ProllyHash *pParent,
  const ProllyHash *pCatalog,
  const char *zMessage,
  const char *zAuthorName,
  const char *zAuthorEmail,
  const ProllyHash *aExtraParents,
  int nExtraParents,
  int hasExplicitTimestamp,
  i64 explicitTimestamp,
  ProllyHash *pCommitHash
);

int doltliteCreateAndStoreCommit(
  sqlite3 *db,
  const ProllyHash *pParent,
  const ProllyHash *pCatalog,
  const char *zMessage,
  const char *zAuthorName,
  const char *zAuthorEmail,
  const ProllyHash *aExtraParents,
  int nExtraParents,
  ProllyHash *pCommitHash
){
  return doltliteCreateAndStoreCommitWithTime(db, pParent, pCatalog, zMessage,
      zAuthorName, zAuthorEmail, aExtraParents, nExtraParents, 0, 0,
      pCommitHash);
}

const char *doltliteGetSigningKey(sqlite3 *db){
  Btree *p = db && db->nDb>0 ? db->aDb[0].pBt : 0;
  return p && p->zSigningKey ? p->zSigningKey : "";
}

int doltliteSetSigningKey(sqlite3 *db, const char *zKey){
  Btree *p = db && db->nDb>0 ? db->aDb[0].pBt : 0;
  char *zNew = 0;
  if( !p ) return SQLITE_MISUSE;
  if( zKey && zKey[0] ){
    zNew = sqlite3_mprintf("%s", zKey);
    if( !zNew ) return SQLITE_NOMEM;
  }
  sqlite3_free(p->zSigningKey);
  p->zSigningKey = zNew;
  return SQLITE_OK;
}

/* The next commit this connection creates is signed. Cleared by the caller
** once its command ends, whether or not a commit was created. */
void doltliteSetSignNext(sqlite3 *db, int bSign){
  Btree *p = db && db->nDb>0 ? db->aDb[0].pBt : 0;
  if( p ) p->bSignNext = bSign!=0;
}

/* Ownership passes to the caller. */
char *doltliteTakeSignError(sqlite3 *db){
  Btree *p = db && db->nDb>0 ? db->aDb[0].pBt : 0;
  char *z = p ? p->zSignErr : 0;
  if( p ) p->zSignErr = 0;
  return z;
}

/* Process-wide default, set once at start-up before any connection opens. */
static int (*xDefaultCommitSign)(void*, const char*, const unsigned char*, int,
                                 unsigned char**, int*, char**) = 0;
static void *pDefaultCommitSignArg = 0;

static int commitSignIfAsked(sqlite3 *db, DoltliteCommit *c){
  int (*xSign)(void*, const char*, const unsigned char*, int,
               unsigned char**, int*, char**);
  void *pSignArg;
  Btree *p = db->nDb>0 ? db->aDb[0].pBt : 0;
  u8 *pPayload = 0;
  unsigned char *pSig = 0;
  char *zErr = 0;
  int nPayload = 0;
  int nSig = 0;
  int rc;
  if( !p || !p->bSignNext ) return SQLITE_OK;
  sqlite3_free(p->zSignErr);
  p->zSignErr = 0;
  sqlite3_free(c->aSignature);
  c->aSignature = 0;
  c->nSignature = 0;
  xSign = p->xCommitSign ? p->xCommitSign : xDefaultCommitSign;
  pSignArg = p->xCommitSign ? p->pCommitSignArg : pDefaultCommitSignArg;
  if( !xSign ){
    p->zSignErr = sqlite3_mprintf(
        "commit signing is not available: no signer is configured");
    return SQLITE_AUTH;
  }
  rc = doltliteCommitSignedPayload(c, &pPayload, &nPayload);
  if( rc!=SQLITE_OK ) return rc;
  rc = xSign(pSignArg, p->zSigningKey ? p->zSigningKey : "", pPayload,
             nPayload, &pSig, &nSig, &zErr);
  sqlite3_free(pPayload);
  if( rc!=SQLITE_OK || !pSig || nSig<=0 ){
    sqlite3_free(pSig);
    p->zSignErr = zErr ? zErr : sqlite3_mprintf("commit signing failed");
    return SQLITE_AUTH;
  }
  sqlite3_free(zErr);
  c->aSignature = pSig;
  c->nSignature = nSig;
  return SQLITE_OK;
}

SQLITE_API int SQLITE_APICALL doltlite_commit_signer(
  sqlite3 *db,
  int (*xSign)(void*, const char*, const unsigned char*, int,
               unsigned char**, int*, char**),
  void *pArg
){
  Btree *p;
  if( !db ){
    xDefaultCommitSign = xSign;
    pDefaultCommitSignArg = pArg;
    return SQLITE_OK;
  }
#ifdef SQLITE_ENABLE_API_ARMOR
  if( !sqlite3SafetyCheckOk(db) ) return SQLITE_MISUSE_BKPT;
#endif
  sqlite3_mutex_enter(db->mutex);
  p = db->nDb>0 ? db->aDb[0].pBt : 0;
  if( p ){
    p->xCommitSign = xSign;
    p->pCommitSignArg = pArg;
  }
  sqlite3_mutex_leave(db->mutex);
  return p ? SQLITE_OK : SQLITE_MISUSE;
}

static int doltliteCreateAndStoreCommitOnStore(
  sqlite3 *db,
  ChunkStore *cs,
  const ProllyHash *pParent,
  const ProllyHash *pCatalog,
  const char *zMessage,
  const char *zAuthorName,
  const char *zAuthorEmail,
  const ProllyHash *aExtraParents,
  int nExtraParents,
  int hasExplicitTimestamp,
  i64 explicitTimestamp,
  ProllyHash *pCommitHash
){
  DoltliteCommit c;
  u8 *commitData = 0;
  int nCommitData = 0;
  int rc, i;
  assert( db!=0 && cs!=0 && pParent!=0 && pCatalog!=0 && pCommitHash!=0 );
  assert( nExtraParents>=0 );
  assert( nExtraParents==0 || aExtraParents!=0 );
  if( failNextCreateCommit ){
    failNextCreateCommit = 0;
    return SQLITE_IOERR;
  }

  memset(&c, 0, sizeof(c));
  memcpy(&c.parentHash, pParent, sizeof(ProllyHash));
  memcpy(&c.catalogHash, pCatalog, sizeof(ProllyHash));
  if( hasExplicitTimestamp ){
    c.timestamp = explicitTimestamp;
  }else{
    i64 now;
    rc = sqlite3OsCurrentTimeInt64(db->pVfs, &now);
    if( rc!=SQLITE_OK ) goto create_commit_done;
    c.timestamp = now/1000 - 210866760000LL;
    c.iMillis = (int)(now%1000);
  }
  c.zName  = sqlite3_mprintf("%s", zAuthorName  ? zAuthorName  : doltliteGetAuthorName(db));
  if( c.zName==0 ){
    rc = SQLITE_NOMEM;
    goto create_commit_done;
  }
  c.zEmail = sqlite3_mprintf("%s", zAuthorEmail ? zAuthorEmail : doltliteGetAuthorEmail(db));
  if( c.zEmail==0 ){
    rc = SQLITE_NOMEM;
    goto create_commit_done;
  }
  c.zMessage = sqlite3_mprintf("%s", zMessage ? zMessage : "");
  if( c.zMessage==0 ){
    rc = SQLITE_NOMEM;
    goto create_commit_done;
  }

  if( nExtraParents > 0 && aExtraParents ){
    c.aParents[0] = *pParent;
    for(i=0; i<nExtraParents && (i+1)<DOLTLITE_MAX_PARENTS; i++){
      c.aParents[i+1] = aExtraParents[i];
    }
    c.nParents = 1 + (nExtraParents < DOLTLITE_MAX_PARENTS-1
                       ? nExtraParents : DOLTLITE_MAX_PARENTS-1);
  }

  for(;;){
    int exists = 0;
    rc = commitSignIfAsked(db, &c);
    if( rc!=SQLITE_OK ) break;
    rc = doltliteCommitSerialize(&c, &commitData, &nCommitData);
    if( rc!=SQLITE_OK || hasExplicitTimestamp ) break;
    prollyHashCompute(commitData, nCommitData, pCommitHash);
    rc = chunkStoreHas(cs, pCommitHash, &exists);
    if( rc!=SQLITE_OK || !exists ) break;
    sqlite3_free(commitData);
    commitData = 0;
    if( c.timestamp==LARGEST_INT64 ){
      rc = SQLITE_FULL;
      break;
    }
    c.timestamp++;
  }
  if( rc==SQLITE_OK ) rc = chunkStorePut(cs, commitData, nCommitData, pCommitHash);
create_commit_done:
  sqlite3_free(commitData);
  doltliteCommitClear(&c);
  return rc;
}

int doltliteCreateAndStoreCommitWithTime(
  sqlite3 *db,
  const ProllyHash *pParent,
  const ProllyHash *pCatalog,
  const char *zMessage,
  const char *zAuthorName,
  const char *zAuthorEmail,
  const ProllyHash *aExtraParents,
  int nExtraParents,
  int hasExplicitTimestamp,
  i64 explicitTimestamp,
  ProllyHash *pCommitHash
){
  ChunkStore *cs = doltliteGetChunkStore(db);
  assert( cs!=0 );
  return doltliteCreateAndStoreCommitOnStore(db, cs, pParent, pCatalog,
      zMessage, zAuthorName, zAuthorEmail, aExtraParents, nExtraParents,
      hasExplicitTimestamp, explicitTimestamp, pCommitHash);
}

int doltliteCreateSeedCommit(sqlite3 *db, ChunkStore *cs, ProllyHash *pHash){
  ProllyHash empty;
  u64 nonce[2];
  char zMessage[96];
  sqlite3_randomness(sizeof(nonce),nonce);
  sqlite3_snprintf(sizeof(zMessage),zMessage,
      "Initialize data repository (%016llx%016llx)",nonce[0],nonce[1]);
  memset(&empty,0,sizeof(empty));
  return doltliteCreateAndStoreCommitOnStore(db,cs,&empty,&empty,
      zMessage,0,0,0,0,0,0,pHash);
}

static int storeNeedsSeed(
  ChunkStore *cs,
  const char *zBranch,
  int *pnBranches,
  int *pbNeedsSeed
){
  ProllyHash tip;
  int nBranches = refsTableBranchCount(&cs->refs);
  *pbNeedsSeed = 0;
  if( pnBranches ) *pnBranches = nBranches;
  if( nBranches>1 ) return SQLITE_OK;
  if( nBranches>0 ){
    int rc = chunkStoreFindBranch(cs, zBranch, &tip);
    if( rc!=SQLITE_OK || !prollyHashIsEmpty(&tip) ){
      return rc==SQLITE_NOTFOUND ? SQLITE_OK : rc;
    }
  }
  *pbNeedsSeed = 1;
  return SQLITE_OK;
}

int doltliteSeedStoreIfNeeded(
  sqlite3 *db,
  ChunkStore *cs,
  const char *zBranch,
  ProllyHash *pSeedHash,
  int *pSeeded
){
  int nBranches = 0;
  int needsSeed = 0;
  int rc;

  *pSeeded = 0;
  if( cs->readOnly ) return SQLITE_OK;
  rc = storeNeedsSeed(cs, zBranch, &nBranches, &needsSeed);
  if( rc!=SQLITE_OK || !needsSeed ) return rc;
  rc = chunkStoreLockAndRefresh(cs);
  if( rc!=SQLITE_OK ) return rc;

  rc = storeNeedsSeed(cs, zBranch, &nBranches, &needsSeed);
  if( rc!=SQLITE_OK || !needsSeed ){
    chunkStoreUnlock(cs);
    return rc;
  }

  rc = doltliteCreateSeedCommit(db,cs,pSeedHash);
  if( rc==SQLITE_OK ){
    if( nBranches==0 ){
      rc = chunkStoreAddBranch(cs, zBranch, pSeedHash);
      if( rc==SQLITE_OK ) rc = chunkStoreSetDefaultBranch(cs, zBranch);
    }else{
      rc = chunkStoreUpdateBranch(cs, zBranch, pSeedHash);
    }
  }
  if( rc==SQLITE_OK ) rc = chunkStoreSerializeRefs(cs);
  if( rc==SQLITE_OK ) rc = chunkStoreCommit(cs);
  if( rc==SQLITE_OK ){
    *pSeeded = 1;
  }else{
    chunkStoreRollback(cs);
  }
  chunkStoreUnlock(cs);
  return rc;
}

/* Advance the branch tip and persist. CAS leaves bSwitchBeforePersist
** clear so SwitchCatalog cannot drop lockDepth between confirm and commit. */
static int doltliteAdvanceBranchWithState(
  sqlite3 *db,
  const ProllyHash *pNewHead,
  const ProllyHash *pCatalogHash,
  const ProllyHash *pWorkingCatHash,
  DoltliteTxnState *pSaved,
  int bSwitchBeforePersist
){
  ChunkStore *cs;
  const char *branch;
  int rc;
  assert( db!=0 && pNewHead!=0 && pCatalogHash!=0 );
  cs = doltliteGetChunkStore(db);
  assert( cs!=0 );
  branch = doltliteGetSessionBranch(db);
  assert( branch!=0 && branch[0]!=0 );

  if( refsTableBranchCount(&cs->refs)==0 ){
    rc = chunkStoreAddBranch(cs, branch, pNewHead);
    if( rc==SQLITE_OK ){
      rc = chunkStoreSetDefaultBranch(cs, branch);
    }
  }else{
    rc = chunkStoreUpdateBranch(cs, branch, pNewHead);
  }
  if( rc!=SQLITE_OK ){
    return doltliteRestoreTxnStateOnFailure(db, pSaved, rc);
  }

  doltliteSetSessionHead(db, pNewHead);
  rc = doltliteSetSessionStaged(db, pCatalogHash);
  if( rc!=SQLITE_OK ){
    return doltliteRestoreTxnStateOnFailure(db, pSaved, rc);
  }
  if( bSwitchBeforePersist ){
    if( pWorkingCatHash && !prollyHashIsEmpty(pWorkingCatHash) ){
      rc = doltliteSwitchCatalog(db, pWorkingCatHash);
    }else{
      rc = doltliteSwitchCatalog(db, pCatalogHash);
    }
    if( rc!=SQLITE_OK ){
      return doltliteRestoreTxnStateOnFailure(db, pSaved, rc);
    }
  }

  /* A null working catalog used to flush the live session here, but the
  ** head confirm can have reloaded that session from a peer's freshly
  ** written working set: the persist then binds the peer's content to the
  ** new head and the staleness gate waves it through. Advancing with no
  ** explicit working catalog means the working set IS the new catalog. */
  rc = doltliteCommitWorkingSetWithHash(
      db, pWorkingCatHash ? pWorkingCatHash : pCatalogHash);
  if( rc!=SQLITE_OK ){
    return doltliteRestoreTxnStateOnFailure(db, pSaved, rc);
  }

  doltliteTxnStateClear(pSaved);
  return SQLITE_OK;
}

int doltliteAdvanceBranch(
  sqlite3 *db,
  const ProllyHash *pNewHead,
  const ProllyHash *pCatalogHash,
  const ProllyHash *pWorkingCatHash
){
  DoltliteTxnState saved;
  int rc;

  rc = doltliteSaveTxnState(db, &saved);
  if( rc!=SQLITE_OK ) return rc;
  return doltliteAdvanceBranchWithState(
      db, pNewHead, pCatalogHash, pWorkingCatHash, &saved, 1);
}

void doltliteGetSessionWorkingSetBasis(sqlite3 *db, ProllyHash *pHash){
  ChunkStore *cs = doltliteGetChunkStore(db);
  if( !cs ){
    memset(pHash, 0, sizeof(ProllyHash));
    return;
  }
  chunkStoreGetWorkingSetBasis(cs, doltliteGetSessionBranch(db), pHash);
}

/* The command replaces the working set it checked clean; a peer write since
** then is not in the replacement and would be erased. Graph lock held. */
/* SQLITE_BUSY when zBranch's published working set is neither pExpected nor
** one this connection wrote itself. Graph lock held. */
int doltliteBranchWorkingSetUnmoved(
  ChunkStore *cs,
  const char *zBranch,
  const ProllyHash *pExpected
){
  ProllyHash wsNow;
  int haveNow = 0;
  int rc;
  if( !pExpected || !chunkStoreHasPeers(cs) ){
    return SQLITE_OK;
  }
  rc = chunkStoreReadPublishedBranchWorkingSet(cs, zBranch, &wsNow, &haveNow);
  if( rc==SQLITE_OK && haveNow
   && prollyHashCompare(&wsNow, pExpected)!=0
   && !chunkStoreWorkingSetSelfPublished(cs, zBranch, &wsNow)
   && !chunkStoreWorkingSetReplacedByBatch(cs, zBranch, &wsNow) ){
    rc = SQLITE_BUSY;
  }
  return rc;
}

int doltliteConfirmWorkingSet(
  sqlite3 *db,
  ChunkStore *cs,
  const ProllyHash *pExpectedWorkingSet
){
  int rc;
  /* A checkout in this write transaction left only our own refs. */
  if( doltliteTxnCheckoutOwnsGraphLock(db) ) return SQLITE_OK;
  rc = doltliteBranchWorkingSetUnmoved(
      cs, doltliteGetSessionBranch(db), pExpectedWorkingSet);
  if( rc!=SQLITE_OK ) doltliteInvalidateSessionWorkingState(db);
  return rc;
}

static int doltliteCompareAndAdvanceBranchImpl(
  sqlite3 *db,
  const ProllyHash *pExpectedHead,
  const ProllyHash *pExpectedWorkingSet,
  const ProllyHash *pNewHead,
  const ProllyHash *pCatalogHash,
  const ProllyHash *pWorkingCatHash,
  int bSwitchCatalog
){
  ChunkStore *cs = doltliteGetChunkStore(db);
  DoltliteTxnState saved;
  ProllyHash branchTip;
  int rc;
  if( !cs ) return SQLITE_ERROR;
  rc = doltliteSaveTxnState(db, &saved);
  if( rc!=SQLITE_OK ) return rc;
  rc = doltliteRefreshAndConfirmHead(db, cs, pExpectedHead);
  if( rc!=SQLITE_OK ){
    doltliteTxnStateClear(&saved);
    return rc;
  }
  PROLLY_ASSERT_STORE_GRAPH_LOCKED(cs);

  rc = doltliteConfirmWorkingSet(db, cs, pExpectedWorkingSet);
  if( rc!=SQLITE_OK ){
    chunkStoreUnlock(cs);
    doltliteTxnStateClear(&saved);
    return rc;
  }
  if( bSwitchCatalog ){
    rc = doltliteVcScanSwapCheck(db,
        pWorkingCatHash && !prollyHashIsEmpty(pWorkingCatHash)
            ? pWorkingCatHash : pCatalogHash);
    if( rc!=SQLITE_OK && rc!=SQLITE_DONE ){
      chunkStoreUnlock(cs);
      doltliteTxnStateClear(&saved);
      return rc;
    }
  }

  /* Persist the tip under the confirm lock without SwitchCatalog; lock-cycling
  ** SQL between confirm and commit can let a peer land and then be clobbered. */
  rc = doltliteAdvanceBranchWithState(
      db, pNewHead, pCatalogHash, pWorkingCatHash, &saved, 0);
  if( rc==SQLITE_OK ){
    /* The required commit sealed these refs while the graph lock stayed held. */
    rc = chunkStoreFindBranch(cs, doltliteGetSessionBranch(db), &branchTip);
    if( rc==SQLITE_NOTFOUND
     || (rc==SQLITE_OK && prollyHashCompare(&branchTip, pNewHead)!=0) ){
      rc = SQLITE_BUSY;
    }
  }
  PROLLY_ASSERT_STORE_GRAPH_LOCKED(cs);
  chunkStoreUnlock(cs);

  if( rc==SQLITE_OK && bSwitchCatalog ){
    const ProllyHash *pAdoptCat =
        pWorkingCatHash && !prollyHashIsEmpty(pWorkingCatHash)
            ? pWorkingCatHash : pCatalogHash;
    /* The tip and working set are durable, so a failed adopt is not a failed
    ** advance: reporting it would make the caller restore the pre-op session
    ** over the durable result. Reload from disk on next access instead. */
    if( doltliteSwitchCatalog(db, pAdoptCat)==SQLITE_OK ){
      doltliteAdoptRollbackBaseline(db, pAdoptCat);
    }else{
      doltliteInvalidateSessionWorkingState(db);
    }
  }
  return rc;
}

int doltliteCompareAndAdvanceBranch(
  sqlite3 *db,
  const ProllyHash *pExpectedHead,
  const ProllyHash *pExpectedWorkingSet,
  const ProllyHash *pNewHead,
  const ProllyHash *pCatalogHash,
  const ProllyHash *pWorkingCatHash
){
  return doltliteCompareAndAdvanceBranchImpl(
      db, pExpectedHead, pExpectedWorkingSet, pNewHead, pCatalogHash,
      pWorkingCatHash, 1);
}

int doltliteCompareAndAdvanceBranchCurrentCatalog(
  sqlite3 *db,
  const ProllyHash *pExpectedHead,
  const ProllyHash *pNewHead,
  const ProllyHash *pCatalogHash,
  const ProllyHash *pWorkingCatHash
){
  return doltliteCompareAndAdvanceBranchImpl(
      db, pExpectedHead, 0, pNewHead, pCatalogHash, pWorkingCatHash, 0);
}

int doltlitePersistOrSaveWorkingSetAs(sqlite3 *db, DoltliteVcTxnMode mode){
  nPersistCalls++;
  if( failPersistAtCall>0 && nPersistCalls==failPersistAtCall ){
    failPersistAtCall = 0;
    return SQLITE_IOERR;
  }
  if( mode==DOLTLITE_VC_TXN_AUTOCOMMIT_LIKE ){
    return doltlitePersistWorkingSet(db);
  }
  return doltliteSaveWorkingSet(db);
}

int doltlitePersistOrSaveWorkingSet(sqlite3 *db){
  return doltlitePersistOrSaveWorkingSetAs(db, doltliteVcTxnMode(db));
}

/* Close a private batch while the outer VC command keeps conflicts pending. */
int doltliteCommitInternalTxn(sqlite3 *db){
  int rc;
  db->nVcInternalCommit++;
  rc = sqlite3_exec(db, "COMMIT", 0, 0, 0);
  db->nVcInternalCommit--;
  return rc;
}

int doltliteDetectConstraintViolationsInTxn(
  sqlite3 *db,
  const ProllyHash *pAncCat,
  int *pnViolations,
  char **pzErr
){
  int vrc;
  int bOwnTxn = 0;

  *pnViolations = 0;
  *pzErr = 0;
  /* Detectors write while scanning. In autocommit that inner write
  ** commits and the next cursor has no txn; hold one across the pass. */
  if( db->autoCommit ){
    vrc = sqlite3_exec(db, "BEGIN", 0, 0, 0);
    bOwnTxn = !db->autoCommit;
    if( vrc!=SQLITE_OK ) return doltliteMergeAutocommitTxnEnd(db, bOwnTxn, vrc);
  }
  vrc = doltliteDetectConstraintViolationsFiltered(
      db, pAncCat, 0, 0, 1, 0, pnViolations, pzErr);
  if( bOwnTxn ) vrc = doltliteMergeAutocommitTxnEnd(db, 1, vrc);
  return vrc;
}

int doltliteIndexHasNonBinaryCollation(const Index *pIdx){
  int i;
  if( !pIdx || !pIdx->azColl ) return 0;
  for(i=0; i<pIdx->nKeyCol; i++){
    if( pIdx->azColl[i] && sqlite3_stricmp(pIdx->azColl[i], "BINARY")!=0 ){
      return 1;
    }
  }
  return 0;
}

static int doltliteTableHasRowConstraints(
  Table *pTab,
  int bIncludeFk,
  int bIncludePkCollation
){
  Index *pIdx;
  int i;
  if( !pTab ) return 0;
  if( (bIncludeFk && pTab->u.tab.pFKey)
   || pTab->pCheck
   || (pTab->tabFlags & TF_Strict)!=0 ){
    return 1;
  }
  for(i=0; i<pTab->nCol; i++){
    if( pTab->aCol[i].notNull ) return 1;
  }
  for(pIdx=pTab->pIndex; pIdx; pIdx=pIdx->pNext){
    if( IsUniqueIndex(pIdx)
     && (HasRowid(pTab) || !IsPrimaryKeyIndex(pIdx)
      || (bIncludePkCollation && doltliteIndexHasNonBinaryCollation(pIdx))) ){
      return 1;
    }
  }
  return 0;
}

static int schemaNeedsConstraintDetection(sqlite3 *db, int *pNeeds){
  HashElem *e;
  *pNeeds = 0;
  if( !db || db->nDb<1 ) return SQLITE_OK;
  if( !DbHasProperty(db, 0, DB_SchemaLoaded) ){
    char *zInitErr = 0;
    int rc;
    sqlite3BtreeEnterAll(db);
    rc = sqlite3Init(db, &zInitErr);
    sqlite3BtreeLeaveAll(db);
    sqlite3DbFree(db, zInitErr);
    if( rc!=SQLITE_OK ) return rc;
  }
  if( !db->aDb[0].pSchema ) return SQLITE_OK;
  for(e=sqliteHashFirst(&db->aDb[0].pSchema->tblHash); e; e=sqliteHashNext(e)){
    Table *p = (Table*)sqliteHashData(e);
    if( !IsOrdinaryTable(p) ) continue;
    if( sqlite3_strnicmp(p->zName, "sqlite_", 7)==0
     || sqlite3_strnicmp(p->zName, "dolt_", 5)==0 ) continue;
    if( doltliteTableHasRowConstraints(p, 1, 1) ){
      *pNeeds = 1;
      return SQLITE_OK;
    }
  }
  return SQLITE_OK;
}

static int doltliteDetectRowConstraintViolationsBatch(
  sqlite3 *db,
  const ProllyHash *pAncCatHash,
  const char **azTables,
  int nTables,
  int bIncludeFk,
  int bPersist,
  int bAllowMissingParent,
  int *pnViolations,
  char **pzErr
){
  int nFk = 0, nUnique = 0, nCheck = 0, nNotNull = 0, nStrict = 0;
  /* A caller that already opened a batch (dolt_verify_constraints, which
  ** drops the tables it re-scans into it first) commits or discards it
  ** itself, so the clear and the new findings land in one write. */
  int bOwnBatch = !doltliteConstraintViolationBatchActive(db);
  int rc = bOwnBatch ? doltliteConstraintViolationBatchBegin(db) : SQLITE_OK;

  if( rc==SQLITE_OK && bIncludeFk ){
    rc = doltliteDetectMergeFkViolations(db, pAncCatHash, pzErr, &nFk,
                                         azTables, nTables,
                                         bAllowMissingParent);
  }
  if( rc==SQLITE_OK ){
    rc = doltliteDetectMergeUniqueViolations(db, pAncCatHash, pzErr, &nUnique,
                                             azTables, nTables);
  }
  if( rc==SQLITE_OK ){
    rc = doltliteDetectMergeCheckViolations(db, pAncCatHash, pzErr, &nCheck,
                                            azTables, nTables);
  }
  if( rc==SQLITE_OK ){
    rc = doltliteDetectMergeNotNullViolations(db, pAncCatHash, pzErr, &nNotNull,
                                              azTables, nTables);
  }
  if( rc==SQLITE_OK ){
    rc = doltliteDetectMergeStrictViolations(db, pAncCatHash, pzErr, &nStrict,
                                             azTables, nTables);
  }
  if( bOwnBatch ){
    int erc = doltliteConstraintViolationBatchEnd(
        db, rc==SQLITE_OK && bPersist);
    if( rc==SQLITE_OK ) rc = erc;
  }
  if( rc==SQLITE_OK && pnViolations ){
    *pnViolations = nFk + nUnique + nCheck + nNotNull + nStrict;
  }
  return rc;
}

int doltliteDetectConstraintViolationsFiltered(
  sqlite3 *db,
  const ProllyHash *pAncCatHash,
  const char **azTables,
  int nTables,
  int bPersist,
  int bAllowMissingParent,
  int *pnViolations,
  char **pzErr
){
  char *zDetectErrMsg = 0;
  int rc;
  int needsDetection = 0;

  if( pzErr ) *pzErr = 0;

  rc = doltliteSqlHasRow(db,
      "SELECT 1 "
      "FROM main.sqlite_master "
      "WHERE (type='table' AND substr(lower(name),1,7)!='sqlite_' "
      "       AND substr(lower(name),1,5)!='dolt_' "
      "       AND sql IS NOT NULL "
      "       AND (instr(upper(sql), 'REFERENCES')>0 "
      "            OR instr(upper(sql), 'CHECK')>0 "
      "            OR instr(upper(sql), 'UNIQUE')>0 "
      "            OR instr(upper(sql), 'NOT NULL')>0 "
      "            OR instr(upper(sql), 'STRICT')>0)) "
      "   OR (type='index' AND sql IS NOT NULL "
      "       AND instr(upper(sql), 'CREATE UNIQUE INDEX')>0) "
      "LIMIT 1",
      &needsDetection);
  if( rc!=SQLITE_OK ) return rc;
  if( !needsDetection ){
    rc = schemaNeedsConstraintDetection(db, &needsDetection);
    if( rc!=SQLITE_OK ) return rc;
  }
  if( !needsDetection ){
    if( pnViolations ) *pnViolations = 0;
    return SQLITE_OK;
  }

  rc = doltliteDetectRowConstraintViolationsBatch(
      db, pAncCatHash, azTables, nTables, 1, bPersist, bAllowMissingParent,
      pnViolations, &zDetectErrMsg);
  if( pzErr ){
    *pzErr = zDetectErrMsg;
  }else{
    sqlite3_free(zDetectErrMsg);
  }
  return rc;
}

int doltliteSavepointIsTopLevelTxn(sqlite3 *db){
  assert( db!=0 );
  assert( db->nSavepoint>=0 );
  if( doltliteInAtomicCommand(db) ){
    return db->isTransactionSavepoint
        && doltliteAtomicCommandIsTopLevelSavepoint(db);
  }
  return db->pSavepoint!=0 && db->nSavepoint==0;
}

/* A top-level SAVEPOINT is the txn boundary; seal it like autocommit so
** later ROLLBACK TO cannot undo the VC op. */
/* Halt will not end a write started from a read-only SELECT. RollbackAll
** restores the txn snapshot and persists it, which wipes whatever the
** command already published. Commit the write so txn_state is NONE and the
** graph lock drops. An explicit BEGIN keeps the caller's txn. */
void doltliteFinishAutocommitWrite(sqlite3 *db){
  if( db->autoCommit && db->nDb>0 && db->aDb[0].pBt
   && sqlite3BtreeTxnState(db->aDb[0].pBt)==SQLITE_TXN_WRITE ){
    /* A commit that fails leaves the write transaction open; the next
    ** statement would commit it without the graph lock. */
    if( sqlite3BtreeCommit(db->aDb[0].pBt)!=SQLITE_OK ){
      sqlite3BtreeRollback(db->aDb[0].pBt, SQLITE_OK, 0);
    }
    sqlite3CloseSavepoints(db);
  }
}

/* Stored definitions keep their comments, which the schema loader accepts
** whatever SQLITE_DBCONFIG_ENABLE_COMMENTS says. */
int doltliteExecStoredSqlErr(sqlite3 *db, const char *zSql, char **pzErr){
  u64 saved = db->flags & SQLITE_Comments;
  int rc;
  db->flags |= SQLITE_Comments;
  rc = sqlite3_exec(db, zSql, 0, 0, pzErr);
  db->flags = (db->flags & ~(u64)SQLITE_Comments) | saved;
  return rc;
}

int doltliteExecStoredSql(sqlite3 *db, const char *zSql){
  return doltliteExecStoredSqlErr(db, zSql, 0);
}

int doltlitePrepareStoredSql(
  sqlite3 *db, const char *zSql, sqlite3_stmt **ppStmt
){
  u64 saved = db->flags & SQLITE_Comments;
  int rc;
  db->flags |= SQLITE_Comments;
  rc = sqlite3_prepare_v2(db, zSql, -1, ppStmt, 0);
  db->flags = (db->flags & ~(u64)SQLITE_Comments) | saved;
  return rc;
}

int doltliteVcSealTopLevelSavepointTxn(sqlite3 *db){
  if( doltliteSavepointIsTopLevelTxn(db) ){
    if( doltliteDeferJoinedCommandSealOnError(db) ) return SQLITE_OK;
    return sqlite3_exec(db, "COMMIT", 0, 0, 0);
  }
  return SQLITE_OK;
}

DoltliteVcTxnMode doltliteVcTxnMode(sqlite3 *db){
  if( db->autoCommit || doltliteSavepointIsTopLevelTxn(db) ){
    return DOLTLITE_VC_TXN_AUTOCOMMIT_LIKE;
  }
  if( doltliteCommandHasUserSavepoint(db) ){
    return DOLTLITE_VC_TXN_NESTED_SAVEPOINT;
  }
  return DOLTLITE_VC_TXN_PLAIN;
}

int doltliteVcSealActiveSavepoints(sqlite3 *db){
  int rc = SQLITE_OK;
  if( failNextVcSeal ){
    failNextVcSeal = 0;
    return SQLITE_ERROR;
  }
  if( doltliteDeferJoinedSavepointRelease(db) ) return SQLITE_OK;
  while( rc==SQLITE_OK && db->pSavepoint ){
    char *zSql = sqlite3_mprintf("RELEASE SAVEPOINT \"%w\"", db->pSavepoint->zName);
    if( !zSql ) return SQLITE_NOMEM;
    rc = sqlite3_exec(db, zSql, 0, 0, 0);
    sqlite3_free(zSql);
  }
  return rc;
}

/* End the enclosing SQL txn after a ref advance. Releasing savepoints
** alone leaves BEGIN open; ROLLBACK then splits HEAD from the data. */
int doltliteVcSealEnclosingTxn(sqlite3 *db){
  if( failNextVcSeal ){
    failNextVcSeal = 0;
    return SQLITE_ERROR;
  }
  if( doltliteDeferJoinedCommandSeal(db) ) return SQLITE_OK;
  if( db->autoCommit && !db->pSavepoint && doltliteInCommandTxn(db) ){
    return SQLITE_OK;
  }
  if( !db->autoCommit
   || sqlite3_txn_state(db, "main")!=SQLITE_TXN_NONE
   || db->pSavepoint ){
    return sqlite3_exec(db, "COMMIT", 0, 0, 0);
  }
  return SQLITE_OK;
}

/* A SAVEPOINT that opened the txn stands in for Dolt's autocommit, where the
** statement ends the txn anyway. Inside BEGIN, Dolt keeps the caller's
** savepoints across ref-only commands and failed commands. */
int doltliteVcSealAutocommitSavepoint(sqlite3 *db){
  if( doltliteSavepointIsTopLevelTxn(db) ){
    if( doltliteDeferJoinedCommandSealOnError(db) ) return SQLITE_OK;
    return doltliteVcSealActiveSavepoints(db);
  }
  return SQLITE_OK;
}

int doltliteVcSealSavepointError(sqlite3 *db){
  return doltliteVcSealAutocommitSavepoint(db);
}

void doltliteVcResultError(sqlite3_context *ctx, sqlite3 *db, const char *zMsg){
  (void)doltliteVcSealSavepointError(db);
  sqlite3_result_error(ctx, zMsg, -1);
}

/* The seal's internal COMMIT left its refusal on the connection; a result
** that only carries the code would read "0" or the generic code text. */
void doltliteVcResultSealError(sqlite3_context *ctx, sqlite3 *db, int rc){
  sqlite3_result_error(ctx,
      sqlite3_errcode(db)==rc ? sqlite3_errmsg(db) : sqlite3_errstr(rc), -1);
  sqlite3_result_error_code(ctx, rc);
}

/* For sites relaying a result code rather than reporting a usage error.
** The code goes on after the message so the message survives; NOTFOUND is an
** internal sentinel and SQLITE_ERROR is what a bare message already gives.
** Do not release savepoints. A restored merge failure must still leave the
** caller's ROLLBACK TO target in place. */
void doltliteVcResultErrorCode(
  sqlite3_context *ctx, sqlite3 *db, const char *zMsg, int rc
){
  (void)db;
  sqlite3_result_error(ctx, zMsg, -1);
  if( rc!=SQLITE_OK && rc!=SQLITE_ERROR && rc!=SQLITE_NOTFOUND ){
    sqlite3_result_error_code(ctx, rc);
  }
}

int doltliteVcSealBranchStyleTxn(sqlite3 *db){
  int rc;
  if( doltliteDeferJoinedCommandSeal(db) ) return SQLITE_OK;
  if( db->autoCommit ) return SQLITE_OK;
  if( db->pSavepoint ){
    rc = doltliteVcSealActiveSavepoints(db);
    if( rc!=SQLITE_OK ) return rc;
    /* Releasing savepoints leaves an enclosing BEGIN open; ROLLBACK would
    ** revert the working set while the ref already names the new branch. */
    if( db->autoCommit ) return SQLITE_OK;
  }
  rc = sqlite3_exec(db, "COMMIT", 0, 0, 0);
  if( rc!=SQLITE_OK ) return rc;
  rc = sqlite3_exec(db, "BEGIN", 0, 0, 0);
  if( rc==SQLITE_OK ) db->bVcReopenedTxn = 1;
  return rc;
}

int doltlitePrimeSchemaCache(sqlite3 *db){
  sqlite3_stmt *pStmt = 0;
  int rc = sqlite3_prepare_v2(
      db, "SELECT name FROM main.sqlite_master LIMIT 1", -1, &pStmt, 0);
  if( rc!=SQLITE_OK ) return rc;
  while( (rc = sqlite3_step(pStmt))==SQLITE_ROW ){}
  if( rc==SQLITE_DONE ) rc = SQLITE_OK;
  sqlite3_finalize(pStmt);
  return rc;
}

int doltliteVtabSetNotFoundError(
  sqlite3_vtab *pVtab,
  sqlite3 *db,
  int rc,
  const char *zFmt,
  ...
){
  int csRc;
  va_list ap;
  sqlite3_free(pVtab->zErrMsg);
  pVtab->zErrMsg = 0;
  csRc = doltliteVtabMapChunkSourceError(pVtab, db, rc, SQLITE_OK);
  if( csRc!=SQLITE_OK ) return csRc;
  va_start(ap, zFmt);
  pVtab->zErrMsg = sqlite3_vmprintf(zFmt, ap);
  va_end(ap);
  return pVtab->zErrMsg ? SQLITE_ERROR : SQLITE_NOMEM;
}

#endif
