#ifdef DOLTLITE_PROLLY

#include "sqliteInt.h"
#include "vdbeInt.h"
#include "prolly_hash.h"
#include "chunk_store.h"
#include "doltlite_internal.h"
#include "doltlite_cmd.h"
#include "doltlite_branch_int.h"
#include "prolly_btree_int.h"

#include <string.h>

void doltliteAuthShieldEnter(sqlite3 *db, DoltliteAuthShield *p){
  p->db = db;
  /* A connection may lower the limit for the SQL it is handed; the
  ** engine's own statements nest deeper than such a limit allows. */
  p->nExprDepth = db->aLimit[SQLITE_LIMIT_EXPR_DEPTH];
  db->aLimit[SQLITE_LIMIT_EXPR_DEPTH] = SQLITE_MAX_EXPR_DEPTH;
#ifndef SQLITE_OMIT_AUTHORIZATION
  p->xAuth = db->xAuth;
  db->xAuth = 0;
#endif
}

void doltliteAuthShieldLeave(DoltliteAuthShield *p){
  p->db->aLimit[SQLITE_LIMIT_EXPR_DEPTH] = p->nExprDepth;
#ifndef SQLITE_OMIT_AUTHORIZATION
  p->db->xAuth = p->xAuth;
#endif
}

static int doltliteBeginSessionRead(sqlite3 *db){
  if( db->autoCommit || !doltliteGetChunkStore(db) ) return SQLITE_OK;
  return sqlite3BtreeBeginTrans(db->aDb[0].pBt, 0, 0);
}

static void doltliteInvokeShieldedFunc(
  sqlite3_context *ctx,
  int argc,
  sqlite3_value **argv,
  int bRead
){
  sqlite3 *db = sqlite3_context_db_handle(ctx);
  void (*xFunc)(sqlite3_context*,int,sqlite3_value**) = sqlite3_user_data(ctx);
  DoltliteAuthShield shield;
  int rc;
  doltliteAuthShieldEnter(db, &shield);
  rc = bRead ? doltliteBeginSessionRead(db) : SQLITE_OK;
  if( rc==SQLITE_OK ){
    xFunc(ctx, argc, argv);
  }else{
    sqlite3_result_error_code(ctx, rc);
  }
  doltliteAuthShieldLeave(&shield);
  /* SQLITE_NOTFOUND is the store's internal "no such chunk"; one that escapes
  ** a command is a chunk the database should hold. A host chunk source may
  ** report NOTFOUND by contract. */
  if( ctx->isError==SQLITE_NOTFOUND
   && !doltliteChunkSourceActive(sqlite3_context_db_handle(ctx)) ){
    const char *zMsg = (const char*)sqlite3_value_text(ctx->pOut);
    if( !zMsg || strcmp(zMsg, sqlite3ErrStr(SQLITE_NOTFOUND))==0 ){
      sqlite3_result_error(ctx, sqlite3ErrStr(SQLITE_CORRUPT), -1);
    }
    sqlite3_result_error_code(ctx, SQLITE_CORRUPT);
  }
}

static void doltliteCommandFuncShield(
  sqlite3_context *ctx,
  int argc,
  sqlite3_value **argv
){
  sqlite3 *db = sqlite3_context_db_handle(ctx);
  doltliteInvokeShieldedFunc(ctx, argc, argv, db->pVcCommand==0);
}

void doltliteRegisterBuiltinScalarFunc(
  FuncDef *pDef,
  const char *zName,
  int nArg,
  int eTextRep,
  u32 extraInternalFlags,
  void (*xFunc)(sqlite3_context*,int,sqlite3_value**)
){
  u32 extraFlags = (u32)(eTextRep & (SQLITE_DETERMINISTIC|SQLITE_DIRECTONLY|
                                     SQLITE_SUBTYPE|SQLITE_INNOCUOUS|
                                     SQLITE_RESULT_SUBTYPE|SQLITE_SELFORDER1));
  extraFlags ^= SQLITE_FUNC_UNSAFE;
  memset(pDef, 0, sizeof(*pDef));
  pDef->nArg = (i16)nArg;
  pDef->funcFlags = SQLITE_FUNC_BUILTIN | (u32)(eTextRep & SQLITE_FUNC_ENCMASK)
                  | extraFlags | extraInternalFlags;
  pDef->xSFunc = xFunc;
  pDef->zName = zName;
  sqlite3InsertBuiltinFuncs(pDef, 1);
}

void doltliteRegisterBuiltinShieldedFunc(
  FuncDef *pDef,
  const char *zName,
  int nArg,
  int eTextRep,
  void (*xFunc)(sqlite3_context*,int,sqlite3_value**)
){
  u32 extraFlags = (u32)(eTextRep & (SQLITE_DETERMINISTIC|SQLITE_DIRECTONLY|
                                     SQLITE_SUBTYPE|SQLITE_INNOCUOUS|
                                     SQLITE_RESULT_SUBTYPE|SQLITE_SELFORDER1));
  extraFlags ^= SQLITE_FUNC_UNSAFE;
  memset(pDef, 0, sizeof(*pDef));
  pDef->nArg = (i16)nArg;
  pDef->funcFlags = SQLITE_FUNC_BUILTIN | (u32)(eTextRep & SQLITE_FUNC_ENCMASK)
                  | extraFlags;
  pDef->pUserData = (void*)xFunc;
  pDef->xSFunc = doltliteCommandFuncShield;
  pDef->zName = zName;
  sqlite3InsertBuiltinFuncs(pDef, 1);
}

int doltliteVcInterruptDeferred(sqlite3 *db, Vdbe *p){
  return db->nVcInterruptMask
      || (db->pVcCommand && db->pVcCommand->vcInstalled)
      || (p && p->vcInstalled);
}

void doltliteVcCommandInstalled(sqlite3 *db){
  if( db->pVcCommand && !db->nVcInterruptMask ){
    db->pVcCommand->vcInstalled = 1;
  }
}

typedef struct DoltliteSavedBaseline DoltliteSavedBaseline;
struct DoltliteSavedBaseline {
  ProllyHash committedCatalogHash;
  ProllyHash committedCatalogShape;
  DoltVcState committedVc;
  u32 committedAMeta[16];
};

static void cmdSaveBaseline(const Btree *p, DoltliteSavedBaseline *pOut){
  pOut->committedCatalogHash = p->committedCatalogHash;
  pOut->committedCatalogShape = p->committedCatalogShape;
  pOut->committedVc = p->committedVc;
  memcpy(pOut->committedAMeta, p->committedAMeta, sizeof(pOut->committedAMeta));
}

static void cmdRestoreBaseline(Btree *p, const DoltliteSavedBaseline *pIn){
  p->committedCatalogHash = pIn->committedCatalogHash;
  p->committedCatalogShape = pIn->committedCatalogShape;
  p->committedVc = pIn->committedVc;
  memcpy(p->committedAMeta, pIn->committedAMeta, sizeof(p->committedAMeta));
}

typedef struct AtomicJoinedCommand AtomicJoinedCommand;
struct AtomicJoinedCommand {
  DoltliteTxnState state;
  DoltliteSavedBaseline baseline;
  u8 bTopLevelSavepoint;
  u8 bUserSavepoint;
  u8 bReleaseSavepoints;
  u8 bSqlWrite;
  u8 bSealOnError;
  u8 bSealTopLevelOnError;
};

static int cmdExecShielded(sqlite3 *db, const char *zSql){
  DoltliteAuthShield shield;
  int rc;
  doltliteAuthShieldEnter(db, &shield);
  rc = sqlite3_exec(db, zSql, 0, 0, 0);
  doltliteAuthShieldLeave(&shield);
  return rc;
}

static int cmdBeginAtomicJoined(Btree *p){
  AtomicJoinedCommand *s;
  sqlite3 *db = p->db;
  ChunkStore *cs = p->pBt->pStore;
  ProllyHash tip;
  int found = 0;
  int rc;
  if( !cs->isMemory && !cs->isBuffer ){
    rc = chunkStoreReadDiskBranchTip(cs, doltliteGetSessionBranch(db),
                                    &tip, &found);
    if( rc!=SQLITE_OK ) return rc;
    if( !found && cs->refs.nBranches>0 ) return SQLITE_DONE;
  }
  rc = sqlite3BtreeBeginTrans(p, 0, 0);
  if( rc!=SQLITE_OK ) return rc;
  s = sqlite3_malloc64(sizeof(*s));
  if( !s ) return SQLITE_NOMEM;
  memset(s, 0, sizeof(*s));
  s->bTopLevelSavepoint = doltliteSavepointIsTopLevelTxn(db);
  s->bUserSavepoint = db->pSavepoint!=0;
  s->bSqlWrite = p->inTrans==TRANS_WRITE;
  /* Opening the savepoint makes a virtual table write out what it buffered
  ** for earlier statements. The saved state must hold those rows, or a
  ** failed command would restore a catalog without them. */
  db->nVcInterruptMask++;
  rc = cmdExecShielded(db, "SAVEPOINT doltlite_command");
  db->nVcInterruptMask--;
  if( rc!=SQLITE_OK ){
    sqlite3_free(s);
    return rc;
  }
  {
    DoltliteAuthShield shield;
    doltliteAuthShieldEnter(db, &shield);
    rc = doltliteSaveTxnState(db, &s->state);
    doltliteAuthShieldLeave(&shield);
  }
  if( rc!=SQLITE_OK ){
    db->nVcInterruptMask++;
    (void)cmdExecShielded(db, "RELEASE doltlite_command");
    db->nVcInterruptMask--;
    doltliteTxnStateClear(&s->state);
    sqlite3_free(s);
    return rc;
  }
  if( !s->bSqlWrite ){
    btreeStoreCommittedFromCurrent(p, &s->state.sessionCatalogHash);
  }
  cmdSaveBaseline(p, &s->baseline);
  p->pAtomicCommand = s;
  p->bAtomicCommandSeal = 0;
  p->bCommandTxn = 1;
  p->bCommandWritesRows = 0;
  p->bCommandKeep = 0;
  p->nCommandBranchInstall = p->nBranchInstall;
  p->pBt->pStore->bDeferPublish = 1;
  p->pBt->pStore->bPublishDeferred = 0;
  return SQLITE_OK;
}

int doltliteDeferJoinedCommandSeal(sqlite3 *db){
  Btree *p = db->nDb>0 ? db->aDb[0].pBt : 0;
  if( !p || !p->pAtomicCommand ) return 0;
  p->bAtomicCommandSeal = 1;
  return 1;
}

int doltliteDeferJoinedCommandSealOnError(sqlite3 *db){
  Btree *p = db->nDb>0 ? db->aDb[0].pBt : 0;
  if( !p || !p->pAtomicCommand ) return 0;
  ((AtomicJoinedCommand*)p->pAtomicCommand)->bSealTopLevelOnError = 1;
  return 1;
}

int doltlitePrepareJoinedCommit(sqlite3 *db){
  Btree *p = db->nDb>0 ? db->aDb[0].pBt : 0;
  int rc = SQLITE_OK;
  if( !p || !p->pAtomicCommand ) return SQLITE_DONE;
  if( p->inTrans==TRANS_READ ){
    rc = sqlite3BtreeCommit(p);
    if( rc==SQLITE_OK ) rc = doltliteReloadSessionWorkingState(db);
    if( rc==SQLITE_OK ) rc = sqlite3BtreeBeginTrans(p, 0, 0);
  }
  if( rc==SQLITE_OK ){
    p->bAtomicCommandSeal = 1;
    ((AtomicJoinedCommand*)p->pAtomicCommand)->bSealOnError = 1;
  }
  return rc;
}

void doltliteKeepJoinedTxnOnError(sqlite3 *db){
  Btree *p = db->aDb[0].pBt;
  if( p && p->pAtomicCommand ){
    ((AtomicJoinedCommand*)p->pAtomicCommand)->bSealOnError = 0;
  }
}

int doltliteInAtomicCommand(sqlite3 *db){
  Btree *p = db->nDb>0 ? db->aDb[0].pBt : 0;
  return p && p->pAtomicCommand;
}

int doltliteAtomicCommandIsTopLevelSavepoint(sqlite3 *db){
  Btree *p = db->nDb>0 ? db->aDb[0].pBt : 0;
  return p && p->pAtomicCommand
      && ((AtomicJoinedCommand*)p->pAtomicCommand)->bTopLevelSavepoint;
}

void *doltliteSaveRollbackBaseline(sqlite3 *db){
  Btree *p = db && db->nDb>0 ? db->aDb[0].pBt : 0;
  DoltliteSavedBaseline *s;
  if( !p ) return 0;
  s = sqlite3_malloc64(sizeof(*s));
  if( !s ) return 0;
  cmdSaveBaseline(p, s);
  return s;
}

void doltliteRestoreRollbackBaseline(sqlite3 *db, void *pSaved){
  Btree *p = db && db->nDb>0 ? db->aDb[0].pBt : 0;
  DoltliteSavedBaseline *s = (DoltliteSavedBaseline*)pSaved;
  if( !s ) return;
  if( p ) cmdRestoreBaseline(p, s);
  sqlite3_free(s);
}

int doltliteCommandHasUserSavepoint(sqlite3 *db){
  Btree *p = db->nDb>0 ? db->aDb[0].pBt : 0;
  if( p && p->pAtomicCommand ){
    return ((AtomicJoinedCommand*)p->pAtomicCommand)->bUserSavepoint;
  }
  return db->pSavepoint!=0;
}

int doltliteDeferJoinedSavepointRelease(sqlite3 *db){
  Btree *p = db->nDb>0 ? db->aDb[0].pBt : 0;
  if( !p || !p->pAtomicCommand ) return 0;
  ((AtomicJoinedCommand*)p->pAtomicCommand)->bReleaseSavepoints = 1;
  return 1;
}

static int cmdHasSqlWrite(sqlite3 *db){
  int i;
  for(i=0; i<db->nDb; i++){
    if( sqlite3BtreeTxnState(db->aDb[i].pBt)==SQLITE_TXN_WRITE ) return 1;
  }
  return 0;
}

/* What COMMIT would refuse besides the commit hook, checked before a
** command makes anything durable. */
static int cmdCommitRefusal(sqlite3_context *ctx){
  sqlite3 *db = sqlite3_context_db_handle(ctx);
  int nFileWrite = 0;
  int hasDoltliteWrite = 0;
  int i;
  if( sqlite3VdbeCheckFkDeferred(ctx->pVdbe)!=SQLITE_OK ){
    int rc = ctx->pVdbe->rc;
    sqlite3_result_error(ctx, ctx->pVdbe->zErrMsg, -1);
    sqlite3_result_error_code(ctx, rc);
    return rc;
  }
  for(i=0; i<db->nDb; i++){
    Btree *pWrite = db->aDb[i].pBt;
    if( i!=1 && pWrite && sqlite3BtreeTxnState(pWrite)==SQLITE_TXN_WRITE
     && !sqlite3PagerIsMemdb(sqlite3BtreePager(pWrite))
     && sqlite3BtreeGetFilename(pWrite)[0]
     && sqlite3BtreeHasPendingChanges(pWrite) ){
      int j;
      for(j=0; j<i; j++){
        Btree *pEarlier = db->aDb[j].pBt;
        if( sqlite3BtreeTxnState(pEarlier)==SQLITE_TXN_WRITE
         && doltliteBtreeSameStore(pEarlier,pWrite)
         && sqlite3BtreeHasPendingChanges(pEarlier) ) break;
      }
      if( j==i ) nFileWrite++;
      hasDoltliteWrite |= sqlite3BtreeIsDoltliteFormat(pWrite);
    }
  }
  if( nFileWrite>1 && hasDoltliteWrite ){
    sqlite3_result_error(ctx,
        "atomic commit across multiple file-backed databases is not supported", -1);
    return SQLITE_ERROR;
  }
  return SQLITE_OK;
}

/* For a ref-only command that seals the caller's transaction with COMMIT
** after its refs are durable: refuse first whatever that COMMIT would.
** A hook that approves here is not asked again by the seal. */
int doltliteVcSealPrecheck(sqlite3_context *ctx, int *pbHookApproved){
  sqlite3 *db = sqlite3_context_db_handle(ctx);
  int rc;
  *pbHookApproved = 0;
  if( db->autoCommit ) return SQLITE_OK;
  rc = cmdCommitRefusal(ctx);
  if( rc!=SQLITE_OK ) return rc;
  if( !cmdHasSqlWrite(db) || !db->xCommitCallback ) return SQLITE_OK;
  if( db->xCommitCallback(db->pCommitArg) ){
    (void)cmdExecShielded(db, "ROLLBACK");
    sqlite3_result_error(ctx, sqlite3ErrStr(SQLITE_CONSTRAINT), -1);
    sqlite3_result_error_code(ctx, SQLITE_CONSTRAINT_COMMITHOOK);
    return SQLITE_CONSTRAINT_COMMITHOOK;
  }
  *pbHookApproved = 1;
  return SQLITE_OK;
}

static int cmdEndAtomicJoined(
  Btree *p,
  sqlite3_context *ctx,
  int *pbInstalled
){
  AtomicJoinedCommand *s = p->pAtomicCommand;
  BtShared *pBt = p->pBt;
  ChunkStore *cs = pBt->pStore;
  sqlite3 *db = p->db;
  sqlite3_stmt *commit = 0;
  void *preparedCatalog = 0;
  void *pSiblings = 0;
  ProllyHash catalog;
  int installed = 0;
  int vetoed = 0;
  int rc = SQLITE_OK;
  int restoreRc;
  int sealError = s && s->bSealOnError && ctx->isError==SQLITE_ERROR;
  if( pbInstalled ) *pbInstalled = 0;
  if( !s ) return SQLITE_OK;
  if( (!ctx->isError || sealError) && p->bAtomicCommandSeal ){
    rc = sqlite3VtabSync(db, ctx->pVdbe);
    if( rc==SQLITE_OK ) rc = cmdCommitRefusal(ctx);
    if( rc==SQLITE_OK && db->nVdbeWrite>0 ) rc = SQLITE_BUSY;
    if( rc==SQLITE_OK ){
      DoltliteAuthShield shield;
      doltliteAuthShieldEnter(db, &shield);
      rc = doltliteFlushCatalogToHash(db, &catalog);
      doltliteAuthShieldLeave(&shield);
    }
    if( rc==SQLITE_OK ) rc = doltliteSaveWorkingSetWithHash(db, &catalog);
    if( rc==SQLITE_OK ) rc = doltliteStageStoreSiblings(p, &pSiblings);
    if( rc==SQLITE_OK ) rc = chunkStoreSerializeRefs(cs);
    if( rc==SQLITE_OK ){
      rc = doltliteBtreePrepareJoinedCatalog(p, &catalog, &preparedCatalog);
    }
    if( rc==SQLITE_OK ){
      rc = sqlite3_prepare_v2(db, "COMMIT", -1, &commit, 0);
    }
    if( rc==SQLITE_OK
     && (s->bSqlWrite || p->bCommandWritesRows || cmdHasSqlWrite(db))
     && db->xCommitCallback
     && db->xCommitCallback(db->pCommitArg) ){
      rc = SQLITE_CONSTRAINT_COMMITHOOK;
      vetoed = 1;
    }
    if( rc==SQLITE_OK ){
      cs->bDeferPublish = 0;
      rc = chunkStoreCommitWithBusyHandler(cs, prollyInvokeBusyHandler, pBt);
      cs->bDeferPublish = 1;
      installed = rc==SQLITE_OK;
    }
    doltliteFinishStoreSiblings(p, pSiblings, installed);
    /* Before any rollback below: a sibling's rollback persists its working
    ** set with the head it holds, which must not be the unpublished one. */
    doltliteEndBranchCommits(db, installed);
    if( installed ){
      /* A published root cannot become a failed command during SQL cleanup. */
      (void)sqlite3_step(commit);
      sqlite3CloseSavepoints(db);
      db->autoCommit = 1;
      doltliteVcCommandInstalled(db);
    }
  }
  sqlite3_finalize(commit);
  /* A pending interrupt must not fail the command's own savepoint
  ** bookkeeping, or the savepoint outlives the command. */
  db->nVcInterruptMask++;
  if( !installed && ((ctx->isError && !p->bCommandKeep) || rc!=SQLITE_OK) ){
    DoltliteAuthShield shield;
    doltliteAuthShieldEnter(db, &shield);
    restoreRc = sqlite3_exec(db, "ROLLBACK TO doltlite_command", 0, 0, 0);
    if( restoreRc!=SQLITE_OK ) rc = restoreRc;
    restoreRc = doltliteRestoreTxnState(db, &s->state);
    if( restoreRc!=SQLITE_OK ) rc = restoreRc;
    doltliteAuthShieldLeave(&shield);
    cmdRestoreBaseline(p, &s->baseline);
  }
  if( !installed ){
    restoreRc = cmdExecShielded(db, "RELEASE doltlite_command");
    if( restoreRc!=SQLITE_OK ) rc = restoreRc;
  }
  db->nVcInterruptMask--;
  doltliteNestedTxnDrop(db);
  p->bCommandTxn = 0;
  p->pAtomicCommand = 0;
  cs->bDeferPublish = 0;
  cs->bPublishDeferred = 0;
  if( s->bReleaseSavepoints && !ctx->isError && rc==SQLITE_OK ){
    DoltliteAuthShield shield;
    doltliteAuthShieldEnter(db, &shield);
    rc = doltliteVcSealActiveSavepoints(db);
    doltliteAuthShieldLeave(&shield);
  }
  if( s->bSealTopLevelOnError && !installed && rc==SQLITE_OK
   && doltliteSavepointIsTopLevelTxn(db) ){
    int sealRc = cmdExecShielded(db, "COMMIT");
    if( sealRc!=SQLITE_OK ){
      int extRc = sqlite3_extended_errcode(db);
      if( (extRc&0xff)==(sealRc&0xff) ) sealRc = extRc;
      rc = sealRc;
      if( ctx->isError!=sealRc ){
        sqlite3_result_error(ctx, sqlite3_errmsg(db), -1);
        sqlite3_result_error_code(ctx, sealRc);
      }
    }
  }
  if( vetoed ) (void)cmdExecShielded(db, "ROLLBACK");
  doltliteTxnStateClear(&s->state);
  sqlite3_free(s);
  doltliteEndBranchCommits(db, installed);
  doltliteBtreeFinishJoinedCommand(p, installed ? &catalog : 0, preparedCatalog);
  if( sealError && rc!=SQLITE_OK && ctx->isError!=rc ){
    sqlite3_result_error(ctx, sqlite3ErrStr(rc), -1);
    sqlite3_result_error_code(ctx, rc);
  }
  if( pbInstalled ) *pbInstalled = installed;
  return rc;
}

int doltliteCheckpointCommand(sqlite3_context *context){
  sqlite3 *db = sqlite3_context_db_handle(context);
  Btree *p = db->aDb[0].pBt;
  ChunkStore *cs = doltliteGetChunkStore(db);
  int rc = doltliteLockAndRefreshBusy(db, cs);
  if( rc!=SQLITE_OK ) return rc;
  if( p->pAtomicCommand ){
    rc = cmdEndAtomicJoined(p, context, 0);
    if( rc==SQLITE_OK && context->isError ) rc = context->isError;
    if( rc==SQLITE_OK && db->autoCommit ) rc = cmdExecShielded(db, "BEGIN");
    if( rc==SQLITE_OK ) rc = cmdBeginAtomicJoined(p);
  }else if( p->bCommandTxn ){
    rc = doltliteBtreeEndCommandTxn(p, 0, 0);
    if( rc==SQLITE_OK ) rc = doltliteBtreeBeginCommandTxn(p, 1);
  }
  chunkStoreUnlock(cs);
  return rc==SQLITE_DONE ? SQLITE_OK : rc;
}

#define DOLTLITE_CMD_UNSCOPED 0
#define DOLTLITE_CMD_SCOPED   1
#define DOLTLITE_CMD_NOWAIT   2
#define DOLTLITE_CMD_ATOMIC   3

/* A missing branch, a command that needs no transaction, and a read-only
** database are reported by the command itself. A lock busy is not. */
static int cmdScopeBeginAbsorbed(Btree *pMain, int rc){
  if( rc==SQLITE_DONE || (rc&0xff)==SQLITE_READONLY ) return 1;
  return (rc&0xff)==SQLITE_BUSY
      && doltliteBtreeMissingWriteBranch(pMain)!=0;
}

/* Begin the write transaction a command runs in: its own in autocommit,
** or a hold on the graph lock while it runs in the caller's. A read-only
** command, or one on a peer-deleted branch, cannot begin one and reports
** its own refusal; *pbProbe says a no-wait command found the lock held. */
static int cmdScopeBegin(
  sqlite3 *db,
  int eScope,
  DoltliteCmdScope *pScope,
  int *pbProbe
){
  Btree *pMain = db->nDb>0 ? db->aDb[0].pBt : 0;
  ChunkStore *cs = doltliteGetChunkStore(db);
  int rc;
  memset(pScope, 0, sizeof(*pScope));
  if( pbProbe ) *pbProbe = 0;
  if( eScope==DOLTLITE_CMD_UNSCOPED || !pMain || !cs || doltliteIsDetached(db) ){
    return SQLITE_OK;
  }
  if( db->autoCommit && !db->pSavepoint ){
    rc = doltliteBtreeBeginCommandTxn(pMain, eScope!=DOLTLITE_CMD_NOWAIT);
    pScope->bScope = rc==SQLITE_OK;
    /* A no-wait command finds out whether it changes anything without the
    ** lock; one that does starts over in a transaction that waits. */
    if( (rc&0xff)==SQLITE_BUSY && !cmdScopeBeginAbsorbed(pMain, rc)
     && eScope==DOLTLITE_CMD_NOWAIT && pbProbe ){
      *pbProbe = 1;
      return SQLITE_OK;
    }
    if( cmdScopeBeginAbsorbed(pMain, rc) ) return SQLITE_OK;
    return rc;
  }
  rc = doltliteBtreeBeginJoinedCommand(pMain);
  if( rc==SQLITE_OK ){
    cs->bLockHoldOnly = 1;
    rc = doltliteLockAndRefreshBusy(db, cs);
    cs->bLockHoldOnly = 0;
    if( rc==SQLITE_OK ){
      cs->nOuterLockHold = 1;
    }else{
      doltliteBtreeEndJoinedCommand(pMain);
    }
  }
  pScope->bJoined = rc==SQLITE_OK;
  pScope->bInBegin = pScope->bJoined && !doltliteSavepointIsTopLevelTxn(db);
  if( pScope->bJoined
   && (eScope==DOLTLITE_CMD_ATOMIC || eScope==DOLTLITE_CMD_NOWAIT) ){
    rc = cmdBeginAtomicJoined(pMain);
    pScope->bAtomic = rc==SQLITE_OK;
    if( rc!=SQLITE_OK && rc!=SQLITE_DONE ){
      doltliteBtreeEndJoinedCommand(pMain);
      cs->nOuterLockHold = 0;
      chunkStoreUnlock(cs);
      pScope->bJoined = 0;
    }
  }
  if( rc==SQLITE_DONE || (rc&0xff)==SQLITE_READONLY ) return SQLITE_OK;
  return rc;
}

static void cmdScopeResultBeginError(sqlite3_context *ctx, int rc){
  sqlite3_result_error(ctx, (rc&0xff)==SQLITE_BUSY
      ? "database is busy: another connection holds the write lock"
      : sqlite3ErrStr(rc), -1);
  sqlite3_result_error_code(ctx, rc);
}

static void cmdScopeEnd(sqlite3_context *ctx, DoltliteCmdScope *pScope){
  sqlite3 *db = sqlite3_context_db_handle(ctx);
  Btree *pMain = db->nDb>0 ? db->aDb[0].pBt : 0;
  ChunkStore *cs = doltliteGetChunkStore(db);
  int bAtomicInstalled = 0;
  if( pScope->bAtomic && pMain ){
    int rc = cmdEndAtomicJoined(pMain, ctx, &bAtomicInstalled);
    if( rc!=SQLITE_OK && !ctx->isError ){
      sqlite3_result_error(ctx, sqlite3ErrStr(rc), -1);
      sqlite3_result_error_code(ctx, rc);
    }
  }
  if( pScope->bScope ){
    int rc = doltliteBtreeEndCommandTxn(pMain, ctx->isError!=0,
                                        ctx->pVdbe->vcInstalled);
    if( rc!=SQLITE_OK && !ctx->isError ){
      sqlite3_result_error(ctx, sqlite3ErrStr(rc), -1);
      sqlite3_result_error_code(ctx, rc);
    }
  }
  if( pScope->bJoined ){
    doltliteBtreeEndJoinedCommand(pMain);
    cs->nOuterLockHold = 0;
    chunkStoreUnlock(cs);
  }
  /* As in Dolt, a command that commits the caller's BEGIN leaves it in a
  ** new transaction: what follows still rolls back with ROLLBACK. Do not
  ** reopen a transaction when an error or commit-hook veto rolled it back. */
  if( pScope->bInBegin && db->autoCommit
   && (!ctx->isError || bAtomicInstalled) ){
    int rc = cmdExecShielded(db, "BEGIN");
    if( rc==SQLITE_OK ) db->bVcReopenedTxn = 1;
    if( rc!=SQLITE_OK && !ctx->isError ){
      sqlite3_result_error(ctx, sqlite3_errmsg(db), -1);
      sqlite3_result_error_code(ctx, rc);
    }
  }
  memset(pScope, 0, sizeof(*pScope));
}

/* For a command that does part of its work, such as a network transfer,
** without the lock: the rest runs as a scoped command would. */
int doltliteCommandScopeEnter(sqlite3_context *ctx, DoltliteCmdScope *pScope){
  sqlite3 *db = sqlite3_context_db_handle(ctx);
  int eScope = db->nVdbeWrite>0 ? DOLTLITE_CMD_SCOPED : DOLTLITE_CMD_ATOMIC;
  int rc;
  if( db->bVcNestedCommand ){
    memset(pScope, 0, sizeof(*pScope));
    return SQLITE_OK;
  }
  rc = cmdScopeBegin(db, eScope, pScope, 0);
  if( rc!=SQLITE_OK ) cmdScopeResultBeginError(ctx, rc);
  return rc;
}

void doltliteCommandScopeLeave(sqlite3_context *ctx, DoltliteCmdScope *pScope){
  cmdScopeEnd(ctx, pScope);
}

static void doltliteRunCommand(
  sqlite3_context *ctx,
  int argc,
  sqlite3_value **argv,
  int eScope
){
  sqlite3 *db = sqlite3_context_db_handle(ctx);
  Vdbe *pOuter = db->pVcCommand;
  Btree *pMain = db->nDb>0 ? db->aDb[0].pBt : 0;
  ChunkStore *cs = doltliteGetChunkStore(db);
  u8 bWasNested = db->bVcNestedCommand;
  DoltliteCmdScope scope;
  int bProbe = 0;
  int rcBegin;
  db->pVcCommand = ctx->pVdbe;
  db->bVcNestedCommand = pOuter!=0;
  rcBegin = cmdScopeBegin(db, pOuter ? DOLTLITE_CMD_UNSCOPED : eScope,
                          &scope, &bProbe);
  if( bProbe ){
    BusyHandler saved = db->busyHandler;
    db->busyHandler.xBusyHandler = 0;
    cs->bLockProbe = 1;
    cs->bLockProbeHit = 0;
    doltliteInvokeShieldedFunc(ctx, argc, argv, 1);
    cs->bLockProbe = 0;
    db->busyHandler = saved;
    if( cs->bLockProbeHit || (ctx->isError&0xff)==SQLITE_BUSY ){
      sqlite3_result_null(ctx);
      ctx->isError = 0;
      doltliteInvalidateSessionWorkingState(db);
      rcBegin = doltliteBtreeBeginCommandTxn(pMain, 1);
      scope.bScope = rcBegin==SQLITE_OK;
      bProbe = 0;
      /* Same absorbed results as the no-wait attempt. The branch may have
      ** been deleted while this retry waited for the lock. */
      if( cmdScopeBeginAbsorbed(pMain, rcBegin) ) rcBegin = SQLITE_OK;
    }
  }
  if( rcBegin!=SQLITE_OK ){
    cmdScopeResultBeginError(ctx, rcBegin);
    db->bVcNestedCommand = bWasNested;
    db->pVcCommand = pOuter;
    return;
  }
  if( !bProbe ) doltliteInvokeShieldedFunc(ctx, argc, argv, pOuter==0);
  cmdScopeEnd(ctx, &scope);
  if( !pOuter && pMain ) doltliteBtreeSyncPresence(pMain);
  if( !pOuter && pMain && pMain->bVcScanRefused ){
    pMain->bVcScanRefused = 0;
    if( ctx->isError ){
      char *zMsg = sqlite3_mprintf("cannot run %s while the same statement "
          "is reading a table it would replace", ctx->pFunc->zName);
      sqlite3_result_error(ctx, zMsg ? zMsg : sqlite3ErrStr(SQLITE_LOCKED), -1);
      sqlite3_result_error_code(ctx, SQLITE_LOCKED);
      sqlite3_free(zMsg);
    }
  }
  if( !ctx->isError ){
    doltliteVcCommandInstalled(db);
  }else if( !ctx->pVdbe->vcInstalled && AtomicLoad(&db->u1.isInterrupted) ){
    sqlite3_result_error_code(ctx, SQLITE_INTERRUPT);
  }
  /* A failed command abandons what it built; its stored hits must not
  ** refuse the next publish. */
  if( !pOuter && doltliteGetChunkStore(db) ){
    if( ctx->isError ) chunkStoreClearStoredHits(doltliteGetChunkStore(db));
    chunkStoreClearSourceCommits(doltliteGetChunkStore(db));
  }
  db->bVcNestedCommand = bWasNested;
  db->pVcCommand = pOuter;
}

static void doltliteCommandFunc(
  sqlite3_context *ctx,
  int argc,
  sqlite3_value **argv
){
  doltliteRunCommand(ctx, argc, argv, DOLTLITE_CMD_SCOPED);
}

static void doltliteNoWaitCommandFunc(
  sqlite3_context *ctx,
  int argc,
  sqlite3_value **argv
){
  doltliteRunCommand(ctx, argc, argv, DOLTLITE_CMD_NOWAIT);
}

static void doltliteAtomicCommandFunc(
  sqlite3_context *ctx,
  int argc,
  sqlite3_value **argv
){
  int eScope = DOLTLITE_CMD_ATOMIC;
  if( sqlite3_context_db_handle(ctx)->nVdbeWrite>0 ){
    eScope = DOLTLITE_CMD_SCOPED;
  }
  if( argc==1 && sqlite3_value_type(argv[0])==SQLITE_TEXT ){
    const char *z;
    int rc = doltliteValueText(argv[0], &z);
    if( rc!=SQLITE_OK ){
      sqlite3_result_error_code(ctx, rc);
      return;
    }
    if( z && strcmp(z, "--abort")==0 ) eScope = DOLTLITE_CMD_SCOPED;
  }
  doltliteRunCommand(ctx, argc, argv, eScope);
}

static void doltliteUnscopedCommandFunc(
  sqlite3_context *ctx,
  int argc,
  sqlite3_value **argv
){
  doltliteRunCommand(ctx, argc, argv, DOLTLITE_CMD_UNSCOPED);
}

static int doltliteNameIn(const char *zName, const char *const *azList, int n){
  int i;
  for(i=0; i<n; i++){
    if( sqlite3_stricmp(zName, azList[i])==0 ) return 1;
  }
  return 0;
}

/* Commands that move data over the network without holding the local lock,
** or need the lock free (gc), manage their own transactions. dolt_clean and
** dolt_reset may change nothing, and such a call must not wait on a peer. */
static int doltliteCommandScope(const char *zName){
  static const char *const azUnscoped[] = {
    "dolt_connect_branch", "dolt_config", "dolt_creds", "dolt_creds_new",
    "dolt_gc", "dolt_remote", "dolt_push", "dolt_fetch", "dolt_pull",
    "dolt_clone",
  };
  static const char *const azNoWait[] = { "dolt_clean", "dolt_reset" };
  static const char *const azAtomic[] = {
    "dolt_commit", "dolt_commit_all", "dolt_checkout",
    "dolt_merge", "dolt_cherry_pick", "dolt_revert",
  };
  if( doltliteNameIn(zName, azUnscoped, ArraySize(azUnscoped)) ){
    return DOLTLITE_CMD_UNSCOPED;
  }
  if( doltliteNameIn(zName, azNoWait, ArraySize(azNoWait)) ){
    return DOLTLITE_CMD_NOWAIT;
  }
  if( doltliteNameIn(zName, azAtomic, ArraySize(azAtomic)) ){
    return DOLTLITE_CMD_ATOMIC;
  }
  return DOLTLITE_CMD_SCOPED;
}

void doltliteRegisterBuiltinCommandFunc(
  FuncDef *pDef,
  const char *zName,
  int nArg,
  void (*xFunc)(sqlite3_context*,int,sqlite3_value**)
){
  int eScope = doltliteCommandScope(zName);
  u32 flags = SQLITE_FUNC_BUILTIN | SQLITE_UTF8 | SQLITE_DIRECTONLY
            | SQLITE_FUNC_UNSAFE;
  if( sqlite3_stricmp(zName, "dolt_merge")==0 ) flags |= SQLITE_RESULT_SUBTYPE;
  memset(pDef, 0, sizeof(*pDef));
  pDef->nArg = (i16)nArg;
  pDef->funcFlags = flags;
  pDef->pUserData = (void*)xFunc;
  pDef->xSFunc = eScope==DOLTLITE_CMD_UNSCOPED ? doltliteUnscopedCommandFunc
               : eScope==DOLTLITE_CMD_NOWAIT ? doltliteNoWaitCommandFunc
               : eScope==DOLTLITE_CMD_ATOMIC ? doltliteAtomicCommandFunc
               : doltliteCommandFunc;
  pDef->zName = zName;
  sqlite3InsertBuiltinFuncs(pDef, 1);
}

/* Every method of a version-control virtual table runs internal SQL on the
** connection that registered it, so the whole module is shielded. Modules
** are per connection, and SQLite points each constructed vtab at the
** registered module, which is how a method finds its inner module. */
typedef struct ShieldedModule ShieldedModule;
struct ShieldedModule {
  sqlite3_module mod;
  const sqlite3_module *pInner;
  void *pAux;
  sqlite3 *db;
  Module *pAltMod;
};

#define SM_VTAB(pVtab) ((ShieldedModule*)(pVtab)->pModule)
#define SM_CUR(pCur) SM_VTAB((pCur)->pVtab)
#define SM_ENTER(p) DoltliteAuthShield shield; doltliteAuthShieldEnter((p)->db, &shield)
#define SM_LEAVE() doltliteAuthShieldLeave(&shield)

#define SM_DEFINE_CONNECT(fn, method) \
static int fn(sqlite3 *db, void *pAux, int argc, const char *const*argv, \
              sqlite3_vtab **ppVtab, char **pzErr){ \
  ShieldedModule *p = (ShieldedModule*)pAux; \
  int rc; \
  SM_ENTER(p); \
  rc = p->pInner->method(db, p->pAux, argc, argv, ppVtab, pzErr); \
  SM_LEAVE(); \
  return rc; \
}

#define SM_DEFINE_VTAB(fn, method, params, args) \
static int fn params { \
  ShieldedModule *p = SM_VTAB(pVtab); \
  int rc; \
  SM_ENTER(p); \
  rc = p->pInner->method args; \
  SM_LEAVE(); \
  return rc; \
}

#define SM_DEFINE_VTAB_READ(fn, method, params, args) \
static int fn params { \
  ShieldedModule *p = SM_VTAB(pVtab); \
  int rc; \
  SM_ENTER(p); \
  rc = p->db->pVcCommand ? SQLITE_OK : doltliteBeginSessionRead(p->db); \
  if( rc==SQLITE_OK ) rc = p->pInner->method args; \
  SM_LEAVE(); \
  return rc; \
}

#define SM_DEFINE_CUR(fn, method, params, args) \
static int fn params { \
  ShieldedModule *p = SM_CUR(pCur); \
  int rc; \
  SM_ENTER(p); \
  rc = p->pInner->method args; \
  SM_LEAVE(); \
  return rc; \
}

SM_DEFINE_CONNECT(smCreate, xCreate)
SM_DEFINE_CONNECT(smConnect, xConnect)
SM_DEFINE_VTAB(smBestIndex, xBestIndex,
    (sqlite3_vtab *pVtab, sqlite3_index_info *pInfo), (pVtab, pInfo))
SM_DEFINE_VTAB(smDisconnect, xDisconnect, (sqlite3_vtab *pVtab), (pVtab))
SM_DEFINE_VTAB(smDestroy, xDestroy, (sqlite3_vtab *pVtab), (pVtab))
SM_DEFINE_VTAB_READ(smOpen, xOpen,
    (sqlite3_vtab *pVtab, sqlite3_vtab_cursor **ppCursor), (pVtab, ppCursor))
SM_DEFINE_CUR(smClose, xClose, (sqlite3_vtab_cursor *pCur), (pCur))
SM_DEFINE_CUR(smFilter, xFilter,
    (sqlite3_vtab_cursor *pCur, int idxNum, const char *idxStr,
     int argc, sqlite3_value **argv),
    (pCur, idxNum, idxStr, argc, argv))
SM_DEFINE_CUR(smNext, xNext, (sqlite3_vtab_cursor *pCur), (pCur))
SM_DEFINE_CUR(smEof, xEof, (sqlite3_vtab_cursor *pCur), (pCur))
SM_DEFINE_CUR(smColumn, xColumn,
    (sqlite3_vtab_cursor *pCur, sqlite3_context *ctx, int i), (pCur, ctx, i))
SM_DEFINE_CUR(smRowid, xRowid,
    (sqlite3_vtab_cursor *pCur, sqlite3_int64 *pRowid), (pCur, pRowid))
SM_DEFINE_VTAB_READ(smUpdate, xUpdate,
    (sqlite3_vtab *pVtab, int argc, sqlite3_value **argv,
     sqlite3_int64 *pRowid),
    (pVtab, argc, argv, pRowid))
SM_DEFINE_VTAB_READ(smBegin, xBegin, (sqlite3_vtab *pVtab), (pVtab))
SM_DEFINE_VTAB(smSync, xSync, (sqlite3_vtab *pVtab), (pVtab))
SM_DEFINE_VTAB(smCommit, xCommit, (sqlite3_vtab *pVtab), (pVtab))
SM_DEFINE_VTAB(smRollback, xRollback, (sqlite3_vtab *pVtab), (pVtab))
SM_DEFINE_VTAB(smFindFunction, xFindFunction,
    (sqlite3_vtab *pVtab, int nArg, const char *zName,
     void (**pxFunc)(sqlite3_context*,int,sqlite3_value**), void **ppArg),
    (pVtab, nArg, zName, pxFunc, ppArg))
SM_DEFINE_VTAB(smRename, xRename,
    (sqlite3_vtab *pVtab, const char *zNew), (pVtab, zNew))
SM_DEFINE_VTAB(smSavepoint, xSavepoint,
    (sqlite3_vtab *pVtab, int iSavepoint), (pVtab, iSavepoint))
SM_DEFINE_VTAB(smRelease, xRelease,
    (sqlite3_vtab *pVtab, int iSavepoint), (pVtab, iSavepoint))
SM_DEFINE_VTAB(smRollbackTo, xRollbackTo,
    (sqlite3_vtab *pVtab, int iSavepoint), (pVtab, iSavepoint))
SM_DEFINE_VTAB(smIntegrity, xIntegrity,
    (sqlite3_vtab *pVtab, const char *zSchema, const char *zTabName,
     int mFlags, char **pzErr),
    (pVtab, zSchema, zTabName, mFlags, pzErr))

#undef SM_DEFINE_CONNECT
#undef SM_DEFINE_VTAB
#undef SM_DEFINE_VTAB_READ
#undef SM_DEFINE_CUR

const sqlite3_module *doltliteShieldInner(Module *pMod){
  ShieldedModule *p;
  if( !pMod || !pMod->pModule || !pMod->pAux ) return 0;
  if( pMod->pModule->xConnect!=smConnect ) return 0;
  p = (ShieldedModule*)pMod->pAux;
  return p->pInner;
}

Module *doltliteShieldAltModule(Module *pMod){
  ShieldedModule *p;
  if( !pMod || !pMod->pModule || !pMod->pAux ) return 0;
  if( pMod->pModule->xConnect!=smConnect ) return 0;
  p = (ShieldedModule*)pMod->pAux;
  return p->pAltMod;
}

static void smFree(void *pArg){
  ShieldedModule *p = (ShieldedModule*)pArg;
  if( p->pAltMod ){
    sqlite3VtabEponymousTableClear(p->db, p->pAltMod);
    sqlite3VtabModuleUnref(p->db, p->pAltMod);
    p->pAltMod = 0;
  }
  sqlite3_free(p);
}

static void smInit(
  ShieldedModule *p,
  sqlite3 *db,
  const sqlite3_module *pInner,
  void *pAux
){
  sqlite3_module *m;
  memset(p, 0, sizeof(*p));
  p->pInner = pInner;
  p->pAux = pAux;
  p->db = db;
  m = &p->mod;
  m->iVersion = pInner->iVersion;
  /* xCreate==xConnect marks an eponymous module; keep that identity. */
  if( pInner->xCreate ){
    m->xCreate = pInner->xCreate==pInner->xConnect ? smConnect : smCreate;
  }
  if( pInner->xConnect ) m->xConnect = smConnect;
  if( pInner->xBestIndex ) m->xBestIndex = smBestIndex;
  if( pInner->xDisconnect ) m->xDisconnect = smDisconnect;
  if( pInner->xDestroy ){
    m->xDestroy = pInner->xDestroy==pInner->xDisconnect ? smDisconnect : smDestroy;
  }
  if( pInner->xOpen ) m->xOpen = smOpen;
  if( pInner->xClose ) m->xClose = smClose;
  if( pInner->xFilter ) m->xFilter = smFilter;
  if( pInner->xNext ) m->xNext = smNext;
  if( pInner->xEof ) m->xEof = smEof;
  if( pInner->xColumn ) m->xColumn = smColumn;
  if( pInner->xRowid ) m->xRowid = smRowid;
  if( pInner->xUpdate ) m->xUpdate = smUpdate;
  if( pInner->xBegin ) m->xBegin = smBegin;
  if( pInner->xSync ) m->xSync = smSync;
  if( pInner->xCommit ) m->xCommit = smCommit;
  if( pInner->xRollback ) m->xRollback = smRollback;
  if( pInner->xFindFunction ) m->xFindFunction = smFindFunction;
  if( pInner->xRename ) m->xRename = smRename;
  if( pInner->iVersion>=2 ){
    if( pInner->xSavepoint ) m->xSavepoint = smSavepoint;
    if( pInner->xRelease ) m->xRelease = smRelease;
    if( pInner->xRollbackTo ) m->xRollbackTo = smRollbackTo;
  }
  if( pInner->iVersion>=3 ) m->xShadowName = pInner->xShadowName;
  if( pInner->iVersion>=4 && pInner->xIntegrity ) m->xIntegrity = smIntegrity;
}

Module *doltliteShieldGetOrCreateAltModule(
  sqlite3 *db,
  Module *pMod,
  const sqlite3_module *pInner,
  void *pAux
){
  ShieldedModule *p;
  ShieldedModule *pAltShield;
  Module *pAlt;
  int nName;
  char *zCopy;

  if( !db || !pInner || !pMod || !pMod->pModule || !pMod->pAux
   || !pMod->zName || pMod->pModule->xConnect!=smConnect ){
    return 0;
  }
  p = (ShieldedModule*)pMod->pAux;
  if( p->pAltMod ) return p->pAltMod;

  pAltShield = sqlite3_malloc(sizeof(*pAltShield));
  if( !pAltShield ){
    sqlite3OomFault(db);
    return 0;
  }
  smInit(pAltShield, db, pInner, pAux);

  nName = sqlite3Strlen30(pMod->zName);
  pAlt = (Module*)sqlite3Malloc(sizeof(Module) + nName + 1);
  if( !pAlt ){
    sqlite3_free(pAltShield);
    sqlite3OomFault(db);
    return 0;
  }
  zCopy = (char*)(&pAlt[1]);
  memcpy(zCopy, pMod->zName, nName + 1);
  pAlt->zName = zCopy;
  pAlt->pModule = &pAltShield->mod;
  pAlt->pAux = pAltShield;
  pAlt->xDestroy = smFree;
  pAlt->pEpoTab = 0;
  pAlt->nRefModule = 1;
  p->pAltMod = pAlt;
  return pAlt;
}

int doltliteCreateShieldedModule(
  sqlite3 *db,
  const char *zName,
  const sqlite3_module *pInner,
  void *pAux
){
  ShieldedModule *p = sqlite3_malloc(sizeof(*p));
  if( !p ) return SQLITE_NOMEM;
  smInit(p, db, pInner, pAux);
  sqlite3_mutex_enter(db->mutex);
  if( sqlite3VtabCreateModule(db, zName, &p->mod, p, smFree)==0 ){
    sqlite3_free(p);
    sqlite3_mutex_leave(db->mutex);
    return SQLITE_NOMEM;
  }
  sqlite3_mutex_leave(db->mutex);
  return SQLITE_OK;
}

static void cmdResultOptionError(
  sqlite3_context *ctx,
  const char *zFmt,
  const char *zArg
){
  char *zErr = sqlite3_mprintf(zFmt, zArg ? zArg : "");
  if( zErr ){
    sqlite3_result_error(ctx, zErr, -1);
    sqlite3_free(zErr);
  }else{
    sqlite3_result_error_nomem(ctx);
  }
}

static DoltliteCmdOption *cmdFindLongOption(
  DoltliteCmdOption *aOption,
  int nOption,
  const char *zName,
  int nName
){
  int i;
  for(i=0; i<nOption; i++){
    if( aOption[i].zLong
     && sqlite3Strlen30(aOption[i].zLong)==nName
     && memcmp(aOption[i].zLong, zName, (size_t)nName)==0
    ){
      return &aOption[i];
    }
  }
  return 0;
}

static DoltliteCmdOption *cmdFindShortOption(
  DoltliteCmdOption *aOption,
  int nOption,
  char name
){
  int i;
  for(i=0; i<nOption; i++){
    if( aOption[i].shortName==name ) return &aOption[i];
  }
  return 0;
}

static int cmdValueText(
  sqlite3_context *ctx,
  sqlite3_value *pValue,
  const char **pzValue
){
  const char *zValue;
  int eType = sqlite3_value_type(pValue);
  int nValue;
  *pzValue = 0;
  zValue = (const char*)sqlite3_value_text(pValue);
  if( !zValue ){
    if( eType!=SQLITE_NULL ){
      sqlite3_result_error_nomem(ctx);
      return SQLITE_NOMEM;
    }
    return SQLITE_OK;
  }
  nValue = sqlite3_value_bytes(pValue);
  if( memchr(zValue, 0, (size_t)nValue) ){
    sqlite3_result_error(ctx,
        "command arguments may not contain NUL bytes", -1);
    return SQLITE_ERROR;
  }
  *pzValue = zValue;
  return SQLITE_OK;
}

static int cmdOptionAlreadyProvided(DoltliteCmdOption *pOption){
  if( pOption->pSeen && *pOption->pSeen ) return 1;
  if( pOption->pzValue && *pOption->pzValue ) return 1;
  return 0;
}

static int cmdSetOption(
  sqlite3_context *ctx,
  DoltliteCmdOption *pOption,
  const char *zOpt,
  const char *zAttached,
  int argc,
  sqlite3_value **argv,
  int *pI
){
  const char *zValue;
  int rc;
  if( cmdOptionAlreadyProvided(pOption) ){
    cmdResultOptionError(ctx, "error: multiple values provided for `%s'", zOpt);
    return SQLITE_ERROR;
  }
  if( pOption->eType==DOLTLITE_CMD_OPTION_FLAG ){
    if( pOption->pSeen ) *pOption->pSeen = 1;
    return SQLITE_OK;
  }
  if( pOption->eType==DOLTLITE_CMD_OPTION_OPTIONAL_VALUE ){
    zValue = zAttached;
    if( !zValue && *pI+1<argc ){
      rc = cmdValueText(ctx, argv[*pI+1], &zValue);
      if( rc!=SQLITE_OK ) return rc;
      if( zValue && zValue[0]=='-' ) zValue = 0;
      if( zValue ) ++*pI;
    }
    if( pOption->pSeen ) *pOption->pSeen = 1;
    if( pOption->pzValue ) *pOption->pzValue = zValue;
    return SQLITE_OK;
  }
  if( zAttached ){
    zValue = zAttached;
  }else if( *pI+1<argc ){
    rc = cmdValueText(ctx, argv[++*pI], &zValue);
    if( rc!=SQLITE_OK ) return rc;
  }else{
    zValue = 0;
  }
  if( !zValue ){
    cmdResultOptionError(ctx, "no value for option `%s'", zOpt);
    return SQLITE_ERROR;
  }
  if( pOption->pSeen ) *pOption->pSeen = 1;
  if( pOption->pzValue ) *pOption->pzValue = zValue;
  return SQLITE_OK;
}

void doltliteCmdArgsClear(DoltliteCmdArgs *pArgs){
  if( !pArgs ) return;
  sqlite3_free(pArgs->apPositional);
  sqlite3_free((void*)pArgs->azPositional);
  memset(pArgs, 0, sizeof(*pArgs));
}

int doltliteCmdParseArgs(
  sqlite3_context *ctx,
  int argc,
  sqlite3_value **argv,
  DoltliteCmdOption *aOption,
  int nOption,
  int flags,
  DoltliteCmdArgs *pArgs
){
  int endOptions = 0;
  int i;
  memset(pArgs, 0, sizeof(*pArgs));
  pArgs->iEndOptions = -1;
  for(i=0; i<nOption; i++){
    if( aOption[i].pSeen ) *aOption[i].pSeen = 0;
    if( aOption[i].pzValue ) *aOption[i].pzValue = 0;
  }
  if( argc>0 ){
    pArgs->apPositional = sqlite3_malloc64((sqlite3_uint64)argc * sizeof(*argv));
    pArgs->azPositional = sqlite3_malloc64(
        (sqlite3_uint64)argc * sizeof(*pArgs->azPositional));
    if( !pArgs->apPositional || !pArgs->azPositional ){
      doltliteCmdArgsClear(pArgs);
      sqlite3_result_error_nomem(ctx);
      return SQLITE_NOMEM;
    }
  }
  for(i=0; i<argc; i++){
    const char *zArg;
    DoltliteCmdOption *pOption = 0;
    int rc;
    rc = cmdValueText(ctx, argv[i], &zArg);
    if( rc!=SQLITE_OK ){
      doltliteCmdArgsClear(pArgs);
      return rc;
    }
    if( !zArg ){
      if( flags & DOLTLITE_CMD_PARSE_IGNORE_NULLS ) continue;
      sqlite3_result_error(ctx, "invalid empty argument", -1);
      doltliteCmdArgsClear(pArgs);
      return SQLITE_ERROR;
    }
    if( !endOptions && strcmp(zArg, "--")==0 ){
      endOptions = 1;
      pArgs->iEndOptions = pArgs->nPositional;
      continue;
    }
    if( !endOptions && zArg[0]=='-' && zArg[1]=='-' && zArg[2] ){
      const char *zName = zArg + 2;
      const char *zEquals = strchr(zName, '=');
      int nName = zEquals ? (int)(zEquals-zName) : sqlite3Strlen30(zName);
      pOption = cmdFindLongOption(aOption, nOption, zName, nName);
      if( !pOption || (zEquals && pOption->eType==DOLTLITE_CMD_OPTION_FLAG) ){
        cmdResultOptionError(ctx, "unknown option `%s`", zArg);
        doltliteCmdArgsClear(pArgs);
        return SQLITE_ERROR;
      }
      rc = cmdSetOption(ctx, pOption, pOption->zLong,
                        zEquals ? zEquals+1 : 0, argc, argv, &i);
      if( rc!=SQLITE_OK ){
        doltliteCmdArgsClear(pArgs);
        return rc;
      }
      continue;
    }
    if( !endOptions && zArg[0]=='-' && zArg[1] && zArg[1]!='-' ){
      int j;
      int nShort = (flags & DOLTLITE_CMD_PARSE_SHORT_GROUPS)
                 ? sqlite3Strlen30(zArg)-1 : 1;
      if( !(flags & DOLTLITE_CMD_PARSE_SHORT_GROUPS) && zArg[2] ){
        cmdResultOptionError(ctx, "unknown option `%s`", zArg);
        doltliteCmdArgsClear(pArgs);
        return SQLITE_ERROR;
      }
      for(j=1; j<=nShort; j++){
        char zOpt[2] = { zArg[j], 0 };
        pOption = cmdFindShortOption(aOption, nOption, zArg[j]);
        if( !pOption ){
          char zUnknown[3] = { '-', zArg[j], 0 };
          cmdResultOptionError(ctx, "unknown option `%s`", zUnknown);
          doltliteCmdArgsClear(pArgs);
          return SQLITE_ERROR;
        }
        rc = cmdSetOption(ctx, pOption,
            pOption->zLong ? pOption->zLong : zOpt,
            (pOption->eType!=DOLTLITE_CMD_OPTION_FLAG && zArg[j+1])
                ? zArg+j+1 : 0,
            argc, argv, &i);
        if( rc!=SQLITE_OK ){
          doltliteCmdArgsClear(pArgs);
          return rc;
        }
        if( pOption->eType==DOLTLITE_CMD_OPTION_VALUE ) break;
        if( pOption->eType==DOLTLITE_CMD_OPTION_OPTIONAL_VALUE && zArg[j+1] ){
          break;
        }
      }
      continue;
    }
    pArgs->apPositional[pArgs->nPositional] = argv[i];
    pArgs->azPositional[pArgs->nPositional++] = zArg;
  }
  return SQLITE_OK;
}

int doltliteCmdRejectDetached(sqlite3_context *ctx){
  sqlite3 *db = sqlite3_context_db_handle(ctx);
  if( !doltliteIsDetached(db) ) return 0;
  sqlite3_result_error(ctx,
      "this operation is not supported while in a detached head state", -1);
  return 1;
}

int doltliteCmdRejectReadOnly(sqlite3_context *ctx){
  sqlite3 *db = sqlite3_context_db_handle(ctx);
  ChunkStore *cs = doltliteGetChunkStore(db);
  if( !cs || !chunkStoreWriteRefused(cs) ) return 0;
  sqlite3_result_error_code(ctx, SQLITE_READONLY);
  return 1;
}

int doltliteCmdRejectInWriteStatement(sqlite3_context *ctx, const char *zVerb){
  sqlite3 *db = sqlite3_context_db_handle(ctx);
  char *zErr;
  if( db->nVdbeWrite<=0 ) return 0;
  zErr = sqlite3_mprintf("cannot %s while a write statement is active", zVerb);
  sqlite3_result_error(ctx, zErr ? zErr : "write statement is active", -1);
  sqlite3_free(zErr);
  return 1;
}

int doltliteCmdParseAuthor(
  sqlite3_context *ctx,
  const char *zAuthor,
  char **pzName,
  char **pzEmail
){
  const char *z = zAuthor;
  if( pzName ) *pzName = 0;
  if( pzEmail ) *pzEmail = 0;
  if( !z || !z[0] ){
    sqlite3_result_error(ctx, "Option 'author' requires a value", -1);
    return SQLITE_ERROR;
  }
  while( 1 ){
    const char *zEnd = strchr(z, ')');
    const char *zSep = 0;
    const char *p;
    char *zName;
    char *zEmail;
    int nEmail;
    int i;
    int j;
    if( !zEnd ) zEnd = z + strlen(z);
    for(p=z+1; p+2<zEnd; p++){
      if( p[0]==' ' && p[1]=='<' ) zSep = p;
    }
    if( zSep ){
      if( !pzName || !pzEmail ) return SQLITE_OK;
      zName = sqlite3_mprintf("%.*s", (int)(zSep-z), z);
      nEmail = (int)(zEnd-zSep-2);
      zEmail = sqlite3_malloc64((sqlite3_uint64)nEmail+1);
      if( !zName || !zEmail ){
        sqlite3_free(zName);
        sqlite3_free(zEmail);
        sqlite3_result_error_nomem(ctx);
        return SQLITE_NOMEM;
      }
      for(i=0, j=0; i<nEmail; i++){
        if( zSep[i+2]!='>' ) zEmail[j++] = zSep[i+2];
      }
      zEmail[j] = 0;
      *pzName = zName;
      *pzEmail = zEmail;
      return SQLITE_OK;
    }
    if( !zEnd[0] ) break;
    z = zEnd + 1;
  }
  sqlite3_result_error(ctx,
    "Author not formatted correctly. Use 'Name <author@example.com>' format",
    -1);
  return SQLITE_ERROR;
}

int doltliteSessionBranchGone(sqlite3 *db){
  ChunkStore *cs;
  if( doltliteIsDetached(db) ) return 0;
  cs = doltliteGetChunkStore(db);
  return cs && cs->refs.nBranches>0
      && chunkStoreFindBranch(cs, doltliteGetSessionBranch(db), 0)==SQLITE_NOTFOUND;
}

void doltliteCmdResultWriteTxnError(sqlite3_context *ctx, sqlite3 *db, int rc){
  const char *zBranch = doltliteBtreeMissingWriteBranch(db->aDb[0].pBt);
  if( !zBranch && (rc&0xff)==SQLITE_BUSY && doltliteSessionBranchGone(db) ){
    zBranch = doltliteGetSessionBranch(db);
  }
  if( zBranch ){
    char *zErr = sqlite3_mprintf(
        "cannot write: branch '%s' no longer exists", zBranch);
    if( !zErr ){
      sqlite3_result_error_nomem(ctx);
      return;
    }
    sqlite3_result_error(ctx, zErr, -1);
    sqlite3_free(zErr);
  }else{
    sqlite3_result_error(ctx, sqlite3_errstr(rc), -1);
  }
  sqlite3_result_error_code(ctx, rc);
}

void doltliteCmdResultBranchBusyOrGone(
  sqlite3_context *ctx, sqlite3 *db, const char *zOp
){
  if( db && db->nDb>0
   && (doltliteBtreeMissingWriteBranch(db->aDb[0].pBt)
       || doltliteSessionBranchGone(db)) ){
    doltliteCmdResultWriteTxnError(ctx, db, SQLITE_BUSY);
  }else{
    doltliteCmdResultPeerBranchBusy(ctx, zOp);
  }
}

void doltliteCmdResultPeerBranchBusy(sqlite3_context *ctx, const char *zOp){
  char *zErr = sqlite3_mprintf(
    "%s conflict: another connection committed to this branch. "
    "Please retry your transaction.",
    zOp ? zOp : "branch");
  if( zErr ){
    sqlite3_result_error(ctx, zErr, -1);
    sqlite3_free(zErr);
    /* The message says to retry. A bare sqlite3_result_error is rc=1, which
    ** a BUSY retry loop treats as a hard failure. */
    sqlite3_result_error_code(ctx, SQLITE_BUSY);
  }else{
    sqlite3_result_error_nomem(ctx);
  }
}

static int markPendingReplayIfNotMerging(sqlite3 *db){
  u8 isMerging = 0;
  doltliteGetSessionMergeState(db, &isMerging, 0, 0);
  if( isMerging ) return SQLITE_OK;
  return doltliteSetSessionPendingReplayCommit(db, 1);
}

static int persistPendingAndError(
  sqlite3 *db,
  sqlite3_context *ctx,
  int bRegisterConflicts,
  const char *zMsg
){
  int rc;
  if( bRegisterConflicts ){
    rc = doltliteRegisterConflictTables(db);
    if( rc!=SQLITE_OK ) return rc;
  }
  rc = doltlitePersistOrSaveWorkingSet(db);
  if( rc!=SQLITE_OK ) return rc;
  rc = markPendingReplayIfNotMerging(db);
  if( rc!=SQLITE_OK ) return rc;
  sqlite3_result_error(ctx, zMsg, -1);
  return SQLITE_OK;
}

static int cmdReportProblems(
  sqlite3 *db,
  sqlite3_context *ctx,
  int nConflicts,
  int bHasViolations,
  const char *zOp
){
  char msg[384];
  const char *zLabel = zOp ? zOp : "Operation";
  if( nConflicts>0 && bHasViolations ){
    sqlite3_snprintf(sizeof(msg), msg,
      "%s has %d conflict(s) and constraint violations. Resolve "
      "dolt_conflicts and dolt_constraint_violations, then commit with "
      "dolt_commit.",
      zLabel, nConflicts);
  }else if( bHasViolations ){
    sqlite3_snprintf(sizeof(msg), msg,
      "%s resulted in constraint violations. Resolve the rows in "
      "dolt_constraint_violations and then commit with dolt_commit.",
      zLabel);
  }else{
    sqlite3_snprintf(sizeof(msg), msg,
      "%s has %d conflict(s). Resolve and then commit with dolt_commit.",
      zLabel, nConflicts);
  }
  return persistPendingAndError(db, ctx, !bHasViolations || nConflicts>0, msg);
}

static int cmdFinishPlainAfterReport(
  sqlite3 *db,
  sqlite3_context *ctx,
  DoltliteTxnState *pSaved,
  int reportRc,
  int bSealOnPlain
){
  if( reportRc!=SQLITE_OK ){
    sqlite3_result_error_code(ctx,
        doltliteRestoreTxnStateOnFailure(db, pSaved, reportRc));
    return reportRc;
  }
  if( bSealOnPlain ){
    int rc = doltliteVcSealActiveSavepoints(db);
    if( rc!=SQLITE_OK ){
      sqlite3_result_error_code(ctx,
          doltliteRestoreTxnStateOnFailure(db, pSaved, rc));
      return rc;
    }
  }
  doltliteTxnStateClear(pSaved);
  doltliteCommandKeepEffects(db);
  return SQLITE_OK;
}

static int cmdRollbackAutocommitConflict(
  sqlite3 *db,
  DoltliteTxnState *pSaved
){
  int rc;
  sqlite3RollbackAll(db, SQLITE_OK);
  rc = doltliteRestoreTxnState(db, pSaved);
  /* Restore merge markers even if the catalog restore failed; pSaved is
  ** cleared below, and a leftover isMerging would block the next merge.
  ** Keep the first error. */
  {
    int rc2 = doltliteSetSessionMergeState(db, pSaved->sessionIsMerging,
                                          &pSaved->sessionMergeCommit,
                                          &pSaved->sessionConflictsCatalog);
    if( rc==SQLITE_OK ) rc = rc2;
    rc2 = doltliteSetSessionConstraintViolationsCatalog(
        db, &pSaved->sessionConstraintViolationsCatalog);
    if( rc==SQLITE_OK ) rc = rc2;
  }
  if( rc==SQLITE_OK ){
    rc = doltlitePersistWorkingSetWithHash(db, &pSaved->sessionCatalogHash);
    if( rc==SQLITE_OK ){
      doltliteAdoptRollbackBaseline(db, &pSaved->sessionCatalogHash);
    }
  }
  doltliteTxnStateClear(pSaved);
  return rc;
}

static int cmdRollbackAutocommitToSaved(
  sqlite3 *db,
  DoltliteTxnState *pSaved
){
  int rc;
  /* One durable write: persisting the catalog before the merge and
  ** violation state are restored would leave them paired on a crash. */
  rc = doltliteApplyHardReset(db, &pSaved->sessionCatalogHash);
  if( rc==SQLITE_OK ) rc = doltliteRestoreSessionFields(db, pSaved, 0);
  if( rc==SQLITE_OK ) rc = doltlitePersistWorkingSet(db);
  doltliteTxnStateClear(pSaved);
  return rc;
}

static int cmdFinishWithProblems(
  sqlite3 *db,
  sqlite3_context *ctx,
  DoltliteTxnState *pSaved,
  int nConflicts,
  int bHasViolations,
  const char *zOp,
  int bSealOnPlain,
  const char *zNestedMsg
){
  char msg[384];
  const char *zLabel = zOp ? zOp : "Operation";
  int mode = doltliteVcTxnMode(db);
  int rc;

  if( mode==DOLTLITE_VC_TXN_AUTOCOMMIT_LIKE ){
    if( doltliteSavepointIsTopLevelTxn(db) ){
      /* The saved catalog holds the top-level savepoint's own unflushed
      ** writes; RollbackAll would drop their chunks and persisting would
      ** make them durable inside a transaction that can still roll back. */
      rc = doltliteRestoreTxnStateOnFailure(db, pSaved, SQLITE_OK);
      if( rc==SQLITE_OK ) rc = doltliteVcSealTopLevelSavepointTxn(db);
    }else if( !bHasViolations ){
      rc = cmdRollbackAutocommitConflict(db, pSaved);
    }else{
      rc = cmdRollbackAutocommitToSaved(db, pSaved);
    }
    if( rc!=SQLITE_OK ){
      sqlite3_result_error_code(ctx, rc);
      return rc;
    }
    if( !bHasViolations ){
      sqlite3_result_error(ctx,
        "cannot merge: conflicts detected, autocommit transaction rolled back. "
        "Run the merge inside BEGIN/COMMIT to inspect dolt_conflicts and "
        "dolt_schema_conflicts, resolve with dolt_conflicts_resolve(), then commit "
        "with dolt_commit(). Conflicts are never committed as conflicts",
        -1);
    }else if( nConflicts>0 ){
      sqlite3_snprintf(sizeof(msg), msg,
        "%s has %d conflict(s) and constraint violations; transaction "
        "rolled back. Run inside BEGIN/COMMIT to inspect dolt_conflicts and "
        "dolt_constraint_violations.",
        zLabel, nConflicts);
      sqlite3_result_error(ctx, msg, -1);
    }else{
      sqlite3_result_error(ctx,
        "Committing this transaction resulted in a working set with "
        "constraint violations, transaction rolled back.", -1);
    }
    return SQLITE_OK;
  }

  if( mode==DOLTLITE_VC_TXN_PLAIN
   || (mode==DOLTLITE_VC_TXN_NESTED_SAVEPOINT && !bHasViolations) ){
    int reportRc = cmdReportProblems(db, ctx, nConflicts, bHasViolations, zOp);
    return cmdFinishPlainAfterReport(db, ctx, pSaved, reportRc,
        mode==DOLTLITE_VC_TXN_PLAIN ? bSealOnPlain : 0);
  }

  if( mode==DOLTLITE_VC_TXN_NESTED_SAVEPOINT ){
    rc = doltliteRestoreTxnStateOnFailure(db, pSaved, SQLITE_OK);
    if( rc!=SQLITE_OK ){
      sqlite3_result_error_code(ctx, rc);
      return rc;
    }
    if( zNestedMsg ){
      sqlite3_result_error(ctx, zNestedMsg, -1);
    }else if( nConflicts>0 ){
      sqlite3_snprintf(sizeof(msg), msg,
        "%s has %d conflict(s) and constraint violations. The merge and "
        "would-be violations have been rolled back with the enclosing "
        "savepoint. Re-run inside BEGIN/COMMIT (no nested SAVEPOINT) to "
        "inspect dolt_conflicts and dolt_constraint_violations.",
        zLabel, nConflicts);
      sqlite3_result_error(ctx, msg, -1);
    }else{
      sqlite3_result_error(ctx,
        "Merge aborted: would have introduced constraint violations. "
        "The merge and the would-be violations have been rolled back "
        "with the enclosing savepoint, so dolt_constraint_violations "
        "is empty. Re-run the operation outside a nested SAVEPOINT to "
        "inspect the violations in dolt_constraint_violations.",
        -1);
    }
  }
  return SQLITE_OK;
}

int doltliteCmdFinishWithConflicts(
  sqlite3 *db, sqlite3_context *ctx, DoltliteTxnState *pSaved,
  int nConflicts, const char *zOp, int bSealOnPlain
){
  return cmdFinishWithProblems(db, ctx, pSaved, nConflicts, 0,
                               zOp, bSealOnPlain, 0);
}

int doltliteCmdFinishWithConstraintViolations(
  sqlite3 *db, sqlite3_context *ctx, DoltliteTxnState *pSaved,
  const char *zOp, int bSealOnPlain, const char *zNestedMsg
){
  return cmdFinishWithProblems(db, ctx, pSaved, 0, 1,
                               zOp, bSealOnPlain, zNestedMsg);
}

int doltliteCmdFinishWithConflictsAndConstraintViolations(
  sqlite3 *db, sqlite3_context *ctx, DoltliteTxnState *pSaved,
  int nConflicts, const char *zOp, int bSealOnPlain, const char *zNestedMsg
){
  return cmdFinishWithProblems(db, ctx, pSaved, nConflicts>0 ? nConflicts : 0,
                               1, zOp, bSealOnPlain, zNestedMsg);
}

int doltliteCmdSourceResultError(
  sqlite3_context *ctx,
  ChunkStore *cs,
  int *pRc
){
  int pendingRc = SQLITE_OK;
  char *zErr = chunkStoreSourceTakeError(cs, &pendingRc);
  if( !zErr && pendingRc==SQLITE_OK ) return 0;
  if( zErr ) sqlite3_result_error(ctx, zErr, -1);
  if( pendingRc!=SQLITE_OK ) *pRc = pendingRc;
  sqlite3_result_error_code(ctx, *pRc);
  sqlite3_free(zErr);
  return 1;
}

void doltliteCmdSourceResultErrorOrCode(
  sqlite3_context *ctx,
  ChunkStore *cs,
  int rc
){
  if( !doltliteCmdSourceResultError(ctx, cs, &rc) ){
    sqlite3_result_error_code(ctx, rc);
  }
}

void doltliteCmdReportInvalidCommitHash(
  sqlite3_context *ctx,
  ChunkStore *cs,
  int rc
){
  if( doltliteCmdSourceResultError(ctx, cs, &rc) ) return;
  if( rc==SQLITE_NOTFOUND || rc==SQLITE_ERROR ){
    sqlite3_result_error(ctx, "invalid commit hash", -1);
  }else{
    sqlite3_result_error_code(ctx, rc);
  }
}

int doltliteVtabMapChunkSourceError(
  sqlite3_vtab *pVtab,
  sqlite3 *db,
  int sourceRc,
  int mappedRc
){
  ChunkStore *cs = doltliteGetChunkStore(db);
  int pendingRc = SQLITE_OK;
  char *zErr = cs ? chunkStoreSourceTakeError(cs, &pendingRc) : 0;
  if( !zErr && pendingRc==SQLITE_OK ) return mappedRc;
  if( zErr ){
    sqlite3_free(pVtab->zErrMsg);
    pVtab->zErrMsg = zErr;
  }
  return pendingRc!=SQLITE_OK ? pendingRc : sourceRc;
}

int doltliteCmdReportLoadParentedCommitError(
  sqlite3_context *ctx,
  ChunkStore *cs,
  int rc,
  DoltliteCommit *pTarget,
  DoltliteCommit *pParent,
  DoltliteCommit *pOurs,
  const char *zInitialMsg
){
  if( rc==SQLITE_OK ) return 0;
  if( rc==SQLITE_NOTFOUND ){
    doltliteCommitClear(pTarget);
    doltliteCommitClear(pParent);
    doltliteCommitClear(pOurs);
    if( !doltliteCmdSourceResultError(ctx, cs, &rc) ){
      sqlite3_result_error(ctx, "commit not found", -1);
    }
    return 1;
  }
  if( rc==SQLITE_EMPTY ){
    doltliteCommitClear(pTarget);
    sqlite3_result_error(ctx, zInitialMsg, -1);
    return 1;
  }
  if( rc==SQLITE_DONE ){
    doltliteCommitClear(pTarget);
    doltliteCommitClear(pParent);
    sqlite3_result_error(ctx, "no commits on current branch", -1);
    return 1;
  }
  doltliteCommitClear(pTarget);
  doltliteCommitClear(pParent);
  doltliteCommitClear(pOurs);
  doltliteCmdSourceResultErrorOrCode(ctx, cs, rc);
  return 1;
}

void doltliteCmdFinishApplyMerged(
  sqlite3_context *ctx,
  ChunkStore *cs,
  int rc,
  int nConflicts,
  char *zApplyErr,
  const char *zOp,
  const char *zRef,
  const char *zDoneMsg,
  const char *zFailFmt,
  const char *zFailFallback,
  const char *hexBuf
){
  if( rc==SQLITE_BUSY ){
    sqlite3_free(zApplyErr);
    if( !doltliteCmdSourceResultError(ctx, cs, &rc) ){
      doltliteCmdResultPeerBranchBusy(ctx, zOp);
    }
    return;
  }
  if( rc==SQLITE_DONE ){
    sqlite3_free(zApplyErr);
    sqlite3_result_error(ctx, zDoneMsg, -1);
    return;
  }
  if( rc!=SQLITE_OK ){
    if( !doltliteCmdSourceResultError(ctx, cs, &rc) ){
      if( zApplyErr ){
        sqlite3_result_error(ctx, zApplyErr, -1);
      }else{
        char *zMsg = sqlite3_mprintf(zFailFmt, zRef);
        sqlite3_result_error(ctx, zMsg ? zMsg : zFailFallback, -1);
        sqlite3_free(zMsg);
      }
      /* Setting the code after the message keeps the message, so a caller can
      ** tell a read-only database or a busy peer from a failed apply. */
      if( rc!=SQLITE_ERROR && rc!=SQLITE_NOTFOUND ){
        sqlite3_result_error_code(ctx, rc);
      }
    }
    sqlite3_free(zApplyErr);
    return;
  }
  sqlite3_free(zApplyErr);
  if( nConflicts > 0 ) return;
  if( hexBuf && hexBuf[0] ){
    sqlite3_result_text(ctx, hexBuf, -1, SQLITE_TRANSIENT);
  }
}

#endif
