#ifdef DOLTLITE_PROLLY

#include "doltlite_merge_int.h"
#include "doltlite_register.h"
#include "doltlite_cmd.h"
#include "vdbeInt.h"
#include "doltlite_ancestor.h"
#include "doltlite_constraint_violations.h"
#include "doltlite_test_hooks.h"

static void (*xTestMergeInstall)(void*) = 0;
static void *pTestMergeInstallArg = 0;

void doltliteTestSetMergeInstallHook(void (*xHook)(void*), void *pArg){
  xTestMergeInstall = xHook;
  pTestMergeInstallArg = pArg;
}

static int nTestFailInstallStepAt = 0;

void doltliteTestFailMergeInstallStepAt(int n){
  nTestFailInstallStepAt = n;
}

int doltliteMergeInstallStepFails(void){
  return nTestFailInstallStepAt>0 && --nTestFailInstallStepAt==0;
}

int doltliteLoadCatalogAndSchema(
  sqlite3 *db,
  const ProllyHash *pHash,
  int bUnfiltered,
  DoltliteCatSchema *pOut
){
  int rc;
  memset(pOut, 0, sizeof(*pOut));
  if( !pHash || prollyHashIsEmpty(pHash) ) return SQLITE_OK;
  rc = doltliteLoadCatalog(db, pHash, &pOut->aCat, &pOut->nCat, 0);
  if( rc==SQLITE_OK ){
    ChunkStore *cs = doltliteGetChunkStore(db);
    ProllyCache *pCache = doltliteGetCache(db);
    rc = bUnfiltered
      ? loadSchemaFromCatalogUnfiltered(db, cs, pCache, pHash,
                                        &pOut->aSchema, &pOut->nSchema)
      : loadSchemaFromCatalog(db, cs, pCache, pHash,
                              &pOut->aSchema, &pOut->nSchema);
  }
  if( rc!=SQLITE_OK ) doltliteFreeCatalogAndSchema(pOut);
  return rc;
}

void doltliteFreeCatalogAndSchema(DoltliteCatSchema *p){
  if( !p ) return;
  doltliteFreeCatalog(p->aCat, p->nCat);
  freeSchemaEntries(p->aSchema, p->nSchema);
  memset(p, 0, sizeof(*p));
}

static int mergeAbortInPlace(sqlite3 *db){
  ChunkStore *cs = doltliteGetChunkStore(db);
  ProllyHash ourHead, cleanWorkingSet;
  ProllyHash headCatHash, stagedHash, trackedHash, ignoredHash, workingHash;
  ProllyHash localHash, mergeHead;
  DoltliteCommit theirCommit;
  struct TableEntry *aLocal = 0;
  DoltliteTxnState saved;
  char *zErr = 0;
  int nLocal = 0, rc;

  memset(&theirCommit, 0, sizeof(theirCommit));
  memset(&saved, 0, sizeof(saved));
  if( !cs ) return SQLITE_ERROR;

  rc = doltliteEnsureWriteTxnAndSavepoints(db);
  if( rc!=SQLITE_OK ) return rc;

  doltliteGetSessionHead(db, &ourHead);
  doltliteGetSessionWorkingSetBasis(db, &cleanWorkingSet);
  rc = doltliteGetHeadCatalogHash(db, &headCatHash);
  if( rc!=SQLITE_OK ) return rc;
  rc = doltliteSaveTxnState(db, &saved);
  if( rc!=SQLITE_OK ) return rc;
  doltliteGetSessionStaged(db, &stagedHash);
  if( prollyHashIsEmpty(&stagedHash) ) stagedHash = headCatHash;
  doltliteGetSessionMergeState(db, 0, &mergeHead, 0);
  rc = doltliteFlushCatalogToHash(db, &localHash);
  if( rc==SQLITE_OK && !prollyHashIsEmpty(&mergeHead) ){
    rc = doltliteLoadCommit(db, &mergeHead, &theirCommit);
    if( rc==SQLITE_OK ){
      rc = mergeFindLocalTables(db, &headCatHash, &localHash,
          &theirCommit.catalogHash, &aLocal, &nLocal, 0, &zErr);
    }
  }
  doltliteCommitClear(&theirCommit);
  if( rc==SQLITE_OK ){
    rc = mergeSplitWorkingCatalog(db, &stagedHash, &stagedHash, 0, &trackedHash,
                                 &ignoredHash, &zErr);
  }
  if( rc==SQLITE_OK ){
    rc = mergeOverlayWorking(db, &headCatHash, &ignoredHash, &localHash,
                             aLocal, nLocal, 0, &workingHash, &zErr);
  }
  if( rc==SQLITE_OK ){
    rc = doltliteAbortLockedResetAndPersist(db, &ourHead, &cleanWorkingSet,
        &workingHash, &headCatHash, 0, 0, 0);
  }
  sqlite3_free(zErr);
  doltliteFreeCatalog(aLocal, nLocal);
  if( rc!=SQLITE_OK ) return doltliteRestoreTxnStateOnFailure(db, &saved, rc);
  doltliteTxnStateClear(&saved);
  return SQLITE_OK;
}

static int mergeConfirmAndPersistWorkingSet(
  sqlite3 *db,
  ChunkStore *cs,
  const ProllyHash *pOurHead,
  const ProllyHash *pCleanWorkingSet,
  const ProllyHash *pWorkingCat,
  int *pbConfirmErr
){
  int rc;
  if( pbConfirmErr ) *pbConfirmErr = 0;
  rc = doltliteRefreshAndConfirmHead(db, cs, pOurHead);
  if( rc!=SQLITE_OK ){
    if( pbConfirmErr ) *pbConfirmErr = 1;
    return rc;
  }
  rc = doltliteConfirmWorkingSet(db, cs, pCleanWorkingSet);
  if( rc!=SQLITE_OK ){
    chunkStoreUnlock(cs);
    if( pbConfirmErr ) *pbConfirmErr = 1;
    return rc;
  }
  rc = db->autoCommit ? doltlitePersistWorkingSetWithHash(db, pWorkingCat)
                      : doltliteSaveWorkingSet(db);
  chunkStoreUnlock(cs);
  return rc;
}

#define DOLTLITE_MERGE_FAST_FORWARD_SUBTYPE 'F'

static int mergeFastForward(
  sqlite3 *db, sqlite3_context *context, ChunkStore *cs,
  const ProllyHash *pOurHead, const ProllyHash *pTheirHead,
  const ProllyHash *pIgnored, const ProllyHash *pLocalCatalog,
  struct TableEntry *aLocal, int nLocal, int squash
){
  DoltliteCommit theirCommit;
  DoltliteTxnState savedState;
  ProllyHash workingCatHash, cleanWorkingSet;
  char *zErr = 0;
  int rc;
  char hx[PROLLY_HASH_SIZE*2+1];

  assert( db!=0 && cs!=0 && pOurHead!=0 && pTheirHead!=0 );
  memset(&theirCommit, 0, sizeof(theirCommit));
  memset(&savedState, 0, sizeof(savedState));
  doltliteGetSessionWorkingSetBasis(db, &cleanWorkingSet);

  rc = doltliteLoadCommit(db, pTheirHead, &theirCommit);
  if( rc!=SQLITE_OK ){
    doltliteVcResultErrorCode(context, sqlite3_context_db_handle(context),
        "failed to load commit", rc);
    return rc;
  }
  rc = doltliteSaveTxnState(db, &savedState);
  if( rc!=SQLITE_OK ){
    doltliteCommitClear(&theirCommit);
    sqlite3_result_error_code(context, rc);
    return rc;
  }
  rc = mergeOverlayWorking(db, &theirCommit.catalogHash, pIgnored,
                           pLocalCatalog, aLocal, nLocal, 1,
                           &workingCatHash, &zErr);
  /* Past this point the branch ref moves and the result is durable. Honour a
  ** pending interrupt here, while stopping still leaves the branch alone. */
  if( rc==SQLITE_OK && AtomicLoad(&db->u1.isInterrupted)
   && !doltliteVcInterruptDeferred(db, 0) ){
    rc = SQLITE_INTERRUPT;
  }
  if( squash ){
    if( rc==SQLITE_OK ){
      rc = doltliteSetSessionStaged(db, &theirCommit.catalogHash);
    }
    if( rc==SQLITE_OK ){
      rc = mergeConfirmAndPersistWorkingSet(db, cs, pOurHead, &cleanWorkingSet,
                                            &workingCatHash, 0);
    }
  }else{
    if( rc==SQLITE_OK ){
      rc = doltliteUpdateBranchWorkingState(db, doltliteGetSessionBranch(db),
                                            &workingCatHash, NULL);
    }
    if( rc==SQLITE_OK ){
      rc = doltliteCompareAndAdvanceBranch(
          db, pOurHead, &cleanWorkingSet, pTheirHead, &theirCommit.catalogHash,
          &workingCatHash);
    }
  }
  if( rc!=SQLITE_OK ){
    doltliteCommitClear(&theirCommit);
    if( rc==SQLITE_BUSY ){
      doltliteCmdResultBranchBusyOrGone(context, db, "merge");
    }
    sqlite3_result_error_code(context,
        doltliteRestoreTxnStateOnFailure(db, &savedState, rc));
    if( zErr ) sqlite3_result_error(context, zErr, -1);
    sqlite3_free(zErr);
    return rc;
  }
  if( !squash || db->autoCommit ) rc = doltliteVcSealEnclosingTxn(db);
  doltliteTxnStateClear(&savedState);
  if( rc!=SQLITE_OK ){
    doltliteCommitClear(&theirCommit);
    sqlite3_result_error_code(context, rc);
    return rc;
  }
  if( xTestMergeInstall ) xTestMergeInstall(pTestMergeInstallArg);
  doltliteCommitClear(&theirCommit);
  /* The advance completed and is durable. An interrupt that arrived while it
  ** ran cannot be honoured any more, and letting it stand would report a
  ** merge that did happen as one that did not. */
  AtomicStore(&db->u1.isInterrupted, 0);
  doltliteHashToHex(pTheirHead, hx);
  sqlite3_result_text(context, hx, -1, SQLITE_TRANSIENT);
  if( !squash && (context->pFunc->funcFlags & SQLITE_RESULT_SUBTYPE) ){
    sqlite3_result_subtype(context, DOLTLITE_MERGE_FAST_FORWARD_SUBTYPE);
  }
  return SQLITE_OK;
}

/* Quote only names that cannot be written bare: SQLite stores the
** quoting, and quoted vs bare later conflict as different definitions. */
static char *mergeQuotedIfNeeded(const char *zName){
  int i;
  int bPlain = zName[0]!=0
            && (sqlite3Isalpha(zName[0]) || zName[0]=='_');
  for(i=0; bPlain && zName[i]; i++){
    if( !sqlite3Isalnum(zName[i]) && zName[i]!='_' && zName[i]!='$' ){
      bPlain = 0;
    }
  }
  if( bPlain
   && sqlite3KeywordCode((const u8*)zName, (int)strlen(zName))!=TK_ID ){
    bPlain = 0;
  }
  return bPlain ? sqlite3_mprintf("%s", zName)
                : sqlite3_mprintf("\"%w\"", zName);
}

int doltliteMergeRenameKeepText(
  SchemaMergeAction *pAct,
  SchemaEntry *aSide, int nSide,
  SchemaEntry *aOther, int nOther
){
  int i;
  int nAlloc = pAct->nKeepText;
  for(i=0; i<nOther; i++){
    SchemaEntry *p = &aOther[i];
    int rc;
    if( !p->zType || !p->zName || !p->zSql ) continue;
    if( strcmp(p->zType, "view")!=0
     && (strcmp(p->zType, "trigger")!=0 || !p->zTblName
         || sqlite3_stricmp(p->zTblName, pAct->zTableName)==0) ){
      continue;
    }
    if( findSchemaEntryInNamespace(aSide, nSide, p->zType, p->zName) ) continue;
    rc = DOLTLITE_GROW_ARRAY(&pAct->azKeepText, &nAlloc, pAct->nKeepText+3, 12);
    if( rc!=SQLITE_OK ) return rc;
    pAct->azKeepText[pAct->nKeepText] = sqlite3_mprintf("%s", p->zType);
    pAct->azKeepText[pAct->nKeepText+1] = sqlite3_mprintf("%s", p->zName);
    pAct->azKeepText[pAct->nKeepText+2] = sqlite3_mprintf("%s", p->zSql);
    pAct->nKeepText += 3;
    if( !pAct->azKeepText[pAct->nKeepText-3]
     || !pAct->azKeepText[pAct->nKeepText-2]
     || !pAct->azKeepText[pAct->nKeepText-1] ){
      return SQLITE_NOMEM;
    }
  }
  return SQLITE_OK;
}

static int mergeRestoreKeptText(sqlite3 *db, SchemaMergeAction *pAct){
  u64 savedFlags = db->flags;
  sqlite3_stmt *pUp = 0;
  int i, rc, nChange = 0;
  if( pAct->nKeepText==0 ) return SQLITE_OK;
  db->flags = (savedFlags & ~(u64)SQLITE_Defensive) | SQLITE_WriteSchema;
  rc = sqlite3_prepare_v2(db,
      "UPDATE main.sqlite_master SET sql=?1 WHERE type=?2 COLLATE NOCASE"
      " AND name=?3 COLLATE NOCASE AND sql IS NOT ?1", -1, &pUp, 0);
  for(i=0; rc==SQLITE_OK && i<pAct->nKeepText; i+=3){
    sqlite3_bind_text(pUp, 1, pAct->azKeepText[i+2], -1, SQLITE_STATIC);
    sqlite3_bind_text(pUp, 2, pAct->azKeepText[i], -1, SQLITE_STATIC);
    sqlite3_bind_text(pUp, 3, pAct->azKeepText[i+1], -1, SQLITE_STATIC);
    sqlite3_step(pUp);
    rc = sqlite3_reset(pUp);
    nChange += sqlite3_changes(db);
  }
  sqlite3_finalize(pUp);
  db->flags = savedFlags;
  if( rc==SQLITE_OK && nChange ) sqlite3ResetAllSchemasOfConnection(db);
  return rc;
}

static int mergeApplySchemaActionsInTxn(
  sqlite3 *db, const ProllyHash *pAncCatHash, const ProllyHash *pTheirCatHash,
  SchemaMergeAction *aSchemaActions, int nSchemaActions,
  ProllyHash *pMergedCatHash, char **pzErr
){
  int rc = SQLITE_OK;
  int si;
  char *zErr = 0;

  /* Table renames first: SQLite's rewriter carries every dependent along,
  ** so column actions and reindexes see the final table names. */
  for(si=0; si<nSchemaActions && rc==SQLITE_OK; si++){
    char *zAlter;
    char *zNew;
    if( !aSchemaActions[si].zRenameTable ) continue;
    zNew = mergeQuotedIfNeeded(aSchemaActions[si].zRenameTable);
    zAlter = zNew ? sqlite3_mprintf("ALTER TABLE main.\"%w\" RENAME TO %s",
                                    aSchemaActions[si].zTableName, zNew) : 0;
    sqlite3_free(zNew);
    if( !zAlter ) return SQLITE_NOMEM;
    rc = sqlite3_exec(db, zAlter, 0, 0, &zErr);
    sqlite3_free(zAlter);
    if( rc==SQLITE_OK ) rc = mergeRestoreKeptText(db, &aSchemaActions[si]);
  }

  for(si=0; si<nSchemaActions && rc==SQLITE_OK; si++){
    const char *zTableName = aSchemaActions[si].zTableName;
    int sj;
    for(sj=0; sj<nSchemaActions; sj++){
      if( aSchemaActions[sj].zRenameTable
       && sqlite3_stricmp(zTableName, aSchemaActions[sj].zTableName)==0 ){
        zTableName = aSchemaActions[sj].zRenameTable;
      }
    }
    /* Run RENAME COLUMN before ADD COLUMN so added GENERATED/CHECK clauses
    ** can reference the renamed column and reuses of the old name succeed. */
    for(sj=0; rc==SQLITE_OK && sj+1<aSchemaActions[si].nRenameColumns; sj+=2){
      char *zNew = mergeQuotedIfNeeded(aSchemaActions[si].azRenameColumns[sj+1]);
      char *zAlter = zNew ? sqlite3_mprintf(
          "ALTER TABLE main.\"%w\" RENAME COLUMN \"%w\" TO %s",
          zTableName,
          aSchemaActions[si].azRenameColumns[sj], zNew) : 0;
      sqlite3_free(zNew);
      if( !zAlter ) return SQLITE_NOMEM;
      rc = sqlite3_exec(db, zAlter, 0, 0, &zErr);
      sqlite3_free(zAlter);
    }
    for(sj=0; rc==SQLITE_OK && sj<aSchemaActions[si].nAddColumns; sj++){
      int bWasSet = (db->mDbFlags & DBFLAG_MergeSchemaAdd)!=0;
      char *zAlter = sqlite3_mprintf("ALTER TABLE main.\"%w\" ADD COLUMN %s",
                                      zTableName,
                                      aSchemaActions[si].azAddColumns[sj]);
      if( !zAlter ) return SQLITE_NOMEM;
      db->mDbFlags |= DBFLAG_MergeSchemaAdd;
      if( doltliteMergeInstallStepFails() ){
        rc = SQLITE_BUSY;
        zErr = sqlite3_mprintf("%s", sqlite3ErrStr(rc));
      }else{
        rc = doltliteExecStoredSqlErr(db, zAlter, &zErr);
      }
      if( !bWasSet ) db->mDbFlags &= ~DBFLAG_MergeSchemaAdd;
      sqlite3_free(zAlter);
      if( rc!=SQLITE_OK ) break;
    }
    for(sj=0; rc==SQLITE_OK && sj<aSchemaActions[si].nDropColumns; sj++){
      char *zAlter = sqlite3_mprintf("ALTER TABLE main.\"%w\" DROP COLUMN \"%w\"",
                                      zTableName,
                                      aSchemaActions[si].azDropColumns[sj]);
      if( !zAlter ) return SQLITE_NOMEM;
      rc = sqlite3_exec(db, zAlter, 0, 0, &zErr);
      sqlite3_free(zAlter);
    }
    if( rc==SQLITE_OK && aSchemaActions[si].nClauses>0 ){
      rc = schemaInstallDeferredClauses(
          db, zTableName, aSchemaActions[si].azClauses,
          aSchemaActions[si].nClauses);
      if( rc!=SQLITE_OK && !zErr ){
        zErr = sqlite3_mprintf("%s", sqlite3_errmsg(db));
      }
    }
  }

  for(si=0; si<nSchemaActions && rc==SQLITE_OK; si++){
    int sj;
    for(sj=0; rc==SQLITE_OK && sj<aSchemaActions[si].nCreateIndexes; sj++){
      int bWasSet = (db->mDbFlags & DBFLAG_MergeIndexNoUnique)!=0;
      char *zCreate = doltliteQualifyCreateObjectMain(
          aSchemaActions[si].azCreateIndexes[sj], TK_INDEX);
      if( !zCreate ) return SQLITE_NOMEM;
      db->mDbFlags |= DBFLAG_MergeIndexNoUnique;
      rc = doltliteExecStoredSqlErr(db, zCreate, &zErr);
      if( !bWasSet ) db->mDbFlags &= ~DBFLAG_MergeIndexNoUnique;
      sqlite3_free(zCreate);
    }
  }

  if( rc==SQLITE_OK ){
    rc = doltliteFlushCatalogToHash(db, pMergedCatHash);
  }
  if( rc==SQLITE_OK ){
    rc = doltliteRenameConflictTables(db, aSchemaActions, nSchemaActions);
  }
  if( zErr ){
    *pzErr = sqlite3_mprintf(
        "cannot merge: schema change could not be applied: %s", zErr);
    sqlite3_free(zErr);
    if( !*pzErr ) rc = SQLITE_NOMEM;
  }
  return rc;
}

/* In autocommit each nested statement commits and publishes on its own, so
** a peer would read a half-installed merge, and a later statement that fails
** leaves it on disk. One transaction publishes all of it or none. */
int doltliteMergeAutocommitTxnBegin(sqlite3 *db, int *pbBegan){
  int rc = SQLITE_OK;
  *pbBegan = 0;
  if( db->autoCommit && db->nVdbeWrite==0 ){
    rc = sqlite3_exec(db, "BEGIN IMMEDIATE", 0, 0, 0);
    *pbBegan = !db->autoCommit;
  }
  return rc;
}

void doltliteAbortInternalTxn(sqlite3 *db, int *pRc){
  int rc2;
  if( db->autoCommit ) return;
  db->nVcInterruptMask++;
  rc2 = sqlite3_exec(db, "ROLLBACK", 0, 0, 0);
  if( rc2!=SQLITE_OK ){
    sqlite3RollbackAll(db, SQLITE_OK);
    sqlite3CloseSavepoints(db);
    db->autoCommit = 1;
    if( pRc ) *pRc = rc2;
  }
  db->nVcInterruptMask--;
}

int doltliteMergeAutocommitTxnEnd(sqlite3 *db, int bBegan, int rc){
  if( bBegan && rc==SQLITE_OK ){
    rc = doltliteCommitInternalTxn(db);
  }
  if( bBegan && rc!=SQLITE_OK ){
    doltliteAbortInternalTxn(db, &rc);
  }
  return rc;
}

int doltliteApplyMergeSchemaActions(
  sqlite3 *db, const ProllyHash *pAncCatHash, const ProllyHash *pTheirCatHash,
  SchemaMergeAction *aSchemaActions, int nSchemaActions,
  ProllyHash *pMergedCatHash, char **pzErr
){
  int bBegan;
  int rc = doltliteMergeAutocommitTxnBegin(db, &bBegan);
  if( rc==SQLITE_OK ){
    rc = mergeApplySchemaActionsInTxn(db, pAncCatHash, pTheirCatHash,
                                      aSchemaActions, nSchemaActions,
                                      pMergedCatHash, pzErr);
  }else if( !*pzErr ){
    *pzErr = sqlite3_mprintf(
        "cannot merge: schema change could not be applied: %s",
        sqlite3_errmsg(db));
  }
  return doltliteMergeAutocommitTxnEnd(db, bBegan, rc);
}

static int mergeRefLoadCatalogs(
  sqlite3 *db, const ProllyHash *pOurHead, const ProllyHash *pTheirHead,
  const ProllyHash *pAncestorHash, DoltliteCommit *pOurCommit,
  DoltliteCommit *pTheirCommit, ProllyHash *pOurCat, ProllyHash *pTheirCat,
  ProllyHash *pAncCat, const char **pzFail
){
  DoltliteCommit ancCommit;
  int rc;

  memset(&ancCommit, 0, sizeof(ancCommit));
  *pzFail = 0;
  rc = doltliteLoadCommit(db, pOurHead, pOurCommit);
  if( rc!=SQLITE_OK ){ *pzFail = "failed to load our commit"; return rc; }
  *pOurCat = pOurCommit->catalogHash;

  rc = doltliteLoadCommit(db, pTheirHead, pTheirCommit);
  if( rc!=SQLITE_OK ){ *pzFail = "failed to load their commit"; return rc; }
  *pTheirCat = pTheirCommit->catalogHash;

  rc = doltliteLoadCommit(db, pAncestorHash, &ancCommit);
  if( rc!=SQLITE_OK ){ *pzFail = "failed to load ancestor"; return rc; }
  *pAncCat = ancCommit.catalogHash;
  doltliteCommitClear(&ancCommit);
  return SQLITE_OK;
}

int doltliteRebuildVirtualTables(sqlite3 *db, char **azRebuild, int nRebuild){
  int i;
  int rc = SQLITE_OK;
  (void)sqlite3_exec(db, "SELECT 1 FROM main.sqlite_master LIMIT 1", 0, 0, 0);
  for(i=0; i<nRebuild && rc==SQLITE_OK; i++){
    const char *zOwner = azRebuild[i];
    Table *pTab = sqlite3FindTable(db, zOwner, "main");
    char *zSql;
    if( pTab && IsVirtual(pTab) && pTab->u.vtab.nArg>0
     && sqlite3_stricmp(pTab->u.vtab.azArg[0], "vec1")!=0 ){
      zSql = sqlite3_mprintf(
          "INSERT INTO main.\"%w\"(\"%w\") VALUES('rebuild')", zOwner, zOwner);
    }else{
      zSql = sqlite3_mprintf(
          "INSERT INTO main.\"%w\"(cmd, arg) VALUES('rebuild',"
          " (SELECT val FROM main.\"%w_model\" WHERE id=1))", zOwner, zOwner);
    }
    if( !zSql ) return SQLITE_NOMEM;
    rc = sqlite3_exec(db, zSql, 0, 0, 0);
    sqlite3_free(zSql);
  }
  return rc;
}

void mergePostActionsClear(MergePostActions *p){
  freeSchemaMergeActions(p->aSchema, p->nSchema);
  doltliteFreeStringArray(p->azReindex, p->nReindex);
  doltliteFreeStringArray(p->azRebuild, p->nRebuild);
  memset(p, 0, sizeof(*p));
}

static int mergeRefInstallMergedCatalog(
  sqlite3 *db, const ProllyHash *pAncCat, const ProllyHash *pTheirCat,
  ProllyHash *pMergedCat, const ProllyHash *pIgnored, ProllyHash *pWorkingCat,
  struct TableEntry *aLocal, int nLocal, int nMergeConflicts,
  MergePostActions *pAct, char **pzErr
){
  ProllyHash trackedBaseHash = *pMergedCat;
  int flags = DOLTLITE_POST_MERGE_WRAP_TXN
      | (nMergeConflicts>0 ? DOLTLITE_POST_MERGE_IGNORE_MISSING_INDEX
                           : DOLTLITE_POST_MERGE_ANALYZE);
  int rc;

  if( xTestMergeInstall ) xTestMergeInstall(pTestMergeInstallArg);

  rc = doltliteApplyPostMergeCatalogActions(db, pAncCat, pTheirCat, pWorkingCat,
      pAct->aSchema, pAct->nSchema, pAct->azReindex, pAct->nReindex,
      pAct->azRebuild, pAct->nRebuild, flags, pzErr);
  mergePostActionsClear(pAct);
  if( rc!=SQLITE_OK ) return rc;

  rc = sqlite3VtabSync(db, db->pVcCommand);
  if( rc!=SQLITE_OK ) return rc;
  rc = doltliteFlushCatalogToHash(db, pWorkingCat);
  if( rc==SQLITE_OK ){
    *pMergedCat = *pWorkingCat;
    if( !prollyHashIsEmpty(pIgnored) ){
      ProllyHash ignoredHash;
      char *zErr = 0;
      rc = mergeSplitWorkingCatalog(db, pIgnored, &trackedBaseHash, 1,
                                    pMergedCat, &ignoredHash, &zErr);
      sqlite3_free(zErr);
    }
  }
  if( rc==SQLITE_OK && nLocal>0 ){
    rc = mergeCopyLocalTables(db, &trackedBaseHash, pMergedCat,
                              aLocal, nLocal, pMergedCat, pzErr);
  }
  if( rc==SQLITE_OK ) rc = doltliteSwitchCatalog(db, pWorkingCat);
  if( rc==SQLITE_OK ) rc = doltlitePrimeSchemaCache(db);
  if( rc==SQLITE_OK ){
    rc = doltliteUpdateBranchWorkingState(db,
        doltliteGetSessionBranch(db), pWorkingCat, NULL);
  }
  return rc;
}

static int mergeFailRestore(
  sqlite3 *db, sqlite3_context *context, DoltliteTxnState *pSaved, int rc
){
  sqlite3_result_error_code(context,
      doltliteRestoreTxnStateOnFailure(db, pSaved, rc));
  return SQLITE_ERROR;
}

static int mergeRefCreateMergeCommit(
  sqlite3 *db, sqlite3_context *context, DoltliteTxnState *pSaved,
  const ProllyHash *pOurHead, const ProllyHash *pTheirHead,
  const ProllyHash *pMergedCat, const ProllyHash *pWorkingCat,
  const ProllyHash *pCleanWorkingSet, const char *zBranch,
  const char *zMessage, const char *zAuthorName, const char *zAuthorEmail
){
  ProllyHash commitHash;
  char hexBuf[PROLLY_HASH_SIZE*2+1];
  const char *zCommitMsg;
  char *zDefaultMsg = 0;
  int rc, restoreRc;

  rc = doltliteSetSessionStaged(db, pMergedCat);
  if( rc!=SQLITE_OK ) return mergeFailRestore(db, context, pSaved, rc);

  if( zMessage && zMessage[0] ){
    zCommitMsg = zMessage;
  }else{
    zDefaultMsg = sqlite3_mprintf("Merge branch '%s' into %s",
                                  zBranch, doltliteGetSessionBranch(db));
    if( !zDefaultMsg ) return mergeFailRestore(db, context, pSaved, SQLITE_NOMEM);
    zCommitMsg = zDefaultMsg;
  }
  rc = doltliteCreateAndStoreCommit(db, pOurHead, pMergedCat,
      zCommitMsg, zAuthorName, zAuthorEmail, pTheirHead, 1, &commitHash);
  sqlite3_free(zDefaultMsg);
  if( rc!=SQLITE_OK ){
    /* Catalog is already live; leaving it lets dolt_commit drop theirHead
    ** from ancestry. Restore first, and surface a restore failure. */
    restoreRc = doltliteRestoreTxnState(db, pSaved);
    doltliteTxnStateClear(pSaved);
    if( restoreRc!=SQLITE_OK ){
      sqlite3_result_error_code(context, restoreRc);
    }else{
      doltliteVcResultErrorCode(context, db,
          "failed to create merge commit", rc);
    }
    return SQLITE_ERROR;
  }

  doltliteTestCrashFinalize("merge");
  rc = doltliteCompareAndAdvanceBranch(
      db, pOurHead, pCleanWorkingSet, &commitHash, pMergedCat, pWorkingCat);
  if( rc==SQLITE_BUSY ){
    restoreRc = doltliteRestoreTxnStateOnFailure(db, pSaved, rc);
    if( restoreRc!=rc ) sqlite3_result_error_code(context, restoreRc);
    else doltliteCmdResultPeerBranchBusy(context, "merge");
    return SQLITE_ERROR;
  }
  if( rc!=SQLITE_OK ) return mergeFailRestore(db, context, pSaved, rc);
  rc = doltliteVcSealEnclosingTxn(db);
  doltliteTxnStateClear(pSaved);
  if( rc!=SQLITE_OK ){
    doltliteVcResultSealError(context, db, rc);
    return SQLITE_ERROR;
  }
  doltliteHashToHex(&commitHash, hexBuf);
  sqlite3_result_text(context, hexBuf, -1, SQLITE_TRANSIENT);
  return SQLITE_OK;
}

static int mergeRefLeaveUncommitted(
  sqlite3 *db, sqlite3_context *context, DoltliteTxnState *pSaved,
  const ProllyHash *pOurHead, const ProllyHash *pTheirHead,
  const ProllyHash *pWorkingCat, const ProllyHash *pCleanWorkingSet,
  const char *zBranch, int bSetMergeState
){
  ChunkStore *cs = doltliteGetChunkStore(db);
  ProllyHash empty;
  int confirmErr = 0, rc;

  memset(&empty, 0, sizeof(empty));
  if( bSetMergeState ){
    rc = doltliteSetSessionMergeState(db, 1, pTheirHead, &empty);
    if( rc==SQLITE_OK ){
      (void)doltliteSetSessionMergeSourceSpec(db, zBranch, pTheirHead);
    }
    if( rc!=SQLITE_OK ) return mergeFailRestore(db, context, pSaved, rc);
  }

  rc = mergeConfirmAndPersistWorkingSet(db, cs, pOurHead, pCleanWorkingSet,
                                        pWorkingCat, &confirmErr);
  if( confirmErr && rc==SQLITE_BUSY ){
    int restoreRc;
    doltliteCmdResultBranchBusyOrGone(context, db, "merge");
    restoreRc = doltliteRestoreTxnStateOnFailure(db, pSaved, rc);
    if( restoreRc!=rc ) sqlite3_result_error_code(context, restoreRc);
    return SQLITE_ERROR;
  }
  if( rc!=SQLITE_OK ) return mergeFailRestore(db, context, pSaved, rc);
  if( db->autoCommit ) rc = doltliteVcSealEnclosingTxn(db);
  doltliteTxnStateClear(pSaved);
  if( rc!=SQLITE_OK ){
    doltliteVcResultSealError(context, db, rc);
    return SQLITE_ERROR;
  }
  sqlite3_result_int(context, 0);
  return SQLITE_OK;
}

static int mergeRefAbortAfterWriteTxn(
  sqlite3 *db, sqlite3_context *context, const char *zMsg, int rc
){
  doltliteFinishAutocommitWrite(db);
  if( zMsg ) doltliteVcResultErrorCode(context, db, zMsg, rc);
  else doltliteCmdResultWriteTxnError(context, db, rc);
  return SQLITE_ERROR;
}

int doltliteMergeRejectActiveOpState(
  sqlite3_context *ctx,
  const char *zVerb,
  int bRebaseStyleMessages
){
  sqlite3 *db = sqlite3_context_db_handle(ctx);
  u8 isMerging = 0;
  u8 isRebasing = 0;
  const char *zFmt = 0;

  doltliteGetSessionMergeState(db, &isMerging, 0, 0);
  doltliteGetSessionRebaseState(db, &isRebasing, 0, 0, 0, 0);
  if( bRebaseStyleMessages ){
    const char *zMsg = 0;
    if( isRebasing ){
      zMsg = "rebase already in progress; use --continue or --abort";
    }else if( isMerging || doltliteSessionHasUnresolvedConflicts(db) ){
      zMsg = "unable to start rebase while a merge is in progress; "
             "abort the current merge before proceeding";
    }else if( doltliteSessionHasConstraintViolations(db) ){
      zMsg = "cannot rebase with unresolved constraint violations";
    }else if( doltliteSessionHasPendingReplayCommit(db) ){
      u8 replayKind = 0;
      doltliteGetSessionReplayState(db, &replayKind, 0, 0, 0, 0);
      zMsg = replayKind==DOLTLITE_REPLAY_REVERT
          ? "unable to start rebase while a revert is in progress; "
            "continue or abort the current revert before proceeding"
          : "unable to start rebase while a cherry-pick is in progress; "
            "continue or abort the current cherry-pick before proceeding";
    }
    if( zMsg ){
      sqlite3_result_error(ctx, zMsg, -1);
      return 1;
    }
    return 0;
  }

  if( doltliteSessionHasConstraintViolations(db) ){
    zFmt = "cannot %s with unresolved constraint violations";
  }else if( doltliteSessionHasPendingReplayCommit(db) ){
    sqlite3_result_error(ctx, "a replay is already in progress", -1);
    return 1;
  }else if( doltliteSessionHasUnresolvedConflicts(db) ){
    zFmt = "cannot %s with unresolved conflicts";
  }else if( isMerging ){
    zFmt = "cannot %s while a merge is in progress";
  }else if( isRebasing ){
    zFmt = "cannot %s while a rebase is in progress";
  }
  if( zFmt ){
    char *zErr = sqlite3_mprintf(zFmt, zVerb);
    if( zErr ){ sqlite3_result_error(ctx, zErr, -1); sqlite3_free(zErr); }
    else sqlite3_result_error_nomem(ctx);
    return 1;
  }
  return 0;
}

int doltliteMergeRejectLifecycleArgs(
  sqlite3_context *ctx,
  int isAbort,
  int isContinue,
  int hasOtherArgs,
  const char *zOtherErr
){
  if( isAbort && isContinue ){
    sqlite3_result_error(ctx,
        "--continue and --abort are mutually exclusive", -1);
    return 1;
  }
  if( (isAbort || isContinue) && hasOtherArgs ){
    sqlite3_result_error(ctx, zOtherErr ? zOtherErr : (isAbort
        ? "--abort does not take other arguments"
        : "--continue does not take other arguments"), -1);
    return 1;
  }
  return 0;
}

static int mergeVerifyCleanAgainstHead(
  sqlite3 *db, const ProllyHash *pHead, const ProllyHash *pCat,
  const ProllyHash *pTheirCat, ProllyHash *pIgnoredOut,
  struct TableEntry **paLocal, int *pnLocal, char **pzErr
){
  ProllyHash base = *pCat;
  int rc = mergeFindLocalTables(db, pHead, pCat, pTheirCat,
                                paLocal, pnLocal, 1, pzErr);
  if( rc==SQLITE_OK && pIgnoredOut ){
    rc = mergeSplitWorkingCatalog(db, pHead, pHead, 0, &base, pIgnoredOut, pzErr);
  }
  if( rc==SQLITE_OK ){
    rc = mergeCopyLocalTables(db, pHead, &base, *paLocal, *pnLocal, &base, pzErr);
  }
  if( rc==SQLITE_OK && prollyHashCompare(&base, pHead)!=0 ){
    *pzErr = sqlite3_mprintf(
        "uncommitted changes \xe2\x80\x94 commit or reset before merging");
    rc = *pzErr ? SQLITE_ERROR : SQLITE_NOMEM;
  }
  return rc;
}

static int mergeRefCheckDirtyWorking(
  sqlite3 *db,
  const ProllyHash *pTheirHead,
  ProllyHash *pLocalCat,
  ProllyHash *pIgnoredCat,
  struct TableEntry **paLocal,
  int *pnLocal,
  char **pzErr
){
  ProllyHash headCatHash, stagedHash;
  DoltliteCommit source;
  int rc;

  memset(&source, 0, sizeof(source));
  rc = doltliteGetHeadCatalogHash(db, &headCatHash);
  if( rc==SQLITE_OK ) rc = doltliteFlushCatalogToHash(db, pLocalCat);
  if( rc==SQLITE_OK ) rc = doltliteLoadCommit(db, pTheirHead, &source);
  if( rc==SQLITE_OK ){
    rc = mergeVerifyCleanAgainstHead(db, &headCatHash, pLocalCat,
        &source.catalogHash, pIgnoredCat, paLocal, pnLocal, pzErr);
  }
  if( rc==SQLITE_OK ){
    doltliteGetSessionStaged(db, &stagedHash);
    if( !prollyHashIsEmpty(&stagedHash)
     && prollyHashCompare(&stagedHash, &headCatHash)!=0
     && prollyHashCompare(&stagedHash, pLocalCat)!=0 ){
      struct TableEntry *aStagedLocal = 0;
      int nStagedLocal = 0;
      const char *zStagedDiff = 0;
      rc = mergeVerifyCleanAgainstHead(db, &headCatHash, &stagedHash,
          &source.catalogHash, 0, &aStagedLocal, &nStagedLocal, pzErr);
      if( rc==SQLITE_OK && nStagedLocal>0 ){
        rc = mergeStagedDiffersFromWorking(db, &stagedHash, pLocalCat,
            aStagedLocal, nStagedLocal, &zStagedDiff);
        if( rc==SQLITE_OK && zStagedDiff ){
          *pzErr = sqlite3_mprintf(
              "uncommitted changes would be stomped by merge: %s",
              zStagedDiff);
          rc = *pzErr ? SQLITE_ERROR : SQLITE_NOMEM;
        }
      }
      doltliteFreeCatalog(aStagedLocal, nStagedLocal);
    }
  }
  doltliteCommitClear(&source);
  return rc;
}

static int mergeRefFinishProblems(
  sqlite3 *db,
  sqlite3_context *context,
  DoltliteTxnState *pSaved,
  const ProllyHash *pAncCat,
  const ProllyHash *pTheirHead,
  const char *zBranch,
  int isMerging,
  int nMergeConflicts,
  int *pbFinished,
  char **pzErr
){
  int nViolations = 0;
  int rc;

  *pbFinished = 0;
  rc = doltliteDetectConstraintViolationsInTxn(db, pAncCat, &nViolations, pzErr);
  if( rc!=SQLITE_OK ) return rc;
  if( nViolations > 0 ){
    ProllyHash cvConflictsHash;
    rc = doltliteGetSessionConflictsCatalog(db, &cvConflictsHash);
    if( rc!=SQLITE_OK ) return rc;
    if( doltliteSetSessionMergeState(db, isMerging, pTheirHead,
                                    &cvConflictsHash)==SQLITE_OK ){
      (void)doltliteSetSessionMergeSourceSpec(db, zBranch, pTheirHead);
    }
    if( nMergeConflicts>0 ){
      (void)doltliteCmdFinishWithConflictsAndConstraintViolations(
          db, context, pSaved, nMergeConflicts, "Merge", 0, 0);
    }else{
      (void)doltliteCmdFinishWithConstraintViolations(
          db, context, pSaved, "Merge", 0,
          "Merge aborted: would have introduced constraint violations. "
          "The merge and the would-be violations have been rolled back "
          "with the enclosing savepoint, so dolt_constraint_violations "
          "is empty. To inspect the violations, re-run the merge inside "
          "a plain BEGIN/COMMIT transaction (no SAVEPOINT) so the "
          "violations are preserved instead of rolled back.");
    }
    *pbFinished = 1;
    return SQLITE_OK;
  }
  if( nMergeConflicts > 0 ){
    (void)doltliteCmdFinishWithConflicts(
        db, context, pSaved, nMergeConflicts, "Merge", 0);
    *pbFinished = 1;
  }
  return SQLITE_OK;
}

typedef struct MergeRefInputs MergeRefInputs;
struct MergeRefInputs {
  ProllyHash ourHead, theirHead, ancestorHash, cleanWorkingSet;
  ProllyHash ignoredCatHash, localCatHash;
  struct TableEntry *aLocal;
  int nLocal, nBases;
};

static int mergeRefPrepareInputs(
  sqlite3 *db,
  sqlite3_context *context,
  ChunkStore *cs,
  const char *zBranch,
  int noFastForward,
  int fastForwardOnly,
  int squash,
  MergeRefInputs *in,
  int *pbDone
){
  ProllyHash *aBases = 0;
  char *zOwnedErr = 0;
  int dirty = 0, rc;

  *pbDone = 1;
  rc = doltliteEnsureWriteTxnAndSavepoints(db);
  if( rc!=SQLITE_OK ) return mergeRefAbortAfterWriteTxn(db, context, 0, rc);

  doltliteGetSessionHead(db, &in->ourHead);
  if( prollyHashIsEmpty(&in->ourHead) ){
    return mergeRefAbortAfterWriteTxn(db, context,
        "no commits on current branch", rc);
  }
  if( doltliteMergeRejectActiveOpState(context, "merge", 0) ){
    doltliteFinishAutocommitWrite(db);
    return SQLITE_ERROR;
  }

  rc = doltliteResolveRef(db, zBranch, &in->theirHead);
  if( rc!=SQLITE_OK || prollyHashIsEmpty(&in->theirHead) ){
    return mergeRefAbortAfterWriteTxn(db, context,
        doltliteLookupRcIsStoreError(rc) ? sqlite3_errstr(rc)
                                         : "merge source not found", rc);
  }

  if( prollyHashCompare(&in->ourHead, &in->theirHead)==0 ){
    doltliteFinishAutocommitWrite(db);
    sqlite3_result_text(context, "Already up to date", -1, SQLITE_STATIC);
    return SQLITE_OK;
  }

  doltliteGetSessionWorkingSetBasis(db, &in->cleanWorkingSet);
  rc = doltliteHasUncommittedChanges(db, &dirty);
  if( rc!=SQLITE_OK ) return mergeRefAbortAfterWriteTxn(db, context, 0, rc);
  if( dirty ){
    rc = mergeRefCheckDirtyWorking(db, &in->theirHead, &in->localCatHash,
        &in->ignoredCatHash, &in->aLocal, &in->nLocal, &zOwnedErr);
    if( rc!=SQLITE_OK ){
      rc = mergeRefAbortAfterWriteTxn(db, context, zOwnedErr, rc);
      doltliteFreeCatalog(in->aLocal, in->nLocal);
      in->aLocal = 0;
      in->nLocal = 0;
      sqlite3_free(zOwnedErr);
      return rc;
    }
  }

  rc = doltliteFindAncestors(db, &in->ourHead, &in->theirHead,
                             &aBases, &in->nBases);
  if( rc==SQLITE_OK ) in->ancestorHash = aBases[0];
  else memset(&in->ancestorHash, 0, sizeof(in->ancestorHash));
  sqlite3_free(aBases);
  if( rc!=SQLITE_OK || prollyHashIsEmpty(&in->ancestorHash) ){
    doltliteFreeCatalog(in->aLocal, in->nLocal);
    in->aLocal = 0;
    in->nLocal = 0;
    return mergeRefAbortAfterWriteTxn(db, context,
        "no common ancestor found", rc);
  }

  if( prollyHashCompare(&in->ancestorHash, &in->theirHead)==0 ){
    doltliteFreeCatalog(in->aLocal, in->nLocal);
    in->aLocal = 0;
    in->nLocal = 0;
    doltliteFinishAutocommitWrite(db);
    sqlite3_result_text(context, "Already up to date", -1, SQLITE_STATIC);
    return SQLITE_OK;
  }

  if( fastForwardOnly && prollyHashCompare(&in->ancestorHash, &in->ourHead)!=0 ){
    doltliteFreeCatalog(in->aLocal, in->nLocal);
    in->aLocal = 0;
    in->nLocal = 0;
    return mergeRefAbortAfterWriteTxn(db, context,
        "fatal: Not possible to fast-forward, aborting", SQLITE_ERROR);
  }

  if( prollyHashCompare(&in->ancestorHash, &in->ourHead)==0 && !noFastForward ){
    rc = mergeFastForward(db, context, cs, &in->ourHead, &in->theirHead,
        &in->ignoredCatHash, &in->localCatHash, in->aLocal, in->nLocal, squash);
    doltliteFreeCatalog(in->aLocal, in->nLocal);
    in->aLocal = 0;
    in->nLocal = 0;
    return rc;
  }

  *pbDone = 0;
  return SQLITE_OK;
}

static int mergeRefRunThreeWayCatalogMerge(
  sqlite3 *db,
  const char *zBranch,
  int squash,
  MergeRefInputs *in,
  const ProllyHash *pOurCatHash,
  const ProllyHash *pTheirCatHash,
  ProllyHash *pAncCatHash,
  ProllyHash *pMergedCatHash,
  int *pnMergeConflicts,
  int *pIsMerging,
  MergePostActions *pPostAct,
  int *pbRestoreOnFail,
  const char **pzFail,
  char **pzOwnedErr
){
  VirtualBaseMerge vb;
  void *pPrevVb;
  int rc;

  memset(&vb, 0, sizeof(vb));
  if( in->nBases>1 ){
    DoltliteCommit virtualBase;
    memset(&virtualBase, 0, sizeof(virtualBase));
    *pbRestoreOnFail = 1;
    rc = mergeRefVirtualBase(db, &in->ourHead, &in->theirHead, 0,
                             &in->ancestorHash, &vb.pCheck, pzOwnedErr);
    if( rc==SQLITE_OK ) rc = doltliteLoadCommit(db, &in->ancestorHash, &virtualBase);
    if( rc==SQLITE_OK ) *pAncCatHash = virtualBase.catalogHash;
    doltliteCommitClear(&virtualBase);
    if( rc!=SQLITE_OK ){
      doltliteVirtualBaseCellsFree(vb.pCheck);
      return rc;
    }
    *pbRestoreOnFail = 0;
  }

  pPrevVb = doltliteSetVirtualBaseMerge(db, &vb);
  rc = doltliteMergeCatalogs(db, pAncCatHash, pOurCatHash, pTheirCatHash,
                             pMergedCatHash, pnMergeConflicts, pzOwnedErr,
                             &pPostAct->aSchema, &pPostAct->nSchema, 0, 1,
                             &pPostAct->azReindex, &pPostAct->nReindex,
                             &pPostAct->azRebuild, &pPostAct->nRebuild);
  doltliteSetVirtualBaseMerge(db, pPrevVb);
  doltliteVirtualBaseCellsFree(vb.pCheck);
  vb.pCheck = 0;
  if( rc!=SQLITE_OK && vb.bRefuse ){
    sqlite3_free(*pzOwnedErr);
    *pzOwnedErr = sqlite3_mprintf(
        "cannot merge: common ancestors conflict while building virtual merge base");
    if( !*pzOwnedErr ) rc = SQLITE_NOMEM;
  }
  if( rc!=SQLITE_OK ){
    if( !*pzOwnedErr ) *pzFail = "merge failed";
    return rc;
  }
  sqlite3_free(*pzOwnedErr);
  *pzOwnedErr = 0;

  if( *pnMergeConflicts>0 ){
    ProllyHash conflictsHash;
    *pbRestoreOnFail = 1;
    if( squash ){
      rc = doltliteSessionHasSchemaConflicts(db, pIsMerging);
      if( rc!=SQLITE_OK ) return rc;
    }
    rc = doltliteGetSessionConflictsCatalog(db, &conflictsHash);
    if( rc!=SQLITE_OK ) return rc;
    rc = doltliteSetSessionMergeState(db, *pIsMerging, &in->theirHead,
                                      &conflictsHash);
    if( rc==SQLITE_OK ){
      rc = doltliteSetSessionConflictsSourceCommit(db, &in->theirHead);
    }
    /* Spec cache only sharpens dolt_merge_status.source; ignore failure. */
    (void)doltliteSetSessionMergeSourceSpec(db, zBranch, &in->theirHead);
    if( rc!=SQLITE_OK ) return rc;
  }
  return SQLITE_OK;
}

int doltliteMergeRef(
  sqlite3 *db, sqlite3_context *context, const char *zBranch,
  const char *zMessage, const char *zAuthorName, const char *zAuthorEmail,
  int noFastForward, int fastForwardOnly, int noCommit, int squash
){
  ChunkStore *cs = doltliteGetChunkStore(db);
  MergeRefInputs in;
  ProllyHash ourCatHash, theirCatHash, ancCatHash, mergedCatHash, workingCatHash;
  DoltliteTxnState savedState;
  DoltliteCommit ourCommit, theirCommit;
  MergePostActions postAct = {0};
  const char *zFail = 0;
  char *zOwnedErr = 0;
  int nMergeConflicts = 0, rc;
  int bHaveSaved = 0, bPeerBusy = 0, bRestoreOnFail = 0, isMerging = !squash;
  int bProblemsFinished = 0, bDone = 0;

  memset(&in, 0, sizeof(in));
  memset(&ourCommit, 0, sizeof(ourCommit));
  memset(&theirCommit, 0, sizeof(theirCommit));
  memset(&savedState, 0, sizeof(savedState));
  memset(&mergedCatHash, 0, sizeof(mergedCatHash));

  if( !cs ){
    sqlite3_result_error(context, doltliteVcUnavailableMessage(db), -1);
    return SQLITE_ERROR;
  }
  if( !zBranch ){
    sqlite3_result_error(context, "branch name required", -1);
    return SQLITE_ERROR;
  }

  rc = mergeRefPrepareInputs(db, context, cs, zBranch, noFastForward,
                             fastForwardOnly, squash, &in, &bDone);
  if( bDone ) return rc;

  rc = mergeRefLoadCatalogs(db, &in.ourHead, &in.theirHead, &in.ancestorHash,
                            &ourCommit, &theirCommit,
                            &ourCatHash, &theirCatHash, &ancCatHash, &zFail);
  if( rc!=SQLITE_OK ) goto merge_fail;

  rc = doltliteSaveTxnState(db, &savedState);
  if( rc!=SQLITE_OK ) goto merge_fail;
  bHaveSaved = 1;

  rc = mergeRefRunThreeWayCatalogMerge(db, zBranch, squash, &in,
      &ourCatHash, &theirCatHash, &ancCatHash, &mergedCatHash,
      &nMergeConflicts, &isMerging, &postAct, &bRestoreOnFail,
      &zFail, &zOwnedErr);
  if( rc!=SQLITE_OK ) goto merge_fail;

  rc = doltliteRefreshAndConfirmHead(db, cs, &in.ourHead);
  if( rc==SQLITE_BUSY ){
    bPeerBusy = 1;
    goto merge_fail;
  }
  if( rc!=SQLITE_OK ) goto merge_fail;
  chunkStoreUnlock(cs);

  doltliteCommitClear(&ourCommit);
  doltliteCommitClear(&theirCommit);
  rc = mergeOverlayWorking(db, &mergedCatHash, &in.ignoredCatHash,
                           &in.localCatHash, in.aLocal, in.nLocal, 1,
                           &workingCatHash, &zOwnedErr);
  if( rc!=SQLITE_OK ){
    bRestoreOnFail = 1;
    goto merge_fail;
  }

  rc = mergeRefInstallMergedCatalog(db, &ancCatHash, &theirCatHash,
                                    &mergedCatHash, &in.ignoredCatHash,
                                    &workingCatHash, in.aLocal, in.nLocal,
                                    nMergeConflicts, &postAct, &zOwnedErr);
  if( rc!=SQLITE_OK ){
    bRestoreOnFail = 1;
    goto merge_fail;
  }

  rc = mergeRefFinishProblems(db, context, &savedState, &ancCatHash,
      &in.theirHead, zBranch, isMerging, nMergeConflicts, &bProblemsFinished,
      &zOwnedErr);
  if( rc!=SQLITE_OK ){
    bRestoreOnFail = 1;
    goto merge_fail;
  }
  if( bProblemsFinished ){
    bHaveSaved = 0;
    doltliteFreeCatalog(in.aLocal, in.nLocal);
    return SQLITE_ERROR;
  }

  rc = doltliteSetSessionStaged(db, &mergedCatHash);
  if( rc!=SQLITE_OK ){
    bRestoreOnFail = 1;
    goto merge_fail;
  }
  doltliteFreeCatalog(in.aLocal, in.nLocal);
  in.aLocal = 0;
  in.nLocal = 0;
  if( noCommit || squash ){
    return mergeRefLeaveUncommitted(
        db, context, &savedState, &in.ourHead, &in.theirHead, &workingCatHash,
        &in.cleanWorkingSet, zBranch, !squash);
  }
  return mergeRefCreateMergeCommit(
      db, context, &savedState, &in.ourHead, &in.theirHead, &mergedCatHash,
      &workingCatHash, &in.cleanWorkingSet,
      zBranch, zMessage, zAuthorName, zAuthorEmail);

merge_fail:
  doltliteFreeCatalog(in.aLocal, in.nLocal);
  mergePostActionsClear(&postAct);
  doltliteCommitClear(&ourCommit);
  doltliteCommitClear(&theirCommit);
  if( bHaveSaved ){
    if( bRestoreOnFail ){
      int restoreRc = doltliteRestoreTxnState(db, &savedState);
      doltliteTxnStateClear(&savedState);
      if( restoreRc!=SQLITE_OK ) rc = restoreRc;
    }else{
      doltliteTxnStateClear(&savedState);
    }
  }
  if( bPeerBusy ){
    doltliteCmdResultBranchBusyOrGone(context, db, "merge");
  }else if( zOwnedErr ){
    doltliteVcResultErrorCode(context, db, zOwnedErr, rc);
  }else if( zFail ){
    doltliteVcResultErrorCode(context, db, zFail, rc);
  }else{
    sqlite3_result_error_code(context, rc);
  }
  sqlite3_free(zOwnedErr);
  return SQLITE_ERROR;
}

static void doltliteMergeFunc(
  sqlite3_context *context, int argc, sqlite3_value **argv
){
  sqlite3 *db = sqlite3_context_db_handle(context);
  const char *zBranch = 0, *zMessage = 0, *zAuthor = 0, *zErr = 0;
  char *zAuthorName = 0, *zAuthorEmail = 0;
  DoltliteCmdArgs args;
  int isAbort = 0, noFastForward = 0, fastForwardOnly = 0, noCommit = 0;
  int commit = 0, noEdit = 0, skipVerification = 0, squash = 0, rc;
  DoltliteCmdOption aOption[] = {
    { "abort", 0, DOLTLITE_CMD_OPTION_FLAG, &isAbort, 0 },
    { "no-ff", 0, DOLTLITE_CMD_OPTION_FLAG, &noFastForward, 0 },
    { "ff-only", 0, DOLTLITE_CMD_OPTION_FLAG, &fastForwardOnly, 0 },
    { "no-commit", 0, DOLTLITE_CMD_OPTION_FLAG, &noCommit, 0 },
    { "commit", 0, DOLTLITE_CMD_OPTION_FLAG, &commit, 0 },
    { "no-edit", 0, DOLTLITE_CMD_OPTION_FLAG, &noEdit, 0 },
    { "squash", 0, DOLTLITE_CMD_OPTION_FLAG, &squash, 0 },
    { "skip-verification", 0, DOLTLITE_CMD_OPTION_FLAG, &skipVerification, 0 },
    { "message", 'm', DOLTLITE_CMD_OPTION_VALUE, 0, &zMessage },
    { "author", 0, DOLTLITE_CMD_OPTION_VALUE, 0, &zAuthor }
  };
  u8 isMerging = 0;

  if( doltliteCmdRejectInWriteStatement(context, "merge") ) return;
  if( doltliteCmdRejectDetached(context) ) return;
  if( doltliteCmdRejectReadOnly(context) ) return;
  if( !doltliteGetChunkStore(db) ){
    sqlite3_result_error(context, doltliteVcUnavailableMessage(db), -1);
    return;
  }
  if( argc<1 ){
    sqlite3_result_error(context, "usage: dolt_merge('branch')", -1);
    return;
  }

  rc = doltliteCmdParseArgs(context, argc, argv, aOption, ArraySize(aOption),
                            0, &args);
  if( rc!=SQLITE_OK ) return;
  if( args.nPositional>1 ){
    zErr = "too many positional arguments to dolt_merge";
    goto merge_func_done;
  }
  if( args.nPositional==1 ) zBranch = args.azPositional[0];

  if( isAbort ){
    ProllyHash mergeHead;
    if( doltliteMergeRejectLifecycleArgs(context, 1, 0,
          zBranch || zMessage || zAuthor || noFastForward || fastForwardOnly
          || noCommit || commit || noEdit || squash || skipVerification, 0) ){
      goto merge_func_done;
    }
    doltliteGetSessionMergeState(db, &isMerging, &mergeHead, 0);
    if( !isMerging && (prollyHashIsEmpty(&mergeHead)
     || (!doltliteSessionHasUnresolvedConflicts(db)
      && !doltliteSessionHasConstraintViolations(db))) ){
      zErr = "no merge in progress";
      goto merge_func_done;
    }
    rc = mergeAbortInPlace(db);
    if( rc==SQLITE_BUSY ){
      doltliteCmdResultBranchBusyOrGone(context, db, "merge");
    }else if( rc!=SQLITE_OK ){
      sqlite3_result_error_code(context, rc);
    }else{
      sqlite3_result_int(context, 0);
    }
    goto merge_func_done;
  }

  if( commit && noCommit ){
    zErr = "cannot define both 'commit' and 'no-commit' flags at the same time";
  }else if( squash && commit ){
    zErr = "flags '--squash' and '--commit' cannot be used together";
  }else if( squash && noFastForward ){
    zErr = "flags '--squash' and '--no-ff' cannot be used together";
  }else if( fastForwardOnly && (noFastForward || squash) ){
    zErr = "--ff-only and --no-ff or --squash cannot be used together";
  }
  if( zErr ) goto merge_func_done;

  if( zAuthor
   && doltliteCmdParseAuthor(context, zAuthor, &zAuthorName, &zAuthorEmail)
      !=SQLITE_OK ){
    goto merge_func_done;
  }
  (void)doltliteMergeRef(db, context, zBranch, zMessage, zAuthorName,
                         zAuthorEmail, noFastForward, fastForwardOnly,
                         noCommit, squash);
  sqlite3_free(zAuthorName);
  sqlite3_free(zAuthorEmail);

merge_func_done:
  if( zErr ) sqlite3_result_error(context, zErr, -1);
  doltliteCmdArgsClear(&args);
}


int doltliteMergeCmdRegister(sqlite3 *db){
  return doltliteCreateCommandFunc(db, "dolt_merge", -1,
                                 doltliteMergeFunc);
}

#endif
