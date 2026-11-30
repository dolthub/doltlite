#ifdef DOLTLITE_PROLLY

#include "sqliteInt.h"
#include "chunk_store.h"
#include "doltlite_internal.h"
#include "doltlite_ignore.h"

#include <stdlib.h>
#include <string.h>

typedef struct CleanNames CleanNames;
struct CleanNames {
  char **az;
  int n;
  int nAlloc;
};

static void cleanNamesClear(CleanNames *pNames){
  int i;
  for(i=0; i<pNames->n; i++) sqlite3_free(pNames->az[i]);
  sqlite3_free(pNames->az);
  memset(pNames, 0, sizeof(*pNames));
}

static int cleanNamesContains(const CleanNames *pNames, const char *zName){
  int i;
  for(i=0; i<pNames->n; i++){
    if( sqlite3_stricmp(pNames->az[i], zName)==0 ) return 1;
  }
  return 0;
}

static int cleanNamesAppend(CleanNames *pNames, const char *zName){
  char *zCopy;
  int rc;
  if( cleanNamesContains(pNames, zName) ) return SQLITE_OK;
  rc = DOLTLITE_GROW_ARRAY(&pNames->az, &pNames->nAlloc, pNames->n+1, 8);
  if( rc!=SQLITE_OK ) return rc;
  zCopy = sqlite3_mprintf("%s", zName);
  if( !zCopy ) return SQLITE_NOMEM;
  pNames->az[pNames->n++] = zCopy;
  return SQLITE_OK;
}

static int cleanIsSystemName(const char *zName){
  return sqlite3_strnicmp(zName, "sqlite_", 7)==0
      || (sqlite3_strnicmp(zName, "dolt_", 5)==0
          && sqlite3_stricmp(zName, "dolt_schemas")!=0);
}

static int cleanLoadStagedNames(
  sqlite3 *db,
  ChunkStore *cs,
  CleanNames *pStaged
){
  ProllyHash stagedHash;
  SchemaEntry *aSchema = 0;
  int nSchema = 0;
  int i;
  int rc;

  doltliteGetSessionStaged(db, &stagedHash);
  if( prollyHashIsEmpty(&stagedHash) ){
    rc = doltliteGetHeadCatalogHash(db, &stagedHash);
    if( rc!=SQLITE_OK ) return rc;
  }
  if( prollyHashIsEmpty(&stagedHash) ) return SQLITE_OK;

  rc = loadSchemaFromCatalog(db, cs, doltliteGetCache(db), &stagedHash,
                             &aSchema, &nSchema);
  for(i=0; rc==SQLITE_OK && i<nSchema; i++){
    if( aSchema[i].zType && (strcmp(aSchema[i].zType, "view")==0
                         || strcmp(aSchema[i].zType, "trigger")==0) ){
      rc = cleanNamesAppend(pStaged, "dolt_schemas");
    }else if( aSchema[i].zType && strcmp(aSchema[i].zType, "table")==0
     && aSchema[i].zName && !cleanIsSystemName(aSchema[i].zName) ){
      rc = cleanNamesAppend(pStaged, aSchema[i].zName);
    }
  }
  freeSchemaEntries(aSchema, nSchema);
  return rc;
}

static int cleanNameCmp(const void *pA, const void *pB){
  const char *zA = *(const char * const *)pA;
  const char *zB = *(const char * const *)pB;
  return strcmp(zA, zB);
}

static int cleanHasSchemas(sqlite3 *db, int *pHas){
  sqlite3_stmt *pStmt = 0;
  int rc;
  *pHas = 0;
  rc = sqlite3_prepare_v2(db,
      "SELECT 1 FROM main.sqlite_master "
      "WHERE type IN ('view','trigger') LIMIT 1",
      -1, &pStmt, 0);
  if( rc==SQLITE_OK ){
    rc = sqlite3_step(pStmt);
    if( rc==SQLITE_ROW ){
      *pHas = 1;
      rc = SQLITE_OK;
    }else if( rc==SQLITE_DONE ){
      rc = SQLITE_OK;
    }
  }
  {
    int rc2 = sqlite3_finalize(pStmt);
    if( rc==SQLITE_OK ) rc = rc2;
  }
  return rc;
}

static int cleanIsLiveTableType(const char *zType){
  return zType && (strcmp(zType, "table")==0 || strcmp(zType, "virtual")==0);
}

static int cleanResolveLiveName(
  sqlite3 *db,
  const char *zName,
  char **pzResolved
){
  sqlite3_stmt *pStmt = 0;
  int rc;
  *pzResolved = 0;
  if( !zName || cleanIsSystemName(zName) ) return SQLITE_NOTFOUND;
  /* Use PRAGMA main.table_list directly instead of the pragma_table_list
  ** eponymous virtual table so a user table or view named pragma_table_list
  ** in temp, main, or an attached database cannot shadow it. */
  rc = sqlite3_prepare_v2(db, "PRAGMA main.table_list", -1, &pStmt, 0);
  if( rc==SQLITE_OK ){
    int found = 0;
    while( (rc = sqlite3_step(pStmt))==SQLITE_ROW ){
      const char *zSchema = (const char*)sqlite3_column_text(pStmt, 0);
      const char *zTab = (const char*)sqlite3_column_text(pStmt, 1);
      const char *zType = (const char*)sqlite3_column_text(pStmt, 2);
      if( zSchema && sqlite3_stricmp(zSchema, "main")==0
       && zTab && cleanIsLiveTableType(zType)
       && sqlite3_stricmp(zTab, zName)==0 ){
        *pzResolved = sqlite3_mprintf("%s", zTab);
        rc = *pzResolved ? SQLITE_OK : SQLITE_NOMEM;
        found = 1;
        break;
      }
    }
    if( !found && rc==SQLITE_DONE ) rc = SQLITE_NOTFOUND;
  }
  {
    int rc2 = sqlite3_finalize(pStmt);
    if( rc==SQLITE_OK ) rc = rc2;
  }
  if( rc==SQLITE_NOTFOUND && sqlite3_stricmp(zName, "dolt_schemas")==0 ){
    int hasSchemas = 0;
    rc = cleanHasSchemas(db, &hasSchemas);
    if( rc==SQLITE_OK ){
      if( hasSchemas ){
        *pzResolved = sqlite3_mprintf("dolt_schemas");
        rc = *pzResolved ? SQLITE_OK : SQLITE_NOMEM;
      }else{
        rc = SQLITE_NOTFOUND;
      }
    }
  }
  return rc;
}

static int cleanLoadAllLiveNames(sqlite3 *db, CleanNames *pNames){
  sqlite3_stmt *pStmt = 0;
  int hasSchemas = 0;
  int rc = sqlite3_prepare_v2(db, "PRAGMA main.table_list", -1, &pStmt, 0);
  while( rc==SQLITE_OK ){
    rc = sqlite3_step(pStmt);
    if( rc!=SQLITE_ROW ) break;
    {
      const char *zSchema = (const char*)sqlite3_column_text(pStmt, 0);
      const char *zName = (const char*)sqlite3_column_text(pStmt, 1);
      const char *zType = (const char*)sqlite3_column_text(pStmt, 2);
      if( zSchema && sqlite3_stricmp(zSchema, "main")==0
       && zName && cleanIsLiveTableType(zType)
       && !cleanIsSystemName(zName)
       && sqlite3_stricmp(zName, "dolt_schemas")!=0 ){
        rc = cleanNamesAppend(pNames, zName);
      }else{
        rc = SQLITE_OK;
      }
    }
  }
  if( rc==SQLITE_DONE ) rc = SQLITE_OK;
  {
    int rc2 = sqlite3_finalize(pStmt);
    if( rc==SQLITE_OK ) rc = rc2;
  }
  if( rc==SQLITE_OK ){
    rc = cleanHasSchemas(db, &hasSchemas);
    if( rc==SQLITE_OK && hasSchemas ){
      rc = cleanNamesAppend(pNames, "dolt_schemas");
    }
  }
  if( rc==SQLITE_OK && pNames->n>1 ){
    qsort(pNames->az, (size_t)pNames->n, sizeof(pNames->az[0]), cleanNameCmp);
  }
  return rc;
}

static int cleanDropSchemas(sqlite3 *db){
  CleanNames statements = {0};
  sqlite3_stmt *pStmt = 0;
  int i;
  int rc = sqlite3_prepare_v2(db,
      "SELECT type, name FROM main.sqlite_master "
      "WHERE type IN ('view','trigger') ORDER BY type, name", -1, &pStmt, 0);
  while( rc==SQLITE_OK && (rc = sqlite3_step(pStmt))==SQLITE_ROW ){
    const char *zType = (const char*)sqlite3_column_text(pStmt, 0);
    const char *zName = (const char*)sqlite3_column_text(pStmt, 1);
    char *zSql = sqlite3_mprintf("DROP %s main.\"%w\"", zType, zName);
    rc = zSql ? cleanNamesAppend(&statements, zSql) : SQLITE_NOMEM;
    sqlite3_free(zSql);
  }
  if( rc==SQLITE_DONE ) rc = SQLITE_OK;
  {
    int rc2 = sqlite3_finalize(pStmt);
    if( rc==SQLITE_OK ) rc = rc2;
  }
  for(i=0; rc==SQLITE_OK && i<statements.n; i++){
    rc = sqlite3_exec(db, statements.az[i], 0, 0, 0);
  }
  cleanNamesClear(&statements);
  return rc;
}

static int cleanDropTables(sqlite3 *db, const CleanNames *pNames){
  int i;
  int rc = SQLITE_OK;
  int fkeys = 0;
  int ignored = 0;
  rc = sqlite3_db_config(db, SQLITE_DBCONFIG_ENABLE_FKEY, -1, &fkeys);
  if( rc==SQLITE_OK && fkeys ){
    rc = sqlite3_db_config(db, SQLITE_DBCONFIG_ENABLE_FKEY, 0, &ignored);
  }
  for(i=pNames->n-1; rc==SQLITE_OK && i>=0; i--){
    char *zSql;
    if( sqlite3_stricmp(pNames->az[i], "dolt_schemas")==0 ){
      rc = cleanDropSchemas(db);
      continue;
    }
    zSql = sqlite3_mprintf("DROP TABLE main.\"%w\"", pNames->az[i]);
    if( !zSql ){
      rc = SQLITE_NOMEM;
      break;
    }
    rc = sqlite3_exec(db, zSql, 0, 0, 0);
    sqlite3_free(zSql);
  }
  if( fkeys ){
    int rc2 = sqlite3_db_config(db, SQLITE_DBCONFIG_ENABLE_FKEY, 1, &ignored);
    if( rc==SQLITE_OK ) rc = rc2;
  }
  return rc;
}

static int cleanCheckIgnore(
  sqlite3 *db,
  sqlite3_context *context,
  const char *zName,
  int *pIgnored
){
  char *zErr = 0;
  int rc = doltliteCheckIgnore(db, zName, pIgnored, &zErr);
  if( rc==SQLITE_CONSTRAINT ){
    sqlite3_result_error(context, zErr ? zErr : "dolt_ignore conflict", -1);
  }else if( rc!=SQLITE_OK ){
    sqlite3_result_error_code(context, rc);
  }
  sqlite3_free(zErr);
  return rc;
}

static void doltliteCleanFunc(
  sqlite3_context *context,
  int argc,
  sqlite3_value **argv
){
  sqlite3 *db = sqlite3_context_db_handle(context);
  ChunkStore *cs = doltliteGetChunkStore(db);
  DoltliteCmdArgs args;
  CleanNames staged;
  CleanNames selected;
  CleanNames untracked;
  int dryRun = 0;
  int includeIgnored = 0;
  DoltliteCmdOption aOption[] = {
    { "dry-run", 0, DOLTLITE_CMD_OPTION_FLAG, &dryRun, 0 },
    { "x", 'x', DOLTLITE_CMD_OPTION_FLAG, &includeIgnored, 0 }
  };
  int i;
  int rc;
  int haveSaved = 0;
  DoltliteTxnState saved;
  ProllyHash wsBasis;

  if( doltliteCmdRejectInWriteStatement(context, "clean") ) return;
  memset(&args, 0, sizeof(args));
  memset(&staged, 0, sizeof(staged));
  memset(&selected, 0, sizeof(selected));
  memset(&untracked, 0, sizeof(untracked));

  if( doltliteCmdRejectDetached(context) ) return;
  if( doltliteCmdRejectReadOnly(context) ) return;
  if( !cs ){
    sqlite3_result_error(context, doltliteVcUnavailableMessage(db), -1);
    return;
  }
  for(i=0; i<argc; i++){
    if( sqlite3_value_type(argv[i])==SQLITE_NULL ){
      sqlite3_result_error(context,
                           "failed to clean; table not found: ''", -1);
      goto clean_done;
    }
  }
  rc = doltliteCmdParseArgs(context, argc, argv, aOption, ArraySize(aOption),
                            0, &args);
  if( rc!=SQLITE_OK ) goto clean_done;
  rc = doltliteRefreshAutocommitWorkingState(db);
  if( rc!=SQLITE_OK ) goto clean_error;
  doltliteGetSessionWorkingSetBasis(db, &wsBasis);

  if( args.nPositional ){
    for(i=0; i<args.nPositional; i++){
      char *zResolved = 0;
      rc = cleanResolveLiveName(db, args.azPositional[i], &zResolved);
      if( rc==SQLITE_NOTFOUND ){
        char *zErr = sqlite3_mprintf("failed to clean; table not found: '%s'",
                                     args.azPositional[i]);
        sqlite3_result_error(context, zErr ? zErr : "table not found", -1);
        sqlite3_free(zErr);
        goto clean_done;
      }
      if( rc!=SQLITE_OK ){
        sqlite3_free(zResolved);
        goto clean_error;
      }
      rc = cleanNamesAppend(&selected, zResolved);
      sqlite3_free(zResolved);
      if( rc!=SQLITE_OK ) goto clean_error;
    }
  }else{
    rc = cleanLoadAllLiveNames(db, &selected);
    if( rc!=SQLITE_OK ) goto clean_error;
  }

  rc = cleanLoadStagedNames(db, cs, &staged);
  if( rc!=SQLITE_OK ) goto clean_error;
  for(i=0; i<selected.n; i++){
    if( !cleanNamesContains(&staged, selected.az[i]) ){
      if( doltliteNonlocalMatches(db, selected.az[i]) ) continue;
      if( args.nPositional==0 && !includeIgnored ){
        int ignored = 0;
        rc = cleanCheckIgnore(db, context, selected.az[i], &ignored);
        if( rc!=SQLITE_OK ) goto clean_done;
        if( ignored ) continue;
      }
      rc = cleanNamesAppend(&untracked, selected.az[i]);
      if( rc!=SQLITE_OK ) goto clean_error;
    }
  }

  if( !dryRun && untracked.n==0 && cs->refs.nBranches>0
   && chunkStoreFindBranch(cs, doltliteGetSessionBranch(db), 0)==SQLITE_NOTFOUND ){
    rc = doltliteEnsureWriteTxnAndSavepoints(db);
    if( rc!=SQLITE_OK ){
      doltliteCmdResultWriteTxnError(context, db, rc);
      goto clean_done;
    }
  }
  if( !dryRun && untracked.n>0 ){
    rc = doltliteEnsureWriteTxnAndSavepoints(db);
    if( rc==SQLITE_OK ) rc = doltliteConfirmWorkingSet(db, cs, &wsBasis);
    if( rc!=SQLITE_OK ) goto clean_rollback;
    rc = doltliteSaveTxnState(db, &saved);
    if( rc!=SQLITE_OK ) goto clean_rollback;
    haveSaved = 1;
    db->nVcStatementRestore++;
    rc = cleanDropTables(db, &untracked);
    db->nVcStatementRestore--;
    if( rc!=SQLITE_OK ) goto clean_rollback;
    rc = db->autoCommit ? doltlitePersistWorkingSet(db)
                        : doltliteSaveWorkingSet(db);
    if( rc!=SQLITE_OK ) goto clean_rollback;
  }
  sqlite3_result_int(context, 0);
  goto clean_done;

clean_rollback:
  if( haveSaved ){
    rc = doltliteRestoreTxnStateOnFailure(db, &saved, rc);
    haveSaved = 0;
  }
clean_error:
  /* A missing branch is SQLITE_BUSY with no message of its own, including
  ** when the refusal happens inside the transaction that drops untracked
  ** tables. sqlite3_errstr would say "database is locked". */
  if( (rc&0xff)==SQLITE_BUSY ){
    const char *zMissing;
    const char *zSession;
    int bGone;

    zMissing = 0;
    bGone = 0;
    if( db->nDb>0 && db->aDb[0].pBt ){
      zMissing = doltliteBtreeMissingWriteBranch(db->aDb[0].pBt);
    }
    zSession = doltliteGetSessionBranch(db);
    if( zMissing ){
      bGone = 1;
    }else if( cs && zSession && cs->refs.nBranches>0
           && chunkStoreFindBranch(cs, zSession, 0)==SQLITE_NOTFOUND ){
      bGone = 1;
    }
    if( bGone ){
      doltliteCmdResultWriteTxnError(context, db, rc);
      goto clean_done;
    }
  }
  /* A sub-call that fails without touching the connection leaves errmsg
  ** reading "not an error". */
  sqlite3_result_error(context,
      sqlite3_errcode(db)==SQLITE_OK ? sqlite3_errstr(rc) : sqlite3_errmsg(db),
      -1);
  sqlite3_result_error_code(context, rc);
clean_done:
  if( haveSaved ) doltliteTxnStateClear(&saved);
  doltliteFinishAutocommitWrite(db);
  cleanNamesClear(&untracked);
  cleanNamesClear(&selected);
  cleanNamesClear(&staged);
  doltliteCmdArgsClear(&args);
}

int doltliteCleanRegister(sqlite3 *db){
  return doltliteCreateCommandFunc(db, "dolt_clean", -1,
                                 doltliteCleanFunc);
}

#endif
