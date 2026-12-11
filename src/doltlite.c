#ifdef DOLTLITE_PROLLY

#include "sqliteInt.h"
#include "doltlite_internal.h"
#include "doltlite_register.h"
#include "doltlite_constraint_violations.h"
#include "doltlite_ignore.h"

void doltliteRegisterBuiltinFunctions(void){
  doltliteRegisterEngineBuiltin();
  doltliteCommitCmdRegisterBuiltins();
  doltliteAddRegisterBuiltins();
  doltliteCleanRegisterBuiltins();
  doltliteResetRegisterBuiltins();
  doltliteMergeCmdRegisterBuiltins();
  doltliteCherryPickRegisterBuiltins();
  doltliteRevertRegisterBuiltins();
  doltliteRebaseRegisterBuiltins();
  doltliteConfigRegisterBuiltins();
  doltliteBranchRegisterBuiltins();
  doltliteTagRegisterBuiltins();
  doltliteConflictsRegisterBuiltins();
  doltliteGcRegisterBuiltins();
  doltliteAncestorRegisterBuiltins();
  doltliteDumpRegisterBuiltins();
  doltliteRemoteSqlRegisterBuiltins();
  doltliteHashofRegisterBuiltins();
  doltliteVerifyConstraintsRegisterBuiltins();
}

typedef struct DoltliteStaticModDesc DoltliteStaticModDesc;
struct DoltliteStaticModDesc {
  const char *zName;
  int (*xRegister)(sqlite3*);
};

static const DoltliteStaticModDesc aStaticModules[] = {
  { "dolt_log",                  doltliteLogRegister },
  { "dolt_commit_ancestors",     doltliteCommitAncestorsRegister },
  { "dolt_status",               doltliteStatusRegister },
  { "dolt_merge_status",         doltliteMergeStatusRegister },
  { "dolt_diff",                 doltliteDiffRegister },
  { "dolt_branches",             doltliteBranchesRegister },
  { "dolt_remote_branches",      doltliteBranchesRegister },
  { "dolt_tags",                 doltliteTagRegister },
  { "dolt_conflicts",            doltliteConflictsRegister },
  { "dolt_schema_conflicts",     doltliteConflictsRegister },
  { "dolt_merge_bases",          doltliteAncestorRegister },
  { "dolt_schema_diff",          doltliteSchemaDiffRegister },
  { "dolt_patch",                doltlitePatchRegister },
  { "dolt_schemas",              doltliteSchemasRegister },
  { "dolt_history_dolt_schemas", doltliteSchemasRegister },
  { "dolt_diff_dolt_schemas",    doltliteSchemasRegister },
  { "dolt_blame_dolt_schemas",   doltliteSchemasRegister },
  { "dolt_diff_stat",            doltliteDiffStatRegister },
  { "dolt_diff_summary",         doltliteDiffStatRegister },
  { "dolt_remotes",              doltliteRemotesModuleRegister },
  { "dolt_creds_ls",             doltliteCredsModuleRegister },
  { "dolt_constraint_violations",doltliteConstraintViolationsRegister },
  { "dolt_docs",                 doltliteDocsRegister },
  { "dolt_engine_stats",         doltliteEngineStatsRegister },
  { "dolt_tests",                doltliteTestsRegister },
  { "dolt_test_run",             doltliteTestsRegister },
  { "dolt_ignore",               doltliteIgnoreRegister },
  { "dolt_nonlocal_tables",      doltliteNonlocalRegister },
};

Module *doltliteLazyModuleRegister(sqlite3 *db, const char *zName){
  int i, rc;
  if( !db || !zName || db->mallocFailed ) return 0;
  if( db->mBuiltinExtLoaded!=0xff ){
    rc = sqlite3DoltliteEnsureBuiltinExtForModule(db, zName);
    if( rc!=SQLITE_OK ) return 0;
    {
      Module *pMod = (Module*)sqlite3HashFind(&db->aModule, zName);
      if( pMod ) return pMod;
    }
  }
  for(i=0; i<ArraySize(aStaticModules); i++){
    if( sqlite3StrICmp(zName, aStaticModules[i].zName)==0 ){
      rc = aStaticModules[i].xRegister(db);
      if( rc==SQLITE_NOMEM || rc==SQLITE_IOERR_NOMEM ){
        sqlite3OomFault(db);
        return 0;
      }
      if( rc!=SQLITE_OK ) return 0;
      return (Module*)sqlite3HashFind(&db->aModule, zName);
    }
  }
  if( db->nDb>0 && sqlite3BtreeIsDoltliteFormat(db->aDb[0].pBt) ){
    if( sqlite3StrNICmp(zName, "dolt_conflicts_", 15)==0 && zName[15]!=0 ){
      rc = doltliteRegisterMissingConflictTables(db);
      if( rc==SQLITE_NOMEM || rc==SQLITE_IOERR_NOMEM ){
        sqlite3OomFault(db);
        return 0;
      }
      if( rc!=SQLITE_OK ) return 0;
      return (Module*)sqlite3HashFind(&db->aModule, zName);
    }
    return doltliteHistoricalModuleRegister(db, zName);
  }
  return 0;
}

int doltliteRegisterAllModules(sqlite3 *db){
  int i, rc = sqlite3DoltliteEnsureAllBuiltinExt(db);
  for(i=0; rc==SQLITE_OK && i<ArraySize(aStaticModules); i++){
    if( sqlite3HashFind(&db->aModule, aStaticModules[i].zName)==0 ){
      rc = aStaticModules[i].xRegister(db);
    }
  }
  if( rc==SQLITE_OK && db->nDb>0
   && sqlite3BtreeIsDoltliteFormat(db->aDb[0].pBt) ){
    rc = doltliteRegisterMissingConflictTables(db);
    if( rc==SQLITE_OK ){
      rc = doltliteForEachUserTableMissing(db, "dolt_workspace_",
                                           doltliteWorkspaceTableModule());
    }
    if( rc==SQLITE_OK ){
      rc = doltliteForEachUserTableMissing(db, "dolt_blame_",
                                           doltliteBlameTableModule());
    }
    if( rc==SQLITE_OK ){
      rc = doltliteForEachUserTableMissing(db, "dolt_constraint_violations_",
                                     doltliteConstraintViolationTableModule());
    }
  }
  if( rc==SQLITE_NOMEM || rc==SQLITE_IOERR_NOMEM ){
    sqlite3OomFault(db);
  }
  return rc;
}

int doltliteRegister(sqlite3 *db){
  int rc = doltliteMaybeSeedRepo(db);
  if( rc==SQLITE_OK ) doltliteBtreeRegistrationDone(db);
  return rc;
}

#endif
