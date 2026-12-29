#ifdef DOLTLITE_PROLLY

#include "sqliteInt.h"
#include "doltlite_internal.h"
#include "doltlite_register.h"
#include "doltlite_constraint_violations.h"
#include "doltlite_ignore.h"

#if defined(SQLITE_ENABLE_RTREE) && !defined(SQLITE_OMIT_VIRTUALTABLE)
int sqlite3RtreeInit(sqlite3*);
void doltliteRtreeRegisterBuiltins(void);
#endif
#ifdef SQLITE_ENABLE_DBPAGE_VTAB
int doltliteDbpageRegister(sqlite3*);
#endif
#ifdef SQLITE_ENABLE_STMTVTAB
int sqlite3StmtVtabInit(sqlite3*);
#endif
#if defined(DOLTLITE_VEC1) && DOLTLITE_VEC1
int sqlite3Vec1Init(sqlite3*);
void doltliteVec1RegisterBuiltins(void);
#endif

static FuncDef aExtBuiltinFunc[40];
static int nExtBuiltinFunc = 0;

void doltliteRegisterBuiltinExtFunc(
  const char *zName,
  int nArg,
  int encFlags,
  void (*xSFunc)(sqlite3_context*,int,sqlite3_value**),
  void (*xFinalize)(sqlite3_context*)
){
  FuncDef *p;
  u32 flags;
  assert( nExtBuiltinFunc < ArraySize(aExtBuiltinFunc) );
  p = &aExtBuiltinFunc[nExtBuiltinFunc++];
  memset(p, 0, sizeof(*p));
  flags = (u32)(encFlags & (SQLITE_FUNC_ENCMASK | SQLITE_DETERMINISTIC
                           | SQLITE_DIRECTONLY | SQLITE_SUBTYPE
                           | SQLITE_INNOCUOUS | SQLITE_RESULT_SUBTYPE
                           | SQLITE_SELFORDER1));
  flags ^= SQLITE_FUNC_UNSAFE;
  p->nArg = (i8)nArg;
  p->funcFlags = SQLITE_FUNC_BUILTIN | flags;
  p->xSFunc = xSFunc;
  p->xFinalize = xFinalize;
  p->zName = zName;
  sqlite3InsertBuiltinFuncs(p, 1);
}

void doltliteRegisterBuiltinFunctions(void){
  nExtBuiltinFunc = 0;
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
#if defined(SQLITE_ENABLE_RTREE) && !defined(SQLITE_OMIT_VIRTUALTABLE)
  doltliteRtreeRegisterBuiltins();
#endif
#if defined(DOLTLITE_VEC1) && DOLTLITE_VEC1
  doltliteVec1RegisterBuiltins();
#endif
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
  { "dolt_json_diff",            doltliteJsonDiffRegister },
  { "dolt_remotes",              doltliteRemotesModuleRegister },
  { "dolt_creds_ls",             doltliteCredsModuleRegister },
  { "dolt_constraint_violations",doltliteConstraintViolationsRegister },
  { "dolt_docs",                 doltliteDocsRegister },
  { "dolt_engine_stats",         doltliteEngineStatsRegister },
  { "dolt_tests",                doltliteTestsRegister },
  { "dolt_test_run",             doltliteTestsRegister },
  { "dolt_ignore",               doltliteIgnoreRegister },
  { "dolt_nonlocal_tables",      doltliteNonlocalRegister },
#if defined(SQLITE_ENABLE_RTREE) && !defined(SQLITE_OMIT_VIRTUALTABLE)
  { "rtree",                     sqlite3RtreeInit },
  { "rtree_i32",                 sqlite3RtreeInit },
#ifdef SQLITE_ENABLE_GEOPOLY
  { "geopoly",                   sqlite3RtreeInit },
#endif
#endif
#ifdef SQLITE_ENABLE_DBPAGE_VTAB
  { "sqlite_dbpage",             doltliteDbpageRegister },
#endif
#ifdef SQLITE_ENABLE_DBSTAT_VTAB
  { "dbstat",                    sqlite3DbstatRegister },
#endif
#ifdef SQLITE_ENABLE_STMTVTAB
  { "sqlite_stmt",               sqlite3StmtVtabInit },
#endif
#ifdef SQLITE_ENABLE_BYTECODE_VTAB
  { "bytecode",                  sqlite3VdbeBytecodeVtabInit },
  { "tables_used",               sqlite3VdbeBytecodeVtabInit },
#endif
#if defined(DOLTLITE_VEC1) && DOLTLITE_VEC1
  { "vec1",                      sqlite3Vec1Init },
  { "vec1cat",                   sqlite3Vec1Init },
#endif
};

Module *doltliteLazyModuleRegister(sqlite3 *db, const char *zName){
  int i, rc;
  if( !db || !zName || db->mallocFailed ) return 0;
  if( db->mDbFlags & DBFLAG_DoltliteModulesDropped ) return 0;
  switch( sqlite3UpperToLower[(u8)zName[0]] ){
    case 'b': case 'd': case 'g': case 'r': case 's': case 't': case 'v':
      break;
    default:
      return 0;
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
  if( (zName[0]=='d' || zName[0]=='D')
   && sqlite3StrNICmp(zName, "dolt_", 5)==0
   && db->nDb>0 && sqlite3BtreeIsDoltliteFormat(db->aDb[0].pBt) ){
    if( sqlite3StrNICmp(zName, "dolt_conflicts_", 15)==0 && zName[15]!=0 ){
      Module *pMod;
      rc = doltliteRegisterMissingConflictTables(db);
      if( rc==SQLITE_NOMEM || rc==SQLITE_IOERR_NOMEM ){
        sqlite3OomFault(db);
        return 0;
      }
      if( rc!=SQLITE_OK ) return 0;
      pMod = (Module*)sqlite3HashFind(&db->aModule, zName);
      if( pMod==0 ){
        Table *pTab = sqlite3FindTable(db, zName + 15, "main");
        if( pTab && IsOrdinaryTable(pTab) ){
          rc = doltliteRegisterConflictTable(db, pTab->zName);
          if( rc==SQLITE_NOMEM || rc==SQLITE_IOERR_NOMEM ){
            sqlite3OomFault(db);
            return 0;
          }
          if( rc!=SQLITE_OK ) return 0;
          pMod = (Module*)sqlite3HashFind(&db->aModule, zName);
        }
      }
      return pMod;
    }
    return doltliteHistoricalModuleRegister(db, zName);
  }
  return 0;
}

#if defined(DOLTLITE_VEC1) && DOLTLITE_VEC1
void *doltliteVec1ModuleAux(sqlite3 *db){
  Module *pMod = (Module*)sqlite3HashFind(&db->aModule, "vec1");
  if( pMod==0 ){
    pMod = doltliteLazyModuleRegister(db, "vec1");
  }
  return pMod ? pMod->pAux : 0;
}
#endif

int doltliteRegisterAllModules(sqlite3 *db){
  int i, rc = SQLITE_OK;
  if( db->mDbFlags & DBFLAG_DoltliteModulesDropped ) return SQLITE_OK;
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
