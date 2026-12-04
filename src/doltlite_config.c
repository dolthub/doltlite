#ifdef DOLTLITE_PROLLY

#include "sqliteInt.h"
#include "prolly_hash.h"
#include "prolly_hashset.h"
#include "chunk_store.h"
#include "prolly_cursor.h"
#include "prolly_cache.h"
#include "prolly_diff.h"
#include "doltlite_commit.h"
#include "doltlite_record.h"
#include "doltlite_internal.h"
#include <stddef.h>
#include "doltlite_ignore.h"

#include <string.h>
#include <ctype.h>
#include <time.h>

static void doltliteConfigFunc(sqlite3_context *context, int argc, sqlite3_value **argv){
  sqlite3 *db = sqlite3_context_db_handle(context);
  const char *zKey;

  if( argc<1 ){
    sqlite3_result_error(context, "usage: dolt_config(key [, value])", -1);
    return;
  }
  if( argc>2 ){
    sqlite3_result_error(context,
      "too many positional arguments to dolt_config", -1);
    return;
  }
  {
    int rc = doltliteValueText(argv[0], &zKey);
    if( rc!=SQLITE_OK ){
      sqlite3_result_error_code(context, rc);
      return;
    }
  }
  if( !zKey ){
    sqlite3_result_error(context, "key required", -1);
    return;
  }

  if( argc==1 ){

    if( strcmp(zKey, "user.name")==0 ){
      sqlite3_result_text(context, doltliteGetAuthorName(db), -1, SQLITE_TRANSIENT);
    }else if( strcmp(zKey, "user.email")==0 ){
      sqlite3_result_text(context, doltliteGetAuthorEmail(db), -1, SQLITE_TRANSIENT);
    }else{
      sqlite3_result_error(context, "unknown config key (valid: user.name, user.email)", -1);
    }
  }else{

    int eValType = sqlite3_value_type(argv[1]);
    const char *zVal = (const char*)sqlite3_value_text(argv[1]);
    int rc;
    if( !zVal && eValType!=SQLITE_NULL ){
      sqlite3_result_error_nomem(context);
      return;
    }
    if( strcmp(zKey, "user.name")==0 ){
      rc = doltliteSetAuthorName(db, zVal);
    }else if( strcmp(zKey, "user.email")==0 ){
      rc = doltliteSetAuthorEmail(db, zVal);
    }else{
      sqlite3_result_error(context, "unknown config key (valid: user.name, user.email)", -1);
      return;
    }
    if( rc==SQLITE_OK ) sqlite3_result_int(context, 0);
    else sqlite3_result_error_code(context, rc);
  }
}

static void doltliteVersionFunc(sqlite3_context *ctx, int argc, sqlite3_value **argv){
  (void)argv;
  if( argc!=0 ){
    sqlite3_result_error(ctx,
        "dolt_version() takes exactly zero arguments", -1);
    return;
  }
  sqlite3_result_text(ctx, DOLTLITE_VERSION, -1, SQLITE_STATIC);
}

static int mutateDefaultBranch(sqlite3 *db, ChunkStore *cs, void *pArg){
  const char *zName = (const char*)pArg;
  ProllyHash unused;
  int rc;
  (void)db;
  rc = chunkStoreFindBranch(cs, zName, &unused);
  if( rc!=SQLITE_OK ) return rc;
  rc = chunkStoreSetDefaultBranch(cs, zName);
  if( rc==SQLITE_OK ) cs->refs.bDefaultExplicit = 1;
  return rc;
}

static void doltliteDefaultBranchFunc(
  sqlite3_context *ctx, int argc, sqlite3_value **argv
){
  sqlite3 *db = sqlite3_context_db_handle(ctx);
  ChunkStore *cs = doltliteGetChunkStore(db);
  if( !cs ){
    sqlite3_result_error(ctx, "no chunk store", -1);
    return;
  }
  if( argc==0 ){
    Btree *pBt = db->nDb>0 ? db->aDb[0].pBt : 0;
    const char *zDef;
    if( pBt && sqlite3BtreeTxnState(pBt)==SQLITE_TXN_NONE ){
      int rc = sqlite3BtreeBeginTrans(pBt, 0, 0);
      if( rc!=SQLITE_OK ){
        doltliteCmdSourceResultErrorOrCode(ctx, cs, rc);
        return;
      }
      zDef = chunkStoreGetDefaultBranch(cs);
      sqlite3_result_text(ctx, zDef ? zDef : "main", -1, SQLITE_TRANSIENT);
      rc = sqlite3BtreeCommit(pBt);
      if( rc!=SQLITE_OK ){
        doltliteCmdSourceResultErrorOrCode(ctx, cs, rc);
      }
      return;
    }
    zDef = chunkStoreGetDefaultBranch(cs);
    sqlite3_result_text(ctx, zDef ? zDef : "main", -1, SQLITE_TRANSIENT);
    return;
  }
  if( argc==1 ){
    const char *zNew;
    int hadExplicitTxn = !db->autoCommit;
    int bHookApproved = 0;
    int bPrecheckFailed = 0;
    int rc;
    if( doltliteCmdRejectInWriteStatement(ctx, "set default branch") ) return;
    if( doltliteCmdRejectDetached(ctx) ) return;
    if( doltliteCmdRejectReadOnly(ctx) ) return;
    if( sqlite3_value_type(argv[0])!=SQLITE_TEXT ){
      doltliteVcResultError(ctx, db,
        "dolt_default_branch(name): name must be text");
      return;
    }
    rc = doltliteValueText(argv[0], &zNew);
    if( rc!=SQLITE_OK ){
      sqlite3_result_error_code(ctx, rc);
      return;
    }
    if( !zNew || !zNew[0] ){
      doltliteVcResultError(ctx, db, "branch name required");
      return;
    }
    rc = doltlitePrecheckRefMutation(
        ctx, hadExplicitTxn, &bHookApproved, &bPrecheckFailed,
        mutateDefaultBranch, (void*)zNew);
    if( bPrecheckFailed ){
      (void)doltliteVcSealSavepointError(db);
      return;
    }
    if( rc==SQLITE_OK ) rc = doltliteMutateRefs(db, mutateDefaultBranch, (void*)zNew);
    if( rc==SQLITE_CONSTRAINT && doltliteSessionHasUnresolvedConflicts(db) ){
      doltliteVcResultError(ctx, db,
        "cannot update refs: unresolved merge conflicts");
      return;
    }
    if( rc==SQLITE_NOTFOUND ){
      char *zErr = sqlite3_mprintf("branch '%s' not found", zNew);
      doltliteVcResultError(ctx, db, zErr ? zErr : "branch not found");
      sqlite3_free(zErr);
      return;
    }
    if( rc!=SQLITE_OK ){
      (void)doltliteVcSealSavepointError(db);
      sqlite3_result_error_code(ctx, rc);
      return;
    }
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
      return;
    }
    sqlite3_result_int(ctx, 0);
    return;
  }
  sqlite3_result_error(ctx,
    "dolt_default_branch() takes 0 or 1 arguments", -1);
}

static void doltliteInternalMaterializeDefaultColumnFunc(
  sqlite3_context *ctx,
  int argc,
  sqlite3_value **argv
){
  sqlite3 *db = sqlite3_context_db_handle(ctx);
  const char *zDb;
  const char *zTable;
  const char *zColumn;
  char *zSql;
  int rc;

  if( argc!=3 ){
    sqlite3_result_error(ctx,
        "doltlite_internal_materialize_default_column() takes 3 arguments", -1);
    return;
  }
  if( db->mDbFlags & DBFLAG_MergeSchemaAdd ){
    sqlite3_result_int(ctx, 0);
    return;
  }
  rc = doltliteValueText(argv[0], &zDb);
  if( rc==SQLITE_OK ) rc = doltliteValueText(argv[1], &zTable);
  if( rc==SQLITE_OK ) rc = doltliteValueText(argv[2], &zColumn);
  if( rc!=SQLITE_OK ){
    sqlite3_result_error_code(ctx, rc);
    return;
  }
  if( !zDb || !zTable || !zColumn ){
    sqlite3_result_null(ctx);
    return;
  }
  {
    /* An ordinary SQLite file reads a missing trailing field as the
    ** column's DEFAULT, so its rows stay as they are, as in stock. */
    int iDb = sqlite3FindDbName(db, zDb);
    if( iDb>=0 && sqlite3BtreeUsesOrig(db->aDb[iDb].pBt) ){
      sqlite3_result_int(ctx, 0);
      return;
    }
  }

  rc = doltliteMaterializeDefaultColumn(db, zDb, zTable, zColumn);
  if( rc!=SQLITE_NOTFOUND ){
    if( rc==SQLITE_OK ) sqlite3_result_int(ctx, 0);
    else sqlite3_result_error_code(ctx, rc);
    return;
  }

  zSql = sqlite3_mprintf("UPDATE \"%w\".\"%w\" SET \"%w\"=\"%w\"",
                         zDb, zTable, zColumn, zColumn);
  if( !zSql ){
    sqlite3_result_error_nomem(ctx);
    return;
  }

  /* Stock ALTER exposes no row DML to triggers, counters, authorizers,
  ** or update/preupdate hooks. */
  {
    u32 mask = DBFLAG_InternalDml | DBFLAG_MaterializeDefault;
    u32 savedFlags = db->mDbFlags & mask;
    i64 nChange = db->nChange;
    i64 nTotalChange = db->nTotalChange;
    DoltliteAuthShield shield;
    db->mDbFlags |= mask;
    doltliteAuthShieldEnter(db, &shield);
    rc = sqlite3_exec(db, zSql, 0, 0, 0);
    doltliteAuthShieldLeave(&shield);
    /* Restoring the word would undo flags set by prepare. */
    db->mDbFlags = (db->mDbFlags & ~mask) | savedFlags;
    db->nChange = nChange;
    db->nTotalChange = nTotalChange;
  }
  sqlite3_free(zSql);
  if( rc!=SQLITE_OK ){
    /* The code alone reaches ALTER as a bare "constraint failed"; name what
    ** the backfill hit. result_error first, or the code overwrites it. */
    sqlite3_result_error(ctx, sqlite3_errmsg(db), -1);
    sqlite3_result_error_code(ctx, sqlite3_extended_errcode(db));
    return;
  }
  sqlite3_result_int(ctx, 0);
}

int doltliteMaybeSeedRepo(sqlite3 *db){
  ChunkStore *cs = doltliteGetChunkStore(db);
  const char *zBranch;
  ProllyHash emptyCatalog;
  ProllyHash seedHash;
  ProllyHash tip;
  int seeded = 0;
  int rc;

  if( !cs ) return SQLITE_OK;
  if( sqlite3_db_readonly(db, "main")==1 ) return SQLITE_OK;
  if( refsTableBranchCount(&cs->refs)>0 ){
    zBranch = chunkStoreGetDefaultBranch(cs);
    if( !zBranch
     || chunkStoreFindBranch(cs, zBranch, &tip)!=SQLITE_OK
     || !prollyHashIsEmpty(&tip) ){
      return SQLITE_OK;
    }
    rc = doltliteSeedStoreIfNeeded(db, cs, zBranch, &seedHash, &seeded);
    if( rc==SQLITE_OK && seeded
     && strcmp(doltliteGetSessionBranch(db), zBranch)==0 ){
      doltliteSetSessionHead(db, &seedHash);
    }
    return rc;
  }

  memset(&emptyCatalog, 0, sizeof(emptyCatalog));

  rc = doltliteCreateSeedCommit(db,cs,&seedHash);
  if( rc!=SQLITE_OK ) return rc;

  /* Tables created before the seed live only in the session; the working
  ** set must carry them, not the seed's empty catalog. */
  {
    ProllyHash liveCatalog;
    rc = doltliteFlushCatalogToHash(db, &liveCatalog);
    if( rc!=SQLITE_OK ) return rc;
    return doltliteAdvanceBranch(db, &seedHash, &emptyCatalog, &liveCatalog);
  }
}

int doltliteConfigRegister(sqlite3 *db){
  int rc;
  rc = doltliteCreateCommandFunc(db, "dolt_config", -1,
                                 doltliteConfigFunc);
  if( rc==SQLITE_OK ) rc = sqlite3_create_function(db, "dolt_version", 0,
                                                   SQLITE_UTF8, 0,
                                                   doltliteVersionFunc, 0, 0);
  if( rc==SQLITE_OK ) rc = doltliteCreateCommandFunc(db, "dolt_default_branch", -1,
                                 doltliteDefaultBranchFunc);
  if( rc==SQLITE_OK ) rc = sqlite3_create_function(db,
      "doltlite_internal_materialize_default_column",
      3, DOLTLITE_COMMAND_FUNC_FLAGS, 0,
      doltliteInternalMaterializeDefaultColumnFunc, 0, 0);
  if( rc==SQLITE_OK ){
    /* ALTER's codegen resolves this FuncDef directly; user SQL must not.
    ** SQLITE_FUNC_INTERNAL is stock's mechanism for exactly that split:
    ** name resolution reports no such function and PRAGMA function_list
    ** hides it, same as stock's own internal helpers. */
    FuncDef *pDef = sqlite3FindFunction(db,
        "doltlite_internal_materialize_default_column", 3, SQLITE_UTF8, 0);
    if( pDef ) pDef->funcFlags |= SQLITE_FUNC_INTERNAL;
  }
  return rc;
}

#endif
