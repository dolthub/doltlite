
#ifdef DOLTLITE_PROLLY

#include "doltlite_merge_constraints_int.h"
#include "doltlite_register.h"
#include "doltlite_cmd.h"
#include "doltlite_commit.h"

/* A parent edit can orphan rows in a child whose own root did not change.
** Append those direct children. Tables added here are not parents, so a
** grandchild is not pulled in just because its parent was added. */
static int appendFkChildren(
  sqlite3 *db,
  char ***paz,
  int *pn,
  char *const *azDropped,
  int nDropped
){
  int nParents;
  sqlite3_stmt *pTbls = 0;
  int rc;
  int stepRc;

  nParents = *pn;
  if( nParents<=0 && nDropped<=0 ) return SQLITE_OK;

  rc = sqlite3_prepare_v2(db, "SELECT name" MERGE_USER_TABLES_FROM,
                          -1, &pTbls, 0);
  if( rc!=SQLITE_OK ) return rc;

  while( (stepRc = sqlite3_step(pTbls))==SQLITE_ROW ){
    const char *zRaw;
    char *zChild = 0;
    char *zFkSql = 0;
    sqlite3_stmt *pFk = 0;
    int fkStep = SQLITE_DONE;
    int hit = 0;

    zRaw = (const char*)sqlite3_column_text(pTbls, 0);
    if( !zRaw || doltliteNameInListNoCase(*paz, *pn, zRaw) ) continue;
    zChild = sqlite3_mprintf("%s", zRaw);
    if( !zChild ){ rc = SQLITE_NOMEM; break; }
    zFkSql = sqlite3_mprintf("PRAGMA main.foreign_key_list(%Q)", zChild);
    if( !zFkSql ){
      sqlite3_free(zChild);
      rc = SQLITE_NOMEM;
      break;
    }
    rc = sqlite3_prepare_v2(db, zFkSql, -1, &pFk, 0);
    sqlite3_free(zFkSql);
    if( rc!=SQLITE_OK ){
      sqlite3_free(zChild);
      break;
    }
    while( (fkStep = sqlite3_step(pFk))==SQLITE_ROW ){
      const char *zParent = (const char*)sqlite3_column_text(pFk, 2);
      if( doltliteNameInListNoCase(*paz, nParents, zParent)
       || doltliteNameInListNoCase(azDropped, nDropped, zParent) ){
        hit = 1;
        break;
      }
    }
    if( rc==SQLITE_OK && fkStep!=SQLITE_DONE && fkStep!=SQLITE_ROW ){
      rc = fkStep;
    }
    rc = finishConstraintStmt(pFk, rc);
    if( rc!=SQLITE_OK ){
      sqlite3_free(zChild);
      break;
    }
    if( hit ){
      rc = doltliteAppendUniqueName(paz, pn, 0, zChild);
    }
    sqlite3_free(zChild);
    if( rc!=SQLITE_OK ) break;
  }
  if( rc==SQLITE_OK && stepRc!=SQLITE_DONE && stepRc!=SQLITE_ROW ){
    rc = stepRc;
  }
  return finishConstraintStmt(pTbls, rc);
}

static int hasRecordedViolations(
  sqlite3 *db,
  const char **azTables,
  int nTables,
  const char **azExclude,
  int nExclude,
  int *pFound
){
  sqlite3_stmt *pStmt = 0;
  int rc;

  *pFound = 0;
  rc = sqlite3_prepare_v2(db,
      "SELECT \"table\" FROM main.dolt_constraint_violations "
      "WHERE num_violations>0", -1, &pStmt, 0);
  if( rc!=SQLITE_OK ) return rc;
  while( (rc = sqlite3_step(pStmt))==SQLITE_ROW ){
    const char *zTable = (const char*)sqlite3_column_text(pStmt, 0);
    if( doltliteNameInListNoCase((char *const *)azExclude, nExclude, zTable) ){
      continue;
    }
    if( nTables==0
     || doltliteNameInListNoCase((char *const *)azTables, nTables, zTable) ){
      *pFound = 1;
      break;
    }
  }
  if( rc==SQLITE_ROW || rc==SQLITE_DONE ) rc = SQLITE_OK;
  return finishConstraintStmt(pStmt, rc);
}

static int verifyConstraintsParseArgs(
  sqlite3 *db,
  sqlite3_context *context,
  int argc,
  sqlite3_value **argv,
  int *pbAll,
  int *pbOutputOnly,
  DoltliteCmdArgs *pArgs,
  const char ***pazArgTables,
  int *pnArgTables
){
  DoltliteCmdOption aOption[] = {
    { "all", 'a', DOLTLITE_CMD_OPTION_FLAG, pbAll, 0 },
    { "output-only", 0, DOLTLITE_CMD_OPTION_FLAG, pbOutputOnly, 0 }
  };
  int nArgAlloc = 0;
  int i;
  int rc;

  for(i=0; i<argc; i++){
    const char *zArg = 0;
    rc = doltliteValueText(argv[i], &zArg);
    if( rc!=SQLITE_OK ){
      sqlite3_result_error_code(context, rc);
      return rc;
    }
    if( !zArg || !zArg[0] ){
      sqlite3_result_error(context, "invalid empty argument", -1);
      return SQLITE_ERROR;
    }
  }
  rc = doltliteCmdParseArgs(context, argc, argv, aOption, ArraySize(aOption),
                            0, pArgs);
  if( rc!=SQLITE_OK ) return rc;
  for(i=0; i<pArgs->nPositional; i++){
    const char *zArg = pArgs->azPositional[i];
    int exists = 0;
    rc = doltliteMergeMainTableExists(db, zArg, &exists);
    if( rc!=SQLITE_OK ){
      sqlite3_result_error_nomem(context);
      return rc;
    }
    if( !exists ){
      char *zErr = sqlite3_mprintf("table not found: %s", zArg);
      if( zErr ){
        sqlite3_result_error(context, zErr, -1);
        sqlite3_free(zErr);
      }else{
        sqlite3_result_error_nomem(context);
      }
      return SQLITE_ERROR;
    }
    if( DOLTLITE_GROW_ARRAY(pazArgTables, &nArgAlloc,
                            (*pnArgTables)+1, 4)!=SQLITE_OK ){
      sqlite3_result_error_nomem(context);
      return SQLITE_NOMEM;
    }
    (*pazArgTables)[(*pnArgTables)++] = zArg;
  }
  return SQLITE_OK;
}

static int verifyConstraintsResolveScanTables(
  sqlite3 *db,
  sqlite3_context *context,
  int bAll,
  const char **azArgTables,
  int nArgTables,
  char ***pazChanged,
  int *pnChanged,
  char ***pazDropped,
  int *pnDropped,
  const char ***pazScan,
  int *pnScan
){
  ProllyHash headCat;
  ProllyHash headHash;
  DoltliteCommit headCommit;
  int rc;
  int i;

  memset(&headCat, 0, sizeof(headCat));
  memset(&headHash, 0, sizeof(headHash));
  memset(&headCommit, 0, sizeof(headCommit));

  doltliteGetSessionHead(db, &headHash);
  if( !prollyHashIsEmpty(&headHash) ){
    rc = doltliteLoadCommit(db, &headHash, &headCommit);
    if( rc!=SQLITE_OK ){
      sqlite3_result_error_code(context, rc);
      return rc;
    }
    memcpy(&headCat, &headCommit.catalogHash, sizeof(headCat));
    doltliteCommitClear(&headCommit);
  }

  if( bAll ){
    *pazScan = azArgTables;
    *pnScan = nArgTables;
    return SQLITE_OK;
  }

  rc = doltliteCollectChangedUserTables(db, &headCat, pazChanged, pnChanged,
                                        pazDropped, pnDropped);
  if( rc!=SQLITE_OK ){
    sqlite3_result_error_code(context, rc);
    return rc;
  }
  rc = appendFkChildren(db, pazChanged, pnChanged, *pazDropped, *pnDropped);
  if( rc!=SQLITE_OK ){
    sqlite3_result_error_code(context, rc);
    return rc;
  }
  if( nArgTables>0 ){
    char **azInter = 0;
    int nInter = 0, nInterAlloc = 0;
    for(i=0; i<nArgTables; i++){
      if( !doltliteNameInListNoCase(*pazChanged, *pnChanged, azArgTables[i]) ){
        continue;
      }
      if( doltliteAppendUniqueName(&azInter, &nInter, &nInterAlloc,
                                   azArgTables[i])!=SQLITE_OK ){
        doltliteFreeStringArray(azInter, nInter);
        sqlite3_result_error_nomem(context);
        return SQLITE_NOMEM;
      }
    }
    doltliteFreeStringArray(*pazChanged, *pnChanged);
    *pazChanged = azInter;
    *pnChanged = nInter;
  }
  if( *pnChanged==0 ) return SQLITE_DONE;
  *pazScan = (const char**)*pazChanged;
  *pnScan = *pnChanged;
  return SQLITE_OK;
}

static void doltVerifyConstraintsFunc(
  sqlite3_context *context,
  int argc,
  sqlite3_value **argv
){
  sqlite3 *db = sqlite3_context_db_handle(context);
  int bAll = 0;
  int bOutputOnly = 0;
  DoltliteCmdArgs args;
  const char **azArgTables = 0;
  int nArgTables = 0;
  char **azChanged = 0;
  int nChanged = 0;
  char **azDropped = 0;
  int nDropped = 0;
  const char **azScan = 0;
  int nScan = 0;
  int rc;
  int nViolations = 0;
  char *zDetectErr = 0;
  ProllyHash emptyCat;

  if( doltliteIsStockSqliteDb(db) ){
    sqlite3_result_error(context, doltliteVcUnavailableMessage(db), -1);
    return;
  }
  memset(&emptyCat, 0, sizeof(emptyCat));
  memset(&args, 0, sizeof(args));

  if( doltliteCmdRejectInWriteStatement(context, "verify constraints") ) return;
  if( doltliteCmdRejectDetached(context) ) return;
  if( doltliteCmdRejectReadOnly(context) ) return;

  rc = verifyConstraintsParseArgs(db, context, argc, argv,
                                  &bAll, &bOutputOnly, &args,
                                  &azArgTables, &nArgTables);
  if( rc!=SQLITE_OK ) goto cleanup;

  /* Empty ancestor so every violating row on a scanned table is reported.
  ** Default mode scans tables that differ from HEAD, plus direct foreign-key
  ** children of those tables. */
  rc = verifyConstraintsResolveScanTables(
      db, context, bAll, azArgTables, nArgTables,
      &azChanged, &nChanged, &azDropped, &nDropped, &azScan, &nScan);
  if( rc==SQLITE_DONE ) goto detection_done;
  if( rc!=SQLITE_OK ) goto cleanup;

  /* Drop only the tables about to be re-checked (default verify scans those
  ** that differ from HEAD; an empty scan set is --all with no names) and
  ** re-detect inside one batch, so the store is written once, on success.
  ** A detector error discards the batch and the recorded findings stay as
  ** they were; other sessions never see the cleared set alone. */
  if( !bOutputOnly ){
    rc = doltliteConstraintViolationBatchBegin(db);
    if( rc==SQLITE_OK ){
      rc = doltliteConstraintViolationBatchDropTables(
          db, (const char *const *)azScan, nScan);
    }
    if( rc!=SQLITE_OK ){
      doltliteConstraintViolationBatchEnd(db, 0);
      sqlite3_result_error_code(context, rc);
      goto cleanup;
    }
  }

  rc = doltliteDetectConstraintViolationsFiltered(
      db, &emptyCat, azScan, nScan, !bOutputOnly, 1, &nViolations, &zDetectErr);
  if( !bOutputOnly ){
    int erc = doltliteConstraintViolationBatchEnd(db, rc==SQLITE_OK);
    if( rc==SQLITE_OK ) rc = erc;
  }
  if( rc!=SQLITE_OK ){
    if( zDetectErr ){
      sqlite3_result_error(context, zDetectErr, -1);
    }else{
      sqlite3_result_error_code(context, rc);
    }
    goto cleanup;
  }

detection_done:
  /* Result is the catalog, not this scan: a scoped verify still returns 1 if
  ** another table's finding remains. Under --output-only the recorded table
  ** was not cleared before scanning, so exclude tables that were just scanned
  ** clean (or skip the check entirely when every table was scanned). */
  if( nViolations==0 && !(bOutputOnly && bAll && nArgTables==0) ){
    int found = 0;
    rc = hasRecordedViolations(db, azArgTables, nArgTables,
                               bOutputOnly ? azScan : 0,
                               bOutputOnly ? nScan : 0,
                               &found);
    if( rc!=SQLITE_OK ){
      sqlite3_result_error_code(context, rc);
      goto cleanup;
    }
    nViolations = found;
  }

  if( !bOutputOnly ){
    rc = doltliteRefreshConstraintViolationTables(db);
    if( rc!=SQLITE_OK ){
      sqlite3_result_error_code(context, rc);
      goto cleanup;
    }
  }

  sqlite3_result_int(context, nViolations>0 ? 1 : 0);

cleanup:
  sqlite3_free(zDetectErr);
  doltliteFreeStringArray(azChanged, nChanged);
  doltliteFreeStringArray(azDropped, nDropped);
  sqlite3_free((void*)azArgTables);
  doltliteCmdArgsClear(&args);
}

void doltliteVerifyConstraintsRegisterBuiltins(void){
  static FuncDef def;
  doltliteRegisterBuiltinCommandFunc(&def, "dolt_verify_constraints", -1,
                                     doltVerifyConstraintsFunc);
}

#endif
