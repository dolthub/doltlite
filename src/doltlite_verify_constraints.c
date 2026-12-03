
#ifdef DOLTLITE_PROLLY

#include "sqliteInt.h"
#include "prolly_hash.h"
#include "doltlite_commit.h"
#include "doltlite_internal.h"
#include "doltlite_constraint_violations.h"

#include <string.h>

static int tableExists(sqlite3 *db, const char *zName){
  sqlite3_stmt *pStmt = 0;
  char *zSql;
  int found = 0;
  int rc;

  zSql = sqlite3_mprintf(
      "SELECT 1 FROM main.sqlite_master "
      "WHERE type='table' AND name=%Q COLLATE NOCASE",
      zName);
  if( !zSql ) return -1;
  rc = sqlite3_prepare_v2(db, zSql, -1, &pStmt, 0);
  sqlite3_free(zSql);
  if( rc!=SQLITE_OK ) return -1;
  if( sqlite3_step(pStmt)==SQLITE_ROW ) found = 1;
  sqlite3_finalize(pStmt);
  return found;
}

static int listHasName(char *const *az, int n, const char *zName){
  int i;
  if( !zName ) return 0;
  for(i=0; i<n; i++){
    if( az[i] && sqlite3_stricmp(az[i], zName)==0 ) return 1;
  }
  return 0;
}

static int isUserTableName(const char *zName){
  if( !zName ) return 0;
  if( sqlite3_strnicmp(zName, "sqlite_", 7)==0 ) return 0;
  if( sqlite3_strnicmp(zName, "dolt_", 5)==0 ) return 0;
  return 1;
}

static int collectChangedTables(
  sqlite3 *db,
  const ProllyHash *pAncCat,
  char ***pazOut,
  int *pnOut,
  char ***pazDropped,
  int *pnDropped
){
  struct TableEntry *aAnc = 0, *aCur = 0;
  int nAnc = 0, nCur = 0;
  SchemaEntry *aAncSchema = 0, *aCurSchema = 0;
  int nAncSchema = 0, nCurSchema = 0;
  ProllyHash curHash;
  ChunkStore *cs = doltliteGetChunkStore(db);
  ProllyCache *pCache = doltliteGetCache(db);
  char **az = 0;
  int n = 0, nAlloc = 0;
  char **azDrop = 0;
  int nDrop = 0, nDropAlloc = 0;
  sqlite3_stmt *pTbls = 0;
  int rc, stepRc, i;

  *pazOut = 0;
  *pnOut = 0;
  *pazDropped = 0;
  *pnDropped = 0;
  memset(&curHash, 0, sizeof(curHash));

  if( pAncCat && !prollyHashIsEmpty(pAncCat) ){
    rc = doltliteLoadCatalog(db, pAncCat, &aAnc, &nAnc, 0);
    if( rc!=SQLITE_OK ) return rc;
  }
  rc = doltliteFlushCatalogToHash(db, &curHash);
  if( rc!=SQLITE_OK ){
    doltliteFreeCatalog(aAnc, nAnc);
    return rc;
  }
  rc = doltliteLoadCatalog(db, &curHash, &aCur, &nCur, 0);
  if( rc!=SQLITE_OK ){
    doltliteFreeCatalog(aAnc, nAnc);
    return rc;
  }
  if( pAncCat && !prollyHashIsEmpty(pAncCat) ){
    if( !cs || !pCache ){
      rc = SQLITE_ERROR;
    }else{
      rc = loadSchemaFromCatalog(db, cs, pCache, pAncCat,
                                 &aAncSchema, &nAncSchema);
      if( rc==SQLITE_OK ){
        rc = loadSchemaFromCatalog(db, cs, pCache, &curHash,
                                   &aCurSchema, &nCurSchema);
      }
    }
    if( rc!=SQLITE_OK ){
      freeSchemaEntries(aAncSchema, nAncSchema);
      freeSchemaEntries(aCurSchema, nCurSchema);
      doltliteFreeCatalog(aAnc, nAnc);
      doltliteFreeCatalog(aCur, nCur);
      return rc;
    }
  }

  rc = sqlite3_prepare_v2(db,
      "SELECT name FROM main.sqlite_master WHERE type='table' "
      "AND substr(lower(name),1,7)!='sqlite_' "
      "AND substr(lower(name),1,5)!='dolt_'",
      -1, &pTbls, 0);
  if( rc!=SQLITE_OK ){
    freeSchemaEntries(aAncSchema, nAncSchema);
    freeSchemaEntries(aCurSchema, nCurSchema);
    doltliteFreeCatalog(aAnc, nAnc);
    doltliteFreeCatalog(aCur, nCur);
    return rc;
  }

  while( (stepRc = sqlite3_step(pTbls))==SQLITE_ROW ){
    const char *zName = (const char*)sqlite3_column_text(pTbls, 0);
    struct TableEntry *pA, *pC;
    if( !zName ) continue;
    pA = doltliteFindTableByName(aAnc, nAnc, zName);
    pC = doltliteFindTableByName(aCur, nCur, zName);
    if( pA && pC
     && prollyHashCompare(&pA->root, &pC->root)==0
     && prollyHashCompare(&pA->schemaHash, &pC->schemaHash)==0
     && !doltliteIndexSchemaRowsDifferForTable(
            aAncSchema, nAncSchema, aCurSchema, nCurSchema, zName) ){
      continue;
    }
    if( !pA && !pC ) continue;
    if( n >= nAlloc ){
      int nNew = nAlloc ? nAlloc*2 : 8;
      char **azNew = sqlite3_realloc(az, nNew * (int)sizeof(char*));
      if( !azNew ){ rc = SQLITE_NOMEM; break; }
      az = azNew;
      nAlloc = nNew;
    }
    az[n] = sqlite3_mprintf("%s", zName);
    if( !az[n] ){ rc = SQLITE_NOMEM; break; }
    n++;
  }
  if( rc==SQLITE_OK && stepRc!=SQLITE_DONE && stepRc!=SQLITE_ROW ){
    rc = stepRc;
  }
  if( rc==SQLITE_DONE ) rc = SQLITE_OK;
  sqlite3_finalize(pTbls);
  for(i=0; rc==SQLITE_OK && i<nAnc; i++){
    const char *zName = aAnc[i].zName;
    if( !isUserTableName(zName) ) continue;
    if( doltliteFindTableByName(aCur, nCur, zName) ) continue;
    if( listHasName(azDrop, nDrop, zName) ) continue;
    if( nDrop >= nDropAlloc ){
      int nNew = nDropAlloc ? nDropAlloc*2 : 8;
      char **azNew = sqlite3_realloc(azDrop, nNew * (int)sizeof(char*));
      if( !azNew ){ rc = SQLITE_NOMEM; break; }
      azDrop = azNew;
      nDropAlloc = nNew;
    }
    azDrop[nDrop] = sqlite3_mprintf("%s", zName);
    if( !azDrop[nDrop] ){ rc = SQLITE_NOMEM; break; }
    nDrop++;
  }
  freeSchemaEntries(aAncSchema, nAncSchema);
  freeSchemaEntries(aCurSchema, nCurSchema);
  doltliteFreeCatalog(aAnc, nAnc);
  doltliteFreeCatalog(aCur, nCur);
  if( rc!=SQLITE_OK ){
    doltliteFreeNameList(az, n);
    doltliteFreeNameList(azDrop, nDrop);
    return rc;
  }
  *pazOut = az;
  *pnOut = n;
  *pazDropped = azDrop;
  *pnDropped = nDrop;
  return SQLITE_OK;
}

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
  int nAlloc;
  sqlite3_stmt *pTbls = 0;
  int rc;
  int stepRc;

  nParents = *pn;
  nAlloc = *pn;
  if( nParents<=0 && nDropped<=0 ) return SQLITE_OK;

  rc = sqlite3_prepare_v2(db,
      "SELECT name FROM main.sqlite_master WHERE type='table' "
      "AND substr(lower(name),1,7)!='sqlite_' "
      "AND substr(lower(name),1,5)!='dolt_'",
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
    if( !zRaw || listHasName(*paz, *pn, zRaw) ) continue;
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
      if( listHasName(*paz, nParents, zParent)
       || listHasName(azDropped, nDropped, zParent) ){
        hit = 1;
        break;
      }
    }
    if( rc==SQLITE_OK && fkStep!=SQLITE_DONE && fkStep!=SQLITE_ROW ){
      rc = fkStep;
    }
    sqlite3_finalize(pFk);
    if( rc!=SQLITE_OK ){
      sqlite3_free(zChild);
      break;
    }
    if( !hit ){
      sqlite3_free(zChild);
      continue;
    }
    if( *pn >= nAlloc ){
      int nNew = nAlloc ? nAlloc*2 : 8;
      char **azNew = sqlite3_realloc(*paz, nNew * (int)sizeof(char*));
      if( !azNew ){
        sqlite3_free(zChild);
        rc = SQLITE_NOMEM;
        break;
      }
      *paz = azNew;
      nAlloc = nNew;
    }
    (*paz)[*pn] = zChild;
    (*pn)++;
  }
  if( rc==SQLITE_OK && stepRc!=SQLITE_DONE && stepRc!=SQLITE_ROW ){
    rc = stepRc;
  }
  sqlite3_finalize(pTbls);
  return rc;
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
    int i;
    int bExcluded = 0;
    for(i=0; zTable && i<nExclude; i++){
      if( azExclude[i] && sqlite3_stricmp(zTable, azExclude[i])==0 ){
        bExcluded = 1;
        break;
      }
    }
    if( bExcluded ) continue;
    if( nTables==0 ){
      *pFound = 1;
      break;
    }
    for(i=0; zTable && i<nTables; i++){
      if( sqlite3_stricmp(zTable, azTables[i])==0 ){
        *pFound = 1;
        break;
      }
    }
    if( *pFound ) break;
  }
  if( rc==SQLITE_ROW ) rc = SQLITE_OK;
  if( rc==SQLITE_DONE ) rc = SQLITE_OK;
  {
    int finalizeRc = sqlite3_finalize(pStmt);
    if( rc==SQLITE_OK ) rc = finalizeRc;
  }
  return rc;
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
  DoltliteCmdOption aOption[] = {
    { "all", 'a', DOLTLITE_CMD_OPTION_FLAG, &bAll, 0 },
    { "output-only", 0, DOLTLITE_CMD_OPTION_FLAG, &bOutputOnly, 0 }
  };
  const char **azArgTables = 0;
  int nArgTables = 0;
  int nArgAlloc = 0;
  char **azChanged = 0;
  int nChanged = 0;
  char **azDropped = 0;
  int nDropped = 0;
  const char **azScan = 0;
  int nScan = 0;
  int i;
  int rc;
  int nViolations = 0;
  char *zDetectErr = 0;
  ProllyHash headCat;
  ProllyHash emptyCat;
  DoltliteCommit headCommit;
  ProllyHash headHash;
  const ProllyHash *pDetectAnc = 0;

  if( doltliteIsStockSqliteDb(db) ){
    sqlite3_result_error(context, doltliteVcUnavailableMessage(db), -1);
    return;
  }
  memset(&headCat, 0, sizeof(headCat));
  memset(&emptyCat, 0, sizeof(emptyCat));
  memset(&headCommit, 0, sizeof(headCommit));
  memset(&headHash, 0, sizeof(headHash));
  memset(&args, 0, sizeof(args));

  if( doltliteCmdRejectInWriteStatement(context, "verify constraints") ) return;
  if( doltliteCmdRejectDetached(context) ) return;
  if( doltliteCmdRejectReadOnly(context) ) return;
  for(i=0; i<argc; i++){
    const char *zArg = 0;
    rc = doltliteValueText(argv[i], &zArg);
    if( rc!=SQLITE_OK ){
      sqlite3_result_error_code(context, rc);
      goto cleanup;
    }
    if( !zArg || !zArg[0] ){
      sqlite3_result_error(context, "invalid empty argument", -1);
      goto cleanup;
    }
  }
  rc = doltliteCmdParseArgs(context, argc, argv, aOption, ArraySize(aOption),
                            0, &args);
  if( rc!=SQLITE_OK ) goto cleanup;
  for(i=0; i<args.nPositional; i++){
    const char *zArg = args.azPositional[i];
    int exists;
    exists = tableExists(db, zArg);
    if( exists<0 ){
      sqlite3_result_error_nomem(context);
      goto cleanup;
    }
    if( !exists ){
      char *zErr = sqlite3_mprintf("table not found: %s", zArg);
      if( zErr ){
        sqlite3_result_error(context, zErr, -1);
        sqlite3_free(zErr);
      }else{
        sqlite3_result_error_nomem(context);
      }
      goto cleanup;
    }
    if( nArgTables >= nArgAlloc ){
      int nNew = nArgAlloc ? nArgAlloc*2 : 4;
      const char **azNew = sqlite3_realloc(
          (void*)azArgTables, nNew * (int)sizeof(const char*));
      if( !azNew ){
        sqlite3_result_error_nomem(context);
        goto cleanup;
      }
      azArgTables = azNew;
      nArgAlloc = nNew;
    }
    azArgTables[nArgTables++] = zArg;
  }

  doltliteGetSessionHead(db, &headHash);
  if( !prollyHashIsEmpty(&headHash) ){
    rc = doltliteLoadCommit(db, &headHash, &headCommit);
    if( rc!=SQLITE_OK ){
      sqlite3_result_error_code(context, rc);
      goto cleanup;
    }
    memcpy(&headCat, &headCommit.catalogHash, sizeof(headCat));
    doltliteCommitClear(&headCommit);
  }

  /* Empty ancestor so every violating row on a scanned table is reported.
  ** Default mode scans tables that differ from HEAD, plus direct foreign-key
  ** children of those tables. */
  pDetectAnc = &emptyCat;

  if( bAll ){
    azScan = azArgTables;
    nScan = nArgTables;
  }else{
    rc = collectChangedTables(db, &headCat, &azChanged, &nChanged,
                              &azDropped, &nDropped);
    if( rc!=SQLITE_OK ){
      sqlite3_result_error_code(context, rc);
      goto cleanup;
    }
    rc = appendFkChildren(db, &azChanged, &nChanged, azDropped, nDropped);
    if( rc!=SQLITE_OK ){
      sqlite3_result_error_code(context, rc);
      goto cleanup;
    }
    if( nArgTables>0 ){
      char **azInter = 0;
      int nInter = 0, nInterAlloc = 0;
      int j;
      for(i=0; i<nArgTables; i++){
        int hit = 0;
        for(j=0; j<nChanged; j++){
          if( sqlite3_stricmp(azArgTables[i], azChanged[j])==0 ){
            hit = 1;
            break;
          }
        }
        if( !hit ) continue;
        if( nInter >= nInterAlloc ){
          int nNew = nInterAlloc ? nInterAlloc*2 : 4;
          char **azNew = sqlite3_realloc(azInter, nNew * (int)sizeof(char*));
          if( !azNew ){
            doltliteFreeNameList(azInter, nInter);
            sqlite3_result_error_nomem(context);
            goto cleanup;
          }
          azInter = azNew;
          nInterAlloc = nNew;
        }
        azInter[nInter] = sqlite3_mprintf("%s", azArgTables[i]);
        if( !azInter[nInter] ){
          doltliteFreeNameList(azInter, nInter);
          sqlite3_result_error_nomem(context);
          goto cleanup;
        }
        nInter++;
      }
      doltliteFreeNameList(azChanged, nChanged);
      azChanged = azInter;
      nChanged = nInter;
    }
    if( nChanged==0 ){
      goto detection_done;
    }
    azScan = (const char**)azChanged;
    nScan = nChanged;
  }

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
      db, pDetectAnc, azScan, nScan, !bOutputOnly, 1, &nViolations, &zDetectErr);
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
  doltliteFreeNameList(azChanged, nChanged);
  doltliteFreeNameList(azDropped, nDropped);
  sqlite3_free((void*)azArgTables);
  doltliteCmdArgsClear(&args);
}

int doltliteVerifyConstraintsRegister(sqlite3 *db){
  return doltliteCreateCommandFunc(db, "dolt_verify_constraints", -1,
                                 doltVerifyConstraintsFunc);
}

#endif
