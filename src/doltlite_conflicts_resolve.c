
#ifdef DOLTLITE_PROLLY

#include "doltlite_conflicts_int.h"
#include "doltlite_cmd.h"
#include "doltlite_constraint_violations.h"
#include "vdbeInt.h"
#include <string.h>

static int conflictsResolveSealSuccessfulTopSavepoint(sqlite3 *db){
  if( doltliteVcTxnMode(db)==DOLTLITE_VC_TXN_AUTOCOMMIT_LIKE ){
    return doltliteVcSealActiveSavepoints(db);
  }
  return SQLITE_OK;
}

/* Resolving a view or trigger conflict installs one side's definition.
** *pzSide is that side's CREATE statement, or 0 if the side dropped it.
** *peType is 0 when the name is not a view or trigger on every side. */
static int conflictsSchemaObjectConflict(
  sqlite3 *db,
  const char *zName,
  int useOurs,
  int *peType,
  char **pzSide
){
  ConflictSchemaSides sides;
  int rc;

  *peType = 0;
  *pzSide = 0;
  rc = doltliteConflictsLoadSchemaSides(db, &sides);
  if( rc==SQLITE_OK && sides.hasSides ){
    SchemaEntry *pSide;
    *peType = doltliteConflictsSchemaObjectType(&sides, zName);
    if( *peType==CF_SCHEMA_OBJECT_TRIGGER ){
      pSide = useOurs ? findSchemaEntryByType(sides.aOurs, sides.nOurs, "trigger", zName)
                      : findSchemaEntryByType(sides.aTheirs, sides.nTheirs, "trigger", zName);
    }else{
      pSide = useOurs ? findSchemaEntry(sides.aOurs, sides.nOurs, zName)
                      : findSchemaEntry(sides.aTheirs, sides.nTheirs, zName);
    }
    if( *peType && pSide && pSide->zSql ){
      *pzSide = sqlite3_mprintf("%s", pSide->zSql);
      if( !*pzSide ) rc = SQLITE_NOMEM;
    }
  }
  doltliteConflictsFreeSchemaSides(&sides);
  return rc;
}

/* Every table that currently has a conflict, including a view or trigger.
** "." means this list and nothing else. */
static int conflictsNamesInConflict(
  sqlite3 *db,
  int *pnOut,
  char ***pazOut
){
  ConflictTableInfo *aAll = 0;
  int nAll = 0;
  char **azOut = 0;
  int nOut = 0;
  int i, rc;

  *pnOut = 0;
  *pazOut = 0;
  rc = doltliteConflictsLoadAll(db, doltliteGetChunkStore(db), &aAll, &nAll);
  if( rc!=SQLITE_OK ) return rc;
  if( nAll==0 ){
    doltliteConflictsFreeTables(aAll, nAll);
    return SQLITE_OK;
  }
  azOut = sqlite3_malloc64(sizeof(char*)*(sqlite3_uint64)nAll);
  if( !azOut ){
    doltliteConflictsFreeTables(aAll, nAll);
    return SQLITE_NOMEM;
  }
  for(i=0; rc==SQLITE_OK && i<nAll; i++){
    if( !aAll[i].zName ) continue;
    azOut[nOut] = sqlite3_mprintf("%s", aAll[i].zName);
    if( !azOut[nOut++] ) rc = SQLITE_NOMEM;
  }
  doltliteConflictsFreeTables(aAll, nAll);
  if( rc!=SQLITE_OK ){
    doltliteFreeStringArray(azOut, nOut);
    return rc;
  }
  *pnOut = nOut;
  *pazOut = azOut;
  return SQLITE_OK;
}

static int conflictsLoadWorkVtabs(
  sqlite3 *db,
  SchemaEntry **paOut,
  int *pnOut
){
  sqlite3_stmt *pStmt = 0;
  SchemaEntry *a = 0;
  int n = 0;
  int nAlloc = 0;
  int rc;

  *paOut = 0;
  *pnOut = 0;
  rc = sqlite3_prepare_v2(db,
      "SELECT type, name, tbl_name, sql FROM main.sqlite_master "
      "WHERE type='table' AND rootpage=0 AND sql IS NOT NULL",
      -1, &pStmt, 0);
  if( rc!=SQLITE_OK ) return rc;
  while( (rc = sqlite3_step(pStmt))==SQLITE_ROW ){
    const char *zType = (const char*)sqlite3_column_text(pStmt, 0);
    const char *zName = (const char*)sqlite3_column_text(pStmt, 1);
    const char *zTbl = (const char*)sqlite3_column_text(pStmt, 2);
    const char *zSql = (const char*)sqlite3_column_text(pStmt, 3);
    SchemaEntry probe;
    memset(&probe, 0, sizeof(probe));
    probe.zType = (char*)zType;
    probe.zName = (char*)zName;
    probe.zTblName = (char*)zTbl;
    probe.zSql = (char*)zSql;
    probe.iRootpage = 0;
    if( !doltliteSchemaEntryIsVtab(&probe) ) continue;
    rc = DOLTLITE_GROW_ARRAY(&a, &nAlloc, n + 1, 8);
    if( rc!=SQLITE_OK ) break;
    memset(&a[n], 0, sizeof(a[n]));
    a[n].zType = sqlite3_mprintf("%s", zType);
    a[n].zName = sqlite3_mprintf("%s", zName);
    a[n].zTblName = sqlite3_mprintf("%s", zTbl ? zTbl : zName);
    a[n].zSql = sqlite3_mprintf("%s", zSql);
    a[n].iRootpage = 0;
    n++;
    if( !a[n-1].zType || !a[n-1].zName || !a[n-1].zTblName || !a[n-1].zSql ){
      rc = SQLITE_NOMEM;
      break;
    }
  }
  sqlite3_finalize(pStmt);
  if( rc==SQLITE_DONE ) rc = SQLITE_OK;
  else if( rc==SQLITE_ROW ) rc = SQLITE_ERROR;
  if( rc!=SQLITE_OK ){
    freeSchemaEntries(a, n);
    return rc;
  }
  *paOut = a;
  *pnOut = n;
  return SQLITE_OK;
}

/* Dolt reports view and trigger conflicts under dolt_schemas, so that name
** stands for every one of them in the merge. A lone "." is every conflict.
** Naming a virtual table (or any of its shadow tables) expands atomically to
** every conflicted shadow table owned by that virtual table so sibling shadow
** tables cannot be resolved half-ours / half-theirs. */
static int conflictsExpandSchemasName(
  sqlite3 *db,
  int nIn, const char **azIn,
  int *pnOut, char ***pazOut
){
  ChunkStore *cs = doltliteGetChunkStore(db);
  ConflictTableInfo *aAll = 0;
  int nAll = 0;
  SchemaEntry *aWorkVtabs = 0;
  int nWorkVtabs = 0;
  SchemaEntry *aTheirSchema = 0;
  int nTheirSchema = 0;
  char **azOut = 0;
  int nOut = 0;
  int bExpandedSchemas = 0;
  int i, j, rc = SQLITE_OK;

  *pnOut = 0;
  *pazOut = 0;
  if( nIn==1 && azIn[0] && strcmp(azIn[0], ".")==0 ){
    return conflictsNamesInConflict(db, pnOut, pazOut);
  }
  rc = doltliteConflictsLoadAll(db, cs, &aAll, &nAll);
  if( rc!=SQLITE_OK ) return rc;
  if( nAll>0 ){
    ProllyHash theirCat;
    rc = conflictsLoadWorkVtabs(db, &aWorkVtabs, &nWorkVtabs);
    if( rc==SQLITE_OK ){
      doltliteGetSessionConflictsTheirCatalog(db, &theirCat);
      if( !prollyHashIsEmpty(&theirCat) ){
        rc = loadSchemaFromCatalog(db, cs, doltliteGetCache(db), &theirCat,
                                   &aTheirSchema, &nTheirSchema);
      }
    }
  }
  for(i=0; rc==SQLITE_OK && i<nIn; i++){
    int nViews = 0;
    const SchemaEntry *pVtab = 0;
    if( sqlite3_stricmp(azIn[i], "dolt_schemas")==0 ){
      if( bExpandedSchemas ) continue;
      for(j=0; rc==SQLITE_OK && j<nAll; j++){
        int eType = 0;
        char *zTheirs = 0;
        if( aAll[j].nConflicts!=0 || !aAll[j].zName ) continue;
        rc = conflictsSchemaObjectConflict(db, aAll[j].zName, 0, &eType,
                                           &zTheirs);
        sqlite3_free(zTheirs);
        if( rc==SQLITE_OK && eType ){
          rc = doltliteAppendUniqueName(&azOut, &nOut, 0, aAll[j].zName);
          nViews++;
        }
      }
      if( rc!=SQLITE_OK ) break;
      if( nViews>0 ){
        bExpandedSchemas = 1;
        continue;
      }
    }
    if( nAll>0 ){
      pVtab = doltliteFindVtabSchemaByName(aWorkVtabs, nWorkVtabs, azIn[i]);
      if( !pVtab ){
        pVtab = doltliteFindVtabSchemaByName(aTheirSchema, nTheirSchema, azIn[i]);
      }
      if( !pVtab ){
        pVtab = doltliteFindShadowOwner(db, aWorkVtabs, nWorkVtabs, azIn[i]);
        if( !pVtab ){
          pVtab = doltliteFindShadowOwner(db, aTheirSchema, nTheirSchema, azIn[i]);
        }
      }
    }
    if( pVtab ){
      int nMatched = 0;
      for(j=0; rc==SQLITE_OK && j<nAll; j++){
        if( !aAll[j].zName ) continue;
        if( sqlite3_stricmp(aAll[j].zName, pVtab->zName)==0
         || doltliteVtabShadowNameMatch(db, pVtab, aAll[j].zName) ){
          rc = doltliteAppendUniqueName(&azOut, &nOut, 0, aAll[j].zName);
          nMatched++;
        }
      }
      if( rc!=SQLITE_OK ) break;
      if( nMatched>0 ) continue;
    }
    rc = doltliteAppendUniqueName(&azOut, &nOut, 0, azIn[i]);
  }
  freeSchemaEntries(aWorkVtabs, nWorkVtabs);
  freeSchemaEntries(aTheirSchema, nTheirSchema);
  doltliteConflictsFreeTables(aAll, nAll);
  if( rc!=SQLITE_OK ){
    doltliteFreeStringArray(azOut, nOut);
    return rc;
  }
  *pnOut = nOut;
  *pazOut = azOut;
  return SQLITE_OK;
}

static int conflictsVec1IsRebuildable(
  sqlite3 *db,
  const char *zOwner,
  int *pbRebuildable
){
  char *zBase = 0;
  char *zModel = 0;
  char *zSql = 0;
  int hasModel = 0;
  int hasNonBlob = 0;
  int rc = SQLITE_OK;

  *pbRebuildable = 0;
  zBase = sqlite3_mprintf("%s_base", zOwner);
  zModel = sqlite3_mprintf("%s_model", zOwner);
  if( !zBase || !zModel ){
    rc = SQLITE_NOMEM;
    goto vec1_done;
  }
  if( !sqlite3FindTable(db, zBase, "main")
   || !sqlite3FindTable(db, zModel, "main") ){
    goto vec1_done;
  }
  zSql = sqlite3_mprintf(
      "SELECT 1 FROM main.\"%w_model\" "
      "WHERE id=1 AND typeof(val)='blob' AND length(val)>0 LIMIT 1",
      zOwner);
  if( !zSql ){ rc = SQLITE_NOMEM; goto vec1_done; }
  rc = doltliteSqlHasRow(db, zSql, &hasModel);
  sqlite3_free(zSql);
  zSql = 0;
  if( rc!=SQLITE_OK || !hasModel ) goto vec1_done;

  zSql = sqlite3_mprintf(
      "SELECT 1 FROM main.\"%w_base\" "
      "WHERE typeof(vector)!='blob' LIMIT 1",
      zOwner);
  if( !zSql ){ rc = SQLITE_NOMEM; goto vec1_done; }
  rc = doltliteSqlHasRow(db, zSql, &hasNonBlob);
  sqlite3_free(zSql);
  zSql = 0;
  if( rc==SQLITE_OK && !hasNonBlob ){
    *pbRebuildable = 1;
  }

vec1_done:
  sqlite3_free(zSql);
  sqlite3_free(zBase);
  sqlite3_free(zModel);
  return rc;
}

static int conflictsVtabIsRebuildable(
  sqlite3 *db,
  const char *zOwner,
  int *pbRebuildable
){
  Table *pTab = sqlite3FindTable(db, zOwner, "main");
  const char *zModule;
  *pbRebuildable = 0;
  if( !pTab || !IsVirtual(pTab) || pTab->u.vtab.nArg<=0 ){
    return SQLITE_OK;
  }
  zModule = pTab->u.vtab.azArg[0];
  if( sqlite3_stricmp(zModule, "fts5")==0
   || sqlite3_stricmp(zModule, "fts4")==0
   || sqlite3_stricmp(zModule, "fts3")==0 ){
    *pbRebuildable = !doltliteFtsIsContentless(pTab);
    return SQLITE_OK;
  }
  if( sqlite3_stricmp(zModule, "vec1")==0 ){
    return conflictsVec1IsRebuildable(db, zOwner, pbRebuildable);
  }
  return SQLITE_OK;
}

/* Collect rebuildable virtual tables that had at least one shadow conflict
** resolved in this call and now have zero remaining shadow conflicts. */
static int conflictsCollectRebuildVtabs(
  sqlite3 *db,
  ChunkStore *cs,
  char **azTables,
  const u8 *aResolved,
  int nTables,
  char ***pazRebuild,
  int *pnRebuild
){
  SchemaEntry *aWorkVtabs = 0;
  int nWorkVtabs = 0;
  ConflictTableInfo *aRem = 0;
  int nRem = 0;
  char **azRebuild = 0;
  int nRebuild = 0;
  int anyResolved = 0;
  int i, j, k, rc = SQLITE_OK;

  *pazRebuild = 0;
  *pnRebuild = 0;
  for(i=0; i<nTables; i++){
    if( aResolved && aResolved[i] ){ anyResolved = 1; break; }
  }
  if( !anyResolved ) return SQLITE_OK;

  rc = conflictsLoadWorkVtabs(db, &aWorkVtabs, &nWorkVtabs);
  if( rc!=SQLITE_OK || nWorkVtabs==0 ){
    freeSchemaEntries(aWorkVtabs, nWorkVtabs);
    return rc;
  }
  rc = doltliteConflictsLoadAll(db, cs, &aRem, &nRem);
  if( rc!=SQLITE_OK ){
    freeSchemaEntries(aWorkVtabs, nWorkVtabs);
    return rc;
  }

  for(i=0; rc==SQLITE_OK && i<nTables; i++){
    if( !aResolved[i] || !azTables[i] ) continue;
    for(k=0; rc==SQLITE_OK && k<nWorkVtabs; k++){
      int bHasRem = 0;
      int bRebuildable = 0;
      if( !doltliteVtabShadowNameMatch(db, &aWorkVtabs[k], azTables[i]) ){
        continue;
      }
      for(j=0; j<nRem; j++){
        if( aRem[j].zName
         && (sqlite3_stricmp(aRem[j].zName, aWorkVtabs[k].zName)==0
          || doltliteVtabShadowNameMatch(db, &aWorkVtabs[k], aRem[j].zName)) ){
          bHasRem = 1;
          break;
        }
      }
      if( bHasRem ) break;
      rc = conflictsVtabIsRebuildable(db, aWorkVtabs[k].zName, &bRebuildable);
      if( rc==SQLITE_OK && bRebuildable ){
        rc = doltliteAppendUniqueName(&azRebuild, &nRebuild, 0,
                                      aWorkVtabs[k].zName);
      }
      break;
    }
  }

  doltliteConflictsFreeTables(aRem, nRem);
  freeSchemaEntries(aWorkVtabs, nWorkVtabs);
  if( rc!=SQLITE_OK ){
    doltliteFreeStringArray(azRebuild, nRebuild);
    return rc;
  }
  *pazRebuild = azRebuild;
  *pnRebuild = nRebuild;
  return SQLITE_OK;
}

static int conflictsFindRenamedTheirTableSql(
  sqlite3 *db,
  const char *zTable,
  char **pzSql
){
  ConflictSchemaSides sides;
  int i, nCand = 0, rc;
  SchemaEntry *pOurT, *pMatch = 0;

  *pzSql = 0;
  rc = doltliteConflictsLoadSchemaSides(db, &sides);
  if( rc!=SQLITE_OK || !sides.hasSides ) goto done;
  pOurT = doltliteConflictsSchemaTableEntry(sides.aOurs, sides.nOurs, zTable);
  if( !pOurT || !pOurT->zSql
   || doltliteConflictsSchemaTableEntry(sides.aBase, sides.nBase, zTable) ){
    goto done;
  }
  for(i=0; i<sides.nBase; i++){
    SchemaEntry *pBaseT = &sides.aBase[i];
    SchemaEntry *pTheirT;
    char *azProbe[2];
    if( !pBaseT->zType || strcmp(pBaseT->zType, "table")!=0
     || !pBaseT->zName || !pBaseT->zSql ){
      continue;
    }
    if( doltliteConflictsSchemaTableEntry(sides.aOurs, sides.nOurs, pBaseT->zName) ){
      continue;
    }
    pTheirT = doltliteConflictsSchemaTableEntry(
        sides.aTheirs, sides.nTheirs, pBaseT->zName);
    if( !pTheirT || !pTheirT->zSql ) continue;
    azProbe[0] = pBaseT->zName;
    azProbe[1] = pOurT->zName;
    if( !mergeTextsEqualModuloRenames(pBaseT->zSql, pOurT->zSql, azProbe, 2) ){
      continue;
    }
    pMatch = pTheirT;
    nCand++;
  }
  if( nCand==1 && pMatch && pMatch->zSql ){
    *pzSql = sqlite3_mprintf("%s", pMatch->zSql);
    if( !*pzSql ) rc = SQLITE_NOMEM;
  }
done:
  doltliteConflictsFreeSchemaSides(&sides);
  return rc;
}

static int conflictsTheirColumnsDiffer(
  sqlite3 *db,
  ChunkStore *cs,
  const char *zTable,
  int *pbDiffer
){
  ProllyHash theirCat;
  SchemaEntry entry;
  ParsedColumn *aCols = 0;
  char *zFallbackSql = 0;
  const char *zSql = 0;
  int nCols = 0, found = 0, i, rc;
  Table *pTab;

  *pbDiffer = 0;
  doltliteGetSessionConflictsTheirCatalog(db, &theirCat);
  if( prollyHashIsEmpty(&theirCat) ) return SQLITE_OK;
  pTab = sqlite3FindTable(db, zTable, "main");
  if( !pTab ) return SQLITE_OK;
  memset(&entry, 0, sizeof(entry));
  rc = loadSchemaEntryFromCatalog(db, cs, doltliteGetCache(db), &theirCat,
                                  pTab->zName, &entry, &found);
  if( rc==SQLITE_OK && !found ){
    rc = conflictsFindRenamedTheirTableSql(db, pTab->zName, &zFallbackSql);
  }
  zSql = (found && entry.zSql) ? entry.zSql : zFallbackSql;
  if( rc==SQLITE_OK && zSql ){
    rc = parseColumns(zSql, &aCols, &nCols);
    if( rc==SQLITE_OK ){
      if( nCols!=pTab->nCol ){
        *pbDiffer = 1;
      }else{
        for(i=0; i<nCols; i++){
          if( sqlite3StrICmp(aCols[i].zName, pTab->aCol[i].zCnName)!=0 ){
            *pbDiffer = 1;
            break;
          }
        }
      }
    }
    freeColumns(aCols, nCols);
  }
  sqlite3_free(zFallbackSql);
  clearSchemaEntry(&entry);
  return rc;
}

typedef struct ConflictsFkCount ConflictsFkCount;
struct ConflictsFkCount {
  char *zKey;
  i64 n;
};

static void conflictsFreeFkCounts(ConflictsFkCount *a, int n){
  int i;
  for(i=0; i<n; i++) sqlite3_free(a[i].zKey);
  sqlite3_free(a);
}

static int conflictsAddFkCount(
  ConflictsFkCount **pa,
  int *pn,
  char *zKey,
  i64 delta
){
  ConflictsFkCount *aNew;
  int j;
  if( !zKey ) return SQLITE_NOMEM;
  for(j=0; j<*pn; j++){
    if( strcmp((*pa)[j].zKey, zKey)==0 ){
      (*pa)[j].n += delta;
      sqlite3_free(zKey);
      return SQLITE_OK;
    }
  }
  aNew = sqlite3_realloc64(*pa, sizeof(**pa)*(u64)(*pn + 1));
  if( !aNew ){
    sqlite3_free(zKey);
    return SQLITE_NOMEM;
  }
  *pa = aNew;
  (*pa)[*pn].zKey = zKey;
  (*pa)[*pn].n = delta;
  (*pn)++;
  return SQLITE_OK;
}

static Index *conflictsFindFkParentIndex(
  Table *pParent,
  const int *aiParCol,
  int nCol
){
  Index *pIdx;
  int j, k;
  for(pIdx = pParent->pIndex; pIdx; pIdx = pIdx->pNext){
    if( !IsUniqueIndex(pIdx) || pIdx->nKeyCol!=nCol ) continue;
    for(j=0; j<nCol; j++){
      for(k=0; k<nCol; k++){
        if( pIdx->aiColumn[k]==aiParCol[j] ) break;
      }
      if( k>=nCol ) break;
    }
    if( j>=nCol ) return pIdx;
  }
  return 0;
}

/* PRAGMA foreign_key_check reports NULL for rowid on WITHOUT ROWID tables, so
** enumerate offending primary-key tuples directly to distinguish rows. */
static int conflictsCollectWithoutRowidFkViolations(
  sqlite3 *db,
  Table *pChild,
  i64 fkid,
  ConflictsFkCount **pa,
  int *pn,
  int *pnFound
){
  FKey *pFk;
  Index *pPk;
  Table *pParent = 0;
  Index *pParIdx = 0;
  int *aiParCol = 0;
  sqlite3_str *pStr = 0;
  char *zSql = 0;
  sqlite3_stmt *pStmt = 0;
  i64 idx;
  int j, rc = SQLITE_OK;

  *pnFound = 0;
  for(idx=0, pFk=pChild->u.tab.pFKey; pFk && idx<fkid; idx++, pFk=pFk->pNextFrom){}
  if( !pFk || pFk->nCol<=0 ) return SQLITE_OK;
  pPk = sqlite3PrimaryKeyIndex(pChild);
  if( !pPk || pPk->nKeyCol<=0 ) return SQLITE_OK;

  pStr = sqlite3_str_new(0);
  if( !pStr ) return SQLITE_NOMEM;
  sqlite3_str_appendall(pStr, "SELECT ");
  for(j=0; j<pPk->nKeyCol; j++){
    int iCol = pPk->aiColumn[j];
    if( iCol<0 || iCol>=pChild->nCol ) goto wr_done;
    sqlite3_str_appendf(pStr, "%squote(c.\"%w\")",
                        j ? ", " : "", pChild->aCol[iCol].zCnName);
  }
  sqlite3_str_appendf(pStr, " FROM main.\"%w\" AS c WHERE ", pChild->zName);
  for(j=0; j<pFk->nCol; j++){
    int iFrom = pFk->aCol[j].iFrom;
    if( iFrom<0 || iFrom>=pChild->nCol ) goto wr_done;
    sqlite3_str_appendf(pStr, "%sc.\"%w\" IS NOT NULL",
                        j ? " AND " : "", pChild->aCol[iFrom].zCnName);
  }
  pParent = doltliteFkParentTable(db, pFk->zTo, "main");
  if( pParent && IsOrdinaryTable(pParent) ){
    int iParDb = sqlite3SchemaToIndex(db, pParent->pSchema);
    const char *zParDb = (iParDb>=0 && iParDb<db->nDb && db->aDb[iParDb].zDbSName)
                         ? db->aDb[iParDb].zDbSName : "main";
    Index *pParPk = sqlite3PrimaryKeyIndex(pParent);
    aiParCol = sqlite3_malloc64(sizeof(int)*(u64)pFk->nCol);
    if( !aiParCol ){ rc = SQLITE_NOMEM; goto wr_done; }
    for(j=0; j<pFk->nCol; j++){
      int iPar = -1;
      if( pFk->aCol[j].zCol ){
        int m;
        for(m=0; m<pParent->nCol; m++){
          if( sqlite3_stricmp(pParent->aCol[m].zCnName, pFk->aCol[j].zCol)==0 ){
            iPar = m;
            break;
          }
        }
      }else if( pParent->iPKey>=0 && pFk->nCol==1 ){
        iPar = pParent->iPKey;
      }else if( pParPk && j<pParPk->nKeyCol ){
        iPar = pParPk->aiColumn[j];
      }
      if( iPar<0 || iPar>=pParent->nCol ) goto wr_done;
      aiParCol[j] = iPar;
    }
    pParIdx = conflictsFindFkParentIndex(pParent, aiParCol, pFk->nCol);
    sqlite3_str_appendf(pStr,
        " AND NOT EXISTS (SELECT 1 FROM \"%w\".\"%w\" AS p WHERE ",
        zParDb, pParent->zName);
    for(j=0; j<pFk->nCol; j++){
      int iFrom = pFk->aCol[j].iFrom;
      const char *zColl = 0;
      if( pParIdx ){
        int k;
        for(k=0; k<pParIdx->nKeyCol; k++){
          if( pParIdx->aiColumn[k]==aiParCol[j] ){
            zColl = pParIdx->azColl[k];
            break;
          }
        }
      }
      if( zColl && sqlite3_stricmp(zColl, "BINARY")!=0 ){
        sqlite3_str_appendf(pStr, "%sp.\"%w\" COLLATE \"%w\" = c.\"%w\"",
                            j ? " AND " : "",
                            pParent->aCol[aiParCol[j]].zCnName,
                            zColl,
                            pChild->aCol[iFrom].zCnName);
      }else{
        sqlite3_str_appendf(pStr, "%sp.\"%w\" = c.\"%w\"",
                            j ? " AND " : "",
                            pParent->aCol[aiParCol[j]].zCnName,
                            pChild->aCol[iFrom].zCnName);
      }
    }
    sqlite3_str_appendall(pStr, ")");
  }
  rc = sqlite3_str_errcode(pStr);
  zSql = sqlite3_str_finish(pStr);
  pStr = 0;
  if( rc!=SQLITE_OK || !zSql ){
    if( rc==SQLITE_OK ) rc = SQLITE_NOMEM;
    goto wr_done;
  }
  rc = sqlite3_prepare_v2(db, zSql, -1, &pStmt, 0);
  if( rc!=SQLITE_OK ) goto wr_done;
  while( (rc = sqlite3_step(pStmt))==SQLITE_ROW ){
    sqlite3_str *pKey = sqlite3_str_new(0);
    char *zKey;
    if( !pKey ){ rc = SQLITE_NOMEM; break; }
    sqlite3_str_appendf(pKey, "%s\x1fk", pChild->zName);
    for(j=0; j<pPk->nKeyCol; j++){
      const char *zVal = (const char*)sqlite3_column_text(pStmt, j);
      int nVal = sqlite3_column_bytes(pStmt, j);
      sqlite3_str_appendf(pKey, "%d:%.*s,", nVal, nVal, zVal ? zVal : "");
    }
    sqlite3_str_appendf(pKey, "\x1f%s\x1f%lld",
                        pFk->zTo ? pFk->zTo : "", fkid);
    rc = sqlite3_str_errcode(pKey);
    zKey = sqlite3_str_finish(pKey);
    if( rc!=SQLITE_OK ){
      sqlite3_free(zKey);
      break;
    }
    rc = conflictsAddFkCount(pa, pn, zKey, 1);
    if( rc!=SQLITE_OK ) break;
    (*pnFound)++;
  }
  if( rc==SQLITE_DONE ) rc = SQLITE_OK;
  else if( rc==SQLITE_ROW ) rc = SQLITE_ERROR;
wr_done:
  sqlite3_finalize(pStmt);
  sqlite3_free(zSql);
  if( pStr ) sqlite3_free(sqlite3_str_finish(pStr));
  sqlite3_free(aiParCol);
  return rc;
}

typedef struct ConflictsNullFk ConflictsNullFk;
struct ConflictsNullFk {
  i64 fkid;
  char *zParent;
  i64 n;
};

static int conflictsCountFkViolations(
  sqlite3 *db,
  const char *zTable,
  ConflictsFkCount **paOut,
  int *pnOut
){
  ConflictsFkCount *a = 0;
  char **azTables = 0;
  Table *pTab;
  FKey *pFk;
  int n = 0, nTables = 0, i, rc = SQLITE_OK;

  *paOut = 0;
  *pnOut = 0;
  pTab = sqlite3FindTable(db, zTable, "main");
  if( !pTab || !IsOrdinaryTable(pTab)
   || (!pTab->u.tab.pFKey && !sqlite3FkReferences(pTab)) ){
    return SQLITE_OK;
  }
  if( pTab->u.tab.pFKey ){
    rc = doltliteAppendUniqueName(&azTables, &nTables, 0, pTab->zName);
  }
  for(pFk = sqlite3FkReferences(pTab); rc==SQLITE_OK && pFk; pFk = pFk->pNextTo){
    if( pFk->pFrom && IsOrdinaryTable(pFk->pFrom) ){
      rc = doltliteAppendUniqueName(&azTables, &nTables, 0, pFk->pFrom->zName);
    }
  }
  for(i=0; rc==SQLITE_OK && i<nTables; i++){
    sqlite3_stmt *pStmt = 0;
    ConflictsNullFk *aNullFk = 0;
    int nNullFk = 0, nNullFkAlloc = 0, m;
    char *zPragma = sqlite3_mprintf(
        "PRAGMA main.foreign_key_check(\"%w\")", azTables[i]);
    if( !zPragma ){ rc = SQLITE_NOMEM; break; }
    rc = sqlite3_prepare_v2(db, zPragma, -1, &pStmt, 0);
    sqlite3_free(zPragma);
    if( rc!=SQLITE_OK ) break;
    while( (rc = sqlite3_step(pStmt))==SQLITE_ROW ){
      const char *zT = (const char*)sqlite3_column_text(pStmt, 0);
      const char *zP = (const char*)sqlite3_column_text(pStmt, 2);
      i64 fkid = sqlite3_column_int64(pStmt, 3);
      if( sqlite3_column_type(pStmt, 1)!=SQLITE_NULL ){
        i64 rowid = sqlite3_column_int64(pStmt, 1);
        char *zKey = sqlite3_mprintf("%s\x1fr%lld\x1f%s\x1f%lld",
                                     zT ? zT : "", rowid, zP ? zP : "", fkid);
        rc = conflictsAddFkCount(&a, &n, zKey, 1);
        if( rc!=SQLITE_OK ) break;
      }else{
        int found = 0;
        for(m=0; m<nNullFk; m++){
          if( aNullFk[m].fkid==fkid ){
            aNullFk[m].n++;
            found = 1;
            break;
          }
        }
        if( !found ){
          char *zPCopy;
          rc = DOLTLITE_GROW_ARRAY(&aNullFk, &nNullFkAlloc, nNullFk + 1, 4);
          if( rc!=SQLITE_OK ) break;
          zPCopy = sqlite3_mprintf("%s", zP ? zP : "");
          if( !zPCopy ){
            rc = SQLITE_NOMEM;
            break;
          }
          aNullFk[nNullFk].fkid = fkid;
          aNullFk[nNullFk].zParent = zPCopy;
          aNullFk[nNullFk].n = 1;
          nNullFk++;
        }
      }
    }
    sqlite3_finalize(pStmt);
    if( rc==SQLITE_DONE ) rc = SQLITE_OK;
    else if( rc==SQLITE_ROW ) rc = SQLITE_ERROR;
    if( rc==SQLITE_OK && nNullFk>0 ){
      Table *pChild = sqlite3FindTable(db, azTables[i], "main");
      for(m=0; rc==SQLITE_OK && m<nNullFk; m++){
        int nFound = 0;
        if( pChild && IsOrdinaryTable(pChild) ){
          rc = conflictsCollectWithoutRowidFkViolations(
              db, pChild, aNullFk[m].fkid, &a, &n, &nFound);
        }
        if( rc==SQLITE_OK && nFound==0 ){
          char *zKey = sqlite3_mprintf("%s\x1fn\x1f%s\x1f%lld",
                                       azTables[i], aNullFk[m].zParent,
                                       aNullFk[m].fkid);
          rc = conflictsAddFkCount(&a, &n, zKey, aNullFk[m].n);
        }
      }
    }
    for(m=0; m<nNullFk; m++) sqlite3_free(aNullFk[m].zParent);
    sqlite3_free(aNullFk);
  }
  doltliteFreeStringArray(azTables, nTables);
  if( rc!=SQLITE_OK ){
    conflictsFreeFkCounts(a, n);
    return rc;
  }
  *paOut = a;
  *pnOut = n;
  return SQLITE_OK;
}

static int conflictsFkViolationsAdded(
  ConflictsFkCount *aBefore, int nBefore,
  ConflictsFkCount *aAfter, int nAfter
){
  int i, j;
  for(i=0; i<nAfter; i++){
    i64 nPrior = 0;
    for(j=0; j<nBefore; j++){
      if( strcmp(aAfter[i].zKey, aBefore[j].zKey)==0 ){
        nPrior = aBefore[j].n;
        break;
      }
    }
    if( aAfter[i].n>nPrior ) return 1;
  }
  return 0;
}

static int conflictsSaveViewTriggers(
  sqlite3 *db,
  const char *zView,
  char **azTables,
  const u8 *aObject,
  int nTables,
  char ***pazTrigs,
  int *pnTrigs
){
  sqlite3_stmt *pStmt = 0;
  char **az = 0;
  int n = 0;
  int nAlloc = 0;
  int rc;

  *pazTrigs = 0;
  *pnTrigs = 0;
  rc = sqlite3_prepare_v2(db,
      "SELECT name, sql FROM main.sqlite_master "
      "WHERE type='trigger' AND tbl_name=?1 COLLATE NOCASE AND sql IS NOT NULL",
      -1, &pStmt, 0);
  if( rc!=SQLITE_OK ) return rc;
  rc = sqlite3_bind_text(pStmt, 1, zView, -1, SQLITE_STATIC);
  if( rc==SQLITE_OK ){
    int stepRc;
    while( (stepRc = sqlite3_step(pStmt))==SQLITE_ROW ){
      const char *zName = (const char*)sqlite3_column_text(pStmt, 0);
      const char *zSql = (const char*)sqlite3_column_text(pStmt, 1);
      int k, skip = 0;
      if( !zName || !zSql ) continue;
      for(k=0; k<nTables; k++){
        if( aObject[k]==CF_SCHEMA_OBJECT_TRIGGER && azTables[k]
         && sqlite3_stricmp(azTables[k], zName)==0 ){
          skip = 1;
          break;
        }
      }
      if( skip ) continue;
      {
        char *zCopy;
        rc = DOLTLITE_GROW_ARRAY(&az, &nAlloc, n + 1, 8);
        if( rc!=SQLITE_OK ) break;
        zCopy = sqlite3_mprintf("%s", zSql);
        if( !zCopy ){ rc = SQLITE_NOMEM; break; }
        az[n++] = zCopy;
      }
    }
    if( rc==SQLITE_OK && stepRc!=SQLITE_DONE ) rc = stepRc;
  }
  {
    int finRc = sqlite3_finalize(pStmt);
    if( rc==SQLITE_OK ) rc = finRc;
  }
  if( rc!=SQLITE_OK ){
    doltliteFreeStringArray(az, n);
    return rc;
  }
  *pazTrigs = az;
  *pnTrigs = n;
  return SQLITE_OK;
}

static int conflictsTableNeedsRowConstraintCheck(sqlite3 *db, const char *zTable){
  Table *pTab = sqlite3FindTable(db, zTable, "main");
  if( !pTab || !IsOrdinaryTable(pTab) ) return 0;
  return doltliteTableHasRowConstraints(pTab, 0, 0);
}

static int conflictsDetectRowConstraintViolations(
  sqlite3 *db,
  const ProllyHash *pPreCat,
  const char **azApplied,
  int nApplied,
  char **pzErr
){
  int nViolations = 0;
  int rc;

  if( nApplied<=0 ) return SQLITE_OK;
  rc = doltliteDetectRowConstraintViolationsBatch(
      db, pPreCat, azApplied, nApplied, 0, 1, 0, &nViolations, pzErr);
  if( rc==SQLITE_OK && nViolations>0 ){
    rc = doltliteRefreshConstraintViolationTables(db);
  }
  return rc;
}

static int conflictsResolveValidateTables(
  sqlite3_context *ctx,
  sqlite3 *db,
  ChunkStore *cs,
  int useOurs,
  int nTables,
  char **azTables,
  u8 *aObject,
  char **azSideView,
  u8 *aHasConflict
){
  int i, rc;
  for(i=0; i<nTables; i++){
    ConflictTableInfo table;
    int found = 0, tableExists = 0;
    rc = doltliteConflictsLoadTable(db, cs, azTables[i], &table, &found);
    if( rc!=SQLITE_OK ){
      sqlite3_result_error_code(ctx, rc);
      return rc;
    }
    if( found && table.nConflicts==0 ){
      int eType = 0;
      doltliteConflictsFreeTable(&table);
      rc = conflictsSchemaObjectConflict(db, azTables[i], useOurs, &eType,
                                         &azSideView[i]);
      if( rc!=SQLITE_OK ){
        sqlite3_result_error_code(ctx, rc);
        return rc;
      }
      if( eType ){
        aObject[i] = (u8)eType;
        continue;
      }
      sqlite3_result_error(ctx,
        "Unable to automatically resolve schema conflicts since data changes "
        "may not have been fully merged yet. Abort this merge, align the "
        "schemas on one side, then rerun the merge.", -1);
      return SQLITE_ERROR;
    }
    doltliteConflictsFreeTable(&table);
    rc = doltliteMergeMainTableExists(db, azTables[i], &tableExists);
    if( rc!=SQLITE_OK ){
      sqlite3_result_error_code(ctx, rc);
      return rc;
    }
    if( !tableExists ){
      sqlite3_result_error(ctx, "table not found", -1);
      return SQLITE_ERROR;
    }
    if( found && !useOurs ){
      int bDiffer = 0;
      aHasConflict[i] = 1;
      rc = conflictsTheirColumnsDiffer(db, cs, azTables[i], &bDiffer);
      if( rc!=SQLITE_OK ){
        sqlite3_result_error_code(ctx, rc);
        return rc;
      }
      if( bDiffer ){
        sqlite3_result_error(ctx,
          "the conflict schema's columns are not equal to the current "
          "schema's columns, please resolve manually", -1);
        return SQLITE_ERROR;
      }
    }
  }
  return SQLITE_OK;
}

static int conflictsResolveApplySchemaObject(
  sqlite3 *db,
  ChunkStore *cs,
  int i,
  char **azTables,
  const u8 *aObject,
  char **azSideView,
  int nTables,
  int *pNeedsSeal,
  const char **pzError
){
  char **azKeepTrigs = 0;
  int nKeepTrigs = 0;
  int k, found = 0, rc;

  if( aObject[i]==CF_SCHEMA_OBJECT_VIEW && azSideView[i] ){
    rc = conflictsSaveViewTriggers(db, azTables[i], azTables, aObject,
                                   nTables, &azKeepTrigs, &nKeepTrigs);
    if( rc!=SQLITE_OK ){
      *pzError = "failed to apply the chosen schema definition";
      return rc;
    }
  }
  {
    char *zDrop = sqlite3_mprintf("DROP %s IF EXISTS main.\"%w\"",
        aObject[i]==CF_SCHEMA_OBJECT_VIEW ? "VIEW" : "TRIGGER", azTables[i]);
    rc = zDrop ? sqlite3_exec(db, zDrop, 0, 0, 0) : SQLITE_NOMEM;
    sqlite3_free(zDrop);
  }
  if( rc==SQLITE_OK && azSideView[i] ){
    char *zCreate = doltliteQualifyCreateObjectMain(
        azSideView[i],
        aObject[i]==CF_SCHEMA_OBJECT_VIEW ? TK_VIEW : TK_TRIGGER);
    rc = zCreate ? doltliteExecStoredSql(db, zCreate) : SQLITE_NOMEM;
    sqlite3_free(zCreate);
  }
  for(k=0; rc==SQLITE_OK && k<nKeepTrigs; k++){
    char *zCreate = doltliteQualifyCreateObjectMain(azKeepTrigs[k], TK_TRIGGER);
    rc = zCreate ? doltliteExecStoredSql(db, zCreate) : SQLITE_NOMEM;
    sqlite3_free(zCreate);
  }
  doltliteFreeStringArray(azKeepTrigs, nKeepTrigs);
  if( rc!=SQLITE_OK ){
    *pzError = "failed to apply the chosen schema definition";
    return rc;
  }
  rc = doltliteConflictsRemoveTable(db, cs, azTables[i], &found);
  if( rc!=SQLITE_OK ) return rc;
  if( !found ) *pNeedsSeal = 1;
  return SQLITE_OK;
}

static int conflictsResolveApplyTheirsTable(
  sqlite3 *db,
  ChunkStore *cs,
  const char *zTable,
  u8 *pApplied,
  u8 *pResolved,
  int *pFound,
  const char **pzError
){
  ConflictTableInfo table;
  int found = 0, j, rc;

  rc = doltliteConflictsLoadTable(db, cs, zTable, &table, &found);
  if( rc!=SQLITE_OK ) return rc;
  if( found ){
    static const u8 zEmptyVal = 0;
    Table *pTab = sqlite3FindTable(db, zTable, "main");
    int bIntKey = pTab ? (HasRowid(pTab)!=0) : 1;
    DoltliteRawRow *aRow = sqlite3_malloc64(
        sizeof(DoltliteRawRow)*(u64)(table.nConflicts+1));
    rc = aRow ? SQLITE_OK : SQLITE_NOMEM;
    for(j=0; rc==SQLITE_OK && j<table.nConflicts; j++){
      DoltliteConflictRow *cr = &table.aRows[j];
      aRow[j].pKey = cr->pKey;
      aRow[j].nKey = cr->nKey;
      aRow[j].intKey = cr->intKey;
      if( cr->pTheirVal && cr->nTheirVal>0 && pTab ){
        int nCanon = cr->nTheirVal;
        rc = doltliteCanonicalRowValue(db, pTab, bIntKey,
                                       &cr->pTheirVal, &nCanon);
        cr->nTheirVal = nCanon;
        aRow[j].pVal = cr->pTheirVal ? cr->pTheirVal : &zEmptyVal;
        aRow[j].nVal = cr->nTheirVal;
      }else{
        aRow[j].pVal = cr->pTheirVal;
        aRow[j].nVal = cr->nTheirVal;
      }
    }
    if( rc==SQLITE_OK ){
      rc = doltliteApplyRawRowMutations(db, zTable, aRow, table.nConflicts, 0, 0);
    }
    sqlite3_free(aRow);
    doltliteConflictsFreeTable(&table);
    if( rc!=SQLITE_OK ){
      *pzError = "failed to apply theirs value";
      return rc;
    }
    *pApplied = 1;
    *pResolved = 1;
    rc = doltliteConflictsRemoveTable(db, cs, zTable, &found);
    if( rc!=SQLITE_OK ) return rc;
  }else{
    doltliteConflictsFreeTable(&table);
  }
  *pFound = found;
  return SQLITE_OK;
}

static int conflictsResolveCheckTheirsConstraints(
  sqlite3 *db,
  int nTables,
  char **azTables,
  const u8 *aApplied,
  ConflictsFkCount **aaFkBefore,
  const int *anFkBefore,
  int bNeedRowCvCheck,
  const ProllyHash *pPreResolveCat,
  char **pzOwnedError,
  const char **pzError
){
  int i, rc = SQLITE_OK;

  for(i=0; i<nTables; i++){
    ConflictsFkCount *aFkAfter = 0;
    int nFkAfter = 0, bFkAdded;
    if( !aApplied[i] ) continue;
    rc = conflictsCountFkViolations(db, azTables[i], &aFkAfter, &nFkAfter);
    bFkAdded = rc==SQLITE_OK && conflictsFkViolationsAdded(
        aaFkBefore[i], anFkBefore[i], aFkAfter, nFkAfter);
    conflictsFreeFkCounts(aFkAfter, nFkAfter);
    if( rc!=SQLITE_OK ) return rc;
    if( bFkAdded ){
      *pzOwnedError = sqlite3_mprintf("resolving conflicts for table %s "
                                      "created foreign key violations",
                                      azTables[i]);
      rc = *pzOwnedError ? SQLITE_CONSTRAINT_FOREIGNKEY : SQLITE_NOMEM;
      *pzError = *pzOwnedError;
      return rc;
    }
  }
  if( bNeedRowCvCheck ){
    const char **azCheck = sqlite3_malloc64(
        sizeof(const char*)*(sqlite3_uint64)(nTables + 1));
    int nCheck = 0;
    if( !azCheck ) return SQLITE_NOMEM;
    for(i=0; i<nTables; i++){
      if( aApplied[i]
       && conflictsTableNeedsRowConstraintCheck(db, azTables[i]) ){
        azCheck[nCheck++] = azTables[i];
      }
    }
    if( nCheck>0 ){
      rc = conflictsDetectRowConstraintViolations(
          db, pPreResolveCat, azCheck, nCheck, pzOwnedError);
    }
    sqlite3_free((void*)azCheck);
    if( rc!=SQLITE_OK ){
      *pzError = *pzOwnedError;
      return rc;
    }
  }
  return SQLITE_OK;
}

static int conflictsResolveSnapshotTheirsBefore(
  sqlite3 *db,
  int nTables,
  char **azTables,
  const u8 *aHasConflict,
  ConflictsFkCount **aaFkBefore,
  int *anFkBefore,
  int *pbNeedRowCvCheck,
  ProllyHash *pPreResolveCat
){
  int i, rc;
  for(i=0; i<nTables; i++){
    if( !aHasConflict[i] ) continue;
    rc = conflictsCountFkViolations(db, azTables[i],
                                    &aaFkBefore[i], &anFkBefore[i]);
    if( rc!=SQLITE_OK ) return rc;
    if( !*pbNeedRowCvCheck
     && conflictsTableNeedsRowConstraintCheck(db, azTables[i]) ){
      *pbNeedRowCvCheck = 1;
    }
  }
  if( *pbNeedRowCvCheck ){
    return doltliteFlushCatalogToHash(db, pPreResolveCat);
  }
  return SQLITE_OK;
}

static void conflictsResolveParsedFunc(
  sqlite3_context *ctx,
  int useOurs,
  int nArg,
  const char **azArg
){
  sqlite3 *db = sqlite3_context_db_handle(ctx);
  ChunkStore *cs = doltliteGetChunkStore(db);
  int found = 0, needsSeal = 0, i, pass, rc;
  int nTables = 0;
  char **azTables = 0;
  u8 *aObject = 0;
  char **azSideView = 0;
  ConflictsFkCount **aaFkBefore = 0;
  int *anFkBefore = 0;
  u8 *aHasConflict = 0;
  u8 *aApplied = 0;
  u8 *aResolved = 0;
  char **azRebuild = 0;
  int nRebuild = 0;
  char *zOwnedError = 0;
  ProllyHash preResolveCat;
  int bNeedRowCvCheck = 0;
  int bBegan = 0, bSp = 0;
  const char *zError = 0;

  memset(&preResolveCat, 0, sizeof(preResolveCat));
  if(!cs){ sqlite3_result_error(ctx,"no database",-1); return; }

  rc = conflictsExpandSchemasName(db, nArg, azArg, &nTables, &azTables);
  if( rc==SQLITE_OK && nTables>0 ){
    aObject = sqlite3_malloc(nTables);
    azSideView = sqlite3_malloc64(sizeof(char*)*(sqlite3_uint64)nTables);
    aResolved = sqlite3_malloc(nTables);
    if( aObject ) memset(aObject, 0, (size_t)nTables);
    if( azSideView ) memset(azSideView, 0, sizeof(char*)*(sqlite3_uint64)nTables);
    if( aResolved ) memset(aResolved, 0, (size_t)nTables);
    if( !aObject || !azSideView || !aResolved ) rc = SQLITE_NOMEM;
    if( rc==SQLITE_OK && !useOurs ){
      aaFkBefore = sqlite3_malloc64(sizeof(ConflictsFkCount*)*(sqlite3_uint64)nTables);
      anFkBefore = sqlite3_malloc64(sizeof(int)*(sqlite3_uint64)nTables);
      aHasConflict = sqlite3_malloc(nTables);
      aApplied = sqlite3_malloc(nTables);
      if( aaFkBefore ) memset(aaFkBefore, 0, sizeof(ConflictsFkCount*)*(sqlite3_uint64)nTables);
      if( anFkBefore ) memset(anFkBefore, 0, sizeof(int)*(sqlite3_uint64)nTables);
      if( aHasConflict ) memset(aHasConflict, 0, (size_t)nTables);
      if( aApplied ) memset(aApplied, 0, (size_t)nTables);
      if( !aaFkBefore || !anFkBefore || !aHasConflict || !aApplied ){
        rc = SQLITE_NOMEM;
      }
    }
  }
  if( rc!=SQLITE_OK ){
    sqlite3_result_error_code(ctx, rc);
    goto resolve_free;
  }

  rc = conflictsResolveValidateTables(ctx, db, cs, useOurs, nTables, azTables,
                                      aObject, azSideView, aHasConflict);
  if( rc!=SQLITE_OK ) goto resolve_free;

  db->nVcInterruptMask++;
  if( db->autoCommit ){
    rc = sqlite3_exec(db, "BEGIN", 0, 0, 0);
    bBegan = rc==SQLITE_OK;
  }else{
    rc = sqlite3_exec(db, "SAVEPOINT doltlite_conflicts_resolve", 0, 0, 0);
    bSp = rc==SQLITE_OK;
  }
  db->nVcInterruptMask--;
  if( rc!=SQLITE_OK ){
    sqlite3_result_error(ctx, sqlite3_errstr(rc), -1);
    sqlite3_result_error_code(ctx, rc);
    goto resolve_free;
  }

  if( !useOurs ){
    rc = conflictsResolveSnapshotTheirsBefore(db, nTables, azTables,
        aHasConflict, aaFkBefore, anFkBefore, &bNeedRowCvCheck, &preResolveCat);
    if( rc!=SQLITE_OK ) goto resolve_error;
  }

  for(pass=0; pass<2; pass++)
  for(i=0; i<nTables; i++){
    int isTrig = aObject[i]==CF_SCHEMA_OBJECT_TRIGGER;
    if( pass==0 && isTrig ) continue;
    if( pass==1 && !isTrig ) continue;
    if( aObject[i] ){
      rc = conflictsResolveApplySchemaObject(db, cs, i, azTables, aObject,
          azSideView, nTables, &needsSeal, &zError);
      if( rc!=SQLITE_OK ) goto resolve_error;
      continue;
    }
    if( useOurs ){
      rc = doltliteConflictsRemoveTable(db, cs, azTables[i], &found);
      if( rc!=SQLITE_OK ) goto resolve_error;
      if( found ) aResolved[i] = 1;
    }else{
      rc = conflictsResolveApplyTheirsTable(db, cs, azTables[i],
          &aApplied[i], &aResolved[i], &found, &zError);
      if( rc!=SQLITE_OK ) goto resolve_error;
    }
    if( !found ) needsSeal = 1;
  }
  if( !useOurs ){
    rc = conflictsResolveCheckTheirsConstraints(db, nTables, azTables, aApplied,
        aaFkBefore, anFkBefore, bNeedRowCvCheck, &preResolveCat,
        &zOwnedError, &zError);
    if( rc!=SQLITE_OK ) goto resolve_error;
  }
  rc = conflictsCollectRebuildVtabs(db, cs, azTables, aResolved, nTables,
                                    &azRebuild, &nRebuild);
  if( rc!=SQLITE_OK ) goto resolve_error;
  if( nRebuild>0 ){
    rc = doltliteRebuildVirtualTables(db, azRebuild, nRebuild);
    if( rc==SQLITE_OK ) rc = sqlite3VtabSync(db, ctx->pVdbe);
    if( rc!=SQLITE_OK ){
      zError = "failed to rebuild virtual table";
      goto resolve_error;
    }
  }
  if( AtomicLoad(&db->u1.isInterrupted)
   && !doltliteVcInterruptDeferred(db, 0) ){
    rc = SQLITE_INTERRUPT;
    goto resolve_error;
  }
  db->nVcInterruptMask++;
  if( bBegan ){
    rc = sqlite3_exec(db, "COMMIT", 0, 0, 0);
  }else if( bSp ){
    rc = sqlite3_exec(db, "RELEASE doltlite_conflicts_resolve", 0, 0, 0);
  }
  db->nVcInterruptMask--;
  if( rc!=SQLITE_OK ) goto resolve_error;
  if( needsSeal && !bBegan ){
    db->nVcInterruptMask++;
    rc = conflictsResolveSealSuccessfulTopSavepoint(db);
    db->nVcInterruptMask--;
    if( rc!=SQLITE_OK ){
      sqlite3_result_error_code(ctx, rc);
      goto resolve_free;
    }
  }
  sqlite3_result_int(ctx, 0);
  goto resolve_free;

resolve_error:
  db->nVcInterruptMask++;
  if( bBegan && !db->autoCommit ){
    int rc2 = sqlite3_exec(db, "ROLLBACK", 0, 0, 0);
    if( rc2!=SQLITE_OK ) rc = rc2;
  }else if( bSp ){
    int rc2 = sqlite3_exec(db, "ROLLBACK TO doltlite_conflicts_resolve", 0, 0, 0);
    int rc3 = sqlite3_exec(db, "RELEASE doltlite_conflicts_resolve", 0, 0, 0);
    if( rc2!=SQLITE_OK ) rc = rc2;
    else if( rc3!=SQLITE_OK ) rc = rc3;
  }
  db->nVcInterruptMask--;
  sqlite3_result_error(ctx, zError ? zError : sqlite3_errstr(rc), -1);
  sqlite3_result_error_code(ctx, rc);

resolve_free:
  if( aaFkBefore && anFkBefore ){
    for(i=0; i<nTables; i++){
      conflictsFreeFkCounts(aaFkBefore[i], anFkBefore[i]);
    }
  }
  sqlite3_free(aaFkBefore);
  sqlite3_free(anFkBefore);
  sqlite3_free(aHasConflict);
  sqlite3_free(aApplied);
  sqlite3_free(aResolved);
  doltliteFreeStringArray(azRebuild, nRebuild);
  sqlite3_free(zOwnedError);
  doltliteFreeStringArray(azSideView, nTables);
  sqlite3_free(aObject);
  doltliteFreeStringArray(azTables, nTables);
}

static void conflictsResolveFunc(sqlite3_context *ctx, int argc, sqlite3_value **argv){
  DoltliteCmdArgs args;
  int useOurs = 0, useTheirs = 0;
  DoltliteCmdOption aOption[] = {
    { "ours", 0, DOLTLITE_CMD_OPTION_FLAG, &useOurs, 0 },
    { "theirs", 0, DOLTLITE_CMD_OPTION_FLAG, &useTheirs, 0 }
  };
  int rc;

  if( doltliteCmdRejectInWriteStatement(ctx, "resolve conflicts") ) return;
  if( doltliteCmdRejectDetached(ctx) ) return;
  if( doltliteCmdRejectReadOnly(ctx) ) return;
  rc = doltliteCmdParseArgs(ctx, argc, argv, aOption, ArraySize(aOption),
                            0, &args);
  if( rc!=SQLITE_OK ) return;
  if( useOurs + useTheirs!=1 || args.nPositional<1 ){
    doltliteCmdArgsClear(&args);
    sqlite3_result_error(ctx,
      "usage: dolt_conflicts_resolve('--ours'|'--theirs','table',...)", -1);
    return;
  }
  conflictsResolveParsedFunc(ctx, useOurs, args.nPositional, args.azPositional);
  doltliteCmdArgsClear(&args);
}

void doltliteConflictsResolveRegisterBuiltins(void){
  static FuncDef def;
  doltliteRegisterBuiltinCommandFunc(&def, "dolt_conflicts_resolve", -1,
                                     conflictsResolveFunc);
}

#endif
