

#ifdef DOLTLITE_PROLLY

#include "sqliteInt.h"
#include "prolly_hash.h"
#include "prolly_diff.h"
#include "prolly_cursor.h"
#include "prolly_cache.h"
#include "chunk_store.h"
#include "doltlite_commit.h"
#include "doltlite_record.h"
#include "doltlite_internal.h"
#include "doltlite_register.h"
#include "doltlite_diff_vtab.h"
#include "doltlite_ignore.h"
#include <stddef.h>
#include <stdlib.h>
#include <string.h>

#define DS_RESERVED_ALIAS "doltlite_stat_colinfo"

/* Outside schema parsing SQLite refuses CREATE TABLE for an sqlite_ name, so
** a stored definition for one (sqlite_stat1, after ANALYZE) is replayed under
** a placeholder to read its columns. */
static char *dsAliasReservedCreate(const char *zSql, const char *zTable){
  const char *pName = zSql ? strstr(zSql, zTable) : 0;
  int nPrefix;
  if( !pName ) return 0;
  nPrefix = (int)(pName - zSql);
  return sqlite3_mprintf("%.*s%s%s", nPrefix, zSql, DS_RESERVED_ALIAS,
                         pName + strlen(zTable));
}

static void dsDropScratchTable(sqlite3 **ppScratch, const char *zLookup){
  char *zDrop = sqlite3_mprintf("DROP TABLE IF EXISTS \"%w\"", zLookup);
  int dropRc = zDrop ? sqlite3_exec(*ppScratch, zDrop, 0, 0, 0) : SQLITE_NOMEM;
  sqlite3_free(zDrop);
  if( dropRc!=SQLITE_OK ){
    sqlite3_close(*ppScratch);
    *ppScratch = 0;
  }
}

static int dsLoadColInfoFromSql(
  sqlite3 *db,
  sqlite3 **ppScratch,
  const char *zTableName,
  const char *zSql,
  DoltliteColInfo *pOut
){
  int reserved;
  char *zAliased = 0;
  const char *zExec;
  const char *zLookup;
  int bReused = 0;
  int rc;

  memset(pOut, 0, sizeof(*pOut));
  if( !zTableName || !zSql ) return SQLITE_OK;

  reserved = sqlite3_strnicmp(zTableName, "sqlite_", 7)==0;
  if( reserved ){
    int missing = strstr(zSql, zTableName)==0;
    zAliased = missing ? 0 : dsAliasReservedCreate(zSql, zTableName);
    if( !zAliased ){
      return missing ? SQLITE_CORRUPT : SQLITE_NOMEM;
    }
  }
  zExec = zAliased ? zAliased : zSql;
  zLookup = reserved ? DS_RESERVED_ALIAS : zTableName;

  if( *ppScratch ){
    bReused = 1;
    rc = SQLITE_OK;
  }else{
    rc = doltliteOpenSchemaScratchDb(db, ppScratch);
  }
  if( rc==SQLITE_OK ){
    rc = sqlite3_exec(*ppScratch, zExec, 0, 0, 0);
    if( rc!=SQLITE_OK && bReused ){
      sqlite3_close(*ppScratch);
      *ppScratch = 0;
      rc = doltliteOpenSchemaScratchDb(db, ppScratch);
      if( rc==SQLITE_OK ) rc = sqlite3_exec(*ppScratch, zExec, 0, 0, 0);
    }
  }
  if( rc==SQLITE_OK ){
    rc = doltliteGetReaderColumnNames(*ppScratch, zLookup, pOut);
    if( rc==SQLITE_OK ){
      rc = doltliteLoadColumnDeclarations(*ppScratch, zLookup, pOut);
    }
    dsDropScratchTable(ppScratch, zLookup);
  }else if( *ppScratch ){
    sqlite3_close(*ppScratch);
    *ppScratch = 0;
  }
  sqlite3_free(zAliased);
  if( rc!=SQLITE_OK ) doltliteFreeColInfo(pOut);
  return rc;
}

/* 1 when the primary-key set differs. A signature that cannot be read
** counts as a different keyspace, except out-of-memory. */
static int dsCheckTablePkChanged(
  sqlite3 *db,
  const char *zFromName, u8 fromFlags,
  const char *zFromSql,
  const char *zToName, u8 toFlags,
  const char *zToSql,
  int *pChanged
){
  char *zFromSig = 0, *zToSig = 0;
  int rc = SQLITE_OK;

  *pChanged = ((fromFlags ^ toFlags) & PROLLY_NODE_INTKEY)!=0;
  if( *pChanged ) goto pk_done;
  rc = doltliteTablePkSignature(db, zFromSql, zFromName, &zFromSig);
  if( rc==SQLITE_OK ){
    rc = doltliteTablePkSignature(db, zToSql, zToName, &zToSig);
  }
  if( rc!=SQLITE_NOMEM ){
    *pChanged = rc!=SQLITE_OK
             || sqlite3_stricmp(zFromSig ? zFromSig : "",
                                zToSig ? zToSig : "")!=0;
    rc = SQLITE_OK;
  }

pk_done:
  sqlite3_free(zFromSig);
  sqlite3_free(zToSig);
  return rc;
}

/* Column rename, add, or drop. A CHECK/DEFAULT-only rewrite keeps the same
** columns and is not one of these: that is the all-zero stat row. */
static int dsInPlaceColumnChange(
  const DoltliteColInfo *pFrom,
  const DoltliteColInfo *pTo
){
  int i;
  int renamed = 0;
  if( !pFrom || !pTo ) return 0;
  if( pFrom->nCol!=pTo->nCol ) return 1;
  for(i=0; i<pFrom->nCol; i++){
    const char *zFromDecl = (pFrom->azDecl && pFrom->azDecl[i])
        ? pFrom->azDecl[i] : "";
    const char *zToDecl = (pTo->azDecl && pTo->azDecl[i])
        ? pTo->azDecl[i] : "";
    const char *zFromName = (pFrom->azName && pFrom->azName[i])
        ? pFrom->azName[i] : "";
    const char *zToName = (pTo->azName && pTo->azName[i])
        ? pTo->azName[i] : "";
    if( strcmp(zFromDecl, zToDecl)!=0 ) return 0;
    if( strcmp(zFromName, zToName)!=0 ) renamed = 1;
  }
  return renamed;
}

/* A row whose primary key covers every column stores an empty record, so its
** values must come back from the key before the sides can be compared. */
static int dsCountModifiedRow(
  sqlite3 *db,
  const ProllyDiffChange *pChange,
  const DoltliteColInfo *pFromCi,
  const DoltliteColInfo *pToCi,
  const DoltliteRecordColMap *pColMap,
  int *pnDiffer,
  int *pnModified
){
  const u8 *pOld = pChange->pOldVal;
  const u8 *pNew = pChange->pNewVal;
  int nOld = pChange->nOldVal;
  int nNew = pChange->nNewVal;
  u8 *pOldOwned = 0;
  u8 *pNewOwned = 0;
  int rc;

  *pnDiffer = 0;
  *pnModified = 0;
  rc = doltliteMaterializeClusteredVal(db, pFromCi, 0, pChange->pKey,
                                       pChange->nKey, &pOld, &nOld,
                                       &pOldOwned, 0);
  if( rc==SQLITE_OK ){
    rc = doltliteMaterializeClusteredVal(db, pToCi, 0, pChange->pKey,
                                         pChange->nKey, &pNew, &nNew,
                                         &pNewOwned, 0);
  }
  if( rc==SQLITE_OK ){
    doltliteCompareSchemaRecords(pOld, nOld, pNew, nNew, pFromCi, pToCi,
                                 pColMap, 0, pnDiffer, pnModified);
  }
  sqlite3_free(pOldOwned);
  sqlite3_free(pNewOwned);
  return rc;
}

static int dsWalkTableDiff(
  sqlite3 *db,
  const ProllyHash *pFromRoot, u8 fromFlags,
  const ProllyHash *pToRoot, u8 toFlags,
  const DoltliteColInfo *pFromCi,
  const DoltliteColInfo *pToCi,
  const DoltliteRecordColMap *pColMap,
  DoltliteDiffLayout *pLayout,
  int bStopOnFirst,
  i64 *pnRowsAdd,
  i64 *pnRowsDel,
  i64 *pnRowsMod,
  i64 *pnCellsMod,
  int *pChanged
){
  ChunkStore *cs = doltliteGetChunkStore(db);
  ProllyCache *pCache = doltliteGetCache(db);
  ProllyDiffIter iter;
  ProllyDiffChange *pChange = 0;
  u8 ff = fromFlags ? fromFlags : toFlags;
  u8 tf = toFlags ? toFlags : fromFlags;
  int rcRow = SQLITE_OK;
  int changed = 0;
  int rc;

  if( !cs || !pCache ) return SQLITE_ERROR;
  rc = prollyDiffIterOpenCompare(&iter, cs, pCache, pFromRoot, pToRoot,
        ff, tf, pLayout->nSlot ? doltliteDiffRecordsEqual : 0, pLayout);
  if( rc!=SQLITE_OK ){
    prollyDiffIterClose(&iter);
    return rc;
  }
  while( (rc = prollyDiffIterStep(&iter, &pChange))==SQLITE_ROW && pChange ){
    switch( pChange->type ){
      case PROLLY_DIFF_ADD:
        if( pnRowsAdd ) (*pnRowsAdd)++;
        changed = 1;
        break;
      case PROLLY_DIFF_DELETE:
        if( pnRowsDel ) (*pnRowsDel)++;
        changed = 1;
        break;
      case PROLLY_DIFF_MODIFY: {
        int nDiffer = 0, nModified = 0;
        rcRow = dsCountModifiedRow(db, pChange, pFromCi, pToCi,
                                   pColMap, &nDiffer, &nModified);
        if( rcRow==SQLITE_OK && nDiffer>0 ){
          if( pnRowsMod ) (*pnRowsMod)++;
          if( pnCellsMod ) (*pnCellsMod) += nModified;
          changed = 1;
        }
        break;
      }
    }
    if( rcRow!=SQLITE_OK || (bStopOnFirst && changed) ) break;
  }
  prollyDiffIterClose(&iter);
  if( rcRow!=SQLITE_OK ) return rcRow;
  if( rc!=SQLITE_DONE && rc!=SQLITE_ROW ) return rc;
  if( pChanged ) *pChanged = changed;
  return SQLITE_OK;
}

typedef struct DsStatRow DsStatRow;
struct DsStatRow {
  char *zTableName;
  int schemaChanged;
  int schemaInPlace;
  i64 rowsUnmodified;
  i64 rowsAdded;
  i64 rowsDeleted;
  i64 rowsModified;
  i64 cellsAdded;
  i64 cellsDeleted;
  i64 cellsModified;
  i64 oldRowCount;
  i64 newRowCount;
  i64 oldCellCount;
  i64 newCellCount;
};

typedef struct DsSummaryRow DsSummaryRow;
struct DsSummaryRow {
  char *zFromName;
  char *zToName;
  char *zDiffType;
  u8 dataChange;
  u8 schemaChange;
};

typedef struct DsSchemaIndex DsSchemaIndex;
struct DsSchemaIndex {
  const SchemaEntry **aSql;
  int nSql;
  SchemaEntry *aIdx;
  int nIdx;
  u8 bSqlBuilt;
  u8 bIdxBuilt;
};

typedef struct DsCatalogPair DsCatalogPair;
struct DsCatalogPair {
  DoltliteCatalogView from, to;
  DsSchemaIndex fromIdx, toIdx;
  int bSharedSchema;
};

typedef struct DsFilterCtx DsFilterCtx;
struct DsFilterCtx {
  const char *zTblFilter;
  ProllyHash fromCat, toCat;
  DsCatalogPair cat;
  sqlite3 *pScratchDb;
  char **azNames;
  int nNames;
  int fromIsWorking, toIsWorking;
};

static void dsFilterCtxClear(DsFilterCtx *pCtx);

static int dsSchemaPtrCmp(const void *pA, const void *pB){
  const SchemaEntry *a = *(const SchemaEntry *const*)pA;
  const SchemaEntry *b = *(const SchemaEntry *const*)pB;
  int c = sqlite3_stricmp(a->zName, b->zName);
  return c ? c : (a<b ? -1 : (a>b ? 1 : 0));
}

static int dsSchemaIdxRowCmp(const void *pA, const void *pB){
  return sqlite3_stricmp(((const SchemaEntry*)pA)->zTblName,
                         ((const SchemaEntry*)pB)->zTblName);
}

static const char *dsFindTableSqlLinear(const SchemaEntry *a, int n, const char *z){
  int i;
  for(i=0; z && i<n; i++){
    if( a[i].zName && a[i].zType && sqlite3_stricmp(a[i].zType, "trigger")!=0
     && sqlite3_stricmp(a[i].zName, z)==0 ){
      return a[i].zSql;
    }
  }
  return 0;
}

static const char *dsLookupTableSql(DsCatalogPair *pCat, int bTo, const char *zName){
  const DoltliteCatalogView *pV = (bTo && !pCat->bSharedSchema) ? &pCat->to : &pCat->from;
  DsSchemaIndex *pIdx = (bTo && !pCat->bSharedSchema) ? &pCat->toIdx : &pCat->fromIdx;
  int lo, hi;
  if( !zName || pV->nSchema<=0 ) return 0;
  if( pV->nSchema<32 ) return dsFindTableSqlLinear(pV->aSchema, pV->nSchema, zName);
  if( !pIdx->bSqlBuilt ){
    int i, n = 0;
    pIdx->aSql = sqlite3_malloc64((sqlite3_uint64)pV->nSchema * sizeof(*pIdx->aSql));
    if( !pIdx->aSql ) return dsFindTableSqlLinear(pV->aSchema, pV->nSchema, zName);
    for(i=0; i<pV->nSchema; i++){
      if( pV->aSchema[i].zName && pV->aSchema[i].zType
       && sqlite3_stricmp(pV->aSchema[i].zType, "trigger")!=0 ){
        pIdx->aSql[n++] = &pV->aSchema[i];
      }
    }
    if( n>1 ) qsort(pIdx->aSql, (size_t)n, sizeof(*pIdx->aSql), dsSchemaPtrCmp);
    pIdx->nSql = n;
    pIdx->bSqlBuilt = 1;
  }
  lo = 0; hi = pIdx->nSql;
  while( lo<hi ){
    int mid = lo + (hi - lo)/2;
    if( sqlite3_stricmp(pIdx->aSql[mid]->zName, zName)<0 ) lo = mid + 1;
    else hi = mid;
  }
  return (lo<pIdx->nSql && sqlite3_stricmp(pIdx->aSql[lo]->zName, zName)==0)
      ? pIdx->aSql[lo]->zSql : 0;
}

static int dsEnsureIndexRows(DsSchemaIndex *pIdx, const DoltliteCatalogView *pV){
  int i, n = 0;
  if( pIdx->bIdxBuilt ) return SQLITE_OK;
  for(i=0; i<pV->nSchema; i++){
    if( pV->aSchema[i].zType && pV->aSchema[i].zType[0]=='i'
     && strcmp(pV->aSchema[i].zType, "index")==0 && pV->aSchema[i].zTblName ){
      n++;
    }
  }
  if( n>0 ){
    pIdx->aIdx = sqlite3_malloc64((sqlite3_uint64)n * sizeof(SchemaEntry));
    if( !pIdx->aIdx ) return SQLITE_NOMEM;
    for(i=0, n=0; i<pV->nSchema; i++){
      if( pV->aSchema[i].zType && pV->aSchema[i].zType[0]=='i'
       && strcmp(pV->aSchema[i].zType, "index")==0 && pV->aSchema[i].zTblName ){
        pIdx->aIdx[n++] = pV->aSchema[i];
      }
    }
    if( n>1 ) qsort(pIdx->aIdx, (size_t)n, sizeof(SchemaEntry), dsSchemaIdxRowCmp);
    pIdx->nIdx = n;
  }
  pIdx->bIdxBuilt = 1;
  return SQLITE_OK;
}

static int dsIndexRowsSlice(const DsSchemaIndex *pIdx, const char *zTbl, SchemaEntry **pa){
  int lo = 0, hi = pIdx->nIdx, n = 0;
  while( lo<hi ){
    int mid = lo + (hi - lo)/2;
    if( sqlite3_stricmp(pIdx->aIdx[mid].zTblName, zTbl)<0 ) lo = mid + 1;
    else hi = mid;
  }
  while( lo+n<pIdx->nIdx && sqlite3_stricmp(pIdx->aIdx[lo+n].zTblName, zTbl)==0 ) n++;
  *pa = pIdx->aIdx ? &pIdx->aIdx[lo] : 0;
  return n;
}

static int dsIndexSchemaDiffers(DsCatalogPair *pCat, const char *zTable, int *pDiff){
  SchemaEntry *aF = 0, *aT = 0;
  int nF, nT, rc;
  *pDiff = 0;
  if( pCat->bSharedSchema ) return SQLITE_OK;
  rc = dsEnsureIndexRows(&pCat->fromIdx, &pCat->from);
  if( rc==SQLITE_OK ) rc = dsEnsureIndexRows(&pCat->toIdx, &pCat->to);
  if( rc!=SQLITE_OK ) return rc;
  if( pCat->fromIdx.nIdx==0 && pCat->toIdx.nIdx==0 ) return SQLITE_OK;
  nF = dsIndexRowsSlice(&pCat->fromIdx, zTable, &aF);
  nT = dsIndexRowsSlice(&pCat->toIdx, zTable, &aT);
  if( nF==0 && nT==0 ) return SQLITE_OK;
  *pDiff = (nF!=nT) || doltliteIndexSchemaRowsDifferForTable(aF, nF, aT, nT, zTable);
  return SQLITE_OK;
}

static void dsCatalogPairClear(DsCatalogPair *p){
  if( p->bSharedSchema ){
    p->to.aSchema = 0; p->to.nSchema = 0;
    p->to.aVtab = 0;   p->to.nVtab = 0;
    p->bSharedSchema = 0;
  }
  sqlite3_free(p->fromIdx.aSql); sqlite3_free(p->fromIdx.aIdx);
  sqlite3_free(p->toIdx.aSql);   sqlite3_free(p->toIdx.aIdx);
  memset(&p->fromIdx, 0, sizeof(p->fromIdx));
  memset(&p->toIdx, 0, sizeof(p->toIdx));
  doltliteCatalogViewClear(&p->from);
  doltliteCatalogViewClear(&p->to);
}

static int dsLoadViewSchema(sqlite3 *db, const ProllyHash *pCatHash, DoltliteCatalogView *pV){
  ChunkStore *cs = doltliteGetChunkStore(db);
  ProllyCache *pCache = doltliteGetCache(db);
  int rc = SQLITE_OK;
  if( !pCatHash || prollyHashIsEmpty(pCatHash) || !cs || !pCache ) return SQLITE_OK;
  rc = loadSchemaFromCatalog(db, cs, pCache, pCatHash, &pV->aSchema, &pV->nSchema);
  if( rc==SQLITE_OK ){
    rc = doltliteSchemaVtabView(pV->aSchema, pV->nSchema, &pV->aVtab, &pV->nVtab);
  }
  return rc;
}

static int dsCatalogPairLoad(
  sqlite3 *db, const ProllyHash *pFromCat, const ProllyHash *pToCat,
  int bBuildIndexes, DsCatalogPair *p
){
  const ProllyHash *pFromM = 0, *pToM = 0;
  int flags = DOLTLITE_CATVIEW_TABLES | (bBuildIndexes ? DOLTLITE_CATVIEW_INDEX : 0);
  int rc;
  memset(p, 0, sizeof(*p));
  rc = doltliteCatalogViewLoadPair(db, pFromCat, pToCat, flags, &p->from, &p->to);
  if( rc!=SQLITE_OK ) return rc;
  doltliteCatalogMasterRoots(p->from.aCat, p->from.nCat, p->to.aCat, p->to.nCat,
                             &pFromM, 0, &pToM, 0);
  p->bSharedSchema = (pFromM && pToM && prollyHashCompare(pFromM, pToM)==0)
                  || ((!pFromM || prollyHashIsEmpty(pFromM))
                      && (!pToM || prollyHashIsEmpty(pToM)));
  rc = dsLoadViewSchema(db, pFromCat, &p->from);
  if( rc==SQLITE_OK ){
    if( p->bSharedSchema ){
      p->to.aSchema = p->from.aSchema; p->to.nSchema = p->from.nSchema;
      p->to.aVtab = p->from.aVtab;     p->to.nVtab = p->from.nVtab;
    }else{
      rc = dsLoadViewSchema(db, pToCat, &p->to);
    }
  }
  if( rc!=SQLITE_OK ) dsCatalogPairClear(p);
  return rc;
}

static struct TableEntry *dsCatViewFindTable(
  sqlite3 *db,
  const DoltliteCatalogView *pView,
  const char *zName,
  int useIndex
){
  struct TableEntry *p = useIndex
      ? addNameIndexFind(&pView->idx, zName)
      : doltliteFindTableByNameNoCase(pView->aCat, pView->nCat, zName);
  if( p && doltliteFindShadowOwner(db, pView->aVtab, pView->nVtab, p->zName) ){
    p = 0;
  }
  return p;
}

static int dsComputeTableStats(
  sqlite3 *db,
  DsFilterCtx *pCtx,
  const char *zFromName,
  const char *zToName,
  struct TableEntry *pFromEntry,
  struct TableEntry *pToEntry,
  DsStatRow *pOut
){
  int hasFrom = 0, hasTo = 0;
  int schemaChanged = 0;
  ProllyHash fromRoot, toRoot;
  u8 fromFlags = 0, toFlags = 0;
  const char *zFromSql = 0, *zToSql = 0;
  DoltliteColInfo fromCi, toCi;
  const DoltliteColInfo *pToCi = &toCi;
  int nFromCols = 0, nToCols = 0;
  DoltliteRecordColMap colMap;
  DoltliteDiffLayout layout = {0};
  i64 oldCount = 0, newCount = 0;
  i64 rowsMod = 0, rowsAdd = 0, rowsDel = 0;
  i64 cellsMod = 0, cellsAdd = 0, cellsDel = 0;
  int pkChanged;
  int rc = SQLITE_OK;

  memset(pOut, 0, sizeof(*pOut));
  memset(&colMap, 0, sizeof(colMap));

  hasFrom = pFromEntry!=0;
  hasTo = pToEntry!=0;

  memset(&fromRoot, 0, sizeof(fromRoot));
  memset(&toRoot,   0, sizeof(toRoot));
  if( pFromEntry ){
    memcpy(&fromRoot, &pFromEntry->root, sizeof(ProllyHash));
    fromFlags = pFromEntry->flags;
  }
  if( pToEntry ){
    memcpy(&toRoot, &pToEntry->root, sizeof(ProllyHash));
    toFlags = pToEntry->flags;
  }

  if( !hasFrom && !hasTo ) return SQLITE_OK;

  memset(&fromCi, 0, sizeof(fromCi));
  memset(&toCi, 0, sizeof(toCi));

  if( hasFrom ){
    zFromSql = dsLookupTableSql(&pCtx->cat, 0, zFromName);
    rc = dsLoadColInfoFromSql(db, &pCtx->pScratchDb, zFromName, zFromSql, &fromCi);
    if( rc!=SQLITE_OK ) goto done;
    /* Cell totals count every schema column, including VIRTUAL.
    ** cells_modified still skips VIRTUAL; those values are not stored. */
    nFromCols = fromCi.nCol;
  }
  if( hasTo ){
    zToSql = dsLookupTableSql(&pCtx->cat, 1, zToName);
  }

  schemaChanged =
    hasFrom && hasTo &&
    strcmp(zFromSql ? zFromSql : "", zToSql ? zToSql : "")!=0;

  if( hasTo ){
    if( hasFrom && !schemaChanged ){
      pToCi = &fromCi;
      nToCols = nFromCols;
    }else{
      rc = dsLoadColInfoFromSql(db, &pCtx->pScratchDb, zToName, zToSql, &toCi);
      if( rc!=SQLITE_OK ) goto done;
      nToCols = toCi.nCol;
    }
  }

  /* A new primary-key set is a different keyspace. Dolt does not diff the
  ** re-keyed rows; the stat row is all zeros. */
  pkChanged = 0;
  if( schemaChanged ){
    rc = dsCheckTablePkChanged(db, zFromName, fromFlags, zFromSql,
                               zToName, toFlags, zToSql, &pkChanged);
    if( rc!=SQLITE_OK ) goto done;
  }

  if( hasFrom && hasTo ){
    rc = doltliteRecordColMapInit(&fromCi, pToCi, &colMap);
    if( rc!=SQLITE_OK ) goto done;
    if( schemaChanged && !pkChanged ){
      rc = doltliteDiffLayoutInit(&layout, &fromCi, pToCi);
      if( rc!=SQLITE_OK ) goto done;
    }
  }

  if( !pkChanged && hasFrom ){
    rc = doltliteCountRootRows(db, &fromRoot, &oldCount);
    if( rc!=SQLITE_OK ) goto done;
  }
  if( !pkChanged && hasTo ){
    rc = doltliteCountRootRows(db, &toRoot, &newCount);
    if( rc!=SQLITE_OK ) goto done;
  }

  if( !pkChanged && hasFrom && hasTo
   && (layout.nSlot || prollyHashCompare(&fromRoot, &toRoot)!=0) ){
    rc = dsWalkTableDiff(db, &fromRoot, fromFlags, &toRoot, toFlags,
                         &fromCi, pToCi, &colMap, &layout, 0,
                         &rowsAdd, &rowsDel, &rowsMod, &cellsMod, 0);
    if( rc!=SQLITE_OK ) goto done;
  }

  /* Dolt's net formula: row adds and deletes at the new width, with the
  ** change in total cell count folded into one side. */
  if( !pkChanged && hasFrom && hasTo ){
    i64 rowCellsAdd = rowsAdd * nToCols;
    i64 rowCellsDel = rowsDel * nToCols;
    i64 cellDiff = newCount * nToCols - oldCount * nFromCols;
    if( cellDiff>0 ){
      cellsAdd = cellDiff + rowCellsDel;
      cellsDel = rowCellsDel;
    }else if( cellDiff<0 ){
      cellsAdd = rowCellsAdd;
      cellsDel = -cellDiff + rowCellsAdd;
    }else if( rowCellsAdd!=rowCellsDel ){
      cellsAdd = cellsDel = rowCellsAdd>rowCellsDel ? rowCellsAdd : rowCellsDel;
    }else{
      cellsAdd = rowCellsAdd;
      cellsDel = rowCellsDel;
    }
  }

  if( !pkChanged && !hasFrom && hasTo ){
    rowsAdd = newCount;
    cellsAdd = (i64)newCount * nToCols;
  }
  if( !pkChanged && hasFrom && !hasTo ){
    rowsDel = oldCount;
    cellsDel = (i64)oldCount * nFromCols;
  }

  pOut->zTableName     = sqlite3_mprintf("%s",
                             (hasTo && zToName) ? zToName : zFromName);
  if( !pOut->zTableName ){
    rc = SQLITE_NOMEM;
    goto done;
  }
  pOut->schemaChanged  = schemaChanged;
  pOut->schemaInPlace  = schemaChanged && !pkChanged
      && dsInPlaceColumnChange(&fromCi, pToCi);
  pOut->rowsAdded      = rowsAdd;
  pOut->rowsDeleted    = rowsDel;
  pOut->rowsModified   = rowsMod;
  pOut->rowsUnmodified = hasFrom ? oldCount - rowsDel - rowsMod : 0;
  if( pOut->rowsUnmodified<0 ) pOut->rowsUnmodified = 0;
  pOut->cellsAdded     = cellsAdd;
  pOut->cellsDeleted   = cellsDel;
  pOut->cellsModified  = cellsMod;
  pOut->oldRowCount    = oldCount;
  pOut->newRowCount    = newCount;
  pOut->oldCellCount   = (i64)oldCount * nFromCols;
  pOut->newCellCount   = (i64)newCount * nToCols;

  if( pkChanged ){
    /* The key set changed, so none of the row counts are meaningful. */
    pOut->rowsUnmodified = 0;
    pOut->rowsAdded = 0;
    pOut->rowsDeleted = 0;
    pOut->rowsModified = 0;
    pOut->cellsAdded = 0;
    pOut->cellsDeleted = 0;
    pOut->cellsModified = 0;
    pOut->oldRowCount = 0;
    pOut->newRowCount = 0;
    pOut->oldCellCount = 0;
    pOut->newCellCount = 0;
  }else if( schemaChanged
   && rowsAdd==0 && rowsDel==0 && rowsMod==0
   && cellsAdd==0 && cellsDel==0 && cellsMod==0 ){
    /* Any other schema-only change has no stat row at all. */
    sqlite3_free(pOut->zTableName);
    pOut->zTableName = 0;
    goto done;
  }

done:
  doltliteFreeColInfo(&fromCi);
  doltliteFreeColInfo(&toCi);
  doltliteRecordColMapClear(&colMap);
  doltliteDiffLayoutClear(&layout);
  return rc;
}

typedef struct DstCursor DstCursor;
struct DstCursor {
  sqlite3_vtab_cursor base;
  DsFilterCtx fctx;
  DsStatRow row;
  int iName;
  int hasRow;
  sqlite3_int64 iRowid;
};

static const DoltliteSimpleVtabSpec dstSpec = {
  "CREATE TABLE x("
  "  table_name       TEXT,"
  "  rows_unmodified  INTEGER,"
  "  rows_added       INTEGER,"
  "  rows_deleted     INTEGER,"
  "  rows_modified    INTEGER,"
  "  cells_added      INTEGER,"
  "  cells_deleted    INTEGER,"
  "  cells_modified   INTEGER,"
  "  old_row_count    INTEGER,"
  "  new_row_count    INTEGER,"
  "  old_cell_count   INTEGER,"
  "  new_cell_count   INTEGER,"
  "  from_ref         TEXT HIDDEN,"
  "  to_ref           TEXT HIDDEN,"
  "  tbl              TEXT HIDDEN"
  ")",
  sizeof(DstCursor)
};

#define DST_COL_FROM_REF 12
#define DST_COL_TO_REF   13
#define DST_COL_TBL      14

static void dstClearRow(DstCursor *c){
  sqlite3_free(c->row.zTableName);
  memset(&c->row, 0, sizeof(c->row));
}

static void dstCursorReset(DstCursor *c){
  dstClearRow(c);
  dsFilterCtxClear(&c->fctx);
  c->iName = 0;
  c->hasRow = 0;
  c->iRowid = 0;
}

static int dstBestIndex(sqlite3_vtab *pVtab, sqlite3_index_info *pInfo){
  (void)pVtab;
  return doltliteBestIndexRefs(pInfo, DST_COL_FROM_REF, DST_COL_TO_REF,
                               DST_COL_TBL);
}

static int dstClose(sqlite3_vtab_cursor *cur){
  DstCursor *c = (DstCursor*)cur;
  dstCursorReset(c);
  sqlite3_free(c);
  return SQLITE_OK;
}

static int dsAppendTableNames(
  sqlite3 *db,
  const DoltliteCatalogView *pView,
  const DoltliteCatalogView *pSkip,
  char ***paz, int *pn, int *pAlloc
){
  int i, rc;
  for(i=0; i<pView->nCat; i++){
    const char *zName = pView->aCat[i].zName;
    if( !zName || pView->aCat[i].iTable==1 ) continue;
    if( doltliteFindShadowOwner(db, pView->aVtab, pView->nVtab, zName) ){
      continue;
    }
    if( pSkip && dsCatViewFindTable(db, pSkip, zName, 1) ) continue;
    rc = DOLTLITE_GROW_ARRAY(paz, pAlloc, *pn + 1, 8);
    if( rc!=SQLITE_OK ) return rc;
    (*paz)[*pn] = sqlite3_mprintf("%s", zName);
    if( !(*paz)[*pn] ) return SQLITE_NOMEM;
    (*pn)++;
  }
  return SQLITE_OK;
}

static int dsAppendVtabNames(
  const SchemaEntry *aSchema, int nSchema,
  char ***paz, int *pn, int *pAlloc
){
  int i, rc;
  for(i=0; i<nSchema; i++){
    if( !doltliteSchemaEntryIsVtab(&aSchema[i]) ) continue;
    rc = doltliteAppendUniqueName(paz, pn, pAlloc, aSchema[i].zName);
    if( rc!=SQLITE_OK ) return rc;
  }
  return SQLITE_OK;
}

#define DS_SCHEMAS_NCOL 5

static int dsIsSchemasName(const char *z){
  return z && sqlite3_stricmp(z, "dolt_schemas")==0;
}

static int dsCollectTableNames(
  sqlite3 *db,
  const DsCatalogPair *pCat,
  char ***pazOut, int *pnOut
){
  char **az = 0;
  int n = 0, alloc = 0;
  int rc;

  *pazOut = 0;
  *pnOut = 0;

  rc = dsAppendTableNames(db, &pCat->from, 0, &az, &n, &alloc);
  if( rc==SQLITE_OK ){
    rc = dsAppendTableNames(db, &pCat->to, &pCat->from, &az, &n, &alloc);
  }
  if( rc==SQLITE_OK ){
    rc = dsAppendVtabNames(pCat->from.aVtab, pCat->from.nVtab, &az, &n, &alloc);
  }
  if( rc==SQLITE_OK ){
    rc = dsAppendVtabNames(pCat->to.aVtab, pCat->to.nVtab, &az, &n, &alloc);
  }
  if( rc==SQLITE_OK && !pCat->bSharedSchema ){
    const ProllyHash *pOldRoot;
    const ProllyHash *pNewRoot;
    u8 oldFlags = 0, newFlags = 0;
    int nOld = 0, nNew = 0, nAdd = 0, nDel = 0, nMod = 0;
    doltliteCatalogMasterRoots(pCat->from.aCat, pCat->from.nCat,
                               pCat->to.aCat, pCat->to.nCat,
                               &pOldRoot, &oldFlags, &pNewRoot, &newFlags);
    rc = doltliteSchemasRowDiff(db, pOldRoot, oldFlags, pNewRoot, newFlags,
                                &nOld, &nNew, &nAdd, &nDel, &nMod);
    if( rc==SQLITE_OK && (nAdd || nDel || nMod) ){
      rc = doltliteAppendUniqueName(&az, &n, &alloc, "dolt_schemas");
    }
  }
  if( rc!=SQLITE_OK ){
    doltliteFreeStringArray(az, n);
    return rc;
  }

  *pazOut = az;
  *pnOut = n;
  return SQLITE_OK;
}

static void dsFilterCtxClear(DsFilterCtx *pCtx){
  if( pCtx->pScratchDb ){
    sqlite3_close(pCtx->pScratchDb);
    pCtx->pScratchDb = 0;
  }
  dsCatalogPairClear(&pCtx->cat);
  doltliteFreeStringArray(pCtx->azNames, pCtx->nNames);
  memset(pCtx, 0, sizeof(*pCtx));
}

static int dsFilterInit(
  sqlite3 *db,
  sqlite3_vtab *pVtab,
  int idxNum,
  int argc,
  sqlite3_value **argv,
  const char *zName,
  DsFilterCtx *pCtx
){
  DoltliteRefRangeOpts opts;
  DoltliteRefRange range;
  int rc;

  memset(pCtx, 0, sizeof(*pCtx));
  opts.zVtabPrefix = zName;
  opts.zVtabSuffix = 0;
  opts.eErrStyle = DOLTLITE_RANGE_ERR_DIFF_STAT;
  opts.flags = DOLTLITE_RANGE_F_TABLE_ARG;
  rc = doltliteResolveRefRange(db, pVtab, idxNum, argc, argv, &opts, &range);
  if( rc!=SQLITE_OK ) return rc;

  pCtx->fromCat = range.from.catHash;
  pCtx->toCat = range.to.catHash;
  pCtx->zTblFilter = range.zTableFilter;
  pCtx->fromIsWorking = range.from.isWorking;
  pCtx->toIsWorking = range.to.isWorking;
  rc = dsCatalogPairLoad(db, &pCtx->fromCat, &pCtx->toCat,
                         pCtx->zTblFilter==0, &pCtx->cat);
  if( rc!=SQLITE_OK ) return rc;
  if( pCtx->zTblFilter ){
    pCtx->azNames = sqlite3_malloc((int)sizeof(char*));
    if( !pCtx->azNames ) return SQLITE_NOMEM;
    pCtx->azNames[0] = sqlite3_mprintf("%s", pCtx->zTblFilter);
    if( !pCtx->azNames[0] ){
      sqlite3_free(pCtx->azNames);
      pCtx->azNames = 0;
      return SQLITE_NOMEM;
    }
    pCtx->nNames = 1;
    return SQLITE_OK;
  }
  return dsCollectTableNames(db, &pCtx->cat, &pCtx->azNames, &pCtx->nNames);
}

static int dsTableNameMatchesFilter(const DsFilterCtx *pCtx, const char *zName){
  return !pCtx->zTblFilter
      || sqlite3_stricmp(zName, pCtx->zTblFilter)==0;
}

static int dsResolveTableStep(
  sqlite3 *db,
  const DsFilterCtx *pCtx,
  const char *zName,
  struct TableEntry **ppFrom,
  struct TableEntry **ppTo,
  int *pbRenamed,
  int *pbSkip
){
  const DsCatalogPair *pCat = &pCtx->cat;
  struct TableEntry *pFrom;
  struct TableEntry *pTo;
  int rc = SQLITE_OK;

  *ppFrom = 0;
  *ppTo = 0;
  *pbRenamed = 0;
  *pbSkip = 0;

  pFrom = dsCatViewFindTable(db, &pCat->from, zName, pCtx->zTblFilter==0);
  pTo = dsCatViewFindTable(db, &pCat->to, zName, pCtx->zTblFilter==0);

  if( pFrom && pTo ){
    if( pCtx->zTblFilter && strcmp(pFrom->zName, pTo->zName)!=0 ){
      *pbRenamed = 1;
    }
  }else if( pFrom && !pTo ){
    struct TableEntry *pRen = 0;
    rc = doltliteCatalogRenamePartner(db, 0, 0,
        pCat->from.aCat, pCat->from.nCat, pCat->to.aCat, pCat->to.nCat,
        pFrom, 1, &pRen);
    if( rc!=SQLITE_OK ) return rc;
    if( pRen
     && !doltliteFindShadowOwner(db, pCat->to.aVtab, pCat->to.nVtab,
                                 pRen->zName) ){
      pTo = pRen;
      *pbRenamed = 1;
    }
  }else if( !pFrom && pTo ){
    struct TableEntry *pRen = 0;
    rc = doltliteCatalogRenamePartner(db, 0, 0,
        pCat->from.aCat, pCat->from.nCat, pCat->to.aCat, pCat->to.nCat,
        pTo, 0, &pRen);
    if( rc!=SQLITE_OK ) return rc;
    if( pRen
     && !doltliteFindShadowOwner(db, pCat->from.aVtab, pCat->from.nVtab,
                                 pRen->zName) ){
      if( pCtx->zTblFilter ){
        pFrom = pRen;
        *pbRenamed = 1;
      }else{
        *pbSkip = 1;
        return SQLITE_OK;
      }
    }
  }

  *ppFrom = pFrom;
  *ppTo = pTo;
  return SQLITE_OK;
}

static int dstFillSchemasStat(DstCursor *c, sqlite3 *db){
  const DsCatalogPair *pCat = &c->fctx.cat;
  const ProllyHash *pOldRoot;
  const ProllyHash *pNewRoot;
  u8 oldFlags = 0, newFlags = 0;
  int nOld = 0, nNew = 0, nAdd = 0, nDel = 0, nMod = 0;
  int rc;

  doltliteCatalogMasterRoots(pCat->from.aCat, pCat->from.nCat,
                             pCat->to.aCat, pCat->to.nCat,
                             &pOldRoot, &oldFlags, &pNewRoot, &newFlags);
  rc = doltliteSchemasRowDiff(db, pOldRoot, oldFlags, pNewRoot, newFlags,
                              &nOld, &nNew, &nAdd, &nDel, &nMod);
  if( rc!=SQLITE_OK ) return rc;
  if( nAdd==0 && nDel==0 && nMod==0 ) return SQLITE_OK;
  dstClearRow(c);
  c->row.zTableName = sqlite3_mprintf("%s",
      c->fctx.zTblFilter ? c->fctx.zTblFilter : "dolt_schemas");
  if( !c->row.zTableName ) return SQLITE_NOMEM;
  c->row.rowsAdded = nAdd;
  c->row.rowsDeleted = nDel;
  c->row.rowsModified = nMod;
  c->row.rowsUnmodified = nOld - nDel - nMod;
  if( c->row.rowsUnmodified<0 ) c->row.rowsUnmodified = 0;
  c->row.cellsAdded = (i64)nAdd * DS_SCHEMAS_NCOL;
  c->row.cellsDeleted = (i64)nDel * DS_SCHEMAS_NCOL;
  c->row.cellsModified = nMod;
  c->row.oldRowCount = nOld;
  c->row.newRowCount = nNew;
  c->row.oldCellCount = (i64)nOld * DS_SCHEMAS_NCOL;
  c->row.newCellCount = (i64)nNew * DS_SCHEMAS_NCOL;
  c->hasRow = 1;
  return SQLITE_OK;
}

static int dstCollectVtabShadows(
  sqlite3 *db,
  const SchemaEntry *pVtab,
  const struct TableEntry *aCat,
  int nCat,
  char ***pazShadows,
  int *pnShadows,
  int *pnAlloc
){
  int i, rc;
  if( !pVtab ) return SQLITE_OK;
  for(i=0; i<nCat; i++){
    const char *zS = aCat[i].zName;
    if( aCat[i].iTable<=1 || !zS ) continue;
    if( !doltliteVtabShadowNameMatch(db, pVtab, zS) ) continue;
    rc = doltliteAppendUniqueName(pazShadows, pnShadows, pnAlloc, zS);
    if( rc!=SQLITE_OK ) return rc;
  }
  return SQLITE_OK;
}

static int dstFillVtabStat(
  DstCursor *c,
  sqlite3 *db,
  const SchemaEntry *pFromVtab,
  const SchemaEntry *pToVtab
){
  DsFilterCtx *pCtx = &c->fctx;
  const DsCatalogPair *pCat = &pCtx->cat;
  char **azShadows = 0;
  int nShadows = 0;
  int nAlloc = 0;
  DsStatRow agg;
  const char *zOutName;
  int i, rc = SQLITE_OK;

  memset(&agg, 0, sizeof(agg));
  if( pFromVtab && pToVtab ){
    int dataChanged = 0;
    int schemaChanged = 0;
    doltliteVtabCompareShadows(db, pFromVtab, pCat->from.aCat, pCat->from.nCat,
                               pToVtab, pCat->to.aCat, pCat->to.nCat,
                               &dataChanged, &schemaChanged);
    if( !dataChanged && !schemaChanged ) return SQLITE_OK;
  }

  rc = dstCollectVtabShadows(db, pFromVtab, pCat->from.aCat, pCat->from.nCat,
                             &azShadows, &nShadows, &nAlloc);
  if( rc!=SQLITE_OK ) goto vtab_stat_done;
  rc = dstCollectVtabShadows(db, pToVtab, pCat->to.aCat, pCat->to.nCat,
                             &azShadows, &nShadows, &nAlloc);
  if( rc!=SQLITE_OK ) goto vtab_stat_done;

  for(i=0; i<nShadows; i++){
    const char *zS = azShadows[i];
    struct TableEntry *pF = pFromVtab
        ? doltliteFindTableByNameNoCase(pCat->from.aCat, pCat->from.nCat, zS) : 0;
    struct TableEntry *pT = pToVtab
        ? doltliteFindTableByNameNoCase(pCat->to.aCat, pCat->to.nCat, zS) : 0;
    DsStatRow sub;
    if( pF && !doltliteVtabShadowNameMatch(db, pFromVtab, pF->zName) ) pF = 0;
    if( pT && !doltliteVtabShadowNameMatch(db, pToVtab, pT->zName) ) pT = 0;
    if( !pF && !pT ) continue;
    rc = dsComputeTableStats(db, pCtx, pF ? pF->zName : zS, pT ? pT->zName : zS,
                             pF, pT, &sub);
    if( rc!=SQLITE_OK ){
      sqlite3_free(sub.zTableName);
      goto vtab_stat_done;
    }
    agg.rowsUnmodified += sub.rowsUnmodified;
    agg.rowsAdded      += sub.rowsAdded;
    agg.rowsDeleted    += sub.rowsDeleted;
    agg.rowsModified   += sub.rowsModified;
    agg.cellsAdded     += sub.cellsAdded;
    agg.cellsDeleted   += sub.cellsDeleted;
    agg.cellsModified  += sub.cellsModified;
    agg.oldRowCount    += sub.oldRowCount;
    agg.newRowCount    += sub.newRowCount;
    agg.oldCellCount   += sub.oldCellCount;
    agg.newCellCount   += sub.newCellCount;
    sqlite3_free(sub.zTableName);
  }

  if( pFromVtab && pToVtab
   && agg.rowsAdded==0 && agg.rowsDeleted==0 && agg.rowsModified==0
   && agg.cellsAdded==0 && agg.cellsDeleted==0 && agg.cellsModified==0 ){
    goto vtab_stat_done;
  }

  zOutName = pCtx->zTblFilter
      ? pCtx->zTblFilter
      : (pToVtab ? pToVtab->zName : pFromVtab->zName);
  agg.zTableName = sqlite3_mprintf("%s", zOutName);
  if( !agg.zTableName ){
    rc = SQLITE_NOMEM;
    goto vtab_stat_done;
  }
  c->row = agg;
  c->hasRow = 1;

vtab_stat_done:
  doltliteFreeStringArray(azShadows, nShadows);
  return rc;
}

static int dstAdvance(DstCursor *c, sqlite3 *db){
  DsFilterCtx *pCtx = &c->fctx;
  const DsCatalogPair *pCat = &pCtx->cat;
  int rc;

  dstClearRow(c);
  c->hasRow = 0;

  while( c->iName<pCtx->nNames ){
    const char *zName = pCtx->azNames[c->iName++];
    const char *zFromName = zName;
    const char *zToName = zName;
    const SchemaEntry *pFromVtab;
    const SchemaEntry *pToVtab;
    struct TableEntry *pFromEntry, *pToEntry;
    int isRenamed = 0, skip = 0;
    DsStatRow row;

    if( !dsTableNameMatchesFilter(pCtx, zName) ) continue;
    if( dsIsSchemasName(zName) ){
      rc = dstFillSchemasStat(c, db);
      if( rc!=SQLITE_OK ) return rc;
      if( c->hasRow ) return SQLITE_OK;
      continue;
    }

    pFromVtab = doltliteFindVtabSchemaByName(pCat->from.aVtab, pCat->from.nVtab,
                                             zName);
    pToVtab = doltliteFindVtabSchemaByName(pCat->to.aVtab, pCat->to.nVtab, zName);
    if( pFromVtab || pToVtab ){
      rc = dstFillVtabStat(c, db, pFromVtab, pToVtab);
      if( rc!=SQLITE_OK ) return rc;
      if( c->hasRow ) return SQLITE_OK;
      continue;
    }

    rc = dsResolveTableStep(db, pCtx, zName, &pFromEntry, &pToEntry,
                            &isRenamed, &skip);
    if( rc!=SQLITE_OK ) return rc;
    if( skip ) continue;
    if( isRenamed && !pCtx->zTblFilter ){
      rc = dsComputeTableStats(db, pCtx, zName, pToEntry->zName,
                               pFromEntry, pToEntry, &row);
      if( rc!=SQLITE_OK ){ sqlite3_free(row.zTableName); return rc; }
      if( row.zTableName
       && (row.rowsAdded || row.rowsDeleted || row.rowsModified
        || row.cellsAdded || row.cellsDeleted || row.cellsModified) ){
        c->row = row;
        c->hasRow = 1;
        return SQLITE_OK;
      }
      sqlite3_free(row.zTableName);
      continue;
    }
    if( pCtx->zTblFilter ){
      if( pFromEntry ) zFromName = pFromEntry->zName;
      if( pToEntry ) zToName = pToEntry->zName;
    }
    if( pFromEntry && pToEntry
     && prollyHashCompare(&pFromEntry->root, &pToEntry->root)==0
     && prollyHashCompare(&pFromEntry->schemaHash, &pToEntry->schemaHash)==0 ){
      continue;
    }
    rc = dsComputeTableStats(db, pCtx, zFromName, zToName,
                             pFromEntry, pToEntry, &row);
    if( rc!=SQLITE_OK ){
      sqlite3_free(row.zTableName);
      return rc;
    }
    if( !row.zTableName ) continue;
    if( pCtx->zTblFilter ){
      char *zFilteredName = sqlite3_mprintf("%s", pCtx->zTblFilter);
      if( !zFilteredName ){
        sqlite3_free(row.zTableName);
        return SQLITE_NOMEM;
      }
      sqlite3_free(row.zTableName);
      row.zTableName = zFilteredName;
    }

    if( row.rowsAdded==0 && row.rowsDeleted==0 && row.rowsModified==0
     && row.cellsAdded==0 && row.cellsDeleted==0 && row.cellsModified==0 ){
      if( !row.schemaChanged || row.schemaInPlace ){
        sqlite3_free(row.zTableName);
        continue;
      }
    }
    c->row = row;
    c->hasRow = 1;
    return SQLITE_OK;
  }

  return SQLITE_OK;
}

static int dsCatViewHasTableOrVtab(
  sqlite3 *db,
  const DoltliteCatalogView *pView,
  const char *zName
){
  return dsCatViewFindTable(db, pView, zName, 0)!=0
      || doltliteFindVtabSchemaByName(pView->aVtab, pView->nVtab, zName)!=0;
}

static int dstFilter(sqlite3_vtab_cursor *cur,
    int idxNum, const char *idxStr, int argc, sqlite3_value **argv){
  DstCursor *c = (DstCursor*)cur;
  DoltliteSimpleVtab *v = (DoltliteSimpleVtab*)cur->pVtab;
  sqlite3 *db = v->db;
  const DsCatalogPair *pCat;
  int rc;
  (void)idxStr;

  dstCursorReset(c);

  rc = dsFilterInit(db, &v->base, idxNum, argc, argv, "dolt_diff_stat",
                    &c->fctx);
  if( rc!=SQLITE_OK ){
    dstCursorReset(c);
    return rc;
  }
  pCat = &c->fctx.cat;
  /* Table filter must name a table on at least one side; else "table not found". */
  if( c->fctx.zTblFilter && !dsIsSchemasName(c->fctx.zTblFilter)
   && !dsCatViewHasTableOrVtab(db, &pCat->from, c->fctx.zTblFilter)
   && !dsCatViewHasTableOrVtab(db, &pCat->to, c->fctx.zTblFilter) ){
    rc = doltliteVtabSetErr(&v->base, SQLITE_ERROR,
                            "table not found: %s", c->fctx.zTblFilter);
    goto done;
  }

  rc = dstAdvance(c, db);

done:
  if( rc!=SQLITE_OK ) dstCursorReset(c);
  return rc;
}

static int dstNext(sqlite3_vtab_cursor *cur){
  DstCursor *c = (DstCursor*)cur;
  DoltliteSimpleVtab *v = (DoltliteSimpleVtab*)cur->pVtab;
  c->iRowid++;
  return dstAdvance(c, v->db);
}

static int dstEof(sqlite3_vtab_cursor *cur){
  DstCursor *c = (DstCursor*)cur;
  return !c->hasRow;
}

static int dstColumn(sqlite3_vtab_cursor *cur, sqlite3_context *ctx, int col){
  DstCursor *c = (DstCursor*)cur;
  DsStatRow *r = &c->row;
  if( !c->hasRow ) return SQLITE_OK;
  switch( col ){
    case 0:  sqlite3_result_text(ctx, r->zTableName, -1, SQLITE_TRANSIENT); break;
    case 1:  sqlite3_result_int64(ctx, r->rowsUnmodified); break;
    case 2:  sqlite3_result_int64(ctx, r->rowsAdded); break;
    case 3:  sqlite3_result_int64(ctx, r->rowsDeleted); break;
    case 4:  sqlite3_result_int64(ctx, r->rowsModified); break;
    case 5:  sqlite3_result_int64(ctx, r->cellsAdded); break;
    case 6:  sqlite3_result_int64(ctx, r->cellsDeleted); break;
    case 7:  sqlite3_result_int64(ctx, r->cellsModified); break;
    case 8:  sqlite3_result_int64(ctx, r->oldRowCount); break;
    case 9:  sqlite3_result_int64(ctx, r->newRowCount); break;
    case 10: sqlite3_result_int64(ctx, r->oldCellCount); break;
    case 11: sqlite3_result_int64(ctx, r->newCellCount); break;
    default: sqlite3_result_null(ctx); break;
  }
  return SQLITE_OK;
}

static int dstRowid(sqlite3_vtab_cursor *cur, sqlite3_int64 *r){
  *r = ((DstCursor*)cur)->iRowid;
  return SQLITE_OK;
}

static sqlite3_module diffStatModule = {
  0, 0, doltliteVtabConnectSpec, dstBestIndex, doltliteVtabDisconnect, 0,
  doltliteVtabOpenSpec, dstClose, dstFilter, dstNext, dstEof,
  dstColumn, dstRowid,
  0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0
};

typedef struct DssCursor DssCursor;
struct DssCursor {
  sqlite3_vtab_cursor base;
  DsFilterCtx fctx;
  DoltliteCatalogView staged;
  DsSummaryRow row;
  int iName;
  int hasRow;
  sqlite3_int64 iRowid;
};

static const DoltliteSimpleVtabSpec dssSpec = {
  "CREATE TABLE x("
  "  from_table_name TEXT,"
  "  to_table_name   TEXT,"
  "  diff_type       TEXT,"
  "  data_change     INTEGER,"
  "  schema_change   INTEGER,"
  "  from_ref        TEXT HIDDEN,"
  "  to_ref          TEXT HIDDEN,"
  "  tbl             TEXT HIDDEN"
  ")",
  sizeof(DssCursor)
};

#define DSS_COL_FROM_REF 5
#define DSS_COL_TO_REF   6
#define DSS_COL_TBL      7

static void dssClearRow(DssCursor *c){
  sqlite3_free(c->row.zFromName);
  sqlite3_free(c->row.zToName);
  sqlite3_free(c->row.zDiffType);
  memset(&c->row, 0, sizeof(c->row));
}

static void dssCursorReset(DssCursor *c){
  dssClearRow(c);
  doltliteCatalogViewClear(&c->staged);
  dsFilterCtxClear(&c->fctx);
  c->iName = 0;
  c->hasRow = 0;
  c->iRowid = 0;
}

static int dssBestIndex(sqlite3_vtab *pVtab, sqlite3_index_info *pInfo){
  (void)pVtab;
  return doltliteBestIndexRefs(pInfo, DSS_COL_FROM_REF, DSS_COL_TO_REF,
                               DSS_COL_TBL);
}

static int dssClose(sqlite3_vtab_cursor *cur){
  DssCursor *c = (DssCursor*)cur;
  dssCursorReset(c);
  sqlite3_free(c);
  return SQLITE_OK;
}

static int dssSetRow(DssCursor *c, const char *zFrom, const char *zTo,
                     const char *zDiffType, int dataChange, int schemaChange){
  dssClearRow(c);
  c->row.zFromName = sqlite3_mprintf("%s", zFrom ? zFrom : "");
  c->row.zToName = sqlite3_mprintf("%s", zTo ? zTo : "");
  c->row.zDiffType = sqlite3_mprintf("%s", zDiffType);
  c->row.dataChange = (u8)(dataChange ? 1 : 0);
  c->row.schemaChange = (u8)(schemaChange ? 1 : 0);
  if( !c->row.zFromName || !c->row.zToName || !c->row.zDiffType ){
    dssClearRow(c);
    return SQLITE_NOMEM;
  }
  c->hasRow = 1;
  return SQLITE_OK;
}

/* Schema change rewrites every row, so root hash cannot answer data change;
** walk values. Only used when schema also changed. */
static int dssDataActuallyChanged(
  sqlite3 *db,
  DsFilterCtx *pCtx,
  const char *zTableName,
  struct TableEntry *pFromEntry,
  struct TableEntry *pToEntry,
  int *pChanged
){
  DoltliteColInfo fromCi, toCi;
  const DoltliteColInfo *pToCi = &toCi;
  DoltliteRecordColMap colMap;
  DoltliteDiffLayout layout = {0};
  const char *zFromSql, *zToSql;
  int rc;

  memset(&fromCi, 0, sizeof(fromCi));
  memset(&toCi, 0, sizeof(toCi));
  memset(&colMap, 0, sizeof(colMap));
  *pChanged = 1;
  if( !doltliteGetChunkStore(db) || !doltliteGetCache(db) ) return SQLITE_OK;

  zFromSql = dsLookupTableSql(&pCtx->cat, 0, zTableName);
  zToSql = dsLookupTableSql(&pCtx->cat, 1, zTableName);
  rc = dsLoadColInfoFromSql(db, &pCtx->pScratchDb, zTableName, zFromSql, &fromCi);
  if( rc!=SQLITE_OK ) goto done;
  if( strcmp(zFromSql ? zFromSql : "", zToSql ? zToSql : "")==0 ){
    pToCi = &fromCi;
  }else{
    rc = dsLoadColInfoFromSql(db, &pCtx->pScratchDb, zTableName, zToSql, &toCi);
    if( rc!=SQLITE_OK ) goto done;
  }
  rc = doltliteRecordColMapInit(&fromCi, pToCi, &colMap);
  if( rc!=SQLITE_OK ) goto done;
  if( prollyHashCompare(&pFromEntry->schemaHash, &pToEntry->schemaHash)!=0 ){
    rc = doltliteDiffLayoutInit(&layout, &fromCi, pToCi);
    if( rc!=SQLITE_OK ) goto done;
  }

  rc = dsWalkTableDiff(db, &pFromEntry->root, pFromEntry->flags,
                       &pToEntry->root, pToEntry->flags,
                       &fromCi, pToCi, &colMap, &layout, 1,
                       0, 0, 0, 0, pChanged);

done:
  doltliteFreeColInfo(&fromCi);
  doltliteFreeColInfo(&toCi);
  doltliteRecordColMapClear(&colMap);
  doltliteDiffLayoutClear(&layout);
  return rc;
}

static int dssAppendTableChange(
  DssCursor *c,
  sqlite3 *db,
  const char *zTableName,
  struct TableEntry *pFromEntry,
  struct TableEntry *pToEntry
){
  int rc;
  i64 rowCount = 0;

  if( !pFromEntry && !pToEntry ) return SQLITE_OK;

  if( pFromEntry && pToEntry ){
    int rootsDiffer = prollyHashCompare(&pFromEntry->root, &pToEntry->root)!=0;
    int tableSchemaChanged = prollyHashCompare(&pFromEntry->schemaHash,
                                               &pToEntry->schemaHash)!=0;
    int schemasDiffer = tableSchemaChanged;
    /* Index catalog rows are not in schemaHash; CREATE/DROP INDEX is still
    ** a schema change on the parent table. */
    if( !schemasDiffer ){
      int bIdxDiff = 0;
      rc = dsIndexSchemaDiffers(&c->fctx.cat, zTableName, &bIdxDiff);
      if( rc!=SQLITE_OK ) return rc;
      if( bIdxDiff ) schemasDiffer = 1;
    }
    if( !rootsDiffer && !schemasDiffer ) return SQLITE_OK;
    if( schemasDiffer ){
      int pkChanged = 0;
      const char *zFromSql = dsLookupTableSql(&c->fctx.cat, 0, pFromEntry->zName);
      const char *zToSql = dsLookupTableSql(&c->fctx.cat, 1, pToEntry->zName);
      rc = dsCheckTablePkChanged(db,
          pFromEntry->zName, pFromEntry->flags, zFromSql,
          pToEntry->zName, pToEntry->flags, zToSql, &pkChanged);
      if( rc!=SQLITE_OK ) return rc;
      if( pkChanged ){
        /* Unfiltered summary skips the table. Naming it is an error. */
        if( c->fctx.zTblFilter ){
          return doltliteVtabSetErr(c->base.pVtab, SQLITE_ERROR,
              "failed to compute diff summary for table %s: "
              "primary key set changed", zTableName);
        }
        return SQLITE_OK;
      }
    }
    if( schemasDiffer && (rootsDiffer || tableSchemaChanged) ){
      rc = dssDataActuallyChanged(db, &c->fctx, zTableName,
                                  pFromEntry, pToEntry, &rootsDiffer);
      if( rc!=SQLITE_OK ) return rc;
    }
    return dssSetRow(c, zTableName, zTableName, "modified",
                     rootsDiffer, schemasDiffer);
  }

  {
    const struct TableEntry *pOnly = pToEntry ? pToEntry : pFromEntry;
    rc = doltliteCountRootRows(db, &pOnly->root, &rowCount);
    if( rc!=SQLITE_OK ) return rc;
    return dssSetRow(c, pToEntry ? "" : zTableName,
                     pToEntry ? zTableName : "",
                     pToEntry ? "added" : "dropped", rowCount > 0, 1);
  }
}

static int dssShouldSkipIgnoredWorking(
  DssCursor *c,
  sqlite3 *db,
  const char *zFromName,
  const char *zToName,
  int bIsVtab,
  int *pSkip
){
  const DsFilterCtx *pCtx = &c->fctx;
  const char *zIgnName;
  int inStaged;

  *pSkip = 0;
  if( !((pCtx->toIsWorking && !zFromName && zToName)
     || (pCtx->fromIsWorking && zFromName && !zToName)) ){
    return SQLITE_OK;
  }
  zIgnName = zToName ? zToName : zFromName;
  inStaged = bIsVtab
      ? (doltliteFindVtabSchemaByName(c->staged.aVtab, c->staged.nVtab,
                                      zIgnName)!=0)
      : (dsCatViewFindTable(db, &c->staged, zIgnName, 0)!=0);
  if( inStaged ) return SQLITE_OK;
  return doltliteVtabSkipIgnored(db, c->base.pVtab, zIgnName, pSkip);
}

static int dssAdvance(DssCursor *c, sqlite3 *db){
  DsFilterCtx *pCtx = &c->fctx;
  const DsCatalogPair *pCat = &pCtx->cat;
  int rc;

  dssClearRow(c);
  c->hasRow = 0;

  while( c->iName<pCtx->nNames ){
    const char *zName = pCtx->azNames[c->iName++];
    const SchemaEntry *pFromVtab;
    const SchemaEntry *pToVtab;
    struct TableEntry *pFromEntry, *pToEntry;
    int isRenamed = 0, skip = 0;

    if( !dsTableNameMatchesFilter(pCtx, zName) ) continue;
    if( dsIsSchemasName(zName) ){
      const ProllyHash *pOldRoot;
      const ProllyHash *pNewRoot;
      u8 oldFlags = 0, newFlags = 0;
      int nOld = 0, nNew = 0, nAdd = 0, nDel = 0, nMod = 0;
      doltliteCatalogMasterRoots(pCat->from.aCat, pCat->from.nCat,
                                 pCat->to.aCat, pCat->to.nCat,
                                 &pOldRoot, &oldFlags, &pNewRoot, &newFlags);
      rc = doltliteSchemasRowDiff(db, pOldRoot, oldFlags, pNewRoot, newFlags,
                                  &nOld, &nNew, &nAdd, &nDel, &nMod);
      if( rc!=SQLITE_OK ) return rc;
      if( nAdd==0 && nDel==0 && nMod==0 ) continue;
      return dssSetRow(c, nOld==0 ? "" : "dolt_schemas",
                       nNew==0 ? "" : "dolt_schemas",
                       nOld==0 ? "added" : (nNew==0 ? "dropped" : "modified"),
                       1, (nOld==0 || nNew==0) ? 1 : 0);
    }

    pFromVtab = doltliteFindVtabSchemaByName(pCat->from.aVtab, pCat->from.nVtab,
                                             zName);
    pToVtab = doltliteFindVtabSchemaByName(pCat->to.aVtab, pCat->to.nVtab, zName);
    if( pFromVtab || pToVtab ){
      int ignSkip = 0;
      rc = dssShouldSkipIgnoredWorking(c, db,
          pFromVtab ? pFromVtab->zName : 0,
          pToVtab ? pToVtab->zName : 0,
          1, &ignSkip);
      if( rc!=SQLITE_OK ) return rc;
      if( ignSkip ) continue;
      if( pFromVtab && pToVtab ){
        int dataChanged = 0;
        int schemaChanged = 0;
        doltliteVtabCompareShadows(db, pFromVtab, pCat->from.aCat, pCat->from.nCat,
                                   pToVtab, pCat->to.aCat, pCat->to.nCat,
                                   &dataChanged, &schemaChanged);
        if( !dataChanged && !schemaChanged ) continue;
        return dssSetRow(c, pFromVtab->zName, pToVtab->zName, "modified",
                         dataChanged, schemaChanged);
      }else{
        const SchemaEntry *pOnly = pToVtab ? pToVtab : pFromVtab;
        const DoltliteCatalogView *pView = pToVtab ? &pCat->to : &pCat->from;
        int dataChange = 0;
        rc = doltliteVtabShadowsHaveRows(db, pOnly, pView->aCat,
                                         pView->nCat, &dataChange);
        if( rc!=SQLITE_OK ) return rc;
        return dssSetRow(c, pToVtab ? "" : pOnly->zName,
                         pToVtab ? pOnly->zName : "",
                         pToVtab ? "added" : "dropped", dataChange, 1);
      }
    }

    rc = dsResolveTableStep(db, pCtx, zName, &pFromEntry, &pToEntry,
                            &isRenamed, &skip);
    if( rc!=SQLITE_OK ) return rc;
    if( skip ) continue;
    if( isRenamed ){
      int dataChange =
          prollyHashCompare(&pFromEntry->root, &pToEntry->root)!=0;
      return dssSetRow(c, pFromEntry->zName, pToEntry->zName, "renamed",
                       dataChange, 1);
    }
    if( pCtx->zTblFilter ){
      if( pToEntry ) zName = pToEntry->zName;
      else if( pFromEntry ) zName = pFromEntry->zName;
    }
    {
      int ignSkip = 0;
      rc = dssShouldSkipIgnoredWorking(c, db,
          pFromEntry ? pFromEntry->zName : 0,
          pToEntry ? pToEntry->zName : 0,
          0, &ignSkip);
      if( rc!=SQLITE_OK ) return rc;
      if( ignSkip ) continue;
    }
    rc = dssAppendTableChange(c, db, zName, pFromEntry, pToEntry);
    if( rc!=SQLITE_OK ) return rc;
    if( c->hasRow ) return SQLITE_OK;
  }

  return SQLITE_OK;
}

static int dssFilter(sqlite3_vtab_cursor *cur,
    int idxNum, const char *idxStr, int argc, sqlite3_value **argv){
  DssCursor *c = (DssCursor*)cur;
  DoltliteSimpleVtab *v = (DoltliteSimpleVtab*)cur->pVtab;
  sqlite3 *db = v->db;
  int rc;
  (void)idxStr;

  dssCursorReset(c);

  rc = dsFilterInit(db, &v->base, idxNum, argc, argv,
                    "dolt_diff_summary", &c->fctx);
  if( rc!=SQLITE_OK ){
    dssCursorReset(c);
    return rc;
  }
  if( c->fctx.fromIsWorking || c->fctx.toIsWorking ){
    ProllyHash stagedCat;
    memset(&stagedCat, 0, sizeof(stagedCat));
    rc = doltliteResolveCatalogHashForRef(db, "STAGED", &stagedCat);
    if( rc==SQLITE_OK ){
      rc = doltliteCatalogViewLoad(db, &stagedCat,
                                   DOLTLITE_CATVIEW_TABLES | DOLTLITE_CATVIEW_VTAB,
                                   &c->staged);
    }
    if( rc!=SQLITE_OK ) goto done;
  }

  rc = dssAdvance(c, db);

done:
  if( rc!=SQLITE_OK ) dssCursorReset(c);
  return rc;
}

static int dssNext(sqlite3_vtab_cursor *cur){
  DssCursor *c = (DssCursor*)cur;
  DoltliteSimpleVtab *v = (DoltliteSimpleVtab*)cur->pVtab;
  c->iRowid++;
  return dssAdvance(c, v->db);
}

static int dssEof(sqlite3_vtab_cursor *cur){
  DssCursor *c = (DssCursor*)cur;
  return !c->hasRow;
}

static int dssColumn(sqlite3_vtab_cursor *cur, sqlite3_context *ctx, int col){
  DssCursor *c = (DssCursor*)cur;
  DsSummaryRow *r = &c->row;
  if( !c->hasRow ) return SQLITE_OK;
  switch( col ){
    case 0: sqlite3_result_text(ctx, r->zFromName, -1, SQLITE_TRANSIENT); break;
    case 1: sqlite3_result_text(ctx, r->zToName,   -1, SQLITE_TRANSIENT); break;
    case 2: sqlite3_result_text(ctx, r->zDiffType, -1, SQLITE_TRANSIENT); break;
    case 3: sqlite3_result_int(ctx, r->dataChange); break;
    case 4: sqlite3_result_int(ctx, r->schemaChange); break;
    default: sqlite3_result_null(ctx); break;
  }
  return SQLITE_OK;
}

static int dssRowid(sqlite3_vtab_cursor *cur, sqlite3_int64 *r){
  *r = ((DssCursor*)cur)->iRowid;
  return SQLITE_OK;
}

static sqlite3_module diffSummaryModule = {
  0, 0, doltliteVtabConnectSpec, dssBestIndex, doltliteVtabDisconnect, 0,
  doltliteVtabOpenSpec, dssClose, dssFilter, dssNext, dssEof,
  dssColumn, dssRowid,
  0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0
};

int doltliteDiffStatRegister(sqlite3 *db){
  int rc = SQLITE_OK;
  if( sqlite3HashFind(&db->aModule, "dolt_diff_stat")==0 ){
    rc = doltliteCreateShieldedModule(db, "dolt_diff_stat",
                                      &diffStatModule, (void*)&dstSpec);
  }
  if( rc==SQLITE_OK
   && sqlite3HashFind(&db->aModule, "dolt_diff_summary")==0 ){
    rc = doltliteCreateShieldedModule(db, "dolt_diff_summary",
                                      &diffSummaryModule, (void*)&dssSpec);
  }
  return rc;
}

/* A bare dolt_diff_stat is the row diff of a user table named stat.
** Parentheses keep the count function, matching Dolt: the call and the
** table are different objects there, and here they share one module name.
** The shielded slot is swapped only when nothing still holds the cached
** table, then the eponymous columns are rebuilt for the chosen module. */
void doltliteDiffShadowPrepare(sqlite3 *db, Module *pMod){
  const char *zName;
  const char *zTable;
  const sqlite3_module *pBuiltin;
  const sqlite3_module *pHave;
  const sqlite3_module *pWant;
  Table *pUser;

  if( !db || !pMod || !pMod->zName ) return;
  zName = pMod->zName;
  if( sqlite3_stricmp(zName, "dolt_diff_stat")==0 ){
    zTable = "stat";
    pBuiltin = &diffStatModule;
  }else if( sqlite3_stricmp(zName, "dolt_diff_summary")==0 ){
    zTable = "summary";
    pBuiltin = &diffSummaryModule;
  }else{
    return;
  }
  pHave = doltliteShieldInner(pMod);
  if( !pHave ) return;
  pWant = pBuiltin;
  pUser = 0;
  if( !(db->pDoltliteHistoricalArgs && db->pDoltliteHistoricalArgs->nExpr>0)
   && db->nDb>0 && db->aDb[0].pBt
   && sqlite3BtreeIsDoltliteFormat(db->aDb[0].pBt)
   && db->aDb[0].pSchema ){
    pUser = sqlite3FindTable(db, zTable, "main");
    if( pUser && IsOrdinaryTable(pUser) ){
      pWant = doltliteDiffTableModule();
    }
  }
  if( pHave==pWant ) return;
  if( pMod->pEpoTab && (pMod->pEpoTab->nTabRef!=1
      || sqlite3VtabConstructing(db, pMod->pEpoTab)) ){
    return;
  }
  sqlite3VtabEponymousTableClear(db, pMod);
  /* xDisconnect reads pInner. Run it before the slot changes, while the
  ** vtab that connected is still the one being freed. */
  sqlite3VtabUnlockList(db);
  doltliteShieldSetInner(pMod, pWant);
}

#endif
