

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
#include "doltlite_ancestor.h"
#include "doltlite_ignore.h"
#include <stddef.h>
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

static int dsLoadColInfo(sqlite3 *db,
                         const ProllyHash *pCatHash,
                         const char *zTableName,
                         DoltliteColInfo *pOut){
  ChunkStore *cs = doltliteGetChunkStore(db);
  ProllyCache *pCache = doltliteGetCache(db);
  SchemaEntry entry;
  int found = 0;
  int reserved;
  char *zAliased = 0;
  sqlite3 *tmp = 0;
  int rc;

  memset(pOut, 0, sizeof(*pOut));
  if( prollyHashIsEmpty(pCatHash) ) return SQLITE_OK;

  rc = loadSchemaEntryFromCatalog(db, cs, pCache, pCatHash, zTableName,
                                  &entry, &found);
  if( rc!=SQLITE_OK ) return rc;
  if( !found || !entry.zSql ){
    clearSchemaEntry(&entry);
    return SQLITE_OK;
  }

  reserved = sqlite3_strnicmp(zTableName, "sqlite_", 7)==0;
  if( reserved ){
    int missing = strstr(entry.zSql, zTableName)==0;
    zAliased = missing ? 0 : dsAliasReservedCreate(entry.zSql, zTableName);
    if( !zAliased ){
      clearSchemaEntry(&entry);
      return missing ? SQLITE_CORRUPT : SQLITE_NOMEM;
    }
  }

  rc = doltliteOpenSchemaScratchDb(db, &tmp);
  if( rc==SQLITE_OK ){
    rc = sqlite3_exec(tmp, zAliased ? zAliased : entry.zSql, 0, 0, 0);
  }
  if( rc==SQLITE_OK ){
    const char *zLookup = reserved ? DS_RESERVED_ALIAS : zTableName;
    rc = doltliteGetReaderColumnNames(tmp, zLookup, pOut);
    if( rc==SQLITE_OK ){
      rc = doltliteLoadColumnDeclarations(tmp, zLookup, pOut);
    }
  }
  if( tmp ) sqlite3_close(tmp);
  sqlite3_free(zAliased);
  clearSchemaEntry(&entry);
  if( rc!=SQLITE_OK ) doltliteFreeColInfo(pOut);
  return rc;
}

static int dsLoadCreateSql(
  sqlite3 *db,
  const ProllyHash *pCatHash,
  const char *zTableName,
  char **pzSqlOut
){
  ChunkStore *cs = doltliteGetChunkStore(db);
  ProllyCache *pCache = doltliteGetCache(db);
  SchemaEntry entry;
  int found = 0;
  int rc;

  *pzSqlOut = 0;
  if( prollyHashIsEmpty(pCatHash) ) return SQLITE_OK;

  rc = loadSchemaEntryFromCatalog(db, cs, pCache, pCatHash, zTableName,
                                  &entry, &found);
  if( rc!=SQLITE_OK ) return rc;
  if( found && entry.zSql ){
    *pzSqlOut = sqlite3_mprintf("%s", entry.zSql);
    if( !*pzSqlOut ){
      clearSchemaEntry(&entry);
      return SQLITE_NOMEM;
    }
  }
  clearSchemaEntry(&entry);
  return SQLITE_OK;
}

/* 1 when the primary-key set differs. A signature that cannot be read
** counts as a different keyspace, except out-of-memory. */
static int dsPkSetChanged(
  sqlite3 *db,
  const char *zFromSql,
  const char *zFromName,
  u8 fromFlags,
  const char *zToSql,
  const char *zToName,
  u8 toFlags,
  int *pChanged
){
  char *zFromSig;
  char *zToSig;
  int rc;

  zFromSig = 0;
  zToSig = 0;
  *pChanged = ((fromFlags ^ toFlags) & PROLLY_NODE_INTKEY)!=0;
  if( *pChanged ) return SQLITE_OK;
  rc = doltliteTablePkSignature(db, zFromSql, zFromName, &zFromSig);
  if( rc==SQLITE_OK ){
    rc = doltliteTablePkSignature(db, zToSql, zToName, &zToSig);
  }
  if( rc==SQLITE_NOMEM ){
    sqlite3_free(zFromSig);
    sqlite3_free(zToSig);
    return rc;
  }
  *pChanged = rc!=SQLITE_OK
           || sqlite3_stricmp(zFromSig ? zFromSig : "",
                              zToSig ? zToSig : "")!=0;
  sqlite3_free(zFromSig);
  sqlite3_free(zToSig);
  return SQLITE_OK;
}

static int dsCountRows(sqlite3 *db, const ProllyHash *pRoot, u8 flags,
                       i64 *pnRow){
  ChunkStore *cs = doltliteGetChunkStore(db);
  ProllyCache *pCache = doltliteGetCache(db);
  u64 n = 0;
  int rc;
  UNUSED_PARAMETER(flags);
  if( pnRow ) *pnRow = 0;
  if( !cs || !pCache ) return SQLITE_ERROR;
  if( prollyHashIsEmpty(pRoot) ) return SQLITE_OK;
  rc = prollySubtreeCount(cs, pCache, pRoot, &n);
  if( rc!=SQLITE_OK ) return rc;
  if( pnRow ) *pnRow = (i64)n;
  return SQLITE_OK;
}

typedef struct DsColMap DsColMap;
struct DsColMap {
  /* Indices are record-field indices via aColToRec, not declared column indices. */
  int *aToRecTo;
  int *aToRecFrom;
  int *aToColFrom;
  int *aFromRec;
  u8 *aFromMatched;
  int nTo;
  int nFrom;
};

/* -2: VIRTUAL (present, unstored). -1: not on this side. */
static int dsMapRec(const DoltliteColInfo *ci, int i){
  if( doltliteColIsVirtual(ci, i) ) return -2;
  if( ci->aColToRec ) return ci->aColToRec[i];
  return i;
}

static void dsFreeColMap(DsColMap *pMap){
  sqlite3_free(pMap->aToRecTo);
  sqlite3_free(pMap->aToRecFrom);
  sqlite3_free(pMap->aToColFrom);
  sqlite3_free(pMap->aFromRec);
  sqlite3_free(pMap->aFromMatched);
  memset(pMap, 0, sizeof(*pMap));
}

static int dsBuildColMap(
  const DoltliteColInfo *pFrom,
  const DoltliteColInfo *pTo,
  DsColMap *pMap
){
  int i, j;
  memset(pMap, 0, sizeof(*pMap));
  pMap->nTo = pTo->nCol;
  pMap->nFrom = pFrom->nCol;
  if( pTo->nCol>0 ){
    pMap->aToRecTo = sqlite3_malloc(pTo->nCol * (int)sizeof(int));
    pMap->aToRecFrom = sqlite3_malloc(pTo->nCol * (int)sizeof(int));
    pMap->aToColFrom = sqlite3_malloc(pTo->nCol * (int)sizeof(int));
    if( !pMap->aToRecTo || !pMap->aToRecFrom || !pMap->aToColFrom ){
      dsFreeColMap(pMap);
      return SQLITE_NOMEM;
    }
  }
  if( pFrom->nCol>0 ){
    pMap->aFromRec = sqlite3_malloc(pFrom->nCol * (int)sizeof(int));
    pMap->aFromMatched = sqlite3_malloc(pFrom->nCol * (int)sizeof(u8));
    if( !pMap->aFromRec || !pMap->aFromMatched ){
      dsFreeColMap(pMap);
      return SQLITE_NOMEM;
    }
    memset(pMap->aFromMatched, 0, pFrom->nCol * (int)sizeof(u8));
    for(j=0; j<pFrom->nCol; j++){
      pMap->aFromRec[j] = dsMapRec(pFrom, j);
    }
  }
  for(i=0; i<pTo->nCol; i++){
    pMap->aToRecTo[i] = dsMapRec(pTo, i);
    pMap->aToRecFrom[i] = -1;
    pMap->aToColFrom[i] = -1;
    for(j=0; j<pFrom->nCol; j++){
      if( sqlite3_stricmp(pFrom->azName[j], pTo->azName[i])==0 ){
        pMap->aToRecFrom[i] = pMap->aFromRec[j];
        pMap->aToColFrom[i] = j;
        pMap->aFromMatched[j] = 1;
        break;
      }
    }
  }
  return SQLITE_OK;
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

/* *pnDiffer is rows_modified. An added or dropped column counts when its
** cell is stored, including a NULL that sits ahead of a later value. A trailing NULL is omitted from
** the record and is not a row change. *pnModified is cells_modified:
** added columns count, dropped ones do not (already in cells_deleted). */
static void dsCountChangedCells(
  const u8 *pFromRec, int nFromRec,
  const u8 *pToRec,   int nToRec,
  const DoltliteColInfo *pFromCi,
  const DoltliteColInfo *pToCi,
  const DsColMap *pColMap,
  int *pnDiffer,
  int *pnModified
){
  DoltliteRecordInfo fromRi = {0}, toRi = {0};
  int i;
  int nDiffer = 0;
  int nModified = 0;

  *pnDiffer = 0;
  *pnModified = 0;
  if( !pFromRec || !pToRec ) return;
  doltliteParseRecord(pFromRec, nFromRec, &fromRi);
  doltliteParseRecord(pToRec,   nToRec,   &toRi);

  for(i=0; i<pColMap->nTo; i++){
    int toRec = pColMap->aToRecTo ? pColMap->aToRecTo[i] : i;
    int fromRec = pColMap->aToRecFrom ? pColMap->aToRecFrom[i] : -1;
    int fromCol = pColMap->aToColFrom ? pColMap->aToColFrom[i] : -1;
    /* VIRTUAL on either side is not a stored cell. -2 marks that. */
    if( toRec==-2 && fromRec==-2 ) continue;
    if( toRec==-2 ) continue;
    if( fromRec<0 ){
      nModified++;
      if( toRec>=0 && toRec<toRi.nField ) nDiffer++;
      continue;
    }
    if( toRec<0 ) continue;
    if( !doltliteRecordColValuesEqual(
            pFromCi, fromCol, &fromRi, pFromRec, nFromRec,
            pToCi,   i,       &toRi,   pToRec,   nToRec) ){
      nDiffer++;
      nModified++;
    }
  }

  for(i=0; i<pColMap->nFrom; i++){
    int fromRec;
    if( pColMap->aFromMatched && pColMap->aFromMatched[i] ) continue;
    fromRec = pColMap->aFromRec ? pColMap->aFromRec[i] : i;
    if( fromRec<0 || fromRec>=fromRi.nField ) continue;
    nDiffer++;
  }

  *pnDiffer = nDiffer;
  *pnModified = nModified;
  doltliteRecordInfoClear(&fromRi);
  doltliteRecordInfoClear(&toRi);
}

/* A row whose primary key covers every column stores an empty record, so its
** values must come back from the key before the sides can be compared. */
static int dsCountModifiedRow(
  sqlite3 *db,
  const ProllyDiffChange *pChange,
  const DoltliteColInfo *pFromCi,
  const DoltliteColInfo *pToCi,
  const DsColMap *pColMap,
  int *pnDiffer,
  int *pnModified
){
  const u8 *pOld = pChange->pOldVal;
  const u8 *pNew = pChange->pNewVal;
  int nOld = pChange->nOldVal;
  int nNew = pChange->nNewVal;
  u8 *pOldOwned = 0;
  u8 *pNewOwned = 0;
  int nOwned = 0;
  int rc = SQLITE_OK;

  *pnDiffer = 0;
  *pnModified = 0;
  if( nOld==0 ){
    rc = doltliteRecordFromClusteredKeyCols(db, pFromCi, pChange->pKey,
                                            pChange->nKey, &pOldOwned, &nOwned);
    if( rc==SQLITE_OK && pOldOwned ){
      pOld = pOldOwned;
      nOld = nOwned;
    }
  }
  if( rc==SQLITE_OK && nNew==0 ){
    rc = doltliteRecordFromClusteredKeyCols(db, pToCi, pChange->pKey,
                                            pChange->nKey, &pNewOwned, &nOwned);
    if( rc==SQLITE_OK && pNewOwned ){
      pNew = pNewOwned;
      nNew = nOwned;
    }
  }
  if( rc==SQLITE_OK ){
    dsCountChangedCells(pOld, nOld, pNew, nNew, pFromCi, pToCi,
                        pColMap, pnDiffer, pnModified);
  }
  sqlite3_free(pOldOwned);
  sqlite3_free(pNewOwned);
  return rc;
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

typedef struct DsFilterCtx DsFilterCtx;
struct DsFilterCtx {
  const char *zFromRef;
  const char *zToRef;
  char *zRangeFrom;
  char *zRangeTo;
  const char *zTblFilter;
  ProllyHash fromCat;
  ProllyHash toCat;
  char **azNames;
  int nNames;
  int fromIsWorking;
  int toIsWorking;
};

static void dsFilterCtxClear(DsFilterCtx *pCtx);
static int dsRefError(
  sqlite3_vtab *pVtab,
  const char *zName,
  const char *zRef,
  int rc
);

typedef DoltliteNameIndex DsNameIndex;

static void dsNameIndexClear(DsNameIndex *pIdx){
  doltliteNameIndexFree(pIdx);
}

static int dsNameIndexInit(
  DsNameIndex *pIdx,
  struct TableEntry *aCat,
  int nCat
){
  return doltliteNameIndexInit(pIdx, aCat, nCat,
                               (int)sizeof(struct TableEntry),
                               (int)offsetof(struct TableEntry, zName));
}



static struct TableEntry *dsFindTableByNameNoCase(
  struct TableEntry *aCat,
  int nCat,
  const char *zName
){
  int i;
  if( !zName ) return 0;
  for(i=0; i<nCat; i++){
    if( aCat[i].zName && sqlite3_stricmp(aCat[i].zName, zName)==0 ){
      return &aCat[i];
    }
  }
  return 0;
}

static int dsRequireRefs(sqlite3_vtab *pVtab, int idxNum, const char *zName){
  if( (idxNum & 1)!=0 ) return SQLITE_OK;
  sqlite3_free(pVtab->zErrMsg);
  pVtab->zErrMsg = sqlite3_mprintf("%s requires from_ref and to_ref", zName);
  return pVtab->zErrMsg ? SQLITE_ERROR : SQLITE_NOMEM;
}

static int dsThreeDotFrom(
  sqlite3 *db,
  sqlite3_vtab *pVtab,
  const char *zName,
  const char *zLeft,
  const char *zRight,
  char **pzFromHex
){
  ProllyHash leftHash, rightHash, ancestor;
  char zHex[PROLLY_HASH_SIZE*2+1];
  int rc;

  *pzFromHex = 0;
  rc = doltliteResolveRef(db, zLeft, &leftHash);
  if( rc!=SQLITE_OK ) return dsRefError(pVtab, zName, zLeft, rc);
  rc = doltliteResolveRef(db, zRight, &rightHash);
  if( rc!=SQLITE_OK ) return dsRefError(pVtab, zName, zRight, rc);
  if( prollyHashIsEmpty(&leftHash) || prollyHashIsEmpty(&rightHash) ){
    sqlite3_free(pVtab->zErrMsg);
    pVtab->zErrMsg = sqlite3_mprintf(
        "%s: three-dot range requires commit refs", zName);
    return pVtab->zErrMsg ? SQLITE_ERROR : SQLITE_NOMEM;
  }
  rc = doltliteFindAncestor(db, &leftHash, &rightHash, &ancestor);
  if( rc!=SQLITE_OK ) return rc;
  doltliteHashToHex(&ancestor, zHex);
  *pzFromHex = sqlite3_mprintf("%s", zHex);
  return *pzFromHex ? SQLITE_OK : SQLITE_NOMEM;
}

static int dsApplyRangeSpec(
  sqlite3 *db,
  sqlite3_vtab *pVtab,
  const char *zName,
  DsFilterCtx *pCtx
){
  char *zLeft = 0, *zRight = 0;
  int rangeType = DOLTLITE_RANGE_NONE;
  int rc;

  rc = doltliteSplitRevisionRange(pCtx->zFromRef, &zLeft, &zRight, &rangeType);
  if( rc==SQLITE_NOTFOUND ){
    sqlite3_free(zLeft);
    sqlite3_free(zRight);
    if( pCtx->zToRef ) return SQLITE_OK;
    sqlite3_free(pVtab->zErrMsg);
    pVtab->zErrMsg = sqlite3_mprintf("%s requires from_ref and to_ref", zName);
    return pVtab->zErrMsg ? SQLITE_ERROR : SQLITE_NOMEM;
  }
  if( rc!=SQLITE_OK ){
    sqlite3_free(zLeft);
    sqlite3_free(zRight);
    sqlite3_free(pVtab->zErrMsg);
    pVtab->zErrMsg = sqlite3_mprintf("%s: invalid range: %s",
                                     zName, pCtx->zFromRef);
    return rc==SQLITE_NOMEM ? rc
         : (pVtab->zErrMsg ? SQLITE_ERROR : SQLITE_NOMEM);
  }
  if( pCtx->zTblFilter ){
    sqlite3_free(zLeft);
    sqlite3_free(zRight);
    sqlite3_free(pVtab->zErrMsg);
    pVtab->zErrMsg = sqlite3_mprintf("%s: invalid arguments near '%s'",
                                     zName, pCtx->zFromRef);
    return pVtab->zErrMsg ? SQLITE_ERROR : SQLITE_NOMEM;
  }
  if( pCtx->zToRef ) pCtx->zTblFilter = pCtx->zToRef;
  if( rangeType==DOLTLITE_RANGE_THREE_DOT ){
    char *zFromHex = 0;
    rc = dsThreeDotFrom(db, pVtab, zName, zLeft, zRight, &zFromHex);
    sqlite3_free(zLeft);
    if( rc!=SQLITE_OK ){
      sqlite3_free(zRight);
      sqlite3_free(zFromHex);
      return rc;
    }
    pCtx->zRangeFrom = zFromHex;
    pCtx->zRangeTo = zRight;
  }else if( rangeType==DOLTLITE_RANGE_TWO_DOT ){
    pCtx->zRangeFrom = zLeft;
    pCtx->zRangeTo = zRight;
  }else{
    sqlite3_free(zLeft);
    sqlite3_free(zRight);
    sqlite3_free(pVtab->zErrMsg);
    pVtab->zErrMsg = sqlite3_mprintf("%s: invalid range: %s",
                                     zName, pCtx->zFromRef);
    return pVtab->zErrMsg ? SQLITE_ERROR : SQLITE_NOMEM;
  }
  pCtx->zFromRef = pCtx->zRangeFrom;
  pCtx->zToRef = pCtx->zRangeTo;
  return SQLITE_OK;
}

static int dsArgText(
  sqlite3_vtab *pVtab,
  sqlite3_value *pValue,
  const char *zName,
  const char **pzValue
){
  if( sqlite3_value_type(pValue)==SQLITE_NULL ){
    sqlite3_free(pVtab->zErrMsg);
    pVtab->zErrMsg = sqlite3_mprintf("%s: invalid argument: NULL", zName);
    return pVtab->zErrMsg ? SQLITE_ERROR : SQLITE_NOMEM;
  }
  if( doltliteValueHasNul(pValue) ){
    sqlite3_free(pVtab->zErrMsg);
    pVtab->zErrMsg = sqlite3_mprintf(
        "%s: invalid argument: contains a NUL byte", zName);
    return pVtab->zErrMsg ? SQLITE_ERROR : SQLITE_NOMEM;
  }
  *pzValue = (const char*)sqlite3_value_text(pValue);
  return *pzValue ? SQLITE_OK : SQLITE_NOMEM;
}

static int dsComputeTableStats(
  sqlite3 *db,
  const char *zFromName,
  const char *zToName,
  const ProllyHash *pFromCatHash,
  const ProllyHash *pToCatHash,
  struct TableEntry *pFromEntry,
  struct TableEntry *pToEntry,
  DsStatRow *pOut
){
  int hasFrom = 0, hasTo = 0;
  int schemaChanged = 0;
  ProllyHash fromRoot, toRoot;
  u8 fromFlags = 0, toFlags = 0;
  char *zFromSql = 0, *zToSql = 0;
  DoltliteColInfo fromCi, toCi;
  int nFromCols = 0, nToCols = 0;
  DsColMap colMap;
  DoltliteDiffLayout layout = {0};
  i64 oldCount = 0, newCount = 0;
  i64 rowsMod = 0, rowsAdd = 0, rowsDel = 0;
  i64 cellsMod = 0, cellsAdd = 0, cellsDel = 0;
  int pkChanged;
  int rc;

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
    rc = dsLoadCreateSql(db, pFromCatHash, zFromName, &zFromSql);
    if( rc!=SQLITE_OK ) return rc;
    rc = dsLoadColInfo(db, pFromCatHash, zFromName, &fromCi);
    if( rc!=SQLITE_OK ) goto done;
    /* Cell totals count every schema column, including VIRTUAL.
    ** cells_modified still skips VIRTUAL; those values are not stored. */
    nFromCols = fromCi.nCol;
  }
  if( hasTo ){
    rc = dsLoadCreateSql(db, pToCatHash, zToName, &zToSql);
    if( rc!=SQLITE_OK ) goto done;
    rc = dsLoadColInfo(db, pToCatHash, zToName, &toCi);
    if( rc!=SQLITE_OK ){
      goto done;
    }
    nToCols = toCi.nCol;
  }

  schemaChanged =
    hasFrom && hasTo &&
    strcmp(zFromSql ? zFromSql : "", zToSql ? zToSql : "")!=0;

  /* A new primary-key set is a different keyspace. Dolt does not diff the
  ** re-keyed rows; the stat row is all zeros. */
  pkChanged = 0;
  if( schemaChanged ){
    rc = dsPkSetChanged(db, zFromSql, zFromName, fromFlags,
                        zToSql, zToName, toFlags, &pkChanged);
    if( rc!=SQLITE_OK ) goto done;
  }

  if( hasFrom && hasTo ){
    rc = dsBuildColMap(&fromCi, &toCi, &colMap);
    if( rc!=SQLITE_OK ) goto done;
    if( schemaChanged && !pkChanged ){
      rc = doltliteDiffLayoutInit(&layout, &fromCi, &toCi);
      if( rc!=SQLITE_OK ) goto done;
    }
  }

  if( !pkChanged && hasFrom ){
    rc = dsCountRows(db, &fromRoot, fromFlags, &oldCount);
    if( rc!=SQLITE_OK ) goto done;
  }
  if( !pkChanged && hasTo ){
    rc = dsCountRows(db, &toRoot, toFlags, &newCount);
    if( rc!=SQLITE_OK ) goto done;
  }

  if( !pkChanged && hasFrom && hasTo
   && (layout.nSlot || prollyHashCompare(&fromRoot, &toRoot)!=0) ){
    ChunkStore *cs = doltliteGetChunkStore(db);
    ProllyCache *pCache = doltliteGetCache(db);
    ProllyDiffIter iter;
    ProllyDiffChange *pChange = 0;
    u8 ff = fromFlags ? fromFlags : toFlags;
    u8 tf = toFlags ? toFlags : fromFlags;
    int rcRow = SQLITE_OK;
    if( !cs || !pCache ){
      rc = SQLITE_ERROR;
      goto done;
    }
    rc = prollyDiffIterOpenCompare(&iter, cs, pCache, &fromRoot, &toRoot,
          ff, tf, layout.nSlot ? doltliteDiffRecordsEqual : 0, &layout);
    if( rc!=SQLITE_OK ){
      prollyDiffIterClose(&iter);
      goto done;
    }
    while( (rc = prollyDiffIterStep(&iter, &pChange))==SQLITE_ROW && pChange ){
      switch( pChange->type ){
        case PROLLY_DIFF_ADD:
          rowsAdd++;
          break;
        case PROLLY_DIFF_DELETE:
          rowsDel++;
          break;
        case PROLLY_DIFF_MODIFY: {
          int nDiffer = 0, nModified = 0;
          rcRow = dsCountModifiedRow(db, pChange, &fromCi, &toCi,
                                     &colMap, &nDiffer, &nModified);
          if( rcRow==SQLITE_OK && nDiffer>0 ){
            rowsMod++;
            cellsMod += nModified;
          }
          break;
        }
      }
      if( rcRow!=SQLITE_OK ) break;
    }
    prollyDiffIterClose(&iter);
    if( rcRow!=SQLITE_OK ){
      rc = rcRow;
      goto done;
    }
    if( rc!=SQLITE_DONE && rc!=SQLITE_ROW ) goto done;
    rc = SQLITE_OK;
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
      && dsInPlaceColumnChange(&fromCi, &toCi);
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
  sqlite3_free(zFromSql);
  sqlite3_free(zToSql);
  doltliteFreeColInfo(&fromCi);
  doltliteFreeColInfo(&toCi);
  dsFreeColMap(&colMap);
  doltliteDiffLayoutClear(&layout);
  return rc;
}

typedef struct DstVtab DstVtab;
struct DstVtab {
  sqlite3_vtab base;
  sqlite3 *db;
};

typedef struct DstCursor DstCursor;
struct DstCursor {
  sqlite3_vtab_cursor base;
  DsFilterCtx fctx;
  struct TableEntry *aFromCat;
  struct TableEntry *aToCat;
  int nFromCat;
  int nToCat;
  SchemaEntry *aFromSchema;
  SchemaEntry *aToSchema;
  int nFromSchema;
  int nToSchema;
  SchemaEntry *aFromVtab;
  SchemaEntry *aToVtab;
  int nFromVtab;
  int nToVtab;
  DsNameIndex fromIdx;
  DsNameIndex toIdx;
  DsStatRow row;
  int iName;
  int hasRow;
  sqlite3_int64 iRowid;
};

static const char *dstSchema =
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
  ")";

#define DST_COL_FROM_REF 12
#define DST_COL_TO_REF   13
#define DST_COL_TBL      14

static void dstClearRow(DstCursor *c){
  sqlite3_free(c->row.zTableName);
  memset(&c->row, 0, sizeof(c->row));
}

static void dstCursorReset(DstCursor *c){
  dstClearRow(c);
  dsNameIndexClear(&c->fromIdx);
  dsNameIndexClear(&c->toIdx);
  doltliteFreeCatalog(c->aFromCat, c->nFromCat);
  doltliteFreeCatalog(c->aToCat, c->nToCat);
  sqlite3_free(c->aFromVtab);
  sqlite3_free(c->aToVtab);
  freeSchemaEntries(c->aFromSchema, c->nFromSchema);
  freeSchemaEntries(c->aToSchema, c->nToSchema);
  dsFilterCtxClear(&c->fctx);
  c->aFromCat = 0;
  c->aToCat = 0;
  c->nFromCat = 0;
  c->nToCat = 0;
  c->aFromSchema = 0;
  c->aToSchema = 0;
  c->nFromSchema = 0;
  c->nToSchema = 0;
  c->aFromVtab = 0;
  c->aToVtab = 0;
  c->nFromVtab = 0;
  c->nToVtab = 0;
  c->iName = 0;
  c->hasRow = 0;
  c->iRowid = 0;
}

static int dstConnect(sqlite3 *db, void *pAux, int argc,
    const char *const*argv, sqlite3_vtab **ppVtab, char **pzErr){
  DstVtab *v; int rc;
  (void)pAux; (void)argc; (void)argv; (void)pzErr;
  rc = doltliteVtabConnectSimple(db, dstSchema, sizeof(*v), ppVtab);
  if( rc!=SQLITE_OK ) return rc;
  v = (DstVtab*)*ppVtab;
  v->db = db;
  return SQLITE_OK;
}

static int dstBestIndex(sqlite3_vtab *pVtab, sqlite3_index_info *pInfo){
  (void)pVtab;
  return doltliteBestIndexRefs(pInfo, DST_COL_FROM_REF, DST_COL_TO_REF,
                               DST_COL_TBL);
}

static int dstOpen(sqlite3_vtab *v, sqlite3_vtab_cursor **pp){
  (void)v;
  return doltliteVtabOpenCursor(pp, sizeof(DstCursor));
}

static int dstClose(sqlite3_vtab_cursor *cur){
  DstCursor *c = (DstCursor*)cur;
  dstCursorReset(c);
  sqlite3_free(c);
  return SQLITE_OK;
}

static int dsNameInList(char **az, int n, const char *zName){
  int i;
  for(i=0; i<n; i++){
    if( az[i] && sqlite3_stricmp(az[i], zName)==0 ) return 1;
  }
  return 0;
}

static int dsAppendName(char ***paz, int *pn, int *pAlloc, const char *zName){
  if( *pn>=*pAlloc ){
    int newAlloc = *pAlloc ? *pAlloc*2 : 8;
    char **aNew = sqlite3_realloc(*paz, newAlloc*(int)sizeof(char*));
    if( !aNew ) return SQLITE_NOMEM;
    *paz = aNew;
    *pAlloc = newAlloc;
  }
  (*paz)[*pn] = sqlite3_mprintf("%s", zName);
  if( !(*paz)[*pn] ) return SQLITE_NOMEM;
  (*pn)++;
  return SQLITE_OK;
}

static int dsAppendTableNames(
  sqlite3 *db,
  struct TableEntry *aCat, int nCat,
  const SchemaEntry *aSchema, int nSchema,
  const DsNameIndex *pSkip,
  const SchemaEntry *aSkipSchema, int nSkipSchema,
  char ***paz, int *pn, int *pAlloc
){
  int i, rc;
  for(i=0; i<nCat; i++){
    const char *zName = aCat[i].zName;
    if( !zName || aCat[i].iTable==1 ) continue;
    if( doltliteFindShadowOwner(db, aSchema, nSchema, zName) ) continue;
    if( pSkip ){
      struct TableEntry *pPrev = addNameIndexFind(pSkip, zName);
      if( pPrev
       && !doltliteFindShadowOwner(db, aSkipSchema, nSkipSchema, pPrev->zName) ){
        continue;
      }
    }
    rc = dsAppendName(paz, pn, pAlloc, zName);
    if( rc!=SQLITE_OK ) return rc;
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
    if( dsNameInList(*paz, *pn, aSchema[i].zName) ) continue;
    rc = dsAppendName(paz, pn, pAlloc, aSchema[i].zName);
    if( rc!=SQLITE_OK ) return rc;
  }
  return SQLITE_OK;
}

#define DS_SCHEMAS_NCOL 5

static int dsIsSchemasName(const char *z){
  return z && sqlite3_stricmp(z, "dolt_schemas")==0;
}

static void dsMasterRoots(
  struct TableEntry *aFrom, int nFrom,
  struct TableEntry *aTo, int nTo,
  const ProllyHash **ppOld, u8 *pOldFlags,
  const ProllyHash **ppNew, u8 *pNewFlags
){
  static const ProllyHash empty;
  struct TableEntry *pOld;
  struct TableEntry *pNew;
  pOld = doltliteFindTableByNumber(aFrom, nFrom, 1);
  pNew = doltliteFindTableByNumber(aTo, nTo, 1);
  *ppOld = pOld ? &pOld->root : &empty;
  *ppNew = pNew ? &pNew->root : &empty;
  *pOldFlags = pOld ? pOld->flags : (pNew ? pNew->flags : 0);
  *pNewFlags = pNew ? pNew->flags : (pOld ? pOld->flags : 0);
}

static int dsCollectTableNames(
  sqlite3 *db,
  const ProllyHash *pFromCat,
  const ProllyHash *pToCat,
  char ***pazOut, int *pnOut
){
  ChunkStore *cs = doltliteGetChunkStore(db);
  ProllyCache *pCache = doltliteGetCache(db);
  struct TableEntry *aFrom = 0, *aTo = 0;
  int nFrom = 0, nTo = 0;
  SchemaEntry *aFromSchema = 0, *aToSchema = 0;
  int nFromSchema = 0, nToSchema = 0;
  SchemaEntry *aFromVtab = 0, *aToVtab = 0;
  int nFromVtab = 0, nToVtab = 0;
  DsNameIndex fromIdx;
  char **az = 0;
  int n = 0, alloc = 0;
  int rc, j;

  memset(&fromIdx, 0, sizeof(fromIdx));
  *pazOut = 0;
  *pnOut = 0;

  rc = doltliteLoadCatalog(db, pFromCat, &aFrom, &nFrom, 0);
  if( rc!=SQLITE_OK ) return rc;
  rc = doltliteLoadCatalog(db, pToCat, &aTo, &nTo, 0);
  if( rc!=SQLITE_OK ){
    doltliteFreeCatalog(aFrom, nFrom);
    return rc;
  }
  if( cs && pCache ){
    rc = loadSchemaFromCatalog(db, cs, pCache, pFromCat,
                               &aFromSchema, &nFromSchema);
    if( rc!=SQLITE_OK ) goto fail;
    rc = loadSchemaFromCatalog(db, cs, pCache, pToCat,
                               &aToSchema, &nToSchema);
    if( rc!=SQLITE_OK ) goto fail;
  }
  rc = doltliteSchemaVtabView(aFromSchema, nFromSchema, &aFromVtab, &nFromVtab);
  if( rc!=SQLITE_OK ) goto fail;
  rc = doltliteSchemaVtabView(aToSchema, nToSchema, &aToVtab, &nToVtab);
  if( rc!=SQLITE_OK ) goto fail;

  rc = dsNameIndexInit(&fromIdx, aFrom, nFrom);
  if( rc!=SQLITE_OK ) goto fail;
  rc = dsAppendTableNames(db, aFrom, nFrom, aFromVtab, nFromVtab,
                          0, 0, 0, &az, &n, &alloc);
  if( rc==SQLITE_OK ){
    rc = dsAppendTableNames(db, aTo, nTo, aToVtab, nToVtab,
                            &fromIdx, aFromVtab, nFromVtab,
                            &az, &n, &alloc);
  }
  if( rc==SQLITE_OK ){
    rc = dsAppendVtabNames(aFromVtab, nFromVtab, &az, &n, &alloc);
  }
  if( rc==SQLITE_OK ){
    rc = dsAppendVtabNames(aToVtab, nToVtab, &az, &n, &alloc);
  }
  if( rc==SQLITE_OK ){
    const ProllyHash *pOldRoot;
    const ProllyHash *pNewRoot;
    u8 oldFlags = 0, newFlags = 0;
    int nOld = 0, nNew = 0, nAdd = 0, nDel = 0, nMod = 0;
    dsMasterRoots(aFrom, nFrom, aTo, nTo,
                  &pOldRoot, &oldFlags, &pNewRoot, &newFlags);
    rc = doltliteSchemasRowDiff(db, pOldRoot, oldFlags, pNewRoot, newFlags,
                                &nOld, &nNew, &nAdd, &nDel, &nMod);
    if( rc==SQLITE_OK && (nAdd || nDel || nMod) ){
      rc = dsAppendName(&az, &n, &alloc, "dolt_schemas");
    }
  }
  if( rc!=SQLITE_OK ) goto fail;

  sqlite3_free(aFromVtab);
  sqlite3_free(aToVtab);
  freeSchemaEntries(aFromSchema, nFromSchema);
  freeSchemaEntries(aToSchema, nToSchema);
  dsNameIndexClear(&fromIdx);
  doltliteFreeCatalog(aFrom, nFrom);
  doltliteFreeCatalog(aTo, nTo);
  *pazOut = az;
  *pnOut = n;
  return SQLITE_OK;

fail:
  for(j=0; j<n; j++) sqlite3_free(az[j]);
  sqlite3_free(az);
  sqlite3_free(aFromVtab);
  sqlite3_free(aToVtab);
  freeSchemaEntries(aFromSchema, nFromSchema);
  freeSchemaEntries(aToSchema, nToSchema);
  dsNameIndexClear(&fromIdx);
  doltliteFreeCatalog(aFrom, nFrom);
  doltliteFreeCatalog(aTo, nTo);
  return rc;
}

static void dsFilterCtxClear(DsFilterCtx *pCtx){
  sqlite3_free(pCtx->zRangeFrom);
  sqlite3_free(pCtx->zRangeTo);
  doltliteFreeStringArray(pCtx->azNames, pCtx->nNames);
  memset(pCtx, 0, sizeof(*pCtx));
}

static int dsRefError(
  sqlite3_vtab *pVtab,
  const char *zName,
  const char *zRef,
  int rc
){
  const char *zKind;
  if( rc!=SQLITE_NOTFOUND && rc!=SQLITE_ERROR ) return rc;
  zKind = rc==SQLITE_NOTFOUND ? "ref not found" : "invalid ref";
  sqlite3_free(pVtab->zErrMsg);
  pVtab->zErrMsg = sqlite3_mprintf(
      "%s: %s: %s", zName, zKind, zRef ? zRef : "");
  return pVtab->zErrMsg ? SQLITE_ERROR : SQLITE_NOMEM;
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
  int rc;
  int argIdx = 0;

  memset(pCtx, 0, sizeof(*pCtx));
  rc = dsRequireRefs(pVtab, idxNum, zName);
  if( rc!=SQLITE_OK ) return rc;

  if( (idxNum & 1) && argIdx<argc ){
    rc = dsArgText(pVtab, argv[argIdx++], zName, &pCtx->zFromRef);
    if( rc!=SQLITE_OK ) return rc;
  }
  if( (idxNum & 2) && argIdx<argc ){
    rc = dsArgText(pVtab, argv[argIdx++], zName, &pCtx->zToRef);
    if( rc!=SQLITE_OK ) return rc;
  }
  if( (idxNum & 4) && argIdx<argc ){
    rc = dsArgText(pVtab, argv[argIdx++], zName, &pCtx->zTblFilter);
    if( rc!=SQLITE_OK ) return rc;
  }

  rc = dsApplyRangeSpec(db, pVtab, zName, pCtx);
  if( rc!=SQLITE_OK ) return rc;

  pCtx->fromIsWorking = doltliteRefIsWorking(pCtx->zFromRef);
  pCtx->toIsWorking = doltliteRefIsWorking(pCtx->zToRef);

  rc = doltliteResolveCatalogHashForRef(db, pCtx->zFromRef, &pCtx->fromCat);
  if( rc!=SQLITE_OK ) return dsRefError(
      pVtab, zName, pCtx->zFromRef, rc);
  rc = doltliteResolveCatalogHashForRef(db, pCtx->zToRef, &pCtx->toCat);
  if( rc!=SQLITE_OK ) return dsRefError(
      pVtab, zName, pCtx->zToRef, rc);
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
  return dsCollectTableNames(db, &pCtx->fromCat, &pCtx->toCat,
                             &pCtx->azNames, &pCtx->nNames);
}

static int dsTableNameMatchesFilter(const DsFilterCtx *pCtx, const char *zName){
  return !pCtx->zTblFilter
      || sqlite3_stricmp(zName, pCtx->zTblFilter)==0;
}

/* iTable is sorted-name numbering, so a dropped table and an unrelated new
** one collide on it whenever the drop shifts the order. Pair renames the way
** dolt_status does: by content, and only when the pairing is unique. */
static struct TableEntry *dsRenamePartner(
  sqlite3 *db,
  struct TableEntry *aFrom, int nFrom,
  struct TableEntry *aTo, int nTo,
  const struct TableEntry *pRef,
  int bRefIsFrom,
  int *pRc
){
  struct TableEntry *pMate = 0;
  struct TableEntry *pBack = 0;
  *pRc = SQLITE_OK;
  if( !pRef ) return 0;
  *pRc = doltliteCatalogRenameMate(db, aFrom, nFrom, aFrom, nFrom, aTo, nTo,
                                   pRef, bRefIsFrom, &pMate);
  if( *pRc!=SQLITE_OK || !pMate ) return 0;
  /* Two dropped tables can both match one new table by content. Require the
  ** pairing to be mutual so only the table the new one actually came from
  ** claims it; dolt_status gets the same effect from its handled bookkeeping. */
  *pRc = doltliteCatalogRenameMate(db, aFrom, nFrom, aFrom, nFrom, aTo, nTo,
                                   pMate, !bRefIsFrom, &pBack);
  if( *pRc!=SQLITE_OK ) return 0;
  return pBack==pRef ? pMate : 0;
}

/* A filter names one side of a rename; pair it with the other, as the
** unfiltered walk does from the old name. */
static int dsFilterPairRename(
  sqlite3 *db,
  struct TableEntry *aFrom, int nFrom,
  struct TableEntry *aTo, int nTo,
  struct TableEntry **ppFrom,
  struct TableEntry **ppTo
){
  int rc = SQLITE_OK;
  if( *ppFrom && !*ppTo ){
    *ppTo = dsRenamePartner(db, aFrom, nFrom, aTo, nTo, *ppFrom, 1, &rc);
  }else if( !*ppFrom && *ppTo ){
    *ppFrom = dsRenamePartner(db, aFrom, nFrom, aTo, nTo, *ppTo, 0, &rc);
  }
  return rc;
}

static int dstFillSchemasStat(DstCursor *c, sqlite3 *db){
  const ProllyHash *pOldRoot;
  const ProllyHash *pNewRoot;
  u8 oldFlags = 0, newFlags = 0;
  int nOld = 0, nNew = 0, nAdd = 0, nDel = 0, nMod = 0;
  int rc;

  dsMasterRoots(c->aFromCat, c->nFromCat, c->aToCat, c->nToCat,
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

static int dstFillVtabStat(
  DstCursor *c,
  sqlite3 *db,
  const SchemaEntry *pFromVtab,
  const SchemaEntry *pToVtab
){
  DsFilterCtx *pCtx = &c->fctx;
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
    doltliteVtabCompareShadows(db, pFromVtab, c->aFromCat, c->nFromCat,
                               pToVtab, c->aToCat, c->nToCat,
                               &dataChanged, &schemaChanged);
    if( !dataChanged && !schemaChanged ) return SQLITE_OK;
  }

  if( pFromVtab ){
    for(i=0; i<c->nFromCat; i++){
      const char *zS = c->aFromCat[i].zName;
      if( c->aFromCat[i].iTable<=1 || !zS ) continue;
      if( !doltliteVtabShadowNameMatch(db, pFromVtab, zS) ) continue;
      if( !dsNameInList(azShadows, nShadows, zS) ){
        rc = dsAppendName(&azShadows, &nShadows, &nAlloc, zS);
        if( rc!=SQLITE_OK ) goto vtab_stat_done;
      }
    }
  }
  if( pToVtab ){
    for(i=0; i<c->nToCat; i++){
      const char *zS = c->aToCat[i].zName;
      if( c->aToCat[i].iTable<=1 || !zS ) continue;
      if( !doltliteVtabShadowNameMatch(db, pToVtab, zS) ) continue;
      if( !dsNameInList(azShadows, nShadows, zS) ){
        rc = dsAppendName(&azShadows, &nShadows, &nAlloc, zS);
        if( rc!=SQLITE_OK ) goto vtab_stat_done;
      }
    }
  }

  for(i=0; i<nShadows; i++){
    const char *zS = azShadows[i];
    struct TableEntry *pF = pFromVtab
        ? dsFindTableByNameNoCase(c->aFromCat, c->nFromCat, zS) : 0;
    struct TableEntry *pT = pToVtab
        ? dsFindTableByNameNoCase(c->aToCat, c->nToCat, zS) : 0;
    DsStatRow sub;
    if( pF && !doltliteVtabShadowNameMatch(db, pFromVtab, pF->zName) ) pF = 0;
    if( pT && !doltliteVtabShadowNameMatch(db, pToVtab, pT->zName) ) pT = 0;
    if( !pF && !pT ) continue;
    rc = dsComputeTableStats(db, pF ? pF->zName : zS, pT ? pT->zName : zS,
                             &pCtx->fromCat, &pCtx->toCat, pF, pT, &sub);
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
    DsStatRow row;

    if( !dsTableNameMatchesFilter(pCtx, zName) ) continue;
    if( dsIsSchemasName(zName) ){
      rc = dstFillSchemasStat(c, db);
      if( rc!=SQLITE_OK ) return rc;
      if( c->hasRow ) return SQLITE_OK;
      continue;
    }

    pFromVtab = doltliteFindVtabSchemaByName(c->aFromVtab, c->nFromVtab,
                                             zName);
    pToVtab = doltliteFindVtabSchemaByName(c->aToVtab, c->nToVtab, zName);
    if( pFromVtab || pToVtab ){
      rc = dstFillVtabStat(c, db, pFromVtab, pToVtab);
      if( rc!=SQLITE_OK ) return rc;
      if( c->hasRow ) return SQLITE_OK;
      continue;
    }

    if( pCtx->zTblFilter ){
      pFromEntry = dsFindTableByNameNoCase(c->aFromCat, c->nFromCat, zName);
      pToEntry = dsFindTableByNameNoCase(c->aToCat, c->nToCat, zName);
      if( pFromEntry
       && doltliteFindShadowOwner(db, c->aFromVtab, c->nFromVtab,
                                  pFromEntry->zName) ){
        pFromEntry = 0;
      }
      if( pToEntry
       && doltliteFindShadowOwner(db, c->aToVtab, c->nToVtab,
                                  pToEntry->zName) ){
        pToEntry = 0;
      }
      rc = dsFilterPairRename(db, c->aFromCat, c->nFromCat,
                              c->aToCat, c->nToCat, &pFromEntry, &pToEntry);
      if( rc!=SQLITE_OK ) return rc;
      if( pFromEntry ) zFromName = pFromEntry->zName;
      if( pToEntry ) zToName = pToEntry->zName;
    }else{
      pFromEntry = addNameIndexFind(&c->fromIdx, zName);
      pToEntry = addNameIndexFind(&c->toIdx, zName);
      if( pFromEntry
       && doltliteFindShadowOwner(db, c->aFromVtab, c->nFromVtab,
                                  pFromEntry->zName) ){
        pFromEntry = 0;
      }
      if( pToEntry
       && doltliteFindShadowOwner(db, c->aToVtab, c->nToVtab,
                                  pToEntry->zName) ){
        pToEntry = 0;
      }
      if( pFromEntry && !pToEntry ){
        struct TableEntry *pRen =
            dsRenamePartner(db, c->aFromCat, c->nFromCat,
                            c->aToCat, c->nToCat, pFromEntry, 1, &rc);
        if( rc!=SQLITE_OK ) return rc;
        if( pRen
         && !doltliteFindShadowOwner(db, c->aToVtab, c->nToVtab,
                                     pRen->zName) ){
          rc = dsComputeTableStats(db, zName, pRen->zName,
                                   &pCtx->fromCat, &pCtx->toCat,
                                   pFromEntry, pRen, &row);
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
      }else if( !pFromEntry && pToEntry ){
        struct TableEntry *pRen =
            dsRenamePartner(db, c->aFromCat, c->nFromCat,
                            c->aToCat, c->nToCat, pToEntry, 0, &rc);
        if( rc!=SQLITE_OK ) return rc;
        if( pRen
         && !doltliteFindShadowOwner(db, c->aFromVtab, c->nFromVtab,
                                     pRen->zName) ){
          continue;
        }
      }
    }
    if( pFromEntry && pToEntry
     && prollyHashCompare(&pFromEntry->root, &pToEntry->root)==0
     && prollyHashCompare(&pFromEntry->schemaHash, &pToEntry->schemaHash)==0 ){
      continue;
    }
    rc = dsComputeTableStats(db, zFromName, zToName,
                             &pCtx->fromCat, &pCtx->toCat,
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

static int dstFilter(sqlite3_vtab_cursor *cur,
    int idxNum, const char *idxStr, int argc, sqlite3_value **argv){
  DstCursor *c = (DstCursor*)cur;
  DstVtab *v = (DstVtab*)cur->pVtab;
  sqlite3 *db = v->db;
  int rc;
  (void)idxStr;

  dstCursorReset(c);

  rc = dsFilterInit(db, &v->base, idxNum, argc, argv, "dolt_diff_stat",
                    &c->fctx);
  if( rc!=SQLITE_OK ){
    dstCursorReset(c);
    return rc;
  }
  rc = doltliteLoadCatalog(db, &c->fctx.fromCat, &c->aFromCat, &c->nFromCat, 0);
  if( rc!=SQLITE_OK ) goto done;
  rc = doltliteLoadCatalog(db, &c->fctx.toCat, &c->aToCat, &c->nToCat, 0);
  if( rc!=SQLITE_OK ) goto done;
  {
    ChunkStore *cs = doltliteGetChunkStore(db);
    ProllyCache *pCache = doltliteGetCache(db);
    if( cs && pCache ){
      rc = loadSchemaFromCatalog(db, cs, pCache, &c->fctx.fromCat,
                                 &c->aFromSchema, &c->nFromSchema);
      if( rc!=SQLITE_OK ) goto done;
      rc = loadSchemaFromCatalog(db, cs, pCache, &c->fctx.toCat,
                                 &c->aToSchema, &c->nToSchema);
      if( rc!=SQLITE_OK ) goto done;
    }
  }
  rc = doltliteSchemaVtabView(c->aFromSchema, c->nFromSchema,
                              &c->aFromVtab, &c->nFromVtab);
  if( rc!=SQLITE_OK ) goto done;
  rc = doltliteSchemaVtabView(c->aToSchema, c->nToSchema,
                              &c->aToVtab, &c->nToVtab);
  if( rc!=SQLITE_OK ) goto done;
  /* Table filter must name a table on at least one side; else "table not found". */
  if( c->fctx.zTblFilter && !dsIsSchemasName(c->fctx.zTblFilter) ){
    struct TableEntry *pF = dsFindTableByNameNoCase(c->aFromCat, c->nFromCat,
                                                    c->fctx.zTblFilter);
    struct TableEntry *pT = dsFindTableByNameNoCase(c->aToCat, c->nToCat,
                                                    c->fctx.zTblFilter);
    int bHasFrom = pF
        && !doltliteFindShadowOwner(db, c->aFromVtab, c->nFromVtab,
                                    pF->zName);
    int bHasTo = pT
        && !doltliteFindShadowOwner(db, c->aToVtab, c->nToVtab,
                                    pT->zName);
    int bHasVtab =
        doltliteFindVtabSchemaByName(c->aFromVtab, c->nFromVtab,
                                     c->fctx.zTblFilter)!=0
        || doltliteFindVtabSchemaByName(c->aToVtab, c->nToVtab,
                                        c->fctx.zTblFilter)!=0;
    if( !bHasFrom && !bHasTo && !bHasVtab ){
      sqlite3_free(v->base.zErrMsg);
      v->base.zErrMsg = sqlite3_mprintf("table not found: %s",
                                        c->fctx.zTblFilter);
      rc = v->base.zErrMsg ? SQLITE_ERROR : SQLITE_NOMEM;
      goto done;
    }
  }
  if( !c->fctx.zTblFilter ){
    rc = dsNameIndexInit(&c->fromIdx, c->aFromCat, c->nFromCat);
    if( rc!=SQLITE_OK ) goto done;
    rc = dsNameIndexInit(&c->toIdx, c->aToCat, c->nToCat);
    if( rc!=SQLITE_OK ) goto done;
  }

  rc = dstAdvance(c, db);

done:
  if( rc!=SQLITE_OK ) dstCursorReset(c);
  return rc;
}

static int dstNext(sqlite3_vtab_cursor *cur){
  DstCursor *c = (DstCursor*)cur;
  DstVtab *v = (DstVtab*)cur->pVtab;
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
  0, 0, dstConnect, dstBestIndex, doltliteVtabDisconnect, 0,
  dstOpen, dstClose, dstFilter, dstNext, dstEof,
  dstColumn, dstRowid,
  0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0
};

typedef struct DssVtab DssVtab;
struct DssVtab {
  sqlite3_vtab base;
  sqlite3 *db;
};

typedef struct DssCursor DssCursor;
struct DssCursor {
  sqlite3_vtab_cursor base;
  DsFilterCtx fctx;
  struct TableEntry *aFromCat;
  struct TableEntry *aToCat;
  int nFromCat;
  int nToCat;
  DsNameIndex fromIdx;
  DsNameIndex toIdx;
  SchemaEntry *aFromSchema;
  SchemaEntry *aToSchema;
  int nFromSchema;
  int nToSchema;
  SchemaEntry *aFromVtab;
  SchemaEntry *aToVtab;
  int nFromVtab;
  int nToVtab;
  struct TableEntry *aStagedCat;
  int nStagedCat;
  SchemaEntry *aStagedSchema;
  int nStagedSchema;
  SchemaEntry *aStagedVtab;
  int nStagedVtab;
  DsSummaryRow row;
  int iName;
  int hasRow;
  sqlite3_int64 iRowid;
};

static const char *dssSchema =
  "CREATE TABLE x("
  "  from_table_name TEXT,"
  "  to_table_name   TEXT,"
  "  diff_type       TEXT,"
  "  data_change     INTEGER,"
  "  schema_change   INTEGER,"
  "  from_ref        TEXT HIDDEN,"
  "  to_ref          TEXT HIDDEN,"
  "  tbl             TEXT HIDDEN"
  ")";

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
  dsNameIndexClear(&c->fromIdx);
  dsNameIndexClear(&c->toIdx);
  doltliteFreeCatalog(c->aFromCat, c->nFromCat);
  doltliteFreeCatalog(c->aToCat, c->nToCat);
  sqlite3_free(c->aFromVtab);
  sqlite3_free(c->aToVtab);
  freeSchemaEntries(c->aFromSchema, c->nFromSchema);
  freeSchemaEntries(c->aToSchema, c->nToSchema);
  doltliteFreeCatalog(c->aStagedCat, c->nStagedCat);
  sqlite3_free(c->aStagedVtab);
  freeSchemaEntries(c->aStagedSchema, c->nStagedSchema);
  dsFilterCtxClear(&c->fctx);
  c->aFromCat = 0;
  c->aToCat = 0;
  c->nFromCat = 0;
  c->nToCat = 0;
  c->aFromSchema = 0;
  c->aToSchema = 0;
  c->nFromSchema = 0;
  c->nToSchema = 0;
  c->aFromVtab = 0;
  c->aToVtab = 0;
  c->nFromVtab = 0;
  c->nToVtab = 0;
  c->aStagedCat = 0;
  c->nStagedCat = 0;
  c->aStagedSchema = 0;
  c->nStagedSchema = 0;
  c->aStagedVtab = 0;
  c->nStagedVtab = 0;
  c->iName = 0;
  c->hasRow = 0;
  c->iRowid = 0;
}

static int dssConnect(sqlite3 *db, void *pAux, int argc,
    const char *const*argv, sqlite3_vtab **ppVtab, char **pzErr){
  DssVtab *v; int rc;
  (void)pAux; (void)argc; (void)argv; (void)pzErr;
  rc = doltliteVtabConnectSimple(db, dssSchema, sizeof(*v), ppVtab);
  if( rc!=SQLITE_OK ) return rc;
  v = (DssVtab*)*ppVtab;
  v->db = db;
  return SQLITE_OK;
}

static int dssBestIndex(sqlite3_vtab *pVtab, sqlite3_index_info *pInfo){
  (void)pVtab;
  return doltliteBestIndexRefs(pInfo, DSS_COL_FROM_REF, DSS_COL_TO_REF,
                               DSS_COL_TBL);
}

static int dssOpen(sqlite3_vtab *v, sqlite3_vtab_cursor **pp){
  (void)v;
  return doltliteVtabOpenCursor(pp, sizeof(DssCursor));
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
  const DsFilterCtx *pCtx,
  const char *zTableName,
  struct TableEntry *pFromEntry,
  struct TableEntry *pToEntry,
  int *pChanged
){
  DoltliteColInfo fromCi, toCi;
  DsColMap colMap;
  DoltliteDiffLayout layout = {0};
  ChunkStore *cs = doltliteGetChunkStore(db);
  ProllyCache *pCache = doltliteGetCache(db);
  ProllyDiffIter iter;
  ProllyDiffChange *pChange = 0;
  int changed = 0;
  int iterOpen = 0;
  int rc;

  memset(&fromCi, 0, sizeof(fromCi));
  memset(&toCi, 0, sizeof(toCi));
  memset(&colMap, 0, sizeof(colMap));
  *pChanged = 1;
  if( !cs || !pCache ) return SQLITE_OK;

  rc = dsLoadColInfo(db, &pCtx->fromCat, zTableName, &fromCi);
  if( rc!=SQLITE_OK ) goto done;
  rc = dsLoadColInfo(db, &pCtx->toCat, zTableName, &toCi);
  if( rc!=SQLITE_OK ) goto done;
  rc = dsBuildColMap(&fromCi, &toCi, &colMap);
  if( rc!=SQLITE_OK ) goto done;
  if( prollyHashCompare(&pFromEntry->schemaHash, &pToEntry->schemaHash)!=0 ){
    rc = doltliteDiffLayoutInit(&layout, &fromCi, &toCi);
    if( rc!=SQLITE_OK ) goto done;
  }

  rc = prollyDiffIterOpenCompare(&iter, cs, pCache, &pFromEntry->root,
                          &pToEntry->root,
                          pFromEntry->flags ? pFromEntry->flags
                                            : pToEntry->flags,
                          pToEntry->flags ? pToEntry->flags
                                          : pFromEntry->flags,
                          layout.nSlot ? doltliteDiffRecordsEqual : 0, &layout);
  iterOpen = 1;
  if( rc!=SQLITE_OK ) goto done;

  while( (rc = prollyDiffIterStep(&iter, &pChange))==SQLITE_ROW && pChange ){
    int nDiffer = 0, nModified = 0;
    if( pChange->type!=PROLLY_DIFF_MODIFY ){
      changed = 1;
      break;
    }
    rc = dsCountModifiedRow(db, pChange, &fromCi, &toCi,
                            &colMap, &nDiffer, &nModified);
    if( rc!=SQLITE_OK ) goto done;
    if( nDiffer>0 ){
      changed = 1;
      break;
    }
  }
  if( rc==SQLITE_ROW || rc==SQLITE_DONE ) rc = SQLITE_OK;
  if( rc==SQLITE_OK ) *pChanged = changed;

done:
  if( iterOpen ) prollyDiffIterClose(&iter);
  doltliteFreeColInfo(&fromCi);
  doltliteFreeColInfo(&toCi);
  dsFreeColMap(&colMap);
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
  int dataChange;
  int schemaChange;
  const char *zDiffType;

  if( !pFromEntry && !pToEntry ) return SQLITE_OK;

  if( pFromEntry && pToEntry ){
    int rootsDiffer = prollyHashCompare(&pFromEntry->root, &pToEntry->root)!=0;
    int tableSchemaChanged = prollyHashCompare(&pFromEntry->schemaHash,
                                               &pToEntry->schemaHash)!=0;
    int schemasDiffer = tableSchemaChanged;
    /* Index catalog rows are not in schemaHash; CREATE/DROP INDEX is still
    ** a schema change on the parent table. */
    if( !schemasDiffer
     && doltliteIndexSchemaRowsDifferForTable(
          c->aFromSchema, c->nFromSchema,
          c->aToSchema, c->nToSchema, zTableName) ){
      schemasDiffer = 1;
    }
    if( !rootsDiffer && !schemasDiffer ) return SQLITE_OK;
    if( schemasDiffer ){
      char *zFromSql;
      char *zToSql;
      int pkChanged;

      zFromSql = 0;
      zToSql = 0;
      pkChanged = 0;
      rc = dsLoadCreateSql(db, &c->fctx.fromCat, pFromEntry->zName, &zFromSql);
      if( rc==SQLITE_OK ){
        rc = dsLoadCreateSql(db, &c->fctx.toCat, pToEntry->zName, &zToSql);
      }
      if( rc==SQLITE_OK ){
        rc = dsPkSetChanged(db, zFromSql, pFromEntry->zName, pFromEntry->flags,
                            zToSql, pToEntry->zName, pToEntry->flags,
                            &pkChanged);
      }
      sqlite3_free(zFromSql);
      sqlite3_free(zToSql);
      if( rc!=SQLITE_OK ) return rc;
      if( pkChanged ){
        /* Unfiltered summary skips the table. Naming it is an error. */
        if( c->fctx.zTblFilter ){
          sqlite3_free(c->base.pVtab->zErrMsg);
          c->base.pVtab->zErrMsg = sqlite3_mprintf(
              "failed to compute diff summary for table %s: "
              "primary key set changed",
              zTableName);
          return c->base.pVtab->zErrMsg ? SQLITE_ERROR : SQLITE_NOMEM;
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

  if( pToEntry ){
    rc = dsCountRows(db, &pToEntry->root, pToEntry->flags, &rowCount);
    if( rc!=SQLITE_OK ) return rc;
    dataChange = rowCount > 0;
    schemaChange = 1;
    zDiffType = "added";
    return dssSetRow(c, "", zTableName, zDiffType, dataChange, schemaChange);
  }

  rc = dsCountRows(db, &pFromEntry->root, pFromEntry->flags, &rowCount);
  if( rc!=SQLITE_OK ) return rc;
  dataChange = rowCount > 0;
  schemaChange = 1;
  zDiffType = "dropped";
  return dssSetRow(c, zTableName, "", zDiffType, dataChange, schemaChange);
}

static int dssVtabShadowsHaveRows(
  sqlite3 *db,
  const SchemaEntry *pVtab,
  struct TableEntry *aCat,
  int nCat,
  int *pHasRows
){
  int i;
  *pHasRows = 0;
  if( !pVtab ) return SQLITE_OK;
  for(i=0; i<nCat; i++){
    i64 rowCount = 0;
    int rc;
    if( aCat[i].iTable<=1 || !aCat[i].zName ) continue;
    if( !doltliteVtabShadowNameMatch(db, pVtab, aCat[i].zName) ) continue;
    rc = dsCountRows(db, &aCat[i].root, aCat[i].flags, &rowCount);
    if( rc!=SQLITE_OK ) return rc;
    if( rowCount>0 ){
      *pHasRows = 1;
      return SQLITE_OK;
    }
  }
  return SQLITE_OK;
}

static int dssAdvance(DssCursor *c, sqlite3 *db){
  DsFilterCtx *pCtx = &c->fctx;
  int rc;

  dssClearRow(c);
  c->hasRow = 0;

  while( c->iName<pCtx->nNames ){
    const char *zName = pCtx->azNames[c->iName++];
    const SchemaEntry *pFromVtab;
    const SchemaEntry *pToVtab;
    struct TableEntry *pFromEntry, *pToEntry;

    if( !dsTableNameMatchesFilter(pCtx, zName) ) continue;
    if( dsIsSchemasName(zName) ){
      const ProllyHash *pOldRoot;
      const ProllyHash *pNewRoot;
      u8 oldFlags = 0, newFlags = 0;
      int nOld = 0, nNew = 0, nAdd = 0, nDel = 0, nMod = 0;
      dsMasterRoots(c->aFromCat, c->nFromCat, c->aToCat, c->nToCat,
                    &pOldRoot, &oldFlags, &pNewRoot, &newFlags);
      rc = doltliteSchemasRowDiff(db, pOldRoot, oldFlags, pNewRoot, newFlags,
                                  &nOld, &nNew, &nAdd, &nDel, &nMod);
      if( rc!=SQLITE_OK ) return rc;
      if( nAdd==0 && nDel==0 && nMod==0 ) continue;
      if( nOld==0 ){
        rc = dssSetRow(c, "", "dolt_schemas", "added", 1, 1);
      }else if( nNew==0 ){
        rc = dssSetRow(c, "dolt_schemas", "", "dropped", 1, 1);
      }else{
        rc = dssSetRow(c, "dolt_schemas", "dolt_schemas", "modified", 1, 0);
      }
      if( rc!=SQLITE_OK ) return rc;
      return SQLITE_OK;
    }

    pFromVtab = doltliteFindVtabSchemaByName(c->aFromVtab, c->nFromVtab,
                                             zName);
    pToVtab = doltliteFindVtabSchemaByName(c->aToVtab, c->nToVtab, zName);
    if( pFromVtab || pToVtab ){
      if( (pCtx->toIsWorking && !pFromVtab && pToVtab)
       || (pCtx->fromIsWorking && pFromVtab && !pToVtab) ){
        const char *zIgnName = pToVtab ? pToVtab->zName : pFromVtab->zName;
        if( !doltliteFindVtabSchemaByName(c->aStagedVtab, c->nStagedVtab,
                                          zIgnName) ){
          int skip = 0;
          rc = doltliteVtabSkipIgnored(db, c->base.pVtab, zIgnName, &skip);
          if( rc!=SQLITE_OK ) return rc;
          if( skip ) continue;
        }
      }
      if( pFromVtab && pToVtab ){
        int dataChanged = 0;
        int schemaChanged = 0;
        doltliteVtabCompareShadows(db, pFromVtab, c->aFromCat, c->nFromCat,
                                   pToVtab, c->aToCat, c->nToCat,
                                   &dataChanged, &schemaChanged);
        if( !dataChanged && !schemaChanged ) continue;
        return dssSetRow(c, pFromVtab->zName, pToVtab->zName, "modified",
                         dataChanged, schemaChanged);
      }else if( pToVtab ){
        int dataChange = 0;
        rc = dssVtabShadowsHaveRows(db, pToVtab, c->aToCat, c->nToCat,
                                    &dataChange);
        if( rc!=SQLITE_OK ) return rc;
        return dssSetRow(c, "", pToVtab->zName, "added", dataChange, 1);
      }else{
        int dataChange = 0;
        rc = dssVtabShadowsHaveRows(db, pFromVtab, c->aFromCat, c->nFromCat,
                                    &dataChange);
        if( rc!=SQLITE_OK ) return rc;
        return dssSetRow(c, pFromVtab->zName, "", "dropped", dataChange, 1);
      }
    }

    if( pCtx->zTblFilter ){
      pFromEntry = dsFindTableByNameNoCase(c->aFromCat, c->nFromCat, zName);
      pToEntry = dsFindTableByNameNoCase(c->aToCat, c->nToCat, zName);
      if( pFromEntry
       && doltliteFindShadowOwner(db, c->aFromVtab, c->nFromVtab,
                                  pFromEntry->zName) ){
        pFromEntry = 0;
      }
      if( pToEntry
       && doltliteFindShadowOwner(db, c->aToVtab, c->nToVtab,
                                  pToEntry->zName) ){
        pToEntry = 0;
      }
      rc = dsFilterPairRename(db, c->aFromCat, c->nFromCat,
                              c->aToCat, c->nToCat, &pFromEntry, &pToEntry);
      if( rc!=SQLITE_OK ) return rc;
      if( pFromEntry && pToEntry
       && strcmp(pFromEntry->zName, pToEntry->zName)!=0 ){
        int dataChange =
            prollyHashCompare(&pFromEntry->root, &pToEntry->root)!=0;
        return dssSetRow(c, pFromEntry->zName, pToEntry->zName, "renamed",
                         dataChange, 1);
      }
    }else{
      pFromEntry = addNameIndexFind(&c->fromIdx, zName);
      pToEntry = addNameIndexFind(&c->toIdx, zName);
      if( pFromEntry
       && doltliteFindShadowOwner(db, c->aFromVtab, c->nFromVtab,
                                  pFromEntry->zName) ){
        pFromEntry = 0;
      }
      if( pToEntry
       && doltliteFindShadowOwner(db, c->aToVtab, c->nToVtab,
                                  pToEntry->zName) ){
        pToEntry = 0;
      }
      if( pFromEntry && !pToEntry ){
        struct TableEntry *pRen =
            dsRenamePartner(db, c->aFromCat, c->nFromCat,
                            c->aToCat, c->nToCat, pFromEntry, 1, &rc);
        if( rc!=SQLITE_OK ) return rc;
        if( pRen
         && !doltliteFindShadowOwner(db, c->aToVtab, c->nToVtab,
                                     pRen->zName) ){
          int dataChange =
              prollyHashCompare(&pFromEntry->root, &pRen->root)!=0;
          rc = dssSetRow(c, pFromEntry->zName, pRen->zName, "renamed",
                         dataChange, 1);
          if( rc!=SQLITE_OK ) return rc;
          return SQLITE_OK;
        }
      }else if( !pFromEntry && pToEntry ){
        struct TableEntry *pRen =
            dsRenamePartner(db, c->aFromCat, c->nFromCat,
                            c->aToCat, c->nToCat, pToEntry, 0, &rc);
        if( rc!=SQLITE_OK ) return rc;
        if( pRen
         && !doltliteFindShadowOwner(db, c->aFromVtab, c->nFromVtab,
                                     pRen->zName) ){
          continue;
        }
      }
    }
    if( pCtx->zTblFilter ){
      if( pToEntry ) zName = pToEntry->zName;
      else if( pFromEntry ) zName = pFromEntry->zName;
    }
    if( (pCtx->toIsWorking && !pFromEntry && pToEntry)
     || (pCtx->fromIsWorking && pFromEntry && !pToEntry) ){
      const char *zIgnName = pToEntry ? pToEntry->zName : pFromEntry->zName;
      struct TableEntry *pStaged =
          dsFindTableByNameNoCase(c->aStagedCat, c->nStagedCat, zIgnName);
      if( pStaged
       && doltliteFindShadowOwner(db, c->aStagedVtab, c->nStagedVtab,
                                  pStaged->zName) ){
        pStaged = 0;
      }
      if( !pStaged ){
        int skip = 0;
        rc = doltliteVtabSkipIgnored(db, c->base.pVtab, zIgnName, &skip);
        if( rc!=SQLITE_OK ) return rc;
        if( skip ) continue;
      }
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
  DssVtab *v = (DssVtab*)cur->pVtab;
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
  rc = doltliteLoadCatalog(db, &c->fctx.fromCat, &c->aFromCat, &c->nFromCat, 0);
  if( rc!=SQLITE_OK ) goto done;
  rc = doltliteLoadCatalog(db, &c->fctx.toCat, &c->aToCat, &c->nToCat, 0);
  if( rc!=SQLITE_OK ) goto done;
  {
    ChunkStore *cs = doltliteGetChunkStore(db);
    ProllyCache *pCache = doltliteGetCache(db);
    if( cs && pCache ){
      rc = loadSchemaFromCatalog(db, cs, pCache, &c->fctx.fromCat,
                                 &c->aFromSchema, &c->nFromSchema);
      if( rc!=SQLITE_OK ) goto done;
      rc = loadSchemaFromCatalog(db, cs, pCache, &c->fctx.toCat,
                                 &c->aToSchema, &c->nToSchema);
      if( rc!=SQLITE_OK ) goto done;
    }
  }
  rc = doltliteSchemaVtabView(c->aFromSchema, c->nFromSchema,
                              &c->aFromVtab, &c->nFromVtab);
  if( rc!=SQLITE_OK ) goto done;
  rc = doltliteSchemaVtabView(c->aToSchema, c->nToSchema,
                              &c->aToVtab, &c->nToVtab);
  if( rc!=SQLITE_OK ) goto done;
  if( c->fctx.fromIsWorking || c->fctx.toIsWorking ){
    ProllyHash stagedCat;
    ChunkStore *cs = doltliteGetChunkStore(db);
    ProllyCache *pCache = doltliteGetCache(db);
    memset(&stagedCat, 0, sizeof(stagedCat));
    rc = doltliteResolveCatalogHashForRef(db, "STAGED", &stagedCat);
    if( rc!=SQLITE_OK ) goto done;
    rc = doltliteLoadCatalog(db, &stagedCat, &c->aStagedCat, &c->nStagedCat, 0);
    if( rc!=SQLITE_OK ) goto done;
    if( cs && pCache ){
      rc = loadSchemaFromCatalog(db, cs, pCache, &stagedCat,
                                 &c->aStagedSchema, &c->nStagedSchema);
      if( rc!=SQLITE_OK ) goto done;
    }
    rc = doltliteSchemaVtabView(c->aStagedSchema, c->nStagedSchema,
                                &c->aStagedVtab, &c->nStagedVtab);
    if( rc!=SQLITE_OK ) goto done;
  }
  if( !c->fctx.zTblFilter ){
    rc = dsNameIndexInit(&c->fromIdx, c->aFromCat, c->nFromCat);
    if( rc!=SQLITE_OK ) goto done;
    rc = dsNameIndexInit(&c->toIdx, c->aToCat, c->nToCat);
    if( rc!=SQLITE_OK ) goto done;
  }

  rc = dssAdvance(c, db);

done:
  if( rc!=SQLITE_OK ) dssCursorReset(c);
  return rc;
}

static int dssNext(sqlite3_vtab_cursor *cur){
  DssCursor *c = (DssCursor*)cur;
  DssVtab *v = (DssVtab*)cur->pVtab;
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
  0, 0, dssConnect, dssBestIndex, doltliteVtabDisconnect, 0,
  dssOpen, dssClose, dssFilter, dssNext, dssEof,
  dssColumn, dssRowid,
  0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0
};

int doltliteDiffStatRegister(sqlite3 *db){
  int rc = doltliteCreateShieldedModule(db, "dolt_diff_stat",
                                 &diffStatModule, 0);
  if( rc==SQLITE_OK ){
    rc = doltliteCreateShieldedModule(db, "dolt_diff_summary",
                               &diffSummaryModule, 0);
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
