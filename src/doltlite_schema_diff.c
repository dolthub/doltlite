
#ifdef DOLTLITE_PROLLY

#include "sqliteInt.h"
#include "prolly_hash.h"
#include "prolly_cursor.h"
#include "prolly_cache.h"
#include "chunk_store.h"
#include "doltlite_commit.h"
#include "doltlite_record.h"
#include "doltlite_internal.h"
#include <stddef.h>
#include <string.h>

typedef struct SchemaDiffRow SchemaDiffRow;
struct SchemaDiffRow {
  char *zFromName;
  char *zToName;
  char *zFromSql;
  char *zToSql;
};

typedef struct SdCursor SdCursor;
struct SdCursor {
  sqlite3_vtab_cursor base;
  SchemaDiffRow *aRows;
  int nRows;
  int nAlloc;
  int iRow;
};

static int sdIsSqliteAutoindex(const SchemaEntry *p){
  return p && p->zType && strcmp(p->zType, "index")==0
      && p->zName && strncmp(p->zName, "sqlite_autoindex_", 17)==0;
}

static int schemaEntryIsTrigger(const char *zType){
  return zType && sqlite3_stricmp(zType, "trigger")==0;
}

static void freeSchemaDiffRows(SdCursor *c){
  int i;
  for(i=0; i<c->nRows; i++){
    sqlite3_free(c->aRows[i].zFromName);
    sqlite3_free(c->aRows[i].zToName);
    sqlite3_free(c->aRows[i].zFromSql);
    sqlite3_free(c->aRows[i].zToSql);
  }
  sqlite3_free(c->aRows);
  c->aRows = 0;
  c->nRows = 0;
  c->nAlloc = 0;
}

static int appendSchemaEntry(
  SchemaEntry **paEntries,
  int *pnEntries,
  int *pnAlloc,
  char *zName,
  char *zTblName,
  char *zSql,
  char *zType,
  Pgno iRootpage
){
  SchemaEntry *aEntries;
  int nEntries = *pnEntries;
  int rc = DOLTLITE_GROW_ARRAY(paEntries, pnAlloc, nEntries+1, 16);
  if( rc!=SQLITE_OK ) return rc;
  aEntries = *paEntries;
  aEntries[nEntries].zName = zName;
  aEntries[nEntries].zTblName = zTblName;
  aEntries[nEntries].zSql = zSql;
  aEntries[nEntries].zType = zType;
  aEntries[nEntries].iRootpage = iRootpage;
  *pnEntries = nEntries + 1;
  return SQLITE_OK;
}

static int appendSchemaDiffRow(
  SdCursor *pCur,
  const char *zFromName,
  const char *zToName,
  const char *zFromSql,
  const char *zToSql
){
  SchemaDiffRow *r;
  int rc = DOLTLITE_GROW_ARRAY(&pCur->aRows, &pCur->nAlloc, pCur->nRows+1, 16);
  if( rc!=SQLITE_OK ) return rc;
  r = &pCur->aRows[pCur->nRows];
  memset(r, 0, sizeof(*r));
  r->zFromName = sqlite3_mprintf("%s", zFromName ? zFromName : "");
  r->zToName   = sqlite3_mprintf("%s", zToName   ? zToName   : "");
  r->zFromSql  = sqlite3_mprintf("%s", zFromSql  ? zFromSql  : "");
  r->zToSql    = sqlite3_mprintf("%s", zToSql    ? zToSql    : "");
  if( !r->zFromName || !r->zToName || !r->zFromSql || !r->zToSql ){
    sqlite3_free(r->zFromName);
    sqlite3_free(r->zToName);
    sqlite3_free(r->zFromSql);
    sqlite3_free(r->zToSql);
    memset(r, 0, sizeof(*r));
    return SQLITE_NOMEM;
  }
  pCur->nRows++;
  return SQLITE_OK;
}

static int loadCatalogMasterRoot(
  sqlite3 *db,
  const ProllyHash *pCatHash,
  ProllyHash *pMasterRoot,
  u8 *pMasterFlags,
  int *pHasMaster
){
  int rc;
  memset(pMasterRoot, 0, sizeof(*pMasterRoot));
  *pMasterFlags = 0;
  *pHasMaster = 0;
  if( !pCatHash || prollyHashIsEmpty(pCatHash) ) return SQLITE_OK;

  rc = doltliteLoadTableRootById(db, pCatHash, 1, pMasterRoot, pMasterFlags, 0);
  if( rc==SQLITE_NOTFOUND ){
    struct TableEntry *aTables = 0;
    int nTables = 0;
    rc = doltliteLoadCatalog(db, pCatHash, &aTables, &nTables, 0);
    doltliteFreeCatalog(aTables, nTables);
    if( rc!=SQLITE_OK ) return rc;
    return nTables>0 ? SQLITE_CORRUPT : SQLITE_OK;
  }
  if( rc!=SQLITE_OK ) return rc;
  *pHasMaster = !prollyHashIsEmpty(pMasterRoot);
  return SQLITE_OK;
}

/* Decode one sqlite_master row. When zFilterName is non-NULL, only rows whose
** name matches case-insensitively are decoded; when bSkipTrigger is set,
** trigger rows are skipped. Sets *pMatched=1 and fills pOut on a match. */
static int parseMasterSchemaRow(
  const u8 *pVal,
  int nVal,
  DoltliteRecordInfo *pRi,
  const char *zFilterName,
  int bSkipTrigger,
  SchemaEntry *pOut,
  int *pMatched
){
  char *zType = 0, *zName = 0, *zTblName = 0, *zSql = 0;
  i64 iRootpage = 0;
  int rc = SQLITE_OK;

  memset(pOut, 0, sizeof(*pOut));
  *pMatched = 0;
  if( !pVal || nVal<=0 ) return SQLITE_OK;

  doltliteParseRecord(pVal, nVal, pRi);
  if( pRi->nField < 5 ){
    rc = SQLITE_CORRUPT;
    goto done;
  }

  if( zFilterName ){
    rc = dlRecordTextField(pVal, nVal, pRi, 1, &zName);
    if( rc!=SQLITE_OK || !zName || sqlite3_stricmp(zName, zFilterName)!=0 ){
      goto done;
    }
  }
  rc = dlRecordTextField(pVal, nVal, pRi, 0, &zType);
  if( rc!=SQLITE_OK ) goto done;
  if( !zFilterName ){
    rc = dlRecordTextField(pVal, nVal, pRi, 1, &zName);
    if( rc!=SQLITE_OK ) goto done;
  }else{
    if( !zType ){ rc = SQLITE_CORRUPT; goto done; }
    if( bSkipTrigger && schemaEntryIsTrigger(zType) ) goto done;
  }
  rc = dlRecordTextField(pVal, nVal, pRi, 2, &zTblName);
  if( rc!=SQLITE_OK ) goto done;
  iRootpage = dlRecordIntField(pVal, nVal, pRi, 3);
  rc = dlRecordTextField(pVal, nVal, pRi, 4, &zSql);
  if( rc!=SQLITE_OK ) goto done;
  if( !zName ) goto done;
  if( !zType ){ rc = SQLITE_CORRUPT; goto done; }
  if( bSkipTrigger && schemaEntryIsTrigger(zType) ) goto done;

  pOut->zName = zName;
  pOut->zTblName = zTblName;
  pOut->zSql = zSql;
  pOut->zType = zType;
  pOut->iRootpage = (Pgno)iRootpage;
  zName = zTblName = zSql = zType = 0;
  *pMatched = 1;

done:
  sqlite3_free(zType);
  sqlite3_free(zName);
  sqlite3_free(zTblName);
  sqlite3_free(zSql);
  doltliteRecordInfoClear(pRi);
  return rc;
}

static int loadSchemaFromCatalogMode(
  sqlite3 *db,
  ChunkStore *cs,
  ProllyCache *pCache,
  const ProllyHash *pCatHash,
  SchemaEntry **ppEntries, int *pnEntries,
  int includeClustered
){
  ProllyHash masterRoot;
  u8 masterFlags = 0;
  int hasMaster = 0;
  ProllyCursor cur;
  DoltliteRecordInfo ri = {0};
  int res, rc, i;
  SchemaEntry *aEntries = 0;
  int nEntries = 0, nAlloc = 0;

  *ppEntries = 0;
  *pnEntries = 0;
  rc = loadCatalogMasterRoot(db, pCatHash, &masterRoot, &masterFlags, &hasMaster);
  if( rc!=SQLITE_OK || !hasMaster ) return rc;

  prollyCursorInit(&cur, cs, pCache, &masterRoot, masterFlags);
  rc = prollyCursorFirst(&cur, &res);
  if( rc!=SQLITE_OK || res ){ prollyCursorClose(&cur); return rc; }

  while( prollyCursorIsValid(&cur) ){
    const u8 *pVal;
    int nVal;
    SchemaEntry row;
    int matched = 0;

    rc = prollyCursorValueFull(&cur, &pVal, &nVal);
    if( rc==SQLITE_OK ) rc = parseMasterSchemaRow(pVal, nVal, &ri, 0, 0, &row, &matched);
    if( rc!=SQLITE_OK ) goto load_schema_done;
    if( matched ){
      rc = appendSchemaEntry(&aEntries, &nEntries, &nAlloc,
                             row.zName, row.zTblName, row.zSql, row.zType,
                             row.iRootpage);
      if( rc!=SQLITE_OK ){
        clearSchemaEntry(&row);
        goto load_schema_done;
      }
    }

    rc = prollyCursorNext(&cur);
    if( rc!=SQLITE_OK ) break;
  }

load_schema_done:
  doltliteRecordInfoClear(&ri);
  prollyCursorClose(&cur);
  if( rc!=SQLITE_OK ){
    freeSchemaEntries(aEntries, nEntries);
    return rc;
  }
  if( !includeClustered ){
    int iOut = 0;
    for(i=0; i<nEntries; i++){
      int j, clustered = 0;
      if( sdIsSqliteAutoindex(&aEntries[i])
       && (!aEntries[i].zSql || !aEntries[i].zSql[0]) ){
        for(j=0; j<nEntries; j++){
          if( aEntries[j].zType && strcmp(aEntries[j].zType, "table")==0
           && aEntries[j].zName && aEntries[i].zTblName
           && strcmp(aEntries[j].zName, aEntries[i].zTblName)==0
           && aEntries[j].iRootpage==aEntries[i].iRootpage ){
            clustered = 1;
            break;
          }
        }
      }
      if( clustered ){
        clearSchemaEntry(&aEntries[i]);
        continue;
      }
      if( iOut!=i ) aEntries[iOut] = aEntries[i];
      iOut++;
    }
    nEntries = iOut;
  }
  *ppEntries = aEntries;
  *pnEntries = nEntries;
  return rc;
}

int loadSchemaFromCatalog(
  sqlite3 *db,
  ChunkStore *cs,
  ProllyCache *pCache,
  const ProllyHash *pCatHash,
  SchemaEntry **ppEntries, int *pnEntries
){
  return loadSchemaFromCatalogMode(db, cs, pCache, pCatHash,
                                   ppEntries, pnEntries, 0);
}

int loadSchemaFromCatalogUnfiltered(
  sqlite3 *db,
  ChunkStore *cs,
  ProllyCache *pCache,
  const ProllyHash *pCatHash,
  SchemaEntry **ppEntries, int *pnEntries
){
  return loadSchemaFromCatalogMode(db, cs, pCache, pCatHash,
                                   ppEntries, pnEntries, 1);
}

int loadSchemaEntryFromCatalog(
  sqlite3 *db,
  ChunkStore *cs,
  ProllyCache *pCache,
  const ProllyHash *pCatHash,
  const char *zName,
  SchemaEntry *pEntry,
  int *pFound
){
  ProllyHash masterRoot;
  u8 masterFlags = 0;
  int hasMaster = 0;
  int rc;

  memset(pEntry, 0, sizeof(*pEntry));
  *pFound = 0;
  if( !zName ) return SQLITE_OK;

  rc = loadCatalogMasterRoot(db, pCatHash, &masterRoot, &masterFlags, &hasMaster);
  if( rc!=SQLITE_OK || !hasMaster ) return rc;
  return loadSchemaEntryFromMaster(cs, pCache, &masterRoot, masterFlags,
                                   zName, pEntry, pFound);
}

int loadSchemaEntryFromMaster(
  ChunkStore *cs,
  ProllyCache *pCache,
  const ProllyHash *pMasterRoot,
  u8 masterFlags,
  const char *zName,
  SchemaEntry *pEntry,
  int *pFound
){
  ProllyCursor cur;
  DoltliteRecordInfo ri = {0};
  int res, rc;

  memset(pEntry, 0, sizeof(*pEntry));
  *pFound = 0;
  if( !zName || prollyHashIsEmpty(pMasterRoot) ) return SQLITE_OK;

  prollyCursorInit(&cur, cs, pCache, pMasterRoot, masterFlags);
  rc = prollyCursorFirst(&cur, &res);
  if( rc!=SQLITE_OK || res ){
    prollyCursorClose(&cur);
    return rc;
  }

  while( prollyCursorIsValid(&cur) ){
    const u8 *pVal;
    int nVal;
    int matched = 0;

    rc = prollyCursorValueFull(&cur, &pVal, &nVal);
    if( rc==SQLITE_OK ) rc = parseMasterSchemaRow(pVal, nVal, &ri, zName, 1, pEntry, &matched);
    if( rc!=SQLITE_OK ) break;
    if( matched ){
      *pFound = 1;
      break;
    }

    rc = prollyCursorNext(&cur);
    if( rc!=SQLITE_OK ) break;
  }

  doltliteRecordInfoClear(&ri);
  prollyCursorClose(&cur);
  if( rc!=SQLITE_OK ){
    clearSchemaEntry(pEntry);
    *pFound = 0;
  }
  return rc;
}

void clearSchemaEntry(SchemaEntry *pEntry){
  sqlite3_free(pEntry->zName);
  sqlite3_free(pEntry->zTblName);
  sqlite3_free(pEntry->zSql);
  sqlite3_free(pEntry->zType);
  memset(pEntry, 0, sizeof(*pEntry));
}

void freeSchemaEntries(SchemaEntry *a, int n){
  int i;
  for(i=0; i<n; i++){
    clearSchemaEntry(&a[i]);
  }
  sqlite3_free(a);
}

SchemaEntry *findSchemaEntry(SchemaEntry *a, int n, const char *zName){
  int i;
  if( !zName ) return 0;
  for(i=0; i<n; i++){
    if( a[i].zName && !schemaEntryIsTrigger(a[i].zType)
     && sqlite3_stricmp(a[i].zName, zName)==0 ){
      return &a[i];
    }
  }
  return 0;
}

SchemaEntry *findSchemaEntryByType(
  SchemaEntry *a, int n, const char *zType, const char *zName
){
  int i;
  if( !zType || !zName ) return 0;
  for(i=0; i<n; i++){
    if( a[i].zType && a[i].zName
     && sqlite3_stricmp(a[i].zType, zType)==0
     && sqlite3_stricmp(a[i].zName, zName)==0 ){
      return &a[i];
    }
  }
  return 0;
}

SchemaEntry *findSchemaEntryInNamespace(
  SchemaEntry *a, int n, const char *zType, const char *zName
){
  int isTrig;
  int i;
  if( !zName ) return 0;
  isTrig = schemaEntryIsTrigger(zType);
  for(i=0; i<n; i++){
    if( a[i].zName && schemaEntryIsTrigger(a[i].zType)==isTrig
     && sqlite3_stricmp(a[i].zName, zName)==0 ){
      return &a[i];
    }
  }
  return 0;
}

typedef struct SdSchemaIndex SdSchemaIndex;
struct SdSchemaIndex {
  int *aSlot;
  int nSlot;
  SchemaEntry *aSchema;
};

static unsigned sdSchemaHash(const char *zType, const char *zName){
  unsigned h = schemaEntryIsTrigger(zType) ? 0x811c9dc5u ^ 0x9e3779b9u
                                           : 0x811c9dc5u;
  while( zName && *zName ){
    h ^= (unsigned)sqlite3UpperToLower[(u8)*zName++];
    h *= 16777619u;
  }
  return h;
}

static void sdSchemaIndexClear(SdSchemaIndex *pIdx){
  sqlite3_free(pIdx->aSlot);
  memset(pIdx, 0, sizeof(*pIdx));
}

static int sdSchemaIndexInit(
  SdSchemaIndex *pIdx,
  SchemaEntry *aSchema,
  int nSchema
){
  int nSlot = 16;
  int i;
  memset(pIdx, 0, sizeof(*pIdx));
  pIdx->aSchema = aSchema;
  if( nSchema<=0 ) return SQLITE_OK;
  while( nSlot < nSchema*2 ) nSlot *= 2;
  pIdx->aSlot = (int*)sqlite3_malloc(nSlot * (int)sizeof(int));
  if( !pIdx->aSlot ) return SQLITE_NOMEM;
  memset(pIdx->aSlot, 0, nSlot * (int)sizeof(int));
  pIdx->nSlot = nSlot;
  for(i=0; i<nSchema; i++){
    unsigned slot;
    int isTrig;
    if( !aSchema[i].zName ) continue;
    isTrig = schemaEntryIsTrigger(aSchema[i].zType);
    slot = sdSchemaHash(aSchema[i].zType, aSchema[i].zName)
         & (unsigned)(nSlot - 1);
    while( pIdx->aSlot[slot] ){
      SchemaEntry *pEx = &aSchema[pIdx->aSlot[slot] - 1];
      if( schemaEntryIsTrigger(pEx->zType)==isTrig
       && sqlite3_stricmp(pEx->zName, aSchema[i].zName)==0 ){
        break;
      }
      slot = (slot + 1) & (unsigned)(nSlot - 1);
    }
    if( !pIdx->aSlot[slot] ) pIdx->aSlot[slot] = i + 1;
  }
  return SQLITE_OK;
}

static SchemaEntry *sdSchemaIndexFind(
  const SdSchemaIndex *pIdx,
  const char *zType,
  const char *zName
){
  unsigned slot;
  int isTrig;
  int i;
  if( !zName || pIdx->nSlot==0 ) return 0;
  isTrig = schemaEntryIsTrigger(zType);
  slot = sdSchemaHash(zType, zName) & (unsigned)(pIdx->nSlot - 1);
  for(i=0; i<pIdx->nSlot; i++){
    int row = pIdx->aSlot[slot];
    SchemaEntry *pEx;
    if( !row ) return 0;
    pEx = &pIdx->aSchema[row - 1];
    if( schemaEntryIsTrigger(pEx->zType)==isTrig
     && sqlite3_stricmp(pEx->zName, zName)==0 ){
      return pEx;
    }
    slot = (slot + 1) & (unsigned)(pIdx->nSlot - 1);
  }
  return 0;
}

static int computeSchemaDiff(
  SdCursor *pCur,
  SchemaEntry *aFrom, int nFrom,
  SchemaEntry *aTo, int nTo,
  struct TableEntry *aFromTables, int nFromTables,
  struct TableEntry *aToTables, int nToTables
){
  sqlite3 *db = ((DoltliteSimpleVtab*)pCur->base.pVtab)->db;
  int i;
  u8 *fromConsumed = 0, *toConsumed = 0;
  SdSchemaIndex fromSchemaIdx, toSchemaIdx;
  AddNameIndex fromTableIdx, toTableIdx;
  SchemaEntry *aFromVtab = 0, *aToVtab = 0;
  int nFromVtab = 0, nToVtab = 0;
  int rc = SQLITE_OK;

  memset(&fromSchemaIdx, 0, sizeof(fromSchemaIdx));
  memset(&toSchemaIdx, 0, sizeof(toSchemaIdx));
  memset(&fromTableIdx, 0, sizeof(fromTableIdx));
  memset(&toTableIdx, 0, sizeof(toTableIdx));

  if( nFrom > 0 ){
    fromConsumed = sqlite3_malloc(nFrom);
    if( !fromConsumed ) return SQLITE_NOMEM;
    memset(fromConsumed, 0, nFrom);
  }
  if( nTo > 0 ){
    toConsumed = sqlite3_malloc(nTo);
    if( !toConsumed ){
      sqlite3_free(fromConsumed);
      return SQLITE_NOMEM;
    }
    memset(toConsumed, 0, nTo);
  }
  rc = sdSchemaIndexInit(&fromSchemaIdx, aFrom, nFrom);
  if( rc!=SQLITE_OK ) goto done;
  rc = sdSchemaIndexInit(&toSchemaIdx, aTo, nTo);
  if( rc!=SQLITE_OK ) goto done;
  rc = addNameIndexInit(&fromTableIdx, aFromTables, nFromTables);
  if( rc!=SQLITE_OK ) goto done;
  rc = addNameIndexInit(&toTableIdx, aToTables, nToTables);
  if( rc!=SQLITE_OK ) goto done;
  rc = doltliteSchemaVtabView(aFrom, nFrom, &aFromVtab, &nFromVtab);
  if( rc!=SQLITE_OK ) goto done;
  rc = doltliteSchemaVtabView(aTo, nTo, &aToVtab, &nToVtab);
  if( rc!=SQLITE_OK ) goto done;

  for(i=0; i<nTo; i++){
    SchemaEntry *fromEntry;
    struct TableEntry *toTE;

    if( sdIsSqliteAutoindex(&aTo[i]) ) continue;
    if( schemaEntryIsTrigger(aTo[i].zType) ) continue;
    if( doltliteFindShadowOwner(db, aToVtab, nToVtab, aTo[i].zName) ) continue;
    fromEntry = sdSchemaIndexFind(&fromSchemaIdx, aTo[i].zType, aTo[i].zName);
    if( fromEntry
     && !doltliteFindShadowOwner(db, aFromVtab, nFromVtab, fromEntry->zName) ){
      continue;
    }

    toTE = addNameIndexFind(&toTableIdx, aTo[i].zName);
    if( !toTE || toTE->iTable==0 ) continue;

    {
      SchemaEntry *dropped;
      struct TableEntry *pMate = 0;
      int k;
      rc = doltliteCatalogRenamePartner(db, 0, 0, aFromTables, nFromTables,
                                        aToTables, nToTables, toTE, 0, &pMate);
      if( rc!=SQLITE_OK ) goto done;
      if( !pMate || !pMate->zName ) continue;
      if( doltliteFindShadowOwner(db, aFromVtab, nFromVtab, pMate->zName) ) continue;
      if( addNameIndexFind(&toTableIdx, pMate->zName) ) continue;

      dropped = sdSchemaIndexFind(&fromSchemaIdx, "table", pMate->zName);
      if( !dropped ) continue;

      rc = appendSchemaDiffRow(pCur, dropped->zName, aTo[i].zName,
                               dropped->zSql, aTo[i].zSql);
      if( rc!=SQLITE_OK ) goto done;

      toConsumed[i] = 1;
      for(k=0; k<nFrom; k++){
        if( &aFrom[k] == dropped ){ fromConsumed[k] = 1; break; }
      }
    }
  }

  for(i=0; i<nTo; i++){
    SchemaEntry *fromEntry;
    if( toConsumed && toConsumed[i] ) continue;
    if( sdIsSqliteAutoindex(&aTo[i]) ) continue;
    if( !schemaEntryIsTrigger(aTo[i].zType)
     && doltliteFindShadowOwner(db, aToVtab, nToVtab, aTo[i].zName) ){
      continue;
    }
    fromEntry = sdSchemaIndexFind(&fromSchemaIdx, aTo[i].zType, aTo[i].zName);
    if( fromEntry && !schemaEntryIsTrigger(fromEntry->zType)
     && doltliteFindShadowOwner(db, aFromVtab, nFromVtab, fromEntry->zName) ){
      fromEntry = 0;
    }

    if( !fromEntry ){

      rc = appendSchemaDiffRow(pCur, "", aTo[i].zName,
                               "", aTo[i].zSql);
      if( rc!=SQLITE_OK ) goto done;
    }else if( fromEntry->zSql && aTo[i].zSql
           && strcmp(fromEntry->zSql, aTo[i].zSql)!=0 ){

      rc = appendSchemaDiffRow(pCur, fromEntry->zName, aTo[i].zName,
                               fromEntry->zSql, aTo[i].zSql);
      if( rc!=SQLITE_OK ) goto done;
    }
  }

  for(i=0; i<nFrom; i++){
    SchemaEntry *toEntry;
    if( fromConsumed && fromConsumed[i] ) continue;
    if( sdIsSqliteAutoindex(&aFrom[i]) ) continue;
    if( !schemaEntryIsTrigger(aFrom[i].zType)
     && doltliteFindShadowOwner(db, aFromVtab, nFromVtab, aFrom[i].zName) ){
      continue;
    }
    toEntry = sdSchemaIndexFind(&toSchemaIdx, aFrom[i].zType, aFrom[i].zName);
    if( toEntry && !schemaEntryIsTrigger(toEntry->zType)
     && doltliteFindShadowOwner(db, aToVtab, nToVtab, toEntry->zName) ){
      toEntry = 0;
    }
    if( !toEntry ){

      rc = appendSchemaDiffRow(pCur, aFrom[i].zName, "",
                               aFrom[i].zSql, "");
      if( rc!=SQLITE_OK ) goto done;
    }
  }

done:
  sqlite3_free(aFromVtab);
  sqlite3_free(aToVtab);
  sdSchemaIndexClear(&fromSchemaIdx);
  sdSchemaIndexClear(&toSchemaIdx);
  addNameIndexFree(&fromTableIdx);
  addNameIndexFree(&toTableIdx);
  sqlite3_free(fromConsumed);
  sqlite3_free(toConsumed);
  return rc;
}

static int sdAppendRenameDirection(
  SdCursor *pCur,
  SchemaEntry *aFrom, int nFrom,
  SchemaEntry *aTo, int nTo,
  struct TableEntry *aFromTables, int nFromTables,
  struct TableEntry *aToTables, int nToTables,
  const char *zFilter,
  int bKnownIsFrom,
  int *pRenamed
){
  sqlite3 *db = ((DoltliteSimpleVtab*)pCur->base.pVtab)->db;
  struct TableEntry *aKnown = bKnownIsFrom ? aFromTables : aToTables;
  int nKnown = bKnownIsFrom ? nFromTables : nToTables;
  SchemaEntry *aKnownSchema = bKnownIsFrom ? aFrom : aTo;
  int nKnownSchema = bKnownIsFrom ? nFrom : nTo;
  SchemaEntry *aOtherSchema = bKnownIsFrom ? aTo : aFrom;
  int nOtherSchema = bKnownIsFrom ? nTo : nFrom;
  struct TableEntry *pKnown;
  struct TableEntry *pOther = 0;
  const char *zOldName, *zNewName;
  SchemaEntry *pDropped, *pAdded;
  int rc;

  pKnown = doltliteFindTableByNameNoCase(aKnown, nKnown, zFilter);
  if( !pKnown || pKnown->iTable==0
   || doltliteFindShadowOwner(db, aKnownSchema, nKnownSchema, pKnown->zName) ){
    return SQLITE_OK;
  }
  rc = doltliteCatalogRenamePartner(db, 0, 0, aFromTables, nFromTables,
                                    aToTables, nToTables,
                                    pKnown, bKnownIsFrom, &pOther);
  if( rc!=SQLITE_OK ) return rc;
  if( !pOther || !pOther->zName
   || sqlite3_stricmp(pOther->zName, zFilter)==0
   || doltliteFindShadowOwner(db, aOtherSchema, nOtherSchema, pOther->zName) ){
    return SQLITE_OK;
  }
  zOldName = bKnownIsFrom ? zFilter : pOther->zName;
  zNewName = bKnownIsFrom ? pOther->zName : zFilter;
  if( doltliteFindTableByNameNoCase(aToTables, nToTables, zOldName) ){
    return SQLITE_OK;
  }
  pDropped = findSchemaEntry(aFrom, nFrom, zOldName);
  pAdded = findSchemaEntry(aTo, nTo, zNewName);
  if( pDropped && pAdded && !findSchemaEntry(aFrom, nFrom, zNewName) ){
    rc = appendSchemaDiffRow(pCur, pDropped->zName, pAdded->zName,
                             pDropped->zSql, pAdded->zSql);
    if( rc!=SQLITE_OK ) return rc;
    *pRenamed = 1;
  }
  return SQLITE_OK;
}

static int sdAppendRenameIfMatches(
  SdCursor *pCur,
  SchemaEntry *aFrom, int nFrom,
  SchemaEntry *aTo, int nTo,
  struct TableEntry *aFromTables, int nFromTables,
  struct TableEntry *aToTables, int nToTables,
  const char *zFilter,
  int *pRenamed
){
  int rc;

  *pRenamed = 0;
  if( !zFilter ) return SQLITE_OK;

  rc = sdAppendRenameDirection(pCur, aFrom, nFrom, aTo, nTo,
                               aFromTables, nFromTables, aToTables, nToTables,
                               zFilter, 0, pRenamed);
  if( rc!=SQLITE_OK || *pRenamed ) return rc;
  return sdAppendRenameDirection(pCur, aFrom, nFrom, aTo, nTo,
                                 aFromTables, nFromTables, aToTables, nToTables,
                                 zFilter, 1, pRenamed);
}

static int sdEmitPairDiff(
  SdCursor *pCur,
  const SchemaEntry *pFrom,
  const SchemaEntry *pTo,
  int bSkipCreateDrop
){
  if( pTo ){
    if( !pFrom ){
      if( !bSkipCreateDrop ){
        return appendSchemaDiffRow(pCur, "", pTo->zName, "", pTo->zSql);
      }
    }else if( pFrom->zSql && pTo->zSql && strcmp(pFrom->zSql, pTo->zSql)!=0 ){
      return appendSchemaDiffRow(pCur, pFrom->zName, pTo->zName,
                                 pFrom->zSql, pTo->zSql);
    }
  }else if( pFrom && !bSkipCreateDrop ){
    return appendSchemaDiffRow(pCur, pFrom->zName, "", pFrom->zSql, "");
  }
  return SQLITE_OK;
}

static int computeSchemaDiffFiltered(
  SdCursor *pCur,
  SchemaEntry *aFrom, int nFrom,
  SchemaEntry *aTo, int nTo,
  struct TableEntry *aFromTables, int nFromTables,
  struct TableEntry *aToTables, int nToTables,
  const char *zFilter
){
  sqlite3 *db = ((DoltliteSimpleVtab*)pCur->base.pVtab)->db;
  SchemaEntry *pFrom;
  SchemaEntry *pTo;
  SchemaEntry *pTrigFrom;
  SchemaEntry *pTrigTo;
  int renamed = 0;
  int rc = SQLITE_OK;

  if( !zFilter ){
    return computeSchemaDiff(pCur, aFrom, nFrom, aTo, nTo,
                             aFromTables, nFromTables,
                             aToTables, nToTables);
  }

  pFrom = findSchemaEntry(aFrom, nFrom, zFilter);
  if( sdIsSqliteAutoindex(pFrom)
   || (pFrom && doltliteFindShadowOwner(db, aFrom, nFrom, pFrom->zName)) ){
    pFrom = 0;
  }
  pTo = findSchemaEntry(aTo, nTo, zFilter);
  if( sdIsSqliteAutoindex(pTo)
   || (pTo && doltliteFindShadowOwner(db, aTo, nTo, pTo->zName)) ){
    pTo = 0;
  }
  pTrigFrom = findSchemaEntryByType(aFrom, nFrom, "trigger", zFilter);
  pTrigTo = findSchemaEntryByType(aTo, nTo, "trigger", zFilter);
  if( !pFrom && !pTo && !pTrigFrom && !pTrigTo ) return SQLITE_OK;

  if( pFrom || pTo ){
    rc = sdAppendRenameIfMatches(pCur, aFrom, nFrom, aTo, nTo,
                                 aFromTables, nFromTables,
                                 aToTables, nToTables, zFilter, &renamed);
    if( rc!=SQLITE_OK ) return rc;
    rc = sdEmitPairDiff(pCur, pFrom, pTo, renamed);
    if( rc!=SQLITE_OK ) return rc;
  }

  return sdEmitPairDiff(pCur, pTrigFrom, pTrigTo, 0);
}

static int sdAppendSchemaEntryByName(
  sqlite3 *db,
  ChunkStore *cs,
  ProllyCache *pCache,
  const ProllyHash *pCatHash,
  const char *zName,
  SchemaEntry **paEntry,
  int *pnEntry
){
  ProllyHash masterRoot;
  u8 masterFlags = 0;
  int hasMaster = 0;
  ProllyCursor cur;
  DoltliteRecordInfo ri = {0};
  int res, rc;

  if( !zName ) return SQLITE_OK;
  rc = loadCatalogMasterRoot(db, pCatHash, &masterRoot, &masterFlags, &hasMaster);
  if( rc!=SQLITE_OK || !hasMaster ) return rc;

  prollyCursorInit(&cur, cs, pCache, &masterRoot, masterFlags);
  rc = prollyCursorFirst(&cur, &res);
  if( rc!=SQLITE_OK || res ){
    prollyCursorClose(&cur);
    return rc;
  }

  while( prollyCursorIsValid(&cur) ){
    const u8 *pVal;
    int nVal;
    SchemaEntry row;
    int matched = 0;

    rc = prollyCursorValueFull(&cur, &pVal, &nVal);
    if( rc==SQLITE_OK ) rc = parseMasterSchemaRow(pVal, nVal, &ri, zName, 0, &row, &matched);
    if( rc!=SQLITE_OK ) break;
    if( matched ){
      int dup = 0, i;
      for(i=0; i<*pnEntry; i++){
        if( (*paEntry)[i].zName && (*paEntry)[i].zType
         && sqlite3_stricmp((*paEntry)[i].zName, row.zName)==0
         && schemaEntryIsTrigger((*paEntry)[i].zType)
            ==schemaEntryIsTrigger(row.zType) ){
          dup = 1;
          break;
        }
      }
      if( dup ){
        clearSchemaEntry(&row);
      }else{
        SchemaEntry *aNew = sqlite3_realloc(*paEntry,
                               (*pnEntry + 1) * (int)sizeof(SchemaEntry));
        if( !aNew ){
          clearSchemaEntry(&row);
          rc = SQLITE_NOMEM;
          break;
        }
        *paEntry = aNew;
        (*paEntry)[(*pnEntry)++] = row;
      }
    }
    rc = prollyCursorNext(&cur);
    if( rc!=SQLITE_OK ) break;
  }

  doltliteRecordInfoClear(&ri);
  prollyCursorClose(&cur);
  return rc;
}

static int sdLoadRenamePartnerSchemas(
  sqlite3 *db,
  ChunkStore *cs,
  ProllyCache *pCache,
  const ProllyHash *pFromCatHash,
  const ProllyHash *pToCatHash,
  struct TableEntry *aFromTables,
  int nFromTables,
  struct TableEntry *aToTables,
  int nToTables,
  const char *zFilter,
  int bKnownIsFrom,
  SchemaEntry **paFrom,
  int *pnFrom,
  SchemaEntry **paTo,
  int *pnTo
){
  struct TableEntry *aKnown = bKnownIsFrom ? aFromTables : aToTables;
  int nKnown = bKnownIsFrom ? nFromTables : nToTables;
  struct TableEntry *pKnown;
  struct TableEntry *pPartner = 0;
  const ProllyHash *pPartnerCat = bKnownIsFrom ? pToCatHash : pFromCatHash;
  const ProllyHash *pKnownCat = bKnownIsFrom ? pFromCatHash : pToCatHash;
  SchemaEntry **paPartner = bKnownIsFrom ? paTo : paFrom;
  int *pnPartner = bKnownIsFrom ? pnTo : pnFrom;
  SchemaEntry **paKnown = bKnownIsFrom ? paFrom : paTo;
  int *pnKnown = bKnownIsFrom ? pnFrom : pnTo;
  int rc;

  pKnown = doltliteFindTableByNameNoCase(aKnown, nKnown, zFilter);
  if( !pKnown || pKnown->iTable==0 ) return SQLITE_OK;
  rc = doltliteCatalogRenamePartner(db, 0, 0, aFromTables, nFromTables,
                                    aToTables, nToTables,
                                    pKnown, bKnownIsFrom, &pPartner);
  if( rc!=SQLITE_OK ) return rc;
  if( !pPartner || !pPartner->zName
   || sqlite3_stricmp(pPartner->zName, zFilter)==0 ){
    return SQLITE_OK;
  }
  if( strchr(pPartner->zName, '_') ){
    freeSchemaEntries(*paPartner, *pnPartner);
    *paPartner = 0;
    *pnPartner = 0;
    rc = loadSchemaFromCatalog(db, cs, pCache, pPartnerCat,
                               paPartner, pnPartner);
  }else{
    rc = sdAppendSchemaEntryByName(db, cs, pCache, pPartnerCat,
                                   pPartner->zName, paPartner, pnPartner);
  }
  if( rc!=SQLITE_OK ) return rc;
  return sdAppendSchemaEntryByName(db, cs, pCache, pKnownCat,
                                   pPartner->zName, paKnown, pnKnown);
}

static int sdLoadFilteredSchemas(
  sqlite3 *db,
  ChunkStore *cs,
  ProllyCache *pCache,
  const ProllyHash *pFromCatHash,
  const ProllyHash *pToCatHash,
  struct TableEntry *aFromTables,
  int nFromTables,
  struct TableEntry *aToTables,
  int nToTables,
  const char *zFilter,
  SchemaEntry **paFrom,
  int *pnFrom,
  SchemaEntry **paTo,
  int *pnTo
){
  int rc;

  *paFrom = 0;
  *pnFrom = 0;
  *paTo = 0;
  *pnTo = 0;

  rc = sdAppendSchemaEntryByName(db, cs, pCache, pFromCatHash, zFilter,
                                 paFrom, pnFrom);
  if( rc!=SQLITE_OK ) return rc;
  rc = sdAppendSchemaEntryByName(db, cs, pCache, pToCatHash, zFilter,
                                 paTo, pnTo);
  if( rc!=SQLITE_OK ) return rc;

  rc = sdLoadRenamePartnerSchemas(db, cs, pCache, pFromCatHash, pToCatHash,
                                  aFromTables, nFromTables,
                                  aToTables, nToTables, zFilter, 0,
                                  paFrom, pnFrom, paTo, pnTo);
  if( rc!=SQLITE_OK ) return rc;
  return sdLoadRenamePartnerSchemas(db, cs, pCache, pFromCatHash, pToCatHash,
                                    aFromTables, nFromTables,
                                    aToTables, nToTables, zFilter, 1,
                                    paFrom, pnFrom, paTo, pnTo);
}

static const char *sdSchema =
  "CREATE TABLE x("
  "  from_table_name TEXT,"
  "  to_table_name TEXT,"
  "  from_create_statement TEXT,"
  "  to_create_statement TEXT,"
  "  from_ref TEXT HIDDEN,"
  "  to_ref TEXT HIDDEN,"
  "  table_name TEXT HIDDEN"
  ")";

static int sdBestIndex(sqlite3_vtab *pVtab, sqlite3_index_info *pInfo){
  (void)pVtab;
  return doltliteBestIndexRefs(pInfo, 4, 5, 6);
}

static int sdOpen(sqlite3_vtab *v, sqlite3_vtab_cursor **pp){
  (void)v;
  return doltliteVtabOpenCursor(pp, sizeof(SdCursor));
}

static int sdClose(sqlite3_vtab_cursor *cur){
  SdCursor *c = (SdCursor*)cur;
  freeSchemaDiffRows(c);
  sqlite3_free(c);
  return SQLITE_OK;
}

static int sdFilter(sqlite3_vtab_cursor *cur,
    int idxNum, const char *idxStr, int argc, sqlite3_value **argv){
  SdCursor *c = (SdCursor*)cur;
  DoltliteSimpleVtab *v = (DoltliteSimpleVtab*)cur->pVtab;
  sqlite3 *db = v->db;
  ChunkStore *cs = doltliteGetChunkStore(db);
  void *pBt;
  ProllyCache *pCache;
  const char *zTableFilter = 0;
  DoltliteRefRangeOpts opts;
  DoltliteRefRange range;
  ProllyHash fromCatHash, toCatHash;
  SchemaEntry *aFrom = 0, *aTo = 0;
  int nFrom = 0, nTo = 0;
  struct TableEntry *aFromTables = 0, *aToTables = 0;
  int nFromTables = 0, nToTables = 0;
  int rc;
  (void)idxStr;

  freeSchemaDiffRows(c);
  c->iRow = 0;
  sqlite3_free(v->base.zErrMsg);
  v->base.zErrMsg = 0;

  if( !cs ) return SQLITE_OK;
  pBt = doltliteGetBtShared(db);
  if( !pBt ) return SQLITE_OK;
  pCache = doltliteGetCache(db);

  opts.zVtabPrefix = "dolt_schema_diff";
  opts.zVtabSuffix = 0;
  opts.eErrStyle = DOLTLITE_RANGE_ERR_SCHEMA_DIFF;
  opts.flags = DOLTLITE_RANGE_F_TABLE_ARG | DOLTLITE_RANGE_F_MAP_CS_ERR;
  rc = doltliteResolveRefRange(db, &v->base, idxNum, argc, argv, &opts, &range);
  if( rc!=SQLITE_OK ) return rc;
  fromCatHash = range.from.catHash;
  toCatHash = range.to.catHash;
  zTableFilter = range.zTableFilter;

  rc = doltliteLoadCatalog(db, &fromCatHash, &aFromTables, &nFromTables, 0);
  if( rc!=SQLITE_OK ) goto sd_filter_done;
  rc = doltliteLoadCatalog(db, &toCatHash, &aToTables, &nToTables, 0);
  if( rc!=SQLITE_OK ) goto sd_filter_done;

  if( zTableFilter && !strchr(zTableFilter, '_') ){
    rc = sdLoadFilteredSchemas(db, cs, pCache, &fromCatHash, &toCatHash,
                               aFromTables, nFromTables, aToTables, nToTables,
                               zTableFilter, &aFrom, &nFrom, &aTo, &nTo);
  }else{
    rc = loadSchemaFromCatalog(db, cs, pCache, &fromCatHash, &aFrom, &nFrom);
    if( rc==SQLITE_OK ){
      rc = loadSchemaFromCatalog(db, cs, pCache, &toCatHash, &aTo, &nTo);
    }
  }
  if( rc!=SQLITE_OK ) goto sd_filter_done;

  rc = computeSchemaDiffFiltered(c, aFrom, nFrom, aTo, nTo,
                                 aFromTables, nFromTables,
                                 aToTables, nToTables,
                                 zTableFilter);
  if( rc!=SQLITE_OK ) goto sd_filter_done;

sd_filter_done:
  if( rc!=SQLITE_OK && !v->base.zErrMsg ){
    rc = doltliteVtabMapChunkSourceError(&v->base, db, rc, rc);
  }
  freeSchemaEntries(aFrom, nFrom);
  freeSchemaEntries(aTo, nTo);
  doltliteFreeCatalog(aFromTables, nFromTables);
  doltliteFreeCatalog(aToTables, nToTables);
  return rc;
}

static int sdNext(sqlite3_vtab_cursor *cur){ ((SdCursor*)cur)->iRow++; return SQLITE_OK; }
static int sdEof(sqlite3_vtab_cursor *cur){ return ((SdCursor*)cur)->iRow >= ((SdCursor*)cur)->nRows; }

static int sdColumn(sqlite3_vtab_cursor *cur, sqlite3_context *ctx, int col){
  SdCursor *c = (SdCursor*)cur;
  SchemaDiffRow *r = &c->aRows[c->iRow];

  switch( col ){
    case 0: sqlite3_result_text(ctx, r->zFromName, -1, SQLITE_TRANSIENT); break;
    case 1: sqlite3_result_text(ctx, r->zToName,   -1, SQLITE_TRANSIENT); break;
    case 2: sqlite3_result_text(ctx, r->zFromSql,  -1, SQLITE_TRANSIENT); break;
    case 3: sqlite3_result_text(ctx, r->zToSql,    -1, SQLITE_TRANSIENT); break;
  }
  return SQLITE_OK;
}

static int sdRowid(sqlite3_vtab_cursor *cur, sqlite3_int64 *r){
  *r = ((SdCursor*)cur)->iRow; return SQLITE_OK;
}

static sqlite3_module schemaDiffModule = {
  0, 0, doltliteVtabConnectSchema, sdBestIndex, doltliteVtabDisconnect, 0,
  sdOpen, sdClose, sdFilter, sdNext, sdEof,
  sdColumn, sdRowid,
  0,0,0,0,0,0,0,0,0,0,0,0
};

int doltliteSchemaDiffRegister(sqlite3 *db){
  return doltliteCreateShieldedModule(db, "dolt_schema_diff", &schemaDiffModule,
                                      (void*)sdSchema);
}

#endif
