
#ifdef DOLTLITE_PROLLY

#include "sqliteInt.h"
#include "prolly_hash.h"
#include "prolly_cursor.h"
#include "prolly_cache.h"
#include "chunk_store.h"
#include "doltlite_commit.h"
#include "doltlite_record.h"
#include "doltlite_internal.h"
#include "doltlite_ancestor.h"
#include <stddef.h>
#include <string.h>

typedef struct SchemaDiffRow SchemaDiffRow;
struct SchemaDiffRow {
  char *zFromName;
  char *zToName;
  char *zFromSql;
  char *zToSql;
};

typedef struct SdVtab SdVtab;
struct SdVtab {
  sqlite3_vtab base;
  sqlite3 *db;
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

static int loadSchemaFromCatalogMode(
  sqlite3 *db,
  ChunkStore *cs,
  ProllyCache *pCache,
  const ProllyHash *pCatHash,
  SchemaEntry **ppEntries, int *pnEntries,
  int includeClustered
){
  struct TableEntry *aTables = 0;
  int nTables = 0;
  ProllyHash masterRoot;
  u8 masterFlags = 0;
  ProllyCursor cur;
  DoltliteRecordInfo ri = {0};
  int res, rc, i;
  SchemaEntry *aEntries = 0;
  int nEntries = 0, nAlloc = 0;

  if( !pCatHash || prollyHashIsEmpty(pCatHash) ){
    *ppEntries = 0;
    *pnEntries = 0;
    return SQLITE_OK;
  }

  rc = doltliteLoadCatalog(db, pCatHash, &aTables, &nTables, 0);
  if( rc!=SQLITE_OK ){ *ppEntries = 0; *pnEntries = 0; return rc; }

  memset(&masterRoot, 0, sizeof(masterRoot));
  {
    int foundMaster = 0;
    for(i=0; i<nTables; i++){
      if( aTables[i].iTable==1 ){
        memcpy(&masterRoot, &aTables[i].root, sizeof(ProllyHash));
        masterFlags = aTables[i].flags;
        foundMaster = 1;
        break;
      }
    }
    doltliteFreeCatalog(aTables, nTables);
    if( nTables==0 ){
      *ppEntries = 0;
      *pnEntries = 0;
      return SQLITE_OK;
    }
    if( !foundMaster ){
      *ppEntries = 0;
      *pnEntries = 0;
      return SQLITE_CORRUPT;
    }
  }

  if( prollyHashIsEmpty(&masterRoot) ){
    *ppEntries = 0;
    *pnEntries = 0;
    return SQLITE_OK;
  }

  prollyCursorInit(&cur, cs, pCache, &masterRoot, masterFlags);
  rc = prollyCursorFirst(&cur, &res);
  if( rc!=SQLITE_OK || res ){ prollyCursorClose(&cur); *ppEntries = 0; *pnEntries = 0; return rc; }

  while( prollyCursorIsValid(&cur) ){
    const u8 *pVal;
    int nVal;

    prollyCursorValue(&cur, &pVal, &nVal);

    if( pVal && nVal > 0 ){
      doltliteParseRecord(pVal, nVal, &ri);

      if( ri.nField < 5 ){
        rc = SQLITE_CORRUPT;
        goto load_schema_done;
      }else{
        char *zType = 0, *zName = 0, *zTblName = 0, *zSql = 0;
        i64 iRootpage = 0;

        rc = dlRecordTextField(pVal, nVal, &ri, 0, &zType);
        if( rc!=SQLITE_OK ) goto load_schema_done;
        rc = dlRecordTextField(pVal, nVal, &ri, 1, &zName);
        if( rc!=SQLITE_OK ){
          sqlite3_free(zType);
          goto load_schema_done;
        }
        rc = dlRecordTextField(pVal, nVal, &ri, 2, &zTblName);
        if( rc!=SQLITE_OK ){
          sqlite3_free(zType);
          sqlite3_free(zName);
          goto load_schema_done;
        }
        iRootpage = dlRecordIntField(pVal, nVal, &ri, 3);
        rc = dlRecordTextField(pVal, nVal, &ri, 4, &zSql);
        if( rc!=SQLITE_OK ){
          sqlite3_free(zType);
          sqlite3_free(zName);
          sqlite3_free(zTblName);
          goto load_schema_done;
        }

        if( zName ){
          if( !zType ){
            sqlite3_free(zName);
            sqlite3_free(zTblName);
            sqlite3_free(zSql);
            rc = SQLITE_CORRUPT;
            goto load_schema_done;
          }
          rc = appendSchemaEntry(&aEntries, &nEntries, &nAlloc,
                                 zName, zTblName, zSql, zType,
                                 (Pgno)iRootpage);
          if( rc!=SQLITE_OK ){
            sqlite3_free(zType);
            sqlite3_free(zName);
            sqlite3_free(zTblName);
            sqlite3_free(zSql);
            goto load_schema_done;
          }
          zName = 0;
          zTblName = 0;
          zSql = 0;
          zType = 0;
        }
        sqlite3_free(zType);
        sqlite3_free(zName);
        sqlite3_free(zTblName);
        sqlite3_free(zSql);
      }
      doltliteRecordInfoClear(&ri);
    }

    rc = prollyCursorNext(&cur);
    if( rc!=SQLITE_OK ) break;
  }

load_schema_done:
  doltliteRecordInfoClear(&ri);
  prollyCursorClose(&cur);
  if( rc!=SQLITE_OK ){
    freeSchemaEntries(aEntries, nEntries);
    *ppEntries = 0;
    *pnEntries = 0;
    return rc;
  }
  if( !includeClustered ){
    int iOut = 0;
    for(i=0; i<nEntries; i++){
      int j, clustered = 0;
      if( aEntries[i].zType && strcmp(aEntries[i].zType, "index")==0
       && aEntries[i].zName && strncmp(aEntries[i].zName, "sqlite_autoindex_", 17)==0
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
        sqlite3_free(aEntries[i].zName);
        sqlite3_free(aEntries[i].zTblName);
        sqlite3_free(aEntries[i].zSql);
        sqlite3_free(aEntries[i].zType);
        memset(&aEntries[i], 0, sizeof(aEntries[i]));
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
  int rc;

  memset(pEntry, 0, sizeof(*pEntry));
  *pFound = 0;
  if( !zName || prollyHashIsEmpty(pCatHash) ) return SQLITE_OK;

  rc = doltliteLoadTableRootById(db, pCatHash, 1, &masterRoot, &masterFlags, 0);
  if( rc==SQLITE_NOTFOUND ){
    struct TableEntry *aTables = 0;
    int nTables = 0;
    rc = doltliteLoadCatalog(db, pCatHash, &aTables, &nTables, 0);
    doltliteFreeCatalog(aTables, nTables);
    if( rc!=SQLITE_OK ) return rc;
    return nTables>0 ? SQLITE_CORRUPT : SQLITE_OK;
  }
  if( rc!=SQLITE_OK ) return rc;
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
    const u8 *pVal; int nVal;

    prollyCursorValue(&cur, &pVal, &nVal);
    if( pVal && nVal > 0 ){
      char *zType = 0, *zEntryName = 0, *zTblName = 0, *zSql = 0;
      i64 iRootpage = 0;

      doltliteParseRecord(pVal, nVal, &ri);
      if( ri.nField < 5 ){
        rc = SQLITE_CORRUPT;
        goto load_schema_entry_done;
      }

      rc = dlRecordTextField(pVal, nVal, &ri, 1, &zEntryName);
      if( rc!=SQLITE_OK ) goto load_schema_entry_done;
      if( zEntryName && sqlite3_stricmp(zEntryName, zName)==0 ){
        rc = dlRecordTextField(pVal, nVal, &ri, 0, &zType);
        if( rc==SQLITE_OK ){
          rc = dlRecordTextField(pVal, nVal, &ri, 2, &zTblName);
        }
        if( rc==SQLITE_OK ){
          iRootpage = dlRecordIntField(pVal, nVal, &ri, 3);
          rc = dlRecordTextField(pVal, nVal, &ri, 4, &zSql);
        }
        if( rc==SQLITE_OK && !zType ){
          rc = SQLITE_CORRUPT;
        }
        if( rc!=SQLITE_OK ){
          sqlite3_free(zType);
          sqlite3_free(zEntryName);
          sqlite3_free(zTblName);
          sqlite3_free(zSql);
          goto load_schema_entry_done;
        }
        pEntry->zName = zEntryName;
        pEntry->zTblName = zTblName;
        pEntry->zSql = zSql;
        pEntry->zType = zType;
        pEntry->iRootpage = (Pgno)iRootpage;
        *pFound = 1;
        break;
      }
      sqlite3_free(zEntryName);
      doltliteRecordInfoClear(&ri);
    }

    rc = prollyCursorNext(&cur);
    if( rc!=SQLITE_OK ) break;
  }

load_schema_entry_done:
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
  for(i=0; i<n; i++){
    if( a[i].zName && sqlite3_stricmp(a[i].zName, zName)==0 ) return &a[i];
  }
  return 0;
}

typedef DoltliteNameIndex SdSchemaIndex;
typedef DoltliteNameIndex SdTableIndex;

static void sdSchemaIndexClear(SdSchemaIndex *pIdx){
  doltliteNameIndexFree(pIdx);
}

static int sdSchemaIndexInit(
  SdSchemaIndex *pIdx,
  SchemaEntry *aSchema,
  int nSchema
){
  return doltliteNameIndexInit(pIdx, aSchema, nSchema,
                               (int)sizeof(SchemaEntry),
                               (int)offsetof(SchemaEntry, zName));
}

static SchemaEntry *sdSchemaIndexFind(
  const SdSchemaIndex *pIdx,
  const char *zName
){
  int r = doltliteNameIndexFind(pIdx, zName);
  return r<0 ? 0 : (SchemaEntry*)(pIdx->aBase + (size_t)r*pIdx->stride);
}

static void sdTableIndexClear(SdTableIndex *pIdx){
  doltliteNameIndexFree(pIdx);
}

static int sdTableIndexInit(
  SdTableIndex *pIdx,
  struct TableEntry *aTable,
  int nTable
){
  return doltliteNameIndexInit(pIdx, aTable, nTable,
                               (int)sizeof(struct TableEntry),
                               (int)offsetof(struct TableEntry, zName));
}



/* Pair renames the way dolt_status does. iTable is sorted-name numbering, and
** identical content is neither necessary for a rename nor sufficient to prove
** one; doltliteCatalogRenameMate weighs schema and content together. The
** pairing must also be mutual, so two candidates cannot both claim one mate. */
static struct TableEntry *sdRenamePartner(
  sqlite3 *db,
  struct TableEntry *aFromTables, int nFromTables,
  struct TableEntry *aToTables, int nToTables,
  const struct TableEntry *pRef,
  int bRefIsFrom,
  int *pRc
){
  struct TableEntry *pMate = 0;
  struct TableEntry *pBack = 0;
  *pRc = SQLITE_OK;
  if( !pRef ) return 0;
  *pRc = doltliteCatalogRenameMate(db, aFromTables, nFromTables,
                                   aFromTables, nFromTables,
                                   aToTables, nToTables, pRef, bRefIsFrom,
                                   &pMate);
  if( *pRc!=SQLITE_OK || !pMate ) return 0;
  *pRc = doltliteCatalogRenameMate(db, aFromTables, nFromTables,
                                   aFromTables, nFromTables,
                                   aToTables, nToTables, pMate, !bRefIsFrom,
                                   &pBack);
  if( *pRc!=SQLITE_OK ) return 0;
  return pBack==pRef ? pMate : 0;
}

static int computeSchemaDiff(
  SdCursor *pCur,
  SchemaEntry *aFrom, int nFrom,
  SchemaEntry *aTo, int nTo,
  struct TableEntry *aFromTables, int nFromTables,
  struct TableEntry *aToTables, int nToTables
){
  sqlite3 *db = ((SdVtab*)pCur->base.pVtab)->db;
  int i;
  u8 *fromConsumed = 0, *toConsumed = 0;
  SdSchemaIndex fromSchemaIdx, toSchemaIdx;
  SdTableIndex fromTableIdx, toTableIdx;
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
  rc = sdTableIndexInit(&fromTableIdx, aFromTables, nFromTables);
  if( rc!=SQLITE_OK ) goto done;
  rc = sdTableIndexInit(&toTableIdx, aToTables, nToTables);
  if( rc!=SQLITE_OK ) goto done;
  rc = doltliteSchemaVtabView(aFrom, nFrom, &aFromVtab, &nFromVtab);
  if( rc!=SQLITE_OK ) goto done;
  rc = doltliteSchemaVtabView(aTo, nTo, &aToVtab, &nToVtab);
  if( rc!=SQLITE_OK ) goto done;

  for(i=0; i<nTo; i++){
    SchemaEntry *fromEntry;
    struct TableEntry *toTE;

    if( sdIsSqliteAutoindex(&aTo[i]) ) continue;
    if( doltliteFindShadowOwner(db, aToVtab, nToVtab, aTo[i].zName) ) continue;
    fromEntry = sdSchemaIndexFind(&fromSchemaIdx, aTo[i].zName);
    if( fromEntry
     && !doltliteFindShadowOwner(db, aFromVtab, nFromVtab, fromEntry->zName) ){
      continue;
    }

    toTE = addNameIndexFind(&toTableIdx, aTo[i].zName);
    if( !toTE || toTE->iTable==0 ) continue;

    {
      SchemaEntry *dropped;
      struct TableEntry *pMate;
      int k;
      pMate = sdRenamePartner(db, aFromTables, nFromTables,
                              aToTables, nToTables, toTE, 0, &rc);
      if( rc!=SQLITE_OK ) goto done;
      if( !pMate || !pMate->zName ) continue;
      if( doltliteFindShadowOwner(db, aFromVtab, nFromVtab, pMate->zName) ) continue;
      if( addNameIndexFind(&toTableIdx, pMate->zName) ) continue;

      dropped = sdSchemaIndexFind(&fromSchemaIdx, pMate->zName);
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
    if( doltliteFindShadowOwner(db, aToVtab, nToVtab, aTo[i].zName) ) continue;
    fromEntry = sdSchemaIndexFind(&fromSchemaIdx, aTo[i].zName);
    if( fromEntry
     && doltliteFindShadowOwner(db, aFromVtab, nFromVtab, fromEntry->zName) ){
      fromEntry = 0;
    }

    if( !fromEntry ){

      rc = appendSchemaDiffRow(pCur, "", aTo[i].zName,
                               "", aTo[i].zSql);
      if( rc!=SQLITE_OK ) goto done;
    }else if( fromEntry->zSql && aTo[i].zSql
           && strcmp(fromEntry->zSql, aTo[i].zSql)!=0 ){

      rc = appendSchemaDiffRow(pCur, aTo[i].zName, aTo[i].zName,
                               fromEntry->zSql, aTo[i].zSql);
      if( rc!=SQLITE_OK ) goto done;
    }
  }

  for(i=0; i<nFrom; i++){
    SchemaEntry *toEntry;
    if( fromConsumed && fromConsumed[i] ) continue;
    if( sdIsSqliteAutoindex(&aFrom[i]) ) continue;
    if( doltliteFindShadowOwner(db, aFromVtab, nFromVtab, aFrom[i].zName) ) continue;
    toEntry = sdSchemaIndexFind(&toSchemaIdx, aFrom[i].zName);
    if( toEntry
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
  sdTableIndexClear(&fromTableIdx);
  sdTableIndexClear(&toTableIdx);
  sqlite3_free(fromConsumed);
  sqlite3_free(toConsumed);
  return rc;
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
  sqlite3 *db = ((SdVtab*)pCur->base.pVtab)->db;
  struct TableEntry *pTo;
  struct TableEntry *pFrom;
  SchemaEntry *pDropped;
  SchemaEntry *pAdded;
  int rc;

  *pRenamed = 0;
  if( !zFilter ) return SQLITE_OK;

  pTo = doltliteFindTableByName(aToTables, nToTables, zFilter);
  if( pTo && pTo->iTable!=0 ){
    pFrom = sdRenamePartner(db, aFromTables, nFromTables,
                            aToTables, nToTables, pTo, 0, &rc);
    if( rc!=SQLITE_OK ) return rc;
    if( pFrom && pFrom->zName
     && strcmp(pFrom->zName, zFilter)!=0
     && !doltliteFindTableByName(aToTables, nToTables, pFrom->zName) ){
      pDropped = findSchemaEntry(aFrom, nFrom, pFrom->zName);
      pAdded = findSchemaEntry(aTo, nTo, zFilter);
      if( pDropped && pAdded && !findSchemaEntry(aFrom, nFrom, zFilter) ){
        rc = appendSchemaDiffRow(pCur, pDropped->zName, pAdded->zName,
                                 pDropped->zSql, pAdded->zSql);
        if( rc!=SQLITE_OK ) return rc;
        *pRenamed = 1;
        return SQLITE_OK;
      }
    }
  }

  pFrom = doltliteFindTableByName(aFromTables, nFromTables, zFilter);
  if( pFrom && pFrom->iTable!=0 ){
    pTo = sdRenamePartner(db, aFromTables, nFromTables,
                          aToTables, nToTables, pFrom, 1, &rc);
    if( rc!=SQLITE_OK ) return rc;
    if( pTo && pTo->zName
     && strcmp(pTo->zName, zFilter)!=0
     && !doltliteFindTableByName(aToTables, nToTables, zFilter) ){
      pDropped = findSchemaEntry(aFrom, nFrom, zFilter);
      pAdded = findSchemaEntry(aTo, nTo, pTo->zName);
      if( pDropped && pAdded && !findSchemaEntry(aFrom, nFrom, pTo->zName) ){
        rc = appendSchemaDiffRow(pCur, pDropped->zName, pAdded->zName,
                                 pDropped->zSql, pAdded->zSql);
        if( rc!=SQLITE_OK ) return rc;
        *pRenamed = 1;
      }
    }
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
  sqlite3 *db = ((SdVtab*)pCur->base.pVtab)->db;
  SchemaEntry *pFrom;
  SchemaEntry *pTo;
  int renamed = 0;
  int rc;

  if( !zFilter ){
    return computeSchemaDiff(pCur, aFrom, nFrom, aTo, nTo,
                             aFromTables, nFromTables,
                             aToTables, nToTables);
  }

  pFrom = findSchemaEntry(aFrom, nFrom, zFilter);
  if( pFrom && doltliteFindShadowOwner(db, aFrom, nFrom, pFrom->zName) ){
    pFrom = 0;
  }
  pTo = findSchemaEntry(aTo, nTo, zFilter);
  if( pTo && doltliteFindShadowOwner(db, aTo, nTo, pTo->zName) ){
    pTo = 0;
  }
  if( !pFrom && !pTo ) return SQLITE_OK;

  rc = sdAppendRenameIfMatches(pCur, aFrom, nFrom, aTo, nTo,
                               aFromTables, nFromTables,
                               aToTables, nToTables, zFilter, &renamed);
  if( rc!=SQLITE_OK ) return rc;

  if( pTo ){
    if( !pFrom ){
      if( !renamed ){
        return appendSchemaDiffRow(pCur, "", pTo->zName, "", pTo->zSql);
      }
    }else if( pFrom->zSql && pTo->zSql && strcmp(pFrom->zSql, pTo->zSql)!=0 ){
      return appendSchemaDiffRow(pCur, pTo->zName, pTo->zName,
                                 pFrom->zSql, pTo->zSql);
    }
  }else if( pFrom && !renamed ){
    return appendSchemaDiffRow(pCur, pFrom->zName, "", pFrom->zSql, "");
  }

  return SQLITE_OK;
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
  SchemaEntry entry;
  SchemaEntry *aNew;
  int found = 0;
  int i, rc;

  if( !zName ) return SQLITE_OK;
  for(i=0; i<*pnEntry; i++){
    if( (*paEntry)[i].zName && strcmp((*paEntry)[i].zName, zName)==0 ){
      return SQLITE_OK;
    }
  }

  rc = loadSchemaEntryFromCatalog(db, cs, pCache, pCatHash, zName,
                                  &entry, &found);
  if( rc!=SQLITE_OK ) return rc;
  if( !found ) return SQLITE_OK;

  aNew = sqlite3_realloc(*paEntry,
                         (*pnEntry + 1) * (int)sizeof(SchemaEntry));
  if( !aNew ){
    clearSchemaEntry(&entry);
    return SQLITE_NOMEM;
  }
  *paEntry = aNew;
  (*paEntry)[*pnEntry] = entry;
  (*pnEntry)++;
  return SQLITE_OK;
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
  struct TableEntry *pFrom;
  struct TableEntry *pTo;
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

  pTo = doltliteFindTableByName(aToTables, nToTables, zFilter);
  if( pTo && pTo->iTable!=0 ){
    pFrom = sdRenamePartner(db, aFromTables, nFromTables,
                            aToTables, nToTables, pTo, 0, &rc);
    if( rc!=SQLITE_OK ) return rc;
    if( pFrom && pFrom->zName && strcmp(pFrom->zName, zFilter)!=0 ){
      rc = sdAppendSchemaEntryByName(db, cs, pCache, pFromCatHash,
                                     pFrom->zName, paFrom, pnFrom);
      if( rc!=SQLITE_OK ) return rc;
      rc = sdAppendSchemaEntryByName(db, cs, pCache, pToCatHash,
                                     pFrom->zName, paTo, pnTo);
      if( rc!=SQLITE_OK ) return rc;
    }
  }

  pFrom = doltliteFindTableByName(aFromTables, nFromTables, zFilter);
  if( pFrom && pFrom->iTable!=0 ){
    pTo = sdRenamePartner(db, aFromTables, nFromTables,
                          aToTables, nToTables, pFrom, 1, &rc);
    if( rc!=SQLITE_OK ) return rc;
    if( pTo && pTo->zName && strcmp(pTo->zName, zFilter)!=0 ){
      rc = sdAppendSchemaEntryByName(db, cs, pCache, pFromCatHash,
                                     pTo->zName, paFrom, pnFrom);
      if( rc!=SQLITE_OK ) return rc;
      rc = sdAppendSchemaEntryByName(db, cs, pCache, pToCatHash,
                                     pTo->zName, paTo, pnTo);
      if( rc!=SQLITE_OK ) return rc;
    }
  }

  return SQLITE_OK;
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

static int sdConnect(sqlite3 *db, void *pAux, int argc,
    const char *const*argv, sqlite3_vtab **ppVtab, char **pzErr){
  SdVtab *v; int rc;
  (void)pAux; (void)argc; (void)argv; (void)pzErr;
  rc = doltliteVtabConnectSimple(db, sdSchema, sizeof(*v), ppVtab);
  if( rc!=SQLITE_OK ) return rc;
  v = (SdVtab*)*ppVtab;
  v->db = db;
  return SQLITE_OK;
}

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

static int sdResolveOne(
  sqlite3 *db,
  sqlite3_vtab *pVtab,
  const char *zRef,
  const char *zWhich,
  ProllyHash *pCatHash
){
  int rc = doltliteResolveCatalogHashForRef(db, zRef, pCatHash);
  if( rc!=SQLITE_OK ){
    sqlite3_free(pVtab->zErrMsg);
    pVtab->zErrMsg = sqlite3_mprintf(
      "dolt_schema_diff: %s '%s' could not be resolved", zWhich, zRef);
    return SQLITE_ERROR;
  }
  return SQLITE_OK;
}

static int sdResolveRefs(
  sqlite3 *db,
  sqlite3_vtab *pVtab,
  const char *zFromRef,
  const char *zToRef,
  ProllyHash *pFromCatHash,
  ProllyHash *pToCatHash
){
  int rc;

  if( !zFromRef || !zToRef ){
    sqlite3_free(pVtab->zErrMsg);
    pVtab->zErrMsg = sqlite3_mprintf(
      "dolt_schema_diff requires from_ref and to_ref"
    );
    return SQLITE_ERROR;
  }

  rc = sdResolveOne(db, pVtab, zFromRef, "from_ref", pFromCatHash);
  if( rc!=SQLITE_OK ) return rc;
  return sdResolveOne(db, pVtab, zToRef, "to_ref", pToCatHash);
}

static int sdParseArgs(
  sqlite3 *db,
  sqlite3_vtab *pVtab,
  int idxNum,
  int argc,
  sqlite3_value **argv,
  const char **pzFromRef,
  const char **pzToRef,
  const char **pzTableFilter,
  int *pRangeAlloc
){
  int argIdx = 0;
  const char *zFromRef = 0;
  const char *zToRef = 0;
  const char *zTableFilter = 0;
  sqlite3_value *pArg;

  *pRangeAlloc = 0;
  if( (idxNum & 1) && argIdx<argc ){
    pArg = argv[argIdx++];
    if( sqlite3_value_type(pArg)==SQLITE_NULL ) goto null_arg;
    if( doltliteValueHasNul(pArg) ) goto nul_byte_arg;
    zFromRef = (const char*)sqlite3_value_text(pArg);
    if( !zFromRef ) return SQLITE_NOMEM;
  }
  if( (idxNum & 2) && argIdx<argc ){
    pArg = argv[argIdx++];
    if( sqlite3_value_type(pArg)==SQLITE_NULL ) goto null_arg;
    if( doltliteValueHasNul(pArg) ) goto nul_byte_arg;
    zToRef = (const char*)sqlite3_value_text(pArg);
    if( !zToRef ) return SQLITE_NOMEM;
  }
  if( (idxNum & 4) && argIdx<argc ){
    pArg = argv[argIdx++];
    if( sqlite3_value_type(pArg)==SQLITE_NULL ) goto null_arg;
    if( doltliteValueHasNul(pArg) ) goto nul_byte_arg;
    zTableFilter = (const char*)sqlite3_value_text(pArg);
    if( !zTableFilter ) return SQLITE_NOMEM;
  }

  if( zFromRef ){
    char *zRangeFrom = 0;
    char *zRangeTo = 0;
    int rangeType = DOLTLITE_RANGE_NONE;
    int rc;

    rc = doltliteSplitRevisionRange(zFromRef, &zRangeFrom, &zRangeTo,
                                    &rangeType);
    if( rc==SQLITE_OK && (rangeType==DOLTLITE_RANGE_TWO_DOT
                       || rangeType==DOLTLITE_RANGE_THREE_DOT) ){
      ProllyHash probe;

      if( zTableFilter ){
        sqlite3_free(zRangeFrom);
        sqlite3_free(zRangeTo);
        sqlite3_free(pVtab->zErrMsg);
        pVtab->zErrMsg = sqlite3_mprintf(
          "Invalid argument to dolt_schema_diff: %s",
          zFromRef
        );
        return pVtab->zErrMsg ? SQLITE_ERROR : SQLITE_NOMEM;
      }
      if( zToRef ) zTableFilter = zToRef;

      rc = doltliteResolveCatalogHashForRef(db, zRangeFrom, &probe);
      if( rc==SQLITE_OK ){
        rc = doltliteResolveCatalogHashForRef(db, zRangeTo, &probe);
        if( rc!=SQLITE_OK ){
          sqlite3_free(pVtab->zErrMsg);
          pVtab->zErrMsg = sqlite3_mprintf(
            "dolt_schema_diff: to_ref '%s' could not be resolved", zRangeTo);
        }
      }else{
        sqlite3_free(pVtab->zErrMsg);
        pVtab->zErrMsg = sqlite3_mprintf(
          "dolt_schema_diff: from_ref '%s' could not be resolved", zRangeFrom);
      }
      if( rc==SQLITE_OK && rangeType==DOLTLITE_RANGE_THREE_DOT ){
        ProllyHash leftHash, rightHash, ancestor;
        char zAncestor[PROLLY_HASH_SIZE*2+1];
        rc = doltliteResolveRef(db, zRangeFrom, &leftHash);
        if( rc==SQLITE_OK ) rc = doltliteResolveRef(db, zRangeTo, &rightHash);
        if( rc==SQLITE_OK ){
          if( prollyHashIsEmpty(&leftHash) || prollyHashIsEmpty(&rightHash) ){
            sqlite3_free(pVtab->zErrMsg);
            pVtab->zErrMsg = sqlite3_mprintf(
              "dolt_schema_diff: three-dot range requires commit refs");
            rc = SQLITE_ERROR;
          }else{
            rc = doltliteFindAncestor(db, &leftHash, &rightHash, &ancestor);
          }
        }
        if( rc==SQLITE_OK ){
          doltliteHashToHex(&ancestor, zAncestor);
          sqlite3_free(zRangeFrom);
          zRangeFrom = sqlite3_mprintf("%s", zAncestor);
          if( !zRangeFrom ) rc = SQLITE_NOMEM;
        }
      }
      if( rc!=SQLITE_OK ){
        sqlite3_free(zRangeFrom);
        sqlite3_free(zRangeTo);
        return rc==SQLITE_NOMEM ? rc : SQLITE_ERROR;
      }

      zFromRef = zRangeFrom;
      zToRef = zRangeTo;
      *pRangeAlloc = 1;
    }else{
      sqlite3_free(zRangeFrom);
      sqlite3_free(zRangeTo);
      if( rc==SQLITE_NOMEM ) return rc;
      if( rc!=SQLITE_NOTFOUND || !zToRef ){
        sqlite3_free(pVtab->zErrMsg);
        pVtab->zErrMsg = sqlite3_mprintf(
          "Invalid argument to dolt_schema_diff: %s",
          zFromRef
        );
        return SQLITE_ERROR;
      }
    }
  }

  *pzFromRef = zFromRef;
  *pzToRef = zToRef;
  *pzTableFilter = zTableFilter;
  return SQLITE_OK;

null_arg:
  sqlite3_free(pVtab->zErrMsg);
  pVtab->zErrMsg = sqlite3_mprintf(
      "dolt_schema_diff: invalid argument: NULL");
  return pVtab->zErrMsg ? SQLITE_ERROR : SQLITE_NOMEM;

nul_byte_arg:
  sqlite3_free(pVtab->zErrMsg);
  pVtab->zErrMsg = sqlite3_mprintf(
      "dolt_schema_diff: invalid argument: contains a NUL byte");
  return pVtab->zErrMsg ? SQLITE_ERROR : SQLITE_NOMEM;
}

static int sdFilter(sqlite3_vtab_cursor *cur,
    int idxNum, const char *idxStr, int argc, sqlite3_value **argv){
  SdCursor *c = (SdCursor*)cur;
  SdVtab *v = (SdVtab*)cur->pVtab;
  sqlite3 *db = v->db;
  ChunkStore *cs = doltliteGetChunkStore(db);
  void *pBt;
  ProllyCache *pCache;
  const char *zFromRef = 0, *zToRef = 0;
  const char *zTableFilter = 0;
  ProllyHash fromCatHash, toCatHash;
  SchemaEntry *aFrom = 0, *aTo = 0;
  int nFrom = 0, nTo = 0;
  struct TableEntry *aFromTables = 0, *aToTables = 0;
  int nFromTables = 0, nToTables = 0, freeRangeRefs = 0;
  int rc;
  (void)idxStr;

  freeSchemaDiffRows(c);
  c->iRow = 0;

  if( !cs ) return SQLITE_OK;
  pBt = doltliteGetBtShared(db);
  if( !pBt ) return SQLITE_OK;
  pCache = doltliteGetCache(db);

  rc = sdParseArgs(db, &v->base, idxNum, argc, argv,
                   &zFromRef, &zToRef, &zTableFilter, &freeRangeRefs);
  if( rc!=SQLITE_OK ) return rc;

  rc = sdResolveRefs(db, &v->base, zFromRef, zToRef, &fromCatHash, &toCatHash);
  if( rc!=SQLITE_OK ) goto sd_filter_done;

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
  freeSchemaEntries(aFrom, nFrom);
  freeSchemaEntries(aTo, nTo);
  doltliteFreeCatalog(aFromTables, nFromTables);
  doltliteFreeCatalog(aToTables, nToTables);
  if( freeRangeRefs ){
    sqlite3_free((char*)zFromRef);
    sqlite3_free((char*)zToRef);
  }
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
  0, 0, sdConnect, sdBestIndex, doltliteVtabDisconnect, 0,
  sdOpen, sdClose, sdFilter, sdNext, sdEof,
  sdColumn, sdRowid,
  0,0,0,0,0,0,0,0,0,0,0,0
};

int doltliteSchemaDiffRegister(sqlite3 *db){
  return doltliteCreateShieldedModule(db, "dolt_schema_diff", &schemaDiffModule, 0);
}

#endif
