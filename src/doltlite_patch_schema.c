#ifdef DOLTLITE_PROLLY

#include "doltlite_patch_int.h"
#include "doltlite_diff_vtab.h"
#include "prolly_cursor.h"
#include <string.h>

static int patchIsTable(const SchemaEntry *p){
  return p && p->zType && sqlite3_stricmp(p->zType, "table")==0
      && p->zName && sqlite3_strnicmp(p->zName, "sqlite_", 7)!=0;
}

SchemaEntry *patchFindTableSchema(SchemaEntry *a, int n,
                                  const char *zName){
  SchemaEntry *p = findSchemaEntry(a, n, zName);
  return patchIsTable(p) ? p : 0;
}

static int patchTableCmp(const void *a, const void *b){
  const PatchTable *pA = (const PatchTable*)a;
  const PatchTable *pB = (const PatchTable*)b;
  const char *zA = pA->zToName ? pA->zToName : pA->zFromName;
  const char *zB = pB->zToName ? pB->zToName : pB->zFromName;
  return strcmp(zA, zB);
}

static int patchRootsShareKey(
  sqlite3 *db,
  const struct TableEntry *pFrom,
  const struct TableEntry *pTo
){
  ChunkStore *cs;
  ProllyCache *cache;
  ProllyCursor fromCur, toCur;
  int rc, res, found = 0;
  if( pFrom->flags!=pTo->flags
   || prollyHashIsEmpty(&pFrom->root)
   || prollyHashIsEmpty(&pTo->root) ) return 0;
  cs = doltliteGetChunkStore(db);
  cache = doltliteGetCache(db);
  if( !cs || !cache ) return 0;
  prollyCursorInit(&fromCur,cs,cache,&pFrom->root,pFrom->flags);
  prollyCursorInit(&toCur,cs,cache,&pTo->root,pTo->flags);
  rc = prollyCursorFirst(&fromCur,&res);
  if( rc==SQLITE_OK && res!=0 ) rc = SQLITE_DONE;
  while( rc==SQLITE_OK && prollyCursorIsValid(&fromCur) ){
    if( pFrom->flags & BTREE_INTKEY ){
      rc = prollyCursorSeekInt(&toCur,prollyCursorIntKey(&fromCur),&res);
    }else{
      const u8 *pKey = 0;
      int nKey = 0;
      prollyCursorKey(&fromCur,&pKey,&nKey);
      rc = prollyCursorSeekBlob(&toCur,pKey,nKey,&res);
    }
    if( rc==SQLITE_OK && res==0 && prollyCursorIsValid(&toCur) ){
      found = 1;
      break;
    }
    if( rc==SQLITE_OK ) rc = prollyCursorNext(&fromCur);
  }
  prollyCursorClose(&fromCur);
  prollyCursorClose(&toCur);
  return found;
}

static const char *patchSkipSqlNonCode(const char *z, const char *zEnd){
  char c = *z;
  if( c=='"' || c=='`' || c=='\'' ){
    z++;
    while( (!zEnd || z<zEnd) && *z ){
      if( *z==c ){
        if( (!zEnd || z+1<zEnd) && z[1]==c ){ z += 2; continue; }
        return z + 1;
      }
      z++;
    }
    return z;
  }
  if( c=='[' ){
    z++;
    while( (!zEnd || z<zEnd) && *z && *z!=']' ) z++;
    return ((!zEnd || z<zEnd) && *z==']') ? z + 1 : z;
  }
  if( c=='-' && (!zEnd || z+1<zEnd) && z[1]=='-' ){
    z += 2;
    while( (!zEnd || z<zEnd) && *z && *z!='\n' ) z++;
    return ((!zEnd || z<zEnd) && *z=='\n') ? z + 1 : z;
  }
  if( c=='/' && (!zEnd || z+1<zEnd) && z[1]=='*' ){
    z += 2;
    while( (!zEnd || z<zEnd) && *z ){
      if( *z=='*' && (!zEnd || z+1<zEnd) && z[1]=='/' ) return z + 2;
      z++;
    }
    return z;
  }
  return 0;
}

/* First '(' outside quotes and comments. */
static const char *patchSchemaBody(const char *zSql){
  const char *z = zSql;
  while( *z ){
    const char *zNext = patchSkipSqlNonCode(z, 0);
    if( zNext ){
      z = zNext;
    }else if( *z=='(' ){
      return z;
    }else{
      z++;
    }
  }
  return 0;
}

static int patchIsRenamePair(
  sqlite3 *db,
  const struct TableEntry *pFrom,
  const struct TableEntry *pTo,
  const SchemaEntry *pFromSchema,
  const SchemaEntry *pToSchema
){
  const char *zFromBody;
  const char *zToBody;
  if( pFrom->iIdent==0 || pFrom->iIdent!=pTo->iIdent ) return 0;
  if( prollyHashCompare(&pFrom->root,&pTo->root)==0 ) return 1;
  if( !pFromSchema || !pToSchema ) return 0;
  zFromBody = patchSchemaBody(pFromSchema->zSql);
  zToBody = patchSchemaBody(pToSchema->zSql);
  if( !zFromBody || !zToBody || strcmp(zFromBody,zToBody)!=0 ) return 0;
  return patchRootsShareKey(db,pFrom,pTo);
}

int patchBuildTables(
  sqlite3 *db,
  SchemaEntry *aFromSchema, int nFromSchema,
  SchemaEntry *aToSchema, int nToSchema,
  struct TableEntry *aFromTable, int nFromTable,
  struct TableEntry *aToTable, int nToTable,
  PatchTable **ppTable, int *pnTable
){
  PatchTable *aOut = 0;
  u8 *aFromUsed = 0;
  u8 *aFromVtabUsed = 0;
  int nOut = 0, nOutAlloc = 0;
  int i, rc = SQLITE_OK;
  if( nFromTable>0 ){
    aFromUsed = sqlite3_malloc64((sqlite3_uint64)nFromTable);
    if( !aFromUsed ){ rc = SQLITE_NOMEM; goto fail; }
    memset(aFromUsed,0,(size_t)nFromTable);
  }
  if( nFromSchema>0 ){
    aFromVtabUsed = sqlite3_malloc64((sqlite3_uint64)nFromSchema);
    if( !aFromVtabUsed ){ rc = SQLITE_NOMEM; goto fail; }
    memset(aFromVtabUsed,0,(size_t)nFromSchema);
  }
  for(i=0; i<nToTable; i++){
    struct TableEntry *pTo = &aToTable[i];
    struct TableEntry *pFrom = 0;
    SchemaEntry *pToSchema;
    int jFrom = -1;
    int j;
    if( pTo->iTable<=1 || !pTo->zName ) continue;
    if( doltliteFindShadowOwner(db, aToSchema, nToSchema, pTo->zName) ) continue;
    pToSchema = patchFindTableSchema(aToSchema, nToSchema, pTo->zName);
    if( !pToSchema ) continue;
    /* Names identify ordinary changes. Infer a rename from page number only if
    ** the old name disappeared and roots are equal, or schemas match with a surviving key. */
    for(j=0; j<nFromTable; j++){
      if( aFromUsed[j] || !aFromTable[j].zName ) continue;
      if( doltliteFindShadowOwner(db, aFromSchema, nFromSchema,
                                  aFromTable[j].zName) ) continue;
      if( strcmp(aFromTable[j].zName,pTo->zName)==0 ){
        pFrom=&aFromTable[j]; jFrom=j; break;
      }
    }
    if( !pFrom ){
      for(j=0; j<nFromTable; j++){
        SchemaEntry *pFromSchema;
        if( aFromUsed[j] || !aFromTable[j].zName ) continue;
        if( doltliteFindShadowOwner(db, aFromSchema, nFromSchema,
                                    aFromTable[j].zName) ) continue;
        if( doltliteFindTableByName(aToTable,nToTable,aFromTable[j].zName) ){
          continue;
        }
        pFromSchema = patchFindTableSchema(aFromSchema,nFromSchema,
                                           aFromTable[j].zName);
        if( patchIsRenamePair(db,&aFromTable[j],pTo,pFromSchema,pToSchema) ){
          pFrom=&aFromTable[j]; jFrom=j; break;
        }
      }
    }
    rc = DOLTLITE_GROW_ARRAY(&aOut, &nOutAlloc, nOut+1, 16);
    if( rc!=SQLITE_OK ) goto fail;
    memset(&aOut[nOut], 0, sizeof(PatchTable));
    aOut[nOut].pToTable = pTo;
    aOut[nOut].pToSchema = pToSchema;
    aOut[nOut].zToName = pTo->zName;
    if( pFrom && pFrom->iTable>1 && pFrom->zName ){
      aFromUsed[jFrom]=1;
      aOut[nOut].pFromTable = pFrom;
      aOut[nOut].zFromName = pFrom->zName;
      aOut[nOut].pFromSchema = patchFindTableSchema(aFromSchema, nFromSchema,
                                                    pFrom->zName);
    }
    nOut++;
  }
  for(i=0; i<nFromTable; i++){
    struct TableEntry *pFrom = &aFromTable[i];
    if( aFromUsed[i] || pFrom->iTable<=1 || !pFrom->zName ) continue;
    if( doltliteFindShadowOwner(db, aFromSchema, nFromSchema, pFrom->zName) ){
      continue;
    }
    if( !patchFindTableSchema(aFromSchema, nFromSchema, pFrom->zName) ) continue;
    rc = DOLTLITE_GROW_ARRAY(&aOut, &nOutAlloc, nOut+1, 16);
    if( rc!=SQLITE_OK ) goto fail;
    memset(&aOut[nOut], 0, sizeof(PatchTable));
    aOut[nOut].pFromTable = pFrom;
    aOut[nOut].pFromSchema = patchFindTableSchema(aFromSchema, nFromSchema,
                                                  pFrom->zName);
    aOut[nOut].zFromName = pFrom->zName;
    nOut++;
  }
  /* Add virtual tables (rootpage == 0 in sqlite_master) so they are patched
  ** via CREATE VIRTUAL TABLE / DROP TABLE / logical DML rather than raw
  ** shadow-table DDL/DML. */
  for(i=0; i<nToSchema; i++){
    SchemaEntry *pToVtab = &aToSchema[i];
    SchemaEntry *pFromVtab = 0;
    int j, jFrom = -1;
    if( !doltliteSchemaEntryIsVtab(pToVtab) ) continue;
    for(j=0; j<nFromSchema; j++){
      if( aFromVtabUsed[j] || !doltliteSchemaEntryIsVtab(&aFromSchema[j]) ){
        continue;
      }
      if( strcmp(aFromSchema[j].zName, pToVtab->zName)==0 ){
        pFromVtab = &aFromSchema[j];
        jFrom = j;
        break;
      }
    }
    rc = DOLTLITE_GROW_ARRAY(&aOut, &nOutAlloc, nOut+1, 16);
    if( rc!=SQLITE_OK ) goto fail;
    memset(&aOut[nOut], 0, sizeof(PatchTable));
    aOut[nOut].isVirtual = 1;
    aOut[nOut].pToSchema = pToVtab;
    aOut[nOut].zToName = pToVtab->zName;
    if( pFromVtab ){
      aFromVtabUsed[jFrom] = 1;
      aOut[nOut].pFromSchema = pFromVtab;
      aOut[nOut].zFromName = pFromVtab->zName;
      doltliteVtabCompareShadows(
          db, pFromVtab, aFromTable, nFromTable,
          pToVtab, aToTable, nToTable,
          &aOut[nOut].vtabDataChanged, 0);
    }
    nOut++;
  }
  for(i=0; i<nFromSchema; i++){
    SchemaEntry *pFromVtab = &aFromSchema[i];
    if( aFromVtabUsed[i] || !doltliteSchemaEntryIsVtab(pFromVtab) ) continue;
    rc = DOLTLITE_GROW_ARRAY(&aOut, &nOutAlloc, nOut+1, 16);
    if( rc!=SQLITE_OK ) goto fail;
    memset(&aOut[nOut], 0, sizeof(PatchTable));
    aOut[nOut].isVirtual = 1;
    aOut[nOut].pFromSchema = pFromVtab;
    aOut[nOut].zFromName = pFromVtab->zName;
    nOut++;
  }
  qsort(aOut, (size_t)nOut, sizeof(PatchTable), patchTableCmp);
  sqlite3_free(aFromVtabUsed);
  sqlite3_free(aFromUsed);
  *ppTable = aOut;
  *pnTable = nOut;
  return SQLITE_OK;
fail:
  sqlite3_free(aFromVtabUsed);
  sqlite3_free(aFromUsed);
  sqlite3_free(aOut);
  return rc;
}

typedef struct PatchFkEdge PatchFkEdge;
struct PatchFkEdge {
  int iParent;
  int iChild;
};

static int patchSqlIsUniqueIndex(const char *zSql){
  int t1 = 0, t2 = 0, n = 0;
  const char *z = zSql;
  if( !z ) return 0;
  while( *z ){
    n = sqlite3GetToken((const u8*)z, &t1);
    z += n;
    if( t1!=TK_SPACE ) break;
  }
  if( t1!=TK_CREATE ) return 0;
  while( *z ){
    n = sqlite3GetToken((const u8*)z, &t2);
    z += n;
    if( t2!=TK_SPACE ) break;
  }
  return t2==TK_UNIQUE;
}

static int patchTableHasInlineUnique(const Table *pTab){
  Index *pIdx;
  if( !pTab ) return 0;
  for(pIdx = pTab->pIndex; pIdx; pIdx = pIdx->pNext){
    if( IsUniqueIndex(pIdx) && !IsPrimaryKeyIndex(pIdx) ) return 1;
  }
  return 0;
}

static int patchFindTableByName(const PatchTable *aTable, int nTable,
                                const char *zName, int bToName){
  int i;
  if( !zName ) return -1;
  for(i=0; i<nTable; i++){
    const char *zCand = bToName ? aTable[i].zToName : aTable[i].zFromName;
    if( zCand && sqlite3_stricmp(zCand, zName)==0 ){
      return i;
    }
  }
  return -1;
}

static int patchAddFkEdge(
  PatchFkEdge **ppEdge, int *pnEdge, int *pnAlloc,
  int iParent, int iChild
){
  int k, rc;
  for(k=0; k<*pnEdge; k++){
    if( (*ppEdge)[k].iParent==iParent && (*ppEdge)[k].iChild==iChild ){
      return SQLITE_OK;
    }
  }
  rc = DOLTLITE_GROW_ARRAY(ppEdge, pnAlloc, *pnEdge + 1, 16);
  if( rc!=SQLITE_OK ) return rc;
  (*ppEdge)[*pnEdge].iParent = iParent;
  (*ppEdge)[*pnEdge].iChild = iChild;
  (*pnEdge)++;
  return SQLITE_OK;
}

#ifndef SQLITE_OMIT_FOREIGN_KEY
static int patchCollectFkEdges(
  PatchTable *aTable, int nTable, int iChild,
  Table *pTab, int bToName,
  PatchFkEdge **ppEdge, int *pnEdge, int *pnAlloc
){
  FKey *pFk;
  int rc = SQLITE_OK;
  if( !pTab || !IsOrdinaryTable(pTab) ) return SQLITE_OK;
  for(pFk = pTab->u.tab.pFKey; pFk && rc==SQLITE_OK; pFk = pFk->pNextFrom){
    int iParent = patchFindTableByName(aTable, nTable, pFk->zTo, bToName);
    if( iParent>=0 ){
      aTable[iParent].isFkParent = 1;
      if( iParent!=iChild ){
        aTable[iChild].isFkChild = 1;
        rc = patchAddFkEdge(ppEdge, pnEdge, pnAlloc, iParent, iChild);
      }
    }
  }
  return rc;
}
#endif

/* Precompute UNIQUE-constraint presence, contentless shadow vtab flag, and
** FK relationships across tables, then topologically sort aTable[] into
** parent-before-child order with alphabetical tie-breaking (so tables
** without FK edges keep exact alphabetical order). */
int patchOrderTables(
  PatchTable *aTable, int nTable,
  SchemaEntry *aFromSchema, int nFromSchema,
  SchemaEntry *aToSchema, int nToSchema,
  int *pnFkEdge, int *pbAnyFkUnique
){
  sqlite3 *tmpFrom = 0;
  sqlite3 *tmpTo = 0;
  PatchFkEdge *aEdge = 0;
  int nEdge = 0, nEdgeAlloc = 0;
  int *aInDeg = 0;
  u8 *aPlaced = 0;
  PatchTable *aSorted = 0;
  int i, j, k, rc = SQLITE_OK;

  *pnFkEdge = 0;
  *pbAnyFkUnique = 0;
  if( nTable<=0 ) return SQLITE_OK;

  rc = doltliteOpenSchemaScratchDb(0, &tmpFrom);
  if( rc!=SQLITE_OK ) goto done;
  rc = doltliteOpenSchemaScratchDb(0, &tmpTo);
  if( rc!=SQLITE_OK ) goto done;

  for(i=0; i<nTable; i++){
    if( aTable[i].isVirtual ){
      if( aTable[i].pToSchema && aTable[i].pToSchema->zSql ){
        int execRc = doltliteExecStoredSql(tmpTo, aTable[i].pToSchema->zSql);
        if( execRc==SQLITE_NOMEM ){ rc = SQLITE_NOMEM; goto done; }
      }
      continue;
    }
    if( aTable[i].pFromSchema && aTable[i].pFromSchema->zSql ){
      int execRc = sqlite3_exec(tmpFrom, aTable[i].pFromSchema->zSql, 0, 0, 0);
      if( execRc==SQLITE_NOMEM ){ rc = SQLITE_NOMEM; goto done; }
    }
    if( aTable[i].pToSchema && aTable[i].pToSchema->zSql ){
      int execRc = sqlite3_exec(tmpTo, aTable[i].pToSchema->zSql, 0, 0, 0);
      if( execRc==SQLITE_NOMEM ){ rc = SQLITE_NOMEM; goto done; }
    }
  }
  /* Force SQLite to populate the in-memory schema tables before sqlite3FindTable. */
  rc = sqlite3_exec(tmpFrom, "SELECT 1 FROM main.sqlite_schema LIMIT 1", 0, 0, 0);
  if( rc!=SQLITE_OK ) goto done;
  rc = sqlite3_exec(tmpTo, "SELECT 1 FROM main.sqlite_schema LIMIT 1", 0, 0, 0);
  if( rc!=SQLITE_OK ) goto done;

  for(i=0; i<nTable && rc==SQLITE_OK; i++){
    Table *pFromTab = 0;
    Table *pToTab = 0;
    if( aTable[i].isVirtual ){
      if( aTable[i].zToName ){
        pToTab = sqlite3FindTable(tmpTo, aTable[i].zToName, "main");
        if( doltliteVtabContentMode(pToTab)==DOLTLITE_VTAB_MODE_SHADOW ){
          aTable[i].isShadowVtab = 1;
        }
      }
      continue;
    }
    if( aTable[i].zFromName ){
      pFromTab = sqlite3FindTable(tmpFrom, aTable[i].zFromName, "main");
    }
    if( aTable[i].zToName ){
      pToTab = sqlite3FindTable(tmpTo, aTable[i].zToName, "main");
    }
    if( patchTableHasInlineUnique(pFromTab)
     || patchTableHasInlineUnique(pToTab) ){
      aTable[i].bHasUnique = 1;
    }else if( aTable[i].zFromName ){
      for(j=0; j<nFromSchema; j++){
        SchemaEntry *p = &aFromSchema[j];
        SchemaEntry *q;
        if( !p->zType || sqlite3_stricmp(p->zType, "index")!=0 ) continue;
        if( !p->zTblName || sqlite3_stricmp(p->zTblName, aTable[i].zFromName)!=0 ){
          continue;
        }
        if( !p->zSql || !patchSqlIsUniqueIndex(p->zSql) ) continue;
        q = findSchemaEntryByType(aToSchema, nToSchema, "index", p->zName);
        if( q && q->zSql && strcmp(p->zSql, q->zSql)==0 ){
          aTable[i].bHasUnique = 1;
          break;
        }
      }
    }
#ifndef SQLITE_OMIT_FOREIGN_KEY
    rc = patchCollectFkEdges(aTable, nTable, i, pFromTab, 0,
                             &aEdge, &nEdge, &nEdgeAlloc);
    if( rc==SQLITE_OK ){
      rc = patchCollectFkEdges(aTable, nTable, i, pToTab, 1,
                               &aEdge, &nEdge, &nEdgeAlloc);
    }
#endif
  }
  if( rc!=SQLITE_OK ) goto done;

  if( nEdge>0 ){
    aInDeg = sqlite3_malloc64((sqlite3_uint64)nTable * sizeof(int));
    aPlaced = sqlite3_malloc64((sqlite3_uint64)nTable);
    aSorted = sqlite3_malloc64((sqlite3_uint64)nTable * sizeof(PatchTable));
    if( !aInDeg || !aPlaced || !aSorted ){ rc = SQLITE_NOMEM; goto done; }
    memset(aInDeg, 0, (size_t)nTable * sizeof(int));
    memset(aPlaced, 0, (size_t)nTable);
    for(k=0; k<nEdge; k++){
      aInDeg[aEdge[k].iChild]++;
    }
    for(k=0; k<nTable; k++){
      int pick = -1;
      for(i=0; i<nTable; i++){
        if( !aPlaced[i] && aInDeg[i]==0 ){ pick = i; break; }
      }
      if( pick<0 ){
        /* Cycle: break deterministically in alphabetical order. */
        for(i=0; i<nTable; i++){
          if( !aPlaced[i] ){ pick = i; break; }
        }
      }
      aPlaced[pick] = 1;
      aSorted[k] = aTable[pick];
      for(j=0; j<nEdge; j++){
        if( aEdge[j].iParent==pick && !aPlaced[aEdge[j].iChild] ){
          aInDeg[aEdge[j].iChild]--;
        }
      }
    }
    memcpy(aTable, aSorted, (size_t)nTable * sizeof(PatchTable));
  }

  *pnFkEdge = nEdge;
  for(i=0; i<nTable; i++){
    if( (aTable[i].isFkParent || aTable[i].isFkChild) && aTable[i].bHasUnique ){
      *pbAnyFkUnique = 1;
      break;
    }
  }

done:
  sqlite3_free(aSorted);
  sqlite3_free(aPlaced);
  sqlite3_free(aInDeg);
  sqlite3_free(aEdge);
  if( tmpFrom ) sqlite3_close(tmpFrom);
  if( tmpTo ) sqlite3_close(tmpTo);
  return rc;
}

void patchSchemaClear(PatchSchema *p){
  doltliteFreeColInfo(&p->col);
  sqlite3_free(p->aPk);
  if( p->db ) sqlite3_close(p->db);
  memset(p, 0, sizeof(*p));
}

int patchSchemaLoad(const SchemaEntry *pEntry, PatchSchema *pOut){
  sqlite3_stmt *pStmt = 0;
  char *zPragma = 0;
  int rc;
  int i = 0;
  memset(pOut, 0, sizeof(*pOut));
  if( !pEntry || !pEntry->zSql ) return SQLITE_NOTFOUND;
  rc = doltliteOpenSchemaScratchDb(0, &pOut->db);
  if( rc!=SQLITE_OK ) goto done;
  rc = sqlite3_exec(pOut->db, pEntry->zSql, 0, 0, 0);
  if( rc!=SQLITE_OK ) goto done;
  /* Omit generated columns. SQLite rejects INSERT/UPDATE of a GENERATED
  ** ALWAYS column, and table_info (used for aPk) skips them too. */
  rc = doltliteGetColumnNames(pOut->db, pEntry->zName, &pOut->col);
  if( rc==SQLITE_OK ){
    rc = doltliteLoadColumnDeclarations(pOut->db, pEntry->zName, &pOut->col);
  }
  if( rc!=SQLITE_OK ) goto done;
  pOut->aPk = sqlite3_malloc64((sqlite3_uint64)pOut->col.nCol*sizeof(int));
  if( pOut->col.nCol && !pOut->aPk ){ rc = SQLITE_NOMEM; goto done; }
  memset(pOut->aPk, 0, (size_t)pOut->col.nCol*sizeof(int));
  zPragma = sqlite3_mprintf("PRAGMA main.table_info(\"%w\")", pEntry->zName);
  if( !zPragma ){ rc = SQLITE_NOMEM; goto done; }
  rc = sqlite3_prepare_v2(pOut->db, zPragma, -1, &pStmt, 0);
  if( rc!=SQLITE_OK ) goto done;
  while( (rc=sqlite3_step(pStmt))==SQLITE_ROW && i<pOut->col.nCol ){
    pOut->aPk[i++] = sqlite3_column_int(pStmt, 5);
  }
  if( rc==SQLITE_DONE ) rc = SQLITE_OK;
  if( rc==SQLITE_OK ){
    pOut->pTab = sqlite3FindTable(pOut->db, pEntry->zName, "main");
  }
done:
  sqlite3_finalize(pStmt);
  sqlite3_free(zPragma);
  if( rc!=SQLITE_OK ) patchSchemaClear(pOut);
  return rc;
}

int patchAppendAssociated(
  PatchCursor *pCur,
  const char *zTable,
  SchemaEntry *aSchema,
  int nSchema
){
  int i, rc;
  for(i=0; i<nSchema; i++){
    SchemaEntry *p = &aSchema[i];
    if( !p->zTblName || strcmp(p->zTblName, zTable)!=0 || !p->zSql ) continue;
    if( p->zType && sqlite3_stricmp(p->zType,"index")==0 ){
      rc = patchAppendRow(pCur, zTable, "schema", p->zSql);
      if( rc!=SQLITE_OK ) return rc;
    }
  }
  return SQLITE_OK;
}

static int patchAppendDropObject(PatchCursor *pCur, const char *zTable,
                                 const SchemaEntry *p){
  char *zSql;
  int rc;
  if( !p->zType || !p->zName ) return SQLITE_OK;
  if( sqlite3_stricmp(p->zType,"index")!=0
   && sqlite3_stricmp(p->zType,"trigger")!=0 ) return SQLITE_OK;
  zSql = sqlite3_mprintf("DROP %s \"%w\"", p->zType, p->zName);
  if( !zSql ) return SQLITE_NOMEM;
  rc = patchAppendRow(pCur, zTable, "schema", zSql);
  sqlite3_free(zSql);
  return rc;
}

int patchAppendAllObjectDrops(
  PatchCursor *pCur, const char *zTable,
  SchemaEntry *aFrom, int nFrom
){
  int i, rc;
  for(i=0; i<nFrom; i++){
    SchemaEntry *p = &aFrom[i];
    if( !p->zTblName || sqlite3_stricmp(p->zTblName, zTable)!=0 ) continue;
    if( !p->zSql || !p->zType ) continue;
    if( sqlite3_stricmp(p->zType, "index")!=0
     && sqlite3_stricmp(p->zType, "trigger")!=0 ) continue;
    rc = patchAppendDropObject(pCur, zTable, p);
    if( rc!=SQLITE_OK ) return rc;
  }
  return SQLITE_OK;
}

int patchAppendObjectDrops(
  PatchCursor *pCur, const char *zTable,
  SchemaEntry *aFrom, int nFrom,
  SchemaEntry *aTo, int nTo
){
  int i, rc;
  for(i=0; i<nFrom; i++){
    SchemaEntry *p = &aFrom[i];
    SchemaEntry *q;
    if( !p->zTblName || sqlite3_stricmp(p->zTblName,zTable)!=0 ) continue;
    if( !p->zSql || !p->zType ) continue;
    q = findSchemaEntryByType(aTo, nTo, p->zType, p->zName);
    /* Drop every trigger on a changed table so patch DML does not fire them. */
    if( sqlite3_stricmp(p->zType,"trigger")==0
     || !q || !q->zSql || strcmp(p->zSql,q->zSql)!=0 ){
      rc = patchAppendDropObject(pCur, zTable, p);
      if( rc!=SQLITE_OK ) return rc;
    }
  }
  return SQLITE_OK;
}

int patchAppendIndexCreates(
  PatchCursor *pCur, const char *zTable,
  SchemaEntry *aFrom, int nFrom,
  SchemaEntry *aTo, int nTo
){
  int i, rc;
  for(i=0; i<nTo; i++){
    SchemaEntry *p = &aTo[i];
    SchemaEntry *q;
    if( !p->zTblName || sqlite3_stricmp(p->zTblName,zTable)!=0 || !p->zSql ) continue;
    if( !p->zType || sqlite3_stricmp(p->zType,"index")!=0 ) continue;
    q = findSchemaEntryByType(aFrom, nFrom, "index", p->zName);
    if( !q || !q->zSql || strcmp(q->zSql,p->zSql)!=0 ){
      rc = patchAppendRow(pCur, zTable, "schema", p->zSql);
      if( rc!=SQLITE_OK ) return rc;
    }
  }
  return SQLITE_OK;
}

/* Emit view-trigger drops (bDrop=1, iterating aFrom) or creates (bDrop=0,
** iterating aTo) whenever the owning view or the trigger itself changed. */
int patchAppendViewTriggers(
  PatchCursor *pCur, const char *zFilter,
  SchemaEntry *aFrom, int nFrom,
  SchemaEntry *aTo, int nTo,
  int bDrop, int *pFound
){
  SchemaEntry *aSrc = bDrop ? aFrom : aTo;
  int nSrc = bDrop ? nFrom : nTo;
  SchemaEntry *aOther = bDrop ? aTo : aFrom;
  int nOther = bDrop ? nTo : nFrom;
  int i, rc;
  for(i=0; i<nSrc; i++){
    SchemaEntry *p = &aSrc[i];
    SchemaEntry *pSrcView, *pOtherView, *pOtherTrig;
    int bViewChanged;
    if( !p->zType || sqlite3_stricmp(p->zType, "trigger")!=0 ) continue;
    if( !p->zName || !p->zTblName || !p->zSql ) continue;
    pSrcView = findSchemaEntryByType(aSrc, nSrc, "view", p->zTblName);
    if( !pSrcView ) continue;
    if( zFilter && sqlite3_stricmp(zFilter, pSrcView->zName)!=0 ) continue;
    if( pFound ) *pFound = 1;
    pOtherView = findSchemaEntryByType(aOther, nOther, "view", pSrcView->zName);
    bViewChanged = !pOtherView || !pOtherView->zSql || !pSrcView->zSql
                || strcmp(pSrcView->zSql, pOtherView->zSql)!=0;
    pOtherTrig = findSchemaEntryByType(aOther, nOther, "trigger", p->zName);
    if( bViewChanged
     || !pOtherTrig || !pOtherTrig->zSql || !pOtherTrig->zTblName
     || sqlite3_stricmp(p->zTblName, pOtherTrig->zTblName)!=0
     || strcmp(p->zSql, pOtherTrig->zSql)!=0 ){
      if( bDrop ){
        rc = patchAppendDropObject(pCur, pSrcView->zName, p);
      }else{
        rc = patchAppendRow(pCur, pSrcView->zName, "schema", p->zSql);
      }
      if( rc!=SQLITE_OK ) return rc;
    }
  }
  return SQLITE_OK;
}

/* Views are not in the table walk. Drop views first (bDrop=1, iterating aFrom
** for name reuse); create last (bDrop=0, iterating aTo since they may
** reference tables/triggers). */
int patchAppendViewObjects(
  PatchCursor *pCur, const char *zFilter,
  SchemaEntry *aFrom, int nFrom,
  SchemaEntry *aTo, int nTo,
  int bDrop, int *pFound
){
  SchemaEntry *aSrc = bDrop ? aFrom : aTo;
  int nSrc = bDrop ? nFrom : nTo;
  SchemaEntry *aOther = bDrop ? aTo : aFrom;
  int nOther = bDrop ? nTo : nFrom;
  int i, rc;
  for(i=0; i<nSrc; i++){
    SchemaEntry *p = &aSrc[i];
    SchemaEntry *q;
    if( !p->zType || sqlite3_stricmp(p->zType,"view")!=0 ) continue;
    if( !p->zName || !p->zSql ) continue;
    if( zFilter && sqlite3_stricmp(zFilter,p->zName)!=0 ) continue;
    if( pFound ) *pFound = 1;
    q = findSchemaEntryByType(aOther, nOther, "view", p->zName);
    if( !q || !q->zSql || strcmp(p->zSql,q->zSql)!=0 ){
      if( bDrop ){
        char *zSql = sqlite3_mprintf("DROP VIEW \"%w\"", p->zName);
        if( !zSql ) return SQLITE_NOMEM;
        rc = patchAppendRow(pCur, p->zName, "schema", zSql);
        sqlite3_free(zSql);
      }else{
        rc = patchAppendRow(pCur, p->zName, "schema", p->zSql);
      }
      if( rc!=SQLITE_OK ) return rc;
    }
  }
  return SQLITE_OK;
}

int patchAppendTargetTriggers(
  PatchCursor *pCur,
  const PatchTable *pTable,
  SchemaEntry *aTo,
  int nTo
){
  int i, rc;
  if( !pTable->pToSchema ) return SQLITE_OK;
  for(i=0; i<nTo; i++){
    SchemaEntry *p = &aTo[i];
    if( !p->zTblName || sqlite3_stricmp(p->zTblName,pTable->zToName)!=0 || !p->zSql ){
      continue;
    }
    if( !p->zType || sqlite3_stricmp(p->zType,"trigger")!=0 ) continue;
    rc = patchAppendRow(pCur,pTable->zToName,"schema",p->zSql);
    if( rc!=SQLITE_OK ) return rc;
  }
  return SQLITE_OK;
}

static int patchObjectsMissingIn(
  const char *zTable,
  SchemaEntry *aSrc, int nSrc,
  SchemaEntry *aOther, int nOther
){
  int i;
  for(i=0; i<nSrc; i++){
    SchemaEntry *p = &aSrc[i];
    SchemaEntry *q;
    if( !p->zTblName || sqlite3_stricmp(p->zTblName,zTable)!=0 ) continue;
    if( !p->zSql ) continue;
    if( !p->zType || (sqlite3_stricmp(p->zType,"index")!=0
                   && sqlite3_stricmp(p->zType,"trigger")!=0) ) continue;
    q = findSchemaEntryByType(aOther,nOther,p->zType,p->zName);
    if( !q || !q->zSql || strcmp(p->zSql,q->zSql)!=0 ) return 1;
  }
  return 0;
}

int patchObjectsDiffer(
  const char *zTable,
  SchemaEntry *aFrom, int nFrom,
  SchemaEntry *aTo, int nTo
){
  return patchObjectsMissingIn(zTable, aFrom, nFrom, aTo, nTo)
      || patchObjectsMissingIn(zTable, aTo, nTo, aFrom, nFrom);
}

static const char *patchSchemaBodyEnd(const char *zBody){
  const char *z = zBody;
  int depth = 0;
  while( *z ){
    const char *zNext = patchSkipSqlNonCode(z, 0);
    if( zNext ){
      z = zNext;
    }else{
      if( *z=='(' ) depth++;
      if( *z==')' && --depth==0 ) return z;
      z++;
    }
  }
  return 0;
}

static int patchSchemaItem(
  const char *zSql,
  int iWanted,
  const char **pzItem,
  int *pnItem
){
  const char *zBody = patchSchemaBody(zSql);
  const char *zEnd;
  const char *z;
  const char *zItem;
  int iItem = 0;
  int depth = 0;
  *pzItem = 0;
  *pnItem = 0;
  if( !zBody ) return SQLITE_CORRUPT;
  zEnd = patchSchemaBodyEnd(zBody);
  if( !zEnd ) return SQLITE_CORRUPT;
  zItem = zBody + 1;
  z = zItem;
  while( z<=zEnd ){
    if( z==zEnd || (*z==',' && depth==0) ){
      const char *zStart = zItem;
      const char *zStop = z;
      while( zStart<zStop && sqlite3Isspace(*zStart) ) zStart++;
      while( zStop>zStart && sqlite3Isspace(zStop[-1]) ) zStop--;
      if( zStop==zStart ) return SQLITE_CORRUPT;
      if( iWanted<0 || iWanted==iItem ){
        *pzItem = zStart;
        *pnItem = (int)(zStop-zStart);
        if( iWanted>=0 ) return SQLITE_OK;
      }
      iItem++;
      zItem = z + 1;
      z++;
    }else{
      const char *zNext = patchSkipSqlNonCode(z, zEnd);
      if( zNext ){
        z = zNext;
      }else{
        if( *z=='(' ) depth++;
        else if( *z==')' ) depth--;
        z++;
      }
    }
  }
  return *pzItem ? SQLITE_OK : SQLITE_NOTFOUND;
}

int patchNativeAlter(
  const PatchTable *pTable,
  const PatchSchema *pFrom,
  const PatchSchema *pTo,
  char **pzAlter,
  int *piAddedDefault
){
  sqlite3 *tmp = 0;
  sqlite3_stmt *pStmt = 0;
  char *zAlter = 0;
  const char *zActual = 0;
  int i, nDiff = 0, iDiff = -1;
  int iAddedDefault = -1;
  int isCandidate = 0;
  int rc = SQLITE_OK;
  *pzAlter = 0;
  *piAddedDefault = -1;
  if( strcmp(pTable->zFromName,pTable->zToName)!=0 ){
    isCandidate = 1;
    zAlter = sqlite3_mprintf("ALTER TABLE \"%w\" RENAME TO \"%w\"",
                             pTable->zFromName,pTable->zToName);
  }else if( pFrom->pTab && pTo->pTab && pFrom->pTab->nCol==pTo->pTab->nCol ){
    for(i=0; i<pFrom->pTab->nCol; i++){
      if( strcmp(pFrom->pTab->aCol[i].zCnName,
                 pTo->pTab->aCol[i].zCnName)!=0 ){
        nDiff++;
        iDiff = i;
      }
    }
    if( nDiff==1 ){
      const char *zItem = 0;
      int nItem = 0;
      int nIdent = 0;
      rc = patchSchemaItem(pTable->pToSchema->zSql,iDiff,&zItem,&nItem);
      if( rc!=SQLITE_OK ) return rc==SQLITE_NOMEM ? rc : SQLITE_OK;
      if( zItem[0]=='"' || zItem[0]=='`' ){
        char q = zItem[0];
        for(nIdent=1; nIdent<nItem; nIdent++){
          if( zItem[nIdent]==q ){
            if( nIdent+1<nItem && zItem[nIdent+1]==q ){ nIdent++; continue; }
            nIdent++;
            break;
          }
        }
      }else if( zItem[0]=='[' ){
        for(nIdent=1; nIdent<nItem && zItem[nIdent-1]!=']'; nIdent++){}
      }else{
        while( nIdent<nItem && !sqlite3Isspace(zItem[nIdent])
            && zItem[nIdent]!='(' && zItem[nIdent]!=',' ) nIdent++;
      }
      if( nIdent<=0 || nIdent>nItem ) return SQLITE_OK;
      isCandidate = 1;
      zAlter = sqlite3_mprintf(
          "ALTER TABLE \"%w\" RENAME COLUMN \"%w\" TO %.*s",
          pTable->zFromName,pFrom->pTab->aCol[iDiff].zCnName,nIdent,zItem);
    }
  }else if( pTo->col.nCol==pFrom->col.nCol+1 ){
    Table *pTab = sqlite3FindTable(pTo->db,pTable->zToName,"main");
    const char *zItem = 0;
    int nItem = 0;
    for(i=0; i<pFrom->col.nCol; i++){
      if( strcmp(pFrom->col.azName[i],pTo->col.azName[i])!=0 ) return SQLITE_OK;
    }
    if( !pTab ) return SQLITE_OK;
    i = sqlite3ColumnIndex(pTab,pTo->col.azName[pTo->col.nCol-1]);
    if( i<0 ) return SQLITE_OK;
    {
      /* ADD COLUMN on a table that has rows needs a constant default, and
      ** a non-NULL one under NOT NULL. Anything else is a rebuild. */
      Expr *pDflt = sqlite3ColumnExpr(pTab, &pTab->aCol[i]);
      sqlite3_value *pValue = 0;
      int bNull, bConstant;
      sqlite3_mutex_enter(pTo->db->mutex);
      rc = sqlite3ValueFromExpr(pTo->db, pDflt, SQLITE_UTF8,
                                pTab->aCol[i].affinity, &pValue);
      bConstant = !pDflt || pValue;
      bNull = !pValue || sqlite3_value_type(pValue)==SQLITE_NULL;
      if( rc==SQLITE_OK && !pTab->aCol[i].notNull && !bNull ){
        iAddedDefault = pTo->col.nCol-1;
      }
      sqlite3ValueFree(pValue);
      sqlite3_mutex_leave(pTo->db->mutex);
      if( rc!=SQLITE_OK ) return rc==SQLITE_NOMEM ? rc : SQLITE_OK;
      if( !bConstant || (pTab->aCol[i].notNull && bNull) ){
        return SQLITE_OK;
      }
    }
    rc = patchSchemaItem(pTable->pToSchema->zSql,i,&zItem,&nItem);
    if( rc!=SQLITE_OK ) return rc==SQLITE_NOMEM ? rc : SQLITE_OK;
    isCandidate = 1;
    zAlter = sqlite3_mprintf("ALTER TABLE \"%w\" ADD COLUMN %.*s",
                             pTable->zFromName,nItem,zItem);
  }else if( pFrom->col.nCol==pTo->col.nCol+1 ){
    for(i=0; i<pTo->col.nCol; i++){
      if( strcmp(pFrom->col.azName[i],pTo->col.azName[i])!=0 ) return SQLITE_OK;
    }
    isCandidate = 1;
    zAlter = sqlite3_mprintf("ALTER TABLE \"%w\" DROP COLUMN \"%w\"",
                             pTable->zFromName,pFrom->col.azName[i]);
  }
  if( !zAlter ) return isCandidate ? SQLITE_NOMEM : SQLITE_OK;
  rc = doltliteOpenSchemaScratchDb(0, &tmp);
  if( rc==SQLITE_OK ){
    rc = sqlite3_exec(tmp,pTable->pFromSchema->zSql,0,0,0);
  }
  if( rc==SQLITE_OK ) rc = sqlite3_exec(tmp,zAlter,0,0,0);
  if( rc==SQLITE_OK ){
    rc = sqlite3_prepare_v2(tmp,
        "SELECT sql FROM main.sqlite_master WHERE type='table' AND name=?1 COLLATE NOCASE",
        -1,&pStmt,0);
  }
  if( rc==SQLITE_OK ){
    sqlite3_bind_text(pStmt,1,pTable->zToName,-1,SQLITE_STATIC);
    rc = sqlite3_step(pStmt);
    if( rc==SQLITE_ROW ){
      zActual = (const char*)sqlite3_column_text(pStmt,0);
      if( zActual && strcmp(zActual,pTable->pToSchema->zSql)==0 ){
        *pzAlter = zAlter;
        *piAddedDefault = iAddedDefault;
        zAlter = 0;
      }
      rc = SQLITE_OK;
    }else if( rc==SQLITE_DONE ){
      rc = SQLITE_CORRUPT;
    }
  }
  if( rc!=SQLITE_OK && rc!=SQLITE_NOMEM ) rc = SQLITE_OK;
  sqlite3_finalize(pStmt);
  if( tmp ) sqlite3_close(tmp);
  sqlite3_free(zAlter);
  return rc;
}

#endif
