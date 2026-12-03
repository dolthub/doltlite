#ifdef DOLTLITE_PROLLY

#include "sqliteInt.h"
#include "doltlite_vtab_util.h"
#include "doltlite_ancestor.h"
#include "doltlite_internal.h"
#include "record_codec.h"
#include "prolly_cursor.h"
#include "prolly_diff.h"
#include "prolly_record.h"
#include <math.h>
#include <string.h>

typedef struct PatchRow PatchRow;
typedef struct PatchVtab PatchVtab;
typedef struct PatchCursor PatchCursor;
typedef struct PatchTable PatchTable;
typedef struct PatchSchema PatchSchema;
typedef struct PatchValue PatchValue;

struct PatchRow {
  char *zTable;
  char *zType;
  char *zSql;
};

struct PatchVtab {
  sqlite3_vtab base;
  sqlite3 *db;
};

struct PatchCursor {
  sqlite3_vtab_cursor base;
  PatchRow *aRow;
  int nRow;
  int nAlloc;
  int iRow;
  char *zFrom;
  char *zTo;
};

struct PatchTable {
  SchemaEntry *pFromSchema;
  SchemaEntry *pToSchema;
  struct TableEntry *pFromTable;
  struct TableEntry *pToTable;
  const char *zFromName;
  const char *zToName;
  int isVirtual;
  int isShadowVtab;
  int vtabDataChanged;
  int isFkParent;
  int isFkChild;
  int bHasUnique;
  int vtabNeedsRebuild;
};

struct PatchSchema {
  sqlite3 *db;
  Table *pTab;
  DoltliteColInfo col;
  int *aPk;
  PatchValue *aDflt;
  u8 **apDfltKeep;
};

struct PatchValue {
  int eType;
  i64 i;
  double r;
  const u8 *p;
  int n;
};

static void patchRowsClear(PatchCursor *pCur){
  int i;
  for(i=0; i<pCur->nRow; i++){
    sqlite3_free(pCur->aRow[i].zTable);
    sqlite3_free(pCur->aRow[i].zType);
    sqlite3_free(pCur->aRow[i].zSql);
  }
  sqlite3_free(pCur->aRow);
  sqlite3_free(pCur->zFrom);
  sqlite3_free(pCur->zTo);
  pCur->aRow = 0;
  pCur->nRow = 0;
  pCur->nAlloc = 0;
  pCur->iRow = 0;
  pCur->zFrom = 0;
  pCur->zTo = 0;
}

static char *patchStatement(const char *zSql){
  static const char *const azTerm[] = { "", "*/", "\n" };
  int i;
  if( sqlite3_complete(zSql) ) return sqlite3_mprintf("%s", zSql);
  for(i=0; i<ArraySize(azTerm); i++){
    char *z = sqlite3_mprintf("%s%s;", zSql, azTerm[i]);
    if( !z || sqlite3_complete(z) ) return z;
    sqlite3_free(z);
  }
  return sqlite3_mprintf("%s;", zSql);
}

static int patchAppendRow(
  PatchCursor *pCur,
  const char *zTable,
  const char *zType,
  const char *zSql
){
  PatchRow *p;
  int rc;
  if( !zSql || !zSql[0] ) return SQLITE_OK;
  rc = DOLTLITE_GROW_ARRAY(&pCur->aRow, &pCur->nAlloc, pCur->nRow+1, 32);
  if( rc!=SQLITE_OK ) return rc;
  p = &pCur->aRow[pCur->nRow];
  memset(p, 0, sizeof(*p));
  p->zTable = sqlite3_mprintf("%s", zTable ? zTable : "");
  p->zType = sqlite3_mprintf("%s", zType ? zType : "");
  p->zSql = patchStatement(zSql);
  if( !p->zTable || !p->zType || !p->zSql ){
    sqlite3_free(p->zTable);
    sqlite3_free(p->zType);
    sqlite3_free(p->zSql);
    memset(p, 0, sizeof(*p));
    return SQLITE_NOMEM;
  }
  pCur->nRow++;
  return SQLITE_OK;
}

static void patchSetError(sqlite3_vtab *pVtab, const char *zFmt,
                          const char *zArg){
  sqlite3_free(pVtab->zErrMsg);
  pVtab->zErrMsg = sqlite3_mprintf(zFmt, zArg ? zArg : "");
}

static int patchResolveOne(
  sqlite3 *db,
  sqlite3_vtab *pVtab,
  const char *zRef,
  ProllyHash *pCommit,
  ProllyHash *pCatalog,
  char **pzLabel
){
  int rc;
  memset(pCommit, 0, sizeof(*pCommit));
  memset(pCatalog, 0, sizeof(*pCatalog));
  *pzLabel = 0;
  if( sqlite3_stricmp(zRef, "WORKING")==0 ){
    rc = doltliteFlushCatalogToHash(db, pCatalog);
    if( rc==SQLITE_OK ) *pzLabel = sqlite3_mprintf("WORKING");
  }else if( sqlite3_stricmp(zRef, "STAGED")==0 ){
    doltliteGetSessionStaged(db, pCatalog);
    if( prollyHashIsEmpty(pCatalog) ){
      rc = doltliteGetHeadCatalogHash(db, pCatalog);
    }
    else rc = SQLITE_OK;
    if( rc==SQLITE_OK ) *pzLabel = sqlite3_mprintf("STAGED");
  }else{
    char zHex[PROLLY_HASH_SIZE*2+1];
    rc = doltliteResolveRef(db, zRef, pCommit);
    if( rc==SQLITE_OK ) rc = doltliteCommitCatalogHash(db, pCommit, pCatalog);
    if( rc==SQLITE_OK ){
      doltliteHashToHex(pCommit, zHex);
      *pzLabel = sqlite3_mprintf("%s", zHex);
    }
  }
  if( rc!=SQLITE_OK ){
    patchSetError(pVtab, "dolt_patch: ref '%s' could not be resolved", zRef);
    return SQLITE_ERROR;
  }
  return *pzLabel ? SQLITE_OK : SQLITE_NOMEM;
}

static int patchResolveArgs(
  PatchVtab *pVtab,
  const char *zFromArg,
  const char *zToArg,
  int bRange,
  ProllyHash *pFromCat,
  ProllyHash *pToCat,
  char **pzFromLabel,
  char **pzToLabel
){
  ProllyHash fromCommit, toCommit;
  int rc;
  rc = patchResolveOne(pVtab->db, &pVtab->base, zFromArg,
                       &fromCommit, pFromCat, pzFromLabel);
  if( rc!=SQLITE_OK ) return rc;
  rc = patchResolveOne(pVtab->db, &pVtab->base, zToArg,
                       &toCommit, pToCat, pzToLabel);
  if( rc!=SQLITE_OK ) return rc;
  if( bRange==DOLTLITE_RANGE_THREE_DOT ){
    ProllyHash ancestor;
    char zHex[PROLLY_HASH_SIZE*2+1];
    if( prollyHashIsEmpty(&fromCommit) || prollyHashIsEmpty(&toCommit) ){
      patchSetError(&pVtab->base,
        "dolt_patch: three-dot range requires commit refs, not '%s'",
        prollyHashIsEmpty(&fromCommit) ? zFromArg : zToArg);
      return SQLITE_ERROR;
    }
    rc = doltliteFindAncestor(pVtab->db, &fromCommit, &toCommit, &ancestor);
    if( rc!=SQLITE_OK ) return rc;
    rc = doltliteCommitCatalogHash(pVtab->db, &ancestor, pFromCat);
    if( rc!=SQLITE_OK ) return rc;
    doltliteHashToHex(&ancestor, zHex);
    sqlite3_free(*pzFromLabel);
    *pzFromLabel = sqlite3_mprintf("%s", zHex);
    if( !*pzFromLabel ) return SQLITE_NOMEM;
  }
  return SQLITE_OK;
}

static int patchIsTable(const SchemaEntry *p){
  return p && p->zType && sqlite3_stricmp(p->zType, "table")==0
      && p->zName && sqlite3_strnicmp(p->zName, "sqlite_", 7)!=0;
}

static SchemaEntry *patchFindTableSchema(SchemaEntry *a, int n,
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
  if( pFrom->iTable!=pTo->iTable ) return 0;
  if( prollyHashCompare(&pFrom->root,&pTo->root)==0 ) return 1;
  if( !pFromSchema || !pToSchema ) return 0;
  zFromBody = patchSchemaBody(pFromSchema->zSql);
  zToBody = patchSchemaBody(pToSchema->zSql);
  if( !zFromBody || !zToBody || strcmp(zFromBody,zToBody)!=0 ) return 0;
  return patchRootsShareKey(db,pFrom,pTo);
}

static int patchIsOwnedShadowTable(
  sqlite3 *db,
  const SchemaEntry *aSchema, int nSchema,
  const char *zName
){
  int i;
  if( !zName ) return 0;
  for(i=0; i<nSchema; i++){
    if( doltliteSchemaEntryIsVtab(&aSchema[i])
     && doltliteVtabShadowNameMatch(db, &aSchema[i], zName) ){
      return 1;
    }
  }
  return 0;
}

static int patchVtabShadowsDiffer(
  sqlite3 *db,
  const SchemaEntry *pFromVtab,
  const SchemaEntry *pToVtab,
  const struct TableEntry *aFromTable, int nFromTable,
  const struct TableEntry *aToTable, int nToTable
){
  int i, j;
  for(i=0; i<nFromTable; i++){
    const struct TableEntry *pFrom = &aFromTable[i];
    const struct TableEntry *pTo = 0;
    if( pFrom->iTable<=1 || !pFrom->zName ) continue;
    if( !doltliteVtabShadowNameMatch(db, pFromVtab, pFrom->zName) ) continue;
    for(j=0; j<nToTable; j++){
      if( aToTable[j].iTable>1 && aToTable[j].zName
       && strcmp(aToTable[j].zName, pFrom->zName)==0 ){
        pTo = &aToTable[j];
        break;
      }
    }
    if( !pTo || prollyHashCompare(&pFrom->root, &pTo->root)!=0 ) return 1;
  }
  for(i=0; i<nToTable; i++){
    const struct TableEntry *pTo = &aToTable[i];
    int found = 0;
    if( pTo->iTable<=1 || !pTo->zName ) continue;
    if( !doltliteVtabShadowNameMatch(db, pToVtab, pTo->zName) ) continue;
    for(j=0; j<nFromTable; j++){
      if( aFromTable[j].iTable>1 && aFromTable[j].zName
       && strcmp(aFromTable[j].zName, pTo->zName)==0 ){
        found = 1;
        break;
      }
    }
    if( !found ) return 1;
  }
  return 0;
}

static int patchBuildTables(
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
  int nOut = 0;
  int i;
  if( nFromTable>0 ){
    aFromUsed = sqlite3_malloc64((sqlite3_uint64)nFromTable);
    if( !aFromUsed ) return SQLITE_NOMEM;
    memset(aFromUsed,0,(size_t)nFromTable);
  }
  if( nFromSchema>0 ){
    aFromVtabUsed = sqlite3_malloc64((sqlite3_uint64)nFromSchema);
    if( !aFromVtabUsed ){
      sqlite3_free(aFromUsed);
      return SQLITE_NOMEM;
    }
    memset(aFromVtabUsed,0,(size_t)nFromSchema);
  }
  for(i=0; i<nToTable; i++){
    struct TableEntry *pTo = &aToTable[i];
    struct TableEntry *pFrom = 0;
    SchemaEntry *pToSchema;
    int jFrom = -1;
    int j;
    if( pTo->iTable<=1 || !pTo->zName ) continue;
    if( patchIsOwnedShadowTable(db, aToSchema, nToSchema, pTo->zName) ) continue;
    pToSchema = patchFindTableSchema(aToSchema, nToSchema, pTo->zName);
    if( !pToSchema ) continue;
    /* Names identify ordinary changes. Infer a rename from page number only if
    ** the old name disappeared and roots are equal, or schemas match with a surviving key. */
    for(j=0; j<nFromTable; j++){
      if( aFromUsed[j] || !aFromTable[j].zName ) continue;
      if( patchIsOwnedShadowTable(db, aFromSchema, nFromSchema,
                                  aFromTable[j].zName) ) continue;
      if( strcmp(aFromTable[j].zName,pTo->zName)==0 ){
        pFrom=&aFromTable[j]; jFrom=j; break;
      }
    }
    if( !pFrom ){
      for(j=0; j<nFromTable; j++){
        SchemaEntry *pFromSchema;
        if( aFromUsed[j] || !aFromTable[j].zName ) continue;
        if( patchIsOwnedShadowTable(db, aFromSchema, nFromSchema,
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
    {
      PatchTable *aNew = sqlite3_realloc64(
          aOut,(sqlite3_uint64)(nOut+1)*sizeof(PatchTable));
      if( !aNew ){
        sqlite3_free(aFromVtabUsed);
        sqlite3_free(aFromUsed);
        sqlite3_free(aOut);
        return SQLITE_NOMEM;
      }
      aOut = aNew;
    }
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
    PatchTable *aNew;
    if( aFromUsed[i] || pFrom->iTable<=1 || !pFrom->zName ) continue;
    if( patchIsOwnedShadowTable(db, aFromSchema, nFromSchema, pFrom->zName) ){
      continue;
    }
    if( !patchFindTableSchema(aFromSchema, nFromSchema, pFrom->zName) ) continue;
    aNew = sqlite3_realloc64(aOut, (sqlite3_uint64)(nOut+1)*sizeof(PatchTable));
    if( !aNew ){
      sqlite3_free(aFromVtabUsed);
      sqlite3_free(aFromUsed);
      sqlite3_free(aOut);
      return SQLITE_NOMEM;
    }
    aOut = aNew;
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
    PatchTable *aNew;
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
    aNew = sqlite3_realloc64(aOut, (sqlite3_uint64)(nOut+1)*sizeof(PatchTable));
    if( !aNew ){
      sqlite3_free(aFromVtabUsed);
      sqlite3_free(aFromUsed);
      sqlite3_free(aOut);
      return SQLITE_NOMEM;
    }
    aOut = aNew;
    memset(&aOut[nOut], 0, sizeof(PatchTable));
    aOut[nOut].isVirtual = 1;
    aOut[nOut].pToSchema = pToVtab;
    aOut[nOut].zToName = pToVtab->zName;
    if( pFromVtab ){
      aFromVtabUsed[jFrom] = 1;
      aOut[nOut].pFromSchema = pFromVtab;
      aOut[nOut].zFromName = pFromVtab->zName;
      aOut[nOut].vtabDataChanged = patchVtabShadowsDiffer(
          db, pFromVtab, pToVtab, aFromTable, nFromTable, aToTable, nToTable);
    }
    nOut++;
  }
  for(i=0; i<nFromSchema; i++){
    SchemaEntry *pFromVtab = &aFromSchema[i];
    PatchTable *aNew;
    if( aFromVtabUsed[i] || !doltliteSchemaEntryIsVtab(pFromVtab) ) continue;
    aNew = sqlite3_realloc64(aOut, (sqlite3_uint64)(nOut+1)*sizeof(PatchTable));
    if( !aNew ){
      sqlite3_free(aFromVtabUsed);
      sqlite3_free(aFromUsed);
      sqlite3_free(aOut);
      return SQLITE_NOMEM;
    }
    aOut = aNew;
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

static int patchFindTableByFromName(const PatchTable *aTable, int nTable,
                                    const char *zName){
  int i;
  if( !zName ) return -1;
  for(i=0; i<nTable; i++){
    if( aTable[i].zFromName && sqlite3_stricmp(aTable[i].zFromName, zName)==0 ){
      return i;
    }
  }
  return -1;
}

static int patchFindTableByToName(const PatchTable *aTable, int nTable,
                                  const char *zName){
  int i;
  if( !zName ) return -1;
  for(i=0; i<nTable; i++){
    if( aTable[i].zToName && sqlite3_stricmp(aTable[i].zToName, zName)==0 ){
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

#define PATCH_VTAB_NONE          0
#define PATCH_VTAB_ROWS_NO_ROWID 1
#define PATCH_VTAB_ROWS_ROWID    2
#define PATCH_VTAB_REBUILD       3
#define PATCH_VTAB_SHADOW        4

static SchemaEntry *patchFindSchemaByType(
  SchemaEntry *a, int n, const char *zType, const char *zName
);
static int patchVtabDataMode(const Table *t);

/* Precompute UNIQUE-constraint presence, contentless shadow vtab flag, and
** FK relationships across tables, then topologically sort aTable[] into
** parent-before-child order with alphabetical tie-breaking (so tables
** without FK edges keep exact alphabetical order). */
static int patchOrderTables(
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

  rc = sqlite3_open(":memory:", &tmpFrom);
  if( rc!=SQLITE_OK ) goto done;
  tmpFrom->mDbFlags |= DBFLAG_DoltliteDump;
  rc = sqlite3_open(":memory:", &tmpTo);
  if( rc!=SQLITE_OK ) goto done;
  tmpTo->mDbFlags |= DBFLAG_DoltliteDump;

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
        if( patchVtabDataMode(pToTab)==PATCH_VTAB_SHADOW ){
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
        q = patchFindSchemaByType(aToSchema, nToSchema, "index", p->zName);
        if( q && q->zSql && strcmp(p->zSql, q->zSql)==0 ){
          aTable[i].bHasUnique = 1;
          break;
        }
      }
    }
#ifndef SQLITE_OMIT_FOREIGN_KEY
    if( pFromTab && IsOrdinaryTable(pFromTab) ){
      FKey *pFk;
      for(pFk = pFromTab->u.tab.pFKey; pFk && rc==SQLITE_OK; pFk = pFk->pNextFrom){
        int iParent = patchFindTableByFromName(aTable, nTable, pFk->zTo);
        if( iParent>=0 ){
          aTable[iParent].isFkParent = 1;
          if( iParent!=i ){
            aTable[i].isFkChild = 1;
            rc = patchAddFkEdge(&aEdge, &nEdge, &nEdgeAlloc, iParent, i);
          }
        }
      }
    }
    if( pToTab && IsOrdinaryTable(pToTab) ){
      FKey *pFk;
      for(pFk = pToTab->u.tab.pFKey; pFk && rc==SQLITE_OK; pFk = pFk->pNextFrom){
        int iParent = patchFindTableByToName(aTable, nTable, pFk->zTo);
        if( iParent>=0 ){
          aTable[iParent].isFkParent = 1;
          if( iParent!=i ){
            aTable[i].isFkChild = 1;
            rc = patchAddFkEdge(&aEdge, &nEdge, &nEdgeAlloc, iParent, i);
          }
        }
      }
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

static void patchSchemaClear(PatchSchema *p){
  int i;
  if( p->apDfltKeep ){
    for(i=0; i<p->col.nCol; i++) sqlite3_free(p->apDfltKeep[i]);
    sqlite3_free(p->apDfltKeep);
  }
  sqlite3_free(p->aDflt);
  doltliteFreeColInfo(&p->col);
  sqlite3_free(p->aPk);
  if( p->db ) sqlite3_close(p->db);
  memset(p, 0, sizeof(*p));
}

static int patchLoadColumnDefault(
  sqlite3 *db,
  Table *pTab,
  int iCol,
  PatchValue *pOut,
  u8 **ppKeep
){
  Column *pCol;
  Expr *pDflt;
  sqlite3_value *pVal = 0;
  int eType, rc;

  memset(pOut, 0, sizeof(*pOut));
  pOut->eType = SQLITE_NULL;
  *ppKeep = 0;
  if( !db || !pTab || iCol<0 || iCol>=pTab->nCol ) return SQLITE_OK;
  pCol = &pTab->aCol[iCol];
  if( !pCol->iDflt || (pCol->colFlags & COLFLAG_GENERATED)!=0 ){
    return SQLITE_OK;
  }
  pDflt = sqlite3ColumnExpr(pTab, pCol);
  if( !pDflt ) return SQLITE_OK;
  rc = sqlite3ValueFromExpr(db, pDflt, SQLITE_UTF8, pCol->affinity, &pVal);
  if( rc!=SQLITE_OK ){
    sqlite3ValueFree(pVal);
    return rc;
  }
  if( !pVal ) return SQLITE_OK;
  eType = sqlite3_value_type(pVal);
  if( eType==SQLITE_INTEGER ){
#ifndef SQLITE_OMIT_FLOATING_POINT
    if( pCol->affinity==SQLITE_AFF_REAL ){
      pOut->eType = SQLITE_FLOAT;
      pOut->r = sqlite3_value_double(pVal);
    }else
#endif
    {
      pOut->eType = SQLITE_INTEGER;
      pOut->i = sqlite3_value_int64(pVal);
    }
  }else if( eType==SQLITE_FLOAT ){
    pOut->eType = SQLITE_FLOAT;
    pOut->r = sqlite3_value_double(pVal);
  }else if( eType==SQLITE_TEXT || eType==SQLITE_BLOB ){
    const void *pSrc = 0;
    int n = 0;
    u8 *pCopy;
    int rc = doltliteValueTextOrBlob(pVal, eType, &pSrc, &n);
    if( rc!=SQLITE_OK ){
      sqlite3ValueFree(pVal);
      return rc;
    }
    pCopy = sqlite3_malloc(n ? n : 1);
    if( !pCopy ){
      sqlite3ValueFree(pVal);
      return SQLITE_NOMEM;
    }
    if( n>0 && pSrc ) memcpy(pCopy, pSrc, n);
    *ppKeep = pCopy;
    pOut->eType = eType;
    pOut->p = pCopy;
    pOut->n = n;
  }else{
    pOut->eType = SQLITE_NULL;
  }
  sqlite3ValueFree(pVal);
  return SQLITE_OK;
}

static int patchSchemaLoad(const SchemaEntry *pEntry, PatchSchema *pOut){
  sqlite3_stmt *pStmt = 0;
  char *zPragma = 0;
  int rc;
  int i = 0;
  memset(pOut, 0, sizeof(*pOut));
  if( !pEntry || !pEntry->zSql ) return SQLITE_NOTFOUND;
  rc = sqlite3_open(":memory:", &pOut->db);
  if( rc!=SQLITE_OK ) goto done;
  /* Bypass stock-SQLite dolt_* rejection on the scratch :memory: db. */
  pOut->db->mDbFlags |= DBFLAG_DoltliteDump;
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
  if( rc==SQLITE_OK && pOut->col.nCol>0 ){
    pOut->aDflt = sqlite3_malloc64(
        (sqlite3_uint64)pOut->col.nCol * sizeof(PatchValue));
    if( pOut->aDflt ){
      memset(pOut->aDflt, 0, (size_t)pOut->col.nCol * sizeof(PatchValue));
    }
    pOut->apDfltKeep = sqlite3_malloc64(
        (sqlite3_uint64)pOut->col.nCol * sizeof(u8*));
    if( pOut->apDfltKeep ){
      memset(pOut->apDfltKeep, 0, (size_t)pOut->col.nCol * sizeof(u8*));
    }
    if( !pOut->aDflt || !pOut->apDfltKeep ){ rc = SQLITE_NOMEM; goto done; }
    for(i=0; i<pOut->col.nCol; i++){
      int iTabCol = pOut->pTab
                  ? sqlite3ColumnIndex(pOut->pTab, pOut->col.azName[i]) : -1;
      rc = patchLoadColumnDefault(pOut->db, pOut->pTab, iTabCol,
                                  &pOut->aDflt[i], &pOut->apDfltKeep[i]);
      if( rc!=SQLITE_OK ) goto done;
    }
  }
done:
  sqlite3_finalize(pStmt);
  sqlite3_free(zPragma);
  if( rc!=SQLITE_OK ) patchSchemaClear(pOut);
  return rc;
}

static void patchAppendIdent(sqlite3_str *pStr, const char *zName){
  sqlite3_str_appendf(pStr, "\"%w\"", zName);
}

static int patchColumnIndex(const PatchSchema *p, const char *zName){
  int i;
  for(i=0; i<p->col.nCol; i++){
    if( strcmp(p->col.azName[i], zName)==0 ) return i;
  }
  return -1;
}

static const char *patchRowidName(const PatchSchema *p){
  static const char *const azRowid[] = {"rowid", "_rowid_", "oid"};
  int i, j;
  for(i=0; i<ArraySize(azRowid); i++){
    if( p->pTab ){
      if( sqlite3ColumnIndex(p->pTab, azRowid[i])<0 ) return azRowid[i];
      continue;
    }
    for(j=0; j<p->col.nCol; j++){
      if( sqlite3_stricmp(p->col.azName[j],azRowid[i])==0 ) break;
    }
    if( j==p->col.nCol ) return azRowid[i];
  }
  return 0;
}

static int patchHasPrimaryKey(const PatchSchema *p){
  int i;
  for(i=0; i<p->col.nCol; i++) if( p->aPk[i]>0 ) return 1;
  return 0;
}

static int patchAppendAssociated(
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

static SchemaEntry *patchFindSchemaByType(
  SchemaEntry *a, int n, const char *zType, const char *zName
){
  int i;
  for(i=0; i<n; i++){
    if( a[i].zType && sqlite3_stricmp(a[i].zType, zType)==0
     && a[i].zName && sqlite3_stricmp(a[i].zName, zName)==0 ){
      return &a[i];
    }
  }
  return 0;
}

static int patchAppendAllObjectDrops(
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

static int patchAppendObjectDrops(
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
    q = patchFindSchemaByType(aTo, nTo, p->zType, p->zName);
    /* Drop every trigger on a changed table so patch DML does not fire them. */
    if( sqlite3_stricmp(p->zType,"trigger")==0
     || !q || !q->zSql || strcmp(p->zSql,q->zSql)!=0 ){
      rc = patchAppendDropObject(pCur, zTable, p);
      if( rc!=SQLITE_OK ) return rc;
    }
  }
  return SQLITE_OK;
}

static int patchAppendIndexCreates(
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
    q = patchFindSchemaByType(aFrom, nFrom, "index", p->zName);
    if( !q || !q->zSql || strcmp(q->zSql,p->zSql)!=0 ){
      rc = patchAppendRow(pCur, zTable, "schema", p->zSql);
      if( rc!=SQLITE_OK ) return rc;
    }
  }
  return SQLITE_OK;
}

static int patchAppendViewTriggerDrops(
  PatchCursor *pCur, const char *zFilter,
  SchemaEntry *aFrom, int nFrom,
  SchemaEntry *aTo, int nTo,
  int *pFound
){
  int i, rc;
  for(i=0; i<nFrom; i++){
    SchemaEntry *p = &aFrom[i];
    SchemaEntry *pFromView, *pToView, *pToTrig;
    int bViewChanged;
    if( !p->zType || sqlite3_stricmp(p->zType, "trigger")!=0 ) continue;
    if( !p->zName || !p->zTblName || !p->zSql ) continue;
    pFromView = patchFindSchemaByType(aFrom, nFrom, "view", p->zTblName);
    if( !pFromView ) continue;
    if( zFilter && sqlite3_stricmp(zFilter, pFromView->zName)!=0 ) continue;
    if( pFound ) *pFound = 1;
    pToView = patchFindSchemaByType(aTo, nTo, "view", pFromView->zName);
    bViewChanged = !pToView || !pToView->zSql || !pFromView->zSql
                || strcmp(pFromView->zSql, pToView->zSql)!=0;
    pToTrig = patchFindSchemaByType(aTo, nTo, "trigger", p->zName);
    if( bViewChanged
     || !pToTrig || !pToTrig->zSql || !pToTrig->zTblName
     || sqlite3_stricmp(p->zTblName, pToTrig->zTblName)!=0
     || strcmp(p->zSql, pToTrig->zSql)!=0 ){
      rc = patchAppendDropObject(pCur, pFromView->zName, p);
      if( rc!=SQLITE_OK ) return rc;
    }
  }
  return SQLITE_OK;
}

/* Views are not in the table walk. Drop views first (name reuse); create last
** (they may reference tables/triggers). */
static int patchAppendViewDrops(
  PatchCursor *pCur, const char *zFilter,
  SchemaEntry *aFrom, int nFrom,
  SchemaEntry *aTo, int nTo,
  int *pFound
){
  int i, rc;
  for(i=0; i<nFrom; i++){
    SchemaEntry *p = &aFrom[i];
    SchemaEntry *q;
    if( !p->zType || sqlite3_stricmp(p->zType,"view")!=0 ) continue;
    if( !p->zName || !p->zSql ) continue;
    if( zFilter && sqlite3_stricmp(zFilter,p->zName)!=0 ) continue;
    if( pFound ) *pFound = 1;
    q = patchFindSchemaByType(aTo, nTo, "view", p->zName);
    if( !q || !q->zSql || strcmp(p->zSql,q->zSql)!=0 ){
      char *zSql = sqlite3_mprintf("DROP VIEW \"%w\"", p->zName);
      if( !zSql ) return SQLITE_NOMEM;
      rc = patchAppendRow(pCur, p->zName, "schema", zSql);
      sqlite3_free(zSql);
      if( rc!=SQLITE_OK ) return rc;
    }
  }
  return SQLITE_OK;
}

static int patchAppendViewCreates(
  PatchCursor *pCur, const char *zFilter,
  SchemaEntry *aFrom, int nFrom,
  SchemaEntry *aTo, int nTo,
  int *pFound
){
  int i, rc;
  for(i=0; i<nTo; i++){
    SchemaEntry *p = &aTo[i];
    SchemaEntry *q;
    if( !p->zType || sqlite3_stricmp(p->zType,"view")!=0 ) continue;
    if( !p->zName || !p->zSql ) continue;
    if( zFilter && sqlite3_stricmp(zFilter,p->zName)!=0 ) continue;
    if( pFound ) *pFound = 1;
    q = patchFindSchemaByType(aFrom, nFrom, "view", p->zName);
    if( !q || !q->zSql || strcmp(p->zSql,q->zSql)!=0 ){
      rc = patchAppendRow(pCur, p->zName, "schema", p->zSql);
      if( rc!=SQLITE_OK ) return rc;
    }
  }
  return SQLITE_OK;
}

static int patchAppendViewTriggerCreates(
  PatchCursor *pCur, const char *zFilter,
  SchemaEntry *aFrom, int nFrom,
  SchemaEntry *aTo, int nTo,
  int *pFound
){
  int i, rc;
  for(i=0; i<nTo; i++){
    SchemaEntry *p = &aTo[i];
    SchemaEntry *pToView, *pFromView, *pFromTrig;
    int bViewChanged;
    if( !p->zType || sqlite3_stricmp(p->zType, "trigger")!=0 ) continue;
    if( !p->zName || !p->zTblName || !p->zSql ) continue;
    pToView = patchFindSchemaByType(aTo, nTo, "view", p->zTblName);
    if( !pToView ) continue;
    if( zFilter && sqlite3_stricmp(zFilter, pToView->zName)!=0 ) continue;
    if( pFound ) *pFound = 1;
    pFromView = patchFindSchemaByType(aFrom, nFrom, "view", pToView->zName);
    bViewChanged = !pFromView || !pFromView->zSql || !pToView->zSql
                || strcmp(pFromView->zSql, pToView->zSql)!=0;
    pFromTrig = patchFindSchemaByType(aFrom, nFrom, "trigger", p->zName);
    if( bViewChanged
     || !pFromTrig || !pFromTrig->zSql || !pFromTrig->zTblName
     || sqlite3_stricmp(p->zTblName, pFromTrig->zTblName)!=0
     || strcmp(p->zSql, pFromTrig->zSql)!=0 ){
      rc = patchAppendRow(pCur, pToView->zName, "schema", p->zSql);
      if( rc!=SQLITE_OK ) return rc;
    }
  }
  return SQLITE_OK;
}

static int patchAppendTargetTriggers(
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

static int patchObjectsDiffer(
  const char *zTable,
  SchemaEntry *aFrom, int nFrom,
  SchemaEntry *aTo, int nTo
){
  int i;
  for(i=0; i<nFrom; i++){
    SchemaEntry *p = &aFrom[i];
    SchemaEntry *q;
    if( !p->zTblName || sqlite3_stricmp(p->zTblName,zTable)!=0 ) continue;
    if( !p->zSql ) continue;
    if( !p->zType || (sqlite3_stricmp(p->zType,"index")!=0
                   && sqlite3_stricmp(p->zType,"trigger")!=0) ) continue;
    q = patchFindSchemaByType(aTo,nTo,p->zType,p->zName);
    if( !q || !q->zSql || strcmp(p->zSql,q->zSql)!=0 ) return 1;
  }
  for(i=0; i<nTo; i++){
    SchemaEntry *p = &aTo[i];
    SchemaEntry *q;
    if( !p->zTblName || sqlite3_stricmp(p->zTblName,zTable)!=0 ) continue;
    if( !p->zSql ) continue;
    if( !p->zType || (sqlite3_stricmp(p->zType,"index")!=0
                   && sqlite3_stricmp(p->zType,"trigger")!=0) ) continue;
    q = patchFindSchemaByType(aFrom,nFrom,p->zType,p->zName);
    if( !q || !q->zSql || strcmp(p->zSql,q->zSql)!=0 ) return 1;
  }
  return 0;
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

static int patchNativeAlter(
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
      rc = sqlite3ValueFromExpr(pTo->db, pDflt, SQLITE_UTF8,
                                pTab->aCol[i].affinity, &pValue);
      bConstant = !pDflt || pValue;
      bNull = !pValue || sqlite3_value_type(pValue)==SQLITE_NULL;
      if( rc==SQLITE_OK && !pTab->aCol[i].notNull && !bNull ){
        iAddedDefault = pTo->col.nCol-1;
      }
      sqlite3ValueFree(pValue);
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
  rc = sqlite3_open(":memory:",&tmp);
  if( rc==SQLITE_OK ){
    /* Bypass stock-SQLite dolt_* rejection on the scratch :memory: db. */
    tmp->mDbFlags |= DBFLAG_DoltliteDump;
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

static void patchGetValue(
  const PatchSchema *pSchema,
  const u8 *pRec, int nRec,
  i64 intKey,
  int iCol,
  PatchValue *pOut
){
  DoltliteRecordInfo ri = {0};
  DoltliteSerialValue v;
  int iField;
  memset(pOut, 0, sizeof(*pOut));
  pOut->eType = SQLITE_NULL;
  if( iCol==pSchema->col.iPkCol && iCol>=0 ){
    pOut->eType = SQLITE_INTEGER;
    pOut->i = intKey;
    return;
  }
  if( !pRec || nRec<=0 ){
    if( pSchema->aDflt && iCol>=0 && iCol<pSchema->col.nCol ){
      *pOut = pSchema->aDflt[iCol];
    }
    return;
  }
  doltliteParseRecord(pRec, nRec, &ri);
  iField = pSchema->col.aColToRec ? pSchema->col.aColToRec[iCol] : iCol;
  if( iField>=ri.nField ){
    if( pSchema->aDflt && iCol>=0 && iCol<pSchema->col.nCol ){
      *pOut = pSchema->aDflt[iCol];
    }
    doltliteRecordInfoClear(&ri);
    return;
  }
  if( doltliteSerialValueFromField(pRec, nRec, &ri, iField, &v)!=SQLITE_OK ){
    doltliteRecordInfoClear(&ri);
    return;
  }
#ifndef SQLITE_OMIT_FLOATING_POINT
  if( v.eType==SQLITE_INTEGER
   && pSchema->col.aAffinity && iCol>=0 && iCol<pSchema->col.nCol
   && pSchema->col.aAffinity[iCol]==SQLITE_AFF_REAL ){
    pOut->eType = SQLITE_FLOAT;
    pOut->r = (double)v.i;
  }else
#endif
  {
    pOut->eType = v.eType;
    pOut->i = v.i;
    pOut->r = v.r;
    pOut->p = (const u8*)v.p;
    pOut->n = v.n;
  }
  doltliteRecordInfoClear(&ri);
}

static void patchAppendHex(sqlite3_str *pStr, const u8 *p, int n){
  static const char zHex[] = "0123456789ABCDEF";
  int i;
  for(i=0; i<n; i++){
    char z[2];
    z[0] = zHex[p[i]>>4];
    z[1] = zHex[p[i]&15];
    sqlite3_str_append(pStr, z, 2);
  }
}

/* A SQL literal has to be valid UTF-8. Anything else keeps its bytes
** in a hex cast, which a UTF-8 database stores unchanged. */
static int patchTextIsUtf8(const u8 *z, int n){
  int i;
  for(i=0; i<n; ){
    u8 c = z[i];
    int need, k;
    if( c<=0x7f ){ i++; continue; }
    if( c>=0xc2 && c<=0xdf ) need = 1;
    else if( c==0xe0 ){
      if( i+1>=n || z[i+1]<0xa0 ) return 0;
      need = 2;
    }else if( c>=0xe1 && c<=0xec ) need = 2;
    else if( c==0xed ){
      if( i+1>=n || z[i+1]>=0xa0 ) return 0;
      need = 2;
    }else if( c>=0xee && c<=0xef ) need = 2;
    else if( c==0xf0 ){
      if( i+1>=n || z[i+1]<0x90 ) return 0;
      need = 3;
    }else if( c>=0xf1 && c<=0xf3 ) need = 3;
    else if( c==0xf4 ){
      if( i+1>=n || z[i+1]>=0x90 ) return 0;
      need = 3;
    }else return 0;
    if( i+need>=n ) return 0;
    for(k=1; k<=need; k++){
      if( (z[i+k]&0xc0)!=0x80 ) return 0;
    }
    i += need+1;
  }
  return 1;
}

static void patchAppendValue(sqlite3_str *pStr, const PatchValue *pVal){
  int i, hasControl = 0;
  switch( pVal->eType ){
    case SQLITE_INTEGER:
      sqlite3_str_appendf(pStr, "%lld", pVal->i);
      break;
    case SQLITE_FLOAT: {
      sqlite3_uint64 bits = 0;
      if( sqlite3IsNaN(pVal->r) ) sqlite3_str_appendall(pStr, "NULL");
      else if( isinf(pVal->r) ) sqlite3_str_appendf(pStr,
          pVal->r<0 ? "-9.0e999" : "9.0e999");
      else{
        memcpy(&bits, &pVal->r, sizeof(bits));
        /* %!.17g prints -0.0 as 0.0, and replaying that stores +0.0. */
        if( bits==((sqlite3_uint64)1)<<63 ){
          sqlite3_str_appendall(pStr, "-0.0");
        }else{
          sqlite3_str_appendf(pStr, "%!.17g", pVal->r);
        }
      }
      break;
    }
    case SQLITE_TEXT:
      for(i=0; i<pVal->n; i++){
        if( pVal->p[i]<0x20 || pVal->p[i]==0x7f ){
          hasControl = 1;
          break;
        }
      }
      if( hasControl || (pVal->n>0 && !patchTextIsUtf8(pVal->p, pVal->n)) ){
        sqlite3_str_appendall(pStr, "CAST(X'");
        patchAppendHex(pStr,pVal->p,pVal->n);
        sqlite3_str_appendall(pStr, "' AS TEXT)");
      }else{
        sqlite3_str_appendchar(pStr,1,'\'');
        for(i=0; i<pVal->n; i++){
          if( pVal->p[i]=='\'' ) sqlite3_str_appendchar(pStr,1,'\'');
          sqlite3_str_appendchar(pStr,1,(char)pVal->p[i]);
        }
        sqlite3_str_appendchar(pStr,1,'\'');
      }
      break;
    case SQLITE_BLOB:
      sqlite3_str_appendall(pStr,"X'");
      patchAppendHex(pStr,pVal->p,pVal->n);
      sqlite3_str_appendchar(pStr,1,'\'');
      break;
    default:
      sqlite3_str_appendall(pStr,"NULL");
      break;
  }
}

static int patchValuesEqual(const PatchValue *a, const PatchValue *b){
  if( a->eType!=b->eType ) return 0;
  switch( a->eType ){
    case SQLITE_NULL: return 1;
    case SQLITE_INTEGER: return a->i==b->i;
    case SQLITE_FLOAT: return memcmp(&a->r, &b->r, sizeof(a->r))==0;
    default: return a->n==b->n && memcmp(a->p,b->p,(size_t)a->n)==0;
  }
}

static int patchHasNullPk(
  const PatchSchema *pSchema,
  const u8 *pRec, int nRec,
  i64 intKey
){
  int i;
  PatchValue v;
  for(i=0; i<pSchema->col.nCol; i++){
    if( pSchema->aPk[i]<=0 ) continue;
    patchGetValue(pSchema, pRec, nRec, intKey, i, &v);
    if( v.eType==SQLITE_NULL ) return 1;
  }
  return 0;
}

static void patchAppendWhere(
  sqlite3_str *pStr,
  const PatchSchema *pSchema,
  const PatchSchema *pTo,
  const u8 *pRec, int nRec,
  i64 intKey,
  int isIntKey
){
  int i, j, nPk = 0, bNullPk = 0;
  PatchValue v;
  sqlite3_str_appendall(pStr," WHERE ");
  for(i=0; i<pSchema->col.nCol; i++) if( pSchema->aPk[i]>0 ) nPk++;
  if( nPk==0 ){
    const char *zRowid = patchRowidName(pTo);
    assert( zRowid!=0 );
    patchAppendIdent(pStr,zRowid);
    sqlite3_str_appendf(pStr,"=%lld",intKey);
    return;
  }
  nPk = 0;
  for(i=0; i<pSchema->col.nCol; i++){
    if( pSchema->aPk[i]<=0 ) continue;
    if( nPk++ ) sqlite3_str_appendall(pStr," AND ");
    for(j=0; j<pTo->col.nCol && pTo->aPk[j]!=pSchema->aPk[i]; j++){}
    assert( j<pTo->col.nCol );
    patchAppendIdent(pStr,pTo->col.azName[j]);
    patchGetValue(pSchema,pRec,nRec,intKey,i,&v);
    if( v.eType==SQLITE_NULL ){
      sqlite3_str_appendall(pStr," IS NULL");
      bNullPk = 1;
    }else{
      sqlite3_str_appendchar(pStr,1,'=');
      patchAppendValue(pStr,&v);
    }
  }
  if( bNullPk && isIntKey ){
    const char *zRowid = patchRowidName(pTo);
    assert( zRowid!=0 );
    sqlite3_str_appendall(pStr," AND ");
    patchAppendIdent(pStr,zRowid);
    sqlite3_str_appendf(pStr,"=%lld",intKey);
  }
}

static int patchAppendInsert(PatchCursor *pCur, const char *zTable,
  const PatchSchema *pTo, const u8 *pRec, int nRec, i64 intKey, int isIntKey){
  sqlite3_str *pStr;
  PatchValue v;
  const char *zRowid;
  char *zSql;
  int i, bNeedRowid, rc;
  bNeedRowid = !patchHasPrimaryKey(pTo)
            || (isIntKey && patchHasNullPk(pTo, pRec, nRec, intKey));
  zRowid = bNeedRowid ? patchRowidName(pTo) : 0;
  if( bNeedRowid && !zRowid ){
    patchSetError(pCur->base.pVtab,
      "dolt_patch: table '%s' shadows every rowid alias",zTable);
    return SQLITE_ERROR;
  }
  pStr = sqlite3_str_new(0);
  sqlite3_str_appendall(pStr,"INSERT INTO ");
  patchAppendIdent(pStr,zTable);
  sqlite3_str_appendchar(pStr,1,'(');
  if( zRowid ) patchAppendIdent(pStr,zRowid);
  for(i=0; i<pTo->col.nCol; i++){
    if( i || zRowid ) sqlite3_str_appendall(pStr,",");
    patchAppendIdent(pStr,pTo->col.azName[i]);
  }
  sqlite3_str_appendall(pStr,") VALUES (");
  if( zRowid ) sqlite3_str_appendf(pStr,"%lld",intKey);
  for(i=0; i<pTo->col.nCol; i++){
    if( i || zRowid ) sqlite3_str_appendall(pStr,",");
    patchGetValue(pTo,pRec,nRec,intKey,i,&v);
    patchAppendValue(pStr,&v);
  }
  sqlite3_str_appendchar(pStr,1,')');
  zSql = sqlite3_str_finish(pStr);
  if( !zSql ) return SQLITE_NOMEM;
  rc = patchAppendRow(pCur,zTable,"data",zSql);
  sqlite3_free(zSql);
  return rc;
}

static int patchAppendDelete(PatchCursor *pCur, const char *zTable,
  const PatchSchema *pFrom, const PatchSchema *pTo,
  const u8 *pRec, int nRec, i64 intKey, int isIntKey){
  sqlite3_str *pStr;
  char *zSql;
  int rc;
  int bNeedRowid = !patchHasPrimaryKey(pTo)
                || (isIntKey && patchHasNullPk(pFrom, pRec, nRec, intKey));
  if( bNeedRowid && !patchRowidName(pTo) ){
    patchSetError(pCur->base.pVtab,
      "dolt_patch: table '%s' shadows every rowid alias",zTable);
    return SQLITE_ERROR;
  }
  pStr = sqlite3_str_new(0);
  sqlite3_str_appendall(pStr,"DELETE FROM ");
  patchAppendIdent(pStr,zTable);
  patchAppendWhere(pStr,pFrom,pTo,pRec,nRec,intKey,isIntKey);
  zSql = sqlite3_str_finish(pStr);
  if( !zSql ) return SQLITE_NOMEM;
  rc = patchAppendRow(pCur,zTable,"data",zSql);
  sqlite3_free(zSql);
  return rc;
}

static int patchAppendUpdate(PatchCursor *pCur, const char *zTable,
  const PatchSchema *pFrom, const PatchSchema *pTo,
  const u8 *pOld, int nOld, const u8 *pNew, int nNew, i64 intKey,
  int isIntKey){
  sqlite3_str *pStr;
  PatchValue oldV, newV;
  char *zSql;
  int i, j, nSet = 0, rc;
  int bNeedRowid = !patchHasPrimaryKey(pTo)
                || (isIntKey && patchHasNullPk(pFrom, pOld, nOld, intKey));
  if( bNeedRowid && !patchRowidName(pTo) ){
    patchSetError(pCur->base.pVtab,
      "dolt_patch: table '%s' shadows every rowid alias",zTable);
    return SQLITE_ERROR;
  }
  pStr = sqlite3_str_new(0);
  sqlite3_str_appendall(pStr,"UPDATE ");
  patchAppendIdent(pStr,zTable);
  sqlite3_str_appendall(pStr," SET ");
  for(i=0; i<pTo->col.nCol; i++){
    j = patchColumnIndex(pFrom,pTo->col.azName[i]);
    patchGetValue(pTo,pNew,nNew,intKey,i,&newV);
    if( j>=0 ) patchGetValue(pFrom,pOld,nOld,intKey,j,&oldV);
    else memset(&oldV,0,sizeof(oldV));
    if( j>=0 && patchValuesEqual(&oldV,&newV) ) continue;
    if( nSet++ ) sqlite3_str_appendall(pStr,",");
    patchAppendIdent(pStr,pTo->col.azName[i]);
    sqlite3_str_appendchar(pStr,1,'=');
    patchAppendValue(pStr,&newV);
  }
  if( nSet==0 ){
    rc = sqlite3_str_errcode(pStr);
    zSql = sqlite3_str_finish(pStr);
    sqlite3_free(zSql);
    return rc;
  }
  patchAppendWhere(pStr,pFrom,pTo,pOld,nOld,intKey,isIntKey);
  zSql = sqlite3_str_finish(pStr);
  if( !zSql ) return SQLITE_NOMEM;
  rc = patchAppendRow(pCur,zTable,"data",zSql);
  sqlite3_free(zSql);
  return rc;
}

#define PATCH_DML_ALL            0
#define PATCH_DML_DELETE         1
#define PATCH_DML_UPDATE         2
#define PATCH_DML_INSERT         3
#define PATCH_DML_DELETE_AND_MOD 4
#define PATCH_DML_INSERT_AND_MOD 5

static int patchModifyHasChange(
  const PatchSchema *pFrom,
  const PatchSchema *pTo,
  const u8 *pOld, int nOld,
  const u8 *pNew, int nNew,
  i64 intKey
){
  int i;
  for(i=0; i<pTo->col.nCol; i++){
    PatchValue oldV, newV;
    int j = patchColumnIndex(pFrom, pTo->col.azName[i]);
    patchGetValue(pTo, pNew, nNew, intKey, i, &newV);
    if( j>=0 ){
      patchGetValue(pFrom, pOld, nOld, intKey, j, &oldV);
      if( patchValuesEqual(&oldV, &newV) ) continue;
    }
    return 1;
  }
  return 0;
}

static int patchAppendChange(
  PatchCursor *pCur,
  const PatchTable *pTable,
  const PatchSchema *pFrom,
  const PatchSchema *pTo,
  const ProllyDiffChange *pChange,
  int eDmlMode
){
  const u8 *pOld = pChange->pOldVal;
  const u8 *pNew = pChange->pNewVal;
  int nOld = pChange->nOldVal;
  int nNew = pChange->nNewVal;
  u8 *pOldKey = 0, *pNewKey = 0;
  int nOldKey = 0, nNewKey = 0;
  int isIntKey = ((pTable->pToTable ? pTable->pToTable->flags
                                    : pTable->pFromTable->flags)
                  & PROLLY_NODE_INTKEY)!=0;
  int rc = SQLITE_OK;
  if( eDmlMode==PATCH_DML_DELETE ){
    if( pChange->type!=PROLLY_DIFF_DELETE ) return SQLITE_OK;
  }else if( eDmlMode==PATCH_DML_UPDATE ){
    if( pChange->type!=PROLLY_DIFF_MODIFY ) return SQLITE_OK;
  }else if( eDmlMode==PATCH_DML_INSERT ){
    if( pChange->type!=PROLLY_DIFF_ADD ) return SQLITE_OK;
  }else if( eDmlMode==PATCH_DML_DELETE_AND_MOD ){
    if( pChange->type!=PROLLY_DIFF_DELETE && pChange->type!=PROLLY_DIFF_MODIFY ){
      return SQLITE_OK;
    }
  }else if( eDmlMode==PATCH_DML_INSERT_AND_MOD ){
    if( pChange->type!=PROLLY_DIFF_ADD && pChange->type!=PROLLY_DIFF_MODIFY ){
      return SQLITE_OK;
    }
  }
  if( pTable->pFromSchema && nOld==0 && pChange->type!=PROLLY_DIFF_ADD ){
    rc = doltliteRecordFromClusteredKey(pFrom->db,pTable->zFromName,
              pChange->pKey,pChange->nKey,&pOldKey,&nOldKey);
    if( rc!=SQLITE_OK ) goto done;
    if( pOldKey ){ pOld=pOldKey; nOld=nOldKey; }
  }
  if( pTable->pToSchema && nNew==0 && pChange->type!=PROLLY_DIFF_DELETE ){
    rc = doltliteRecordFromClusteredKey(pTo->db,pTable->zToName,
              pChange->pKey,pChange->nKey,&pNewKey,&nNewKey);
    if( rc!=SQLITE_OK ) goto done;
    if( pNewKey ){ pNew=pNewKey; nNew=nNewKey; }
  }
  if( pChange->type==PROLLY_DIFF_ADD ){
    rc = patchAppendInsert(pCur,pTable->zToName,pTo,pNew,nNew,pChange->intKey,
                           isIntKey);
  }else if( pChange->type==PROLLY_DIFF_DELETE ){
    rc = patchAppendDelete(pCur,pTable->zToName,pFrom,pTo,
                           pOld,nOld,pChange->intKey,isIntKey);
  }else if( eDmlMode==PATCH_DML_DELETE_AND_MOD ){
    if( patchModifyHasChange(pFrom,pTo,pOld,nOld,pNew,nNew,pChange->intKey) ){
      rc = patchAppendDelete(pCur,pTable->zToName,pFrom,pTo,
                             pOld,nOld,pChange->intKey,isIntKey);
    }
  }else if( eDmlMode==PATCH_DML_INSERT_AND_MOD ){
    if( patchModifyHasChange(pFrom,pTo,pOld,nOld,pNew,nNew,pChange->intKey) ){
      rc = patchAppendInsert(pCur,pTable->zToName,pTo,pNew,nNew,pChange->intKey,
                             isIntKey);
    }
  }else{
    rc = patchAppendUpdate(pCur,pTable->zToName,pFrom,pTo,pOld,nOld,pNew,nNew,
                           pChange->intKey,isIntKey);
  }
done:
  sqlite3_free(pOldKey);
  sqlite3_free(pNewKey);
  return rc;
}

static int patchShouldSwapModifies(
  sqlite3 *db,
  const PatchTable *pTable,
  const PatchSchema *pFrom,
  const PatchSchema *pTo,
  int *pbSwap
){
  ProllyDiffIter it;
  ProllyDiffChange *pChange = 0;
  ChunkStore *cs = doltliteGetChunkStore(db);
  ProllyCache *pCache = doltliteGetCache(db);
  ProllyHash oldRoot, newRoot;
  u8 fromFlags, toFlags;
  int nMod = 0, rc;
  *pbSwap = 0;
  if( !pTable->bHasUnique || pTable->isFkParent ) return SQLITE_OK;
  if( !pTable->pFromTable || !pTable->pToTable ) return SQLITE_OK;
  oldRoot = pTable->pFromTable->root;
  newRoot = pTable->pToTable->root;
  fromFlags = pTable->pFromTable->flags;
  toFlags = pTable->pToTable->flags;
  rc = prollyDiffIterOpen(&it, cs, pCache, &oldRoot, &newRoot,
                          fromFlags, toFlags);
  if( rc!=SQLITE_OK ) return rc;
  while( (rc = prollyDiffIterStep(&it, &pChange))==SQLITE_ROW ){
    const u8 *pOld = pChange->pOldVal;
    const u8 *pNew = pChange->pNewVal;
    int nOld = pChange->nOldVal;
    int nNew = pChange->nNewVal;
    u8 *pOldKey = 0, *pNewKey = 0;
    int nOldKey = 0, nNewKey = 0;
    if( pChange->type!=PROLLY_DIFF_MODIFY ) continue;
    if( pTable->pFromSchema && nOld==0 ){
      rc = doltliteRecordFromClusteredKey(pFrom->db, pTable->zFromName,
                pChange->pKey, pChange->nKey, &pOldKey, &nOldKey);
      if( rc!=SQLITE_OK ){ sqlite3_free(pOldKey); break; }
      if( pOldKey ){ pOld = pOldKey; nOld = nOldKey; }
    }
    if( pTable->pToSchema && nNew==0 ){
      rc = doltliteRecordFromClusteredKey(pTo->db, pTable->zToName,
                pChange->pKey, pChange->nKey, &pNewKey, &nNewKey);
      if( rc!=SQLITE_OK ){
        sqlite3_free(pOldKey);
        sqlite3_free(pNewKey);
        break;
      }
      if( pNewKey ){ pNew = pNewKey; nNew = nNewKey; }
    }
    if( patchModifyHasChange(pFrom, pTo, pOld, nOld, pNew, nNew,
                             pChange->intKey) ){
      nMod++;
    }
    sqlite3_free(pOldKey);
    sqlite3_free(pNewKey);
    if( nMod>=2 ){
      *pbSwap = 1;
      rc = SQLITE_DONE;
      break;
    }
  }
  prollyDiffIterClose(&it);
  return rc==SQLITE_DONE ? SQLITE_OK : rc;
}

static int patchAppendData(
  PatchCursor *pCur,
  sqlite3 *db,
  const PatchTable *pTable,
  const PatchSchema *pFrom,
  const PatchSchema *pTo,
  int eDmlMode
){
  ProllyDiffIter it;
  ProllyDiffChange *pChange = 0;
  ChunkStore *cs = doltliteGetChunkStore(db);
  ProllyCache *pCache = doltliteGetCache(db);
  ProllyHash oldRoot, newRoot;
  u8 fromFlags;
  u8 toFlags;
  int rc;
  memset(&oldRoot,0,sizeof(oldRoot));
  memset(&newRoot,0,sizeof(newRoot));
  if( pTable->pFromTable ) oldRoot = pTable->pFromTable->root;
  if( pTable->pToTable ) newRoot = pTable->pToTable->root;
  fromFlags = pTable->pFromTable ? pTable->pFromTable->flags
                                 : pTable->pToTable->flags;
  toFlags = pTable->pToTable ? pTable->pToTable->flags
                             : pTable->pFromTable->flags;
  rc = prollyDiffIterOpen(&it,cs,pCache,&oldRoot,&newRoot,fromFlags,toFlags);
  if( rc!=SQLITE_OK ) return rc;
  while( (rc=prollyDiffIterStep(&it,&pChange))==SQLITE_ROW ){
    rc = patchAppendChange(pCur,pTable,pFrom,pTo,pChange,eDmlMode);
    if( rc!=SQLITE_OK ) break;
  }
  prollyDiffIterClose(&it);
  return rc==SQLITE_DONE ? SQLITE_OK : rc;
}

static int patchRecordHasExplicitNull(
  const PatchSchema *pSchema,
  const u8 *pRec, int nRec,
  int iCol
){
  DoltliteRecordInfo ri = {0};
  int iField, isNull;
  if( !pRec || nRec<=0 ) return 0;
  if( iCol<0 || iCol>=pSchema->col.nCol ) return 0;
  if( iCol==pSchema->col.iPkCol ) return 0;
  doltliteParseRecord(pRec, nRec, &ri);
  iField = pSchema->col.aColToRec ? pSchema->col.aColToRec[iCol] : iCol;
  isNull = (iField>=0 && iField<ri.nField && ri.aType[iField]==0);
  doltliteRecordInfoClear(&ri);
  return isNull;
}

static int patchAppendDefaultNulls(
  PatchCursor *pCur,
  sqlite3 *db,
  const PatchTable *pTable,
  const PatchSchema *pFrom,
  const PatchSchema *pTo,
  int iAdded
){
  ChunkStore *cs = doltliteGetChunkStore(db);
  ProllyCache *pCache = doltliteGetCache(db);
  const struct TableEntry *pOld = pTable->pFromTable;
  const struct TableEntry *pNew = pTable->pToTable;
  ProllyCursor oldCur, newCur;
  int res, rc;

  if( prollyHashIsEmpty(&pOld->root) || prollyHashIsEmpty(&pNew->root) ){
    return SQLITE_OK;
  }
  prollyCursorInit(&oldCur,cs,pCache,&pOld->root,pOld->flags);
  prollyCursorInit(&newCur,cs,pCache,&pNew->root,pNew->flags);
  rc = prollyCursorFirst(&newCur,&res);
  for(; rc==SQLITE_OK && prollyCursorIsValid(&newCur);
      rc=prollyCursorNext(&newCur)){
    ProllyDiffChange change = {0};
    int equal;
    prollyCursorValue(&newCur,&change.pNewVal,&change.nNewVal);
    if( !patchRecordHasExplicitNull(pTo,change.pNewVal,change.nNewVal,iAdded) ){
      continue;
    }

    if( pNew->flags & PROLLY_NODE_INTKEY ){
      change.intKey = prollyCursorIntKey(&newCur);
      rc = prollyCursorSeekInt(&oldCur,change.intKey,&res);
    }else{
      prollyCursorKey(&newCur,&change.pKey,&change.nKey);
      rc = prollyCursorSeekBlob(&oldCur,change.pKey,change.nKey,&res);
    }
    if( rc!=SQLITE_OK ) break;
    if( res!=0 || !prollyCursorIsValid(&oldCur) ) continue;

    /* The ordinary diff already emits inserts and unequal records. */
    prollyCursorValue(&oldCur,&change.pOldVal,&change.nOldVal);
    rc = prollyValuesEqual(change.pOldVal,change.nOldVal,
                           change.pNewVal,change.nNewVal,&equal);
    if( rc!=SQLITE_OK ) break;
    if( equal ){
      change.type = PROLLY_DIFF_MODIFY;
      rc = patchAppendChange(pCur,pTable,pFrom,pTo,&change,PATCH_DML_ALL);
      if( rc!=SQLITE_OK ) break;
    }
  }
  prollyCursorClose(&oldCur);
  prollyCursorClose(&newCur);
  return rc;
}

static int patchAppendAllData(
  PatchCursor *pCur,
  sqlite3 *db,
  const PatchTable *pTable,
  const PatchSchema *pTo
){
  PatchTable allTo = *pTable;
  PatchSchema empty;
  memset(&empty,0,sizeof(empty));
  allTo.pFromSchema = 0;
  allTo.pFromTable = 0;
  allTo.zFromName = 0;
  return patchAppendData(pCur,db,&allTo,&empty,pTo,PATCH_DML_ALL);
}

static int patchTableUnchanged(
  const PatchTable*, SchemaEntry*, int, SchemaEntry*, int
);

/* Index, trigger and table names are global to the schema, and ALTER TABLE
** re-reads every view. So the patch frees names before any statement reuses
** one, and keeps each table in place while another is altered: creates of
** new tables come before the alters and drops of old/rebuilt ones after. */
#define PATCH_PHASE_DROP_OBJECTS  0
#define PATCH_PHASE_CREATE        1
#define PATCH_PHASE_ALTER         2
#define PATCH_PHASE_DROP_TABLE    3
#define PATCH_PHASE_CREATE_FREED  4
#define PATCH_PHASE_DATA_DEL_PRE  5
#define PATCH_PHASE_DATA          6
#define PATCH_PHASE_DATA_DEL_POST 7
#define PATCH_PHASE_VTAB_DATA     8
#define PATCH_PHASE_INDEX         9
#define PATCH_NPHASE             10

static int patchVtabDataMode(const Table *t){
  const char *zMod;
  int i;
  if( !t || !IsVirtual(t) || t->u.vtab.nArg<1 || !t->u.vtab.azArg[0] ){
    return PATCH_VTAB_NONE;
  }
  zMod = t->u.vtab.azArg[0];
  if( sqlite3_stricmp(zMod,"rtree")==0
   || sqlite3_stricmp(zMod,"rtree_i32")==0 ){
    return PATCH_VTAB_ROWS_NO_ROWID;
  }
  if( sqlite3_stricmp(zMod,"fts3")==0
   || sqlite3_stricmp(zMod,"fts4")==0
   || sqlite3_stricmp(zMod,"fts5")==0 ){
    for(i=3; i<t->u.vtab.nArg; i++){
      const char *z = t->u.vtab.azArg[i];
      if( !z ) continue;
      while( sqlite3Isspace(*z) ) z++;
      if( sqlite3_strnicmp(z,"content",7)!=0 ) continue;
      z += 7;
      while( sqlite3Isspace(*z) ) z++;
      if( *z!='=' ) continue;
      z++;
      while( sqlite3Isspace(*z) ) z++;
      if( *z=='\0' ) return PATCH_VTAB_SHADOW;
      if( *z=='\'' || *z=='"' || *z=='`' || *z=='[' ){
        char closeCh = (*z=='[') ? ']' : *z;
        const char *zEnd = z + 1;
        while( *zEnd && *zEnd!=closeCh ) zEnd++;
        if( zEnd==z+1 ) return PATCH_VTAB_SHADOW;
      }
      return PATCH_VTAB_REBUILD;
    }
    return PATCH_VTAB_ROWS_ROWID;
  }
  if( sqlite3_stricmp(zMod,"fts3tokenize")==0
   || sqlite3_stricmp(zMod,"fts4aux")==0
   || sqlite3_stricmp(zMod,"fts5vocab")==0 ){
    return PATCH_VTAB_NONE;
  }
  return PATCH_VTAB_ROWS_ROWID;
}

static int patchAppendVtabData(
  PatchCursor *pCur,
  sqlite3 *db,
  PatchTable *pTable,
  struct TableEntry *aToTable, int nToTable,
  SchemaEntry *aToSchema, int nToSchema,
  int bDeleteFirst
){
  sqlite3 *tmp = 0;
  sqlite3_stmt *pCols = 0;
  sqlite3_stmt *pSel = 0;
  sqlite3_str *pColNames = 0;
  char *zColNames = 0;
  char *zSelSql = 0;
  const char *zRowid = 0;
  Table *t;
  int hasShadows = 0;
  int mode, nCol = 0, i, rc = SQLITE_OK;

  for(i=0; i<nToTable; i++){
    if( aToTable[i].iTable>1 && aToTable[i].zName
     && doltliteVtabShadowNameMatch(db, pTable->pToSchema, aToTable[i].zName) ){
      hasShadows = 1;
      break;
    }
  }
  if( !hasShadows ) return SQLITE_OK;

  rc = sqlite3_open_v2("", &tmp, SQLITE_OPEN_READWRITE|SQLITE_OPEN_CREATE, 0);
  if( rc!=SQLITE_OK ) goto done;
  tmp->mDbFlags |= DBFLAG_DoltliteDump;
  rc = doltliteExecStoredSql(tmp, pTable->pToSchema->zSql);
  if( rc!=SQLITE_OK ){
    patchSetError(pCur->base.pVtab, "dolt_patch: %s", sqlite3_errmsg(tmp));
    goto done;
  }
  t = sqlite3FindTable(tmp, pTable->zToName, "main");
  mode = patchVtabDataMode(t);
  if( mode==PATCH_VTAB_NONE ) goto done;
  if( mode==PATCH_VTAB_REBUILD ){
    /* Defer external-content FTS rebuild until after views are created. */
    pTable->vtabNeedsRebuild = 1;
    goto done;
  }
  if( mode==PATCH_VTAB_SHADOW ){
    /* Contentless FTS4/FTS5 tables cannot be queried for source text, so
    ** patch their owned shadow tables directly (matching doltlite_dump.c). */
    for(i=0; i<nToTable && rc==SQLITE_OK; i++){
      SchemaEntry *pShadowSchema;
      PatchSchema shadowSchema;
      PatchTable shadowPt;
      char *zDel;
      if( aToTable[i].iTable<=1 || !aToTable[i].zName ) continue;
      if( !doltliteVtabShadowNameMatch(db, pTable->pToSchema, aToTable[i].zName) ){
        continue;
      }
      pShadowSchema = patchFindTableSchema(aToSchema, nToSchema, aToTable[i].zName);
      if( !pShadowSchema ) continue;
      zDel = sqlite3_mprintf("DELETE FROM \"%w\"", aToTable[i].zName);
      if( !zDel ){ rc = SQLITE_NOMEM; break; }
      rc = patchAppendRow(pCur, aToTable[i].zName, "data", zDel);
      sqlite3_free(zDel);
      if( rc!=SQLITE_OK ) break;

      memset(&shadowSchema, 0, sizeof(shadowSchema));
      memset(&shadowPt, 0, sizeof(shadowPt));
      shadowPt.pToTable = &aToTable[i];
      shadowPt.pToSchema = pShadowSchema;
      shadowPt.zToName = aToTable[i].zName;
      rc = patchSchemaLoad(pShadowSchema, &shadowSchema);
      if( rc==SQLITE_OK ){
        rc = patchAppendAllData(pCur, db, &shadowPt, &shadowSchema);
      }
      patchSchemaClear(&shadowSchema);
    }
    goto done;
  }

  for(i=0; i<nToTable && rc==SQLITE_OK; i++){
    SchemaEntry *pShadowSchema;
    PatchSchema shadowSchema;
    PatchTable shadowPt;
    PatchCursor shadowCur;
    char *zDel;
    int k;
    if( aToTable[i].iTable<=1 || !aToTable[i].zName ) continue;
    if( !doltliteVtabShadowNameMatch(db, pTable->pToSchema, aToTable[i].zName) ){
      continue;
    }
    pShadowSchema = patchFindTableSchema(aToSchema, nToSchema, aToTable[i].zName);
    if( !pShadowSchema ) continue;
    zDel = sqlite3_mprintf("DELETE FROM main.\"%w\"", aToTable[i].zName);
    if( !zDel ){ rc = SQLITE_NOMEM; break; }
    rc = sqlite3_exec(tmp, zDel, 0, 0, 0);
    sqlite3_free(zDel);
    if( rc!=SQLITE_OK ) break;

    memset(&shadowSchema, 0, sizeof(shadowSchema));
    memset(&shadowPt, 0, sizeof(shadowPt));
    memset(&shadowCur, 0, sizeof(shadowCur));
    shadowCur.base.pVtab = pCur->base.pVtab;
    shadowPt.pToTable = &aToTable[i];
    shadowPt.pToSchema = pShadowSchema;
    shadowPt.zToName = aToTable[i].zName;
    rc = patchSchemaLoad(pShadowSchema, &shadowSchema);
    if( rc==SQLITE_OK ){
      rc = patchAppendAllData(&shadowCur, db, &shadowPt, &shadowSchema);
    }
    for(k=0; rc==SQLITE_OK && k<shadowCur.nRow; k++){
      rc = sqlite3_exec(tmp, shadowCur.aRow[k].zSql, 0, 0, 0);
    }
    patchRowsClear(&shadowCur);
    patchSchemaClear(&shadowSchema);
  }
  if( rc!=SQLITE_OK ) goto done;

  if( bDeleteFirst ){
    char *zDel = sqlite3_mprintf("DELETE FROM \"%w\"", pTable->zToName);
    if( !zDel ){ rc = SQLITE_NOMEM; goto done; }
    rc = patchAppendRow(pCur, pTable->zToName, "data", zDel);
    sqlite3_free(zDel);
    if( rc!=SQLITE_OK ) goto done;
  }

  pColNames = sqlite3_str_new(0);
  if( !pColNames ){ rc = SQLITE_NOMEM; goto done; }
  {
    char *zPragma = sqlite3_mprintf("PRAGMA main.table_info(\"%w\")",
                                    pTable->zToName);
    if( !zPragma ){ rc = SQLITE_NOMEM; goto done; }
    rc = sqlite3_prepare_v2(tmp, zPragma, -1, &pCols, 0);
    sqlite3_free(zPragma);
    if( rc!=SQLITE_OK ) goto done;
  }
  if( mode==PATCH_VTAB_ROWS_ROWID ){
    static const char *const aliases[] = { "rowid", "_rowid_", "oid" };
    for(i=0; i<3; i++){
      if( sqlite3ColumnIndex(t, aliases[i])<0 ){
        zRowid = aliases[i];
        break;
      }
    }
    if( zRowid ){
      patchAppendIdent(pColNames, zRowid);
      nCol++;
    }
  }
  while( (rc = sqlite3_step(pCols))==SQLITE_ROW ){
    const char *zCol = (const char*)sqlite3_column_text(pCols, 1);
    if( tmp->mallocFailed ){ rc = SQLITE_NOMEM; goto done; }
    if( !zCol ) continue;
    if( nCol>0 ) sqlite3_str_appendchar(pColNames, 1, ',');
    patchAppendIdent(pColNames, zCol);
    nCol++;
  }
  if( rc!=SQLITE_DONE ) goto done;
  rc = sqlite3_finalize(pCols);
  pCols = 0;
  if( rc!=SQLITE_OK ) goto done;
  zColNames = sqlite3_str_finish(pColNames);
  pColNames = 0;
  if( !zColNames ){ rc = SQLITE_NOMEM; goto done; }
  if( nCol<=0 ) goto done;

  if( zRowid ){
    zSelSql = sqlite3_mprintf("SELECT %s FROM main.\"%w\" ORDER BY \"%w\"",
                              zColNames, pTable->zToName, zRowid);
  }else{
    zSelSql = sqlite3_mprintf("SELECT %s FROM main.\"%w\"",
                              zColNames, pTable->zToName);
  }
  if( !zSelSql ){ rc = SQLITE_NOMEM; goto done; }
  rc = sqlite3_prepare_v2(tmp, zSelSql, -1, &pSel, 0);
  if( rc!=SQLITE_OK ) goto done;

  while( (rc = sqlite3_step(pSel))==SQLITE_ROW ){
    sqlite3_str *pIns = sqlite3_str_new(0);
    char *zIns;
    if( !pIns ){ rc = SQLITE_NOMEM; goto done; }
    sqlite3_str_appendall(pIns, "INSERT INTO ");
    patchAppendIdent(pIns, pTable->zToName);
    sqlite3_str_appendf(pIns, "(%s) VALUES (", zColNames);
    for(i=0; i<nCol; i++){
      PatchValue v;
      memset(&v, 0, sizeof(v));
      if( i>0 ) sqlite3_str_appendchar(pIns, 1, ',');
      v.eType = sqlite3_column_type(pSel, i);
      if( v.eType==SQLITE_INTEGER ){
        v.i = sqlite3_column_int64(pSel, i);
      }else if( v.eType==SQLITE_FLOAT ){
        v.r = sqlite3_column_double(pSel, i);
      }else if( v.eType==SQLITE_TEXT ){
        v.p = sqlite3_column_text(pSel, i);
        v.n = sqlite3_column_bytes(pSel, i);
        if( tmp->mallocFailed || (v.n>0 && !v.p) ){
          sqlite3_free(sqlite3_str_finish(pIns));
          rc = SQLITE_NOMEM;
          goto done;
        }
      }else if( v.eType==SQLITE_BLOB ){
        v.p = (const u8*)sqlite3_column_blob(pSel, i);
        v.n = sqlite3_column_bytes(pSel, i);
        if( tmp->mallocFailed || (v.n>0 && !v.p) ){
          sqlite3_free(sqlite3_str_finish(pIns));
          rc = SQLITE_NOMEM;
          goto done;
        }
      }
      patchAppendValue(pIns, &v);
    }
    sqlite3_str_appendchar(pIns, 1, ')');
    zIns = sqlite3_str_finish(pIns);
    if( !zIns ){ rc = SQLITE_NOMEM; goto done; }
    rc = patchAppendRow(pCur, pTable->zToName, "data", zIns);
    sqlite3_free(zIns);
    if( rc!=SQLITE_OK ) goto done;
  }
  if( rc==SQLITE_DONE ) rc = SQLITE_OK;

done:
  if( pColNames ) sqlite3_free(sqlite3_str_finish(pColNames));
  sqlite3_finalize(pCols);
  sqlite3_finalize(pSel);
  sqlite3_free(zColNames);
  sqlite3_free(zSelSql);
  if( tmp ) sqlite3_close(tmp);
  return rc;
}

static int patchGenerateTable(
  PatchCursor *pCur,
  sqlite3 *db,
  PatchTable *pTable,
  struct TableEntry *aToTable, int nToTable,
  SchemaEntry *aFromSchema, int nFromSchema,
  SchemaEntry *aToSchema, int nToSchema,
  int ePhase,
  int nFkEdge,
  int bAnyFkUnique
){
  PatchSchema from, to;
  char *zNativeAlter = 0;
  int schemaChanged, bRebuild = 0;
  int iAddedDefault = -1;
  int rc = SQLITE_OK;
  memset(&from,0,sizeof(from));
  memset(&to,0,sizeof(to));
  if( patchTableUnchanged(pTable,aFromSchema,nFromSchema,
                          aToSchema,nToSchema) ){
    return SQLITE_OK;
  }
  if( pTable->isVirtual ){
    if( !pTable->pToSchema ){
      if( ePhase==PATCH_PHASE_DROP_TABLE ){
        char *zSql = sqlite3_mprintf("DROP TABLE \"%w\"", pTable->zFromName);
        if( !zSql ) return SQLITE_NOMEM;
        rc = patchAppendRow(pCur, pTable->zFromName, "schema", zSql);
        sqlite3_free(zSql);
      }
      return rc;
    }
    if( !pTable->pFromSchema ){
      int bNameTaken = findSchemaEntry(aFromSchema, nFromSchema,
                                       pTable->zToName)!=0;
      if( ePhase==(bNameTaken ? PATCH_PHASE_CREATE_FREED : PATCH_PHASE_CREATE) ){
        rc = patchAppendRow(pCur, pTable->zToName, "schema",
                            pTable->pToSchema->zSql);
      }else if( ePhase==PATCH_PHASE_VTAB_DATA ){
        rc = patchAppendVtabData(pCur, db, pTable, aToTable, nToTable,
                                 aToSchema, nToSchema, 0);
      }
      return rc;
    }
    schemaChanged = strcmp(pTable->zFromName, pTable->zToName)!=0
        || strcmp(pTable->pFromSchema->zSql, pTable->pToSchema->zSql)!=0
        || (pTable->vtabDataChanged && pTable->isShadowVtab);
    if( ePhase==PATCH_PHASE_DROP_TABLE && schemaChanged ){
      char *zSql = sqlite3_mprintf("DROP TABLE \"%w\"", pTable->zFromName);
      if( !zSql ) return SQLITE_NOMEM;
      rc = patchAppendRow(pCur, pTable->zToName, "schema", zSql);
      sqlite3_free(zSql);
    }else if( ePhase==PATCH_PHASE_CREATE_FREED && schemaChanged ){
      rc = patchAppendRow(pCur, pTable->zToName, "schema",
                          pTable->pToSchema->zSql);
    }else if( ePhase==PATCH_PHASE_VTAB_DATA ){
      rc = patchAppendVtabData(pCur, db, pTable, aToTable, nToTable,
                               aToSchema, nToSchema, !schemaChanged);
    }
    return rc;
  }
  if( pTable->pFromSchema ){
    rc = patchSchemaLoad(pTable->pFromSchema,&from);
    if( rc!=SQLITE_OK ) goto done;
  }
  if( pTable->pToSchema ){
    rc = patchSchemaLoad(pTable->pToSchema,&to);
    if( rc!=SQLITE_OK ) goto done;
  }
  if( !pTable->pToSchema ){
    if( ePhase==PATCH_PHASE_DROP_OBJECTS ){
      rc = patchAppendAllObjectDrops(pCur, pTable->zFromName,
                                     aFromSchema, nFromSchema);
    }else if( ePhase==PATCH_PHASE_DROP_TABLE ){
      char *zSql = sqlite3_mprintf("DROP TABLE \"%w\"",pTable->zFromName);
      if( !zSql ){ rc=SQLITE_NOMEM; goto done; }
      rc = patchAppendRow(pCur,pTable->zFromName,"schema",zSql);
      sqlite3_free(zSql);
    }
    goto done;
  }
  if( !pTable->pFromSchema ){
    int bNameTaken = findSchemaEntry(aFromSchema,nFromSchema,
                                     pTable->zToName)!=0;
    if( ePhase==(bNameTaken ? PATCH_PHASE_CREATE_FREED : PATCH_PHASE_CREATE) ){
      rc = patchAppendRow(pCur,pTable->zToName,"schema",
                          pTable->pToSchema->zSql);
    }else if( ePhase==PATCH_PHASE_DATA ){
      rc = patchAppendData(pCur,db,pTable,&from,&to,PATCH_DML_ALL);
    }else if( ePhase==PATCH_PHASE_INDEX ){
      rc = patchAppendAssociated(pCur,pTable->zToName,aToSchema,nToSchema);
    }
    goto done;
  }
  schemaChanged = strcmp(pTable->zFromName,pTable->zToName)!=0
      || strcmp(pTable->pFromSchema->zSql,pTable->pToSchema->zSql)!=0;
  if( schemaChanged ){
    rc = patchNativeAlter(pTable,&from,&to,&zNativeAlter,&iAddedDefault);
    if( rc!=SQLITE_OK ) goto done;
    bRebuild = !zNativeAlter
            || pTable->pFromTable->flags!=pTable->pToTable->flags;
  }
  switch( ePhase ){
    case PATCH_PHASE_DROP_OBJECTS:
      if( !bRebuild ){
        rc = patchAppendObjectDrops(pCur,pTable->zFromName,
                aFromSchema,nFromSchema,aToSchema,nToSchema);
      }else{
        rc = patchAppendAllObjectDrops(pCur,pTable->zFromName,
                aFromSchema,nFromSchema);
      }
      break;
    case PATCH_PHASE_ALTER:
      if( !bRebuild && schemaChanged ){
        rc = patchAppendRow(pCur,pTable->zToName,"schema",zNativeAlter);
      }
      break;
    case PATCH_PHASE_DROP_TABLE:
      if( bRebuild ){
        char *zSql = sqlite3_mprintf("DROP TABLE \"%w\"", pTable->zFromName);
        if( !zSql ){ rc = SQLITE_NOMEM; goto done; }
        rc = patchAppendRow(pCur, pTable->zToName, "schema", zSql);
        sqlite3_free(zSql);
      }
      break;
    case PATCH_PHASE_CREATE_FREED:
      if( bRebuild ){
        rc = patchAppendRow(pCur, pTable->zToName, "schema",
                            pTable->pToSchema->zSql);
      }
      break;
    case PATCH_PHASE_DATA_DEL_PRE:
      if( !bRebuild && nFkEdge>0 && (bAnyFkUnique || pTable->bHasUnique) ){
        int bSwapMod = 0;
        rc = patchShouldSwapModifies(db, pTable, &from, &to, &bSwapMod);
        if( rc==SQLITE_OK ){
          rc = patchAppendData(pCur, db, pTable, &from, &to,
                               bSwapMod ? PATCH_DML_DELETE_AND_MOD
                                        : PATCH_DML_DELETE);
        }
      }
      break;
    case PATCH_PHASE_DATA:
      if( bRebuild ){
        rc = patchAppendAllData(pCur,db,pTable,&to);
      }else if( nFkEdge>0 ){
        int bSwapMod = 0;
        rc = patchShouldSwapModifies(db, pTable, &from, &to, &bSwapMod);
        if( rc==SQLITE_OK && !bSwapMod ){
          rc = patchAppendData(pCur, db, pTable, &from, &to, PATCH_DML_UPDATE);
        }
        if( rc==SQLITE_OK && iAddedDefault>=0 ){
          rc = patchAppendDefaultNulls(pCur, db, pTable, &from, &to,
                                       iAddedDefault);
        }
        if( rc==SQLITE_OK ){
          rc = patchAppendData(pCur, db, pTable, &from, &to,
                               bSwapMod ? PATCH_DML_INSERT_AND_MOD
                                        : PATCH_DML_INSERT);
        }
      }else if( pTable->bHasUnique ){
        int bSwapMod = 0;
        rc = patchShouldSwapModifies(db, pTable, &from, &to, &bSwapMod);
        if( rc==SQLITE_OK ){
          rc = patchAppendData(pCur, db, pTable, &from, &to,
                               bSwapMod ? PATCH_DML_DELETE_AND_MOD
                                        : PATCH_DML_DELETE);
        }
        if( rc==SQLITE_OK && !bSwapMod ){
          rc = patchAppendData(pCur, db, pTable, &from, &to, PATCH_DML_UPDATE);
        }
        if( rc==SQLITE_OK && iAddedDefault>=0 ){
          rc = patchAppendDefaultNulls(pCur, db, pTable, &from, &to,
                                       iAddedDefault);
        }
        if( rc==SQLITE_OK ){
          rc = patchAppendData(pCur, db, pTable, &from, &to,
                               bSwapMod ? PATCH_DML_INSERT_AND_MOD
                                        : PATCH_DML_INSERT);
        }
      }else{
        rc = patchAppendData(pCur,db,pTable,&from,&to,PATCH_DML_ALL);
        if( rc==SQLITE_OK && iAddedDefault>=0 ){
          rc = patchAppendDefaultNulls(pCur,db,pTable,&from,&to,iAddedDefault);
        }
      }
      break;
    case PATCH_PHASE_DATA_DEL_POST:
      if( !bRebuild && nFkEdge>0 && !bAnyFkUnique && !pTable->bHasUnique ){
        rc = patchAppendData(pCur, db, pTable, &from, &to, PATCH_DML_DELETE);
      }
      break;
    case PATCH_PHASE_INDEX:
      if( bRebuild ){
        rc = patchAppendAssociated(pCur,pTable->zToName,aToSchema,nToSchema);
      }else{
        rc = patchAppendIndexCreates(pCur,pTable->zToName,
                aFromSchema,nFromSchema,aToSchema,nToSchema);
      }
      break;
    default:
      break;
  }
done:
  sqlite3_free(zNativeAlter);
  patchSchemaClear(&from);
  patchSchemaClear(&to);
  return rc;
}

static int patchTableUnchanged(
  const PatchTable *pTable,
  SchemaEntry *aFromSchema, int nFromSchema,
  SchemaEntry *aToSchema, int nToSchema
){
  if( pTable->isVirtual ){
    return pTable->pFromSchema && pTable->pToSchema
        && strcmp(pTable->zFromName,pTable->zToName)==0
        && strcmp(pTable->pFromSchema->zSql,pTable->pToSchema->zSql)==0
        && !pTable->vtabDataChanged
        && !patchObjectsDiffer(pTable->zToName,aFromSchema,nFromSchema,
                               aToSchema,nToSchema);
  }
  return pTable->pFromSchema && pTable->pToSchema
      && strcmp(pTable->zFromName,pTable->zToName)==0
      && strcmp(pTable->pFromSchema->zSql,pTable->pToSchema->zSql)==0
      && prollyHashCompare(&pTable->pFromTable->root,
                           &pTable->pToTable->root)==0
      && !patchObjectsDiffer(pTable->zToName,aFromSchema,nFromSchema,
                             aToSchema,nToSchema);
}

/* Replaying a DROP deletes the object's statistics rows, even when the
** patch re-creates the object and both ends hold the same statistics. */
static int patchDropsObject(PatchCursor *pCur){
  int i;
  for(i=0; i<pCur->nRow; i++){
    if( strcmp(pCur->aRow[i].zType,"schema")==0
     && sqlite3_strnicmp(pCur->aRow[i].zSql,"DROP ",5)==0 ) return 1;
  }
  return 0;
}

/* Return whether any CREATE statement already emitted in pCur creates
** sqlite_sequence (i.e. creates an AUTOINCREMENT table). */
static int patchHasCreatedSequence(PatchCursor *pCur, int *pbCreated){
  sqlite3 *tmp = 0;
  int i, hasCreate = 0, rc = SQLITE_OK;
  *pbCreated = 0;
  for(i=0; i<pCur->nRow; i++){
    if( strcmp(pCur->aRow[i].zType, "schema")==0
     && sqlite3_strnicmp(pCur->aRow[i].zSql, "CREATE ", 7)==0 ){
      hasCreate = 1;
      break;
    }
  }
  if( !hasCreate ) return SQLITE_OK;
  rc = sqlite3_open(":memory:", &tmp);
  if( rc!=SQLITE_OK ){
    if( tmp ) sqlite3_close(tmp);
    return rc;
  }
  tmp->mDbFlags |= DBFLAG_DoltliteDump;
  for(i=0; i<pCur->nRow; i++){
    if( strcmp(pCur->aRow[i].zType, "schema")!=0 ) continue;
    if( sqlite3_strnicmp(pCur->aRow[i].zSql, "CREATE ", 7)!=0 ) continue;
    rc = sqlite3_exec(tmp, pCur->aRow[i].zSql, 0, 0, 0);
    if( rc==SQLITE_NOMEM ) break;
    rc = SQLITE_OK;
  }
  if( rc==SQLITE_OK ){
    rc = sqlite3_exec(tmp, "SELECT 1 FROM main.sqlite_schema LIMIT 1", 0, 0, 0);
    if( rc==SQLITE_OK && sqlite3FindTable(tmp, "sqlite_sequence", "main") ){
      *pbCreated = 1;
    }
  }
  sqlite3_close(tmp);
  return rc;
}

/* SQLite's own bookkeeping tables are versioned but cannot be created by
** name, so a change replaces the whole content of the one the replaying
** database already has. */
static int patchAppendSystemTable(
  PatchCursor *pCur,
  sqlite3 *db,
  const char *zName,
  const char *zCreate,
  SchemaEntry *aFromSchema, int nFromSchema,
  SchemaEntry *aToSchema, int nToSchema,
  struct TableEntry *aFromTable, int nFromTable,
  struct TableEntry *aToTable, int nToTable,
  int *pbStat
){
  struct TableEntry *pFrom = doltliteFindTableByName(aFromTable,nFromTable,zName);
  struct TableEntry *pTo = doltliteFindTableByName(aToTable,nToTable,zName);
  int bStat = sqlite3_strnicmp(zName,"sqlite_stat",11)==0;
  SchemaEntry entry;
  PatchTable table;
  PatchSchema to;
  char *zSql;
  int rc = SQLITE_OK;
  if( !pFrom && !pTo ) return SQLITE_OK;
  if( pFrom && pTo && prollyHashCompare(&pFrom->root,&pTo->root)==0
   && !patchDropsObject(pCur) ){
    return SQLITE_OK;
  }
  if( !pTo ){
    if( !bStat ) return SQLITE_OK;
    zSql = sqlite3_mprintf("DROP TABLE \"%w\"",zName);
    if( !zSql ) return SQLITE_NOMEM;
    rc = patchAppendRow(pCur,zName,"schema",zSql);
    sqlite3_free(zSql);
    return rc;
  }
  if( bStat ){
    if( !pFrom ) rc = patchAppendRow(pCur,zName,"schema","ANALYZE sqlite_schema");
    *pbStat = 1;
  }else if( !pFrom ){
    int bCreated = 0;
    rc = patchHasCreatedSequence(pCur, &bCreated);
    if( rc==SQLITE_OK && !bCreated ){
      char *zTmp = 0;
      char *zCreateTmp = 0;
      char *zDropTmp = 0;
      int suffix = 0;
      do{
        sqlite3_free(zTmp);
        zTmp = sqlite3_mprintf("doltlite_patch_sequence_%d", suffix++);
      }while( zTmp && (findSchemaEntry(aFromSchema, nFromSchema, zTmp)
                    || findSchemaEntry(aToSchema, nToSchema, zTmp)) );
      if( !zTmp ) return SQLITE_NOMEM;
      zCreateTmp = sqlite3_mprintf(
          "CREATE TABLE \"%w\"(id INTEGER PRIMARY KEY AUTOINCREMENT)", zTmp);
      zDropTmp = sqlite3_mprintf("DROP TABLE \"%w\"", zTmp);
      sqlite3_free(zTmp);
      if( !zCreateTmp || !zDropTmp ){
        sqlite3_free(zCreateTmp);
        sqlite3_free(zDropTmp);
        return SQLITE_NOMEM;
      }
      rc = patchAppendRow(pCur, zName, "schema", zCreateTmp);
      if( rc==SQLITE_OK ){
        rc = patchAppendRow(pCur, zName, "schema", zDropTmp);
      }
      sqlite3_free(zCreateTmp);
      sqlite3_free(zDropTmp);
    }
  }
  if( rc!=SQLITE_OK ) return rc;
  zSql = sqlite3_mprintf("DELETE FROM \"%w\"",zName);
  if( !zSql ) return SQLITE_NOMEM;
  rc = patchAppendRow(pCur,zName,"data",zSql);
  sqlite3_free(zSql);
  if( rc!=SQLITE_OK ) return rc;
  memset(&entry,0,sizeof(entry));
  entry.zName = (char*)"t";
  entry.zSql = (char*)zCreate;
  rc = patchSchemaLoad(&entry,&to);
  if( rc!=SQLITE_OK ) return rc;
  memset(&table,0,sizeof(table));
  table.pToTable = pTo;
  table.pToSchema = &entry;
  table.zToName = zName;
  rc = patchAppendAllData(pCur,db,&table,&to);
  patchSchemaClear(&to);
  return rc;
}

static int patchAppendSystem(
  PatchCursor *pCur,
  sqlite3 *db,
  const char *zFilter,
  const ProllyHash *pFromCat,
  const ProllyHash *pToCat,
  SchemaEntry *aFromSchema, int nFromSchema,
  SchemaEntry *aToSchema, int nToSchema,
  struct TableEntry *aFromTable, int nFromTable,
  struct TableEntry *aToTable, int nToTable,
  int *pFound
){
  static const struct { const char *zName; const char *zCreate; } aSys[] = {
    { "sqlite_sequence", "CREATE TABLE t(name,seq)" },
    { "sqlite_stat1", "CREATE TABLE t(tbl,idx,stat)" },
    { "sqlite_stat4", "CREATE TABLE t(tbl,idx,neq,nlt,ndlt,sample)" },
  };
  int bStat = 0;
  int rc = SQLITE_OK;
  int i;
  for(i=0; rc==SQLITE_OK && i<ArraySize(aSys); i++){
    if( zFilter && sqlite3_stricmp(zFilter,aSys[i].zName)!=0 ) continue;
    if( zFilter ) *pFound = 1;
    rc = patchAppendSystemTable(pCur,db,aSys[i].zName,aSys[i].zCreate,
            aFromSchema,nFromSchema,aToSchema,nToSchema,
            aFromTable,nFromTable,aToTable,nToTable,&bStat);
  }
  if( rc==SQLITE_OK && bStat ){
    rc = patchAppendRow(pCur,"sqlite_stat1","schema","ANALYZE sqlite_schema");
  }
  if( rc==SQLITE_OK && !zFilter ){
    u32 aFrom[2] = {0,0};
    u32 aTo[2] = {0,0};
    static const char *const azMeta[] = { "user_version", "application_id" };
    rc = doltliteCatalogReadMeta(db,pFromCat,&aFrom[0],&aFrom[1]);
    if( rc==SQLITE_OK ) rc = doltliteCatalogReadMeta(db,pToCat,&aTo[0],&aTo[1]);
    for(i=0; rc==SQLITE_OK && i<2; i++){
      char zSql[64];
      if( aFrom[i]==aTo[i] ) continue;
      sqlite3_snprintf(sizeof(zSql),zSql,"PRAGMA %s=%d",azMeta[i],(int)aTo[i]);
      rc = patchAppendRow(pCur,"","schema",zSql);
    }
  }
  return rc;
}

static const char *patchSchemaSql =
  "CREATE TABLE x("
  "statement_order INTEGER,"
  "from_commit_hash TEXT,"
  "to_commit_hash TEXT,"
  "table_name TEXT,"
  "diff_type TEXT,"
  "statement TEXT,"
  "arg1 TEXT HIDDEN,"
  "arg2 TEXT HIDDEN,"
  "arg3 TEXT HIDDEN)";

static int patchConnect(sqlite3 *db, void *pAux, int argc,
    const char *const*argv, sqlite3_vtab **ppVtab, char **pzErr){
  PatchVtab *p;
  int rc;
  (void)pAux; (void)argc; (void)argv;
  rc = doltliteDeclareVtab(db,patchSchemaSql);
  if( rc!=SQLITE_OK ){ *pzErr=sqlite3_mprintf("%s",sqlite3_errmsg(db)); return rc; }
  sqlite3_vtab_config(db, SQLITE_VTAB_INNOCUOUS);
  p = sqlite3_malloc(sizeof(*p));
  if( !p ) return SQLITE_NOMEM;
  memset(p,0,sizeof(*p));
  p->db=db;
  *ppVtab=&p->base;
  return SQLITE_OK;
}

static int patchBestIndex(sqlite3_vtab *pVtab, sqlite3_index_info *pInfo){
  int i, iFrom=-1, iTo=-1, iTable=-1, iType=-1, iArg=1;
  (void)pVtab;
  if( !doltliteVtabArgUsable(pInfo, 6)
   || !doltliteVtabArgUsable(pInfo, 7)
   || !doltliteVtabArgUsable(pInfo, 8) ) return SQLITE_CONSTRAINT;
  for(i=0; i<pInfo->nConstraint; i++){
    if( !pInfo->aConstraint[i].usable
     || pInfo->aConstraint[i].op!=SQLITE_INDEX_CONSTRAINT_EQ ) continue;
    switch( pInfo->aConstraint[i].iColumn ){
      case 4:
        if( doltliteVtabConstraintIsBinary(pInfo, i) ){
          iType=i;
        }
        break;
      case 6: iFrom=i; break;
      case 7: iTo=i; break;
      case 8: iTable=i; break;
    }
  }
  if( iFrom>=0 ){
    pInfo->aConstraintUsage[iFrom].argvIndex=iArg++;
    pInfo->aConstraintUsage[iFrom].omit=1;
  }
  if( iTo>=0 ){
    pInfo->aConstraintUsage[iTo].argvIndex=iArg++;
    pInfo->aConstraintUsage[iTo].omit=1;
  }
  if( iTable>=0 ){
    pInfo->aConstraintUsage[iTable].argvIndex=iArg++;
    pInfo->aConstraintUsage[iTable].omit=1;
  }
  if( iType>=0 ){
    pInfo->aConstraintUsage[iType].argvIndex=iArg++;
    pInfo->aConstraintUsage[iType].omit=0;
  }
  pInfo->idxNum=(iFrom>=0?1:0)|(iTo>=0?2:0)|(iTable>=0?4:0)|(iType>=0?8:0);
  pInfo->estimatedCost=1000.0;
  return SQLITE_OK;
}

static int patchOpen(sqlite3_vtab *pVtab, sqlite3_vtab_cursor **ppCur){
  (void)pVtab;
  return doltliteVtabOpenCursor(ppCur,sizeof(PatchCursor));
}

static int patchClose(sqlite3_vtab_cursor *pCursor){
  PatchCursor *pCur=(PatchCursor*)pCursor;
  patchRowsClear(pCur);
  sqlite3_free(pCur);
  return SQLITE_OK;
}

static int patchFilter(sqlite3_vtab_cursor *pCursor, int idxNum,
    const char *idxStr, int argc, sqlite3_value **argv){
  PatchCursor *pCur=(PatchCursor*)pCursor;
  PatchVtab *pVtab=(PatchVtab*)pCursor->pVtab;
  const char *zArg1=0,*zArg2=0,*zArg3=0,*zFrom=0,*zTo=0,*zFilter=0;
  const char *zTypeFilter=0;
  char *zLeft=0,*zRight=0;
  int rangeType=DOLTLITE_RANGE_NONE;
  ProllyHash fromCat,toCat;
  SchemaEntry *aFromSchema=0,*aToSchema=0;
  struct TableEntry *aFromTable=0,*aToTable=0;
  PatchTable *aTable=0;
  int nFromSchema=0,nToSchema=0,nFromTable=0,nToTable=0,nTable=0;
  int nFkEdge=0,bAnyFkUnique=0;
  int iArg=0,nTvArgs=0,i,ePhase,found=0,rc=SQLITE_OK;
  int bTypeFilter=(idxNum&8)!=0;
  ChunkStore *cs=doltliteGetChunkStore(pVtab->db);
  ProllyCache *pCache=doltliteGetCache(pVtab->db);
  (void)idxStr;
  patchRowsClear(pCur);
  if( !cs ) return SQLITE_OK;
  if( (idxNum&1) && iArg<argc ){
    rc = doltliteValueText(argv[iArg++], &zArg1);
    if( rc!=SQLITE_OK ) return rc;
  }
  if( (idxNum&2) && iArg<argc ){
    rc = doltliteValueText(argv[iArg++], &zArg2);
    if( rc!=SQLITE_OK ) return rc;
  }
  if( (idxNum&4) && iArg<argc ){
    rc = doltliteValueText(argv[iArg++], &zArg3);
    if( rc!=SQLITE_OK ) return rc;
  }
  nTvArgs=iArg;
  if( (idxNum&8) && iArg<argc ){
    sqlite3_value *pTypeVal=argv[iArg++];
    const char *zType = 0;
    rc = doltliteValueText(pTypeVal, &zType);
    if( rc!=SQLITE_OK ) return rc;
    if( zType && !doltliteValueHasNul(pTypeVal) ){
      zTypeFilter = zType;
    }
  }
  if( !zArg1 || ((idxNum&2) && !zArg2) || ((idxNum&4) && !zArg3) ){
    patchSetError(&pVtab->base,"dolt_patch: invalid arguments%s","");
    return SQLITE_ERROR;
  }
  for(i=0; i<nTvArgs; i++){
    if( doltliteValueHasNul(argv[i]) ){
      patchSetError(&pVtab->base,
          "dolt_patch: invalid argument: contains a NUL byte%s", "");
      return SQLITE_ERROR;
    }
  }
  rc=doltliteSplitRevisionRange(zArg1,&zLeft,&zRight,&rangeType);
  if( rc==SQLITE_OK ){
    zFrom=zLeft; zTo=zRight; zFilter=zArg2;
    if( zArg3 ) rc=SQLITE_MISMATCH;
  }else if( rc==SQLITE_NOTFOUND ){
    rangeType=DOLTLITE_RANGE_NONE;
    zFrom=zArg1; zTo=zArg2; zFilter=zArg3;
    rc=zTo ? SQLITE_OK : SQLITE_MISMATCH;
  }
  if( rc!=SQLITE_OK ){
    patchSetError(&pVtab->base,"dolt_patch: invalid arguments near '%s'",zArg1);
    rc=SQLITE_ERROR; goto done;
  }
  rc=patchResolveArgs(pVtab,zFrom,zTo,rangeType,&fromCat,&toCat,
                      &pCur->zFrom,&pCur->zTo);
  if( rc!=SQLITE_OK ) goto done;
  rc=doltliteLoadCatalog(pVtab->db,&fromCat,&aFromTable,&nFromTable,0);
  if( rc==SQLITE_OK ) rc=doltliteLoadCatalog(pVtab->db,&toCat,&aToTable,&nToTable,0);
  if( rc==SQLITE_OK ) rc=loadSchemaFromCatalog(pVtab->db,cs,pCache,&fromCat,
                                               &aFromSchema,&nFromSchema);
  if( rc==SQLITE_OK ) rc=loadSchemaFromCatalog(pVtab->db,cs,pCache,&toCat,
                                               &aToSchema,&nToSchema);
  if( rc==SQLITE_OK ) rc=patchBuildTables(pVtab->db,aFromSchema,nFromSchema,
      aToSchema,nToSchema,aFromTable,nFromTable,aToTable,nToTable,&aTable,&nTable);
  if( rc==SQLITE_OK ) rc=patchOrderTables(aTable,nTable,
      aFromSchema,nFromSchema,aToSchema,nToSchema,&nFkEdge,&bAnyFkUnique);
  if( rc==SQLITE_OK ){
    rc=patchAppendViewTriggerDrops(pCur,zFilter,aFromSchema,nFromSchema,
                                   aToSchema,nToSchema,&found);
  }
  if( rc==SQLITE_OK ){
    rc=patchAppendViewDrops(pCur,zFilter,aFromSchema,nFromSchema,
                            aToSchema,nToSchema,&found);
  }
  for(ePhase=0; ePhase<PATCH_NPHASE; ePhase++){
    int bReverse;
    if( nFkEdge==0
     && (ePhase==PATCH_PHASE_DATA_DEL_PRE || ePhase==PATCH_PHASE_DATA_DEL_POST) ){
      continue;
    }
    if( bAnyFkUnique && ePhase==PATCH_PHASE_DATA_DEL_POST ){
      continue;
    }
    bReverse = nFkEdge>0
        && (ePhase==PATCH_PHASE_DROP_TABLE
         || ePhase==PATCH_PHASE_DATA_DEL_PRE
         || ePhase==PATCH_PHASE_DATA_DEL_POST);
    for(i = bReverse ? nTable-1 : 0;
        rc==SQLITE_OK && (bReverse ? i>=0 : i<nTable);
        i += bReverse ? -1 : 1){
      if( zFilter && (!aTable[i].zFromName
                   || sqlite3_stricmp(zFilter,aTable[i].zFromName)!=0)
                  && (!aTable[i].zToName
                   || sqlite3_stricmp(zFilter,aTable[i].zToName)!=0) ){
        continue;
      }
      found=1;
      rc=patchGenerateTable(pCur,pVtab->db,&aTable[i],aToTable,nToTable,
                            aFromSchema,nFromSchema,
                            aToSchema,nToSchema,ePhase,nFkEdge,bAnyFkUnique);
    }
  }
  /* Recreate triggers after all table data, or replayed DML would fire them. */
  for(i=0; rc==SQLITE_OK && i<nTable; i++){
    if( zFilter && (!aTable[i].zFromName
                 || sqlite3_stricmp(zFilter,aTable[i].zFromName)!=0)
                && (!aTable[i].zToName
                 || sqlite3_stricmp(zFilter,aTable[i].zToName)!=0) ){
      continue;
    }
    if( patchTableUnchanged(&aTable[i],aFromSchema,nFromSchema,
                            aToSchema,nToSchema) ) continue;
    rc=patchAppendTargetTriggers(pCur,&aTable[i],aToSchema,nToSchema);
  }
  if( rc==SQLITE_OK ){
    rc=patchAppendViewCreates(pCur,zFilter,aFromSchema,nFromSchema,
                              aToSchema,nToSchema,&found);
  }
  if( rc==SQLITE_OK ){
    rc=patchAppendViewTriggerCreates(pCur,zFilter,aFromSchema,nFromSchema,
                                     aToSchema,nToSchema,&found);
  }
  /* Emit deferred external-content FTS rebuilds after views are created. */
  for(i=0; rc==SQLITE_OK && i<nTable; i++){
    if( aTable[i].vtabNeedsRebuild ){
      char *zReb = sqlite3_mprintf("INSERT INTO \"%w\"(\"%w\") VALUES('rebuild')",
                                   aTable[i].zToName, aTable[i].zToName);
      if( !zReb ){ rc = SQLITE_NOMEM; break; }
      rc = patchAppendRow(pCur, aTable[i].zToName, "data", zReb);
      sqlite3_free(zReb);
    }
  }
  if( rc==SQLITE_OK ){
    rc=patchAppendSystem(pCur,pVtab->db,zFilter,&fromCat,&toCat,
                         aFromSchema,nFromSchema,aToSchema,nToSchema,
                         aFromTable,nFromTable,aToTable,nToTable,&found);
  }
  if( rc==SQLITE_OK && zFilter && !found ){
    patchSetError(&pVtab->base,"dolt_patch: table '%s' does not exist",zFilter);
    rc=SQLITE_ERROR;
  }
  if( rc==SQLITE_OK && bTypeFilter ){
    int iRead, iWrite=0;
    for(iRead=0; iRead<pCur->nRow; iRead++){
      PatchRow *pRow=&pCur->aRow[iRead];
      if( zTypeFilter && strcmp(pRow->zType,zTypeFilter)==0 ){
        if( iWrite!=iRead ){
          pCur->aRow[iWrite]=*pRow;
          memset(pRow,0,sizeof(*pRow));
        }
        iWrite++;
      }else{
        sqlite3_free(pRow->zTable);
        sqlite3_free(pRow->zType);
        sqlite3_free(pRow->zSql);
        memset(pRow,0,sizeof(*pRow));
      }
    }
    pCur->nRow=iWrite;
  }
done:
  sqlite3_free(zLeft); sqlite3_free(zRight); sqlite3_free(aTable);
  freeSchemaEntries(aFromSchema,nFromSchema);
  freeSchemaEntries(aToSchema,nToSchema);
  doltliteFreeCatalog(aFromTable,nFromTable);
  doltliteFreeCatalog(aToTable,nToTable);
  return rc;
}

static int patchNext(sqlite3_vtab_cursor *p){ ((PatchCursor*)p)->iRow++; return SQLITE_OK; }
static int patchEof(sqlite3_vtab_cursor *p){ PatchCursor *c=(PatchCursor*)p; return c->iRow>=c->nRow; }
static int patchColumn(sqlite3_vtab_cursor *p, sqlite3_context *ctx, int iCol){
  PatchCursor *c=(PatchCursor*)p;
  PatchRow *r=&c->aRow[c->iRow];
  switch(iCol){
    case 0: sqlite3_result_int64(ctx,c->iRow+1); break;
    case 1: sqlite3_result_text(ctx,c->zFrom,-1,SQLITE_TRANSIENT); break;
    case 2: sqlite3_result_text(ctx,c->zTo,-1,SQLITE_TRANSIENT); break;
    case 3: sqlite3_result_text(ctx,r->zTable,-1,SQLITE_TRANSIENT); break;
    case 4: sqlite3_result_text(ctx,r->zType,-1,SQLITE_TRANSIENT); break;
    case 5: sqlite3_result_text(ctx,r->zSql,-1,SQLITE_TRANSIENT); break;
  }
  return SQLITE_OK;
}
static int patchRowid(sqlite3_vtab_cursor *p, sqlite3_int64 *pRowid){
  PatchCursor *c=(PatchCursor*)p;
  PatchRow *r=&c->aRow[c->iRow];
  u64 h=DOLTLITE_FNV1A_OFFSET;
  h=doltliteFnv1aStr(h, c->zFrom);
  h=doltliteFnv1aSep(h);
  h=doltliteFnv1aStr(h, c->zTo);
  h=doltliteFnv1aSep(h);
  h=doltliteFnv1aStr(h, r->zTable);
  h=doltliteFnv1aSep(h);
  h=doltliteFnv1aStr(h, r->zType);
  h=doltliteFnv1aSep(h);
  h=doltliteFnv1aStr(h, r->zSql);
  *pRowid=doltliteFnv1aRowid(h);
  return SQLITE_OK;
}

static sqlite3_module patchModule = {
  0,0,patchConnect,patchBestIndex,doltliteVtabDisconnect,0,
  patchOpen,patchClose,patchFilter,patchNext,patchEof,patchColumn,patchRowid,
  0,0,0,0,0,0,0,0,0,0,0,0
};

int doltlitePatchRegister(sqlite3 *db){
  return doltliteCreateShieldedModule(db,"dolt_patch",&patchModule,0);
}

#endif
