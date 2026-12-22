#ifdef DOLTLITE_PROLLY

#include "prolly_btree_int.h"
static int btreeSchemaIndex(Btree *pBtree){
  sqlite3 *db;
  int i;
  if( !pBtree || !(db = pBtree->db) ) return -1;
  for(i=0; i<db->nDb; i++){
    if( db->aDb[i].pBt==pBtree ) return i;
  }
  return -1;
}
static const char *btreeSchemaName(Btree *pBtree){
  sqlite3 *db = pBtree ? pBtree->db : 0;
  int iDb = btreeSchemaIndex(pBtree);
  if( !db || iDb<0 || iDb>=db->nDb ) return "main";
  return db->aDb[iDb].zDbSName ? db->aDb[iDb].zDbSName : "main";
}
typedef struct CatalogEntryMeta CatalogEntryMeta;
struct CatalogEntryMeta {
  Pgno iTable;
  Pgno iPersistTable;
  char *zType;
  char *zName;
  char *zTblName;
  ProllyHash schemaHash;
};
typedef struct CatalogSerializeEntry CatalogSerializeEntry;
struct CatalogSerializeEntry {
  Pgno iTable;
  u64 iIdent;
  ProllyHash root;
  ProllyHash schemaHash;
  u8 flags;
  const char *zType;
  const char *zName;
  const char *zTblName;
};
typedef struct CatalogPgnoRef CatalogPgnoRef;
struct CatalogPgnoRef {
  Pgno iTable;
  int iEntry;
};
typedef struct CatalogNameRef CatalogNameRef;
struct CatalogNameRef {
  const char *zName;
  int iEntry;
};
#define CATALOG_INDEX_MIN_ENTRIES 32
static int catalogNameRefCmp(const void *a, const void *b){
  const CatalogNameRef *ea = (const CatalogNameRef*)a;
  const CatalogNameRef *eb = (const CatalogNameRef*)b;
  int c = strcmp(ea->zName, eb->zName);
  return c ? c : ea->iEntry - eb->iEntry;
}
static int catalogNameRefFind(
  CatalogNameRef *aRef,
  int nRef,
  struct TableEntry *aEntry,
  int nEntry,
  const char *zName
){
  int lo = 0;
  int hi = nRef;
  int i;
  if( !zName ) return -1;
  if( !aRef ){
    for(i=0; i<nEntry; i++){
      if( aEntry[i].zName && strcmp(aEntry[i].zName, zName)==0 ) return i;
    }
    return -1;
  }
  while( lo<hi ){
    int mid = lo + (hi - lo) / 2;
    if( strcmp(aRef[mid].zName, zName)<0 ){
      lo = mid + 1;
    }else{
      hi = mid;
    }
  }
  return lo<nRef && strcmp(aRef[lo].zName, zName)==0 ? aRef[lo].iEntry : -1;
}
static int catalogPgnoRefCmp(const void *a, const void *b){
  const CatalogPgnoRef *ea = (const CatalogPgnoRef*)a;
  const CatalogPgnoRef *eb = (const CatalogPgnoRef*)b;
  if( ea->iTable < eb->iTable ) return -1;
  if( ea->iTable > eb->iTable ) return 1;
  return ea->iEntry - eb->iEntry;
}
static int catalogPgnoRefFind(CatalogPgnoRef *aRef, int nRef, Pgno iTable){
  int lo = 0;
  int hi = nRef;
  while( lo<hi ){
    int mid = lo + (hi - lo) / 2;
    if( aRef[mid].iTable < iTable ){
      lo = mid + 1;
    }else{
      hi = mid;
    }
  }
  return lo<nRef && aRef[lo].iTable==iTable ? lo : -1;
}
/* A set of table numbers. Allocation failure leaves it null, and every
** user then falls back to scanning. */
static void catalogPgnoSetAdd(Bitvec **pp, Pgno iTable){
  if( *pp && iTable && sqlite3BitvecSet(*pp, iTable)!=SQLITE_OK ){
    sqlite3BitvecDestroy(*pp);
    *pp = 0;
  }
}
static void freeCatalogEntryMeta(CatalogEntryMeta *aMeta, int nMeta){
  int i;
  for(i=0; i<nMeta; i++){
    sqlite3_free(aMeta[i].zType);
    sqlite3_free(aMeta[i].zName);
    sqlite3_free(aMeta[i].zTblName);
  }
  sqlite3_free(aMeta);
}
static int catalogEntryMetaCmp(const void *a, const void *b){
  const CatalogEntryMeta *ea = (const CatalogEntryMeta*)a;
  const CatalogEntryMeta *eb = (const CatalogEntryMeta*)b;
  int c = strcmp(ea->zType ? ea->zType : "", eb->zType ? eb->zType : "");
  if( c ) return c;
  c = strcmp(ea->zTblName ? ea->zTblName : "", eb->zTblName ? eb->zTblName : "");
  if( c ) return c;
  c = strcmp(ea->zName ? ea->zName : "", eb->zName ? eb->zName : "");
  if( c ) return c;
  if( ea->iTable < eb->iTable ) return -1;
  if( ea->iTable > eb->iTable ) return 1;
  return 0;
}
static const CatalogEntryMeta *findCatalogEntryMetaByPgno(
  CatalogEntryMeta *aMeta,
  int nMeta,
  Pgno iTable
){
  int i;
  for(i=0; i<nMeta; i++){
    if( aMeta[i].iTable==iTable ) return &aMeta[i];
  }
  return 0;
}
static int addCatalogEntryMeta(
  CatalogEntryMeta **paMeta,
  int *pnMeta,
  int *pnAlloc,
  Bitvec **ppSeen,
  Pgno iTable,
  const char *zType,
  const char *zName,
  const char *zTblName
){
  CatalogEntryMeta *aMeta = *paMeta;
  CatalogEntryMeta *pNew;
  if( *ppSeen ){
    if( sqlite3BitvecTest(*ppSeen, iTable) ) return SQLITE_OK;
  }else if( findCatalogEntryMetaByPgno(aMeta, *pnMeta, iTable) ){
    return SQLITE_OK;
  }
  if( *pnMeta>=*pnAlloc ){
    i64 nNew = *pnAlloc ? (i64)*pnAlloc * 2 : (i64)16;
    if( nNew > (i64)0x7fffffff/(i64)sizeof(CatalogEntryMeta) ){
      return SQLITE_NOMEM;
    }
    pNew = sqlite3_realloc(aMeta, (int)(nNew * (i64)sizeof(CatalogEntryMeta)));
    if( !pNew ) return SQLITE_NOMEM;
    aMeta = pNew;
    *paMeta = aMeta;
    *pnAlloc = (int)nNew;
  }
  memset(&aMeta[*pnMeta], 0, sizeof(CatalogEntryMeta));
  aMeta[*pnMeta].iTable = iTable;
  aMeta[*pnMeta].iPersistTable = iTable;
  aMeta[*pnMeta].zType = sqlite3_mprintf("%s", zType ? zType : "");
  aMeta[*pnMeta].zName = sqlite3_mprintf("%s", zName ? zName : "");
  aMeta[*pnMeta].zTblName = sqlite3_mprintf("%s", zTblName ? zTblName : "");
  if( !aMeta[*pnMeta].zType || !aMeta[*pnMeta].zName || !aMeta[*pnMeta].zTblName ){
    sqlite3_free(aMeta[*pnMeta].zType);
    sqlite3_free(aMeta[*pnMeta].zName);
    sqlite3_free(aMeta[*pnMeta].zTblName);
    memset(&aMeta[*pnMeta], 0, sizeof(CatalogEntryMeta));
    return SQLITE_NOMEM;
  }
  (*pnMeta)++;
  catalogPgnoSetAdd(ppSeen, iTable);
  return SQLITE_OK;
}

static int buildLiveCatalogEntryMeta(Btree *pBtree, CatalogEntryMeta **ppMeta, int *pnMeta){
  sqlite3 *db;
  Schema *pSchema;
  HashElem *k;
  CatalogNameRef *aNameRef = 0;
  CatalogEntryMeta *aMeta = 0;
  Bitvec *pSeen = 0;
  int nNameRef = 0, nMeta = 0, nAlloc = 0, rc = SQLITE_OK, i;
  if( !pBtree || !(db = pBtree->db) || db->nDb<=0 ){
    *ppMeta = 0;
    *pnMeta = 0;
    return SQLITE_OK;
  }
  i = btreeSchemaIndex(pBtree);
  if( i<0 || i>=db->nDb || !(pSchema = db->aDb[i].pSchema) ){
    *ppMeta = 0;
    *pnMeta = 0;
    return SQLITE_OK;
  }
  if( pBtree->cat.n>=CATALOG_INDEX_MIN_ENTRIES ){
    aNameRef = sqlite3_malloc(pBtree->cat.n * (int)sizeof(CatalogNameRef));
    if( !aNameRef ) return SQLITE_NOMEM;
    for(i=0; i<pBtree->cat.n; i++){
      if( !pBtree->cat.a[i].zName ) continue;
      aNameRef[nNameRef].zName = pBtree->cat.a[i].zName;
      aNameRef[nNameRef].iEntry = i;
      nNameRef++;
    }
    qsort(aNameRef, nNameRef, sizeof(CatalogNameRef), catalogNameRefCmp);
    pSeen = sqlite3BitvecCreate(0xffffffff);
  }
  for(k=sqliteHashFirst(&pSchema->tblHash); k; k=sqliteHashNext(k)){
    Table *pTab = (Table*)sqliteHashData(k);
    Index *pIdx;
    Pgno iTable = 0;
    int iEntry;
    if( !pTab || IsView(pTab) || IsVirtual(pTab) ) continue;
    iTable = pTab->tnum;
    if( iTable==0 ){
      iEntry = catalogNameRefFind(aNameRef, nNameRef, pBtree->cat.a,
                                  pBtree->cat.n, pTab->zName);
      if( iEntry>=0 ) iTable = pBtree->cat.a[iEntry].iTable;
    }
    if( iTable>1 ){
      rc = addCatalogEntryMeta(&aMeta, &nMeta, &nAlloc, &pSeen, iTable,
                               "table", pTab->zName, "");
      if( rc!=SQLITE_OK ) goto done;
    }
    for(pIdx=pTab->pIndex; pIdx; pIdx=pIdx->pNext){
      Pgno iIndexTable = pIdx->tnum;
      if( iIndexTable==0 ){
        iEntry = catalogNameRefFind(aNameRef, nNameRef, pBtree->cat.a,
                                    pBtree->cat.n, pIdx->zName);
        if( iEntry>=0 ) iIndexTable = pBtree->cat.a[iEntry].iTable;
      }
      if( iIndexTable<=1 ) continue;
      if( iIndexTable==iTable ) continue;
      rc = addCatalogEntryMeta(&aMeta, &nMeta, &nAlloc, &pSeen, iIndexTable,
                               "index",
                               pIdx->zName, pTab->zName);
      if( rc!=SQLITE_OK ) goto done;
    }
  }
  if( nMeta>1 ){
    qsort(aMeta, nMeta, sizeof(CatalogEntryMeta), catalogEntryMetaCmp);
  }
  for(i=0; i<nMeta; i++){
    aMeta[i].iPersistTable = 0;
  }
done:
  sqlite3_free(aNameRef);
  sqlite3BitvecDestroy(pSeen);
  if( rc!=SQLITE_OK ){
    freeCatalogEntryMeta(aMeta, nMeta);
    return rc;
  }
  *ppMeta = aMeta;
  *pnMeta = nMeta;
  return SQLITE_OK;
}

/* A table's identity is a hash of the name it was created with, so the same
** CREATE TABLE gives the same catalog on every branch and clone, as it did
** before tables had identities. A second table created under a name another
** table still carries the identity of takes the next value in the sequence. */
u64 catalogMintIdent(
  const struct TableEntry *aTables, int nTables, const char *zName
){
  u32 salt;
  for(salt=0; ; salt++){
    u64 h = 0xcbf29ce484222325ULL ^ salt;
    const unsigned char *z;
    int i;
    for(z=(const unsigned char*)zName; *z; z++){
      h = (h ^ sqlite3UpperToLower[*z]) * 0x100000001b3ULL;
    }
    if( h==0 ) continue;
    for(i=0; i<nTables && aTables[i].iIdent!=h; i++){}
    if( i==nTables ) return h;
  }
}

static int catalogSerializeEntryCmp(const void *a, const void *b){
  const CatalogSerializeEntry *ea = (const CatalogSerializeEntry*)a;
  const CatalogSerializeEntry *eb = (const CatalogSerializeEntry*)b;
  int c = strcmp(ea->zType ? ea->zType : "", eb->zType ? eb->zType : "");
  if( c ) return c;
  c = strcmp(ea->zTblName ? ea->zTblName : "", eb->zTblName ? eb->zTblName : "");
  if( c ) return c;
  c = strcmp(ea->zName ? ea->zName : "", eb->zName ? eb->zName : "");
  if( c ) return c;
  if( ea->iTable < eb->iTable ) return -1;
  if( ea->iTable > eb->iTable ) return 1;
  return 0;
}

static void clearSchemaCatalogRow(SchemaCatalogRow *r){
  sqlite3_free(r->zType);
  sqlite3_free(r->zName);
  sqlite3_free(r->zTblName);
  sqlite3_free(r->zSql);
  memset(r, 0, sizeof(*r));
}

static int schemaCatalogRowsAppend(
  SchemaCatalogRow **paRows,
  int *pnRows,
  int *pnAlloc,
  i64 iRowid,
  Pgno oldPg,
  const char *zType,
  const char *zName,
  const char *zTblName,
  const char *zSql,
  int bDupStrings
){
  SchemaCatalogRow *aRows = *paRows;
  SchemaCatalogRow *pRow;
  if( *pnRows >= *pnAlloc ){
    i64 nNew = *pnAlloc ? (i64)*pnAlloc * 2 : (i64)16;
    SchemaCatalogRow *aNew;
    if( nNew > (i64)0x7fffffff/(i64)sizeof(SchemaCatalogRow) ){
      return SQLITE_NOMEM;
    }
    aNew = sqlite3_realloc(aRows, (int)(nNew * (i64)sizeof(SchemaCatalogRow)));
    if( !aNew ) return SQLITE_NOMEM;
    aRows = aNew;
    *paRows = aRows;
    *pnAlloc = (int)nNew;
  }
  pRow = &aRows[*pnRows];
  memset(pRow, 0, sizeof(*pRow));
  pRow->iRowid = iRowid;
  pRow->oldPg = oldPg;
  if( bDupStrings ){
    pRow->zType = sqlite3_mprintf("%s", zType ? zType : "");
    pRow->zName = sqlite3_mprintf("%s", zName ? zName : "");
    pRow->zTblName = sqlite3_mprintf("%s", zTblName ? zTblName : "");
    pRow->zSql = zSql ? sqlite3_mprintf("%s", zSql) : 0;
    if( !pRow->zType || !pRow->zName || !pRow->zTblName
     || (zSql && !pRow->zSql) ){
      clearSchemaCatalogRow(pRow);
      return SQLITE_NOMEM;
    }
  }else{
    pRow->zType = (char*)zType;
    pRow->zName = (char*)zName;
    pRow->zTblName = (char*)zTblName;
    pRow->zSql = (char*)zSql;
  }
  (*pnRows)++;
  return SQLITE_OK;
}

static CatalogPgnoRef *buildCatalogPgnoRefIndex(
  const SchemaCatalogRow *aRows,
  const struct TableEntry *aTables,
  int n
){
  CatalogPgnoRef *aRef;
  int i;
  if( n<CATALOG_INDEX_MIN_ENTRIES ) return 0;
  aRef = sqlite3_malloc64((sqlite3_uint64)n * sizeof(CatalogPgnoRef));
  if( !aRef ) return 0;
  for(i=0; i<n; i++){
    aRef[i].iTable = aRows ? aRows[i].oldPg : aTables[i].iTable;
    aRef[i].iEntry = i;
  }
  qsort(aRef, n, sizeof(CatalogPgnoRef), catalogPgnoRefCmp);
  return aRef;
}

static int schemaCatalogHasPgno(
  SchemaCatalogRow *aRows,
  int nRows,
  Bitvec *pSet,
  Pgno iTable
){
  int i;
  if( pSet && iTable ) return sqlite3BitvecTest(pSet, iTable);
  for(i=0; i<nRows; i++){
    if( aRows[i].oldPg==iTable ) return 1;
  }
  return 0;
}

static Bitvec *schemaCatalogPgnoSet(SchemaCatalogRow *aRows, int nRows){
  Bitvec *pSet = 0;
  int i;
  if( nRows<CATALOG_INDEX_MIN_ENTRIES ) return 0;
  pSet = sqlite3BitvecCreate(0xffffffff);
  for(i=0; i<nRows; i++) catalogPgnoSetAdd(&pSet, aRows[i].oldPg);
  return pSet;
}

static Pgno schemaCatalogTableOldPg(
  SchemaCatalogRow *aRows,
  int nRows,
  const char *zTblName
){
  int i;
  if( !zTblName ) return 0;
  for(i=0; i<nRows; i++){
    if( aRows[i].zType && strcmp(aRows[i].zType, "table")==0
     && aRows[i].zName && sqlite3_stricmp(aRows[i].zName, zTblName)==0 ){
      return aRows[i].oldPg;
    }
  }
  return 0;
}

static int schemaCatalogTypeNameCmp(const void *a, const void *b){
  const SchemaCatalogRow *ra = *(SchemaCatalogRow *const*)a;
  const SchemaCatalogRow *rb = *(SchemaCatalogRow *const*)b;
  int c;
  if( !ra->zType || !rb->zType ) return (ra->zType!=0) - (rb->zType!=0);
  c = strcmp(ra->zType, rb->zType);
  if( c ) return c;
  if( !ra->zName || !rb->zName ) return (ra->zName!=0) - (rb->zName!=0);
  return sqlite3_stricmp(ra->zName, rb->zName);
}

static int schemaCatalogHasDuplicateTypeName(SchemaCatalogRow *aRows, int nRows){
  SchemaCatalogRow **ap;
  int i, bDup = 0;
  if( nRows<CATALOG_INDEX_MIN_ENTRIES ) return 1;
  ap = sqlite3_malloc64((sqlite3_uint64)nRows * sizeof(*ap));
  if( !ap ) return 1;
  for(i=0; i<nRows; i++) ap[i] = &aRows[i];
  qsort(ap, nRows, sizeof(*ap), schemaCatalogTypeNameCmp);
  for(i=1; i<nRows && !bDup; i++){
    bDup = ap[i]->zType && ap[i]->zName
        && schemaCatalogTypeNameCmp(&ap[i-1], &ap[i])==0;
  }
  sqlite3_free(ap);
  return bDup;
}

static void schemaCatalogDedupeTypeName(SchemaCatalogRow *aRows, int *pnRows){
  int i, nOut = 0;
  int nRows = *pnRows;
  if( !schemaCatalogHasDuplicateTypeName(aRows, nRows) ) return;
  for(i=0; i<nRows; i++){
    int j, dup = -1;
    Pgno iTblPg;
    for(j=0; j<nOut; j++){
      if( aRows[j].zType && aRows[i].zType
       && strcmp(aRows[j].zType, aRows[i].zType)==0
       && aRows[j].zName && aRows[i].zName
       && sqlite3_stricmp(aRows[j].zName, aRows[i].zName)==0 ){
        dup = j;
        break;
      }
    }
    if( dup<0 ){
      if( nOut!=i ) aRows[nOut] = aRows[i];
      nOut++;
      continue;
    }
    iTblPg = 0;
    if( aRows[i].zType && strcmp(aRows[i].zType, "index")==0 ){
      iTblPg = schemaCatalogTableOldPg(aRows, nRows, aRows[i].zTblName);
    }
    if( iTblPg && aRows[i].oldPg==iTblPg && aRows[dup].oldPg!=iTblPg ){
      clearSchemaCatalogRow(&aRows[dup]);
      aRows[dup] = aRows[i];
      memset(&aRows[i], 0, sizeof(aRows[i]));
    }else{
      clearSchemaCatalogRow(&aRows[i]);
    }
  }
  *pnRows = nOut;
}

static int schemaCatalogHasTypeName(
  SchemaCatalogRow *aRows,
  int nRows,
  const char *zType,
  const char *zName
){
  int i;
  if( !zType || !zName ) return 0;
  for(i=0; i<nRows; i++){
    if( aRows[i].zType && aRows[i].zName
     && strcmp(aRows[i].zType, zType)==0
     && sqlite3_stricmp(aRows[i].zName, zName)==0 ){
      return 1;
    }
  }
  return 0;
}

void freeSchemaCatalogRows(SchemaCatalogRow *aRows, int nRows){
  int i;
  for(i=0; i<nRows; i++) clearSchemaCatalogRow(&aRows[i]);
  sqlite3_free(aRows);
}

static int schemaCatalogRowCmp(const void *a, const void *b){
  const SchemaCatalogRow *ra = (const SchemaCatalogRow*)a;
  const SchemaCatalogRow *rb = (const SchemaCatalogRow*)b;
  const char *za = ra->zType ? ra->zType : "";
  const char *zb = rb->zType ? rb->zType : "";
  int c = schemaTypeRank(za) - schemaTypeRank(zb);
  if( c ) return c;
  c = strcmp(ra->zTblName ? ra->zTblName : "", rb->zTblName ? rb->zTblName : "");
  if( c ) return c;
  c = strcmp(ra->zName ? ra->zName : "", rb->zName ? rb->zName : "");
  if( c ) return c;
  if( ra->iRowid < rb->iRowid ) return -1;
  if( ra->iRowid > rb->iRowid ) return 1;
  return 0;
}

static int schemaCatalogRowIsVirtualTable(const SchemaCatalogRow *pRow){
  const char *zSql;
  if( !pRow || !pRow->zType || !pRow->zSql ) return 0;
  if( strcmp(pRow->zType, "table")!=0 ) return 0;
  zSql = pRow->zSql;
  while( zSql[0]==' ' || zSql[0]=='\t' || zSql[0]=='\n' || zSql[0]=='\r' ){
    zSql++;
  }
  return sqlite3_strnicmp(zSql, "CREATE VIRTUAL TABLE ", 21)==0;
}

static int schemaCatalogRowIsClusteredPrimaryKey(
  SchemaCatalogRow *aRows,
  int nRows,
  int iRow
){
  SchemaCatalogRow *pRow = &aRows[iRow];
  int i;
  if( !pRow->zType || strcmp(pRow->zType, "index")!=0 ) return 0;
  if( !schemaNameIsInternalAutoindex(pRow->zName) || !pRow->zTblName ) return 0;
  for(i=0; i<nRows; i++){
    if( aRows[i].zType && strcmp(aRows[i].zType, "table")==0
     && aRows[i].zName && sqlite3_stricmp(aRows[i].zName, pRow->zTblName)==0
     && aRows[i].oldPg==pRow->oldPg ){
      return 1;
    }
  }
  return 0;
}

int loadSchemaCatalogRows(
  Btree *pBtree,
  struct TableEntry *aTables,
  int nTables,
  SchemaCatalogRow **ppRows,
  int *pnRows,
  ProllyHash *pMasterRoot,
  u8 *pMasterFlags
){
  ChunkStore *cs = pBtree->pBt->pStore;
  ProllyCache *pCache = &pBtree->pBt->cache;
  ProllyCursor cur;
  SchemaCatalogRow *aRows = 0;
  int nRows = 0, nAlloc = 0, i, rc, res;

  *ppRows = 0;
  *pnRows = 0;
  memset(pMasterRoot, 0, sizeof(*pMasterRoot));
  *pMasterFlags = 0;
  for(i=0; i<nTables; i++){
    if( aTables[i].iTable==1 ){
      *pMasterRoot = aTables[i].root;
      *pMasterFlags = aTables[i].flags;
      break;
    }
  }
  if( prollyHashIsEmpty(pMasterRoot) ) return SQLITE_OK;

  prollyCursorInit(&cur, cs, pCache, pMasterRoot, *pMasterFlags);
  rc = prollyCursorFirst(&cur, &res);
  if( rc!=SQLITE_OK || res ){
    prollyCursorClose(&cur);
    return rc;
  }
  while( prollyCursorIsValid(&cur) ){
    const u8 *pVal;
    int nVal;
    DoltliteRecordInfo ri = {0};
    rc = prollyCursorValueFull(&cur, &pVal, &nVal);
    if( rc!=SQLITE_OK ) break;
    if( pVal && nVal>0 ){
      char *zType = 0, *zName = 0, *zTblName = 0, *zSql = 0;
      i64 iRootpage = 0;
      doltliteParseRecord(pVal, nVal, &ri);
      if( ri.nField<5 ){
        rc = SQLITE_CORRUPT;
      }else{
        rc = dlRecordTextField(pVal, nVal, &ri, 0, &zType);
        if( rc==SQLITE_OK ) rc = dlRecordTextField(pVal, nVal, &ri, 1, &zName);
        if( rc==SQLITE_OK ) rc = dlRecordTextField(pVal, nVal, &ri, 2, &zTblName);
        if( rc==SQLITE_OK ) iRootpage = dlRecordIntField(pVal, nVal, &ri, 3);
        if( rc==SQLITE_OK ) rc = dlRecordTextField(pVal, nVal, &ri, 4, &zSql);
      }
      doltliteRecordInfoClear(&ri);
      if( rc==SQLITE_OK ){
        rc = schemaCatalogRowsAppend(&aRows, &nRows, &nAlloc,
                                     prollyCursorIntKey(&cur), (Pgno)iRootpage,
                                     zType, zName, zTblName, zSql, 0);
      }
      if( rc!=SQLITE_OK ){
        sqlite3_free(zType);
        sqlite3_free(zName);
        sqlite3_free(zTblName);
        sqlite3_free(zSql);
        break;
      }
    }
    rc = prollyCursorNext(&cur);
    if( rc!=SQLITE_OK ) break;
  }
  prollyCursorClose(&cur);
  if( rc!=SQLITE_OK ){
    freeSchemaCatalogRows(aRows, nRows);
    return rc;
  }
  *ppRows = aRows;
  *pnRows = nRows;
  return SQLITE_OK;
}

static int schemaCatalogRowWanted(
  const SchemaCatalogRow *pRow,
  struct TableEntry *aTables,
  int nTables,
  Bitvec *pTables
){
  int i;
  if( !pRow ) return 0;
  if( !pRow->zType ) return 0;
  if( schemaCatalogRowIsVirtualTable(pRow) ) return 1;
  if( strcmp(pRow->zType, "table")!=0 && strcmp(pRow->zType, "index")!=0 ){
    return 1;
  }
  if( pTables && pRow->oldPg ){
    if( sqlite3BitvecTest(pTables, pRow->oldPg) ) return 1;
  }else{
    for(i=0; i<nTables; i++){
      if( aTables[i].iTable==pRow->oldPg ) return 1;
    }
  }
  if( pRow->zType && strcmp(pRow->zType, "table")==0 && pRow->zName ){
    for(i=0; i<nTables; i++){
      if( aTables[i].zName && sqlite3_stricmp(aTables[i].zName, pRow->zName)==0 ){
        return 1;
      }
    }
  }
  if( pRow->zType && strcmp(pRow->zType, "index")==0 ){
    for(i=0; i<nTables; i++){
      if( !aTables[i].zName ) continue;
      if( pRow->zName && sqlite3_stricmp(aTables[i].zName, pRow->zName)==0 ){
        return 1;
      }
      if( schemaNameIsInternalAutoindex(pRow->zName)
       && pRow->zTblName
       && sqlite3_stricmp(aTables[i].zName, pRow->zTblName)==0 ){
        return 1;
      }
    }
  }
  return 0;
}

static void filterSchemaCatalogRows(
  SchemaCatalogRow *aRows,
  int *pnRows,
  struct TableEntry *aTables,
  int nTables
){
  int i, nOut = 0;
  int nRows = *pnRows;
  Bitvec *pTables = 0;
  if( nTables>=CATALOG_INDEX_MIN_ENTRIES ){
    pTables = sqlite3BitvecCreate(0xffffffff);
    for(i=0; i<nTables; i++) catalogPgnoSetAdd(&pTables, aTables[i].iTable);
  }
  for(i=0; i<nRows; i++){
    if( schemaCatalogRowWanted(&aRows[i], aTables, nTables, pTables) ){
      if( nOut!=i ){
        aRows[nOut] = aRows[i];
        memset(&aRows[i], 0, sizeof(aRows[i]));
      }
      nOut++;
    }else{
      clearSchemaCatalogRow(&aRows[i]);
    }
  }
  sqlite3BitvecDestroy(pTables);
  *pnRows = nOut;
}

static int schemaCatalogRowsFail(SchemaCatalogRow **paRows, int *pnRows,
                                 SchemaCatalogRow *aRows, int nRows, int rc){
  freeSchemaCatalogRows(aRows, nRows);
  *paRows = 0;
  *pnRows = 0;
  return rc;
}

static int appendMissingSchemaCatalogRowsImpl(
  sqlite3 *db,
  const char *zDb,
  SchemaCatalogRow **paRows,
  int *pnRows,
  CatalogEntryMeta *aMeta,
  int nMeta,
  struct TableEntry *aTables,
  int nTables,
  Bitvec **ppSet
){
  SchemaCatalogRow *aRows = *paRows;
  int nRows = *pnRows;
  int nAlloc = nRows;
  i64 iNextRowid = 1;
  int bClusteredAuto;
  int i, j, rc;

  for(i=0; i<nRows; i++){
    if( aRows[i].iRowid >= iNextRowid ) iNextRowid = aRows[i].iRowid + 1;
  }

  for(i=0; i<nMeta; i++){
    SchemaCatalogRow *pRow;
    int wanted = 0;
    if( schemaCatalogHasPgno(aRows, nRows, *ppSet, aMeta[i].iTable) ) continue;
    if( !aMeta[i].zType || !aMeta[i].zName || !aMeta[i].zTblName ) continue;
    if( schemaCatalogHasTypeName(aRows, nRows, aMeta[i].zType, aMeta[i].zName) ){
      continue;
    }
    if( strcmp(aMeta[i].zType, "table")!=0 && strcmp(aMeta[i].zType, "index")!=0 ){
      continue;
    }
    /* Skip a live index whose parent is not in this catalog (cross-domain). */
    if( strcmp(aMeta[i].zType, "index")==0 ){
      int parentHere = 0;
      for(j=0; j<nRows && !parentHere; j++){
        if( aRows[j].zType && strcmp(aRows[j].zType, "table")==0
         && aRows[j].zName && sqlite3_stricmp(aRows[j].zName, aMeta[i].zTblName)==0 ){
          parentHere = 1;
        }
      }
      for(j=0; j<nTables && !parentHere; j++){
        if( aTables[j].zName
         && sqlite3_stricmp(aTables[j].zName, aMeta[i].zTblName)==0 ){
          parentHere = 1;
        }
      }
      if( !parentHere ) continue;
    }
    /* A clustered primary key's autoindex shares its table's root and has
    ** no entry of its own, so it follows the table by name. A UNIQUE
    ** constraint's autoindex has its own entry: without one, this catalog
    ** dropped the constraint and the live schema must not put it back. */
    bClusteredAuto = 0;
    if( strcmp(aMeta[i].zType, "index")==0
     && schemaNameIsInternalAutoindex(aMeta[i].zName) ){
      for(j=0; j<nMeta && !bClusteredAuto; j++){
        bClusteredAuto = aMeta[j].iTable==aMeta[i].iTable
            && aMeta[j].zType && strcmp(aMeta[j].zType, "table")==0
            && aMeta[j].zName && sqlite3_stricmp(aMeta[j].zName, aMeta[i].zTblName)==0;
      }
    }
    for(j=0; j<nTables; j++){
      if( aTables[j].iTable==aMeta[i].iTable ){
        wanted = 1;
        break;
      }
      if( aTables[j].zName==0 ) continue;
      if( strcmp(aMeta[i].zType, "table")==0 ){
        if( sqlite3_stricmp(aTables[j].zName, aMeta[i].zName)==0 ){
          wanted = 1;
          break;
        }
      }else if( strcmp(aMeta[i].zType, "index")==0 ){
        if( sqlite3_stricmp(aTables[j].zName, aMeta[i].zName)==0
         || (bClusteredAuto
             && sqlite3_stricmp(aTables[j].zName, aMeta[i].zTblName)==0) ){
          wanted = 1;
          break;
        }
      }
    }
    if( !wanted ) continue;
    rc = schemaCatalogRowsAppend(&aRows, &nRows, &nAlloc,
                                 iNextRowid++, aMeta[i].iTable,
                                 aMeta[i].zType, aMeta[i].zName,
                                 aMeta[i].zTblName, 0, 1);
    if( rc!=SQLITE_OK ) return schemaCatalogRowsFail(paRows, pnRows, aRows, nRows, rc);
    pRow = &aRows[nRows-1];
    rc = doltliteLoadLiveSchemaSql(db, pRow->zType, zDb, pRow->zName,
                                   pRow->zTblName, &pRow->zSql);
    if( rc!=SQLITE_OK ) return schemaCatalogRowsFail(paRows, pnRows, aRows, nRows, rc);
    catalogPgnoSetAdd(ppSet, pRow->oldPg);
  }

  *paRows = aRows;
  *pnRows = nRows;
  return SQLITE_OK;
}

static int appendMissingSchemaCatalogRows(
  sqlite3 *db,
  const char *zDb,
  SchemaCatalogRow **paRows,
  int *pnRows,
  CatalogEntryMeta *aMeta,
  int nMeta,
  struct TableEntry *aTables,
  int nTables
){
  Bitvec *pSet = schemaCatalogPgnoSet(*paRows, *pnRows);
  int rc = appendMissingSchemaCatalogRowsImpl(db, zDb, paRows, pnRows, aMeta,
                                              nMeta, aTables, nTables, &pSet);
  sqlite3BitvecDestroy(pSet);
  return rc;
}

static int appendFallbackSchemaCatalogRowsImpl(
  SchemaCatalogRow **paRows,
  int *pnRows,
  struct TableEntry *aTables,
  int nTables,
  SchemaEntry *aFallback,
  int nFallback,
  int bVirtualTables,
  Bitvec **ppSet
){
  SchemaCatalogRow *aRows = *paRows;
  int nRows = *pnRows;
  int nAlloc = nRows;
  i64 iNextRowid = 1;
  int i, j;

  if( !aFallback || nFallback<=0 ) return SQLITE_OK;
  for(i=0; i<nRows; i++){
    if( aRows[i].iRowid >= iNextRowid ) iNextRowid = aRows[i].iRowid + 1;
  }

  for(i=0; i<nTables; i++){
    SchemaEntry *pSe = 0;
    int rc;
    if( aTables[i].iTable<=1 ) continue;
    if( schemaCatalogHasPgno(aRows, nRows, *ppSet, aTables[i].iTable) ) continue;
    for(j=0; j<nFallback; j++){
      if( !aFallback[j].zName || !aFallback[j].zType ) continue;
      if( aTables[i].zName ){
        if( sqlite3_stricmp(aFallback[j].zName, aTables[i].zName)!=0 ) continue;
      }else{
        if( strcmp(aFallback[j].zType, "index")!=0 ) continue;
        if( aFallback[j].iRootpage!=aTables[i].iTable ) continue;
      }
      pSe = &aFallback[j];
      break;
    }
    if( !pSe ) continue;
    if( schemaCatalogHasTypeName(aRows, nRows, pSe->zType, pSe->zName) ){
      continue;
    }
    rc = schemaCatalogRowsAppend(&aRows, &nRows, &nAlloc,
                                 iNextRowid++, aTables[i].iTable,
                                 pSe->zType, pSe->zName, pSe->zTblName,
                                 pSe->zSql, 1);
    if( rc!=SQLITE_OK ) return schemaCatalogRowsFail(paRows, pnRows, aRows, nRows, rc);
    catalogPgnoSetAdd(ppSet, aTables[i].iTable);
  }

  for(i=0; i<nFallback; i++){
    SchemaEntry *pSe = &aFallback[i];
    int rc;
    if( !pSe->zName || !pSe->zType ) continue;
    if( strcmp(pSe->zType, "index")==0 ) continue;
    /* A virtual table is a master row with no catalog entry. */
    if( strcmp(pSe->zType, "table")==0
     && !(bVirtualTables && pSe->iRootpage==0) ){
      continue;
    }
    if( schemaCatalogHasTypeName(aRows, nRows, pSe->zType, pSe->zName) ){
      continue;
    }
    rc = schemaCatalogRowsAppend(&aRows, &nRows, &nAlloc,
                                 iNextRowid++, pSe->iRootpage,
                                 pSe->zType, pSe->zName, pSe->zTblName,
                                 pSe->zSql, 1);
    if( rc!=SQLITE_OK ) return schemaCatalogRowsFail(paRows, pnRows, aRows, nRows, rc);
  }

  *paRows = aRows;
  *pnRows = nRows;
  return SQLITE_OK;
}

static int appendFallbackSchemaCatalogRows(
  SchemaCatalogRow **paRows,
  int *pnRows,
  struct TableEntry *aTables,
  int nTables,
  SchemaEntry *aFallback,
  int nFallback,
  int bVirtualTables
){
  Bitvec *pSet;
  int rc;
  if( !aFallback || nFallback<=0 ) return SQLITE_OK;
  pSet = schemaCatalogPgnoSet(*paRows, *pnRows);
  rc = appendFallbackSchemaCatalogRowsImpl(paRows, pnRows, aTables, nTables,
                                           aFallback, nFallback,
                                           bVirtualTables, &pSet);
  sqlite3BitvecDestroy(pSet);
  return rc;
}

static void pruneOrphanSchemaIndexRows(
  SchemaCatalogRow *aRows,
  int *pnRows
){
  int nRows = *pnRows;
  int nOut = 0;
  int i, j;

  for(i=0; i<nRows; i++){
    int keep = 1;
    if( aRows[i].zType && strcmp(aRows[i].zType, "index")==0
     && aRows[i].zTblName ){
      keep = 0;
      for(j=0; j<nRows && !keep; j++){
        if( aRows[j].zType && strcmp(aRows[j].zType, "table")==0
         && aRows[j].zName
         && sqlite3_stricmp(aRows[j].zName, aRows[i].zTblName)==0 ){
          keep = 1;
        }
      }
    }
    if( keep ){
      if( nOut!=i ){
        aRows[nOut] = aRows[i];
        memset(&aRows[i], 0, sizeof(aRows[i]));
      }
      nOut++;
    }else{
      clearSchemaCatalogRow(&aRows[i]);
    }
  }
  *pnRows = nOut;
}

static int assignCanonicalSchemaRowPgnos(
  Btree *pBtree,
  struct TableEntry *aTables,
  int nTables,
  SchemaCatalogRow *aRows,
  int *pnRows
){
  int nRows;
  int bLive = (aTables==pBtree->cat.a);
  CatalogPgnoRef *aRef;
  int i, j;

  schemaCatalogDedupeTypeName(aRows, pnRows);
  nRows = *pnRows;
  for(i=0; i<nRows; i++){
    Pgno iTblPg;
    int bPhys = 0;
    aRows[i].bNoNumber = (u8)schemaCatalogRowIsVirtualTable(&aRows[i]);
    if( !aRows[i].zType || strcmp(aRows[i].zType, "index")!=0 ) continue;
    if( !schemaNameIsInternalAutoindex(aRows[i].zName) ) continue;
    iTblPg = schemaCatalogTableOldPg(aRows, nRows, aRows[i].zTblName);
    if( iTblPg && aRows[i].oldPg==iTblPg ) aRows[i].bNoNumber = 1;
    if( !iTblPg || aRows[i].oldPg==iTblPg ) continue;
    for(j=0; j<nTables; j++){
      if( aTables[j].iTable!=aRows[i].oldPg ) continue;
      /* Only an unnamed entry can be this index's own; a named one claiming
      ** the number belongs to another domain, not proof of a physical
      ** index. Live entry names may be stale after RENAME. */
      if( aTables!=pBtree->cat.a && aTables[j].zName ) continue;
      bPhys = 1;
      break;
    }
    if( !bPhys ){
      aRows[i].oldPg = iTblPg;
      aRows[i].bNoNumber = 1;
    }
  }
  if( schemaCatalogAssignSlots(aRows, nRows)!=SQLITE_OK ) return SQLITE_NOMEM;
  qsort(aRows, nRows, sizeof(SchemaCatalogRow), schemaCatalogRowCmp);
  /* Unique oldPg values get sequential numbers so a live serialize of
  ** a just-committed catalog matches the bytes stored at commit.
  ** Clustered PK autoindexes share the parent table number. A physical
  ** index that reused a dropped number (constructed catalogs mix
  ** staged and working domains) must not collapse into a new table. */
  aRef = buildCatalogPgnoRefIndex(aRows, 0, nRows);
  for(i=0; i<nRows; i++){
    if( schemaCatalogRowIsVirtualTable(&aRows[i]) ){
      aRows[i].newPg = 0;
    }else if( strcmp(aRows[i].zType, "table")==0
           || strcmp(aRows[i].zType, "index")==0 ){
      Pgno reused = 0;
      int k = aRef ? catalogPgnoRefFind(aRef, nRows, aRows[i].oldPg) : 0;
      for(; k>=0 && k<nRows; k++){
        int jTab, iTab;
        if( aRef ){
          if( aRef[k].iTable!=aRows[i].oldPg ) break;
          j = aRef[k].iEntry;
        }else{
          j = k;
        }
        if( j>=i ) break;
        if( aRows[j].oldPg!=aRows[i].oldPg || !aRows[j].newPg ) continue;
        if( !aRows[j].zType ) continue;
        jTab = strcmp(aRows[j].zType, "table")==0;
        iTab = strcmp(aRows[i].zType, "table")==0;
        if( bLive ){
          reused = aRows[j].newPg;
          break;
        }
        if( jTab==iTab ) continue;
        if( !schemaCatalogRowIsClusteredPrimaryKey(aRows, nRows, i)
         && !schemaCatalogRowIsClusteredPrimaryKey(aRows, nRows, j) ){
          continue;
        }
        reused = aRows[j].newPg;
        break;
      }
      aRows[i].newPg = reused ? reused : aRows[i].iSlot;
    }else{
      aRows[i].newPg = aRows[i].oldPg;
    }
  }
  sqlite3_free(aRef);
  return SQLITE_OK;
}

static int buildSchemaMasterRootAndHashes(
  Btree *pBtree,
  struct TableEntry *aTables,
  int nTables,
  SchemaCatalogRow *aRows,
  int nRows,
  int bPreserveMasterRoot,
  u8 masterFlags,
  ProllyHash *pMasterRoot
){
  ProllyMutMap mm;
  int bMmInit = 0;
  CatalogPgnoRef *aTabRef = 0;
  int rc = SQLITE_OK;
  int i, j;

  memset(&mm, 0, sizeof(mm));
  if( !bPreserveMasterRoot ){
    rc = prollyMutMapInit(&mm, 1);
    if( rc!=SQLITE_OK ) return rc;
    bMmInit = 1;
  }
  aTabRef = buildCatalogPgnoRefIndex(0, aTables, nTables);
  for(i=0; i<nRows; i++){
    int nRec = 0;
    u8 *pRec = 0;
    ProllyHash h;
    struct TableEntry *pMatchTE = 0;
    int bLiveCatalog = (aTables==pBtree->cat.a);
    if( !schemaCatalogRowIsClusteredPrimaryKey(aRows, nRows, i) ){
      int k = aTabRef ? catalogPgnoRefFind(aTabRef,nTables,aRows[i].oldPg) : 0;
      for(; k>=0 && k<nTables; k++){
        if( aTabRef ){
          if( aTabRef[k].iTable!=aRows[i].oldPg ) break;
          j = aTabRef[k].iEntry;
        }else{
          j = k;
        }
        if( aTables[j].iTable!=aRows[i].oldPg ) continue;
        /* Constructed catalogs mix numbering domains, so a number match
        ** alone can land on a different object; an index row carrying a
        ** stale number would then zero a table's schema hash. Live names
        ** may be stale after RENAME, so only names are checked here. */
        if( !bLiveCatalog && aTables[j].zName && aRows[i].zName
         && sqlite3_stricmp(aTables[j].zName, aRows[i].zName)!=0 ){
          continue;
        }
        pMatchTE = &aTables[j];
        break;
      }
    }
    /* Canonical SQL so ADD COLUMN / RENAME match a typed-final schema. */
    if( aRows[i].zType
     && (strcmp(aRows[i].zType, "table")==0
         || strcmp(aRows[i].zType, "index")==0)
     && aRows[i].zSql!=0 && aRows[i].zSql[0]!=0 ){
      char *zCanon = 0;
      const char *zUseSql = 0;
      if( bLiveCatalog && pMatchTE && !prollyHashIsEmpty(&pMatchTE->schemaHash)
       && pMatchTE->zName && aRows[i].zName
       && strcmp(pMatchTE->zName, aRows[i].zName)==0 ){
        prollyHashCompute((const u8*)aRows[i].zSql,
                          (int)strlen(aRows[i].zSql), &h);
        if( prollyHashCompare(&h, &pMatchTE->schemaHash)==0 ){
          zUseSql = aRows[i].zSql;
        }
      }
      if( !zUseSql ){
        zCanon = doltliteCanonicalizeSchemaSql(aRows[i].zSql, aRows[i].zName);
        if( !zCanon ){
          rc = SQLITE_NOMEM;
          goto done;
        }
        prollyHashCompute((const u8*)zCanon, (int)strlen(zCanon), &h);
        zUseSql = zCanon;
        /* Track whether canonicalizing a table SQL shifted addColOffset so
        ** commitPhaseTwoRemapSchemaInPlace can sync it or fall back to reset. */
        if( bLiveCatalog && pMatchTE && pBtree->pBt->inCatalogSerialize
         && pBtree->bSchemaChangedTxn ){
          pMatchTE->iCanonAddColOffset = 0;
          if( strcmp(aRows[i].zType, "table")==0
           && strcmp(zCanon, aRows[i].zSql)!=0 ){
            Schema *pSc = (pBtree->db && pBtree->db->nDb>=1) ? pBtree->db->aDb[0].pSchema : 0;
            Table *pTab = (pSc && aRows[i].zName) ? (Table*)sqlite3HashFind(&pSc->tblHash, aRows[i].zName) : 0;
            int nOld = (int)strlen(aRows[i].zSql), nNew = (int)strlen(zCanon);
            if( pTab && IsOrdinaryTable(pTab) && pTab->tnum==aRows[i].oldPg
             && nOld>0 && pTab->u.tab.addColOffset==nOld-1
             && aRows[i].zSql[nOld-1]==')' && nNew>1 && zCanon[nNew-1]==')' ){
              pMatchTE->iCanonAddColOffset = (Pgno)(nNew - 1);
            }else{
              pMatchTE->iCanonAddColOffset = (Pgno)0xffffffffU;
            }
          }
        }
      }else if( bLiveCatalog && pMatchTE && pBtree->pBt->inCatalogSerialize
             && pBtree->bSchemaChangedTxn ){
        pMatchTE->iCanonAddColOffset = 0;
      }
      if( !bPreserveMasterRoot ){
        pRec = buildSchemaCatalogRecord(aRows[i].zType, aRows[i].zName,
                                        aRows[i].zTblName, aRows[i].newPg,
                                        zUseSql, &nRec);
      }
      sqlite3_free(zCanon);
    }else{
      memset(&h, 0, sizeof(h));
      if( !bPreserveMasterRoot ){
        pRec = buildSchemaCatalogRecord(aRows[i].zType, aRows[i].zName,
                                        aRows[i].zTblName, aRows[i].newPg,
                                        aRows[i].zSql, &nRec);
      }
    }
    if( pMatchTE ) pMatchTE->schemaHash = h;
    if( !bPreserveMasterRoot ){
      if( !pRec ){
        rc = SQLITE_NOMEM;
        goto done;
      }
      rc = prollyMutMapInsert(&mm, 0, 0, aRows[i].iCanonRowid, pRec, nRec);
      sqlite3_free(pRec);
      if( rc!=SQLITE_OK ) goto done;
    }
  }
  if( !bPreserveMasterRoot ){
    struct TableEntry masterEntry;
    memset(&masterEntry, 0, sizeof(masterEntry));
    masterEntry.iTable = 1;
    memset(&masterEntry.root, 0, sizeof(masterEntry.root));
    masterEntry.flags = masterFlags;
    rc = applyMutMapToTableRoot(pBtree->pBt, &masterEntry, &mm);
    if( rc!=SQLITE_OK ) goto done;
    *pMasterRoot = masterEntry.root;
  }

done:
  if( bMmInit ) prollyMutMapFree(&mm);
  sqlite3_free(aTabRef);
  return rc;
}

static int buildSortedCatalogSerializeEntries(
  Btree *pBtree,
  struct TableEntry *aTables,
  int nTables,
  const SchemaCatalogRow *aRows,
  int nRows,
  CatalogPgnoRef *aRowRef,
  CatalogEntryMeta *aMeta,
  int nMeta,
  int bPreserveMasterRoot,
  const ProllyHash *pMasterRoot,
  CatalogSerializeEntry **ppSorted
){
  CatalogSerializeEntry *aSorted;
  int i, j;

  *ppSorted = 0;
  if( nTables <= 0 ) return SQLITE_OK;

  aSorted = sqlite3_malloc(nTables * (int)sizeof(CatalogSerializeEntry));
  if( !aSorted ) return SQLITE_NOMEM;
  memset(aSorted, 0, nTables * (int)sizeof(CatalogSerializeEntry));

  for(i=0; i<nTables; i++){
    const SchemaCatalogRow *pRow = 0;
    const CatalogEntryMeta *pMeta = 0;
    aSorted[i].iTable = aTables[i].iTable;
    aSorted[i].root = aTables[i].root;
    aSorted[i].schemaHash = aTables[i].schemaHash;
    aSorted[i].flags = aTables[i].flags;
    if( aTables[i].iTable==1 ){
      aSorted[i].root = *pMasterRoot;
      aSorted[i].zType = "catalog";
      aSorted[i].zName = "sqlite_master";
      aSorted[i].zTblName = "";
      continue;
    }
    /* Pair by table number first. Live: names may be stale after RENAME.
    ** Constructed: a number/name mismatch is a cross-domain collision. */
    {
      int bLiveCatalog = (aTables==pBtree->cat.a);
      /* Unnamed constructed entries are indexes; a table-row hit is a collision. */
      int k = aRowRef ? catalogPgnoRefFind(aRowRef, nRows, aTables[i].iTable) : 0;
      for(; k>=0 && k<nRows; k++){
        if( aRowRef ){
          if( aRowRef[k].iTable!=aTables[i].iTable ) break;
          j = aRowRef[k].iEntry;
        }else{
          j = k;
        }
        if( aRows[j].oldPg!=aTables[i].iTable ) continue;
        if( !bLiveCatalog
         && aTables[i].zName && aRows[j].zName
         && sqlite3_stricmp(aRows[j].zName, aTables[i].zName)!=0 ){
          continue;
        }
        if( !bLiveCatalog
         && !aTables[i].zName
         && aRows[j].zType && strcmp(aRows[j].zType, "index")!=0 ){
          continue;
        }
        if( aRows[j].zType && strcmp(aRows[j].zType, "table")==0 ){
          pRow = &aRows[j];
          break;
        }
        if( !pRow ) pRow = &aRows[j];
      }
    }
    if( !pRow && !bPreserveMasterRoot && aTables[i].zName ){
      for(j=0; j<nRows; j++){
        if( strcmp(aRows[j].zType, "table")==0
         && aRows[j].zName
         && sqlite3_stricmp(aRows[j].zName, aTables[i].zName)==0 ){
          pRow = &aRows[j];
          break;
        }
      }
    }
    if( pRow ){
      aSorted[i].iTable = pRow->newPg;
      aSorted[i].zType = pRow->zType;
      aSorted[i].zName = pRow->zName;
      aSorted[i].zTblName = pRow->zTblName;
    }else{
      pMeta = findCatalogEntryMetaByPgno(aMeta, nMeta, aTables[i].iTable);
      if( pMeta && pMeta->iPersistTable>0 ){
        aSorted[i].iTable = pMeta->iPersistTable;
        aSorted[i].zType = pMeta->zType;
        aSorted[i].zName = pMeta->zName;
        aSorted[i].zTblName = pMeta->zTblName;
      }else{
        aSorted[i].zType = "unknown";
        aSorted[i].zName = aTables[i].zName ? aTables[i].zName : "";
        aSorted[i].zTblName = "";
      }
    }
  }
  if( aTables==pBtree->cat.a && pBtree->pBt->inCatalogSerialize
   && pBtree->bSchemaChangedTxn ){
    for(i=0; i<nTables; i++) aTables[i].iCommitTable = aSorted[i].iTable;
  }
  for(i=0; i<nTables; i++){
    if( aTables[i].iTable<=1 || !aSorted[i].zType || !aSorted[i].zName
     || strcmp(aSorted[i].zType, "table")!=0 ){
      continue;
    }
    if( aTables[i].iIdent==0 ){
      aTables[i].iIdent = catalogMintIdent(aTables, nTables,
                                           aSorted[i].zName);
    }
    aSorted[i].iIdent = aTables[i].iIdent;
  }
  qsort(aSorted, nTables, sizeof(CatalogSerializeEntry), catalogSerializeEntryCmp);

#ifdef DOLTLITE_PROLLY_CHECK
  /* Constructed catalogs only: unpaired or duplicate numbers abort. Live
  ** catalogs can look like this under writable_schema vandalism. */
  for(i=0; aTables!=pBtree->cat.a && i<nTables; i++){
    if( aSorted[i].iTable<=1 ) continue;
    if( aSorted[i].zType && strcmp(aSorted[i].zType, "unknown")==0 ){
      fprintf(stderr,
        "doltlite: catalog invariant violated: entry %u (%s) pairs with no "
        "schema row or live meta\n",
        (unsigned)aSorted[i].iTable,
        aSorted[i].zName && aSorted[i].zName[0] ? aSorted[i].zName : "unnamed");
      sqlite3_log(SQLITE_CORRUPT,
        "catalog entry invariant violated: unpairable entry %u",
        (unsigned)aSorted[i].iTable);
      abort();
    }
    for(j=i+1; j<nTables; j++){
      if( aSorted[j].iTable==aSorted[i].iTable ){
        fprintf(stderr,
          "doltlite: catalog invariant violated: duplicate entry number %u "
          "(%s / %s)\n",
          (unsigned)aSorted[i].iTable,
          aSorted[i].zName ? aSorted[i].zName : "unnamed",
          aSorted[j].zName ? aSorted[j].zName : "unnamed");
        sqlite3_log(SQLITE_CORRUPT,
          "catalog entry invariant violated: duplicate entry %u",
          (unsigned)aSorted[i].iTable);
        abort();
      }
    }
  }
#endif

  *ppSorted = aSorted;
  return SQLITE_OK;
}

static int encodeCatalogV5Buffer(
  const CatalogSerializeEntry *aSorted,
  int nTables,
  u32 userVersion,
  u32 applicationId,
  u8 **ppOut,
  int *pnOut
){
  int sz = CAT_HEADER_SIZE_V5;
  u8 *buf, *q;
  int i, j;

  for(i=0; i<nTables; i++){
    size_t nType = aSorted[i].zType ? strlen(aSorted[i].zType) : 0;
    size_t nName = aSorted[i].zName ? strlen(aSorted[i].zName) : 0;
    size_t nTbl = aSorted[i].zTblName ? strlen(aSorted[i].zTblName) : 0;
    if( nType>0xffff || nName>0xffff || nTbl>0xffff
     || sz > 0x7FFFFFFF - (4 + 1 + PROLLY_HASH_SIZE*2 + 6
                           + CAT_ENTRY_IDENT_SIZE
                           + (int)nType + (int)nName + (int)nTbl) ){
      return SQLITE_TOOBIG;
    }
    sz += 4 + 1 + PROLLY_HASH_SIZE + PROLLY_HASH_SIZE + CAT_ENTRY_IDENT_SIZE
        + 6 + (int)nType + (int)nName + (int)nTbl;
  }

  buf = sqlite3_malloc(sz);
  if( !buf ) return SQLITE_NOMEM;
  q = buf;

  *q++ = CATALOG_FORMAT_V6;
  putU32LE(q, (u32)nTables);
  q += 4;
  putU32LE(q, userVersion);
  q += 4;
  putU32LE(q, applicationId);
  q += 4;

  for(i=0; i<nTables; i++){
    const CatalogSerializeEntry *e = &aSorted[i];
    u32 pg = e->iTable;
    int nType = e->zType ? (int)strlen(e->zType) : 0;
    int nName = e->zName ? (int)strlen(e->zName) : 0;
    int nTbl = e->zTblName ? (int)strlen(e->zTblName) : 0;
    putU32LE(q, pg);
    q += 4;
    *q++ = e->flags;
    memcpy(q, e->root.data, PROLLY_HASH_SIZE);
    q += PROLLY_HASH_SIZE;
    memcpy(q, e->schemaHash.data, PROLLY_HASH_SIZE);
    q += PROLLY_HASH_SIZE;
    for(j=0; j<CAT_ENTRY_IDENT_SIZE; j++) *q++ = (u8)(e->iIdent>>(8*j));
    q[0]=(u8)nType; q[1]=(u8)(nType>>8); q+=2;
    q[0]=(u8)nName; q[1]=(u8)(nName>>8); q+=2;
    q[0]=(u8)nTbl; q[1]=(u8)(nTbl>>8); q+=2;
    if( nType>0 ) memcpy(q, e->zType, nType);
    q += nType;
    if( nName>0 ) memcpy(q, e->zName, nName);
    q += nName;
    if( nTbl>0 ) memcpy(q, e->zTblName, nTbl);
    q += nTbl;
  }
  *ppOut = buf;
  *pnOut = (int)(q - buf);
  return SQLITE_OK;
}

static int doltliteSerializeCatalogEntriesForBtreeImpl(
  Btree *pBtree,
  struct TableEntry *aTables,
  int nTables,
  SchemaEntry *aFallbackSchema,
  int nFallbackSchema,
  int bForeignDomain,
  const ProllyHash *pMetaCatalog,
  u8 **ppOut,
  int *pnOut
){
  sqlite3 *db;
  SchemaCatalogRow *aRows = 0;
  CatalogEntryMeta *aMeta = 0;
  CatalogPgnoRef *aRowRef = 0;
  ProllyHash masterRoot;
  u8 masterFlags = 0;
  CatalogSerializeEntry *aSorted = 0;
  int nRows = 0, nMeta = 0;
  int i;
  int rc;
  int bPreserveMasterRoot = (bForeignDomain & 4)!=0;
  u32 userVersion, applicationId;

  if( !pBtree ) return SQLITE_MISUSE;
  pBtree->pCatalogPatchPrev = 0;
  pBtree->pCatalogPatchNext = 0;
  pBtree->nCatalogPatchBuf = 0;
  pBtree->nCatalogPatch = 0;
  db = pBtree->db;
  userVersion = pBtree->aMeta[BTREE_USER_VERSION];
  applicationId = pBtree->aMeta[BTREE_APPLICATION_ID];
  if( pMetaCatalog ){
    rc = doltliteCatalogReadMeta(db,pMetaCatalog,&userVersion,&applicationId);
  }else{
    rc = buildLiveCatalogEntryMeta(pBtree, &aMeta, &nMeta);
  }
  if( rc!=SQLITE_OK ) return rc;
  rc = loadSchemaCatalogRows(pBtree, aTables, nTables, &aRows, &nRows, &masterRoot, &masterFlags);
  if( rc!=SQLITE_OK ) goto cleanup;
  if( !bPreserveMasterRoot ){
    filterSchemaCatalogRows(aRows, &nRows, aTables, nTables);
    if( !bForeignDomain ){
      rc = appendMissingSchemaCatalogRows(db, btreeSchemaName(pBtree),
                                          &aRows, &nRows, aMeta, nMeta,
                                          aTables, nTables);
    }
    if( rc==SQLITE_OK ){
      rc = appendFallbackSchemaCatalogRows(&aRows, &nRows, aTables, nTables,
                                           aFallbackSchema, nFallbackSchema,
                                           (bForeignDomain & 2)!=0);
    }
    if( rc!=SQLITE_OK ) goto cleanup;
    /* Drop index rows whose parent table is gone. */
    pruneOrphanSchemaIndexRows(aRows, &nRows);
  }
  if( nRows>0 ){
    if( bPreserveMasterRoot ){
      for(i=0; i<nRows; i++) aRows[i].newPg = aRows[i].oldPg;
    }else{
      rc = assignCanonicalSchemaRowPgnos(pBtree, aTables, nTables, aRows, &nRows);
      if( rc!=SQLITE_OK ) goto cleanup;
    }
    rc = buildSchemaMasterRootAndHashes(pBtree, aTables, nTables, aRows, nRows,
                                        bPreserveMasterRoot, masterFlags,
                                        &masterRoot);
    if( rc!=SQLITE_OK ) goto cleanup;
  }else if( !bPreserveMasterRoot ){
    memset(&masterRoot, 0, sizeof(masterRoot));
  }

  aRowRef = buildCatalogPgnoRefIndex(aRows, 0, nRows);
  if( nRows>=CATALOG_INDEX_MIN_ENTRIES && !aRowRef ){
    rc = SQLITE_NOMEM;
    goto cleanup;
  }

  if( nMeta>0 ){
    Pgno iNextHidden = 2;
    for(i=0; i<nMeta; i++){
      if( aRowRef
        ? catalogPgnoRefFind(aRowRef, nRows, aMeta[i].iTable)>=0
        : schemaCatalogHasPgno(aRows, nRows, 0, aMeta[i].iTable) ){
        continue;
      }
      aMeta[i].iPersistTable = bPreserveMasterRoot ? aMeta[i].iTable
                                                   : iNextHidden++;
    }
  }

  rc = buildSortedCatalogSerializeEntries(
      pBtree, aTables, nTables, aRows, nRows, aRowRef, aMeta, nMeta,
      bPreserveMasterRoot, &masterRoot, &aSorted);
  if( rc!=SQLITE_OK ) goto cleanup;
  sqlite3_free(aRowRef);
  aRowRef = 0;

  rc = encodeCatalogV5Buffer(aSorted, nTables, userVersion, applicationId,
                             ppOut, pnOut);

cleanup:
  sqlite3_free(aRowRef);
  sqlite3_free(aSorted);
  freeSchemaCatalogRows(aRows, nRows);
  freeCatalogEntryMeta(aMeta, nMeta);
  return rc;
}

static int serializeCatalogEntriesDb(
  sqlite3 *db,
  struct TableEntry *aTables, int nTables,
  SchemaEntry *aFallbackSchema, int nFallbackSchema,
  int bForeignDomain,
  const ProllyHash *pMetaCatalog,
  u8 **ppOut, int *pnOut
){
  if( !db ) return SQLITE_MISUSE;
  if( db->nDb<=0 || !db->aDb[0].pBt ) return SQLITE_ERROR;
  return doltliteSerializeCatalogEntriesForBtreeImpl(
      db->aDb[0].pBt, aTables, nTables,
      aFallbackSchema, nFallbackSchema, bForeignDomain, pMetaCatalog,
      ppOut, pnOut);
}

int doltliteSerializeCatalogEntries(
  sqlite3 *db, struct TableEntry *aTables, int nTables, u8 **ppOut, int *pnOut
){
  return serializeCatalogEntriesDb(db, aTables, nTables, 0, 0, 0, 0, ppOut, pnOut);
}

int doltliteSerializeCatalogEntriesWithFallbackSchema(
  sqlite3 *db, struct TableEntry *aTables, int nTables,
  SchemaEntry *aFallbackSchema, int nFallbackSchema,
  const ProllyHash *pMetaCatalog, u8 **ppOut, int *pnOut
){
  return serializeCatalogEntriesDb(db, aTables, nTables,
      aFallbackSchema, nFallbackSchema, 0, pMetaCatalog, ppOut, pnOut);
}

int doltliteSerializeCatalogEntriesForeignDomain(
  sqlite3 *db, struct TableEntry *aTables, int nTables,
  SchemaEntry *aFallbackSchema, int nFallbackSchema, u8 **ppOut, int *pnOut
){
  return serializeCatalogEntriesDb(db, aTables, nTables,
      aFallbackSchema, nFallbackSchema, 1, 0, ppOut, pnOut);
}

/* As above, and every virtual table row of the fallback schema is kept. */
int doltliteSerializeCatalogEntriesKeepVirtual(
  sqlite3 *db, struct TableEntry *aTables, int nTables,
  SchemaEntry *aFallbackSchema, int nFallbackSchema, u8 **ppOut, int *pnOut
){
  return serializeCatalogEntriesDb(db, aTables, nTables,
      aFallbackSchema, nFallbackSchema, 3, 0, ppOut, pnOut);
}

int doltliteSerializeCatalogEntriesFromCatalog(
  sqlite3 *db, struct TableEntry *aTables, int nTables,
  const ProllyHash *pSource, u8 **ppOut, int *pnOut
){
  return serializeCatalogEntriesDb(db, aTables, nTables, 0, 0, 1, pSource, ppOut, pnOut);
}

int serializeCatalogPatchRoots(Btree *pBtree, u8 **ppOut, int *pnOut){
  u8 *buf = 0;
  const u8 *pEntries;
  const u8 *q;
  const u8 *pEnd;
  int nData = 0;
  int nTables = 0;
  int i, nPatched = 0;
  int rc;

  if( pBtree->bSchemaChangedTxn
   || pBtree->bMasterRootChangedTxn
   || pBtree->bCatalogDropped
   || pBtree->bForceCatalogReload
   || prollyHashIsEmpty(&pBtree->committedCatalogHash) ){
    return SQLITE_NOTFOUND;
  }

  if( pBtree->pCatalogCache
   && pBtree->nCatalogCache>0
   && prollyHashCompare(&pBtree->catalogCacheHash,
                        &pBtree->committedCatalogHash)==0 ){
    int nNeed = pBtree->nCatalogCache;
    if( pBtree->pCatalogScratch && pBtree->nCatalogScratchCap>=nNeed ){
      buf = pBtree->pCatalogScratch;
      pBtree->pCatalogScratch = 0;
      pBtree->nCatalogScratchCap = 0;
    }else{
      if( pBtree->pCatalogScratch ){
        sqlite3_free(pBtree->pCatalogScratch);
        pBtree->pCatalogScratch = 0;
        pBtree->nCatalogScratchCap = 0;
      }
      buf = sqlite3_malloc(nNeed);
      if( !buf ) return SQLITE_NOMEM;
    }
    memcpy(buf, pBtree->pCatalogCache, nNeed);
    nData = nNeed;
    if( (pBtree->pCatalogCache==pBtree->pCatalogPatchNext
         || pBtree->pCatalogCache==pBtree->pCatalogPatchPrev)
     && nData==pBtree->nCatalogPatchBuf
     && pBtree->nCatalogPatch>0
     && pBtree->nCatalogPatch==pBtree->cat.n
     && nData>=CAT_HEADER_SIZE_V5
     && buf[0]==CATALOG_FORMAT_V6
     && (int)prollyBtreeGetU32LE(buf + 1)==pBtree->nCatalogPatch ){
      int bFastOk = 1;
      nTables = pBtree->nCatalogPatch;
      putU32LE(buf + CAT_HEADER_SIZE_V3, pBtree->aMeta[BTREE_USER_VERSION]);
      putU32LE(buf + CAT_HEADER_SIZE_V3 + 4,
               pBtree->aMeta[BTREE_APPLICATION_ID]);
      for(i=0; i<nTables; i++){
        const struct BtreeCatalogPatchEntry *pe = &pBtree->aCatalogPatch[i];
        const struct TableEntry *pTE = &pBtree->cat.a[i];
        if( pTE->iTable!=pe->iTable || pTE->flags!=pe->flags ){
          bFastOk = 0;
          break;
        }
        if( pe->iTable==1 ){
          if( memcmp(buf + pe->rootOff, pTE->root.data, PROLLY_HASH_SIZE)!=0 ){
            bFastOk = 0;
            break;
          }
        }else{
          if( memcmp(buf + pe->schemaHashOff, pTE->schemaHash.data,
                     PROLLY_HASH_SIZE)!=0 ){
            bFastOk = 0;
            break;
          }
          memcpy(buf + pe->rootOff, pTE->root.data, PROLLY_HASH_SIZE);
        }
      }
      if( bFastOk ){
        pBtree->pCatalogPatchPrev = pBtree->pCatalogCache;
        pBtree->pCatalogPatchNext = buf;
        *ppOut = buf;
        *pnOut = nData;
        return SQLITE_OK;
      }
      pBtree->pCatalogPatchPrev = 0;
      pBtree->pCatalogPatchNext = 0;
      pBtree->nCatalogPatchBuf = 0;
      pBtree->nCatalogPatch = 0;
      memcpy(buf, pBtree->pCatalogCache, nData);
    }
  }else{
    rc = chunkStoreGetCatalog(pBtree->pBt->pStore, &pBtree->committedCatalogHash,
                       &buf, &nData);
    if( rc!=SQLITE_OK ){
      sqlite3_free(buf);
      return rc;
    }
  }
  if( !buf || !catalogParseHeader(buf, nData, &nTables, &pEntries)
   || nTables!=pBtree->cat.n ){
    sqlite3_free(buf);
    return SQLITE_NOTFOUND;
  }
  putU32LE(buf + CAT_HEADER_SIZE_V3, pBtree->aMeta[BTREE_USER_VERSION]);
  putU32LE(buf + CAT_HEADER_SIZE_V3 + 4, pBtree->aMeta[BTREE_APPLICATION_ID]);
  q = pEntries;
  pEnd = buf + nData;
  {
    int bCanCache = (nTables>0 && nTables<=BTREE_CATALOG_PATCH_MAX);
    for(i=0; i<nTables; i++){
      CatalogRawEntry e;
      struct TableEntry *pTE;
      if( !catalogReadEntry(&q, pEnd, &e) ){
        sqlite3_free(buf);
        return SQLITE_NOTFOUND;
      }
      pTE = findTable(pBtree, (Pgno)e.iTable);
      if( !pTE || e.flags!=pTE->flags ){
        sqlite3_free(buf);
        return SQLITE_NOTFOUND;
      }
      if( e.iTable==1 ){
        if( memcmp(e.pRoot, pTE->root.data, PROLLY_HASH_SIZE)!=0 ){
          sqlite3_free(buf);
          return SQLITE_NOTFOUND;
        }
      }else{
        memcpy(buf + (e.pRoot - (const u8*)buf), pTE->root.data,
               PROLLY_HASH_SIZE);
      }
      /* Schema hash, not table numbers, distinguishes a post-checkout baseline. */
      if( e.iTable!=1
       && memcmp(e.pSchemaHash, pTE->schemaHash.data, PROLLY_HASH_SIZE)!=0 ){
        sqlite3_free(buf);
        return SQLITE_NOTFOUND;
      }
      if( bCanCache ){
        /* The record is in name order; the patch list follows the catalog. */
        struct BtreeCatalogPatchEntry *pe =
            &pBtree->aCatalogPatch[pTE - pBtree->cat.a];
        pe->iTable = (Pgno)e.iTable;
        pe->flags = e.flags;
        pe->rootOff = (u32)(e.pRoot - (const u8*)buf);
        pe->schemaHashOff = (u32)(e.pSchemaHash - (const u8*)buf);
      }
      nPatched++;
    }
    if( q!=pEnd || nPatched!=pBtree->cat.n ){
      sqlite3_free(buf);
      return SQLITE_NOTFOUND;
    }
    if( bCanCache ){
      pBtree->pCatalogPatchPrev = pBtree->pCatalogCache;
      pBtree->pCatalogPatchNext = buf;
      pBtree->nCatalogPatchBuf = nData;
      pBtree->nCatalogPatch = nTables;
    }
  }
  *ppOut = buf;
  *pnOut = nData;
  return SQLITE_OK;
}

int serializeCatalog(Btree *pBtree, u8 **ppOut, int *pnOut){
  assert( pBtree!=0 && ppOut!=0 && pnOut!=0 );
  return doltliteSerializeCatalogEntriesForBtreeImpl(
      pBtree, pBtree->cat.a, pBtree->cat.n, 0, 0, 0, 0, ppOut, pnOut);
}

int serializeCatalogForCommit(Btree *pBtree, u8 **ppOut, int *pnOut){
  int rc;
  assert( pBtree!=0 && ppOut!=0 && pnOut!=0 );
  PROLLY_ASSERT_WRITE_TXN(pBtree);
  pBtree->eCatalogSerialize = 0;
  btreeClearCatalogAdded(pBtree);
  rc = serializeCatalogPatchRoots(pBtree, ppOut, pnOut);
  if( rc==SQLITE_OK ) return SQLITE_OK;
  if( rc!=SQLITE_NOTFOUND ) return rc;
  pBtree->eCatalogSerialize = 1;
  rc = serializeCatalogAddedObjects(pBtree, ppOut, pnOut);
  if( rc!=SQLITE_NOTFOUND ) return rc;
  if( pBtree->bMasterRootChangedTxn && !pBtree->bSchemaChangedTxn ){
    pBtree->eCatalogSerialize = 2;
    return doltliteSerializeCatalogEntriesForBtreeImpl(
        pBtree, pBtree->cat.a, pBtree->cat.n, 0, 0, 4, 0, ppOut, pnOut);
  }
  return serializeCatalog(pBtree, ppOut, pnOut);
}

#endif /* DOLTLITE_PROLLY */
