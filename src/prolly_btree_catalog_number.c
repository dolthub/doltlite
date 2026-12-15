#ifdef DOLTLITE_PROLLY

#include "prolly_btree_int.h"

/* Reload order: tables, indexes, views, then triggers. */
int schemaTypeRank(const char *zType){
  if( strcmp(zType, "table")==0 ) return 0;
  if( strcmp(zType, "index")==0 ) return 1;
  if( strcmp(zType, "view")==0 )  return 2;
  return 3;
}

/* A schema object's number and the row id of its sqlite_schema row come from
** its name, so creating or dropping one leaves every other object's number
** and row as they were. Names that land on one value take the following
** values in name order, which depends only on the set of names.
**
** Every index is numbered above every table, as code that walks a catalog in
** number order expects. Numbers stay below 2^21: a number times a page size
** is still an offset the inherited suites can form, and one catalog's numbers
** can be moved clear of another's by adding the other's largest. Past about a
** million tables, or as many indexes, the sequence simply runs on upward.
** A row id is the reload rank, then the first seven
** characters of the name packed so that rows read back in name order, then
** bits of the name's hash to separate names that share those characters. */
#define CATALOG_SLOT_BASE 0x10000
#define CATALOG_SLOT_SPAN 0xf0000
#define CATALOG_SLOT_INDEX 0x100000
#define CATALOG_ROWID_CHARS 7
#define CATALOG_ROWID_TIE_BITS 23
typedef struct CatalogSlotRef CatalogSlotRef;
struct CatalogSlotRef {
  u64 v;
  SchemaCatalogRow *pRow;
};
static int catalogSlotRefCmp(const void *a, const void *b){
  const CatalogSlotRef *ra = (const CatalogSlotRef*)a;
  const CatalogSlotRef *rb = (const CatalogSlotRef*)b;
  int c;
  if( ra->v!=rb->v ) return ra->v<rb->v ? -1 : 1;
  c = sqlite3_stricmp(ra->pRow->zName, rb->pRow->zName);
  return c ? c : strcmp(ra->pRow->zName, rb->pRow->zName);
}
static u64 catalogNameHash(const char *zName){
  u64 h = 0xcbf29ce484222325ULL;
  const unsigned char *z;
  for(z=(const unsigned char*)zName; *z; z++){
    h = (h ^ sqlite3UpperToLower[*z]) * 0x100000001b3ULL;
  }
  return h ^ (h>>32);
}
/* 42 values in the order the characters compare; 0 is the end of the name.
** An automatic index is keyed by the start of its table's name and then
** its ordinal, so a table's automatic indexes read back in order. */
static u64 catalogNameOrderKey(const char *zName){
  u64 k = 0;
  int i;
  const char *zOrdinal = 0;
  if( sqlite3_strnicmp(zName, "sqlite_autoindex_", 17)==0 ){
    const char *z = strrchr(zName + 17, '_');
    if( z && z[1] ){
      zName += 17;
      zOrdinal = z + 1;
    }
  }
  for(i=0; i<CATALOG_ROWID_CHARS; i++){
    unsigned char c;
    u64 d;
    if( zOrdinal && (i==CATALOG_ROWID_CHARS-1 || zName+1>=zOrdinal) ){
      zName = zOrdinal;
      zOrdinal = 0;
    }
    c = sqlite3UpperToLower[(unsigned char)*zName];
    if( c==0 ) d = 0;
    else if( c<'0' ) d = 1;
    else if( c<='9' ) d = 2 + (c - '0');
    else if( c<'_' ) d = 12;
    else if( c=='_' ) d = 13;
    else if( c<'a' ) d = 14;
    else if( c<='z' ) d = 15 + (c - 'a');
    else d = 41;
    k = k*42 + d;
    if( c ) zName++;
  }
  return k;
}
/* Sorts aRef[0..n) and gives each the first value at or after its own that
** no earlier entry took. */
static void catalogSlotResolve(CatalogSlotRef *aRef, int n){
  int i;
  qsort(aRef, n, sizeof(*aRef), catalogSlotRefCmp);
  for(i=1; i<n; i++){
    if( aRef[i].v<=aRef[i-1].v ) aRef[i].v = aRef[i-1].v + 1;
  }
}
int schemaCatalogAssignSlots(SchemaCatalogRow *aRows, int nRows){
  CatalogSlotRef *aRef;
  int i, n = 0;
  if( nRows<=0 ) return SQLITE_OK;
  aRef = sqlite3_malloc64((sqlite3_uint64)nRows*sizeof(*aRef));
  if( !aRef ) return SQLITE_NOMEM;
  for(i=0; i<nRows; i++){
    int rank;
    aRows[i].iSlot = 0;
    aRows[i].iCanonRowid = 0;
    if( !aRows[i].zType || !aRows[i].zName ) continue;
    rank = schemaTypeRank(aRows[i].zType);
    if( rank>1 ) continue;
    aRef[n].v = (rank==1 ? CATALOG_SLOT_INDEX : CATALOG_SLOT_BASE)
              + catalogNameHash(aRows[i].zName) % CATALOG_SLOT_SPAN;
    aRef[n++].pRow = &aRows[i];
  }
  catalogSlotResolve(aRef, n);
  for(i=0; i<n; i++) aRef[i].pRow->iSlot = (Pgno)aRef[i].v;
  n = 0;
  for(i=0; i<nRows; i++){
    if( !aRows[i].zType || !aRows[i].zName ) continue;
    aRef[n].v = ((u64)schemaTypeRank(aRows[i].zType)<<61)
              | (catalogNameOrderKey(aRows[i].zName)<<CATALOG_ROWID_TIE_BITS)
              | (catalogNameHash(aRows[i].zName)
                   & (((u64)1<<CATALOG_ROWID_TIE_BITS)-1));
    aRef[n++].pRow = &aRows[i];
  }
  catalogSlotResolve(aRef, n);
  for(i=0; i<n; i++) aRef[i].pRow->iCanonRowid = (i64)aRef[i].v;
  sqlite3_free(aRef);
  return SQLITE_OK;
}

/* Remap main's in-memory Schema tnums in place across canonical DDL commits
** instead of discarding and reparsing sqlite_master; fall back on any hazard. */
int commitPhaseTwoRemapSchemaInPlace(Btree *p, Btree *pReload){
  sqlite3 *db = p->db;
  Schema *pSchema;
  HashElem *pElem;
  u8 aSeenSmall[256];
  u8 *aSeen = aSeenSmall;
  int nMatched = 0, nReloadRoots = 0, i, bOk = 0;
  if( !db || db->nDb!=2 || db->aDb[0].pBt!=p
   || (pSchema = db->aDb[0].pSchema)==0
   || db->nSchemaLock!=0 || db->bPendingSchemaReset!=0 || db->init.busy!=0
   || db->pVcCommand!=0 || db->pDisconnect!=0 || p->bTxnCheckout
   || p->bJoinedPublish || p->bCommandTxn
   || (db->flags & (SQLITE_WriteSchema|SQLITE_ResetDatabase))!=0
   || !DbHasProperty(db, 0, DB_SchemaLoaded)
   || DbHasProperty(db, 0, DB_ResetWanted)
   || pSchema->schema_cookie!=(int)p->aMeta[BTREE_SCHEMA_VERSION]
   || pSchema->file_format!=(u8)pReload->aMeta[BTREE_FILE_FORMAT]
   || pSchema->enc!=(u8)pReload->aMeta[BTREE_TEXT_ENCODING] ){
    return 0;
  }
  if( pReload->cat.n>(int)sizeof(aSeenSmall) ){
    sqlite3BeginBenignMalloc();
    aSeen = sqlite3_malloc(pReload->cat.n);
    sqlite3EndBenignMalloc();
    if( !aSeen ) return 0;
  }
  memset(aSeen, 0, (size_t)pReload->cat.n);
  for(i=0; i<pReload->cat.n; i++){
    if( pReload->cat.a[i].iTable>=2 ) nReloadRoots++;
  }
  for(pElem=sqliteHashFirst(&pSchema->tblHash); pElem; pElem=sqliteHashNext(pElem)){
    Table *pTab = (Table*)sqliteHashData(pElem);
    TableEntry *pOld, *pNew;
    Index *pIdx;
    int idx;
    if( IsVirtual(pTab) ) goto remap_done;
    if( IsView(pTab) ){ if( pTab->tnum!=0 ) goto remap_done; continue; }
    if( pTab->tnum==1 && sqlite3_stricmp(pTab->zName, "sqlite_master")==0 ) continue;
    if( pTab->tnum<2 || (pOld = findTable(p, pTab->tnum))==0
     || pOld->iCommitTable<2 || pOld->iCanonAddColOffset==(Pgno)0xffffffffU
     || (pNew = findTable(pReload, pOld->iCommitTable))==0 ){
      goto remap_done;
    }
    idx = (int)(pNew - pReload->cat.a);
    if( aSeen[idx] ) goto remap_done;
    aSeen[idx] = 1; nMatched++;
    for(pIdx=pTab->pIndex; pIdx; pIdx=pIdx->pNext){
      if( sqlite3HashFind(&pSchema->idxHash, pIdx->zName)!=pIdx ) goto remap_done;
    }
  }
  for(pElem=sqliteHashFirst(&pSchema->idxHash); pElem; pElem=sqliteHashNext(pElem)){
    Index *pIdx = (Index*)sqliteHashData(pElem);
    TableEntry *pOld, *pNew;
    int idx;
    if( pIdx->tnum<2 || (pOld = findTable(p, pIdx->tnum))==0
     || pOld->iCommitTable<2 || (pNew = findTable(pReload, pOld->iCommitTable))==0 ){
      goto remap_done;
    }
    idx = (int)(pNew - pReload->cat.a);
    if( pIdx->pTable && !HasRowid(pIdx->pTable) && IsPrimaryKeyIndex(pIdx) ){
      if( pIdx->tnum!=pIdx->pTable->tnum || !aSeen[idx] ) goto remap_done;
    }else{
      if( aSeen[idx] ) goto remap_done;
      aSeen[idx] = 1; nMatched++;
    }
  }
  if( nMatched!=nReloadRoots ) goto remap_done;
  for(pElem=sqliteHashFirst(&pSchema->idxHash); pElem; pElem=sqliteHashNext(pElem)){
    Index *pIdx = (Index*)sqliteHashData(pElem);
    pIdx->tnum = findTable(p, pIdx->tnum)->iCommitTable;
  }
  for(pElem=sqliteHashFirst(&pSchema->tblHash); pElem; pElem=sqliteHashNext(pElem)){
    Table *pTab = (Table*)sqliteHashData(pElem);
    if( IsOrdinaryTable(pTab) && pTab->tnum>=2 ){
      TableEntry *pOld = findTable(p, pTab->tnum);
      pTab->tnum = pOld->iCommitTable;
      if( pOld->iCanonAddColOffset ) pTab->u.tab.addColOffset = (int)pOld->iCanonAddColOffset;
    }
  }
  pSchema->schema_cookie = (int)pReload->aMeta[BTREE_SCHEMA_VERSION];
  pSchema->iGeneration++;
  db->mDbFlags &= ~(DBFLAG_SchemaChange|DBFLAG_SchemaKnownOk);
  bOk = 1;
remap_done:
  if( aSeen!=aSeenSmall ) sqlite3_free(aSeen);
  return bOk;
}

#endif
