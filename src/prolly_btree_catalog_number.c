#ifdef DOLTLITE_PROLLY

#include "prolly_btree_int.h"
#include "prolly_diff.h"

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
** Only an object with a tree of its own takes a number: not a virtual table,
** nor the automatic index of a WITHOUT ROWID table's key, which is the table.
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
    if( rank>1 || aRows[i].bNoNumber ) continue;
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

/* One schema object a transaction added. */
typedef struct CatalogAdd CatalogAdd;
struct CatalogAdd {
  char *zType, *zName, *zTblName, *zSql;
  char *zCanon;
  Pgno oldPg;
  Pgno newPg;
  i64 iRowid;
  struct TableEntry *pTE;
  ProllyHash hSchema;
  Pgno iAddColOffset;
  u8 bWritten;
};
#define CATALOG_ADD_MAX 32

struct CatalogAdded {
  char *zName;
  Pgno oldPg;
  Pgno newPg;
  Pgno iAddColOffset;
  u8 bTable;
};

void btreeClearCatalogAdded(Btree *p){
  int i;
  p->bCatalogAddedCookieSum = 0;
  for(i=0; i<p->nCatalogAdded; i++) sqlite3_free(p->aCatalogAdded[i].zName);
  sqlite3_free(p->aCatalogAdded);
  p->aCatalogAdded = 0;
  p->nCatalogAdded = 0;
}

/* The catalog entry of the record's i-th entry. The last record written
** left where each one was, which the objects it added moved by a place. */
static struct TableEntry *catalogHintFind(Btree *p, int i, Pgno iTable){
  if( i<p->nCatalogHint ){
    int h = p->aCatalogHint[i], d;
    for(d=-2; d<=2; d++){
      if( h+d>=0 && h+d<p->cat.n && p->cat.a[h+d].iTable==iTable ){
        return &p->cat.a[h+d];
      }
    }
  }
  return findTable(p, iTable);
}

/* Keeps what the commit needs to adopt the record in place, and takes the
** names from aAdd. */
static int catalogAddedRemember(
  Btree *p, CatalogAdd *aAdd, int nAdd, const struct TableEntry *pMaster
){
  int i;
  btreeClearCatalogAdded(p);
  p->catalogAddedMaster = pMaster->root;
  p->catalogAddedMasterSchema = pMaster->schemaHash;
  p->aCatalogAdded = sqlite3_malloc64(sizeof(struct CatalogAdded)*(u64)nAdd);
  if( !p->aCatalogAdded ) return SQLITE_NOMEM;
  for(i=0; i<nAdd; i++){
    struct CatalogAdded *pA;
    int bTable = strcmp(aAdd[i].zType, "table")==0;
    if( !aAdd[i].pTE ) continue;
    if( bTable && (!aAdd[i].pTE->zName
                   || strcmp(aAdd[i].pTE->zName, aAdd[i].zName)!=0) ){
      char *z = sqlite3_mprintf("%s", aAdd[i].zName);
      if( !z ){
        btreeClearCatalogAdded(p);
        return SQLITE_NOMEM;
      }
      sqlite3_free(aAdd[i].pTE->zName);
      aAdd[i].pTE->zName = z;
    }
    pA = &p->aCatalogAdded[p->nCatalogAdded++];
    pA->zName = aAdd[i].zName;
    aAdd[i].zName = 0;
    pA->oldPg = aAdd[i].oldPg;
    pA->newPg = aAdd[i].newPg;
    pA->iAddColOffset = aAdd[i].iAddColOffset;
    pA->bTable = (u8)bTable;
  }
  return SQLITE_OK;
}

static void catalogAddFree(CatalogAdd *a, int n){
  int i;
  for(i=0; i<n; i++){
    sqlite3_free(a[i].zType);
    sqlite3_free(a[i].zName);
    sqlite3_free(a[i].zTblName);
    sqlite3_free(a[i].zSql);
    sqlite3_free(a[i].zCanon);
  }
}

static int catalogAddRead(CatalogAdd *p, const u8 *pVal, int nVal){
  DoltliteRecordInfo ri = {0};
  int rc;
  doltliteParseRecord(pVal, nVal, &ri);
  if( ri.nField<5 ){
    rc = SQLITE_NOTFOUND;
  }else{
    rc = dlRecordTextField(pVal, nVal, &ri, 0, &p->zType);
    if( rc==SQLITE_OK ) rc = dlRecordTextField(pVal, nVal, &ri, 1, &p->zName);
    if( rc==SQLITE_OK ) rc = dlRecordTextField(pVal, nVal, &ri, 2, &p->zTblName);
    if( rc==SQLITE_OK ) p->oldPg = (Pgno)dlRecordIntField(pVal, nVal, &ri, 3);
    if( rc==SQLITE_OK ) rc = dlRecordTextField(pVal, nVal, &ri, 4, &p->zSql);
  }
  doltliteRecordInfoClear(&ri);
  return rc;
}

static int catalogRawCmp(const u8 *a, int na, const char *z){
  int nz = z ? (int)strlen(z) : 0;
  int c = memcmp(a, z, na<nz ? na : nz);
  return c ? c : na - nz;
}

/* Whether the stored entry e sorts before the entry of added object p. */
static int catalogEntryBeforeAdd(const CatalogRawEntry *e, const CatalogAdd *p){
  int c = catalogRawCmp(e->pType, e->nType, p->zType);
  if( c==0 ) c = catalogRawCmp(e->pTbl, e->nTbl, p->zTblName);
  if( c==0 ) c = catalogRawCmp(e->pName, e->nName, p->zName);
  return c<0;
}

static int catalogAddCmp(const void *a, const void *b){
  const CatalogAdd *pa = (const CatalogAdd*)a;
  const CatalogAdd *pb = (const CatalogAdd*)b;
  int c = strcmp(pa->zType, pb->zType);
  if( c==0 ) c = strcmp(pa->zTblName, pb->zTblName);
  return c ? c : strcmp(pa->zName, pb->zName);
}

static u64 catalogWrittenCookie(const u8 *pStart, const u8 *pEnd){
  CatalogRawEntry e;
  const u8 *q = pStart;
  catalogReadEntry(&q, pEnd, &e);
  return catalogEntryCookie(pStart, &e);
}

static u8 *catalogAddWrite(u8 *q, const CatalogAdd *p, u64 iIdent){
  int nType = (int)strlen(p->zType), nName = (int)strlen(p->zName);
  int nTbl = (int)strlen(p->zTblName), j;
  PROLLY_PUT_U32(q, p->newPg); q += 4;
  *q++ = p->pTE->flags;
  memcpy(q, p->pTE->root.data, PROLLY_HASH_SIZE); q += PROLLY_HASH_SIZE;
  memcpy(q, p->hSchema.data, PROLLY_HASH_SIZE); q += PROLLY_HASH_SIZE;
  for(j=0; j<CAT_ENTRY_IDENT_SIZE; j++) *q++ = (u8)(iIdent>>(8*j));
  PROLLY_PUT_U16(q, (u16)nType); q += 2;
  PROLLY_PUT_U16(q, (u16)nName); q += 2;
  PROLLY_PUT_U16(q, (u16)nTbl); q += 2;
  memcpy(q, p->zType, nType); q += nType;
  memcpy(q, p->zName, nName); q += nName;
  memcpy(q, p->zTblName, nTbl); q += nTbl;
  return q;
}

/* Gives each added object its number and row id. Tables come first, so an
** automatic index finds the table it belongs to. */
static int catalogAddAssign(
  Btree *pBtree, CatalogAdd *aAdd, int nAdd, int *pnEntry
){
  const u8 *q, *pEnd = pBtree->pCatalogCache + pBtree->nCatalogCache;
  int nOld = 0, nEntry = 0, i, j, rc = SQLITE_OK;
  catalogParseHeader(pBtree->pCatalogCache, pBtree->nCatalogCache, &nOld, &q);
  for(i=0; rc==SQLITE_OK && i<nAdd; i++){
    CatalogAdd *p = &aAdd[i];
    int rank;
    if( !p->zType || !p->zName || !p->zTblName
     || strlen(p->zName)>0xffff || strlen(p->zTblName)>0xffff
     || (rank = schemaTypeRank(p->zType))>1
     || (rank==0 && strcmp(p->zType, "table")!=0) ){
      rc = SQLITE_NOTFOUND;
      break;
    }
    p->iRowid = (i64)(((u64)rank<<61)
        | (catalogNameOrderKey(p->zName)<<CATALOG_ROWID_TIE_BITS)
        | (catalogNameHash(p->zName) & (((u64)1<<CATALOG_ROWID_TIE_BITS)-1)));
    p->pTE = findTable(pBtree, p->oldPg);
    if( rank==1 && schemaNameIsInternalAutoindex(p->zName) ){
      for(j=0; j<nAdd; j++){
        if( aAdd[j].zType && strcmp(aAdd[j].zType, "table")==0
         && aAdd[j].zName && sqlite3_stricmp(aAdd[j].zName, p->zTblName)==0 ){
          break;
        }
      }
      if( j==nAdd ){ rc = SQLITE_NOTFOUND; break; }
      if( aAdd[j].oldPg==p->oldPg || !p->pTE ){
        if( p->zSql && p->zSql[0] ){ rc = SQLITE_NOTFOUND; break; }
        p->pTE = 0;
        p->oldPg = 0;
        p->newPg = (Pgno)(j + 1);
        continue;
      }
    }
    if( !p->pTE || p->oldPg<=1 || !p->zSql || !p->zSql[0]
     || sqlite3_strnicmp(p->zSql, "CREATE VIRTUAL TABLE ", 21)==0 ){
      rc = SQLITE_NOTFOUND;
      break;
    }
    p->newPg = (Pgno)((rank==1 ? CATALOG_SLOT_INDEX : CATALOG_SLOT_BASE)
                      + catalogNameHash(p->zName) % CATALOG_SLOT_SPAN);
    if( findTable(pBtree, p->newPg) ) rc = SQLITE_NOTFOUND;
    nEntry++;
  }
  for(i=0; rc==SQLITE_OK && i<nAdd; i++){
    if( !aAdd[i].pTE ) aAdd[i].newPg = aAdd[aAdd[i].newPg - 1].newPg;
  }
  for(i=0; rc==SQLITE_OK && i<nAdd; i++){
    for(j=0; j<i; j++){
      if( aAdd[i].iRowid==aAdd[j].iRowid
       || (aAdd[i].pTE && aAdd[j].pTE && aAdd[i].newPg==aAdd[j].newPg) ){
        rc = SQLITE_NOTFOUND;
      }
    }
  }
  if( rc==SQLITE_OK && nOld+nEntry!=pBtree->cat.n ) rc = SQLITE_NOTFOUND;
  /* An index needs its table: the whole-schema path drops one without. */
  for(i=0; rc==SQLITE_OK && i<nAdd; i++){
    int nTbl = (int)strlen(aAdd[i].zTblName);
    if( strcmp(aAdd[i].zType, "index")!=0 ) continue;
    for(j=0; j<nAdd; j++){
      if( strcmp(aAdd[j].zType, "table")==0
       && sqlite3_stricmp(aAdd[j].zName, aAdd[i].zTblName)==0 ) break;
    }
    if( j<nAdd ) continue;
    catalogParseHeader(pBtree->pCatalogCache, pBtree->nCatalogCache, &nOld, &q);
    for(j=0; j<nOld; j++){
      CatalogRawEntry e;
      catalogReadEntry(&q, pEnd, &e);
      if( e.nType==5 && memcmp(e.pType, "table", 5)==0 && e.nName==nTbl
       && sqlite3_strnicmp((const char*)e.pName, aAdd[i].zTblName, nTbl)==0 ){
        break;
      }
    }
    if( j==nOld ) rc = SQLITE_NOTFOUND;
  }
  *pnEntry = nEntry;
  return rc;
}

static int catalogAddSchemaRows(
  Btree *pBtree, CatalogAdd *aAdd, int nAdd, struct TableEntry *pMaster,
  int *pnBuf
){
  sqlite3 *db = pBtree->db;
  ProllyMutMap mm;
  int nBuf = pBtree->nCatalogCache, i;
  int rc = prollyMutMapInit(&mm, 1);
  if( rc!=SQLITE_OK ) return rc;
  for(i=0; rc==SQLITE_OK && i<nAdd; i++){
    CatalogAdd *p = &aAdd[i];
    const char *zUse = p->zSql;
    u8 *pRec;
    int nRec = 0;
    if( p->pTE ){
      prollyHashCompute((const u8*)p->zSql, (int)strlen(p->zSql), &p->hSchema);
      if( prollyHashIsEmpty(&p->pTE->schemaHash) || !p->pTE->zName
       || strcmp(p->pTE->zName, p->zName)!=0
       || prollyHashCompare(&p->hSchema, &p->pTE->schemaHash)!=0 ){
        p->zCanon = doltliteCanonicalizeSchemaSql(p->zSql, p->zName);
        if( !p->zCanon ){ rc = SQLITE_NOMEM; break; }
        prollyHashCompute((const u8*)p->zCanon, (int)strlen(p->zCanon),
                          &p->hSchema);
        zUse = p->zCanon;
        if( strcmp(p->zType, "table")==0 && strcmp(p->zCanon, p->zSql)!=0 ){
          Schema *pSc = db->nDb>=1 ? db->aDb[0].pSchema : 0;
          Table *pTab = pSc
              ? (Table*)sqlite3HashFind(&pSc->tblHash, p->zName) : 0;
          int nSql = (int)strlen(p->zSql), nNew = (int)strlen(p->zCanon);
          p->iAddColOffset = (Pgno)0xffffffffU;
          if( pTab && IsOrdinaryTable(pTab) && pTab->tnum==p->oldPg
           && nSql>0 && pTab->u.tab.addColOffset==nSql-1
           && p->zSql[nSql-1]==')' && nNew>1 && p->zCanon[nNew-1]==')' ){
            p->iAddColOffset = (Pgno)(nNew - 1);
          }
        }
      }
      nBuf += CAT_ENTRY_FIXED_SIZE + (int)strlen(p->zType)
            + (int)strlen(p->zName) + (int)strlen(p->zTblName);
    }
    pRec = buildSchemaCatalogRecord(p->zType, p->zName, p->zTblName,
                                    p->newPg, zUse, &nRec);
    if( !pRec ){ rc = SQLITE_NOMEM; break; }
    rc = prollyMutMapInsert(&mm, 0, 0, p->iRowid, pRec, nRec);
    sqlite3_free(pRec);
  }
  if( rc==SQLITE_OK ) rc = applyMutMapToTableRoot(pBtree->pBt, pMaster, &mm);
  prollyMutMapFree(&mm);
  *pnBuf = nBuf;
  return rc;
}

/* Whether the catalog holds the entry as the record describes it: a table
** under that name, or not a table. A commit that changed no schema can
** write an entry's type and name anew and leave the catalog as it was. */
static int catalogEntryNamedAs(
  const struct TableEntry *pTE, const CatalogRawEntry *e
){
  if( e->nType!=5 || memcmp(e->pType, "table", 5)!=0 ) return pTE->zName==0;
  return pTE->zName && (int)strlen(pTE->zName)==e->nName
      && memcmp(pTE->zName, e->pName, e->nName)==0;
}

/* The commit record for a transaction whose only schema change is new tables
** and indexes: the committed record and schema table with those objects
** added, each under the number and row id its name gives it. SQLITE_NOTFOUND
** when the transaction did anything else, or a name lands on a number or row
** id already in use, which can move another object; the caller then builds
** the record from the whole schema. Both give the same bytes, provided the
** committed record was itself numbered from names: one committed with its
** numbers preserved, after an edit through writable_schema, need not be. */
static int catalogAddedObjects(Btree *pBtree, u8 **ppOut, int *pnOut){
  sqlite3 *db = pBtree->db;
  BtShared *pBt = pBtree->pBt;
  CatalogAdd aAdd[CATALOG_ADD_MAX];
  ProllyDiffIter it;
  ProllyDiffChange *pChange = 0;
  ProllyCursor cur;
  struct TableEntry master, *pLiveMaster;
  const u8 *q, *pEnd;
  u8 *buf = 0, *w;
  int nAdd = 0, nEntry = 0, nOld = 0, nBuf, i, j, rc, bIter = 0;
  int *aHint = 0, nHint = 0;
  u64 cookieSum = pBtree->catalogCookieSum;

  if( !pBtree->bSchemaChangedTxn || pBtree->bCatalogDropped
   || pBtree->bForceCatalogReload || pBtree->bTxnCheckout
   || pBtree->bCommandTxn || pBtree->bJoinedPublish
   || !pBt->inCatalogSerialize || !db || db->init.busy
   || (db->flags & SQLITE_WriteSchema)!=0
   || prollyHashIsEmpty(&pBtree->committedCatalogHash)
   || !pBtree->pCatalogCache
   || prollyHashCompare(&pBtree->canonCatalogHash,
                        &pBtree->committedCatalogHash)!=0
   || prollyHashCompare(&pBtree->catalogCacheHash,
                        &pBtree->committedCatalogHash)!=0
   || !catalogParseHeader(pBtree->pCatalogCache, pBtree->nCatalogCache,
                          &nOld, &q)
   || (pLiveMaster = findTable(pBtree, 1))==0 ){
    return SQLITE_NOTFOUND;
  }
  pEnd = pBtree->pCatalogCache + pBtree->nCatalogCache;
  memset(aAdd, 0, sizeof(aAdd));
  memset(&master, 0, sizeof(master));
  for(i=0; i<nOld; i++){
    CatalogRawEntry e;
    if( !catalogReadEntry(&q, pEnd, &e) ) return SQLITE_NOTFOUND;
    if( e.iTable==1 ){
      master.iTable = 1;
      master.flags = e.flags;
      memcpy(master.root.data, e.pRoot, PROLLY_HASH_SIZE);
      memcpy(master.schemaHash.data, e.pSchemaHash, PROLLY_HASH_SIZE);
    }
  }
  if( master.iTable!=1 || master.flags!=pLiveMaster->flags ) return SQLITE_NOTFOUND;

  rc = prollyDiffIterOpen(&it, pBt->pStore, &pBt->cache, &master.root,
                          &pLiveMaster->root, master.flags, master.flags);
  if( rc!=SQLITE_OK ) return rc;
  bIter = 1;
  while( (rc = prollyDiffIterStep(&it, &pChange))==SQLITE_ROW ){
    if( pChange->type!=PROLLY_DIFF_ADD || nAdd==CATALOG_ADD_MAX ){
      rc = SQLITE_NOTFOUND;
      break;
    }
    rc = catalogAddRead(&aAdd[nAdd++], pChange->pNewVal, pChange->nNewVal);
    if( rc!=SQLITE_OK ) break;
  }
  if( rc==SQLITE_DONE ) rc = nAdd ? SQLITE_OK : SQLITE_NOTFOUND;
  prollyDiffIterClose(&it);
  bIter = 0;

  if( rc==SQLITE_OK ) rc = catalogAddAssign(pBtree, aAdd, nAdd, &nEntry);
  if( rc!=SQLITE_OK ) goto added_done;

  prollyCursorInit(&cur, pBt->pStore, &pBt->cache, &master.root, master.flags);
  for(i=0; rc==SQLITE_OK && i<nAdd; i++){
    int res = 1;
    rc = prollyCursorSeekInt(&cur, aAdd[i].iRowid, &res);
    if( rc==SQLITE_OK && res==0 ) rc = SQLITE_NOTFOUND;
  }
  prollyCursorClose(&cur);
  if( rc!=SQLITE_OK ) goto added_done;

  rc = catalogAddSchemaRows(pBtree, aAdd, nAdd, &master, &nBuf);
  if( rc==SQLITE_OK && (buf = sqlite3_malloc(nBuf))==0 ) rc = SQLITE_NOMEM;
  if( rc!=SQLITE_OK ) goto added_done;

  qsort(aAdd, nAdd, sizeof(aAdd[0]), catalogAddCmp);
  for(i=0; i<nAdd; i++){
    if( aAdd[i].pTE && aAdd[i].pTE->iIdent==0
     && strcmp(aAdd[i].zType, "table")==0 ){
      aAdd[i].pTE->iIdent = catalogMintIdent(pBtree->cat.a, pBtree->cat.n,
                                             aAdd[i].zName);
    }
  }
  catalogParseHeader(pBtree->pCatalogCache, pBtree->nCatalogCache, &nOld, &q);
  sqlite3BeginBenignMalloc();
  aHint = sqlite3_malloc64(sizeof(int)*(u64)(nOld + nEntry));
  sqlite3EndBenignMalloc();
  memcpy(buf, pBtree->pCatalogCache, CAT_HEADER_SIZE_V5);
  PROLLY_PUT_U32(buf + 1, (u32)(nOld + nEntry));
  PROLLY_PUT_U32(buf + CAT_HEADER_SIZE_V3, pBtree->aMeta[BTREE_USER_VERSION]);
  PROLLY_PUT_U32(buf + CAT_HEADER_SIZE_V3 + 4,
                 pBtree->aMeta[BTREE_APPLICATION_ID]);
  w = buf + CAT_HEADER_SIZE_V5;
  for(i=0; i<=nOld && rc==SQLITE_OK; i++){
    CatalogRawEntry e;
    const u8 *pStart = q;
    struct TableEntry *pTE = 0;
    if( i<nOld ){
      catalogReadEntry(&q, pEnd, &e);
      pTE = catalogHintFind(pBtree, i, (Pgno)e.iTable);
      if( !pTE || pTE->flags!=e.flags
       || (e.iTable!=1 && memcmp(e.pSchemaHash, pTE->schemaHash.data,
                                 PROLLY_HASH_SIZE)!=0)
       || (e.iTable>1 && (pTE->iIdent!=e.iIdent
                          || !catalogEntryNamedAs(pTE, &e))) ){
        rc = SQLITE_NOTFOUND;
        break;
      }
    }
    for(j=0; j<nAdd; j++){
      CatalogAdd *p = &aAdd[j];
      const u8 *pNew = w;
      if( !p->pTE || p->bWritten ) continue;
      if( i<nOld && catalogEntryBeforeAdd(&e, p) ) break;
      w = catalogAddWrite(w, p, p->pTE->iIdent);
      p->bWritten = 1;
      cookieSum += catalogWrittenCookie(pNew, w);
      if( aHint ) aHint[nHint++] = (int)(p->pTE - pBtree->cat.a);
    }
    if( i<nOld ){
      const u8 *pRoot = e.iTable==1 ? master.root.data : pTE->root.data;
      if( aHint ) aHint[nHint++] = (int)(pTE - pBtree->cat.a);
      memcpy(w, pStart, q - pStart);
      memcpy(w + (e.pRoot - pStart), pRoot, PROLLY_HASH_SIZE);
      if( e.iTable<=1 && memcmp(e.pRoot, pRoot, PROLLY_HASH_SIZE)!=0 ){
        cookieSum -= catalogEntryCookie(pStart, &e);
        cookieSum += catalogWrittenCookie(w, w + (q - pStart));
      }
      w += q - pStart;
    }
  }
  if( rc==SQLITE_OK && (q!=pEnd || (int)(w - buf)!=nBuf) ) rc = SQLITE_NOTFOUND;
  if( rc==SQLITE_OK ) rc = catalogAddedRemember(pBtree, aAdd, nAdd, &master);
  if( rc!=SQLITE_OK ) goto added_done;
  sqlite3_free(pBtree->aCatalogHint);
  pBtree->aCatalogHint = aHint;
  pBtree->nCatalogHint = nHint;
  aHint = 0;
  pBtree->catalogAddedCookieSum = cookieSum;
  pBtree->bCatalogAddedCookieSum = prollyHashCompare(
      &pBtree->catalogCookieSumHash, &pBtree->committedCatalogHash)==0;

  for(i=0; i<pBtree->cat.n; i++){
    pBtree->cat.a[i].iCommitTable = pBtree->cat.a[i].iTable;
  }
  for(i=0; i<nAdd; i++){
    CatalogAdd *p = &aAdd[i];
    if( !p->pTE ) continue;
    p->pTE->iCommitTable = p->newPg;
    p->pTE->schemaHash = p->hSchema;
    p->pTE->iCanonAddColOffset = p->iAddColOffset;
  }
  pBtree->pCatalogPatchPrev = 0;
  pBtree->pCatalogPatchNext = 0;
  pBtree->nCatalogPatchBuf = 0;
  pBtree->nCatalogPatch = 0;
  *ppOut = buf;
  *pnOut = nBuf;
  buf = 0;

added_done:
  if( bIter ) prollyDiffIterClose(&it);
  sqlite3_free(aHint);
  sqlite3_free(buf);
  catalogAddFree(aAdd, nAdd);
  return rc;
}

int serializeCatalogAddedObjects(Btree *pBtree, u8 **ppOut, int *pnOut){
  int rc = catalogAddedObjects(pBtree, ppOut, pnOut);
#ifdef DOLTLITE_PROLLY_CHECK
  if( rc==SQLITE_OK ){
    u8 *pFull = 0;
    int nFull = 0;
    sqlite3BeginBenignMalloc();
    if( serializeCatalog(pBtree, &pFull, &nFull)==SQLITE_OK
     && (nFull!=*pnOut || memcmp(pFull, *ppOut, nFull)!=0) ){
      fprintf(stderr, "doltlite: catalog record for added objects differs "
                      "from the one built from the whole schema\n");
      abort();
    }
    sqlite3EndBenignMalloc();
    sqlite3_free(pFull);
  }
#endif
  return rc;
}

/* The main Schema, when its numbers can be changed where they are. */
static Schema *schemaRemappable(Btree *p, u8 fileFormat, u8 enc){
  sqlite3 *db = p->db;
  Schema *pSchema;
  if( !db || db->nDb!=2 || db->aDb[0].pBt!=p
   || (pSchema = db->aDb[0].pSchema)==0
   || db->nSchemaLock!=0 || db->bPendingSchemaReset!=0 || db->init.busy!=0
   || db->pVcCommand!=0 || db->pDisconnect!=0 || p->bTxnCheckout
   || p->bJoinedPublish || p->bCommandTxn
   || (db->flags & (SQLITE_WriteSchema|SQLITE_ResetDatabase))!=0
   || !DbHasProperty(db, 0, DB_SchemaLoaded)
   || DbHasProperty(db, 0, DB_ResetWanted)
   || pSchema->schema_cookie!=(int)p->aMeta[BTREE_SCHEMA_VERSION]
   || pSchema->file_format!=fileFormat || pSchema->enc!=enc ){
    return 0;
  }
  return pSchema;
}

static Index *catalogAddedPkIndex(Table *pTab, Pgno pg){
  Index *pPk = HasRowid(pTab) ? 0 : sqlite3PrimaryKeyIndex(pTab);
  return pPk && pPk->tnum==pg ? pPk : 0;
}

/* Gives the added objects their committed numbers in the parsed schema, the
** only ones whose numbers the commit changed. False, with nothing changed,
** when the schema has to be read again. */
int catalogAddedRemapSchema(Btree *p, u32 cookie){
  Schema *pSchema = schemaRemappable(p, 4, SQLITE_UTF8);
  int pass, i;
  if( !pSchema ) return 0;
  for(pass=0; pass<2; pass++){
    for(i=0; i<p->nCatalogAdded; i++){
      struct CatalogAdded *pA = &p->aCatalogAdded[i];
      if( pA->bTable ){
        Table *pTab = (Table*)sqlite3HashFind(&pSchema->tblHash, pA->zName);
        Index *pPk;
        if( pass==0 ){
          if( !pTab || !IsOrdinaryTable(pTab) || pTab->tnum!=pA->oldPg
           || pA->iAddColOffset==(Pgno)0xffffffffU ){
            return 0;
          }
          continue;
        }
        pPk = catalogAddedPkIndex(pTab, pA->oldPg);
        if( pPk ) pPk->tnum = pA->newPg;
        pTab->tnum = pA->newPg;
        if( pA->iAddColOffset ) pTab->u.tab.addColOffset = (int)pA->iAddColOffset;
      }else{
        Index *pIdx = (Index*)sqlite3HashFind(&pSchema->idxHash, pA->zName);
        if( pass==0 ){
          if( !pIdx || pIdx->tnum!=pA->oldPg ) return 0;
          continue;
        }
        pIdx->tnum = pA->newPg;
      }
    }
  }
  pSchema->schema_cookie = (int)cookie;
  pSchema->iGeneration++;
  p->db->mDbFlags &= ~(DBFLAG_SchemaChange|DBFLAG_SchemaKnownOk);
  return 1;
}

/* The entry as loading the record would leave it. */
static void catalogEntryReloaded(struct TableEntry *pTE, Pgno iTable, u8 bTable){
  struct TableEntry te;
  memset(&te, 0, sizeof(te));
  te.iTable = te.iCommitTable = iTable;
  te.flags = pTE->flags;
  te.iIdent = pTE->iIdent;
  te.root = pTE->root;
  te.schemaHash = pTE->schemaHash;
  te.tableRootKnown = 1;
  te.isTableRoot = bTable;
  if( bTable ){
    te.zName = pTE->zName;
  }else{
    sqlite3_free(pTE->zName);
  }
  tableEntryFreePending(pTE);
  *pTE = te;
}

/* Moves each added object's entry to its committed number, and gives the
** schema table the root the record has for it. */
void catalogAddedRenumber(Btree *p){
  Catalog *cat = &p->cat;
  struct TableEntry *pMaster = catFind(cat, 1);
  int i;
  if( pMaster ){
    pMaster->root = p->catalogAddedMaster;
    pMaster->schemaHash = p->catalogAddedMasterSchema;
    catalogEntryReloaded(pMaster, 1, 0);
  }
  for(i=0; i<p->nCatalogAdded; i++){
    struct CatalogAdded *pA = &p->aCatalogAdded[i];
    struct TableEntry *pTE = catFind(cat, pA->oldPg), te;
    int iOld, lo = 0, hi = cat->n - 1;
    if( !pTE ) continue;
    te = *pTE;
    iOld = (int)(pTE - cat->a);
    memmove(pTE, pTE+1, (size_t)(cat->n-1-iOld)*sizeof(te));
    while( lo<hi ){
      int mid = lo + (hi - lo)/2;
      if( cat->a[mid].iTable<pA->newPg ) lo = mid + 1; else hi = mid;
    }
    memmove(&cat->a[lo+1], &cat->a[lo], (size_t)(cat->n-1-lo)*sizeof(te));
    cat->a[lo] = te;
    catalogEntryReloaded(&cat->a[lo], pA->newPg, pA->bTable);
  }
  cat->iNextTable = cat->n>0 && cat->a[cat->n-1].iTable>=1
      ? cat->a[cat->n-1].iTable + 1 : 2;
  btreeClearCatalogAdded(p);
}

#ifdef DOLTLITE_PROLLY_CHECK
void catalogAddedAdoptCheck(Btree *p, const u8 *pRec, int nRec, int bSchema){
  Btree tmp;
  const char *zWhat = "count or meta values";
  int i, bOk;
  memset(&tmp, 0, sizeof(tmp));
  memcpy(tmp.aMeta, p->aMeta, sizeof(tmp.aMeta));
  sqlite3BeginBenignMalloc();
  bOk = deserializeCatalog(&tmp, pRec, nRec)!=SQLITE_OK;
  sqlite3EndBenignMalloc();
  if( bOk ) return;
  bOk = tmp.cat.n==p->cat.n && tmp.cat.iNextTable==p->cat.iNextTable
     && memcmp(tmp.aMeta, p->aMeta, sizeof(tmp.aMeta))==0;
  for(i=0; bOk && i<tmp.cat.n; i++){
    struct TableEntry *a = &tmp.cat.a[i], *b = &p->cat.a[i];
    zWhat = "an entry";
    bOk = a->iTable==b->iTable && a->flags==b->flags && a->iIdent==b->iIdent
       && prollyHashCompare(&a->root, &b->root)==0
       && prollyHashCompare(&a->schemaHash, &b->schemaHash)==0
       && a->isTableRoot==b->isTableRoot && b->tableRootKnown
       && (a->zName==0)==(b->zName==0)
       && (a->zName==0 || strcmp(a->zName, b->zName)==0);
  }
  if( bOk && bSchema ){
    Schema *pSchema = p->db->aDb[0].pSchema;
    HashElem *pE;
    zWhat = "a number in the parsed schema";
    for(pE=sqliteHashFirst(&pSchema->tblHash); bOk && pE; pE=sqliteHashNext(pE)){
      Table *pTab = (Table*)sqliteHashData(pE);
      bOk = !IsOrdinaryTable(pTab) || pTab->tnum<2 || findTable(p, pTab->tnum)!=0;
    }
    for(pE=sqliteHashFirst(&pSchema->idxHash); bOk && pE; pE=sqliteHashNext(pE)){
      Index *pIdx = (Index*)sqliteHashData(pE);
      bOk = pIdx->tnum<2 || findTable(p, pIdx->tnum)!=0;
    }
  }
  catFree(&tmp.cat);
  if( !bOk ){
    fprintf(stderr, "doltlite: catalog adopted in place differs from the one "
                    "loaded from its record: %s\n", zWhat);
    abort();
  }
}
#endif

/* Remap main's in-memory Schema tnums in place across canonical DDL commits
** instead of discarding and reparsing sqlite_master; fall back on any hazard. */
int commitPhaseTwoRemapSchemaInPlace(Btree *p, Btree *pReload){
  sqlite3 *db = p->db;
  Schema *pSchema = schemaRemappable(p, (u8)pReload->aMeta[BTREE_FILE_FORMAT],
                                     (u8)pReload->aMeta[BTREE_TEXT_ENCODING]);
  HashElem *pElem;
  u8 aSeenSmall[256];
  u8 *aSeen = aSeenSmall;
  int nMatched = 0, nReloadRoots = 0, i, bOk = 0;
  if( !pSchema ) return 0;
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
