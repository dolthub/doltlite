#ifdef DOLTLITE_PROLLY

#include "prolly_btree_int.h"

u32 prollyBtreeGetU32LE(const u8 *p){
  return ((u32)p[0]) | ((u32)p[1]<<8) | ((u32)p[2]<<16) | ((u32)p[3]<<24);
}

static void putU32LE(u8 *p, u32 v){
  p[0] = (u8)v;
  p[1] = (u8)(v>>8);
  p[2] = (u8)(v>>16);
  p[3] = (u8)(v>>24);
}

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

void catRemove(Catalog *cat, Pgno iTable){
  int i;
  assert( cat!=0 );
  for(i=0; i<cat->n; i++){
    if( cat->a[i].iTable==iTable ){
      sqlite3_free(cat->a[i].zName);
      if( cat->a[i].pPending ){
        ProllyMutMap *pMap = (ProllyMutMap*)cat->a[i].pPending;
        prollyMutMapFree(pMap);
        sqlite3_free(pMap);
        cat->a[i].pPending = 0;
      }
      if( i<cat->n-1 ){
        memmove(&cat->a[i], &cat->a[i+1],
                (cat->n-i-1)*(int)sizeof(struct TableEntry));
      }
      cat->n--;
#ifndef NDEBUG
      for(i=1; i<cat->n; i++){
        assert( cat->a[i-1].iTable < cat->a[i].iTable );
      }
#endif
      return;
    }
  }
}

void catFree(Catalog *cat){
  int k;
  assert( cat!=0 );
  for(k=0; k<cat->n; k++){
    sqlite3_free(cat->a[k].zName);
    if( cat->a[k].pPending ){
      ProllyMutMap *pMap = (ProllyMutMap*)cat->a[k].pPending;
      prollyMutMapFree(pMap);
      sqlite3_free(pMap);
      cat->a[k].pPending = 0;
    }
  }
  sqlite3_free(cat->a);
  cat->a = 0;
  cat->n = 0;
  cat->nAlloc = 0;
}

void invalidateSchema(Btree *pBtree){
  assert( pBtree!=0 );
  if( pBtree->db && pBtree->db->nSchemaLock>0 ) return;
  if( pBtree->pSchema && pBtree->xFreeSchema ){
    pBtree->xFreeSchema(pBtree->pSchema);
  }
}

void resetConnectionSchema(Btree *pBtree){
  assert( pBtree!=0 );
  if( pBtree->db ){
    sqlite3ExpirePreparedStatements(pBtree->db, 0);
    sqlite3ResetAllSchemasOfConnection(pBtree->db);
  }else{
    invalidateSchema(pBtree);
  }
}

int doltliteOwnSchemaReload(sqlite3 *db){
  int i;
  if( !db || !db->init.busy ) return 0;
  for(i=0; i<db->nDb; i++){
    Btree *pBt = db->aDb[i].pBt;
    if( pBt && pBt->pOps==&prollyBtreeOps && pBt->bPreserveDeferFks ){
      return 1;
    }
  }
  return 0;
}

void doltliteFinishOwnSchemaReload(sqlite3 *db){
  int i;
  if( !db ) return;
  for(i=0; i<db->nDb; i++){
    Btree *pBt = db->aDb[i].pBt;
    Schema *pSchema;
    if( !pBt || pBt->pOps!=&prollyBtreeOps || !pBt->bPreserveDeferFks ){
      continue;
    }
    pSchema = db->aDb[i].pSchema;
    if( !DbHasProperty(db, i, DB_SchemaLoaded) || !pSchema ) continue;
    /* A peer commit replaces the catalog. Same-catalog reload keeps the pragma. */
    if( prollyHashCompare(&pBt->committedCatalogHash,
                          &pBt->preserveDeferFkCatalog)!=0 ){
      db->nDeferredCons = 0;
      db->nDeferredImmCons = 0;
      db->flags &= ~(u64)SQLITE_DeferFKs;
    }
    pBt->bPreserveDeferFks = 0;
  }
}

static int hasActiveSchemaProgram(Btree *pBtree){
  Vdbe *pVdbe;
  if( !pBtree->db ) return 0;
  for(pVdbe=pBtree->db->pVdbe; pVdbe; pVdbe=pVdbe->pVNext){
    int i;
    if( pVdbe->eVdbeState!=VDBE_RUN_STATE ) continue;
    for(i=0; i<pVdbe->nOp; i++){
      int op = pVdbe->aOp[i].opcode;
      if( op==OP_SetCookie
       || op==OP_ParseSchema
       || op==OP_CreateBtree
       || op==OP_Destroy
       || op==OP_DropTable
       || op==OP_DropIndex ){
        return 1;
      }
    }
  }
  return 0;
}

int rollbackNeedsSchemaReset(Btree *pBtree){
  return pBtree->bSchemaChangedTxn
      || pBtree->bMasterRootChangedTxn
      || (pBtree->db
          && pBtree->db->init.busy==0
          && (pBtree->db->mDbFlags & DBFLAG_SchemaChange)!=0)
      || hasActiveSchemaProgram(pBtree);
}

void invalidateCursors(BtShared *pBt, Pgno iTable, int errCode){
  BtCursor *p;
  assert( pBt!=0 );
  for(p=pBt->pCursor; p; p=p->pNext){
    if( iTable==0 || p->pgnoRoot==iTable ){
      p->eState = CURSOR_FAULT;
      p->skipNext = errCode;
      p->pMutMap = 0;
      CLEAR_CACHED_PAYLOAD(p);
      clearMergeCursorState(p);
      prollyCursorReleaseAll(&p->pCur);
    }
  }
}

/* A command called from a row of a table scan cannot replace the catalog
** that scan reads: the next row would come from freed tables. A swap to
** the live catalog (a no-op op, or a restore after a refusal) is skipped
** instead; any other swap is refused before it changes anything. */
int doltliteVcScanSwapCheck(sqlite3 *db, const ProllyHash *catHash){
  Vdbe *pVdbe = db ? db->pVcCommand : 0;
  Btree *pBtree;
  ProllyHash live;
  u8 *catData = 0;
  int nCatData = 0;
  int i;
  int rc;
  if( !pVdbe || db->nDb<=0 || !(pBtree = db->aDb[0].pBt) ) return SQLITE_OK;
  for(i=0; i<pVdbe->nCursor; i++){
    VdbeCursor *pC = pVdbe->apCsr[i];
    if( !pC ) continue;
    if( pC->eCurType==CURTYPE_BTREE ){
      BtCursor *pCur = pC->uc.pCursor;
      if( pCur && pCur->pBt==pBtree->pBt
       && pCur->eState!=CURSOR_INVALID && pCur->eState!=CURSOR_FAULT ) break;
    }else if( pC->eCurType==CURTYPE_VTAB && btreeIsMainSchemaVtabCursor(db, pC) ){
      break;
    }
  }
  if( i>=pVdbe->nCursor ) return SQLITE_OK;
  rc = doltliteFlushAndSerializeBtreeCatalog(pBtree, &catData, &nCatData);
  if( rc==SQLITE_OK ){
    rc = chunkStorePut(pBtree->pBt->pStore, catData, nCatData, &live);
  }
  sqlite3_free(catData);
  if( rc!=SQLITE_OK ) return rc;
  if( prollyHashCompare(&live, catHash)==0 ) return SQLITE_DONE;
  pBtree->bVcScanRefused = 1;
  return SQLITE_LOCKED;
}

/* Fault every cursor; the swapping statement's finished cursors end
** cleanly. Another statement's cursor stays faulted: stepping it must not
** keep reading the catalog that was just replaced. */
static void invalidateCursorsFinished(sqlite3 *db, BtShared *pBt){
  Vdbe *pVdbe;
  BtCursor *p;
  int i;
  assert( pBt!=0 );
  invalidateCursors(pBt, 0, SQLITE_ABORT);
  for(p=pBt->pCursor; p; p=p->pNext) p->bCatalogGone = 1;
  pVdbe = db ? db->pVcCommand : 0;
  if( !pVdbe ) return;
  for(i=0; i<pVdbe->nCursor; i++){
    VdbeCursor *pC;
    BtCursor *pCur;
    pC = pVdbe->apCsr[i];
    if( !pC || pC->eCurType!=CURTYPE_BTREE ) continue;
    pCur = pC->uc.pCursor;
    if( !pCur || pCur->pBt!=pBt ) continue;
    pCur->eState = CURSOR_INVALID;
    pCur->skipNext = 0;
    pCur->bCatalogGone = 0;
    pCur->pMutMap = 0;
    CLEAR_CACHED_PAYLOAD(pCur);
    clearMergeCursorState(pCur);
    prollyCursorReleaseAll(&pCur->pCur);
  }
}

static void faultIncrblobCursor(BtCursor *p){
  p->eState = CURSOR_FAULT;
  p->skipNext = SQLITE_ABORT;
  p->pMutMap = 0;
  CLEAR_CACHED_PAYLOAD(p);
  clearMergeCursorState(p);
  prollyCursorReleaseAll(&p->pCur);
}

/* Abort incrblob handles on this row; skip when the writer is itself incrblob. */
void prollyInvalidateIncrblobCursors(BtShared *pBt, Pgno pgnoRoot,
                                      i64 iRow, int isClearTable){
  BtCursor *p;
  if( pBt->nIncrblobCur==0 ) return;
  for(p=pBt->pCursor; p; p=p->pNext){
    if( (p->curFlags & BTCF_Incrblob)==0 || p->pgnoRoot!=pgnoRoot ) continue;
    if( !isClearTable ){
      if( p->eState==CURSOR_REQUIRESEEK ){
        if( p->nKey!=iRow ) continue;
      }else if( p->curFlags & BTCF_ValidNKey ){
        if( p->cachedIntKey!=iRow ) continue;
      }
    }
    faultIncrblobCursor(p);
  }
}

void prollyInvalidateIncrblobCursorsByKey(BtShared *pBt, Pgno pgnoRoot,
                                           const u8 *pKey, int nKey){
  BtCursor *p;
  if( pBt->nIncrblobCur==0 ) return;
  for(p=pBt->pCursor; p; p=p->pNext){
    const u8 *pCursorKey = 0;
    int nCursorKey = 0;
    if( (p->curFlags & BTCF_Incrblob)==0
     || p->pgnoRoot!=pgnoRoot
     || p->curIntKey ){
      continue;
    }
    if( p->eState==CURSOR_REQUIRESEEK ){
      pCursorKey = (const u8*)p->pKey;
      nCursorKey = (int)p->nKey;
    }else if( prollyCursorIsValid(&p->pCur) ){
      prollyCursorKey(&p->pCur, &pCursorKey, &nCursorKey);
    }else{
      continue;
    }
    if( nCursorKey!=nKey
     || (nKey>0 && memcmp(pCursorKey, pKey, nKey)!=0) ){
      continue;
    }
    faultIncrblobCursor(p);
  }
}

void refreshCursorRoot(BtCursor *pCur){
  struct TableEntry *pTE;
  PROLLY_ASSERT_CURSOR_OWNED(pCur);
  pTE = findTable(pCur->pBtree, pCur->pgnoRoot);
  if( pTE ){
    pCur->pCur.root = pTE->root;
  }
}

int doltliteCatalogReadMeta(sqlite3 *db, const ProllyHash *hash,
                            u32 *userVersion, u32 *applicationId){
  u8 *data = 0;
  const u8 *entries;
  int n, format, count, rc;
  *userVersion = *applicationId = 0;
  if( prollyHashIsEmpty(hash) ) return SQLITE_OK;
  rc = chunkStoreGet(doltliteGetChunkStore(db),hash,&data,&n);
  if( rc!=SQLITE_OK ) return rc;
  if( !catalogParseHeaderEx(data,n,&format,&count,&entries) ) rc = SQLITE_CORRUPT;
  else if( format==CATALOG_FORMAT_V5 ){
    *userVersion = prollyBtreeGetU32LE(data+CAT_HEADER_SIZE_V3);
    *applicationId = prollyBtreeGetU32LE(data+CAT_HEADER_SIZE_V3+4);
  }
  sqlite3_free(data);
  return rc;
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

typedef struct SchemaCatalogRow SchemaCatalogRow;
struct SchemaCatalogRow {
  i64 iRowid;
  Pgno oldPg;
  Pgno newPg;
  char *zType;
  char *zName;
  char *zTblName;
  char *zSql;
};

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
      sqlite3_free(aRows[dup].zType);
      sqlite3_free(aRows[dup].zName);
      sqlite3_free(aRows[dup].zTblName);
      sqlite3_free(aRows[dup].zSql);
      aRows[dup] = aRows[i];
    }else{
      sqlite3_free(aRows[i].zType);
      sqlite3_free(aRows[i].zName);
      sqlite3_free(aRows[i].zTblName);
      sqlite3_free(aRows[i].zSql);
    }
    memset(&aRows[i], 0, sizeof(aRows[i]));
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

static void freeSchemaCatalogRows(SchemaCatalogRow *aRows, int nRows){
  int i;
  for(i=0; i<nRows; i++){
    sqlite3_free(aRows[i].zType);
    sqlite3_free(aRows[i].zName);
    sqlite3_free(aRows[i].zTblName);
    sqlite3_free(aRows[i].zSql);
  }
  sqlite3_free(aRows);
}

/* Reload order: tables, indexes, views, then triggers. */
static int schemaTypeRank(const char *zType){
  if( strcmp(zType, "table")==0 ) return 0;
  if( strcmp(zType, "index")==0 ) return 1;
  if( strcmp(zType, "view")==0 )  return 2;
  return 3;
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

static int schemaNameIsInternalAutoindex(const char *zName){
  return zName && strncmp(zName, "sqlite_autoindex_", 17)==0;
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

typedef struct SchemaFieldValue SchemaFieldValue;
struct SchemaFieldValue {
  int eType;
  i64 i;
  const void *p;
  int n;
};

static u32 schemaCatalogSerialType(const SchemaFieldValue *pMem, u32 *pLen){
  if( pMem->eType == SQLITE_NULL ){ *pLen = 0; return 0; }
  if( pMem->eType == SQLITE_INTEGER ){
    i64 v = pMem->i;
    if( v==0 ){ *pLen = 0; return 8; }
    if( v==1 ){ *pLen = 0; return 9; }
    if( v>=-128 && v<=127 ){ *pLen = 1; return 1; }
    if( v>=-32768 && v<=32767 ){ *pLen = 2; return 2; }
    if( v>=-8388608 && v<=8388607 ){ *pLen = 3; return 3; }
    if( v>=-2147483648LL && v<=2147483647LL ){ *pLen = 4; return 4; }
    if( v>=-140737488355328LL && v<=140737488355327LL ){ *pLen = 6; return 5; }
    *pLen = 8; return 6;
  }
  if( pMem->eType == SQLITE_TEXT ){
    *pLen = (u32)pMem->n;
    return (u32)(pMem->n * 2 + 13);
  }
  *pLen = 0;
  return 0;
}

static void schemaCatalogWriteIntBe(u8 *pOut, i64 v, int nByte){
  int i;
  for(i=nByte-1; i>=0; i--){
    pOut[i] = (u8)(v & 0xFF);
    v >>= 8;
  }
}

static void schemaCatalogSerialPut(u8 *pOut, const SchemaFieldValue *pMem, u32 serialType){
  switch( serialType ){
    case 0:
    case 8:
    case 9:
      return;
    case 1: schemaCatalogWriteIntBe(pOut, pMem->i, 1); return;
    case 2: schemaCatalogWriteIntBe(pOut, pMem->i, 2); return;
    case 3: schemaCatalogWriteIntBe(pOut, pMem->i, 3); return;
    case 4: schemaCatalogWriteIntBe(pOut, pMem->i, 4); return;
    case 5: schemaCatalogWriteIntBe(pOut, pMem->i, 6); return;
    case 6: schemaCatalogWriteIntBe(pOut, pMem->i, 8); return;
    default:
      if( serialType>=13 ) memcpy(pOut, pMem->p, (size_t)pMem->n);
      return;
  }
}

static u8 *buildSchemaCatalogRecord(
  const char *zType,
  const char *zName,
  const char *zTblName,
  i64 iRootpage,
  const char *zSql,
  int *pnOut
){
  SchemaFieldValue aMem[5];
  u32 aType[5];
  u32 aLen[5];
  int i, hdrSize = 0, bodySize = 0, pos;
  u8 *pOut, *pHdr, *pBody;

  memset(aMem, 0, sizeof(aMem));
  *pnOut = 0;
  aMem[0].eType = SQLITE_TEXT;    aMem[0].p = zType;    aMem[0].n = (int)strlen(zType);
  aMem[1].eType = SQLITE_TEXT;    aMem[1].p = zName;    aMem[1].n = (int)strlen(zName);
  aMem[2].eType = SQLITE_TEXT;    aMem[2].p = zTblName; aMem[2].n = (int)strlen(zTblName);
  aMem[3].eType = SQLITE_INTEGER; aMem[3].i = iRootpage;
  if( zSql ){
    aMem[4].eType = SQLITE_TEXT;
    aMem[4].p = zSql;
    aMem[4].n = (int)strlen(zSql);
  }else{
    aMem[4].eType = SQLITE_NULL;
  }

  for(i=0; i<5; i++){
    aType[i] = schemaCatalogSerialType(&aMem[i], &aLen[i]);
    hdrSize += sqlite3VarintLen(aType[i]);
    bodySize += (int)aLen[i];
  }
  hdrSize += sqlite3VarintLen(hdrSize);
  pOut = sqlite3_malloc(hdrSize + bodySize);
  if( !pOut ) return 0;
  pos = sqlite3PutVarint(pOut, hdrSize);
  pHdr = pOut + pos;
  pBody = pOut + hdrSize;
  for(i=0; i<5; i++){
    pHdr += sqlite3PutVarint(pHdr, aType[i]);
    if( aLen[i]>0 ){
      schemaCatalogSerialPut(pBody, &aMem[i], aType[i]);
      pBody += aLen[i];
    }
  }
  *pnOut = hdrSize + bodySize;
  return pOut;
}

static int loadSchemaCatalogRows(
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
    prollyCursorValue(&cur, &pVal, &nVal);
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
      if( rc!=SQLITE_OK ){
        sqlite3_free(zType);
        sqlite3_free(zName);
        sqlite3_free(zTblName);
        sqlite3_free(zSql);
        break;
      }
      if( nRows>=nAlloc ){
        i64 nNew = nAlloc ? (i64)nAlloc * 2 : (i64)16;
        SchemaCatalogRow *aNew;
        if( nNew > (i64)0x7fffffff/(i64)sizeof(SchemaCatalogRow) ){
          sqlite3_free(zType); sqlite3_free(zName); sqlite3_free(zTblName); sqlite3_free(zSql);
          rc = SQLITE_NOMEM;
          break;
        }
        aNew = sqlite3_realloc(aRows,
                               (int)(nNew * (i64)sizeof(SchemaCatalogRow)));
        if( !aNew ){
          sqlite3_free(zType); sqlite3_free(zName); sqlite3_free(zTblName); sqlite3_free(zSql);
          rc = SQLITE_NOMEM;
          break;
        }
        aRows = aNew;
        nAlloc = (int)nNew;
      }
      memset(&aRows[nRows], 0, sizeof(SchemaCatalogRow));
      aRows[nRows].iRowid = prollyCursorIntKey(&cur);
      aRows[nRows].oldPg = (Pgno)iRootpage;
      aRows[nRows].zType = zType;
      aRows[nRows].zName = zName;
      aRows[nRows].zTblName = zTblName;
      aRows[nRows].zSql = zSql;
      nRows++;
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
      sqlite3_free(aRows[i].zType);
      sqlite3_free(aRows[i].zName);
      sqlite3_free(aRows[i].zTblName);
      sqlite3_free(aRows[i].zSql);
      memset(&aRows[i], 0, sizeof(aRows[i]));
    }
  }
  sqlite3BitvecDestroy(pTables);
  *pnRows = nOut;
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
    if( nRows>=nAlloc ){
      i64 nNew = nAlloc ? (i64)nAlloc * 2 : (i64)16;
      SchemaCatalogRow *aNew;
      if( nNew > (i64)0x7fffffff/(i64)sizeof(SchemaCatalogRow) ){
        freeSchemaCatalogRows(aRows, nRows);
        return SQLITE_NOMEM;
      }
      aNew = sqlite3_realloc(aRows,
                             (int)(nNew * (i64)sizeof(SchemaCatalogRow)));
      if( !aNew ){
        freeSchemaCatalogRows(aRows, nRows);
        return SQLITE_NOMEM;
      }
      aRows = aNew;
      nAlloc = (int)nNew;
    }
    pRow = &aRows[nRows];
    memset(pRow, 0, sizeof(*pRow));
    pRow->iRowid = iNextRowid++;
    pRow->oldPg = aMeta[i].iTable;
    pRow->zType = sqlite3_mprintf("%s", aMeta[i].zType);
    pRow->zName = sqlite3_mprintf("%s", aMeta[i].zName);
    pRow->zTblName = sqlite3_mprintf("%s", aMeta[i].zTblName);
    pRow->zSql = 0;
    if( !pRow->zType || !pRow->zName || !pRow->zTblName ){
      sqlite3_free(pRow->zType);
      sqlite3_free(pRow->zName);
      sqlite3_free(pRow->zTblName);
      for(j=0; j<nRows; j++){
        sqlite3_free(aRows[j].zType);
        sqlite3_free(aRows[j].zName);
        sqlite3_free(aRows[j].zTblName);
        sqlite3_free(aRows[j].zSql);
      }
      sqlite3_free(aRows);
      return SQLITE_NOMEM;
    }
    rc = doltliteLoadLiveSchemaSql(db, pRow->zType, zDb, pRow->zName,
                                   pRow->zTblName, &pRow->zSql);
    if( rc!=SQLITE_OK ){
      freeSchemaCatalogRows(aRows, nRows+1);
      return rc;
    }
    catalogPgnoSetAdd(ppSet, pRow->oldPg);
    nRows++;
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
    SchemaCatalogRow *pRow;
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
    if( nRows>=nAlloc ){
      i64 nNew = nAlloc ? (i64)nAlloc * 2 : (i64)16;
      SchemaCatalogRow *aNew;
      if( nNew > (i64)0x7fffffff/(i64)sizeof(SchemaCatalogRow) ){
        freeSchemaCatalogRows(aRows, nRows);
        return SQLITE_NOMEM;
      }
      aNew = sqlite3_realloc(aRows,
                             (int)(nNew * (i64)sizeof(SchemaCatalogRow)));
      if( !aNew ){
        freeSchemaCatalogRows(aRows, nRows);
        return SQLITE_NOMEM;
      }
      aRows = aNew;
      nAlloc = (int)nNew;
    }
    pRow = &aRows[nRows];
    memset(pRow, 0, sizeof(*pRow));
    pRow->iRowid = iNextRowid++;
    pRow->oldPg = aTables[i].iTable;
    pRow->zType = sqlite3_mprintf("%s", pSe->zType ? pSe->zType : "");
    pRow->zName = sqlite3_mprintf("%s", pSe->zName ? pSe->zName : "");
    pRow->zTblName = sqlite3_mprintf("%s", pSe->zTblName ? pSe->zTblName : "");
    pRow->zSql = pSe->zSql ? sqlite3_mprintf("%s", pSe->zSql) : 0;
    if( !pRow->zType || !pRow->zName || !pRow->zTblName || (pSe->zSql && !pRow->zSql) ){
      freeSchemaCatalogRows(aRows, nRows+1);
      return SQLITE_NOMEM;
    }
    catalogPgnoSetAdd(ppSet, pRow->oldPg);
    nRows++;
  }

  for(i=0; i<nFallback; i++){
    SchemaEntry *pSe = &aFallback[i];
    SchemaCatalogRow *pRow;
    int exists = 0;
    if( !pSe->zName || !pSe->zType ) continue;
    if( strcmp(pSe->zType, "index")==0 ) continue;
    /* A virtual table is a master row with no catalog entry. */
    if( strcmp(pSe->zType, "table")==0
     && !(bVirtualTables && pSe->iRootpage==0) ){
      continue;
    }
    for(j=0; j<nRows; j++){
      if( aRows[j].zType && aRows[j].zName
       && strcmp(aRows[j].zType, pSe->zType)==0
       && sqlite3_stricmp(aRows[j].zName, pSe->zName)==0 ){
        exists = 1;
        break;
      }
    }
    if( exists ) continue;
    if( nRows>=nAlloc ){
      i64 nNew = nAlloc ? (i64)nAlloc * 2 : (i64)16;
      SchemaCatalogRow *aNew;
      if( nNew > (i64)0x7fffffff/(i64)sizeof(SchemaCatalogRow) ){
        freeSchemaCatalogRows(aRows, nRows);
        return SQLITE_NOMEM;
      }
      aNew = sqlite3_realloc(aRows,
                             (int)(nNew * (i64)sizeof(SchemaCatalogRow)));
      if( !aNew ){
        freeSchemaCatalogRows(aRows, nRows);
        return SQLITE_NOMEM;
      }
      aRows = aNew;
      nAlloc = (int)nNew;
    }
    pRow = &aRows[nRows];
    memset(pRow, 0, sizeof(*pRow));
    pRow->iRowid = iNextRowid++;
    pRow->oldPg = pSe->iRootpage;
    pRow->zType = sqlite3_mprintf("%s", pSe->zType ? pSe->zType : "");
    pRow->zName = sqlite3_mprintf("%s", pSe->zName ? pSe->zName : "");
    pRow->zTblName = sqlite3_mprintf("%s", pSe->zTblName ? pSe->zTblName : "");
    pRow->zSql = pSe->zSql ? sqlite3_mprintf("%s", pSe->zSql) : 0;
    if( !pRow->zType || !pRow->zName || !pRow->zTblName || (pSe->zSql && !pRow->zSql) ){
      freeSchemaCatalogRows(aRows, nRows+1);
      return SQLITE_NOMEM;
    }
    nRows++;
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

int doltliteSerializeCatalogEntries(
  sqlite3 *db,
  struct TableEntry *aTables,
  int nTables,
  u8 **ppOut,
  int *pnOut
){
  return doltliteSerializeCatalogEntriesWithFallbackSchema(
      db, aTables, nTables, 0, 0, 0, ppOut, pnOut);
}

int doltliteDisjoinCatalogEntries(
  sqlite3 *db,
  struct TableEntry *aWorking, int nWorking,
  struct TableEntry *aStaged, int nStaged,
  Pgno *pOffset
){
  Btree *pBtree = db->aDb[0].pBt;
  SchemaCatalogRow *aRows = 0;
  struct TableEntry master;
  struct TableEntry *pMaster = 0;
  ProllyMutMap mm;
  Pgno offset = 0;
  int nRows = 0;
  int i, rc;

  *pOffset = 0;
  for(i=0; i<nStaged; i++){
    if( aStaged[i].iTable==1 ) pMaster = &aStaged[i];
  }
  if( !pMaster ) return SQLITE_OK;
  for(i=0; i<nWorking; i++){
    if( aWorking[i].iTable>offset ) offset = aWorking[i].iTable;
  }
  for(i=0; i<nStaged; i++){
    if( aStaged[i].iTable>0xffffffff-offset ) return SQLITE_FULL;
  }
  master = *pMaster;
  rc = loadSchemaCatalogRows(pBtree, aStaged, nStaged, &aRows, &nRows,
                             &master.root, &master.flags);
  if( rc!=SQLITE_OK ) return rc;
  rc = prollyMutMapInit(&mm, 1);
  if( rc!=SQLITE_OK ){
    freeSchemaCatalogRows(aRows, nRows);
    return rc;
  }
  for(i=0; i<nRows && rc==SQLITE_OK; i++){
    Pgno pg = aRows[i].oldPg;
    u8 *pRec;
    int nRec;
    if( pg>1 ){
      if( pg>0xffffffff-offset ){
        rc = SQLITE_FULL;
        break;
      }
      pg += offset;
    }
    pRec = buildSchemaCatalogRecord(aRows[i].zType, aRows[i].zName,
                                    aRows[i].zTblName, pg, aRows[i].zSql,
                                    &nRec);
    if( !pRec ){
      rc = SQLITE_NOMEM;
      break;
    }
    rc = prollyMutMapInsert(&mm, 0, 0, aRows[i].iRowid, pRec, nRec);
    sqlite3_free(pRec);
  }
  if( rc==SQLITE_OK ) rc = applyMutMapToTableRoot(pBtree->pBt, &master, &mm);
  prollyMutMapFree(&mm);
  freeSchemaCatalogRows(aRows, nRows);
  if( rc==SQLITE_OK ){
    pMaster->root = master.root;
    for(i=0; i<nStaged; i++){
      if( aStaged[i].iTable>1 ){
        if( aStaged[i].iRenameTable==0 ){
          aStaged[i].iRenameTable = aStaged[i].iTable;
        }
        aStaged[i].iTable += offset;
      }
    }
    *pOffset = offset;
  }
  return rc;
}

/* Touched objects come from the working master; everything else from staged. */
static int stageMasterRowEmitted(
  const SchemaCatalogRow *pRow,
  int fromWorking,
  const char **azTouched,
  int nTouched,
  int bEntrylessFromWorking
){
  int isEntryless;
  int touched = 0;
  int t;
  const char *zParent;
  if( !pRow->zType ) return 0;
  isEntryless = strcmp(pRow->zType, "view")==0
             || strcmp(pRow->zType, "trigger")==0;
  /* Named add keeps views and triggers staged; -A and -a take them from working. */
  if( isEntryless ) return fromWorking==(bEntrylessFromWorking!=0);
  zParent = strcmp(pRow->zType, "index")==0 ? pRow->zTblName : pRow->zName;
  for(t=0; t<nTouched; t++){
    if( zParent && azTouched[t] && sqlite3_stricmp(zParent, azTouched[t])==0 ){
      touched = 1;
      break;
    }
  }
  return fromWorking==touched;
}

static SchemaCatalogRow *stageMasterRowAt(
  SchemaCatalogRow *aWork,
  int nWork,
  SchemaCatalogRow *aOld,
  int i
){
  return i<nWork ? &aWork[i] : &aOld[i-nWork];
}

/* Table rootpages follow the final catalog entry. A touched row can come
** from a master whose numbers are not the ones being written. */
static Pgno stageMasterTablePg(
  const SchemaCatalogRow *pRow,
  int fromWorking,
  SchemaCatalogRow *aWork,
  int nWork,
  struct TableEntry *aFinal,
  int nFinal
){
  int t;
  if( !pRow->zName ) return pRow->oldPg;
  for(t=0; t<nFinal; t++){
    if( aFinal[t].zName && sqlite3_stricmp(aFinal[t].zName, pRow->zName)==0 ){
      return aFinal[t].iTable;
    }
  }
  if( !fromWorking ){
    for(t=0; t<nWork; t++){
      if( aWork[t].zType && strcmp(aWork[t].zType, "table")==0
       && aWork[t].zName && sqlite3_stricmp(aWork[t].zName, pRow->zName)==0 ){
        return aWork[t].oldPg;
      }
    }
  }
  return pRow->oldPg;
}

static int stageMasterNamedInFinal(
  struct TableEntry *aFinal,
  int nFinal,
  const char *zName
){
  int i;
  if( !aFinal || !zName ) return 0;
  for(i=0; i<nFinal; i++){
    if( aFinal[i].zName && sqlite3_stricmp(aFinal[i].zName, zName)==0 ) return 1;
  }
  return 0;
}

static int stageMasterPgTaken(
  const Pgno *aPg,
  const u8 *aKeep,
  int n,
  Pgno iPg
){
  int i;
  if( iPg<=1 ) return 1;
  for(i=0; i<n; i++){
    if( aKeep[i] && aPg[i]==iPg ) return 1;
  }
  return 0;
}

static int stageMasterPgUsed(
  const Pgno *aPg,
  const u8 *aKeep,
  int n,
  struct TableEntry *aFinal,
  int nFinal,
  Pgno iPg
){
  int i;
  if( stageMasterPgTaken(aPg, aKeep, n, iPg) ) return 1;
  for(i=0; i<nFinal; i++){
    if( aFinal[i].iTable==iPg ) return 1;
  }
  return 0;
}

/* The index entry is unnamed. Two domains can share one number; the copy
** appended from the working side is the later entry. */
static void stageMasterRetargetIndex(
  struct TableEntry *aFinal,
  int nFinal,
  Pgno oldPg,
  Pgno newPg,
  int takeLast
){
  int i;
  int hit = -1;
  for(i=0; i<nFinal; i++){
    if( aFinal[i].zName || aFinal[i].iTable!=oldPg ) continue;
    hit = i;
    if( !takeLast ) break;
  }
  if( hit>=0 ) aFinal[hit].iTable = newPg;
}

static int stageMasterRowNamesObject(
  SchemaCatalogRow *pRow,
  struct TableEntry *aFinal,
  int nFinal
){
  if( !pRow->zType || !pRow->zName ) return 0;
  if( strcmp(pRow->zType, "view")==0 ) return 1;
  if( strcmp(pRow->zType, "table")==0 ){
    return pRow->oldPg==0
        || stageMasterNamedInFinal(aFinal, nFinal, pRow->zName);
  }
  if( strcmp(pRow->zType, "index")==0 ){
    return stageMasterNamedInFinal(aFinal, nFinal, pRow->zTblName);
  }
  return 0;
}

/* Named staging master: touched objects from working, the rest from staged. */
int doltliteBuildNamedStageMasterRoot(
  sqlite3 *db,
  const ProllyHash *pWorkingMaster, u8 workingFlags,
  const ProllyHash *pOldMaster, u8 oldFlags,
  const char **azTouched, int nTouched,
  struct TableEntry *aFinal, int nFinal,
  int bEntrylessFromWorking,
  ProllyHash *pNewRoot,
  char **pzErr
){
  Btree *pBtree;
  struct TableEntry m;
  SchemaCatalogRow *aWork = 0, *aOld = 0;
  int nWork = 0, nOld = 0;
  ProllyHash ignoreRoot;
  u8 ignoreFlags;
  ProllyMutMap mm;
  struct TableEntry masterEntry;
  i64 iRowid = 1;
  int nAll;
  u8 *aKeep = 0;
  Pgno *aPg = 0;
  Pgno iNextPg;
  int i, t, rc;

  if( pzErr ) *pzErr = 0;
  if( !db || db->nDb<=0 || !db->aDb[0].pBt ) return SQLITE_ERROR;
  pBtree = db->aDb[0].pBt;
  memset(pNewRoot, 0, sizeof(*pNewRoot));

  memset(&m, 0, sizeof(m));
  m.iTable = 1;
  m.root = *pWorkingMaster;
  m.flags = workingFlags;
  rc = loadSchemaCatalogRows(pBtree, &m, 1, &aWork, &nWork,
                             &ignoreRoot, &ignoreFlags);
  if( rc!=SQLITE_OK ) return rc;
  if( pOldMaster && !prollyHashIsEmpty(pOldMaster) ){
    m.root = *pOldMaster;
    m.flags = oldFlags;
    rc = loadSchemaCatalogRows(pBtree, &m, 1, &aOld, &nOld,
                               &ignoreRoot, &ignoreFlags);
    if( rc!=SQLITE_OK ){
      freeSchemaCatalogRows(aWork, nWork);
      return rc;
    }
  }

  for(i=0; i<nWork; i++){
    SchemaCatalogRow *pWork = &aWork[i];
    if( !pWork->zType || strcmp(pWork->zType, "index")!=0
     || !pWork->zName || !pWork->zTblName
     || !stageMasterRowEmitted(pWork, 1, azTouched, nTouched,
                                bEntrylessFromWorking)
     || !stageMasterNamedInFinal(aFinal, nFinal, pWork->zTblName) ) continue;
    for(t=0; t<nOld; t++){
      SchemaCatalogRow *pOld = &aOld[t];
      if( !pOld->zType || strcmp(pOld->zType, "index")!=0
       || !pOld->zName || !pOld->zTblName
       || sqlite3_stricmp(pWork->zName, pOld->zName)!=0
       || sqlite3_stricmp(pWork->zTblName, pOld->zTblName)==0
       || !stageMasterRowEmitted(pOld, 0, azTouched, nTouched,
                                  bEntrylessFromWorking)
       || !stageMasterNamedInFinal(aFinal, nFinal, pOld->zTblName) ) continue;
      rc = SQLITE_CONSTRAINT;
      if( pzErr ){
        *pzErr = sqlite3_mprintf(
            "cannot stage index '%s' for table '%s': name conflicts with "
            "table '%s' in staged schema; stage both table changes together",
            pWork->zName, pWork->zTblName, pOld->zTblName);
        if( !*pzErr ) rc = SQLITE_NOMEM;
      }
      freeSchemaCatalogRows(aWork, nWork);
      freeSchemaCatalogRows(aOld, nOld);
      return rc;
    }
  }

  memset(&mm, 0, sizeof(mm));
  rc = prollyMutMapInit(&mm, 1);
  if( rc!=SQLITE_OK ){
    freeSchemaCatalogRows(aWork, nWork);
    freeSchemaCatalogRows(aOld, nOld);
    return rc;
  }
  nAll = nWork + nOld;
  if( nAll>0 ){
    aKeep = sqlite3_malloc(nAll);
    aPg = sqlite3_malloc(nAll * (int)sizeof(Pgno));
    if( !aKeep || !aPg ){
      sqlite3_free(aKeep);
      sqlite3_free(aPg);
      prollyMutMapFree(&mm);
      freeSchemaCatalogRows(aWork, nWork);
      freeSchemaCatalogRows(aOld, nOld);
      return SQLITE_NOMEM;
    }
    memset(aKeep, 0, (size_t)nAll);
    memset(aPg, 0, (size_t)nAll * sizeof(Pgno));
  }
  for(i=0; i<nAll; i++){
    SchemaCatalogRow *pRow = stageMasterRowAt(aWork, nWork, aOld, i);
    int fromWorking = i<nWork;
    if( !stageMasterRowEmitted(pRow, fromWorking, azTouched, nTouched,
                               bEntrylessFromWorking) ){
      continue;
    }
    aKeep[i] = 1;
    if( strcmp(pRow->zType, "table")==0 ){
      aPg[i] = stageMasterTablePg(pRow, fromWorking, aWork, nWork,
                                  aFinal, nFinal);
    }else if( strcmp(pRow->zType, "index")!=0 ){
      aPg[i] = pRow->oldPg;
    }
  }
  /* A reset table adopts the staged number, which can be another object's
  ** root in the HEAD master. Clustered autoindexes follow the table. A real
  ** index keeps its root unless that number was taken, and then the catalog
  ** entry moves with the schema row. */
  iNextPg = 2;
  for(t=0; t<nFinal; t++){
    if( aFinal[t].iTable>=iNextPg ) iNextPg = aFinal[t].iTable + 1;
  }
  for(i=0; i<nAll; i++){
    if( aKeep[i] && aPg[i]>=iNextPg ) iNextPg = aPg[i] + 1;
  }
  for(i=0; i<nAll; i++){
    SchemaCatalogRow *pRow = stageMasterRowAt(aWork, nWork, aOld, i);
    SchemaCatalogRow *pParent;
    int fromWorking;
    int iParent;
    int clustered;
    int taken;
    int selfKept;
    Pgno iPg;
    if( !aKeep[i] || strcmp(pRow->zType, "index")!=0 ) continue;
    fromWorking = i<nWork;
    iParent = -1;
    for(t=0; t<nAll; t++){
      if( !aKeep[t] ) continue;
      pParent = stageMasterRowAt(aWork, nWork, aOld, t);
      if( strcmp(pParent->zType, "table")!=0 || !pParent->zName ) continue;
      if( pRow->zTblName && sqlite3_stricmp(pParent->zName, pRow->zTblName)==0 ){
        iParent = t;
        break;
      }
    }
    clustered = iParent>=0
             && schemaNameIsInternalAutoindex(pRow->zName)
             && stageMasterRowAt(aWork, nWork, aOld, iParent)->oldPg
                ==pRow->oldPg;
    if( clustered ){
      aPg[i] = aPg[iParent];
      continue;
    }
    iPg = pRow->oldPg;
    /* Move this index only when its table is in the catalog being written
    ** and the rootpage is already a table root, or an index of another table
    ** that is also being written. A schema row for a table that was just
    ** removed (the old name of a rename) shares numbers and must not take
    ** the surviving entry with it. */
    selfKept = stageMasterNamedInFinal(aFinal, nFinal, pRow->zTblName);
    taken = 0;
    if( selfKept ){
      for(t=0; t<nAll && !taken; t++){
        SchemaCatalogRow *pOther;
        if( !aKeep[t] || aPg[t]!=iPg ) continue;
        pOther = stageMasterRowAt(aWork, nWork, aOld, t);
        if( !pOther->zType ) continue;
        if( strcmp(pOther->zType, "table")==0 ){
          taken = 1;
        }else if( strcmp(pOther->zType, "index")==0
               && stageMasterNamedInFinal(aFinal, nFinal, pOther->zTblName) ){
          taken = 1;
        }
      }
    }
    if( taken ){
      while( stageMasterPgUsed(aPg, aKeep, nAll, aFinal, nFinal, iNextPg) ){
        iNextPg++;
      }
      stageMasterRetargetIndex(aFinal, nFinal, pRow->oldPg, iNextPg,
                               fromWorking);
      iPg = iNextPg++;
    }
    aPg[i] = iPg;
  }
  /* Tables, views and indexes share one namespace. Staging one side of a
  ** name that moved between objects would write both. */
  for(i=0; i<nWork && rc==SQLITE_OK; i++){
    SchemaCatalogRow *pWork = &aWork[i];
    if( !aKeep[i] || !stageMasterRowNamesObject(pWork, aFinal, nFinal) ){
      continue;
    }
    for(t=nWork; t<nAll; t++){
      SchemaCatalogRow *pOld = &aOld[t-nWork];
      if( !aKeep[t] || !stageMasterRowNamesObject(pOld, aFinal, nFinal)
       || sqlite3_stricmp(pWork->zName, pOld->zName)!=0 ) continue;
      rc = SQLITE_CONSTRAINT;
      if( pzErr ){
        *pzErr = sqlite3_mprintf(
            "cannot stage %s '%s': name conflicts with %s '%s' in staged "
            "schema; stage both changes together",
            pWork->zType, pWork->zName, pOld->zType, pOld->zName);
        if( !*pzErr ) rc = SQLITE_NOMEM;
      }
      break;
    }
  }
  for(i=0; i<nAll && rc==SQLITE_OK; i++){
    SchemaCatalogRow *pRow = stageMasterRowAt(aWork, nWork, aOld, i);
    u8 *pRec;
    int nRec = 0;
    if( !aKeep[i] ) continue;
    pRec = buildSchemaCatalogRecord(pRow->zType, pRow->zName,
                                    pRow->zTblName, aPg[i],
                                    pRow->zSql, &nRec);
    if( !pRec ){
      rc = SQLITE_NOMEM;
      break;
    }
    rc = prollyMutMapInsert(&mm, 0, 0, iRowid++, pRec, nRec);
    sqlite3_free(pRec);
  }
  sqlite3_free(aKeep);
  sqlite3_free(aPg);
  freeSchemaCatalogRows(aWork, nWork);
  freeSchemaCatalogRows(aOld, nOld);
  if( rc!=SQLITE_OK ){
    prollyMutMapFree(&mm);
    return rc;
  }

  memset(&masterEntry, 0, sizeof(masterEntry));
  masterEntry.iTable = 1;
  masterEntry.flags = workingFlags;
  rc = applyMutMapToTableRoot(pBtree->pBt, &masterEntry, &mm);
  prollyMutMapFree(&mm);
  if( rc==SQLITE_OK ) *pNewRoot = masterEntry.root;
  return rc;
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
  int sz = CAT_HEADER_SIZE_V5;
  u8 *buf, *q;
  sqlite3 *db;
  SchemaCatalogRow *aRows = 0;
  CatalogEntryMeta *aMeta = 0;
  CatalogPgnoRef *aRowRef = 0;
  CatalogPgnoRef *aTabRef = 0;
  ProllyHash masterRoot;
  u8 masterFlags = 0;
  CatalogSerializeEntry *aSorted = 0;
  int nRows = 0, nMeta = 0;
  int i, j;
  int rc;
  int bPreserveMasterRoot = (bForeignDomain & 4)!=0;
  u32 userVersion, applicationId;

  if( !pBtree ) return SQLITE_MISUSE;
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
  if( rc!=SQLITE_OK ){
    freeCatalogEntryMeta(aMeta, nMeta);
    return rc;
  }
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
    if( rc!=SQLITE_OK ){
      freeCatalogEntryMeta(aMeta, nMeta);
      return rc;
    }
    /* Drop index rows whose parent table is gone. */
    {
      int nOut = 0;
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
          sqlite3_free(aRows[i].zType);
          sqlite3_free(aRows[i].zName);
          sqlite3_free(aRows[i].zTblName);
          sqlite3_free(aRows[i].zSql);
          memset(&aRows[i], 0, sizeof(aRows[i]));
        }
      }
      nRows = nOut;
    }
  }
  if( nRows>0 ){
    ProllyMutMap mm;
    struct TableEntry masterEntry;
    memset(&mm, 0, sizeof(mm));
    if( bPreserveMasterRoot ){
      for(i=0; i<nRows; i++) aRows[i].newPg = aRows[i].oldPg;
    }else{
      schemaCatalogDedupeTypeName(aRows, &nRows);
      for(i=0; i<nRows; i++){
        Pgno iTblPg;
        int bPhys = 0;
        if( !aRows[i].zType || strcmp(aRows[i].zType, "index")!=0 ) continue;
        if( !schemaNameIsInternalAutoindex(aRows[i].zName) ) continue;
        iTblPg = schemaCatalogTableOldPg(aRows, nRows, aRows[i].zTblName);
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
        if( !bPhys ) aRows[i].oldPg = iTblPg;
      }
      qsort(aRows, nRows, sizeof(SchemaCatalogRow), schemaCatalogRowCmp);
      /* Unique oldPg values get sequential numbers so a live serialize of
      ** a just-committed catalog matches the bytes stored at commit.
      ** Clustered PK autoindexes share the parent table number. A physical
      ** index that reused a dropped number (constructed catalogs mix
      ** staged and working domains) must not collapse into a new table. */
      {
        int bLive = (aTables==pBtree->cat.a);
        Pgno iNextPg = 2;
        CatalogPgnoRef *aRef = 0;
        if( nRows>=CATALOG_INDEX_MIN_ENTRIES ){
          aRef = sqlite3_malloc64((sqlite3_uint64)nRows * sizeof(CatalogPgnoRef));
        }
        if( aRef ){
          for(i=0; i<nRows; i++){
            aRef[i].iTable = aRows[i].oldPg;
            aRef[i].iEntry = i;
          }
          qsort(aRef, nRows, sizeof(CatalogPgnoRef), catalogPgnoRefCmp);
        }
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
            aRows[i].newPg = reused ? reused : iNextPg++;
          }else{
            aRows[i].newPg = aRows[i].oldPg;
          }
        }
        sqlite3_free(aRef);
      }

      rc = prollyMutMapInit(&mm, 1);
      if( rc!=SQLITE_OK ){
        freeSchemaCatalogRows(aRows, nRows);
        freeCatalogEntryMeta(aMeta, nMeta);
        return rc;
      }
    }
    if( nTables>=CATALOG_INDEX_MIN_ENTRIES ){
      aTabRef = sqlite3_malloc64((sqlite3_uint64)nTables*sizeof(CatalogPgnoRef));
    }
    if( aTabRef ){
      for(j=0; j<nTables; j++){
        aTabRef[j].iTable = aTables[j].iTable;
        aTabRef[j].iEntry = j;
      }
      qsort(aTabRef, nTables, sizeof(CatalogPgnoRef), catalogPgnoRefCmp);
    }
    for(i=0; i<nRows; i++){
      int nRec = 0;
      u8 *pRec = 0;
      ProllyHash h;
      /* Canonical SQL so ADD COLUMN / RENAME match a typed-final schema. */
      if( aRows[i].zType
       && (strcmp(aRows[i].zType, "table")==0
           || strcmp(aRows[i].zType, "index")==0)
       && aRows[i].zSql!=0 && aRows[i].zSql[0]!=0 ){
        char *zCanon = doltliteCanonicalizeSchemaSql(aRows[i].zSql, aRows[i].zName);
        if( !zCanon ){
          sqlite3_free(aTabRef);
          prollyMutMapFree(&mm);
          freeSchemaCatalogRows(aRows, nRows);
          freeCatalogEntryMeta(aMeta, nMeta);
          return SQLITE_NOMEM;
        }
        prollyHashCompute((const u8*)zCanon, (int)strlen(zCanon), &h);
        if( !bPreserveMasterRoot ){
          pRec = buildSchemaCatalogRecord(aRows[i].zType, aRows[i].zName,
                                          aRows[i].zTblName, aRows[i].newPg,
                                          zCanon, &nRec);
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
      if( !schemaCatalogRowIsClusteredPrimaryKey(aRows, nRows, i) ){
        int bLiveCatalog = (aTables==pBtree->cat.a);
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
          aTables[j].schemaHash = h;
          break;
        }
      }
      if( !bPreserveMasterRoot ){
        if( !pRec ){
          sqlite3_free(aTabRef);
          prollyMutMapFree(&mm);
          freeSchemaCatalogRows(aRows, nRows);
          freeCatalogEntryMeta(aMeta, nMeta);
          return SQLITE_NOMEM;
        }
        rc = prollyMutMapInsert(&mm, 0, 0, (i64)(i + 1), pRec, nRec);
        sqlite3_free(pRec);
        if( rc!=SQLITE_OK ){
          sqlite3_free(aTabRef);
          prollyMutMapFree(&mm);
          freeSchemaCatalogRows(aRows, nRows);
          freeCatalogEntryMeta(aMeta, nMeta);
          return rc;
        }
      }
    }
    sqlite3_free(aTabRef);
    if( !bPreserveMasterRoot ){
      memset(&masterEntry, 0, sizeof(masterEntry));
      masterEntry.iTable = 1;
      memset(&masterEntry.root, 0, sizeof(masterEntry.root));
      masterEntry.flags = masterFlags;
      rc = applyMutMapToTableRoot(pBtree->pBt, &masterEntry, &mm);
      prollyMutMapFree(&mm);
      if( rc!=SQLITE_OK ){
        freeSchemaCatalogRows(aRows, nRows);
        freeCatalogEntryMeta(aMeta, nMeta);
        return rc;
      }
      masterRoot = masterEntry.root;
    }
  }else if( !bPreserveMasterRoot ){
    memset(&masterRoot, 0, sizeof(masterRoot));
  }

  if( nRows>=CATALOG_INDEX_MIN_ENTRIES ){
    aRowRef = sqlite3_malloc(nRows * (int)sizeof(CatalogPgnoRef));
    if( !aRowRef ){
      freeSchemaCatalogRows(aRows, nRows);
      freeCatalogEntryMeta(aMeta, nMeta);
      return SQLITE_NOMEM;
    }
    for(i=0; i<nRows; i++){
      aRowRef[i].iTable = aRows[i].oldPg;
      aRowRef[i].iEntry = i;
    }
    qsort(aRowRef, nRows, sizeof(CatalogPgnoRef), catalogPgnoRefCmp);
  }

  if( nMeta>0 ){
    Pgno iNextHidden = 2;
    for(i=0; i<nRows; i++){
      if( aRows[i].newPg >= iNextHidden ) iNextHidden = aRows[i].newPg + 1;
    }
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

  if( nTables > 0 ){
    aSorted = sqlite3_malloc(nTables * (int)sizeof(CatalogSerializeEntry));
    if( !aSorted ){
      sqlite3_free(aRowRef);
      freeSchemaCatalogRows(aRows, nRows);
      freeCatalogEntryMeta(aMeta, nMeta);
      return SQLITE_NOMEM;
    }
    memset(aSorted, 0, nTables * (int)sizeof(CatalogSerializeEntry));
    for(i=0; i<nTables; i++){
      const SchemaCatalogRow *pRow = 0;
      const CatalogEntryMeta *pMeta = 0;
      aSorted[i].iTable = aTables[i].iTable;
      aSorted[i].root = aTables[i].root;
      aSorted[i].schemaHash = aTables[i].schemaHash;
      aSorted[i].flags = aTables[i].flags;
      if( aTables[i].iTable==1 ){
        aSorted[i].root = masterRoot;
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
        if( aRowRef ){
          int iRef = catalogPgnoRefFind(aRowRef, nRows, aTables[i].iTable);
          for(; iRef>=0 && iRef<nRows
            && aRowRef[iRef].iTable==aTables[i].iTable; iRef++){
            j = aRowRef[iRef].iEntry;
            if( aRows[j].oldPg==aTables[i].iTable ){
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
        }else{
          for(j=0; j<nRows; j++){
            if( aRows[j].oldPg==aTables[i].iTable ){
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
    sqlite3_free(aRowRef);
    qsort(aSorted, nTables, sizeof(CatalogSerializeEntry), catalogSerializeEntryCmp);
  }else{
    sqlite3_free(aRowRef);
  }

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

  for(i=0; i<nTables; i++){
    size_t nType = aSorted[i].zType ? strlen(aSorted[i].zType) : 0;
    size_t nName = aSorted[i].zName ? strlen(aSorted[i].zName) : 0;
    size_t nTbl = aSorted[i].zTblName ? strlen(aSorted[i].zTblName) : 0;
    if( nType>0xffff || nName>0xffff || nTbl>0xffff
     || sz > 0x7FFFFFFF - (4 + 1 + PROLLY_HASH_SIZE*2 + 6
                           + (int)nType + (int)nName + (int)nTbl) ){
      sqlite3_free(aSorted);
      freeSchemaCatalogRows(aRows, nRows);
      freeCatalogEntryMeta(aMeta, nMeta);
      return SQLITE_TOOBIG;
    }
    sz += 4 + 1 + PROLLY_HASH_SIZE + PROLLY_HASH_SIZE + 6
        + (int)nType + (int)nName + (int)nTbl;
  }

  buf = sqlite3_malloc(sz);
  if( !buf ){
    sqlite3_free(aSorted);
    freeSchemaCatalogRows(aRows, nRows);
    freeCatalogEntryMeta(aMeta, nMeta);
    return SQLITE_NOMEM;
  }
  q = buf;

  *q++ = CATALOG_FORMAT_V5;
  q[0]=(u8)nTables; q[1]=(u8)(nTables>>8);
  q[2]=(u8)(nTables>>16); q[3]=(u8)(nTables>>24);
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
    q[0]=(u8)pg; q[1]=(u8)(pg>>8); q[2]=(u8)(pg>>16); q[3]=(u8)(pg>>24);
    q += 4;
    *q++ = e->flags;
    memcpy(q, e->root.data, PROLLY_HASH_SIZE);
    q += PROLLY_HASH_SIZE;
    memcpy(q, e->schemaHash.data, PROLLY_HASH_SIZE);
    q += PROLLY_HASH_SIZE;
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
  sqlite3_free(aSorted);
  freeSchemaCatalogRows(aRows, nRows);
  freeCatalogEntryMeta(aMeta, nMeta);
  *ppOut = buf;
  *pnOut = (int)(q - buf);
  return SQLITE_OK;
}

int doltliteSerializeCatalogEntriesWithFallbackSchema(
  sqlite3 *db,
  struct TableEntry *aTables,
  int nTables,
  SchemaEntry *aFallbackSchema,
  int nFallbackSchema,
  const ProllyHash *pMetaCatalog,
  u8 **ppOut,
  int *pnOut
){
  if( !db ) return SQLITE_MISUSE;
  if( db->nDb<=0 || !db->aDb[0].pBt ) return SQLITE_ERROR;
  return doltliteSerializeCatalogEntriesForBtreeImpl(
      db->aDb[0].pBt, aTables, nTables,
      aFallbackSchema, nFallbackSchema, 0, pMetaCatalog, ppOut, pnOut);
}

int doltliteSerializeCatalogEntriesForeignDomain(
  sqlite3 *db,
  struct TableEntry *aTables,
  int nTables,
  SchemaEntry *aFallbackSchema,
  int nFallbackSchema,
  u8 **ppOut,
  int *pnOut
){
  if( !db ) return SQLITE_MISUSE;
  if( db->nDb<=0 || !db->aDb[0].pBt ) return SQLITE_ERROR;
  return doltliteSerializeCatalogEntriesForBtreeImpl(
      db->aDb[0].pBt, aTables, nTables,
      aFallbackSchema, nFallbackSchema, 1, 0, ppOut, pnOut);
}

/* As above, and every virtual table row of the fallback schema is kept. */
int doltliteSerializeCatalogEntriesKeepVirtual(
  sqlite3 *db,
  struct TableEntry *aTables,
  int nTables,
  SchemaEntry *aFallbackSchema,
  int nFallbackSchema,
  u8 **ppOut,
  int *pnOut
){
  if( !db ) return SQLITE_MISUSE;
  if( db->nDb<=0 || !db->aDb[0].pBt ) return SQLITE_ERROR;
  return doltliteSerializeCatalogEntriesForBtreeImpl(
      db->aDb[0].pBt, aTables, nTables,
      aFallbackSchema, nFallbackSchema, 3, 0, ppOut, pnOut);
}

int doltliteSerializeCatalogEntriesFromCatalog(
  sqlite3 *db,
  struct TableEntry *aTables,
  int nTables,
  const ProllyHash *pSource,
  u8 **ppOut,
  int *pnOut
){
  return doltliteSerializeCatalogEntriesForBtreeImpl(
      db->aDb[0].pBt, aTables, nTables, 0, 0, 1, pSource, ppOut, pnOut);
}

static int serializeCatalogPatchRoots(Btree *pBtree, u8 **ppOut, int *pnOut){
  u8 *buf = 0;
  const u8 *pEntries;
  u8 *q;
  int nData = 0;
  int nTables = 0;
  int iFormat = 0;
  int i, nPatched = 0;
  int rc;

  if( pBtree->bSchemaChangedTxn
   || pBtree->bMasterRootChangedTxn
   || prollyHashIsEmpty(&pBtree->committedCatalogHash) ){
    return SQLITE_NOTFOUND;
  }

  if( pBtree->pCatalogCache
   && pBtree->nCatalogCache>0
   && prollyHashCompare(&pBtree->catalogCacheHash,
                        &pBtree->committedCatalogHash)==0 ){
    buf = sqlite3_malloc(pBtree->nCatalogCache);
    if( !buf ) return SQLITE_NOMEM;
    memcpy(buf, pBtree->pCatalogCache, pBtree->nCatalogCache);
    nData = pBtree->nCatalogCache;
  }else{
    rc = chunkStoreGet(pBtree->pBt->pStore, &pBtree->committedCatalogHash,
                       &buf, &nData);
    if( rc!=SQLITE_OK ){
      sqlite3_free(buf);
      return rc;
    }
  }
  if( !buf || !catalogParseHeaderEx(buf, nData, &iFormat, &nTables, &pEntries)
   || nTables!=pBtree->cat.n ){
    sqlite3_free(buf);
    return SQLITE_NOTFOUND;
  }
  if( iFormat!=CATALOG_FORMAT_V5 ){
    sqlite3_free(buf);
    return SQLITE_NOTFOUND;
  }
  putU32LE(buf + CAT_HEADER_SIZE_V3, pBtree->aMeta[BTREE_USER_VERSION]);
  putU32LE(buf + CAT_HEADER_SIZE_V3 + 4, pBtree->aMeta[BTREE_APPLICATION_ID]);

  q = buf + (pEntries - (const u8*)buf);
  for(i=0; i<nTables; i++){
    Pgno iTable;
    struct TableEntry *pTE;
    int nSkip;

    if( q + CAT_ENTRY_ITABLE_SIZE + CAT_ENTRY_FLAGS_SIZE
        + PROLLY_HASH_SIZE + PROLLY_HASH_SIZE > buf + nData ){
      sqlite3_free(buf);
      return SQLITE_NOTFOUND;
    }

    iTable = (Pgno)prollyBtreeGetU32LE(q);
    pTE = findTable(pBtree, iTable);
    if( !pTE ){
      sqlite3_free(buf);
      return SQLITE_NOTFOUND;
    }

    q += CAT_ENTRY_ITABLE_SIZE + CAT_ENTRY_FLAGS_SIZE;
    if( iTable!=1 || pBtree->bMasterRootChangedTxn ){
      memcpy(q, pTE->root.data, PROLLY_HASH_SIZE);
    }
    q += PROLLY_HASH_SIZE;
    /* Schema hash, not table numbers, distinguishes a post-checkout baseline. */
    if( iTable!=1 && memcmp(q, pTE->schemaHash.data, PROLLY_HASH_SIZE)!=0 ){
      sqlite3_free(buf);
      return SQLITE_NOTFOUND;
    }
    q += PROLLY_HASH_SIZE;
    nPatched++;

    if( iFormat!=CATALOG_FORMAT_V3 ){
      int nType, nName, nTbl;
      if( q + 6 > buf + nData ){
        sqlite3_free(buf);
        return SQLITE_NOTFOUND;
      }
      nType = q[0] | (q[1]<<8);
      nName = q[2] | (q[3]<<8);
      nTbl = q[4] | (q[5]<<8);
      q += 6;
      nSkip = nType + nName + nTbl;
    }else{
      if( q + 2 > buf + nData ){
        sqlite3_free(buf);
        return SQLITE_NOTFOUND;
      }
      nSkip = q[0] | (q[1]<<8);
      q += 2;
    }
    if( nSkip<0 || q + nSkip > buf + nData ){
      sqlite3_free(buf);
      return SQLITE_NOTFOUND;
    }
    q += nSkip;
  }

  if( q!=buf+nData || nPatched!=pBtree->cat.n ){
    sqlite3_free(buf);
    return SQLITE_NOTFOUND;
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
  rc = serializeCatalogPatchRoots(pBtree, ppOut, pnOut);
  if( rc==SQLITE_OK ) return SQLITE_OK;
  if( rc!=SQLITE_NOTFOUND ) return rc;
  if( pBtree->bMasterRootChangedTxn && !pBtree->bSchemaChangedTxn ){
    return doltliteSerializeCatalogEntriesForBtreeImpl(
        pBtree, pBtree->cat.a, pBtree->cat.n, 0, 0, 4, 0, ppOut, pnOut);
  }
  return serializeCatalog(pBtree, ppOut, pnOut);
}

void initDefaultMeta(Btree *pBtree){
  assert( pBtree!=0 );
  memset(pBtree->aMeta, 0, sizeof(pBtree->aMeta));
  pBtree->aMeta[BTREE_FILE_FORMAT] = 4;
  pBtree->aMeta[BTREE_TEXT_ENCODING] = SQLITE_UTF8;

}

/* Exclude data roots so data-only commits retain the schema cookie. Keep
** the root carrying sqlite_master. An invalid walk hashes the whole
** blob, but OOM must fail so identical bytes always give one cookie. */
static int catalogSchemaCookie(
  const u8 *data, int nData,
  int iFormat, int nTables, const u8 *pEntries,
  u32 *pCookie
){
  const u8 *q = pEntries;
  const u8 *end = data + nData;
  u8 *buf;
  int n = 0;
  int i;
  ProllyHash h;

  if( nData<0 || nData>0x7ffffff0 ){
    buf = 0;
    goto whole_blob;
  }
  buf = sqlite3_malloc(nData+16);
  if( !buf ) return SQLITE_NOMEM;
  buf[n++] = (u8)iFormat;
  buf[n++] = (u8)(nTables & 0xff);
  buf[n++] = (u8)((nTables>>8) & 0xff);
  buf[n++] = (u8)((nTables>>16) & 0xff);
  buf[n++] = (u8)((nTables>>24) & 0xff);
  for(i=0; i<nTables; i++){
    Pgno iTable;
    if( q+4+1+PROLLY_HASH_SIZE+PROLLY_HASH_SIZE > end ) goto walk_mismatch;
    iTable = (Pgno)prollyBtreeGetU32LE(q);
    memcpy(buf+n, q, 5);
    n += 5;
    q += 5;
    if( iTable<=1 ){
      memcpy(buf+n, q, PROLLY_HASH_SIZE);
      n += PROLLY_HASH_SIZE;
    }
    q += PROLLY_HASH_SIZE;
    memcpy(buf+n, q, PROLLY_HASH_SIZE);
    n += PROLLY_HASH_SIZE;
    q += PROLLY_HASH_SIZE;
    if( iFormat!=CATALOG_FORMAT_V3 ){
      int nType, nName, nTbl;
      if( q+6 > end ) goto walk_mismatch;
      nType = q[0] | (q[1]<<8);
      nName = q[2] | (q[3]<<8);
      nTbl = q[4] | (q[5]<<8);
      if( q+6+nType+nName+nTbl > end ) goto walk_mismatch;
      memcpy(buf+n, q, 6+nType+nName+nTbl);
      n += 6+nType+nName+nTbl;
      q += 6+nType+nName+nTbl;
    }else{
      int nLen;
      if( q+2 > end ) goto walk_mismatch;
      nLen = q[0] | (q[1]<<8);
      if( q+2+nLen > end ) goto walk_mismatch;
      memcpy(buf+n, q, 2+nLen);
      n += 2+nLen;
      q += 2+nLen;
    }
  }
  if( q!=end ) goto walk_mismatch;
  prollyHashCompute(buf, n, &h);
  sqlite3_free(buf);
  *pCookie = ((((u32)h.data[0])
        | ((u32)h.data[1] << 8)
        | ((u32)h.data[2] << 16)
        | ((u32)h.data[3] << 24)) | 1);
  return SQLITE_OK;

walk_mismatch:
whole_blob:
  sqlite3_free(buf);
  prollyHashCompute(data, nData, &h);
  *pCookie = ((((u32)h.data[0])
        | ((u32)h.data[1] << 8)
        | ((u32)h.data[2] << 16)
        | ((u32)h.data[3] << 24)) | 1);
  return SQLITE_OK;
}

int deserializeCatalog(Btree *pBtree, const u8 *data, int nData){
  const u8 *q = data;
  int nTables, i;
  int iFormat = 0;
  Catalog catNew;
  u32 aMetaNew[16];

  assert( pBtree!=0 );
  assert( data!=0 || nData==0 );
  {
    const u8 *pEntries;
    if( !catalogParseHeaderEx(data, nData, &iFormat, &nTables, &pEntries) ){
      return SQLITE_CORRUPT;
    }
    q = pEntries;
  }

  memset(&catNew, 0, sizeof(catNew));
  memset(aMetaNew, 0, sizeof(aMetaNew));
  aMetaNew[BTREE_FILE_FORMAT] = 4;
  aMetaNew[BTREE_TEXT_ENCODING] = SQLITE_UTF8;
  /* Keep session meta across reloads. V5 also persists user_version / app_id. */
  aMetaNew[BTREE_DEFAULT_CACHE_SIZE] = pBtree->aMeta[BTREE_DEFAULT_CACHE_SIZE];
  aMetaNew[BTREE_USER_VERSION] = pBtree->aMeta[BTREE_USER_VERSION];
  aMetaNew[BTREE_INCR_VACUUM] = pBtree->aMeta[BTREE_INCR_VACUUM];
  aMetaNew[BTREE_APPLICATION_ID] = pBtree->aMeta[BTREE_APPLICATION_ID];
  if( iFormat==CATALOG_FORMAT_V5 ){
    aMetaNew[BTREE_USER_VERSION] = prollyBtreeGetU32LE(data + CAT_HEADER_SIZE_V3);
    aMetaNew[BTREE_APPLICATION_ID] = prollyBtreeGetU32LE(data + CAT_HEADER_SIZE_V3 + 4);
  }

  {
    u32 cookie = 0;
    int rcCookie = catalogSchemaCookie(data, nData, iFormat, nTables, q,
                                       &cookie);
    if( rcCookie!=SQLITE_OK ) return rcCookie;
    aMetaNew[BTREE_SCHEMA_VERSION] = cookie;
  }

  for(i=0; i<nTables; i++){
    Pgno iTable;
    u8 flags;
    struct TableEntry *pTE;
    int nLen;
    if( q+4+1+PROLLY_HASH_SIZE+PROLLY_HASH_SIZE > data+nData ){
      catFree(&catNew);
      return SQLITE_CORRUPT;
    }
    iTable = (Pgno)prollyBtreeGetU32LE(q);
    if( iTable==(Pgno)0xffffffff ){
      catFree(&catNew);
      return SQLITE_CORRUPT;
    }
    q += 4;
    flags = *q++;
    pTE = catAdd(&catNew, iTable, flags);
    if( !pTE ){
      catFree(&catNew);
      return SQLITE_NOMEM;
    }
    memcpy(pTE->root.data, q, PROLLY_HASH_SIZE);
    q += PROLLY_HASH_SIZE;
    memcpy(pTE->schemaHash.data, q, PROLLY_HASH_SIZE);
    q += PROLLY_HASH_SIZE;
    if( iFormat!=CATALOG_FORMAT_V3 ){
      int nType, nName, nTbl;
      const u8 *pType, *pName, *pTbl;
      if( q+6 > data+nData ){
        catFree(&catNew);
        return SQLITE_CORRUPT;
      }
      nType = q[0] | (q[1]<<8); q += 2;
      nName = q[0] | (q[1]<<8); q += 2;
      nTbl = q[0] | (q[1]<<8); q += 2;
      if( q+nType+nName+nTbl > data+nData ){
        catFree(&catNew);
        return SQLITE_CORRUPT;
      }
      pType = q; q += nType;
      pName = q; q += nName;
      pTbl = q; q += nTbl;
      (void)pTbl;
      pTE->tableRootKnown = 1;
      if( nType==5 && memcmp(pType, "table", 5)==0 ){
        pTE->isTableRoot = 1;
        /* Views/triggers/vtables share table number 0; catAdd reuses the entry. */
        sqlite3_free(pTE->zName);
        pTE->zName = sqlite3_malloc(nName+1);
        if( !pTE->zName ){
          catFree(&catNew);
          return SQLITE_NOMEM;
        }
        memcpy(pTE->zName, pName, nName);
        pTE->zName[nName] = 0;
      }
    }else{
      if( q+2 > data+nData ){
        catFree(&catNew);
        return SQLITE_CORRUPT;
      }
      nLen = q[0] | (q[1]<<8); q += 2;
      if( q+nLen > data+nData ){
        catFree(&catNew);
        return SQLITE_CORRUPT;
      }
      if( nLen>0 ){
        sqlite3_free(pTE->zName);
        pTE->zName = sqlite3_malloc(nLen+1);
        if( pTE->zName ){
          memcpy(pTE->zName, q, nLen);
          pTE->zName[nLen] = 0;
        }else{
          catFree(&catNew);
          return SQLITE_NOMEM;
        }
      }
      q += nLen;
    }
  }

  if( q!=data+nData ){
    catFree(&catNew);
    return SQLITE_CORRUPT;
  }

  {
    Pgno maxCatalogTable = 0;
    for(i=0; i<catNew.n; i++){
      if( catNew.a[i].iTable > maxCatalogTable ){
        maxCatalogTable = catNew.a[i].iTable;
      }
    }
    aMetaNew[BTREE_LARGEST_ROOT_PAGE] = maxCatalogTable;
    catNew.iNextTable = maxCatalogTable >= 1 ? maxCatalogTable + 1 : 2;
  }

  if( pBtree->db ){
    int bExpired = 0;
    for(i=0; i<pBtree->cat.n && !bExpired; i++){
      struct TableEntry *pOld = &pBtree->cat.a[i];
      struct TableEntry *pNew;
      if( pOld->nocaseNulState!=1 && !pOld->orderedPlanMask ) continue;
      pNew = catFind(&catNew, pOld->iTable);
      if( !pNew || prollyHashCompare(&pOld->root, &pNew->root)!=0
       || (pOld->orderedPlanMask & ORDERED_PLAN_PENDING) ){
        sqlite3ExpirePreparedStatements(pBtree->db, 0);
        bExpired = 1;
      }
    }
    /* Plans that survive still need an offending insert to expire them. */
    for(i=0; i<pBtree->cat.n && !bExpired; i++){
      struct TableEntry *pNew = pBtree->cat.a[i].orderedPlanMask
          ? catFind(&catNew, pBtree->cat.a[i].iTable) : 0;
      if( pNew ) pNew->orderedPlanMask = pBtree->cat.a[i].orderedPlanMask;
    }
  }
  btreeFreeCatalogTables(pBtree);
  pBtree->cat = catNew;
  memcpy(pBtree->aMeta, aMetaNew, sizeof(aMetaNew));
  return SQLITE_OK;
}


static int catalogHasPinnedCursor(Btree *pBtree){
  BtCursor *p;
  for(p=pBtree->pBt->pCursor; p; p=p->pNext){
    if( p->pBtree==pBtree && p->isPinned ) return 1;
  }
  return 0;
}

static int catalogCursorPinsPending(Btree *pBtree){
  BtCursor *p;
  for(p=pBtree->pBt->pCursor; p; p=p->pNext){
    struct TableEntry *pTE;
    if( p->pBtree!=pBtree ) continue;
    if( p->eState!=CURSOR_VALID && p->eState!=CURSOR_SKIPNEXT ) continue;
    pTE = findTable(pBtree, p->pgnoRoot);
    if( pTE && pTE->pPending
     && !prollyMutMapIsEmpty((ProllyMutMap*)pTE->pPending) ){
      return 1;
    }
  }
  return 0;
}

/* A catalog read inside a running statement must leave positioned cursors
** alone: the VDBE compares against them and holds their payload without
** restoring them first. The pending edits go onto scratch roots that only
** the serialized catalog sees. A command goes on to write from the flushed
** catalog, so it keeps the real flush. */
static int serializeCatalogOverPending(Btree *pBtree, u8 **ppOut, int *pnOut){
  BtShared *pBt = pBtree->pBt;
  ProllyHash *aLive;
  int i;
  int rc = SQLITE_OK;
  /* The schema-hash scan runs SQL, so it goes before any root is swapped. */
  if( pBtree->cat.n>1 ){
    rc = doltliteUpdateSchemaHashesForBtree(pBtree);
    if( rc!=SQLITE_OK ) return rc;
  }
  aLive = sqlite3_malloc64(sizeof(ProllyHash)*(u64)(pBtree->cat.n+1));
  if( !aLive ) return SQLITE_NOMEM;
  for(i=0; i<pBtree->cat.n; i++) aLive[i] = pBtree->cat.a[i].root;
  for(i=0; rc==SQLITE_OK && i<pBtree->cat.n; i++){
    struct TableEntry *pTE = &pBtree->cat.a[i];
    ProllyMutator mut;
    if( !pTE->pPending || prollyMutMapIsEmpty((ProllyMutMap*)pTE->pPending) ){
      continue;
    }
    memset(&mut, 0, sizeof(mut));
    mut.pStore = pBt->pStore;
    mut.pCache = &pBt->cache;
    mut.oldRoot = pTE->root;
    mut.pEdits = (ProllyMutMap*)pTE->pPending;
    mut.flags = pTE->flags;
    rc = prollyMutateFlush(&mut);
    if( rc==SQLITE_OK ) pTE->root = mut.newRoot;
  }
  if( rc==SQLITE_OK ) rc = serializeCatalog(pBtree, ppOut, pnOut);
  for(i=0; i<pBtree->cat.n; i++) pBtree->cat.a[i].root = aLive[i];
  sqlite3_free(aLive);
  return rc;
}

int doltliteFlushAndSerializeBtreeCatalog(Btree *pBtree, u8 **ppOut, int *pnOut){
  BtShared *pBt;
  int rc;
  if( !pBtree || !sqlite3BtreeIsDoltliteFormat(pBtree) || !pBtree->pBt ){
    return SQLITE_ERROR;
  }
  pBt = pBtree->pBt;
  if( pBtree->inTrans==TRANS_WRITE
   && (catalogHasPinnedCursor(pBtree)
       || (!pBtree->pAtomicCommand && !pBtree->bCommandTxn
           && catalogCursorPinsPending(pBtree))) ){
    return serializeCatalogOverPending(pBtree, ppOut, pnOut);
  }
  if( pBtree->inTrans==TRANS_WRITE ){
    rc = flushAllPending(pBtree, pBt, 0);
    if( rc!=SQLITE_OK ) return rc;

    rc = flushDeferredEdits(pBtree, pBt);
    if( rc!=SQLITE_OK ) return rc;
  }

  /* Fresh connections have only runtime sqlite_master; skip hash refresh. */
  if( pBtree->cat.n>1 ){
    rc = doltliteUpdateSchemaHashesForBtree(pBtree);
    if( rc!=SQLITE_OK ) return rc;
  }
  return serializeCatalog(pBtree, ppOut, pnOut);
}

int doltliteFlushAndSerializeCatalog(sqlite3 *db, u8 **ppOut, int *pnOut){
  if( !db || db->nDb<=0 || !db->aDb[0].pBt ) return SQLITE_ERROR;
  return doltliteFlushAndSerializeBtreeCatalog(db->aDb[0].pBt, ppOut, pnOut);
}

int doltliteDeserializeCatalogForTest(sqlite3 *db, const u8 *data, int nData){
  if( !db || db->nDb<=0 || !db->aDb[0].pBt ) return SQLITE_ERROR;
  return deserializeCatalog(db->aDb[0].pBt, data, nData);
}

int doltliteLoadCatalogFromStore(ChunkStore *cs, const ProllyHash *catHash,
                                 struct TableEntry **ppTables, int *pnTables,
                                 Pgno *piNextTable){
  u8 *data = 0;
  int nData = 0;
  int rc;
  Btree temp;

  if( !cs ) return SQLITE_ERROR;
  if( prollyHashIsEmpty(catHash) ){
    *ppTables = 0;
    *pnTables = 0;
    if( piNextTable ) *piNextTable = 2;
    return SQLITE_OK;
  }

  rc = chunkStoreGet(cs, catHash, &data, &nData);
  if( rc!=SQLITE_OK ) return rc;

  memset(&temp, 0, sizeof(temp));
  rc = deserializeCatalog(&temp, data, nData);
  sqlite3_free(data);
  if( rc!=SQLITE_OK ) return rc;

  *ppTables = temp.cat.a;
  *pnTables = temp.cat.n;
  if( piNextTable ) *piNextTable = temp.cat.iNextTable;
  return SQLITE_OK;
}

int doltliteLoadCatalog(sqlite3 *db, const ProllyHash *catHash,
                        struct TableEntry **ppTables, int *pnTables,
                        Pgno *piNextTable){
  return doltliteLoadCatalogFromStore(doltliteGetChunkStore(db), catHash,
                                      ppTables, pnTables, piNextTable);
}

static int catalogLoadTableRootByName(
  sqlite3 *db,
  const ProllyHash *pCatHash,
  const char *zTableName,
  int bExact,
  ProllyHash *pRoot,
  u8 *pFlags,
  ProllyHash *pSchemaHash
){
  ChunkStore *cs = doltliteGetChunkStore(db);
  u8 *data = 0;
  int nData = 0;
  const u8 *q;
  const u8 *pEntries;
  int nTables = 0;
  int iFormat = 0;
  int nWant;
  int found = 0;
  ProllyHash foundRoot;
  ProllyHash foundSchemaHash;
  u8 foundFlags = 0;
  int i;
  int rc;

  memset(pRoot, 0, sizeof(*pRoot));
  if( pFlags ) *pFlags = 0;
  if( pSchemaHash ) memset(pSchemaHash, 0, sizeof(*pSchemaHash));
  if( !cs ) return SQLITE_ERROR;
  if( !zTableName || !pCatHash || prollyHashIsEmpty(pCatHash) ){
    return SQLITE_NOTFOUND;
  }
  nWant = (int)strlen(zTableName);

  rc = chunkStoreGet(cs, pCatHash, &data, &nData);
  if( rc!=SQLITE_OK ) return rc;
  if( !catalogParseHeaderEx(data, nData, &iFormat, &nTables, &pEntries) ){
    sqlite3_free(data);
    return SQLITE_CORRUPT;
  }

  q = pEntries;
  for(i=0; i<nTables; i++){
    u8 flags;
    ProllyHash root;
    ProllyHash schemaHash;

    if( q+CAT_ENTRY_ITABLE_SIZE+CAT_ENTRY_FLAGS_SIZE
        +PROLLY_HASH_SIZE+PROLLY_HASH_SIZE > data+nData ){
      sqlite3_free(data);
      return SQLITE_CORRUPT;
    }
    q += CAT_ENTRY_ITABLE_SIZE;
    flags = *q++;
    memcpy(root.data, q, PROLLY_HASH_SIZE);
    q += PROLLY_HASH_SIZE;
    memcpy(schemaHash.data, q, PROLLY_HASH_SIZE);
    q += PROLLY_HASH_SIZE;

    if( iFormat!=CATALOG_FORMAT_V3 ){
      int nType, nName, nTbl;
      const u8 *pType;
      const u8 *pName;
      if( q+6 > data+nData ){
        sqlite3_free(data);
        return SQLITE_CORRUPT;
      }
      nType = q[0] | (q[1]<<8);
      nName = q[2] | (q[3]<<8);
      nTbl = q[4] | (q[5]<<8);
      q += 6;
      if( q+nType+nName+nTbl > data+nData ){
        sqlite3_free(data);
        return SQLITE_CORRUPT;
      }
      pType = q;
      q += nType;
      pName = q;
      q += nName+nTbl;
      if( !found
       && nType==5 && memcmp(pType, "table", 5)==0
       && nName==nWant
       && (bExact ? memcmp(pName, zTableName, (size_t)nName)==0
                  : sqlite3_strnicmp((const char*)pName, zTableName, nName)==0) ){
        found = 1;
        memcpy(&foundRoot, &root, sizeof(foundRoot));
        memcpy(&foundSchemaHash, &schemaHash, sizeof(foundSchemaHash));
        foundFlags = flags;
      }
    }else{
      int nLen;
      const u8 *pName;
      if( q+2 > data+nData ){
        sqlite3_free(data);
        return SQLITE_CORRUPT;
      }
      nLen = q[0] | (q[1]<<8);
      q += 2;
      if( q+nLen > data+nData ){
        sqlite3_free(data);
        return SQLITE_CORRUPT;
      }
      pName = q;
      q += nLen;
      if( !found && nLen==nWant
       && (bExact ? memcmp(pName, zTableName, (size_t)nLen)==0
                  : sqlite3_strnicmp((const char*)pName, zTableName, nLen)==0) ){
        found = 1;
        memcpy(&foundRoot, &root, sizeof(foundRoot));
        memcpy(&foundSchemaHash, &schemaHash, sizeof(foundSchemaHash));
        foundFlags = flags;
      }
    }
  }

  if( q!=data+nData ){
    sqlite3_free(data);
    return SQLITE_CORRUPT;
  }
  sqlite3_free(data);
  if( !found ) return SQLITE_NOTFOUND;
  memcpy(pRoot, &foundRoot, sizeof(*pRoot));
  if( pFlags ) *pFlags = foundFlags;
  if( pSchemaHash ) memcpy(pSchemaHash, &foundSchemaHash, sizeof(*pSchemaHash));
  return SQLITE_OK;
}

/* Table-name arguments resolve case-insensitively, matching Dolt. */
int doltliteLoadTableRootByName(
  sqlite3 *db,
  const ProllyHash *pCatHash,
  const char *zTableName,
  ProllyHash *pRoot,
  u8 *pFlags,
  ProllyHash *pSchemaHash
){
  return catalogLoadTableRootByName(db, pCatHash, zTableName, 0,
                                    pRoot, pFlags, pSchemaHash);
}

/* For a filter on a table_name column, where the comparison the caller wrote
** is an ordinary BINARY one and a case variant must not match. */
int doltliteLoadTableRootByNameExact(
  sqlite3 *db,
  const ProllyHash *pCatHash,
  const char *zTableName,
  ProllyHash *pRoot,
  u8 *pFlags,
  ProllyHash *pSchemaHash
){
  return catalogLoadTableRootByName(db, pCatHash, zTableName, 1,
                                    pRoot, pFlags, pSchemaHash);
}

int doltliteLoadTableRootById(
  sqlite3 *db,
  const ProllyHash *pCatHash,
  Pgno iTable,
  ProllyHash *pRoot,
  u8 *pFlags,
  ProllyHash *pSchemaHash
){
  ChunkStore *cs = doltliteGetChunkStore(db);
  u8 *data = 0;
  int nData = 0;
  const u8 *q;
  const u8 *pEntries;
  int nTables = 0;
  int iFormat = 0;
  int i;
  int rc;

  memset(pRoot, 0, sizeof(*pRoot));
  if( pFlags ) *pFlags = 0;
  if( pSchemaHash ) memset(pSchemaHash, 0, sizeof(*pSchemaHash));
  if( !cs ) return SQLITE_ERROR;
  if( !pCatHash || iTable==0 || prollyHashIsEmpty(pCatHash) ){
    return SQLITE_NOTFOUND;
  }

  rc = chunkStoreGet(cs, pCatHash, &data, &nData);
  if( rc!=SQLITE_OK ) return rc;
  if( !catalogParseHeaderEx(data, nData, &iFormat, &nTables, &pEntries) ){
    sqlite3_free(data);
    return SQLITE_CORRUPT;
  }

  q = pEntries;
  for(i=0; i<nTables; i++){
    Pgno entryTable;
    u8 flags;
    ProllyHash root;
    ProllyHash schemaHash;

    if( q+CAT_ENTRY_ITABLE_SIZE+CAT_ENTRY_FLAGS_SIZE
        +PROLLY_HASH_SIZE+PROLLY_HASH_SIZE > data+nData ){
      sqlite3_free(data);
      return SQLITE_CORRUPT;
    }
    entryTable = (Pgno)prollyBtreeGetU32LE(q);
    q += CAT_ENTRY_ITABLE_SIZE;
    flags = *q++;
    memcpy(root.data, q, PROLLY_HASH_SIZE);
    q += PROLLY_HASH_SIZE;
    memcpy(schemaHash.data, q, PROLLY_HASH_SIZE);
    q += PROLLY_HASH_SIZE;

    if( iFormat!=CATALOG_FORMAT_V3 ){
      int nType, nName, nTbl;
      if( q+6 > data+nData ){
        sqlite3_free(data);
        return SQLITE_CORRUPT;
      }
      nType = q[0] | (q[1]<<8);
      nName = q[2] | (q[3]<<8);
      nTbl = q[4] | (q[5]<<8);
      q += 6;
      if( q+nType+nName+nTbl > data+nData ){
        sqlite3_free(data);
        return SQLITE_CORRUPT;
      }
      if( entryTable==iTable ){
        memcpy(pRoot, &root, sizeof(*pRoot));
        if( pFlags ) *pFlags = flags;
        if( pSchemaHash ) memcpy(pSchemaHash, &schemaHash, sizeof(*pSchemaHash));
        sqlite3_free(data);
        return SQLITE_OK;
      }
      q += nType+nName+nTbl;
    }else{
      int nLen;
      if( q+2 > data+nData ){
        sqlite3_free(data);
        return SQLITE_CORRUPT;
      }
      nLen = q[0] | (q[1]<<8);
      q += 2;
      if( q+nLen > data+nData ){
        sqlite3_free(data);
        return SQLITE_CORRUPT;
      }
      if( entryTable==iTable ){
        memcpy(pRoot, &root, sizeof(*pRoot));
        if( pFlags ) *pFlags = flags;
        if( pSchemaHash ) memcpy(pSchemaHash, &schemaHash, sizeof(*pSchemaHash));
        sqlite3_free(data);
        return SQLITE_OK;
      }
      q += nLen;
    }
  }

  sqlite3_free(data);
  return SQLITE_NOTFOUND;
}

void doltliteFreeCatalog(struct TableEntry *a, int n){
  int i;
  if( !a ) return;
  for(i=0; i<n; i++) sqlite3_free(a[i].zName);
  sqlite3_free(a);
}

int doltliteGetWorkingTableState(sqlite3 *db, const char *zTable,
                                 ProllyHash *pRoot, u8 *pFlags,
                                 ProllyHash *pSchemaHash){
  Btree *pBtree;
  Pgno iTable;
  struct TableEntry *pEntry;

  if( pRoot ) memset(pRoot, 0, sizeof(ProllyHash));
  if( pFlags ) *pFlags = 0;
  if( pSchemaHash ) memset(pSchemaHash, 0, sizeof(ProllyHash));

  if( !db || db->nDb<=0 || !db->aDb[0].pBt ) return SQLITE_ERROR;
  pBtree = db->aDb[0].pBt;
  if( doltliteResolveTableName(db, zTable, &iTable)!=SQLITE_OK ){
    return SQLITE_NOTFOUND;
  }
  pEntry = findTable(pBtree, iTable);
  if( !pEntry ) return SQLITE_NOTFOUND;

  if( pRoot ) memcpy(pRoot, &pEntry->root, sizeof(ProllyHash));
  if( pFlags ) *pFlags = pEntry->flags;
  if( pSchemaHash ) memcpy(pSchemaHash, &pEntry->schemaHash, sizeof(ProllyHash));
  return SQLITE_OK;
}

int doltliteResolveTableName(sqlite3 *db, const char *zTable, Pgno *piTable){
  Btree *pBtree;
  Schema *pSchema;
  HashElem *k;
  int i;
  if( !db || db->nDb<=0 ) return SQLITE_ERROR;
  pSchema = db->aDb[0].pSchema;
  if( pSchema ){
    for(k=sqliteHashFirst(&pSchema->tblHash); k; k=sqliteHashNext(k)){
      Table *pTab = (Table*)sqliteHashData(k);
      if( pTab && sqlite3_stricmp(pTab->zName, zTable)==0 ){
        *piTable = pTab->tnum;
        return SQLITE_OK;
      }
    }
    if( DbHasProperty(db, 0, DB_SchemaLoaded) ) return SQLITE_ERROR;
  }
  pBtree = db->aDb[0].pBt;
  if( pBtree && pBtree->cat.a ){
    for(i=0; i<pBtree->cat.n; i++){
      if( pBtree->cat.a[i].zName
       && sqlite3_stricmp(pBtree->cat.a[i].zName, zTable)==0 ){
        *piTable = pBtree->cat.a[i].iTable;
        return SQLITE_OK;
      }
    }
  }
  return SQLITE_ERROR;
}

char *doltliteResolveTableNumber(sqlite3 *db, Pgno iTable){
  const char *z = findTableNumberName(db, iTable);
  return z ? sqlite3_mprintf("%s", z) : 0;
}

int doltliteMaterializeEmptyCatalog(sqlite3 *db, ProllyHash *pCatHash){
  struct TableEntry master;
  u8 *pData = 0;
  int nData = 0;
  int rc;

  if( !prollyHashIsEmpty(pCatHash) ) return SQLITE_OK;
  memset(&master, 0, sizeof(master));
  master.iTable = 1;
  master.flags = PROLLY_NODE_INTKEY;
  rc = doltliteSerializeCatalogEntries(db, &master, 1, &pData, &nData);
  if( rc==SQLITE_OK ){
    rc = chunkStorePut(doltliteGetChunkStore(db), pData, nData, pCatHash);
  }
  sqlite3_free(pData);
  return rc;
}

int doltliteSwitchCatalog(sqlite3 *db, const ProllyHash *catHash){
  BtShared *pBt = doltliteGetBtShared(db);
  Btree *pBtree;
  ChunkStore *cs;
  u8 *data = 0;
  int nData = 0;
  int rc;

  assert( catHash!=0 );
  if( !pBt ) return SQLITE_ERROR;
  if( !db || db->nDb<=0 || !db->aDb[0].pBt ) return SQLITE_ERROR;
  pBtree = db->aDb[0].pBt;
  cs = pBt->pStore;

  if( prollyHashIsEmpty(catHash) ) return SQLITE_OK;

  rc = doltliteVcScanSwapCheck(db, catHash);
  if( rc==SQLITE_DONE ) return SQLITE_OK;
  if( rc!=SQLITE_OK ) return rc;

  rc = chunkStoreGet(cs, catHash, &data, &nData);
  if( rc!=SQLITE_OK ) return rc;

  invalidateCursorsFinished(db, pBt);

  rc = deserializeCatalog(pBtree, data, nData);
  sqlite3_free(data);
  if( rc!=SQLITE_OK ) return rc;

  pBtree->bMasterRootChangedTxn = 1;
  btreeBumpLocalDataVersion(pBtree);

  if( pBtree->db ){
    sqlite3ExpirePreparedStatements(pBtree->db, 0);
    sqlite3ResetAllSchemasOfConnection(pBtree->db);
  }else{
    invalidateSchema(pBtree);
  }

  return SQLITE_OK;
}

static int hardReset(sqlite3 *db, const ProllyHash *catHash, int persist){
  BtShared *pBt = doltliteGetBtShared(db);
  Btree *pBtree;
  ChunkStore *cs;
  u8 *oldCatData = 0;
  int nOldCatData = 0;
  ProllyHash oldStagedCatalog;
  u8 oldIsMerging;
  ProllyHash oldMergeCommitHash;
  ProllyHash oldConflictsCatalogHash;
  u8 *data = 0;
  int nData = 0;
  int bKeepCatalog = 0;
  int rc;

  if( !pBt ) return SQLITE_ERROR;
  if( !db || db->nDb<=0 || !db->aDb[0].pBt ) return SQLITE_ERROR;
  pBtree = db->aDb[0].pBt;
  cs = pBt->pStore;

  if( prollyHashIsEmpty(catHash) ) return SQLITE_OK;
  rc = doltliteVcScanSwapCheck(db, catHash);
  if( rc==SQLITE_DONE ){
    bKeepCatalog = 1;
  }else if( rc!=SQLITE_OK ){
    return rc;
  }

  rc = serializeCatalog(pBtree, &oldCatData, &nOldCatData);
  if( rc!=SQLITE_OK ) return rc;
  rc = chunkStoreGet(cs, catHash, &data, &nData);
  if( rc!=SQLITE_OK ){
    sqlite3_free(oldCatData);
    return rc;
  }

  oldStagedCatalog = pBtree->vc.stagedCatalog;
  oldIsMerging = pBtree->vc.isMerging;
  oldMergeCommitHash = pBtree->vc.mergeCommitHash;
  oldConflictsCatalogHash = pBtree->vc.conflictsCatalogHash;

  if( bKeepCatalog ){
    sqlite3_free(data);
    rc = SQLITE_OK;
  }else{
    invalidateCursorsFinished(db, pBt);
    rc = deserializeCatalog(pBtree, data, nData);
    sqlite3_free(data);
  }
  if( rc!=SQLITE_OK ){
    btreeFreeCatalogTables(pBtree);
    if( oldCatData
     && deserializeCatalog(pBtree, oldCatData, nOldCatData)!=SQLITE_OK ){
      btreeFreeCatalogTables(pBtree);
      memset(&pBtree->committedCatalogHash, 0,
             sizeof(pBtree->committedCatalogHash));
      pBtree->bCatalogDropped = 1;
      pBtree->bForceCatalogReload = 1;
      pBtree->iLoadedWorkingStateVersion = pBt->iWorkingStateVersion - 1;
      resetConnectionSchema(pBtree);
    }
    sqlite3_free(oldCatData);
    pBtree->vc.stagedCatalog = oldStagedCatalog;
    pBtree->vc.isMerging = oldIsMerging;
    pBtree->vc.mergeCommitHash = oldMergeCommitHash;
    pBtree->vc.conflictsCatalogHash = oldConflictsCatalogHash;
    return rc;
  }

  if( !bKeepCatalog ){
    pBtree->bMasterRootChangedTxn = 1;
    btreeBumpLocalDataVersion(pBtree);
    resetConnectionSchema(pBtree);
  }

  memcpy(&pBtree->vc.stagedCatalog, catHash, sizeof(ProllyHash));

  if( !persist ){
    sqlite3_free(oldCatData);
    return SQLITE_OK;
  }

  {
    const char *zBr = pBtree->zBranch ? pBtree->zBranch : "main";
    rc = btreeWriteWorkingState(cs, zBr, catHash, NULL);
  }
  if( rc==SQLITE_OK ){
    rc = chunkStoreSerializeRefs(cs);
  }
  if( rc==SQLITE_OK ){
    rc = chunkStoreCommitWithBusyHandler(cs, prollyInvokeBusyHandler, pBt);
  }
  if( rc!=SQLITE_OK && bKeepCatalog ){
    pBtree->vc.stagedCatalog = oldStagedCatalog;
    pBtree->vc.isMerging = oldIsMerging;
    pBtree->vc.mergeCommitHash = oldMergeCommitHash;
    pBtree->vc.conflictsCatalogHash = oldConflictsCatalogHash;
    chunkStoreRollback(cs);
    sqlite3_free(oldCatData);
    return rc;
  }
  if( rc!=SQLITE_OK ){
    btreeFreeCatalogTables(pBtree);
    if( oldCatData
     && deserializeCatalog(pBtree, oldCatData, nOldCatData)!=SQLITE_OK ){
      btreeFreeCatalogTables(pBtree);
      memset(&pBtree->committedCatalogHash, 0,
             sizeof(pBtree->committedCatalogHash));
      pBtree->bCatalogDropped = 1;
      pBtree->bForceCatalogReload = 1;
      pBtree->iLoadedWorkingStateVersion = pBt->iWorkingStateVersion - 1;
    }
    pBtree->vc.stagedCatalog = oldStagedCatalog;
    pBtree->vc.isMerging = oldIsMerging;
    pBtree->vc.mergeCommitHash = oldMergeCommitHash;
    pBtree->vc.conflictsCatalogHash = oldConflictsCatalogHash;
    resetConnectionSchema(pBtree);
    btreeBumpLocalDataVersion(pBtree);
    chunkStoreRollback(cs);
    sqlite3_free(oldCatData);
    return rc;
  }

  sqlite3_free(oldCatData);
  return SQLITE_OK;
}

int doltliteHardReset(sqlite3 *db, const ProllyHash *catHash){
  return hardReset(db, catHash, 1);
}

int doltliteApplyHardReset(sqlite3 *db, const ProllyHash *catHash){
  return hardReset(db, catHash, 0);
}

int doltliteUpdateBranchWorkingState(sqlite3 *db, const char *zBranch,
                                     const ProllyHash *pCatHash,
                                     const ProllyHash *pCommitHash){
  ChunkStore *cs = doltliteGetChunkStore(db);
  if( !cs ) return SQLITE_ERROR;
  return btreeWriteWorkingState(cs, zBranch, pCatHash, pCommitHash);
}

int doltliteWriteBranchCleanWorkingState(sqlite3 *db, const char *zBranch,
                                         const ProllyHash *pCatHash,
                                         const ProllyHash *pCommitHash){
  ChunkStore *cs = doltliteGetChunkStore(db);
  ProllyHash emptyHash;
  if( !cs ) return SQLITE_ERROR;
  memset(&emptyHash, 0, sizeof(emptyHash));
  return btreeStoreWorkingSetBlob(cs, zBranch, pCatHash, pCommitHash,
                                  &emptyHash, 0,
                                  &emptyHash, &emptyHash,
                                  0, &emptyHash, &emptyHash,
                                  0, 0, &emptyHash);
}

/*
** SQLITE_DBCONFIG_RESET_DATABASE + VACUUM: drop every stored object on the
** current branch working catalog so sqlite_master is empty, and zero
** user_version and application_id. HEAD commits and other branches are
** unchanged; dolt_reset('--hard') restores this branch from HEAD.
*/
int doltliteVacuumResetCurrentBranch(sqlite3 *db, int iDb, char **pzErrMsg){
  Btree *p;
  struct TableEntry *pMaster;
  Pgno *aDrop = 0;
  int nDrop = 0, nCat, i, iMoved = 0, rc;
  u32 cacheSize = 0;

  if( !db || iDb<0 || iDb>=db->nDb || !db->aDb[iDb].pBt ){
    sqlite3SetString(pzErrMsg, db, "unable to reset database");
    return SQLITE_ERROR;
  }
  p = db->aDb[iDb].pBt;
  if( sqlite3BtreeIsReadonly(p) ){
    sqlite3SetString(pzErrMsg, db, sqlite3ErrStr(SQLITE_READONLY));
    return SQLITE_READONLY;
  }

  sqlite3BtreeGetMeta(p, BTREE_DEFAULT_CACHE_SIZE, &cacheSize);

  rc = sqlite3BtreeBeginTrans(p, 2, 0);
  if( rc!=SQLITE_OK ){
    sqlite3SetString(pzErrMsg, db, sqlite3ErrStr(rc));
    return rc;
  }

  invalidateCursors(p->pBt, 0, SQLITE_ABORT);

  nCat = p->cat.n;
  if( nCat>0 ){
    aDrop = sqlite3_malloc64(sizeof(Pgno)*(sqlite3_int64)nCat);
    if( !aDrop ){
      sqlite3BtreeRollback(p, SQLITE_NOMEM, 1);
      sqlite3SetString(pzErrMsg, db, sqlite3ErrStr(SQLITE_NOMEM));
      return SQLITE_NOMEM;
    }
    for(i=0; i<nCat; i++){
      if( p->cat.a[i].iTable!=1 ){
        aDrop[nDrop++] = p->cat.a[i].iTable;
      }
    }
  }
  for(i=0; i<nDrop && rc==SQLITE_OK; i++){
    rc = sqlite3BtreeDropTable(p, (int)aDrop[i], &iMoved);
  }
  sqlite3_free(aDrop);
  if( rc==SQLITE_OK ){
    pMaster = findTable(p, 1);
    if( pMaster && pMaster->pPending ){
      ProllyMutMap *pMap = (ProllyMutMap*)pMaster->pPending;
      prollyMutMapFree(pMap);
      sqlite3_free(pMap);
      pMaster->pPending = 0;
      refreshCursorMutMapAliases(p, p->pBt, 1, 0);
    }
    rc = sqlite3BtreeNewDb(p);
  }
  if( rc==SQLITE_OK ){
    rc = sqlite3BtreeUpdateMeta(p, BTREE_DEFAULT_CACHE_SIZE, cacheSize);
  }
  if( rc==SQLITE_OK ){
    u32 schemaVersion = 0;
    sqlite3BtreeGetMeta(p, BTREE_SCHEMA_VERSION, &schemaVersion);
    rc = sqlite3BtreeUpdateMeta(p, BTREE_SCHEMA_VERSION, schemaVersion+1);
  }
  if( rc!=SQLITE_OK ){
    sqlite3BtreeRollback(p, rc, 1);
    sqlite3SetString(pzErrMsg, db, sqlite3ErrStr(rc));
    return rc;
  }

  rc = sqlite3BtreeCommit(p);
  if( rc!=SQLITE_OK && p->inTrans==TRANS_WRITE ){
    sqlite3BtreeRollback(p, rc, 1);
  }
  sqlite3ExpirePreparedStatements(db, 0);
  sqlite3ResetAllSchemasOfConnection(db);
  if( rc!=SQLITE_OK ){
    sqlite3SetString(pzErrMsg, db, sqlite3ErrStr(rc));
  }
  return rc;
}

#endif /* DOLTLITE_PROLLY */
