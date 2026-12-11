#ifdef DOLTLITE_PROLLY

#include "prolly_btree_int.h"
#include "../ext/blake3/blake3.h"

void *catNameSlabAlloc(u64 nBytes, char **ppBase, char **ppEnd);
void catNameSlabFinish(void *pRaw, int nRef);
void catFreeEntryNames(struct TableEntry *a, int n);

void catRemove(Catalog *cat, Pgno iTable){
  int i;
  assert( cat!=0 );
  for(i=0; i<cat->n; i++){
    if( cat->a[i].iTable==iTable ){
      catFreeEntryNames(&cat->a[i], 1);
      tableEntryFreePending(&cat->a[i]);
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
  catFreeEntryNames(cat->a, cat->n);
  for(k=0; k<cat->n; k++){
    tableEntryFreePending(&cat->a[k]);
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

static void faultCursor(BtCursor *p, int errCode){
  p->eState = CURSOR_FAULT;
  p->skipNext = errCode;
  p->pMutMap = 0;
  CLEAR_CACHED_PAYLOAD(p);
  clearMergeCursorState(p);
  prollyCursorReleaseAll(&p->pCur);
}

void invalidateCursors(BtShared *pBt, Pgno iTable, int errCode){
  BtCursor *p;
  assert( pBt!=0 );
  for(p=pBt->pCursor; p; p=p->pNext){
    if( iTable==0 || p->pgnoRoot==iTable ){
      faultCursor(p, errCode);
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
  if( !btreeCleanCommittedCatalogHash(pBtree, &live) ){
    rc = doltliteFlushAndSerializeBtreeCatalog(pBtree, &catData, &nCatData);
    if( rc==SQLITE_OK ){
      rc = chunkStorePut(pBtree->pBt->pStore, catData, nCatData, &live);
    }
    sqlite3_free(catData);
    if( rc!=SQLITE_OK ) return rc;
  }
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
    faultCursor(p, SQLITE_ABORT);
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
    faultCursor(p, SQLITE_ABORT);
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

void initDefaultMeta(Btree *pBtree){
  assert( pBtree!=0 );
  memset(pBtree->aMeta, 0, sizeof(pBtree->aMeta));
  pBtree->aMeta[BTREE_FILE_FORMAT] = 4;
  pBtree->aMeta[BTREE_TEXT_ENCODING] = SQLITE_UTF8;

}

/* Content-addressed (catalogHash -> schemaCookie) cache. Keyed by the full
** 20-byte BLAKE3 hash already verified by csGet(); cookie is a pure function
** of those bytes so entries never go stale and need no heap allocation. */
#define CAT_COOKIE_CACHE_SZ 16
static struct { u8 valid; ProllyHash hash; u32 cookie; } aCatCookieCache[CAT_COOKIE_CACHE_SZ];

static int catCookieCacheLookup(const ProllyHash *pHash, u32 *pCookie){
  sqlite3_mutex *pMtx = sqlite3MutexAlloc(SQLITE_MUTEX_STATIC_APP2);
  int idx = pHash->data[0] & (CAT_COOKIE_CACHE_SZ - 1), hit = 0;
  sqlite3_mutex_enter(pMtx);
  if( aCatCookieCache[idx].valid
   && prollyHashCompare(&aCatCookieCache[idx].hash, pHash)==0 ){
    *pCookie = aCatCookieCache[idx].cookie; hit = 1;
  }
  sqlite3_mutex_leave(pMtx);
  return hit;
}

static void catCookieCacheStore(const ProllyHash *pHash, u32 cookie){
  sqlite3_mutex *pMtx = sqlite3MutexAlloc(SQLITE_MUTEX_STATIC_APP2);
  int idx = pHash->data[0] & (CAT_COOKIE_CACHE_SZ - 1);
  sqlite3_mutex_enter(pMtx);
  aCatCookieCache[idx].valid = 1;
  aCatCookieCache[idx].hash = *pHash;
  aCatCookieCache[idx].cookie = cookie;
  sqlite3_mutex_leave(pMtx);
}

/* Stream bytes into a 4 KiB stack buffer before feeding blake3_hasher so
** schema-cookie hashing avoids heap allocation and engages SIMD BLAKE3. */
#define CAT_COOKIE_BUF_SZ 4096
static void catCookieFeed(
  blake3_hasher *pH, u8 *aBuf, int *pnBuf, const u8 *pIn, int nIn
){
  int nBuf = *pnBuf;
  if( nBuf + nIn <= CAT_COOKIE_BUF_SZ ){
    memcpy(aBuf + nBuf, pIn, (size_t)nIn);
    *pnBuf = nBuf + nIn;
    return;
  }
  if( nBuf > 0 ){ blake3_hasher_update(pH, aBuf, (size_t)nBuf); *pnBuf = 0; }
  if( nIn >= CAT_COOKIE_BUF_SZ ){ blake3_hasher_update(pH, pIn, (size_t)nIn); }
  else{ memcpy(aBuf, pIn, (size_t)nIn); *pnBuf = nIn; }
}

static int catSortAndDedup(Catalog *pCat){
  static const int aGap[] = { 701, 301, 132, 57, 23, 10, 4, 1 };
  int n = pCat->n, g, i, j, out = 0, deadPos = pCat->n;
  u64 aStack[256], *aKey = aStack;
  u32 aPermStack[256], *aPerm = aPermStack;
  if( n<=1 ) return SQLITE_OK;
  if( n>(int)ArraySize(aStack) ){
    aKey = (u64*)sqlite3_malloc64((u64)n * sizeof(u64));
    aPerm = aKey ? (u32*)sqlite3_malloc64((u64)n * sizeof(u32)) : 0;
    if( !aPerm ){ sqlite3_free(aKey); return SQLITE_NOMEM; }
  }
  for(i=0; i<n; i++) aKey[i] = ((u64)pCat->a[i].iTable << 32) | (u32)i;
  for(g=0; g<(int)ArraySize(aGap); g++){
    int gap = aGap[g];
    for(i=gap; i<n; i++){
      u64 k = aKey[i];
      for(j=i; j>=gap && aKey[j-gap]>k; j-=gap) aKey[j] = aKey[j-gap];
      aKey[j] = k;
    }
  }
  for(i=0; i<n; i++){
    u32 idx = (u32)(aKey[i] & 0xffffffffu);
    if( i+1<n && (aKey[i]>>32)==(aKey[i+1]>>32) ){
      catFreeEntryNames(&pCat->a[idx], 1);
      aPerm[--deadPos] = idx;
    }else{ aPerm[out++] = idx; }
  }
  for(i=0; i<n; i++){
    int cur = i; struct TableEntry tmp;
    if( aPerm[i] & 0x80000000u ) continue;
    if( (int)aPerm[i]==i ){ aPerm[i] |= 0x80000000u; continue; }
    tmp = pCat->a[i];
    for(;;){
      int nxt = (int)(aPerm[cur] & 0x7fffffffu);
      aPerm[cur] |= 0x80000000u;
      if( nxt==i ){ pCat->a[cur] = tmp; break; }
      pCat->a[cur] = pCat->a[nxt]; cur = nxt;
    }
  }
  pCat->n = out;
  if( aKey!=aStack ){ sqlite3_free(aKey); sqlite3_free(aPerm); }
  return SQLITE_OK;
}

static int catPrescanNames(
  const u8 *pScan, const u8 *pEnd, int iFormat, int nTables, u64 *pnNameBytes
){
  int i; u64 nBytes = 0;
  for(i=0; i<nTables; i++){
    CatalogRawEntry e;
    if( !catalogReadEntry(&pScan, pEnd, iFormat, &e)
     || (Pgno)e.iTable==(Pgno)0xffffffff ) return SQLITE_CORRUPT;
    if( iFormat!=CATALOG_FORMAT_V3 ){
      if( e.nType==5 && memcmp(e.pType, "table", 5)==0 ) nBytes += (u64)e.nName + 1;
    }else if( e.nName>0 ){ nBytes += (u64)e.nName + 1; }
  }
  if( pScan!=pEnd ) return SQLITE_CORRUPT;
  *pnNameBytes = nBytes;
  return SQLITE_OK;
}

static int deserializeCatalogEx(
  Btree *pBtree, const u8 *data, int nData,
  int bRecordHash, const ProllyHash *pKnownHash
){
  const u8 *q = data;
  int nTables, i, iFormat = 0, bCanonicalV5 = 0, bNonZeroSorted = 1, iZeroIdx = -1;
  Pgno prevNonZero = 0;
  Catalog catNew;
  void *pSlab = 0;
  char *pSlabBase = 0, *pSlabEnd = 0, *pNameDst = 0;
  int nSlabRef = 0, nCookieBuf = 0, bStreamCookie = 0, bHaveCookie = 0;
  u64 nNameBytes = 0;
  u32 aMetaNew[16], cachedCookie = 0;
  blake3_hasher cookieHasher;
  u8 aCookieBuf[CAT_COOKIE_BUF_SZ];

  assert( pBtree!=0 && (data!=0 || nData==0) );
  if( !catalogParseHeaderEx(data, nData, &iFormat, &nTables, &q)
   || nTables > nData / 40 + 1
   || catPrescanNames(q, data+nData, iFormat, nTables, &nNameBytes)!=SQLITE_OK ){
    return SQLITE_CORRUPT;
  }

  memset(&catNew, 0, sizeof(catNew));
  memset(aMetaNew, 0, sizeof(aMetaNew));
  aMetaNew[BTREE_FILE_FORMAT] = 4; aMetaNew[BTREE_TEXT_ENCODING] = SQLITE_UTF8;
  /* Keep session meta across reloads. V5 also persists user_version / app_id. */
  aMetaNew[BTREE_DEFAULT_CACHE_SIZE] = pBtree->aMeta[BTREE_DEFAULT_CACHE_SIZE];
  aMetaNew[BTREE_USER_VERSION] = pBtree->aMeta[BTREE_USER_VERSION];
  aMetaNew[BTREE_INCR_VACUUM] = pBtree->aMeta[BTREE_INCR_VACUUM];
  aMetaNew[BTREE_APPLICATION_ID] = pBtree->aMeta[BTREE_APPLICATION_ID];
  if( iFormat==CATALOG_FORMAT_V5 ){
    aMetaNew[BTREE_USER_VERSION] = prollyBtreeGetU32LE(data + CAT_HEADER_SIZE_V3);
    aMetaNew[BTREE_APPLICATION_ID] = prollyBtreeGetU32LE(data + CAT_HEADER_SIZE_V3 + 4);
  }
  if( pKnownHash && catCookieCacheLookup(pKnownHash, &cachedCookie) ){ bHaveCookie = 1; }
  else{
    u8 aHdr[5]; aHdr[0] = (u8)iFormat; putU32LE(aHdr + 1, (u32)nTables);
    blake3_hasher_init(&cookieHasher);
    catCookieFeed(&cookieHasher, aCookieBuf, &nCookieBuf, aHdr, 5);
    bStreamCookie = 1;
  }
  if( nTables>0 ){
    catNew.a = (struct TableEntry*)sqlite3_malloc64((u64)nTables * sizeof(struct TableEntry));
    if( !catNew.a ) return SQLITE_NOMEM;
    catNew.nAlloc = nTables;
    /* Pack names in a slab for live Btree catalogs only (bRecordHash!=0). */
    if( bRecordHash && nNameBytes>0 ){
      pSlab = catNameSlabAlloc(nNameBytes, &pSlabBase, &pSlabEnd);
      if( !pSlab ){ sqlite3_free(catNew.a); return SQLITE_NOMEM; }
      pNameDst = pSlabBase;
    }
  }

  bCanonicalV5 = (iFormat==CATALOG_FORMAT_V5 && nTables>=1);
  for(i=0; i<nTables; i++){
    CatalogRawEntry e;
    struct TableEntry *pTE;
    const u8 *pEntryStart = q;
    int bSetName = 0, ok = catalogReadEntry(&q, data+nData, iFormat, &e);
    assert( ok ); (void)ok;
    if( bStreamCookie ){
      if( e.iTable<=1 ){
        catCookieFeed(&cookieHasher, aCookieBuf, &nCookieBuf, pEntryStart,
                      5 + PROLLY_HASH_SIZE + PROLLY_HASH_SIZE + e.nStrSection);
      }else{
        catCookieFeed(&cookieHasher, aCookieBuf, &nCookieBuf, pEntryStart, 5);
        catCookieFeed(&cookieHasher, aCookieBuf, &nCookieBuf, e.pSchemaHash,
                      PROLLY_HASH_SIZE + e.nStrSection);
      }
    }
    if( bCanonicalV5 ){
      if( i==0 ){
        if( e.iTable!=1 || e.nType!=7 || memcmp(e.pType, "catalog", 7)!=0
         || e.nName!=13 || memcmp(e.pName, "sqlite_master", 13)!=0 || e.nTbl!=0 ){
          bCanonicalV5 = 0;
        }
      }else if( e.iTable<=1 || (e.nType==7 && memcmp(e.pType, "unknown", 7)==0) ){
        bCanonicalV5 = 0;
      }
    }
    if( e.iTable==0 && iZeroIdx>=0 ){
      pTE = &catNew.a[iZeroIdx]; pTE->flags = e.flags;
    }else{
      assert( catNew.n < catNew.nAlloc );
      if( e.iTable==0 ){ iZeroIdx = catNew.n; }
      else{ if( prevNonZero >= (Pgno)e.iTable ) bNonZeroSorted = 0; prevNonZero = (Pgno)e.iTable; }
      pTE = &catNew.a[catNew.n++];
      memset(pTE, 0, sizeof(*pTE));
      pTE->iTable = (Pgno)e.iTable; pTE->flags = e.flags;
    }
    memcpy(pTE->root.data, e.pRoot, PROLLY_HASH_SIZE);
    memcpy(pTE->schemaHash.data, e.pSchemaHash, PROLLY_HASH_SIZE);
    if( iFormat!=CATALOG_FORMAT_V3 ){
      pTE->tableRootKnown = 1;
      if( e.nType==5 && memcmp(e.pType, "table", 5)==0 ){ pTE->isTableRoot = 1; bSetName = 1; }
    }else if( e.nName>0 ){ bSetName = 1; }
    if( bSetName ){
      if( pSlab ){
        assert( pNameDst + e.nName + 1 <= pSlabEnd );
        if( pTE->zName ){ assert( pTE->zName>=pSlabBase && pTE->zName<pSlabEnd ); nSlabRef--; }
        memcpy(pNameDst, e.pName, (size_t)e.nName); pNameDst[e.nName] = 0;
        pTE->zName = pNameDst; pNameDst += e.nName + 1; nSlabRef++;
      }else{
        char *zCopy = (char*)sqlite3_malloc(e.nName + 1);
        if( !zCopy ){ catFree(&catNew); return SQLITE_NOMEM; }
        memcpy(zCopy, e.pName, (size_t)e.nName); zCopy[e.nName] = 0;
        sqlite3_free(pTE->zName); pTE->zName = zCopy;
      }
    }
  }
  catNameSlabFinish(pSlab, nSlabRef);
  if( bNonZeroSorted && iZeroIdx>0 ){
    struct TableEntry z = catNew.a[iZeroIdx];
    memmove(&catNew.a[1], &catNew.a[0], (size_t)iZeroIdx * sizeof(struct TableEntry));
    catNew.a[0] = z;
  }else if( !bNonZeroSorted && catSortAndDedup(&catNew)!=SQLITE_OK ){ catFree(&catNew); return SQLITE_NOMEM; }
  if( bHaveCookie ){ aMetaNew[BTREE_SCHEMA_VERSION] = cachedCookie; }
  else{
    ProllyHash cookieHash;
    if( nCookieBuf > 0 ) blake3_hasher_update(&cookieHasher, aCookieBuf, (size_t)nCookieBuf);
    blake3_hasher_finalize(&cookieHasher, cookieHash.data, PROLLY_HASH_SIZE);
    aMetaNew[BTREE_SCHEMA_VERSION] = prollyBtreeGetU32LE(cookieHash.data) | 1;
    if( pKnownHash ) catCookieCacheStore(pKnownHash, aMetaNew[BTREE_SCHEMA_VERSION]);
  }
  if( catNew.n!=nTables ) bCanonicalV5 = 0;
  {
    Pgno maxCatalogTable = catNew.n>0 ? catNew.a[catNew.n-1].iTable : 0;
    aMetaNew[BTREE_LARGEST_ROOT_PAGE] = maxCatalogTable;
    catNew.iNextTable = maxCatalogTable >= 1 ? maxCatalogTable + 1 : 2;
  }
  if( pBtree->db ){
    int bExpired = 0;
    for(i=0; i<pBtree->cat.n && !bExpired; i++){
      struct TableEntry *pOld = &pBtree->cat.a[i], *pNew;
      if( pOld->nocaseNulState!=1 && !pOld->orderedPlanMask ) continue;
      pNew = catFind(&catNew, pOld->iTable);
      if( !pNew || prollyHashCompare(&pOld->root, &pNew->root)!=0
       || (pOld->orderedPlanMask & ORDERED_PLAN_PENDING) ){
        sqlite3ExpirePreparedStatements(pBtree->db, 0);
        bExpired = 1;
      }
    }
    for(i=0; i<pBtree->cat.n && !bExpired; i++){
      struct TableEntry *pNew = pBtree->cat.a[i].orderedPlanMask
          ? catFind(&catNew, pBtree->cat.a[i].iTable) : 0;
      if( pNew ) pNew->orderedPlanMask = pBtree->cat.a[i].orderedPlanMask;
    }
  }
  btreeFreeCatalogTables(pBtree);
  pBtree->cat = catNew;
  memcpy(pBtree->aMeta, aMetaNew, sizeof(aMetaNew));
  pBtree->bLoadedCatalogV5 = 0;
  pBtree->loadedCatalogN = 0;
  pBtree->loadedUserVersion = 0;
  pBtree->loadedAppId = 0;
  memset(&pBtree->loadedCatalogHash, 0, sizeof(pBtree->loadedCatalogHash));
  if( bRecordHash ){
    if( bCanonicalV5 ){
      if( pKnownHash ) pBtree->loadedCatalogHash = *pKnownHash;
      else prollyHashCompute(data, nData, &pBtree->loadedCatalogHash);
      pBtree->loadedCatalogN = catNew.n;
      pBtree->loadedUserVersion = aMetaNew[BTREE_USER_VERSION];
      pBtree->loadedAppId = aMetaNew[BTREE_APPLICATION_ID];
      pBtree->bLoadedCatalogV5 = 1;
    }
    if( pBtree->pCatalogCache
     && (!bCanonicalV5
         || prollyHashCompare(&pBtree->loadedCatalogHash, &pBtree->catalogCacheHash)!=0) ){
      btreeClearCatalogCache(pBtree);
    }
  }
  return SQLITE_OK;
}

int deserializeCatalogWithHash(
  Btree *pBtree, const u8 *data, int nData, const ProllyHash *pHash
){
  return deserializeCatalogEx(pBtree, data, nData, 1, pHash);
}

int deserializeCatalog(Btree *pBtree, const u8 *data, int nData){
  return deserializeCatalogEx(pBtree, data, nData, 1, 0);
}

static int btreeCatalogCacheMatchesCommitted(const Btree *pBtree){
  return pBtree->pCatalogCache
      && pBtree->nCatalogCache>=CAT_HEADER_SIZE_V5
      && pBtree->pCatalogCache[0]==CATALOG_FORMAT_V5
      && prollyHashCompare(&pBtree->catalogCacheHash,
                           &pBtree->committedCatalogHash)==0;
}

static int btreeCommittedCatalogIsCanonicalV5(const Btree *pBtree){
  if( !pBtree || prollyHashIsEmpty(&pBtree->committedCatalogHash) ) return 0;
  return btreeCatalogCacheMatchesCommitted(pBtree)
      || (pBtree->bLoadedCatalogV5
          && prollyHashCompare(&pBtree->loadedCatalogHash,
                               &pBtree->committedCatalogHash)==0);
}

int btreeCleanCommittedCatalogHash(Btree *pBtree, ProllyHash *pOut){
  const ProllyHash *pClean = 0;
  if( !pBtree || !sqlite3BtreeIsDoltliteFormat(pBtree) || !pBtree->pBt ) return 0;
  if( pBtree->db && pBtree->db->xAuth ) return 0;
  if( pBtree->bCatalogDropped || pBtree->bForceCatalogReload
   || pBtree->bSchemaChangedTxn || pBtree->bMasterRootChangedTxn
   || pBtree->bTxnWrote ){
    return 0;
  }
  if( prollyHashIsEmpty(&pBtree->committedCatalogHash) ){
    if( !pBtree->bLoadedCatalogV5
     || pBtree->loadedCatalogN!=pBtree->cat.n
     || pBtree->aMeta[BTREE_USER_VERSION]!=pBtree->loadedUserVersion
     || pBtree->aMeta[BTREE_APPLICATION_ID]!=pBtree->loadedAppId ){
      return 0;
    }
    pClean = &pBtree->loadedCatalogHash;
  }else{
    if( pBtree->aMeta[BTREE_USER_VERSION]!=pBtree->committedAMeta[BTREE_USER_VERSION]
     || pBtree->aMeta[BTREE_APPLICATION_ID]!=pBtree->committedAMeta[BTREE_APPLICATION_ID] ){
      return 0;
    }
    if( btreeCatalogCacheMatchesCommitted(pBtree) ){
      if( (int)prollyBtreeGetU32LE(pBtree->pCatalogCache + 1)!=pBtree->cat.n ) return 0;
      pClean = &pBtree->committedCatalogHash;
    }else if( pBtree->bLoadedCatalogV5
     && prollyHashCompare(&pBtree->loadedCatalogHash,
                          &pBtree->committedCatalogHash)==0 ){
      if( pBtree->loadedCatalogN!=pBtree->cat.n ) return 0;
      pClean = &pBtree->committedCatalogHash;
    }else{
      return 0;
    }
  }
  if( pBtree->inTrans==TRANS_WRITE ){
    int i;
    for(i=0; i<pBtree->cat.n; i++){
      ProllyMutMap *pMap = (ProllyMutMap*)pBtree->cat.a[i].pPending;
      if( pMap && !prollyMutMapIsEmpty(pMap) ) return 0;
    }
  }
  if( pOut ) *pOut = *pClean;
  return 1;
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
static int serializeCatalogPatchIfCleanSchema(
  Btree *pBtree,
  u8 **ppOut,
  int *pnOut
){
  if( (pBtree->db && pBtree->db->xAuth)
   || pBtree->bSchemaChangedTxn
   || pBtree->bMasterRootChangedTxn
   || !btreeCommittedCatalogIsCanonicalV5(pBtree) ){
    return SQLITE_NOTFOUND;
  }
  if( pBtree->cat.n>1 && sqlite3FaultSim(954) ) return SQLITE_NOMEM;
  return serializeCatalogPatchRoots(pBtree, ppOut, pnOut);
}

static int serializeCatalogOverPending(Btree *pBtree, u8 **ppOut, int *pnOut){
  BtShared *pBt = pBtree->pBt;
  ProllyHash *aLive;
  int i;
  int bPatchOnly;
  int rc = SQLITE_OK;

  bPatchOnly = !(pBtree->db && pBtree->db->xAuth)
      && !pBtree->bSchemaChangedTxn
      && !pBtree->bMasterRootChangedTxn
      && btreeCommittedCatalogIsCanonicalV5(pBtree);
  if( !bPatchOnly && pBtree->cat.n>1 ){
    /* The schema-hash scan runs SQL, so it goes before any root is swapped. */
    rc = doltliteUpdateSchemaHashesForBtree(pBtree);
    if( rc!=SQLITE_OK ) return rc;
  }
  aLive = sqlite3_malloc64(sizeof(ProllyHash)*(u64)(pBtree->cat.n+1));
  if( !aLive ) return SQLITE_NOMEM;
  for(i=0; i<pBtree->cat.n; i++) aLive[i] = pBtree->cat.a[i].root;
  for(i=0; rc==SQLITE_OK && i<pBtree->cat.n; i++){
    struct TableEntry *pTE = &pBtree->cat.a[i];
    if( !pTE->pPending || prollyMutMapIsEmpty((ProllyMutMap*)pTE->pPending) ){
      continue;
    }
    rc = flushPendingToScratchRoot(pBt, pTE, &pTE->root);
  }
  if( rc==SQLITE_OK ){
    rc = bPatchOnly ? serializeCatalogPatchIfCleanSchema(pBtree, ppOut, pnOut)
                    : serializeCatalog(pBtree, ppOut, pnOut);
  }
  for(i=0; i<pBtree->cat.n; i++) pBtree->cat.a[i].root = aLive[i];
  if( bPatchOnly && rc==SQLITE_NOTFOUND ){
    rc = pBtree->cat.n>1 ? doltliteUpdateSchemaHashesForBtree(pBtree) : SQLITE_OK;
    for(i=0; rc==SQLITE_OK && i<pBtree->cat.n; i++){
      struct TableEntry *pTE = &pBtree->cat.a[i];
      if( !pTE->pPending || prollyMutMapIsEmpty((ProllyMutMap*)pTE->pPending) ){
        continue;
      }
      rc = flushPendingToScratchRoot(pBt, pTE, &pTE->root);
    }
    if( rc==SQLITE_OK ) rc = serializeCatalog(pBtree, ppOut, pnOut);
    for(i=0; i<pBtree->cat.n; i++) pBtree->cat.a[i].root = aLive[i];
  }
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

  rc = serializeCatalogPatchIfCleanSchema(pBtree, ppOut, pnOut);
  if( rc!=SQLITE_NOTFOUND ) return rc;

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
  int rc;
  if( !db || db->nDb<=0 || !db->aDb[0].pBt ) return SQLITE_ERROR;
  rc = deserializeCatalog(db->aDb[0].pBt, data, nData);
  if( rc==SQLITE_OK ) db->aDb[0].pBt->bLoadedCatalogV5 = 0;
  return rc;
}

int doltliteLoadCatalogFromStore(ChunkStore *cs, const ProllyHash *catHash,
                                 struct TableEntry **ppTables, int *pnTables,
                                 Pgno *piNextTable){
  u8 *data = 0;
  int nData = 0, rc;
  Btree temp;
  if( !cs ) return SQLITE_ERROR;
  if( prollyHashIsEmpty(catHash) ){
    *ppTables = 0; *pnTables = 0;
    if( piNextTable ) *piNextTable = 2;
    return SQLITE_OK;
  }
  rc = chunkStoreGet(cs, catHash, &data, &nData);
  if( rc!=SQLITE_OK ) return rc;
  memset(&temp, 0, sizeof(temp));
  rc = deserializeCatalogEx(&temp, data, nData, 0, 0);
  sqlite3_free(data);
  if( rc!=SQLITE_OK ) return rc;
  *ppTables = temp.cat.a; *pnTables = temp.cat.n;
  if( piNextTable ) *piNextTable = temp.cat.iNextTable;
  return SQLITE_OK;
}

int doltliteLoadCatalog(sqlite3 *db, const ProllyHash *catHash,
                        struct TableEntry **ppTables, int *pnTables,
                        Pgno *piNextTable){
  return doltliteLoadCatalogFromStore(doltliteGetChunkStore(db), catHash,
                                      ppTables, pnTables, piNextTable);
}

static int catalogLoadTableRoot(
  sqlite3 *db,
  const ProllyHash *pCatHash,
  Pgno iTable,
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
  const u8 *pEnd;
  int nTables = 0;
  int iFormat = 0;
  int nWant = zTableName ? (int)strlen(zTableName) : 0;
  int found = 0;
  ProllyHash foundRoot;
  ProllyHash foundSchemaHash;
  u8 foundFlags = 0;
  int i, rc;

  memset(pRoot, 0, sizeof(*pRoot));
  if( pFlags ) *pFlags = 0;
  if( pSchemaHash ) memset(pSchemaHash, 0, sizeof(*pSchemaHash));
  if( !cs ) return SQLITE_ERROR;
  if( !pCatHash || prollyHashIsEmpty(pCatHash)
   || (!zTableName && iTable==0) ){
    return SQLITE_NOTFOUND;
  }

  rc = chunkStoreGet(cs, pCatHash, &data, &nData);
  if( rc!=SQLITE_OK ) return rc;
  if( !catalogParseHeaderEx(data, nData, &iFormat, &nTables, &q) ){
    sqlite3_free(data);
    return SQLITE_CORRUPT;
  }
  pEnd = data + nData;

  for(i=0; i<nTables; i++){
    CatalogRawEntry e;
    int matched = 0;
    if( !catalogReadEntry(&q, pEnd, iFormat, &e) ){
      sqlite3_free(data);
      return SQLITE_CORRUPT;
    }
    if( !found ){
      if( zTableName ){
        if( (iFormat==CATALOG_FORMAT_V3
             || (e.nType==5 && memcmp(e.pType, "table", 5)==0))
         && e.nName==nWant
         && (bExact ? memcmp(e.pName, zTableName, (size_t)nWant)==0
                    : sqlite3_strnicmp((const char*)e.pName, zTableName, nWant)==0) ){
          matched = 1;
        }
      }else if( (Pgno)e.iTable==iTable ){
        matched = 1;
      }
      if( matched ){
        found = 1;
        memcpy(foundRoot.data, e.pRoot, PROLLY_HASH_SIZE);
        memcpy(foundSchemaHash.data, e.pSchemaHash, PROLLY_HASH_SIZE);
        foundFlags = e.flags;
        if( !zTableName ) break;
      }
    }
  }

  if( zTableName && q!=pEnd ){
    sqlite3_free(data);
    return SQLITE_CORRUPT;
  }
  sqlite3_free(data);
  if( !found ) return SQLITE_NOTFOUND;
  *pRoot = foundRoot;
  if( pFlags ) *pFlags = foundFlags;
  if( pSchemaHash ) *pSchemaHash = foundSchemaHash;
  return SQLITE_OK;
}

/* Table-name arguments resolve case-insensitively, matching Dolt. */
int doltliteLoadTableRootByName(
  sqlite3 *db, const ProllyHash *pCatHash, const char *zTableName,
  ProllyHash *pRoot, u8 *pFlags, ProllyHash *pSchemaHash
){
  return catalogLoadTableRoot(db, pCatHash, 0, zTableName, 0, pRoot, pFlags, pSchemaHash);
}

/* Filter on table_name column uses BINARY; a case variant must not match. */
int doltliteLoadTableRootByNameExact(
  sqlite3 *db, const ProllyHash *pCatHash, const char *zTableName,
  ProllyHash *pRoot, u8 *pFlags, ProllyHash *pSchemaHash
){
  return catalogLoadTableRoot(db, pCatHash, 0, zTableName, 1, pRoot, pFlags, pSchemaHash);
}

int doltliteLoadTableRootById(
  sqlite3 *db, const ProllyHash *pCatHash, Pgno iTable,
  ProllyHash *pRoot, u8 *pFlags, ProllyHash *pSchemaHash
){
  return catalogLoadTableRoot(db, pCatHash, iTable, 0, 0, pRoot, pFlags, pSchemaHash);
}

void doltliteFreeCatalog(struct TableEntry *a, int n){
  if( !a ) return;
  catFreeEntryNames(a, n);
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
  if( doltliteResolveTableName(db, zTable, &iTable)!=SQLITE_OK ) return SQLITE_NOTFOUND;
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
  int nData = 0, rc;
  if( !prollyHashIsEmpty(pCatHash) ) return SQLITE_OK;
  memset(&master, 0, sizeof(master));
  master.iTable = 1; master.flags = PROLLY_NODE_INTKEY;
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
  int nData = 0, rc;
  assert( catHash!=0 );
  if( !pBt || !db || db->nDb<=0 || !db->aDb[0].pBt ) return SQLITE_ERROR;
  pBtree = db->aDb[0].pBt;
  cs = pBt->pStore;
  if( prollyHashIsEmpty(catHash) ) return SQLITE_OK;
  rc = doltliteVcScanSwapCheck(db, catHash);
  if( rc==SQLITE_DONE ) return SQLITE_OK;
  if( rc!=SQLITE_OK ) return rc;

  {
    ProllyHash cleanHash;
    if( btreeCleanCommittedCatalogHash(pBtree, &cleanHash)
     && prollyHashCompare(&cleanHash, catHash)==0 ){
      invalidateCursorsFinished(db, pBt);
      btreeBumpLocalDataVersion(pBtree);
      return SQLITE_OK;
    }
  }

  rc = chunkStoreGet(cs, catHash, &data, &nData);
  if( rc!=SQLITE_OK ) return rc;

  invalidateCursorsFinished(db, pBt);

  rc = deserializeCatalogWithHash(pBtree, data, nData, catHash);
  sqlite3_free(data);
  if( rc!=SQLITE_OK ) return rc;

  pBtree->bMasterRootChangedTxn = 1;
  btreeBumpLocalDataVersion(pBtree);
  resetConnectionSchema(pBtree);

  return SQLITE_OK;
}

static void hardResetRestoreOnError(
  Btree *pBtree,
  BtShared *pBt,
  const u8 *oldCatData,
  int nOldCatData,
  const DoltVcState *pOldVc,
  int bRestoreCatalog,
  int bPostPersist
){
  int bRestoreFailed = 0;
  if( bRestoreCatalog ){
    btreeFreeCatalogTables(pBtree);
    if( oldCatData
     && deserializeCatalog(pBtree, oldCatData, nOldCatData)!=SQLITE_OK ){
      btreeFreeCatalogTables(pBtree);
      memset(&pBtree->committedCatalogHash, 0,
             sizeof(pBtree->committedCatalogHash));
      pBtree->bCatalogDropped = 1;
      pBtree->bForceCatalogReload = 1;
      pBtree->iLoadedWorkingStateVersion = pBt->iWorkingStateVersion - 1;
      bRestoreFailed = 1;
    }
  }
  pBtree->vc.stagedCatalog = pOldVc->stagedCatalog;
  pBtree->vc.isMerging = pOldVc->isMerging;
  pBtree->vc.mergeCommitHash = pOldVc->mergeCommitHash;
  pBtree->vc.conflictsCatalogHash = pOldVc->conflictsCatalogHash;
  if( bPostPersist ){
    if( bRestoreCatalog ){
      resetConnectionSchema(pBtree);
      btreeBumpLocalDataVersion(pBtree);
    }
    chunkStoreRollback(pBt->pStore);
  }else if( bRestoreFailed ){
    resetConnectionSchema(pBtree);
  }
}

static int hardReset(sqlite3 *db, const ProllyHash *catHash, int persist){
  BtShared *pBt = doltliteGetBtShared(db);
  Btree *pBtree;
  ChunkStore *cs;
  u8 *oldCatData = 0;
  int nOldCatData = 0;
  DoltVcState oldVc;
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
  if( !bKeepCatalog ){
    ProllyHash cleanHash;
    if( btreeCleanCommittedCatalogHash(pBtree, &cleanHash)
     && prollyHashCompare(&cleanHash, catHash)==0 ){
      invalidateCursorsFinished(db, pBt);
      bKeepCatalog = 1;
    }
  }

  oldVc.stagedCatalog = pBtree->vc.stagedCatalog;
  oldVc.isMerging = pBtree->vc.isMerging;
  oldVc.mergeCommitHash = pBtree->vc.mergeCommitHash;
  oldVc.conflictsCatalogHash = pBtree->vc.conflictsCatalogHash;

  if( bKeepCatalog ){
    rc = SQLITE_OK;
  }else{
    rc = serializeCatalogPatchRoots(pBtree, &oldCatData, &nOldCatData);
    if( rc==SQLITE_NOTFOUND ){
      rc = serializeCatalog(pBtree, &oldCatData, &nOldCatData);
    }
    if( rc!=SQLITE_OK ) return rc;
    rc = chunkStoreGet(cs, catHash, &data, &nData);
    if( rc!=SQLITE_OK ){
      sqlite3_free(oldCatData);
      return rc;
    }
    invalidateCursorsFinished(db, pBt);
    rc = deserializeCatalogWithHash(pBtree, data, nData, catHash);
    sqlite3_free(data);
  }
  if( rc!=SQLITE_OK ){
    hardResetRestoreOnError(pBtree, pBt, oldCatData, nOldCatData, &oldVc, 1, 0);
    sqlite3_free(oldCatData);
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
  if( rc!=SQLITE_OK ){
    hardResetRestoreOnError(pBtree, pBt, oldCatData, nOldCatData, &oldVc,
                            !bKeepCatalog, 1);
    sqlite3_free(oldCatData);
    return rc;
  }

  sqlite3_free(oldCatData);
  return SQLITE_OK;
}

int doltliteHardReset(sqlite3 *db, const ProllyHash *catHash){ return hardReset(db, catHash, 1); }
int doltliteApplyHardReset(sqlite3 *db, const ProllyHash *catHash){ return hardReset(db, catHash, 0); }

int doltliteUpdateBranchWorkingState(sqlite3 *db, const char *zBranch,
                                     const ProllyHash *pCatHash, const ProllyHash *pCommitHash){
  ChunkStore *cs = doltliteGetChunkStore(db);
  return cs ? btreeWriteWorkingState(cs, zBranch, pCatHash, pCommitHash) : SQLITE_ERROR;
}

int doltliteWriteBranchCleanWorkingState(sqlite3 *db, const char *zBranch,
                                         const ProllyHash *pCatHash, const ProllyHash *pCommitHash){
  ChunkStore *cs = doltliteGetChunkStore(db);
  BtreeBranchState ws;
  if( !cs ) return SQLITE_ERROR;
  memset(&ws, 0, sizeof(ws));
  if( pCatHash ) ws.catalog = *pCatHash;
  if( pCommitHash ) ws.headCommit = *pCommitHash;
  return btreeStoreWorkingSetState(cs, zBranch, &ws);
}

/* SQLITE_DBCONFIG_RESET_DATABASE + VACUUM: drop every stored object on the
** current branch working catalog so sqlite_master is empty, and zero
** user_version and application_id. HEAD commits and other branches stay. */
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
  if( rc!=SQLITE_OK ){ sqlite3SetString(pzErrMsg, db, sqlite3ErrStr(rc)); return rc; }
  invalidateCursors(p->pBt, 0, SQLITE_ABORT);
  nCat = p->cat.n;
  if( nCat>0 ){
    aDrop = sqlite3_malloc64(sizeof(Pgno)*(sqlite3_int64)nCat);
    if( !aDrop ){
      sqlite3BtreeRollback(p, SQLITE_NOMEM, 1);
      sqlite3SetString(pzErrMsg, db, sqlite3ErrStr(SQLITE_NOMEM));
      return SQLITE_NOMEM;
    }
    for(i=0; i<nCat; i++) if( p->cat.a[i].iTable!=1 ) aDrop[nDrop++] = p->cat.a[i].iTable;
  }
  for(i=0; i<nDrop && rc==SQLITE_OK; i++) rc = sqlite3BtreeDropTable(p, (int)aDrop[i], &iMoved);
  sqlite3_free(aDrop);
  if( rc==SQLITE_OK ){
    pMaster = findTable(p, 1);
    if( pMaster && pMaster->pPending ){
      tableEntryFreePending(pMaster);
      refreshCursorMutMapAliases(p, p->pBt, 1, 0);
    }
    rc = sqlite3BtreeNewDb(p);
  }
  if( rc==SQLITE_OK ) rc = sqlite3BtreeUpdateMeta(p, BTREE_DEFAULT_CACHE_SIZE, cacheSize);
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
  if( rc!=SQLITE_OK && p->inTrans==TRANS_WRITE ) sqlite3BtreeRollback(p, rc, 1);
  sqlite3ExpirePreparedStatements(db, 0);
  sqlite3ResetAllSchemasOfConnection(db);
  if( rc!=SQLITE_OK ) sqlite3SetString(pzErrMsg, db, sqlite3ErrStr(rc));
  return rc;
}

#endif /* DOLTLITE_PROLLY */
