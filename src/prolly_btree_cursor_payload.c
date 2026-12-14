#ifdef DOLTLITE_PROLLY

#include "prolly_btree_int.h"
#include "prolly_diff.h"
static SQLITE_INLINE int cursorPayloadReadResult(Btree *p, int rc){
  return rc==SQLITE_NOTFOUND ? btreeReadResult(p, rc) : rc;
}
int doltliteSyntheticRowidFromSortKey(const u8*, int, const KeyInfo*, i64*);
static SQLITE_NOINLINE i64 prollyBtCursorSyntheticRowid(BtCursor *pCur);
static int cursorHasTreePrefix(BtCursor *pCur){
  return pCur->pCur.eState==PROLLY_CURSOR_VALID
      && !(pCur->mmActive && (pCur->mergeSrc==MERGE_SRC_MUT
                             || pCur->mergeSrc==MERGE_SRC_BOTH))
      && pCur->pCur.aLevel[pCur->pCur.iLevel].pEntry->node.nValuePrefix;
}
static int cursorLoadFullLeaf(BtCursor *pCur, u32 nRequired){
  ProllyCursorLevel *pLevel = &pCur->pCur.aLevel[pCur->pCur.iLevel];
  ProllyCacheEntry *pFull;
  int rc;
  /* A write scan that needs whole rows only now and then keeps reading the
  ** cached prefixes and reads each whole leaf just for that row, so the
  ** leaves it loads do not push out the prefixes other statements reuse.
  ** Once most rows need the whole leaf, it switches to caching full leaves
  ** so their reads stay batched. */
  if( (pCur->curFlags & BTCF_WriteFlag)
   && (u64)(++pCur->nWriteFullLoad)*8 <= (u64)pCur->nWriteStep + 8 ){
    u8 *pData = 0;
    int nData = 0;
    rc = chunkStoreGet(pCur->pCur.pStore, &pLevel->pEntry->hash,
                       &pData, &nData);
    if( rc!=SQLITE_OK ) return rc;
    pFull = prollyCachePutTransientOwned(&pLevel->pEntry->hash, pData, nData,
                                         nData, &rc);
    if( !pFull ) return rc;
    pFull->bAllowPrefix = 1;
    pCur->pCachedFrom = pLevel->pEntry;
    pLevel->pEntry = pFull;
    return SQLITE_OK;
  }
  rc = prollyLoadNode(pCur->pCur.pStore, pCur->pCur.pCache,
                      &pLevel->pEntry->hash, &pFull);
  if( rc!=SQLITE_OK ) return rc;
  if( pCur->curFlags & BTCF_WriteFlag ) pFull->bAllowPrefix = 1;
  assert( pCur->pCachedFrom==0 );
  /* Previously fetched fields may borrow the prefix until the cursor moves. */
  pCur->pCachedFrom = pLevel->pEntry;
  if( pLevel->pEntry->node.nValuePrefix<PROLLY_NODE_VALUE_PREFIX/2
   && ((pCur->curFlags & BTCF_WriteFlag)
       || (!pCur->pCur.bScanFromStart && pCur->mergeStepDir==0
           && pCur->pCur.pCache->nSharedPrefix==0)
       || nRequired>PROLLY_CACHE_SHARED_PREFIX) ){
    pCur->pCur.bAllowPrefix = 0;
  }
  pLevel->pEntry = pFull;
  return SQLITE_OK;
}
void prollyBtreeCursorCurrentTreeValueSpan(
  BtCursor *pCur,
  const u8 **ppData,
  int *pnData,
  int *pnAvail
){
  ProllyCursor *pProllyCur = &pCur->pCur;
  ProllyCacheEntry *pLeaf;
  ProllyNode *pNode;
  int i;
  assert( pCur!=0 );
  assert( pProllyCur->eState==PROLLY_CURSOR_VALID );
  assert( pProllyCur->iLevel>=0 && pProllyCur->iLevel<PROLLY_CURSOR_MAX_DEPTH );
  pLeaf = pProllyCur->aLevel[pProllyCur->iLevel].pEntry;
  assert( pLeaf!=0 );
  pNode = &pLeaf->node;
  i = pProllyCur->aLevel[pProllyCur->iLevel].idx;
  assert( i>=0 && i<(int)pNode->nItems );
  prollyNodeValueSpan(pNode, i, ppData, pnData, pnAvail);
  if( pNode->flags & PROLLY_NODE_PREFIX_ELIDE ){
    int nExp = 0;
    u8 *pBuf = pCur->pCur.aPrefixExpand;
    int nCap = (int)sizeof(pCur->pCur.aPrefixExpand)-PROLLY_NODE_BUFFER_SLOP;
    if( prollyCacheExpandElidedPrefix(pNode, i, pBuf, nCap, &nExp,
            pCur->pBt ? &pCur->pBt->stats : 0)==SQLITE_OK
     && nExp>0 ){
      memset(pBuf+nExp, 0, PROLLY_NODE_BUFFER_SLOP);
      *ppData = pBuf;
      *pnAvail = nExp;
    }else{
      *pnAvail = 0;
    }
  }
}
static int copyPrefixZeroTail(
  const u8 *pPrefix,
  u32 nAvail,
  i64 nTotal,
  u32 offset,
  u32 amt,
  void *pBuf
){
  if( (i64)offset + (i64)amt > nTotal ){
    return SQLITE_CORRUPT_BKPT;
  }
  if( amt>0 ){
    u32 nPrefix = offset < nAvail ? nAvail - offset : 0;
    if( nPrefix>amt ) nPrefix = amt;
    if( nPrefix>0 ) memcpy(pBuf, pPrefix + offset, nPrefix);
    if( nPrefix<amt ) memset((u8*)pBuf + nPrefix, 0, amt - nPrefix);
  }
  return SQLITE_OK;
}
int prollyBtreeCursorCurrentTreeValueCopy(
  BtCursor *pCur,
  u32 offset,
  u32 amt,
  void *pBuf
){
  const u8 *pData;
  int nData;
  int nAvail;
  prollyBtreeCursorCurrentTreeValueSpan(pCur, &pData, &nData, &nAvail);
  if( (i64)offset + (i64)amt > (i64)nData ){
    return SQLITE_CORRUPT_BKPT;
  }
  if( (i64)offset + amt>nAvail && cursorHasTreePrefix(pCur) ){
    int rc = cursorLoadFullLeaf(pCur, offset+amt);
    if( rc!=SQLITE_OK ) return rc;
    prollyBtreeCursorCurrentTreeValueSpan(pCur, &pData, &nData, &nAvail);
  }
  return copyPrefixZeroTail(pData, (u32)nAvail, (i64)nData, offset, amt, pBuf);
}
/* No error channel: fault the cursor and stash rc in skipNext, else OOM
** during a deferred seek would return a fake row under SQLITE_OK. */
static SQLITE_NOINLINE i64 prollyBtCursorIntegerKeySlow(BtCursor *pCur){
  if( cursorEnsureMaterialized(pCur, 1)!=SQLITE_OK ) return 0;
  assert( pCur->eState==CURSOR_VALID );
  assert( pCur->curIntKey );
  if( pCur->mmActive
   && (pCur->mergeSrc==MERGE_SRC_MUT || pCur->mergeSrc==MERGE_SRC_BOTH) ){
    ProllyMutMapEntry *e;
    int rc = currentMutMapEntry(pCur, &e);
    if( rc!=SQLITE_OK ){
      pCur->eState = CURSOR_FAULT;
      pCur->skipNext = rc;
      return 0;
    }
    return prollyMutMapEntryIntKey(e);
  }
  if( pCur->pCur.eState!=PROLLY_CURSOR_VALID
   && (pCur->curFlags & BTCF_ValidNKey) ){
    return pCur->cachedIntKey;
  }
  assert( pCur->pCur.eState==PROLLY_CURSOR_VALID );
  return cursorCurrentTreeIntKey(pCur);
}
i64 prollyBtCursorIntegerKey(BtCursor *pCur){
  if( !pCur->deferredMergedSeek && !pCur->mmActive ){
    assert( pCur->eState==CURSOR_VALID );
    assert( pCur->curIntKey );
    if( pCur->pCur.eState!=PROLLY_CURSOR_VALID
     && (pCur->curFlags & BTCF_ValidNKey) ){
      return pCur->cachedIntKey;
    }
    assert( pCur->pCur.eState==PROLLY_CURSOR_VALID );
    return cursorCurrentTreeIntKey(pCur);
  }
  return prollyBtCursorIntegerKeySlow(pCur);
}
i64 sqlite3BtreeIntegerKey(BtCursor *pCur){
  if( pCur->pOrigCursor ) return origBtreeIntegerKey(pCur->pOrigCursor);
  return prollyBtCursorIntegerKey(pCur);
}
i64 sqlite3BtreeSqlRowid(BtCursor *pCur){
  if( pCur->pOrigCursor ) return origBtreeIntegerKey(pCur->pOrigCursor);
  if( pCur->curIntKey ) return prollyBtCursorIntegerKey(pCur);
  return prollyBtCursorSyntheticRowid(pCur);
}
static SQLITE_NOINLINE i64 prollyBtCursorSyntheticRowid(BtCursor *pCur){
  const u8 *pKey = 0;
  int nKey = 0;
  i64 v = 0;
  int rc;
  if( cursorEnsureMaterialized(pCur, 1)!=SQLITE_OK ) return 0;
  if( pCur->eState!=CURSOR_VALID ) return 0;
  rc = currentMergedKey(pCur, &pKey, &nKey);
  if( rc==SQLITE_NOTFOUND ) return 0;
  if( rc!=SQLITE_OK ){
    pCur->eState = CURSOR_FAULT;
    pCur->skipNext = rc;
    return 0;
  }
  rc = doltliteSyntheticRowidFromSortKey(pKey, nKey, pCur->pKeyInfo, &v);
  if( rc!=SQLITE_OK ){
    pCur->eState = CURSOR_FAULT;
    pCur->skipNext = rc;
    return 0;
  }
  return v;
}
typedef struct ProllyRowidEntry ProllyRowidEntry;
struct ProllyRowidEntry {
  i64 rowid;
  int iKey;
  int nKey;
};
/* Only a PK-ordered prefix is cached; a colliding rowid keeps its first key. */
struct ProllyRowidCache {
  Pgno pgnoRoot;
  ProllyHash root;
  ProllyHash schema;
  ProllyMutMap *pPending;
  u32 generation;
  int nKeyField;
  int nEntry;
  int nSlot;
  ProllyRowidEntry *aEntry;
  u8 *aKey;
  int nKey;
  int nKeyAlloc;
  int iLastKey;
  int nLastKey;
  i64 nLimit;
  u8 complete;
  u8 full;
};
void sqlite3BtreeClearSqlRowidCache(Btree *p, Pgno iRoot){
  ProllyRowidCache *pCache;
  if( !p || p->pOps!=&prollyBtreeOps ) return;
  pCache = p->pSqlRowidCache;
  if( !pCache || (iRoot && iRoot!=pCache->pgnoRoot) ) return;
  sqlite3_free(pCache->aEntry);
  sqlite3_free(pCache->aKey);
  sqlite3_free(pCache);
  p->pSqlRowidCache = 0;
}
u64 doltliteBtreeSqlRowidScanCountForTest(Btree *p){
  return p && p->pOps==&prollyBtreeOps ? p->nSqlRowidScan : 0;
}
i64 doltliteBtreeSqlRowidCacheBytesForTest(Btree *p){
  ProllyRowidCache *c;
  if( !p || p->pOps!=&prollyBtreeOps || !(c=p->pSqlRowidCache) ) return 0;
  return sizeof(*c) + (i64)c->nSlot*sizeof(*c->aEntry) + c->nKeyAlloc;
}
static int rowidCacheSlot(ProllyRowidEntry *a, int nSlot, i64 rowid){
  u64 h = (u64)rowid * UINT64_C(0x9e3779b97f4a7c15);
  int i = (int)((h ^ (h>>32)) & (u64)(nSlot-1));
  while( a[i].nKey && a[i].rowid!=rowid ) i = (i+1)&(nSlot-1);
  return i;
}
static int rowidCacheAppend(
  ProllyRowidCache *p, i64 rowid, const u8 *pKey, int nKey
){
  int nSlot = p->nSlot ? p->nSlot : 16;
  int nAlloc = p->nKeyAlloc ? p->nKeyAlloc : 256;
  int i;
  if( p->full ) return SQLITE_OK;
  if( nKey<=0 ) return SQLITE_CORRUPT_BKPT;
  if( p->nEntry>=nSlot/2 ) nSlot *= 2;
  while( (i64)p->nKey+nKey>nAlloc && nAlloc<p->nLimit ) nAlloc *= 2;
  if( (i64)nSlot*(i64)sizeof(ProllyRowidEntry)+nAlloc>p->nLimit ){
    p->full = 1;
    return SQLITE_OK;
  }
  if( nSlot!=p->nSlot ){
    ProllyRowidEntry *a = sqlite3_malloc64((u64)nSlot*sizeof(*a));
    if( !a ) return SQLITE_NOMEM;
    memset(a, 0, (size_t)nSlot*sizeof(*a));
    for(i=0; i<p->nSlot; i++){
      if( p->aEntry[i].nKey ){
        int j = rowidCacheSlot(a, nSlot, p->aEntry[i].rowid);
        a[j] = p->aEntry[i];
      }
    }
    sqlite3_free(p->aEntry);
    p->aEntry = a;
    p->nSlot = nSlot;
  }
  if( nAlloc!=p->nKeyAlloc ){
    u8 *a = sqlite3_realloc64(p->aKey, nAlloc);
    if( !a ) return SQLITE_NOMEM;
    p->aKey = a;
    p->nKeyAlloc = nAlloc;
  }
  i = rowidCacheSlot(p->aEntry, p->nSlot, rowid);
  if( p->aEntry[i].nKey==0 ){
    p->aEntry[i].rowid = rowid;
    p->aEntry[i].iKey = p->nKey;
    p->aEntry[i].nKey = nKey;
    p->nEntry++;
  }
  memcpy(p->aKey+p->nKey, pKey, nKey);
  p->iLastKey = p->nKey;
  p->nLastKey = nKey;
  p->nKey += nKey;
  return SQLITE_OK;
}
static int sqlRowidMoveto(BtCursor *pCur, i64 rowid, int *pRes){
  Btree *p = pCur->pBtree;
  ProllyRowidCache *pCache = p->pSqlRowidCache;
  TableEntry *pTE;
  ProllyMutMap *pPending;
  i64 nLimit = MIN((i64)8*1024*1024, p->pBt->cache.nMaxByte/4);
  int rc = SQLITE_OK;
  int res = 0;
  if( pCur->eState==CURSOR_FAULT && pCur->bCatalogGone ) return doltliteBtreeCursorFaultCode(pCur);
  pTE = findTable(p, pCur->pgnoRoot);
  if( !pTE ) return SQLITE_CORRUPT_BKPT;
  pPending = pTE->pPending;
  pCur->pMutMap = pPending;
  refreshCursorRoot(pCur);
  if( pCache
   && (pCache->pgnoRoot!=pCur->pgnoRoot
    || prollyHashCompare(&pCache->root, &pTE->root)!=0
    || prollyHashCompare(&pCache->schema, &pTE->schemaHash)!=0
    || pCache->pPending!=pPending
    || pCache->generation!=(pPending ? pPending->generation : 0)
    || pCache->nKeyField!=pCur->pKeyInfo->nKeyField
    || pCache->nLimit!=nLimit) ){
    sqlite3BtreeClearSqlRowidCache(p, 0);
    pCache = 0;
  }
  if( !pCache ){
    pCache = sqlite3_malloc64(sizeof(*pCache));
    if( !pCache ) return SQLITE_NOMEM;
    memset(pCache, 0, sizeof(*pCache));
    pCache->pgnoRoot = pCur->pgnoRoot;
    pCache->root = pTE->root;
    pCache->schema = pTE->schemaHash;
    pCache->pPending = pPending;
    pCache->generation = pPending ? pPending->generation : 0;
    pCache->nKeyField = pCur->pKeyInfo->nKeyField;
    pCache->nLimit = nLimit;
    p->pSqlRowidCache = pCache;
  }
  if( pCache->nSlot ){
    int i = rowidCacheSlot(pCache->aEntry, pCache->nSlot, rowid);
    ProllyRowidEntry *e = &pCache->aEntry[i];
    if( e->nKey ){
      return prollyIndexMovetoExactSortKey(pCur,
          pCache->aKey+e->iKey, e->nKey, pRes);
    }
  }
  if( pCache->complete ){
    *pRes = 1;
    pCur->eState = CURSOR_INVALID;
    return SQLITE_OK;
  }
  if( pCache->nLastKey ){
    int exact = 0;
    rc = prollyBtCursorSeekMergedAtOrAfter(pCur,
        pCache->aKey+pCache->iLastKey, pCache->nLastKey, &exact);
    if( rc!=SQLITE_OK ) return rc;
    assert( exact );
    rc = prollyBtCursorNext(pCur, 0);
    if( rc==SQLITE_DONE ) res = 1;
    else if( rc!=SQLITE_OK ) return rc;
  }else{
    rc = prollyBtCursorFirst(pCur, &res);
    if( rc!=SQLITE_OK ) return rc;
  }
  while( !res ){
    const u8 *pKey = 0;
    int nKey = 0;
    i64 found;
    p->nSqlRowidScan++;
    found = sqlite3BtreeSqlRowid(pCur);
    if( pCur->eState==CURSOR_FAULT ) return pCur->skipNext;
    rc = currentMergedKey(pCur, &pKey, &nKey);
    if( rc!=SQLITE_OK ) return rc;
    rc = rowidCacheAppend(pCache, found, pKey, nKey);
    if( rc!=SQLITE_OK ) return rc;
    if( found==rowid ) return SQLITE_OK;
    rc = prollyBtCursorNext(pCur, 0);
    if( rc==SQLITE_DONE ) res = 1;
    else if( rc!=SQLITE_OK ) return rc;
  }
  if( !pCache->full ) pCache->complete = 1;
  *pRes = 1;
  return SQLITE_OK;
}
int sqlite3BtreeSqlRowidMoveto(BtCursor *pCur, i64 rowid, int *pRes){
  int rc;
  *pRes = 0;
  assert( pCur->pCurOps==&prollyCursorOps && !pCur->curIntKey );
  rc = sqlRowidMoveto(pCur, rowid, pRes);
  if( rc!=SQLITE_OK ){
    sqlite3BtreeClearSqlRowidCache(pCur->pBtree, 0);
    *pRes = 0;
  }
  return cursorPayloadReadResult(pCur->pBtree, rc);
}
static int cursorPayloadFault(
  BtCursor *pCur,
  int rc,
  const u8 **ppData,
  int *pnData
){
  sqlite3 *db = pCur && pCur->pBtree ? pCur->pBtree->db : 0;
  /* Size and fetch can both reconstruct; surface OOM so they cannot disagree. */
  if( rc==SQLITE_NOMEM && db ){
    sqlite3OomFault(db);
  }
  *ppData = 0;
  *pnData = 0;
  return rc;
}
/* The full sort key under a valid cursor, from the pending map or the tree.
** SQLITE_NOTFOUND when the cursor is in any other state. */
int prollyBtCursorCurrentSortKey(BtCursor *pCur, const u8 **ppKey, int *pnKey){
  ProllyCursorLevel *pLevel;
  ProllyNode *pNode;
  if( pCur->eState!=CURSOR_VALID || pCur->curIntKey ) return SQLITE_NOTFOUND;
  if( pCur->mmActive ){
    ProllyMutMapEntry *e = 0;
    int rc;
    if( pCur->mergeSrc!=MERGE_SRC_MUT && pCur->mergeSrc!=MERGE_SRC_BOTH ){
      return SQLITE_NOTFOUND;
    }
    rc = currentMutMapEntry(pCur, &e);
    if( rc!=SQLITE_OK ) return rc;
    if( !e ) return SQLITE_NOTFOUND;
    *ppKey = e->pKey;
    *pnKey = e->nKey;
    return SQLITE_OK;
  }
  if( pCur->deferredTreeSeek || pCur->pCur.eState!=PROLLY_CURSOR_VALID ){
    return SQLITE_NOTFOUND;
  }
  pLevel = &pCur->pCur.aLevel[pCur->pCur.iLevel];
  pNode = &pLevel->pEntry->node;
  if( pNode->nValuePrefix ){
    int rc = cursorLoadFullLeaf(pCur, ~(u32)0);
    if( rc!=SQLITE_OK ) return rc;
    pLevel = &pCur->pCur.aLevel[pCur->pCur.iLevel];
    pNode = &pLevel->pEntry->node;
  }
  prollyBtreeNodeKeyInline(pNode, pLevel->idx, ppKey, pnKey);
  return SQLITE_OK;
}
/* An index entry ends with the table's primary key. When those trailing
** fields are the key in order, with the same sort order and binary
** collation, their bytes are the table's stored key and the row can be
** sought without decoding the entry and re-encoding the key. Numeric fields
** encode differently before a DESC field, so the field after the key must
** match too. SQLITE_NOTFOUND: the caller decodes and re-encodes. */
int sqlite3BtreeProllyMovetoIndexPk(
  BtCursor *pTab,
  BtCursor *pIdx,
  const u32 *aMap,
  int *pRes
){
  const KeyInfo *pTk;
  const KeyInfo *pIk;
  const u8 *pKey;
  int nKey;
  int nPk;
  int first;
  int off = -1;
  int j;
  int rc;
  u8 tabFlags;
  u8 idxFlags;
  if( !pTab || !pIdx || pTab->pCurOps!=&prollyCursorOps
   || pIdx->pCurOps!=&prollyCursorOps ){
    return SQLITE_NOTFOUND;
  }
  pTk = pTab->pKeyInfo;
  pIk = pIdx->pKeyInfo;
  if( !pTk || !pIk || pTab->curIntKey || !pTab->isTableRoot ) return SQLITE_NOTFOUND;
  nPk = (int)aMap[0];
  if( nPk<1 || nPk!=pTk->nKeyField ) return SQLITE_NOTFOUND;
  first = (int)aMap[1];
  if( first+nPk!=pIk->nAllField ) return SQLITE_NOTFOUND;
  tabFlags = cursorKeyInfoFlags(pTab);
  idxFlags = cursorKeyInfoFlags(pIdx);
  if( (tabFlags & CUR_KI_ALL_BINARY_ASC)!=0
   && (idxFlags & CUR_KI_ALL_BINARY_ASC)!=0 ){
    for(j=1; j<nPk; j++){
      if( (int)aMap[j+1]!=first+j ) return SQLITE_NOTFOUND;
    }
  }else{
    for(j=0; j<nPk; j++){
      u8 tFlags = pTk->aSortFlags ? pTk->aSortFlags[j] : 0;
      u8 iFlags = pIk->aSortFlags ? pIk->aSortFlags[first+j] : 0;
      if( (int)aMap[j+1]!=first+j || tFlags!=iFlags
       || !sqlite3IsBinary(pTk->aColl[j]) || !sqlite3IsBinary(pIk->aColl[first+j]) ){
        return SQLITE_NOTFOUND;
      }
    }
    if( pTk->nAllField>nPk && pTk->aSortFlags
     && (pTk->aSortFlags[nPk] & KEYINFO_ORDER_DESC)!=0 ){
      return SQLITE_NOTFOUND;
    }
  }
  rc = prollyBtCursorCurrentSortKey(pIdx, &pKey, &nKey);
  if( rc!=SQLITE_OK ) return rc;
  if( (idxFlags & CUR_KI_HAS_DESC)==0 ){
    int fast = sortKeySkipAscPrefix(pKey, nKey, first, &off);
    if( fast<0 ) return SQLITE_NOTFOUND;
    if( fast==0 ) off = sortKeyFieldOffset(pKey, nKey, 0, first);
  }else{
    off = sortKeyFieldOffset(pKey, nKey, pIk, first);
  }
  if( off<0 ) return SQLITE_NOTFOUND;
  return prollyIndexMovetoExactSortKey(pTab, pKey+off, nKey-off, pRes);
}
int getCursorPayload(BtCursor *pCur, const u8 **ppData, int *pnData){
  *ppData = 0;
  *pnData = 0;
  assert( pCur!=0 );
  assert( pCur->eState!=CURSOR_FAULT );
  if( pCur->pCachedPayload && pCur->nCachedPayload > 0 ){
    *ppData = pCur->pCachedPayload;
    *pnData = pCur->nCachedPayload;
    return SQLITE_OK;
  }
  if( pCur->mmActive
   && (pCur->mergeSrc==MERGE_SRC_MUT || pCur->mergeSrc==MERGE_SRC_BOTH) ){
    ProllyMutMapEntry *e;
    int rcEntry = currentMutMapEntry(pCur, &e);
    if( rcEntry!=SQLITE_OK ){
      return cursorPayloadFault(pCur, rcEntry, ppData, pnData);
    }
    if( pCur->curIntKey ){
      if( e->nZeroTail > 0 ){
        int rc = cacheCursorPayloadZeroTail(pCur, e->pVal, e->nVal,
                                            e->nZeroTail);
        if( rc!=SQLITE_OK ){
          return cursorPayloadFault(pCur, rc, ppData, pnData);
        }
        *ppData = pCur->pCachedPayload;
        *pnData = pCur->nCachedPayload;
        return SQLITE_OK;
      }
      pCur->pCachedPayload = e->pVal;
      pCur->nCachedPayload = e->nVal;
      pCur->cachedPayloadOwned = 0;
      *ppData = e->pVal;
      *pnData = e->nVal;
    }else{
      if( e->nVal > 0 && e->pVal ){
        pCur->pCachedPayload = e->pVal;
        pCur->nCachedPayload = e->nVal;
        pCur->cachedPayloadOwned = 0;
        *ppData = e->pVal;
        *pnData = e->nVal;
      }else{
        int rc = cacheCursorPayloadReconstructed(pCur, e->pKey, e->nKey);
        if( rc==SQLITE_OK ){
          *ppData = pCur->pCachedPayload;
          *pnData = pCur->nCachedPayload;
        }else{
          return cursorPayloadFault(pCur, rc, ppData, pnData);
        }
      }
    }
    return SQLITE_OK;
  }
  if( cursorHasTreePrefix(pCur) ){
    int rc = cursorLoadFullLeaf(pCur, ~(u32)0);
    if( rc!=SQLITE_OK ) return cursorPayloadFault(pCur, rc, ppData, pnData);
  }
  if( pCur->curIntKey ){
    int nAvail;
    prollyBtreeCursorCurrentTreeValueSpan(pCur, ppData, pnData, &nAvail);
    if( nAvail<*pnData ){
      int rc = cacheCursorPayloadZeroTail(pCur, *ppData, nAvail,
                                          (i64)*pnData - nAvail);
      if( rc!=SQLITE_OK ){
        return cursorPayloadFault(pCur, rc, ppData, pnData);
      }
      *ppData = pCur->pCachedPayload;
      *pnData = pCur->nCachedPayload;
    }else if( *pnData > 0 ){
      pCur->pCachedPayload = (u8*)*ppData;
      pCur->nCachedPayload = *pnData;
      pCur->cachedPayloadOwned = 0;
    }
  }else{
    const u8 *pVal; int nVal;
    cursorCurrentTreeValue(pCur, &pVal, &nVal);
    if( nVal > 0 ){
      pCur->pCachedPayload = (u8*)pVal;
      pCur->nCachedPayload = nVal;
      pCur->cachedPayloadOwned = 0;
      *ppData = pVal;
      *pnData = nVal;
    }else{
      const u8 *pKey; int nKey; int rc;
      prollyCursorKey(&pCur->pCur, &pKey, &nKey);
      rc = cacheCursorPayloadReconstructed(pCur, pKey, nKey);
      if( rc==SQLITE_OK ){
        *ppData = pCur->pCachedPayload;
        *pnData = pCur->nCachedPayload;
      }else{
        return cursorPayloadFault(pCur, rc, ppData, pnData);
      }
    }
  }
  return SQLITE_OK;
}
static SQLITE_NOINLINE u32 prollyBtCursorPayloadSizeSlow(BtCursor *pCur){
  const u8 *pData;
  int nData;
  if( cursorEnsureMaterialized(pCur, 1)!=SQLITE_OK ) return 0;
  assert( pCur->eState==CURSOR_VALID );
  if( pCur->pCachedPayload && pCur->nCachedPayload > 0 ){
    return (u32)pCur->nCachedPayload;
  }
  if( pCur->curIntKey && pCur->mmActive
   && (pCur->mergeSrc==MERGE_SRC_MUT || pCur->mergeSrc==MERGE_SRC_BOTH) ){
    ProllyMutMapEntry *e;
    int rc = currentMutMapEntry(pCur, &e);
    if( rc!=SQLITE_OK ){
      pCur->eState = CURSOR_FAULT;
      pCur->skipNext = rc;
      return 0;
    }
    /* BOTH landings still have a valid tree cursor; its value is stale. */
    return (u32)((i64)e->nVal + e->nZeroTail);
  }
  if( (pCur->curIntKey || cursorHasTreePrefix(pCur))
   && pCur->pCur.eState==PROLLY_CURSOR_VALID ){
    const u8 *pVal;
    int nVal;
    int nAvail;
    prollyBtreeCursorCurrentTreeValueSpan(pCur, &pVal, &nVal, &nAvail);
    if( nAvail<nVal ){
      return (u32)nVal;
    }
  }
  {
    int rc = getCursorPayload(pCur, &pData, &nData);
    if( rc!=SQLITE_OK ){
      pCur->eState = CURSOR_FAULT;
      pCur->skipNext = cursorPayloadReadResult(pCur->pBtree, rc);
      return 0;
    }
  }
  return (u32)nData;
}
u32 prollyBtCursorPayloadSize(BtCursor *pCur){
  if( !pCur->deferredMergedSeek
   && pCur->pCachedPayload && pCur->nCachedPayload>0 ){
    return (u32)pCur->nCachedPayload;
  }
  return prollyBtCursorPayloadSizeSlow(pCur);
}
u32 sqlite3BtreePayloadSize(BtCursor *pCur){
  if( pCur->pOrigCursor ) return origBtreePayloadSize(pCur->pOrigCursor);
  return prollyBtCursorPayloadSize(pCur);
}
int copyZeroTailPayload(
  ProllyMutMapEntry *e,
  u32 offset,
  u32 amt,
  void *pBuf
){
  return copyPrefixZeroTail(e->pVal, (u32)e->nVal,
                            (i64)e->nVal + e->nZeroTail, offset, amt, pBuf);
}
int prollyBtCursorPayload(BtCursor *pCur, u32 offset, u32 amt, void *pBuf){
  const u8 *pData;
  int nData;
  int rc;
  rc = cursorEnsureMaterialized(pCur, 0);
  if( rc!=SQLITE_OK ) return rc;
  assert( pCur->eState==CURSOR_VALID );
  if( pCur->pCachedPayload && pCur->nCachedPayload > 0 ){
    if( (i64)offset + (i64)amt > (i64)pCur->nCachedPayload ){
      return SQLITE_CORRUPT_BKPT;
    }
    if( amt>0 ) memcpy(pBuf, pCur->pCachedPayload + offset, amt);
    return SQLITE_OK;
  }
  if( pCur->curIntKey
   && pCur->mmActive
   && (pCur->mergeSrc==MERGE_SRC_MUT || pCur->mergeSrc==MERGE_SRC_BOTH) ){
    ProllyMutMapEntry *e;
    rc = currentMutMapEntry(pCur, &e);
    if( rc!=SQLITE_OK ) return rc;
    if( e && e->nZeroTail>0 ){
      return copyZeroTailPayload(e, offset, amt, pBuf);
    }
    if( e ){
      if( (i64)offset + (i64)amt > (i64)e->nVal ){
        return SQLITE_CORRUPT_BKPT;
      }
      memcpy(pBuf, e->pVal + offset, amt);
      return SQLITE_OK;
    }
  }
  if( (pCur->curIntKey || cursorHasTreePrefix(pCur))
   && pCur->pCur.eState==PROLLY_CURSOR_VALID ){
    const u8 *pVal;
    int nVal;
    int nAvail;
    prollyBtreeCursorCurrentTreeValueSpan(pCur, &pVal, &nVal, &nAvail);
    if( nAvail<nVal ){
      return prollyBtreeCursorCurrentTreeValueCopy(pCur, offset, amt, pBuf);
    }
  }
  rc = getCursorPayload(pCur, &pData, &nData);
  if( rc!=SQLITE_OK ){
    return rc;
  }
  if( (i64)offset + (i64)amt > (i64)nData ){
    return SQLITE_CORRUPT_BKPT;
  }
  memcpy(pBuf, pData + offset, amt);
  return SQLITE_OK;
}
int sqlite3BtreePayload(BtCursor *pCur, u32 offset, u32 amt, void *pBuf){
  if( !pCur ) return SQLITE_OK;
  if( pCur->pOrigCursor ){
    return cursorPayloadReadResult(pCur->pBtree,
        origBtreePayload(pCur->pOrigCursor, offset, amt, pBuf));
  }
  return cursorPayloadReadResult(pCur->pBtree,
      prollyBtCursorPayload(pCur, offset, amt, pBuf));
}

static SQLITE_NOINLINE const void *prollyBtCursorPayloadFetchSlow(
  BtCursor *pCur,
  u32 *pAmt
){
  const u8 *pData;
  int nData;
  if( cursorEnsureMaterialized(pCur, 1)!=SQLITE_OK ){
    if( pAmt ) *pAmt = 0;
    return 0;
  }
  assert( pCur->eState==CURSOR_VALID );
  if( pCur->pCachedPayload && pCur->nCachedPayload > 0 ){
    if( pAmt ) *pAmt = (u32)pCur->nCachedPayload;
    return (const void*)pCur->pCachedPayload;
  }
  if( pCur->curIntKey
   && pCur->mmActive
   && (pCur->mergeSrc==MERGE_SRC_MUT || pCur->mergeSrc==MERGE_SRC_BOTH) ){
    ProllyMutMapEntry *e;
    int rc = currentMutMapEntry(pCur, &e);
    if( rc!=SQLITE_OK ){
      pCur->eState = CURSOR_FAULT;
      pCur->skipNext = rc;
      if( pAmt ) *pAmt = 0;
      return 0;
    }
    if( e && e->nVal>0 ){
      if( pAmt ) *pAmt = (u32)e->nVal;
      return (const void*)e->pVal;
    }
    /* Never fall through to pCur->pCur: BOTH landings hold a stale tree row. */
    if( pAmt ) *pAmt = 0;
    {
      static const u8 aEmptySlop[PROLLY_NODE_BUFFER_SLOP + 1] = {0};
      return e ? (const void*)aEmptySlop : 0;
    }
  }
  if( (pCur->curIntKey || cursorHasTreePrefix(pCur))
   && pCur->pCur.eState==PROLLY_CURSOR_VALID ){
    int nLogical;
    int nAvail;
    prollyBtreeCursorCurrentTreeValueSpan(pCur, &pData, &nLogical, &nAvail);
    if( nAvail<nLogical ){
      if( pAmt ) *pAmt = (u32)nAvail;
      return (const void*)pData;
    }
  }
  {
    int rc = getCursorPayload(pCur, &pData, &nData);
    if( rc!=SQLITE_OK ){
      pCur->eState = CURSOR_FAULT;
      pCur->skipNext = cursorPayloadReadResult(pCur->pBtree, rc);
      if( pAmt ) *pAmt = 0;
      return 0;
    }
  }
  if( pAmt ) *pAmt = (u32)nData;
  return (const void*)pData;
}
/* Read one field of the current index entry straight from its sortkey.
** SQLITE_NOTFOUND whenever the entry's record is not the key itself --
** stored payload, cached payload, deferred DESC landing -- so the caller
** falls back to the record path. */
int sqlite3BtreeProllySortKeyField(
  BtCursor *pCur, int iField, SortKeyField *pField, u32 *aSerial
){
  const u8 *pKey;
  int nKey;
  if( pCur->pCurOps!=&prollyCursorOps || pCur->curIntKey
   || pCur->eState!=CURSOR_VALID || pCur->deferredMergedSeek
   || (pCur->pCachedPayload && pCur->nCachedPayload>0) ){
    return SQLITE_NOTFOUND;
  }
  if( pCur->mmActive
   && (pCur->mergeSrc==MERGE_SRC_MUT || pCur->mergeSrc==MERGE_SRC_BOTH) ){
    ProllyMutMapEntry *e;
    int rc = currentMutMapEntry(pCur, &e);
    if( rc!=SQLITE_OK ) return rc;
    if( e==0 || (e->nVal>0 && e->pVal) ) return SQLITE_NOTFOUND;
    pKey = e->pKey; nKey = e->nKey;
  }else{
    ProllyCursorLevel *pLevel;
    ProllyNode *pNode;
    if( pCur->pCur.eState!=PROLLY_CURSOR_VALID ) return SQLITE_NOTFOUND;
    pLevel = &pCur->pCur.aLevel[pCur->pCur.iLevel];
    pNode = &pLevel->pEntry->node;
    if( !prollyNodeHasZeroValues(pNode) ){
      const u8 *pVal; int nVal;
      cursorCurrentTreeValue(pCur, &pVal, &nVal);
      if( nVal>0 ) return SQLITE_NOTFOUND;
    }
    prollyBtreeNodeKeyInline(pNode, pLevel->idx, &pKey, &nKey);
  }
  /* Fast path: col 0 or col 1 when col 0 is a fixed 9-byte ASC SORTKEY_NUM. */
  if( (iField==0 || iField==1) && pCur->pCachedKeyInfo==pCur->pKeyInfo
   && (pCur->keyInfoFlags & CUR_KI_ALL_BINARY_ASC)!=0
   && nKey>=9 && pKey[0]==SORTKEY_NUM
   && (nKey==9 || sortKeyByteStartsField(pKey[9])) ){
    int off = iField==0 ? 0 : 9;
    if( off<nKey ){
      u8 tag = pKey[off];
      if( tag==SORTKEY_NUM && nKey>=off+9
       && (nKey==off+9 || sortKeyByteStartsField(pKey[off+9])) ){
        i64 iv;
        if( sortKeyDecodeExactInt9(pKey + off + 1, &iv) ){
          pField->eType = SORTKEY_NUM; pField->desc = 0;
          pField->isReal = 0; pField->iVal = iv;
          if( aSerial ){
            if( iField==1 ){
              i64 iv0;
              aSerial[0] = sortKeyDecodeExactInt9(pKey + 1, &iv0) ? 6 : 7;
            }
            aSerial[iField] = 6;
          }
          return SQLITE_OK;
        }
      }else if( iField==1 && tag==SORTKEY_TEXT ){
        const u8 *pZero = sortKeyFindZeroOrFF(pKey + 10, pKey + nKey, 0);
        if( pZero && pZero + 1 < pKey + nKey && pZero[1]==0 ){
          pField->eType = SORTKEY_TEXT; pField->desc = 0;
          pField->pEnc = pKey + 10;
          pField->nEnc = pField->nData = (int)(pZero - (pKey + 10));
          if( aSerial ){
            i64 iv0;
            aSerial[0] = sortKeyDecodeExactInt9(pKey + 1, &iv0) ? 6 : 7;
            aSerial[1] = 13;
          }
          return SQLITE_OK;
        }
      }else if( iField==1 && tag==SORTKEY_NULL ){
        pField->eType = SORTKEY_NULL; pField->desc = 0;
        if( aSerial ){
          i64 iv0;
          aSerial[0] = sortKeyDecodeExactInt9(pKey + 1, &iv0) ? 6 : 7;
          aSerial[1] = 0;
        }
        return SQLITE_OK;
      }
    }
  }
  return sortKeyFieldAt(pKey, nKey, pCur->pKeyInfo, iField, pField, aSerial,
                        pCur->pBt ? &pCur->pBt->stats : 0);
}

const void *prollyBtCursorPayloadFetch(BtCursor *pCur, u32 *pAmt){
  if( !pCur->deferredMergedSeek
   && pCur->pCachedPayload && pCur->nCachedPayload>0 ){
    if( pAmt ) *pAmt = (u32)pCur->nCachedPayload;
    return (const void*)pCur->pCachedPayload;
  }
  return prollyBtCursorPayloadFetchSlow(pCur, pAmt);
}
const void *sqlite3BtreePayloadFetch(BtCursor *pCur, u32 *pAmt){
  if( !pCur ) return 0;
  if( pCur->pOrigCursor ) return origBtreePayloadFetch(pCur->pOrigCursor, pAmt);
  return prollyBtCursorPayloadFetch(pCur, pAmt);
}
static SQLITE_NOINLINE const void *prollyBtCursorPayloadFetchWithSizeSlow(
  BtCursor *pCur, u32 *pAmt, u32 *pSize
){
  *pSize = prollyBtCursorPayloadSizeSlow(pCur);
  return prollyBtCursorPayloadFetch(pCur, pAmt);
}
SQLITE_OPT_INLINE const void *sqlite3BtreePayloadFetchWithSize(
  BtCursor *pCur, u32 *pAmt, u32 *pSize
){
  if( !pCur ) return 0;
  if( pCur->pOrigCursor ){
    return origBtreePayloadFetchWithSize(pCur->pOrigCursor, pAmt, pSize);
  }
  if( !pCur->deferredMergedSeek
   && pCur->pCachedPayload && pCur->nCachedPayload>0 ){
    *pAmt = *pSize = (u32)pCur->nCachedPayload;
    return (const void*)pCur->pCachedPayload;
  }
  return prollyBtCursorPayloadFetchWithSizeSlow(pCur, pAmt, pSize);
}

sqlite3_int64 prollyBtCursorMaxRecordSize(BtCursor *pCur){
  (void)pCur;
  return PROLLY_MAX_RECORD_SIZE;
}
sqlite3_int64 sqlite3BtreeMaxRecordSize(BtCursor *pCur){
  return pCur->pCurOps->xMaxRecordSize(pCur);
}

i64 prollyBtCursorOffset(BtCursor *pCur){
  (void)pCur;
  return 0;
}
i64 sqlite3BtreeOffset(BtCursor *pCur){
  return pCur->pCurOps->xOffset(pCur);
}

/* True when the record's last field is NULL: only then can a shorter stored
** record, read with absent trailing fields as NULL, be the same row. */
static int recordEndsInNull(const u8 *p, int n){
  u64 nHdr, st = 1;
  int i, off;
  if( n<=0 ) return 0;
  if( p[0] < 0x80 ){
    int h = p[0];
    if( h<=1 || h>n || p[h-1]!=0 ) return 0;
    if( h==2 || (p[h-2]<0x80 && h<11) ) return 1;
  }
  off = sqlite3GetVarint(p, &nHdr);
  if( nHdr>(u64)n ) return 0;
  for(i=off; i<(int)nHdr; ){
    i += sqlite3GetVarint(p+i, &st);
  }
  return i>off && st==0;
}

/* An insert over a key whose stored row it replaces (DELETE then INSERT in one
** transaction, or REPLACE) should keep the stored bytes when they already say
** the same thing, as an in-place overwrite does, so the table hash does not
** move. bOverwrite admits a key with no pending edit, and 2 admits any
** pending edit as well. *ppKeep is a copy the
** caller frees. nSchemaField is the current record width, or 0. bTrimmed means
** this write already dropped trailing NULLs, so a longer stored row can still
** be the same values even though the new record does not end in NULL. A write
** that did neither skips the base lookup. */
int prollyBaseBytesOverPendingDelete(
  BtCursor *pCur,
  const u8 *pKey, int nKey, i64 intKey,
  const u8 *pNew, int nNew,
  int nSchemaField,
  int bTrimmed,
  int bOverwrite,
  ProllyFieldAbsentIsNull xAbsentIsNull,
  void *pAbsentCtx,
  u8 **ppKeep, int *pnKeep
){
  ProllyMutMapEntry *pEntry = 0;
  ProllyCursor base;
  const u8 *pOld = 0;
  int nOld = 0;
  int res = 0;
  int equal = 0;
  int rc;
  *ppKeep = 0;
  *pnKeep = 0;
  if( !pCur->pMutMap || prollyHashIsEmpty(&pCur->pCur.root) ){
    return SQLITE_OK;
  }
  if( !bTrimmed && !recordEndsInNull(pNew, nNew) ) return SQLITE_OK;
  if( !bOverwrite && !pCur->pMutMap->bHasDelete ) return SQLITE_OK;
  rc = prollyMutMapFindRc(pCur->pMutMap, pKey, nKey, intKey, &pEntry);
  if( rc!=SQLITE_OK ) return rc;
  if( bOverwrite<2
   && (pEntry ? pEntry->op!=PROLLY_EDIT_DELETE : !bOverwrite) ){
    return SQLITE_OK;
  }
  prollyCursorInit(&base, pCur->pBt->pStore, &pCur->pBt->cache,
                   &pCur->pCur.root, pCur->pCur.flags);
  rc = pKey ? prollyCursorSeekBlob(&base, pKey, nKey, &res)
            : prollyCursorSeekInt(&base, intKey, &res);
  if( rc==SQLITE_OK && res==0 && prollyCursorIsValid(&base) ){
    prollyCursorValue(&base, &pOld, &nOld);
    rc = prollyValuesInterchangeable(pOld, nOld, pNew, nNew,
                                    nSchemaField, xAbsentIsNull, pAbsentCtx,
                                    &equal);
    if( rc==SQLITE_OK && equal && nOld>0 ){
      *ppKeep = sqlite3_malloc(nOld);
      if( *ppKeep ){
        memcpy(*ppKeep, pOld, nOld);
        *pnKeep = nOld;
      }else{
        rc = SQLITE_NOMEM;
      }
    }
  }
  prollyCursorClose(&base);
  return rc;
}

static SQLITE_INLINE int cachedSortKeyCompare(
  const u8 *pKey, int nKey, const u8 *pProbe, int nProbe,
  UnpackedRecord *pIdxKey, int *pRes
){
  int n;
  if( nProbe==9 && pProbe[0]==SORTKEY_NUM && nKey>=9 ){
    if( pKey[0]!=SORTKEY_NUM ){
      *pRes = pKey[0]<SORTKEY_NUM ? -1 : 1;
      return SQLITE_OK;
    }
    {
      u64 a = prollyLoadBE64(pKey + 1), b = prollyLoadBE64(pProbe + 1);
      if( a!=b ){ *pRes = a<b ? -1 : 1; return SQLITE_OK; }
    }
    if( nKey>9 && !sortKeyByteStartsField(pKey[9]) ) return SQLITE_NOTFOUND;
    pIdxKey->eqSeen = 1; *pRes = pIdxKey->default_rc;
    return SQLITE_OK;
  }
  n = nKey<nProbe ? nKey : nProbe;
  if( n>=8 ){
    int off = 0;
    do{
      u64 a = prollyLoadBE64(pKey + off);
      u64 b = prollyLoadBE64(pProbe + off);
      if( a!=b ){ *pRes = a<b ? -1 : 1; return SQLITE_OK; }
      off += 8;
    }while( off + 8 <= n );
    if( off < n ){
      u64 a = prollyLoadBE64(pKey + n - 8);
      u64 b = prollyLoadBE64(pProbe + n - 8);
      if( a!=b ){ *pRes = a<b ? -1 : 1; return SQLITE_OK; }
    }
  }else if( n>=4 ){
    u32 a = prollyLoadBE32(pKey), b = prollyLoadBE32(pProbe);
    if( a!=b ){ *pRes = a<b ? -1 : 1; return SQLITE_OK; }
    if( n>4 ){
      a = prollyLoadBE32(pKey + n - 4); b = prollyLoadBE32(pProbe + n - 4);
      if( a!=b ){ *pRes = a<b ? -1 : 1; return SQLITE_OK; }
    }
  }else{
    int cmp = prollyBytesCmpFast(pKey, pProbe, n);
    if( cmp!=0 ){ *pRes = cmp<0 ? -1 : 1; return SQLITE_OK; }
  }
  if( nKey<nProbe ){
    *pRes = -1;
  }else if( nKey>nProbe && !sortKeyByteStartsField(pKey[nProbe]) ){
    return SQLITE_NOTFOUND;  /* probe ended mid-field */
  }else{
    pIdxKey->eqSeen = 1;
    *pRes = pIdxKey->default_rc;
  }
  return SQLITE_OK;
}

int sqlite3BtreeProllyCachedIndexKeyCompare(
  BtCursor *pCur,
  UnpackedRecord *pIdxKey,
  int bStorageOrder,
  int *pRes
){
  const u8 *pKey = 0;
  int nKey = 0;
  int bAscBeforeDesc = 0;
  u8 kiFlags;
  int rc;
  if( !pCur || pCur->pCurOps!=&prollyCursorOps || pCur->curIntKey ){
    return SQLITE_NOTFOUND;
  }
  if( pCur->eState!=CURSOR_VALID || !pIdxKey || !pCur->pKeyInfo ){
    return SQLITE_NOTFOUND;
  }
  /* Fast path: clean-tree ALL_BINARY_ASC cursor with a cached probe key. */
  if( !pCur->mmActive
   && pCur->pCachedKeyInfo==pCur->pKeyInfo
   && (pCur->keyInfoFlags & CUR_KI_ALL_BINARY_ASC)!=0
   && (!pCur->isTableRoot
       || (int)pIdxKey->nField<=(int)pCur->pKeyInfo->nKeyField)
   && pCur->pCur.eState==PROLLY_CURSOR_VALID ){
    const u8 *pProbe = 0;
    int nProbe = 0;
    if( (pCur->hints & BTREE_SEEK_EQ)!=0
     && pCur->nEqProbeSortKey>0
     && pCur->nEqProbeKeyField==(int)pIdxKey->nField ){
      if( pCur->eqSeekMatch!=0 ){
        if( pCur->eqSeekMatch>0 ){
          pIdxKey->eqSeen = 1;
          *pRes = pIdxKey->default_rc;
        }else{
          *pRes = 1;
        }
        return SQLITE_OK;
      }
      pProbe = pCur->pSeekSortKey;
      nProbe = pCur->nEqProbeSortKey;
    }else if( pCur->nCompareSortKey>0
           && pCur->nCompareKeyField==(int)pIdxKey->nField ){
      pProbe = pCur->compareKeyInBuf ? pCur->aCompareSortKey
                                     : pCur->pCompareSortKey;
      nProbe = pCur->nCompareSortKey;
    }
    if( pProbe ){
      ProllyCursorLevel *pLevel = &pCur->pCur.aLevel[pCur->pCur.iLevel];
      prollyBtreeNodeKeyInline(&pLevel->pEntry->node, pLevel->idx, &pKey, &nKey);
      return cachedSortKeyCompare(pKey, nKey, pProbe, nProbe, pIdxKey, pRes);
    }
  }
  kiFlags = cursorKeyInfoFlags(pCur);
  /* Sort keys disagree with SQL order on custom collations, NOCASE NULs,
  ** and ASC wide numerics preceding a DESC column. */
  if( !bStorageOrder
   && (kiFlags & (CUR_KI_HAS_UNSUPPORTED_COLL
                 |CUR_KI_HAS_NOCASE
                 |CUR_KI_ASC_BEFORE_DESC))!=0 ){
    if( ((kiFlags & CUR_KI_HAS_UNSUPPORTED_COLL)!=0
         && keyInfoHasUnsupportedCollation(pCur->pKeyInfo, (int)pIdxKey->nField))
     || ((kiFlags & CUR_KI_HAS_NOCASE)!=0
         && unpackedRecordHasNocaseNul(pCur->pKeyInfo, pIdxKey)) ){
      return SQLITE_NOTFOUND;
    }
    if( (kiFlags & CUR_KI_ASC_BEFORE_DESC)!=0 ){
      bAscBeforeDesc = sortKeyInfoHasAscBeforeDesc(pCur->pKeyInfo,
                                                   (int)pIdxKey->nField);
      if( bAscBeforeDesc
       && sortKeyUnpackedHasWideNumericDesc(pCur->pKeyInfo, pIdxKey) ){
        return SQLITE_NOTFOUND;
      }
    }
  }
  /* A table root's key holds only the primary key. A probe that also bounds
  ** a non-key column compares past it, against the record. */
  if( pCur->isTableRoot
   && (int)pIdxKey->nField>(int)pCur->pKeyInfo->nKeyField ){
    return SQLITE_NOTFOUND;
  }
  if( !pCur->mmActive ){
    ProllyCursor *pProllyCur = &pCur->pCur;
    ProllyCursorLevel *pLevel;
    if( pProllyCur->eState!=PROLLY_CURSOR_VALID ) return SQLITE_NOTFOUND;
    pLevel = &pProllyCur->aLevel[pProllyCur->iLevel];
    prollyBtreeNodeKeyInline(&pLevel->pEntry->node, pLevel->idx, &pKey, &nKey);
  }else{
    rc = currentMergedKey(pCur, &pKey, &nKey);
    if( rc!=SQLITE_OK ) return rc;
  }
  if( bAscBeforeDesc ){
    int hasWideDesc = 0;
    rc = sortKeyHasWideNumericDesc(pKey, nKey, &hasWideDesc);
    if( rc!=SQLITE_OK ) return rc;
    if( hasWideDesc ) return SQLITE_NOTFOUND;
  }
  if( (pCur->hints & BTREE_SEEK_EQ)!=0
   && pCur->nEqProbeSortKey>0
   && pCur->nEqProbeKeyField==(int)pIdxKey->nField ){
    return cachedSortKeyCompare(pKey, nKey, pCur->pSeekSortKey,
                                pCur->nEqProbeSortKey, pIdxKey, pRes);
  }
  {
    const u8 *pProbe;
    if( pCur->nCompareSortKey<=0
     || pCur->nCompareKeyField!=(int)pIdxKey->nField ){
      int nIntField = (int)pIdxKey->nField;
      if( cursorUnpackedRecordCanUseIntSortKey(pCur, pIdxKey, nIntField) ){
        if( nIntField <= (int)sizeof(pCur->aCompareSortKey)/18 ){
          u8 *pTmp = pCur->aCompareSortKey;
          int nTmp = sizeof(pCur->aCompareSortKey);
          rc = sortKeyFromUnpackedIntRecordBuffer(
              pIdxKey, nIntField, &pTmp, &nTmp, &pCur->nCompareSortKey);
          pCur->compareKeyInBuf = 1;
        }else{
          pCur->compareKeyInBuf = 0;
          rc = sortKeyFromUnpackedIntRecordBuffer(
              pIdxKey, nIntField, &pCur->pCompareSortKey,
              &pCur->nCompareSortKeyAlloc, &pCur->nCompareSortKey);
        }
      }else{
        pCur->compareKeyInBuf = 0;
        rc = sortKeyFromUnpackedForCount(
            pCur, pIdxKey, &pCur->pCompareSortKey,
            &pCur->nCompareSortKeyAlloc, &pCur->nCompareSortKey);
      }
      if( rc!=SQLITE_OK ){
        CLEAR_CACHED_COMPARE_KEY(pCur);
        return rc;
      }
      pCur->nCompareKeyField = (int)pIdxKey->nField;
    }
    pProbe = pCur->compareKeyInBuf ? pCur->aCompareSortKey
                                   : pCur->pCompareSortKey;
    return cachedSortKeyCompare(pKey, nKey, pProbe,
                                pCur->nCompareSortKey, pIdxKey, pRes);
  }
}

void sqlite3BtreeProllyClearCompareKey(BtCursor *pCur){
  if( pCur ){
    CLEAR_CACHED_COMPARE_KEY(pCur);
  }
}

#endif
