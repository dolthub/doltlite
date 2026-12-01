#ifdef DOLTLITE_PROLLY

#include "prolly_btree_int.h"
#include "prolly_diff.h"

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
  if( amt>0 ){
    u32 nPrefix = offset < (u32)nAvail ? (u32)nAvail - offset : 0;
    if( nPrefix>amt ) nPrefix = amt;
    if( nPrefix>0 ) memcpy(pBuf, pData + offset, nPrefix);
    if( nPrefix<amt ) memset((u8*)pBuf + nPrefix, 0, amt - nPrefix);
  }
  return SQLITE_OK;
}

/* No error channel: fault the cursor and stash rc in skipNext, else OOM
** during a deferred seek would return a fake row under SQLITE_OK. */
static SQLITE_NOINLINE i64 prollyBtCursorIntegerKeySlow(BtCursor *pCur){
  if( pCur->eState==CURSOR_FAULT ) return 0;
  if( pCur->deferredMergedSeek && pCur->pMutMap ){
    int rc = materializeDeferredMergedSeekBackward(pCur);
    if( rc!=SQLITE_OK ){
      pCur->eState = CURSOR_FAULT;
      pCur->skipNext = btreeReadResult(pCur->pBtree, rc);
      return 0;
    }
    if( pCur->eState!=CURSOR_VALID ) return 0;
  }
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
  if( pCur->pCurOps==&prollyCursorOps ){
    return prollyBtCursorIntegerKey(pCur);
  }
  return pCur->pCurOps->xIntegerKey(pCur);
}

i64 sqlite3BtreeSqlRowid(BtCursor *pCur){
  if( pCur->pCurOps==&prollyCursorOps ){
    if( pCur->curIntKey ) return prollyBtCursorIntegerKey(pCur);
    return prollyBtCursorSyntheticRowid(pCur);
  }
  return pCur->pCurOps->xIntegerKey(pCur);
}

static SQLITE_NOINLINE i64 prollyBtCursorSyntheticRowid(BtCursor *pCur){
  const u8 *pKey = 0;
  int nKey = 0;

  if( pCur->eState==CURSOR_FAULT ) return 0;
  if( pCur->deferredMergedSeek && pCur->pMutMap ){
    int rc = materializeDeferredMergedSeekBackward(pCur);
    if( rc!=SQLITE_OK ){
      pCur->eState = CURSOR_FAULT;
      pCur->skipNext = btreeReadResult(pCur->pBtree, rc);
      return 0;
    }
    if( pCur->eState!=CURSOR_VALID ) return 0;
  }
  if( pCur->eState!=CURSOR_VALID ) return 0;

  if( pCur->mmActive
   && (pCur->mergeSrc==MERGE_SRC_MUT || pCur->mergeSrc==MERGE_SRC_BOTH) ){
    ProllyMutMapEntry *e;
    int rc = currentMutMapEntry(pCur, &e);
    if( rc!=SQLITE_OK ){
      pCur->eState = CURSOR_FAULT;
      pCur->skipNext = rc;
      return 0;
    }
    if( !e ) return 0;
    pKey = e->pKey;
    nKey = e->nKey;
  }else if( prollyCursorIsValid(&pCur->pCur) ){
    prollyCursorKey(&pCur->pCur, &pKey, &nKey);
  }else{
    return 0;
  }
  {
    i64 v = 0;
    int rc = doltliteSyntheticRowidFromSortKey(pKey, nKey, pCur->pKeyInfo, &v);
    if( rc!=SQLITE_OK ){
      pCur->eState = CURSOR_FAULT;
      pCur->skipNext = rc;
      return 0;
    }
    return v;
  }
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
  if( pCur->deferredTreeSeek || !prollyCursorIsValid(&pCur->pCur) ){
    return SQLITE_NOTFOUND;
  }
  if( cursorHasTreePrefix(pCur) ){
    int rc = cursorLoadFullLeaf(pCur, ~(u32)0);
    if( rc!=SQLITE_OK ) return rc;
  }
  prollyCursorKey(&pCur->pCur, ppKey, pnKey);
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
  int off;
  int j;
  int rc;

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
  rc = prollyBtCursorCurrentSortKey(pIdx, &pKey, &nKey);
  if( rc!=SQLITE_OK ) return rc;
  off = sortKeyFieldOffset(pKey, nKey, pIk, first);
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
  if( pCur->eState==CURSOR_FAULT ) return 0;
  if( pCur->deferredMergedSeek && pCur->pMutMap ){
    int rc = materializeDeferredMergedSeekBackward(pCur);
    if( rc!=SQLITE_OK ){
      pCur->eState = CURSOR_FAULT;
      pCur->skipNext = btreeReadResult(pCur->pBtree, rc);
      return 0;
    }
    if( pCur->eState!=CURSOR_VALID ) return 0;
  }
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
      pCur->skipNext = btreeReadResult(pCur->pBtree, rc);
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
  if( pCur->pCurOps==&prollyCursorOps ){
    return prollyBtCursorPayloadSize(pCur);
  }
  return pCur->pCurOps->xPayloadSize(pCur);
}

int copyZeroTailPayload(
  ProllyMutMapEntry *e,
  u32 offset,
  u32 amt,
  void *pBuf
){
  i64 nTotal = (i64)e->nVal + e->nZeroTail;
  if( (i64)offset + (i64)amt > nTotal ){
    return SQLITE_CORRUPT_BKPT;
  }
  if( amt>0 ){
    u32 nPrefix = offset < (u32)e->nVal ? (u32)e->nVal - offset : 0;
    if( nPrefix>amt ) nPrefix = amt;
    if( nPrefix>0 ) memcpy(pBuf, e->pVal + offset, nPrefix);
    if( nPrefix<amt ) memset((u8*)pBuf + nPrefix, 0, amt - nPrefix);
  }
  return SQLITE_OK;
}

int prollyBtCursorPayload(BtCursor *pCur, u32 offset, u32 amt, void *pBuf){
  const u8 *pData;
  int nData;
  int rc;

  if( pCur->eState==CURSOR_FAULT ){
    return pCur->skipNext ? pCur->skipNext : SQLITE_ABORT;
  }
  if( pCur->deferredMergedSeek && pCur->pMutMap ){
    rc = materializeDeferredMergedSeekBackward(pCur);
    if( rc!=SQLITE_OK ) return rc;
    if( pCur->eState!=CURSOR_VALID ) return SQLITE_ABORT;
  }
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
  return btreeReadResult(pCur->pBtree,
      pCur->pCurOps->xPayload(pCur, offset, amt, pBuf));
}

static SQLITE_NOINLINE const void *prollyBtCursorPayloadFetchSlow(
  BtCursor *pCur,
  u32 *pAmt
){
  const u8 *pData;
  int nData;

  if( pCur->eState==CURSOR_FAULT ){
    if( pAmt ) *pAmt = 0;
    return 0;
  }
  if( pCur->deferredMergedSeek && pCur->pMutMap ){
    int rc = materializeDeferredMergedSeekBackward(pCur);
    if( rc!=SQLITE_OK ){
      pCur->eState = CURSOR_FAULT;
      pCur->skipNext = btreeReadResult(pCur->pBtree, rc);
      if( pAmt ) *pAmt = 0;
      return 0;
    }
    if( pCur->eState!=CURSOR_VALID ){
      if( pAmt ) *pAmt = 0;
      return 0;
    }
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
    return e ? (const void*)"" : 0;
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
      pCur->skipNext = btreeReadResult(pCur->pBtree, rc);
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
  BtCursor *pCur,
  int iField,
  SortKeyField *pField,
  u32 *aSerial
){
  const u8 *pKey;
  int nKey;

  if( pCur->pCurOps!=&prollyCursorOps || pCur->curIntKey ){
    return SQLITE_NOTFOUND;
  }
  if( pCur->eState!=CURSOR_VALID || pCur->deferredMergedSeek ){
    return SQLITE_NOTFOUND;
  }
  if( pCur->pCachedPayload && pCur->nCachedPayload>0 ){
    return SQLITE_NOTFOUND;
  }
  if( pCur->mmActive
   && (pCur->mergeSrc==MERGE_SRC_MUT || pCur->mergeSrc==MERGE_SRC_BOTH) ){
    ProllyMutMapEntry *e;
    int rc = currentMutMapEntry(pCur, &e);
    if( rc!=SQLITE_OK ) return rc;
    if( e==0 || (e->nVal>0 && e->pVal) ) return SQLITE_NOTFOUND;
    pKey = e->pKey;
    nKey = e->nKey;
  }else{
    const u8 *pVal;
    int nVal;
    if( pCur->pCur.eState!=PROLLY_CURSOR_VALID ) return SQLITE_NOTFOUND;
    cursorCurrentTreeValue(pCur, &pVal, &nVal);
    if( nVal>0 ) return SQLITE_NOTFOUND;
    prollyCursorKey(&pCur->pCur, &pKey, &nKey);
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
  if( pCur->pCurOps==&prollyCursorOps ){
    return prollyBtCursorPayloadFetch(pCur, pAmt);
  }
  return pCur->pCurOps->xPayloadFetch(pCur, pAmt);
}
const void *sqlite3BtreePayloadFetchWithSize(
  BtCursor *pCur,
  u32 *pAmt,
  u32 *pSize
){
  if( !pCur ) return 0;
  if( pCur->pCurOps==&prollyCursorOps
   && !pCur->deferredMergedSeek
   && pCur->pCachedPayload && pCur->nCachedPayload>0 ){
    *pAmt = *pSize = (u32)pCur->nCachedPayload;
    return (const void*)pCur->pCachedPayload;
  }
  *pSize = sqlite3BtreePayloadSize(pCur);
  return sqlite3BtreePayloadFetch(pCur, pAmt);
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

#endif
