#ifdef DOLTLITE_PROLLY

#include "prolly_btree_int.h"

int countTreeEntries(Btree *pBtree, Pgno iTable, i64 *pCount){
  int rc;
  struct TableEntry *pTE;
  BtShared *pBt = pBtree->pBt;

  pTE = findTable(pBtree, iTable);
  if( !pTE || prollyHashIsEmpty(&pTE->root) ){
    *pCount = 0;
    return SQLITE_OK;
  }

  {
    u64 cnt = 0;
    rc = prollySubtreeCount(pBt->pStore, &pBt->cache, &pTE->root, &cnt);
    *pCount = (i64)cnt;
  }
  return rc;
}

int flushPendingToScratchRoot(
  BtShared *pBt,
  const struct TableEntry *pTE,
  ProllyHash *pNewRoot
){
  return prollyMutateTableRoot(pBt, &pTE->root, pTE->flags,
                               (ProllyMutMap*)pTE->pPending, pNewRoot);
}

/* Counts the tree as a reader sees it. Unflushed edits are applied to a
** scratch root, because a positioned cursor still reads the live one. */
int countTreeEntriesLive(Btree *pBtree, Pgno iTable, i64 *pCount){
  struct TableEntry *pTE = findTable(pBtree, iTable);
  ProllyMutMap *pMap = pTE ? (ProllyMutMap*)pTE->pPending : 0;
  if( pMap && !prollyMutMapIsEmpty(pMap) ){
    ProllyHash newRoot, live;
    int rc = flushPendingToScratchRoot(pBtree->pBt, pTE, &newRoot);
    if( rc!=SQLITE_OK ) return rc;
    live = pTE->root;
    pTE->root = newRoot;
    rc = countTreeEntries(pBtree, iTable, pCount);
    pTE->root = live;
    return rc;
  }
  return countTreeEntries(pBtree, iTable, pCount);
}

static int countCursorLeftSiblings(
  ChunkStore *pStore,
  ProllyCache *pCache,
  ProllyCursor *pCur,
  int iLevel,
  i64 *pCount
){
  ProllyCacheEntry *pEntry = pCur->aLevel[iLevel].pEntry;
  int iChild = pCur->aLevel[iLevel].idx;
  int i;
  i64 n = 0;
  int rc = SQLITE_OK;

  if( !pEntry || pEntry->node.level==0 ){
    *pCount = 0;
    return SQLITE_OK;
  }

  for(i=0; i<iChild; i++){
    if( prollyNodeHasSubtreeCounts(&pEntry->node) ){
      n += (i64)prollyNodeChildSubtreeCount(&pEntry->node, i);
    }else{
      ProllyHash childHash;
      u64 nChild = 0;
      prollyNodeChildHash(&pEntry->node, i, &childHash);
      rc = prollySubtreeCount(pStore, pCache, &childHash, &nChild);
      if( rc!=SQLITE_OK ) return rc;
      n += (i64)nChild;
    }
  }

  *pCount = n;
  return SQLITE_OK;
}

static int prollyCursorCurrentRank(
  ChunkStore *pStore,
  ProllyCache *pCache,
  ProllyCursor *pCur,
  i64 *pRank
){
  ProllyCacheEntry *pLeaf;
  i64 n = 0;
  int i;
  int rc;

  if( pCur->eState!=PROLLY_CURSOR_VALID ){
    *pRank = 0;
    return SQLITE_OK;
  }

  for(i=0; i<pCur->iLevel; i++){
    i64 nLeft = 0;
    rc = countCursorLeftSiblings(pStore, pCache, pCur, i, &nLeft);
    if( rc!=SQLITE_OK ) return rc;
    n += nLeft;
  }

  pLeaf = pCur->aLevel[pCur->iLevel].pEntry;
  if( !pLeaf || pLeaf->node.level!=0 ) return SQLITE_CORRUPT;
  n += pCur->aLevel[pCur->iLevel].idx;
  *pRank = n;
  return SQLITE_OK;
}

static int countTreeIntRange(
  Btree *pBtree, Pgno iTable, i64 iLower, i64 iUpper, i64 *pCount
){
  BtShared *pBt = pBtree->pBt;
  struct TableEntry *pTE;
  ProllyCursor cur;
  i64 nBeforeLower = 0, nThroughUpper = 0;
  int resLower = 0, resUpper = 0, rc;

  *pCount = 0;
  if( iLower>iUpper ) return SQLITE_OK;
  pTE = findTable(pBtree, iTable);
  if( !pTE || prollyHashIsEmpty(&pTE->root) ) return SQLITE_OK;

  prollyCursorInit(&cur, pBt->pStore, &pBt->cache, &pTE->root, pTE->flags);
  if( iLower>SMALLEST_INT64 ){
    rc = prollyCursorSeekInt(&cur, iLower-1, &resLower);
    if( rc!=SQLITE_OK || cur.eState!=PROLLY_CURSOR_VALID ){
      prollyCursorClose(&cur);
      return rc;
    }
    {
      ProllyCacheEntry *pLeaf = cur.aLevel[cur.iLevel].pEntry;
      if( pLeaf && pLeaf->node.nItems>0
       && iUpper<=prollyNodeIntKey(&pLeaf->node, pLeaf->node.nItems - 1) ){
        int leafRes = 0;
        int upperIdx = prollyNodeSearchInt(&pLeaf->node, iUpper, &leafRes,
                                           pBt->cache.pStats);
        i64 diff = (i64)upperIdx + (leafRes==0 ? 1 : 0)
                 - ((i64)cur.aLevel[cur.iLevel].idx + (resLower<=0 ? 1 : 0));
        prollyCursorClose(&cur);
        *pCount = diff>0 ? diff : 0;
        return SQLITE_OK;
      }
    }
    rc = prollyCursorCurrentRank(pBt->pStore, &pBt->cache, &cur, &nBeforeLower);
    if( rc!=SQLITE_OK ){ prollyCursorClose(&cur); return rc; }
    if( resLower<=0 ) nBeforeLower++;
  }
  rc = prollyCursorSeekInt(&cur, iUpper, &resUpper);
  if( rc==SQLITE_OK && cur.eState==PROLLY_CURSOR_VALID ){
    rc = prollyCursorCurrentRank(pBt->pStore, &pBt->cache, &cur, &nThroughUpper);
    if( rc==SQLITE_OK && resUpper<=0 ) nThroughUpper++;
  }
  prollyCursorClose(&cur);
  if( rc!=SQLITE_OK ) return rc;
  *pCount = nThroughUpper > nBeforeLower ? nThroughUpper - nBeforeLower : 0;
  return SQLITE_OK;
}

int sortKeyFromUnpackedRecordBuffer(
  BtCursor *pCur,
  UnpackedRecord *pRec,
  int nKeyField,
  u8 **ppBuf,
  int *pnAlloc,
  int *pnOut,
  u8 **ppScratchRec,
  int *pnScratchRecAlloc
){
  int rc;
  int nIntField = nKeyField>0 ? nKeyField : (int)pRec->nField;
  if( unpackedRecordCanUseIntSortKey(pCur, pRec, nIntField) ){
    return sortKeyFromUnpackedIntRecordBuffer(
        pRec, nIntField, ppBuf, pnAlloc, pnOut);
  }
  rc = sortKeyFromMemPrefixCollBuffer(
      pRec->aMem, (int)pRec->nField, nKeyField, pCur->pKeyInfo,
      ppBuf, pnAlloc, pnOut);
  if( rc==SQLITE_NOTFOUND ){
    u8 *pLocalRec = 0;
    int nLocalAlloc = 0;
    int nSerKey = 0;
    u8 **ppSer = ppScratchRec ? ppScratchRec : &pLocalRec;
    int *pnSerAlloc = ppScratchRec ? pnScratchRecAlloc : &nLocalAlloc;
    rc = serializeUnpackedRecordBuffer(pRec, ppSer, pnSerAlloc, &nSerKey);
    if( rc==SQLITE_OK ){
      rc = sortKeyFromRecordPrefixCollBuffer(
          *ppSer, nSerKey, nKeyField, pCur->pKeyInfo, ppBuf, pnAlloc, pnOut);
    }
    sqlite3_free(pLocalRec);
  }
  return rc;
}

int sortKeyFromUnpackedForCount(
  BtCursor *pCur,
  UnpackedRecord *pRec,
  u8 **ppBuf,
  int *pnAlloc,
  int *pnOut
){
  int nKeyField = 0;
  if( pCur->pKeyInfo && pRec->nField < pCur->pKeyInfo->nAllField ){
    nKeyField = (int)pRec->nField;
  }
  return sortKeyFromUnpackedRecordBuffer(
      pCur, pRec, nKeyField, ppBuf, pnAlloc, pnOut, 0, 0);
}

int prollyMemIsExact9ByteSortKeyNum(const Mem *pMem){
  if( pMem->flags & MEM_Real ) return 1;
  if( pMem->flags & (MEM_Int|MEM_IntReal) ){
    i64 v = pMem->u.i;
    double d = (double)v;
    return d>=-9223372036854775808.0
        && d<9223372036854775808.0
        && ((i64)d)==v;
  }
  return 0;
}

/* Exclusive end after a complete field prefix. Exact 9-byte numerics prefix
** an 18-byte neighbor; a raw successor would count that neighbor in. */
int prollyBlobFieldSuccessor(
  const u8 *pKey,
  int nKey,
  int bLastExactNum,
  u8 **ppOut,
  int *pnOut
){
  if( bLastExactNum && nKey>=9 && pKey[nKey-9]==SORTKEY_NUM ){
    u8 *pOut = sqlite3_malloc(nKey + 1);
    if( !pOut ) return SQLITE_NOMEM;
    memcpy(pOut, pKey, (size_t)nKey);
    pOut[nKey] = SORTKEY_NUM_EXT;
    *ppOut = pOut;
    *pnOut = nKey + 1;
    return SQLITE_OK;
  }
  return sortKeyPrefixSuccessor(pKey, nKey, ppOut, pnOut);
}

static int estimateBlobRank(
  Btree *pBtree,
  struct TableEntry *pTE,
  const u8 *pKey,
  int nKey,
  i64 *pRank,
  i64 *pTotal
){
  ProllyCursor cur;
  ProllyNode *pNode;
  u64 total = 0, rank = 0;
  int res = 0;
  int rc;
  int i, j;

  prollyCursorInit(&cur, pBtree->pBt->pStore, &pBtree->pBt->cache,
                   &pTE->root, pTE->flags);
  rc = prollyCursorSeekBlob(&cur, pKey, nKey, &res);
  if( rc!=SQLITE_OK ) goto done;
  if( cur.eState!=PROLLY_CURSOR_VALID ){
    *pRank = *pTotal = 0;
    goto done;
  }
  pNode = &cur.aLevel[0].pEntry->node;
  if( pNode->level==0 ){
    total = pNode->nItems;
  }else{
    if( !prollyNodeHasSubtreeCounts(pNode) ){
      rc = SQLITE_NOTFOUND;
      goto done;
    }
    for(i=0; i<pNode->nItems; i++){
      u64 n = prollyNodeChildSubtreeCount(pNode, i);
      if( n>(u64)LARGEST_INT64-total ){
        rc = SQLITE_CORRUPT;
        goto done;
      }
      total += n;
    }
  }
  for(i=0; i<cur.iLevel; i++){
    pNode = &cur.aLevel[i].pEntry->node;
    if( !prollyNodeHasSubtreeCounts(pNode) ){
      rc = SQLITE_NOTFOUND;
      goto done;
    }
    for(j=0; j<cur.aLevel[i].idx; j++){
      u64 n = prollyNodeChildSubtreeCount(pNode, j);
      if( n>total-rank ){
        rc = SQLITE_CORRUPT;
        goto done;
      }
      rank += n;
    }
  }
  rank += cur.aLevel[cur.iLevel].idx + (res<0);
  if( rank>total ){
    rc = SQLITE_CORRUPT;
    goto done;
  }
  *pRank = (i64)rank;
  *pTotal = (i64)total;
done:
  prollyCursorClose(&cur);
  return rc;
}

/* Ascending numeric prefix ranks in the tree before applying pending edits. */
int sqlite3BtreeProllyRangeRank(
  Btree *pBtree,
  Pgno iTable,
  i64 value,
  i64 *pLess,
  i64 *pLessEq,
  i64 *pTotal,
  i64 *pPending
){
  struct TableEntry *pTE;
  u8 key[18];
  u8 *pNext = 0;
  int nKey = 0, nNext = 0;
  int rc;

  if( !pBtree || sqlite3BtreeUsesOrig(pBtree) ) return SQLITE_NOTFOUND;
  pTE = findTable(pBtree, iTable);
  if( !pTE || (pTE->flags & BTREE_INTKEY)!=0 ) return SQLITE_NOTFOUND;
  *pPending = pTE->pPending
      ? prollyMutMapCount((ProllyMutMap*)pTE->pPending) : 0;
  if( prollyHashIsEmpty(&pTE->root) ){
    *pLess = *pLessEq = *pTotal = 0;
    return SQLITE_OK;
  }
  rc = sortKeyFromInt64(value, key, &nKey);
  if( rc==SQLITE_OK ){
    if( value > -9007199254740992LL && value < 9007199254740992LL ){
      rc = sortKeyPrefixSuccessor(key, nKey, &pNext, &nNext);
    }else{
      rc = prollyBlobFieldSuccessor(key, nKey, nKey==9, &pNext, &nNext);
    }
  }
  if( rc==SQLITE_OK ){
    rc = estimateBlobRank(pBtree, pTE, key, nKey, pLess, pTotal);
  }
  if( rc==SQLITE_OK ){
    if( pNext ){
      rc = estimateBlobRank(pBtree, pTE, pNext, nNext, pLessEq, pTotal);
    }else{
      *pLessEq = *pTotal;
    }
  }
  sqlite3_free(pNext);
  return rc;
}

static int encodeCountBoundLocal(
  BtCursor *pCur, UnpackedRecord *pRec, int bFastEnc,
  u8 *aLocal, int nLocal, u8 **ppKey, int *pnAlloc, int *pnKey
){
  if( bFastEnc && pRec->nField>0 && (int)pRec->nField<=pCur->pKeyInfo->nAllField
   && sortKeyFromMemBinaryAscLocal(pRec->aMem, (int)pRec->nField,
          pCur->pKeyInfo->enc, aLocal, nLocal, pnKey)==SQLITE_OK ){
    *ppKey = aLocal;
    return SQLITE_OK;
  }
  return sortKeyFromUnpackedForCount(pCur, pRec, ppKey, pnAlloc, pnKey);
}

static int countTreeBlobPrefixRange(
  BtCursor *pCur, UnpackedRecord *pLower, UnpackedRecord *pUpper, i64 *pCount
){
  BtShared *pBt = pCur->pBtree->pBt;
  struct TableEntry *pTE;
  ProllyCursor cur;
  u8 aLowerBuf[64], aUpperBuf[64] = {0}, aNextBuf[65];
  u8 *pLowerKey = 0, *pUpperKey = 0, *pUpperNext = 0;
  int nLowerKey = 0, nUpperKey = 0, nUpperNext = 0;
  int nLowerAlloc = 0, nUpperAlloc = 0, bCurInit = 0;
  int bFastEnc, resLower = 0, resUpper = 0, rc;
  i64 nLower = 0, nUpper = 0;

  *pCount = 0;
  pTE = findTable(pCur->pBtree, pCur->pgnoRoot);
  if( !pTE || prollyHashIsEmpty(&pTE->root) ) return SQLITE_OK;

  bFastEnc = pCur->pKeyInfo!=0
          && (cursorKeyInfoFlags(pCur) & CUR_KI_ALL_BINARY_ASC)!=0;
  rc = encodeCountBoundLocal(pCur, pLower, bFastEnc, aLowerBuf,
                             (int)sizeof(aLowerBuf), &pLowerKey,
                             &nLowerAlloc, &nLowerKey);
  if( rc!=SQLITE_OK ) goto done;
  rc = encodeCountBoundLocal(pCur, pUpper, bFastEnc, aUpperBuf,
                             (int)sizeof(aUpperBuf), &pUpperKey,
                             &nUpperAlloc, &nUpperKey);
  if( rc!=SQLITE_OK ) goto done;
  {
    int bLastExactNum = pUpper->nField>0
        && prollyMemIsExact9ByteSortKeyNum(&pUpper->aMem[pUpper->nField-1]);
    if( bLastExactNum && nUpperKey>=9 && pUpperKey[nUpperKey-9]==SORTKEY_NUM
     && nUpperKey + 1 <= (int)sizeof(aNextBuf) ){
      memcpy(aNextBuf, pUpperKey, (size_t)nUpperKey);
      aNextBuf[nUpperKey] = 0x80;
      pUpperNext = aNextBuf; nUpperNext = nUpperKey + 1;
    }else{
      rc = prollyBlobFieldSuccessor(pUpperKey, nUpperKey, bLastExactNum,
                                    &pUpperNext, &nUpperNext);
      if( rc!=SQLITE_OK ) goto done;
    }
  }

  prollyCursorInit(&cur, pBt->pStore, &pBt->cache, &pTE->root, pTE->flags);
  bCurInit = 1;
  rc = prollyCursorSeekBlob(&cur, pLowerKey, nLowerKey, &resLower);
  if( rc!=SQLITE_OK || cur.eState!=PROLLY_CURSOR_VALID ) goto done;

  if( pUpperNext ){
    ProllyCacheEntry *pLeaf = cur.aLevel[cur.iLevel].pEntry;
    if( pLeaf && pLeaf->node.nItems>0
     && prollyKeyCmpFast(pUpperNext, nUpperNext, pLowerKey, nLowerKey)>=0 ){
      const u8 *pLast;
      int nLast;
      prollyBtreeNodeKeyInline(&pLeaf->node, pLeaf->node.nItems - 1, &pLast, &nLast);
      if( prollyKeyCmpFast(pUpperNext, nUpperNext, pLast, nLast)<=0 ){
        int leafRes = 0;
        int upperIdx = prollyNodeSearchBlob(&pLeaf->node, pUpperNext,
                                            nUpperNext, &leafRes,
                                            pBt->cache.pStats);
        i64 diff = (i64)upperIdx - (i64)cur.aLevel[cur.iLevel].idx
                 - (resLower<0 ? 1 : 0);
        *pCount = diff>0 ? diff : 0;
        goto done;
      }
    }
    rc = prollyCursorCurrentRank(pBt->pStore, &pBt->cache, &cur, &nLower);
    if( rc!=SQLITE_OK ) goto done;
    if( resLower<0 ) nLower++;
    rc = prollyCursorSeekBlob(&cur, pUpperNext, nUpperNext, &resUpper);
    if( rc!=SQLITE_OK ) goto done;
    if( cur.eState==PROLLY_CURSOR_VALID ){
      rc = prollyCursorCurrentRank(pBt->pStore, &pBt->cache, &cur, &nUpper);
      if( rc!=SQLITE_OK ) goto done;
      if( resUpper<0 ) nUpper++;
    }
  }else{
    rc = prollyCursorCurrentRank(pBt->pStore, &pBt->cache, &cur, &nLower);
    if( rc!=SQLITE_OK ) goto done;
    if( resLower<0 ) nLower++;
    rc = countTreeEntries(pCur->pBtree, pCur->pgnoRoot, &nUpper);
    if( rc!=SQLITE_OK ) goto done;
  }
  *pCount = nUpper>nLower ? nUpper - nLower : 0;

done:
  if( bCurInit ) prollyCursorClose(&cur);
  if( pLowerKey!=aLowerBuf ) sqlite3_free(pLowerKey);
  if( pUpperKey!=aUpperBuf ) sqlite3_free(pUpperKey);
  if( pUpperNext!=aNextBuf ) sqlite3_free(pUpperNext);
  return rc;
}
/* A read must leave a positioned sibling alone: the VDBE compares against
** it and holds its payload without restoring it first. With one present the
** pending edits are applied to a scratch root that only the count sees;
** *pLive then holds the root the caller must put back. */
static int flushPendingForCount(
  BtCursor *pCur,
  struct TableEntry **ppScratch,
  ProllyHash *pLive
){
  struct TableEntry *pTE = findTable(pCur->pBtree, pCur->pgnoRoot);
  *ppScratch = 0;
  if( pTE && pTE->pPending ){
    ProllyMutMap *pMap = (ProllyMutMap*)pTE->pPending;
    if( !prollyMutMapIsEmpty(pMap) ){
      ProllyMutMap *pFlushMap = pMap;
      int captured = 0;
      int rc = SQLITE_OK;
      BtCursor *p;
      for(p=pCur->pBt->pCursor; p; p=p->pNext){
        if( p->pBtree==pCur->pBtree
         && p!=pCur
         && p->pgnoRoot==pCur->pgnoRoot
         && (p->eState==CURSOR_VALID || p->eState==CURSOR_SKIPNEXT) ){
          ProllyHash newRoot;
          rc = flushPendingToScratchRoot(pCur->pBt, pTE, &newRoot);
          if( rc!=SQLITE_OK ) return rc;
          *pLive = pTE->root;
          pTE->root = newRoot;
          *ppScratch = pTE;
          return SQLITE_OK;
        }
      }
      rc = snapshotPendingForFlush(pCur->pBtree, pCur->pgnoRoot,
                                       (ProllyMutMap**)&pTE->pPending,
                                       &pFlushMap, &captured);
      if( rc!=SQLITE_OK ) return rc;
      rc = applyMutMapToTableRoot(pCur->pBt, pTE, pFlushMap);
      if( rc!=SQLITE_OK ){
        if( captured ){
          undoSnapshotPendingForFlush(pCur->pBtree, pCur->pgnoRoot,
                                      (ProllyMutMap**)&pTE->pPending,
                                      pFlushMap);
        }
        return rc;
      }
      if( pTE->pPending==pMap ){
        prollyMutMapClear(pMap);
      }
      refreshCursorMutMapAliases(pCur->pBtree, pCur->pBt, pCur->pgnoRoot,
                                 (ProllyMutMap*)pTE->pPending);
    }
  }
  return flushIfNeeded(pCur);
}

int prollyBtCursorCount(sqlite3 *db, BtCursor *pCur, i64 *pnEntry){
  struct TableEntry *pScratch;
  ProllyHash live;
  int rc;
  (void)db;
  if( pCur->eState==CURSOR_FAULT && pCur->bCatalogGone ){
    return doltliteBtreeCursorFaultCode(pCur);
  }
  rc = flushPendingForCount(pCur, &pScratch, &live);
  if( rc!=SQLITE_OK ) return rc;
  rc = countTreeEntries(pCur->pBtree, pCur->pgnoRoot, pnEntry);
  if( pScratch ) pScratch->root = live;
  return rc;
}

int prollyBtCursorCountRange(
  sqlite3 *db,
  BtCursor *pCur,
  i64 iLower,
  i64 iUpper,
  i64 *pnEntry
){
  struct TableEntry *pScratch;
  ProllyHash live;
  int rc;
  (void)db;
  if( pCur->eState==CURSOR_FAULT && pCur->bCatalogGone ){
    return doltliteBtreeCursorFaultCode(pCur);
  }
  rc = flushPendingForCount(pCur, &pScratch, &live);
  if( rc!=SQLITE_OK ) return rc;
  rc = countTreeIntRange(pCur->pBtree, pCur->pgnoRoot,
                         iLower, iUpper, pnEntry);
  if( pScratch ) pScratch->root = live;
  return rc;
}

int prollyBtCursorCountIndexRange(
  sqlite3 *db,
  BtCursor *pCur,
  UnpackedRecord *pLower,
  UnpackedRecord *pUpper,
  i64 *pnEntry
){
  struct TableEntry *pScratch;
  ProllyHash live;
  int rc;
  (void)db;
  if( pCur->eState==CURSOR_FAULT && pCur->bCatalogGone ){
    return doltliteBtreeCursorFaultCode(pCur);
  }
  if( pCur->curIntKey ) return SQLITE_NOTFOUND;
  if( !pLower || !pUpper ) return SQLITE_NOTFOUND;
  if( pCur->pKeyInfo ){
    int nField = (int)(pLower->nField > pUpper->nField
                       ? pLower->nField : pUpper->nField);
    if( keyInfoHasUnsupportedCollation(pCur->pKeyInfo, nField)
     || unpackedRecordHasNocaseNul(pCur->pKeyInfo, pLower)
     || unpackedRecordHasNocaseNul(pCur->pKeyInfo, pUpper) ){
      return SQLITE_NOTFOUND;
    }
  }
  rc = flushPendingForCount(pCur, &pScratch, &live);
  if( rc!=SQLITE_OK ) return rc;
  rc = countTreeBlobPrefixRange(pCur, pLower, pUpper, pnEntry);
  if( pScratch ) pScratch->root = live;
  return rc;
}

int sqlite3BtreeCount(sqlite3 *db, BtCursor *pCur, i64 *pnEntry){
  if( !pCur ) return SQLITE_OK;
  if( pCur->pBtree->bHasDeferredVerify ){
    int vrc = doltliteBtreeVerifyCursorIdxDeletes(pCur);
    if( vrc!=SQLITE_OK ) return btreeReadResult(pCur->pBtree, vrc);
  }
  return btreeReadResult(pCur->pBtree,
      pCur->pCurOps->xCount(db, pCur, pnEntry));
}

int sqlite3BtreeCountRange(
  sqlite3 *db,
  BtCursor *pCur,
  i64 iLower,
  i64 iUpper,
  i64 *pnEntry
){
  if( !pCur ) return SQLITE_OK;
  if( pCur->pBtree->bHasDeferredVerify ){
    int vrc = doltliteBtreeVerifyCursorIdxDeletes(pCur);
    if( vrc!=SQLITE_OK ) return btreeReadResult(pCur->pBtree, vrc);
  }
  return btreeReadResult(pCur->pBtree,
      pCur->pCurOps->xCountRange(db, pCur, iLower, iUpper, pnEntry));
}

int sqlite3BtreeCountIndexRange(
  sqlite3 *db,
  BtCursor *pCur,
  UnpackedRecord *pLower,
  UnpackedRecord *pUpper,
  i64 *pnEntry
){
  if( !pCur ) return SQLITE_OK;
  if( pCur->pBtree->bHasDeferredVerify ){
    int vrc = doltliteBtreeVerifyCursorIdxDeletes(pCur);
    if( vrc!=SQLITE_OK ) return vrc;
  }
  return pCur->pCurOps->xCountIndexRange(db, pCur, pLower, pUpper, pnEntry);
}

i64 prollyBtCursorRowCountEst(BtCursor *pCur){
  struct TableEntry *pTE;
  ProllyCursor *pProllyCur = &pCur->pCur;
  i64 nEst = 0;
  i64 nPending = 0;
  int i;

  if( pCur->eState==CURSOR_FAULT && pCur->bCatalogGone ){
    return 0;
  }
  pTE = findTable(pCur->pBtree, pCur->pgnoRoot);
  if( !pTE || prollyHashIsEmpty(&pTE->root) ){
    if( pTE && pTE->pPending ){
      nPending = (i64)prollyMutMapCount((ProllyMutMap*)pTE->pPending);
    }
    return nPending;
  }

  if( pProllyCur->eState==PROLLY_CURSOR_VALID
   && pProllyCur->aLevel[pProllyCur->iLevel].pEntry
  ){
    nEst = pProllyCur->aLevel[pProllyCur->iLevel].pEntry->node.nItems;
    for(i=0; i<pProllyCur->iLevel; i++){
      ProllyCacheEntry *pLevel = pProllyCur->aLevel[i].pEntry;
      int n;
      if( !pLevel ) break;
      n = pLevel->node.nItems;
      if( n<=0 ) n = 1;
      if( nEst > 0x7fffffffffffLL / n ){
        nEst = 0x7fffffffffffLL;
        break;
      }
      nEst *= n;
    }
  } else {
    ProllyCacheEntry *pRoot = prollyCacheGet(&pCur->pBt->cache, &pTE->root);
    if( pRoot ){
      int level = pRoot->node.level;
      int rootItems = pRoot->node.nItems;
      prollyCacheRelease(&pCur->pBt->cache, pRoot);
      if( level<=0 ){
        nEst = rootItems;
      } else {
        nEst = rootItems;
        for(i=0; i<level; i++){
          if( nEst > 0x7fffffffffffLL / 100 ){
            nEst = 0x7fffffffffffLL;
            break;
          }
          nEst *= 100;
        }
      }
    } else {
      nEst = 10000;
    }
  }

  if( pTE->pPending ){
    nPending = (i64)prollyMutMapCount((ProllyMutMap*)pTE->pPending);
    nEst += nPending;
  }

  if( nEst<1 ) nEst = 1;
  return nEst;
}

i64 sqlite3BtreeRowCountEst(BtCursor *pCur){
  return pCur->pCurOps->xRowCountEst(pCur);
}

static SQLITE_INLINE int cachedSortKeyCompare(
  const u8 *pKey, int nKey,
  const u8 *pProbe, int nProbe,
  UnpackedRecord *pIdxKey,
  int *pRes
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
  /* Sort keys disagree with SQL order on custom collations and NOCASE
  ** NULs. */
  if( !bStorageOrder
   && (kiFlags & (CUR_KI_HAS_UNSUPPORTED_COLL|CUR_KI_HAS_NOCASE))!=0 ){
    if( ((kiFlags & CUR_KI_HAS_UNSUPPORTED_COLL)!=0
         && keyInfoHasUnsupportedCollation(pCur->pKeyInfo, (int)pIdxKey->nField))
     || ((kiFlags & CUR_KI_HAS_NOCASE)!=0
         && unpackedRecordHasNocaseNul(pCur->pKeyInfo, pIdxKey)) ){
      return SQLITE_NOTFOUND;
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
