#ifdef DOLTLITE_PROLLY

#include "prolly_btree_int.h"

static SQLITE_INLINE int cursorNavReadResult(Btree *p, int rc){
  return rc==SQLITE_NOTFOUND ? btreeReadResult(p, rc) : rc;
}

u8 prollyComputeKeyInfoFlags(const KeyInfo *pKeyInfo){
  int i;
  int nAll = pKeyInfo->nAllField;
  u8 flags = CUR_KI_ALL_BINARY_ASC;
  for(i=0; i<nAll; i++){
    const CollSeq *pColl = pKeyInfo->aColl[i];
    int isDesc = pKeyInfo->aSortFlags
              && (pKeyInfo->aSortFlags[i] & KEYINFO_ORDER_DESC)!=0;
    if( isDesc ){
      flags |= CUR_KI_HAS_DESC;
      flags &= (u8)~CUR_KI_ALL_BINARY_ASC;
    }
    if( pColl && !sqlite3IsBinary(pColl) ){
      flags &= (u8)~CUR_KI_ALL_BINARY_ASC;
      if( pColl->zName && sqlite3StrICmp(pColl->zName, "NOCASE")==0 ){
        flags |= CUR_KI_HAS_NOCASE;
      }else if( !pColl->zName || sqlite3StrICmp(pColl->zName, "RTRIM")!=0 ){
        flags |= CUR_KI_HAS_UNSUPPORTED_COLL;
      }
    }
  }
  return flags;
}

void cacheCurrentTreeStoredPayloadNonIntKey(BtCursor *pCur){
  ProllyCursor *pProllyCur = &pCur->pCur;
  ProllyCursorLevel *pLevel;
  ProllyNode *pNode;
  const u8 *pVal; int nVal; int nAvail;
  CLEAR_CACHED_PAYLOAD(pCur);
  if( pProllyCur->eState!=PROLLY_CURSOR_VALID ) return;
  pLevel = &pProllyCur->aLevel[pProllyCur->iLevel];
  pNode = &pLevel->pEntry->node;
  if( prollyNodeHasZeroValues(pNode) ) return;
  if( (pNode->flags & PROLLY_NODE_PREFIX_ELIDE)==0 ){
    prollyNodeValueSpanInline(pNode, pLevel->idx, &pVal, &nVal, &nAvail);
  }else{
    prollyBtreeCursorCurrentTreeValueSpan(pCur, &pVal, &nVal, &nAvail);
  }
  if( nVal > 0 && nAvail==nVal && pVal[0]!=0 ){
    pCur->pCachedPayload = (u8*)pVal;
    pCur->nCachedPayload = nVal;
    pCur->cachedPayloadOwned = 0;
  }
}

void cacheCurrentTreePayloadIfIntKey(BtCursor *pCur){
  if( pCur->curIntKey ) cacheCurrentTreeStoredPayloadNonIntKey(pCur);
}


static int isDegenerateSchemaPayload(const u8 *pVal, int nVal){
  return nVal==6
      && pVal
      && pVal[0]==6
      && pVal[1]==0
      && pVal[2]==0
      && pVal[3]==0
      && pVal[4]==0
      && pVal[5]==0;
}

static int cursorOnDegenerateSchemaRow(BtCursor *pCur, int *pIsDegenerate){
  const u8 *pVal;
  int nVal;
  int rc;
  *pIsDegenerate = 0;
  if( pCur->pgnoRoot!=1 || !pCur->curIntKey ) return SQLITE_OK;
  if( pCur->eState!=CURSOR_VALID ) return SQLITE_OK;
  rc = getCursorPayload(pCur, &pVal, &nVal);
  if( rc!=SQLITE_OK ) return rc;
  if( !pVal || nVal<=0 ){
    *pIsDegenerate = 1;
    return SQLITE_OK;
  }
  if( pCur->pBtree->bFilterSchemaPlaceholders
   && isDegenerateSchemaPayload(pVal, nVal) ){
    *pIsDegenerate = 1;
  }
  return SQLITE_OK;
}

static int skipDegenerateSchemaRows(BtCursor *pCur, int dir, int *pRes){
  int rc = SQLITE_OK;
  int isDegenerate = 0;
  if( pRes ) *pRes = 0;
  while( pCur->eState==CURSOR_VALID ){
    rc = cursorOnDegenerateSchemaRow(pCur, &isDegenerate);
    if( rc!=SQLITE_OK || !isDegenerate ) break;
    CLEAR_CACHED_PAYLOAD(pCur);
    rc = dir>=0 ? prollyBtCursorNext(pCur, 0) : prollyBtCursorPrevious(pCur, 0);
    if( rc!=SQLITE_OK && rc!=SQLITE_DONE ) break;
    if( pCur->eState==CURSOR_INVALID ){
      if( pRes ){
        *pRes = 1;
        rc = SQLITE_OK;
      }else{
        rc = SQLITE_DONE;
      }
      break;
    }
  }
  return rc;
}

static SQLITE_INLINE int prollyCursorNextFastLeaf(ProllyCursor *pCur){
  ProllyCursorLevel *pLevel = &pCur->aLevel[pCur->iLevel];
  ProllyCacheEntry *pLeaf = pLevel->pEntry;
  assert( pCur->eState==PROLLY_CURSOR_VALID );
  if( pLevel->idx < pLeaf->node.nItems - 1 ){
    pLevel->idx++;
    return SQLITE_OK;
  }
  return prollyCursorNext(pCur);
}

static SQLITE_INLINE int prollyBtCursorNextFastIntLeaf(BtCursor *pCur){
  ProllyCursor *pProllyCur = &pCur->pCur;
  ProllyCursorLevel *pLevel;
  ProllyNode *pNode;
  int idx;
  if( pCur->eState!=CURSOR_VALID
   || pProllyCur->eState!=PROLLY_CURSOR_VALID
   || pCur->pgnoRoot==1
   || pCur->mmActive
   || (pCur->pMutMap!=0 && pCur->pMutMap->nEntries!=0)
   || pCur->cachedPayloadOwned
   || pCur->pCachedFrom!=0 ){
    return SQLITE_NOTFOUND;
  }
  pLevel = &pProllyCur->aLevel[pProllyCur->iLevel];
  pNode = &pLevel->pEntry->node;
  if( pLevel->idx>=pNode->nItems-1 ) return SQLITE_NOTFOUND;
  idx = ++pLevel->idx;
  if( pNode->nValuePrefix==0 && pNode->nDataPhys==pNode->nData ){
    u32 off0 = prollyNodeOffset(pNode->pValOff, idx, PROLLY_OFFW(pNode->flags));
    u32 off1 = prollyNodeOffset(pNode->pValOff, idx+1, PROLLY_OFFW(pNode->flags));
    int nVal = (int)(off1 - off0);
    if( nVal>0 && pNode->pValData[off0]!=0 ){
      pCur->pCachedPayload = (u8*)(pNode->pValData + off0);
      pCur->nCachedPayload = nVal;
    }else{
      pCur->pCachedPayload = 0;
      pCur->nCachedPayload = 0;
    }
  }else{
    const u8 *pVal;
    int nVal, nAvail;
    prollyNodeValueSpanInline(pNode, idx, &pVal, &nVal, &nAvail);
    if( nVal>0 && nAvail==nVal && pVal[0]!=0 ){
      pCur->pCachedPayload = (u8*)pVal;
      pCur->nCachedPayload = nVal;
    }else{
      pCur->pCachedPayload = 0;
      pCur->nCachedPayload = 0;
    }
  }
  pCur->curFlags &= ~(BTCF_AtLast|BTCF_ValidNKey|BTCF_DeleteKey);
  return SQLITE_OK;
}

static SQLITE_INLINE int prollyBtCursorNextFastBlobLeaf(BtCursor *pCur){
  ProllyCursor *pProllyCur = &pCur->pCur;
  ProllyCursorLevel *pLevel;
  ProllyNode *pNode;
  int idx;
  if( pCur->eState!=CURSOR_VALID
   || pProllyCur->eState!=PROLLY_CURSOR_VALID
   || pCur->mmActive
   || (pCur->pMutMap!=0 && pCur->pMutMap->nEntries!=0)
   || pCur->cachedPayloadOwned
   || pCur->pCachedFrom!=0 ){
    return SQLITE_NOTFOUND;
  }
  pLevel = &pProllyCur->aLevel[pProllyCur->iLevel];
  pNode = &pLevel->pEntry->node;
  if( pLevel->idx>=pNode->nItems-1 ) return SQLITE_NOTFOUND;
  idx = ++pLevel->idx;
  CLEAR_CACHED_SEEK_KEY_KEEP_EQ(pCur);
  pCur->pSkCacheKey = 0;
  if( prollyNodeHasZeroValues(pNode) ){
    pCur->pCachedPayload = 0;
    pCur->nCachedPayload = 0;
  }else if( pNode->nValuePrefix==0 && pNode->nDataPhys==pNode->nData
         && (pNode->flags & PROLLY_NODE_PREFIX_ELIDE)==0 ){
    u32 off0 = prollyNodeOffset(pNode->pValOff, idx, PROLLY_OFFW(pNode->flags));
    u32 off1 = prollyNodeOffset(pNode->pValOff, idx+1, PROLLY_OFFW(pNode->flags));
    int nVal = (int)(off1 - off0);
    if( nVal>0 && pNode->pValData[off0]!=0 ){
      pCur->pCachedPayload = (u8*)(pNode->pValData + off0);
      pCur->nCachedPayload = nVal;
    }else{
      pCur->pCachedPayload = 0;
      pCur->nCachedPayload = 0;
    }
  }else if( (pNode->flags & PROLLY_NODE_PREFIX_ELIDE)==0 ){
    const u8 *pVal;
    int nVal, nAvail;
    prollyNodeValueSpanInline(pNode, idx, &pVal, &nVal, &nAvail);
    if( nVal>0 && nAvail==nVal && pVal[0]!=0 ){
      pCur->pCachedPayload = (u8*)pVal;
      pCur->nCachedPayload = nVal;
    }else{
      pCur->pCachedPayload = 0;
      pCur->nCachedPayload = 0;
    }
  }else{
    cacheCurrentTreeStoredPayloadNonIntKey(pCur);
  }
  pCur->curFlags &= ~(BTCF_AtLast|BTCF_ValidNKey|BTCF_DeleteKey);
  return SQLITE_OK;
}


static int mergeCompare(BtCursor *pCur, ProllyMutMapEntry *e){
  assert( pCur!=0 && e!=0 );
  assert( pCur->pCur.eState==PROLLY_CURSOR_VALID );
  if( pCur->curIntKey ){
    u64 tk = cursorCurrentTreeKeyPrefixInt(pCur);
    u64 ek = e->keyPrefix;
    if( tk < ek ) return -1;
    if( tk > ek ) return 1;
    return 0;
  }else{
    const u8 *pK; int nK;
    prollyCursorKey(&pCur->pCur, &pK, &nK);
    return prollyCompareKeys(0, pK, nK, 0, e->pKey, e->nKey, 0);
  }
}

static SQLITE_INLINE int prollyBtCursorNextFastMergedLeaf(BtCursor *pCur){
  ProllyCursorLevel *pLevel;
  ProllyNode *pNode;
  ProllyMutMap *pMap = pCur->pMutMap;
  int isBothTail;
  int rc;
  if( pCur->eState!=CURSOR_VALID
   || pCur->pCur.eState!=PROLLY_CURSOR_VALID
   || !pCur->mmActive || !pMap
   || pCur->mmPhysActive || pCur->mmIdx<0
   || pCur->deferredTreeSeek || pCur->deferredMergedSeek
   || pCur->cachedPayloadOwned || pCur->pCachedFrom
   || pCur->pgnoRoot==1 || (pCur->curFlags & BTCF_AtLast) ){
    return SQLITE_NOTFOUND;
  }
  isBothTail = (pCur->mergeSrc==MERGE_SRC_BOTH
                && pCur->mmIdx==pMap->nEntries-1
                && (!pMap->orderDirty || pMap->appendSorted));
  if( !isBothTail
   && (pCur->mergeSrc!=MERGE_SRC_TREE || pCur->mergeStepDir<=0
       || (pMap->orderDirty
           && !(pMap->appendSorted && pCur->mmIdx==pMap->nEntries))) ){
    return SQLITE_NOTFOUND;
  }
  pLevel = &pCur->pCur.aLevel[pCur->pCur.iLevel];
  pNode = &pLevel->pEntry->node;
  if( pLevel->idx>=pNode->nItems-1 ) return SQLITE_NOTFOUND;
  rc = prollyCursorCheckInterrupt(pCur);
  if( rc!=SQLITE_OK ) return rc;
  pLevel->idx++;
  if( isBothTail ){
    pCur->mmIdx = pMap->nEntries;
    pCur->mergeSrc = MERGE_SRC_TREE;
    pCur->mergeStepDir = 1;
  }else if( pCur->mmIdx<pMap->nEntries
   && mergeCompare(pCur, &pMap->aEntries[prollyMutMapOrderPhys(pMap, pCur->mmIdx)])>=0 ){
    pLevel->idx--;
    return SQLITE_NOTFOUND;
  }
  CLEAR_CACHED_SEEK_KEY_KEEP_EQ(pCur);
  pCur->pSkCacheKey = 0;
  if( prollyNodeHasZeroValues(pNode) ){
    pCur->pCachedPayload = 0;
    pCur->nCachedPayload = 0;
  }else{
    const u8 *pVal;
    int nVal, nAvail;
    prollyNodeValueSpanInline(pNode, pLevel->idx, &pVal, &nVal, &nAvail);
    if( nAvail!=nVal || (pNode->flags & PROLLY_NODE_PREFIX_ELIDE)!=0
     || (nVal>0 && pVal[0]==0) ){
      nVal = 0;
    }
    pCur->pCachedPayload = nVal>0 ? (u8*)pVal : 0;
    pCur->nCachedPayload = nVal>0 ? nVal : 0;
  }
  pCur->curFlags &= ~(BTCF_AtLast|BTCF_ValidNKey|BTCF_DeleteKey);
  return SQLITE_OK;
}

static int ensureCursorMutMapOrder(BtCursor *pCur){
  if( pCur->pMutMap && !prollyMutMapIsEmpty(pCur->pMutMap) ){
    return prollyMutMapEnsureOrder(pCur->pMutMap);
  }
  return SQLITE_OK;
}

static int cursorNormalizeMmPhys(BtCursor *pCur){
  if( pCur->mmPhysActive ){
    int rc;
    assert( pCur->pMutMap!=0 );
    assert( pCur->mmPhysIdx>=0 && pCur->mmPhysIdx<pCur->pMutMap->nEntries );
    rc = ensureCursorMutMapOrder(pCur);
    if( rc!=SQLITE_OK ) return rc;
    pCur->mmIdx = prollyMutMapOrderIndexFromEntry(
        pCur->pMutMap, &pCur->pMutMap->aEntries[pCur->mmPhysIdx]);
    pCur->mmPhysIdx = -1;
    pCur->mmPhysActive = 0;
  }
  return SQLITE_OK;
}

int mergeScan(BtCursor *pCur, int dir, int *pRes){
  int rc;
  assert( pCur!=0 );
  assert( pCur->pMutMap!=0 );
  assert( dir==1 || dir==-1 );
  rc = cursorNormalizeMmPhys(pCur);
  if( rc!=SQLITE_OK ) return rc;
  for(;;){
    int treeOk = (pCur->pCur.eState==PROLLY_CURSOR_VALID);
    int mutOk  = (pCur->mmIdx >= 0 && pCur->mmIdx < pCur->pMutMap->nEntries);
    ProllyMutMapEntry *e;
    int cmp = 1;
    rc = prollyCursorCheckInterrupt(pCur);
    if( rc!=SQLITE_OK ) return rc;

    if( !treeOk && !mutOk ){
      if( pRes ){ *pRes = 1; return SQLITE_OK; }
      return SQLITE_DONE;
    }
    if( !mutOk ){
      pCur->mergeSrc = MERGE_SRC_TREE;
      if( pRes ) *pRes = 0;
      return SQLITE_OK;
    }
    rc = orderedMutMapEntryAt(pCur->pMutMap, pCur->mmIdx, &e);
    if( rc!=SQLITE_OK ) return rc;
    if( treeOk ){
      cmp = mergeCompare(pCur, e) * dir;
      if( cmp < 0 ){
        pCur->mergeSrc = MERGE_SRC_TREE;
        if( pRes ) *pRes = 0;
        return SQLITE_OK;
      }
    }
    if( e->op==PROLLY_EDIT_DELETE ){
      pCur->pMutMap->nScanSkip++;
      pCur->mmIdx += dir;
      if( cmp==0 ){
        rc = advanceTreeCursor(pCur, dir);
        if( rc!=SQLITE_OK ) return rc;
      }
      continue;
    }
    pCur->mergeSrc = (cmp==0) ? MERGE_SRC_BOTH : MERGE_SRC_MUT;
    if( pRes ) *pRes = 0;
    return SQLITE_OK;
  }
}

static int materializeDeferredTreeSeek(BtCursor *pCur, int dir){
  int rc;
  int res = 0;
  if( !pCur->deferredTreeSeek ) return SQLITE_OK;
  assert( pCur->mmActive );
  assert( pCur->pMutMap!=0 );
#ifdef SQLITE_DEBUG
  if( pCur->curIntKey && pCur->mmIdx>=0 && pCur->mmIdx<pCur->pMutMap->nEntries ){
    ProllyMutMapEntry *eChk = 0;
    assert( orderedMutMapEntryAt(pCur->pMutMap, pCur->mmIdx, &eChk)==SQLITE_OK );
    assert( eChk && prollyMutMapEntryIntKey(eChk)==pCur->cachedIntKey );
  }
#endif
  pCur->deferredTreeSeek = 0;
  refreshCursorRoot(pCur);
  rc = prollyCursorCheckInterrupt(pCur);
  if( rc!=SQLITE_OK ) return rc;
  if( pCur->curIntKey ){
    rc = prollyCursorSeekInt(&pCur->pCur, pCur->cachedIntKey, &res);
  }else{
    ProllyMutMapEntry *e;
    rc = orderedMutMapEntryAt(pCur->pMutMap, pCur->mmIdx, &e);
    if( rc!=SQLITE_OK ) return rc;
    rc = prollyCursorSeekBlob(&pCur->pCur, e->pKey, e->nKey, &res);
  }
  if( rc!=SQLITE_OK ) return rc;
  if( res==0 ){
    pCur->mergeSrc = MERGE_SRC_BOTH;
  }else{
    pCur->mergeSrc = MERGE_SRC_MUT;
    if( dir>0 && res<0 && prollyCursorIsValid(&pCur->pCur) ){
      rc = prollyCursorNext(&pCur->pCur);
    }else if( dir<0 && res>0 && prollyCursorIsValid(&pCur->pCur) ){
      rc = prollyCursorPrev(&pCur->pCur);
    }
  }
  return rc;
}

/* First live row >= cachedIntKey; if none, prime past EOF for a backward step. */
static int deferredMergedSeekPosition(BtCursor *pCur){
  ProllyMutMapIter it;
  int res = 0;
  int rc;
  i64 intKey;
  pCur->deferredMergedSeek = 0;
  if( pCur->eState==CURSOR_FAULT ){
    return pCur->skipNext ? pCur->skipNext : SQLITE_ABORT;
  }
  if( !pCur->pMutMap ) return SQLITE_ABORT;
  intKey = pCur->cachedIntKey;
  refreshCursorRoot(pCur);
  rc = prollyCursorCheckInterrupt(pCur);
  if( rc!=SQLITE_OK ) return rc;
  rc = prollyCursorSeekInt(&pCur->pCur, intKey, &res);
  if( rc!=SQLITE_OK ) return rc;
  if( res<0 && prollyCursorIsValid(&pCur->pCur) ){
    rc = prollyCursorNext(&pCur->pCur);
    if( rc!=SQLITE_OK ) return rc;
  }
  rc = prollyMutMapIterSeek(&it, pCur->pMutMap, 0, 0, intKey);
  if( rc!=SQLITE_OK ) return rc;
  pCur->mmIdx = it.idx;
  pCur->mmActive = 1;
  return SQLITE_OK;
}

static int materializeDeferredMergedSeek(BtCursor *pCur){
  int res = 0;
  int rc;
  if( !pCur->deferredMergedSeek ) return SQLITE_OK;
  rc = deferredMergedSeekPosition(pCur);
  if( rc!=SQLITE_OK ) return rc;
  rc = mergeScan(pCur, 1, &res);
  if( rc!=SQLITE_OK ) return rc;
  if( res==0 ){
    pCur->eState = CURSOR_VALID;
    pCur->mergeStepDir = 1;
    /* BOTH shadows the tree; getCursorPayload prefers the cache. */
    if( pCur->mergeSrc==MERGE_SRC_TREE ){
      cacheCurrentTreePayloadIfIntKey(pCur);
    }
  }else{
    pCur->mergeSrc = MERGE_SRC_BOTH;
    pCur->eState = CURSOR_INVALID;
  }
  return SQLITE_OK;
}

/* Last live row below cachedIntKey (res<0). For Eof/payload, not a step. */
static int materializeDeferredMergedSeekBackward(BtCursor *pCur){
  int res = 0;
  int rc;
  if( !pCur->deferredMergedSeek ) return SQLITE_OK;
  if( pCur->eState==CURSOR_FAULT || !pCur->pMutMap ){
    pCur->deferredMergedSeek = 0;
    return pCur->eState==CURSOR_FAULT
      ? (pCur->skipNext ? pCur->skipNext : SQLITE_ABORT)
      : SQLITE_ABORT;
  }
  rc = deferredMergedSeekPosition(pCur);
  if( rc!=SQLITE_OK ) return rc;
  pCur->mergeSrc = MERGE_SRC_BOTH;
  if( pCur->pCur.eState==PROLLY_CURSOR_VALID ){
    rc = advanceTreeCursor(pCur, -1);
    if( rc!=SQLITE_OK ) return rc;
  }else if( pCur->pCur.eState==PROLLY_CURSOR_EOF ){
    rc = prollyCursorPrev(&pCur->pCur);
    if( rc!=SQLITE_OK ) return rc;
  }
  pCur->mmIdx--;
  rc = mergeScan(pCur, -1, &res);
  if( rc!=SQLITE_OK ) return rc;
  if( res==0 ){
    pCur->eState = CURSOR_VALID;
    pCur->mergeStepDir = -1;
    if( pCur->mergeSrc==MERGE_SRC_TREE ){
      cacheCurrentTreePayloadIfIntKey(pCur);
    }
  }else{
    pCur->eState = CURSOR_INVALID;
  }
  return SQLITE_OK;
}

static int mergeStep(BtCursor *pCur, int dir){
  int rc = SQLITE_OK;
  assert( dir==1 || dir==-1 );
  rc = cursorNormalizeMmPhys(pCur);
  if( rc!=SQLITE_OK ) return rc;
  if( pCur->deferredMergedSeek ){
    if( dir>0 ){
      rc = materializeDeferredMergedSeek(pCur);
      if( rc!=SQLITE_OK ) return rc;
      return pCur->eState==CURSOR_VALID ? SQLITE_OK : SQLITE_DONE;
    }
    rc = deferredMergedSeekPosition(pCur);
    if( rc!=SQLITE_OK ) return rc;
    pCur->mergeSrc = MERGE_SRC_BOTH;
  }
  rc = materializeDeferredTreeSeek(pCur, dir);
  if( rc!=SQLITE_OK ) return rc;
  /* After a reversal from a MUT landing, re-seek the tree on the dir side
  ** of this key. First() sets mergeStepDir=1, so Previous from the first
  ** pending row still takes this path; same-direction steps do not. */
  if( pCur->mergeStepDir*dir < 0
   && pCur->mergeSrc==MERGE_SRC_MUT
   && pCur->mmIdx>=0 && pCur->mmIdx<pCur->pMutMap->nEntries ){
    ProllyMutMapEntry *e;
    rc = orderedMutMapEntryAt(pCur->pMutMap, pCur->mmIdx, &e);
    if( rc!=SQLITE_OK ) return rc;
    {
      int res = 0;
      refreshCursorRoot(pCur);
      if( pCur->curIntKey ){
        rc = prollyCursorSeekInt(&pCur->pCur, prollyMutMapEntryIntKey(e), &res);
      }else{
        rc = prollyCursorSeekBlob(&pCur->pCur, e->pKey, e->nKey, &res);
      }
      if( rc!=SQLITE_OK ) return rc;
      if( res*dir < 0 && prollyCursorIsValid(&pCur->pCur) ){
        rc = dir>0 ? prollyCursorNext(&pCur->pCur)
                   : prollyCursorPrev(&pCur->pCur);
        if( rc!=SQLITE_OK ) return rc;
      }else if( res==0 ){
        pCur->mergeSrc = MERGE_SRC_BOTH;
      }
    }
  }
  /* After a reversal, catch mmIdx up past mut-map entries behind the cursor. */
  if( pCur->mergeSrc==MERGE_SRC_TREE && prollyCursorIsValid(&pCur->pCur) ){
    if( dir>0 ){
      if( pCur->mmIdx < 0 ) pCur->mmIdx = 0;
    }else if( pCur->mmIdx >= pCur->pMutMap->nEntries ){
      pCur->mmIdx = pCur->pMutMap->nEntries - 1;
    }
    while( pCur->mmIdx >= 0 && pCur->mmIdx < pCur->pMutMap->nEntries ){
      ProllyMutMapEntry *e;
      rc = orderedMutMapEntryAt(pCur->pMutMap, pCur->mmIdx, &e);
      if( rc!=SQLITE_OK ) return rc;
      if( mergeCompare(pCur, e)*dir <= 0 ) break;
      pCur->mmIdx += dir;
    }
  }
  if( pCur->mergeSrc==MERGE_SRC_TREE || pCur->mergeSrc==MERGE_SRC_BOTH ){
    rc = advanceTreeCursor(pCur, dir);
    if( rc!=SQLITE_OK ) return rc;
  }
  if( pCur->mergeSrc==MERGE_SRC_MUT || pCur->mergeSrc==MERGE_SRC_BOTH ){
    pCur->mmIdx += dir;
  }
  rc = mergeScan(pCur, dir, 0);
  pCur->mergeStepDir = (i8)dir;
  CLEAR_CACHED_PAYLOAD(pCur);
  return rc;
}

static int seedMutMapIterFromCursor(
  BtCursor *pCur,
  ProllyMutMapIter *pIt
){
  if( pCur->curIntKey ){
    if( pCur->curFlags & (BTCF_ValidNKey|BTCF_DeleteKey) ){
      return prollyMutMapIterSeek(pIt, pCur->pMutMap, 0, 0,
                                  pCur->cachedIntKey);
    }
  }else{
    if( pCur->pCachedPayload && pCur->nCachedPayload > 0 ){
      u8 *pSortKey = 0;
      int nSortKey = 0;
      int nMutKeyField = 0;
      int rc;
      if( pCur->isTableRoot
       && pCur->pKeyInfo
       && pCur->pKeyInfo->nKeyField < pCur->pKeyInfo->nAllField ){
        nMutKeyField = (int)pCur->pKeyInfo->nKeyField;
      }
      rc = sortKeyFromRecordPrefixColl(pCur->pCachedPayload, pCur->nCachedPayload,
                                        nMutKeyField, pCur->pKeyInfo,
                                        &pSortKey, &nSortKey);
      if( rc!=SQLITE_OK ) return rc;
      rc = prollyMutMapIterSeek(pIt, pCur->pMutMap, pSortKey, nSortKey, 0);
      sqlite3_free(pSortKey);
      return rc;
    }
  }
  return SQLITE_NOTFOUND;
}

/* Resume after a write deactivated merge: re-seed both sides past cachedIntKey. */
static int resumeDeactivatedMergedScan(BtCursor *pCur, int dir){
  ProllyMutMapIter it;
  i64 intKey = pCur->cachedIntKey;
  int res = 0;
  int rc;

  refreshCursorRoot(pCur);
  rc = prollyCursorCheckInterrupt(pCur);
  if( rc!=SQLITE_OK ) return rc;
  rc = prollyCursorSeekInt(&pCur->pCur, intKey, &res);
  if( rc!=SQLITE_OK ) return rc;
  if( prollyCursorIsValid(&pCur->pCur) && res*dir<=0 ){
    rc = dir>0 ? prollyCursorNext(&pCur->pCur) : prollyCursorPrev(&pCur->pCur);
    if( rc!=SQLITE_OK ) return rc;
  }
  rc = prollyMutMapIterSeek(&it, pCur->pMutMap, 0, 0, intKey);
  if( rc!=SQLITE_OK ) return rc;
  if( dir>0 ){
    if( it.idx < pCur->pMutMap->nEntries ){
      ProllyMutMapEntry *e;
      rc = orderedMutMapEntryAt(pCur->pMutMap, it.idx, &e);
      if( rc!=SQLITE_OK ) return rc;
      if( prollyMutMapEntryIntKey(e)==intKey ) it.idx++;
    }
  }else{
    it.idx--;
  }
  pCur->mmIdx = it.idx;
  pCur->mmPhysIdx = -1;
  pCur->mmPhysActive = 0;
  pCur->mmActive = 1;
  pCur->deferredTreeSeek = 0;
  pCur->mergeStepDir = (i8)(dir>0 ? 1 : -1);
  rc = mergeScan(pCur, dir, &res);
  if( rc!=SQLITE_OK ) return rc;
  if( res ){
    pCur->eState = CURSOR_INVALID;
    return SQLITE_DONE;
  }
  pCur->eState = CURSOR_VALID;
  if( pCur->mergeSrc==MERGE_SRC_TREE ){
    cacheCurrentTreePayloadIfIntKey(pCur);
  }
  return SQLITE_OK;
}

static int mergeFirst(BtCursor *pCur, int *pRes){
  int rc = ensureCursorMutMapOrder(pCur);
  if( rc!=SQLITE_OK ) return rc;
  pCur->mergeSrc = MERGE_SRC_TREE;
  pCur->mmIdx = 0;
  return mergeScan(pCur, 1, pRes);
}

int mergeLast(BtCursor *pCur, int *pRes){
  ProllyMutMapIter it;
  int rc = ensureCursorMutMapOrder(pCur);
  if( rc!=SQLITE_OK ) return rc;
  rc = prollyMutMapIterLast(&it, pCur->pMutMap);
  if( rc!=SQLITE_OK ) return rc;
  pCur->mmIdx = it.idx;
  pCur->mergeSrc = MERGE_SRC_TREE;
  return mergeScan(pCur, -1, pRes);
}

static int prollyBtCursorExtreme(BtCursor *pCur, int dir, int *pRes){
  int rc;
  struct TableEntry *pTE;
  assert( dir==1 || dir==-1 );
  if( pCur->eState==CURSOR_FAULT && pCur->bCatalogGone ){
    return doltliteBtreeCursorFaultCode(pCur);
  }
  if( pCur->pMutMap && pCur->pMutMap->nScanSkip>=64 ){
    rc = flushScanDeletes(pCur);
    if( rc!=SQLITE_OK ) return rc;
  }
  CLEAR_CACHED_PAYLOAD(pCur);
  CLEAR_CACHED_SEEK_KEY(pCur);
  CLEAR_CACHED_COMPARE_KEY(pCur);
  PROLLY_ASSERT_CURSOR_OWNED(pCur);
  pTE = findTable(pCur->pBtree, pCur->pgnoRoot);
  if( pTE ){
    pCur->pCur.root = pTE->root;
    pCur->pMutMap = (ProllyMutMap*)pTE->pPending;
    if( pCur->pMutMap && pCur->pMutMap->nNeedVerify>0 ){
      rc = prollyVerifyMutMapDeletes(
          pCur->pBt, &pTE->root, pTE->flags, pCur->pMutMap);
      if( rc!=SQLITE_OK ) return rc;
    }
  }else{
    pCur->pMutMap = 0;
  }
  rc = prollyCursorCheckInterrupt(pCur);
  if( rc!=SQLITE_OK ) return rc;
  if( dir>0 ){
    pCur->pCur.bWriteScan = (pCur->curFlags & BTCF_WriteFlag) ? 1 : 0;
    rc = prollyCursorFirst(&pCur->pCur, pRes);
  }else{
    rc = prollyCursorLast(&pCur->pCur, pRes);
  }
  if( rc!=SQLITE_OK ) return rc;
  clearMergeCursorState(pCur);

  if( pCur->pMutMap && !prollyMutMapIsEmpty(pCur->pMutMap) ){
    pCur->mmActive = 1;
    rc = dir>0 ? mergeFirst(pCur, pRes) : mergeLast(pCur, pRes);
    if( rc!=SQLITE_OK ) return rc;
    pCur->mergeStepDir = (i8)dir;
  }else{
    pCur->mmActive = 0;
  }
  pCur->curFlags &= ~(BTCF_AtLast|BTCF_ValidNKey|BTCF_DeleteKey);
  if( *pRes==0 ){
    pCur->eState = CURSOR_VALID;
    if( dir<0 ) pCur->curFlags |= BTCF_AtLast;
  }else{
    pCur->eState = CURSOR_INVALID;
  }
  if( rc==SQLITE_OK && pCur->eState==CURSOR_VALID ){
    rc = skipDegenerateSchemaRows(pCur, dir, pRes);
  }
  return rc;
}

int prollyBtCursorFirst(BtCursor *pCur, int *pRes){
  return prollyBtCursorExtreme(pCur, 1, pRes);
}
int sqlite3BtreeFirst(BtCursor *pCur, int *pRes){
  if( !pCur ) return SQLITE_OK;
  if( pCur->pOrigCursor ) return origBtreeFirst(pCur->pOrigCursor, pRes);
  return cursorNavReadResult(pCur->pBtree, prollyBtCursorExtreme(pCur, 1, pRes));
}

int prollyBtCursorLast(BtCursor *pCur, int *pRes){
  return prollyBtCursorExtreme(pCur, -1, pRes);
}
int sqlite3BtreeLast(BtCursor *pCur, int *pRes){
  if( !pCur ) return SQLITE_OK;
  if( pCur->pOrigCursor ) return origBtreeLast(pCur->pOrigCursor, pRes);
  return cursorNavReadResult(pCur->pBtree, prollyBtCursorExtreme(pCur, -1, pRes));
}

static SQLITE_INLINE int prollyBtCursorStepPrologue(
  BtCursor *pCur,
  int dir,
  int *pImmediate
){
  int rc;
  *pImmediate = 1;
  if( !(!pCur->curIntKey && !pCur->mmActive
        && !prollyCursorIsValid(&pCur->pCur)
        && pCur->eState==CURSOR_VALID
        && pCur->pMutMap && !prollyMutMapIsEmpty(pCur->pMutMap)) ){
    CLEAR_CACHED_PAYLOAD(pCur);
  }
  /* The seek key describes where the last seek landed, and a delete may remove
  ** it in place of the entry under the cursor; stepping makes it a stale key.
  ** Keep nEqProbeSortKey intact for BTREE_SEEK_EQ OP_IdxGT/IdxLT checks. */
  CLEAR_CACHED_SEEK_KEY_KEEP_EQ(pCur);

  rc = prollyCursorCheckInterrupt(pCur);
  if( rc!=SQLITE_OK ) return rc;

  if( pCur->eState==CURSOR_INVALID ){
    return SQLITE_DONE;
  }

  /* Faulted: nodes already released; do not step into freed memory. */
  if( pCur->eState==CURSOR_FAULT ){
    return pCur->skipNext;
  }

  if( pCur->eState==CURSOR_REQUIRESEEK ){
    rc = restoreCursorPosition(pCur, 0);
    if( rc!=SQLITE_OK ) return rc;
    if( pCur->eState==CURSOR_INVALID ){
      return SQLITE_DONE;
    }
  }

  if( pCur->eState==CURSOR_SKIPNEXT ){
    pCur->eState = CURSOR_VALID;
    if( (dir>0) ? (pCur->skipNext>0) : (pCur->skipNext<0) ){
      pCur->skipNext = 0;
      return SQLITE_OK;
    }
    pCur->skipNext = 0;
  }

  *pImmediate = 0;
  return SQLITE_OK;
}

static int prollyCursorClassifyMergeSrc(BtCursor *pCur, int idx){
  int both = 0;
  if( idx >= 0 && idx < pCur->pMutMap->nEntries
   && prollyCursorIsValid(&pCur->pCur) ){
    ProllyMutMapEntry *e;
    int rc = prollyMutMapEntryAt(pCur->pMutMap, idx, &e);
    if( rc!=SQLITE_OK ) return rc;
    both = mergeCompare(pCur, e)==0;
  }
  if( both ){
    pCur->mergeSrc = MERGE_SRC_BOTH;
  }else if( !prollyCursorIsValid(&pCur->pCur) ){
    pCur->mergeSrc = MERGE_SRC_MUT;
  }else{
    pCur->mergeSrc = MERGE_SRC_TREE;
  }
  return SQLITE_OK;
}

static int prollyCursorApplyMergeStep(BtCursor *pCur, int dir){
  int rc = mergeStep(pCur, dir);
  if( rc==SQLITE_DONE ){
    pCur->eState = CURSOR_INVALID;
  }else if( rc==SQLITE_OK ){
    pCur->eState = CURSOR_VALID;
  }
  return rc;
}

/* Tree steps never return SQLITE_DONE; map EOF eState to SQLITE_DONE. */
static SQLITE_INLINE int prollyCursorFinishTreeStep(BtCursor *pCur, int rc){
  if( rc!=SQLITE_OK ) return rc;
  if( pCur->pCur.eState==PROLLY_CURSOR_VALID ){
    pCur->eState = CURSOR_VALID;
    if( pCur->curIntKey ){
      cacheCurrentTreePayloadIfIntKey(pCur);
    }else{
      cacheCurrentTreeStoredPayloadNonIntKey(pCur);
    }
    return SQLITE_OK;
  }
  pCur->eState = CURSOR_INVALID;
  return SQLITE_DONE;
}

static int prollyBtCursorStepSlow(BtCursor *pCur, int dir){
  int rc;
  assert( dir==1 || dir==-1 );

  if( pCur->mmActive ){
    rc = prollyCursorApplyMergeStep(pCur, dir);
  }else if( pCur->pMutMap && !prollyMutMapIsEmpty(pCur->pMutMap)
         && pCur->curIntKey
         && (pCur->curFlags & (BTCF_ValidNKey|BTCF_DeleteKey))
         && !(prollyCursorIsValid(&pCur->pCur)
              && prollyCursorIntKey(&pCur->pCur)==pCur->cachedIntKey) ){
    /* Tree not on the logical key: resume from cachedIntKey, not the tree. */
    rc = ensureCursorMutMapOrder(pCur);
    if( rc!=SQLITE_OK ) return rc;
    rc = resumeDeactivatedMergedScan(pCur, dir);
  }else if( pCur->pMutMap && !prollyMutMapIsEmpty(pCur->pMutMap) ){
    ProllyMutMapIter it;
    int sentinelIdx = dir>0 ? -1 : pCur->pMutMap->nEntries;
    rc = ensureCursorMutMapOrder(pCur);
    if( rc!=SQLITE_OK ) return rc;
    if( prollyCursorIsValid(&pCur->pCur) ){
      if( pCur->curIntKey ){
        rc = prollyMutMapIterSeek(&it, pCur->pMutMap, 0, 0,
                                  prollyCursorIntKey(&pCur->pCur));
      }else{
        const u8 *pK; int nK;
        prollyCursorKey(&pCur->pCur, &pK, &nK);
        rc = prollyMutMapIterSeek(&it, pCur->pMutMap, pK, nK, 0);
      }
      /* Seek is a lower bound; a backward step always uses the prior entry. */
      if( rc==SQLITE_OK && dir<0 ) it.idx--;
    }else if( pCur->eState==CURSOR_VALID ){
      rc = seedMutMapIterFromCursor(pCur, &it);
      CLEAR_CACHED_PAYLOAD(pCur);
      if( rc==SQLITE_NOTFOUND ){
        it.idx = sentinelIdx;
        rc = SQLITE_OK;
      }
    }else{
      it.idx = sentinelIdx;
    }
    if( rc!=SQLITE_OK ) return rc;
    pCur->mmIdx = it.idx;
    pCur->mmActive = 1;
    rc = prollyCursorClassifyMergeSrc(pCur, it.idx);
    if( rc!=SQLITE_OK ) return rc;
    rc = prollyCursorApplyMergeStep(pCur, dir);
  }else{
    rc = prollyCursorFinishTreeStep(pCur,
        dir>0 ? prollyCursorNextFastLeaf(&pCur->pCur)
              : prollyCursorPrev(&pCur->pCur));
    if( rc==SQLITE_DONE ) return rc;
  }
  pCur->curFlags &= ~(BTCF_AtLast|BTCF_ValidNKey|BTCF_DeleteKey);
  if( rc==SQLITE_OK && pCur->eState==CURSOR_VALID ){
    rc = skipDegenerateSchemaRows(pCur, dir, 0);
  }
  return rc;
}

static SQLITE_NOINLINE int prollyBtCursorNextSlow(BtCursor *pCur){
  int rc, immediate;
  rc = prollyBtCursorNextFastMergedLeaf(pCur);
  if( rc!=SQLITE_NOTFOUND ) return rc;

  rc = prollyBtCursorStepPrologue(pCur, 1, &immediate);
  if( immediate ) return rc;

  /* BTCF_AtLast: a merged Last cursor must not step into leftover merge state. */
  if( pCur->mmActive && (pCur->curFlags & BTCF_AtLast)!=0 ){
    pCur->eState = CURSOR_INVALID;
    return SQLITE_DONE;
  }

  if( !pCur->mmActive && pCur->pMutMap==0 && pCur->pgnoRoot!=1 ){
    rc = prollyCursorFinishTreeStep(pCur, prollyCursorNextFastLeaf(&pCur->pCur));
    if( rc==SQLITE_DONE ) return rc;
    pCur->curFlags &= ~(BTCF_AtLast|BTCF_ValidNKey|BTCF_DeleteKey);
    return rc;
  }

  return prollyBtCursorStepSlow(pCur, 1);
}

SQLITE_NOINLINE int prollyBtCursorNext(BtCursor *pCur, int flags){
  int rc;
  (void)flags;
  if( (pCur->curFlags & BTCF_WriteFlag)!=0 ){
    pCur->pCur.bWriteScan = 1;
    if( pCur->nWriteStep<0xffffffff ) pCur->nWriteStep++;
  }

  rc = pCur->curIntKey
       ? prollyBtCursorNextFastIntLeaf(pCur)
       : prollyBtCursorNextFastBlobLeaf(pCur);
  if( rc!=SQLITE_NOTFOUND ) return rc;
  return prollyBtCursorNextSlow(pCur);
}
int sqlite3BtreeNext(BtCursor *pCur, int flags){
  if( !pCur ) return SQLITE_DONE;
  if( pCur->pOrigCursor ) return origBtreeNext(pCur->pOrigCursor, flags);
  return cursorNavReadResult(pCur->pBtree, prollyBtCursorNext(pCur, flags));
}
SQLITE_OPT_INLINE int sqlite3BtreeNextFast(BtCursor *pCur, int flags){
  if( pCur && pCur->pOrigCursor ) return origBtreeNext(pCur->pOrigCursor, flags);
  return sqlite3BtreeNext(pCur, flags);
}

int prollyBtCursorPrevious(BtCursor *pCur, int flags){
  int rc, immediate;
  (void)flags;
  rc = prollyBtCursorStepPrologue(pCur, -1, &immediate);
  if( immediate ) return rc;
  return prollyBtCursorStepSlow(pCur, -1);
}
int sqlite3BtreePrevious(BtCursor *pCur, int flags){
  if( !pCur ) return SQLITE_DONE;
  if( pCur->pOrigCursor ) return origBtreePrevious(pCur->pOrigCursor, flags);
  return cursorNavReadResult(pCur->pBtree, prollyBtCursorPrevious(pCur, flags));
}
SQLITE_OPT_INLINE int sqlite3BtreePreviousFast(BtCursor *pCur, int flags){
  if( pCur && pCur->pOrigCursor ) return origBtreePrevious(pCur->pOrigCursor, flags);
  return sqlite3BtreePrevious(pCur, flags);
}

int cursorEnsureMaterialized(BtCursor *pCur, int bFaultOnErr){
  if( pCur->eState==CURSOR_FAULT ){
    return pCur->skipNext ? pCur->skipNext : SQLITE_ABORT;
  }
  if( pCur->deferredMergedSeek && pCur->pMutMap ){
    int rc = materializeDeferredMergedSeekBackward(pCur);
    if( rc!=SQLITE_OK ){
      if( bFaultOnErr ){
        pCur->eState = CURSOR_FAULT;
        pCur->skipNext = cursorNavReadResult(pCur->pBtree, rc);
      }
      return rc;
    }
    if( pCur->eState!=CURSOR_VALID ) return SQLITE_ABORT;
  }
  return SQLITE_OK;
}

int prollyBtCursorEof(BtCursor *pCur){
  if( cursorEnsureMaterialized(pCur, 1)!=SQLITE_OK ) return 1;
  return (pCur->eState!=CURSOR_VALID);
}

/* SQLITE_OK for orig; otherwise skipNext of a CURSOR_FAULT. */
int doltliteBtreeCursorFaultCode(BtCursor *pCur){
  if( !pCur || pCur->pCurOps!=&prollyCursorOps ) return SQLITE_OK;
  if( pCur->eState!=CURSOR_FAULT ) return SQLITE_OK;
  return cursorNavReadResult(pCur->pBtree,
      pCur->skipNext ? pCur->skipNext : SQLITE_ERROR);
}

int sqlite3BtreeEof(BtCursor *pCur){
  if( !pCur ) return 1;
  if( pCur->pOrigCursor ) return origBtreeEof(pCur->pOrigCursor);
  if( !pCur->deferredMergedSeek && pCur->eState!=CURSOR_FAULT ){
    return (pCur->eState!=CURSOR_VALID);
  }
  return prollyBtCursorEof(pCur);
}

int prollyBtCursorIsEmpty(BtCursor *pCur, int *pRes){
  struct TableEntry *pTE;
  if( pCur->eState==CURSOR_FAULT && pCur->bCatalogGone ){
    return doltliteBtreeCursorFaultCode(pCur);
  }
  pTE = findTable(pCur->pBtree, pCur->pgnoRoot);
  if( !pTE ){
    *pRes = 1;
    return SQLITE_OK;
  }
  /* Pending rows (even tombstones) make the table non-empty. O(1) for OP_IfEmpty. */
  *pRes = (prollyHashIsEmpty(&pTE->root)
        && (pTE->pPending==0 || prollyMutMapIsEmpty(pTE->pPending))) ? 1 : 0;
  return SQLITE_OK;
}
int sqlite3BtreeIsEmpty(BtCursor *pCur, int *pRes){
  if( !pCur ) { *pRes = 1; return SQLITE_OK; }
  if( pCur->pOrigCursor ) return origBtreeIsEmpty(pCur->pOrigCursor, pRes);
  return pCur->pCurOps->xIsEmpty(pCur, pRes);
}


int sqlite3BtreeProllyIndexRowid(BtCursor *pCur, i64 *pRowid){
  const u8 *pKey = 0;
  int nKey = 0;
  SortKeyField f;
  int rc;

  if( !pCur || pCur->pCurOps!=&prollyCursorOps || pCur->curIntKey ){
    return SQLITE_NOTFOUND;
  }
  if( pCur->eState!=CURSOR_VALID ){
    return SQLITE_NOTFOUND;
  }
  if( pCur->isTableRoot ){
    *pRowid = sqlite3BtreeSqlRowid(pCur);
    if( pCur->eState==CURSOR_FAULT ) return doltliteBtreeCursorFaultCode(pCur);
    return SQLITE_OK;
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

  /* O(1) fast path: all-ASC key of nAllField 9-byte exact SORTKEY_NUM fields.
  ** Every field boundary is verified (pKey[i*9]==SORTKEY_NUM rules out 10B
  ** DESC terminators and 18B wide numeric continuations). */
  if( pCur->pKeyInfo && pCur->pKeyInfo->nAllField>0
   && (cursorKeyInfoFlags(pCur) & CUR_KI_HAS_DESC)==0 ){
    int nAll = (int)pCur->pKeyInfo->nAllField;
    if( nKey == nAll * 9 ){
      int i;
      int allNum = 1;
      for(i=0; i<nAll; i++){
        if( pKey[i*9]!=SORTKEY_NUM ){
          allNum = 0;
          break;
        }
      }
      if( allNum ){
        i64 iv = 0;
        if( sortKeyDecodeExactInt9(pKey + nKey - 8, &iv) ){
          *pRowid = iv;
          return SQLITE_OK;
        }
        return SQLITE_CORRUPT_BKPT;
      }
    }else if( nKey>=11 && pKey[nKey - 11]==0x00 && pKey[nKey - 10]==0x00
           && pKey[nKey - 9]==SORTKEY_NUM ){
      i64 iv = 0;
      if( sortKeyDecodeExactInt9(pKey + nKey - 8, &iv) ){
#ifdef SQLITE_DEBUG
        SortKeyField chk;
        assert( sortKeyFieldAt(pKey, nKey, pCur->pKeyInfo, -1, &chk, 0, 0)==SQLITE_OK );
        assert( chk.eType==SORTKEY_NUM && !chk.isReal && chk.iVal==iv );
#endif
        *pRowid = iv;
        return SQLITE_OK;
      }
      return SQLITE_CORRUPT_BKPT;
    }
  }

  /* The rowid is the last key field, always an exact integer in the key
  ** even when a folded collation put the record in the value. */
  rc = sortKeyFieldAt(pKey, nKey, pCur->pKeyInfo, -1, &f, 0,
                      pCur->pBt ? &pCur->pBt->stats : 0);
  if( rc==SQLITE_NOTFOUND ) return SQLITE_CORRUPT_BKPT;
  if( rc!=SQLITE_OK ) return rc;
  if( f.eType!=SORTKEY_NUM || f.isReal ) return SQLITE_CORRUPT_BKPT;
  *pRowid = f.iVal;
  return SQLITE_OK;
}

int sqlite3BtreeProllySortKeyFieldCached(
  BtCursor *pCur, int iField, SortKeyField *pField, u32 *aSerial, int bSameRow
){
  return prollyCursorSortKeyFieldCachedImpl(pCur, iField, pField, aSerial, bSameRow);
}

void prollyBtCursorCursorPin(BtCursor *pCur){
  pCur->isPinned = 1;
  pCur->curFlags |= BTCF_Pinned;
}
void sqlite3BtreeCursorPin(BtCursor *pCur){
  if( !pCur ) return;
  pCur->pCurOps->xCursorPin(pCur);
}

void prollyBtCursorCursorUnpin(BtCursor *pCur){
  pCur->isPinned = 0;
  pCur->curFlags &= ~BTCF_Pinned;
}
void sqlite3BtreeCursorUnpin(BtCursor *pCur){
  if( !pCur ) return;
  pCur->pCurOps->xCursorUnpin(pCur);
}

void prollyBtCursorCursorHintFlags(BtCursor *pCur, unsigned x){
  pCur->hints = (u8)(x & 0xFF);
  pCur->eqSeekMatch = 0;
}
void sqlite3BtreeCursorHintFlags(BtCursor *pCur, unsigned x){
  pCur->pCurOps->xCursorHintFlags(pCur, x);
}

#ifdef SQLITE_ENABLE_CURSOR_HINTS
void sqlite3BtreeCursorHint(BtCursor *pCur, int eHintType, ...){
  (void)pCur; (void)eHintType;
}
#endif

int prollyBtCursorCursorHasHint(BtCursor *pCur, unsigned int mask){
  return (pCur->hints & mask) != 0;
}
int sqlite3BtreeCursorHasHint(BtCursor *pCur, unsigned int mask){
  if( pCur->pOrigCursor ) return origBtreeCursorHasHint(pCur->pOrigCursor, mask);
  return (pCur->hints & mask) != 0;
}

BtCursor *sqlite3BtreeFakeValidCursor(void){
  static BtCursor fakeCursor;
  static int initialized = 0;
  if( !initialized ){
    memset(&fakeCursor, 0, sizeof(fakeCursor));
    fakeCursor.eState = CURSOR_VALID;
    initialized = 1;
  }
  return &fakeCursor;
}


#ifndef NDEBUG
int prollyBtCursorCursorIsValid(BtCursor *pCur){
  return pCur && pCur->eState==CURSOR_VALID;
}
int sqlite3BtreeCursorIsValid(BtCursor *pCur){
  return pCur->pCurOps->xCursorIsValid(pCur);
}
#endif

int prollyBtCursorCursorIsValidNN(BtCursor *pCur){
  assert( pCur!=0 );
  return pCur->eState==CURSOR_VALID;
}
int sqlite3BtreeCursorIsValidNN(BtCursor *pCur){
  if( pCur->pOrigCursor ) return origBtreeCursorIsValidNN(pCur->pOrigCursor);
  return pCur->pCurOps->xCursorIsValidNN(pCur);
}

#ifdef SQLITE_DEBUG
sqlite3_uint64 sqlite3BtreeSeekCount(Btree *p){
  return p ? p->nSeek : 0;
}
#endif

#ifdef SQLITE_TEST
int sqlite3BtreeCursorInfo(BtCursor *pCur, int *aResult, int upCnt){
  (void)pCur;
  if( aResult ){
    aResult[0] = 0;
    aResult[1] = 0;
    aResult[2] = 0;
    aResult[3] = 0;
    aResult[4] = 0;
    if( upCnt >= 6 ){
      aResult[5] = 0;
    }
    if( upCnt >= 10 ){
      aResult[6] = 0;
      aResult[7] = 0;
      aResult[8] = 0;
      aResult[9] = 0;
    }
  }
  return SQLITE_OK;
}

/* Amalgamation testfixture already defines this via test_btree.c. */
#ifndef SQLITE_AMALGAMATION
void sqlite3BtreeCursorList(Btree *p){
#ifndef SQLITE_OMIT_TRACE
  BtCursor *pCur;
  BtShared *pBt;

  if( !p || !p->pBt ) return;
  pBt = p->pBt;

  for(pCur=pBt->pCursor; pCur; pCur=pCur->pNext){
    const char *zState;
    switch( pCur->eState ){
      case CURSOR_VALID:       zState = "VALID";       break;
      case CURSOR_INVALID:     zState = "INVALID";     break;
      case CURSOR_SKIPNEXT:    zState = "SKIPNEXT";    break;
      case CURSOR_REQUIRESEEK: zState = "REQUIRESEEK"; break;
      case CURSOR_FAULT:       zState = "FAULT";       break;
      default:                 zState = "UNKNOWN";     break;
    }
    sqlite3DebugPrintf(
      "CURSOR %p: table=%d wrFlag=%d state=%s intKey=%d\n",
      (void*)pCur,
      (int)pCur->pgnoRoot,
      (pCur->curFlags & BTCF_WriteFlag) ? 1 : 0,
      zState,
      (int)pCur->curIntKey
    );
  }
#else
  (void)p;
#endif
}
#endif /* !SQLITE_AMALGAMATION */
#endif


#endif /* DOLTLITE_PROLLY */
