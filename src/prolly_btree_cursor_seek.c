#ifdef DOLTLITE_PROLLY

#include "prolly_btree_int.h"

static SQLITE_INLINE int cursorSeekReadResult(Btree *p, int rc){
  return rc==SQLITE_NOTFOUND ? btreeReadResult(p, rc) : rc;
}

static SQLITE_INLINE int cursorHasHintInline(const BtCursor *pCur, unsigned int mask){
  return (pCur->hints & mask) != 0;
}

static SQLITE_INLINE void cursorClearMergeStateInline(BtCursor *pCur){
  if( pCur->mmIdx!=-1 || pCur->mmPhysIdx!=-1 || pCur->mmActive
   || pCur->mmPhysActive || pCur->mmExactMiss || pCur->deferredTreeSeek
   || pCur->deferredMergedSeek || pCur->mergeStepDir
   || pCur->mergeSrc!=MERGE_SRC_TREE || (pCur->curFlags & BTCF_AtLast)!=0 ){
    clearMergeCursorState(pCur);
  }
}

/* Cache the current tree payload after CLEAR_CACHED_PAYLOAD(pCur). */
static SQLITE_INLINE void cacheCurrentTreePayloadInline(BtCursor *pCur){
  ProllyCursorLevel *pLevel = &pCur->pCur.aLevel[pCur->pCur.iLevel];
  ProllyNode *pNode = &pLevel->pEntry->node;
  if( prollyNodeHasZeroValues(pNode) ) return;
  if( (pNode->flags & PROLLY_NODE_PREFIX_ELIDE)==0 ){
    const u8 *pVal;
    int nVal;
    int nAvail;
    prollyNodeValueSpanInline(pNode, pLevel->idx, &pVal, &nVal, &nAvail);
    if( nVal>0 && nAvail==nVal && pVal[0]!=0 ){
      pCur->pCachedPayload = (u8*)pVal;
      pCur->nCachedPayload = nVal;
      pCur->cachedPayloadOwned = 0;
    }
  }else{
    cacheCurrentTreeStoredPayloadNonIntKey(pCur);
  }
}

int keyInfoHasUnsupportedCollation(const KeyInfo *pKeyInfo, int nField){
  int i;
  if( !pKeyInfo ) return 0;
  if( nField<=0 || nField>pKeyInfo->nAllField ){
    nField = pKeyInfo->nAllField;
  }
  for(i=0; i<nField; i++){
    const CollSeq *pColl = pKeyInfo->aColl[i];
    if( !pColl || !pColl->zName ) continue;
    if( sqlite3StrICmp(pColl->zName, "BINARY")!=0
     && sqlite3StrICmp(pColl->zName, "NOCASE")!=0
     && sqlite3StrICmp(pColl->zName, "RTRIM")!=0 ){
      return 1;
    }
  }
  return 0;
}

int unpackedRecordHasNocaseNul(const KeyInfo *pKeyInfo, const UnpackedRecord *pIdxKey){
  int i;
  int nField;
  if( !pKeyInfo || !pIdxKey ) return 0;
  nField = pIdxKey->nField < pKeyInfo->nAllField
    ? pIdxKey->nField : pKeyInfo->nAllField;
  for(i=0; i<nField; i++){
    const CollSeq *pColl = pKeyInfo->aColl[i];
    const Mem *pMem = &pIdxKey->aMem[i];
    if( pColl && pColl->zName
     && sqlite3StrICmp(pColl->zName, "NOCASE")==0
     && (pMem->flags & MEM_Str)!=0
     && pMem->n>0
     && memchr(pMem->z, 0, (size_t)pMem->n)!=0 ){
      return 1;
    }
  }
  return 0;
}
static void recordAppendSeekFloor(struct TableEntry *pTE, i64 intKey){
  if( !pTE ) return;
  if( !pTE->appendSeekFloorValid
   || prollyHashCompare(&pTE->root, &pTE->appendSeekRoot)!=0
   || intKey < pTE->appendSeekFloor ){
    pTE->appendSeekFloor = intKey;
  }
  pTE->appendSeekRoot = pTE->root;
  pTE->appendSeekFloorValid = 1;
}

/* Single-leaf clean-tree int-key seek fast path. */
static int tableMovetoSingleLeafInt(BtCursor *pCur, i64 intKey, int *pRes){
  struct TableEntry *pTE;
  ProllyCacheEntry *pLeaf;
  const ProllyNode *pNode;
  const u8 *pKeyData;
  u64 targetKey;
  int nItems, lo, hi;
  if( pCur->eState==CURSOR_FAULT || pCur->pCur.iLevel!=0
   || (pLeaf = pCur->pCur.aLevel[0].pEntry)==0
   || pLeaf->node.level!=0 || pLeaf->node.nItems<=0
   || (pLeaf->node.flags & PROLLY_NODE_INTKEY)==0 ){
    return 0;
  }
  pTE = cursorTableEntry(pCur);
  if( !pTE || (pCur->pMutMap && !prollyMutMapIsEmpty(pCur->pMutMap))
   || (pTE->pPending && !prollyMutMapIsEmpty((ProllyMutMap*)pTE->pPending))
   || prollyHashCompare(&pTE->root, &pLeaf->hash)!=0 ){
    return 0;
  }
  pNode = &pLeaf->node; pKeyData = pNode->pKeyData; nItems = pNode->nItems;
  targetKey = ((u64)intKey) ^ ((u64)1 << 63);
  lo = 0; hi = nItems;
  while( lo<hi ){
    int mid = lo + ((hi - lo) >> 1);
    if( prollyLoadBE64(pKeyData + (size_t)mid * 8) < targetKey ) lo = mid + 1;
    else hi = mid;
  }
  pCur->nSeek++;
  if( pCur->pBtree ) pCur->pBtree->nSeek++;
  if( pCur->pBt ) prollyStatAdd(&pCur->pBt->stats, nSeek, 1);
  cursorClearMergeStateInline(pCur);
  if( pCur->cachedPayloadOwned || pCur->pCachedFrom ){ CLEAR_CACHED_PAYLOAD(pCur); }
  else { pCur->pCachedPayload = 0; pCur->nCachedPayload = 0; }
  CLEAR_CACHED_SEEK_KEY(pCur); CLEAR_CACHED_COMPARE_KEY(pCur);
  pCur->curFlags &= ~BTCF_DeleteKey;
  pCur->pCur.root = pTE->root; pCur->pMutMap = (ProllyMutMap*)pTE->pPending;
  pCur->pCur.nAdvance = 0; pCur->pCur.bLargeScan = 0;
  pCur->pCur.bDropScan = 0; pCur->pCur.bScanFromStart = 0; pCur->pCur.nFarSeek = 0;
  pCur->pCur.eState = PROLLY_CURSOR_VALID; pCur->eState = CURSOR_VALID;
  if( lo<nItems && prollyLoadBE64(pKeyData + (size_t)lo * 8)==targetKey ){
    pCur->pCur.aLevel[0].idx = lo; *pRes = 0;
    pCur->curFlags |= BTCF_ValidNKey; pCur->cachedIntKey = intKey;
    cacheCurrentTreePayloadInline(pCur);
    prollyRecordTableSeekMissInt(pTE, intKey);
  }else{
    if( lo>=nItems ){
      pCur->pCur.aLevel[0].idx = nItems - 1; *pRes = -1;
      if( pCur->pBtree && pCur->pBtree->db
       && !pCur->pBtree->db->autoCommit && pCur->pBtree->db->pSavepoint==0 ){
        recordAppendSeekFloor(pTE, intKey);
      }
    }else{
      pCur->pCur.aLevel[0].idx = lo; *pRes = 1;
    }
    prollyRecordTableProbeMissInt(pTE, intKey, 0, -1, 0);
    pCur->curFlags &= ~BTCF_ValidNKey;
    cacheCurrentTreePayloadInline(pCur);
  }
  return 1;
}

int prollyBtCursorTableMoveto(BtCursor *pCur, i64 intKey, int bias, int *pRes){
  int rc;
  struct TableEntry *pTE;
  int rootIsEmpty;
  int canUseAppendSeekFloor;
  (void)bias;
  assert( pCur->curIntKey );
  if( tableMovetoSingleLeafInt(pCur, intKey, pRes) ) return SQLITE_OK;
  if( pCur->eState==CURSOR_FAULT && pCur->bCatalogGone ) return doltliteBtreeCursorFaultCode(pCur);
  if( pCur->pMutMap && pCur->pMutMap->nScanSkip>=64 ){
    rc = flushScanDeletes(pCur);
    if( rc!=SQLITE_OK ) return rc;
  }
  pCur->nSeek++;
  if( pCur->pBtree ) pCur->pBtree->nSeek++;
  if( pCur->pBt ) prollyStatAdd(&pCur->pBt->stats, nSeek, 1);
  cursorClearMergeStateInline(pCur);
  CLEAR_CACHED_PAYLOAD(pCur);
  CLEAR_CACHED_SEEK_KEY(pCur);
  CLEAR_CACHED_COMPARE_KEY(pCur);
  pCur->curFlags &= ~BTCF_DeleteKey;
  pTE = cursorTableEntry(pCur);
  if( pTE && pTE->pPending && pCur->pMutMap!=(ProllyMutMap*)pTE->pPending ){
    pCur->pMutMap = (ProllyMutMap*)pTE->pPending;
  }
  rootIsEmpty = pTE
    ? prollyHashIsEmpty(&pTE->root)
    : prollyHashIsEmpty(&pCur->pCur.root);
  if( pCur->pMutMap && !prollyMutMapIsEmpty(pCur->pMutMap) ){
    ProllyMutMapEntry *pEntry = 0;
    canUseAppendSeekFloor = pCur->pBtree
      && pCur->pBtree->db
      && !pCur->pBtree->db->autoCommit
      && pCur->pBtree->db->pSavepoint==0;
    if( pCur->pMutMap->isIntKey
     && pCur->pMutMap->appendSorted
     && intKey > prollyMutMapEntryIntKey(
                  &pCur->pMutMap->aEntries[pCur->pMutMap->nEntries-1])
     && (rootIsEmpty
         || (canUseAppendSeekFloor && pTE && pTE->appendSeekFloorValid
             && prollyHashCompare(&pTE->root, &pTE->appendSeekRoot)==0
             && intKey >= pTE->appendSeekFloor)) ){
      pCur->mmExactMiss = 1;
      pCur->mmMissGeneration = pCur->pMutMap->generation;
      pCur->mmMissIntKey = intKey;
      pCur->mmMissHashSlot = -1;
      goto table_moveto_deferred_miss;
    }
    rc = prollyMutMapFindHintRc(pCur->pMutMap, 0, 0, intKey, &pEntry,
                                &pCur->mmMissKeyHash, &pCur->mmMissHashSlot,
                                &pCur->mmMissHashGen);
    if( rc!=SQLITE_OK ) return rc;
    if( !pEntry ){
      pCur->mmExactMiss = 1;
      pCur->mmMissGeneration = pCur->pMutMap->generation;
      pCur->mmMissIntKey = intKey;
    }
    if( pEntry && pEntry->op==PROLLY_EDIT_INSERT ){
      *pRes = 0; pCur->pMutMap->seekMissKind = 0;
      setCursorToMutMapEntryPhys(pCur, (int)(pEntry - pCur->pMutMap->aEntries));
      pCur->deferredTreeSeek = 1;
      return SQLITE_OK;
    }
    /* Delete-masked or absent: try a live tree hit first. */
    if( !pEntry ){
      if( pTE ) pCur->pCur.root = pTE->root;
      if( !prollyHashIsEmpty(&pCur->pCur.root) ){
        int res = 0;
        rc = prollyCursorSeekInt(&pCur->pCur, intKey, &res);
        if( rc!=SQLITE_OK ) return rc;
        if( res==0 ){
          *pRes = 0; pCur->eState = CURSOR_VALID;
          pCur->curFlags |= BTCF_ValidNKey; pCur->cachedIntKey = intKey;
          CLEAR_CACHED_PAYLOAD(pCur); cacheCurrentTreePayloadIfIntKey(pCur);
          prollyRecordTableSeekMissInt(pTE, intKey);
          return SQLITE_OK;
        }
        if( res<0 && canUseAppendSeekFloor ) recordAppendSeekFloor(pTE, intKey);
      }
    }
    /* Defer merged repositioning. res must be -1: VDBE reads res>0 with no
    ** Eof check, which a deferred miss cannot honor. */
table_moveto_deferred_miss:
    if( pCur->mmExactMiss ) prollyRecordTableProbeMissInt(pTE, intKey, pCur->mmMissKeyHash, pCur->mmMissHashSlot, pCur->mmMissHashGen);
    pCur->deferredMergedSeek = 1; pCur->mmActive = 1; pCur->cachedIntKey = intKey;
    pCur->curFlags &= ~BTCF_ValidNKey; pCur->eState = CURSOR_VALID; *pRes = -1;
    return SQLITE_OK;
  }
  if( pTE ) pCur->pCur.root = pTE->root;
  if( rootIsEmpty ) rootIsEmpty = prollyHashIsEmpty(&pCur->pCur.root);
  if( rootIsEmpty ){
    prollyRecordTableProbeMissInt(pTE, intKey, 0, -1, 0);
    *pRes = -1; pCur->eState = CURSOR_INVALID;
    return SQLITE_OK;
  }
  rc = prollyCursorSeekInt(&pCur->pCur, intKey, pRes);
  if( rc==SQLITE_OK ){
    if( *pRes==0 ){
      pCur->eState = CURSOR_VALID; pCur->curFlags |= BTCF_ValidNKey;
      pCur->cachedIntKey = intKey; cacheCurrentTreePayloadInline(pCur);
      prollyRecordTableSeekMissInt(pTE, intKey);
    } else if( pCur->pCur.eState==PROLLY_CURSOR_VALID ){
      if( *pRes<0 && pCur->pBtree && pCur->pBtree->db
       && !pCur->pBtree->db->autoCommit && pCur->pBtree->db->pSavepoint==0 ){
        recordAppendSeekFloor(pTE, intKey);
      }
      prollyRecordTableProbeMissInt(pTE, intKey, 0, -1, 0);
      pCur->eState = CURSOR_VALID; pCur->curFlags &= ~BTCF_ValidNKey;
      cacheCurrentTreePayloadInline(pCur);
    } else {
      prollyRecordTableProbeMissInt(pTE, intKey, 0, -1, 0);
      pCur->eState = CURSOR_INVALID;
    }
  }
  return rc;
}
int sqlite3BtreeTableMoveto(BtCursor *pCur, i64 intKey, int bias, int *pRes){
  if( !pCur ) return SQLITE_OK;
  if( pCur->pCurOps==&prollyCursorOps ){
    return cursorSeekReadResult(pCur->pBtree,
        prollyBtCursorTableMoveto(pCur, intKey, bias, pRes));
  }
  return cursorSeekReadResult(pCur->pBtree,
      pCur->pCurOps->xTableMoveto(pCur, intKey, bias, pRes));
}
static int cursorCompareRecordOrSortKey(
  KeyInfo *pKeyInfo, const u8 *pKey, int nKey, const u8 *pVal, int nVal,
  UnpackedRecord *pIdxKey, u8 **ppRecBuf, int *pnRecBufAlloc, int *pCmp
){
  if( nVal==0 ){
    int rc = recordFromSortKeyBufferColl(pKey, nKey, pKeyInfo,
                                         ppRecBuf, pnRecBufAlloc, &nVal);
    if( rc!=SQLITE_OK ) return rc;
    pVal = *ppRecBuf;
  }
  pIdxKey->eqSeen = 0;
  *pCmp = sqlite3VdbeRecordCompare(nVal, pVal, pIdxKey);
  return SQLITE_OK;
}

static int cursorIsExactFullKey(const BtCursor *pCur, int nIdxField, int exactMutMapKey){
  return pCur->pKeyInfo
      && (exactMutMapKey
          || (!pCur->isTableRoot && nIdxField >= pCur->pKeyInfo->nAllField));
}

static int cursorKeyDeletedInMaps(
  BtCursor *pCur, struct TableEntry *pTE, const u8 *pKey, int nKey,
  int bAnyMap, int *pDeleted
){
  ProllyMutMap *pPending = pTE ? (ProllyMutMap*)pTE->pPending : 0;
  ProllyMutMapEntry *pEntry = 0;
  int rc;
  int deleted = 0;
  if( pCur->pMutMap && !prollyMutMapIsEmpty(pCur->pMutMap) ){
    rc = prollyMutMapFindRc(pCur->pMutMap, pKey, nKey, 0, &pEntry);
    if( rc!=SQLITE_OK ) return rc;
    if( pEntry && pEntry->op==PROLLY_EDIT_DELETE ) deleted = 1;
  }
  if( pPending && pPending!=pCur->pMutMap && !prollyMutMapIsEmpty(pPending) ){
    if( deleted || bAnyMap ){
      pEntry = 0;
      rc = prollyMutMapFindRc(pPending, pKey, nKey, 0, &pEntry);
      if( rc!=SQLITE_OK ) return rc;
      if( bAnyMap ){
        if( pEntry && pEntry->op==PROLLY_EDIT_DELETE ) deleted = 1;
      }else if( pEntry && pEntry->op==PROLLY_EDIT_INSERT ){
        deleted = 0;
      }
    }
  }
  if( deleted ) *pDeleted = 1;
  return SQLITE_OK;
}

static int findMatchingMutMapEntry(
  ProllyMutMap *pMap, KeyInfo *pKeyInfo, UnpackedRecord *pIdxKey,
  const u8 *pSortKey, int nSortKey, int bExactKey,
  int bIsTableRoot, u8 kiFlags,
  const u8 *pTreeKey, int nTreeKey,
  ProllyMutMapEntry **ppMatch, int *pCmp, int *pEqSeen
){
  int rc = SQLITE_OK, cmp = 0, nRecBufAlloc = 0, lo = 0, found = 0;
  ProllyMutMapEntry *pMatch = 0;
  u8 *pRecBuf = 0;
  *ppMatch = 0; *pCmp = 0; *pEqSeen = 0;
  if( !pMap || pMap->nInserts==0 ) return SQLITE_OK;
  if( pIdxKey->default_rc==0 ){
    if( bExactKey || (pKeyInfo && pIdxKey->nField >= pKeyInfo->nAllField) ){
      ProllyMutMapEntry *pEntry = 0;
      rc = prollyMutMapFindRc(pMap, pSortKey, nSortKey, 0, &pEntry);
      if( rc!=SQLITE_OK ) return rc;
      if( pEntry && pEntry->op==PROLLY_EDIT_INSERT ){
        *ppMatch = pEntry; *pEqSeen = 1;
      }
      return SQLITE_OK;
    }
    if( !pMap->isIntKey && pKeyInfo && pIdxKey->nField>0
     && pIdxKey->nField < pKeyInfo->nAllField
     && (!bIsTableRoot || pIdxKey->nField <= pKeyInfo->nKeyField)
     && (kiFlags & CUR_KI_HAS_UNSUPPORTED_COLL)==0 ){
      ProllyMutMapEntry *pEntry = 0;
      int bHandled = 0;
      rc = prollyMutMapFindPrefixRc(pMap, pSortKey, nSortKey,
                                    (int)pIdxKey->nField, &pEntry, &bHandled);
      if( rc!=SQLITE_OK ) return rc;
      if( bHandled ){
        if( pEntry
         && (!pTreeKey
             || prollyKeyCmpFast(pEntry->pKey, pEntry->nKey, pTreeKey, nTreeKey) <= 0) ){
          *ppMatch = pEntry; *pCmp = 0; *pEqSeen = 1;
        }
        return SQLITE_OK;
      }
    }
  }
  rc = prollyMutMapResolveSortedPos(pMap, pSortKey, nSortKey, 0,
                                    &lo, &found);
  while( rc==SQLITE_OK && lo < pMap->nEntries ){
    ProllyMutMapEntry *pEntry;
    int cmpLen;
    int prefixCmp;
    rc = prollyMutMapEntryAt(pMap, lo, &pEntry);
    if( rc!=SQLITE_OK ) break;
    if( pTreeKey
     && prollyKeyCmpFast(pEntry->pKey, pEntry->nKey, pTreeKey, nTreeKey) > 0 ){
      break;
    }
    if( pEntry->op!=PROLLY_EDIT_INSERT ){ pMap->nScanSkip++; lo++; continue; }
    if( pMap->isIntKey ){
      lo++;
      continue;
    }
    cmpLen = pEntry->nKey < nSortKey ? pEntry->nKey : nSortKey;
    prefixCmp = prollyBytesCmpFast(pEntry->pKey, pSortKey, cmpLen);
    if( prefixCmp>0 ){
      /* First pending row above the key: a landing, not an equality. */
      pMatch = pEntry;
      cmp = 1;
      break;
    }
    if( prefixCmp==0 && pEntry->nKey < nSortKey ){
      break;
    }
    rc = cursorCompareRecordOrSortKey(pKeyInfo, pEntry->pKey, pEntry->nKey,
                                      pEntry->pVal, pEntry->nVal, pIdxKey,
                                      &pRecBuf, &nRecBufAlloc, &cmp);
    if( rc!=SQLITE_OK ) break;
    if( cmp<0 && !pIdxKey->eqSeen ){
      /* The seek key stops at the primary key when the probe also bounds a
      ** non-key column. This row has the probe's key and sorts below it on
      ** that column; the rows after it can still land. */
      if( prefixCmp==0 ){
        lo++;
        continue;
      }
      break;
    }
    /* Prefix-equal but recCmp>0 (lossy numeric encoding): still a landing. */
    pMatch = pEntry;
    *pEqSeen = (cmp==0 || pIdxKey->eqSeen);
    break;
  }
  sqlite3_free(pRecBuf);
  if( rc==SQLITE_OK && pMatch ){
    *ppMatch = pMatch;
    *pCmp = cmp;
  }
  return rc;
}

static int scanMutMapForCustomCollation(
  BtCursor *pCur, ProllyMutMap *pMap, UnpackedRecord *pIdxKey,
  int dir, ProllyMutMapEntry **ppMatch, int *pCmp
){
  int i, rc = SQLITE_OK, nRecBufAlloc = 0;
  u8 *pRecBuf = 0;
  *ppMatch = 0; *pCmp = 0;
  if( !pMap || pMap->nInserts==0 || pMap->isIntKey ) return SQLITE_OK;
  rc = prollyMutMapEnsureOrder(pMap);
  if( rc!=SQLITE_OK ) return rc;
  for(i = (dir<0 ? pMap->nEntries-1 : 0); i>=0 && i<pMap->nEntries; i += dir){
    ProllyMutMapEntry *pEntry = 0;
    int cmp;
    rc = orderedMutMapEntryAt(pMap, i, &pEntry);
    if( rc!=SQLITE_OK ) break;
    if( pEntry->op!=PROLLY_EDIT_INSERT ){ pMap->nScanSkip++; continue; }
    rc = cursorCompareRecordOrSortKey(pCur->pKeyInfo, pEntry->pKey, pEntry->nKey,
                                      pEntry->pVal, pEntry->nVal, pIdxKey,
                                      &pRecBuf, &nRecBufAlloc, &cmp);
    if( rc!=SQLITE_OK ) break;
    if( cmp==0 || pIdxKey->eqSeen ){ *ppMatch = pEntry; *pCmp = cmp; break; }
  }
  sqlite3_free(pRecBuf);
  return rc;
}

static int scanTreeForCustomCollation(
  BtCursor *pCur, UnpackedRecord *pIdxKey, int dir, int *pFound, int *pCmp
){
  int rc, res = 0, nRecBufAlloc = pCur->nMovetoRecAlloc;
  u8 *pRecBuf = pCur->pMovetoRec;
  *pFound = 0; *pCmp = 0;
  rc = dir<0 ? prollyCursorLast(&pCur->pCur, &res) : prollyCursorFirst(&pCur->pCur, &res);
  while( rc==SQLITE_OK && res==0 && prollyCursorIsValid(&pCur->pCur) ){
    const u8 *pKey = 0, *pRec = 0; u8 *pOverflow = 0;
    int nKey = 0, nRec = 0, cmp, isShadowed = 0;
    rc = prollyCursorCheckInterrupt(pCur);
    if( rc!=SQLITE_OK ) break;
    prollyCursorKey(&pCur->pCur, &pKey, &nKey);
    if( pCur->pMutMap && !prollyMutMapIsEmpty(pCur->pMutMap) ){
      ProllyMutMapEntry *pEntry = 0;
      rc = prollyMutMapFindScanRc(pCur->pMutMap, pKey, nKey, 0, &pEntry);
      if( rc!=SQLITE_OK ) break;
      if( pEntry ) isShadowed = 1;
    }
    if( !isShadowed ){
      ProllyCacheEntry *pFull = 0;
      ProllyCursorLevel *pLevel = &pCur->pCur.aLevel[pCur->pCur.iLevel];
      rc = prollyLoadNode(pCur->pCur.pStore, pCur->pCur.pCache, &pLevel->pEntry->hash, &pFull);
      if( rc!=SQLITE_OK ) break;
      prollyNodeValue(&pFull->node, pLevel->idx, &pRec, &nRec);
      rc = prollyOverflowResolve(pCur->pCur.pStore, pRec, nRec, &pRec, &nRec, &pOverflow);
      if( rc==SQLITE_OK ) rc = cursorCompareRecordOrSortKey(pCur->pKeyInfo, pKey, nKey, pRec, nRec,
                                        pIdxKey, &pRecBuf, &nRecBufAlloc, &cmp);
      prollyCacheRelease(pCur->pCur.pCache, pFull);
      sqlite3_free(pOverflow); pOverflow = 0;
      if( rc!=SQLITE_OK ) break;
      if( cmp==0 || pIdxKey->eqSeen ){ *pFound = 1; *pCmp = cmp; break; }
    }
    rc = dir<0 ? prollyCursorPrev(&pCur->pCur) : prollyCursorNext(&pCur->pCur);
  }
  pCur->pMovetoRec = pRecBuf; pCur->nMovetoRecAlloc = nRecBufAlloc;
  return rc;
}

static int indexMovetoBuildSeekKey(
  BtCursor *pCur, UnpackedRecord *pIdxKey, int *pnSeekKeyField,
  int *pnSortKey, u8 **ppSortKey, int *pExactMutMapKey
){
  int nSeekKeyField = 0, nSortKey = 0, nIntField, rc = SQLITE_NOTFOUND;
  *pExactMutMapKey = 0;
  if( pCur->pKeyInfo && pIdxKey->nField < pCur->pKeyInfo->nAllField ){
    nSeekKeyField = (int)pIdxKey->nField;
  }
  if( pCur->isTableRoot && pCur->pKeyInfo
   && pIdxKey->default_rc != 0
   && pIdxKey->nField > pCur->pKeyInfo->nKeyField
   && (nSeekKeyField==0 || nSeekKeyField > pCur->pKeyInfo->nKeyField) ){
    nSeekKeyField = pCur->pKeyInfo->nKeyField;
  }
  nIntField = nSeekKeyField>0 ? nSeekKeyField : (int)pIdxKey->nField;
  if( pCur->pKeyInfo && nIntField>0 && nIntField<=pCur->pKeyInfo->nAllField
   && nIntField<=(int)pIdxKey->nField
   && (cursorKeyInfoFlags(pCur) & CUR_KI_ALL_BINARY_ASC)!=0 ){
    u8 *pLocal = pCur->pSeekSortKey ? pCur->pSeekSortKey : pCur->aSeekSortKey;
    int nLocal = pCur->pSeekSortKey ? pCur->nSeekSortKeyAlloc : (int)sizeof(pCur->aSeekSortKey);
    rc = sortKeyFromMemBinaryAscLocal(
        pIdxKey->aMem, nIntField, pCur->pKeyInfo->enc, pLocal, nLocal, &nSortKey);
    if( rc==SQLITE_OK ){
      pCur->pSeekSortKey = pLocal;
      pCur->nSeekSortKeyAlloc = nLocal;
    }
  }
  if( rc==SQLITE_NOTFOUND ){
    int canUseInt = cursorUnpackedRecordCanUseIntSortKey(pCur, pIdxKey, nIntField);
    int useInline = canUseInt && nIntField <= (int)sizeof(pCur->aSeekSortKey)/18;
    if( useInline && pCur->pSeekSortKey==0 ){
      pCur->pSeekSortKey = pCur->aSeekSortKey;
      pCur->nSeekSortKeyAlloc = sizeof(pCur->aSeekSortKey);
    }else if( !useInline && pCur->pSeekSortKey==pCur->aSeekSortKey ){
      pCur->pSeekSortKey = 0;
      pCur->nSeekSortKeyAlloc = 0;
    }
    rc = canUseInt
       ? sortKeyFromUnpackedIntRecordBuffer(
             pIdxKey, nIntField, &pCur->pSeekSortKey, &pCur->nSeekSortKeyAlloc, &nSortKey)
       : sortKeyFromUnpackedRecordBuffer(
             pCur, pIdxKey, nSeekKeyField, &pCur->pSeekSortKey, &pCur->nSeekSortKeyAlloc,
             &nSortKey, &pCur->pSeekRecord, &pCur->nSeekRecordAlloc);
  }
  if( rc!=SQLITE_OK ) return rc;
  *ppSortKey = pCur->pSeekSortKey;
  *pnSortKey = nSortKey;
  *pnSeekKeyField = nSeekKeyField;
  pCur->nSeekSortKey = nSortKey;
  pCur->nSeekKeyField = nSeekKeyField;
  if( cursorHasHintInline(pCur, BTREE_SEEK_EQ)
   && (nSeekKeyField==0 || nSeekKeyField==(int)pIdxKey->nField) ){
    pCur->nEqProbeSortKey = nSortKey;
    pCur->nEqProbeKeyField = (int)pIdxKey->nField;
  }
  /* Full-PK table-root equality and SeekGE/SeekLT (default_rc>=0) can exact-match
  ** the pending map and tree in O(1)/O(log n); SeekLE/SeekGT (default_rc<0) cannot. */
  if( pCur->pKeyInfo
   && pIdxKey->default_rc >= 0
   && (int)pIdxKey->nField == pCur->pKeyInfo->nKeyField
   && pCur->isTableRoot ){
    *pExactMutMapKey = 1;
  }
  return SQLITE_OK;
}

static int indexMovetoExactOneMap(
  BtCursor *pCur, ProllyMutMap *pMap,
  const u8 *pSortKey, int nSortKey, int defaultRc,
  u8 *pEqSeen, int *pRes, int *pDone, int *pDeleted, int *pMiss,
  u32 *pHash, int *pSlot, u32 *pGen
){
  ProllyMutMapEntry *pEntry = 0;
  int rc;
  if( !pMap || prollyMutMapIsEmpty(pMap) ) return SQLITE_OK;
  rc = pSlot
     ? prollyMutMapFindHintRc(pMap, pSortKey, nSortKey, 0, &pEntry, pHash, pSlot, pGen)
     : prollyMutMapFindRc(pMap, pSortKey, nSortKey, 0, &pEntry);
  if( rc!=SQLITE_OK ) return rc;
  if( pMiss ) *pMiss = (pEntry==0);
  *pDeleted = (pEntry && pEntry->op==PROLLY_EDIT_DELETE);
  if( pEntry && pEntry->op==PROLLY_EDIT_INSERT ){
    pMap->seekMissKind = 0;
    pCur->pMutMap = pMap;
    setCursorToMutMapEntryPhys(pCur, (int)(pEntry - pMap->aEntries));
    pCur->deferredTreeSeek = 1; *pRes = defaultRc; *pEqSeen = 1; *pDone = 1;
  }
  return SQLITE_OK;
}

static int indexMovetoExactMutMap(
  BtCursor *pCur, struct TableEntry *pTE, int nIdxField, int defaultRc,
  u8 *pEqSeen, const u8 *pSortKey, int nSortKey, int exactMutMapKey,
  int *pRes, int *pDone, int *pDeleted
){
  ProllyMutMap *pPending;
  int cursorMapMiss = 0, missSlot = -1, rc;
  u32 missHash = 0, missGen = 0;
  *pDone = 0;
  *pDeleted = 0;
  if( !cursorIsExactFullKey(pCur, nIdxField, exactMutMapKey) ) return SQLITE_OK;
  pPending = pTE ? (ProllyMutMap*)pTE->pPending : 0;
  rc = indexMovetoExactOneMap(pCur, pCur->pMutMap, pSortKey, nSortKey,
                              defaultRc, pEqSeen, pRes, pDone, pDeleted,
                              &cursorMapMiss, &missHash, &missSlot, &missGen);
  if( rc!=SQLITE_OK || *pDone ) return rc;
  if( pPending && pPending!=pCur->pMutMap ){
    rc = indexMovetoExactOneMap(pCur, pPending, pSortKey, nSortKey,
                                defaultRc, pEqSeen, pRes, pDone, pDeleted,
                                0, 0, 0, 0);
    if( rc!=SQLITE_OK || *pDone ) return rc;
  }
  if( cursorMapMiss && (!pPending || pPending==pCur->pMutMap)
   && nSortKey<=(int)sizeof(pCur->aSeekSortKey) ){
    pCur->mmExactMiss = 1;
    pCur->mmMissGeneration = pCur->pMutMap->generation;
    pCur->mmMissKeyHash = missHash;
    pCur->mmMissHashSlot = missSlot;
    pCur->mmMissHashGen = missGen;
    pCur->nMmMissKey = nSortKey;
    if( pSortKey!=pCur->aSeekSortKey ){
      memcpy(pCur->aSeekSortKey, pSortKey, nSortKey);
    }
  }
  return SQLITE_OK;
}

/* Whether a full primary-key seek names a row deleted in this transaction.
** Only the whole key is exact: a prefix may still match a live row. */
static int indexMovetoEqDeleted(
  BtCursor *pCur, struct TableEntry *pTE, const u8 *pSortKey, int nSortKey,
  int nSeekKeyField, int *pDeleted
){
  if( *pDeleted ) return SQLITE_OK;
  if( !pCur->isTableRoot || !pCur->pKeyInfo
   || nSeekKeyField!=pCur->pKeyInfo->nKeyField
   || !pCur->pMutMap || prollyMutMapIsEmpty(pCur->pMutMap) ){
    return SQLITE_OK;
  }
  return cursorKeyDeletedInMaps(pCur, pTE, pSortKey, nSortKey, 0, pDeleted);
}

static int indexMovetoCustomCollation(
  BtCursor *pCur, struct TableEntry *pTE, UnpackedRecord *pIdxKey,
  int nSeekKeyField, int exactMutMapKey, int *pRes, int *pDone
){
  ProllyMutMap *pPending;
  ProllyMutMapEntry *pEntry = 0;
  int mutCmp = 0, treeCmp = 0, treeFound = 0, hasNocaseNul, dir, rc;
  u8 kiFlags;
  *pDone = 0;
  if( !pCur->pKeyInfo ) return SQLITE_OK;
  kiFlags = cursorKeyInfoFlags(pCur);
  if( (kiFlags & (CUR_KI_HAS_UNSUPPORTED_COLL|CUR_KI_HAS_NOCASE))==0 ){
    return SQLITE_OK;
  }
  hasNocaseNul = (kiFlags & CUR_KI_HAS_NOCASE)!=0
      && unpackedRecordHasNocaseNul(pCur->pKeyInfo, pIdxKey);
  if( !hasNocaseNul
   && (!((kiFlags & CUR_KI_HAS_UNSUPPORTED_COLL)!=0
         && (exactMutMapKey || pIdxKey->nField >= pCur->pKeyInfo->nAllField))
       || !keyInfoHasUnsupportedCollation(pCur->pKeyInfo,
            nSeekKeyField>0 ? nSeekKeyField : (int)pIdxKey->nField)) ){
    return SQLITE_OK;
  }
  pPending = pTE ? (ProllyMutMap*)pTE->pPending : 0;
  if( pPending && pCur->pMutMap!=pPending ) pCur->pMutMap = pPending;
  if( pPending && pPending->nNeedVerify>0 && (rc = doltliteBtreeVerifyCursorIdxDeletes(pCur))!=SQLITE_OK ) return rc;
  dir = pIdxKey->default_rc<0 ? -1 : 1;
  rc = scanMutMapForCustomCollation(pCur, (ProllyMutMap*)pCur->pMutMap, pIdxKey, dir, &pEntry, &mutCmp);
  if( rc!=SQLITE_OK ) return rc;
  rc = scanTreeForCustomCollation(pCur, pIdxKey, dir, &treeFound, &treeCmp);
  if( rc!=SQLITE_OK ) return rc;
  if( pEntry ){
    int useMut = !treeFound;
    if( treeFound ){
      const u8 *pTreeKey = 0; int nTreeKey = 0;
      prollyCursorKey(&pCur->pCur, &pTreeKey, &nTreeKey);
      if( prollyCompareKeys(0, pTreeKey, nTreeKey, 0, pEntry->pKey, pEntry->nKey, 0) * dir >= 0 ){
        useMut = 1;
      }
    }
    if( useMut ){
      setCursorToMutMapEntryPhys(pCur, (int)(pEntry - pCur->pMutMap->aEntries));
      pCur->deferredTreeSeek = 1; pCur->mergeStepDir = (i8)dir;
      *pRes = mutCmp; pIdxKey->eqSeen = 1; *pDone = 1;
      return SQLITE_OK;
    }
  }
  if( treeFound ){
    pCur->eState = CURSOR_VALID; cacheCurrentTreeStoredPayloadNonIntKey(pCur);
    *pRes = treeCmp; pIdxKey->eqSeen = 1; *pDone = 1;
  }
  return SQLITE_OK;
}

static int indexMovetoLeafValue(
  BtCursor *pCur, ProllyCacheEntry **ppLeaf, int i, const u8 **ppVal, int *pnVal
){
  ProllyCacheEntry *pLeaf = *ppLeaf;
  if( pLeaf->node.nValuePrefix ){
    ProllyCacheEntry *pFull;
    int rc = prollyLoadNode(pCur->pCur.pStore, pCur->pCur.pCache,
                            &pLeaf->hash, &pFull);
    if( rc!=SQLITE_OK ) return rc;
    prollyCacheRelease(pCur->pCur.pCache, pLeaf);
    pLeaf = *ppLeaf = pFull;
    pCur->pCur.aLevel[pCur->pCur.iLevel].pEntry = pLeaf;
  }
  prollyNodeValue(&pLeaf->node, i, ppVal, pnVal);
  if( prollyValueIsOverflow(*ppVal, *pnVal) ){
    u8 *pFree = 0;
    int rc = prollyOverflowResolve(pCur->pCur.pStore, *ppVal, *pnVal,
                                   ppVal, pnVal, &pFree);
    if( rc!=SQLITE_OK ) return rc;
    sqlite3_free(pCur->pCur.pFullVal);
    pCur->pCur.pFullVal = pFree;
  }
  return SQLITE_OK;
}

static int treeKeyMaskedInMutMap(
  BtCursor *pCur, const u8 *pSK, int nSK, int bSkipOverwritten, int *pMasked
){
  ProllyMutMapEntry *mmE = 0;
  int rc;
  *pMasked = 0;
  if( !pCur->pMutMap || prollyMutMapIsEmpty(pCur->pMutMap) ){
    return SQLITE_OK;
  }
  rc = prollyMutMapFindScanRc(pCur->pMutMap, pSK, nSK, 0, &mmE);
  if( rc!=SQLITE_OK ) return rc;
  if( mmE && (mmE->op==PROLLY_EDIT_DELETE || bSkipOverwritten) ){
    *pMasked = 1;
  }
  return SQLITE_OK;
}

static int indexMovetoScanTreeLeaf(
  BtCursor *pCur, UnpackedRecord *pIdxKey, const u8 *pSortKey, int nSortKey,
  int nSeekKeyField, int *pTreeFound, int *pTreeCmp, int *pTreeEqSeen
){
  int rc = SQLITE_OK;
  int iLevel;
  ProllyCacheEntry *pLeaf;
  int lo;
  int nItems;
  int bestIdx = -1;
  int bestCmp = 0;
  int eqLanding = 0;
  u8 *pRecBuf;
  int nRecBufAlloc;
  int i;
  int bSkipOverwritten = pCur->isTableRoot && nSeekKeyField>0 && nSeekKeyField!=(int)pIdxKey->nField;
  *pTreeEqSeen = 0;
  if( pCur->pCur.eState!=PROLLY_CURSOR_VALID ) return SQLITE_OK;
  iLevel = pCur->pCur.iLevel;
  pLeaf = pCur->pCur.aLevel[iLevel].pEntry;
  lo = pCur->pCur.aLevel[iLevel].idx;
  nItems = pLeaf->node.nItems;
  pRecBuf = pCur->pMovetoRec;
  nRecBufAlloc = pCur->nMovetoRecAlloc;
  for(;;){
    for( i = lo; i < nItems; i++ ){
      const u8 *pSK; int nSK;
      const u8 *pVal; int nVal;
      int recCmp;
      int masked = 0;
      prollyBtreeNodeKeyInline(&pLeaf->node, i, &pSK, &nSK);
      {
        int cmpLen = nSK < nSortKey ? nSK : nSortKey;
        int prefixCmp = prollyBytesCmpFast(pSK, pSortKey, cmpLen);
        if( prefixCmp > 0 ){
          if( bestIdx < 0 ){
            /* Past the key nothing can match, and an equality seek never
            ** reads its landing, so it need not skip deleted rows. */
            if( !cursorHasHintInline(pCur, BTREE_SEEK_EQ)
             && !(pIdxKey->default_rc==0 && nSeekKeyField>0) ){
              rc = treeKeyMaskedInMutMap(pCur, pSK, nSK, 0, &masked);
              if( rc!=SQLITE_OK ) break;
              if( masked ) continue;  /* delete-masked; next live row is the landing */
            }
            bestIdx = i;
            if( nSeekKeyField>0 ){
              pIdxKey->eqSeen = 0;
              bestCmp = 1;
              eqLanding = 0;
            }else{
              const u8 *pVal2; int nVal2;
              rc = indexMovetoLeafValue(pCur, &pLeaf, i, &pVal2, &nVal2);
              if( rc!=SQLITE_OK ) break;
              prollyBtreeNodeKeyInline(&pLeaf->node, i, &pSK, &nSK);
              rc = cursorCompareRecordOrSortKey(pCur->pKeyInfo, pSK, nSK,
                                                pVal2, nVal2, pIdxKey,
                                                &pRecBuf, &nRecBufAlloc, &bestCmp);
              if( rc!=SQLITE_OK ) break;
              eqLanding = (bestCmp==0 || pIdxKey->eqSeen);
            }
          }
          break;
        }
        if( nSeekKeyField>0 && nSeekKeyField==(int)pIdxKey->nField
         && prefixCmp==0 && nSK>=nSortKey
         && (nSK==nSortKey || sortKeyByteStartsField(pSK[nSortKey])) ){
          rc = treeKeyMaskedInMutMap(pCur, pSK, nSK, 0, &masked);
          if( rc!=SQLITE_OK ) break;
          if( masked ) continue;
          pIdxKey->eqSeen = 1;
          bestIdx = i;
          bestCmp = pIdxKey->default_rc;
          eqLanding = 1;
          *pTreeFound = 1;
          *pTreeCmp = bestCmp;
          if( pIdxKey->default_rc < 0 ){
            continue;
          }
          break;
        }
      }
      rc = indexMovetoLeafValue(pCur, &pLeaf, i, &pVal, &nVal);
      if( rc!=SQLITE_OK ) break;
      prollyBtreeNodeKeyInline(&pLeaf->node, i, &pSK, &nSK);
      rc = cursorCompareRecordOrSortKey(pCur->pKeyInfo, pSK, nSK,
                                        pVal, nVal, pIdxKey,
                                        &pRecBuf, &nRecBufAlloc, &recCmp);
      if( rc!=SQLITE_OK ) break;
      if( recCmp==0 || pIdxKey->eqSeen ){
        rc = treeKeyMaskedInMutMap(pCur, pSK, nSK, bSkipOverwritten, &masked);
        if( rc!=SQLITE_OK ) break;
        if( masked ){
          /* Not a match: a stale eqSeen lets an equality seek accept the
          ** next row. */
          pIdxKey->eqSeen = 0;
          continue;
        }
        bestIdx = i;
        bestCmp = recCmp;
        eqLanding = 1;
        *pTreeFound = 1;
        *pTreeCmp = recCmp;
        break;
      }else if( recCmp > 0 ){
        rc = treeKeyMaskedInMutMap(pCur, pSK, nSK, bSkipOverwritten, &masked);
        if( rc!=SQLITE_OK ) break;
        if( masked ) continue;
        if( bestIdx < 0 ){
          bestIdx = i;
          bestCmp = recCmp;
          eqLanding = 0;
        }
      }
    }
    if( rc!=SQLITE_OK || *pTreeFound || bestIdx>=0 ) break;
    if( !(pCur->pMutMap && !prollyMutMapIsEmpty(pCur->pMutMap)) ) break;
    /* Rest of this leaf was delete-masked; try the next leaf. */
    if( nItems>0 ) pCur->pCur.aLevel[pCur->pCur.iLevel].idx = nItems-1;
    rc = prollyCursorNext(&pCur->pCur);
    if( rc!=SQLITE_OK ) break;
    if( pCur->pCur.eState!=PROLLY_CURSOR_VALID ) break;
    iLevel = pCur->pCur.iLevel;
    pLeaf = pCur->pCur.aLevel[iLevel].pEntry;
    nItems = pLeaf->node.nItems;
    lo = 0;
  }
  pCur->pMovetoRec = pRecBuf;
  pCur->nMovetoRecAlloc = nRecBufAlloc;
  if( rc!=SQLITE_OK ) return rc;
  if( *pTreeFound ){
    pCur->pCur.aLevel[iLevel].idx = bestIdx;
    *pTreeEqSeen = eqLanding;
  }else if( bestIdx >= 0 ){
    pCur->pCur.aLevel[iLevel].idx = bestIdx;
    *pTreeCmp = bestCmp;
    *pTreeFound = 1;
    *pTreeEqSeen = eqLanding;
  }
  return SQLITE_OK;
}

static int indexMovetoExactTreeHit(
  BtCursor *pCur, struct TableEntry *pTE, int nIdxField, int defaultRc,
  u8 *pEqSeen, const u8 *pSortKey, int nSortKey, int exactMutMapKey,
  int isDeleted, int *pRes, int *pDone
){
  int seekRes = 0;
  int rc;
  *pDone = 0;
  rc = prollyCursorSeekBlob(&pCur->pCur, pSortKey, nSortKey, &seekRes);
  if( rc!=SQLITE_OK ) return rc;
  /* Older empty-name catalogs stored payload fields after the primary key. */
  if( seekRes>0 && exactMutMapKey && pCur->isTableRoot
   && prollyCursorIsValid(&pCur->pCur) ){
    const u8 *pStored;
    int nStored;
    prollyCursorKey(&pCur->pCur,&pStored,&nStored);
    if( nStored>nSortKey && prollyBytesCmpFast(pStored,pSortKey,nSortKey)==0
     && sortKeyByteStartsField(pStored[nSortKey]) ){
      seekRes = 0;
      rc = cursorKeyDeletedInMaps(pCur, pTE, pStored, nStored, 1, &isDeleted);
      if( rc!=SQLITE_OK ) return rc;
    }
  }
  if( seekRes==0
   && pCur->pCur.eState==PROLLY_CURSOR_VALID
   && cursorIsExactFullKey(pCur, nIdxField, exactMutMapKey) ){
    if( !isDeleted ){
      *pRes = defaultRc;
      *pEqSeen = 1;
      pCur->eState = CURSOR_VALID;
      cacheCurrentTreePayloadInline(pCur);
      *pDone = 1;
    }
  }
  return SQLITE_OK;
}

/* Advance pCur->pCur in dir (+1/-1) past tombstones in a delete-only MutMap
** using O(1) hash lookups, without sorting the map. */
int prollyCursorSkipDeleteOnlyTree(BtCursor *pCur, int dir){
  ProllyMutMap *pMap = pCur->pMutMap;
  int rc;
  assert( pMap!=0 && pMap->nInserts==0 );
  while( prollyCursorIsValid(&pCur->pCur) ){
    const u8 *pK = 0;
    int nK = 0;
    ProllyMutMapEntry *e = 0;
    rc = prollyCursorCheckInterrupt(pCur);
    if( rc!=SQLITE_OK ) return rc;
    prollyCursorKey(&pCur->pCur, &pK, &nK);
    rc = prollyMutMapFindDeleteOnlyRc(pMap, pK, nK, 0, &e);
    if( rc!=SQLITE_OK ) return rc;
    if( !e || e->op!=PROLLY_EDIT_DELETE ) break;
    rc = advanceTreeCursor(pCur, dir);
    if( rc!=SQLITE_OK ) return rc;
  }
  return SQLITE_OK;
}

/* Smallest visible entry at or above the raw key, merged across the tree
** and the pending map; CURSOR_INVALID when there is none. */
static int seekMergedLowerBound(BtCursor *pCur, const u8 *pKey, int nKey){
  int rc, res = 0;
  cursorClearMergeStateInline(pCur);
  CLEAR_CACHED_PAYLOAD(pCur);
  rc = prollyCursorSeekBlob(&pCur->pCur, pKey, nKey, &res);
  if( rc!=SQLITE_OK ) return rc;
  if( res<0 && prollyCursorIsValid(&pCur->pCur) ){
    rc = prollyCursorNext(&pCur->pCur);
    if( rc!=SQLITE_OK ) return rc;
  }
  if( pCur->pMutMap && !prollyMutMapIsEmpty(pCur->pMutMap) ){
    if( pCur->pMutMap->nInserts==0 ){
      rc = prollyCursorSkipDeleteOnlyTree(pCur, 1);
      if( rc!=SQLITE_OK ) return rc;
      pCur->eState = prollyCursorIsValid(&pCur->pCur)
                   ? CURSOR_VALID : CURSOR_INVALID;
    }else{
      int idx = 0, found = 0;
      rc = prollyMutMapResolveSortedPos(pCur->pMutMap, pKey, nKey, 0,
                                        &idx, &found);
      if( rc!=SQLITE_OK ) return rc;
      pCur->mmActive = 1;
      pCur->mmIdx = idx;
      rc = mergeScan(pCur, 1, &res);
      if( rc!=SQLITE_OK ) return rc;
      pCur->eState = res==0 ? CURSOR_VALID : CURSOR_INVALID;
      /* A backward step from a pending landing re-seeks the tree below it. */
      pCur->mergeStepDir = 1;
    }
  }else{
    pCur->eState = prollyCursorIsValid(&pCur->pCur)
                 ? CURSOR_VALID : CURSOR_INVALID;
  }
  return SQLITE_OK;
}

int currentMergedKey(BtCursor *pCur, const u8 **ppKey, int *pnKey){
  if( pCur->mmActive
   && (pCur->mergeSrc==MERGE_SRC_MUT || pCur->mergeSrc==MERGE_SRC_BOTH) ){
    ProllyMutMapEntry *e = 0;
    int rc = currentMutMapEntry(pCur, &e);
    if( rc!=SQLITE_OK ) return rc;
    if( !e ) return SQLITE_NOTFOUND;
    *ppKey = e->pKey; *pnKey = e->nKey;
    return SQLITE_OK;
  }
  if( !prollyCursorIsValid(&pCur->pCur) ) return SQLITE_NOTFOUND;
  prollyCursorKey(&pCur->pCur, ppKey, pnKey);
  return SQLITE_OK;
}

/* Last visible entry below the raw bound (NULL bound = above everything).
** pEmpty: no entries at all. pNoneBelow: every entry is at or above the
** bound; the cursor is left on the first one. */
static int positionBeforeBound(
  BtCursor *pCur, const u8 *pBound, int nBound, int *pEmpty, int *pNoneBelow
){
  int rc, res = 0;
  *pEmpty = 0; *pNoneBelow = 0;
  if( pCur->pMutMap && !prollyMutMapIsEmpty(pCur->pMutMap)
   && pCur->pMutMap->nInserts==0 ){
    if( pCur->pMutMap->nNeedVerify>0 && pCur->pBtree->bHasDeferredVerify ){
      rc = doltliteBtreeVerifyCursorIdxDeletes(pCur);
      if( rc!=SQLITE_OK ) return rc;
    }
    cursorClearMergeStateInline(pCur);
    CLEAR_CACHED_PAYLOAD(pCur);
    if( pBound ){
      rc = prollyCursorSeekBlob(&pCur->pCur, pBound, nBound, &res);
      if( rc!=SQLITE_OK ) return rc;
      if( !prollyCursorIsValid(&pCur->pCur) ){
        *pEmpty = 1; pCur->eState = CURSOR_INVALID; return SQLITE_OK;
      }
      if( res>=0 && (rc = prollyCursorPrev(&pCur->pCur))!=SQLITE_OK ) return rc;
      rc = prollyCursorSkipDeleteOnlyTree(pCur, -1);
      if( rc!=SQLITE_OK ) return rc;
      if( prollyCursorIsValid(&pCur->pCur) ){
        pCur->eState = CURSOR_VALID; return SQLITE_OK;
      }
      *pNoneBelow = 1;
      rc = prollyCursorFirst(&pCur->pCur, &res);
      if( rc!=SQLITE_OK ) return rc;
      if( res==0 && (rc = prollyCursorSkipDeleteOnlyTree(pCur, 1))!=SQLITE_OK ) return rc;
    }else{
      rc = prollyCursorLast(&pCur->pCur, &res);
      if( rc!=SQLITE_OK ) return rc;
      if( res==0 && (rc = prollyCursorSkipDeleteOnlyTree(pCur, -1))!=SQLITE_OK ) return rc;
    }
    if( res==0 && prollyCursorIsValid(&pCur->pCur) ) pCur->eState = CURSOR_VALID;
    else{ *pEmpty = 1; pCur->eState = CURSOR_INVALID; }
    return SQLITE_OK;
  }
  if( pBound ){
    rc = seekMergedLowerBound(pCur, pBound, nBound);
    if( rc!=SQLITE_OK ) return rc;
    if( pCur->eState==CURSOR_VALID ){
      rc = prollyBtCursorPrevious(pCur, 0);
      if( rc==SQLITE_OK ) return SQLITE_OK;
      if( rc!=SQLITE_DONE ) return rc;
      *pNoneBelow = 1;
      rc = prollyBtCursorFirst(pCur, &res);
      if( rc==SQLITE_OK && res!=0 ) *pEmpty = 1;
      return rc;
    }
  }
  rc = prollyBtCursorLast(pCur, &res);
  if( rc==SQLITE_OK && res!=0 ) *pEmpty = 1;
  return rc;
}

/* SeekLE/SeekGT prefix seek: land on the last entry whose leading fields
** equal the seek key, so the caller never walks the matching run. Stock
** reaches that spot because default_rc<0 makes matches compare below the
** key inside the b-tree search; here the same position is the predecessor
** of the prefix's successor. An exact numeric prefix is also a byte prefix
** of the 18-byte inexact neighbours that sort right after its matches, so
** when the landing is one of those the bound moves to prefix plus the
** extension marker, which every neighbour starts with and no field does. */
static int indexMovetoPrefixLast(
  BtCursor *pCur, UnpackedRecord *pIdxKey, const u8 *pSortKey, int nSortKey,
  int nSeekKeyField, int *pRes
){
  u8 *pBound = 0;
  int nBound = 0;
  int rc;
  int pass;
  pIdxKey->eqSeen = 0;
  *pRes = -1;
  rc = sortKeyPrefixSuccessor(pSortKey, nSortKey, &pBound, &nBound);
  if( rc!=SQLITE_OK ) return rc;
  for(pass=0; pass<2; pass++){
    const u8 *pKey = 0;
    int nKey = 0;
    int empty = 0, noneBelow = 0;
    rc = positionBeforeBound(pCur, pBound, nBound, &empty, &noneBelow);
    sqlite3_free(pBound);
    pBound = 0;
    if( rc!=SQLITE_OK ) return rc;
    if( empty ){
      pCur->eState = CURSOR_INVALID;
      CLEAR_CACHED_SEEK_KEY(pCur);
      return SQLITE_OK;
    }
    if( noneBelow ){
      *pRes = 1;
      /* First() already cleared the seek key; do not re-arm it or IdxLE
      ** trusts a landing that is not <= the bound. */
      CLEAR_CACHED_SEEK_KEY(pCur);
      return SQLITE_OK;
    }
    rc = currentMergedKey(pCur, &pKey, &nKey);
    if( rc!=SQLITE_OK ) return rc;
    if( nKey<nSortKey || memcmp(pKey, pSortKey, nSortKey)!=0 ) break;
    if( nKey==nSortKey || sortKeyByteStartsField(pKey[nSortKey]) ){
      pIdxKey->eqSeen = 1;
      break;
    }
    if( pass==1 ) break;
    pBound = sqlite3_malloc(nSortKey+1);
    if( !pBound ) return SQLITE_NOMEM;
    memcpy(pBound, pSortKey, nSortKey);
    pBound[nSortKey] = SORTKEY_NUM_EXT;
    nBound = nSortKey+1;
  }
  /* First/Last/Previous cleared the cached seek key the following
  ** OP_IdxGT/IdxLT compares against; the buffer itself is untouched. */
  pCur->nSeekSortKey = nSortKey;
  pCur->nSeekKeyField = nSeekKeyField;
  if( cursorHasHintInline(pCur, BTREE_SEEK_EQ) ){
    pCur->nEqProbeSortKey = nSortKey;
    pCur->nEqProbeKeyField = (int)pIdxKey->nField;
  }
  return SQLITE_OK;
}

static int keyAboveLoadedRoot(BtCursor *pCur, const u8 *pKey, int nKey){
  ProllyCacheEntry *pRoot = pCur->pCur.aLevel[0].pEntry, *pBorrowed = 0;
  const u8 *pLast; int nLast, above = 0;
  if( prollyHashIsEmpty(&pCur->pCur.root) ) return 1;
  if( !pRoot || prollyHashCompare(&pCur->pCur.root, &pRoot->hash)!=0 ){
    if( !pCur->pCur.pCache ) return 0;
    pBorrowed = prollyCacheGet(pCur->pCur.pCache, &pCur->pCur.root);
    if( !pBorrowed ) return 0;
    pRoot = pBorrowed;
  }
  if( pRoot->node.nItems>0 ){
    prollyBtreeNodeKeyInline(&pRoot->node, pRoot->node.nItems-1, &pLast, &nLast);
    above = prollyKeyCmpFast(pKey, nKey, pLast, nLast)>0;
  }
  if( pBorrowed ) prollyCacheRelease(pCur->pCur.pCache, pBorrowed);
  return above;
}

static struct TableEntry *syncCursorRootAndMutMap(BtCursor *pCur){
  struct TableEntry *pTE;
  PROLLY_ASSERT_CURSOR_OWNED(pCur);
  pTE = cursorTableEntry(pCur);
  if( pTE ){ pCur->pCur.root = pTE->root; pCur->pMutMap = (ProllyMutMap*)pTE->pPending; }
  else{ pCur->pMutMap = 0; }
  return pTE;
}

static int indexMovetoPrepare(BtCursor *pCur, int bFlushScanDeletes, struct TableEntry **ppTE){
  struct TableEntry *pTE;
  if( pCur->eState==CURSOR_FAULT && pCur->bCatalogGone ) return doltliteBtreeCursorFaultCode(pCur);
  if( bFlushScanDeletes && pCur->pMutMap && pCur->pMutMap->nScanSkip>=64 ){
    int rc = flushScanDeletes(pCur);
    if( rc!=SQLITE_OK ) return rc;
  }
  if( pCur->pBtree ) pCur->pBtree->nSeek++;
  if( pCur->pBt ) prollyStatAdd(&pCur->pBt->stats, nSeek, 1);
  cursorClearMergeStateInline(pCur); CLEAR_CACHED_PAYLOAD(pCur);
  CLEAR_CACHED_SEEK_KEY(pCur); CLEAR_CACHED_COMPARE_KEY(pCur);
  pTE = syncCursorRootAndMutMap(pCur);
  if( ppTE ) *ppTE = pTE;
  return SQLITE_OK;
}

static int indexMovetoTryExactTree(
  BtCursor *pCur, struct TableEntry *pTE, int nIdxField, int defaultRc,
  u8 *pEqSeen, const u8 *pSortKey, int nSortKey, int exactMutMapKey,
  int isDeleted, int exactOnly, int bCheckAboveRoot, int *pRes, int *pDone
){
  int rc;
  *pDone = 0;
  if( exactOnly && (isDeleted
      || (bCheckAboveRoot && keyAboveLoadedRoot(pCur, pSortKey, nSortKey))) ){
    if( !isDeleted ) prollyRecordTableProbeMissBlob(pCur, pTE, pSortKey, nSortKey);
    pCur->eState = CURSOR_INVALID; *pRes = -1; *pDone = 1;
    return SQLITE_OK;
  }
  rc = indexMovetoExactTreeHit(
      pCur, pTE, nIdxField, defaultRc, pEqSeen, pSortKey, nSortKey,
      exactMutMapKey, isDeleted, pRes, pDone);
  if( rc!=SQLITE_OK || *pDone ){
    if( rc==SQLITE_OK && *pDone && *pRes==0 && !isDeleted && exactOnly ){
      prollyRecordTableSeekMissBlob(pCur, pTE, pSortKey, nSortKey);
    }
    return rc;
  }
  if( exactOnly ){
    if( !isDeleted ) prollyRecordTableProbeMissBlob(pCur, pTE, pSortKey, nSortKey);
    pCur->eState = CURSOR_INVALID; *pRes = -1; *pDone = 1;
  }
  return SQLITE_OK;
}

/* Clean-tree SeekGE/SeekLT/SeekEQ prefix seek fast path: after a single tree
** seek, check the landing slot inline without scanning, mutmap checks, or
** zero-value payload caching. Leaves *pDone=0 on past-end or rare mid-field
** numeric prefix landings so the caller falls through to leaf scan. */
static int indexMovetoCleanPrefixTree(
  BtCursor *pCur, UnpackedRecord *pIdxKey, const u8 *pSortKey, int nSortKey,
  int *pRes, int *pDone
){
  int seekRes = 0;
  int rc;
  *pDone = 0;
  rc = prollyCursorSeekBlob(&pCur->pCur, pSortKey, nSortKey, &seekRes);
  if( rc!=SQLITE_OK ) return rc;
  if( pCur->pCur.eState!=PROLLY_CURSOR_VALID ){
    pCur->eState = CURSOR_INVALID;
    *pRes = -1;
    *pDone = 1;
    return SQLITE_OK;
  }
  if( seekRes<0 ) return SQLITE_OK;
  if( seekRes==0 ){
    pIdxKey->eqSeen = 1;
    *pRes = pIdxKey->default_rc;
    pCur->eState = CURSOR_VALID;
    cacheCurrentTreePayloadInline(pCur);
    if( cursorHasHintInline(pCur, BTREE_SEEK_EQ) ) pCur->eqSeekMatch = 1;
    *pDone = 1;
    return SQLITE_OK;
  }
  {
    ProllyCursorLevel *pLevel = &pCur->pCur.aLevel[pCur->pCur.iLevel];
    const ProllyNode *pNode = &pLevel->pEntry->node;
    const u8 *pSK;
    int nSK;
    int bMatch;
    int bSeekEq;
    prollyBtreeNodeKeyInline(pNode, pLevel->idx, &pSK, &nSK);
    bMatch = (nSK>=nSortKey) && prollyBytesEqFast(pSK, pSortKey, nSortKey);
    if( nSK>nSortKey && !sortKeyByteStartsField(pSK[nSortKey]) && bMatch ){
      return SQLITE_OK;
    }
    bSeekEq = cursorHasHintInline(pCur, BTREE_SEEK_EQ);
    pIdxKey->eqSeen = (u8)bMatch;
    *pRes = bMatch ? pIdxKey->default_rc : 1;
    pCur->eState = CURSOR_VALID;
    if( bSeekEq ){
      pCur->eqSeekMatch = (i8)(bMatch ? 1 : -1);
    }
    if( !prollyNodeHasZeroValues(pNode) && (bMatch || !bSeekEq) ){
      cacheCurrentTreePayloadInline(pCur);
    }
    *pDone = 1;
    return SQLITE_OK;
  }
}

static int indexMovetoFindMutCandidate(
  BtCursor *pCur, struct TableEntry *pTE, UnpackedRecord *pIdxKey,
  const u8 *pSortKey, int nSortKey, int exactMutMapKey,
  int treeFound, int treeCmp, ProllyMutMapEntry **ppMutE,
  const u8 **ppMutKey, int *pnMutKey, int *pMutCmp,
  int *pMutEqSeen, int *pMutFromCursorMap, int *pMutFound
){
  ProllyMutMap *pPending = pTE ? (ProllyMutMap*)pTE->pPending : 0;
  int savedEqSeen;
  const u8 *pTreeKey = 0;
  int nTreeKey = 0;
  ProllyMutMapEntry *mutE = 0;
  int mutFromCursorMap = 0;
  int rc;
  if( !((pCur->pMutMap && pCur->pMutMap->nInserts>0)
      || (pPending && pPending!=pCur->pMutMap
          && pPending->nInserts>0))
   || (treeFound && treeCmp==0)
   || (pIdxKey->default_rc==0
       && cursorIsExactFullKey(pCur, (int)pIdxKey->nField, exactMutMapKey)) ){
    return SQLITE_OK;
  }
  savedEqSeen = pIdxKey->eqSeen;
  if( treeFound ) prollyCursorKey(&pCur->pCur, &pTreeKey, &nTreeKey);
  {
    u8 kiFlags = pCur->pKeyInfo ? cursorKeyInfoFlags(pCur) : 0;
    rc = findMatchingMutMapEntry((ProllyMutMap*)pCur->pMutMap,
                                 pCur->pKeyInfo,
                                 pIdxKey, pSortKey, nSortKey,
                                 exactMutMapKey, pCur->isTableRoot, kiFlags,
                                 pTreeKey, nTreeKey,
                                 &mutE, pMutCmp, pMutEqSeen);
    if( rc!=SQLITE_OK ) return rc;
    if( mutE ) mutFromCursorMap = 1;
    if( !mutE && pPending && pPending!=pCur->pMutMap ){
      rc = findMatchingMutMapEntry(pPending,
                                   pCur->pKeyInfo,
                                   pIdxKey, pSortKey, nSortKey,
                                   exactMutMapKey, pCur->isTableRoot, kiFlags,
                                   pTreeKey, nTreeKey,
                                   &mutE, pMutCmp, pMutEqSeen);
      if( rc!=SQLITE_OK ) return rc;
    }
  }
  if( mutE ){
    const u8 *pMutVal = mutE->pVal;
    int nMutVal = mutE->nVal;
    if( mutFromCursorMap && nMutVal==0 ){
      *pMutFound = 1;
    }else if( nMutVal==0 ){
      rc = recordFromSortKeyBufferColl(
          mutE->pKey, mutE->nKey, pCur->pKeyInfo,
          &pCur->pMovetoRec, &pCur->nMovetoRecAlloc, &nMutVal);
      if( rc!=SQLITE_OK ) return rc;
      pMutVal = pCur->pMovetoRec;
    }
    if( pMutVal ){
      *ppMutKey = pMutVal;
      *pnMutKey = nMutVal;
      *pMutFound = 1;
    }
  }
  pIdxKey->eqSeen = savedEqSeen;
  *ppMutE = mutE;
  *pMutFromCursorMap = mutFromCursorMap;
  return SQLITE_OK;
}

static int indexMovetoFallbackLast(BtCursor *pCur, int *pRes){
  int lastRes = 0, rc;
  if( cursorHasHintInline(pCur, BTREE_SEEK_EQ) ){
    pCur->eState = CURSOR_INVALID; *pRes = -1; return SQLITE_OK;
  }
  rc = prollyCursorLast(&pCur->pCur, &lastRes);
  if( rc!=SQLITE_OK ) return rc;
  if( pCur->pMutMap && !prollyMutMapIsEmpty(pCur->pMutMap) ){
    if( pCur->pMutMap->nInserts==0 ){
      if( lastRes==0 ){
        rc = prollyCursorSkipDeleteOnlyTree(pCur, -1);
        if( rc!=SQLITE_OK ) return rc;
        if( !prollyCursorIsValid(&pCur->pCur) ) lastRes = 1;
      }
    }else{
      pCur->mmActive = 1;
      rc = mergeLast(pCur, &lastRes);
      if( rc!=SQLITE_OK ) return rc;
    }
  }
  if( lastRes==0 ){
    pCur->eState = CURSOR_VALID; *pRes = -1;
    if( !pCur->mmActive || pCur->mergeSrc==MERGE_SRC_TREE ){
      cacheCurrentTreeStoredPayloadNonIntKey(pCur);
    }else if( pCur->mergeSrc==MERGE_SRC_MUT ){
      pCur->deferredTreeSeek = 1;
    }
  }else{
    pCur->eState = CURSOR_INVALID; *pRes = -1;
  }
  return SQLITE_OK;
}

/* Single-leaf clean-tree 1-col MEM_Int prefix seek fast path. */
static int indexMovetoSingleLeafInt1(BtCursor *pCur, UnpackedRecord *pIdxKey, int *pRes){
  struct TableEntry *pTE;
  ProllyCacheEntry *pLeaf;
  const ProllyNode *pNode;
  double d;
  u64 targetU64;
  int nItems, lo, hi, bMatch = 0, bSeekEq;
  if( pCur->eState==CURSOR_FAULT || pCur->isTableRoot
   || pIdxKey->nField!=1 || pIdxKey->default_rc<0
   || !pCur->pKeyInfo || pCur->pKeyInfo->nAllField<=1
   || pCur->pCachedKeyInfo!=pCur->pKeyInfo
   || (pCur->keyInfoFlags & CUR_KI_ALL_BINARY_ASC)==0
   || (pIdxKey->aMem[0].flags
       & (MEM_Int|MEM_Null|MEM_Real|MEM_IntReal|MEM_Blob|MEM_Zero))!=MEM_Int
   || pIdxKey->aMem[0].u.i<=-9007199254740992LL
   || pIdxKey->aMem[0].u.i>=9007199254740992LL
   || pCur->pCur.iLevel!=0
   || (pLeaf = pCur->pCur.aLevel[0].pEntry)==0
   || pLeaf->node.level!=0 || pLeaf->node.nItems<=0
   || !prollyNodeHasZeroValues(&pLeaf->node)
   || !pCur->pSeekSortKey || pCur->nSeekSortKeyAlloc<9 ){
    return 0;
  }
  PROLLY_ASSERT_CURSOR_OWNED(pCur);
  pTE = cursorTableEntry(pCur);
  if( !pTE || (pCur->pMutMap && !prollyMutMapIsEmpty(pCur->pMutMap))
   || (pTE->pPending && !prollyMutMapIsEmpty((ProllyMutMap*)pTE->pPending))
   || prollyHashCompare(&pTE->root, &pLeaf->hash)!=0 ){
    return 0;
  }
  d = (double)pIdxKey->aMem[0].u.i;
  memcpy(&targetU64, &d, 8);
  targetU64 = (targetU64 & ((u64)1 << 63)) ? ~targetU64 : (targetU64 ^ ((u64)1 << 63));
  pNode = &pLeaf->node; nItems = pNode->nItems; lo = 0; hi = nItems;
  if( (pNode->auxFlags & PROLLY_NODE_AUX_FIRST_BYTE)!=0
   && pNode->firstKeyByte==SORTKEY_NUM && pNode->minKeyLen>=9 ){
    const u8 *pKeyData = pNode->pKeyData;
    if( pNode->fixedKeyLen>=9 ){
      size_t fixedLen = (size_t)pNode->fixedKeyLen;
      while( lo<hi ){
        int mid = lo + ((hi - lo) >> 1);
        if( prollyLoadBE64(pKeyData + (size_t)mid * fixedLen + 1)<targetU64 ) lo = mid + 1;
        else hi = mid;
      }
      if( lo<nItems ){
        const u8 *pSK = pKeyData + (size_t)lo * fixedLen;
        bMatch = (prollyLoadBE64(pSK + 1)==targetU64);
        assert( !bMatch || fixedLen==9 || sortKeyByteStartsField(pSK[9]) );
      }
    }else{
      const u8 *pKeyOff = pNode->pKeyOff; const int ow = PROLLY_OFFW(pNode->flags);
      while( lo<hi ){
        int mid = lo + ((hi - lo) >> 1);
        if( prollyLoadBE64(pKeyData + prollyNodeOffset(pKeyOff, mid, ow) + 1)<targetU64 ) lo = mid + 1;
        else hi = mid;
      }
      if( lo<nItems ){
        const u8 *pSK = pKeyData + prollyNodeOffset(pKeyOff, lo, ow);
        bMatch = (prollyLoadBE64(pSK + 1)==targetU64);
#ifdef SQLITE_DEBUG
        {
          int nSK = (int)(prollyNodeOffset(pKeyOff, lo+1, ow) - prollyNodeOffset(pKeyOff, lo, ow));
          assert( !bMatch || nSK==9 || sortKeyByteStartsField(pSK[9]) );
        }
#endif
      }
    }
  }else{
    while( lo<hi ){
      int mid = lo + ((hi - lo) >> 1);
      const u8 *pSK; int nSK;
      prollyBtreeNodeKeyInline(pNode, mid, &pSK, &nSK);
      if( nSK>=9 ){
        if( pSK[0]<SORTKEY_NUM
         || (pSK[0]==SORTKEY_NUM && prollyLoadBE64(pSK + 1)<targetU64) ) lo = mid + 1;
        else hi = mid;
      }else if( nSK==0 || pSK[0]<SORTKEY_NUM ) lo = mid + 1;
      else hi = mid;
    }
    if( lo<nItems ){
      const u8 *pSK; int nSK;
      prollyBtreeNodeKeyInline(pNode, lo, &pSK, &nSK);
      bMatch = (nSK>=9 && pSK[0]==SORTKEY_NUM && prollyLoadBE64(pSK + 1)==targetU64);
      assert( !bMatch || nSK==9 || sortKeyByteStartsField(pSK[9]) );
    }
  }
  if( pCur->pBtree ) pCur->pBtree->nSeek++;
  if( pCur->pBt ) prollyStatAdd(&pCur->pBt->stats, nSeek, 1);
  cursorClearMergeStateInline(pCur);
  if( pCur->cachedPayloadOwned || pCur->pCachedFrom ){ CLEAR_CACHED_PAYLOAD(pCur); }
  else { pCur->pCachedPayload = 0; pCur->nCachedPayload = 0; }
  pCur->nCompareSortKey = 0; pCur->nCompareKeyField = 0;
  pCur->compareKeyInBuf = 0; pCur->eqSeekMatch = 0;
  pCur->pCur.root = pTE->root;
  pCur->pMutMap = (ProllyMutMap*)pTE->pPending;
  pCur->pSeekSortKey[0] = SORTKEY_NUM;
  sortKeyStoreBE64(pCur->pSeekSortKey + 1, targetU64);
  pCur->nSeekSortKey = 9; pCur->nSeekKeyField = 1;
  bSeekEq = cursorHasHintInline(pCur, BTREE_SEEK_EQ);
  pCur->nEqProbeSortKey = bSeekEq ? 9 : 0;
  pCur->nEqProbeKeyField = bSeekEq ? 1 : 0;
  pCur->pCur.nAdvance = 0; pCur->pCur.bLargeScan = 0;
  pCur->pCur.bDropScan = 0; pCur->pCur.bScanFromStart = 0;
  pCur->pCur.nFarSeek = 0;
  pCur->pCur.eState = PROLLY_CURSOR_VALID;
  pCur->eState = CURSOR_VALID;
  if( lo>=nItems ){
    pCur->pCur.aLevel[0].idx = nItems - 1;
    pIdxKey->eqSeen = 0; *pRes = -1;
    return 1;
  }
  pCur->pCur.aLevel[0].idx = lo;
  pIdxKey->eqSeen = (u8)bMatch;
  *pRes = bMatch ? pIdxKey->default_rc : 1;
  if( bSeekEq ) pCur->eqSeekMatch = (i8)(bMatch ? 1 : -1);
  return 1;
}

static int prollyIndexMoveto(BtCursor *pCur, UnpackedRecord *pIdxKey, int *pRes, int exactOnly){
  struct TableEntry *pTE = 0;
  int rc, done = 0;
  assert( !pCur->curIntKey );
  if( indexMovetoSingleLeafInt1(pCur, pIdxKey, pRes) ) return SQLITE_OK;
  rc = indexMovetoPrepare(pCur, 1, &pTE);
  if( rc!=SQLITE_OK ) return rc;
  {
    int treeFound = 0, mutFound = 0, mutEqSeen = 0, treeEqSeen = 0;
    int treeCmp = 0, mutCmp = 0;
    const u8 *mutKey = 0;
    int mutNKey = 0;
    ProllyMutMapEntry *mutE = 0;
    int mutFromCursorMap = 0;
    int exactMutMapKey = 0;
    int isDeleted = 0;
    u8 *pSortKey = 0;
    int nSortKey = 0;
    int nSeekKeyField = 0;
    rc = indexMovetoBuildSeekKey(
        pCur, pIdxKey, &nSeekKeyField, &nSortKey, &pSortKey, &exactMutMapKey);
    if( rc!=SQLITE_OK ) return rc;
    if( pCur->pKeyInfo && (cursorKeyInfoFlags(pCur)
        & (CUR_KI_HAS_UNSUPPORTED_COLL|CUR_KI_HAS_NOCASE))!=0 ){
      rc = indexMovetoCustomCollation(
          pCur, pTE, pIdxKey, nSeekKeyField, exactMutMapKey, pRes, &done);
      if( rc!=SQLITE_OK || done ) return rc;
    }
    if( nSeekKeyField>0 && nSeekKeyField==(int)pIdxKey->nField
     && pIdxKey->default_rc<0 ){
      return indexMovetoPrefixLast(
          pCur, pIdxKey, pSortKey, nSortKey, nSeekKeyField, pRes);
    }
    exactOnly = exactOnly && pIdxKey->default_rc==0
        && cursorIsExactFullKey(pCur, (int)pIdxKey->nField, exactMutMapKey);
    if( (!pCur->pMutMap || prollyMutMapIsEmpty(pCur->pMutMap))
     && (!pTE || !pTE->pPending
         || prollyMutMapIsEmpty((ProllyMutMap*)pTE->pPending)) ){
      if( !exactOnly
       && nSeekKeyField>0 && nSeekKeyField==(int)pIdxKey->nField
       && pIdxKey->default_rc>=0 ){
        rc = indexMovetoCleanPrefixTree(
            pCur, pIdxKey, pSortKey, nSortKey, pRes, &done);
        if( rc!=SQLITE_OK || done ) return rc;
      }else{
        rc = indexMovetoTryExactTree(
            pCur, pTE, (int)pIdxKey->nField, pIdxKey->default_rc,
            &pIdxKey->eqSeen, pSortKey, nSortKey,
            exactMutMapKey, 0, exactOnly, 1, pRes, &done);
        if( rc!=SQLITE_OK || done ) return rc;
      }
    }else{
      if( !exactOnly && pCur->pBtree->bHasDeferredVerify && (rc = doltliteBtreeVerifyCursorIdxDeletes(pCur))!=SQLITE_OK ) return rc;
      rc = indexMovetoExactMutMap(
          pCur, pTE, (int)pIdxKey->nField, pIdxKey->default_rc,
          &pIdxKey->eqSeen, pSortKey, nSortKey,
          exactMutMapKey,
          pRes, &done, &isDeleted);
      if( rc!=SQLITE_OK || done ) return rc;
      /* An equality seek never reads where a miss lands, and finding the next
      ** live row walks every key deleted after this one in the transaction. */
      if( cursorHasHintInline(pCur, BTREE_SEEK_EQ) ){
        rc = indexMovetoEqDeleted(pCur, pTE, pSortKey, nSortKey, nSeekKeyField,
                                  &isDeleted);
        if( rc!=SQLITE_OK ) return rc;
        if( isDeleted ){
          pCur->eState = CURSOR_INVALID;
          *pRes = -1;
          return SQLITE_OK;
        }
      }
      rc = indexMovetoTryExactTree(
          pCur, pTE, (int)pIdxKey->nField, pIdxKey->default_rc,
          &pIdxKey->eqSeen, pSortKey, nSortKey,
          exactMutMapKey, isDeleted, exactOnly, 1, pRes, &done);
      if( rc!=SQLITE_OK || done ) return rc;
    }
    /* Do not swallow a failed tree seek as "not found". */
    rc = indexMovetoScanTreeLeaf(
        pCur, pIdxKey, pSortKey, nSortKey, nSeekKeyField,
        &treeFound, &treeCmp, &treeEqSeen);
    if( rc!=SQLITE_OK ) return rc;
    rc = indexMovetoFindMutCandidate(
        pCur, pTE, pIdxKey, pSortKey, nSortKey, exactMutMapKey,
        treeFound, treeCmp, &mutE, &mutKey, &mutNKey,
        &mutCmp, &mutEqSeen, &mutFromCursorMap, &mutFound);
    if( rc!=SQLITE_OK ) return rc;
    if( mutFound ){
      int useMut = !treeFound;
      if( treeFound ){
        const u8 *pTreeKey = 0;
        int nTreeKey = 0;
        prollyCursorKey(&pCur->pCur, &pTreeKey, &nTreeKey);
        if( prollyKeyCmpFast(pTreeKey, nTreeKey, mutE->pKey, mutE->nKey) > 0 ){
          useMut = 1;
        }
      }
      if( useMut ){
        if( mutFromCursorMap ){
          setCursorToMutMapEntryPhys(
              pCur, (int)(mutE - pCur->pMutMap->aEntries));
          pCur->deferredTreeSeek = 1;
        }else{
          rc = cacheCursorPayloadCopy(pCur, mutKey, mutNKey);
          if( rc!=SQLITE_OK ){
            return rc;
          }
          pCur->eState = CURSOR_VALID;
        }
        *pRes = mutCmp;
        if( mutEqSeen ) pIdxKey->eqSeen = 1;
        assert( pIdxKey->default_rc>=0 || mutCmp!=-1 || pIdxKey->eqSeen );
        return SQLITE_OK;
      }
    }
    if( treeFound ){
      *pRes = treeCmp;
      if( treeEqSeen ) pIdxKey->eqSeen = 1;
      assert( pIdxKey->default_rc>=0 || treeCmp!=-1 || pIdxKey->eqSeen );
      if( !treeEqSeen && !pIdxKey->eqSeen
       && (cursorHasHintInline(pCur, BTREE_SEEK_EQ)
           || (pIdxKey->default_rc==0 && pCur->pKeyInfo
               && pIdxKey->nField < pCur->pKeyInfo->nAllField)) ){
        pCur->eState = CURSOR_INVALID;
        return SQLITE_OK;
      }
      /* Prefix seek may land on a tree row overwritten this txn. */
      if( pCur->pMutMap && pCur->pMutMap->nInserts>0 ){
        const u8 *pTreeKey = 0;
        int nTreeKey = 0;
        ProllyMutMapEntry *mmE = 0;
        prollyCursorKey(&pCur->pCur, &pTreeKey, &nTreeKey);
        rc = prollyMutMapFindRc(pCur->pMutMap, pTreeKey, nTreeKey, 0, &mmE);
        if( rc!=SQLITE_OK ) return rc;
        if( mmE && mmE->op==PROLLY_EDIT_INSERT ){
          setCursorToMutMapEntryPhys(
              pCur, (int)(mmE - pCur->pMutMap->aEntries));
          pCur->deferredTreeSeek = 1;
          return SQLITE_OK;
        }
      }
      pCur->eState = CURSOR_VALID;
      cacheCurrentTreeStoredPayloadNonIntKey(pCur);
      return SQLITE_OK;
    }
  }
  if( pIdxKey->default_rc==0 && pCur->pKeyInfo
   && pIdxKey->nField < pCur->pKeyInfo->nAllField ){
    pCur->eState = CURSOR_INVALID;
    *pRes = -1;
    return SQLITE_OK;
  }
  return indexMovetoFallbackLast(pCur, pRes);
}
/* Exact full-primary-key seek on a table root from its stored key bytes:
** the exact-match half of prollyIndexMoveto, without an unpacked record. */
int prollyIndexMovetoExactSortKey(
  BtCursor *pCur,
  const u8 *pKey,
  int nKey,
  int *pRes
){
  struct TableEntry *pTE = 0;
  int nAll = pCur->pKeyInfo->nAllField;
  int nPk = pCur->pKeyInfo->nKeyField;
  int done = 0;
  int isDeleted = 0;
  u8 eqSeen = 0;
  const u8 *pSeekKey = pKey;
  int rc;
  rc = indexMovetoPrepare(pCur, 0, &pTE);
  if( rc!=SQLITE_OK ) return rc;
  if( !pCur->isTableRoot
   || (pCur->curFlags & BTCF_WriteFlag)!=0
   || cursorHasHintInline(pCur, BTREE_SEEK_EQ) ){
    if( (pCur->pSeekSortKey==0 || pCur->pSeekSortKey==pCur->aSeekSortKey)
     && nKey<=(int)sizeof(pCur->aSeekSortKey) ){
      pCur->pSeekSortKey = pCur->aSeekSortKey;
      pCur->nSeekSortKeyAlloc = sizeof(pCur->aSeekSortKey);
    }else{
      if( pCur->pSeekSortKey==pCur->aSeekSortKey ){
        pCur->pSeekSortKey = 0;
        pCur->nSeekSortKeyAlloc = 0;
      }
      if( pCur->nSeekSortKeyAlloc<nKey ){
        u8 *pNew = sqlite3_realloc64(pCur->pSeekSortKey, (u64)nKey);
        if( !pNew ) return SQLITE_NOMEM;
        pCur->pSeekSortKey = pNew;
        pCur->nSeekSortKeyAlloc = nKey;
      }
    }
    memcpy(pCur->pSeekSortKey, pKey, nKey);
    pCur->nSeekSortKey = nKey;
    pCur->nSeekKeyField = nPk<nAll ? nPk : 0;
    if( cursorHasHintInline(pCur, BTREE_SEEK_EQ) ){
      pCur->nEqProbeSortKey = nKey;
      pCur->nEqProbeKeyField = nPk;
    }
    pSeekKey = pCur->pSeekSortKey;
  }
  if( (pCur->pMutMap && !prollyMutMapIsEmpty(pCur->pMutMap))
   || (pTE && pTE->pPending
       && !prollyMutMapIsEmpty((ProllyMutMap*)pTE->pPending)) ){
    rc = indexMovetoExactMutMap(pCur, pTE, nAll, 0, &eqSeen, pSeekKey, nKey,
                                1, pRes, &done, &isDeleted);
    if( rc!=SQLITE_OK || done ) return rc;
  }
  return indexMovetoTryExactTree(pCur, pTE, nAll, 0, &eqSeen, pSeekKey, nKey,
                                 1, isDeleted, 1, 0, pRes, &done);
}

int prollyBtCursorIndexMoveto(BtCursor *pCur, UnpackedRecord *pIdxKey, int *pRes){
  return prollyIndexMoveto(pCur, pIdxKey, pRes, 0);
}
int sqlite3BtreeProllyIndexMovetoExact(BtCursor *pCur, UnpackedRecord *pIdxKey, int *pRes){
  if( pCur && pCur->pCurOps==&prollyCursorOps ){
    return cursorSeekReadResult(pCur->pBtree, prollyIndexMoveto(pCur, pIdxKey, pRes, 1));
  }
  return sqlite3BtreeIndexMoveto(pCur, pIdxKey, pRes);
}
int sqlite3BtreeIndexMoveto(BtCursor *pCur, UnpackedRecord *pIdxKey, int *pRes){
  if( !pCur ) return SQLITE_OK;
  if( pCur->pCurOps==&prollyCursorOps ){
    return cursorSeekReadResult(pCur->pBtree, prollyIndexMoveto(pCur, pIdxKey, pRes, 0));
  }
  return cursorSeekReadResult(pCur->pBtree, pCur->pCurOps->xIndexMoveto(pCur, pIdxKey, pRes));
}
int cachedSeekKeyMatchesCurrent(BtCursor *pCur){
  const u8 *pKey = 0; int nKey = 0;
  if( !pCur || pCur->curIntKey || pCur->nSeekSortKey<=0 || pCur->nSeekKeyField!=0 ) return 0;
  if( currentMergedKey(pCur, &pKey, &nKey)!=SQLITE_OK ) return 0;
  return pKey && nKey==pCur->nSeekSortKey && prollyBytesCmpFast(pKey, pCur->pSeekSortKey, nKey)==0;
}

/* First visible entry at or above pKey. *pExact is 1 when that key matches. */
int prollyBtCursorSeekMergedAtOrAfter(BtCursor *pCur, const u8 *pKey, int nKey, int *pExact){
  const u8 *pLand = 0; int nLand = 0, rc;
  if( pCur->eState==CURSOR_FAULT && pCur->bCatalogGone ) return doltliteBtreeCursorFaultCode(pCur);
  if( pExact ) *pExact = 0;
  syncCursorRootAndMutMap(pCur);
  rc = seekMergedLowerBound(pCur, pKey, nKey);
  if( rc!=SQLITE_OK || pCur->eState!=CURSOR_VALID ) return rc;
  rc = currentMergedKey(pCur, &pLand, &nLand);
  if( rc!=SQLITE_OK ) return rc;
  if( pExact && nLand==nKey && prollyBytesCmpFast(pLand, pKey, nKey)==0 ) *pExact = 1;
  return SQLITE_OK;
}

#endif
