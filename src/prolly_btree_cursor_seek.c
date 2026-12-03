#ifdef DOLTLITE_PROLLY

#include "prolly_btree_int.h"

int keyInfoHasUnsupportedCollation(
  const KeyInfo *pKeyInfo,
  int nField
){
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

int unpackedRecordHasNocaseNul(
  const KeyInfo *pKeyInfo,
  const UnpackedRecord *pIdxKey
){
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
int prollyBtCursorTableMoveto(
  BtCursor *pCur,
  i64 intKey,
  int bias,
  int *pRes
){
  int rc;
  struct TableEntry *pTE;
  int rootIsEmpty;
  int canUseAppendSeekFloor;
  (void)bias;

  assert( pCur->curIntKey );

  if( pCur->eState==CURSOR_FAULT && pCur->bCatalogGone ) return doltliteBtreeCursorFaultCode(pCur);
  rc = flushScanDeletes(pCur);
  if( rc!=SQLITE_OK ) return rc;
  pCur->nSeek++;
  if( pCur->pBtree ) pCur->pBtree->nSeek++;
  if( pCur->pBt ) prollyStatAdd(&pCur->pBt->stats, nSeek, 1);
  clearMergeCursorState(pCur);
  CLEAR_CACHED_PAYLOAD(pCur);
  CLEAR_CACHED_SEEK_KEY(pCur);
  CLEAR_CACHED_COMPARE_KEY(pCur);
  pCur->curFlags &= ~BTCF_DeleteKey;

  pTE = findTable(pCur->pBtree, pCur->pgnoRoot);
  if( pTE && pTE->pPending && pCur->pMutMap!=(ProllyMutMap*)pTE->pPending ){
    pCur->pMutMap = (ProllyMutMap*)pTE->pPending;
  }
  canUseAppendSeekFloor = pCur->pBtree
    && pCur->pBtree->db
    && !pCur->pBtree->db->autoCommit
    && pCur->pBtree->db->pSavepoint==0;
  rootIsEmpty = pTE
    ? prollyHashIsEmpty(&pTE->root)
    : prollyHashIsEmpty(&pCur->pCur.root);
  if( pCur->pMutMap && !prollyMutMapIsEmpty(pCur->pMutMap) ){
    ProllyMutMapEntry *pEntry = 0;
    if( rootIsEmpty
     && pCur->pMutMap->isIntKey
     && pCur->pMutMap->appendSorted
     && intKey > prollyMutMapEntryIntKey(
                  &pCur->pMutMap->aEntries[pCur->pMutMap->nEntries-1])
    ){
      goto table_moveto_deferred_miss;
    }
    if( canUseAppendSeekFloor
     && pTE
     && pTE->appendSeekFloorValid
     && prollyHashCompare(&pTE->root, &pTE->appendSeekRoot)==0
     && pCur->pMutMap->isIntKey
     && pCur->pMutMap->appendSorted
     && intKey >= pTE->appendSeekFloor
     && intKey > prollyMutMapEntryIntKey(
                  &pCur->pMutMap->aEntries[pCur->pMutMap->nEntries-1])
    ){
      goto table_moveto_deferred_miss;
    }
    rc = prollyMutMapFindRc(pCur->pMutMap, 0, 0, intKey, &pEntry);
    if( rc!=SQLITE_OK ) return rc;
    if( !pEntry ){
      pCur->mmExactMiss = 1;
      pCur->mmMissGeneration = pCur->pMutMap->generation;
      pCur->mmMissIntKey = intKey;
    }
    if( pEntry && pEntry->op==PROLLY_EDIT_INSERT ){
      *pRes = 0;
      setCursorToMutMapEntryPhys(pCur, (int)(pEntry - pCur->pMutMap->aEntries));
      pCur->deferredTreeSeek = 1;
      return SQLITE_OK;
    }

    /* Delete-masked or absent: try a live tree hit first. */
    if( !pEntry ){
      refreshCursorRoot(pCur);
      if( !prollyHashIsEmpty(&pCur->pCur.root) ){
        int res = 0;
        rc = prollyCursorSeekInt(&pCur->pCur, intKey, &res);
        if( rc!=SQLITE_OK ) return rc;
        if( res==0 ){
          *pRes = 0;
          pCur->eState = CURSOR_VALID;
          pCur->curFlags |= BTCF_ValidNKey;
          pCur->cachedIntKey = intKey;
          CLEAR_CACHED_PAYLOAD(pCur);
          cacheCurrentTreePayloadIfIntKey(pCur);
          return SQLITE_OK;
        }
        if( res<0 && canUseAppendSeekFloor && pTE ){
          if( !pTE->appendSeekFloorValid
           || prollyHashCompare(&pTE->root, &pTE->appendSeekRoot)!=0
           || intKey < pTE->appendSeekFloor
          ){
            pTE->appendSeekFloor = intKey;
          }
          pTE->appendSeekRoot = pTE->root;
          pTE->appendSeekFloorValid = 1;
        }
      }
    }

    /* Defer merged repositioning. res must be -1: VDBE reads res>0 with no
    ** Eof check, which a deferred miss cannot honor. */
table_moveto_deferred_miss:
    pCur->deferredMergedSeek = 1;
    pCur->mmActive = 1;
    pCur->cachedIntKey = intKey;
    pCur->curFlags &= ~BTCF_ValidNKey;
    pCur->eState = CURSOR_VALID;
    *pRes = -1;
    return SQLITE_OK;
  }

  if( rootIsEmpty ){
    refreshCursorRoot(pCur);
    rootIsEmpty = prollyHashIsEmpty(&pCur->pCur.root);
  }
  if( rootIsEmpty ){
    *pRes = -1;  /* stock empty-table contract */
    pCur->eState = CURSOR_INVALID;
    return SQLITE_OK;
  }

  refreshCursorRoot(pCur);

  rc = prollyCursorSeekInt(&pCur->pCur, intKey, pRes);
  if( rc==SQLITE_OK ){
    if( *pRes==0 ){
      pCur->eState = CURSOR_VALID;
      pCur->curFlags |= BTCF_ValidNKey;
      pCur->cachedIntKey = intKey;
      CLEAR_CACHED_PAYLOAD(pCur);
      cacheCurrentTreePayloadIfIntKey(pCur);
    } else if( pCur->pCur.eState==PROLLY_CURSOR_VALID ){
      if( *pRes<0 && canUseAppendSeekFloor ){
        if( pTE ){
          if( !pTE->appendSeekFloorValid
           || prollyHashCompare(&pTE->root, &pTE->appendSeekRoot)!=0
           || intKey < pTE->appendSeekFloor
          ){
            pTE->appendSeekFloor = intKey;
          }
          pTE->appendSeekRoot = pTE->root;
          pTE->appendSeekFloorValid = 1;
        }
      }
      pCur->eState = CURSOR_VALID;
      pCur->curFlags &= ~BTCF_ValidNKey;
      cacheCurrentTreePayloadIfIntKey(pCur);
    } else {
      pCur->eState = CURSOR_INVALID;
    }
  }
  return rc;
}
int sqlite3BtreeTableMoveto(
  BtCursor *pCur,
  i64 intKey,
  int bias,
  int *pRes
){
  if( !pCur ) return SQLITE_OK;
  return btreeReadResult(pCur->pBtree,
      pCur->pCurOps->xTableMoveto(pCur, intKey, bias, pRes));
}
static int findMatchingMutMapEntry(
  ProllyMutMap *pMap,
  KeyInfo *pKeyInfo,
  UnpackedRecord *pIdxKey,
  const u8 *pSortKey,
  int nSortKey,
  int bExactKey,
  const u8 *pTreeKey,
  int nTreeKey,
  ProllyMutMapEntry **ppMatch,
  int *pCmp,
  int *pEqSeen
){
  int rc = SQLITE_OK;
  int cmp = 0;
  ProllyMutMapEntry *pMatch = 0;
  u8 *pRecBuf = 0;
  int nRecBufAlloc = 0;
  int lo = 0, found = 0;

  *ppMatch = 0;
  *pCmp = 0;
  *pEqSeen = 0;
  if( !pMap || prollyMutMapIsEmpty(pMap) ){
    return SQLITE_OK;
  }

  if( pIdxKey->default_rc==0
   && (bExactKey
       || (pKeyInfo && pIdxKey->nField >= pKeyInfo->nAllField)) ){
    ProllyMutMapEntry *pEntry = 0;
    rc = prollyMutMapFindRc(pMap, pSortKey, nSortKey, 0, &pEntry);
    if( rc!=SQLITE_OK ) return rc;
    if( pEntry && pEntry->op==PROLLY_EDIT_INSERT ){
      *ppMatch = pEntry;
      *pEqSeen = 1;
    }
    return SQLITE_OK;
  }

  rc = prollyMutMapResolveSortedPos(pMap, pSortKey, nSortKey, 0,
                                    &lo, &found);

  while( rc==SQLITE_OK && lo < pMap->nEntries ){
    ProllyMutMapEntry *pEntry;
    const u8 *pRec;
    int nRec;
    int cmpLen;
    int prefixCmp;

    rc = prollyMutMapEntryAt(pMap, lo, &pEntry);
    if( rc!=SQLITE_OK ) break;
    if( pTreeKey ){
      int nCmp = pEntry->nKey < nTreeKey ? pEntry->nKey : nTreeKey;
      int treeCmp = memcmp(pEntry->pKey, pTreeKey, nCmp);
      if( treeCmp>0 || (treeCmp==0 && pEntry->nKey>nTreeKey) ) break;
    }
    pRec = pEntry->pVal;
    nRec = pEntry->nVal;
    if( pEntry->op!=PROLLY_EDIT_INSERT ){ pMap->nScanSkip++; lo++; continue; }

    if( pMap->isIntKey ){
      lo++;
      continue;
    }
    cmpLen = pEntry->nKey < nSortKey ? pEntry->nKey : nSortKey;
    prefixCmp = memcmp(pEntry->pKey, pSortKey, cmpLen);
    if( prefixCmp>0 ){
      /* First pending row above the key: a landing, not an equality. */
      pMatch = pEntry;
      cmp = 1;
      break;
    }
    if( prefixCmp==0 && pEntry->nKey < nSortKey ){
      break;
    }
    if( nRec==0 ){
      rc = recordFromSortKeyBufferColl(pEntry->pKey, pEntry->nKey,
                                    pKeyInfo,
                                    &pRecBuf, &nRecBufAlloc, &nRec);
      if( rc!=SQLITE_OK ) break;
      pRec = pRecBuf;
    }
    pIdxKey->eqSeen = 0;
    cmp = sqlite3VdbeRecordCompare(nRec, pRec, pIdxKey);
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
  BtCursor *pCur,
  ProllyMutMap *pMap,
  UnpackedRecord *pIdxKey,
  int dir,
  ProllyMutMapEntry **ppMatch,
  int *pCmp
){
  int i;
  int rc = SQLITE_OK;
  u8 *pRecBuf = 0;
  int nRecBufAlloc = 0;

  *ppMatch = 0;
  *pCmp = 0;
  if( !pMap || prollyMutMapIsEmpty(pMap) || pMap->isIntKey ){
    return SQLITE_OK;
  }

  rc = prollyMutMapEnsureOrder(pMap);
  if( rc!=SQLITE_OK ) return rc;

  for(i = (dir<0 ? pMap->nEntries-1 : 0);
      i>=0 && i<pMap->nEntries;
      i += dir){
    ProllyMutMapEntry *pEntry = 0;
    const u8 *pRec;
    int nRec;
    int cmp;

    rc = orderedMutMapEntryAt(pMap, i, &pEntry);
    if( rc!=SQLITE_OK ) break;
    pRec = pEntry->pVal;
    nRec = pEntry->nVal;
    if( pEntry->op!=PROLLY_EDIT_INSERT ){
      pMap->nScanSkip++;
      continue;
    }
    if( nRec==0 ){
      rc = recordFromSortKeyBufferColl(pEntry->pKey, pEntry->nKey,
                                    pCur->pKeyInfo,
                                    &pRecBuf, &nRecBufAlloc, &nRec);
      if( rc!=SQLITE_OK ) break;
      pRec = pRecBuf;
    }
    pIdxKey->eqSeen = 0;
    cmp = sqlite3VdbeRecordCompare(nRec, pRec, pIdxKey);
    if( cmp==0 || pIdxKey->eqSeen ){
      *ppMatch = pEntry;
      *pCmp = cmp;
      break;
    }
  }

  sqlite3_free(pRecBuf);
  return rc;
}

static int scanTreeForCustomCollation(
  BtCursor *pCur,
  UnpackedRecord *pIdxKey,
  int dir,
  int *pFound,
  int *pCmp
){
  int rc;
  int res = 0;
  u8 *pRecBuf = pCur->pMovetoRec;
  int nRecBufAlloc = pCur->nMovetoRecAlloc;

  *pFound = 0;
  *pCmp = 0;
  rc = dir<0 ? prollyCursorLast(&pCur->pCur, &res)
             : prollyCursorFirst(&pCur->pCur, &res);
  while( rc==SQLITE_OK && res==0 && prollyCursorIsValid(&pCur->pCur) ){
    const u8 *pKey = 0;
    int nKey = 0;
    const u8 *pRec = 0;
    int nRec = 0;
    int cmp;
    int isShadowed = 0;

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
      rc = prollyLoadNode(pCur->pCur.pStore, pCur->pCur.pCache,
                          &pLevel->pEntry->hash, &pFull);
      if( rc!=SQLITE_OK ) break;
      prollyNodeValue(&pFull->node, pLevel->idx, &pRec, &nRec);
      if( nRec==0 ){
        rc = recordFromSortKeyBufferColl(pKey, nKey, pCur->pKeyInfo,
                                         &pRecBuf, &nRecBufAlloc, &nRec);
        if( rc!=SQLITE_OK ){
          prollyCacheRelease(pCur->pCur.pCache, pFull);
          break;
        }
        pRec = pRecBuf;
      }
      pIdxKey->eqSeen = 0;
      cmp = sqlite3VdbeRecordCompare(nRec, pRec, pIdxKey);
      prollyCacheRelease(pCur->pCur.pCache, pFull);
      if( cmp==0 || pIdxKey->eqSeen ){
        *pFound = 1;
        *pCmp = cmp;
        break;
      }
    }
    rc = dir<0 ? prollyCursorPrev(&pCur->pCur)
               : prollyCursorNext(&pCur->pCur);
  }

  pCur->pMovetoRec = pRecBuf;
  pCur->nMovetoRecAlloc = nRecBufAlloc;
  return rc;
}

static int indexMovetoBuildSeekKey(
  BtCursor *pCur,
  UnpackedRecord *pIdxKey,
  int *pnSeekKeyField,
  int *pnSortKey,
  u8 **ppSortKey,
  int *pExactMutMapKey
){
  int nSeekKeyField = 0;
  int nSortKey = 0;
  int nSerKey = 0;
  int rc;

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
  if( unpackedRecordCanUseIntSortKey(
          pCur, pIdxKey,
          nSeekKeyField>0 ? nSeekKeyField : (int)pIdxKey->nField) ){
    int nIntField = nSeekKeyField>0
      ? nSeekKeyField : (int)pIdxKey->nField;
    if( pCur->pSeekSortKey==0
     && nIntField <= (int)sizeof(pCur->aSeekSortKey)/18 ){
      pCur->pSeekSortKey = pCur->aSeekSortKey;
      pCur->nSeekSortKeyAlloc = sizeof(pCur->aSeekSortKey);
    }else if( pCur->pSeekSortKey==pCur->aSeekSortKey
           && nIntField > (int)sizeof(pCur->aSeekSortKey)/18 ){
      pCur->pSeekSortKey = 0;
      pCur->nSeekSortKeyAlloc = 0;
    }
    rc = sortKeyFromUnpackedIntRecordBuffer(
        pIdxKey, nIntField,
        &pCur->pSeekSortKey, &pCur->nSeekSortKeyAlloc, &nSortKey);
  }else{
    if( pCur->pSeekSortKey==pCur->aSeekSortKey ){
      pCur->pSeekSortKey = 0;
      pCur->nSeekSortKeyAlloc = 0;
    }
    rc = sortKeyFromMemPrefixCollBuffer(
        pIdxKey->aMem, (int)pIdxKey->nField, nSeekKeyField,
        pCur->pKeyInfo,
        &pCur->pSeekSortKey, &pCur->nSeekSortKeyAlloc, &nSortKey);
    if( rc==SQLITE_NOTFOUND ){
      rc = serializeUnpackedRecordBuffer(
          pIdxKey, &pCur->pSeekRecord, &pCur->nSeekRecordAlloc, &nSerKey);
      if( rc!=SQLITE_OK ) return rc;
      rc = sortKeyFromRecordPrefixCollBuffer(
          pCur->pSeekRecord, nSerKey, nSeekKeyField, pCur->pKeyInfo,
          &pCur->pSeekSortKey, &pCur->nSeekSortKeyAlloc, &nSortKey);
    }
  }
  if( rc!=SQLITE_OK ) return rc;
  *ppSortKey = pCur->pSeekSortKey;
  *pnSortKey = nSortKey;
  *pnSeekKeyField = nSeekKeyField;
  pCur->nSeekSortKey = nSortKey;
  pCur->nSeekKeyField = nSeekKeyField;
  /* Full-PK table-root equality can exact-match the pending map; ranges cannot. */
  if( pCur->pKeyInfo
   && pIdxKey->default_rc == 0
   && (int)pIdxKey->nField == pCur->pKeyInfo->nKeyField
   && pCur->isTableRoot ){
    *pExactMutMapKey = 1;
  }
  return SQLITE_OK;
}

static int indexMovetoExactMutMap(
  BtCursor *pCur,
  int nIdxField,
  u8 *pEqSeen,
  const u8 *pSortKey,
  int nSortKey,
  int exactMutMapKey,
  int *pRes,
  int *pDone,
  int *pDeleted
){
  struct TableEntry *pTE;
  ProllyMutMap *pPending;
  ProllyMutMapEntry *pEntry = 0;
  int cursorMapMiss = 0;
  int rc;

  *pDone = 0;
  *pDeleted = 0;
  if( !pCur->pKeyInfo
   || !(exactMutMapKey || (!pCur->isTableRoot && nIdxField >= pCur->pKeyInfo->nAllField)) ){
    return SQLITE_OK;
  }
  pTE = findTable(pCur->pBtree, pCur->pgnoRoot);
  pPending = pTE ? (ProllyMutMap*)pTE->pPending : 0;
  if( pCur->pMutMap && !prollyMutMapIsEmpty(pCur->pMutMap) ){
    rc = prollyMutMapFindRc(pCur->pMutMap, pSortKey, nSortKey, 0, &pEntry);
    if( rc!=SQLITE_OK ) return rc;
    cursorMapMiss = pEntry==0;
    *pDeleted = pEntry && pEntry->op==PROLLY_EDIT_DELETE;
    if( pEntry && pEntry->op==PROLLY_EDIT_INSERT ){
      setCursorToMutMapEntryPhys(
          pCur, (int)(pEntry - pCur->pMutMap->aEntries));
      pCur->deferredTreeSeek = 1;
      *pRes = 0;
      *pEqSeen = 1;
      *pDone = 1;
      return SQLITE_OK;
    }
  }
  if( pPending && pPending!=pCur->pMutMap
   && !prollyMutMapIsEmpty(pPending) ){
    rc = prollyMutMapFindRc(pPending, pSortKey, nSortKey, 0, &pEntry);
    if( rc!=SQLITE_OK ) return rc;
    *pDeleted = pEntry && pEntry->op==PROLLY_EDIT_DELETE;
    if( pEntry && pEntry->op==PROLLY_EDIT_INSERT ){
      pCur->pMutMap = pPending;
      setCursorToMutMapEntryPhys(
          pCur, (int)(pEntry - pPending->aEntries));
      pCur->deferredTreeSeek = 1;
      *pRes = 0;
      *pEqSeen = 1;
      *pDone = 1;
      return SQLITE_OK;
    }
  }
  if( cursorMapMiss
   && (!pPending || pPending==pCur->pMutMap)
   && nSortKey<=(int)sizeof(pCur->aSeekSortKey) ){
    pCur->mmExactMiss = 1;
    pCur->mmMissGeneration = pCur->pMutMap->generation;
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
  BtCursor *pCur,
  const u8 *pSortKey,
  int nSortKey,
  int nSeekKeyField,
  int *pDeleted
){
  struct TableEntry *pTE;
  ProllyMutMap *pPending;
  ProllyMutMapEntry *pEntry = 0;
  int rc;

  if( *pDeleted ) return SQLITE_OK;
  if( !pCur->isTableRoot || !pCur->pKeyInfo
   || nSeekKeyField!=pCur->pKeyInfo->nKeyField
   || !pCur->pMutMap || prollyMutMapIsEmpty(pCur->pMutMap) ){
    return SQLITE_OK;
  }
  rc = prollyMutMapFindRc(pCur->pMutMap, pSortKey, nSortKey, 0, &pEntry);
  if( rc!=SQLITE_OK || !pEntry || pEntry->op!=PROLLY_EDIT_DELETE ) return rc;
  pTE = findTable(pCur->pBtree, pCur->pgnoRoot);
  pPending = pTE ? (ProllyMutMap*)pTE->pPending : 0;
  if( pPending && pPending!=pCur->pMutMap && !prollyMutMapIsEmpty(pPending) ){
    rc = prollyMutMapFindRc(pPending, pSortKey, nSortKey, 0, &pEntry);
    if( rc!=SQLITE_OK || (pEntry && pEntry->op==PROLLY_EDIT_INSERT) ) return rc;
  }
  *pDeleted = 1;
  return SQLITE_OK;
}

static int indexMovetoCustomCollation(
  BtCursor *pCur,
  UnpackedRecord *pIdxKey,
  int nSeekKeyField,
  int exactMutMapKey,
  int *pRes,
  int *pDone
){
  struct TableEntry *pTE;
  ProllyMutMap *pPending;
  ProllyMutMapEntry *pEntry = 0;
  int mutCmp = 0;
  int treeCmp = 0;
  int treeFound = 0;
  int hasNocaseNul;
  int dir;
  int rc;

  *pDone = 0;
  if( !pCur->pKeyInfo ) return SQLITE_OK;
  /* A table root is the WITHOUT ROWID primary key, and a rowid table's
  ** NOCASE primary key is stored on that same root. Sort order keeps the
  ** bytes after a NUL, so an equality seek has to compare the records. */
  hasNocaseNul = unpackedRecordHasNocaseNul(pCur->pKeyInfo, pIdxKey);
  if( !hasNocaseNul
   && !sortKeyUnpackedHasWideNumericDesc(pCur->pKeyInfo, pIdxKey)
   && (!(exactMutMapKey || pIdxKey->nField >= pCur->pKeyInfo->nAllField)
       || !keyInfoHasUnsupportedCollation(
            pCur->pKeyInfo,
            nSeekKeyField>0 ? nSeekKeyField : (int)pIdxKey->nField)) ){
    return SQLITE_OK;
  }
  pTE = findTable(pCur->pBtree, pCur->pgnoRoot);
  pPending = pTE ? (ProllyMutMap*)pTE->pPending : 0;
  if( pPending && pCur->pMutMap!=pPending ){
    pCur->pMutMap = pPending;
  }
  dir = pIdxKey->default_rc<0 ? -1 : 1;

  rc = scanMutMapForCustomCollation(
      pCur, (ProllyMutMap*)pCur->pMutMap, pIdxKey, dir, &pEntry, &mutCmp);
  if( rc!=SQLITE_OK ) return rc;

  rc = scanTreeForCustomCollation(pCur, pIdxKey, dir, &treeFound, &treeCmp);
  if( rc!=SQLITE_OK ) return rc;

  if( pEntry ){
    int useMut = !treeFound;
    if( treeFound ){
      const u8 *pTreeKey = 0;
      int nTreeKey = 0;
      int nCmp;
      int keyCmp;
      prollyCursorKey(&pCur->pCur, &pTreeKey, &nTreeKey);
      nCmp = nTreeKey < pEntry->nKey ? nTreeKey : pEntry->nKey;
      keyCmp = memcmp(pTreeKey, pEntry->pKey, nCmp);
      if( keyCmp==0 ){
        keyCmp = (nTreeKey < pEntry->nKey) ? -1
               : (nTreeKey > pEntry->nKey) ? 1 : 0;
      }
      if( keyCmp * dir >= 0 ) useMut = 1;
    }
    if( useMut ){
      setCursorToMutMapEntryPhys(
          pCur, (int)(pEntry - pCur->pMutMap->aEntries));
      pCur->deferredTreeSeek = 1;
      pCur->mergeStepDir = (i8)dir;
      *pRes = mutCmp;
      pIdxKey->eqSeen = 1;
      *pDone = 1;
      return SQLITE_OK;
    }
  }

  if( treeFound ){
    pCur->eState = CURSOR_VALID;
    cacheCurrentTreeStoredPayloadNonIntKey(pCur);
    *pRes = treeCmp;
    pIdxKey->eqSeen = 1;
    *pDone = 1;
  }
  return SQLITE_OK;
}

static int indexMovetoLeafValue(
  BtCursor *pCur,
  ProllyCacheEntry **ppLeaf,
  int i,
  const u8 **ppVal,
  int *pnVal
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
  return SQLITE_OK;
}

static int indexMovetoScanTreeLeaf(
  BtCursor *pCur,
  UnpackedRecord *pIdxKey,
  const u8 *pSortKey,
  int nSortKey,
  int nSeekKeyField,
  int *pTreeFound,
  int *pTreeCmp,
  int *pTreeEqSeen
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
      prollyNodeKey(&pLeaf->node, i, &pSK, &nSK);

      {
        int cmpLen = nSK < nSortKey ? nSK : nSortKey;
        int prefixCmp = memcmp(pSK, pSortKey, cmpLen);
        if( prefixCmp > 0 ){
          if( bestIdx < 0 ){
            /* Past the key nothing can match, and an equality seek never
            ** reads its landing, so it need not skip deleted rows. */
            if( pCur->pMutMap && !prollyMutMapIsEmpty(pCur->pMutMap)
             && !prollyBtCursorCursorHasHint(pCur, BTREE_SEEK_EQ) ){
              ProllyMutMapEntry *mmE = 0;
              rc = prollyMutMapFindScanRc(pCur->pMutMap, pSK, nSK, 0, &mmE);
              if( rc!=SQLITE_OK ) break;
              if( mmE && mmE->op==PROLLY_EDIT_DELETE ){
                continue;  /* delete-masked; next live row is the landing */
              }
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
              prollyNodeKey(&pLeaf->node, i, &pSK, &nSK);
              if( nVal2==0 ){
                rc = recordFromSortKeyBufferColl(
                    pSK, nSK, pCur->pKeyInfo,
                    &pRecBuf, &nRecBufAlloc, &nVal2);
                if( rc!=SQLITE_OK ) break;
                pVal2 = pRecBuf;
              }
              pIdxKey->eqSeen = 0;
              bestCmp = sqlite3VdbeRecordCompare(nVal2, pVal2, pIdxKey);
              eqLanding = (bestCmp==0 || pIdxKey->eqSeen);
            }
          }
          break;
        }
        if( nSeekKeyField>0 && nSeekKeyField==(int)pIdxKey->nField
         && prefixCmp==0 && nSK>=nSortKey
         && (nSK==nSortKey || sortKeyByteStartsField(pSK[nSortKey])) ){
          if( pCur->pMutMap && !prollyMutMapIsEmpty(pCur->pMutMap) ){
            ProllyMutMapEntry *mmE = 0;
            rc = prollyMutMapFindScanRc(pCur->pMutMap, pSK, nSK, 0, &mmE);
            if( rc!=SQLITE_OK ) break;
            if( mmE && mmE->op==PROLLY_EDIT_DELETE ){
              continue;
            }
          }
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
      prollyNodeKey(&pLeaf->node, i, &pSK, &nSK);
      if( nVal==0 ){
        rc = recordFromSortKeyBufferColl(
            pSK, nSK, pCur->pKeyInfo, &pRecBuf, &nRecBufAlloc, &nVal);
        if( rc!=SQLITE_OK ) break;
        pVal = pRecBuf;
      }
      pIdxKey->eqSeen = 0;
      recCmp = sqlite3VdbeRecordCompare(nVal, pVal, pIdxKey);

      if( recCmp==0 || pIdxKey->eqSeen ){
        if( pCur->pMutMap && !prollyMutMapIsEmpty(pCur->pMutMap) ){
          ProllyMutMapEntry *mmE = 0;
          rc = prollyMutMapFindScanRc(pCur->pMutMap, pSK, nSK, 0, &mmE);
          if( rc!=SQLITE_OK ) break;
          if( mmE && (mmE->op==PROLLY_EDIT_DELETE || bSkipOverwritten) ){
            /* Not a match: a stale eqSeen lets an equality seek accept the
            ** next row. */
            pIdxKey->eqSeen = 0;
            continue;
          }
        }
        bestIdx = i;
        bestCmp = recCmp;
        eqLanding = 1;
        *pTreeFound = 1;
        *pTreeCmp = recCmp;
        break;
      }else if( recCmp > 0 ){
        if( pCur->pMutMap && !prollyMutMapIsEmpty(pCur->pMutMap) ){
          ProllyMutMapEntry *mmE = 0;
          rc = prollyMutMapFindScanRc(pCur->pMutMap, pSK, nSK, 0, &mmE);
          if( rc!=SQLITE_OK ) break;
          if( mmE && (mmE->op==PROLLY_EDIT_DELETE || bSkipOverwritten) ){
            continue;
          }
        }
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
  BtCursor *pCur,
  int nIdxField,
  u8 *pEqSeen,
  const u8 *pSortKey,
  int nSortKey,
  int exactMutMapKey,
  int isDeleted,
  int *pRes,
  int *pDone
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
    if( nStored>nSortKey && memcmp(pStored,pSortKey,nSortKey)==0
     && sortKeyByteStartsField(pStored[nSortKey]) ){
      struct TableEntry *pTE = findTable(pCur->pBtree,pCur->pgnoRoot);
      ProllyMutMap *pPending = pTE ? (ProllyMutMap*)pTE->pPending : 0;
      ProllyMutMapEntry *pEntry = 0;
      seekRes = 0;
      if( pCur->pMutMap ){
        rc = prollyMutMapFindRc(pCur->pMutMap,pStored,nStored,0,&pEntry);
        if( rc!=SQLITE_OK ) return rc;
        if( pEntry && pEntry->op==PROLLY_EDIT_DELETE ) isDeleted = 1;
      }
      if( pPending && pPending!=pCur->pMutMap ){
        rc = prollyMutMapFindRc(pPending,pStored,nStored,0,&pEntry);
        if( rc!=SQLITE_OK ) return rc;
        if( pEntry && pEntry->op==PROLLY_EDIT_DELETE ) isDeleted = 1;
      }
    }
  }
  if( seekRes==0
   && pCur->pCur.eState==PROLLY_CURSOR_VALID
   && pCur->pKeyInfo
   && (exactMutMapKey || (!pCur->isTableRoot && nIdxField >= pCur->pKeyInfo->nAllField)) ){
    if( !isDeleted ){
      *pRes = 0;
      *pEqSeen = 1;
      pCur->eState = CURSOR_VALID;
      cacheCurrentTreeStoredPayloadNonIntKey(pCur);
      *pDone = 1;
    }
  }
  return SQLITE_OK;
}

/* Smallest visible entry at or above the raw key, merged across the tree
** and the pending map; CURSOR_INVALID when there is none. */
static int seekMergedLowerBound(BtCursor *pCur, const u8 *pKey, int nKey){
  int rc;
  int res = 0;

  clearMergeCursorState(pCur);
  CLEAR_CACHED_PAYLOAD(pCur);
  rc = prollyCursorSeekBlob(&pCur->pCur, pKey, nKey, &res);
  if( rc!=SQLITE_OK ) return rc;
  if( res<0 && prollyCursorIsValid(&pCur->pCur) ){
    rc = prollyCursorNext(&pCur->pCur);
    if( rc!=SQLITE_OK ) return rc;
  }
  if( pCur->pMutMap && !prollyMutMapIsEmpty(pCur->pMutMap) ){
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
  }else{
    pCur->eState = prollyCursorIsValid(&pCur->pCur)
                 ? CURSOR_VALID : CURSOR_INVALID;
  }
  return SQLITE_OK;
}

static int currentMergedKey(BtCursor *pCur, const u8 **ppKey, int *pnKey){
  if( pCur->mmActive
   && (pCur->mergeSrc==MERGE_SRC_MUT || pCur->mergeSrc==MERGE_SRC_BOTH) ){
    ProllyMutMapEntry *e = 0;
    int rc = currentMutMapEntry(pCur, &e);
    if( rc!=SQLITE_OK ) return rc;
    if( !e ) return SQLITE_NOTFOUND;
    *ppKey = e->pKey;
    *pnKey = e->nKey;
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
  BtCursor *pCur,
  const u8 *pBound,
  int nBound,
  int *pEmpty,
  int *pNoneBelow
){
  int rc;
  int res = 0;

  *pEmpty = 0;
  *pNoneBelow = 0;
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
** when the landing is one of those the bound moves to prefix+0x80, which
** every neighbour starts with and no field start does. */
static int indexMovetoPrefixLast(
  BtCursor *pCur,
  UnpackedRecord *pIdxKey,
  const u8 *pSortKey,
  int nSortKey,
  int nSeekKeyField,
  int *pRes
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
    pBound[nSortKey] = 0x80;
    nBound = nSortKey+1;
  }
  /* First/Last/Previous cleared the cached seek key the following
  ** OP_IdxGT/IdxLT compares against; the buffer itself is untouched. */
  pCur->nSeekSortKey = nSortKey;
  pCur->nSeekKeyField = nSeekKeyField;
  return SQLITE_OK;
}

static int keyAboveLoadedRoot(BtCursor *pCur, const u8 *pKey, int nKey){
  ProllyCacheEntry *pRoot = pCur->pCur.aLevel[0].pEntry;
  const u8 *pLast;
  int nLast;
  if( !pRoot || pRoot->node.nItems==0
   || prollyHashCompare(&pCur->pCur.root, &pRoot->hash)!=0 ){
    return 0;
  }
  prollyNodeKey(&pRoot->node, pRoot->node.nItems-1, &pLast, &nLast);
  return prollyCompareKeys(0, pKey, nKey, 0, pLast, nLast, 0)>0;
}

static void syncCursorRootAndMutMap(BtCursor *pCur){
  struct TableEntry *pTE = findTable(pCur->pBtree, pCur->pgnoRoot);
  refreshCursorRoot(pCur);
  pCur->pMutMap = pTE ? (ProllyMutMap*)pTE->pPending : 0;
}

static int prollyIndexMoveto(
  BtCursor *pCur,
  UnpackedRecord *pIdxKey,
  int *pRes,
  int exactOnly
){
  int rc;
  int done = 0;

  assert( !pCur->curIntKey );

  if( pCur->eState==CURSOR_FAULT && pCur->bCatalogGone ) return doltliteBtreeCursorFaultCode(pCur);
  rc = flushScanDeletes(pCur);
  if( rc!=SQLITE_OK ) return rc;
  if( pCur->pBtree ) pCur->pBtree->nSeek++;
  if( pCur->pBt ) prollyStatAdd(&pCur->pBt->stats, nSeek, 1);

  clearMergeCursorState(pCur);
  CLEAR_CACHED_PAYLOAD(pCur);
  CLEAR_CACHED_SEEK_KEY(pCur);
  CLEAR_CACHED_COMPARE_KEY(pCur);

  syncCursorRootAndMutMap(pCur);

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

    rc = indexMovetoCustomCollation(
        pCur, pIdxKey, nSeekKeyField, exactMutMapKey, pRes, &done);
    if( rc!=SQLITE_OK || done ) return rc;

    if( nSeekKeyField>0 && nSeekKeyField==(int)pIdxKey->nField
     && pIdxKey->default_rc<0 ){
      return indexMovetoPrefixLast(
          pCur, pIdxKey, pSortKey, nSortKey, nSeekKeyField, pRes);
    }

    rc = indexMovetoExactMutMap(
        pCur, (int)pIdxKey->nField, &pIdxKey->eqSeen, pSortKey, nSortKey,
        exactMutMapKey,
        pRes, &done, &isDeleted);
    if( rc!=SQLITE_OK || done ) return rc;
    /* An equality seek never reads where a miss lands, and finding the next
    ** live row walks every key deleted after this one in the transaction. */
    if( prollyBtCursorCursorHasHint(pCur, BTREE_SEEK_EQ) ){
      rc = indexMovetoEqDeleted(pCur, pSortKey, nSortKey, nSeekKeyField,
                                &isDeleted);
      if( rc!=SQLITE_OK ) return rc;
      if( isDeleted ){
        pCur->eState = CURSOR_INVALID;
        *pRes = -1;
        return SQLITE_OK;
      }
    }

    exactOnly = exactOnly && pIdxKey->default_rc==0
        && (exactMutMapKey || (!pCur->isTableRoot && pCur->pKeyInfo
                              && pIdxKey->nField>=pCur->pKeyInfo->nAllField));
    if( exactOnly && keyAboveLoadedRoot(pCur, pSortKey, nSortKey) ){
      pCur->eState = CURSOR_INVALID;
      *pRes = -1;
      return SQLITE_OK;
    }

    rc = indexMovetoExactTreeHit(
        pCur, (int)pIdxKey->nField, &pIdxKey->eqSeen, pSortKey, nSortKey,
        exactMutMapKey,
        isDeleted, pRes, &done);
    if( rc!=SQLITE_OK || done ) return rc;
    if( exactOnly ){
      pCur->eState = CURSOR_INVALID;
      *pRes = -1;
      return SQLITE_OK;
    }
    /* Do not swallow a failed tree seek as "not found". */
    rc = indexMovetoScanTreeLeaf(
        pCur, pIdxKey, pSortKey, nSortKey, nSeekKeyField,
        &treeFound, &treeCmp, &treeEqSeen);
    if( rc!=SQLITE_OK ) return rc;

    {
      struct TableEntry *pTE = findTable(pCur->pBtree, pCur->pgnoRoot);
      ProllyMutMap *pPending = pTE ? (ProllyMutMap*)pTE->pPending : 0;
      if( ((pCur->pMutMap && !prollyMutMapIsEmpty(pCur->pMutMap))
         || (pPending && pPending!=pCur->pMutMap
             && !prollyMutMapIsEmpty(pPending)))
       && !(treeFound && treeCmp==0)
       && !(pIdxKey->default_rc==0
            && (exactMutMapKey
                || (!pCur->isTableRoot && pCur->pKeyInfo
                    && pIdxKey->nField>=pCur->pKeyInfo->nAllField))) ){
      int savedEqSeen = pIdxKey->eqSeen;
      const u8 *pTreeKey = 0;
      int nTreeKey = 0;
      if( treeFound ) prollyCursorKey(&pCur->pCur, &pTreeKey, &nTreeKey);
      rc = findMatchingMutMapEntry((ProllyMutMap*)pCur->pMutMap,
                                   pCur->pKeyInfo,
                                   pIdxKey, pSortKey, nSortKey,
                                   exactMutMapKey,
                                   pTreeKey, nTreeKey,
                                   &mutE, &mutCmp, &mutEqSeen);
      if( rc!=SQLITE_OK ){
        return rc;
      }
      if( mutE ) mutFromCursorMap = 1;
      if( !mutE && pPending && pPending!=pCur->pMutMap ){
        rc = findMatchingMutMapEntry(pPending,
                                     pCur->pKeyInfo,
                                     pIdxKey, pSortKey, nSortKey,
                                     exactMutMapKey,
                                     pTreeKey, nTreeKey,
                                     &mutE, &mutCmp, &mutEqSeen);
        if( rc!=SQLITE_OK ){
          return rc;
        }
      }
      if( mutE ){

        const u8 *pMutVal = mutE->pVal;
        int nMutVal = mutE->nVal;
        if( mutFromCursorMap && nMutVal==0 ){
          mutFound = 1;
        }else if( nMutVal==0 ){
          rc = recordFromSortKeyBufferColl(
              mutE->pKey, mutE->nKey, pCur->pKeyInfo,
              &pCur->pMovetoRec, &pCur->nMovetoRecAlloc, &nMutVal);
          if( rc!=SQLITE_OK ) return rc;
          pMutVal = pCur->pMovetoRec;
        }
        if( pMutVal ){
          mutKey = pMutVal;
          mutNKey = nMutVal;
          mutFound = 1;
        }
      }
      pIdxKey->eqSeen = savedEqSeen;
    }
    }

    if( mutFound ){
      int useMut = !treeFound;
      if( treeFound ){
        const u8 *pTreeKey = 0;
        int nTreeKey = 0;
        int nCmp;
        int cmp;
        prollyCursorKey(&pCur->pCur, &pTreeKey, &nTreeKey);
        nCmp = nTreeKey < mutE->nKey ? nTreeKey : mutE->nKey;
        cmp = memcmp(pTreeKey, mutE->pKey, nCmp);
        if( cmp>0 || (cmp==0 && nTreeKey>mutE->nKey) ){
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
      /* Prefix seek may land on a tree row overwritten this txn. */
      if( pCur->pMutMap && !prollyMutMapIsEmpty(pCur->pMutMap) ){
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

  {
    int lastRes = 0;
    rc = prollyCursorLast(&pCur->pCur, &lastRes);
    if( rc!=SQLITE_OK ) return rc;
    if( pCur->pMutMap && !prollyMutMapIsEmpty(pCur->pMutMap) ){
      pCur->mmActive = 1;
      rc = mergeLast(pCur, &lastRes);
      if( rc!=SQLITE_OK ) return rc;
    }
    if( lastRes==0 ){
      pCur->eState = CURSOR_VALID;
      *pRes = -1;
      if( !pCur->mmActive || pCur->mergeSrc==MERGE_SRC_TREE ){
        cacheCurrentTreeStoredPayloadNonIntKey(pCur);
      }else if( pCur->mergeSrc==MERGE_SRC_MUT ){
        pCur->deferredTreeSeek = 1;
      }
    } else {
      pCur->eState = CURSOR_INVALID;
      *pRes = -1;
    }
  }
  return SQLITE_OK;
}
/* Exact full-primary-key seek on a table root from its stored key bytes:
** the exact-match half of prollyIndexMoveto, without an unpacked record. */
int prollyIndexMovetoExactSortKey(
  BtCursor *pCur,
  const u8 *pKey,
  int nKey,
  int *pRes
){
  int nAll = pCur->pKeyInfo->nAllField;
  int nPk = pCur->pKeyInfo->nKeyField;
  int done = 0;
  int isDeleted = 0;
  u8 eqSeen = 0;
  int rc;

  if( pCur->eState==CURSOR_FAULT && pCur->bCatalogGone ) return doltliteBtreeCursorFaultCode(pCur);
  if( pCur->pBtree ) pCur->pBtree->nSeek++;
  if( pCur->pBt ) prollyStatAdd(&pCur->pBt->stats, nSeek, 1);

  clearMergeCursorState(pCur);
  CLEAR_CACHED_PAYLOAD(pCur);
  CLEAR_CACHED_SEEK_KEY(pCur);
  CLEAR_CACHED_COMPARE_KEY(pCur);

  syncCursorRootAndMutMap(pCur);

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
  memcpy(pCur->pSeekSortKey, pKey, nKey);
  pCur->nSeekSortKey = nKey;
  pCur->nSeekKeyField = nPk<nAll ? nPk : 0;

  rc = indexMovetoExactMutMap(pCur, nAll, &eqSeen, pCur->pSeekSortKey, nKey,
                              1, pRes, &done, &isDeleted);
  if( rc!=SQLITE_OK || done ) return rc;
  if( keyAboveLoadedRoot(pCur, pCur->pSeekSortKey, nKey) ){
    pCur->eState = CURSOR_INVALID;
    *pRes = -1;
    return SQLITE_OK;
  }
  rc = indexMovetoExactTreeHit(pCur, nAll, &eqSeen, pCur->pSeekSortKey, nKey,
                               1, isDeleted, pRes, &done);
  if( rc!=SQLITE_OK || done ) return rc;
  pCur->eState = CURSOR_INVALID;
  *pRes = -1;
  return SQLITE_OK;
}

int prollyBtCursorIndexMoveto(
  BtCursor *pCur,
  UnpackedRecord *pIdxKey,
  int *pRes
){
  return prollyIndexMoveto(pCur, pIdxKey, pRes, 0);
}
int sqlite3BtreeProllyIndexMovetoExact(
  BtCursor *pCur,
  UnpackedRecord *pIdxKey,
  int *pRes
){
  if( pCur && pCur->pCurOps==&prollyCursorOps ){
    return btreeReadResult(pCur->pBtree,
        prollyIndexMoveto(pCur, pIdxKey, pRes, 1));
  }
  return sqlite3BtreeIndexMoveto(pCur, pIdxKey, pRes);
}
int sqlite3BtreeIndexMoveto(
  BtCursor *pCur,
  UnpackedRecord *pIdxKey,
  int *pRes
){
  if( !pCur ) return SQLITE_OK;
  return btreeReadResult(pCur->pBtree,
      pCur->pCurOps->xIndexMoveto(pCur, pIdxKey, pRes));
}
int cachedSeekKeyMatchesCurrent(BtCursor *pCur){
  const u8 *pKey = 0;
  int nKey = 0;

  if( !pCur || pCur->curIntKey
   || pCur->nSeekSortKey<=0 || pCur->nSeekKeyField!=0 ){
    return 0;
  }
  if( pCur->mmActive
   && (pCur->mergeSrc==MERGE_SRC_MUT || pCur->mergeSrc==MERGE_SRC_BOTH) ){
    ProllyMutMapEntry *e;
    if( currentMutMapEntry(pCur, &e)!=SQLITE_OK || !e ) return 0;
    pKey = e->pKey;
    nKey = e->nKey;
  }else if( prollyCursorIsValid(&pCur->pCur) ){
    prollyCursorKey(&pCur->pCur, &pKey, &nKey);
  }
  return pKey && nKey==pCur->nSeekSortKey
      && memcmp(pKey, pCur->pSeekSortKey, nKey)==0;
}

/* First visible entry at or above pKey. *pExact is 1 when that key matches. */
int prollyBtCursorSeekMergedAtOrAfter(
  BtCursor *pCur,
  const u8 *pKey,
  int nKey,
  int *pExact
){
  const u8 *pLand = 0;
  int nLand = 0;
  int rc;
  if( pCur->eState==CURSOR_FAULT && pCur->bCatalogGone ) return doltliteBtreeCursorFaultCode(pCur);
  if( pExact ) *pExact = 0;
  syncCursorRootAndMutMap(pCur);
  rc = seekMergedLowerBound(pCur, pKey, nKey);
  if( rc!=SQLITE_OK || pCur->eState!=CURSOR_VALID ) return rc;
  rc = currentMergedKey(pCur, &pLand, &nLand);
  if( rc!=SQLITE_OK ) return rc;
  if( pExact && nLand==nKey && memcmp(pLand, pKey, (size_t)nKey)==0 ){
    *pExact = 1;
  }
  return SQLITE_OK;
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
  if( (i64)nSlot*sizeof(ProllyRowidEntry)+nAlloc>p->nLimit ){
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
  return btreeReadResult(pCur->pBtree, rc);
}

static int cachedSortKeyCompare(
  const u8 *pKey, int nKey,
  const u8 *pProbe, int nProbe,
  UnpackedRecord *pIdxKey,
  int *pRes
){
  int cmp = memcmp(pKey, pProbe, nKey<nProbe ? nKey : nProbe);
  if( cmp!=0 ){
    *pRes = cmp<0 ? -1 : 1;
  }else if( nKey<nProbe ){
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

  if( !pCur || pCur->pCurOps!=&prollyCursorOps || pCur->curIntKey ){
    return SQLITE_NOTFOUND;
  }
  if( pCur->eState!=CURSOR_VALID || !pIdxKey || !pCur->pKeyInfo ){
    return SQLITE_NOTFOUND;
  }
  /* Sort keys disagree with SQL order on custom collations, NOCASE NULs,
  ** and ASC wide numerics preceding a DESC column. */
  if( !bStorageOrder ){
    if( keyInfoHasUnsupportedCollation(pCur->pKeyInfo, (int)pIdxKey->nField)
     || unpackedRecordHasNocaseNul(pCur->pKeyInfo, pIdxKey) ){
      return SQLITE_NOTFOUND;
    }
    bAscBeforeDesc = sortKeyInfoHasAscBeforeDesc(pCur->pKeyInfo,
                                                 (int)pIdxKey->nField);
    if( bAscBeforeDesc
     && sortKeyUnpackedHasWideNumericDesc(pCur->pKeyInfo, pIdxKey) ){
      return SQLITE_NOTFOUND;
    }
  }
  /* A table root's key holds only the primary key. A probe that also bounds
  ** a non-key column compares past it, against the record. */
  if( pCur->isTableRoot
   && (int)pIdxKey->nField>(int)pCur->pKeyInfo->nKeyField ){
    return SQLITE_NOTFOUND;
  }

  if( pCur->mmActive
   && (pCur->mergeSrc==MERGE_SRC_MUT || pCur->mergeSrc==MERGE_SRC_BOTH) ){
    ProllyMutMapEntry *e;
    int rc = currentMutMapEntry(pCur, &e);
    if( rc!=SQLITE_OK ) return rc;
    if( !e ) return SQLITE_NOTFOUND;
    pKey = e->pKey;
    nKey = e->nKey;
  }else if( prollyCursorIsValid(&pCur->pCur) ){
    prollyCursorKey(&pCur->pCur, &pKey, &nKey);
  }else{
    return SQLITE_NOTFOUND;
  }

  if( bAscBeforeDesc ){
    int hasWideDesc = 0;
    int rc = sortKeyHasWideNumericDesc(pKey, nKey, &hasWideDesc);
    if( rc!=SQLITE_OK ) return rc;
    if( hasWideDesc ) return SQLITE_NOTFOUND;
  }

  if( prollyBtCursorCursorHasHint(pCur, BTREE_SEEK_EQ)
   && pCur->nSeekSortKey>0
   && pCur->nSeekKeyField==(int)pIdxKey->nField ){
    return cachedSortKeyCompare(pKey, nKey, pCur->pSeekSortKey,
                                pCur->nSeekSortKey, pIdxKey, pRes);
  }

  {
    int rc;
    if( pCur->nCompareSortKey<=0
     || pCur->nCompareKeyField!=(int)pIdxKey->nField ){
      rc = sortKeyFromUnpackedForCount(
          pCur, pIdxKey, &pCur->pCompareSortKey,
          &pCur->nCompareSortKeyAlloc, &pCur->nCompareSortKey);
      if( rc!=SQLITE_OK ){
        CLEAR_CACHED_COMPARE_KEY(pCur);
        return rc;
      }
      pCur->nCompareKeyField = (int)pIdxKey->nField;
    }
    return cachedSortKeyCompare(pKey, nKey, pCur->pCompareSortKey,
                                pCur->nCompareSortKey, pIdxKey, pRes);
  }
}

void sqlite3BtreeProllyClearCompareKey(BtCursor *pCur){
  if( pCur ){
    CLEAR_CACHED_COMPARE_KEY(pCur);
  }
}

#endif
