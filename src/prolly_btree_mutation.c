#ifdef DOLTLITE_PROLLY

#include "prolly_btree_int.h"
#include "prolly_xxhash.h"

static int keyInfoHasLossyCollation(const KeyInfo *pKeyInfo){
  int i;
  if( !pKeyInfo ) return 0;
  for(i=0; i<pKeyInfo->nAllField; i++){
    const CollSeq *pColl = pKeyInfo->aColl[i];
    if( pColl && collationNameIsLossy(pColl->zName) ){
      return 1;
    }
  }
  return 0;
}

int applyMutMapToTableRoot(BtShared *pBt, struct TableEntry *pTE, ProllyMutMap *pMap){
  ProllyHash newRoot;
  int rc;
  assert( pBt!=0 && pTE!=0 && pMap!=0 );
  rc = prollyMutateTableRoot(pBt, &pTE->root, pTE->flags, pMap, &newRoot);
  if( rc!=SQLITE_OK ) return rc;
  doltliteBtreeCarryNocaseNulMemo(pTE, pMap, &newRoot);
  doltliteBtreeCarryNumericDescMemo(pTE, pMap, &newRoot);
  pTE->root = newRoot;
  return SQLITE_OK;
}

void clearMergeCursorState(BtCursor *pCur){
  pCur->mmIdx = -1; pCur->mmPhysIdx = -1;
  pCur->mmActive = 0; pCur->mmPhysActive = 0;
  pCur->mmExactMiss = 0; pCur->mmMissHashSlot = -1;
  pCur->deferredTreeSeek = 0; pCur->deferredMergedSeek = 0;
  pCur->mergeSrc = MERGE_SRC_TREE; pCur->mergeStepDir = 0;
  pCur->curFlags &= ~BTCF_AtLast;
}

int currentMutMapEntry(BtCursor *pCur, ProllyMutMapEntry **ppEntry){
  assert( pCur!=0 && pCur->mmActive && pCur->pMutMap!=0 );
  if( pCur->mmPhysActive ){
    assert( pCur->mmPhysIdx>=0 && pCur->mmPhysIdx<pCur->pMutMap->nEntries );
    *ppEntry = &pCur->pMutMap->aEntries[pCur->mmPhysIdx];
    return SQLITE_OK;
  }
  assert( pCur->mmIdx>=0 );
  return prollyMutMapEntryAt(pCur->pMutMap, pCur->mmIdx, ppEntry);
}

SQLITE_INLINE int orderedMutMapEntryAt(ProllyMutMap *pMap, int idx, ProllyMutMapEntry **ppEntry){
  if( pMap->keepSorted || !pMap->orderDirty ){
    *ppEntry = &pMap->aEntries[prollyMutMapOrderPhys(pMap, idx)];
    return SQLITE_OK;
  }
  return prollyMutMapEntryAt(pMap, idx, ppEntry);
}

static void setCursorToMutMapEntryPhysState(BtCursor *pCur, int physIdx, u8 eState){
  ProllyMutMapEntry *pEntry;
  assert( pCur!=0 && pCur->pMutMap!=0 && physIdx>=0 && physIdx<pCur->pMutMap->nEntries );
  pEntry = &pCur->pMutMap->aEntries[physIdx];
  CLEAR_CACHED_PAYLOAD(pCur);
  pCur->mmIdx = -1; pCur->mmPhysIdx = physIdx;
  pCur->mmActive = 1; pCur->mmPhysActive = 1;
  pCur->deferredTreeSeek = 0; pCur->mergeSrc = MERGE_SRC_MUT;
  pCur->eState = eState; pCur->curFlags &= ~BTCF_AtLast;
  if( pCur->curIntKey ){
    pCur->cachedIntKey = prollyMutMapEntryIntKey(pEntry);
    pCur->curFlags |= BTCF_ValidNKey;
  }else{
    pCur->curFlags &= ~BTCF_ValidNKey;
  }
}

void setCursorToMutMapEntryPhys(BtCursor *pCur, int physIdx){
  setCursorToMutMapEntryPhysState(pCur, physIdx, CURSOR_VALID);
}
static void setCursorToMutMapMissingEntryPhys(BtCursor *pCur, int physIdx){
  setCursorToMutMapEntryPhysState(pCur, physIdx, CURSOR_INVALID);
}
int advanceTreeCursor(BtCursor *pCur, int dir){
  int rc = prollyCursorCheckInterrupt(pCur);
  if( rc!=SQLITE_OK ) return rc;
  return dir>0 ? prollyCursorNext(&pCur->pCur) : prollyCursorPrev(&pCur->pCur);
}

static int flushTablePendingCore(
  Btree *pBtree,
  BtShared *pBt,
  struct TableEntry *pTE,
  int clearInPlace,
  int *pCaptured
){
  ProllyMutMap *pMap;
  ProllyMutMap *pFlushMap;
  int captured = 0;
  int rc;

  if( pCaptured ) *pCaptured = 0;
  if( !pTE || !pTE->pPending ) return SQLITE_OK;
  pMap = (ProllyMutMap*)pTE->pPending;
  if( prollyMutMapIsEmpty(pMap) ) return SQLITE_OK;
  if( pMap->nNeedVerify>0 ){
    rc = prollyVerifyMutMapDeletes(pBt, &pTE->root, pTE->flags, pMap);
    if( rc!=SQLITE_OK ) return rc;
  }

  pFlushMap = pMap;
  rc = snapshotPendingForFlush(pBtree, pTE->iTable,
                               (ProllyMutMap**)&pTE->pPending,
                               &pFlushMap, &captured);
  if( rc!=SQLITE_OK ) return rc;

  rc = applyMutMapToTableRoot(pBt, pTE, pFlushMap);
  if( rc!=SQLITE_OK ){
    if( captured ){
      undoSnapshotPendingForFlush(pBtree, pTE->iTable,
                                  (ProllyMutMap**)&pTE->pPending, pFlushMap);
    }
    return rc;
  }

  if( pTE->pPending==pMap ){
    if( clearInPlace ){
      prollyMutMapClear(pMap);
    }else if( pMap->aEntries==pMap->aInlineEntries
           && !pMap->aHash && !pMap->aPrefixHash && !pMap->aOrder && !pMap->aPos
           && !pMap->pArena && !pMap->pBigArena && !pMap->aUndo && !pMap->aSortScratch ){
      int nRet = 0, k;
      for(k=0; k<pBtree->cat.n && nRet<8; k++){
        ProllyMutMap *pO = (ProllyMutMap*)pBtree->cat.a[k].pPending;
        if( pO && pO!=pMap && prollyMutMapIsEmpty(pO) ) nRet++;
      }
      if( nRet<8 ) prollyMutMapClear(pMap); else tableEntryFreePending(pTE);
    }else{
      tableEntryFreePending(pTE);
    }
  }
  /* Clearing or swapping leaves every cursor's mmIdx stale. */
  refreshCursorMutMapAliases(pBtree, pBt, pTE->iTable,
                             (ProllyMutMap*)pTE->pPending);
  if( pCaptured ) *pCaptured = captured;
  return SQLITE_OK;
}

static int flushMutMap(BtCursor *pCur){
  struct TableEntry *pTE;
  int captured = 0;
  int rc;

  PROLLY_ASSERT_CURSOR_OWNED(pCur);
  PROLLY_ASSERT_WRITE_TXN(pCur->pBtree);
  pTE = cursorTableEntry(pCur);
  if( !pTE ){
    return SQLITE_INTERNAL;
  }
  if( !pTE->pPending || prollyMutMapIsEmpty((ProllyMutMap*)pTE->pPending) ){
    return SQLITE_OK;
  }

  rc = flushTablePendingCore(pCur->pBtree, pCur->pBt, pTE, 1, &captured);
  if( rc!=SQLITE_OK ) return rc;
  pCur->pCur.root = pTE->root;
  if( captured ) pCur->flushSeekEdits = 0;
  return SQLITE_OK;
}

int flushPendingForTable(
  Btree *pBtree,
  BtShared *pBt,
  struct TableEntry *pTE,
  int clearInPlace
){
  BtCursor *p;
  int rc;

  assert( pBtree!=0 && pBt!=0 );
  assert( pBtree->pBt==pBt );
  if( !pTE || !pTE->pPending ) return SQLITE_OK;
  PROLLY_ASSERT_WRITE_TXN(pBtree);
  if( prollyMutMapIsEmpty((ProllyMutMap*)pTE->pPending) ) return SQLITE_OK;

  for(p=pBt->pCursor; p; p=p->pNext){
    if( p->pBtree==pBtree && p->pgnoRoot==pTE->iTable && p->isPinned ){
      return SQLITE_CONSTRAINT_PINNED;
    }
  }

  rc = flushTablePendingCore(pBtree, pBt, pTE, clearInPlace, 0);
  if( rc!=SQLITE_OK ) return rc;
  pTE->pendingFlushSeekEdits = 0;
  return SQLITE_OK;
}

int syncBtreeSavepoints(Btree *pBtree){
  sqlite3 *db = pBtree ? pBtree->db : 0;
  /* vtab xSavepoint writes belong to the parent statement. */
  if( db && db->nVtabSavepoint==0 ){
    int target = db->nSavepoint + db->nStatement;
    while( pBtree->nSavepoint < target ){
      int rc = pushSavepoint(pBtree, pBtree->nSavepoint >= db->nSavepoint);
      if( rc!=SQLITE_OK ) return rc;
    }
  }
  return SQLITE_OK;
}

static int syncSavepoints(BtCursor *pCur){
  return syncBtreeSavepoints(pCur->pBtree);
}

/* Shared per-table map: flush swap must drop every cursor's iterator state. */
void refreshCursorMutMapAliases(Btree *pBtree, BtShared *pBt,
                                Pgno iTable, ProllyMutMap *pNewMap){
  BtCursor *p;
  assert( pBtree!=0 && pBt!=0 );
  for(p = pBt->pCursor; p; p = p->pNext){
    if( p->pBtree==pBtree && p->pgnoRoot==iTable ){
      p->pMutMap = pNewMap;
      CLEAR_CACHED_PAYLOAD(p);
      clearMergeCursorState(p);
    }
  }
}

static int ensureMutMap(BtCursor *pCur){
  int rc;
  struct TableEntry *pTE;
  ProllyMutMap *pMap;

  assert( pCur!=0 && pCur->pBtree!=0 );
  assert( pCur->curFlags & BTCF_WriteFlag );
  pTE = cursorTableEntry(pCur);
  if( !pTE ) return SQLITE_INTERNAL;

  if( pTE->pPending ){
    ProllyMutMap *pExisting = (ProllyMutMap*)pTE->pPending;
    /* Empty maps still track savepoint depth. */
    if( pCur->pBtree
     && prollyMutMapIsEmpty(pExisting)
     && pExisting->currentSavepointLevel != pCur->pBtree->nSavepoint ){
      pExisting->currentSavepointLevel = pCur->pBtree->nSavepoint;
    }
    if( pCur->pBt ) pExisting->pStats = &pCur->pBt->stats;
    pCur->pMutMap = pExisting;
    assert( pCur->pMutMap==pTE->pPending );
    return SQLITE_OK;
  }

  pMap = sqlite3_malloc(sizeof(ProllyMutMap));
  if( !pMap ) return SQLITE_NOMEM;
  rc = prollyMutMapInitMode(pMap, pCur->curIntKey, 0);
  if( rc!=SQLITE_OK ){
    sqlite3_free(pMap);
    return rc;
  }
  if( pCur->pBtree ){
    pMap->currentSavepointLevel = pCur->pBtree->nSavepoint;
  }
  if( pCur->pBt ) pMap->pStats = &pCur->pBt->stats;
  pTE->pPending = pMap;
  refreshCursorMutMapAliases(pCur->pBtree, pCur->pBt, pCur->pgnoRoot, pMap);
  assert( pCur->pMutMap==pMap );
  return SQLITE_OK;
}

static int cursorCurrentIntKey(BtCursor *pCur, i64 *pKey, int *pFound){
  if( pFound ) *pFound = 0;
  if( pCur->mmActive
   && (pCur->mergeSrc==MERGE_SRC_MUT
       || pCur->mergeSrc==MERGE_SRC_BOTH) ){
    ProllyMutMapEntry *pEntry;
    int rc = currentMutMapEntry(pCur, &pEntry);
    if( rc!=SQLITE_OK ) return rc;
    *pKey = prollyMutMapEntryIntKey(pEntry);
    if( pFound ) *pFound = 1;
  }else if( prollyCursorIsValid(&pCur->pCur) ){
    *pKey = cursorCurrentTreeIntKey(pCur);
    if( pFound ) *pFound = 1;
  }else if( pCur->curFlags & BTCF_ValidNKey ){
    *pKey = pCur->cachedIntKey;
    if( pFound ) *pFound = 1;
  }
  return SQLITE_OK;
}

int saveCursorPosition(BtCursor *pCur){
  assert( pCur!=0 );
  if( pCur->eState!=CURSOR_VALID && pCur->eState!=CURSOR_SKIPNEXT ){
    return SQLITE_OK;
  }
  if( pCur->isPinned ){
    return SQLITE_CONSTRAINT_PINNED;
  }
  if( pCur->eState==CURSOR_VALID ) pCur->skipNext = 0;

  CLEAR_CACHED_PAYLOAD(pCur);

  if( pCur->deferredMergedSeek ){
    assert( pCur->curIntKey );
    pCur->nKey = pCur->cachedIntKey;
    pCur->pKey = 0;
    prollyCursorReleaseAll(&pCur->pCur);
    pCur->deferredTreeSeek = 0;
    pCur->deferredMergedSeek = 0;
    pCur->eState = CURSOR_REQUIRESEEK;
    assert( pCur->pCur.eState!=PROLLY_CURSOR_VALID );
    return SQLITE_OK;
  }

  if( pCur->curIntKey && (pCur->curFlags & BTCF_DeleteKey) ){
    pCur->nKey = pCur->cachedIntKey;
    pCur->pKey = 0;
    prollyCursorReleaseAll(&pCur->pCur);
    pCur->deferredTreeSeek = 0;
    pCur->curFlags &= ~BTCF_DeleteKey;
    pCur->eState = CURSOR_REQUIRESEEK;
    assert( pCur->pCur.eState!=PROLLY_CURSOR_VALID );
    return SQLITE_OK;
  }

  /* Mut-map rows may have no tree position (all rows still pending). */
  if( !prollyCursorIsValid(&pCur->pCur)
   && !(pCur->mmActive
        && (pCur->mergeSrc==MERGE_SRC_MUT || pCur->mergeSrc==MERGE_SRC_BOTH)) ){
    if( pCur->curIntKey && (pCur->curFlags & BTCF_ValidNKey) ){
      pCur->nKey = pCur->cachedIntKey;
      pCur->pKey = 0;
      pCur->eState = CURSOR_REQUIRESEEK;
      return SQLITE_OK;
    }
    pCur->eState = CURSOR_INVALID;
    return SQLITE_OK;
  }

  if( pCur->curIntKey ){
    int rcKey = cursorCurrentIntKey(pCur, &pCur->nKey, 0);
    if( rcKey!=SQLITE_OK ) return rcKey;
    pCur->pKey = 0;
  } else {
    const u8 *pKey = 0;
    int nKey = 0;
    if( pCur->mmActive
     && (pCur->mergeSrc==MERGE_SRC_MUT || pCur->mergeSrc==MERGE_SRC_BOTH) ){
      ProllyMutMapEntry *pEntry;
      int rcEntry = currentMutMapEntry(pCur, &pEntry);
      if( rcEntry!=SQLITE_OK ) return rcEntry;
      pKey = pEntry->pKey;
      nKey = pEntry->nKey;
    }else{
      prollyCursorKey(&pCur->pCur, &pKey, &nKey);
    }
    sqlite3_free(pCur->pKey);
    pCur->pKey = 0;
    if( nKey>0 ){
      pCur->pKey = sqlite3_malloc(nKey);
      if( !pCur->pKey ){
        return SQLITE_NOMEM;
      }
      memcpy(pCur->pKey, pKey, nKey);
      pCur->nKey = nKey;
    } else {
      pCur->nKey = 0;
    }
  }

  prollyCursorReleaseAll(&pCur->pCur);
  pCur->deferredTreeSeek = 0;

  pCur->eState = CURSOR_REQUIRESEEK;
  assert( pCur->pCur.eState!=PROLLY_CURSOR_VALID );
  return SQLITE_OK;
}

int restoreCursorPosition(BtCursor *pCur, int *pDifferentRow){
  int rc = SQLITE_OK;
  int res = 0;
  int placed = 0;

  assert( pCur!=0 );
  if( pCur->eState!=CURSOR_REQUIRESEEK ){
    if( pDifferentRow ) *pDifferentRow = 0;
    return SQLITE_OK;
  }

  refreshCursorRoot(pCur);

  if( pCur->curIntKey ){
    rc = prollyBtCursorTableMoveto(pCur, pCur->nKey, 0, &res);
  } else {
    struct TableEntry *pTE = cursorTableEntry(pCur);
    int exact = 0;
    if( pTE && pTE->pPending && pCur->pMutMap!=(ProllyMutMap*)pTE->pPending ){
      pCur->pMutMap = (ProllyMutMap*)pTE->pPending;
    }
    if( pCur->pKey && pCur->nKey>0 ){
      /* Merged tree+pending position. A deleted key lands on the next
      ** live entry; the following forward step must not move again. */
      rc = prollyBtCursorSeekMergedAtOrAfter(
          pCur, (const u8*)pCur->pKey, (int)pCur->nKey, &exact);
      if( rc==SQLITE_OK && pCur->eState==CURSOR_VALID && exact ){
        if( pCur->skipNext!=0 ){
          pCur->eState = CURSOR_SKIPNEXT; placed = 1;
        }else{
          res = 0;
        }
      }else if( rc==SQLITE_OK && pCur->eState==CURSOR_VALID ){
        pCur->skipNext = 1;
        pCur->eState = CURSOR_SKIPNEXT;
        placed = 1;
      }else if( rc==SQLITE_OK ){
        int empty = 1;
        if( pCur->pMutMap && !prollyMutMapIsEmpty(pCur->pMutMap)
         && pCur->pMutMap->nInserts==0 ){
          clearMergeCursorState(pCur); CLEAR_CACHED_PAYLOAD(pCur);
          rc = prollyCursorLast(&pCur->pCur, &empty);
          if( rc==SQLITE_OK && !empty ){
            rc = prollyCursorSkipDeleteOnlyTree(pCur, -1);
          }
          if( rc==SQLITE_OK ){
            empty = !prollyCursorIsValid(&pCur->pCur);
            pCur->eState = empty ? CURSOR_INVALID : CURSOR_VALID;
          }
        }else{
          rc = prollyBtCursorLast(pCur, &empty);
        }
        if( rc==SQLITE_OK && !empty && pCur->eState==CURSOR_VALID ){
          pCur->skipNext = -1; pCur->eState = CURSOR_SKIPNEXT;
        }else if( rc==SQLITE_OK ){
          pCur->eState = CURSOR_INVALID;
        }
        placed = 1;
      }
    } else {
      pCur->eState = CURSOR_INVALID;
      if( pDifferentRow ) *pDifferentRow = 1;
      return SQLITE_OK;
    }
  }

  if( pCur->pKey ){
    sqlite3_free(pCur->pKey);
    pCur->pKey = 0;
  }

  if( placed ){
    if( pDifferentRow ) *pDifferentRow = 1;
  }else if( rc==SQLITE_OK ){
    if( res==0 || pCur->deferredMergedSeek ){
      pCur->eState = CURSOR_VALID;
      if( pDifferentRow ){
        /* Exact hit of the saved key is that row, including a pending
        ** update. A delete-masked integer hole is not. */
        *pDifferentRow = pCur->deferredMergedSeek;
      }
    } else if( pCur->pCur.eState==PROLLY_CURSOR_VALID ){
      pCur->skipNext = res;
      pCur->eState = CURSOR_SKIPNEXT;
      if( pDifferentRow ) *pDifferentRow = 1;
    } else {
      pCur->eState = CURSOR_INVALID;
      if( pDifferentRow ) *pDifferentRow = 1;
    }
  } else {
    pCur->eState = CURSOR_FAULT;
    pCur->skipNext = rc;
    if( pDifferentRow ) *pDifferentRow = 1;
  }

  return rc;
}

int prollyPrepareCursorWrite(BtCursor *pCur){
  Btree *pBtree = pCur->pBtree;
  int rc = syncSavepoints(pCur);
  if( rc!=SQLITE_OK ) return rc;
  if( pCur->pgnoRoot==1 ){
    rc = ensureStatementSavepointsCaptured(pBtree);
    if( rc!=SQLITE_OK ) return rc;
    pBtree->bMasterRootChangedTxn = 1;
  }
  if( pBtree->pSqlRowidCache!=0
   || pCur->countedOpenCurRoot!=pCur->pgnoRoot
   || pBtree->aOpenCur[pCur->pgnoRoot] > 1 ){
    rc = saveAllCursors(pBtree, pCur->pBt, pCur->pgnoRoot, pCur);
    if( rc!=SQLITE_OK ) return rc;
  }
  if( pCur->pMutMap && pCur->pMutMap->nEntries > 0
   && pCur->pMutMap->pStats == &pCur->pBt->stats ){
    assert( cursorTableEntry(pCur) && cursorTableEntry(pCur)->pPending==pCur->pMutMap );
    return SQLITE_OK;
  }
  return ensureMutMap(pCur);
}

static struct TableEntry *rebindCursorAfterFlush(BtCursor *pCur){
  struct TableEntry *pTE = cursorTableEntry(pCur);
  if( pTE ){
    prollyCursorClose(&pCur->pCur);
    prollyCursorInit(&pCur->pCur, pCur->pBt->pStore, &pCur->pBt->cache,
                     &pTE->root, pTE->flags);
    prollyCursorAllowSparse(&pCur->pCur, 1);
    pCur->pCur.bAllowPrefix = 1;
  }
  return pTE;
}

static int cursorMatchesExactMiss(
  const BtCursor *pCur,
  const u8 *pKey, int nKey, i64 iKey
){
  if( !pCur->mmExactMiss || !pCur->pMutMap
   || pCur->mmMissGeneration!=pCur->pMutMap->generation ){
    return 0;
  }
  if( pCur->curIntKey ){
    return pCur->mmMissIntKey==iKey;
  }
  return pCur->nMmMissKey==nKey
      && memcmp(pCur->aSeekSortKey, pKey, nKey)==0;
}

static int btCursorInsertIntKey(
  BtCursor *pCur, const BtreePayload *pPayload, int flags, int bDeferredSeek,
  u8 **ppKeep, u8 **ppCanon,
  const u8 **ppInsertedPayload, int *pnInsertedPayload,
  ProllyMutMapEntry **ppInsertedEntry, int *pInsertedOrderIdx
){
  const u8 *pData = (const u8*)pPayload->pData;
  int nData = pPayload->nData;
  i64 nTotal64 = (i64)nData + (i64)pPayload->nZero;
  int rc;

  if( ppInsertedEntry ) *ppInsertedEntry = 0;
  if( pInsertedOrderIdx ) *pInsertedOrderIdx = -1;
  if( pCur->pBt->nIncrblobCur && !(pCur->curFlags & BTCF_Incrblob) ){
    prollyInvalidateIncrblobCursors(pCur->pBt, pCur->pgnoRoot, pPayload->nKey, 0);
  }
  if( nData<0 || pPayload->nZero<0 || nTotal64 > 0x7fffffff ){
    return SQLITE_TOOBIG;
  }
  if( cursorCanonicalRowWrite(pCur) ){
    int sameKey = 0;
    if( pPayload->nZero==0 && !(flags & BTREE_REWRITE)
     && pCur->eState==CURSOR_VALID && !bDeferredSeek ){
      i64 curKey = 0; int hasKey = 0;
      rc = cursorCurrentIntKey(pCur, &curKey, &hasKey);
      if( rc!=SQLITE_OK ) return rc;
      sameKey = hasKey && curKey==pPayload->nKey;
    }
    if( pPayload->nZero>0 || sameKey || recordMayEndInNull(pData, nData) ){
      rc = btreeCanonicalizeIntKeyInsert(
          pCur, pPayload->nKey, pPayload->nZero, flags, sameKey,
          &pData, &nData, ppKeep, ppCanon);
      if( rc!=SQLITE_OK ) return rc;
    }
  }
  *ppInsertedPayload = pData;
  *pnInsertedPayload = nData;

  if( pPayload->nZero > 0 ){
    /* Zero tail stays symbolic through the chunk store. */
    return prollyMutMapInsertZeroTail(pCur->pMutMap, pPayload->nKey,
                                      pData, nData, (i64)pPayload->nZero);
  }
  if( cursorMatchesExactMiss(pCur, 0, 0, pPayload->nKey) ){
    return prollyMutMapInsertAbsentGetEntryHint(
        pCur->pMutMap, NULL, 0, pPayload->nKey, pData, nData,
        pCur->mmMissKeyHash, pCur->mmMissHashSlot, pCur->mmMissHashGen,
        ppInsertedEntry);
  }
  {
    int bDone = 0;
    rc = prollyTryProbeMissInsertInt(pCur, pPayload->nKey, pData, nData, ppInsertedEntry, &bDone);
    if( bDone || rc!=SQLITE_OK ) return rc;
  }
  if( pCur->mmActive
   && pCur->pMutMap
   && (pCur->mergeSrc==MERGE_SRC_MUT || pCur->mergeSrc==MERGE_SRC_BOTH)
   && (pCur->curFlags & BTCF_ValidNKey)
   && pCur->cachedIntKey==pPayload->nKey ){
    ProllyMutMapEntry *pEntry;
    rc = currentMutMapEntry(pCur, &pEntry);
    if( rc!=SQLITE_OK ) return rc;
    if( pEntry->op==PROLLY_EDIT_INSERT ){
      rc = prollyMutMapReplaceEntry(pCur->pMutMap, pEntry, pData, nData);
      if( rc==SQLITE_OK && ppInsertedEntry ) *ppInsertedEntry = pEntry;
      return rc;
    }
  }
  if( pCur->mmActive && !pCur->mmPhysActive && pCur->mergeSrc==MERGE_SRC_TREE
   && pCur->pMutMap && !pCur->pMutMap->orderDirty ){
    int hintIdx = pCur->mergeStepDir < 0 ? pCur->mmIdx + 1 : pCur->mmIdx;
    return prollyMutMapInsertAtOrderIdx(
        pCur->pMutMap, hintIdx, NULL, 0, pPayload->nKey,
        pData, nData, ppInsertedEntry, pInsertedOrderIdx);
  }
  return prollyMutMapInsertGetEntry(pCur->pMutMap,
                                    NULL, 0, pPayload->nKey,
                                    pData, nData, ppInsertedEntry);
}

static int btCursorInsertBlobKey(
  BtCursor *pCur, const BtreePayload *pPayload, int flags, int seekResult,
  u8 *aLocalSortKey, int nLocalCap, u8 **ppKeep, u8 **ppCanon,
  const u8 **ppSortKey, int *pnSortKey,
  ProllyMutMapEntry **ppInsertedEntry, int *pInsertedOrderIdx
){
  int nKeyField = 0, splitKey = 0, storePayload = 0, isIndex = 0, bKeyOnly = 0, nOffField = 0;
  u16 aOff[9];
  u8 kiFlags = 0;
  const u8 *pStoredPayload = (const u8*)pPayload->pKey;
  int nStoredPayload = (int)pPayload->nKey;
  const u8 *pSortKey = 0;
  int nSortKey = 0, rc;
  if( pInsertedOrderIdx ) *pInsertedOrderIdx = -1;

  if( pCur->pKeyInfo ){
    isIndex = !pCur->isTableRoot;
    kiFlags = cursorKeyInfoFlags(pCur);
    storePayload = (kiFlags & CUR_KI_ALL_BINARY_ASC)
        ? 0 : keyInfoHasLossyCollation(pCur->pKeyInfo);
  }
  if( pCur->pKeyInfo
   && pCur->pKeyInfo->nKeyField < pCur->pKeyInfo->nAllField ){
    nKeyField = (int)pCur->pKeyInfo->nKeyField;
    splitKey = 1;
  }
  CLEAR_CACHED_SEEK_KEY(pCur);
  {
    const u8 *pRec = (const u8*)pPayload->pKey;
    int nRec = (int)pPayload->nKey;
    int nEncField = isIndex ? 0 : (splitKey ? nKeyField : 0);
    int nWantField = nEncField > 0 ? nEncField
        : (pCur->pKeyInfo ? (int)pCur->pKeyInfo->nAllField : 0);
    int bHasReal = 0;
    if( pPayload->aMem && nWantField>0 && (int)pPayload->nMem>=nWantField
     && pCur->pKeyInfo && (kiFlags & CUR_KI_ALL_BINARY_ASC)!=0 ){
      rc = sortKeyFromMemBinaryAscOffs(
          pPayload->aMem, nWantField, pCur->pKeyInfo->enc,
          aLocalSortKey, nLocalCap, &nSortKey,
          (isIndex && pCur->syncParentRoot && nWantField<=8) ? aOff : 0);
      if( rc==SQLITE_OK ){ pSortKey = aLocalSortKey; if( isIndex && pCur->syncParentRoot && nWantField<=8 ) nOffField = nWantField; }
    }else if( pRec && nRec>=2 && pRec[0]==2
     && pRec[1]>=1 && pRec[1]<=9 && pRec[1]!=7 ){
      rc = sortKeyFromIntRecordLocal(
          pCur, pRec, nRec, nEncField, aLocalSortKey, nLocalCap, &nSortKey);
      if( rc==SQLITE_OK ) pSortKey = aLocalSortKey;
    }else{
      rc = SQLITE_NOTFOUND;
    }
    if( rc==SQLITE_NOTFOUND ){
      if( !pRec ) return SQLITE_NOTFOUND;
      if( pCur->pSeekSortKey==pCur->aSeekSortKey ){
        pCur->pSeekSortKey = 0;
        pCur->nSeekSortKeyAlloc = 0;
      }
      rc = sortKeyFromRecordPrefixCollLocal(
          pRec, nRec, nEncField, pCur->pKeyInfo,
          aLocalSortKey, nLocalCap,
          &pCur->pSeekSortKey, &pCur->nSeekSortKeyAlloc,
          &pSortKey, &nSortKey, &bHasReal);
    }
    if( splitKey ){
      /* The sort key alone rebuilds the key columns unless one of them
      ** needs its record bytes. */
      bKeyOnly = !isIndex && !storePayload && !bHasReal;
      storePayload = 1;
    }else if( !storePayload && bHasReal ){
      /* Sort keys collapse INTEGER/integral REAL; keep the record if REAL
      ** type must survive reconstruction. */
      storePayload = 1;
    }
  }
  if( rc==SQLITE_OK ){
    const u8 *pCurrentKey = 0;
    int nCurrentKey = 0;
    int sameKey = 0;
    if( pCur->eState==CURSOR_VALID ){
      int rcKey = currentMergedKey(pCur, &pCurrentKey, &nCurrentKey);
      if( rcKey!=SQLITE_OK && rcKey!=SQLITE_NOTFOUND ) rc = rcKey;
    }
    if( rc==SQLITE_OK ){
      sameKey = pCurrentKey!=0
             && nCurrentKey==nSortKey
             && memcmp(pCurrentKey, pSortKey, nSortKey)==0;
    }
    if( rc==SQLITE_OK && !isIndex && splitKey ){
      if( pCurrentKey && nCurrentKey>nSortKey
       && memcmp(pCurrentKey, pSortKey, nSortKey)==0
       && sortKeyByteStartsField(pCurrentKey[nSortKey]) ){
        rc = prollyMutMapDelete(pCur->pMutMap, pCurrentKey, nCurrentKey, 0);
      }else if( seekResult==0 && !(flags & BTREE_ISUPDATE) && !sameKey ){
        ProllyCursor base;
        int res;
        prollyCursorInit(&base, pCur->pBt->pStore, &pCur->pBt->cache,
                         &pCur->pCur.root, pCur->pCur.flags);
        rc = prollyCursorSeekBlob(&base, pSortKey, nSortKey, &res);
        if( rc==SQLITE_OK && res>0 && prollyCursorIsValid(&base) ){
          const u8 *pKey;
          int nKey;
          prollyCursorKey(&base, &pKey, &nKey);
          if( nKey>nSortKey && memcmp(pKey, pSortKey, nSortKey)==0
           && sortKeyByteStartsField(pKey[nSortKey]) ){
            rc = prollyMutMapDelete(pCur->pMutMap, pKey, nKey, 0);
          }
        }
        prollyCursorClose(&base);
      }
    }
    if( rc==SQLITE_OK && storePayload ){
      if( !isIndex && !sameKey && !recordMayEndInNull(pStoredPayload, nStoredPayload)
       && (!bKeyOnly || recordHasMoreFields(pStoredPayload, nStoredPayload, nKeyField))
       && ((flags & BTREE_REWRITE) || !pCur->pMutMap
           || (seekResult!=0 && !pCur->pMutMap->bHasDelete)
           || prollyHashIsEmpty(&pCur->pCur.root)) ){
        bKeyOnly = 0;
      }else{
        rc = btreeCanonicalizeBlobKeyInsert(
            pCur, pSortKey, nSortKey, sameKey, isIndex, nKeyField,
            flags, seekResult, &storePayload, &bKeyOnly,
            &pStoredPayload, &nStoredPayload, ppKeep, ppCanon);
      }
    }
  }
  if( rc==SQLITE_OK ){
    int bDone = 0, bLockstep = pCur->bNextInsertLockstep;
    const u8 *pVal = storePayload ? pStoredPayload : NULL;
    int nVal = storePayload ? nStoredPayload : 0;
    pCur->bNextInsertLockstep = 0;
    if( pCur->pBt->nIncrblobCur && !(pCur->curFlags & BTCF_Incrblob) ){
      prollyInvalidateIncrblobCursorsByKey(pCur->pBt, pCur->pgnoRoot, pSortKey, nSortKey);
    }
    if( isIndex ){
      if( !bLockstep ) pCur->pMutMap->syncTableRoot = 0;
      else rc = prollyTrySyncedIndexInsert(pCur, pPayload, pSortKey, nSortKey,
          nOffField>0 ? aOff : 0, nOffField, pVal, nVal, ppInsertedEntry, &bDone);
    }else{
      rc = prollyTryProbeMissInsertBlob(pCur, pSortKey, nSortKey, pVal, nVal, flags, ppInsertedEntry, &bDone);
    }
    if( rc==SQLITE_OK && !bDone ){
      if( cursorMatchesExactMiss(pCur, pSortKey, nSortKey, 0) ){
        if( flags & BTREE_SAVEPOSITION ) pCur->pMutMap->preferSorted = 0;
        rc = prollyMutMapInsertAbsentGetEntryHint(pCur->pMutMap, pSortKey, nSortKey, 0,
            pVal, nVal, pCur->mmMissKeyHash, pCur->mmMissHashSlot, pCur->mmMissHashGen, ppInsertedEntry);
      }else if( pCur->mmActive && !pCur->mmPhysActive
             && pCur->mergeSrc==MERGE_SRC_TREE && !pCur->pMutMap->orderDirty ){
        int hintIdx = pCur->mergeStepDir < 0 ? pCur->mmIdx + 1 : pCur->mmIdx;
        rc = prollyMutMapInsertAtOrderIdx(pCur->pMutMap, hintIdx, pSortKey, nSortKey, 0,
            pVal, nVal, ppInsertedEntry, pInsertedOrderIdx);
      }else{
        rc = prollyMutMapInsertGetEntry(pCur->pMutMap, pSortKey, nSortKey, 0, pVal, nVal, ppInsertedEntry);
      }
    }
  }
  if( rc==SQLITE_OK && (kiFlags & CUR_KI_ALL_BINARY_ASC)==0 ){
    if( kiFlags & CUR_KI_HAS_NOCASE ) rc = doltliteBtreeNocaseNulInsert(pCur, (const u8*)pPayload->pKey, (int)pPayload->nKey);
    if( rc==SQLITE_OK && (kiFlags & CUR_KI_HAS_DESC) ) rc = doltliteBtreeNumericDescInsert(pCur, pSortKey, nSortKey);
  }
  *ppSortKey = pSortKey; *pnSortKey = nSortKey;
  return rc;
}

static void bindCursorToInsertedMutEntry(
  BtCursor *pCur, ProllyMutMapEntry *pEntry, int bTreeMatches, int insertedOrderIdx
){
  ProllyMutMap *pMap = pCur->pMutMap;
  int phys = (int)(pEntry - pMap->aEntries);
  if( insertedOrderIdx >= 0 && !pMap->orderDirty ){
    pCur->mmIdx = insertedOrderIdx; pCur->mmPhysIdx = -1; pCur->mmPhysActive = 0;
  }else if( !pMap->keepSorted && pMap->appendSorted && phys==pMap->nEntries-1 ){
    pCur->mmIdx = phys; pCur->mmPhysIdx = -1; pCur->mmPhysActive = 0;
  }else{
    pCur->mmIdx = -1; pCur->mmPhysIdx = phys; pCur->mmPhysActive = 1;
  }
  pCur->mmActive = 1; pCur->mergeSrc = bTreeMatches ? MERGE_SRC_BOTH : MERGE_SRC_MUT;
  pCur->deferredTreeSeek = bTreeMatches ? 0 : 1; pCur->mergeStepDir = 0;
  pCur->curFlags &= ~BTCF_AtLast; pCur->eState = CURSOR_VALID;
}

static int btCursorFinishDeferredInsert(
  BtCursor *pCur, const BtreePayload *pPayload, int flags,
  const u8 *pInsertedPayload, int nInsertedPayload,
  const u8 *pSortKey, int nSortKey,
  ProllyMutMapEntry *pInsertedEntry, int insertedOrderIdx
){
  int rc = SQLITE_OK;

  if( (flags & BTREE_SAVEPOSITION) && pCur->curIntKey ){
    pCur->eState = CURSOR_VALID;
    pCur->curFlags |= BTCF_ValidNKey;
    pCur->cachedIntKey = pPayload->nKey;
    if( pPayload->nZero == 0 && pInsertedEntry ){
      int bTreeMatches = prollyCursorIsValid(&pCur->pCur)
          && prollyCursorIntKey(&pCur->pCur)==pPayload->nKey;
      if( !bTreeMatches && prollyCursorIsValid(&pCur->pCur) ){
        prollyCursorReleaseAll(&pCur->pCur);
      }
      CLEAR_CACHED_PAYLOAD(pCur);
      bindCursorToInsertedMutEntry(pCur, pInsertedEntry, bTreeMatches,
                                   insertedOrderIdx);
      pCur->flushSeekEdits = 0;
      return SQLITE_OK;
    }
    if( pPayload->nZero > 0 ){
      rc = cacheCursorPayloadZeroTail(pCur, pInsertedPayload,
                                      nInsertedPayload,
                                      (i64)pPayload->nZero);
    }else{
      rc = cacheCursorPayloadCopy(pCur, pInsertedPayload,
                                  nInsertedPayload);
    }
    if( rc!=SQLITE_OK ) return rc;

    if( prollyCursorIsValid(&pCur->pCur)
     && (prollyCursorIntKey(&pCur->pCur)!=pPayload->nKey
         || (nInsertedPayload==0 && pPayload->nZero==0)) ){
      prollyCursorReleaseAll(&pCur->pCur);
    }
    pCur->mmActive = 0;
    pCur->deferredTreeSeek = 0;
    pCur->curFlags &= ~BTCF_AtLast;
    pCur->flushSeekEdits = 0;
  } else if( (flags & BTREE_SAVEPOSITION) && !pCur->curIntKey ){
    ProllyMutMapEntry *pEntry = pInsertedEntry;
    CLEAR_CACHED_PAYLOAD(pCur);
    if( !pEntry ){
      rc = prollyMutMapFindRc(pCur->pMutMap, pSortKey, nSortKey, 0, &pEntry);
    }
    if( rc!=SQLITE_OK ) return rc;
    if( pEntry ){
      int bTreeMatches = 0;
      if( prollyCursorIsValid(&pCur->pCur) ){
        const u8 *pTreeKey;
        int nTreeKey;
        prollyCursorKey(&pCur->pCur, &pTreeKey, &nTreeKey);
        bTreeMatches = (nTreeKey==pEntry->nKey
            && memcmp(pTreeKey, pEntry->pKey, nTreeKey)==0);
      }
      bindCursorToInsertedMutEntry(pCur, pEntry, bTreeMatches, insertedOrderIdx);
    }else{
      pCur->mmActive = 0;
      pCur->deferredTreeSeek = 0;
      pCur->eState = pCur->pCur.eState==PROLLY_CURSOR_VALID
                   ? CURSOR_SKIPNEXT : CURSOR_INVALID;
      pCur->skipNext = pCur->eState==CURSOR_SKIPNEXT ? 1 : 0;
    }
    pCur->flushSeekEdits = 0;
  } else {
    CLEAR_CACHED_PAYLOAD(pCur);
    pCur->eState = CURSOR_INVALID;
    pCur->flushSeekEdits = 0;
  }
  return SQLITE_OK;
}

static void finishBlobInsertRowid(
  BtCursor *pCur, const u8 *pSortKey, int nSortKey,
  int bWantRowid, i64 *pRowid, int *pbHasRowid
){
  u64 h;
  if( !bWantRowid || !pRowid || !pbHasRowid || pCur->curIntKey
   || !pCur->pKeyInfo || !pCur->isTableRoot || nSortKey<=0
   || (pCur->pKeyInfo->nKeyField==1
       && (pSortKey[0]==SORTKEY_NUM || pSortKey[0]==(u8)~SORTKEY_NUM)) ) return;
  if( bWantRowid==2 && pCur->pBtree->db
   && nSortKey<=(int)sizeof(pCur->pBtree->db->aLastRowidSortKey) ){
    sqlite3 *db = pCur->pBtree->db;
    memcpy(db->aLastRowidSortKey, pSortKey, (size_t)nSortKey);
    db->nLastRowidSortKey = (u8)nSortKey; *pbHasRowid = 2;
    return;
  }
  h = ((u64)prollyXXH32Inline(pSortKey, nSortKey, 0)<<32)
    | (u64)prollyXXH32Inline(pSortKey, nSortKey, 0x9e3779b9U);
  h &= ((u64)1<<63)-1;
  *pRowid = h ? (i64)h : 1; *pbHasRowid = 1;
}

void doltliteFlushLastRowid(sqlite3 *db){
  int n = (int)db->nLastRowidSortKey;
  if( n>0 ){
    u64 h = ((u64)prollyXXH32Inline(db->aLastRowidSortKey, n, 0)<<32)
          | (u64)prollyXXH32Inline(db->aLastRowidSortKey, n, 0x9e3779b9U);
    h &= ((u64)1<<63)-1;
    db->lastRowid = h ? (i64)h : 1; db->nLastRowidSortKey = 0;
  }
}

static int btCursorInsertImpl(
  BtCursor *pCur, const BtreePayload *pPayload, int flags, int seekResult,
  u8 **ppKeep, u8 **ppCanon, int bWantRowid, i64 *pRowid, int *pbHasRowid
){
  int rc, bDeferredSeek = pCur->deferredMergedSeek;
  const u8 *pInsertedPayload = 0;
  int nInsertedPayload = 0, insertedOrderIdx = -1;
  ProllyMutMapEntry *pInsertedEntry = 0;
  u8 aLocalSortKey[128];
  const u8 *pSortKey = 0;
  int nSortKey = 0;

  pCur->deferredMergedSeek = 0;
  if( flags & BTREE_PREFORMAT ){
    return SQLITE_OK;
  }
  if( (flags & BTREE_SAVEPOSITION)
   && pCur->eState==CURSOR_REQUIRESEEK ){
    rc = restoreCursorPosition(pCur, 0);
    if( rc!=SQLITE_OK ) return rc;
  }

  assert( pCur->pBtree->inTrans==TRANS_WRITE );
  assert( pCur->curFlags & BTCF_WriteFlag );

  rc = prollyPrepareCursorWrite(pCur);
  if( rc!=SQLITE_OK ) return rc;

  if( pCur->curIntKey ){
    if( pPayload->pKey!=0 || pCur->pKeyInfo!=0 ){
      return SQLITE_CORRUPT_PGNO(pCur->pgnoRoot);
    }
    rc = btCursorInsertIntKey(pCur, pPayload, flags, bDeferredSeek,
                              ppKeep, ppCanon,
                              &pInsertedPayload, &nInsertedPayload,
                              &pInsertedEntry, &insertedOrderIdx);
    if( rc==SQLITE_OK && !(flags & BTREE_ISUPDATE)
     && pCur->pgnoRoot > 1 && pPayload->nKey > 0 ){
      sqlite3 *db = pCur->pBtree->db;
      if( !db || (db->mDbFlags & DBFLAG_Vacuum)==0 ){
        struct TableEntry *pTE = cursorTableEntry(pCur);
        if( pTE && (!pTE->bHasMaxInsertedRowid
                    || pPayload->nKey > pTE->iMaxInsertedRowid) ){
          pTE->iMaxInsertedRowid = pPayload->nKey;
          pTE->bHasMaxInsertedRowid = 1;
        }
      }
    }
  } else {
    if( pPayload->pKey==0 && pCur->pKeyInfo==0 ){
      return SQLITE_CORRUPT_PGNO(pCur->pgnoRoot);
    }
    rc = btCursorInsertBlobKey(pCur, pPayload, flags, seekResult,
                               aLocalSortKey, (int)sizeof(aLocalSortKey),
                               ppKeep, ppCanon, &pSortKey, &nSortKey,
                               &pInsertedEntry, &insertedOrderIdx);
  }
  if( rc!=SQLITE_OK ){
    return rc;
  }

  if( pCur->pgnoRoot > 1 && !mutMapShouldDrain(pCur) ){
    rc = btCursorFinishDeferredInsert(pCur, pPayload, flags,
                                      pInsertedPayload, nInsertedPayload,
                                      pSortKey, nSortKey, pInsertedEntry,
                                      insertedOrderIdx);
    if( rc==SQLITE_OK && bWantRowid ){
      finishBlobInsertRowid(pCur, pSortKey, nSortKey, bWantRowid, pRowid, pbHasRowid);
    }
    return rc;
  }

  CLEAR_CACHED_PAYLOAD(pCur);
  rc = flushMutMap(pCur);
  if( rc!=SQLITE_OK ) return rc;
  rebindCursorAfterFlush(pCur);
  if( pCur->curIntKey ){
    int res = 0;
    rc = prollyCursorSeekInt(&pCur->pCur, pPayload->nKey, &res);
    if( rc==SQLITE_OK ){
      pCur->eState = CURSOR_VALID;
      if( res==0 ){
        pCur->curFlags |= BTCF_ValidNKey;
        pCur->cachedIntKey = pPayload->nKey;
      }
    }
  } else {
    int res = 0;
    /* The tree holds sort keys; the payload is the record it came from. */
    rc = prollyCursorSeekBlob(&pCur->pCur, pSortKey, nSortKey, &res);
    if( rc==SQLITE_OK ){
      pCur->eState = CURSOR_VALID;
      if( bWantRowid ){
        finishBlobInsertRowid(pCur, pSortKey, nSortKey, bWantRowid, pRowid, pbHasRowid);
      }
    }
  }

  return rc;
}

int flushIfNeeded(BtCursor *pCur){
  int rc;
  struct TableEntry *pTE;

  PROLLY_ASSERT_CURSOR_OWNED(pCur);
  if( !pCur->pMutMap || prollyMutMapIsEmpty(pCur->pMutMap) ){
    return SQLITE_OK;
  }
  PROLLY_ASSERT_WRITE_TXN(pCur->pBtree);

  {
    BtCursor *p;
    for(p = pCur->pBt->pCursor; p; p = p->pNext){
      if( p->pBtree==pCur->pBtree && p->pgnoRoot==pCur->pgnoRoot
       && p->isPinned ){
        return SQLITE_CONSTRAINT_PINNED;
      }
    }
    for(p = pCur->pBt->pCursor; p; p = p->pNext){
      if( p->pBtree==pCur->pBtree
       && p!=pCur
       && p->pgnoRoot==pCur->pgnoRoot ){
        if( p->eState==CURSOR_VALID || p->eState==CURSOR_SKIPNEXT ){
          rc = saveCursorPosition(p);
          if( rc!=SQLITE_OK ) return rc;
        } else if( p->eState!=CURSOR_REQUIRESEEK
                && p->eState!=CURSOR_INVALID ){
          CLEAR_CACHED_PAYLOAD(p);
          prollyCursorReleaseAll(&p->pCur);
        }
      }
    }
  }

  /* Save this cursor too; callback-driven COMMIT can keep it live. */
  if( pCur->eState==CURSOR_VALID || pCur->eState==CURSOR_SKIPNEXT ){
    rc = saveCursorPosition(pCur);
    if( rc!=SQLITE_OK ) return rc;
  }

  CLEAR_CACHED_PAYLOAD(pCur);
  rc = flushMutMap(pCur);
  if( rc!=SQLITE_OK ) return rc;

  pTE = rebindCursorAfterFlush(pCur);
  /* Flush emptied the map; drop stale mmActive/mmIdx. */
  refreshCursorMutMapAliases(pCur->pBtree, pCur->pBt, pCur->pgnoRoot,
                             pTE ? (ProllyMutMap*)pTE->pPending : 0);
  if( pCur->eState!=CURSOR_REQUIRESEEK && pCur->eState!=CURSOR_FAULT ){
    pCur->eState = CURSOR_INVALID;
  }
  return SQLITE_OK;
}

int flushScanDeletes(BtCursor *pCur){
  ProllyMutMap *pMap;
  BtCursor *p;
  int rc;
  pMap = pCur->pMutMap;
  /* Charge compaction to repeated tombstone scans, not point misses. */
  if( !pMap || pMap->nScanSkip<64
   || pMap->nScanSkip<(u64)pMap->nEntries*2 ) return SQLITE_OK;
  /* A read must leave a positioned sibling alone: the VDBE compares against
  ** it and holds its payload without restoring it first. */
  if( pCur->isPinned ) return SQLITE_OK;
  for(p=pCur->pBt->pCursor; p; p=p->pNext){
    if( p!=pCur && p->pBtree==pCur->pBtree && p->pgnoRoot==pCur->pgnoRoot
     && (p->isPinned || p->eState==CURSOR_VALID
         || p->eState==CURSOR_SKIPNEXT) ){
      return SQLITE_OK;
    }
  }
  rc = syncBtreeSavepoints(pCur->pBtree);
  if( rc!=SQLITE_OK ) return rc;
  return flushIfNeeded(pCur);
}

int flushAllPending(Btree *pBtree, BtShared *pBt, Pgno iTable){
  BtCursor *p;
  int rc;

  assert( pBtree!=0 && pBt!=0 );
  assert( pBtree->pBt==pBt );
  PROLLY_ASSERT_WRITE_TXN(pBtree);
  for(p = pBt->pCursor; p; p = p->pNext){
    if( p->pBtree==pBtree && (iTable==0 || p->pgnoRoot==iTable) ){
      rc = flushIfNeeded(p);
      if( rc!=SQLITE_OK ) return rc;
    }
  }

  rc = flushDeferredEdits(pBtree, pBt);
  if( rc!=SQLITE_OK ) return rc;

  return SQLITE_OK;
}

int flushDeferredEdits(Btree *pBtree, BtShared *pBt){
  int rc = SQLITE_OK;
  if( pBtree ){
    int i;
    rc = flushDeferredEditsBatch(pBtree, pBt);
    if( rc!=SQLITE_OK ) return rc;
    for(i=0; i<pBtree->cat.n; i++){
      struct TableEntry *pTE = &pBtree->cat.a[i];
      rc = flushPendingForTable(pBtree, pBt, pTE, 0);
      if( rc!=SQLITE_OK ) return rc;
    }
    rc = doltliteBtreeFlushPendingSequences(pBtree);
  }
  return rc;
}

int prollyFlushAndRebindAfterDelete(BtCursor *pCur){
  int rc;

  CLEAR_CACHED_PAYLOAD(pCur);
  rc = flushMutMap(pCur);
  if( rc!=SQLITE_OK ){
    return rc;
  }
  rebindCursorAfterFlush(pCur);
  pCur->curFlags &= ~(BTCF_ValidNKey|BTCF_AtLast);
  return rc;
}

static int mutMapDeleteCursorKey(
  BtCursor *pCur,
  const u8 *pKey,
  int nKey,
  i64 iKey,
  ProllyMutMapEntry **ppDelEntry
){
  if( cursorMatchesExactMiss(pCur, pKey, nKey, iKey) ){
    return prollyMutMapDeleteAbsentEntryHint(
        pCur->pMutMap, pKey, nKey, iKey,
        pCur->mmMissKeyHash, pCur->mmMissHashSlot, pCur->mmMissHashGen,
        ppDelEntry);
  }
  if( pCur->mmActive
   && pCur->mmPhysActive
   && pCur->pMutMap
   && (pCur->mergeSrc==MERGE_SRC_MUT || pCur->mergeSrc==MERGE_SRC_BOTH) ){
    ProllyMutMapEntry *pEntry;
    int rc = currentMutMapEntry(pCur, &pEntry);
    int keyMatches;
    if( rc!=SQLITE_OK ) return rc;
    keyMatches = pCur->curIntKey
      ? (prollyMutMapEntryIntKey(pEntry)==iKey)
      : (pEntry->nKey==nKey && nKey>0 && memcmp(pEntry->pKey, pKey, nKey)==0);
    if( pEntry->op==PROLLY_EDIT_INSERT && keyMatches ){
      *ppDelEntry = pEntry;
      return prollyMutMapDeleteEntry(pCur->pMutMap, pEntry);
    }
  }
  return prollyMutMapDeleteGetEntry(pCur->pMutMap, pKey, nKey, iKey,
                                    ppDelEntry);
}

static int prollyBtCursorInsertWithRowid(
  BtCursor *pCur,
  const BtreePayload *pPayload,
  int flags,
  int seekResult,
  int bWantRowid,
  i64 *pRowid,
  int *pbHasRowid
){
  u8 *pKeep = 0;
  u8 *pCanon = 0;
  int rc;
  if( pCur->eState==CURSOR_FAULT && pCur->bCatalogGone ){
    return doltliteBtreeCursorFaultCode(pCur);
  }
  pCur->pBtree->bTxnWrote = 1;
  rc = btCursorInsertImpl(pCur, pPayload, flags, seekResult,
                          &pKeep, &pCanon, bWantRowid, pRowid, pbHasRowid);
  sqlite3_free(pKeep);
  sqlite3_free(pCanon);
  return rc;
}

int prollyBtCursorInsert(
  BtCursor *pCur,
  const BtreePayload *pPayload,
  int flags,
  int seekResult
){
  return prollyBtCursorInsertWithRowid(pCur, pPayload, flags, seekResult, 0, 0, 0);
}

int doltliteBtreeInsertWithRowid(
  BtCursor *pCur,
  const BtreePayload *pPayload,
  int flags,
  int seekResult,
  int bWantRowid,
  i64 *pRowid,
  int *pbHasRowid
){
  if( pbHasRowid ) *pbHasRowid = 0;
  if( !pCur ) return SQLITE_OK;
  if( pCur->pCurOps!=&prollyCursorOps ){
    flags &= ~(BTREE_ISUPDATE|BTREE_REWRITE);
    return btreeReadResult(pCur->pBtree,
        pCur->pCurOps->xInsert(pCur, pPayload, flags, seekResult));
  }
  return btreeReadResult(pCur->pBtree,
      prollyBtCursorInsertWithRowid(pCur, pPayload, flags, seekResult,
                                    bWantRowid,
                                    bWantRowid ? pRowid : 0,
                                    bWantRowid ? pbHasRowid : 0));
}

int sqlite3BtreeInsert(
  BtCursor *pCur,
  const BtreePayload *pPayload,
  int flags,
  int seekResult
){
  return doltliteBtreeInsertWithRowid(pCur, pPayload, flags, seekResult, 0, 0, 0);
}

static int copyDeleteKeyBuf(
  const u8 *pSrc, int nSrc, u8 *aLocal, int nLocalCap,
  u8 **ppOut, int *pnOut, int *pOwned, int *pHas
){
  u8 *pCopy = nSrc<=nLocalCap ? aLocal : sqlite3_malloc(nSrc);
  if( !pCopy ) return SQLITE_NOMEM;
  if( nSrc>nLocalCap ) *pOwned = 1;
  if( nSrc>0 ) memcpy(pCopy, pSrc, nSrc);
  *ppOut = pCopy; *pnOut = nSrc; *pHas = 1;
  return SQLITE_OK;
}

static int captureDeleteCursorKey(
  BtCursor *pCur, u8 flags, u8 *aLocal, int nLocalCap,
  i64 *pSavedIntKey, u8 **ppSavedDelKey, int *pnSavedDelKey,
  int *pSavedDelKeyOwned, int *pHasSavedKey
){
  int rc;
  if( pCur->curIntKey ){
    return cursorCurrentIntKey(pCur, pSavedIntKey, pHasSavedKey);
  }
  if( pCur->nSeekSortKey>0 && pCur->nSeekKeyField==0
   && ((flags & BTREE_AUXDELETE) || cachedSeekKeyMatchesCurrent(pCur)) ){
    *ppSavedDelKey = pCur->pSeekSortKey; *pnSavedDelKey = pCur->nSeekSortKey;
    *pHasSavedKey = 1;
    return SQLITE_OK;
  }
  if( pCur->mmActive
   && (pCur->mergeSrc==MERGE_SRC_MUT || pCur->mergeSrc==MERGE_SRC_BOTH) ){
    ProllyMutMapEntry *e;
    rc = currentMutMapEntry(pCur, &e);
    if( rc!=SQLITE_OK ) return rc;
    return copyDeleteKeyBuf(e->pKey, e->nKey, aLocal, nLocalCap,
                            ppSavedDelKey, pnSavedDelKey,
                            pSavedDelKeyOwned, pHasSavedKey);
  }
  if( pCur->pCachedPayload && pCur->nCachedPayload > 0
   && !prollyCursorIsValid(&pCur->pCur) ){
    int nDelKeyField = (pCur->pKeyInfo
        && pCur->pKeyInfo->nKeyField < pCur->pKeyInfo->nAllField
        && pCur->isTableRoot) ? (int)pCur->pKeyInfo->nKeyField : 0;
    CLEAR_CACHED_SEEK_KEY(pCur);
    if( pCur->pSeekSortKey==pCur->aSeekSortKey ){
      pCur->pSeekSortKey = 0; pCur->nSeekSortKeyAlloc = 0;
    }
    rc = sortKeyFromRecordPrefixCollBuffer(
        pCur->pCachedPayload, pCur->nCachedPayload, nDelKeyField,
        pCur->pKeyInfo, &pCur->pSeekSortKey, &pCur->nSeekSortKeyAlloc,
        pnSavedDelKey);
    if( rc!=SQLITE_OK ) return rc;
    *ppSavedDelKey = pCur->pSeekSortKey; *pHasSavedKey = 1;
    return SQLITE_OK;
  }
  if( prollyCursorIsValid(&pCur->pCur) ){
    const u8 *pTmp;
    int nTmp;
    prollyCursorKey(&pCur->pCur, &pTmp, &nTmp);
    return copyDeleteKeyBuf(pTmp, nTmp, aLocal, nLocalCap,
                            ppSavedDelKey, pnSavedDelKey,
                            pSavedDelKeyOwned, pHasSavedKey);
  }
  return SQLITE_OK;
}

static int btreeDeleteImmediateAndReseek(
  BtCursor *pCur,
  u8 flags,
  const u8 *pKey,
  int nKey,
  i64 iKey
){
  int rc = prollyFlushAndRebindAfterDelete(pCur);
  if( rc!=SQLITE_OK ) return rc;
  CLEAR_CACHED_SEEK_KEY(pCur);

  if( flags & BTREE_SAVEPOSITION ){
    int res = 0;
    if( pCur->curIntKey ){
      rc = prollyCursorSeekInt(&pCur->pCur, iKey, &res);
    } else if( pKey && nKey > 0 ){
      u8 *pReseek = sqlite3_malloc(nKey);
      if( pReseek ){
        memcpy(pReseek, pKey, nKey);
        rc = prollyCursorSeekBlob(&pCur->pCur, pReseek, nKey, &res);
        sqlite3_free(pReseek);
      } else {
        rc = SQLITE_NOMEM;
      }
    } else {
      rc = SQLITE_OK;
      res = -1;
    }
    if( rc==SQLITE_OK && prollyCursorIsValid(&pCur->pCur) ){
      pCur->eState = CURSOR_SKIPNEXT;
      pCur->skipNext = (res>=0) ? 1 : -1;
    } else {
      pCur->eState = CURSOR_INVALID;
    }
  } else {
    pCur->eState = CURSOR_INVALID;
    rc = SQLITE_OK;
  }
  return rc;
}

int prollyBtCursorDelete(BtCursor *pCur, u8 flags){
  int rc;
  const u8 *pKey = 0;
  int nKey = 0;
  i64 iKey = 0;

  u8 aLocalDelKey[128];
  u8 *pSavedDelKey = 0;
  int nSavedDelKey = 0;
  int savedDelKeyOwned = 0;
  i64 savedIntKey = 0;
  int hasSavedKey = 0;
  int bTreeAtKey = 0;
  ProllyMutMapEntry *pDelEntry = 0;

  if( pCur->eState==CURSOR_FAULT ){
    return doltliteBtreeCursorFaultCode(pCur);
  }
  pCur->deferredMergedSeek = 0;

  assert( pCur->pBtree->inTrans==TRANS_WRITE );
  assert( pCur->curFlags & BTCF_WriteFlag );
  pCur->pBtree->bTxnWrote = 1;

  if( pCur->eState==CURSOR_REQUIRESEEK ){
    rc = restoreCursorPosition(pCur, 0);
    if( rc!=SQLITE_OK || pCur->eState!=CURSOR_VALID ) return rc;
  }else if( pCur->eState==CURSOR_SKIPNEXT ){
    pCur->eState = CURSOR_VALID;
    pCur->skipNext = 0;
  }else if( pCur->eState==CURSOR_INVALID ){

  }else if( pCur->eState!=CURSOR_VALID ){
    return SQLITE_CORRUPT_BKPT;
  }

  if( pCur->eState==CURSOR_VALID || pCur->eState==CURSOR_INVALID ){
    rc = captureDeleteCursorKey(pCur, flags, aLocalDelKey,
                                (int)sizeof(aLocalDelKey),
                                &savedIntKey, &pSavedDelKey,
                                &nSavedDelKey, &savedDelKeyOwned, &hasSavedKey);
    if( rc!=SQLITE_OK ) return rc;
  }

  rc = prollyPrepareCursorWrite(pCur);
  if( rc!=SQLITE_OK ) goto delete_cleanup;

  if( pCur->pBt->nIncrblobCur && hasSavedKey ){
    if( pCur->curIntKey ){
      prollyInvalidateIncrblobCursors(pCur->pBt, pCur->pgnoRoot, savedIntKey, 0);
    }else{
      prollyInvalidateIncrblobCursorsByKey(
          pCur->pBt, pCur->pgnoRoot, pSavedDelKey, nSavedDelKey);
    }
  }

  /* No key: no-op. Falling through would delete rowid 0 or ''. */
  if( !hasSavedKey ){
    rc = SQLITE_OK;
    goto delete_cleanup;
  }
  if( pCur->curIntKey ){
    iKey = savedIntKey;
  }else{
    pKey = pSavedDelKey;
    nKey = nSavedDelKey;
  }
  rc = mutMapDeleteCursorKey(pCur, pKey, nKey, iKey, &pDelEntry);

  if( rc!=SQLITE_OK ) goto delete_cleanup;
  if( pDelEntry && prollyCursorIsValid(&pCur->pCur) ){
    struct TableEntry *pTE = cursorTableEntry(pCur);
    int bAtKey;
    if( pCur->curIntKey ){
      bAtKey = prollyCursorIntKey(&pCur->pCur)==iKey;
    }else{
      const u8 *pTreeKey;
      int nTreeKey;
      prollyCursorKey(&pCur->pCur, &pTreeKey, &nTreeKey);
      bAtKey = nTreeKey==nKey && memcmp(pTreeKey, pKey, nKey)==0;
    }
    if( bAtKey && pTE && pCur->pMutMap==pTE->pPending
     && prollyHashCompare(&pCur->pCur.root, &pTE->root)==0 ){
      prollyMutMapNoteInTree(pCur->pMutMap, pDelEntry, &pTE->root);
      bTreeAtKey = 1;
    }
  }

  {
    int canDefer = (pCur->pgnoRoot > 1);
    if( canDefer && mutMapShouldDrain(pCur) ){
      canDefer = 0;
    }
    if( canDefer ){
      CLEAR_CACHED_PAYLOAD(pCur);
      CLEAR_CACHED_SEEK_KEY(pCur);
      pCur->curFlags &= ~(BTCF_ValidNKey|BTCF_AtLast);
      pCur->mmActive = 0;
      if( flags & BTREE_SAVEPOSITION ){
        pCur->flushSeekEdits = 1;
        if( pCur->curIntKey && hasSavedKey ){
          /* Hole at the deleted key; tree may sit past pending rows still owed. */
          pCur->cachedIntKey = iKey;
          pCur->curFlags |= BTCF_DeleteKey;
          pCur->eState = CURSOR_SKIPNEXT;
          pCur->skipNext = 0;
        }else if( !pCur->curIntKey && hasSavedKey && nKey>0 && pDelEntry
               && bTreeAtKey && pCur->pMutMap->nInserts==0 ){
          /* Delete-only MutMap: step tree cursor past tombstones directly so
          ** OP_Next does not sort the MutMap or re-descend the Prolly tree. */
          rc = advanceTreeCursor(pCur, 1);
          if( rc==SQLITE_OK ) rc = prollyCursorSkipDeleteOnlyTree(pCur, 1);
          if( rc!=SQLITE_OK ) goto delete_cleanup;
          if( prollyCursorIsValid(&pCur->pCur) ){
            pCur->eState = CURSOR_SKIPNEXT;
            pCur->skipNext = 1;
          }else{
            int empty = 1;
            rc = prollyCursorLast(&pCur->pCur, &empty);
            if( rc==SQLITE_OK && !empty ) rc = prollyCursorSkipDeleteOnlyTree(pCur, -1);
            if( rc!=SQLITE_OK ) goto delete_cleanup;
            if( !empty && prollyCursorIsValid(&pCur->pCur) ){
              pCur->eState = CURSOR_SKIPNEXT;
              pCur->skipNext = -1;
            }else{
              pCur->eState = CURSOR_INVALID;
              pCur->skipNext = 0;
            }
          }
        }else if( !pCur->curIntKey && hasSavedKey && nKey>0 && pDelEntry ){
          /* Park on the tombstone so the next step resumes here, not a stale key. */
          setCursorToMutMapMissingEntryPhys(
              pCur, (int)(pDelEntry - pCur->pMutMap->aEntries));
          pCur->deferredTreeSeek = 1;
          pCur->eState = CURSOR_SKIPNEXT;
          pCur->skipNext = 0;
        }else{
          pCur->eState = CURSOR_SKIPNEXT;
          pCur->skipNext = 0;
        }
      } else {
        pCur->eState = CURSOR_INVALID;
      }
      rc = SQLITE_OK;
      goto delete_cleanup;
    }
  }

  rc = btreeDeleteImmediateAndReseek(pCur, flags, pKey, nKey, iKey);

delete_cleanup:
  if( savedDelKeyOwned ) sqlite3_free(pSavedDelKey);
  return rc;
}

int sqlite3BtreeDelete(BtCursor *pCur, u8 flags){
  if( !pCur ) return SQLITE_OK;
  return btreeReadResult(pCur->pBtree, pCur->pCurOps->xDelete(pCur, flags));
}

int prollyBtCursorTransferRow(BtCursor *pDest, BtCursor *pSrc, i64 iKey){
  int rc;
  BtreePayload payload;
  assert( pSrc->eState==CURSOR_VALID );
  memset(&payload, 0, sizeof(payload));
  if( pDest->curIntKey ){
    const u8 *pVal; int nVal;
    rc = getCursorPayload(pSrc, &pVal, &nVal);
    if( rc!=SQLITE_OK ) return btreeReadResult(pSrc->pBtree, rc);
    payload.nKey = iKey; payload.pData = pVal; payload.nData = nVal;
  }else{
    const u8 *pKey; int nKey;
    rc = getCursorPayload(pSrc, &pKey, &nKey);
    if( rc!=SQLITE_OK ) return btreeReadResult(pSrc->pBtree, rc);
    payload.pKey = pKey; payload.nKey = nKey;
  }
  return sqlite3BtreeInsert(pDest, &payload, 0, 0);
}

#ifndef SQLITE_OMIT_INCRBLOB

static int prepareIncrblobCursor(BtCursor *pCur){
  if( pCur->eState==CURSOR_REQUIRESEEK ){
    int differentRow = 0;
    int rc = restoreCursorPosition(pCur, &differentRow);
    if( rc!=SQLITE_OK ) return rc;
    if( differentRow ){ pCur->eState = CURSOR_INVALID; return SQLITE_ABORT; }
  }
  if( pCur->eState==CURSOR_FAULT ) return pCur->skipNext ? pCur->skipNext : SQLITE_ABORT;
  return pCur->eState!=CURSOR_VALID ? SQLITE_ABORT : SQLITE_OK;
}

int prollyBtCursorPayloadChecked(BtCursor *pCur, u32 offset, u32 amt, void *pBuf){
  const u8 *pVal; int nVal, rc;
  rc = prepareIncrblobCursor(pCur);
  if( rc!=SQLITE_OK ) return rc;
  if( pCur->pCachedPayload && pCur->nCachedPayload > 0 ){
    if( (i64)offset + (i64)amt > (i64)pCur->nCachedPayload ) return SQLITE_CORRUPT_BKPT;
    if( amt>0 ) memcpy(pBuf, pCur->pCachedPayload + offset, amt);
    return SQLITE_OK;
  }
  if( pCur->curIntKey && pCur->mmActive
   && (pCur->mergeSrc==MERGE_SRC_MUT || pCur->mergeSrc==MERGE_SRC_BOTH) ){
    ProllyMutMapEntry *e;
    int rcEntry = currentMutMapEntry(pCur, &e);
    if( rcEntry!=SQLITE_OK ) return rcEntry;
    if( e && e->nZeroTail>0 ) return copyZeroTailPayload(e, offset, amt, pBuf);
    if( e ){
      if( (i64)offset + (i64)amt > (i64)e->nVal ) return SQLITE_CORRUPT_BKPT;
      memcpy(pBuf, e->pVal + offset, amt);
      return SQLITE_OK;
    }
  }
  if( pCur->curIntKey && pCur->pCur.eState==PROLLY_CURSOR_VALID ){
    const u8 *pTreeVal; int nTreeVal, nAvail;
    prollyBtreeCursorCurrentTreeValueSpan(pCur, &pTreeVal, &nTreeVal, &nAvail);
    if( nAvail<nTreeVal ) return prollyBtreeCursorCurrentTreeValueCopy(pCur, offset, amt, pBuf);
  }
  rc = getCursorPayload(pCur, &pVal, &nVal);
  if( rc!=SQLITE_OK ) return rc;
  if( (i64)offset + (i64)amt > (i64)nVal ) return SQLITE_CORRUPT_BKPT;
  memcpy(pBuf, pVal + offset, amt);
  return SQLITE_OK;
}

int sqlite3BtreePayloadChecked(BtCursor *pCur, u32 offset, u32 amt, void *pBuf){
  return btreeReadResult(pCur->pBtree,
      pCur->pCurOps->xPayloadChecked(pCur, offset, amt, pBuf));
}

int prollyBtCursorPutData(BtCursor *pCur, u32 offset, u32 amt, void *pBuf){
  int rc;
  const u8 *pVal;
  int nVal;
  u8 *pNew;
  i64 savedIntKey = 0;
  int hasSavedIntKey = 0;
  BtreePayload payload;

  rc = prepareIncrblobCursor(pCur);
  if( rc!=SQLITE_OK ) return rc;
  if( !(pCur->curFlags & BTCF_WriteFlag) ){
    return SQLITE_READONLY;
  }
  assert( pCur->curFlags & BTCF_Incrblob );
  pCur->pBtree->bTxnWrote = 1;

  /* Mutmap value lives in the pending map; the tree leaf is stale. */
  rc = getCursorPayload(pCur, &pVal, &nVal);
  if( rc!=SQLITE_OK ) return rc;

  if( (i64)offset + (i64)amt > (i64)nVal ){
    return SQLITE_CORRUPT_BKPT;
  }

  pNew = sqlite3_malloc(nVal);
  if( !pNew ) return SQLITE_NOMEM;
  memcpy(pNew, pVal, nVal);

  memcpy(pNew + offset, pBuf, amt);

  memset(&payload, 0, sizeof(payload));

  if( pCur->curIntKey ){
    rc = cursorCurrentIntKey(pCur, &payload.nKey, 0);
    if( rc!=SQLITE_OK ){
      sqlite3_free(pNew);
      return rc;
    }
    savedIntKey = payload.nKey;
    hasSavedIntKey = 1;
    payload.pData = pNew;
    payload.nData = nVal;
  } else {
    payload.pKey = pNew;
    payload.nKey = nVal;
  }

  rc = sqlite3BtreeInsert(pCur, &payload,
                          pCur->curIntKey ? BTREE_ISUPDATE : 0, 0);
  sqlite3_free(pNew);
  if( rc==SQLITE_OK && hasSavedIntKey ){
    ProllyMutMapEntry *pEntry = 0;
    if( pCur->pMutMap ){
      rc = prollyMutMapFindRc(pCur->pMutMap, 0, 0, savedIntKey, &pEntry);
    }
    if( rc==SQLITE_OK && pEntry && pEntry->op==PROLLY_EDIT_INSERT ){
      setCursorToMutMapEntryPhys(
          pCur, (int)(pEntry - pCur->pMutMap->aEntries));
      pCur->deferredTreeSeek = 1;
    }else if( rc==SQLITE_OK ){
      pCur->nKey = savedIntKey;
      pCur->pKey = 0;
      pCur->cachedIntKey = savedIntKey;
      pCur->curFlags |= BTCF_ValidNKey;
      pCur->eState = CURSOR_REQUIRESEEK;
    }
  }
  return rc;
}

int sqlite3BtreePutData(BtCursor *pCur, u32 offset, u32 amt, void *pBuf){
  return btreeReadResult(pCur->pBtree,
      pCur->pCurOps->xPutData(pCur, offset, amt, pBuf));
}

void prollyBtCursorIncrblobCursor(BtCursor *pCur){
  if( !(pCur->curFlags & BTCF_Incrblob) ){
    pCur->curFlags |= BTCF_Incrblob;
    pCur->pBt->nIncrblobCur++;
  }
}

void sqlite3BtreeIncrblobCursor(BtCursor *pCur){
  pCur->pCurOps->xIncrblobCursor(pCur);
}

#endif

#endif /* DOLTLITE_PROLLY */
