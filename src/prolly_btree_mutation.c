#ifdef DOLTLITE_PROLLY

#include "prolly_btree_int.h"
#include "prolly_diff.h"

static int keyInfoHasLossyCollation(const KeyInfo *pKeyInfo){
  int i;
  if( !pKeyInfo ) return 0;
  for(i=0; i<pKeyInfo->nAllField; i++){
    const CollSeq *pColl = pKeyInfo->aColl[i];
    if( !pColl || !pColl->zName ) continue;
    if( sqlite3StrICmp(pColl->zName, "NOCASE")==0
     || sqlite3StrICmp(pColl->zName, "RTRIM")==0 ){
      return 1;
    }
  }
  return 0;
}

int applyMutMapToTableRoot(
  BtShared *pBt,
  struct TableEntry *pTE,
  ProllyMutMap *pMap
){
  ProllyMutator mut;
  int rc;

  assert( pBt!=0 && pTE!=0 && pMap!=0 );
  memset(&mut, 0, sizeof(mut));
  mut.pStore = pBt->pStore;
  mut.pCache = &pBt->cache;
  mut.oldRoot = pTE->root;
  mut.pEdits = pMap;
  mut.flags = pTE->flags;

  rc = prollyMutateFlush(&mut);
  if( rc!=SQLITE_OK ) return rc;

  doltliteBtreeCarryNocaseNulMemo(pTE, pMap, &mut.newRoot);
  doltliteBtreeCarryNumericDescMemo(pTE, pMap, &mut.newRoot);
  pTE->root = mut.newRoot;
  return SQLITE_OK;
}

int cacheCursorPayloadCopy(BtCursor *pCur, const u8 *pData, int nData){
  u8 *pCopy = 0;
  if( nData>0 && nData<=PROLLY_NODE_VALUE_PREFIX ){
    pCopy = pCur->pReconPayload;
    if( pCur->nReconPayloadAlloc<nData ){
      pCopy = sqlite3_malloc(PROLLY_NODE_VALUE_PREFIX);
      if( !pCopy ) return SQLITE_NOMEM;
    }
    memmove(pCopy, pData, nData);
    CLEAR_CACHED_PAYLOAD(pCur);
    if( pCopy!=pCur->pReconPayload ){
      sqlite3_free(pCur->pReconPayload);
      pCur->pReconPayload = pCopy;
      pCur->nReconPayloadAlloc = PROLLY_NODE_VALUE_PREFIX;
    }
    pCur->pCachedPayload = pCopy;
    pCur->nCachedPayload = nData;
    pCur->cachedPayloadOwned = BTCACHE_BUFFER;
    return SQLITE_OK;
  }
  if( nData > 0 ){
    pCopy = sqlite3_malloc(nData);
    if( !pCopy ) return SQLITE_NOMEM;
    memcpy(pCopy, pData, nData);
  }
  CLEAR_CACHED_PAYLOAD(pCur);
  pCur->pCachedPayload = pCopy;
  pCur->nCachedPayload = nData;
  pCur->cachedPayloadOwned = BTCACHE_HEAP;
  return SQLITE_OK;
}

int cacheCursorPayloadZeroTail(BtCursor *pCur, const u8 *pData,
                               int nData, i64 nZeroTail){
  i64 nTotal64 = (i64)nData + nZeroTail;
  int nTotal;
  u8 *pCopy;
  if( nTotal64 > 0x7fffffff ) return SQLITE_TOOBIG;
  nTotal = (int)nTotal64;
  if( nTotal<=0 ) return cacheCursorPayloadCopy(pCur, pData, nData);
  pCopy = sqlite3_malloc(nTotal);
  if( !pCopy ) return SQLITE_NOMEM;
  if( nData > 0 ){
    memcpy(pCopy, pData, nData);
  }
  memset(pCopy + nData, 0, (size_t)(nTotal - nData));
  CLEAR_CACHED_PAYLOAD(pCur);
  pCur->pCachedPayload = pCopy;
  pCur->nCachedPayload = nTotal;
  pCur->cachedPayloadOwned = BTCACHE_HEAP;
  return SQLITE_OK;
}

int cacheCursorPayloadReconstructed(
  BtCursor *pCur, const u8 *pSortKey, int nSortKey
){
  int nRec = 0;
  int rc = recordFromSortKeyBufferColl(
      pSortKey, nSortKey, pCur->pKeyInfo,
      &pCur->pReconPayload, &pCur->nReconPayloadAlloc, &nRec);
  if( rc!=SQLITE_OK ) return rc;
  if( pCur->pBt ) prollyStatAdd(&pCur->pBt->stats, nRecordBytes, (u64)nRec);
  CLEAR_CACHED_PAYLOAD(pCur);
  pCur->pCachedPayload = pCur->pReconPayload;
  pCur->nCachedPayload = nRec;
  pCur->cachedPayloadOwned = 0;
  return SQLITE_OK;
}

static u32 btreeSerialType(Mem *pMem, u32 *pLen){
  int flags = pMem->flags;
  if( flags & MEM_Null ){ *pLen = 0; return SERIAL_TYPE_NULL; }
  if( flags & MEM_Int ){
    i64 v = pMem->u.i;
    if( v==0 ){ *pLen = 0; return SERIAL_TYPE_ZERO; }
    if( v==1 ){ *pLen = 0; return SERIAL_TYPE_ONE; }
    if( v>=-128 && v<=127 ){ *pLen = 1; return SERIAL_TYPE_INT8; }
    if( v>=-32768 && v<=32767 ){ *pLen = 2; return SERIAL_TYPE_INT16; }
    if( v>=-8388608 && v<=8388607 ){ *pLen = 3; return SERIAL_TYPE_INT24; }
    if( v>=-2147483648LL && v<=2147483647LL ){ *pLen = 4; return SERIAL_TYPE_INT32; }
    if( v>=-140737488355328LL && v<=140737488355327LL ){ *pLen = 6; return SERIAL_TYPE_INT48; }
    *pLen = 8; return SERIAL_TYPE_INT64;
  }
  if( flags & MEM_Real ){ *pLen = 8; return SERIAL_TYPE_FLOAT64; }
  if( flags & MEM_Str ){
    u32 n = (u32)pMem->n;
    *pLen = n;
    return n*2 + SERIAL_TYPE_TEXT_BASE;
  }
  if( flags & MEM_Blob ){
    u32 n = (u32)pMem->n;
    *pLen = n;
    return n*2 + SERIAL_TYPE_BLOB_BASE;
  }
  *pLen = 0; return SERIAL_TYPE_NULL;
}

int serializeUnpackedRecordBuffer(
  UnpackedRecord *pRec, u8 **ppBuf, int *pnAlloc, int *pnOut
){
  int nField = pRec->nField;
  Mem *aMem = pRec->aMem;
  i64 nData = 0;
  u32 aType[MAX_RECORD_FIELDS];
  u32 aLen[MAX_RECORD_FIELDS];
  int i;
  u8 *pOut;
  int nHdr, nTotal;
  i64 nTotal64;

  if( nField > MAX_RECORD_FIELDS ) nField = MAX_RECORD_FIELDS;

  for(i=0; i<nField; i++){
    aType[i] = btreeSerialType(&aMem[i], &aLen[i]);
    nData += aLen[i];
  }

  nHdr = 1;
  for(i=0; i<nField; i++) nHdr += sqlite3VarintLen(aType[i]);
  if( nHdr > MAX_ONEBYTE_HEADER ) nHdr++;

  nTotal64 = (i64)nHdr + nData;
  if( nTotal64 > 0x7fffffff ) return SQLITE_TOOBIG;
  nTotal = (int)nTotal64;
  if( *pnAlloc < nTotal ){
    u8 *pNew = (u8*)sqlite3_realloc(*ppBuf, nTotal);
    if( !pNew ) return SQLITE_NOMEM;
    *ppBuf = pNew;
    *pnAlloc = nTotal;
  }
  pOut = *ppBuf;

  {
    int off = putVarint32(pOut, (u32)nHdr);
    for(i=0; i<nField; i++){
      off += putVarint32(pOut + off, aType[i]);
    }
  }

  {
    u32 off = (u32)nHdr;
    for(i=0; i<nField; i++){
      Mem *p = &aMem[i];
      u32 st = aType[i];
      if( st==SERIAL_TYPE_NULL || st==SERIAL_TYPE_ZERO || st==SERIAL_TYPE_ONE ){
      }else if( st<=SERIAL_TYPE_INT64 ){
        i64 v = p->u.i;
        int nByte = (int)aLen[i];
        int j;
        for(j=nByte-1; j>=0; j--){
          pOut[off+j] = (u8)(v & 0xFF);
          v >>= 8;
        }
        off += nByte;
      }else if( st==SERIAL_TYPE_FLOAT64 ){
        u64 floatBits;
        int j;
        memcpy(&floatBits, &p->u.r, 8);
        for(j=7; j>=0; j--){
          pOut[off+j] = (u8)(floatBits & 0xFF);
          floatBits >>= 8;
        }
        off += 8;
      }else{
        int nByte = (int)aLen[i];
        if( nByte > 0 && p->z ) memcpy(pOut + off, p->z, nByte);
        off += nByte;
      }
    }
  }

  *pnOut = nTotal;
  return SQLITE_OK;
}

int unpackedRecordCanUseIntSortKey(
  BtCursor *pCur,
  UnpackedRecord *pRec,
  int nField
){
  KeyInfo *pKeyInfo = pCur->pKeyInfo;
  int i;
  if( !pKeyInfo || !pRec || nField<=0 || pRec->nField<nField ) return 0;
  if( nField > pKeyInfo->nAllField ) return 0;
  for(i=0; i<nField; i++){
    CollSeq *pColl;
    if( !(pRec->aMem[i].flags & MEM_Int) ) return 0;
    if( pKeyInfo->aSortFlags && (pKeyInfo->aSortFlags[i] & KEYINFO_ORDER_DESC) ){
      return 0;
    }
    pColl = pKeyInfo->aColl[i];
    if( pColl && pColl->zName && sqlite3StrICmp(pColl->zName, "BINARY")!=0 ){
      return 0;
    }
  }
  return 1;
}

static int prollyGetVarint32(const u8 *p, u32 *pVal){
  u32 a = *p;
  if( !(a & 0x80) ){
    *pVal = a;
    return 1;
  }
  {
    u32 v = a & 0x7f;
    int i = 1;
    do {
      a = p[i];
      v = (v << 7) | (a & 0x7f);
      i++;
    } while( (a & 0x80) && i < 9 );
    *pVal = v;
    return i;
  }
}

static int sortKeyFromIntRecordLocal(
  BtCursor *pCur,
  const u8 *pRec,
  int nRec,
  int nKeyField,
  u8 *pOut,
  int nOutCap,
  int *pnOut
){
  u32 hdrSize;
  u32 hdrOff;
  u32 dataOff;
  int nField = 0;
  int outPos = 0;

  *pnOut = 0;
  if( !pRec || nRec<=0 ) return SQLITE_NOTFOUND;
  hdrOff = prollyGetVarint32(pRec, &hdrSize);
  if( hdrSize > (u32)nRec ) return SQLITE_CORRUPT;
  dataOff = hdrSize;

  while( hdrOff < hdrSize ){
    u32 serialType;
    u32 fieldLen;
    i64 v;
    int n = 0;
    int rc;
    if( nKeyField>0 && nField>=nKeyField ) break;
    if( pCur->pKeyInfo && nField>=pCur->pKeyInfo->nAllField ){
      return SQLITE_NOTFOUND;
    }
    if( pCur->pKeyInfo
     && pCur->pKeyInfo->aSortFlags
     && (pCur->pKeyInfo->aSortFlags[nField] & KEYINFO_ORDER_DESC) ){
      return SQLITE_NOTFOUND;
    }
    hdrOff += prollyGetVarint32(pRec + hdrOff, &serialType);
    fieldLen = (u32)dlSerialTypeLen(serialType);
    if( fieldLen > (u32)nRec - dataOff ) return SQLITE_CORRUPT;
    if( serialType==8 ){
      v = 0;
    }else if( serialType==9 ){
      v = 1;
    }else if( serialType>=1 && serialType<=6 ){
      u64 uv = (pRec[dataOff] & 0x80) ? (u64)-1 : 0;
      u32 i;
      for(i=0; i<fieldLen; i++){
        uv = (uv << 8) | pRec[dataOff + i];
      }
      v = (i64)uv;
    }else{
      return SQLITE_NOTFOUND;
    }
    if( outPos + 18 > nOutCap ) return SQLITE_NOTFOUND;
    rc = sortKeyFromInt64(v, pOut + outPos, &n);
    if( rc!=SQLITE_OK ) return rc;
    outPos += n;
    dataOff += fieldLen;
    nField++;
  }
  if( nField<=0 || (nKeyField>0 && nField<nKeyField) ){
    return SQLITE_NOTFOUND;
  }
  *pnOut = outPos;
  return SQLITE_OK;
}

int sortKeyFromUnpackedIntRecordBuffer(
  UnpackedRecord *pRec,
  int nField,
  u8 **ppBuf,
  int *pnAlloc,
  int *pnOut
){
  int i;
  int nOut = 0;
  int nAlloc = nField * 18;
  if( *pnAlloc < nAlloc ){
    u8 *pNew = (u8*)sqlite3_realloc64(*ppBuf, (sqlite3_uint64)nAlloc);
    if( !pNew ) return SQLITE_NOMEM;
    *ppBuf = pNew;
    *pnAlloc = nAlloc;
  }
  for(i=0; i<nField; i++){
    i64 v = pRec->aMem[i].u.i;
    int n = 0;
    if( sortKeyInt64FitsExact(v) ){
      sortKeyWriteExactInt64(v, *ppBuf + nOut);
      nOut += 9;
    }else{
      int rc = sortKeyFromInt64(v, *ppBuf + nOut, &n);
      if( rc!=SQLITE_OK ) return rc;
      nOut += n;
    }
  }
  *pnOut = nOut;
  return SQLITE_OK;
}
void clearMergeCursorState(BtCursor *pCur){
  pCur->mmIdx = -1;
  pCur->mmPhysIdx = -1;
  pCur->mmActive = 0;
  pCur->mmPhysActive = 0;
  pCur->mmExactMiss = 0;
  pCur->deferredTreeSeek = 0;
  pCur->deferredMergedSeek = 0;
  pCur->mergeSrc = MERGE_SRC_TREE;
  pCur->mergeStepDir = 0;
  pCur->curFlags &= ~BTCF_AtLast;
}

int currentMutMapEntry(BtCursor *pCur, ProllyMutMapEntry **ppEntry){
  assert( pCur!=0 );
  assert( pCur->mmActive );
  assert( pCur->pMutMap!=0 );
  if( pCur->mmPhysActive ){
    assert( pCur->mmPhysIdx>=0 && pCur->mmPhysIdx<pCur->pMutMap->nEntries );
    *ppEntry = &pCur->pMutMap->aEntries[pCur->mmPhysIdx];
    return SQLITE_OK;
  }
  assert( pCur->mmIdx>=0 );
  return prollyMutMapEntryAt(pCur->pMutMap, pCur->mmIdx, ppEntry);
}

SQLITE_INLINE int orderedMutMapEntryAt(
  ProllyMutMap *pMap,
  int idx,
  ProllyMutMapEntry **ppEntry
){
  if( pMap->keepSorted || !pMap->orderDirty ){
    *ppEntry = &pMap->aEntries[prollyMutMapOrderPhys(pMap, idx)];
    return SQLITE_OK;
  }
  return prollyMutMapEntryAt(pMap, idx, ppEntry);
}

void setCursorToMutMapEntryPhys(BtCursor *pCur, int physIdx){
  ProllyMutMapEntry *pEntry;
  assert( pCur!=0 && pCur->pMutMap!=0 );
  assert( physIdx>=0 && physIdx<pCur->pMutMap->nEntries );
  pEntry = &pCur->pMutMap->aEntries[physIdx];
  CLEAR_CACHED_PAYLOAD(pCur);
  pCur->mmIdx = -1;
  pCur->mmPhysIdx = physIdx;
  pCur->mmActive = 1;
  pCur->mmPhysActive = 1;
  pCur->deferredTreeSeek = 0;
  pCur->mergeSrc = MERGE_SRC_MUT;
  pCur->eState = CURSOR_VALID;
  pCur->curFlags &= ~BTCF_AtLast;
  if( pCur->curIntKey ){
    pCur->cachedIntKey = prollyMutMapEntryIntKey(pEntry);
    pCur->curFlags |= BTCF_ValidNKey;
  }else{
    pCur->curFlags &= ~BTCF_ValidNKey;
  }
}

static void setCursorToMutMapMissingEntryPhys(BtCursor *pCur, int physIdx){
  ProllyMutMapEntry *pEntry;
  assert( pCur!=0 && pCur->pMutMap!=0 );
  assert( physIdx>=0 && physIdx<pCur->pMutMap->nEntries );
  pEntry = &pCur->pMutMap->aEntries[physIdx];
  CLEAR_CACHED_PAYLOAD(pCur);
  pCur->mmIdx = -1;
  pCur->mmPhysIdx = physIdx;
  pCur->mmActive = 1;
  pCur->mmPhysActive = 1;
  pCur->deferredTreeSeek = 0;
  pCur->mergeSrc = MERGE_SRC_MUT;
  pCur->eState = CURSOR_INVALID;
  pCur->curFlags &= ~BTCF_AtLast;
  if( pCur->curIntKey ){
    pCur->cachedIntKey = prollyMutMapEntryIntKey(pEntry);
    pCur->curFlags |= BTCF_ValidNKey;
  }else{
    pCur->curFlags &= ~BTCF_ValidNKey;
  }
}

int advanceTreeCursor(BtCursor *pCur, int dir){
  int rc = prollyCursorCheckInterrupt(pCur);
  if( rc!=SQLITE_OK ) return rc;
  if( dir>0 ){
    return prollyCursorNext(&pCur->pCur);
  }else{
    return prollyCursorPrev(&pCur->pCur);
  }
}

static int flushMutMap(BtCursor *pCur){
  struct TableEntry *pTE;
  ProllyMutMap *pFlushMap;
  int captured;
  int rc;

  PROLLY_ASSERT_CURSOR_OWNED(pCur);
  PROLLY_ASSERT_WRITE_TXN(pCur->pBtree);
  pTE = findTable(pCur->pBtree, pCur->pgnoRoot);
  if( !pTE ){
    return SQLITE_INTERNAL;
  }
  if( !pTE->pPending || prollyMutMapIsEmpty((ProllyMutMap*)pTE->pPending) ){
    return SQLITE_OK;
  }

  pFlushMap = (ProllyMutMap*)pTE->pPending;
  captured = 0;
  rc = snapshotPendingForFlush(pCur->pBtree, pCur->pgnoRoot,
                               (ProllyMutMap**)&pTE->pPending,
                               &pFlushMap, &captured);
  if( rc!=SQLITE_OK ) return rc;
  rc = applyMutMapToTableRoot(pCur->pBt, pTE, pFlushMap);
  if( rc!=SQLITE_OK ){
    if( captured ){
      undoSnapshotPendingForFlush(pCur->pBtree, pCur->pgnoRoot,
                                  (ProllyMutMap**)&pTE->pPending, pFlushMap);
    }
    return rc;
  }
  pCur->pCur.root = pTE->root;
  if( captured ){
    pCur->flushSeekEdits = 0;
  }else{
    prollyMutMapClear((ProllyMutMap*)pTE->pPending);
  }
  /* Clearing or swapping leaves every cursor's mmIdx stale. */
  refreshCursorMutMapAliases(pCur->pBtree, pCur->pBt, pCur->pgnoRoot,
                             (ProllyMutMap*)pTE->pPending);

  return SQLITE_OK;
}

int flushPendingForTable(
  Btree *pBtree,
  BtShared *pBt,
  struct TableEntry *pTE,
  int clearInPlace
){
  ProllyMutMap *pMap;
  ProllyMutMap *pFlushMap;
  int captured = 0;
  int rc;

  assert( pBtree!=0 && pBt!=0 );
  assert( pBtree->pBt==pBt );
  if( !pTE || !pTE->pPending ) return SQLITE_OK;
  PROLLY_ASSERT_WRITE_TXN(pBtree);
  pMap = (ProllyMutMap*)pTE->pPending;
  if( prollyMutMapIsEmpty(pMap) ) return SQLITE_OK;

  {
    BtCursor *p;
    for(p=pBt->pCursor; p; p=p->pNext){
      if( p->pBtree==pBtree && p->pgnoRoot==pTE->iTable && p->isPinned ){
        return SQLITE_CONSTRAINT_PINNED;
      }
    }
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
      refreshCursorMutMapAliases(pBtree, pBt, pTE->iTable, pMap);
    }else{
      prollyMutMapFree(pMap);
      sqlite3_free(pMap);
      pTE->pPending = 0;
      refreshCursorMutMapAliases(pBtree, pBt, pTE->iTable, 0);
    }
  }else{
    refreshCursorMutMapAliases(pBtree, pBt, pTE->iTable,
                               (ProllyMutMap*)pTE->pPending);
  }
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
  pTE = findTable(pCur->pBtree, pCur->pgnoRoot);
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

int saveCursorPosition(BtCursor *pCur){
  assert( pCur!=0 );
  if( pCur->eState!=CURSOR_VALID && pCur->eState!=CURSOR_SKIPNEXT ){
    return SQLITE_OK;
  }
  if( pCur->isPinned ){
    return SQLITE_CONSTRAINT_PINNED;
  }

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
    if( pCur->mmActive
     && (pCur->mergeSrc==MERGE_SRC_MUT || pCur->mergeSrc==MERGE_SRC_BOTH) ){
      ProllyMutMapEntry *pEntry;
      int rcEntry = currentMutMapEntry(pCur, &pEntry);
      if( rcEntry!=SQLITE_OK ) return rcEntry;
      pCur->nKey = prollyMutMapEntryIntKey(pEntry);
    }else{
      pCur->nKey = prollyCursorIntKey(&pCur->pCur);
    }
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

/* Borrowed catalog/schema name, or NULL. Never allocates. */
static const char *tableNumberNameIn(
  Btree *pBtree, Schema *pSchema, Pgno iTable
){
  HashElem *k;
  int i;
  if( pSchema ){
    for(k=sqliteHashFirst(&pSchema->tblHash); k; k=sqliteHashNext(k)){
      Table *pTab = (Table*)sqliteHashData(k);
      if( pTab && pTab->tnum>0 && pTab->tnum==(Pgno)iTable ){
        return pTab->zName;
      }
    }
  }
  if( pBtree && pBtree->cat.a ){
    for(i=0; i<pBtree->cat.n; i++){
      if( pBtree->cat.a[i].iTable==iTable && pBtree->cat.a[i].zName ){
        return pBtree->cat.a[i].zName;
      }
    }
  }
  return 0;
}

const char *findTableNumberName(sqlite3 *db, Pgno iTable){
  if( !db || db->nDb<=0 ) return 0;
  return tableNumberNameIn(db->aDb[0].pBt, db->aDb[0].pSchema, iTable);
}

/* Table numbers are per database: an attached database's number must not
** be looked up in main. */
static const char *btreeTableNumberName(Btree *pBtree, Pgno iTable){
  sqlite3 *db = pBtree->db;
  int i;
  for(i=0; i<db->nDb; i++){
    if( db->aDb[i].pBt==pBtree ){
      return tableNumberNameIn(pBtree, db->aDb[i].pSchema, iTable);
    }
  }
  return tableNumberNameIn(pBtree, 0, iTable);
}

int tableEntryIsTableRoot(Btree *pBtree, struct TableEntry *pTE,
                                 int *pRc){
  if( !pTE || pTE->iTable<=1 ) return 0;
  if( pTE->tableRootKnown ) return pTE->isTableRoot ? 1 : 0;
  if( !pTE->zName && pBtree && pBtree->db ){
    const char *z = btreeTableNumberName(pBtree, pTE->iTable);
    if( z ){
      pTE->zName = sqlite3_mprintf("%s", z);
      if( !pTE->zName ){
        /* Uncached so a post-OOM retry can classify. */
        if( pRc ) *pRc = SQLITE_NOMEM;
        return 0;
      }
    }
  }
  pTE->isTableRoot = pTE->zName!=0;
  pTE->tableRootKnown = 1;
  return pTE->isTableRoot ? 1 : 0;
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
    struct TableEntry *pTE = findTable(pCur->pBtree, pCur->pgnoRoot);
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
        res = 0;
      }else if( rc==SQLITE_OK && pCur->eState==CURSOR_VALID ){
        pCur->skipNext = 1;
        pCur->eState = CURSOR_SKIPNEXT;
        placed = 1;
      }else if( rc==SQLITE_OK ){
        int empty = 1;
        rc = prollyBtCursorLast(pCur, &empty);
        if( rc==SQLITE_OK && !empty && pCur->eState==CURSOR_VALID ){
          pCur->skipNext = -1;
          pCur->eState = CURSOR_SKIPNEXT;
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


/* The table whose row record this cursor writes, or NULL for an index. */
static Table *cursorRowTable(BtCursor *pCur){
  sqlite3 *db;
  int i;

  if( !pCur || !pCur->pBtree || pCur->pgnoRoot<=1 ) return 0;
  db = pCur->pBtree->db;
  if( !db ) return 0;
  for(i=0; i<db->nDb; i++){
    Schema *pSchema;
    HashElem *k;
    if( db->aDb[i].pBt!=pCur->pBtree ) continue;
    pSchema = db->aDb[i].pSchema;
    if( !pSchema ) return 0;
    for(k=sqliteHashFirst(&pSchema->tblHash); k; k=sqliteHashNext(k)){
      Table *pTab = (Table*)sqliteHashData(k);
      if( pTab && IsOrdinaryTable(pTab) && pTab->tnum==pCur->pgnoRoot ){
        return pTab;
      }
    }
    return 0;
  }
  return 0;
}

/* Absent record fields read as NULL when the column has no other default.
** A DEFAULT NULL clause is stored as a span whose child is TK_NULL. */
static int columnAbsentIsNull(Table *pTab, Column *pCol){
  Expr *pExpr;
  if( pCol->colFlags & (COLFLAG_PRIMKEY|COLFLAG_GENERATED) ) return 0;
  if( pCol->iDflt==0 ) return 1;
  pExpr = sqlite3ColumnExpr(pTab, pCol);
  while( pExpr && pExpr->op==TK_SPAN ) pExpr = pExpr->pLeft;
  return pExpr && pExpr->op==TK_NULL;
}

static int recordFieldColumn(
  Table *pTab,
  int bIntKey,
  int iField,
  Column **ppCol
){
  Index *pPk;
  int iCol;

  *ppCol = 0;
  if( bIntKey ){
    if( iField<0 || iField>=pTab->nNVCol ) return 0;
    iCol = sqlite3StorageColumnToTable(pTab, (i16)iField);
  }else{
    pPk = sqlite3PrimaryKeyIndex(pTab);
    if( !pPk || iField<0 || iField>=pPk->nColumn ) return 0;
    iCol = pPk->aiColumn[iField];
  }
  if( iCol<0 || iCol>=pTab->nCol ) return 0;
  *ppCol = &pTab->aCol[iCol];
  return 1;
}

typedef struct ProllyAbsentNullCtx ProllyAbsentNullCtx;
struct ProllyAbsentNullCtx {
  Table *pTab;
  int bIntKey;
};

static int prollyTableFieldAbsentIsNull(void *pCtx, int iField){
  ProllyAbsentNullCtx *p = (ProllyAbsentNullCtx*)pCtx;
  Column *pCol = 0;
  if( !p || !p->pTab ) return 0;
  if( !recordFieldColumn(p->pTab, p->bIntKey, iField, &pCol) ) return 0;
  return columnAbsentIsNull(p->pTab, pCol);
}

static int cursorCanonicalRowWrite(BtCursor *pCur){
  u32 mask = DBFLAG_InternalDml | DBFLAG_CanonicalInternalDml;
  if( pCur->curFlags & BTCF_Incrblob ) return 0;
  return (pCur->pBtree->db->mDbFlags & mask) != DBFLAG_InternalDml;
}

/* Drop trailing NULLs that an absent field would already read as NULL.
** *ppOut is a new buffer when the record shrinks, otherwise left alone.
** The caller frees it. A record that does not parse is returned unchanged. */
static int trimTrailingAbsentNulls(
  Table *pTab,
  int bIntKey,
  const u8 *pIn,
  int nIn,
  u8 **ppOut,
  int *pnOut
){
  DoltliteRecordInfo ri;
  u64 hdrSize;
  int nKeep, drop, hdrBytes, nType, nNewType, nNewHdr, nBody, nOut, i;
  u8 *pOut;

  *pnOut = 0;
  if( !pTab || !pIn || nIn<=0 || !ppOut ) return SQLITE_OK;
  doltliteRecordInfoInit(&ri);
  if( doltliteParseRecordStrict(pIn, nIn, &ri)!=SQLITE_OK ){
    doltliteRecordInfoClear(&ri);
    return SQLITE_OK;
  }
  nKeep = ri.nField;
  while( nKeep>1 ){
    Column *pCol = 0;
    if( !recordFieldColumn(pTab, bIntKey, nKeep-1, &pCol) ) break;
    if( !columnAbsentIsNull(pTab, pCol) ) break;
    if( ri.aType[nKeep-1]!=0 ) break;
    nKeep--;
  }
  if( nKeep==ri.nField ){
    doltliteRecordInfoClear(&ri);
    return SQLITE_OK;
  }
  drop = ri.nField - nKeep;
  hdrBytes = dlReadVarint(pIn, pIn+nIn, &hdrSize);
  if( hdrBytes<=0 || hdrSize<(u64)hdrBytes || hdrSize>(u64)nIn ){
    doltliteRecordInfoClear(&ri);
    return SQLITE_OK;
  }
  nType = (int)hdrSize - hdrBytes;
  if( drop>nType ){
    doltliteRecordInfoClear(&ri);
    return SQLITE_OK;
  }
  for(i=0; i<drop; i++){
    if( pIn[(int)hdrSize-1-i]!=0 ){
      doltliteRecordInfoClear(&ri);
      return SQLITE_OK;
    }
  }
  nNewType = nType - drop;
  nNewHdr = nNewType;
  if( nNewHdr<=126 ){
    nNewHdr += 1;
  }else{
    int nVarint = sqlite3VarintLen(nNewHdr);
    nNewHdr += nVarint;
    if( nVarint<sqlite3VarintLen(nNewHdr) ) nNewHdr++;
  }
  nBody = ri.aOffset[nKeep] - (int)hdrSize;
  if( nBody<0 || (int)hdrSize+nBody>nIn ){
    doltliteRecordInfoClear(&ri);
    return SQLITE_OK;
  }
  nOut = nNewHdr + nBody;
  pOut = sqlite3_malloc(nOut);
  if( !pOut ){
    doltliteRecordInfoClear(&ri);
    return SQLITE_NOMEM;
  }
  if( sqlite3PutVarint(pOut, (u64)nNewHdr)!=nNewHdr-nNewType ){
    sqlite3_free(pOut);
    doltliteRecordInfoClear(&ri);
    return SQLITE_OK;
  }
  memcpy(pOut + (nNewHdr-nNewType), pIn+hdrBytes, (size_t)nNewType);
  if( nBody>0 ) memcpy(pOut+nNewHdr, pIn+(int)hdrSize, (size_t)nBody);
  *ppOut = pOut;
  *pnOut = nOut;
  doltliteRecordInfoClear(&ri);
  return SQLITE_OK;
}

/* Rewrite a row value built outside the insert path into the form an insert
** of the same row stores. *pnRec is 0 for a row that is stored with no
** record; *ppRec stays owned by the caller either way. */
int doltliteCanonicalRowValue(
  Table *pTab, int bIntKey, u8 **ppRec, int *pnRec
){
  u8 *pCanon = 0;
  int nCanon = 0;
  Index *pPk;
  DoltliteRecordInfo ri;
  int i, rc;

  if( !pTab || !*ppRec || *pnRec<=0 ) return SQLITE_OK;
  if( !bIntKey && HasRowid(pTab) ) return SQLITE_OK;
  rc = trimTrailingAbsentNulls(pTab, bIntKey, *ppRec, *pnRec, &pCanon, &nCanon);
  if( rc!=SQLITE_OK ) return rc;
  if( pCanon ){
    sqlite3_free(*ppRec);
    *ppRec = pCanon;
    *pnRec = nCanon;
  }
  if( bIntKey ) return SQLITE_OK;
  pPk = sqlite3PrimaryKeyIndex(pTab);
  if( !pPk ) return SQLITE_OK;
  for(i=0; i<pPk->nColumn; i++){
    const char *zColl = pPk->azColl[i];
    if( zColl && (sqlite3StrICmp(zColl, "NOCASE")==0
               || sqlite3StrICmp(zColl, "RTRIM")==0) ){
      return SQLITE_OK;
    }
  }
  if( sortKeyRecordNeedsPayload(*ppRec, *pnRec, pPk->nKeyCol) ){
    return SQLITE_OK;
  }
  doltliteRecordInfoInit(&ri);
  if( doltliteParseRecordStrict(*ppRec, *pnRec, &ri)==SQLITE_OK
   && ri.nField<=pPk->nKeyCol ){
    *pnRec = 0;
  }
  doltliteRecordInfoClear(&ri);
  return SQLITE_OK;
}

/* The same trim for a record whose last value ends in a symbolic run of
** zeros. Its length does not match its header until the zeros are added,
** so only the header is read: a trailing NULL has no body bytes, and the
** body carries over as it is. */
static int trimTrailingAbsentNullsZeroTail(
  Table *pTab,
  const u8 *pIn,
  int nIn,
  u8 **ppOut,
  int *pnOut
){
  u64 hdrSize, st;
  int hdrBytes, i, iEnd, nField = 0, nKeep, nNewType, nNewHdr, nBody;
  u8 *pOut;

  *pnOut = 0;
  if( !pTab || !pIn || nIn<=0 || !ppOut ) return SQLITE_OK;
  hdrBytes = sqlite3GetVarint(pIn, &hdrSize);
  if( hdrSize<(u64)hdrBytes || hdrSize>(u64)nIn ) return SQLITE_OK;
  for(i=hdrBytes; i<(int)hdrSize; nField++){
    i += sqlite3GetVarint(pIn+i, &st);
  }
  if( i!=(int)hdrSize ) return SQLITE_OK;
  nKeep = nField;
  iEnd = (int)hdrSize;
  while( nKeep>1 && pIn[iEnd-1]==0
      && (iEnd-1==hdrBytes || (pIn[iEnd-2] & 0x80)==0) ){
    Column *pCol = 0;
    if( !recordFieldColumn(pTab, 1, nKeep-1, &pCol) ) break;
    if( !columnAbsentIsNull(pTab, pCol) ) break;
    nKeep--;
    iEnd--;
  }
  if( nKeep==nField ) return SQLITE_OK;
  nNewType = iEnd - hdrBytes;
  nNewHdr = nNewType;
  if( nNewHdr<=126 ){
    nNewHdr += 1;
  }else{
    int nVarint = sqlite3VarintLen(nNewHdr);
    nNewHdr += nVarint;
    if( nVarint<sqlite3VarintLen(nNewHdr) ) nNewHdr++;
  }
  nBody = nIn - (int)hdrSize;
  pOut = sqlite3_malloc(nNewHdr + nBody);
  if( !pOut ) return SQLITE_NOMEM;
  if( sqlite3PutVarint(pOut, (u64)nNewHdr)!=nNewHdr-nNewType ){
    sqlite3_free(pOut);
    return SQLITE_OK;
  }
  memcpy(pOut + (nNewHdr-nNewType), pIn+hdrBytes, (size_t)nNewType);
  if( nBody>0 ) memcpy(pOut+nNewHdr, pIn+(int)hdrSize, (size_t)nBody);
  *ppOut = pOut;
  *pnOut = nNewHdr + nBody;
  return SQLITE_OK;
}

static int btCursorInsertImpl(
  BtCursor *pCur,
  const BtreePayload *pPayload,
  int flags,
  int seekResult,
  u8 **ppKeep,
  u8 **ppCanon
){
  int rc;
  const u8 *pInsertedPayload = 0;
  int nInsertedPayload = 0;
  ProllyMutMapEntry *pInsertedEntry = 0;
  u8 aLocalSortKey[128];
  const u8 *pSortKey = 0;
  int nSortKey = 0;
  int nSchemaField = 0;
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

  rc = syncSavepoints(pCur);
  if( rc!=SQLITE_OK ) return rc;

  if( pCur->pgnoRoot==1 ){
    rc = ensureStatementSavepointsCaptured(pCur->pBtree);
    if( rc!=SQLITE_OK ) return rc;
    pCur->pBtree->bMasterRootChangedTxn = 1;
  }

  rc = saveAllCursors(pCur->pBtree, pCur->pBt, pCur->pgnoRoot, pCur);
  if( rc!=SQLITE_OK ) return rc;

  if( pCur->curIntKey && !(pCur->curFlags & BTCF_Incrblob) ){
    prollyInvalidateIncrblobCursors(pCur->pBt, pCur->pgnoRoot, pPayload->nKey, 0);
  }

  rc = ensureMutMap(pCur);
  if( rc!=SQLITE_OK ) return rc;

  if( pCur->curIntKey ){
    const u8 *pData = (const u8*)pPayload->pData;
    int nData = pPayload->nData;
    i64 nTotal64 = (i64)nData + (i64)pPayload->nZero;
    Table *pTab = 0;
    ProllyAbsentNullCtx absentCtx = {0, 1};

    if( nData<0 || pPayload->nZero<0 || nTotal64 > 0x7fffffff ){
      return SQLITE_TOOBIG;
    }
    if( cursorCanonicalRowWrite(pCur) ){
      int nCanon = 0;
      pTab = cursorRowTable(pCur);
      absentCtx.pTab = pTab;
      if( pTab ){
        nSchemaField = pTab->nNVCol;
        rc = pPayload->nZero>0
           ? trimTrailingAbsentNullsZeroTail(pTab, pData, nData, ppCanon, &nCanon)
           : trimTrailingAbsentNulls(pTab, 1, pData, nData, ppCanon, &nCanon);
        if( rc!=SQLITE_OK ) return rc;
        if( *ppCanon ){
          pData = *ppCanon;
          nData = nCanon;
        }
      }
    }
    if( cursorCanonicalRowWrite(pCur)
     && pPayload->nZero==0 && pCur->eState==CURSOR_VALID
     && !(flags & BTREE_REWRITE)
     && !pCur->deferredMergedSeek ){
      const u8 *pOld;
      int nOld;
      int equal;
      int sameKey = 0;
      if( pCur->mmActive
       && (pCur->mergeSrc==MERGE_SRC_MUT
           || pCur->mergeSrc==MERGE_SRC_BOTH) ){
        ProllyMutMapEntry *pEntry;
        rc = currentMutMapEntry(pCur, &pEntry);
        if( rc!=SQLITE_OK ) return rc;
        sameKey = prollyMutMapEntryIntKey(pEntry)==pPayload->nKey;
      }else if( prollyCursorIsValid(&pCur->pCur) ){
        sameKey = cursorCurrentTreeIntKey(pCur)==pPayload->nKey;
      }else if( pCur->curFlags & BTCF_ValidNKey ){
        sameKey = pCur->cachedIntKey==pPayload->nKey;
      }
      if( sameKey ){
        rc = getCursorPayload(pCur, &pOld, &nOld);
        if( rc!=SQLITE_OK ) return rc;
        rc = prollyValuesInterchangeable(pOld, nOld, pData, nData,
                                        nSchemaField,
                                        pTab ? prollyTableFieldAbsentIsNull : 0,
                                        &absentCtx, &equal);
        if( rc!=SQLITE_OK ) return rc;
        if( equal ){
          pData = pOld;
          nData = nOld;
        }
      }
    }
    if( cursorCanonicalRowWrite(pCur)
     && pPayload->nZero==0 && !(flags & BTREE_REWRITE)
     && (pData==(const u8*)pPayload->pData
         || (ppCanon && *ppCanon && pData==*ppCanon)) ){
      int nKeep = 0;
      rc = prollyBaseBytesOverPendingDelete(pCur, 0, 0, pPayload->nKey,
                                            pData, nData, nSchemaField,
                                            ppCanon && *ppCanon, 0,
                                            pTab ? prollyTableFieldAbsentIsNull : 0,
                                            &absentCtx,
                                            ppKeep, &nKeep);
      if( rc!=SQLITE_OK ) return rc;
      if( *ppKeep ){
        pData = *ppKeep;
        nData = nKeep;
      }
    }
    pInsertedPayload = pData;
    nInsertedPayload = nData;

    if( pPayload->nZero > 0 ){
      /* Zero tail stays symbolic through the chunk store. */
      rc = prollyMutMapInsertZeroTail(pCur->pMutMap, pPayload->nKey,
                                      pData, nData, (i64)pPayload->nZero);
    }else if( pCur->mmExactMiss
     && pCur->pMutMap
     && pCur->mmMissGeneration==pCur->pMutMap->generation
     && pCur->mmMissIntKey==pPayload->nKey ){
      rc = prollyMutMapInsertAbsent(pCur->pMutMap,
                                    NULL, 0, pPayload->nKey,
                                    pData, nData);
    }else if( pCur->mmActive
     && pCur->mmPhysActive
     && pCur->pMutMap
     && (pCur->mergeSrc==MERGE_SRC_MUT || pCur->mergeSrc==MERGE_SRC_BOTH)
     && (pCur->curFlags & BTCF_ValidNKey)
     && pCur->cachedIntKey==pPayload->nKey ){
      ProllyMutMapEntry *pEntry;
      int rcEntry = currentMutMapEntry(pCur, &pEntry);
      if( rcEntry!=SQLITE_OK ) return rcEntry;
      if( pEntry->op==PROLLY_EDIT_INSERT ){
        rc = prollyMutMapReplaceEntry(pCur->pMutMap, pEntry, pData, nData);
      }else{
        rc = prollyMutMapInsert(pCur->pMutMap,
                                 NULL, 0, pPayload->nKey,
                                 pData, nData);
      }
    }else{
      rc = prollyMutMapInsert(pCur->pMutMap,
                               NULL, 0, pPayload->nKey,
                               pData, nData);
    }
  } else {

    int nKeyField = 0;
    int splitKey = 0;
    int storePayload = 0;
    int isIndex = 0;
    int bKeyOnly = 0;
    const u8 *pStoredPayload = (const u8*)pPayload->pKey;
    int nStoredPayload = (int)pPayload->nKey;
    if( pCur->pKeyInfo ){
      struct TableEntry *pTE = findTable(pCur->pBtree, pCur->pgnoRoot);
      int rcRoot = SQLITE_OK;
      isIndex = (pTE && !tableEntryIsTableRoot(pCur->pBtree, pTE, &rcRoot));
      if( rcRoot!=SQLITE_OK ) return rcRoot;
      storePayload = keyInfoHasLossyCollation(pCur->pKeyInfo);
    }
    if( pCur->pKeyInfo
     && pCur->pKeyInfo->nKeyField < pCur->pKeyInfo->nAllField ){
      nKeyField = (int)pCur->pKeyInfo->nKeyField;
      splitKey = 1;
      /* The sort key alone rebuilds the key columns unless one of them
      ** needs its record bytes. */
      bKeyOnly = !isIndex && !storePayload
              && !sortKeyRecordNeedsPayload(
                    (const u8*)pPayload->pKey, (int)pPayload->nKey, nKeyField);
      storePayload = 1;
    }
    /* Sort keys collapse INTEGER/integral REAL; keep the record if REAL type
    ** must survive reconstruction. */
    if( !storePayload
     && sortKeyRecordNeedsPayload(
          (const u8*)pPayload->pKey, (int)pPayload->nKey,
          isIndex ? 0 : (splitKey ? nKeyField : 0)) ){
      storePayload = 1;
    }
    CLEAR_CACHED_SEEK_KEY(pCur);
    rc = sortKeyFromIntRecordLocal(
        pCur, (const u8*)pPayload->pKey, (int)pPayload->nKey,
        isIndex ? 0 : (splitKey ? nKeyField : 0),
        aLocalSortKey, (int)sizeof(aLocalSortKey), &nSortKey);
    if( rc==SQLITE_OK ){
      pSortKey = aLocalSortKey;
    }else if( rc==SQLITE_NOTFOUND ){
      if( pCur->pSeekSortKey==pCur->aSeekSortKey ){
        pCur->pSeekSortKey = 0;
        pCur->nSeekSortKeyAlloc = 0;
      }
      rc = sortKeyFromRecordPrefixCollBuffer(
          (const u8*)pPayload->pKey, (int)pPayload->nKey,
          isIndex ? 0 : (splitKey ? nKeyField : 0),
          pCur->pKeyInfo,
          &pCur->pSeekSortKey, &pCur->nSeekSortKeyAlloc, &nSortKey);
      pSortKey = pCur->pSeekSortKey;
    }
    if( rc==SQLITE_OK ){
      const u8 *pCurrentKey = 0;
      int nCurrentKey = 0;
      Table *pTab = 0;
      ProllyAbsentNullCtx absentCtx = {0, 0};
      if( pCur->eState==CURSOR_VALID ){
        if( pCur->mmActive
         && (pCur->mergeSrc==MERGE_SRC_MUT
             || pCur->mergeSrc==MERGE_SRC_BOTH) ){
          ProllyMutMapEntry *pEntry;
          rc = currentMutMapEntry(pCur, &pEntry);
          if( rc==SQLITE_OK ){
            pCurrentKey = pEntry->pKey;
            nCurrentKey = pEntry->nKey;
          }
        }else if( prollyCursorIsValid(&pCur->pCur) ){
          prollyCursorKey(&pCur->pCur, &pCurrentKey, &nCurrentKey);
        }
      }
      if( rc==SQLITE_OK && storePayload && !isIndex
       && cursorCanonicalRowWrite(pCur) ){
        Index *pPk;
        int nCanon = 0;
        pTab = cursorRowTable(pCur);
        absentCtx.pTab = pTab;
        if( pTab && (pPk = sqlite3PrimaryKeyIndex(pTab))!=0 ){
          nSchemaField = pPk->nColumn;
          rc = trimTrailingAbsentNulls(pTab, 0, pStoredPayload, nStoredPayload,
                                      ppCanon, &nCanon);
          if( rc!=SQLITE_OK ) return rc;
          if( *ppCanon ){
            pStoredPayload = *ppCanon;
            nStoredPayload = nCanon;
          }
          /* With every other column absent the row is its key, and is
          ** stored as a key-covering row is: with no record. Otherwise a
          ** row written before the table gained a column and one written
          ** after it would differ in bytes while equal in value. */
          if( bKeyOnly ){
            DoltliteRecordInfo ri;
            doltliteRecordInfoInit(&ri);
            bKeyOnly = doltliteParseRecordStrict(
                           pStoredPayload, nStoredPayload, &ri)==SQLITE_OK
                    && ri.nField<=nKeyField;
            doltliteRecordInfoClear(&ri);
          }
        }else{
          bKeyOnly = 0;
        }
      }else{
        bKeyOnly = 0;
      }
      if( rc==SQLITE_OK
       && cursorCanonicalRowWrite(pCur)
       && storePayload && pCurrentKey
       && !(flags & BTREE_REWRITE)
       && nCurrentKey==nSortKey
       && memcmp(pCurrentKey, pSortKey, nSortKey)==0 ){
        const u8 *pOld;
        int nOld;
        int equal;
        rc = getCursorPayload(pCur, &pOld, &nOld);
        if( rc==SQLITE_OK ){
          rc = prollyValuesInterchangeable(
              pOld, nOld, pStoredPayload, nStoredPayload,
              nSchemaField,
              pTab ? prollyTableFieldAbsentIsNull : 0, &absentCtx, &equal);
        }
        if( rc==SQLITE_OK && equal && bKeyOnly ){
          /* The payload of a row stored with no record is rebuilt from its
          ** key. Keep it only if those bytes are really in storage. */
          int nRaw = 0;
          if( pCur->mmActive
           && (pCur->mergeSrc==MERGE_SRC_MUT
               || pCur->mergeSrc==MERGE_SRC_BOTH) ){
            ProllyMutMapEntry *pEntry;
            rc = currentMutMapEntry(pCur, &pEntry);
            if( rc==SQLITE_OK ) nRaw = pEntry->nVal;
          }else if( prollyCursorIsValid(&pCur->pCur) ){
            const u8 *pRaw;
            prollyCursorValue(&pCur->pCur, &pRaw, &nRaw);
          }
          if( nRaw<=0 ) equal = 0;
        }
        if( rc==SQLITE_OK && equal ){
          pStoredPayload = pOld;
          nStoredPayload = nOld;
          bKeyOnly = 0;
        }
      }
      if( rc==SQLITE_OK && !isIndex && splitKey ){
        if( pCurrentKey && nCurrentKey>nSortKey
         && memcmp(pCurrentKey,pSortKey,nSortKey)==0
         && sortKeyByteStartsField(pCurrentKey[nSortKey]) ){
          rc = prollyMutMapDelete(pCur->pMutMap,pCurrentKey,nCurrentKey,0);
        }else if( seekResult==0 && !(flags & BTREE_ISUPDATE)
               && (!pCurrentKey || nCurrentKey!=nSortKey
                  || memcmp(pCurrentKey,pSortKey,nSortKey)!=0) ){
          ProllyCursor base;
          int res;
          prollyCursorInit(&base,pCur->pBt->pStore,&pCur->pBt->cache,
                           &pCur->pCur.root,pCur->pCur.flags);
          rc = prollyCursorSeekBlob(&base,pSortKey,nSortKey,&res);
          if( rc==SQLITE_OK && res>0 && prollyCursorIsValid(&base) ){
            const u8 *pKey;
            int nKey;
            prollyCursorKey(&base,&pKey,&nKey);
            if( nKey>nSortKey && memcmp(pKey,pSortKey,nSortKey)==0
             && sortKeyByteStartsField(pKey[nSortKey]) ){
              rc = prollyMutMapDelete(pCur->pMutMap,pKey,nKey,0);
            }
          }
          prollyCursorClose(&base);
        }
      }
      if( rc==SQLITE_OK && storePayload
       && !(flags & BTREE_REWRITE)
       && cursorCanonicalRowWrite(pCur)
       && (pStoredPayload==(const u8*)pPayload->pKey
           || (ppCanon && *ppCanon && pStoredPayload==*ppCanon)) ){
        int nKeep = 0;
        /* A REPLACE over a clustered key overwrites without deleting; the
        ** seek that found the conflict leaves seekResult 0. */
        rc = prollyBaseBytesOverPendingDelete(pCur, pSortKey, nSortKey, 0,
                 pStoredPayload, nStoredPayload, nSchemaField,
                 ppCanon && *ppCanon, bKeyOnly ? 2 : seekResult==0,
                 pTab ? prollyTableFieldAbsentIsNull : 0, &absentCtx,
                 ppKeep, &nKeep);
        if( rc==SQLITE_OK && *ppKeep ){
          pStoredPayload = *ppKeep;
          nStoredPayload = nKeep;
          bKeyOnly = 0;
        }
      }
      if( rc==SQLITE_OK && bKeyOnly ){
        storePayload = 0;
        nStoredPayload = 0;
      }
    }
    if( rc==SQLITE_OK ){
      if( !(pCur->curFlags & BTCF_Incrblob) ){
        prollyInvalidateIncrblobCursorsByKey(
            pCur->pBt, pCur->pgnoRoot, pSortKey, nSortKey);
      }
      if( pCur->mmExactMiss
       && pCur->pMutMap
       && pCur->mmMissGeneration==pCur->pMutMap->generation
       && pCur->nMmMissKey==nSortKey
       && memcmp(pCur->aSeekSortKey, pSortKey, nSortKey)==0 ){
        if( flags & BTREE_SAVEPOSITION ) pCur->pMutMap->preferSorted = 0;
        rc = prollyMutMapInsertAbsent(
            pCur->pMutMap, pSortKey, nSortKey, 0,
            storePayload ? pStoredPayload : NULL,
            storePayload ? nStoredPayload : 0);
      }else if( storePayload ){
        rc = prollyMutMapInsertGetEntry(pCur->pMutMap,
                                 pSortKey, nSortKey, 0,
                                 pStoredPayload, nStoredPayload, &pInsertedEntry);
      }else{
        rc = prollyMutMapInsertGetEntry(pCur->pMutMap,
                                 pSortKey, nSortKey, 0,
                                 NULL, 0, &pInsertedEntry);
      }
    }
  }

  if( rc==SQLITE_OK && !pCur->curIntKey ){
    rc = doltliteBtreeNocaseNulInsert(
        pCur, (const u8*)pPayload->pKey, (int)pPayload->nKey);
    if( rc==SQLITE_OK ){
      rc = doltliteBtreeNumericDescInsert(pCur, pSortKey, nSortKey);
    }
  }
  if( rc!=SQLITE_OK ){
    return rc;
  }

  {
    int canDefer = (pCur->pgnoRoot > 1);
    if( canDefer && mutMapShouldDrain(pCur) ){
      canDefer = 0;
    }
    if( canDefer ){
      if( (flags & BTREE_SAVEPOSITION) && pCur->curIntKey ){
        pCur->eState = CURSOR_VALID;
        pCur->curFlags |= BTCF_ValidNKey;
        pCur->cachedIntKey = pPayload->nKey;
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
          pCur->mmIdx = -1;
          pCur->mmPhysIdx = (int)(pEntry - pCur->pMutMap->aEntries);
          pCur->mmActive = 1;
          pCur->mmPhysActive = 1;
          pCur->mergeSrc = MERGE_SRC_MUT;
          if( prollyCursorIsValid(&pCur->pCur) ){
            const u8 *pTreeKey;
            int nTreeKey;
            prollyCursorKey(&pCur->pCur, &pTreeKey, &nTreeKey);
            if( nTreeKey==pEntry->nKey
             && memcmp(pTreeKey, pEntry->pKey, nTreeKey)==0 ){
              pCur->mergeSrc = MERGE_SRC_BOTH;
            }
          }
          pCur->deferredTreeSeek = (pCur->mergeSrc == MERGE_SRC_MUT);
          pCur->curFlags &= ~BTCF_AtLast;
          pCur->eState = CURSOR_VALID;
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
  }

  CLEAR_CACHED_PAYLOAD(pCur);
  rc = flushMutMap(pCur);
  if( rc!=SQLITE_OK ) return rc;
  {
    struct TableEntry *pTE2 = findTable(pCur->pBtree, pCur->pgnoRoot);
    if( pTE2 ){
      prollyCursorClose(&pCur->pCur);
      prollyCursorInit(&pCur->pCur, pCur->pBt->pStore, &pCur->pBt->cache,
                       &pTE2->root, pTE2->flags);
      prollyCursorAllowSparse(&pCur->pCur, 1);
      pCur->pCur.bAllowPrefix = 1;
    }
  }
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
    if( rc==SQLITE_OK ) pCur->eState = CURSOR_VALID;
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

  pTE = findTable(pCur->pBtree, pCur->pgnoRoot);
  if( pTE ){
    prollyCursorClose(&pCur->pCur);
    prollyCursorInit(&pCur->pCur, pCur->pBt->pStore, &pCur->pBt->cache,
                     &pTE->root, pTE->flags);
    prollyCursorAllowSparse(&pCur->pCur, 1);
    pCur->pCur.bAllowPrefix = 1;
  }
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
    for(i=0; i<pBtree->cat.n; i++){
      struct TableEntry *pTE = &pBtree->cat.a[i];
      rc = flushPendingForTable(pBtree, pBt, pTE, 0);
      if( rc!=SQLITE_OK ) return rc;
    }
  }
  return rc;
}

static int btreeDeleteImmediate(BtCursor *pCur){
  int rc;

  CLEAR_CACHED_PAYLOAD(pCur);
  rc = flushMutMap(pCur);
  if( rc!=SQLITE_OK ){
    return rc;
  }

  {
    struct TableEntry *pTE2 = findTable(pCur->pBtree, pCur->pgnoRoot);
    if( pTE2 ){
      prollyCursorClose(&pCur->pCur);
      prollyCursorInit(&pCur->pCur, pCur->pBt->pStore, &pCur->pBt->cache,
                       &pTE2->root, pTE2->flags);
      prollyCursorAllowSparse(&pCur->pCur, 1);
      pCur->pCur.bAllowPrefix = 1;
    }
  }

  pCur->curFlags &= ~(BTCF_ValidNKey|BTCF_AtLast);
  return rc;
}
int prollyBtCursorInsert(
  BtCursor *pCur,
  const BtreePayload *pPayload,
  int flags,
  int seekResult
){
  u8 *pKeep = 0;
  u8 *pCanon = 0;
  int rc;
  if( pCur->eState==CURSOR_FAULT && pCur->bCatalogGone ){
    return doltliteBtreeCursorFaultCode(pCur);
  }
  pCur->pBtree->bTxnWrote = 1;
  rc = btCursorInsertImpl(pCur, pPayload, flags, seekResult,
                              &pKeep, &pCanon);
  sqlite3_free(pKeep);
  sqlite3_free(pCanon);
  return rc;
}

int sqlite3BtreeInsert(
  BtCursor *pCur,
  const BtreePayload *pPayload,
  int flags,
  int seekResult
){
  if( !pCur ) return SQLITE_OK;
  if( pCur->pCurOps!=&prollyCursorOps ){
    flags &= ~(BTREE_ISUPDATE|BTREE_REWRITE);
  }
  return btreeReadResult(pCur->pBtree,
      pCur->pCurOps->xInsert(pCur, pPayload, flags, seekResult));
}

int prollyBtCursorDelete(BtCursor *pCur, u8 flags){
  int rc;
  const u8 *pKey = 0;
  int nKey = 0;
  i64 iKey = 0;

  u8 *pSavedDelKey = 0;
  int nSavedDelKey = 0;
  int savedDelKeyOwned = 0;
  i64 savedIntKey = 0;
  int hasSavedKey = 0;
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
    if( pCur->curIntKey ){
      if( pCur->mmActive
       && (pCur->mergeSrc==MERGE_SRC_MUT || pCur->mergeSrc==MERGE_SRC_BOTH) ){
        ProllyMutMapEntry *pEntry;
        int rcEntry = currentMutMapEntry(pCur, &pEntry);
        if( rcEntry!=SQLITE_OK ) return rcEntry;
        savedIntKey = prollyMutMapEntryIntKey(pEntry);
        hasSavedKey = 1;
      }else if( !prollyCursorIsValid(&pCur->pCur)
       && (pCur->curFlags & BTCF_ValidNKey) ){
        savedIntKey = pCur->cachedIntKey;
        hasSavedKey = 1;
      }else if( prollyCursorIsValid(&pCur->pCur) ){
        savedIntKey = prollyCursorIntKey(&pCur->pCur);
        hasSavedKey = 1;
      }
    } else {
      if( pCur->nSeekSortKey>0
       && pCur->nSeekKeyField==0
       && ((flags & BTREE_AUXDELETE) || cachedSeekKeyMatchesCurrent(pCur)) ){
        pSavedDelKey = pCur->pSeekSortKey;
        nSavedDelKey = pCur->nSeekSortKey;
        hasSavedKey = 1;
      }else if( pCur->mmActive
       && (pCur->mergeSrc==MERGE_SRC_MUT || pCur->mergeSrc==MERGE_SRC_BOTH) ){
        ProllyMutMapEntry *e;
        int rcEntry = currentMutMapEntry(pCur, &e);
        if( rcEntry!=SQLITE_OK ) return rcEntry;
        pSavedDelKey = sqlite3_malloc(e->nKey);
        if( !pSavedDelKey ) return SQLITE_NOMEM;
        memcpy(pSavedDelKey, e->pKey, e->nKey);
        nSavedDelKey = e->nKey;
        savedDelKeyOwned = 1;
        hasSavedKey = 1;
      }else if( pCur->pCachedPayload && pCur->nCachedPayload > 0
             && !prollyCursorIsValid(&pCur->pCur) ){
        int nDelKeyField = 0;
        if( pCur->pKeyInfo
         && pCur->pKeyInfo->nKeyField < pCur->pKeyInfo->nAllField ){
          struct TableEntry *pTE = findTable(pCur->pBtree, pCur->pgnoRoot);
          int rcRoot = SQLITE_OK;
          if( pTE && !tableEntryIsTableRoot(pCur->pBtree, pTE, &rcRoot) ){
            if( rcRoot!=SQLITE_OK ) return rcRoot;
            nDelKeyField = 0;
          }else{
            nDelKeyField = (int)pCur->pKeyInfo->nKeyField;
          }
        }
        CLEAR_CACHED_SEEK_KEY(pCur);
        if( pCur->pSeekSortKey==pCur->aSeekSortKey ){
          pCur->pSeekSortKey = 0;
          pCur->nSeekSortKeyAlloc = 0;
        }
        rc = sortKeyFromRecordPrefixCollBuffer(
            pCur->pCachedPayload, pCur->nCachedPayload,
            nDelKeyField, pCur->pKeyInfo,
            &pCur->pSeekSortKey, &pCur->nSeekSortKeyAlloc,
            &nSavedDelKey);
        if( rc!=SQLITE_OK ) return rc;
        pSavedDelKey = pCur->pSeekSortKey;
        hasSavedKey = 1;
      }else if( prollyCursorIsValid(&pCur->pCur) ){
        const u8 *pTmp; int nTmp;
        prollyCursorKey(&pCur->pCur, &pTmp, &nTmp);
        pSavedDelKey = sqlite3_malloc(nTmp);
        if( !pSavedDelKey ) return SQLITE_NOMEM;
        memcpy(pSavedDelKey, pTmp, nTmp);
        nSavedDelKey = nTmp;
        savedDelKeyOwned = 1;
        hasSavedKey = 1;
      }
    }
  }

  rc = syncSavepoints(pCur);
  if( rc!=SQLITE_OK ) goto delete_cleanup;

  if( pCur->pgnoRoot==1 ){
    rc = ensureStatementSavepointsCaptured(pCur->pBtree);
    if( rc!=SQLITE_OK ) goto delete_cleanup;
    pCur->pBtree->bMasterRootChangedTxn = 1;
  }

  rc = saveAllCursors(pCur->pBtree, pCur->pBt, pCur->pgnoRoot, pCur);
  if( rc!=SQLITE_OK ) goto delete_cleanup;

  if( pCur->curIntKey && hasSavedKey ){
    prollyInvalidateIncrblobCursors(pCur->pBt, pCur->pgnoRoot, savedIntKey, 0);
  }else if( !pCur->curIntKey && hasSavedKey ){
    prollyInvalidateIncrblobCursorsByKey(
        pCur->pBt, pCur->pgnoRoot, pSavedDelKey, nSavedDelKey);
  }

  rc = ensureMutMap(pCur);
  if( rc!=SQLITE_OK ) goto delete_cleanup;

  /* No key: no-op. Falling through would delete rowid 0 or ''. */
  if( !hasSavedKey ){
    rc = SQLITE_OK;
    goto delete_cleanup;
  }
  if( pCur->curIntKey ){
    iKey = savedIntKey;
    if( pCur->mmExactMiss
     && pCur->pMutMap
     && pCur->mmMissGeneration==pCur->pMutMap->generation
     && pCur->mmMissIntKey==iKey ){
      rc = prollyMutMapDeleteAbsent(pCur->pMutMap, NULL, 0, iKey);
    }else if( pCur->mmActive
     && pCur->mmPhysActive
     && pCur->pMutMap
     && (pCur->mergeSrc==MERGE_SRC_MUT || pCur->mergeSrc==MERGE_SRC_BOTH) ){
      ProllyMutMapEntry *pEntry;
      int rcEntry = currentMutMapEntry(pCur, &pEntry);
      if( rcEntry!=SQLITE_OK ){
        rc = rcEntry;
        goto delete_cleanup;
      }
      if( pEntry->op==PROLLY_EDIT_INSERT
       && prollyMutMapEntryIntKey(pEntry)==iKey ){
        rc = prollyMutMapDeleteEntry(pCur->pMutMap, pEntry);
        pDelEntry = pEntry;
      }else{
        rc = prollyMutMapDeleteGetEntry(pCur->pMutMap, NULL, 0, iKey,
                                        &pDelEntry);
      }
    }else{
      rc = prollyMutMapDeleteGetEntry(pCur->pMutMap, NULL, 0, iKey,
                                      &pDelEntry);
    }
  } else {
    pKey = pSavedDelKey;
    nKey = nSavedDelKey;
    if( pCur->mmExactMiss
     && pCur->pMutMap
     && pCur->mmMissGeneration==pCur->pMutMap->generation
     && pCur->nMmMissKey==nKey
     && memcmp(pCur->aSeekSortKey, pKey, nKey)==0 ){
      rc = prollyMutMapDeleteAbsent(pCur->pMutMap, pKey, nKey, 0);
    }else if( pCur->mmActive
     && pCur->mmPhysActive
     && pCur->pMutMap
     && (pCur->mergeSrc==MERGE_SRC_MUT || pCur->mergeSrc==MERGE_SRC_BOTH) ){
      ProllyMutMapEntry *pEntry;
      int rcEntry = currentMutMapEntry(pCur, &pEntry);
      if( rcEntry!=SQLITE_OK ){
        rc = rcEntry;
        goto delete_cleanup;
      }
      if( pEntry->op==PROLLY_EDIT_INSERT
       && pEntry->nKey==nKey
       && nKey>0
       && memcmp(pEntry->pKey, pKey, nKey)==0 ){
        rc = prollyMutMapDeleteEntry(pCur->pMutMap, pEntry);
        pDelEntry = pEntry;
      }else{
        rc = prollyMutMapDeleteGetEntry(pCur->pMutMap, pKey, nKey, 0,
                                        &pDelEntry);
      }
    }else{
      rc = prollyMutMapDeleteGetEntry(pCur->pMutMap, pKey, nKey, 0,
                                      &pDelEntry);
    }
  }

  if( rc!=SQLITE_OK ) goto delete_cleanup;
  if( pDelEntry && prollyCursorIsValid(&pCur->pCur) ){
    struct TableEntry *pTE = findTable(pCur->pBtree, pCur->pgnoRoot);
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
      if( flags & (BTREE_SAVEPOSITION | BTREE_AUXDELETE) ){
        pCur->flushSeekEdits = 1;
        if( pCur->curIntKey && hasSavedKey ){
          /* Hole at the deleted key; tree may sit past pending rows still owed. */
          pCur->cachedIntKey = iKey;
          pCur->curFlags |= BTCF_DeleteKey;
        }else if( !pCur->curIntKey && hasSavedKey && nKey>0 ){
          /* Park on the tombstone so the next step resumes here, not a stale key. */
          ProllyMutMapEntry *pEntry = 0;
          rc = prollyMutMapFindRc(pCur->pMutMap, pKey, nKey, 0, &pEntry);
          if( rc!=SQLITE_OK ) goto delete_cleanup;
          if( pEntry ){
            setCursorToMutMapMissingEntryPhys(
                pCur, (int)(pEntry - pCur->pMutMap->aEntries));
            pCur->deferredTreeSeek = 1;
          }
        }
        pCur->eState = CURSOR_SKIPNEXT;
        pCur->skipNext = 0;
      } else {
        pCur->eState = CURSOR_INVALID;
      }
      rc = SQLITE_OK;
      goto delete_cleanup;
    }
  }

  rc = btreeDeleteImmediate(pCur);
  if( rc!=SQLITE_OK ) goto delete_cleanup;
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
    /* Mutmap-aware read: a pending row has no tree node. */
    const u8 *pVal;
    int nVal;
    rc = getCursorPayload(pSrc, &pVal, &nVal);
    if( rc!=SQLITE_OK ){
      return btreeReadResult(pSrc->pBtree, rc);
    }
    payload.nKey = iKey;
    payload.pData = pVal;
    payload.nData = nVal;
  } else {
    /* Tree keys are sort keys, not SQLite records; pass the stored record. */
    const u8 *pKey;
    int nKey;
    rc = getCursorPayload(pSrc, &pKey, &nKey);
    if( rc!=SQLITE_OK ){
      return btreeReadResult(pSrc->pBtree, rc);
    }
    payload.pKey = pKey;
    payload.nKey = nKey;
  }

  rc = sqlite3BtreeInsert(pDest, &payload, 0, 0);
  return rc;
}


#ifndef SQLITE_OMIT_INCRBLOB

int prollyBtCursorPayloadChecked(BtCursor *pCur, u32 offset, u32 amt, void *pBuf){
  const u8 *pVal;
  int nVal;
  int rc;

  if( pCur->eState==CURSOR_REQUIRESEEK ){
    int differentRow = 0;
    rc = restoreCursorPosition(pCur, &differentRow);
    if( rc!=SQLITE_OK ) return rc;
    if( differentRow ){
      pCur->eState = CURSOR_INVALID;
      return SQLITE_ABORT;
    }
  }
  if( pCur->eState==CURSOR_FAULT ){
    return pCur->skipNext ? pCur->skipNext : SQLITE_ABORT;
  }
  if( pCur->eState!=CURSOR_VALID ){
    return SQLITE_ABORT;
  }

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
    int rcEntry = currentMutMapEntry(pCur, &e);
    if( rcEntry!=SQLITE_OK ) return rcEntry;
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

  if( pCur->curIntKey && pCur->pCur.eState==PROLLY_CURSOR_VALID ){
    const u8 *pVal;
    int nVal;
    int nAvail;
    prollyBtreeCursorCurrentTreeValueSpan(pCur, &pVal, &nVal, &nAvail);
    if( nAvail<nVal ){
      return prollyBtreeCursorCurrentTreeValueCopy(pCur, offset, amt, pBuf);
    }
  }

  rc = getCursorPayload(pCur, &pVal, &nVal);
  if( rc!=SQLITE_OK ){
    return rc;
  }

  if( (i64)offset + (i64)amt > (i64)nVal ){
    return SQLITE_CORRUPT_BKPT;
  }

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

  if( pCur->eState==CURSOR_REQUIRESEEK ){
    int differentRow = 0;
    rc = restoreCursorPosition(pCur, &differentRow);
    if( rc!=SQLITE_OK ) return rc;
    if( differentRow ){
      pCur->eState = CURSOR_INVALID;
      return SQLITE_ABORT;
    }
  }
  if( pCur->eState==CURSOR_FAULT ){
    return pCur->skipNext ? pCur->skipNext : SQLITE_ABORT;
  }
  if( pCur->eState!=CURSOR_VALID ){
    return SQLITE_ABORT;
  }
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
    if( pCur->mmActive
     && (pCur->mergeSrc==MERGE_SRC_MUT || pCur->mergeSrc==MERGE_SRC_BOTH) ){
      ProllyMutMapEntry *pEntry;
      int rcEntry = currentMutMapEntry(pCur, &pEntry);
      if( rcEntry!=SQLITE_OK ){
        sqlite3_free(pNew);
        return rcEntry;
      }
      payload.nKey = prollyMutMapEntryIntKey(pEntry);
    }else{
      payload.nKey = prollyCursorIntKey(&pCur->pCur);
    }
    savedIntKey = payload.nKey;
    hasSavedIntKey = 1;
    payload.pData = pNew;
    payload.nData = nVal;
  } else {
    payload.pKey = pNew;
    payload.nKey = nVal;
  }

  rc = sqlite3BtreeInsert(pCur, &payload, 0, 0);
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


int doltliteMaterializeDefaultColumn(
  sqlite3 *db,
  const char *zDb,
  const char *zTable,
  const char *zColumn
){
  int iDb = sqlite3FindDbName(db, zDb);
  Table *pTab = sqlite3FindTable(db, zTable, zDb);
  Column *pCol;
  Btree *pBtree;
  BtShared *pBt;
  struct TableEntry *pTE;
  sqlite3_value *pDefault = 0;
  ProllyCursor cur;
  ProllyChunker chunker;
  DoltliteRecordInfo ri;
  UnpackedRecord record = {0};
  u8 *pDefaultRecord = 0;
  u8 *pOut = 0;
  int nAlloc = 0;
  int nDefaultAlloc = 0;
  int nDefaultRecord, nDefaultHdr, nDefault;
  int rc, res;

  if( iDb<0 || !pTab || !IsOrdinaryTable(pTab) || !HasRowid(pTab)
   || pTab->iPKey<0 || pTab->pCheck || pTab->u.tab.pFKey
   || (pTab->tabFlags & (TF_HasGenerated | TF_Strict)) ){
    return SQLITE_NOTFOUND;
  }
#ifndef SQLITE_OMIT_PROGRESS_CALLBACK
  if( db->xProgress ) return SQLITE_NOTFOUND;
#endif
  pCol = &pTab->aCol[pTab->nCol-1];
  if( sqlite3StrICmp(pCol->zCnName, zColumn)!=0 ) return SQLITE_NOTFOUND;
  pBtree = db->aDb[iDb].pBt;
  if( !pBtree || pBtree->pOrigBtree || pBtree->inTrans!=TRANS_WRITE ){
    return SQLITE_NOTFOUND;
  }
  pBt = pBtree->pBt;
  pTE = findTable(pBtree, pTab->tnum);
  if( !pTE || !(pTE->flags & PROLLY_NODE_INTKEY) ) return SQLITE_NOTFOUND;
  rc = sqlite3ValueFromExpr(db, sqlite3ColumnExpr(pTab, pCol), ENC(db),
                           pCol->affinity, &pDefault);
  if( rc!=SQLITE_OK ) return rc;
  if( !pDefault || (pDefault->flags & MEM_Null) ){
    sqlite3ValueFree(pDefault);
    return SQLITE_NOTFOUND;
  }
  record.nField = 1;
  record.aMem = pDefault;
  rc = serializeUnpackedRecordBuffer(&record, &pDefaultRecord,
                                      &nDefaultAlloc, &nDefaultRecord);
  sqlite3ValueFree(pDefault);
  if( rc!=SQLITE_OK ) goto default_cleanup;
  nDefaultHdr = pDefaultRecord[0];
  nDefault = nDefaultRecord-nDefaultHdr;

  rc = syncBtreeSavepoints(pBtree);
  if( rc==SQLITE_OK ) rc = ensureStatementSavepointsCaptured(pBtree);
  if( rc==SQLITE_OK ) rc = saveAllCursors(pBtree, pBt, pTab->tnum, 0);
  if( rc==SQLITE_OK ) rc = flushPendingForTable(pBtree, pBt, pTE, 0);
  if( rc!=SQLITE_OK ) goto default_cleanup;
  rc = prollyChunkerInitWithCache(&chunker, pBt->pStore, &pBt->cache,
                                  pTE->flags);
  if( rc!=SQLITE_OK ) goto default_cleanup;
  doltliteRecordInfoInit(&ri);
  prollyCursorInit(&cur, pBt->pStore, &pBt->cache, &pTE->root, pTE->flags);
  rc = prollyCursorFirst(&cur, &res);
  while( rc==SQLITE_OK && prollyCursorIsValid(&cur) ){
    const u8 *pVal, *pKey;
    int nVal, nKey, nHdrVarint, nHdr, nNewHdr, nNewVarint, nOut, i;
    u64 hdr;
    if( AtomicLoad(&db->u1.isInterrupted) ){
      rc = SQLITE_INTERRUPT;
      break;
    }
    prollyCursorValue(&cur, &pVal, &nVal);
    rc = doltliteParseRecordStrict(pVal, nVal, &ri);
    if( rc!=SQLITE_OK ) break;
    /* Short records need their earlier defaults materialized by the VDBE. */
    if( ri.nField!=pTab->nCol-1 ){
      rc = SQLITE_NOTFOUND;
      break;
    }
    for(i=0; i<ri.nField; i++){
      if( i!=pTab->iPKey && pTab->aCol[i].notNull && ri.aType[i]==0 ){
        rc = SQLITE_NOTFOUND;
        break;
      }
    }
    if( rc!=SQLITE_OK ) break;
    nHdrVarint = dlReadVarint(pVal, pVal+nVal, &hdr);
    nHdr = (int)hdr;
    nNewHdr = nHdr-nHdrVarint+nDefaultHdr-1;
    nNewVarint = sqlite3VarintLen(nNewHdr);
    nNewHdr += nNewVarint;
    if( sqlite3VarintLen(nNewHdr)>nNewVarint ) nNewHdr++;
    if( (i64)nVal+nNewHdr-nHdr+nDefault>db->aLimit[SQLITE_LIMIT_LENGTH] ){
      rc = SQLITE_TOOBIG;
      break;
    }
    nOut = nVal+nNewHdr-nHdr+nDefault;
    if( nAlloc<nOut ){
      u8 *pNew = sqlite3_realloc64(pOut, (sqlite3_uint64)nOut);
      if( !pNew ){
        rc = SQLITE_NOMEM;
        break;
      }
      pOut = pNew;
      nAlloc = nOut;
    }
    nNewVarint = sqlite3PutVarint(pOut, nNewHdr);
    memcpy(pOut+nNewVarint, pVal+nHdrVarint, nHdr-nHdrVarint);
    memcpy(pOut+nNewHdr-nDefaultHdr+1, pDefaultRecord+1, nDefaultHdr-1);
    memcpy(pOut+nNewHdr, pVal+nHdr, nVal-nHdr);
    memcpy(pOut+nOut-nDefault, pDefaultRecord+nDefaultHdr, nDefault);
    prollyCursorKey(&cur, &pKey, &nKey);
    rc = prollyChunkerAdd(&chunker, pKey, nKey, pOut, nOut);
    if( rc==SQLITE_OK ) rc = prollyCursorNext(&cur);
  }
  if( rc==SQLITE_OK ) rc = prollyChunkerFinish(&chunker);
  if( rc==SQLITE_OK ){
    prollyInvalidateIncrblobCursors(pBt, pTab->tnum, 0, 1);
    prollyChunkerGetRoot(&chunker, &pTE->root);
  }
  prollyCursorClose(&cur);
  prollyChunkerFree(&chunker);
  doltliteRecordInfoClear(&ri);
default_cleanup:
  sqlite3_free(pDefaultRecord);
  sqlite3_free(pOut);
  return rc;
}

/* Forward-declared: doltlite_internal.h redefines TableEntry incompatibly. */
extern int doltliteIndexAccumRowDelta(
  sqlite3 *db,
  Index *pIdx,
  ProllyMutMap *pMap,
  int iPKey, i64 intKey,
  const u8 *pOldVal, int nOldVal,
  const u8 *pNewVal, int nNewVal
);
extern int doltliteIndexFlushDelta(
  sqlite3 *db,
  ChunkStore *cs,
  ProllyCache *cache,
  ProllyHash *pIdxRoot,
  u8 idxFlags,
  Index *pIdx,
  ProllyMutMap *pMap,
  int checkUnique
);

typedef struct RawRowIndex RawRowIndex;
struct RawRowIndex {
  Index *pIdx;
  struct TableEntry *pTE;
  ProllyHash workRoot;
  ProllyMutMap mm;
};

/* Allocated copy of the tree value at pKey/intKey, or NULL if absent. */
static int readRowValue(
  BtShared *pBt,
  const ProllyHash *pRoot, u8 flags,
  const u8 *pKey, int nKey, i64 intKey,
  u8 **ppOld, int *pnOld, int *pbFound
){
  ProllyCursor cur;
  int rc;
  int res = 0;
  *ppOld = 0;
  *pnOld = 0;
  if( pbFound ) *pbFound = 0;
  prollyCursorInit(&cur, pBt->pStore, &pBt->cache, pRoot, flags);
  if( flags & PROLLY_NODE_INTKEY ){
    rc = prollyCursorSeekInt(&cur, intKey, &res);
  }else{
    rc = prollyCursorSeekBlob(&cur, pKey, nKey, &res);
  }
  if( rc==SQLITE_OK && res==0 && prollyCursorIsValid(&cur) ){
    const u8 *pVal = 0;
    int nVal = 0;
    if( pbFound ) *pbFound = 1;
    prollyCursorValue(&cur, &pVal, &nVal);
    if( nVal>0 ){
      *ppOld = sqlite3_malloc(nVal);
      if( !*ppOld ){
        prollyCursorClose(&cur);
        return SQLITE_NOMEM;
      }
      memcpy(*ppOld, pVal, nVal);
      *pnOld = nVal;
    }
  }
  prollyCursorClose(&cur);
  return rc;
}

static int rawRowsFlush(
  sqlite3 *db,
  BtShared *pBt,
  ProllyHash *pTableRoot, u8 tableFlags,
  ProllyMutMap *pRows,
  RawRowIndex *aIdx, int nIdx,
  int checkUnique, Index **ppUniqueViolation
){
  int rc = SQLITE_OK;
  int i;
  if( !prollyMutMapIsEmpty(pRows) ){
    ProllyMutator mut;
    memset(&mut, 0, sizeof(mut));
    mut.pStore = pBt->pStore;
    mut.pCache = &pBt->cache;
    memcpy(&mut.oldRoot, pTableRoot, sizeof(ProllyHash));
    mut.pEdits = pRows;
    mut.flags = tableFlags;
    rc = prollyMutateFlush(&mut);
    if( rc==SQLITE_OK ) memcpy(pTableRoot, &mut.newRoot, sizeof(ProllyHash));
    prollyMutMapClear(pRows);
  }
  for(i=0; i<nIdx && rc==SQLITE_OK; i++){
    rc = doltliteIndexFlushDelta(db, pBt->pStore, &pBt->cache,
        &aIdx[i].workRoot, aIdx[i].pTE->flags, aIdx[i].pIdx,
        &aIdx[i].mm, checkUnique);
    if( rc==SQLITE_CONSTRAINT_UNIQUE && ppUniqueViolation ){
      *ppUniqueViolation = aIdx[i].pIdx;
    }
    prollyMutMapClear(&aIdx[i].mm);
  }
  return rc;
}

/* Old values are read from the tree, so a key seen twice is flushed before
** its second edit; the index entries otherwise come from a stale row. */
int doltliteApplyRawRowMutations(
  sqlite3 *db,
  const char *zTable,
  const DoltliteRawRow *aRow, int nRow,
  int checkUnique, Index **ppUniqueViolation
){
  Btree *pBtree;
  BtShared *pBt;
  struct TableEntry *pTE = 0;
  ProllyHash tableRoot;
  ProllyMutMap mm;
  RawRowIndex *aIdx = 0;
  int nIdx = 0;
  int nIdxInit = 0;
  Table *pTab = 0;
  Index *pIdx;
  int rc;
  int i, r;

  if( ppUniqueViolation ) *ppUniqueViolation = 0;
  if( !db || !zTable ) return SQLITE_MISUSE;
  if( db->nDb<=0 || !db->aDb[0].pBt ) return SQLITE_ERROR;
  pBtree = db->aDb[0].pBt;
  pBt = pBtree->pBt;
  if( !pBt ) return SQLITE_ERROR;
  rc = doltliteEnsureWriteTxnAndSavepoints(db);
  if( rc!=SQLITE_OK ) return rc;
  rc = syncBtreeSavepoints(pBtree);
  if( rc==SQLITE_OK ) rc = ensureStatementSavepointsCaptured(pBtree);
  if( rc!=SQLITE_OK ) return rc;

  pTab = sqlite3FindTable(db, zTable, "main");
  if( pTab && pTab->tnum>1 ){
    pTE = findTable(pBtree, pTab->tnum);
  }
  if( !pTE && !pTab && !DbHasProperty(db, 0, DB_SchemaLoaded) ){
    for(i=0; i<pBtree->cat.n; i++){
      if( pBtree->cat.a[i].zName
       && sqlite3_stricmp(pBtree->cat.a[i].zName, zTable)==0 ){
        pTE = &pBtree->cat.a[i];
        break;
      }
    }
  }
  if( !pTE ) return SQLITE_NOTFOUND;

  rc = saveAllCursors(pBtree, pBt, pTE->iTable, 0);
  if( rc==SQLITE_OK ) rc = flushPendingForTable(pBtree, pBt, pTE, 0);
  if( rc!=SQLITE_OK ) return rc;

  for(pIdx=pTab ? pTab->pIndex : 0; pIdx; pIdx=pIdx->pNext) nIdx++;
  if( nIdx>0 ){
    aIdx = sqlite3_malloc64(sizeof(RawRowIndex)*(u64)nIdx);
    if( !aIdx ) return SQLITE_NOMEM;
    nIdx = 0;
  }
  for(pIdx=pTab ? pTab->pIndex : 0; pIdx && rc==SQLITE_OK; pIdx=pIdx->pNext){
    struct TableEntry *pIdxTE = 0;
    /* WITHOUT ROWID PK is a pseudo-index on the table root; skip. */
    if( pIdx->idxType==SQLITE_IDXTYPE_PRIMARYKEY && !HasRowid(pTab) ) continue;
    for(i=0; i<pBtree->cat.n; i++){
      if( pBtree->cat.a[i].iTable==(Pgno)pIdx->tnum ){
        pIdxTE = &pBtree->cat.a[i];
        break;
      }
    }
    if( !pIdxTE ) continue;
    rc = saveAllCursors(pBtree, pBt, pIdxTE->iTable, 0);
    if( rc==SQLITE_OK ) rc = flushPendingForTable(pBtree, pBt, pIdxTE, 0);
    if( rc==SQLITE_OK ) rc = prollyMutMapInit(&aIdx[nIdx].mm, 0);
    if( rc==SQLITE_OK ){
      aIdx[nIdx].pIdx = pIdx;
      aIdx[nIdx].pTE = pIdxTE;
      memcpy(&aIdx[nIdx].workRoot, &pIdxTE->root, sizeof(ProllyHash));
      nIdx++;
      nIdxInit = nIdx;
    }
  }
  if( rc==SQLITE_OK ){
    rc = prollyMutMapInit(&mm, (pTE->flags & PROLLY_NODE_INTKEY) ? 1 : 0);
  }
  if( rc!=SQLITE_OK ){
    for(i=0; i<nIdxInit; i++) prollyMutMapFree(&aIdx[i].mm);
    sqlite3_free(aIdx);
    return rc;
  }

  memcpy(&tableRoot, &pTE->root, sizeof(ProllyHash));

  for(r=0; r<nRow && rc==SQLITE_OK; r++){
    const DoltliteRawRow *p = &aRow[r];
    ProllyMutMapEntry *pSeen = 0;
    u8 *pOldVal = 0;
    int nOldVal = 0;
    int oldFound = 0;
    u8 *pIdxNew = 0;
    int nIdxNew = 0;

    rc = prollyMutMapFindRc(&mm, p->pKey, p->nKey, p->intKey, &pSeen);
    if( rc==SQLITE_OK && pSeen ){
      rc = rawRowsFlush(db, pBt, &tableRoot, pTE->flags, &mm, aIdx, nIdx,
                        checkUnique, ppUniqueViolation);
    }
    if( rc==SQLITE_OK && nIdx>0 ){
      rc = readRowValue(pBt, &tableRoot, pTE->flags, p->pKey, p->nKey, p->intKey,
                        &pOldVal, &nOldVal, &oldFound);
    }
    if( rc==SQLITE_OK ){
      if( p->pVal ){
        rc = prollyMutMapInsert(&mm, p->pKey, p->nKey, p->intKey,
                                p->pVal, p->nVal);
      }else{
        rc = prollyMutMapDelete(&mm, p->pKey, p->nKey, p->intKey);
      }
    }
    /* Secondary indexes: KeyInfo path so NOCASE/RTRIM match VDBE encoding.
    ** An empty clustered value still carries the key columns. */
    if( rc==SQLITE_OK && nIdx>0 && oldFound && nOldVal<=0 ){
      rc = doltliteRecordFromClusteredKey(db, zTable, p->pKey, p->nKey,
                                          &pOldVal, &nOldVal);
    }
    if( rc==SQLITE_OK && nIdx>0 && p->pVal && p->nVal<=0 ){
      rc = doltliteRecordFromClusteredKey(db, zTable, p->pKey, p->nKey,
                                          &pIdxNew, &nIdxNew);
    }
    for(i=0; i<nIdx && rc==SQLITE_OK; i++){
      rc = doltliteIndexAccumRowDelta(db, aIdx[i].pIdx, &aIdx[i].mm,
          pTab->iPKey, p->intKey, pOldVal, nOldVal,
          pIdxNew ? pIdxNew : p->pVal, pIdxNew ? nIdxNew : p->nVal);
    }
    sqlite3_free(pIdxNew);
    sqlite3_free(pOldVal);
  }
  if( rc==SQLITE_OK ){
    rc = rawRowsFlush(db, pBt, &tableRoot, pTE->flags, &mm, aIdx, nIdx,
                      checkUnique, ppUniqueViolation);
  }
  if( rc==SQLITE_OK && nRow>0 ){
    prollyInvalidateIncrblobCursors(pBt, pTE->iTable, 0, 1);
    memcpy(&pTE->root, &tableRoot, sizeof(ProllyHash));
    for(i=0; i<nIdx; i++){
      memcpy(&aIdx[i].pTE->root, &aIdx[i].workRoot, sizeof(ProllyHash));
    }
    pBtree->bTxnWrote = 1;
    doltliteBtreeDropOrderMemos(pBtree);
  }
  prollyMutMapFree(&mm);
  for(i=0; i<nIdx; i++) prollyMutMapFree(&aIdx[i].mm);
  sqlite3_free(aIdx);
  return rc;
}

int doltliteEnsureWriteTxnAndSavepoints(sqlite3 *db){
  Btree *pBtree;
  int rc = SQLITE_OK;
  int target;

  if( !db || db->nDb<=0 || !db->aDb[0].pBt ) return SQLITE_ERROR;
  pBtree = db->aDb[0].pBt;
  if( pBtree->bCommandTxn ) pBtree->bCommandWritesRows = 1;
  /* Explicit txn: take a read first so a stale snapshot refuses the upgrade.
  ** Autocommit: begin the write directly (the read would stick BUSY forever). */
  if( pBtree->inTrans==TRANS_NONE && !db->autoCommit ){
    rc = sqlite3BtreeBeginTrans(pBtree, 0, 0);
    if( rc!=SQLITE_OK ) return rc;
  }
  if( pBtree->inTrans!=TRANS_WRITE ){
    rc = sqlite3BtreeBeginTrans(pBtree, 2, 0);
    if( rc!=SQLITE_OK ) return rc;
  }

  /* VC writes may skip SQL tables; mirror the savepoint stack first. */
  target = db->nSavepoint;
  while( pBtree->nSavepoint < target ){
    rc = pushSavepoint(pBtree, 0);
    if( rc!=SQLITE_OK ) return rc;
  }
  return SQLITE_OK;
}


#endif /* DOLTLITE_PROLLY */
