#ifdef DOLTLITE_PROLLY

#include "prolly_btree_int.h"

static int origBtreeCloseVt(Btree *p){
  int rc;
  assert( p!=0 && p->pOrigBtree!=0 );
  rc = origBtreeClose(p->pOrigBtree);
  p->pOrigBtree = 0;

  if( p->pBt ){
    p->pOps = &prollyBtreeOps;
    prollyBtreeClose(p);
    return rc;
  }

  if( p->pSchema && p->xFreeSchema ) p->xFreeSchema(p->pSchema);
  sqlite3_free(p);
  return rc;
}
static int origBtreeNewDbVt(Btree *p){
  assert( p!=0 && p->pOrigBtree!=0 );
  return origBtreeNewDb(p->pOrigBtree);
}
static int origBtreeSetCacheSizeVt(Btree *p, int mxPage){
  assert( p!=0 && p->pOrigBtree!=0 );
  return origBtreeSetCacheSize(p->pOrigBtree, mxPage);
}
static int origBtreeSetSpillSizeVt(Btree *p, int mxPage){
  assert( p!=0 && p->pOrigBtree!=0 );
  return origBtreeSetSpillSize(p->pOrigBtree, mxPage);
}
static int origBtreeSetMmapLimitVt(Btree *p, sqlite3_int64 szMmap){
  assert( p!=0 && p->pOrigBtree!=0 );
  return origBtreeSetMmapLimit(p->pOrigBtree, szMmap);
}
static int origBtreeSetPagerFlagsVt(Btree *p, unsigned pgFlags){
  assert( p!=0 && p->pOrigBtree!=0 );
  return origBtreeSetPagerFlags(p->pOrigBtree, pgFlags);
}
static int origBtreeSetPageSizeVt(Btree *p, int nPagesize, int nReserve, int eFix){
  assert( p!=0 && p->pOrigBtree!=0 );
  return origBtreeSetPageSize(p->pOrigBtree, nPagesize, nReserve, eFix);
}
static int origBtreeGetPageSizeVt(Btree *p){
  assert( p!=0 && p->pOrigBtree!=0 );
  return origBtreeGetPageSize(p->pOrigBtree);
}
static Pgno origBtreeMaxPageCountVt(Btree *p, Pgno mxPage){
  assert( p!=0 && p->pOrigBtree!=0 );
  return origBtreeMaxPageCount(p->pOrigBtree, mxPage);
}
static Pgno origBtreeLastPageVt(Btree *p){
  assert( p!=0 && p->pOrigBtree!=0 );
  return origBtreeLastPage(p->pOrigBtree);
}
static int origBtreeSecureDeleteVt(Btree *p, int newFlag){
  assert( p!=0 && p->pOrigBtree!=0 );
  return origBtreeSecureDelete(p->pOrigBtree, newFlag);
}
static int origBtreeGetRequestedReserveVt(Btree *p){
  assert( p!=0 && p->pOrigBtree!=0 );
  return origBtreeGetRequestedReserve(p->pOrigBtree);
}
static int origBtreeGetReserveNoMutexVt(Btree *p){
  assert( p!=0 && p->pOrigBtree!=0 );
  return origBtreeGetReserveNoMutex(p->pOrigBtree);
}
static int origBtreeSetAutoVacuumVt(Btree *p, int autoVacuum){
  assert( p!=0 && p->pOrigBtree!=0 );
  return origBtreeSetAutoVacuum(p->pOrigBtree, autoVacuum);
}
static int origBtreeGetAutoVacuumVt(Btree *p){
  assert( p!=0 && p->pOrigBtree!=0 );
  return origBtreeGetAutoVacuum(p->pOrigBtree);
}
static int origBtreeIncrVacuumVt(Btree *p){
  assert( p!=0 && p->pOrigBtree!=0 );
  return origBtreeIncrVacuum(p->pOrigBtree);
}
static const char *origBtreeGetFilenameVt(Btree *p){
  assert( p!=0 && p->pOrigBtree!=0 );
  return origBtreeGetFilename(p->pOrigBtree);
}
static const char *origBtreeGetJournalnameVt(Btree *p){
  assert( p!=0 && p->pOrigBtree!=0 );
  return origBtreeGetJournalname(p->pOrigBtree);
}
static int origBtreeIsReadonlyVt(Btree *p){
  assert( p!=0 && p->pOrigBtree!=0 );
  if( p->zPendingEngineFilename
   && (p->pendingEngineVfsFlags & SQLITE_OPEN_READONLY)!=0 ) return 1;
  return origBtreeIsReadonly(p->pOrigBtree);
}
static int origBtreeBeginTransVt(Btree *p, int wrFlag, int *pSchemaVersion){
  assert( p!=0 && p->pOrigBtree!=0 );
  if( wrFlag && origBtreeIsReadonlyVt(p) ) return SQLITE_READONLY;
  return origBtreeBeginTrans(p->pOrigBtree, wrFlag, pSchemaVersion);
}
static int origBtreeCommitPhaseOneVt(Btree *p, const char *zSuperJrnl){
  assert( p!=0 && p->pOrigBtree!=0 );
  return origBtreeCommitPhaseOne(p->pOrigBtree, zSuperJrnl);
}
static int origBtreeCommitPhaseTwoVt(Btree *p, int bCleanup){
  assert( p!=0 && p->pOrigBtree!=0 );
  return origBtreeCommitPhaseTwo(p->pOrigBtree, bCleanup);
}
static int origBtreeCommitVt(Btree *p){
  assert( p!=0 && p->pOrigBtree!=0 );
  return origBtreeCommit(p->pOrigBtree);
}
static int origBtreeRollbackVt(Btree *p, int tripCode, int writeOnly){
  assert( p!=0 && p->pOrigBtree!=0 );
  return origBtreeRollback(p->pOrigBtree, tripCode, writeOnly);
}
static int origBtreeBeginStmtVt(Btree *p, int iStatement){
  assert( p!=0 && p->pOrigBtree!=0 );
  return origBtreeBeginStmt(p->pOrigBtree, iStatement);
}
static int origBtreeSavepointVt(Btree *p, int op, int iSavepoint){
  assert( p!=0 && p->pOrigBtree!=0 );
  return origBtreeSavepoint(p->pOrigBtree, op, iSavepoint);
}
static int origBtreeTxnStateVt(Btree *p){
  assert( p!=0 && p->pOrigBtree!=0 );
  return origBtreeTxnState(p->pOrigBtree);
}
static int origBtreeCreateTableVt(Btree *p, Pgno *piTable, int flags){
  assert( p!=0 && p->pOrigBtree!=0 );
  return origBtreeCreateTable(p->pOrigBtree, piTable, flags);
}
static int origBtreeDropTableVt(Btree *p, int iTable, int *piMoved){
  assert( p!=0 && p->pOrigBtree!=0 );
  return origBtreeDropTable(p->pOrigBtree, iTable, piMoved);
}
static int origBtreeClearTableVt(Btree *p, int iTable, i64 *pnChange){
  assert( p!=0 && p->pOrigBtree!=0 );
  return origBtreeClearTable(p->pOrigBtree, iTable, pnChange);
}
static void origBtreeGetMetaVt(Btree *p, int idx, u32 *pValue){
  assert( p!=0 && p->pOrigBtree!=0 );
  origBtreeGetMeta(p->pOrigBtree, idx, pValue);
}
static int origBtreeUpdateMetaVt(Btree *p, int idx, u32 value){
  assert( p!=0 && p->pOrigBtree!=0 );
  return origBtreeUpdateMeta(p->pOrigBtree, idx, value);
}
static void *origBtreeSchemaVt(Btree *p, int nBytes, void (*xFree)(void*)){
  assert( p!=0 && p->pOrigBtree!=0 );
  return (void*)origBtreeSchema(p->pOrigBtree, nBytes, xFree);
}
static int origBtreeSchemaLockedVt(Btree *p){
  assert( p!=0 && p->pOrigBtree!=0 );
  return origBtreeSchemaLocked(p->pOrigBtree);
}
static int origBtreeLockTableVt(Btree *p, int iTab, u8 isWriteLock){
  assert( p!=0 && p->pOrigBtree!=0 );
  return origBtreeLockTable(p->pOrigBtree, iTab, isWriteLock);
}
static int origBtreeCursorVt(Btree *p, Pgno iTable, int wrFlag,
                             struct KeyInfo *pKeyInfo, BtCursor *pCur){
  void *pOC;
  int rc;
  assert( p!=0 && p->pOrigBtree!=0 && pCur!=0 );
  pOC = sqlite3_malloc(origBtreeCursorSize());
  if( !pOC ) return SQLITE_NOMEM;
  memset(pOC, 0, origBtreeCursorSize());
  pCur->pOrigCursor = pOC;
  pCur->pCurOps = &origCursorVtOps;
  pCur->pBtree = p;
  rc = origBtreeCursor(p->pOrigBtree, iTable, wrFlag, pKeyInfo, pOC);
  if( rc!=SQLITE_OK ){
    sqlite3_free(pOC);
    pCur->pOrigCursor = 0;
  }
  return rc;
}
static void origBtreeEnterVt(Btree *p){
  origBtreeEnter(p->pOrigBtree);
}
static void origBtreeLeaveVt(Btree *p){
  origBtreeLeave(p->pOrigBtree);
}
static struct Pager *origBtreePagerVt(Btree *p){
  return (struct Pager*)origBtreePager(p->pOrigBtree);
}
#ifdef SQLITE_DEBUG
static int origBtreeClosesWithCursorVt(Btree *p, BtCursor *pCur){
  if( !p || !p->pOrigBtree || !pCur || !pCur->pOrigCursor ) return 0;
  if( pCur->pBtree!=p ) return 0;
  return origBtreeCursorIsLastOnSingle(pCur->pOrigCursor);
}
#endif

static int origCursorClearTableOfCursorVt(BtCursor *pCur){
  return origBtreeClearTableOfCursor(pCur->pOrigCursor);
}
static int origCursorCloseCursorVt(BtCursor *pCur){
  Btree *pWrapper = pCur->pBtree;
  int willAutoCloseInner;
  int rc;
  if( pCur->pOrigCursor==0 ) return SQLITE_OK;
  willAutoCloseInner = origBtreeCursorIsLastOnSingle(pCur->pOrigCursor);
  rc = origBtreeCloseCursor(pCur->pOrigCursor);
  sqlite3_free(pCur->pOrigCursor);
  pCur->pOrigCursor = 0;
  if( willAutoCloseInner && pWrapper ){
    pWrapper->pOrigBtree = 0;
    sqlite3_free(pWrapper);
  }
  return rc;
}
static int origCursorCursorHasMovedVt(BtCursor *pCur){
  return origBtreeCursorHasMoved(pCur->pOrigCursor);
}
static int origCursorCursorRestoreVt(BtCursor *pCur, int *pDifferentRow){
  return origBtreeCursorRestore(pCur->pOrigCursor, pDifferentRow);
}
static int origCursorFirstVt(BtCursor *pCur, int *pRes){
  return origBtreeFirst(pCur->pOrigCursor, pRes);
}
static int origCursorLastVt(BtCursor *pCur, int *pRes){
  return origBtreeLast(pCur->pOrigCursor, pRes);
}
static int origCursorNextVt(BtCursor *pCur, int flags){
  return origBtreeNext(pCur->pOrigCursor, flags);
}
static int origCursorPreviousVt(BtCursor *pCur, int flags){
  return origBtreePrevious(pCur->pOrigCursor, flags);
}
static int origCursorEofVt(BtCursor *pCur){
  return origBtreeEof(pCur->pOrigCursor);
}
static int origCursorIsEmptyVt(BtCursor *pCur, int *pRes){
  return origBtreeIsEmpty(pCur->pOrigCursor, pRes);
}
static int origCursorTableMovetoVt(BtCursor *pCur, i64 intKey, int bias, int *pRes){
  return origBtreeTableMoveto(pCur->pOrigCursor, intKey, bias, pRes);
}
static int origCursorIndexMovetoVt(BtCursor *pCur, UnpackedRecord *pIdxKey, int *pRes){
  return origBtreeIndexMoveto(pCur->pOrigCursor, pIdxKey, pRes);
}
static i64 origCursorIntegerKeyVt(BtCursor *pCur){
  return origBtreeIntegerKey(pCur->pOrigCursor);
}
static u32 origCursorPayloadSizeVt(BtCursor *pCur){
  u32 (*xFn)(void*) = origBtreePayloadSize;
  return xFn(pCur->pOrigCursor);
}
static int origCursorPayloadVt(BtCursor *pCur, u32 offset, u32 amt, void *pBuf){
  return origBtreePayload(pCur->pOrigCursor, offset, amt, pBuf);
}
static const void *origCursorPayloadFetchVt(BtCursor *pCur, u32 *pAmt){
  return origBtreePayloadFetch(pCur->pOrigCursor, pAmt);
}
static sqlite3_int64 origCursorMaxRecordSizeVt(BtCursor *pCur){
  sqlite3_int64 (*xFn)(void*) = origBtreeMaxRecordSize;
  return xFn(pCur->pOrigCursor);
}
static i64 origCursorOffsetVt(BtCursor *pCur){
  return origBtreeOffset(pCur->pOrigCursor);
}
static int origCursorInsertVt(BtCursor *pCur, const BtreePayload *pPayload, int flags, int seekResult){
  return origBtreeInsert(pCur->pOrigCursor, pPayload, flags, seekResult);
}
static int origCursorDeleteVt(BtCursor *pCur, u8 flags){
  return origBtreeDelete(pCur->pOrigCursor, flags);
}
static int origCursorTransferRowVt(BtCursor *pDest, BtCursor *pSrc, i64 iKey){
  return origBtreeTransferRow(pDest->pOrigCursor, pSrc->pOrigCursor, iKey);
}
static void origCursorClearCursorVt(BtCursor *pCur){
  origBtreeClearCursor(pCur->pOrigCursor);
}
static int origCursorCountVt(sqlite3 *db, BtCursor *pCur, i64 *pnEntry){
  return origBtreeCount(db, pCur->pOrigCursor, pnEntry);
}
static int origCursorCountRangeVt(
  sqlite3 *db,
  BtCursor *pCur,
  i64 iLower,
  i64 iUpper,
  i64 *pnEntry
){
  return origBtreeCountRange(db, pCur->pOrigCursor, iLower, iUpper, pnEntry);
}
static int origCursorCountIndexRangeVt(
  sqlite3 *db,
  BtCursor *pCur,
  UnpackedRecord *pLower,
  UnpackedRecord *pUpper,
  i64 *pnEntry
){
  return origBtreeCountIndexRange(db, pCur->pOrigCursor,
                                  pLower, pUpper, pnEntry);
}
static i64 origCursorRowCountEstVt(BtCursor *pCur){
  if( !pCur->pOrigCursor ) return -1;
  return origBtreeRowCountEst(pCur->pOrigCursor);
}
static void origCursorCursorPinVt(BtCursor *pCur){
  origBtreeCursorPin(pCur->pOrigCursor);
}
static void origCursorCursorUnpinVt(BtCursor *pCur){
  origBtreeCursorUnpin(pCur->pOrigCursor);
}
/* A cursor whose open failed has no stock cursor behind it. */
static void origCursorCursorHintFlagsVt(BtCursor *pCur, unsigned x){
  if( pCur->pOrigCursor ) origBtreeCursorHintFlags(pCur->pOrigCursor, x);
}
static int origCursorCursorHasHintVt(BtCursor *pCur, unsigned int mask){
  return pCur->pOrigCursor && origBtreeCursorHasHint(pCur->pOrigCursor, mask);
}
#ifndef SQLITE_OMIT_INCRBLOB
static int origCursorPayloadCheckedVt(BtCursor *pCur, u32 offset, u32 amt, void *pBuf){
  int (*xFn)(void*, u32, u32, void*) = origBtreePayloadChecked;
  return xFn(pCur->pOrigCursor, offset, amt, pBuf);
}
static int origCursorPutDataVt(BtCursor *pCur, u32 offset, u32 amt, void *pBuf){
  return origBtreePutData(pCur->pOrigCursor, offset, amt, pBuf);
}
static void origCursorIncrblobCursorVt(BtCursor *pCur){
  /* Stock incrblob reseeks on write; omitting this left blob handles stale. */
  origBtreeIncrblobCursor(pCur->pOrigCursor);
}
#endif
#ifndef NDEBUG
static int origCursorCursorIsValidVt(BtCursor *pCur){
  (void)pCur;
  return 1;
}
#endif
static int origCursorCursorIsValidNNVt(BtCursor *pCur){
  return origBtreeCursorIsValidNN(pCur->pOrigCursor);
}

const struct BtreeOps origBtreeVtOps = {
  origBtreeCloseVt,
  origBtreeNewDbVt,
  origBtreeSetCacheSizeVt,
  origBtreeSetSpillSizeVt,
  origBtreeSetMmapLimitVt,
  origBtreeSetPagerFlagsVt,
  origBtreeSetPageSizeVt,
  origBtreeGetPageSizeVt,
  origBtreeMaxPageCountVt,
  origBtreeLastPageVt,
  origBtreeSecureDeleteVt,
  origBtreeGetRequestedReserveVt,
  origBtreeGetReserveNoMutexVt,
  origBtreeSetAutoVacuumVt,
  origBtreeGetAutoVacuumVt,
  origBtreeIncrVacuumVt,
  origBtreeGetFilenameVt,
  origBtreeGetJournalnameVt,
  origBtreeIsReadonlyVt,
  origBtreeBeginTransVt,
  origBtreeCommitPhaseOneVt,
  origBtreeCommitPhaseTwoVt,
  origBtreeCommitVt,
  origBtreeRollbackVt,
  origBtreeBeginStmtVt,
  origBtreeSavepointVt,
  origBtreeTxnStateVt,
  origBtreeCreateTableVt,
  origBtreeDropTableVt,
  origBtreeClearTableVt,
  origBtreeGetMetaVt,
  origBtreeUpdateMetaVt,
  origBtreeSchemaVt,
  origBtreeSchemaLockedVt,
  origBtreeLockTableVt,
  origBtreeCursorVt,
  origBtreeEnterVt,
  origBtreeLeaveVt,
  origBtreePagerVt,
#ifdef SQLITE_DEBUG
  origBtreeClosesWithCursorVt,
#endif
};

const struct BtCursorOps origCursorVtOps = {
  origCursorClearTableOfCursorVt,
  origCursorCloseCursorVt,
  origCursorCursorHasMovedVt,
  origCursorCursorRestoreVt,
  origCursorFirstVt,
  origCursorLastVt,
  origCursorNextVt,
  origCursorPreviousVt,
  origCursorEofVt,
  origCursorIsEmptyVt,
  origCursorTableMovetoVt,
  origCursorIndexMovetoVt,
  origCursorIntegerKeyVt,
  origCursorPayloadSizeVt,
  origCursorPayloadVt,
  origCursorPayloadFetchVt,
  origCursorMaxRecordSizeVt,
  origCursorOffsetVt,
  origCursorInsertVt,
  origCursorDeleteVt,
  origCursorTransferRowVt,
  origCursorClearCursorVt,
  origCursorCountVt,
  origCursorCountRangeVt,
  origCursorCountIndexRangeVt,
  origCursorRowCountEstVt,
  origCursorCursorPinVt,
  origCursorCursorUnpinVt,
  origCursorCursorHintFlagsVt,
  origCursorCursorHasHintVt,
#ifndef SQLITE_OMIT_INCRBLOB
  origCursorPayloadCheckedVt,
  origCursorPutDataVt,
  origCursorIncrblobCursorVt,
#endif
#ifndef NDEBUG
  origCursorCursorIsValidVt,
#endif
  origCursorCursorIsValidNNVt,
};

#endif /* DOLTLITE_PROLLY */
