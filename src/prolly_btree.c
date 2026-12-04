#ifdef DOLTLITE_PROLLY

#include "prolly_btree_int.h"
#include "prolly_record.h"

static void btreeClearCatalogCache(Btree *p){
  sqlite3_free(p->pCatalogCache);
  p->pCatalogCache = 0;
  p->nCatalogCache = 0;
  memset(&p->catalogCacheHash, 0, sizeof(p->catalogCacheHash));
}

static int registerDoltiteFunctions(sqlite3 *db);

/* Which key columns collate NOCASE is all the scan needs, and a bitmask of
** that survives the Index the collations came from. */
#define NOCASE_MASK_MAX_COL 32

static int recordHasNocaseNulSlow(const u8*, int, int,
                                  const char *const *, const KeyInfo*, int*);

static u32 nocaseCollMask(int nKeyCol, const char *const *azColl, int *pOk){
  u32 mask = 0;
  int i;
  *pOk = nKeyCol<=NOCASE_MASK_MAX_COL;
  if( !*pOk ) return 0;
  for(i=0; i<nKeyCol; i++){
    if( sqlite3StrICmp(azColl[i], "NOCASE")==0 ) mask |= ((u32)1)<<i;
  }
  return mask;
}

static int doltliteRecordMaskHasNocaseNul(
  const u8 *pRec,
  int nRec,
  u32 nocaseMask,
  int *pHas
){
  u64 nHdr;
  u64 iData;
  int iHdr;
  int iField = 0;

  *pHas = 0;
  if( !pRec || nRec<=0 ) return SQLITE_CORRUPT;
  iHdr = dlReadVarint(pRec, pRec+nRec, &nHdr);
  if( iHdr<=0 || nHdr>(u64)nRec || nHdr<(u64)iHdr ) return SQLITE_CORRUPT;
  iData = nHdr;
  while( (u64)iHdr<nHdr ){
    u64 serialType;
    int nField;
    int nVarint = dlReadVarint(pRec+iHdr, pRec+(int)nHdr, &serialType);
    if( nVarint<=0 || (u64)(iHdr+nVarint)>nHdr ) return SQLITE_CORRUPT;
    nField = dlSerialTypeLen(serialType);
    if( nField<0 || (u64)nField>(u64)nRec-iData ) return SQLITE_CORRUPT;
    if( iField<NOCASE_MASK_MAX_COL
     && (nocaseMask & (((u32)1)<<iField))!=0
     && serialType>=13 && (serialType&1)!=0
     && nField>0 && memchr(pRec+(int)iData, 0, (size_t)nField)!=0 ){
      *pHas = 1;
    }
    iHdr += nVarint;
    iData += nField;
    iField++;
  }
  return iData==(u64)nRec ? SQLITE_OK : SQLITE_CORRUPT;
}

static int recordHasNocaseNul(
  const u8 *pRec,
  int nRec,
  int nKeyCol,
  const char *const *azColl,
  int *pHas
){
  int ok = 0;
  u32 mask;
  if( nKeyCol<=NOCASE_MASK_MAX_COL ){
    mask = nocaseCollMask(nKeyCol, azColl, &ok);
    if( ok ) return doltliteRecordMaskHasNocaseNul(pRec, nRec, mask, pHas);
  }
  return recordHasNocaseNulSlow(pRec, nRec, nKeyCol, azColl, 0, pHas);
}

static int recordHasNocaseNulSlow(
  const u8 *pRec,
  int nRec,
  int nKeyCol,
  const char *const *azColl,
  const KeyInfo *pKeyInfo,
  int *pHas
){
  u64 nHdr;
  u64 iData;
  int iHdr;
  int iField = 0;

  *pHas = 0;
  if( !pRec || nRec<=0 ) return SQLITE_CORRUPT;
  iHdr = dlReadVarint(pRec, pRec+nRec, &nHdr);
  if( iHdr<=0 || nHdr>(u64)nRec || nHdr<(u64)iHdr ) return SQLITE_CORRUPT;
  iData = nHdr;
  while( (u64)iHdr<nHdr ){
    u64 serialType;
    int nField;
    const char *zColl = 0;
    int nVarint = dlReadVarint(pRec+iHdr, pRec+(int)nHdr, &serialType);
    if( nVarint<=0 || (u64)(iHdr+nVarint)>nHdr ) return SQLITE_CORRUPT;
    nField = dlSerialTypeLen(serialType);
    if( nField<0 || (u64)nField>(u64)nRec-iData ) return SQLITE_CORRUPT;
    if( iField<nKeyCol ){
      zColl = pKeyInfo
        ? (pKeyInfo->aColl[iField] ? pKeyInfo->aColl[iField]->zName : 0)
        : azColl[iField];
    }
    if( iField<nKeyCol
     && serialType>=13 && (serialType&1)!=0
     && zColl && sqlite3StrICmp(zColl, "NOCASE")==0
     && nField>0 && memchr(pRec+(int)iData, 0, (size_t)nField)!=0 ){
      *pHas = 1;
    }
    iHdr += nVarint;
    iData += nField;
    iField++;
  }
  return iData==(u64)nRec ? SQLITE_OK : SQLITE_CORRUPT;
}

int doltliteRecordHasNocaseNulForTest(
  const u8 *pRec,
  int nRec,
  int nKeyCol,
  const char *const *azColl,
  int *pHas
){
  return recordHasNocaseNul(pRec, nRec, nKeyCol, azColl, pHas);
}

int doltliteBtreeNocaseNulInsert(BtCursor *pCur, const u8 *pRec, int nRec){
  struct TableEntry *pTE = findTable(pCur->pBtree, pCur->pgnoRoot);
  int has = 0;
  int rc;
  if( !pTE || !pCur->pKeyInfo
   || (pTE->nocaseNulState!=1
       && !(pTE->orderedPlanMask & ORDERED_PLAN_NOCASE)) ){
    return SQLITE_OK;
  }
  if( pTE->nocaseNulState==1 && pTE->nocaseNulMaskValid ){
    rc = doltliteRecordMaskHasNocaseNul(pRec, nRec, pTE->nocaseNulMask, &has);
  }else{
    rc = recordHasNocaseNulSlow(pRec, nRec, pCur->pKeyInfo->nAllField,
                               0, pCur->pKeyInfo, &has);
  }
  if( rc==SQLITE_OK && has ){
    pTE->nocaseNulState = 0;
    pTE->nocaseNulMaskValid = 0;
    pTE->orderedPlanMask &= ~ORDERED_PLAN_NOCASE;
    sqlite3ExpirePreparedStatements(pCur->pBtree->db, 1);
  }
  return rc;
}

int doltliteBtreeNumericDescInsert(
  BtCursor *pCur, const u8 *pSortKey, int nSortKey
){
  struct TableEntry *pTE = findTable(pCur->pBtree, pCur->pgnoRoot);
  int has = 0;
  int rc;
  if( !pTE || (pTE->numericDescState!=1
            && !(pTE->orderedPlanMask & ORDERED_PLAN_NUMERIC)) ){
    return SQLITE_OK;
  }
  rc = sortKeyHasWideNumericDesc(pSortKey, nSortKey, &has);
  if( rc==SQLITE_OK && has ){
    pTE->numericDescState = 0;
    pTE->orderedPlanMask &= ~ORDERED_PLAN_NUMERIC;
    sqlite3ExpirePreparedStatements(pCur->pBtree->db, 1);
  }
  return rc;
}

static void orderedPlanNote(struct TableEntry *pTE, u8 kind, int has){
  if( has ) return;
  pTE->orderedPlanMask |= kind;
  if( pTE->pPending && ((ProllyMutMap*)pTE->pPending)->nEntries>0 ){
    pTE->orderedPlanMask |= ORDERED_PLAN_PENDING;
  }
}

/* The pending edits a memo and a cached plan answered for are about to be
** replaced by an older set. */
void doltliteBtreeDropOrderMemos(Btree *pBtree){
  int i, bPlanned = 0;
  for(i=0; i<pBtree->cat.n; i++){
    struct TableEntry *pTE = &pBtree->cat.a[i];
    if( pTE->orderedPlanMask ) bPlanned = 1;
    pTE->orderedPlanMask = 0;
    pTE->nocaseNulState = 0;
    pTE->nocaseNulMaskValid = 0;
    pTE->numericDescState = 0;
  }
  /* A statement-level rollback runs under statements still in flight;
  ** they finish on their plan and only re-prepare on their next run. */
  if( bPlanned && pBtree->db ) sqlite3ExpirePreparedStatements(pBtree->db, 1);
}

int sqlite3BtreeProllyIndexHasWideNumericDesc(
  Btree *pBtree,
  Pgno iTable,
  int *pHas
){
  struct TableEntry *pTE = findTable(pBtree, iTable);
  ProllyMutMap *pMap;
  ProllyCursor cur;
  int i;
  int rc;
  int res;
  *pHas = 0;
  if( !pTE ) return SQLITE_CORRUPT;
  /* A memo covers the edits pending when it was taken, and every insert
  ** since has been checked on its way in: one bringing a wide key drops
  ** the memo. Walking the pending edits again on each plan made a
  ** transaction of writes and reads quadratic. */
  if( pTE->numericDescState
   && prollyHashCompare(&pTE->numericDescRoot, &pTE->root)==0 ){
    *pHas = pTE->numericDescState==2;
    orderedPlanNote(pTE, ORDERED_PLAN_NUMERIC, *pHas);
    return SQLITE_OK;
  }
  pMap = (ProllyMutMap*)pTE->pPending;
  if( pMap ){
    for(i=0; i<pMap->nEntries; i++){
      ProllyMutMapEntry *pEntry = &pMap->aEntries[i];
      if( pEntry->op!=PROLLY_EDIT_INSERT ) continue;
      rc = sortKeyHasWideNumericDesc(pEntry->pKey, pEntry->nKey, pHas);
      if( rc!=SQLITE_OK || *pHas ) return rc;
    }
  }
  prollyCursorInit(
      &cur, pBtree->pBt->pStore, &pBtree->pBt->cache, &pTE->root, pTE->flags);
  rc = prollyCursorFirst(&cur, &res);
  while( rc==SQLITE_OK && res==0 && prollyCursorIsValid(&cur) ){
    const u8 *pKey;
    int nKey;
    prollyCursorKey(&cur, &pKey, &nKey);
    rc = sortKeyHasWideNumericDesc(pKey, nKey, pHas);
    if( rc!=SQLITE_OK || *pHas ) break;
    rc = prollyCursorNext(&cur);
  }
  prollyCursorClose(&cur);
  if( rc==SQLITE_OK ){
    pTE->numericDescRoot = pTE->root;
    pTE->numericDescState = *pHas ? 2 : 1;
    orderedPlanNote(pTE, ORDERED_PLAN_NUMERIC, *pHas);
  }
  return btreeReadResult(pBtree, rc);
}

int sqlite3BtreeProllyIndexHasNocaseNul(
  Btree *pBtree,
  Pgno iTable,
  int nKeyCol,
  const char *const *azColl,
  int *pHas
){
  struct TableEntry *pTE;
  ProllyMutMap *pMap;
  ProllyCursor cur;
  int i;
  int rc;
  int res = 0;
  int hasNocase = 0;

  *pHas = 0;
  if( !pBtree || !azColl || !pBtree->pBt ) return SQLITE_MISUSE;
  for(i=0; i<nKeyCol; i++){
    if( sqlite3StrICmp(azColl[i], "NOCASE")==0 ){
      hasNocase = 1;
      break;
    }
  }
  if( !hasNocase ) return SQLITE_OK;
  pTE = findTable(pBtree, iTable);
  if( !pTE ) return SQLITE_CORRUPT;
  /* The memo covers the edits pending when it was taken; an insert since
  ** then that brings a NUL drops it on the way in. The planner asks once per
  ** prepared statement, and a transaction that writes then reads would
  ** otherwise rescan the index or walk its pending edits every time. */
  if( pTE->nocaseNulState
   && prollyHashCompare(&pTE->nocaseNulRoot, &pTE->root)==0 ){
    /* An answer about fewer columns says nothing about the rest. */
    int ok = 0;
    u32 mask = nocaseCollMask(nKeyCol, azColl, &ok);
    if( pTE->nocaseNulMaskValid==(u8)ok
     && (!ok || pTE->nocaseNulMask==mask) ){
      *pHas = pTE->nocaseNulState==2;
      orderedPlanNote(pTE, ORDERED_PLAN_NOCASE, *pHas);
      return SQLITE_OK;
    }
  }
  pMap = (ProllyMutMap*)pTE->pPending;
  if( pMap ){
    for(i=0; i<pMap->nEntries; i++){
      ProllyMutMapEntry *pEntry = &pMap->aEntries[i];
      if( pEntry->op!=PROLLY_EDIT_INSERT || pEntry->nVal<=0 ) continue;
      rc = recordHasNocaseNul(
          pEntry->pVal, pEntry->nVal, nKeyCol, azColl, pHas);
      if( rc!=SQLITE_OK || *pHas ) return rc;
    }
  }

  prollyCursorInit(
      &cur, pBtree->pBt->pStore, &pBtree->pBt->cache, &pTE->root, pTE->flags);
  rc = prollyCursorFirst(&cur, &res);
  while( rc==SQLITE_OK && res==0 && prollyCursorIsValid(&cur) ){
    const u8 *pVal;
    int nVal;
    prollyCursorValue(&cur, &pVal, &nVal);
    if( nVal<=0 ){
      rc = SQLITE_CORRUPT;
      break;
    }
    rc = recordHasNocaseNul(pVal, nVal, nKeyCol, azColl, pHas);
    if( rc!=SQLITE_OK || *pHas ) break;
    rc = prollyCursorNext(&cur);
  }
  prollyCursorClose(&cur);
  if( rc==SQLITE_OK ){
    int ok = 0;
    u32 mask = nocaseCollMask(nKeyCol, azColl, &ok);
    pTE->nocaseNulRoot = pTE->root;
    pTE->nocaseNulState = *pHas ? 2 : 1;
    pTE->nocaseNulMask = mask;
    pTE->nocaseNulMaskValid = (u8)ok;
    orderedPlanNote(pTE, ORDERED_PLAN_NOCASE, *pHas);
  }
  return btreeReadResult(pBtree, rc);
}

/* A flush makes the new tree the old one plus these edits, so a memo saying
** the tree holds no NOCASE NUL still holds unless one of the inserts brings
** one in -- which is cheap to check, where rescanning the index is not.
** Deletes can only remove such a key, so ignoring them errs toward a rescan.
** Only the negative answer carries: a tree that had one may have just lost
** it, and saying so without looking would cost plan quality. */
void doltliteBtreeCarryNocaseNulMemo(
  struct TableEntry *pTE,
  ProllyMutMap *pMap,
  const ProllyHash *pNewRoot
){
  int i;
  if( !pTE ) return;
  if( pTE->nocaseNulState!=1
   || !pTE->nocaseNulMaskValid
   || prollyHashCompare(&pTE->nocaseNulRoot, &pTE->root)!=0 ){
    goto drop;
  }
  if( pMap ){
    for(i=0; i<pMap->nEntries; i++){
      ProllyMutMapEntry *pEntry = &pMap->aEntries[i];
      int has = 0;
      if( pEntry->op!=PROLLY_EDIT_INSERT || pEntry->nVal<=0 ) continue;
      if( doltliteRecordMaskHasNocaseNul(pEntry->pVal, pEntry->nVal,
                                         pTE->nocaseNulMask, &has)!=SQLITE_OK
       || has ){
        goto drop;
      }
    }
  }
  pTE->nocaseNulRoot = *pNewRoot;
  return;

drop:
  pTE->nocaseNulState = 0;
  pTE->nocaseNulMaskValid = 0;
}

/* As above for the wide-numeric memo, which the insert path keeps the same
** way; without the carry every commit that touches the index costs the next
** plan a scan of it. */
void doltliteBtreeCarryNumericDescMemo(
  struct TableEntry *pTE,
  ProllyMutMap *pMap,
  const ProllyHash *pNewRoot
){
  int i;
  if( !pTE || pTE->numericDescState!=1
   || prollyHashCompare(&pTE->numericDescRoot, &pTE->root)!=0 ){
    if( pTE ) pTE->numericDescState = 0;
    return;
  }
  for(i=0; pMap && i<pMap->nEntries; i++){
    ProllyMutMapEntry *pEntry = &pMap->aEntries[i];
    int has = 0;
    if( pEntry->op!=PROLLY_EDIT_INSERT ) continue;
    if( sortKeyHasWideNumericDesc(pEntry->pKey, pEntry->nKey, &has)!=SQLITE_OK
     || has ){
      pTE->numericDescState = 0;
      return;
    }
  }
  pTE->numericDescRoot = *pNewRoot;
}

static int btreeApplyChunkSourceError(
  sqlite3 *db,
  ChunkStore *cs,
  int rc
){
  char *zErr;
  int sourceRc = SQLITE_OK;
  zErr = chunkStoreSourceTakeError(cs, &sourceRc);
  if( sourceRc!=SQLITE_OK ) rc = sourceRc;
  if( zErr ){
    sqlite3ErrorWithMsg(db, rc, "%s", zErr);
    sqlite3_free(zErr);
  }else if( sourceRc!=SQLITE_OK ){
    sqlite3Error(db, rc);
  }
  return rc;
}


/* A revision reached a chunk the store lacks. CANTOPEN is the one open
** failure whose message sqlite3_open keeps. */
static int btreeOpenRevisionMissingError(
  sqlite3 *db,
  ChunkStore *cs,
  const char *zRev,
  int eMissing
){
  char *zDetail;
  zDetail = chunkStoreSourceTakeError(cs, 0);
  if( !zDetail ) zDetail = chunkStoreTakeMissingChunkError(cs);
  cs->bMissingChunk = 0;
  if( eMissing==OPEN_REVISION_MISSING_HASH && zDetail
   && !chunkStoreSourceEnabled(cs) ){
    sqlite3ErrorWithMsg(db, SQLITE_CANTOPEN,
                        "branch or revision \"%s\" not found: %s",
                        zRev, zDetail);
  }else if( eMissing==OPEN_REVISION_MISSING_CHUNK && zDetail ){
    sqlite3ErrorWithMsg(db, SQLITE_CANTOPEN, "%s", zDetail);
  }else{
    sqlite3ErrorWithMsg(db, SQLITE_CANTOPEN,
                        "branch or revision \"%s\" not found", zRev);
  }
  sqlite3_free(zDetail);
  return SQLITE_CANTOPEN;
}

/* Pending edits drain into the tree once they hold this much memory, not
** after a fixed number of rows: every drain builds and hashes the edited
** chunks, which a rolled-back statement throws away and a later drain or
** the commit rebuilds. The entry cap bounds sorting tiny-row maps. */
#define PROLLY_MUTMAP_PENDING_FLUSH_BYTES (64*1024*1024)
#define PROLLY_MUTMAP_PENDING_FLUSH_LIMIT (1<<20)

static i64 mutMapDrainBytes(void){
#if defined(SQLITE_TEST) || defined(DOLTLITE_MECH_REPRO)
  const char *zEnv = getenv("DOLTLITE_MUTMAP_DRAIN_BYTES");
  if( zEnv && zEnv[0] ){
    i64 n = atoll(zEnv);
    if( n>0 ) return n;
  }
#endif
  return PROLLY_MUTMAP_PENDING_FLUSH_BYTES;
}

int mutMapShouldDrain(BtCursor *pCur){
  ProllyMutMap *pMap = pCur ? pCur->pMutMap : 0;
  return pMap && (prollyMutMapBytes(pMap) >= mutMapDrainBytes()
                  || prollyMutMapCount(pMap) >= PROLLY_MUTMAP_PENDING_FLUSH_LIMIT);
}

static i64 prollyBtreeSyntheticPageCount(Btree *p){
  ChunkStore *cs;
  i64 n;
  if( !p || !p->pBt ) return 0;
  cs = p->pBt->pStore;
  n = (i64)chunkIndexCount(&cs->index)
    + (i64)chunkStagingPendingCount(&cs->staging)
    + (i64)chunkStagingRecentCount(&cs->staging);
  if( n < 0 ) n = 0;
  if( n > (i64)0xfffffffe ) n = (i64)0xfffffffe;
  if( p->aMeta[BTREE_LARGEST_ROOT_PAGE]>(Pgno)n ){
    n = p->aMeta[BTREE_LARGEST_ROOT_PAGE];
  }
  return n;
}

int prollyInvokeBusyHandler(void *pArg){
  BtShared *pBt = (BtShared*)pArg;
  if( !pBt || !pBt->db ) return 0;
  assert( sqlite3_mutex_held(pBt->db->mutex) );
  return sqlite3InvokeBusyHandler(&pBt->db->busyHandler);
}

const struct BtreeOps prollyBtreeOps = {
  prollyBtreeClose,
  prollyBtreeNewDb,
  prollyBtreeSetCacheSize,
  prollyBtreeSetSpillSize,
  prollyBtreeSetMmapLimit,
  prollyBtreeSetPagerFlags,
  prollyBtreeSetPageSize,
  prollyBtreeGetPageSize,
  prollyBtreeMaxPageCount,
  prollyBtreeLastPage,
  prollyBtreeSecureDelete,
  prollyBtreeGetRequestedReserve,
  prollyBtreeGetReserveNoMutex,
  prollyBtreeSetAutoVacuum,
  prollyBtreeGetAutoVacuum,
  prollyBtreeIncrVacuum,
  prollyBtreeGetFilename,
  prollyBtreeGetJournalname,
  prollyBtreeIsReadonly,
  prollyBtreeBeginTrans,
  prollyBtreeCommitPhaseOne,
  prollyBtreeCommitPhaseTwo,
  prollyBtreeCommit,
  prollyBtreeRollback,
  prollyBtreeBeginStmt,
  prollyBtreeSavepoint,
  prollyBtreeTxnState,
  prollyBtreeCreateTable,
  prollyBtreeDropTable,
  prollyBtreeClearTable,
  prollyBtreeGetMeta,
  prollyBtreeUpdateMeta,
  prollyBtreeSchema,
  prollyBtreeSchemaLocked,
  prollyBtreeLockTable,
  prollyBtreeCursor,
  prollyBtreeEnter,
  prollyBtreeLeave,
  prollyBtreePager,
#ifdef SQLITE_DEBUG
  prollyBtreeClosesWithCursor,
#endif
};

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


const struct BtCursorOps prollyCursorOps = {
  prollyBtCursorClearTableOfCursor,
  prollyBtCursorCloseCursor,
  prollyBtCursorCursorHasMoved,
  prollyBtCursorCursorRestore,
  prollyBtCursorFirst,
  prollyBtCursorLast,
  prollyBtCursorNext,
  prollyBtCursorPrevious,
  prollyBtCursorEof,
  prollyBtCursorIsEmpty,
  prollyBtCursorTableMoveto,
  prollyBtCursorIndexMoveto,
  prollyBtCursorIntegerKey,
  prollyBtCursorPayloadSize,
  prollyBtCursorPayload,
  prollyBtCursorPayloadFetch,
  prollyBtCursorMaxRecordSize,
  prollyBtCursorOffset,
  prollyBtCursorInsert,
  prollyBtCursorDelete,
  prollyBtCursorTransferRow,
  prollyBtCursorClearCursor,
  prollyBtCursorCount,
  prollyBtCursorCountRange,
  prollyBtCursorCountIndexRange,
  prollyBtCursorRowCountEst,
  prollyBtCursorCursorPin,
  prollyBtCursorCursorUnpin,
  prollyBtCursorCursorHintFlags,
  prollyBtCursorCursorHasHint,
#ifndef SQLITE_OMIT_INCRBLOB
  prollyBtCursorPayloadChecked,
  prollyBtCursorPutData,
  prollyBtCursorIncrblobCursor,
#endif
#ifndef NDEBUG
  prollyBtCursorCursorIsValid,
#endif
  prollyBtCursorCursorIsValidNN,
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

struct TableEntry *catFind(Catalog *cat, Pgno iTable){
  int lo = 0, hi;
  assert( cat!=0 );
  assert( cat->n==0 || cat->a!=0 );
  hi = cat->n - 1;
  while( lo<=hi ){
    int mid = lo + (hi - lo) / 2;
    Pgno midTable = cat->a[mid].iTable;
    if( midTable==iTable ){
      return &cat->a[mid];
    } else if( midTable<iTable ){
      lo = mid + 1;
    } else {
      hi = mid - 1;
    }
  }
  return 0;
}

struct TableEntry *catAdd(Catalog *cat, Pgno iTable, u8 flags){
  struct TableEntry *pEntry;

  assert( cat!=0 );
  pEntry = catFind(cat, iTable);
  if( pEntry ){
    pEntry->flags = flags;
    return pEntry;
  }

  if( cat->n>=cat->nAlloc ){
    i64 nNew = cat->nAlloc ? (i64)cat->nAlloc * 2 : (i64)16;
    struct TableEntry *aNew;
    if( nNew > (i64)0x7fffffff/(i64)sizeof(struct TableEntry) ) return 0;
    aNew = sqlite3_realloc(cat->a, (int)(nNew * (i64)sizeof(struct TableEntry)));
    if( !aNew ) return 0;
    cat->a = aNew;
    cat->nAlloc = (int)nNew;
  }

  {
    int lo = 0, hi = cat->n;
    while( lo<hi ){
      int mid = lo + (hi - lo) / 2;
      if( cat->a[mid].iTable < iTable ){
        lo = mid + 1;
      } else {
        hi = mid;
      }
    }

    if( lo < cat->n ){
      memmove(&cat->a[lo+1], &cat->a[lo],
              (cat->n - lo) * (int)sizeof(struct TableEntry));
    }
    pEntry = &cat->a[lo];
  }
  memset(pEntry, 0, sizeof(*pEntry));
  pEntry->iTable = iTable;
  pEntry->flags = flags;
  cat->n++;
  assert( cat->n<=cat->nAlloc );
#ifndef NDEBUG
  {
    int i;
    for(i=1; i<cat->n; i++){
      assert( cat->a[i-1].iTable < cat->a[i].iTable );
    }
  }
#endif

  return pEntry;
}


int saveAllCursors(Btree *pBtree, BtShared *pBt, Pgno iRoot,
                          BtCursor *pExcept){
  BtCursor *p;
  assert( pBtree!=0 && pBt!=0 );
  assert( pBtree->pBt==pBt );
  sqlite3BtreeClearSqlRowidCache(pBtree, iRoot);
  for(p=pBt->pCursor; p; p=p->pNext){
    if( p->pBtree==pBtree
     && p!=pExcept
     && (iRoot==0 || p->pgnoRoot==iRoot) ){
      /* A pinned cursor may have no saveable position after its own
      ** delete, so its state cannot gate the refusal as it does in stock. */
      if( p->isPinned && iRoot!=0 ) return SQLITE_CONSTRAINT_PINNED;
      if( p->eState==CURSOR_VALID || p->eState==CURSOR_SKIPNEXT ){
        int rc = saveCursorPosition(p);
        if( rc!=SQLITE_OK ) return rc;
        assert( p->eState==CURSOR_REQUIRESEEK
             || p->eState==CURSOR_INVALID
             || p->eState==CURSOR_FAULT );
      }
    }
  }
  return SQLITE_OK;
}

static int doltliteFileExists(sqlite3_vfs *pVfs, const char *zFilename,
                              int *pExists){
  int rc;
  *pExists = 0;
  if( !zFilename || zFilename[0]=='\0' || strcmp(zFilename, ":memory:")==0 ){
    return SQLITE_OK;
  }
  if( !pVfs ){
    pVfs = sqlite3_vfs_find(0);
    if( !pVfs ) return SQLITE_CANTOPEN;
  }
  rc = sqlite3OsAccess(pVfs, zFilename, SQLITE_ACCESS_EXISTS, pExists);
  if( rc==SQLITE_NOMEM || rc==SQLITE_IOERR_NOMEM ) return rc;
  if( rc!=SQLITE_OK ) *pExists = 0;
  return SQLITE_OK;
}

static int doltliteIsChunkStoreFile(sqlite3_vfs *pVfs, const char *zFilename,
                                    int *pIsStore){
  u8 aMagic[4];
  int nRead = 0;
  int rc;

  *pIsStore = 0;
  rc = chunkStoreReadFileHeader(pVfs, zFilename, aMagic, sizeof(aMagic),
                                &nRead);
  if( rc!=SQLITE_OK ) return rc;
  *pIsStore = nRead && CS_READ_U32(aMagic)==CHUNK_STORE_MAGIC;
  return SQLITE_OK;
}

/* sqlite3_uri_parameter walks back to the four zero bytes in front of a
** ParseUri name. zDatabase is the store path; zFrom is the open name,
** which carries that prefix when SQLITE_OPEN_URI is set. The result is
** the store path plus zFrom's query parameters. Free it with
** sqlite3_free_filename. */
static int doltliteUriStoreFilename(
  const char *zDatabase,
  const char *zFrom,
  char **pzOut
){
  const char *zTail;
  const char *zEnd;
  int nDb, nTail, nByte;
  char *p;

  *pzOut = 0;
  zTail = zFrom + strlen(zFrom) + 1;
  zEnd = zTail;
  while( zEnd[0] ){
    zEnd += strlen(zEnd) + 1;
    zEnd += strlen(zEnd) + 1;
  }
  nDb = (int)strlen(zDatabase);
  nTail = (int)(zEnd - zTail) + 1;
  nByte = 4 + nDb + 1 + nTail + 1;
  if( nByte<0 ) return SQLITE_NOMEM;
  p = sqlite3_malloc(nByte);
  if( !p ) return SQLITE_NOMEM;
  memset(p, 0, 4);
  memcpy(p + 4, zDatabase, (size_t)nDb);
  p[4 + nDb] = 0;
  memcpy(p + 5 + nDb, zTail, (size_t)nTail);
  p[4 + nDb + 1 + nTail] = 0;
  *pzOut = p + 4;
  return SQLITE_OK;
}

static void releaseOpenStoreFilename(char *z, int bUri){
  if( bUri ) sqlite3_free_filename(z);
  else sqlite3_free(z);
}

/* A path that exists names itself. Otherwise the longest existing prefix
** decides: a DoltLite store makes the rest a branch or revision, and any
** other file or directory means an ordinary open. */
static int doltliteResolveOpenBranchPath(
  sqlite3_vfs *pVfs,
  const char *zFilename,
  char **pzStoreFilename,
  const char **pzBranch
){
  const char *zSep;
  const char *zEnd;
  int exists = 0;
  int checkedWhole = 0;
  int isDir = 0;
  int isStore = 0;
  int rc = SQLITE_OK;
  char *zParent;

  *pzStoreFilename = 0;
  *pzBranch = 0;
  if( !zFilename || zFilename[0]=='\0' || strcmp(zFilename, ":memory:")==0 ){
    return SQLITE_OK;
  }

  zEnd = zFilename + strlen(zFilename);
  for(zSep=zEnd; zSep>zFilename; ){
    zSep--;
    if( *zSep!='/' && *zSep!='\\' && *zSep!='@' ) continue;
    if( zSep==zFilename || zSep[1]=='\0' ) continue;
    /* Windows resolves "x.db/" to x.db, so an empty component would hand
    ** the store "x.db//main" as branch "main" instead of "/main". */
    if( zSep[-1]=='/' || zSep[-1]=='\\' ) continue;
    if( !checkedWhole ){
      checkedWhole = 1;
      rc = doltliteFileExists(pVfs, zFilename, &exists);
      if( rc!=SQLITE_OK || exists ) return rc;
    }
    zParent = sqlite3_mprintf("%.*s", (int)(zSep - zFilename), zFilename);
    if( !zParent ) return SQLITE_NOMEM;
    rc = doltliteFileExists(pVfs, zParent, &exists);
    if( rc==SQLITE_OK && exists ){
      rc = chunkStorePathIsDirectory(pVfs, zParent, &isDir);
    }
    if( rc==SQLITE_OK && exists && !isDir ){
      rc = doltliteIsChunkStoreFile(pVfs, zParent, &isStore);
    }
    if( rc!=SQLITE_OK || !exists ){
      sqlite3_free(zParent);
      if( rc!=SQLITE_OK ) return rc;
      continue;
    }
    if( isDir || !isStore ){
      sqlite3_free(zParent);
      return SQLITE_OK;
    }
    *pzStoreFilename = zParent;
    *pzBranch = zSep + 1;
    return SQLITE_OK;
  }
  return SQLITE_OK;
}

int doltliteStoreLacksRefCommit(ChunkStore *cs){
  const BranchRef *aBr;
  const TagRef *aTag;
  int n, i, has;
  refsTableGetBranches(&cs->refs, &n, &aBr);
  for(i=0; i<n; i++){
    if( prollyHashIsEmpty(&aBr[i].commitHash) ) continue;
    if( chunkStoreHas(cs, &aBr[i].commitHash, &has)==SQLITE_OK && !has ){
      return 1;
    }
  }
  refsTableGetTags(&cs->refs, &n, &aTag);
  for(i=0; i<n; i++){
    if( chunkStoreHas(cs, &aTag[i].commitHash, &has)==SQLITE_OK && !has ){
      return 1;
    }
  }
  return 0;
}

/* Non-empty file: keep doltlite_engine from reinterpreting an existing db. */
static int doltliteFileHasContent(
  sqlite3_vfs *pVfs,
  const char *zFilename,
  int *pHasContent
){
  sqlite3_file *pFile = 0;
  int exists = 0;
  int outFlags = 0;
  i64 sz = 0;
  char *zDup = 0;
  int rc;

  *pHasContent = 0;
  if( !pVfs ){
    pVfs = sqlite3_vfs_find(0);
    if( !pVfs ) return SQLITE_OK;
  }
  rc = sqlite3OsAccess(pVfs, zFilename, SQLITE_ACCESS_EXISTS, &exists);
  if( rc!=SQLITE_OK ) return rc;
  if( !exists ) return SQLITE_OK;

  rc = chunkStoreCanonicalFilename(pVfs, zFilename, &zDup, 0);
  if( rc!=SQLITE_OK ) return rc;
  /* The handle stores zPath, not a copy; unixClose logs it on close. */
  rc = sqlite3OsOpenMalloc(pVfs, zDup, &pFile,
                           SQLITE_OPEN_READONLY | SQLITE_OPEN_MAIN_DB,
                           &outFlags);
  if( rc!=SQLITE_OK ){
    if( pFile ) sqlite3OsCloseFree(pFile);
    sqlite3_free(zDup);
    *pHasContent = 1;  /* unreadable is not empty */
    return SQLITE_OK;
  }
  rc = sqlite3OsFileSize(pFile, &sz);
  sqlite3OsCloseFree(pFile);
  sqlite3_free(zDup);
  if( rc!=SQLITE_OK ) return rc;
  *pHasContent = sz>0;
  return SQLITE_OK;
}

/* Only a real journal or WAL counts; stray bytes beside a store are not
** SQLite's. */
static int doltliteSqliteSidecar(
  sqlite3_vfs *pVfs,
  const char *zFilename,
  int *pbSqlite
){
  static const char *const azSuffix[] = { "-journal", "-wal" };
  int res = 0;
  int i;
  int rc = SQLITE_OK;

  for(i=0; rc==SQLITE_OK && !res && i<ArraySize(azSuffix); i++){
    static const u8 aJournalMagic[] = {
      0xd9, 0xd5, 0x05, 0xf9, 0x20, 0xa1, 0x63, 0xd7 };
    u8 aHdr[8];
    int nRead = 0;
    char *z = sqlite3_mprintf("%s%s", zFilename, azSuffix[i]);
    if( !z ) return SQLITE_NOMEM;
    memset(aHdr, 0, sizeof(aHdr));
    rc = chunkStoreReadFileHeader(pVfs, z, aHdr, sizeof(aHdr), &nRead);
    sqlite3_free(z);
    if( rc!=SQLITE_OK ) break;
    if( i==0 ){
      res = nRead && memcmp(aHdr, aJournalMagic, 8)==0;
    }else{
      res = nRead && aHdr[0]==0x37 && aHdr[1]==0x7f && aHdr[2]==0x06
         && (aHdr[3]==0x82 || aHdr[3]==0x83);
    }
  }
  *pbSqlite = rc==SQLITE_OK && res;
  return rc;
}

/* A SQLite connection creating a 0-byte file holds its RESERVED lock or
** has a valid journal or WAL beside it; DoltLite leaves neither. Opening that
** file as a new DoltLite store would never see the tables it commits. */
static int doltliteEmptyFileInSqliteCreation(
  sqlite3_vfs *pVfs,
  const char *zFilename,
  int *pbSqlite
){
  sqlite3_file *pFile = 0;
  char *zDup = 0;
  int outFlags = 0;
  int res = 0;
  int rc;

  *pbSqlite = 0;
  if( !chunkStoreHostFileIsZero(zFilename) ) return SQLITE_OK;
  if( !pVfs ){
    pVfs = sqlite3_vfs_find(0);
    if( !pVfs ) return SQLITE_OK;
  }
  rc = chunkStoreCanonicalFilename(pVfs, zFilename, &zDup, 0);
  if( rc!=SQLITE_OK ) return rc;
  rc = sqlite3OsOpenMalloc(pVfs, zDup, &pFile,
                           SQLITE_OPEN_READONLY | SQLITE_OPEN_MAIN_DB,
                           &outFlags);
  if( rc==SQLITE_OK ){
    rc = sqlite3OsCheckReservedLock(pFile, &res);
    sqlite3OsCloseFree(pFile);
  }else{
    if( pFile ) sqlite3OsCloseFree(pFile);
    rc = SQLITE_OK;
  }
  sqlite3_free(zDup);
  if( rc==SQLITE_OK && res ){
    *pbSqlite = 1;
    return SQLITE_OK;
  }
  if( rc!=SQLITE_OK ) return rc;
  return doltliteSqliteSidecar(pVfs, zFilename, pbSqlite);
}

/* A crash mid-checkpoint can tear page 1 of a SQLite file while its WAL or
** hot journal still holds the page; stock recovers the file from there. */
static int doltliteTornSqliteFile(
  sqlite3_vfs *pVfs,
  const char *zFilename,
  int *pbSqlite
){
  u8 aHdr[CS_MANIFEST_MAGIC_OFF+4];
  int nRead = 0;
  int rc;

  *pbSqlite = 0;
  if( !pVfs ){
    pVfs = sqlite3_vfs_find(0);
    if( !pVfs ) return SQLITE_OK;
  }
  rc = chunkStoreReadFileHeader(pVfs, zFilename, aHdr, sizeof(aHdr), &nRead);
  if( rc!=SQLITE_OK ) return rc;
  if( nRead==0 ){
    if( !zFilename || !chunkStoreHostFileIsShort(zFilename, sizeof(aHdr)) ){
      return SQLITE_OK;
    }
  }else if( CS_READ_U32(aHdr+CS_MANIFEST_MAGIC_OFF)==CHUNK_STORE_MAGIC ){
    return SQLITE_OK;
  }
  return doltliteSqliteSidecar(pVfs, zFilename, pbSqlite);
}

/* Version-control writes never pass OP_Transaction, so the connection's
** query_only flag has to be re-checked where the store persists. */
static int prollyBtreeQueryOnlyWriteGate(void *pArg){
  BtShared *pBt = (BtShared*)pArg;
  return pBt->db!=0 && (pBt->db->flags & SQLITE_QueryOnly)!=0;
}

static void btreeCloseStore(BtShared *pBt);

static void btreeReleaseStoreOwner(BtShared *pOwner){
  pOwner->nRef--;
  if( pOwner->nRef<=0 ){
    if( pOwner->pPagerShim ) pagerShimDestroy(pOwner->pPagerShim);
    prollyCacheFree(&pOwner->cache);
    btreeCloseStore(pOwner);
    sqlite3_free(pOwner);
  }
}

static void btreeCloseStore(BtShared *pBt){
  if( pBt->pStoreOwner ){
    BtShared *pOwner = pBt->pStoreOwner;
    chunkStoreDetachWsSession(pBt->pStore, &pBt->wsSession);
    pBt->pStoreOwner = 0;
    pBt->pStore = &pBt->store;
    btreeReleaseStoreOwner(pOwner);
  }else{
    chunkStoreClose(&pBt->store);
  }
}

static int btreeSameFile(
  sqlite3_vfs *pVfs,
  const char *zA,
  const char *zB,
  int *pSame
){
  int n = pVfs->mxPathname + 1;
  char *zFullA, *zFullB;
  int rc;
  *pSame = 0;
  if( !zA || !zB ) return SQLITE_OK;
  zFullA = sqlite3_malloc(n*2);
  if( !zFullA ) return SQLITE_NOMEM;
  zFullB = zFullA + n;
  rc = pVfs->xFullPathname(pVfs, zA, n, zFullA);
  if( (rc&0xff)==SQLITE_OK ){
    rc = pVfs->xFullPathname(pVfs, zB, n, zFullB);
    if( (rc&0xff)==SQLITE_OK ){
      *pSame = strcmp(zFullA, zFullB)==0;
      rc = SQLITE_OK;
    }
  }
  sqlite3_free(zFullA);
  if( rc==SQLITE_NOMEM || rc==SQLITE_IOERR_NOMEM ) return rc;
  return SQLITE_OK;
}

/* One store per file per connection lets a transaction write several
** branches and publish them as one root. Only a different, existing
** branch of a writable store already open here shares it. */
static int btreeFindStoreOwner(
  sqlite3 *db,
  sqlite3_vfs *pVfs,
  const char *zOpenFilename,
  const char *zBranch,
  int vfsFlags,
  BtShared **ppOwner
){
  int i;
  *ppOwner = 0;
  if( !db ) return SQLITE_OK;
  if( (vfsFlags & SQLITE_OPEN_READONLY)!=0 ) return SQLITE_OK;
  for(i=0; i<db->nDb; i++){
    Btree *q = db->aDb[i].pBt;
    BtShared *pOwner;
    const char *zTarget;
    int same = 0;
    int rc, j;
    if( !q || q->pOps!=&prollyBtreeOps || !q->pBt ) continue;
    pOwner = q->pBt->pStoreOwner ? q->pBt->pStoreOwner : q->pBt;
    if( pOwner->pStore->readOnly || pOwner->pStore->openPending
     || pOwner->pStore->isMemory || pOwner->pStore->isBuffer
     || q->bDeferredOpen || q->isDetached
     || pOwner->pStore->file.pVfs!=pVfs ){
      continue;
    }
    rc = btreeSameFile(pVfs, pOwner->pStore->file.zFilename,
                       zOpenFilename, &same);
    if( rc!=SQLITE_OK ) return rc;
    if( !same ) continue;
    zTarget = (!zBranch || !zBranch[0]
               || strcmp(zBranch, "HEAD")==0 || strcmp(zBranch, "head")==0)
            ? chunkStoreGetDefaultBranch(pOwner->pStore)
            : zBranch;
    if( !zTarget || !zTarget[0] ) zTarget = "main";
    if( chunkStoreFindBranch(pOwner->pStore, zTarget, 0)!=SQLITE_OK ){
      return SQLITE_OK;
    }
    for(j=0; j<db->nDb; j++){
      Btree *r = db->aDb[j].pBt;
      if( r && r->pOps==&prollyBtreeOps && r->pBt
       && r->pBt->pStore==pOwner->pStore
       && !r->isDetached
       && strcmp(r->zBranch ? r->zBranch : "main", zTarget)==0 ){
        if( zBranch && zBranch[0] ) return SQLITE_CONSTRAINT;
        return SQLITE_OK;
      }
    }
    *ppOwner = pOwner;
    return SQLITE_OK;
  }
  return SQLITE_OK;
}

static int prollyBtreeOpenImpl(
  sqlite3_vfs *pVfs,
  const char *zFilename,
  sqlite3 *db,
  Btree **ppBtree,
  int flags,
  int vfsFlags
){
  Btree *p = 0;
  BtShared *pBt = 0;
  int rc = SQLITE_OK;
  int useOrig;
  int useOriginSource = 0;
  int hasMainBtree;
  u8 poisonAfterOpen = 0;
  char *zStoreFilename = 0;
  char *zResolvedBranch = 0;
  const char *zBranchFromPath = 0;
  const char *zOpenFilename = zFilename;
  int bStoreUri = 0;

  *ppBtree = 0;
  hasMainBtree = db && db->nDb>0 && db->aDb[0].pBt!=0;

  useOrig = !zFilename || zFilename[0]=='\0'
   || (strcmp(zFilename, ":memory:")==0 && db->aDb[0].pBt!=0)
   || (flags & BTREE_SINGLE)
   || (vfsFlags & SQLITE_OPEN_TEMP_DB)
   /* VACUUM copies pages; the target must match the legacy source engine. */
   || (db && (db->mDbFlags & DBFLAG_VacuumOrig)!=0)
   /* sqlite3_deserialize reopening a stock image over memdb: the pager gets
   ** the bytes after this open, and its "x" name is not a ParseUri name. */
   || (db && db->init.reopenMemdb);
  /* doltlite_engine=sqlite selects stock for a new empty file (backup /
  ** VACUUM INTO). Ignored once the file has content. sqlite3_uri_parameter
  ** only works on ParseUri names (MAIN_DB / ATTACH); a plain C string is
  ** under-read. */
  if( !useOrig && (vfsFlags & SQLITE_OPEN_MAIN_DB)!=0 ){
    const char *zEngine = sqlite3_uri_parameter(zFilename, "doltlite_engine");
    useOriginSource = sqlite3_uri_boolean(zFilename, "lazy_origin", 0);
    if( sqlite3_uri_boolean(zFilename, "immutable", 0)
     && (vfsFlags & SQLITE_OPEN_MEMORY)==0
     && strcmp(zFilename, ":memory:")!=0
     && !sqlite3IsMemdb(pVfs) ){
      vfsFlags &= ~(SQLITE_OPEN_READWRITE|SQLITE_OPEN_CREATE);
      vfsFlags |= SQLITE_OPEN_READONLY;
    }
    if( zEngine && sqlite3StrICmp(zEngine, "sqlite")==0 ){
      if( (vfsFlags & SQLITE_OPEN_MEMORY)!=0 || strcmp(zFilename, ":memory:")==0 ){
        useOrig = 1;
      }else{
        int hasContent = 1;
        rc = doltliteFileHasContent(pVfs, zFilename, &hasContent);
        if( rc!=SQLITE_OK ) return rc;
        if( !hasContent ) useOrig = 1;
      }
    }
  }
  /* Stock shares an in-memory database between connections that name it:
  ** mode=memory (or :memory:) under shared cache, or the memdb VFS with a
  ** leading slash. Route those onto the shared-memory VFS as an ordinary
  ** named file so every connection reads and writes the same store. */
  if( !useOrig && sqlite3IsMemdb(pVfs) && zFilename[0]!='/' ){
    /* A slash-less memdb name is private in stock too; keep it in the
    ** connection's own memory store. */
    pVfs = sqlite3_vfs_find(0);
    zOpenFilename = ":memory:";
    vfsFlags |= SQLITE_OPEN_MEMORY;
  }else if( !useOrig
   && (sqlite3IsMemdb(pVfs)
       || (((vfsFlags & SQLITE_OPEN_SHAREDCACHE)!=0
            || ((vfsFlags & SQLITE_OPEN_PRIVATECACHE)==0
                && sqlite3GlobalConfig.sharedCacheEnabled))
           && (vfsFlags & SQLITE_OPEN_URI)!=0
           && ((vfsFlags & SQLITE_OPEN_MEMORY)!=0
               || strcmp(zFilename, ":memory:")==0))) ){
    int n = sqlite3Strlen30(zFilename);
    int bSlash = zFilename[0]=='/';
    char *z = sqlite3_malloc(n + 3);
    if( !z ) return SQLITE_NOMEM;
    z[0] = '/';
    memcpy(z + (bSlash ? 0 : 1), zFilename, n);
    z[n + (bSlash ? 0 : 1)] = 0;
    z[n + (bSlash ? 0 : 1) + 1] = 0;
    pVfs = sqlite3DoltliteSharedMemVfs();
    rc = doltliteResolveOpenBranchPath(pVfs, z, &zStoreFilename,
                                       &zBranchFromPath);
    if( rc!=SQLITE_OK ){
      sqlite3_free(z);
      return rc;
    }
    if( zStoreFilename ){
      int nStore = sqlite3Strlen30(zStoreFilename);
      int nBranch = sqlite3Strlen30(zBranchFromPath);
      char *zStore = sqlite3_malloc(nStore + nBranch + 3);
      if( zStore ){
        memcpy(zStore, zStoreFilename, nStore);
        zStore[nStore] = 0;
        zStore[nStore + 1] = 0;
        memcpy(zStore + nStore + 2, zBranchFromPath, nBranch + 1);
        zBranchFromPath = zStore + nStore + 2;
      }
      sqlite3_free(zStoreFilename);
      sqlite3_free(z);
      if( !zStore ) return SQLITE_NOMEM;
      z = zStore;
    }
    zStoreFilename = z;
    zOpenFilename = z;
    /* mode=memory replaces the access mode; the store still needs to create. */
    vfsFlags &= ~SQLITE_OPEN_MEMORY;
    if( (vfsFlags & SQLITE_OPEN_READONLY)==0 ){
      vfsFlags |= SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE;
    }
  }else if( !useOrig ){
    rc = doltliteResolveOpenBranchPath(pVfs, zFilename, &zStoreFilename,
                                       &zBranchFromPath);
    if( rc!=SQLITE_OK ) return rc;
    /* nolock is read from this name. A plain copy has no ParseUri prefix,
    ** so the read walks off the front of the allocation. */
    if( zStoreFilename && (vfsFlags & SQLITE_OPEN_URI)!=0 ){
      char *zUri = 0;
      rc = doltliteUriStoreFilename(zStoreFilename, zFilename, &zUri);
      releaseOpenStoreFilename(zStoreFilename, bStoreUri);
      zStoreFilename = zUri;
      if( rc!=SQLITE_OK ) return rc;
      bStoreUri = 1;
    }
    if( zStoreFilename ) zOpenFilename = zStoreFilename;
    rc = origBtreeIsSqliteFile(pVfs, zOpenFilename, &useOrig);
    if( rc==SQLITE_OK && !useOrig && !zStoreFilename ){
      rc = doltliteEmptyFileInSqliteCreation(pVfs, zOpenFilename, &useOrig);
    }
    if( rc==SQLITE_OK && !useOrig && !zStoreFilename ){
      rc = doltliteTornSqliteFile(pVfs, zOpenFilename, &useOrig);
    }
    if( useOrig && zStoreFilename ){
      useOrig = 0;
    }
    if( rc!=SQLITE_OK ){
      releaseOpenStoreFilename(zStoreFilename, bStoreUri);
      return rc;
    }
  }
  if( useOrig ){
    p = sqlite3_malloc(sizeof(Btree));
    if( !p ){
      releaseOpenStoreFilename(zStoreFilename, bStoreUri);
      return SQLITE_NOMEM;
    }
    memset(p, 0, sizeof(*p));
    p->db = db;
    p->pOps = &origBtreeVtOps;
    rc = origBtreeOpen(pVfs, zFilename, db, &p->pOrigBtree, flags, vfsFlags);
    if( rc!=SQLITE_OK ){
      releaseOpenStoreFilename(zStoreFilename, bStoreUri);
      sqlite3_free(p);
      return rc;
    }
    *ppBtree = p;  /* registerDoltiteFunctions reads db->aDb[0].pBt */
    rc = hasMainBtree ? SQLITE_OK : registerDoltiteFunctions(db);
    if( rc==SQLITE_NOMEM || rc==SQLITE_IOERR_NOMEM ){
      *ppBtree = 0;
      sqlite3BtreeClose(p);
      releaseOpenStoreFilename(zStoreFilename, bStoreUri);
      return rc;
    }
    releaseOpenStoreFilename(zStoreFilename, bStoreUri);
    return SQLITE_OK;
  }

  p = sqlite3_malloc(sizeof(Btree));
  if( !p ){
    releaseOpenStoreFilename(zStoreFilename, bStoreUri);
    return SQLITE_NOMEM;
  }
  memset(p, 0, sizeof(*p));

  pBt = sqlite3_malloc(sizeof(BtShared));
  if( !pBt ){
    releaseOpenStoreFilename(zStoreFilename, bStoreUri);
    sqlite3_free(p);
    return SQLITE_NOMEM;
  }
  memset(pBt, 0, sizeof(*pBt));
  pBt->pStore = &pBt->store;

  if( !zFilename || zFilename[0]=='\0' ){
    zFilename = ":memory:";
    zOpenFilename = zFilename;
  }

  if( !useOriginSource ){
    rc = btreeFindStoreOwner(db, pVfs, zOpenFilename, zBranchFromPath,
                             vfsFlags, &pBt->pStoreOwner);
  }
  if( rc==SQLITE_OK ){
    if( pBt->pStoreOwner ){
      pBt->pStore = pBt->pStoreOwner->pStore;
      pBt->pStoreOwner->nRef++;
      chunkStoreAttachWsSession(pBt->pStore, &pBt->wsSession);
    }else{
      rc = chunkStoreOpenDeferred(pBt->pStore, pVfs, zOpenFilename, vfsFlags);
    }
  }
  if( rc!=SQLITE_OK ){
    releaseOpenStoreFilename(zStoreFilename, bStoreUri);
    sqlite3_free(pBt);
    sqlite3_free(p);
    return rc;
  }
  if( useOriginSource ){
    rc = doltliteOriginSourceEnable(pBt->pStore, db, 0);
    if( rc!=SQLITE_OK ){
      btreeCloseStore(pBt);
      releaseOpenStoreFilename(zStoreFilename, bStoreUri);
      sqlite3_free(pBt);
      sqlite3_free(p);
      return rc;
    }
  }
  /* Serve the recovered prefix to open-time catalog reads, then re-arm. */
  if( pBt->pStoreOwner ){
    rc = prollyCacheInit(&pBt->cache, PROLLY_DEFAULT_CACHE_BYTES);
  }else{
    poisonAfterOpen = pBt->pStore->corruptMidStream;
    pBt->pStore->corruptMidStream = 0;
    rc = prollyCacheInit(&pBt->cache, PROLLY_DEFAULT_CACHE_BYTES
        - csIndexCacheSetBudget(pBt->pStore,
              csIndexCacheBudgetFor(pBt->pStore, PROLLY_DEFAULT_CACHE_BYTES)));
  }
  if( rc!=SQLITE_OK ){
    btreeCloseStore(pBt);
    releaseOpenStoreFilename(zStoreFilename, bStoreUri);
    sqlite3_free(pBt);
    sqlite3_free(p);
    return rc;
  }

  pBt->pPagerShim = pagerShimCreate(pVfs, zOpenFilename, chunkFileGetHandle(&pBt->pStore->file));
  if( !pBt->pPagerShim ){
    prollyCacheFree(&pBt->cache);
    btreeCloseStore(pBt);
    releaseOpenStoreFilename(zStoreFilename, bStoreUri);
    sqlite3_free(pBt);
    sqlite3_free(p);
    return SQLITE_NOMEM;
  }
  pagerShimSetStore(pBt->pPagerShim, pBt->pStore, &pBt->cache);
  pBt->cache.pStats = &pBt->stats;
  pBt->pPagerShim->pStats = &pBt->stats;

  pBt->db = db;
  if( !pBt->pStoreOwner ){
    pBt->pStore->pStats = &pBt->stats;
    pBt->pStore->xWriteGate = prollyBtreeQueryOnlyWriteGate;
    pBt->pStore->pWriteGateArg = pBt;
    pBt->pStore->xDefaultBusy = prollyInvokeBusyHandler;
    pBt->pStore->pDefaultBusyArg = pBt;
  }
  pBt->pageSize = PROLLY_DEFAULT_PAGE_SIZE;
  pBt->cacheSize = DOLTLITE_DEFAULT_CACHE_SIZE;
  pBt->indexBudgetActive = pBt->pStore->index.lazy.active;
  pBt->nIndexBudgetEntries = pBt->pStore->index.lazy.nEntries;
  pBt->iWorkingStateVersion = 1;
  pBt->nRef = 1;
  p->inTransaction = TRANS_NONE;
  p->bSchemaChangedTxn = 0;
  p->bMasterRootChangedTxn = 0;
  p->bFilterSchemaPlaceholders = 0;
  p->mxPageCount = SQLITE_MAX_PAGE_COUNT;

  if( pBt->pStore->readOnly ){
    pBt->btsFlags |= BTS_READ_ONLY;
  }

  p->aMeta[BTREE_FREE_PAGE_COUNT] = 0;
  p->aMeta[BTREE_SCHEMA_VERSION] = 0;
  p->aMeta[BTREE_FILE_FORMAT] = 4;
  p->aMeta[BTREE_DEFAULT_CACHE_SIZE] = 0;
  p->aMeta[BTREE_LARGEST_ROOT_PAGE] = 0;
  p->aMeta[BTREE_TEXT_ENCODING] = SQLITE_UTF8;
  p->aMeta[BTREE_USER_VERSION] = 0;
  p->aMeta[BTREE_INCR_VACUUM] = 0;
  p->aMeta[BTREE_APPLICATION_ID] = 0;

  {
    BtreeBranchState state;
    ProllyHash branchCommit;
    ProllyHash revisionCatalog;
    u8 bDeferredOpen = 0;
    u8 bDeferredRevision = 0;
    int eMissing = OPEN_REVISION_MISSING_NONE;
    const char *zDef = zBranchFromPath ? zBranchFromPath :
      chunkStoreGetDefaultBranch(pBt->pStore);
    if( !zDef ) zDef = "main";
    memset(&branchCommit, 0, sizeof(branchCommit));
    memset(&revisionCatalog, 0, sizeof(revisionCatalog));
    if( zBranchFromPath && !pBt->pStore->openPending ){
      rc = doltliteResolveOpenRevision(pBt->pStore, zDef, &branchCommit,
                                       &revisionCatalog, &zResolvedBranch,
                                       &eMissing);
#if DOLTLITE_ENABLE_CHUNK_SOURCE
      if( rc==SQLITE_NOTFOUND && zResolvedBranch
       && !chunkStoreOriginSourceEnabled(pBt->pStore) ){
        bDeferredOpen = 1;
        rc = SQLITE_OK;
      }else if( rc==SQLITE_NOTFOUND
       && !chunkStoreOriginSourceEnabled(pBt->pStore)
       && (eMissing==OPEN_REVISION_MISSING_CHUNK
           || (eMissing==OPEN_REVISION_MISSING_HASH
               && doltliteStoreLacksRefCommit(pBt->pStore))) ){
        sqlite3_free(chunkStoreSourceTakeError(pBt->pStore, 0));
        sqlite3_free(chunkStoreTakeMissingChunkError(pBt->pStore));
        bDeferredRevision = 1;
        rc = SQLITE_OK;
      }
#endif
    }
    if( zBranchFromPath && rc!=SQLITE_OK ){
      int openRc;
      if( rc==SQLITE_NOTFOUND && eMissing!=OPEN_REVISION_MISSING_NONE ){
        rc = btreeOpenRevisionMissingError(db, pBt->pStore, zDef, eMissing);
      }else{
        rc = btreeApplyChunkSourceError(db, pBt->pStore, rc);
      }
      if( rc==SQLITE_CANTOPEN ){
        openRc = rc;
      }else if( rc==SQLITE_NOTFOUND ){
        openRc = SQLITE_CANTOPEN;
        sqlite3ErrorWithMsg(db, openRc,
                            "branch or revision \"%s\" not found", zDef);
      }else{
        openRc = rc==SQLITE_NOMEM || rc==SQLITE_IOERR_NOMEM
               || rc==SQLITE_IOERR_CHUNK_SOURCE ? rc : SQLITE_ERROR;
        if( openRc==SQLITE_ERROR ){
          sqlite3ErrorWithMsg(db, openRc,
                              "unable to select branch \"%s\"", zDef);
        }
      }
      pagerShimDestroy(pBt->pPagerShim);
      prollyCacheFree(&pBt->cache);
      btreeCloseStore(pBt);
      releaseOpenStoreFilename(zStoreFilename, bStoreUri);
      sqlite3_free(zResolvedBranch);
      sqlite3_free(pBt);
      sqlite3_free(p);
      return openRc;
    }
    if( zResolvedBranch ) zDef = zBranchFromPath = zResolvedBranch;
    if( pBt->pStore->openPending || bDeferredRevision ){
      memset(&state, 0, sizeof(state));
      bDeferredOpen = 1;
    }else if( zBranchFromPath && !zResolvedBranch ){
      memset(&state, 0, sizeof(state));
      state.catalog = revisionCatalog;
      state.stagedCatalog = revisionCatalog;
      state.headCommit = branchCommit;
      p->isDetached = 1;
      rc = SQLITE_OK;
    }else{
      rc = btreeLoadBranchState(pBt->pStore, zDef, 1, &state);
      if( rc==SQLITE_OK ){
        CsWsSession *pPrior = chunkStoreUseWsSession(pBt->pStore,
            pBt->pStoreOwner ? &pBt->wsSession : 0);
        chunkStoreAdoptWorkingSetBasis(pBt->pStore, zDef);
        chunkStoreUseWsSession(pBt->pStore, pPrior);
      }
#if DOLTLITE_ENABLE_CHUNK_SOURCE
      if( rc==SQLITE_NOTFOUND
       && !chunkStoreOriginSourceEnabled(pBt->pStore) ){
        bDeferredOpen = 1;
        rc = SQLITE_OK;
      }
#endif
    }
    if( rc!=SQLITE_OK ){
      rc = btreeApplyChunkSourceError(db, pBt->pStore, rc);
      pagerShimDestroy(pBt->pPagerShim);
      prollyCacheFree(&pBt->cache);
      btreeCloseStore(pBt);
      releaseOpenStoreFilename(zStoreFilename, bStoreUri);
      sqlite3_free(zResolvedBranch);
      sqlite3_free(pBt);
      sqlite3_free(p);
      return rc;
    }
    if( !bDeferredOpen && !prollyHashIsEmpty(&state.catalog) ){
      u8 *catData = 0;
      int nCatData = 0;
      rc = chunkStoreGet(pBt->pStore, &state.catalog, &catData, &nCatData);
      if( rc==SQLITE_OK && catData ){
        rc = deserializeCatalog(p, catData, nCatData);
        sqlite3_free(catData);
        if( rc!=SQLITE_OK ){
          btreeClearBranchState(&state);
          pagerShimDestroy(pBt->pPagerShim);
          prollyCacheFree(&pBt->cache);
          btreeCloseStore(pBt);
          releaseOpenStoreFilename(zStoreFilename, bStoreUri);
          sqlite3_free(zResolvedBranch);
          sqlite3_free(pBt);
          sqlite3_free(p);
          return rc;
        }
      }else{
        sqlite3_free(catData);
#if DOLTLITE_ENABLE_CHUNK_SOURCE
        if( rc==SQLITE_NOTFOUND && !p->isDetached
         && !chunkStoreOriginSourceEnabled(pBt->pStore) ){
          bDeferredOpen = 1;
          rc = SQLITE_OK;
        }
#endif
        if( rc==SQLITE_NOTFOUND && p->isDetached ){
          rc = btreeOpenRevisionMissingError(db, pBt->pStore, zDef,
                                             OPEN_REVISION_MISSING_CHUNK);
        }else if( rc!=SQLITE_OK ){
          rc = btreeApplyChunkSourceError(db, pBt->pStore, rc);
        }
        if( rc!=SQLITE_OK ){
          btreeClearBranchState(&state);
          pagerShimDestroy(pBt->pPagerShim);
          prollyCacheFree(&pBt->cache);
          btreeCloseStore(pBt);
          releaseOpenStoreFilename(zStoreFilename, bStoreUri);
          sqlite3_free(zResolvedBranch);
          sqlite3_free(pBt);
          sqlite3_free(p);
          return rc;
        }
      }
    }

    if( bDeferredOpen ){
      btreeClearBranchState(&state);
    }else{
      p->headCommit = state.headCommit;
      p->vc.stagedCatalog = state.stagedCatalog;
      p->vc.isMerging = state.isMerging;
      p->vc.pendingReplayCommit = 0;
      p->vc.mergeCommitHash = state.mergeCommit;
      p->vc.conflictsCatalogHash = state.conflictsCatalog;
      p->isRebasing = state.isRebasing;
      p->preRebaseWorkingCat = state.preRebaseCatalog;
      p->rebaseOntoCommit = state.rebaseOnto;
      p->zRebaseOrigBranch = state.zRebaseOrigBranch;
      p->zRebaseReturnBranch = state.zRebaseReturnBranch;
      p->vc.constraintViolationsHash = state.constraintViolations;
    }
    p->bDeferredOpen = bDeferredOpen;
    p->bDeferredDefaultBranch = pBt->pStore->openPending && !zBranchFromPath;
    p->bDeferredRevision = (pBt->pStore->openPending || bDeferredRevision)
                        && zBranchFromPath;
  }

  if( p->cat.iNextTable<2 ) p->cat.iNextTable = 2;
  if( !addTable(p, 1, BTREE_INTKEY) ){
    btreeFreeCatalogTables(p);
    sqlite3_free(p->zRebaseOrigBranch);
    sqlite3_free(p->zRebaseReturnBranch);
    pagerShimDestroy(pBt->pPagerShim);
    prollyCacheFree(&pBt->cache);
    btreeCloseStore(pBt);
    releaseOpenStoreFilename(zStoreFilename, bStoreUri);
    sqlite3_free(zResolvedBranch);
    sqlite3_free(pBt);
    sqlite3_free(p);
    return SQLITE_NOMEM;
  }

  p->db = db;
  p->pBt = pBt;
  p->pOps = &prollyBtreeOps;
  p->inTrans = TRANS_NONE;
  p->iBDataVersion = pBt->pPagerShim ? 0 : 1;
  p->iLoadedWorkingStateVersion = pBt->iWorkingStateVersion;
  p->nSeek = 0;

  {
    const char *defBranch = zBranchFromPath ? zBranchFromPath :
      chunkStoreGetDefaultBranch(pBt->pStore);
    ProllyHash branchCommit;
    if( !defBranch ) defBranch = "main";
    p->zBranch = zResolvedBranch ? zResolvedBranch :
      sqlite3_mprintf("%s", defBranch);
    zResolvedBranch = 0;
    if( p->zBranch==0 ){
      releaseOpenStoreFilename(zStoreFilename, bStoreUri);
      sqlite3BtreeClose(p);
      return SQLITE_NOMEM;
    }

    if( prollyHashIsEmpty(&p->headCommit)
     && chunkStoreFindBranch(pBt->pStore, defBranch, &branchCommit)==SQLITE_OK ){
      memcpy(&p->headCommit, &branchCommit, sizeof(ProllyHash));
    }
  }

  if( !pBt->pStoreOwner ) pBt->pStore->corruptMidStream = poisonAfterOpen;
  if( hasMainBtree
   && !pBt->pStoreOwner
   && !p->isDetached
   && !pBt->pStore->openPending
   && !pBt->pStore->notADatabase
   && !pBt->pStore->corruptMidStream ){
    ProllyHash seedHash;
    int seeded = 0;
    rc = doltliteSeedStoreIfNeeded(db, pBt->pStore, p->zBranch,
                                    &seedHash, &seeded);
    if( rc!=SQLITE_OK ){
      releaseOpenStoreFilename(zStoreFilename, bStoreUri);
      sqlite3BtreeClose(p);
      return rc;
    }
    if( seeded ) p->headCommit = seedHash;
  }

  *ppBtree = p;

  rc = hasMainBtree ? SQLITE_OK : registerDoltiteFunctions(db);
  if( rc==SQLITE_NOMEM || rc==SQLITE_IOERR_NOMEM ){
    *ppBtree = 0;
    releaseOpenStoreFilename(zStoreFilename, bStoreUri);
    sqlite3BtreeClose(p);
    return rc;
  }
  if( rc!=SQLITE_OK && chunkStoreOriginSourceEnabled(pBt->pStore) ){
    p->bDeferredRegister = 1;
  }

  p->iLoadedRefreshGen = pBt->pStore->refreshGen;
  if( pBt->pStore->readOnly && !pBt->pStore->file.pFile
   && !pBt->pStore->isMemory && !pBt->pStore->isBuffer
   && !pBt->pStore->isSharedMemory && !useOriginSource && !zBranchFromPath ){
    rc = doltliteUriStoreFilename(pBt->pStore->file.zFilename, zFilename,
                                    &p->zPendingEngineFilename);
    if( rc!=SQLITE_OK ){
      *ppBtree = 0;
      releaseOpenStoreFilename(zStoreFilename, bStoreUri);
      sqlite3BtreeClose(p);
      return rc;
    }
    p->pendingEngineFlags = flags;
    p->pendingEngineVfsFlags = vfsFlags;
  }
  releaseOpenStoreFilename(zStoreFilename, bStoreUri);
  return SQLITE_OK;
}

/* A chunk the store's own refs point to is gone: report corruption, not the
** store's internal "no such chunk" sentinel. */
int sqlite3BtreeOpen(
  sqlite3_vfs *pVfs,
  const char *zFilename,
  sqlite3 *db,
  Btree **ppBtree,
  int flags,
  int vfsFlags
){
  int rc = prollyBtreeOpenImpl(pVfs, zFilename, db, ppBtree, flags, vfsFlags);
  return rc==SQLITE_NOTFOUND ? SQLITE_CORRUPT : rc;
}

int sqlite3BtreeUsesOrig(Btree *p){
  return p && p->pOps==&origBtreeVtOps;
}

int sqlite3BtreeIsDeferred(Btree *p){
  return p && !sqlite3BtreeUsesOrig(p) && p->bDeferredOpen;
}

/* Inner stock btree, or 0 for a doltlite-format db. */
void *doltliteBtreeOrigPtr(void *pBtree){
  Btree *p = (Btree*)pBtree;
  if( !sqlite3BtreeUsesOrig(p) ) return 0;
  return p->pOrigBtree;
}

int prollyBtreeClose(Btree *p){
  BtShared *pBt;

  pBt = p->pBt;
  assert( pBt!=0 );

  doltliteBtreeReleasePresence(p);
  while( pBt->pCursor ){
    sqlite3BtreeCloseCursor(pBt->pCursor);
  }

  if( p->pSchema ){
    if( p->xFreeSchema ) p->xFreeSchema(p->pSchema);
    sqlite3_free(p->pSchema);
    p->pSchema = 0;
  }
  btreeFreeCatalogTables(p);
  btreeClearCatalogCache(p);
  if( p->aSavepointTables ){
    int i;
    for(i=0; i<p->nSavepoint; i++){
      freeSavepointTables(&p->aSavepointTables[i]);
    }
    sqlite3_free(p->aSavepointTables);
  }

  pBt->nRef--;
  if( pBt->nRef<=0 ){
    if( pBt->pPagerShim ){
      pagerShimDestroy(pBt->pPagerShim);
      pBt->pPagerShim = 0;
    }
    prollyCacheFree(&pBt->cache);
    btreeCloseStore(pBt);
    sqlite3_free(pBt);
  }else if( !pBt->pStoreOwner ){
    chunkStoreDetachWsSession(pBt->pStore, &pBt->pStore->wsMain);
  }

  sqlite3_free(p->zBranch);
  sqlite3_free(p->zTxnLeftDirty);
  sqlite3_free(p->zTxnLeaving);
  sqlite3_free(p->zCommandBranch);
  sqlite3_free(p->zCommandParkedBranch);
  sqlite3_free(p->zAuthorName);
  sqlite3_free(p->zAuthorEmail);
  sqlite3_free(p->zRebaseOrigBranch);
  sqlite3_free(p->zRebaseReturnBranch);
  doltliteNonlocalFree(p->pNonlocal);
  sqlite3_free(p->zMergeSourceSpec);
  sqlite3_free_filename(p->zPendingEngineFilename);
  sqlite3_free(p);
  return SQLITE_OK;
}
int sqlite3BtreeClose(Btree *p){
  if( !p ) return SQLITE_OK;
  return p->pOps->xClose(p);
}

int prollyBtreeNewDb(Btree *p){
  memset(p->aMeta, 0, sizeof(p->aMeta));
  p->aMeta[BTREE_FILE_FORMAT] = 4;
  p->aMeta[BTREE_TEXT_ENCODING] = SQLITE_UTF8;

  if( !findTable(p, 1) ){
    if( !addTable(p, 1, BTREE_INTKEY) ){
      return SQLITE_NOMEM;
    }
  } else {
    struct TableEntry *pTE = findTable(p, 1);
    memset(&pTE->root, 0, sizeof(ProllyHash));
  }

  return SQLITE_OK;
}
int sqlite3BtreeNewDb(Btree *p){
  if( !p ) return SQLITE_OK;
  return p->pOps->xNewDb(p);
}

int sqlite3BtreeDefaultCacheSize(Btree *p){
  return sqlite3BtreeIsDoltliteFormat(p)
      ? DOLTLITE_DEFAULT_CACHE_SIZE : SQLITE_DEFAULT_CACHE_SIZE;
}

int prollyBtreeSetCacheSize(Btree *p, int mxPage){
  i64 nByte;
  if( !p || !p->pBt ) return SQLITE_OK;
  sqlite3BtreeClearSqlRowidCache(p, 0);
  if( mxPage>0 ){
    u32 pgsz = p->pBt->pageSize>0 ? p->pBt->pageSize : PROLLY_DEFAULT_PAGE_SIZE;
    nByte = (i64)mxPage * pgsz;
  }else{
    nByte = -(i64)mxPage * 1024;
  }
  p->pBt->cacheSize = mxPage;
  p->pBt->indexBudgetActive = p->pBt->pStore->index.lazy.active;
  p->pBt->nIndexBudgetEntries = p->pBt->pStore->index.lazy.nEntries;
  nByte = MAX(nByte, 4096);
  nByte -= csIndexCacheSetBudget(p->pBt->pStore,
                                 csIndexCacheBudgetFor(p->pBt->pStore, nByte));
  prollyCacheSetBudget(&p->pBt->cache, nByte);
  return SQLITE_OK;
}

void prollyBtreeRefreshIndexBudget(Btree *p){
  BtShared *pBt = p->pBt;
  if( pBt->indexBudgetActive!=pBt->pStore->index.lazy.active
   || pBt->nIndexBudgetEntries!=pBt->pStore->index.lazy.nEntries ){
    prollyBtreeSetCacheSize(p, pBt->cacheSize);
  }
}

int sqlite3BtreeSetCacheSize(Btree *p, int mxPage){
  if( !p ) return SQLITE_OK;
  return p->pOps->xSetCacheSize(p, mxPage);
}

int prollyBtreeSetSpillSize(Btree *p, int mxPage){
  (void)p; (void)mxPage;
  return SQLITE_OK;
}
int sqlite3BtreeSetSpillSize(Btree *p, int mxPage){
  if( !p ) return SQLITE_OK;
  return p->pOps->xSetSpillSize(p, mxPage);
}

int prollyBtreeSetMmapLimit(Btree *p, sqlite3_int64 szMmap){
  (void)p; (void)szMmap;
  return SQLITE_OK;
}
int sqlite3BtreeSetMmapLimit(Btree *p, sqlite3_int64 szMmap){
  if( !p ) return SQLITE_OK;
  return p->pOps->xSetMmapLimit(p, szMmap);
}

int prollyBtreeSetPagerFlags(Btree *p, unsigned pgFlags){
  if( p && p->pBt ){
    p->pBt->pStore->fullFsync = (pgFlags & PAGER_FULLFSYNC) ? 1 : 0;
    p->pBt->pStore->noSync =
        (pgFlags & PAGER_SYNCHRONOUS_MASK)==PAGER_SYNCHRONOUS_OFF;
  }
  return SQLITE_OK;
}
int sqlite3BtreeSetPagerFlags(Btree *p, unsigned pgFlags){
  if( !p ) return SQLITE_OK;
  return p->pOps->xSetPagerFlags(p, pgFlags);
}

int prollyBtreeSetPageSize(Btree *p, int nPagesize, int nReserve, int eFix){
  (void)nReserve; (void)eFix;
  /* Stock range: power of two in [512,65536]. Layout-inert either way. */
  if( nPagesize>=512 && nPagesize<=65536 && ((nPagesize-1)&nPagesize)==0 ){
    p->pBt->pageSize = (u32)nPagesize;
    if( p->pBt->cacheSize>0 ){
      prollyBtreeSetCacheSize(p, p->pBt->cacheSize);
    }
  }
  return SQLITE_OK;
}
int sqlite3BtreeSetPageSize(Btree *p, int nPagesize, int nReserve, int eFix){
  if( !p ) return SQLITE_OK;
  return p->pOps->xSetPageSize(p, nPagesize, nReserve, eFix);
}

int prollyBtreeGetPageSize(Btree *p){
  return (int)p->pBt->pageSize;
}
int sqlite3BtreeGetPageSize(Btree *p){
  return p->pOps->xGetPageSize(p);
}

Pgno prollyBtreeMaxPageCount(Btree *p, Pgno mxPage){
  Pgno nCurrent;
  if( !p ) return 0;
  nCurrent = (Pgno)prollyBtreeSyntheticPageCount(p);
  if( mxPage>0 ){
    if( mxPage<nCurrent ){
      mxPage = nCurrent;
    }
    p->mxPageCount = mxPage;
  }else if( p->mxPageCount<nCurrent ){
    p->mxPageCount = nCurrent;
  }
  return p->mxPageCount;
}
Pgno sqlite3BtreeMaxPageCount(Btree *p, Pgno mxPage){
  if( !p ) return 0;
  return p->pOps->xMaxPageCount(p, mxPage);
}

Pgno prollyBtreeLastPage(Btree *p){
  return (Pgno)prollyBtreeSyntheticPageCount(p);
}
Pgno sqlite3BtreeLastPage(Btree *p){
  return p->pOps->xLastPage(p);
}

int prollyBtreeSecureDelete(Btree *p, int newFlag){
  (void)p; (void)newFlag;
  return 0;
}
int sqlite3BtreeSecureDelete(Btree *p, int newFlag){
  if( !p ) return 0;
  return p->pOps->xSecureDelete(p, newFlag);
}

int prollyBtreeGetRequestedReserve(Btree *p){
  (void)p;
  return 0;
}
int sqlite3BtreeGetRequestedReserve(Btree *p){
  if( !p ) return 0;
  return p->pOps->xGetRequestedReserve(p);
}

int prollyBtreeGetReserveNoMutex(Btree *p){
  (void)p;
  return 0;
}
int sqlite3BtreeGetReserveNoMutex(Btree *p){
  if( !p ) return 0;
  return p->pOps->xGetReserveNoMutex(p);
}

int sqlite3BtreeIsDoltliteFormat(Btree *p){
  return p && p->pOps==&prollyBtreeOps;
}

static int prollyVcStateEqual(const DoltVcState *a, const DoltVcState *b){
  return prollyHashCompare(&a->stagedCatalog, &b->stagedCatalog)==0
      && a->isMerging==b->isMerging
      && memcmp(&a->replaySeries, &b->replaySeries,
                sizeof(a->replaySeries))==0
      && a->pendingReplayCommit==b->pendingReplayCommit
      && (!a->pendingReplayCommit
          || (a->replayKind==b->replayKind
              && prollyHashCompare(&a->replaySnapshot, &b->replaySnapshot)==0
              && prollyHashCompare(&a->replayStaged, &b->replayStaged)==0
              && prollyHashCompare(&a->replayViolations,
                                   &b->replayViolations)==0
              && prollyHashCompare(&a->replayWorkingSetBasis,
                                   &b->replayWorkingSetBasis)==0))
      && prollyHashCompare(&a->mergeCommitHash, &b->mergeCommitHash)==0
      && prollyHashCompare(&a->conflictsCatalogHash, &b->conflictsCatalogHash)==0
      && prollyHashCompare(&a->conflictsTheirCatalog, &b->conflictsTheirCatalog)==0
      && prollyHashCompare(&a->conflictsBaseCatalog, &b->conflictsBaseCatalog)==0
      && prollyHashCompare(&a->conflictsSourceCommit, &b->conflictsSourceCommit)==0
      && prollyHashCompare(&a->constraintViolationsHash,
                           &b->constraintViolationsHash)==0;
}

static void prollyHashCatalogShape(Btree *p, ProllyHash *pOut){
  u8 stack[4 + 64*(4+PROLLY_HASH_SIZE)];
  u8 *heap = 0;
  u8 *buf;
  int n;
  int need;
  int i;
  int off;

  n = p && p->cat.n>0 ? p->cat.n : 0;
  need = 4 + n*(4+PROLLY_HASH_SIZE);
  if( need<=(int)sizeof(stack) ){
    buf = stack;
  }else{
    heap = sqlite3_malloc(need);
    buf = heap;
    if( !buf ){
      memset(pOut, 0xff, sizeof(*pOut));
      return;
    }
  }
  buf[0] = (u8)n;
  buf[1] = (u8)(n>>8);
  buf[2] = (u8)(n>>16);
  buf[3] = (u8)(n>>24);
  off = 4;
  for(i=0; i<n; i++){
    Pgno t = p->cat.a[i].iTable;
    buf[off] = (u8)t;
    buf[off+1] = (u8)(t>>8);
    buf[off+2] = (u8)(t>>16);
    buf[off+3] = (u8)(t>>24);
    off += 4;
    memcpy(buf+off, p->cat.a[i].root.data, PROLLY_HASH_SIZE);
    off += PROLLY_HASH_SIZE;
  }
  prollyHashCompute(buf, off, pOut);
  sqlite3_free(heap);
}

void btreeCaptureCommittedCatalogShape(Btree *p){
  if( p ) prollyHashCatalogShape(p, &p->committedCatalogShape);
}

static int btreeCatalogShapeChanged(Btree *p){
  ProllyHash live;
  if( !p ) return 0;
  prollyHashCatalogShape(p, &live);
  return prollyHashCompare(&live, &p->committedCatalogShape)!=0;
}

int btreeTxnStateChanged(Btree *p){
  int i;
  if( !p ) return 0;
  if( p->bSchemaChangedTxn || p->bMasterRootChangedTxn ) return 1;
  if( memcmp(p->aMeta, p->committedAMeta, sizeof(p->aMeta))!=0 ) return 1;
  if( !prollyVcStateEqual(&p->vc, &p->committedVc) ) return 1;
  if( p->isRebasing ) return 1;
  for(i=0; i<p->cat.n; i++){
    ProllyMutMap *pMap = (ProllyMutMap*)p->cat.a[i].pPending;
    if( pMap && !prollyMutMapIsEmpty(pMap) ) return 1;
  }
  return btreeCatalogShapeChanged(p);
}

static int prollyBtreeHasPendingChanges(Btree *p){
  if( !p ) return 0;
  if( btreeTxnStateChanged(p) ) return 1;
  if( p->pBt ){
    ChunkStaging *st = &p->pBt->pStore->staging;
    if( chunkStagingPendingCount(st)>0 || st->nRecentUncommitted>0 ) return 1;
  }
  return 0;
}

int sqlite3BtreeHasPendingChanges(Btree *p){
  Pager *pPager;
  if( !p ) return 0;
  if( sqlite3BtreeIsDoltliteFormat(p) ){
    return prollyBtreeHasPendingChanges(p);
  }
  pPager = sqlite3BtreePager(p);
  if( !pPager ) return 0;
  return !sqlite3PagerOkToChangeJournalMode(pPager);
}

int prollyBtreeSetAutoVacuum(Btree *p, int autoVacuum){
  (void)p; (void)autoVacuum;
  return SQLITE_OK;
}
int sqlite3BtreeSetAutoVacuum(Btree *p, int autoVacuum){
  if( !p ) return SQLITE_OK;
  return p->pOps->xSetAutoVacuum(p, autoVacuum);
}

int prollyBtreeGetAutoVacuum(Btree *p){
  (void)p;
  return BTREE_AUTOVACUUM_NONE;
}
int sqlite3BtreeGetAutoVacuum(Btree *p){
  if( !p ) return BTREE_AUTOVACUUM_NONE;
  return p->pOps->xGetAutoVacuum(p);
}

int prollyBtreeIncrVacuum(Btree *p){
  /* No freelist: SQLITE_DONE, like stock auto_vacuum=none. */
  (void)p;
  return SQLITE_DONE;
}
int sqlite3BtreeIncrVacuum(Btree *p){
  if( !p ) return SQLITE_DONE;
  return p->pOps->xIncrVacuum(p);
}

const char *prollyBtreeGetFilename(Btree *p){
  return chunkStoreFilename(p->pBt->pStore);
}
const char *sqlite3BtreeGetFilename(Btree *p){
  if( !p ) return "";
  return p->pOps->xGetFilename(p);
}

const char *prollyBtreeGetJournalname(Btree *p){
  (void)p;
  return 0;
}
const char *sqlite3BtreeGetJournalname(Btree *p){
  if( !p ) return 0;
  return p->pOps->xGetJournalname(p);
}

void doltliteBtreeInheritReadonly(Btree *pFrom, Btree *p){
  if( pFrom && p && (pFrom->pBt->btsFlags & BTS_READ_ONLY)!=0 ){
    p->pBt->btsFlags |= BTS_READ_ONLY;
  }
}

int prollyBtreeIsReadonly(Btree *p){
  return p->isDetached || (p->pBt->btsFlags & BTS_READ_ONLY) ? 1 : 0;
}
int sqlite3BtreeIsReadonly(Btree *p){
  if( !p ) return 0;
  return p->pOps->xIsReadonly(p);
}


int prollyBtreeTxnState(Btree *p){
  return (int)p->inTrans;
}
SQLITE_NOINLINE int sqlite3BtreeTxnState(Btree *p){
  if( p==0 ) return TRANS_NONE;
  return p->pOps->xTxnState(p);
}

int prollyBtreeCreateTable(Btree *p, Pgno *piTable, int flags){
  struct TableEntry *pTE;
  Pgno iTable;

  assert( p!=0 && piTable!=0 );
  if( p->inTrans!=TRANS_WRITE ){
    return SQLITE_ERROR;
  }
  p->bTxnWrote = 1;
  PROLLY_ASSERT_GRAPH_LOCKED(p->pBt);

  {
    int rc = syncBtreeSavepoints(p);
    if( rc==SQLITE_OK ) rc = ensureStatementSavepointsCaptured(p);
    if( rc!=SQLITE_OK ) return rc;
  }

  if( p->cat.iNextTable < 2 || p->cat.iNextTable == (Pgno)0xffffffff ){
    return SQLITE_FULL;
  }
  iTable = p->cat.iNextTable;
  p->cat.iNextTable++;

  if( iTable > p->aMeta[BTREE_LARGEST_ROOT_PAGE] ){
    p->aMeta[BTREE_LARGEST_ROOT_PAGE] = iTable;
  }

  pTE = addTable(p, iTable, (u8)(flags & (BTREE_INTKEY|BTREE_BLOBKEY)));
  if( !pTE ){
    return SQLITE_NOMEM;
  }

  *piTable = iTable;
  return SQLITE_OK;
}
int sqlite3BtreeCreateTable(Btree *p, Pgno *piTable, int flags){
  if( !p ) return SQLITE_OK;
  return p->pOps->xCreateTable(p, piTable, flags);
}

int prollyBtreeDropTable(Btree *p, int iTable, int *piMoved){
  BtShared *pBt = p->pBt;

  if( p->inTrans!=TRANS_WRITE ){
    return SQLITE_ERROR;
  }
  p->bTxnWrote = 1;

  {
    int rc = syncBtreeSavepoints(p);
    if( rc==SQLITE_OK ) rc = ensureStatementSavepointsCaptured(p);
    if( rc!=SQLITE_OK ) return rc;
  }

  if( iTable==1 ){
    struct TableEntry *pTE = findTable(p, 1);
    if( pTE ){
      memset(&pTE->root, 0, sizeof(ProllyHash));
    }
    if( piMoved ) *piMoved = 0;
    return SQLITE_OK;
  }

  invalidateCursors(pBt, (Pgno)iTable, SQLITE_ABORT);

  /* Snapshot pending edits so ROLLBACK TO can restore a same-txn create/drop. */
  {
    struct TableEntry *pTE = findTable(p, (Pgno)iTable);
    if( pTE && pTE->pPending ){
      ProllyMutMap *pFlushMap = 0;
      int captured = 0;
      int rc = snapshotPendingForFlush(p, (Pgno)iTable,
                                       (ProllyMutMap**)&pTE->pPending,
                                       &pFlushMap, &captured);
      if( rc!=SQLITE_OK ) return rc;
    }
  }

  refreshCursorMutMapAliases(p, pBt, (Pgno)iTable, 0);
  removeTable(p, (Pgno)iTable);

  if( piMoved ) *piMoved = 0;
  return SQLITE_OK;
}
int sqlite3BtreeDropTable(Btree *p, int iTable, int *piMoved){
  if( !p ) return SQLITE_OK;
  return p->pOps->xDropTable(p, iTable, piMoved);
}

int prollyBtreeClearTable(Btree *p, int iTable, i64 *pnChange){
  BtShared *pBt = p->pBt;
  struct TableEntry *pTE;

  if( p->inTrans!=TRANS_WRITE ){
    return SQLITE_ERROR;
  }
  p->bTxnWrote = 1;

  {
    int rc = syncBtreeSavepoints(p);
    if( rc==SQLITE_OK ) rc = ensureStatementSavepointsCaptured(p);
    if( rc!=SQLITE_OK ) return rc;
  }

  pTE = findTable(p, (Pgno)iTable);
  if( !pTE ){
    if( pnChange ) *pnChange = 0;
    return SQLITE_OK;
  }
  if( iTable==1 ){
    if( pnChange ) *pnChange = 0;
    p->bMasterRootChangedTxn = 0;
    return SQLITE_OK;
  }

  /* Save, don't abort: truncate can fire while another statement scans. */
  {
    int rc = saveAllCursors(p, pBt, (Pgno)iTable, 0);
    if( rc!=SQLITE_OK ) return rc;
  }
  prollyInvalidateIncrblobCursors(pBt, (Pgno)iTable, 0, 1);

  if( pnChange ){
    int rc = flushPendingForTable(p, pBt, pTE, 1);
    if( rc!=SQLITE_OK ) return rc;
    rc = countTreeEntries(p, (Pgno)iTable, pnChange);
    if( rc!=SQLITE_OK ) return rc;
  }

  if( pTE->pPending ){
    ProllyMutMap *pMap = (ProllyMutMap*)pTE->pPending;
    ProllyMutMap *pFlushMap = pMap;
    int captured = 0;
    int rc = snapshotPendingForFlush(p, (Pgno)iTable,
                                     (ProllyMutMap**)&pTE->pPending,
                                     &pFlushMap, &captured);
    if( rc!=SQLITE_OK ) return rc;
    if( captured ){
      refreshCursorMutMapAliases(p, pBt, (Pgno)iTable,
                                 (ProllyMutMap*)pTE->pPending);
    }else{
      prollyMutMapFree(pMap);
      sqlite3_free(pMap);
      pTE->pPending = 0;
      refreshCursorMutMapAliases(p, pBt, (Pgno)iTable, 0);
    }
  }
  memset(&pTE->root, 0, sizeof(ProllyHash));

  return SQLITE_OK;
}
int sqlite3BtreeClearTable(Btree *p, int iTable, i64 *pnChange){
  if( !p ) return SQLITE_OK;
  return btreeReadResult(p, p->pOps->xClearTable(p, iTable, pnChange));
}

int prollyBtCursorClearTableOfCursor(BtCursor *pCur){
  if( pCur->eState==CURSOR_FAULT && pCur->bCatalogGone ){
    return doltliteBtreeCursorFaultCode(pCur);
  }
  return sqlite3BtreeClearTable(pCur->pBtree, (int)pCur->pgnoRoot, 0);
}
int sqlite3BtreeClearTableOfCursor(BtCursor *pCur){
  if( !pCur ) return SQLITE_OK;
  return pCur->pCurOps->xClearTableOfCursor(pCur);
}

void prollyBtreeGetMeta(Btree *p, int idx, u32 *pValue){
  BtShared *pBt = p->pBt;
  assert( idx>=0 && idx<SQLITE_N_BTREE_META );

  if( idx==BTREE_DATA_VERSION ){
    if( pBt->pPagerShim ){
      *pValue = pBt->pPagerShim->iDataVersion + p->iBDataVersion;
    } else {
      *pValue = p->iBDataVersion;
    }
  } else {
    *pValue = p->aMeta[idx];
    if( idx==BTREE_SCHEMA_VERSION && p->db->init.busy ){
      (void)sqlite3FaultSim(964);
    }
  }
}
void sqlite3BtreeGetMeta(Btree *p, int idx, u32 *pValue){
  if( !p ){ *pValue = 0; return; }
  p->pOps->xGetMeta(p, idx, pValue);
}

int prollyBtreeUpdateMeta(Btree *p, int idx, u32 value){
  if( p->inTrans!=TRANS_WRITE ){
    return SQLITE_ERROR;
  }
  p->bTxnWrote = 1;
  if( idx<1 || idx>=SQLITE_N_BTREE_META ){
    return SQLITE_ERROR;
  }

  {
    /* Meta write is a write; push lazy savepoints so ROLLBACK TO restores. */
    int rc = syncBtreeSavepoints(p);
    if( rc==SQLITE_OK ) rc = ensureStatementSavepointsCaptured(p);
    if( rc!=SQLITE_OK ) return rc;
  }

  p->aMeta[idx] = value;

  if( idx==BTREE_SCHEMA_VERSION ){
    p->bSchemaChangedTxn = 1;
    p->bMasterRootChangedTxn = 1;
    btreeBumpLocalDataVersion(p);
  }

  return SQLITE_OK;
}
int sqlite3BtreeUpdateMeta(Btree *p, int idx, u32 value){
  if( !p ) return SQLITE_OK;
  return p->pOps->xUpdateMeta(p, idx, value);
}

void sqlite3BtreeMarkMasterRootChanged(Btree *p){
  if( p && p->pOps==&prollyBtreeOps ){
    p->bSchemaChangedTxn = 1;
    p->bMasterRootChangedTxn = 1;
  }
}

void *prollyBtreeSchema(Btree *p, int nBytes, void (*xFree)(void*)){
  if( !p->pSchema && nBytes>0 ){
    p->pSchema = sqlite3_malloc(nBytes);
    if( p->pSchema ){
      memset(p->pSchema, 0, nBytes);
      p->xFreeSchema = xFree;
    }
  }
  return p->pSchema;
}
void *sqlite3BtreeSchema(Btree *p, int nBytes, void (*xFree)(void*)){
  if( !p ) return 0;
  return p->pOps->xSchema(p, nBytes, xFree);
}

int prollyBtreeSchemaLocked(Btree *p){
  (void)p;
  return 0;
}
int sqlite3BtreeSchemaLocked(Btree *p){
  if( !p ) return 0;
  return p->pOps->xSchemaLocked(p);
}

int prollyBtreeLockTable(Btree *p, int iTab, u8 isWriteLock){
  (void)p; (void)iTab; (void)isWriteLock;
  return SQLITE_OK;
}
#ifndef SQLITE_OMIT_SHARED_CACHE
int sqlite3BtreeLockTable(Btree *p, int iTab, u8 isWriteLock){
  if( !p ) return SQLITE_OK;
  return p->pOps->xLockTable(p, iTab, isWriteLock);
}
#endif

int sqlite3BtreeCursorSize(void){
  return (int)sizeof(BtCursor);
}

void sqlite3BtreeCursorZero(BtCursor *p){
  memset(p, 0, offsetof(BtCursor, pCur));
  memset(&p->pMutMap, 0,
         sizeof(BtCursor) - offsetof(BtCursor, pMutMap));
  p->pCurOps = &prollyCursorOps;
}

int prollyBtreeCursor(
  Btree *p,
  Pgno iTable,
  int wrFlag,
  struct KeyInfo *pKeyInfo,
  BtCursor *pCur
){
  BtShared *pBt = p->pBt;
  struct TableEntry *pTE;

  /* Inner SQL inside dolt_* and vtab methods halts in autocommit and commits
  ** the connection, tearing down the read transaction of the statement that
  ** invoked it. Multi-step VC commands depend on that teardown to refresh
  ** between steps, so re-open a read transaction for the cursors the outer
  ** statement has yet to open rather than reading with none. */
  if( p->inTrans<TRANS_READ ){
    int rcTrans = sqlite3BtreeBeginTrans(p, 0, 0);
    if( rcTrans!=SQLITE_OK ) return rcTrans;
  }
  assert( p->inTrans>=TRANS_READ );
  if( pBt->pStore->corruptMidStream
   && (!p->db || !p->db->init.busy) ) return SQLITE_CORRUPT;

  pCur->pgnoRoot = iTable;
  pCur->pKeyInfo = pKeyInfo;
  pCur->eState = CURSOR_INVALID;
  pCur->pCurOps = &prollyCursorOps;

  pTE = findTable(p, iTable);
  if( !pTE ){
    /* Missing past roots are stale schema; future roots are imports. */
    if( iTable!=1 && iTable < p->cat.iNextTable ){
      sqlite3_log(SQLITE_CORRUPT,
        "doltlite: cursor open on iTable=%u not in catalog "
        "(iNextTable=%u, %s requested); rejecting as CORRUPT. "
        "Likely cause: stale schema cache after a branch switch, "
        "DROP, or concurrent catalog rewrite.",
        (unsigned)iTable, (unsigned)p->cat.iNextTable,
        pKeyInfo ? "BLOBKEY" : "INTKEY");
      return SQLITE_CORRUPT_PGNO(iTable);
    }
    /* Absent page 1 is an empty schema, not a dropped table. */
    {
      u8 flags = pKeyInfo ? BTREE_BLOBKEY : BTREE_INTKEY;
      pTE = addTable(p, iTable, flags);
      if( !pTE ) return SQLITE_NOMEM;
    }
  }

  pCur->curIntKey = (pTE->flags & BTREE_INTKEY) ? 1 : 0;
  if( !pCur->curIntKey ){
    int rcRoot = SQLITE_OK;
    pCur->isTableRoot = tableEntryIsTableRoot(p, pTE, &rcRoot) ? 1 : 0;
    if( rcRoot!=SQLITE_OK ) return rcRoot;
  }

  pCur->pBtree = p;
  pCur->pBt = pBt;

  if( wrFlag & BTREE_WRCSR ){
    pCur->curFlags = BTCF_WriteFlag;
  }

  if( pTE->pPending ){
    pCur->pMutMap = (ProllyMutMap*)pTE->pPending;
    if( wrFlag & BTREE_WRCSR ){
      pCur->flushSeekEdits = pTE->pendingFlushSeekEdits;
      if( !pCur->curIntKey
       && pCur->isTableRoot
       && !prollyMutMapIsEmpty(pCur->pMutMap) ){
        pCur->flushSeekEdits = 1;
      }
    }else{
      pCur->flushSeekEdits = pTE->pendingFlushSeekEdits;
    }
  }

  prollyCursorInit(&pCur->pCur, pBt->pStore, &pBt->cache,
                    &pTE->root, pTE->flags);
  prollyCursorAllowSparse(&pCur->pCur, 1);
  pCur->pCur.bAllowPrefix = 1;
  pCur->nWriteStep = 0;
  pCur->nWriteFullLoad = 0;

  pCur->pNext = pBt->pCursor;
  pBt->pCursor = pCur;

  return SQLITE_OK;
}
int sqlite3BtreeCursor(
  Btree *p,
  Pgno iTable,
  int wrFlag,
  struct KeyInfo *pKeyInfo,
  BtCursor *pCur
){
  if( !p ) return SQLITE_MISUSE;
  return btreeReadResult(p,
      p->pOps->xCursor(p, iTable, wrFlag, pKeyInfo, pCur));
}

int prollyBtCursorCloseCursor(BtCursor *pCur){
  BtShared *pBt;
  BtCursor **pp;
  if( !pCur ) return SQLITE_OK;
  pBt = pCur->pBt;
  if( !pBt ) return SQLITE_OK;

  if( pCur->curFlags & BTCF_Incrblob ){
    assert( pBt->nIncrblobCur>0 );
    pBt->nIncrblobCur--;
  }

  if( pCur->pMutMap && pCur->flushSeekEdits ){
    struct TableEntry *pTE = findTable(pCur->pBtree, pCur->pgnoRoot);
    if( pTE ){
      pTE->pendingFlushSeekEdits |= pCur->flushSeekEdits;
    }
  }
  pCur->pMutMap = 0;

  prollyCursorClose(&pCur->pCur);

  CLEAR_CACHED_PAYLOAD(pCur);
  if( pCur->pReconPayload ){
    sqlite3_free(pCur->pReconPayload);
    pCur->pReconPayload = 0;
    pCur->nReconPayloadAlloc = 0;
  }
  if( pCur->pSeekRecord ){
    sqlite3_free(pCur->pSeekRecord);
    pCur->pSeekRecord = 0;
    pCur->nSeekRecordAlloc = 0;
  }
  if( pCur->pSeekSortKey && pCur->pSeekSortKey!=pCur->aSeekSortKey ){
    sqlite3_free(pCur->pSeekSortKey);
  }
  pCur->pSeekSortKey = 0;
  pCur->nSeekSortKeyAlloc = 0;
  CLEAR_CACHED_SEEK_KEY(pCur);
  if( pCur->pCompareSortKey ){
    sqlite3_free(pCur->pCompareSortKey);
    pCur->pCompareSortKey = 0;
    pCur->nCompareSortKeyAlloc = 0;
  }
  if( pCur->pMovetoRec ){
    sqlite3_free(pCur->pMovetoRec);
    pCur->pMovetoRec = 0;
    pCur->nMovetoRecAlloc = 0;
  }

  if( pCur->pKey ){
    sqlite3_free(pCur->pKey);
    pCur->pKey = 0;
  }

  for(pp=&pBt->pCursor; *pp; pp=&(*pp)->pNext){
    if( *pp==pCur ){
      *pp = pCur->pNext;
      break;
    }
  }

  pCur->pBt = 0;
  pCur->pBtree = 0;
  pCur->eState = CURSOR_INVALID;

  return SQLITE_OK;
}
int sqlite3BtreeCloseCursor(BtCursor *pCur){
  if( !pCur ) return SQLITE_OK;
  return pCur->pCurOps->xCloseCursor(pCur);
}

int prollyBtCursorCursorHasMoved(BtCursor *pCur){
  return (pCur->eState!=CURSOR_VALID);
}
/* -1 abort, 1 reseek, 0 ok. Orig incrblob never moves. */
int sqlite3BtreeIncrblobCursorReseek(BtCursor *pCur){
  if( pCur->pCurOps!=&prollyCursorOps ) return 0;
  if( pCur->eState==CURSOR_VALID ){
    struct TableEntry *pTE = findTable(pCur->pBtree, pCur->pgnoRoot);
    if( pCur->pMutMap && !prollyMutMapIsEmpty(pCur->pMutMap) ){
      return 1;
    }
    if( pTE && pTE->pPending
     && !prollyMutMapIsEmpty((ProllyMutMap*)pTE->pPending) ){
      return 1;
    }
    return 0;
  }
  if( pCur->eState==CURSOR_FAULT ) return -1;
  return 1;
}

int sqlite3BtreeCursorHasMoved(BtCursor *pCur){
  if( !pCur ) return 0;
  if( pCur->pCurOps==&prollyCursorOps ){
    return pCur->eState!=CURSOR_VALID;
  }
  if( !pCur->pCurOps ) return (pCur->eState!=CURSOR_VALID);
  return pCur->pCurOps->xCursorHasMoved(pCur);
}

int prollyBtCursorCursorRestore(BtCursor *pCur, int *pDifferentRow){
  int rc = SQLITE_OK;

  if( pCur->eState==CURSOR_VALID ){
    if( pDifferentRow ) *pDifferentRow = 0;
    return SQLITE_OK;
  }

  if( pCur->eState==CURSOR_REQUIRESEEK ){
    rc = restoreCursorPosition(pCur, pDifferentRow);
  } else if( pCur->eState==CURSOR_FAULT ){
    rc = pCur->skipNext;
    if( pDifferentRow ) *pDifferentRow = 1;
  } else {
    if( pDifferentRow ) *pDifferentRow = 1;
  }

  return rc;
}
int sqlite3BtreeCursorRestore(BtCursor *pCur, int *pDifferentRow){
  if( !pCur ) return SQLITE_OK;
  return btreeReadResult(pCur->pBtree,
      pCur->pCurOps->xCursorRestore(pCur, pDifferentRow));
}

#ifdef SQLITE_DEBUG
int prollyBtreeClosesWithCursor(Btree *p, BtCursor *pCur){
  BtCursor *pX;
  if( !p || !p->pBt ) return 0;
  for(pX=p->pBt->pCursor; pX; pX=pX->pNext){
    if( pX==pCur ) return 1;
  }
  return 0;
}
int sqlite3BtreeClosesWithCursor(Btree *p, BtCursor *pCur){
  if( !p ) return 0;
  return p->pOps->xClosesWithCursor(p, pCur);
}
#endif


void prollyBtreeEnter(Btree *p){ (void)p; }
#ifndef SQLITE_OMIT_SHARED_CACHE
void sqlite3BtreeEnter(Btree *p){
  if( p ) p->pOps->xEnter(p);
}
void sqlite3BtreeEnterAll(sqlite3 *db){
  if( db ){ int i; for(i=0; i<db->nDb; i++){
    Btree *p = db->aDb[i].pBt;
    if( p ) p->pOps->xEnter(p);
  }}
}
/* Prolly is never shared; a legacy orig btree may be. Must not answer 0
** for orig or OP_TableLock and cursor mutexes are skipped. */
int sqlite3BtreeSharable(Btree *p){
  void *pOrig = doltliteBtreeOrigPtr(p);
  return pOrig ? origBtreeSharable(pOrig) : 0;
}
void sqlite3BtreeEnterCursor(BtCursor *pCur){
  if( pCur && pCur->pOrigCursor ) origBtreeEnterCursor(pCur->pOrigCursor);
}
int sqlite3BtreeConnectionCount(Btree *p){
  void *pOrig = doltliteBtreeOrigPtr(p);
  return pOrig ? origBtreeConnectionCount(pOrig) : 1;
}
#endif

void prollyBtreeLeave(Btree *p){ (void)p; }
#if !defined(SQLITE_OMIT_SHARED_CACHE) && SQLITE_THREADSAFE
void sqlite3BtreeLeave(Btree *p){
  if( p ) p->pOps->xLeave(p);
}
void sqlite3BtreeLeaveCursor(BtCursor *pCur){
  if( pCur && pCur->pOrigCursor ) origBtreeLeaveCursor(pCur->pOrigCursor);
}
void sqlite3BtreeLeaveAll(sqlite3 *db){
  if( db ){ int i; for(i=0; i<db->nDb; i++){
    Btree *p = db->aDb[i].pBt;
    if( p ) p->pOps->xLeave(p);
  }}
}
#ifndef NDEBUG
int sqlite3BtreeHoldsMutex(Btree *p){ (void)p; return 1; }
int sqlite3BtreeHoldsAllMutexes(sqlite3 *db){ (void)db; return 1; }
int sqlite3SchemaMutexHeld(sqlite3 *db, int iDb, Schema *pSchema){
  (void)db; (void)iDb; (void)pSchema;
  return 1;
}
#endif
#endif

int sqlite3BtreeTripAllCursors(Btree *p, int errCode, int writeOnly){
  BtCursor *pCur;
  BtShared *pBt;
  int rc = SQLITE_OK;

  if( !p ) return SQLITE_OK;
  if( p->pOrigBtree ){
    origBtreeTripAllCursors(p->pOrigBtree, errCode, writeOnly);
    return SQLITE_OK;
  }
  pBt = p->pBt;
  if( !pBt ) return SQLITE_OK;

  for(pCur=pBt->pCursor; pCur; pCur=pCur->pNext){
    if( writeOnly && (pCur->curFlags & BTCF_WriteFlag)==0 ){
      if( pCur->eState==CURSOR_VALID || pCur->eState==CURSOR_SKIPNEXT ){
        rc = saveCursorPosition(pCur);
        if( rc!=SQLITE_OK ){
          (void)sqlite3BtreeTripAllCursors(p, rc, 0);
          break;
        }
      }
    }else{
      prollyBtCursorClearCursor(pCur);
      pCur->pMutMap = 0;
      if( errCode ){
        pCur->eState = CURSOR_FAULT;
        pCur->skipNext = errCode;
      }
    }
    prollyCursorReleaseAll(&pCur->pCur);
  }
  return rc;
}
static int btreeGenericTransferRow(BtCursor *pDest, BtCursor *pSrc, i64 iKey){
  int rc;
  BtreePayload x;
  u32 nPayload;
  u8 *pBuf;

  nPayload = sqlite3BtreePayloadSize(pSrc);
  pBuf = (u8*)sqlite3_malloc(nPayload>0 ? (int)nPayload : 1);
  if( pBuf==0 ) return SQLITE_NOMEM;
  rc = sqlite3BtreePayload(pSrc, 0, nPayload, pBuf);
  if( rc!=SQLITE_OK ){ sqlite3_free(pBuf); return rc; }

  memset(&x, 0, sizeof(x));
  if( pDest->curIntKey ){
    x.nKey = iKey;
    x.pData = pBuf;
    x.nData = (int)nPayload;
  }else{
    x.pKey = pBuf;
    x.nKey = (int)nPayload;
  }
  rc = sqlite3BtreeInsert(pDest, &x, 0, 0);
  sqlite3_free(pBuf);
  return rc;
}

int sqlite3BtreeTransferRow(BtCursor *pDest, BtCursor *pSrc, i64 iKey){
  if( pDest->pCurOps != pSrc->pCurOps ){
    return btreeGenericTransferRow(pDest, pSrc, iKey);
  }
  return pDest->pCurOps->xTransferRow(pDest, pSrc, iKey);
}

void prollyBtCursorClearCursor(BtCursor *pCur){
  if( pCur->pKey ){
    sqlite3_free(pCur->pKey);
    pCur->pKey = 0;
    pCur->nKey = 0;
  }
  CLEAR_CACHED_PAYLOAD(pCur);
  CLEAR_CACHED_SEEK_KEY(pCur);
  clearMergeCursorState(pCur);
  pCur->curFlags &= ~(BTCF_ValidNKey|BTCF_AtLast|BTCF_DeleteKey);
  if( pCur->eState==CURSOR_FAULT && pCur->bCatalogGone ) return;
  pCur->eState = CURSOR_INVALID;
  pCur->skipNext = 0;
}
void sqlite3BtreeClearCursor(BtCursor *pCur){
  pCur->pCurOps->xClearCursor(pCur);
}

void sqlite3BtreeClearCache(Btree *p){
  if( !p ) return;
  if( p->pOrigBtree ){
    origBtreeClearCache(p->pOrigBtree);
    return;
  }
  if( p->pBt && p->inTrans==TRANS_NONE ){
    if( p->pBt->pStore ) csIndexCacheFree(p->pBt->pStore);
    prollyCacheShrink(&p->pBt->cache);
  }
}

struct Pager *prollyBtreePager(Btree *p){
  return (struct Pager*)(p->pBt->pPagerShim);
}
struct Pager *sqlite3BtreePager(Btree *p){
  if( !p ) return 0;
  return p->pOps->xPager(p);
}


typedef struct IntegrityCheckCtx IntegrityCheckCtx;
struct IntegrityCheckCtx {
  BtShared *pBt;
  ProllyHashSet seen;
  ProllyHashSet *pSeen;
  Table *pTab;
  int nExpect;
  char *zWidthMsg;
  ProllyHash *aPending;
  int nPending;
  int nAlloc;
  int mxErr;
  int *pnErr;
};

static int integrityCheckChildCb(void *pArg, const ProllyHash *pHash){
  IntegrityCheckCtx *pCtx = (IntegrityCheckCtx*)pArg;
  ProllyHashSet *pSeen = pCtx->pSeen ? pCtx->pSeen : &pCtx->seen;
  int rc;
  if( prollyHashIsEmpty(pHash) ) return SQLITE_OK;
  if( pCtx->mxErr>0 && *pCtx->pnErr>=pCtx->mxErr ) return SQLITE_OK;
  if( prollyHashSetContains(pSeen, pHash) ) return SQLITE_OK;
  if( pCtx->nPending==pCtx->nAlloc ){
    int nNew;
    ProllyHash *aNew;
    if( pCtx->nAlloc>INT_MAX/(2*(int)sizeof(ProllyHash)) ){
      return SQLITE_NOMEM;
    }
    nNew = pCtx->nAlloc ? pCtx->nAlloc*2 : 64;
    aNew = sqlite3_realloc64(pCtx->aPending,
                            (sqlite3_uint64)nNew*sizeof(ProllyHash));
    if( !aNew ) return SQLITE_NOMEM;
    pCtx->aPending = aNew;
    pCtx->nAlloc = nNew;
  }
  rc = prollyHashSetAdd(pSeen, pHash);
  if( rc==SQLITE_OK && pSeen!=&pCtx->seen ){
    rc = prollyHashSetAdd(&pCtx->seen, pHash);
  }
  if( rc==SQLITE_OK ) pCtx->aPending[pCtx->nPending++] = *pHash;
  return rc;
}

static int integrityCheckChunkData(
  IntegrityCheckCtx *pCtx,
  const u8 *pData,
  int nData
){
  int rc = doltliteEnumerateChunkChildren(
      pData, nData, integrityCheckChildCb, pCtx);
  if( rc==SQLITE_OK && pCtx->pTab
   && doltliteClassifyChunk(pData, nData)==CHUNK_PROLLY_NODE ){
    ProllyNode node;
    int i;
    rc = prollyNodeParse(&node, pData, nData);
    for(i=0; rc==SQLITE_OK && node.level==0 && i<node.nItems; i++){
      const u8 *pVal;
      int nVal;
      DoltliteRecordInfo ri;
      prollyNodeValue(&node, i, &pVal, &nVal);
      doltliteRecordInfoInit(&ri);
      doltliteParseRecord(pVal, nVal, &ri);
      if( ri.nField>pCtx->nExpect ){
        (*pCtx->pnErr)++;
        if( !pCtx->zWidthMsg ){
          pCtx->zWidthMsg = sqlite3_mprintf(
              "row of %s stores %d fields for %d columns",
              pCtx->pTab->zName, ri.nField, pCtx->nExpect);
        }
        pCtx->pTab = 0;
        doltliteRecordInfoClear(&ri);
        break;
      }
      doltliteRecordInfoClear(&ri);
    }
  }
  return rc;
}

static int integrityCheckChunkGraph(
  IntegrityCheckCtx *pCtx,
  const ProllyHash *pHash
){
  int rc;
  assert( pCtx->nPending==0 );
  rc = integrityCheckChildCb(pCtx, pHash);
  while( rc==SQLITE_OK && pCtx->nPending>0 ){
    ProllyHash hash = pCtx->aPending[--pCtx->nPending];
    u8 *pData = 0;
    int nData = 0;
    if( pCtx->mxErr>0 && *pCtx->pnErr>=pCtx->mxErr ) break;
    rc = chunkStoreGet(pCtx->pBt->pStore, &hash, &pData, &nData);
    if( rc==SQLITE_NOTFOUND || rc==SQLITE_CORRUPT ){
      char *zSourceErr = chunkStoreSourceTakeError(pCtx->pBt->pStore, 0);
      sqlite3_free(zSourceErr);
      (*pCtx->pnErr)++;
      rc = SQLITE_OK;
      continue;
    }
    if( rc!=SQLITE_OK ) break;
    rc = integrityCheckChunkData(pCtx, pData, nData);
    sqlite3_free(pData);
    if( rc==SQLITE_NOTFOUND || rc==SQLITE_CORRUPT ){
      (*pCtx->pnErr)++;
      rc = SQLITE_OK;
    }
  }
  pCtx->nPending = 0;
  return rc;
}

static int integrityCheckRepoGraph(Btree *p, IntegrityCheckCtx *pCtx){
  BtShared *pBt = p->pBt;
  int i;
  int rc;
  if( pBt->pStore->corruptMidStream ){
    (*pCtx->pnErr)++;
    return SQLITE_OK;
  }
  rc = integrityCheckChunkGraph(pCtx, refsTableGetHash(&pBt->pStore->refs));
  {
    int nBr; const BranchRef *aBr;
    refsTableGetBranches(&pBt->pStore->refs, &nBr, &aBr);
    for(i=0; rc==SQLITE_OK && i<nBr; i++){
      rc = integrityCheckChunkGraph(pCtx, &aBr[i].commitHash);
      if( rc==SQLITE_OK ){
        rc = integrityCheckChunkGraph(pCtx, &aBr[i].workingSetHash);
      }
    }
  }
  {
    int nTg; const TagRef *aTg;
    refsTableGetTags(&pBt->pStore->refs, &nTg, &aTg);
    for(i=0; rc==SQLITE_OK && i<nTg; i++){
      rc = integrityCheckChunkGraph(pCtx, &aTg[i].commitHash);
    }
  }
  {
    int nTk; const TrackingBranch *aTk;
    refsTableGetTracking(&pBt->pStore->refs, &nTk, &aTk);
    for(i=0; rc==SQLITE_OK && i<nTk; i++){
      rc = integrityCheckChunkGraph(pCtx, &aTk[i].commitHash);
    }
  }
  if( rc==SQLITE_OK && p->vc.isMerging ){
    rc = integrityCheckChunkGraph(pCtx, &p->vc.mergeCommitHash);
  }
  if( rc==SQLITE_OK ){
    rc = integrityCheckChunkGraph(pCtx, &p->vc.conflictsCatalogHash);
  }

  return rc;
}

int sqlite3BtreeSetVersion(Btree *p, int iVersion){
  if( p->pOrigBtree ){
    return origBtreeSetVersion(p->pOrigBtree, iVersion);
  }
  if( p->inTrans!=TRANS_WRITE ){
    int rc = sqlite3BtreeBeginTrans(p, 2, 0);
    if( rc!=SQLITE_OK ) return rc;
  }

  p->aMeta[BTREE_FILE_FORMAT] = (u32)iVersion;
  return SQLITE_OK;
}

int sqlite3HeaderSizeBtree(void){
  return 100;
}

/* A record wider than its table is a shape stock SQLite cannot store, since
** DROP COLUMN rewrites every row. Left in place, the next ADD COLUMN reads
** the stale trailing field instead of the new column's default. */
static Table *integrityCheckRecordTable(
  sqlite3 *db,
  Btree *p,
  Pgno root,
  struct TableEntry *pTE,
  int *pnExpect
){
  Table *pTab = 0;
  Index *pPk;
  HashElem *k;
  int iDb;

  for(iDb=0; iDb<db->nDb; iDb++){
    if( db->aDb[iDb].pBt==p ) break;
  }
  if( iDb>=db->nDb || !db->aDb[iDb].pSchema ) return 0;
  for(k=sqliteHashFirst(&db->aDb[iDb].pSchema->tblHash); k; k=sqliteHashNext(k)){
    Table *pT = (Table*)sqliteHashData(k);
    if( IsOrdinaryTable(pT) && pT->tnum==root ){
      pTab = pT;
      break;
    }
  }
  if( !pTab || pTab->nCol<=0 ) return 0;
  /* The stored row is the primary key index's row, so that index's column
  ** count is the width to expect: a column repeated in the key, or one
  ** collated twice, makes it wider than the table. */
  pPk = sqlite3PrimaryKeyIndex(pTab);
  *pnExpect = pPk && pPk->nColumn>pTab->nCol ? pPk->nColumn : pTab->nCol;

  /* An unflushed edit still sits in front of this tree. DROP COLUMN has
  ** already narrowed the live schema, while these flushed records keep the
  ** old width, so the comparison reports a row the reader does not see.
  ** The entry-count check skips this same state. */
  {
    ProllyMutMap *pMap = (ProllyMutMap*)pTE->pPending;
    if( pMap && !prollyMutMapIsEmpty(pMap) ) return 0;
  }

  return pTab;
}


int sqlite3BtreeIntegrityCheck(
  sqlite3 *db,
  Btree *p,
  Pgno *aRoot,
  sqlite3_value *aCnt,
  int nRoot,
  int mxErr,
  int *pnErr,
  char **pzOut
){
  BtShared *pBt;
  IntegrityCheckCtx ctx;
  int i;
  int nErr = 0;
  int rc;

  if( !p ){
    if( pnErr ) *pnErr = 0;
    if( pzOut ) *pzOut = 0;
    return SQLITE_OK;
  }

  if( p->pOrigBtree ){
    return origBtreeIntegrityCheck(db, p->pOrigBtree, aRoot, aCnt,
                                   nRoot, mxErr, pnErr, pzOut);
  }

  if( !p->pBt ){
    if( pnErr ) *pnErr = 0;
    if( pzOut ) *pzOut = 0;
    return SQLITE_OK;
  }
  pBt = p->pBt;

  memset(&ctx, 0, sizeof(ctx));
  ctx.pBt = pBt;
  ctx.mxErr = mxErr;
  ctx.pnErr = &nErr;
  rc = prollyHashSetInit(&ctx.seen, 256);
  if( rc!=SQLITE_OK ){
    if( pnErr ) *pnErr = 1;
    if( pzOut ) *pzOut = 0;
    return rc;
  }

  for(i=0; i<nRoot; i++){

    if( aCnt ){
      /* pragma.c compares these tallies against each other and against
      ** the rows it scans, so each one includes the tree's unflushed edits.
      ** A tree too damaged to count is reported by the graph walk below, so
      ** a failed count leaves the tally at zero rather than aborting. */
      i64 nRow = 0;
      rc = countTreeEntriesLive(p, aRoot[i], &nRow);
      if( (rc&0xff)==SQLITE_NOMEM || rc==SQLITE_IOERR_NOMEM ){
        goto integrity_done;
      }
      if( rc!=SQLITE_OK ) nRow = 0;
      rc = SQLITE_OK;
      sqlite3VdbeMemSetInt64(&aCnt[i], nRow);
    }
    if( nErr>=mxErr ) continue;
    {
      struct TableEntry *pTE = findTable(p, aRoot[i]);
      if( !pTE ) continue;
      if( !prollyHashIsEmpty(&pTE->root) ){
        ProllyHashSet tableSeen;
        ctx.pTab = integrityCheckRecordTable(db, p, aRoot[i], pTE,
                                             &ctx.nExpect);
        if( ctx.pTab ){
          rc = prollyHashSetInit(&tableSeen, 256);
          if( rc!=SQLITE_OK ) goto integrity_done;
          /* Shared row chunks still need validation against each schema. */
          ctx.pSeen = &tableSeen;
        }
        rc = integrityCheckChunkGraph(&ctx, &pTE->root);
        if( ctx.pSeen ) prollyHashSetFree(&tableSeen);
        ctx.pSeen = 0;
        ctx.pTab = 0;
        if( rc!=SQLITE_OK ) goto integrity_done;
      }
    }
  }

  rc = integrityCheckRepoGraph(p, &ctx);

integrity_done:
  sqlite3_free(ctx.aPending);
  prollyHashSetFree(&ctx.seen);
  if( rc!=SQLITE_OK ){
    /* OP_IntegrityCk always reads *pnErr and frees *pzOut; count this fail. */
    sqlite3_free(ctx.zWidthMsg);
    if( pnErr ) *pnErr = nErr+1;
    if( pzOut ) *pzOut = 0;
    return rc;
  }

  if( pnErr ) *pnErr = nErr;
  if( pzOut ){
    if( nErr>0 ){
      *pzOut = ctx.zWidthMsg ? ctx.zWidthMsg
                            : sqlite3_mprintf("integrity check failed");
      ctx.zWidthMsg = 0;
      if( !*pzOut ) return SQLITE_NOMEM;
    }else{
      *pzOut = 0;
    }
  }
  sqlite3_free(ctx.zWidthMsg);

  return SQLITE_OK;
}


int sqlite3BtreeCopyFile(Btree *pTo, Btree *pFrom){
  int i;

#ifndef SQLITE_OMIT_VACUUM
  if( pTo->pOrigBtree && pFrom->pOrigBtree ){
    return origBtreeCopyFile(pTo->pOrigBtree, pFrom->pOrigBtree);
  }
#endif

  invalidateCursors(pTo->pBt, 0, SQLITE_ABORT);
  sqlite3BtreeClearSqlRowidCache(pTo, 0);

  catFree(&pTo->cat);

  for(i=0; i<pFrom->cat.n; i++){
    struct TableEntry *pTE = addTable(pTo,
                                       pFrom->cat.a[i].iTable,
                                       pFrom->cat.a[i].flags);
    if( !pTE ) return SQLITE_NOMEM;
    pTE->root = pFrom->cat.a[i].root;
  }

  memcpy(pTo->aMeta, pFrom->aMeta, sizeof(pTo->aMeta));
  pTo->cat.iNextTable = pFrom->cat.iNextTable;

  btreeBumpLocalDataVersion(pTo);

  return SQLITE_OK;
}

int sqlite3BtreeIsInBackup(Btree *p){
  assert( p );
  assert( sqlite3_mutex_held(p->db->mutex) );
  /* A backup from an ordinary SQLite file counts on the stock btree. */
  return p->nBackup!=0 || (p->pOrigBtree && origBtreeIsInBackup(p->pOrigBtree));
}

#ifndef SQLITE_OMIT_WAL
int sqlite3BtreeCheckpoint(Btree *p, int eMode, int *pnLog, int *pnCkpt){
  if( !p ) return SQLITE_OK;
  if( p->pOrigBtree ){
    return origBtreeCheckpoint(p->pOrigBtree, eMode, pnLog, pnCkpt);
  }
  if( pnLog ) *pnLog = 0;
  if( pnCkpt ) *pnCkpt = 0;
  if( p->db && AtomicLoad(&p->db->u1.isInterrupted) ){
    return SQLITE_INTERRUPT;
  }
  return sqlite3PagerCheckpoint(sqlite3BtreePager(p), p->db,
                                eMode, pnLog, pnCkpt);
}
#endif

static void doltiteEngineFunc(
  sqlite3_context *context, int argc, sqlite3_value **argv
){
  sqlite3 *db = sqlite3_context_db_handle(context);
  int iDb = 0;
  Btree *pBt;
  if( argc>1 ){
    sqlite3_result_error(context,
        "wrong number of arguments to function doltlite_engine()", -1);
    return;
  }
  if( argc==1 ){
    const char *zDb;
    if( sqlite3_value_type(argv[0])==SQLITE_NULL ){
      sqlite3_result_null(context);
      return;
    }
    zDb = (const char*)sqlite3_value_text(argv[0]);
    if( !zDb ){ sqlite3_result_error_nomem(context); return; }
    if( memchr(zDb, 0, (size_t)sqlite3_value_bytes(argv[0])) ){
      sqlite3_result_null(context);
      return;
    }
    iDb = db ? sqlite3FindDbName(db, zDb) : -1;
    if( iDb<0 || iDb>=db->nDb ){ sqlite3_result_null(context); return; }
  }else if( !db || db->nDb<=0 ){
    sqlite3_result_text(context, "prolly", -1, SQLITE_STATIC);
    return;
  }
  pBt = db->aDb[iDb].pBt;
  sqlite3_result_text(context,
      (!pBt || sqlite3BtreeUsesOrig(pBt)) ? "orig" : "prolly",
      -1, SQLITE_STATIC);
}

/* Store for this btree, not always db->aDb[0]. */
ChunkStore *doltliteBtreeChunkStore(Btree *p){
  if( !p || !sqlite3BtreeIsDoltliteFormat(p) || !p->pBt ) return 0;
  return p->pBt->pStore;
}

ProllyCache *doltliteBtreeCache(Btree *p){
  if( !p || !sqlite3BtreeIsDoltliteFormat(p) || !p->pBt ) return 0;
  return &p->pBt->cache;
}

int doltliteBtreeSerialize(
  Btree *p,
  const char *zBranch,
  const u8 *pLiveCatData,
  int nLiveCatData,
  unsigned char **ppData,
  sqlite3_int64 *pnData
){
  ChunkStore *pSrc = doltliteBtreeChunkStore(p);
  ChunkStore dest;
  sqlite3_vfs *pVfs;
  int rc;
  int locked = 0;

  *ppData = 0;
  *pnData = -1;
  if( pSrc==0 ) return SQLITE_ERROR;
  pVfs = sqlite3MemdbCreatePrivateVfs(
      0, 0, 0,
      SQLITE_DESERIALIZE_FREEONCLOSE | SQLITE_DESERIALIZE_RESIZEABLE);
  if( pVfs==0 ) return SQLITE_NOMEM;
  rc = chunkStoreOpen(&dest, pVfs, "x\0",
      SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_MAIN_DB);
  if( rc!=SQLITE_OK ){
    sqlite3MemdbDestroyPrivateVfs(pVfs);
    return rc;
  }
  dest.pOwnedVfs = pVfs;
  if( pSrc->lockDepth>0 ){
    rc = chunkStoreLockAndRefresh(pSrc);
    if( rc==SQLITE_OK ) locked = 1;
  }else{
    /* Like any reader, copy the last published state; a peer's open write
    ** transaction holds the graph lock but must not block a snapshot. */
    int changed = 0;
    rc = chunkStoreRefreshIfChanged(pSrc, &changed);
  }
  if( rc==SQLITE_OK ){
    rc = chunkStoreCopyIntoEmptyNoCommit(pSrc, &dest);
  }
  if( rc==SQLITE_OK && zBranch && pLiveCatData && nLiveCatData>0 ){
    rc = chunkStoreMaterializeChunkIntoDest(pSrc, &dest, pLiveCatData, nLiveCatData);
  }
  if( locked ) chunkStoreUnlock(pSrc);
  /* Stock serialize captures dirty pages; when the source holds an active
  ** write transaction, stage the live catalog directly into dest so
  ** uncommitted writes deserialize as content without mutating pSrc. The
  ** loader only adopts a working set whose commit binding matches the
  ** branch tip, and the write must precede the single commit below or the
  ** refs update never reaches the image bytes. */
  if( rc==SQLITE_OK && zBranch && pLiveCatData && nLiveCatData>0 ){
    ProllyHash liveCat;
    ProllyHash headCommit;
    const ProllyHash *pCommit = 0;
    rc = chunkStorePut(&dest, pLiveCatData, nLiveCatData, &liveCat);
    if( rc==SQLITE_OK ){
      if( chunkStoreFindBranch(&dest, zBranch, &headCommit)==SQLITE_OK ){
        pCommit = &headCommit;
      }
      rc = btreeWriteWorkingState(&dest, zBranch, &liveCat, pCommit);
    }
    /* The manifest points at a serialized refs blob; re-serialize so the
    ** branch mutation reaches the image instead of the copied blob. */
    if( rc==SQLITE_OK ){
      u8 *pRefs = 0;
      int nRefs = 0;
      rc = chunkStoreSerializeRefsToBlob(&dest, &pRefs, &nRefs);
      if( rc==SQLITE_OK ){
        rc = chunkStoreInstallRefsBlob(&dest, pRefs, nRefs);
      }
      sqlite3_free(pRefs);
    }
  }
  if( rc==SQLITE_OK ){
    rc = chunkStoreCommit(&dest);
  }
  if( rc==SQLITE_OK ){
    rc = sqlite3MemdbPrivateVfsData(pVfs, ppData, pnData, 1);
  }
  chunkStoreClose(&dest);
  return rc;
}

int doltliteBtreeDeserialize(
  sqlite3 *db,
  unsigned char *pData,
  sqlite3_int64 szDb,
  sqlite3_int64 szBuf,
  unsigned mFlags,
  Btree **ppBt,
  int *pbNoRoom
){
  sqlite3_vfs *pVfs;
  ChunkStore *pStore;
  int openFlags;
  int rc;

  *ppBt = 0;
  *pbNoRoom = 0;
  pVfs = sqlite3MemdbCreatePrivateVfs(pData, szDb, szBuf, mFlags);
  if( pVfs==0 ){
    if( mFlags & SQLITE_DESERIALIZE_FREEONCLOSE ) sqlite3_free(pData);
    return SQLITE_NOMEM;
  }
  openFlags = 0;
  if( mFlags & SQLITE_DESERIALIZE_READONLY ){
    openFlags |= SQLITE_OPEN_READONLY;
  }else{
    openFlags |= SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE;
  }
  rc = sqlite3BtreeOpen(pVfs, "x\0", db, ppBt, 0, openFlags);
  if( rc==SQLITE_OK && !sqlite3BtreeIsDoltliteFormat(*ppBt) ){
    sqlite3BtreeClose(*ppBt);
    *ppBt = 0;
    rc = SQLITE_NOTADB;
  }
  if( rc!=SQLITE_OK ){
    if( szDb==0 && (rc==SQLITE_FULL || rc==SQLITE_CANTOPEN) ){
      unsigned char *aNow = 0;
      sqlite3_int64 nNow = 0;
      sqlite3MemdbPrivateVfsData(pVfs, &aNow, &nNow, 0);
      if( aNow==pData ){
        sqlite3MemdbPrivateVfsData(pVfs, &aNow, &nNow, 1);
        *pbNoRoom = 1;
      }
    }
    sqlite3MemdbDestroyPrivateVfs(pVfs);
    return rc;
  }
  pStore = doltliteBtreeChunkStore(*ppBt);
  assert( pStore && pStore->isBuffer && pStore->pOwnedVfs==0 );
  pStore->pOwnedVfs = pVfs;
  return SQLITE_OK;
}

void doltliteBtreeBackupStart(Btree *p){
  if( p ) p->nBackup++;
}

void doltliteBtreeBackupFinish(Btree *p){
  assert( p && p->nBackup>0 );
  p->nBackup--;
}

static void btreeResetCatalogInPlace(Btree *p){
  int k;
  BtCursor *pC;
  if( !p || p->inTrans!=TRANS_NONE ) return;
  sqlite3BtreeClearSqlRowidCache(p, 0);
  for(pC = p->pBt ? p->pBt->pCursor : 0; pC; pC = pC->pNext){
    if( pC->pBtree!=p ) continue;
    pC->pMutMap = 0;
    CLEAR_CACHED_PAYLOAD(pC);
    clearMergeCursorState(pC);
  }
  for(k=0; k<p->cat.n; k++){
    sqlite3_free(p->cat.a[k].zName);
    if( p->cat.a[k].pPending ){
      ProllyMutMap *pMap = (ProllyMutMap*)p->cat.a[k].pPending;
      prollyMutMapFree(pMap);
      sqlite3_free(pMap);
      p->cat.a[k].pPending = 0;
    }
  }
  if( p->cat.a && p->cat.nAlloc>0 ){
    memset(&p->cat.a[0], 0, sizeof(p->cat.a[0]));
    p->cat.a[0].iTable = 1;
    p->cat.a[0].flags = BTREE_INTKEY;
    p->cat.n = 1;
  }else{
    p->cat.n = 0;
  }
  p->cat.iNextTable = 2;
  p->aMeta[BTREE_SCHEMA_VERSION] = 0;
  p->aMeta[BTREE_USER_VERSION] = 0;
  p->aMeta[BTREE_APPLICATION_ID] = 0;
  memset(&p->headCommit, 0, sizeof(p->headCommit));
  memset(&p->committedCatalogHash, 0, sizeof(p->committedCatalogHash));
  p->bForceCatalogReload = 1;
}

void doltliteInvalidateBtreeWorkingState(Btree *p){
  BtShared *pBt = p ? p->pBt : 0;
  sqlite3 *db;
  int i;
  if( !pBt ) return;
  btreeResetCatalogInPlace(p);
  pBt->iWorkingStateVersion++;
  if( pBt->iWorkingStateVersion==0 ) pBt->iWorkingStateVersion = 1;
  db = pBt->db;
  for(i=0; db && i<db->nDb; i++){
    Btree *q = db->aDb[i].pBt;
    if( q && q->pOps==&prollyBtreeOps && q->pBt
     && q->pBt!=pBt && q->pBt->pStore==pBt->pStore ){
      btreeResetCatalogInPlace(q);
      q->pBt->iWorkingStateVersion++;
      if( q->pBt->iWorkingStateVersion==0 ) q->pBt->iWorkingStateVersion = 1;
    }
  }
}

ChunkStore *doltliteGetChunkStore(sqlite3 *db){
  if( db && db->nDb>0 && db->aDb[0].pBt ){
    Btree *pBt = db->aDb[0].pBt;
    if( sqlite3BtreeUsesOrig(pBt) ) return 0;
    return pBt->pBt->pStore;
  }
  return 0;
}
BtShared *doltliteGetBtShared(sqlite3 *db){
  if( db && db->nDb>0 && db->aDb[0].pBt ){
    if( sqlite3BtreeUsesOrig(db->aDb[0].pBt) ) return 0;
    return db->aDb[0].pBt->pBt;
  }
  return 0;
}
int doltliteIsStockSqliteDb(sqlite3 *db){
  return db && db->nDb>0 && db->aDb[0].pBt
      && sqlite3BtreeUsesOrig(db->aDb[0].pBt);
}
ProllyCache *doltliteGetCache(sqlite3 *db){
  BtShared *pBt = doltliteGetBtShared(db);
  return pBt ? &pBt->cache : 0;
}
void doltliteBtreeRegistrationDone(sqlite3 *db){
  Btree *p;
  if( !db || db->nDb<=0 ) return;
  p = db->aDb[0].pBt;
  if( p && sqlite3BtreeIsDoltliteFormat(p) ){
    p->bDeferredRegister = 0;
    doltliteBtreeSyncPresence(p);
  }
}
int doltliteBtreeCheckEmptyEngine(Btree *p){
  int useOrig = 0;
  int rc;
  if( !p || !p->zPendingEngineFilename || p->pOrigBtree
   || p->inTrans!=TRANS_NONE || p->pBt->pStore->file.pFile ) return SQLITE_OK;
  rc = origBtreeIsSqliteFile(p->pBt->pStore->file.pVfs,
                              p->zPendingEngineFilename, &useOrig);
  if( rc==SQLITE_OK && !useOrig ){
    rc = doltliteEmptyFileInSqliteCreation(p->pBt->pStore->file.pVfs,
                                            p->zPendingEngineFilename, &useOrig);
  }
  return rc==SQLITE_OK && useOrig ? SQLITE_SCHEMA : rc;
}
static int btreeAdoptSqliteEngine(Btree *p, int iDb){
  void *inner = 0;
  Schema *schema;
  int rc = origBtreeOpen(p->pBt->pStore->file.pVfs,
      p->zPendingEngineFilename,p->db,&inner,
      p->pendingEngineFlags,p->pendingEngineVfsFlags);
  if( rc!=SQLITE_OK ) return rc;
  origBtreeEnter(inner);
  schema = origBtreeSchema(inner,sizeof(Schema),sqlite3SchemaClear);
  origBtreeLeave(inner);
  if( !schema ){ origBtreeClose(inner); return SQLITE_NOMEM; }
  doltliteBtreeReleasePresence(p);
  if( p->pSchema ) sqlite3SchemaClear(p->pSchema);
  p->pOrigBtree = inner;
  p->pOps = &origBtreeVtOps;
  p->db->aDb[iDb].pSchema = schema;
  sqlite3ExpirePreparedStatements(p->db,0);
  return SQLITE_OK;
}
int doltliteBtreeRunDeferredWork(sqlite3 *db){
  int i, rc = SQLITE_OK;
  Btree *pMain;
  if( !db || db->init.busy || db->nVdbeExec ) return SQLITE_OK;
  for(i=0; i<db->nDb; i++){
    Btree *p = db->aDb[i].pBt;
    if( db->nVdbeRead==0 ){
      rc = doltliteBtreeCheckEmptyEngine(p);
      if( rc==SQLITE_SCHEMA ){
        sqlite3BtreeLeaveAll(db);
        rc = btreeAdoptSqliteEngine(p,i);
        sqlite3BtreeEnterAll(db);
      }
      if( rc!=SQLITE_OK ) break;
    }
    if( p && sqlite3BtreeIsDeferred(p) ){
      rc = doltliteBtreeHydrateDeferred(p);
      if( rc!=SQLITE_OK ) break;
    }
  }
  pMain = db->nDb>0 ? db->aDb[0].pBt : 0;
  if( rc==SQLITE_OK && pMain && sqlite3BtreeIsDoltliteFormat(pMain)
   && pMain->bDeferredRegister ){
    rc = doltliteRegister(db);
  }
  if( rc!=SQLITE_OK ){
    char *zErr = doltliteTakeChunkSourceError(db, 0);
    if( zErr ){
      sqlite3ErrorWithMsg(db, rc, "%s", zErr);
      sqlite3_free(zErr);
      sqlite3_free(doltliteTakeMissingChunkError(db, SQLITE_OK));
    }else if( (zErr = doltliteTakeMissingChunkError(db, rc))!=0 ){
      sqlite3ErrorWithMsg(db, rc, "%s", zErr);
      sqlite3_free(zErr);
    }else{
      sqlite3Error(db, rc);
    }
  }
  return rc;
}
static int registerDoltiteFunctions(sqlite3 *db){
  int rc = sqlite3_create_function(db, "doltlite_engine", -1, SQLITE_UTF8, 0,
                                   doltiteEngineFunc, 0, 0);
  if( rc!=SQLITE_OK ) return rc;
  return doltliteRegister(db);
}
static int doltliteExtInit(
  sqlite3 *db, char **pzErrMsg, const sqlite3_api_routines *pApi
){
  int rc;
  (void)pzErrMsg; (void)pApi;
  rc = registerDoltiteFunctions(db);
  return (rc==SQLITE_NOMEM || rc==SQLITE_IOERR_NOMEM) ? rc : SQLITE_OK;
}
int doltliteInstallAutoExt(void){
  return sqlite3_auto_extension((void(*)(void))doltliteExtInit);
}
#endif
