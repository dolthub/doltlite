#ifdef DOLTLITE_PROLLY

#include "prolly_btree_int.h"
#include "prolly_record.h"

/* Which key columns collate NOCASE is all the scan needs, and a bitmask of
** that survives the Index the collations came from. */
#define NOCASE_MASK_MAX_COL 32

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

static int recordHasNocaseNulWalk(
  const u8 *pRec,
  int nRec,
  int bUseMask,
  u32 nocaseMask,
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
    int isNocase = 0;
    int nVarint = dlReadVarint(pRec+iHdr, pRec+(int)nHdr, &serialType);
    if( nVarint<=0 || (u64)(iHdr+nVarint)>nHdr ) return SQLITE_CORRUPT;
    nField = dlSerialTypeLen(serialType);
    if( nField<0 || (u64)nField>(u64)nRec-iData ) return SQLITE_CORRUPT;
    if( serialType>=13 && (serialType&1)!=0 && nField>0 ){
      if( bUseMask ){
        isNocase = iField<NOCASE_MASK_MAX_COL
                && (nocaseMask & (((u32)1)<<iField))!=0;
      }else if( iField<nKeyCol ){
        const char *zColl = pKeyInfo
          ? (pKeyInfo->aColl[iField] ? pKeyInfo->aColl[iField]->zName : 0)
          : azColl[iField];
        isNocase = zColl && sqlite3StrICmp(zColl, "NOCASE")==0;
      }
      if( isNocase && memchr(pRec+(int)iData, 0, (size_t)nField)!=0 ){
        *pHas = 1;
      }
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
  u32 mask = nocaseCollMask(nKeyCol, azColl, &ok);
  return recordHasNocaseNulWalk(pRec, nRec, ok, mask, nKeyCol, azColl, 0, pHas);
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
  int bUseMask;
  if( !pTE || !pCur->pKeyInfo
   || (pTE->nocaseNulState!=1
       && !(pTE->orderedPlanMask & ORDERED_PLAN_NOCASE)) ){
    return SQLITE_OK;
  }
  bUseMask = pTE->nocaseNulState==1 && pTE->nocaseNulMaskValid;
  rc = recordHasNocaseNulWalk(pRec, nRec, bUseMask, pTE->nocaseNulMask,
                              pCur->pKeyInfo->nAllField, 0, pCur->pKeyInfo,
                              &has);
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

typedef struct NocaseNulCheckCtx NocaseNulCheckCtx;
struct NocaseNulCheckCtx {
  int bUseMask;
  u32 mask;
  int nKeyCol;
  const char *const *azColl;
};

static int checkWideNumericDescCb(
  const u8 *pBuf, int nBuf, void *pCtx, int *pHas
){
  (void)pCtx;
  return sortKeyHasWideNumericDesc(pBuf, nBuf, pHas);
}

static int checkNocaseNulCb(
  const u8 *pBuf, int nBuf, void *pCtx, int *pHas
){
  const NocaseNulCheckCtx *c = (const NocaseNulCheckCtx*)pCtx;
  return recordHasNocaseNulWalk(pBuf, nBuf, c->bUseMask, c->mask,
                                c->nKeyCol, c->azColl, 0, pHas);
}

static int mutMapScanInserts(
  ProllyMutMap *pMap,
  int bCheckVal,
  int (*xCheck)(const u8*, int, void*, int*),
  void *pCtx,
  int *pHas
){
  int i;
  *pHas = 0;
  for(i=0; pMap && i<pMap->nEntries; i++){
    ProllyMutMapEntry *pEntry = &pMap->aEntries[i];
    const u8 *pBuf;
    int nBuf;
    int rc;
    if( pEntry->op!=PROLLY_EDIT_INSERT ) continue;
    if( bCheckVal ){
      if( pEntry->nVal<=0 ) continue;
      pBuf = pEntry->pVal;
      nBuf = pEntry->nVal;
    }else{
      pBuf = pEntry->pKey;
      nBuf = pEntry->nKey;
    }
    rc = xCheck(pBuf, nBuf, pCtx, pHas);
    if( rc!=SQLITE_OK || *pHas ) return rc;
  }
  return SQLITE_OK;
}

static int indexScanEntries(
  Btree *pBtree,
  struct TableEntry *pTE,
  int bCheckVal,
  int (*xCheck)(const u8*, int, void*, int*),
  void *pCtx,
  int *pHas,
  int *pHitPending
){
  ProllyCursor cur;
  int rc, res = 0;

  *pHitPending = 0;
  rc = mutMapScanInserts((ProllyMutMap*)pTE->pPending, bCheckVal,
                         xCheck, pCtx, pHas);
  if( rc!=SQLITE_OK || *pHas ){
    *pHitPending = 1;
    return rc;
  }
  prollyCursorInit(
      &cur, pBtree->pBt->pStore, &pBtree->pBt->cache, &pTE->root, pTE->flags);
  rc = prollyCursorFirst(&cur, &res);
  while( rc==SQLITE_OK && res==0 && prollyCursorIsValid(&cur) ){
    const u8 *pBuf;
    int nBuf;
    if( bCheckVal ){
      prollyCursorValue(&cur, &pBuf, &nBuf);
      if( nBuf<=0 ){
        rc = SQLITE_CORRUPT;
        break;
      }
    }else{
      prollyCursorKey(&cur, &pBuf, &nBuf);
    }
    rc = xCheck(pBuf, nBuf, pCtx, pHas);
    if( rc!=SQLITE_OK || *pHas ) break;
    rc = prollyCursorNext(&cur);
  }
  prollyCursorClose(&cur);
  return rc;
}

static int carryNegativeOrderMemo(
  ProllyMutMap *pMap,
  int bCheckVal,
  int (*xCheck)(const u8*, int, void*, int*),
  void *pCtx
){
  int has = 0;
  return mutMapScanInserts(pMap, bCheckVal, xCheck, pCtx, &has)==SQLITE_OK
      && !has;
}

int sqlite3BtreeProllyIndexHasWideNumericDesc(
  Btree *pBtree,
  Pgno iTable,
  int *pHas
){
  struct TableEntry *pTE = findTable(pBtree, iTable);
  int rc, hitPending = 0;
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
  rc = indexScanEntries(pBtree, pTE, 0, checkWideNumericDescCb, 0,
                        pHas, &hitPending);
  if( hitPending ) return rc;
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
  NocaseNulCheckCtx ctx;
  int i, rc, hitPending = 0, hasNocase = 0;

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
  ctx.bUseMask = 0;
  ctx.mask = nocaseCollMask(nKeyCol, azColl, &ctx.bUseMask);
  ctx.nKeyCol = nKeyCol;
  ctx.azColl = azColl;
  /* The memo covers the edits pending when it was taken; an insert since
  ** then that brings a NUL drops it on the way in. The planner asks once per
  ** prepared statement, and a transaction that writes then reads would
  ** otherwise rescan the index or walk its pending edits every time. */
  if( pTE->nocaseNulState
   && prollyHashCompare(&pTE->nocaseNulRoot, &pTE->root)==0 ){
    /* An answer about fewer columns says nothing about the rest. */
    if( pTE->nocaseNulMaskValid==(u8)ctx.bUseMask
     && (!ctx.bUseMask || pTE->nocaseNulMask==ctx.mask) ){
      *pHas = pTE->nocaseNulState==2;
      orderedPlanNote(pTE, ORDERED_PLAN_NOCASE, *pHas);
      return SQLITE_OK;
    }
  }
  rc = indexScanEntries(pBtree, pTE, 1, checkNocaseNulCb, &ctx,
                        pHas, &hitPending);
  if( hitPending ) return rc;
  if( rc==SQLITE_OK ){
    pTE->nocaseNulRoot = pTE->root;
    pTE->nocaseNulState = *pHas ? 2 : 1;
    pTE->nocaseNulMask = ctx.mask;
    pTE->nocaseNulMaskValid = (u8)ctx.bUseMask;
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
  NocaseNulCheckCtx ctx;
  if( !pTE ) return;
  if( pTE->nocaseNulState!=1
   || !pTE->nocaseNulMaskValid
   || prollyHashCompare(&pTE->nocaseNulRoot, &pTE->root)!=0 ){
    pTE->nocaseNulState = 0;
    pTE->nocaseNulMaskValid = 0;
    return;
  }
  ctx.bUseMask = 1;
  ctx.mask = pTE->nocaseNulMask;
  ctx.nKeyCol = 0;
  ctx.azColl = 0;
  if( carryNegativeOrderMemo(pMap, 1, checkNocaseNulCb, &ctx) ){
    pTE->nocaseNulRoot = *pNewRoot;
  }else{
    pTE->nocaseNulState = 0;
    pTE->nocaseNulMaskValid = 0;
  }
}

/* As above for the wide-numeric memo, which the insert path keeps the same
** way; without the carry every commit that touches the index costs the next
** plan a scan of it. */
void doltliteBtreeCarryNumericDescMemo(
  struct TableEntry *pTE,
  ProllyMutMap *pMap,
  const ProllyHash *pNewRoot
){
  if( !pTE ) return;
  if( pTE->numericDescState!=1
   || prollyHashCompare(&pTE->numericDescRoot, &pTE->root)!=0 ){
    pTE->numericDescState = 0;
    return;
  }
  if( carryNegativeOrderMemo(pMap, 0, checkWideNumericDescCb, 0) ){
    pTE->numericDescRoot = *pNewRoot;
  }else{
    pTE->numericDescState = 0;
  }
}

typedef struct IntegrityCheckCtx IntegrityCheckCtx;
struct IntegrityCheckCtx {
  BtShared *pBt;
  ProllyHashSet seen;
  ProllyHashSet *pSeen;
  Table *pTab;
  int nExpect;
  char *zWidthMsg;
  char *zSourceMsg;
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
      if( zSourceErr && !pCtx->zSourceMsg ){
        pCtx->zSourceMsg = zSourceErr;
      }else{
        sqlite3_free(zSourceErr);
      }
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
  if( p->bHasDeferredVerify ){
    rc = doltliteBtreeVerifyIdxDeletes(p);
    if( rc!=SQLITE_OK ){
      if( pnErr ) *pnErr = 1;
      if( pzOut ) *pzOut = 0;
      return rc;
    }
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
      if( rc!=SQLITE_OK ){
        char *zSourceErr = chunkStoreSourceTakeError(pBt->pStore, 0);
        if( zSourceErr && !ctx.zSourceMsg ){
          ctx.zSourceMsg = zSourceErr;
        }else{
          sqlite3_free(zSourceErr);
        }
        nRow = 0;
      }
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
    sqlite3_free(ctx.zSourceMsg);
    if( pnErr ) *pnErr = nErr+1;
    if( pzOut ) *pzOut = 0;
    return rc;
  }

  if( pnErr ) *pnErr = nErr;
  if( pzOut ){
    if( nErr>0 ){
      if( ctx.zWidthMsg ){
        *pzOut = ctx.zWidthMsg;
        ctx.zWidthMsg = 0;
      }else if( ctx.zSourceMsg ){
        *pzOut = sqlite3_mprintf("integrity check failed: %s", ctx.zSourceMsg);
      }else{
        *pzOut = sqlite3_mprintf("integrity check failed");
      }
      if( !*pzOut ){
        sqlite3_free(ctx.zSourceMsg);
        return SQLITE_NOMEM;
      }
    }else{
      *pzOut = 0;
    }
  }
  sqlite3_free(ctx.zWidthMsg);
  sqlite3_free(ctx.zSourceMsg);

  return SQLITE_OK;
}

static SQLITE_INLINE void verifyNodeKey(
  const ProllyNode *pNode, int i, const u8 **ppK, int *pnK
){
  if( pNode->fixedKeyLen ){
    *ppK = pNode->pKeyData + (size_t)i * (size_t)pNode->fixedKeyLen;
    *pnK = (int)pNode->fixedKeyLen;
  }else{
    prollyBtreeNodeKeyInline(pNode, i, ppK, pnK);
  }
}

static int verifyLeafBsearch(
  const ProllyNode *pNode, int lo, int hi, const u8 *pKey, int nKey, int *pIdx
){
  const u8 *pTk; int nTk;
  while( lo < hi ){
    int mid = lo + ((hi - lo) >> 1);
    verifyNodeKey(pNode, mid, &pTk, &nTk);
    if( prollyKeyCmpFast(pTk, nTk, pKey, nKey) < 0 ) lo = mid + 1;
    else hi = mid;
  }
  verifyNodeKey(pNode, lo, &pTk, &nTk);
  if( prollyKeyCmpFast(pTk, nTk, pKey, nKey)!=0 ) return SQLITE_CORRUPT_INDEX;
  *pIdx = lo;
  return SQLITE_OK;
}

static int verifySortedLeafWalk(
  ProllyCursor *pCur, ProllyMutMap *pMap, const int *aPhys, int nV
){
  int k, rc, res = 0;
  ProllyMutMapEntry *e = &pMap->aEntries[aPhys[0]];
  rc = prollyCursorSeekBlob(pCur, e->pKey, e->nKey, &res);
  if( rc!=SQLITE_OK ) return rc;
  if( res!=0 ) return SQLITE_CORRUPT_INDEX;
  for(k=1; k<nV; k++){
    ProllyCursorLevel *pLev = &pCur->aLevel[pCur->iLevel];
    const ProllyNode *pNode = &pLev->pEntry->node;
    int idx = pLev->idx, nItems = (int)pNode->nItems, nTk, cmp;
    const u8 *pTk;
    e = &pMap->aEntries[aPhys[k]];
    if( idx + 1 < nItems ){
      verifyNodeKey(pNode, idx + 1, &pTk, &nTk);
      cmp = prollyKeyCmpFast(pTk, nTk, e->pKey, e->nKey);
      if( cmp==0 ){ pLev->idx = idx + 1; continue; }
      if( cmp>0 ) return SQLITE_CORRUPT_INDEX;
      verifyNodeKey(pNode, nItems - 1, &pTk, &nTk);
      if( prollyKeyCmpFast(e->pKey, e->nKey, pTk, nTk)<=0 ){
        rc = verifyLeafBsearch(pNode, idx + 2, nItems - 1, e->pKey, e->nKey, &pLev->idx);
        if( rc!=SQLITE_OK ) return rc;
        continue;
      }
    }
    pLev->idx = nItems - 1;
    rc = prollyCursorNext(pCur);
    if( rc!=SQLITE_OK ) return rc;
    if( !prollyCursorIsValid(pCur) ) return SQLITE_CORRUPT_INDEX;
    pLev = &pCur->aLevel[pCur->iLevel];
    pNode = &pLev->pEntry->node;
    nItems = (int)pNode->nItems;
    verifyNodeKey(pNode, 0, &pTk, &nTk);
    cmp = prollyKeyCmpFast(pTk, nTk, e->pKey, e->nKey);
    if( cmp==0 ) continue;
    if( cmp>0 ) return SQLITE_CORRUPT_INDEX;
    verifyNodeKey(pNode, nItems - 1, &pTk, &nTk);
    if( prollyKeyCmpFast(e->pKey, e->nKey, pTk, nTk)<=0 ){
      rc = verifyLeafBsearch(pNode, 1, nItems - 1, e->pKey, e->nKey, &pLev->idx);
      if( rc!=SQLITE_OK ) return rc;
      continue;
    }
    rc = prollyCursorSeekBlob(pCur, e->pKey, e->nKey, &res);
    if( rc!=SQLITE_OK ) return rc;
    if( res!=0 ) return SQLITE_CORRUPT_INDEX;
  }
  return SQLITE_OK;
}

static int verifySingleMutMapEntry(
  ProllyCursor *pCur, ProllyMutMap *pMap, const ProllyHash *pRoot, int phys
){
  ProllyMutMapEntry *e = &pMap->aEntries[phys];
  int res = 0, rc;
  if( !e->bNeedVerify ) return SQLITE_OK;
  rc = prollyCursorSeekBlob(pCur, e->pKey, e->nKey, &res);
  if( rc!=SQLITE_OK ) return rc;
  if( res!=0 ) return SQLITE_CORRUPT_INDEX;
  e->bNeedVerify = 0; pMap->nNeedVerify--;
  if( e->op==PROLLY_EDIT_DELETE ) prollyMutMapNoteInTree(pMap, e, pRoot);
  return SQLITE_OK;
}

static void collectVerifyRange(
  ProllyMutMap *pMap, int iStart, int iEnd, int *aPhys, int *pnV, int *pbSorted
){
  int i, nV = *pnV, bSorted = *pbSorted;
  for(i=iStart; i<iEnd && nV<pMap->nNeedVerify; i++){
    ProllyMutMapEntry *e = &pMap->aEntries[i];
    if( !e->bNeedVerify ) continue;
    if( bSorted && nV>0 ){
      ProllyMutMapEntry *pPrev = &pMap->aEntries[aPhys[nV-1]];
      if( pPrev->keyPrefix>e->keyPrefix || (pPrev->keyPrefix==e->keyPrefix
          && prollyKeyCmpFast(pPrev->pKey, pPrev->nKey, e->pKey, e->nKey)>0) ) bSorted = 0;
    }
    aPhys[nV++] = i;
  }
  *pnV = nV; *pbSorted = bSorted;
}

int prollyVerifyMutMapDeletes(
  BtShared *pBt, const ProllyHash *pRoot, u8 flags, ProllyMutMap *pMap
){
  ProllyCursor cur;
  int rc = SQLITE_OK, i, nV = 0, bSorted = 1, iStart, *aPhys = 0;
  if( !pMap || pMap->nNeedVerify<=0 ) return SQLITE_OK;
  if( prollyHashIsEmpty(pRoot) ) return SQLITE_CORRUPT_INDEX;
  prollyCursorInit(&cur, pBt->pStore, &pBt->cache, pRoot, flags);
  prollyCursorAllowSparse(&cur, 1); cur.bAllowPrefix = 1;
  iStart = (pMap->iFirstDel>=0 && pMap->iFirstDel<pMap->nEntries) ? pMap->iFirstDel : 0;
  if( pMap->nNeedVerify<=MUTMAP_VERIFY_TRACK_MAX ){
    if( !pMap->bRecentDelOverflow && pMap->nRecentDel>0 ){
      for(i=0; rc==SQLITE_OK && i<(int)pMap->nRecentDel && pMap->nNeedVerify>0; i++){
        int phys = pMap->aRecentDel[i];
        if( phys>=0 && phys<pMap->nEntries ) rc = verifySingleMutMapEntry(&cur, pMap, pRoot, phys);
      }
    }
    for(i=iStart; rc==SQLITE_OK && i<pMap->nEntries && pMap->nNeedVerify>0; i++) rc = verifySingleMutMapEntry(&cur, pMap, pRoot, i);
    for(i=0; rc==SQLITE_OK && i<iStart && pMap->nNeedVerify>0; i++) rc = verifySingleMutMapEntry(&cur, pMap, pRoot, i);
    if( rc==SQLITE_OK && pMap->nNeedVerify==0 ){
      pMap->nRecentDel = 0; pMap->bRecentDelOverflow = 0; pMap->iFirstDel = -1;
    }
    prollyCursorClose(&cur);
    return rc;
  }
  aPhys = sqlite3_malloc64((u64)pMap->nNeedVerify * sizeof(int));
  if( !aPhys ){ prollyCursorClose(&cur); return SQLITE_NOMEM; }
  collectVerifyRange(pMap, iStart, pMap->nEntries, aPhys, &nV, &bSorted);
  if( nV<pMap->nNeedVerify && iStart>0 ) collectVerifyRange(pMap, 0, iStart, aPhys, &nV, &bSorted);
  if( nV>0 ){
    if( !bSorted ) rc = prollyMutMapSortSubset(pMap, aPhys, nV);
    if( rc==SQLITE_OK ) rc = verifySortedLeafWalk(&cur, pMap, aPhys, nV);
    if( rc==SQLITE_OK ){
      for(i=0; i<nV; i++){
        ProllyMutMapEntry *e = &pMap->aEntries[aPhys[i]];
        e->bNeedVerify = 0;
        if( e->op==PROLLY_EDIT_DELETE ) prollyMutMapNoteInTree(pMap, e, pRoot);
      }
    }
  }
  if( rc==SQLITE_OK ){
    pMap->nNeedVerify = 0; pMap->nRecentDel = 0; pMap->bRecentDelOverflow = 0; pMap->iFirstDel = -1;
  }
  sqlite3_free(aPhys); prollyCursorClose(&cur);
  return rc;
}
#endif
