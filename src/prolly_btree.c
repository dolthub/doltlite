#ifdef DOLTLITE_PROLLY

#include "prolly_btree_int.h"

void btreeClearCatalogCache(Btree *p){
  sqlite3_free(p->pCatalogCache);
  p->pCatalogCache = 0;
  p->nCatalogCache = 0;
  sqlite3_free(p->pCatalogScratch);
  p->pCatalogScratch = 0;
  p->nCatalogScratchCap = 0;
  p->pCatalogPatchPrev = 0;
  p->pCatalogPatchNext = 0;
  p->nCatalogPatchBuf = 0;
  p->nCatalogPatch = 0;
  memset(&p->catalogCacheHash, 0, sizeof(p->catalogCacheHash));
}

/* Pending edits drain into the tree once they hold this much memory, not
** after a fixed number of rows: every drain builds and hashes the edited
** chunks, which a rolled-back statement throws away and a later drain or
** the commit rebuilds. The entry cap bounds sorting tiny-row maps. */
#define PROLLY_MUTMAP_PENDING_FLUSH_BYTES (64*1024*1024)
#define PROLLY_MUTMAP_MEM_FLUSH_BYTES (512*1024*1024)
#define PROLLY_MUTMAP_PENDING_FLUSH_LIMIT (1<<20)

static i64 mutMapDrainBytes(BtCursor *pCur){
#if defined(SQLITE_TEST) || defined(DOLTLITE_MECH_REPRO)
  const char *zEnv = getenv("DOLTLITE_MUTMAP_DRAIN_BYTES");
  if( zEnv && zEnv[0] ){
    i64 n = atoll(zEnv);
    if( n>0 ) return n;
  }
#endif
  if( pCur && pCur->pBt && pCur->pBt->pStore && !pCur->pBt->pStore->file.pFile ){
    return PROLLY_MUTMAP_MEM_FLUSH_BYTES;
  }
  return PROLLY_MUTMAP_PENDING_FLUSH_BYTES;
}

int mutMapShouldDrain(BtCursor *pCur){
  ProllyMutMap *pMap = pCur ? pCur->pMutMap : 0;
  return pMap && (prollyMutMapBytes(pMap) >= mutMapDrainBytes(pCur)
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

struct TableEntry *btreeFindTableSlow(Btree *p, Pgno iTable){
  struct TableEntry *pTE = catFind(&p->cat, iTable);
  if( iTable < BTREE_FAST_CAT_SLOTS ){
    p->aFastCatIdx[iTable] = pTE ? (i8)(pTE - p->cat.a) : (i8)-1;
  }
  return pTE;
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
  if( iRoot > 0 && iRoot < BTREE_OPEN_CUR_SLOTS ){
    u32 nOpen = pBtree->aOpenCur[iRoot];
    u32 nSelf = (pExcept && pExcept->pBtree==pBtree
                 && pExcept->pgnoRoot==iRoot
                 && pExcept->countedOpenCurRoot==iRoot) ? 1 : 0;
    if( nOpen <= nSelf ){
#ifndef NDEBUG
      for(p=pBt->pCursor; p; p=p->pNext){
        assert( !(p->pBtree==pBtree && p!=pExcept && p->pgnoRoot==iRoot) );
      }
#endif
      return SQLITE_OK;
    }
  }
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

static int prollyBtreeNewDb(Btree *p){
  initDefaultMeta(p);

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

static int prollyBtreeSetCacheSize(Btree *p, int mxPage){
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

static int prollyBtreeSetSpillSize(Btree *p, int mxPage){
  (void)p; (void)mxPage;
  return SQLITE_OK;
}
int sqlite3BtreeSetSpillSize(Btree *p, int mxPage){
  if( !p ) return SQLITE_OK;
  return p->pOps->xSetSpillSize(p, mxPage);
}

static int prollyBtreeSetMmapLimit(Btree *p, sqlite3_int64 szMmap){
  (void)p; (void)szMmap;
  return SQLITE_OK;
}
int sqlite3BtreeSetMmapLimit(Btree *p, sqlite3_int64 szMmap){
  if( !p ) return SQLITE_OK;
  return p->pOps->xSetMmapLimit(p, szMmap);
}

static int prollyBtreeSetPagerFlags(Btree *p, unsigned pgFlags){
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

static int prollyBtreeSetPageSize(Btree *p, int nPagesize, int nReserve, int eFix){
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

static int prollyBtreeGetPageSize(Btree *p){
  return (int)p->pBt->pageSize;
}
int sqlite3BtreeGetPageSize(Btree *p){
  return p->pOps->xGetPageSize(p);
}

static Pgno prollyBtreeMaxPageCount(Btree *p, Pgno mxPage){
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

static Pgno prollyBtreeLastPage(Btree *p){
  return (Pgno)prollyBtreeSyntheticPageCount(p);
}
Pgno sqlite3BtreeLastPage(Btree *p){
  return p->pOps->xLastPage(p);
}

static int prollyBtreeSecureDelete(Btree *p, int newFlag){
  (void)p; (void)newFlag;
  return 0;
}
int sqlite3BtreeSecureDelete(Btree *p, int newFlag){
  if( !p ) return 0;
  return p->pOps->xSecureDelete(p, newFlag);
}

static int prollyBtreeGetRequestedReserve(Btree *p){
  (void)p;
  return 0;
}
int sqlite3BtreeGetRequestedReserve(Btree *p){
  if( !p ) return 0;
  return p->pOps->xGetRequestedReserve(p);
}

static int prollyBtreeGetReserveNoMutex(Btree *p){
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

/* Purely in-memory 160-bit fingerprint of (cat.n, (iTable, root)...) used
** exclusively by btreeCatalogShapeChanged(); never written to storage. */
static void prollyHashCatalogShape(Btree *p, ProllyHash *pOut){
  u64 h0 = 0x9e3779b185ebca87ULL;
  u64 h1 = 0xc2b2ae3d27d4eb4fULL;
  u64 h2 = 0x165667b19e3779f9ULL;
  int n = (p && p->cat.n>0) ? p->cat.n : 0;
  int i;
  u32 tail;

  assert( PROLLY_HASH_SIZE==20 );
  h0 ^= (u64)(u32)n;
  h0 *= 0xc2b2ae3d27d4eb4fULL;
  h1 ^= (u64)(u32)n * 0x9e3779b185ebca87ULL;
  for(i=0; i<n; i++){
    u64 t = (u64)p->cat.a[i].iTable;
    u64 w0, w1;
    u32 w2;
    memcpy(&w0, p->cat.a[i].root.data + 0, 8);
    memcpy(&w1, p->cat.a[i].root.data + 8, 8);
    memcpy(&w2, p->cat.a[i].root.data + 16, 4);
    h0 = (h0 ^ (w0 + t)) * 0x9e3779b185ebca87ULL;
    h0 = (h0 << 27) | (h0 >> 37);
    h1 = (h1 ^ (w1 + (t << 1))) * 0xc2b2ae3d27d4eb4fULL;
    h1 = (h1 << 31) | (h1 >> 33);
    h2 = (h2 ^ ((u64)w2 + h0 + (h1 >> 17))) * 0x165667b19e3779f9ULL;
    h2 = (h2 << 29) | (h2 >> 35);
  }
  h0 ^= h2 >> 33;
  h0 *= 0xff51afd7ed558ccdULL;
  h0 ^= h0 >> 33;
  h1 ^= h0 >> 33;
  h1 *= 0xc4ceb9fe1a85ec53ULL;
  h1 ^= h1 >> 33;
  h2 ^= h1 >> 29;
  h2 *= 0xff51afd7ed558ccdULL;
  h2 ^= h2 >> 33;
  tail = (u32)(h2 ^ (h2 >> 32));
  memcpy(pOut->data + 0, &h0, 8);
  memcpy(pOut->data + 8, &h1, 8);
  memcpy(pOut->data + 16, &tail, 4);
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

static int prollyBtreeSetAutoVacuum(Btree *p, int autoVacuum){
  (void)p; (void)autoVacuum;
  return SQLITE_OK;
}
int sqlite3BtreeSetAutoVacuum(Btree *p, int autoVacuum){
  if( !p ) return SQLITE_OK;
  return p->pOps->xSetAutoVacuum(p, autoVacuum);
}

static int prollyBtreeGetAutoVacuum(Btree *p){
  (void)p;
  return BTREE_AUTOVACUUM_NONE;
}
int sqlite3BtreeGetAutoVacuum(Btree *p){
  if( !p ) return BTREE_AUTOVACUUM_NONE;
  return p->pOps->xGetAutoVacuum(p);
}

static int prollyBtreeIncrVacuum(Btree *p){
  /* No freelist: SQLITE_DONE, like stock auto_vacuum=none. */
  (void)p;
  return SQLITE_DONE;
}
int sqlite3BtreeIncrVacuum(Btree *p){
  if( !p ) return SQLITE_DONE;
  return p->pOps->xIncrVacuum(p);
}

static const char *prollyBtreeGetFilename(Btree *p){
  return chunkStoreFilename(p->pBt->pStore);
}
const char *sqlite3BtreeGetFilename(Btree *p){
  if( !p ) return "";
  return p->pOps->xGetFilename(p);
}

static const char *prollyBtreeGetJournalname(Btree *p){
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

static int prollyBtreeIsReadonly(Btree *p){
  return p->isDetached || (p->pBt->btsFlags & BTS_READ_ONLY) ? 1 : 0;
}
int sqlite3BtreeIsReadonly(Btree *p){
  if( !p ) return 0;
  return p->pOps->xIsReadonly(p);
}


static int prollyBtreeTxnState(Btree *p){
  return (int)p->inTrans;
}
SQLITE_NOINLINE int sqlite3BtreeTxnState(Btree *p){
  if( p==0 ) return TRANS_NONE;
  return p->pOps->xTxnState(p);
}

static int prepareBtreeWriteSavepoints(Btree *p){
  int rc = syncBtreeSavepoints(p);
  if( rc==SQLITE_OK ) rc = ensureStatementSavepointsCaptured(p);
  return rc;
}

static int prollyBtreeCreateTable(Btree *p, Pgno *piTable, int flags){
  struct TableEntry *pTE;
  Pgno iTable;
  int rc;

  assert( p!=0 && piTable!=0 );
  if( p->inTrans!=TRANS_WRITE ){
    return SQLITE_ERROR;
  }
  p->bTxnWrote = 1;
  PROLLY_ASSERT_GRAPH_LOCKED(p->pBt);

  rc = prepareBtreeWriteSavepoints(p);
  if( rc!=SQLITE_OK ) return rc;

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

static int prollyBtreeDropTable(Btree *p, int iTable, int *piMoved){
  BtShared *pBt = p->pBt;
  int rc;

  if( p->inTrans!=TRANS_WRITE ){
    return SQLITE_ERROR;
  }
  p->bTxnWrote = 1;

  rc = prepareBtreeWriteSavepoints(p);
  if( rc!=SQLITE_OK ) return rc;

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

static int prollyBtreeClearTable(Btree *p, int iTable, i64 *pnChange){
  BtShared *pBt = p->pBt;
  struct TableEntry *pTE;
  int rc;

  if( p->inTrans!=TRANS_WRITE ){
    return SQLITE_ERROR;
  }
  p->bTxnWrote = 1;

  rc = prepareBtreeWriteSavepoints(p);
  if( rc!=SQLITE_OK ) return rc;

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
      tableEntryFreePending(pTE);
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

static int prollyBtCursorClearTableOfCursor(BtCursor *pCur){
  if( pCur->eState==CURSOR_FAULT && pCur->bCatalogGone ){
    return doltliteBtreeCursorFaultCode(pCur);
  }
  return sqlite3BtreeClearTable(pCur->pBtree, (int)pCur->pgnoRoot, 0);
}
int sqlite3BtreeClearTableOfCursor(BtCursor *pCur){
  if( !pCur ) return SQLITE_OK;
  return pCur->pCurOps->xClearTableOfCursor(pCur);
}

static void prollyBtreeGetMeta(Btree *p, int idx, u32 *pValue){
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

static int prollyBtreeUpdateMeta(Btree *p, int idx, u32 value){
  int rc;
  if( p->inTrans!=TRANS_WRITE ){
    return SQLITE_ERROR;
  }
  p->bTxnWrote = 1;
  if( idx<1 || idx>=SQLITE_N_BTREE_META ){
    return SQLITE_ERROR;
  }

  /* Meta write is a write; push lazy savepoints so ROLLBACK TO restores. */
  rc = prepareBtreeWriteSavepoints(p);
  if( rc!=SQLITE_OK ) return rc;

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

static void *prollyBtreeSchema(Btree *p, int nBytes, void (*xFree)(void*)){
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

static int prollyBtreeSchemaLocked(Btree *p){
  (void)p;
  return 0;
}
int sqlite3BtreeSchemaLocked(Btree *p){
  if( !p ) return 0;
  return p->pOps->xSchemaLocked(p);
}

static int prollyBtreeLockTable(Btree *p, int iTab, u8 isWriteLock){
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
         offsetof(BtCursor, cachedCatIdx) - offsetof(BtCursor, pMutMap));
  p->cachedCatIdx = -1;
  p->pCurOps = &prollyCursorOps;
}

static int prollyBtreeCursor(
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
    if( pTE->tableRootKnown ){
      pCur->isTableRoot = pTE->isTableRoot ? 1 : 0;
    }else{
      int rcRoot = SQLITE_OK;
      pCur->isTableRoot = tableEntryIsTableRoot(p, pTE, &rcRoot) ? 1 : 0;
      if( rcRoot!=SQLITE_OK ) return rcRoot;
    }
  }

  pCur->pBtree = p;
  pCur->pBt = pBt;

  if( wrFlag & BTREE_WRCSR ){
    pCur->curFlags = BTCF_WriteFlag;
    pCur->nWriteStep = 0;
    pCur->nWriteFullLoad = 0;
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

  pCur->cachedCatIdx = (int)(pTE - p->cat.a);
  pCur->pNext = pBt->pCursor;
  pBt->pCursor = pCur;
  if( iTable > 0 && iTable < BTREE_OPEN_CUR_SLOTS ){
    p->aOpenCur[iTable]++;
    pCur->countedOpenCurRoot = iTable;
  }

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

static int prollyBtCursorCloseCursor(BtCursor *pCur){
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
    struct TableEntry *pTE = cursorTableEntry(pCur);
    if( pTE ){
      pTE->pendingFlushSeekEdits |= pCur->flushSeekEdits;
    }
  }
  pCur->pMutMap = 0;

  if( pCur->pCur.aLevel[0].pEntry ){
    prollyCursorClose(&pCur->pCur);
  }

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

  if( pBt->pCursor==pCur ){
    pBt->pCursor = pCur->pNext;
  }else{
    for(pp=&pBt->pCursor; *pp; pp=&(*pp)->pNext){
      if( *pp==pCur ){
        *pp = pCur->pNext;
        break;
      }
    }
  }

  if( pCur->countedOpenCurRoot ){
    assert( pCur->pBtree && pCur->countedOpenCurRoot < BTREE_OPEN_CUR_SLOTS );
    assert( pCur->pBtree->aOpenCur[pCur->countedOpenCurRoot] > 0 );
    pCur->pBtree->aOpenCur[pCur->countedOpenCurRoot]--;
    pCur->countedOpenCurRoot = 0;
  }
  pCur->cachedCatIdx = -1;
  if( pCur->cachedTabValid ){
    pCur->cachedTabValid = 0;
    pCur->pCachedTab = 0;
    pCur->pCachedSchema = 0;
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

static int prollyBtCursorCursorHasMoved(BtCursor *pCur){
  return (pCur->eState!=CURSOR_VALID);
}
/* -1 abort, 1 reseek, 0 ok. Orig incrblob never moves. */
int sqlite3BtreeIncrblobCursorReseek(BtCursor *pCur){
  if( pCur->pCurOps!=&prollyCursorOps ) return 0;
  if( pCur->eState==CURSOR_VALID ){
    struct TableEntry *pTE = cursorTableEntry(pCur);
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
  const u8 *pState;
  assert( offsetof(BtCursor, eState)==0 );
  assert( CURSOR_VALID==0 );
  if( !pCur ) return 0;
  pState = pCur->pOrigCursor ? (const u8*)pCur->pOrigCursor : &pCur->eState;
  return *pState!=CURSOR_VALID;
}

static int prollyBtCursorCursorRestore(BtCursor *pCur, int *pDifferentRow){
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
static int prollyBtreeClosesWithCursor(Btree *p, BtCursor *pCur){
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


static void prollyBtreeEnter(Btree *p){ (void)p; }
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

static void prollyBtreeLeave(Btree *p){ (void)p; }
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

static struct Pager *prollyBtreePager(Btree *p){
  return (struct Pager*)(p->pBt->pPagerShim);
}
struct Pager *sqlite3BtreePager(Btree *p){
  if( !p ) return 0;
  return p->pOps->xPager(p);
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

typedef struct CatNameSlab CatNameSlab;
struct CatNameSlab { CatNameSlab *pNext, *pPrev; char *pEnd; int nRef; };
static CatNameSlab *gCatNameSlabs = 0;
static int gCatNameSlabCount = 0;

void *catNameSlabAlloc(u64 nBytes, char **ppBase, char **ppEnd){
  CatNameSlab *p = (CatNameSlab*)sqlite3_malloc64(sizeof(CatNameSlab) + nBytes);
  if( !p ) return 0;
  p->pNext = p->pPrev = 0; p->nRef = 0;
  *ppBase = (char*)(p + 1); *ppEnd = p->pEnd = (char*)(p + 1) + nBytes;
  return p;
}

void catNameSlabFinish(void *pRaw, int nRef){
  CatNameSlab *p = (CatNameSlab*)pRaw;
  sqlite3_mutex *pMtx;
  if( !p ) return;
  if( nRef<=0 ){ sqlite3_free(p); return; }
  p->nRef = nRef;
  pMtx = sqlite3MutexAlloc(SQLITE_MUTEX_STATIC_APP2);
  sqlite3_mutex_enter(pMtx);
  p->pPrev = 0; p->pNext = gCatNameSlabs;
  if( gCatNameSlabs ) gCatNameSlabs->pPrev = p;
  gCatNameSlabs = p; AtomicStore(&gCatNameSlabCount, gCatNameSlabCount + 1);
  sqlite3_mutex_leave(pMtx);
}

void catFreeEntryNames(struct TableEntry *a, int n){
  int k, nHeap = 0; sqlite3_mutex *pMtx; CatNameSlab *pHint = 0, *pToFree = 0;
  if( !a || n<=0 ) return;
  if( AtomicLoad(&gCatNameSlabCount)==0 ){
    for(k=0; k<n; k++){ sqlite3_free(a[k].zName); a[k].zName = 0; }
    return;
  }
  pMtx = sqlite3MutexAlloc(SQLITE_MUTEX_STATIC_APP2);
  sqlite3_mutex_enter(pMtx);
  for(k=0; k<n; k++){
    char *z = a[k].zName;
    CatNameSlab *p = (pHint && z>=(char*)(pHint+1) && z<pHint->pEnd) ? pHint : 0;
    if( !z ) continue;
    if( !p ){ for(p=gCatNameSlabs; p && !(z>=(char*)(p+1) && z<p->pEnd); p=p->pNext){} if( p ) pHint = p; }
    if( p ){
      a[k].zName = 0;
      if( --p->nRef==0 ){
        if( pHint==p ) pHint = 0;
        if( p->pPrev ) p->pPrev->pNext = p->pNext; else gCatNameSlabs = p->pNext;
        if( p->pNext ) p->pNext->pPrev = p->pPrev;
        AtomicStore(&gCatNameSlabCount, gCatNameSlabCount - 1);
        p->pNext = pToFree; pToFree = p;
      }
    }else{ nHeap++; }
  }
  sqlite3_mutex_leave(pMtx);
  while( pToFree ){ CatNameSlab *nx = pToFree->pNext; sqlite3_free(pToFree); pToFree = nx; }
  for(k=0; nHeap>0 && k<n; k++){ if( a[k].zName ){ sqlite3_free(a[k].zName); a[k].zName = 0; } }
}

static void btreeResetCatalogInPlace(Btree *p){
  int k;
  if( !p || p->inTrans!=TRANS_NONE ) return;
  btreeDetachCatalogCursors(p);
  catFreeEntryNames(p->cat.a, p->cat.n);
  for(k=0; k<p->cat.n; k++){
    tableEntryFreePending(&p->cat.a[k]);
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
  memset(p->aFastCatIdx, -1, sizeof(p->aFastCatIdx));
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
#endif
