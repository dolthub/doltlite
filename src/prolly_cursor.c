
#ifdef DOLTLITE_PROLLY

#include "prolly_cursor.h"
#include <string.h>
#include <assert.h>
#include <limits.h>

static void cursorTagLoadedEntry(ProllyCursor *cur, ProllyCacheEntry *pEntry){
  pEntry->bAllowPrefix = cur->bAllowPrefix;
  if( cur->bLargeScan ){
    pEntry->bScanOnly |= PROLLY_CACHE_SCAN_ONLY;
  }else{
    pEntry->bScanOnly &= (u8)~PROLLY_CACHE_SCAN_ONLY;
    prollyCacheNotePointRead(cur->pCache, pEntry);
  }
  if( cur->bDropScan ) pEntry->bScanOnly |= PROLLY_CACHE_SCAN_DROP;
  if( cur->bWriteScan ) pEntry->bScanOnly |= PROLLY_CACHE_SCAN_KEEP;
}

/* SQLITE_NOTFOUND when the store cannot lend the chunk in place. */
static int loadBorrowedNode(ChunkStore *pStore, ProllyCache *pCache,
                            const ProllyHash *pHash, ProllyCacheEntry **ppEntry){
  const u8 *pData = 0;
  int nData = 0;
  void *pSeg = 0;
  int rc;
  assert( PROLLY_NODE_BUFFER_SLOP<=CHUNK_STORE_BORROW_PAD );
  rc = chunkStoreBorrow(pStore, pHash, &pData, &nData, &pSeg);
  if( rc!=SQLITE_OK ) return rc;
  *ppEntry = prollyCachePutBorrowed(pCache, pHash, pData, nData, pSeg, &rc);
  return *ppEntry ? SQLITE_OK : rc;
}

int prollyLoadNode(ChunkStore *pStore, ProllyCache *pCache,
                   const ProllyHash *pHash, ProllyCacheEntry **ppEntry){
  ProllyCacheEntry *pEntry;
  u8 *pData = 0;
  int nData = 0;
  int rc;

  *ppEntry = 0;
  pEntry = prollyCacheGet(pCache, pHash);
  if( !pEntry ){
    rc = loadBorrowedNode(pStore, pCache, pHash, ppEntry);
    if( rc!=SQLITE_NOTFOUND ) return rc;
    rc = chunkStoreGet(pStore, pHash, &pData, &nData);
    if( rc!=SQLITE_OK ) return rc;
    pEntry = prollyCachePutOwned(pCache, pHash, pData, nData, &rc);
    if( !pEntry ) return rc;
  }
  *ppEntry = pEntry;
  return SQLITE_OK;
}

static ProllyCacheEntry *cursorCachedNode(
  ProllyCursor *cur, const ProllyHash *pHash
){
  ProllyCacheEntry *pEntry = cur->bAllowPrefix
      ? prollyCacheGetPrefix(cur->pCache, pHash, cur->bLargeScan)
      : cur->bLargeScan ? prollyCacheGetForScan(cur->pCache, pHash)
                        : prollyCacheGet(cur->pCache, pHash);
  if( pEntry && !cur->bLargeScan ) prollyCacheNotePointRead(cur->pCache, pEntry);
  if( pEntry && cur->bAllowPrefix ) pEntry->bAllowPrefix = 1;
  if( pEntry && cur->bWriteScan ) pEntry->bScanOnly |= PROLLY_CACHE_SCAN_KEEP;
  return pEntry;
}

static int cacheReadAheadHasNode(void *pCtx, const ProllyHash *pHash){
  ProllyCursor *cur = (ProllyCursor*)pCtx;
  ProllyCache *pCache = cur->pCache;
  ProllyCacheEntry *pEntry = cursorCachedNode(cur, pHash);
  if( !pEntry ) return 0;
  prollyCacheRelease(pCache, pEntry);
  return 1;
}

static int cacheReadAheadNode(
  void *pCtx, const ProllyHash *pHash, const u8 *pData, int nData
){
  ProllyCursor *cur = (ProllyCursor*)pCtx;
  ProllyCache *pCache = cur->pCache;
  ProllyCacheEntry *pEntry;
  u8 *pCopy;
  int rc = SQLITE_OK;
  if( nData<0 ) return SQLITE_CORRUPT;
  if( nData>INT_MAX-PROLLY_NODE_BUFFER_SLOP ) return SQLITE_TOOBIG;
  pCopy = sqlite3_malloc64((u64)nData + PROLLY_NODE_BUFFER_SLOP);
  if( !pCopy ) return SQLITE_NOMEM;
  if( nData>0 ) memcpy(pCopy, pData, nData);
  pEntry = prollyCachePutOwned(pCache, pHash, pCopy, nData, &rc);
  if( pEntry ){
    cursorTagLoadedEntry(cur, pEntry);
    pEntry->bReadAheadUnused = 1;
    prollyCacheRelease(pCache, pEntry);
  }
  return rc;
}

static void readAheadLeaves(ProllyCursor *cur){
  ProllyNode *pParent;
  int first;
  int nHash;
  ProllyHash aHash[CHUNK_READ_AHEAD_MAX];
  int i;

  if( !cur->pStore->file.pFile ) return;
  pParent = &cur->aLevel[cur->iLevel-1].pEntry->node;
  first = cur->aLevel[cur->iLevel-1].idx;
  nHash = MIN(CHUNK_READ_AHEAD_MAX, pParent->nItems-first);
  if( nHash<2 || cur->pCache->nMaxByte<2*CHUNK_READ_BATCH_BYTES ) return;
  for(i=0; i<nHash; i++) prollyNodeChildHash(pParent, first+i, &aHash[i]);
  prollyStatAdd(cur->pCache->pStats, nReadAhead, nHash);
  sqlite3BeginBenignMalloc();
  /* A speculative failure must wait until the cursor requests that chunk. */
  (void)chunkStoreReadAhead(cur->pStore, aHash, nHash,
                           cacheReadAheadHasNode, cacheReadAheadNode, cur);
  sqlite3EndBenignMalloc();
}

static int prollyLoadNodeMaybeSparse(
  ProllyCursor *cur,
  const ProllyHash *pHash,
  ProllyCacheEntry **ppEntry
){
  ProllyCacheEntry *pEntry;
  u8 *pData = 0;
  int nData = 0;
  int nDataPhys = 0;
  int rc;

  *ppEntry = 0;
  pEntry = cursorCachedNode(cur, pHash);
  if( pEntry ){
    *ppEntry = pEntry;
    return SQLITE_OK;
  }

  if( cur->pStore->file.pFile && cur->nAdvance>=2 && cur->iLevel>0
   && cur->aLevel[cur->iLevel-1].pEntry->node.level==1 ){
    readAheadLeaves(cur);
    pEntry = cursorCachedNode(cur, pHash);
    if( pEntry ){
      *ppEntry = pEntry;
      return SQLITE_OK;
    }
  }
  rc = loadBorrowedNode(cur->pStore, cur->pCache, pHash, &pEntry);
  if( rc==SQLITE_OK ){
    cursorTagLoadedEntry(cur, pEntry);
    *ppEntry = pEntry;
    return SQLITE_OK;
  }
  if( rc!=SQLITE_NOTFOUND ) return rc;
  if( cur->bAllowSparse ){
    rc = chunkStoreGetSparse(cur->pStore, pHash, &pData, &nData, &nDataPhys);
  }else{
    rc = chunkStoreGet(cur->pStore, pHash, &pData, &nData);
    nDataPhys = nData;
  }
  if( rc!=SQLITE_OK ) return rc;
  if( nDataPhys==nData ){
    pEntry = prollyCachePutOwned(cur->pCache, pHash, pData, nData, &rc);
  }else{
    pEntry = prollyCachePutTransientOwned(pHash, pData, nData, nDataPhys, &rc);
  }
  if( !pEntry ) return rc;
  cursorTagLoadedEntry(cur, pEntry);
  *ppEntry = pEntry;
  return SQLITE_OK;
}

static int prollySubtreeCountRec(ChunkStore *pStore, ProllyCache *pCache,
                                 const ProllyHash *pHash, int depth,
                                 int expectedLevel, int expectedKeyType,
                                 u64 *pCount){
  ProllyCacheEntry *pEntry = 0;
  ProllyNode *pNode;
  int keyType;
  int rc;
  int i;
  u64 sum = 0;

  if( depth>=PROLLY_CURSOR_MAX_DEPTH ) return SQLITE_CORRUPT;

  rc = prollyLoadNode(pStore, pCache, pHash, &pEntry);
  if( rc!=SQLITE_OK ) return rc;

  pNode = &pEntry->node;
  keyType = pNode->flags & (PROLLY_NODE_INTKEY | PROLLY_NODE_BLOBKEY);
  if( (expectedLevel>=0 && (int)pNode->level!=expectedLevel)
   || (expectedKeyType>=0 && keyType!=expectedKeyType) ){
    prollyCacheRelease(pCache, pEntry);
    return SQLITE_CORRUPT;
  }

  if( pNode->level==0 ){
    sum = (u64)pNode->nItems;
  }else if( prollyNodeHasSubtreeCounts(pNode) ){
    for( i=0; i<(int)pNode->nItems; i++ ){
      sum += prollyNodeChildSubtreeCount(pNode, i);
    }
  }else{
    for( i=0; i<(int)pNode->nItems; i++ ){
      ProllyHash childHash;
      u64 childCount = 0;
      prollyNodeChildHash(pNode, i, &childHash);
      rc = prollySubtreeCountRec(pStore, pCache, &childHash, depth+1,
                                 (int)pNode->level - 1, keyType, &childCount);
      if( rc!=SQLITE_OK ){
        prollyCacheRelease(pCache, pEntry);
        return rc;
      }
      sum += childCount;
    }
  }

  prollyCacheRelease(pCache, pEntry);
  *pCount = sum;
  return SQLITE_OK;
}

int prollySubtreeCount(ChunkStore *pStore, ProllyCache *pCache,
                       const ProllyHash *pHash, u64 *pCount){
  return prollySubtreeCountRec(pStore, pCache, pHash, 0, -1, -1, pCount);
}

static int loadNode(ProllyCursor *cur, const ProllyHash *hash,
                    ProllyCacheEntry **ppEntry){
  ProllyHash *aHash;
  ProllyNode *pNode;
  int rc;
  int i;

  rc = prollyLoadNodeMaybeSparse(cur, hash, ppEntry);
  if( rc!=SQLITE_OK ) return rc;
  pNode = &(*ppEntry)->node;
  if( (pNode->flags & (PROLLY_NODE_INTKEY | PROLLY_NODE_BLOBKEY))
      != (cur->flags & (PROLLY_NODE_INTKEY | PROLLY_NODE_BLOBKEY)) ){
    prollyCacheRelease(cur->pCache, *ppEntry);
    *ppEntry = 0;
    return SQLITE_CORRUPT;
  }
  if( pNode->level==0 || !cur->pStore->pChunkSource ) return SQLITE_OK;

  aHash = (ProllyHash*)sqlite3_malloc64(
      (sqlite3_uint64)pNode->nItems * sizeof(ProllyHash));
  if( !aHash ){
    prollyCacheRelease(cur->pCache, *ppEntry);
    *ppEntry = 0;
    return SQLITE_NOMEM;
  }
  for(i=0; i<(int)pNode->nItems; i++){
    prollyNodeChildHash(pNode, i, &aHash[i]);
  }
  rc = chunkStoreSourcePrefetchMany(cur->pStore, aHash, pNode->nItems);
  sqlite3_free(aHash);
  if( rc!=SQLITE_OK ){
    prollyCacheRelease(cur->pCache, *ppEntry);
    *ppEntry = 0;
  }
  return rc;
}

static SQLITE_INLINE int initCursorAtRoot(ProllyCursor *cur, ProllyCacheEntry **ppRoot){
  ProllyCacheEntry *pRoot = 0;
  int rc;

  prollyCursorReleaseAll(cur);

  if( prollyHashIsEmpty(&cur->root) ){
    cur->eState = PROLLY_CURSOR_EOF;
    if( ppRoot ) *ppRoot = 0;
    return SQLITE_OK;
  }

  rc = loadNode(cur, &cur->root, &pRoot);
  if( rc!=SQLITE_OK ) return rc;

  cur->iLevel = 0;
  cur->aLevel[0].pEntry = pRoot;
  cur->aLevel[0].idx = 0;
  cur->aLevel[1].pEntry = 0;
  if( ppRoot ) *ppRoot = pRoot;
  return SQLITE_OK;
}

static int descendToChild(ProllyCursor *cur, int childSlot,
                          int childIdx, ProllyCacheEntry **ppChild){
  ProllyCacheEntry *pParent = cur->aLevel[cur->iLevel].pEntry;
  ProllyHash childHash;
  ProllyCacheEntry *pChild = 0;
  int rc;

  assert( pParent->node.level>0 );
  assert( childSlot>=0 && childSlot<(int)pParent->node.nItems );
  assert( prollyNodeOffset(pParent->node.pValOff, childSlot)
          == (u32)childSlot * PROLLY_HASH_SIZE );

  if( cur->iLevel+1>=PROLLY_CURSOR_MAX_DEPTH ){
    prollyCursorReleaseAll(cur);
    return SQLITE_CORRUPT;
  }

  if( !cur->pStore->pChunkSource ){
    pChild = prollyCacheGetChild(cur->pCache, pParent, childSlot,
                                 cur->bLargeScan, cur->bAllowPrefix);
    if( pChild ){
      if( !cur->bLargeScan && pChild->node.level>0 && !pChild->bPointInternal ){
        prollyCacheNotePointRead(cur->pCache, pChild);
      }
      if( cur->bAllowPrefix ) pChild->bAllowPrefix = 1;
      if( cur->bWriteScan ) pChild->bScanOnly |= PROLLY_CACHE_SCAN_KEEP;
      cur->iLevel++;
      cur->aLevel[cur->iLevel].pEntry = pChild;
      cur->aLevel[cur->iLevel].idx = childIdx;
      if( cur->iLevel+1 < PROLLY_CURSOR_MAX_DEPTH ){
        cur->aLevel[cur->iLevel+1].pEntry = 0;
      }
      if( ppChild ) *ppChild = pChild;
      return SQLITE_OK;
    }
  }

  memcpy(childHash.data,
         pParent->node.pValData + (size_t)childSlot * PROLLY_HASH_SIZE,
         PROLLY_HASH_SIZE);
  cur->iLevel++;
  cur->aLevel[cur->iLevel].pEntry = 0;

  rc = loadNode(cur, &childHash, &pChild);
  if( rc!=SQLITE_OK ){
    prollyCursorReleaseAll(cur);
    return rc;
  }
  if( pChild->node.level!=pParent->node.level-1 ){
    prollyCacheRelease(cur->pCache, pChild);
    prollyCursorReleaseAll(cur);
    return SQLITE_CORRUPT;
  }
  if( !cur->pStore->pChunkSource ){
    prollyCacheSetChild(cur->pCache, pParent, childSlot, pChild);
  }

  cur->aLevel[cur->iLevel].pEntry = pChild;
  cur->aLevel[cur->iLevel].idx = childIdx;
  if( cur->iLevel+1 < PROLLY_CURSOR_MAX_DEPTH ){
    cur->aLevel[cur->iLevel+1].pEntry = 0;
  }
  if( ppChild ) *ppChild = pChild;
  return SQLITE_OK;
}

static int descendToExtremeLeaf(ProllyCursor *cur, int bRight){
  int rc;
  while( cur->aLevel[cur->iLevel].pEntry->node.level>0 ){
    ProllyCacheEntry *pChild = 0;
    int idx = cur->aLevel[cur->iLevel].idx;

    rc = descendToChild(cur, idx, 0, &pChild);
    if( rc!=SQLITE_OK ) return rc;
    /* A child with no items is corrupt (empty allowed only at level 0). Else
    ** bRight sets idx to -1 and Next/Prev mark VALID over a node with no keys. */
    if( pChild->node.nItems==0 ){
      /* Next/Prev propagate the error without clearing eState; drop the descent
      ** and mark the cursor unusable so accessors cannot read the empty child. */
      prollyCursorReleaseAll(cur);
      return SQLITE_CORRUPT;
    }
    cur->aLevel[cur->iLevel].idx = bRight ? pChild->node.nItems - 1 : 0;
  }
  return SQLITE_OK;
}

static int finalizeExtremeCursor(ProllyCursor *cur, int *pRes){
  ProllyCacheEntry *pLeaf = cur->aLevel[cur->iLevel].pEntry;

  if( pLeaf->node.nItems==0 ){
    cur->eState = PROLLY_CURSOR_EOF;
    *pRes = 1;
    return SQLITE_OK;
  }

  cur->eState = PROLLY_CURSOR_VALID;
  *pRes = 0;
  return SQLITE_OK;
}

static int childIndexForSearchResult(int idx, int searchRes, int nItems){
  if( searchRes>0 && idx<nItems-1 ){
    idx++;
  }
  return idx;
}

static SQLITE_INLINE int finalizeSeekOnLeaf(ProllyCursor *cur, ProllyCacheEntry *pLeaf,
                              int leafIdx, int leafRes, int *pRes){
  int rc;

  cur->aLevel[cur->iLevel].idx = leafIdx;

  if( leafRes==0 ){
    cur->eState = PROLLY_CURSOR_VALID;
    *pRes = 0;
  }else if( leafIdx>=pLeaf->node.nItems ){
    cur->aLevel[cur->iLevel].idx = pLeaf->node.nItems - 1;
    cur->eState = PROLLY_CURSOR_VALID;
    rc = prollyCursorNext(cur);
    if( rc!=SQLITE_OK ) return rc;
    if( cur->eState==PROLLY_CURSOR_EOF ){
      rc = prollyCursorLast(cur, &(int){0});
      if( rc!=SQLITE_OK ) return rc;
      *pRes = -1;
    }else{
      *pRes = 1;
    }
  }else{
    cur->eState = PROLLY_CURSOR_VALID;
    *pRes = leafRes<0 ? 1 : -1;
  }

  return SQLITE_OK;
}

void prollyCursorInit(ProllyCursor *cur, ChunkStore *pStore,
                      ProllyCache *pCache, const ProllyHash *pRoot, u8 flags){
  cur->pStore = pStore;
  cur->pCache = pCache;
  memcpy(&cur->root, pRoot, sizeof(ProllyHash));
  cur->flags = flags;
  cur->bAllowSparse = 0;
  cur->bAllowPrefix = 0;
  cur->nAdvance = 0;
  cur->bLargeScan = 0;
  cur->bDropScan = 0;
  cur->bScanFromStart = 0;
  cur->bWriteScan = 0;
  cur->nFarSeek = 0;
  cur->iLevel = 0;
  cur->aLevel[0].pEntry = 0;
  cur->aLevel[0].idx = 0;
  cur->eState = PROLLY_CURSOR_INVALID;
}

void prollyCursorAllowSparse(ProllyCursor *cur, int bAllowSparse){
  cur->bAllowSparse = bAllowSparse ? 1 : 0;
}

int prollyCursorFirst(ProllyCursor *cur, int *pRes){
  int rc;
  rc = initCursorAtRoot(cur, 0);
  if( rc!=SQLITE_OK ) return rc;
  if( cur->eState==PROLLY_CURSOR_EOF ){
    *pRes = 1;
    return SQLITE_OK;
  }

  cur->bScanFromStart = 1;
  rc = descendToExtremeLeaf(cur, 0);
  if( rc!=SQLITE_OK ) return rc;
  return finalizeExtremeCursor(cur, pRes);
}

int prollyCursorLast(ProllyCursor *cur, int *pRes){
  int rc;
  ProllyCacheEntry *pRoot = 0;
  rc = initCursorAtRoot(cur, &pRoot);
  if( rc!=SQLITE_OK ) return rc;
  if( cur->eState==PROLLY_CURSOR_EOF ){
    *pRes = 1;
    return SQLITE_OK;
  }
  if( pRoot->node.nItems==0 ){
    cur->eState = PROLLY_CURSOR_EOF;
    *pRes = 1;
    return SQLITE_OK;
  }

  cur->iLevel = 0;
  cur->aLevel[0].idx = pRoot->node.nItems - 1;

  rc = descendToExtremeLeaf(cur, 1);
  if( rc!=SQLITE_OK ) return rc;
  return finalizeExtremeCursor(cur, pRes);
}

int prollyCursorNext(ProllyCursor *cur){
  int rc;
  ProllyCacheEntry *pLeaf;
  int level;
  ProllyCacheEntry *pNode;

  assert( cur!=0 );
  assert( cur->eState==PROLLY_CURSOR_VALID );
  assert( cur->iLevel>=0 && cur->iLevel<PROLLY_CURSOR_MAX_DEPTH );

  pLeaf = cur->aLevel[cur->iLevel].pEntry;
  assert( pLeaf!=0 );
  assert( cur->aLevel[cur->iLevel].idx>=0
       && cur->aLevel[cur->iLevel].idx<(int)pLeaf->node.nItems );
  if( cur->aLevel[cur->iLevel].idx < pLeaf->node.nItems - 1 ){
    cur->aLevel[cur->iLevel].idx++;
    return SQLITE_OK;
  }

  level = cur->iLevel;
  if( cur->nAdvance<2 ){
    cur->nAdvance++;
    if( cur->nAdvance==2 && cur->bScanFromStart ){
      ProllyNode *pRoot = &cur->aLevel[0].pEntry->node;
      if( pRoot->level>0 && prollyNodeHasSubtreeCounts(pRoot) ){
        double nRow = 0;
        int i;
        for(i=0; i<pRoot->nItems; i++){
          nRow += (double)prollyNodeChildSubtreeCount(pRoot, i);
        }
        cur->bLargeScan = nRow*pLeaf->node.nData
            > (double)cur->pCache->nMaxByte*pLeaf->node.nItems;
        if( cur->bLargeScan ){
          i64 nCompact = prollyCacheCompactBytes(&pLeaf->node);
          double nPerRow = (double)nCompact/pLeaf->node.nItems;
          ProllyNode *pParent = &cur->aLevel[level-1].pEntry->node;
          if( nCompact>0 && prollyNodeHasSubtreeCounts(pParent) ){
            double nParentRow = 0;
            for(i=0; i<pParent->nItems; i++){
              nParentRow += (double)prollyNodeChildSubtreeCount(pParent, i);
            }
            if( nParentRow>0 ){
              nPerRow = (double)(nCompact-sizeof(ProllyCacheEntry))
                      /pLeaf->node.nItems
                      + (double)sizeof(ProllyCacheEntry)*pParent->nItems/nParentRow;
            }
          }
          cur->bDropScan = nCompact>0
              && nRow*nPerRow>(double)cur->pCache->nMaxByte;
        }
      }
    }
  }
  while( level>0 ){
    if( cur->bLargeScan ){
      prollyCacheReleaseScan(cur->pCache, cur->aLevel[level].pEntry);
    }else{
      prollyCacheRelease(cur->pCache, cur->aLevel[level].pEntry);
    }
    cur->aLevel[level].pEntry = 0;
    level--;

    pNode = cur->aLevel[level].pEntry;
    if( cur->aLevel[level].idx < pNode->node.nItems - 1 ){
      cur->aLevel[level].idx++;
      cur->iLevel = level;
      rc = descendToExtremeLeaf(cur, 0);
      if( rc!=SQLITE_OK ) return rc;
      cur->eState = PROLLY_CURSOR_VALID;
      return SQLITE_OK;
    }
  }

  cur->iLevel = 0;
  cur->eState = PROLLY_CURSOR_EOF;
  return SQLITE_OK;
}

int prollyCursorPrev(ProllyCursor *cur){
  int rc;
  int level;

  if( cur->eState==PROLLY_CURSOR_EOF ){
    int res = 0;
    return prollyCursorLast(cur, &res);
  }
  if( cur->eState!=PROLLY_CURSOR_VALID ) return SQLITE_OK;

  if( cur->aLevel[cur->iLevel].idx > 0 ){
    cur->aLevel[cur->iLevel].idx--;
    return SQLITE_OK;
  }

  level = cur->iLevel;
  cur->nAdvance = 0;
  cur->bLargeScan = 0;
  cur->bDropScan = 0;
  cur->bScanFromStart = 0;
  while( level>0 ){
    prollyCacheRelease(cur->pCache, cur->aLevel[level].pEntry);
    cur->aLevel[level].pEntry = 0;
    level--;

    if( cur->aLevel[level].idx > 0 ){
      cur->aLevel[level].idx--;
      cur->iLevel = level;
      rc = descendToExtremeLeaf(cur, 1);
      if( rc!=SQLITE_OK ) return rc;
      cur->eState = PROLLY_CURSOR_VALID;
      return SQLITE_OK;
    }
  }

  cur->iLevel = 0;
  cur->eState = PROLLY_CURSOR_INVALID;
  return SQLITE_OK;
}

#define PROLLY_CURSOR_FAR_SEEKS 3

static ProllyCacheEntry *cursorCurrentLeaf(ProllyCursor *cur){
  if( cur->eState!=PROLLY_CURSOR_VALID
   || !cur->aLevel[0].pEntry
   || memcmp(cur->root.data, cur->aLevel[0].pEntry->hash.data, PROLLY_HASH_SIZE)!=0 ){
    return 0;
  }
  cur->nAdvance = 0;
  cur->bLargeScan = 0;
  cur->bDropScan = 0;
  cur->bScanFromStart = 0;
  return cur->aLevel[cur->iLevel].pEntry;
}

static void releaseCursorLevels(ProllyCursor *cur, int fromLevel, int toLevel){
  int i;
  for(i=fromLevel; i<=toLevel; i++){
    if( cur->aLevel[i].pEntry ){
      prollyCacheReleaseFast(cur->pCache, cur->aLevel[i].pEntry);
      cur->aLevel[i].pEntry = 0;
      cur->aLevel[i].idx = 0;
    }
  }
}

static int cursorSeekDescend(
  ProllyCursor *cur,
  ProllyCacheEntry *pPrevLeaf,
  int bInt,
  i64 intKey,
  const u8 *pKey,
  int nKey,
  int *pRes
){
  ProllyCache *pCache = cur->pCache;
  ProllyCacheEntry *pEntry = 0;
  int oldLevel = 0;
  int bFastDescend;
  int leafRes;
  int leafIdx;
  int rc;

  if( pPrevLeaf ){
    oldLevel = cur->iLevel;
    cur->iLevel = 0;
    cur->eState = PROLLY_CURSOR_INVALID;
    pEntry = cur->aLevel[0].pEntry;
    if( pEntry->node.level>0 && !pEntry->bPointInternal && !pEntry->bTransient ){
      prollyCacheNotePointRead(pCache, pEntry);
    }
  }else{
    rc = initCursorAtRoot(cur, &pEntry);
    if( rc!=SQLITE_OK ) return rc;
  }
  if( cur->eState==PROLLY_CURSOR_EOF ){
    cur->eState = PROLLY_CURSOR_INVALID;
    *pRes = -1;
    return SQLITE_OK;
  }

  bFastDescend = !cur->pStore->pChunkSource
              && !cur->bLargeScan
              && !cur->bWriteScan
              && pCache->nScanHold==0
              && !prollyCacheUnderPressure(pCache);

  while( pEntry->node.level>0 ){
    int searchRes;
    int idx = bInt
        ? prollyNodeSearchInt(&pEntry->node, intKey, &searchRes,
                              pCache->pStats)
        : prollyNodeSearchBlob(&pEntry->node, pKey, nKey, &searchRes,
                               pCache->pStats);
    idx = childIndexForSearchResult(idx, searchRes, pEntry->node.nItems);
    cur->aLevel[cur->iLevel].idx = idx;

    if( cur->iLevel < oldLevel ){
      ProllyCacheEntry *pNext = cur->aLevel[cur->iLevel + 1].pEntry;
      assert( prollyNodeOffset(pEntry->node.pValOff, idx)
              == (u32)idx * PROLLY_HASH_SIZE );
      if( pNext
       && ((pEntry->childGen==pCache->evictGen
            && pEntry->apChild[idx]==pNext)
           || memcmp(pNext->hash.data,
                     pEntry->node.pValData + (size_t)idx * PROLLY_HASH_SIZE,
                     PROLLY_HASH_SIZE)==0)
       && pNext->node.level==pEntry->node.level - 1
       && (!pNext->node.nValuePrefix || cur->bAllowPrefix)
       && (pNext->node.nDataPhys==pNext->node.nData || cur->bAllowSparse) ){
        if( pNext->node.level>0 && !pNext->bPointInternal && !pNext->bTransient ){
          prollyCacheNotePointRead(pCache, pNext);
        }
        cur->iLevel++;
        pEntry = pNext;
        continue;
      }
      releaseCursorLevels(cur, cur->iLevel + 1, oldLevel);
      oldLevel = cur->iLevel;
    }

    if( bFastDescend
     && cur->iLevel + 1 < PROLLY_CURSOR_MAX_DEPTH
     && pEntry->childGen == pCache->evictGen ){
      ProllyCacheEntry *pChild = pEntry->apChild[idx];
      if( pChild && pChild->pData
       && (!pChild->node.nValuePrefix || cur->bAllowPrefix)
       && (pChild->node.level==0 || pChild->bPointInternal)
       && !pChild->bReadAheadUnused
       && !(pChild->bScanOnly & (PROLLY_CACHE_SCAN_ONLY | PROLLY_CACHE_SCAN_DROP)) ){
        assert( !pChild->bTransient );
        pChild->nRef++;
        if( cur->bAllowPrefix ) pChild->bAllowPrefix = 1;
        prollyStatAdd(pCache->pStats, nCacheHit, 1);
        cur->iLevel++;
        cur->aLevel[cur->iLevel].pEntry = pChild;
        cur->aLevel[cur->iLevel].idx = 0;
        if( cur->iLevel + 1 < PROLLY_CURSOR_MAX_DEPTH ){
          cur->aLevel[cur->iLevel + 1].pEntry = 0;
        }
        pEntry = pChild;
        continue;
      }
    }

    rc = descendToChild(cur, idx, 0, &pEntry);
    if( rc!=SQLITE_OK ) return rc;
    if( bFastDescend ) bFastDescend = !prollyCacheUnderPressure(pCache);
  }

  if( cur->iLevel < oldLevel ){
    releaseCursorLevels(cur, cur->iLevel + 1, oldLevel);
  }

  if( pEntry->node.nItems==0 ){
    cur->eState = PROLLY_CURSOR_EOF;
    *pRes = -1;
    return SQLITE_OK;
  }
  if( !bInt ){
    if( pEntry==pPrevLeaf ){
      cur->nFarSeek = 0;
    }else if( pPrevLeaf && cur->nFarSeek<PROLLY_CURSOR_FAR_SEEKS ){
      cur->nFarSeek++;
    }
  }
  leafIdx = bInt
      ? prollyNodeSearchInt(&pEntry->node, intKey, &leafRes,
                            pCache->pStats)
      : prollyNodeSearchBlob(&pEntry->node, pKey, nKey, &leafRes,
                             pCache->pStats);
  return finalizeSeekOnLeaf(cur, pEntry, leafIdx, leafRes, pRes);
}

int prollyCursorSeekInt(ProllyCursor *cur, i64 intKey, int *pRes){
  ProllyCacheEntry *pEntry = cursorCurrentLeaf(cur);
  if( pEntry && pEntry->node.nItems>0
   && intKey>=prollyNodeIntKey(&pEntry->node, 0)
   && intKey<=prollyNodeIntKey(&pEntry->node, pEntry->node.nItems-1) ){
    int leafRes;
    int leafIdx = prollyNodeSearchInt(&pEntry->node, intKey, &leafRes,
                                      cur->pCache->pStats);
    return finalizeSeekOnLeaf(cur, pEntry, leafIdx, leafRes, pRes);
  }
  return cursorSeekDescend(cur, pEntry, 1, intKey, 0, 0, pRes);
}

int prollyCursorSeekBlob(ProllyCursor *cur,
                         const u8 *pKey, int nKey, int *pRes){
  ProllyCacheEntry *pEntry;
  int leafRes;
  int leafIdx;
  ProllyStats *pStats;
  ProllyCacheEntry *pPrevLeaf;

  pStats = cur->pCache ? cur->pCache->pStats : 0;
  pEntry = cursorCurrentLeaf(cur);
  pPrevLeaf = pEntry;
  /* Probing the current leaf costs a scattered seek up to four wasted
  ** comparisons, so it is skipped while recent seeks keep changing leaf.
  ** A tree of a few leaves is exempt: there even a random key often falls
  ** in the current one. */
  if( pEntry && pEntry->node.nItems>0
   && (cur->iLevel<2 || cur->nFarSeek<PROLLY_CURSOR_FAR_SEEKS) ){
    const u8 *pBound;
    int nBound;
    leafIdx = cur->aLevel[cur->iLevel].idx;
    prollyNodeKey(&pEntry->node, leafIdx, &pBound, &nBound);
    prollyStatAdd(pStats, nCompare, 1);
    leafRes = prollyKeyCmp(pKey, nKey, pBound, nBound);
    if( leafRes==0 ){
      *pRes = 0;
      return SQLITE_OK;
    }
    if( leafRes>0 && leafIdx<pEntry->node.nItems-1 ){
      prollyNodeKey(&pEntry->node, leafIdx+1, &pBound, &nBound);
      prollyStatAdd(pStats, nCompare, 1);
      leafRes = prollyKeyCmp(pKey, nKey, pBound, nBound);
      if( leafRes<=0 ){
        return finalizeSeekOnLeaf(cur, pEntry, leafIdx+1, leafRes, pRes);
      }
    }
    prollyNodeKey(&pEntry->node, 0, &pBound, &nBound);
    prollyStatAdd(pStats, nCompare, 1);
    if( prollyKeyCmp(pKey, nKey, pBound, nBound)>=0 ){
      prollyNodeKey(&pEntry->node, pEntry->node.nItems-1, &pBound, &nBound);
      prollyStatAdd(pStats, nCompare, 1);
      if( prollyKeyCmp(pKey, nKey, pBound, nBound)<=0 ){
        leafIdx = prollyNodeSearchBlob(&pEntry->node, pKey, nKey, &leafRes,
                                       pStats);
        return finalizeSeekOnLeaf(cur, pEntry, leafIdx, leafRes, pRes);
      }
    }
  }

  return cursorSeekDescend(cur, pPrevLeaf, 0, 0, pKey, nKey, pRes);
}

int prollyCursorIsValid(ProllyCursor *cur){
  return cur->eState==PROLLY_CURSOR_VALID;
}

void prollyCursorKey(ProllyCursor *cur, const u8 **ppKey, int *pnKey){
  ProllyCacheEntry *pLeaf;
  int idx;
  assert( cur->eState==PROLLY_CURSOR_VALID );
  pLeaf = cur->aLevel[cur->iLevel].pEntry;
  idx = cur->aLevel[cur->iLevel].idx;
  prollyNodeKey(&pLeaf->node, idx, ppKey, pnKey);
}

i64 prollyCursorIntKey(ProllyCursor *cur){
  ProllyCacheEntry *pLeaf;
  int idx;
  assert( cur->eState==PROLLY_CURSOR_VALID );
  pLeaf = cur->aLevel[cur->iLevel].pEntry;
  idx = cur->aLevel[cur->iLevel].idx;
  return prollyNodeIntKey(&pLeaf->node, idx);
}

void prollyCursorValue(ProllyCursor *cur, const u8 **ppVal, int *pnVal){
  ProllyCacheEntry *pLeaf;
  int idx;
  assert( cur->eState==PROLLY_CURSOR_VALID );
  pLeaf = cur->aLevel[cur->iLevel].pEntry;
  idx = cur->aLevel[cur->iLevel].idx;
  prollyNodeValue(&pLeaf->node, idx, ppVal, pnVal);
}

void prollyCursorReleaseAll(ProllyCursor *cur){
  int i;
  for(i=0; i<PROLLY_CURSOR_MAX_DEPTH && cur->aLevel[i].pEntry; i++){
    prollyCacheReleaseFast(cur->pCache, cur->aLevel[i].pEntry);
    cur->aLevel[i].pEntry = 0;
    cur->aLevel[i].idx = 0;
  }
  cur->iLevel = 0;
  cur->nAdvance = 0;
  cur->bLargeScan = 0;
  cur->bDropScan = 0;
  cur->bScanFromStart = 0;

  cur->eState = PROLLY_CURSOR_INVALID;
}

void prollyCursorClose(ProllyCursor *cur){
  prollyCursorReleaseAll(cur);
}

#endif
