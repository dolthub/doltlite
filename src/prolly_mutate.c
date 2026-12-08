
#ifdef DOLTLITE_PROLLY

#include "prolly_mutate.h"
#include "prolly_cursor.h"
#include "prolly_check.h"
#include "prolly_xxhash.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static int tryReplaceBatchLeafDirect(
  ProllyMutator*, const ProllyNode*, ProllyMutMapIter*, int,
  ProllyHash*, int*, u8**
);

static int prollyNodeKeyFlagsMatch(const ProllyNode *pNode, u8 flags){
  return (pNode->flags & (PROLLY_NODE_INTKEY | PROLLY_NODE_BLOBKEY))
      == (flags & (PROLLY_NODE_INTKEY | PROLLY_NODE_BLOBKEY));
}

static int parentChildSubtreeCount(
  ChunkStore *pStore,
  ProllyCache *pCache,
  const ProllyNode *pParent,
  int i,
  u64 *pCount
){
  if( prollyNodeHasSubtreeCounts(pParent) ){
    *pCount = prollyNodeChildSubtreeCount(pParent, i);
    return SQLITE_OK;
  }else{
    ProllyHash childHash;
    prollyNodeChildHash(pParent, i, &childHash);
    return prollySubtreeCount(pStore, pCache, &childHash, pCount);
  }
}

static int addEditToChunker(ProllyChunker *pCh, const ProllyMutMapEntry *pEd){
  if( pEd->op!=PROLLY_EDIT_INSERT ) return SQLITE_OK;
  return prollyChunkerAddZeroTail(pCh, pEd->pKey, pEd->nKey,
                                  pEd->pVal, pEd->nVal, pEd->nZeroTail);
}

static int buildFromEdits(ProllyMutator *pMut){
  ProllyChunker chunker;
  ProllyMutMapIter iter;
  int rc;

  rc = prollyChunkerInitWithCache(&chunker, pMut->pStore, pMut->pCache,
                                  pMut->flags);
  if( rc!=SQLITE_OK ) return rc;
  rc = prollyMutMapIterFirst(&iter, pMut->pEdits);
  while( rc==SQLITE_OK && prollyMutMapIterValid(&iter) ){
    prollyStatAdd(pMut->pEdits->pStats, nPendingMerge, 1);
    rc = addEditToChunker(&chunker, prollyMutMapIterEntry(&iter));
    prollyMutMapIterNext(&iter);
  }
  if( rc==SQLITE_OK ) rc = prollyChunkerFinish(&chunker);
  if( rc==SQLITE_OK ) prollyChunkerGetRoot(&chunker, &pMut->newRoot);
  prollyChunkerFree(&chunker);
  return rc;
}

static int subtreeHasEdits(
  ProllyMutMapIter *pIter,
  const u8 *pBoundKey, int nBoundKey
){
  ProllyMutMapEntry *pEd;
  int cmp;
  if( !prollyMutMapIterValid(pIter) ) return 0;
  pEd = prollyMutMapIterEntry(pIter);
  cmp = prollyKeyCmp(pEd->pKey, pEd->nKey, pBoundKey, nBoundKey);
  return (cmp <= 0);
}

/* Whether the edits up to pBound delete exactly the nChild rows beneath it.
** Each counted delete names a distinct key present in this tree, so a count
** match means the subtree is emptied and need not be read. */
static int subtreeFullyDeleted(
  ProllyMutMapIter *pIter,
  const u8 *pBound, int nBound,
  u64 nChild
){
  ProllyMutMapIter it = *pIter;
  u64 n = 0;
  while( prollyMutMapIterValid(&it) ){
    ProllyMutMapEntry *pEd = prollyMutMapIterEntry(&it);
    if( prollyKeyCmp(pEd->pKey, pEd->nKey, pBound, nBound)>0 ) break;
    if( pEd->op!=PROLLY_EDIT_DELETE || !pEd->bInTree || ++n>nChild ) return 0;
    prollyMutMapIterNext(&it);
  }
  if( n==0 || n!=nChild ) return 0;
  *pIter = it;
  return 1;
}

static int emitLeafRun(
  ProllyChunker *pCh, const ProllyNode *pLeaf, int j, int runEnd
){
  const u32 *aKeyOff = pLeaf->aKeyOff, *aValOff = pLeaf->aValOff;
  const u8 *pKeyData = pLeaf->pKeyData, *pValData = pLeaf->pValData;
  int bAligned = (j==0 && (pCh->nLevels==0 || pCh->aLevel[0].nItems==0));
  int rc;

  if( pCh->nLevels==0 ){
    u32 k0 = PROLLY_GET_U32((const u8*)&aKeyOff[j]);
    u32 k1 = PROLLY_GET_U32((const u8*)&aKeyOff[j + 1]);
    u32 v0 = PROLLY_GET_U32((const u8*)&aValOff[j]);
    u32 v1 = PROLLY_GET_U32((const u8*)&aValOff[j + 1]);
    rc = prollyChunkerAdd(pCh, pKeyData + k0, (int)(k1 - k0),
                          pValData + v0, (int)(v1 - v0));
    if( rc!=SQLITE_OK ) return rc;
    j++;
  }
  if( bAligned && j<runEnd ){
    int prefixEnd = runEnd<(int)pLeaf->nItems ? runEnd : (int)pLeaf->nItems - 1;
    if( prefixEnd>j ){
      i64 nPre = (i64)PROLLY_GET_U32((const u8*)&aKeyOff[prefixEnd])
               + (i64)PROLLY_GET_U32((const u8*)&aValOff[prefixEnd])
               + (i64)prefixEnd * 8;
      if( prefixEnd==1 || nPre<PROLLY_CHUNK_MAX ){
        ProllyChunkerLevel *pLevel = &pCh->aLevel[0];
        rc = prollyNodeBuilderAddRun(&pLevel->builder, pLeaf, j, prefixEnd);
        if( rc!=SQLITE_OK ) return rc;
        pLevel->nItems = prefixEnd;
        pLevel->nBytes = nPre;
        pLevel->subtreeCount = (u64)prefixEnd;
        j = prefixEnd;
      }
    }
  }
  while( j<runEnd ){
    ProllyChunkerLevel *pLevel = &pCh->aLevel[0];
    int nCurItems = pLevel->nItems, k, hitBoundary = 0;
    i64 nCurBytes = pLevel->nBytes;
    u32 srcK0 = PROLLY_GET_U32((const u8*)&aKeyOff[j]), prevK = srcK0;
    u32 srcV0 = PROLLY_GET_U32((const u8*)&aValOff[j]), prevV = srcV0;
    for(k=j; k<runEnd; k++){
      u32 nextK = PROLLY_GET_U32((const u8*)&aKeyOff[k + 1]);
      u32 nextV = PROLLY_GET_U32((const u8*)&aValOff[k + 1]);
      int nK = (int)(nextK - prevK), nV = (int)(nextV - prevV);
      i64 thisSize = (i64)nK + (i64)nV + 8;
      nCurItems++;
      nCurBytes += thisSize;
      if( nCurItems>1 && nCurBytes>=PROLLY_CHUNK_MIN
       && (nCurBytes>=PROLLY_CHUNK_MAX
           || prollyWeibullCheck(nCurBytes, thisSize,
                                 prollyXXH32Inline(pKeyData + prevK, nK, 0))) ){
        hitBoundary = 1;
        break;
      }
      prevK = nextK;
      prevV = nextV;
    }
    if( k>j ){
      rc = prollyNodeBuilderAddRun(&pLevel->builder, pLeaf, j, k);
      if( rc!=SQLITE_OK ) return rc;
      pLevel->nItems += (k - j);
      pLevel->nBytes += (i64)(prevK - srcK0) + (i64)(prevV - srcV0) + (i64)(k - j) * 8;
      pLevel->subtreeCount += (u64)(k - j);
    }
    if( hitBoundary ){
      u32 nextK = PROLLY_GET_U32((const u8*)&aKeyOff[k + 1]);
      u32 nextV = PROLLY_GET_U32((const u8*)&aValOff[k + 1]);
      rc = prollyChunkerAdd(pCh, pKeyData + prevK, (int)(nextK - prevK),
                            pValData + prevV, (int)(nextV - prevV));
      if( rc!=SQLITE_OK ) return rc;
      j = k + 1;
    }else{
      j = k;
    }
  }
  return SQLITE_OK;
}

static int mergeLeaf(
  ProllyNode *pLeaf, ProllyChunker *pCh,
  ProllyMutMapIter *pIter, int isLast
){
  int rc = SQLITE_OK, j = 0;
  int bFull = (pLeaf->level==0 && pLeaf->nDataPhys==pLeaf->nData);
  ProllyMutMapEntry *pEd = prollyMutMapIterValid(pIter)
                        ? prollyMutMapIterEntry(pIter) : 0;

  assert( pLeaf->nValuePrefix==0 );
  while( j<(int)pLeaf->nItems ){
    int exact = 0;
    if( bFull ){
      int runEnd = pEd ? prollyNodeFindRunEnd(pLeaf, j, pEd->pKey, pEd->nKey,
                                             &exact)
                       : (int)pLeaf->nItems;
      if( runEnd>j ){
        rc = emitLeafRun(pCh, pLeaf, j, runEnd);
        if( rc!=SQLITE_OK ) return rc;
        j = runEnd;
      }
      if( !pEd || j>=(int)pLeaf->nItems ) break;
    }else{
      u32 off = PROLLY_GET_U32((const u8*)&pLeaf->aKeyOff[j]);
      const u8 *pCurKey = pLeaf->pKeyData + off;
      int nCurKey = (int)(PROLLY_GET_U32((const u8*)&pLeaf->aKeyOff[j+1]) - off);
      int cmp = pEd ? prollyKeyCmp(pCurKey, nCurKey, pEd->pKey, pEd->nKey) : -1;
      if( cmp<0 ){
        const u8 *pVal;
        int nVal, nAvail;
        prollyNodeValueSpanInline(pLeaf, j, &pVal, &nVal, &nAvail);
        rc = prollyChunkerAdd(pCh, pCurKey, nCurKey, pVal, nVal);
        if( rc!=SQLITE_OK ) return rc;
        j++;
        continue;
      }
      exact = (cmp==0);
    }
    rc = addEditToChunker(pCh, pEd);
    if( rc!=SQLITE_OK ) return rc;
    if( exact ) j++;
    prollyMutMapIterNext(pIter);
    pEd = prollyMutMapIterValid(pIter) ? prollyMutMapIterEntry(pIter) : 0;
  }
  if( isLast ){
    while( prollyMutMapIterValid(pIter) ){
      rc = addEditToChunker(pCh, prollyMutMapIterEntry(pIter));
      if( rc!=SQLITE_OK ) return rc;
      prollyMutMapIterNext(pIter);
    }
  }
  return SQLITE_OK;
}

static int streamingMergeNode(
  ProllyMutator *pMut,
  const ProllyNode *pNode,
  ProllyChunker *pChunker,
  ProllyMutMapIter *pIter,
  int isLast
){
  ProllyCache *pCache = pMut->pCache;
  int rc = SQLITE_OK;
  int i;
  int bPrune = prollyNodeHasSubtreeCounts(pNode)
            && prollyMutMapInTreeRootIs(pMut->pEdits, &pMut->oldRoot);

#ifdef DOLTLITE_PROLLY_CHECK
  if( pNode->level == 0 ){
    fprintf(stderr,
            "doltlite: E8 invariant: streamingMergeNode called on a "
            "level-0 (leaf) node; expected internal\n");
    abort();
  }
#endif

  for( i = 0; i < pNode->nItems; i++ ){
    const u8 *pBoundKey; int nBoundKey;
    const u8 *pChildVal; int nChildVal;
    int childIsLast;
    int forceDescend;

    prollyNodeKey(pNode, i, &pBoundKey, &nBoundKey);
    prollyNodeValue(pNode, i, &pChildVal, &nChildVal);

    childIsLast = isLast && (i == pNode->nItems - 1);

    forceDescend = childIsLast && prollyMutMapIterValid(pIter);

    if( bPrune && !childIsLast
     && subtreeFullyDeleted(pIter, pBoundKey, nBoundKey,
                            prollyNodeChildSubtreeCount(pNode, i)) ){
      continue;
    }
    if( !forceDescend
     && !subtreeHasEdits(pIter, pBoundKey, nBoundKey)
     && prollyChunkerLevelsBelowEmpty(pChunker, pNode->level) ){
      u64 childCount = 0;
      rc = parentChildSubtreeCount(pMut->pStore, pMut->pCache,
                                   pNode, i, &childCount);
      if( rc!=SQLITE_OK ) return rc;
      rc = prollyChunkerAddAtLevelWithCount(pChunker, pNode->level,
                                            pBoundKey, nBoundKey,
                                            pChildVal, nChildVal,
                                            childCount);
      if( rc!=SQLITE_OK ) return rc;
    }else{
      ProllyHash childHash;
      ProllyCacheEntry *pChildEntry;

      assert( nChildVal == PROLLY_HASH_SIZE );
      memcpy(&childHash, pChildVal, PROLLY_HASH_SIZE);
      rc = prollyLoadNode(pMut->pStore, pCache, &childHash, &pChildEntry);
      if( rc!=SQLITE_OK ) return rc;

      if( pChildEntry->node.level != pNode->level - 1
       || !prollyNodeKeyFlagsMatch(&pChildEntry->node, pMut->flags) ){
        prollyCacheRelease(pCache, pChildEntry);
        return SQLITE_CORRUPT;
      }
      if( pChildEntry->node.level == 0 ){
        rc = SQLITE_NOTFOUND;
        if( prollyChunkerLevelsBelowEmpty(pChunker, 1) ){
          int changed = 0;
          u8 *pLeafData = 0;
          rc = tryReplaceBatchLeafDirect(pMut, &pChildEntry->node, pIter,
                                         childIsLast, &childHash, &changed,
                                         &pLeafData);
          if( rc==SQLITE_OK && pLeafData ){
            rc = prollyChunkerAddLeafNode(pChunker, pBoundKey, nBoundKey,
                      pLeafData, pChildEntry->node.nData,
                      pChildEntry->node.nItems);
          }else if( rc==SQLITE_OK ){
            rc = prollyChunkerAddAtLevelWithCount(pChunker, 1,
                      pBoundKey, nBoundKey, childHash.data, PROLLY_HASH_SIZE,
                      pChildEntry->node.nItems);
          }
        }
        if( rc==SQLITE_NOTFOUND ){
          rc = mergeLeaf(&pChildEntry->node, pChunker, pIter, childIsLast);
        }
      }else{
        rc = streamingMergeNode(pMut, &pChildEntry->node, pChunker, pIter, childIsLast);
      }
      prollyCacheRelease(pCache, pChildEntry);
      if( rc!=SQLITE_OK ) return rc;
    }
  }
  return SQLITE_OK;
}

static int loadMutateRoot(
  ProllyMutator *pMut, ProllyNode *pScratch,
  ProllyNode **ppNode, ProllyCacheEntry **ppEntry, u8 **ppData
){
  int rc, nData = 0;
  *ppEntry = pMut->pCache ? prollyCacheGet(pMut->pCache, &pMut->oldRoot) : 0;
  *ppData = 0;
  if( *ppEntry ){
    *ppNode = &(*ppEntry)->node;
  }else{
    rc = chunkStoreGet(pMut->pStore, &pMut->oldRoot, ppData, &nData);
    if( rc!=SQLITE_OK ) return rc;
    rc = prollyNodeParse(pScratch, *ppData, nData);
    if( rc!=SQLITE_OK ){
      sqlite3_free(*ppData);
      *ppData = 0;
      return rc;
    }
    *ppNode = pScratch;
  }
  if( (*ppNode)->level>=PROLLY_CURSOR_MAX_DEPTH
   || !prollyNodeKeyFlagsMatch(*ppNode, pMut->flags) ){
    if( *ppEntry ) prollyCacheRelease(pMut->pCache, *ppEntry);
    *ppEntry = 0;
    sqlite3_free(*ppData);
    *ppData = 0;
    return SQLITE_CORRUPT;
  }
  return SQLITE_OK;
}

static int streamingMerge(ProllyMutator *pMut){
  ProllyChunker chunker;
  ProllyMutMapIter iter;
  u8 *pRootData = 0;
  ProllyNode rootNode, *pRootNode = 0;
  ProllyCacheEntry *pRootEntry = 0;
  int rc = loadMutateRoot(pMut, &rootNode, &pRootNode, &pRootEntry, &pRootData);
  if( rc!=SQLITE_OK ) return rc;

  rc = prollyMutMapIterFirst(&iter, pMut->pEdits);
  if( rc==SQLITE_OK ){
    rc = prollyChunkerInitWithCache(&chunker, pMut->pStore, pMut->pCache,
                                    pMut->flags);
  }
  if( rc!=SQLITE_OK ){
    if( pRootEntry ) prollyCacheRelease(pMut->pCache, pRootEntry);
    sqlite3_free(pRootData);
    return rc;
  }
  if( pRootNode->level==0 ){
    rc = mergeLeaf(pRootNode, &chunker, &iter, 1);
  }else{
    rc = streamingMergeNode(pMut, pRootNode, &chunker, &iter, 1);
  }
  if( rc==SQLITE_OK ) rc = prollyChunkerFinish(&chunker);
  if( rc==SQLITE_OK ) prollyChunkerGetRoot(&chunker, &pMut->newRoot);
  if( pRootEntry ) prollyCacheRelease(pMut->pCache, pRootEntry);
  prollyChunkerFree(&chunker);
  sqlite3_free(pRootData);
  return rc;
}

/* Same boundary as the chunker: split at CHUNK_MAX, or CHUNK_MIN if Weibull
** fires. One entry cannot split. Seeded by node level. */
static int chunkBoundary(int nItems, i64 nBytes, i64 thisSize,
                         const u8 *pKey, int nKey, u8 level){
  if( nItems<=1 ) return 0;
  if( nBytes >= PROLLY_CHUNK_MAX ) return 1;
  if( nBytes >= PROLLY_CHUNK_MIN ){
    u32 h = prollyXXH32Inline(pKey, nKey, (u32)level);
    return prollyWeibullCheck(nBytes, thisSize, h);
  }
  return 0;
}

static i64 nodeTotalBytes(const ProllyNode *pNode){
  int n = (int)pNode->nItems;
  if( n==0 ) return 0;
  return (i64)PROLLY_GET_U32((const u8*)&pNode->aKeyOff[n])
       + (i64)PROLLY_GET_U32((const u8*)&pNode->aValOff[n])
       + (i64)n * (pNode->level>0 ? 16 : 8);
}

static int appendWouldSplitNode(const ProllyNode *pNode,
                                const u8 *pKey, int nKey,
                                int nVal){
  i64 thisSize = PROLLY_NODE_ENTRY_BYTES(pNode->level, nKey, nVal);
  return chunkBoundary((int)pNode->nItems + 1, nodeTotalBytes(pNode) + thisSize,
                       thisSize, pKey, nKey, pNode->level);
}

static int nodeEndsAtChunkBoundary(const ProllyNode *pNode){
  const u8 *pKey, *pVal;
  int nKey, nVal;
  if( pNode->nItems==0 ) return 0;
  prollyNodeKey(pNode, (int)pNode->nItems - 1, &pKey, &nKey);
  prollyNodeValue(pNode, (int)pNode->nItems - 1, &pVal, &nVal);
  return chunkBoundary((int)pNode->nItems, nodeTotalBytes(pNode),
                       PROLLY_NODE_ENTRY_BYTES(pNode->level, nKey, nVal),
                       pKey, nKey, pNode->level);
}

static int nodeHasSameChunkShape(const ProllyNode *pNode,
                                 int requireFinalBoundary){
  const u8 *pKey, *pVal;
  int nKey, nVal;
  i64 nBytes = 0;
  int i;

  if( pNode->nItems==0 ) return 0;
  for(i=0; i<(int)pNode->nItems; i++){
    int isBoundary;
    i64 thisSize;

    prollyNodeKey(pNode, i, &pKey, &nKey);
    prollyNodeValue(pNode, i, &pVal, &nVal);
    (void)pVal;
    thisSize = PROLLY_NODE_ENTRY_BYTES(pNode->level, nKey, nVal);
    nBytes += thisSize;
    isBoundary = chunkBoundary(i + 1, nBytes, thisSize, pKey, nKey,
                               pNode->level);

    if( i<(int)pNode->nItems - 1 && isBoundary ){
      return 0;
    }
    if( i==(int)pNode->nItems - 1 && requireFinalBoundary && !isBoundary ){
      return 0;
    }
  }
  return 1;
}

static int appendNodeEntryToBuilder(
  ProllyNodeBuilder *pBuilder,
  const ProllyNode *pNode,
  int i,
  u64 subtreeCount
){
  const u8 *pKey, *pVal;
  int nKey, nVal;
  prollyNodeKey(pNode, i, &pKey, &nKey);
  prollyNodeValue(pNode, i, &pVal, &nVal);
  if( pNode->level==0 ){
    return prollyNodeBuilderAdd(pBuilder, pKey, nKey, pVal, nVal);
  }
  return prollyNodeBuilderAddWithCount(pBuilder, pKey, nKey, pVal, nVal,
                                       subtreeCount);
}

static int writeOwnedNodeEx(
  ChunkStore *pStore, ProllyCache *pCache,
  ProllyCacheEntry *pOld, u64 dirtyMask, const ProllyNode *pParsed,
  u8 *pData, int nData, ProllyHash *pHash
){
  u8 aCVs[PROLLY_HASH_MAX_CVS * 32];
  int nCVs = 0, rc;
  if( pCache && nData>1024 && nData<=PROLLY_HASH_MAX_CVS*1024 ){
    nCVs = prollyHashComputePatched(pData, nData,
        pOld ? pOld->aChunkCV : 0, pOld ? (int)pOld->nChunkCV : 0,
        dirtyMask, pHash, aCVs, PROLLY_HASH_MAX_CVS);
    rc = chunkStorePutHashed(pStore, pData, nData, pHash);
  }else{
    rc = chunkStorePut(pStore, pData, nData, pHash);
  }
  if( rc==SQLITE_OK && pCache ){
    ProllyCacheEntry *pEntry = pParsed
      ? prollyCachePutParsedOwned(pCache, pHash, pData, nData, pParsed, &rc)
      : prollyCachePutOwned(pCache, pHash, pData, nData, &rc);
    pData = 0;
    if( pEntry ){
      if( nCVs>=2 ) prollyCacheSetChunkCVs(pCache, pEntry, aCVs, nCVs);
      prollyCacheRelease(pCache, pEntry);
    }
  }
  sqlite3_free(pData);
  return rc;
}

static int writeOwnedNode(ChunkStore *pStore, ProllyCache *pCache,
                          u8 *pData, int nData, ProllyHash *pHash){
  return writeOwnedNodeEx(pStore, pCache, 0, 0, 0, pData, nData, pHash);
}

static int writeBuilderNode(ChunkStore *pStore, ProllyCache *pCache,
                            ProllyNodeBuilder *pBuilder, ProllyHash *pHash){
  u8 *pData = 0;
  int nData = 0, rc = prollyNodeBuilderFinish(pBuilder, &pData, &nData);
  return rc==SQLITE_OK ? writeOwnedNode(pStore, pCache, pData, nData, pHash) : rc;
}

static u8 *copyNodeData(const ProllyNode *pNode){
  u8 *pData;
  if( pNode->nDataPhys!=pNode->nData
   || pNode->nData>0x7fffffff - PROLLY_NODE_BUFFER_SLOP ) return 0;
  sqlite3BeginBenignMalloc();
  pData = sqlite3_malloc(pNode->nData + PROLLY_NODE_BUFFER_SLOP);
  sqlite3EndBenignMalloc();
  if( pData ){
    memcpy(pData, pNode->pData, pNode->nData);
    memset(pData + pNode->nData, 0, PROLLY_NODE_BUFFER_SLOP);
  }
  return pData;
}

static int finishAndWriteBuilderNode(ChunkStore *pStore, ProllyCache *pCache,
                                     ProllyNodeBuilder *pBuilder,
                                     int requireBoundary, ProllyHash *pHash){
  u8 *pData = 0;
  int nData = 0, rc = prollyNodeBuilderFinish(pBuilder, &pData, &nData);
  ProllyNode node;
  if( rc!=SQLITE_OK ) return rc;
  rc = prollyNodeParse(&node, pData, nData);
  if( rc==SQLITE_OK && !nodeHasSameChunkShape(&node, requireBoundary) ) rc = SQLITE_NOTFOUND;
  if( rc!=SQLITE_OK ){ sqlite3_free(pData); return rc; }
  return writeOwnedNodeEx(pStore, pCache, 0, 0, &node, pData, nData, pHash);
}

static int cursorLeafIsRightmost(ProllyCursor *pCur){
  int i;
  for(i=0; i<pCur->iLevel; i++){
    if( pCur->aLevel[i].idx != (int)pCur->aLevel[i].pEntry->node.nItems - 1 ) return 0;
  }
  return 1;
}

static int patchInternalSlotInPlace(const ProllyNode *pNode, u8 *pData,
  int idx, const ProllyHash *pHash, int countDelta, u64 *pDirty
){
  const u8 *pVal;
  u8 *pCnt;
  int nVal, valOff, cntOff;
  u64 cnt;
  prollyNodeValue(pNode, idx, &pVal, &nVal);
  if( nVal!=PROLLY_HASH_SIZE ) return SQLITE_CORRUPT;
  cnt = prollyNodeChildSubtreeCount(pNode, idx);
  if( countDelta<0 && cnt<(u64)(-countDelta) ) return SQLITE_CORRUPT;
  cnt = countDelta<0 ? cnt - (u64)(-countDelta) : cnt + (u64)countDelta;
  valOff = (int)(pVal - pNode->pData);
  cntOff = (int)(pNode->pSubtreeCounts - pNode->pData) + idx*8;
  memcpy(pData + valOff, pHash->data, PROLLY_HASH_SIZE);
  pCnt = pData + cntOff;
  PROLLY_PUT_U32(pCnt, (u32)cnt);
  PROLLY_PUT_U32(pCnt + 4, (u32)(cnt >> 32));
  *pDirty |= prollyHashDirtyRange(valOff, PROLLY_HASH_SIZE) | prollyHashDirtyRange(cntOff, 8);
  return SQLITE_OK;
}

static int buildPatchedInternalNode(
  ProllyMutator *pMut, const ProllyNode *pNode,
  int idx1, const ProllyHash *pHash1, int delta1,
  int idx2, const ProllyHash *pHash2, int delta2,
  const u8 *pReplaceKey, int nReplaceKey,
  u8 **ppData, int *pnData, u64 *pDirty
){
  ProllyNodeBuilder b;
  int rc = SQLITE_OK, i;
  *ppData = 0; *pnData = 0; *pDirty = 0;
  if( prollyNodeHasSubtreeCounts(pNode) ){
    const u8 *pOldKey = 0;
    int nOldKey = 0;
    if( pReplaceKey ) prollyNodeKey(pNode, idx1, &pOldKey, &nOldKey);
    if( !pReplaceKey || nReplaceKey==nOldKey ){
      u8 *pData = copyNodeData(pNode);
      if( pData ){
        u64 dirty = 0;
        if( pReplaceKey && nReplaceKey>0 ){
          int keyOff = (int)(pOldKey - pNode->pData);
          memcpy(pData + keyOff, pReplaceKey, (size_t)nReplaceKey);
          dirty |= prollyHashDirtyRange(keyOff, nReplaceKey);
        }
        rc = patchInternalSlotInPlace(pNode, pData, idx1, pHash1, delta1, &dirty);
        if( rc==SQLITE_OK && idx2>=0 ){
          rc = patchInternalSlotInPlace(pNode, pData, idx2, pHash2, delta2, &dirty);
        }
        if( rc!=SQLITE_OK ){ sqlite3_free(pData); return rc; }
        *ppData = pData; *pnData = pNode->nData; *pDirty = dirty;
        return SQLITE_OK;
      }
    }
  }
  prollyNodeBuilderInit(&b, (u8)pNode->level, pMut->flags);
  for(i=0; rc==SQLITE_OK && i<(int)pNode->nItems; i++){
    u64 cnt = 0;
    rc = parentChildSubtreeCount(pMut->pStore, pMut->pCache, pNode, i, &cnt);
    if( rc!=SQLITE_OK ) break;
    if( i==idx1 || i==idx2 ){
      const ProllyHash *pH = (i==idx1) ? pHash1 : pHash2;
      int delta = (i==idx1) ? delta1 : delta2, nKey;
      const u8 *pKey;
      if( delta<0 && cnt<(u64)(-delta) ){ rc = SQLITE_CORRUPT; }
      else{
        u64 newCnt = delta<0 ? cnt - (u64)(-delta) : cnt + (u64)delta;
        if( i==idx1 && pReplaceKey ){ pKey = pReplaceKey; nKey = nReplaceKey; }
        else prollyNodeKey(pNode, i, &pKey, &nKey);
        rc = prollyNodeBuilderAddWithCount(&b, pKey, nKey, pH->data, PROLLY_HASH_SIZE, newCnt);
      }
    }else{
      rc = appendNodeEntryToBuilder(&b, pNode, i, cnt);
    }
  }
  if( rc==SQLITE_OK ) rc = prollyNodeBuilderFinish(&b, ppData, pnData);
  prollyNodeBuilderFree(&b);
  return rc;
}

static int patchAndWriteInternal(
  ProllyMutator *pMut, ProllyCacheEntry *pEntry,
  int idx1, const ProllyHash *pHash1, int delta1,
  int idx2, const ProllyHash *pHash2, int delta2,
  const u8 *pReplaceKey, int nReplaceKey, ProllyHash *pOut
){
  u8 *pData = 0;
  int nData = 0;
  u64 dirty = 0;
  const ProllyNode *pNode = &pEntry->node;
  const ProllyNode *pParsed;
  int rc = buildPatchedInternalNode(pMut, pNode, idx1, pHash1, delta1,
      idx2, pHash2, delta2, pReplaceKey, nReplaceKey, &pData, &nData, &dirty);
  if( rc!=SQLITE_OK ) return rc;
  pParsed = (dirty && (!pReplaceKey || (pNode->flags & PROLLY_NODE_INTKEY))) ? pNode : 0;
  return writeOwnedNodeEx(pMut->pStore, pMut->pCache, pEntry, dirty, pParsed, pData, nData, pOut);
}

static int rewriteAncestorSpine(
  ProllyMutator *pMut, ProllyCursor *pCur, int level,
  ProllyHash *pChildHash, int countDelta, const u8 *pReplaceKey, int nReplaceKey
){
  while( level>0 ){
    ProllyHash parentHash;
    int rc;
    level--;
    rc = patchAndWriteInternal(pMut, pCur->aLevel[level].pEntry,
        pCur->aLevel[level].idx, pChildHash, countDelta,
        -1, 0, 0, pReplaceKey, nReplaceKey, &parentHash);
    if( rc!=SQLITE_OK ) return rc;
    *pChildHash = parentHash;
  }
  return SQLITE_OK;
}

static int seekEditCursor(ProllyMutator *pMut, const ProllyMutMapEntry *pEdit,
                          ProllyCursor *pCur, int *pRes){
  int rc, res = 0;
  prollyCursorInit(pCur, pMut->pStore, pMut->pCache, &pMut->oldRoot, pMut->flags);
  rc = (pMut->flags & PROLLY_NODE_INTKEY)
     ? prollyCursorSeekInt(pCur, prollyMutMapEntryIntKey(pEdit), &res)
     : prollyCursorSeekBlob(pCur, pEdit->pKey, pEdit->nKey, &res);
  if( rc!=SQLITE_OK ) return rc;
  if( pCur->eState!=PROLLY_CURSOR_VALID ) return SQLITE_NOTFOUND;
  *pRes = res;
  return SQLITE_OK;
}

static int prepareSingleEditCursor(ProllyMutator *pMut, u8 expectedOp,
  ProllyMutMapEntry **ppEdit, ProllyCursor *pCur, int *pRes
){
  ProllyMutMapEntry *pEdit;
  int rc, res = 0;
  if( !pMut->pCache || prollyHashIsEmpty(&pMut->oldRoot)
   || prollyMutMapCount(pMut->pEdits)!=1 ) return SQLITE_NOTFOUND;
  pEdit = &pMut->pEdits->aEntries[0];
  /* No-rechunk builders copy pVal verbatim; a symbolic zero tail needs the chunker. */
  if( pEdit->op!=expectedOp || (expectedOp==PROLLY_EDIT_INSERT && pEdit->nZeroTail)
   || ((pMut->flags & PROLLY_NODE_INTKEY) && pEdit->nKey!=8) ) return SQLITE_NOTFOUND;
  rc = seekEditCursor(pMut, pEdit, pCur, &res);
  if( rc!=SQLITE_OK ){ prollyCursorClose(pCur); return rc; }
  *ppEdit = pEdit;
  if( pRes ) *pRes = res;
  return SQLITE_OK;
}

static int compareEditToCursorKey(const ProllyMutator *pMut,
  const ProllyMutMapEntry *pEdit, ProllyCursor *pCur
){
  if( pMut->flags & PROLLY_NODE_INTKEY ){
    i64 a = prollyMutMapEntryIntKey(pEdit), b = prollyCursorIntKey(pCur);
    return a<b ? -1 : (a>b ? 1 : 0);
  }
  {
    const u8 *pCurKey;
    int nCurKey;
    prollyCursorKey(pCur, &pCurKey, &nCurKey);
    return prollyKeyCmp(pEdit->pKey, pEdit->nKey, pCurKey, nCurKey);
  }
}

static int writeAndFreeBuilderNode(ProllyMutator *pMut, ProllyNodeBuilder *pB,
                                   int rc, ProllyHash *pOut){
  if( rc==SQLITE_OK ) rc = writeBuilderNode(pMut->pStore, pMut->pCache, pB, pOut);
  prollyNodeBuilderFree(pB);
  return rc;
}

static int checkLeafEditItem(
  int *pOutIdx, int totalOut, i64 *pBytes,
  const u8 *pKey, int nKey, int nVal, int requireFinalBoundary
){
  i64 thisSize = PROLLY_NODE_ENTRY_BYTES(0, nKey, nVal);
  int outIdx = (*pOutIdx)++, isBoundary;
  *pBytes += thisSize;
  isBoundary = chunkBoundary(outIdx + 1, *pBytes, thisSize, pKey, nKey, 0);
  if( outIdx<totalOut - 1 && isBoundary ) return 0;
  if( outIdx==totalOut - 1 && requireFinalBoundary && !isBoundary ) return 0;
  return 1;
}

static int leafEditKeepsChunkShape(
  const ProllyNode *pLeaf, int delIdx, int insIdx, int insRes,
  const ProllyMutMapEntry *pIns, int requireFinalBoundary
){
  int totalOut = (int)pLeaf->nItems - (delIdx>=0 ? 1 : 0)
               + (insIdx>=0 && insRes!=0 ? 1 : 0);
  int firstEdit = 0, outIdx = 0, i;
  i64 nBytes = 0;

  if( totalOut<=0 ) return 0;
  if( pLeaf->nDataPhys==pLeaf->nData && pLeaf->nValuePrefix==0 ){
    if( delIdx>=0 && insIdx>=0 ) firstEdit = delIdx<insIdx ? delIdx : insIdx;
    else if( delIdx>=0 ) firstEdit = delIdx;
    else if( insIdx>=0 ) firstEdit = insIdx;
    if( firstEdit>0 ){
      outIdx = firstEdit;
      nBytes = (i64)PROLLY_GET_U32((const u8*)&pLeaf->aKeyOff[firstEdit])
             + (i64)PROLLY_GET_U32((const u8*)&pLeaf->aValOff[firstEdit])
             + (i64)firstEdit * 8;
    }
  }
  for(i=firstEdit; i<(int)pLeaf->nItems; i++){
    if( insIdx>=0 && insRes!=0 && i==insIdx
     && !checkLeafEditItem(&outIdx, totalOut, &nBytes, pIns->pKey,
                           pIns->nKey, pIns->nVal, requireFinalBoundary) ) return 0;
    if( i==delIdx ) continue;
    if( insIdx>=0 && insRes==0 && i==insIdx ){
      if( !checkLeafEditItem(&outIdx, totalOut, &nBytes, pIns->pKey,
                             pIns->nKey, pIns->nVal, requireFinalBoundary) ) return 0;
    }else{
      const u8 *pK, *pV;
      int nK, nV;
      prollyNodeKey(pLeaf, i, &pK, &nK);
      prollyNodeValue(pLeaf, i, &pV, &nV);
      (void)pV;
      if( !checkLeafEditItem(&outIdx, totalOut, &nBytes, pK, nK, nV,
                             requireFinalBoundary) ) return 0;
    }
  }
  assert( outIdx==totalOut );
  return 1;
}

static void writeSplicedOffsets(
  u8 *pOut, const u32 *aOff, int nOld, int idx, int isInsert, u32 delta
){
  int i;
  memcpy(pOut, aOff, (size_t)(idx + 1) * 4);
  if( isInsert ){
    for(i=idx; i<=nOld; i++){
      PROLLY_PUT_U32(pOut + (i + 1) * 4, PROLLY_GET_U32((const u8*)&aOff[i]) + delta);
    }
  }else{
    for(i=idx + 1; i<nOld; i++){
      PROLLY_PUT_U32(pOut + i * 4, PROLLY_GET_U32((const u8*)&aOff[i + 1]) - delta);
    }
  }
}

static u8 *copySplicedBytes(
  u8 *pCur, const u8 *pSrc, u32 off0, u32 off1, u32 nOldTotal,
  const u8 *pAdd, u32 nAdd
){
  if( off0>0 ){ memcpy(pCur, pSrc, off0); pCur += off0; }
  if( nAdd>0 ){ memcpy(pCur, pAdd, nAdd); pCur += nAdd; }
  if( nOldTotal>off1 ){ memcpy(pCur, pSrc + off1, nOldTotal - off1); pCur += nOldTotal - off1; }
  return pCur;
}

static int spliceLeafSingle(
  const ProllyNode *pLeaf, u8 flags, int idx, const ProllyMutMapEntry *pIns,
  u8 **ppData, int *pnData
){
  int isIns = (pIns!=0), nOld = (int)pLeaf->nItems;
  int nNew = isIns ? nOld + 1 : nOld - 1;
  u32 nOldK = PROLLY_GET_U32((const u8*)&pLeaf->aKeyOff[nOld]);
  u32 nOldV = PROLLY_GET_U32((const u8*)&pLeaf->aValOff[nOld]);
  u32 k0 = PROLLY_GET_U32((const u8*)&pLeaf->aKeyOff[idx]);
  u32 v0 = PROLLY_GET_U32((const u8*)&pLeaf->aValOff[idx]);
  u32 k1 = isIns ? k0 : PROLLY_GET_U32((const u8*)&pLeaf->aKeyOff[idx + 1]);
  u32 v1 = isIns ? v0 : PROLLY_GET_U32((const u8*)&pLeaf->aValOff[idx + 1]);
  u32 dk = isIns ? (u32)pIns->nKey : (k1 - k0);
  u32 dv = isIns ? (u32)pIns->nVal : (v1 - v0);
  i64 nNewK = isIns ? ((i64)nOldK + dk) : ((i64)nOldK - dk);
  i64 nNewV = isIns ? ((i64)nOldV + dv) : ((i64)nOldV - dv);
  i64 nOff = (i64)(nNew + 1) * 4, nTotal = 8 + nOff * 2 + nNewK + nNewV;
  u8 *pBuf, *pCur;

  if( nNew<=0 || nNew>PROLLY_NODE_MAX_ITEMS
   || nTotal>(i64)0x7fffffff - PROLLY_NODE_BUFFER_SLOP ){
    return SQLITE_TOOBIG;
  }
  pBuf = (u8*)sqlite3_malloc((int)nTotal + PROLLY_NODE_BUFFER_SLOP);
  if( !pBuf ) return SQLITE_NOMEM;
  memcpy(pBuf, pLeaf->pData, 8);
  PROLLY_PUT_U16(pBuf + 5, (u16)nNew);
  pBuf[7] = (u8)(flags & (u8)~PROLLY_NODE_SUBTREE_COUNTS);
  pCur = pBuf + 8;
  writeSplicedOffsets(pCur, pLeaf->aKeyOff, nOld, idx, isIns, dk);
  pCur += nOff;
  if( nNewV==0 ) memset(pCur, 0, (size_t)nOff);
  else writeSplicedOffsets(pCur, pLeaf->aValOff, nOld, idx, isIns, dv);
  pCur += nOff;
  pCur = copySplicedBytes(pCur, pLeaf->pKeyData, k0, k1, nOldK,
                          isIns ? pIns->pKey : 0, isIns ? dk : 0);
  if( nNewV>0 ){
    pCur = copySplicedBytes(pCur, pLeaf->pValData, v0, v1, nOldV,
                            isIns ? pIns->pVal : 0, isIns ? dv : 0);
  }
  memset(pCur, 0, PROLLY_NODE_BUFFER_SLOP);
  *ppData = pBuf;
  *pnData = (int)nTotal;
  return SQLITE_OK;
}

static int buildEditedLeaf(
  const ProllyNode *pLeaf, u8 flags, int delIdx, int insIdx, int insRes,
  const ProllyMutMapEntry *pIns, u8 **ppData, int *pnData, u64 *pDirty
){
  ProllyNodeBuilder b;
  int rc = SQLITE_OK, i;
  int bFlat = (pLeaf->level==0 && pLeaf->nDataPhys==pLeaf->nData
            && pLeaf->nValuePrefix==0
            && (const u8*)pLeaf->aKeyOff==pLeaf->pData + 8);
  *ppData = 0; *pnData = 0; *pDirty = 0;
  if( bFlat && delIdx>=0 && insIdx<0 && pLeaf->nItems>=2 ){
    return spliceLeafSingle(pLeaf, flags, delIdx, 0, ppData, pnData);
  }
  if( bFlat && delIdx<0 && insIdx>=0 && insRes!=0 ){
    return spliceLeafSingle(pLeaf, flags, insIdx, pIns, ppData, pnData);
  }
  if( delIdx<0 && insIdx>=0 && insRes==0 ){
    const u8 *pOldVal;
    int nOldVal;
    prollyNodeValue(pLeaf, insIdx, &pOldVal, &nOldVal);
    if( nOldVal==pIns->nVal ){
      u8 *pData = copyNodeData(pLeaf);
      if( pData ){
        if( pIns->nVal>0 ){
          int valOff = (int)(pOldVal - pLeaf->pData);
          memcpy(pData + valOff, pIns->pVal, pIns->nVal);
          *pDirty = prollyHashDirtyRange(valOff, pIns->nVal);
        }
        *ppData = pData; *pnData = pLeaf->nData;
        return SQLITE_OK;
      }
    }
  }
  prollyNodeBuilderInit(&b, 0, flags);
  for(i=0; rc==SQLITE_OK && i<(int)pLeaf->nItems; i++){
    if( insIdx>=0 && insRes!=0 && i==insIdx ){
      rc = prollyNodeBuilderAdd(&b, pIns->pKey, pIns->nKey,
                                pIns->pVal, pIns->nVal);
    }
    if( rc!=SQLITE_OK || i==delIdx ) continue;
    if( insIdx>=0 && insRes==0 && i==insIdx ){
      rc = prollyNodeBuilderAdd(&b, pIns->pKey, pIns->nKey,
                                pIns->pVal, pIns->nVal);
    }else{
      rc = appendNodeEntryToBuilder(&b, pLeaf, i, 0);
    }
  }
  if( rc==SQLITE_OK ) rc = prollyNodeBuilderFinish(&b, ppData, pnData);
  prollyNodeBuilderFree(&b);
  return rc;
}

static int applySingleLeafEdit(
  ProllyMutator *pMut, ProllyCursor *pCur,
  int delIdx, int insIdx, int insRes, const ProllyMutMapEntry *pIns,
  int bValidateShape, int countDelta
){
  int level = pCur->iLevel, nLeafData = 0, rc;
  ProllyCacheEntry *pEntry = pCur->aLevel[level].pEntry;
  const ProllyNode *pLeaf = &pEntry->node;
  u8 *pLeafData = 0;
  u64 dirty = 0;
  ProllyHash childHash;
  if( bValidateShape
   && !leafEditKeepsChunkShape(pLeaf, delIdx, insIdx, insRes, pIns,
                               !cursorLeafIsRightmost(pCur)) ){
    return SQLITE_NOTFOUND;
  }
  rc = buildEditedLeaf(pLeaf, pMut->flags, delIdx, insIdx, insRes, pIns,
                       &pLeafData, &nLeafData, &dirty);
  if( rc!=SQLITE_OK ) return rc;
  rc = writeOwnedNodeEx(pMut->pStore, pMut->pCache, pEntry, dirty,
                        dirty ? pLeaf : 0, pLeafData, nLeafData, &childHash);
  if( rc==SQLITE_OK ){
    rc = rewriteAncestorSpine(pMut, pCur, level, &childHash, countDelta, 0, 0);
  }
  if( rc==SQLITE_OK ) pMut->newRoot = childHash;
  return rc;
}

static int applyAppendSingleNoSplit(
  ProllyMutator *pMut,
  ProllyCursor *pCur,
  const ProllyMutMapEntry *pEdit
){
  ProllyHash childHash;
  const u8 *pNewKey = pEdit->pKey;
  int nNewKey = pEdit->nKey;
  int level = pCur->iLevel;
  const ProllyNode *pLeaf = &pCur->aLevel[level].pEntry->node;
  int rc;

  if( nodeEndsAtChunkBoundary(pLeaf) ){
    ProllyNodeBuilder b;
    int j;
    for(j=0; j<level; j++){
      if( nodeEndsAtChunkBoundary(&pCur->aLevel[j].pEntry->node) ){
        return SQLITE_NOTFOUND;
      }
    }
    prollyNodeBuilderInit(&b, 0, pMut->flags);
    rc = prollyNodeBuilderAdd(&b, pNewKey, nNewKey, pEdit->pVal, pEdit->nVal);
    rc = writeAndFreeBuilderNode(pMut, &b, rc, &childHash);
    if( rc!=SQLITE_OK ) return rc;
    if( level==0 ){
      const u8 *pOldKey;
      int nOldKey;
      prollyNodeKey(pLeaf, (int)pLeaf->nItems - 1, &pOldKey, &nOldKey);
      prollyNodeBuilderInit(&b, 1, pMut->flags);
      rc = prollyNodeBuilderAddWithCount(&b, pOldKey, nOldKey,
          pMut->oldRoot.data, PROLLY_HASH_SIZE, (u64)pLeaf->nItems);
      if( rc==SQLITE_OK ){
        rc = prollyNodeBuilderAddWithCount(&b, pNewKey, nNewKey,
            childHash.data, PROLLY_HASH_SIZE, 1);
      }
      rc = writeAndFreeBuilderNode(pMut, &b, rc, &childHash);
      if( rc==SQLITE_OK ) pMut->newRoot = childHash;
      return rc;
    }else{
      const ProllyNode *pParent = &pCur->aLevel[level - 1].pEntry->node;
      ProllyHash parentHash;
      int i;
      if( appendWouldSplitNode(pParent, pNewKey, nNewKey, PROLLY_HASH_SIZE) ){
        return SQLITE_NOTFOUND;
      }
      prollyNodeBuilderInit(&b, (u8)pParent->level, pMut->flags);
      for(i=0; rc==SQLITE_OK && i<(int)pParent->nItems; i++){
        u64 cnt = 0;
        rc = parentChildSubtreeCount(pMut->pStore, pMut->pCache, pParent, i, &cnt);
        if( rc==SQLITE_OK ) rc = appendNodeEntryToBuilder(&b, pParent, i, cnt);
      }
      if( rc==SQLITE_OK ){
        rc = prollyNodeBuilderAddWithCount(&b, pNewKey, nNewKey,
                                           childHash.data, PROLLY_HASH_SIZE, 1);
      }
      rc = writeAndFreeBuilderNode(pMut, &b, rc, &parentHash);
      if( rc!=SQLITE_OK ) return rc;
      childHash = parentHash;
      level--;
    }
  }else{
    u8 *pLeafData = 0;
    int nLeafData = 0;
    if( pLeaf->level!=0 || pLeaf->nDataPhys!=pLeaf->nData
     || pLeaf->nValuePrefix!=0 || (const u8*)pLeaf->aKeyOff!=pLeaf->pData + 8
     || appendWouldSplitNode(pLeaf, pNewKey, nNewKey, pEdit->nVal) ){
      return SQLITE_NOTFOUND;
    }
    rc = spliceLeafSingle(pLeaf, pMut->flags, (int)pLeaf->nItems, pEdit,
                          &pLeafData, &nLeafData);
    if( rc!=SQLITE_OK ) return rc;
    rc = writeOwnedNode(pMut->pStore, pMut->pCache, pLeafData, nLeafData,
                        &childHash);
    if( rc!=SQLITE_OK ) return rc;
  }
  rc = rewriteAncestorSpine(pMut, pCur, level, &childHash, 1, pNewKey, nNewKey);
  if( rc==SQLITE_OK ) pMut->newRoot = childHash;
  return rc;
}

static int tryInsertOrReplaceSingleNoRechunk(ProllyMutator *pMut){
  ProllyMutMapEntry *pEdit;
  ProllyCursor cur;
  const ProllyNode *pLeaf;
  int idx, rc, res = 0, bValidate = 1, countDelta = 1;

  rc = prepareSingleEditCursor(pMut, PROLLY_EDIT_INSERT, &pEdit, &cur, &res);
  if( rc!=SQLITE_OK ) return rc;
  pLeaf = &cur.aLevel[cur.iLevel].pEntry->node;
  idx = cur.aLevel[cur.iLevel].idx;
  if( res==0 ){
    const u8 *pOldVal;
    int nOldVal;
    prollyNodeValue(pLeaf, idx, &pOldVal, &nOldVal);
    (void)pOldVal;
    bValidate = (nOldVal!=pEdit->nVal);
    countDelta = 0;
  }else{
    int cmp = compareEditToCursorKey(pMut, pEdit, &cur);
    if( cmp>0 && cursorLeafIsRightmost(&cur) && idx==(int)pLeaf->nItems - 1 ){
      rc = applyAppendSingleNoSplit(pMut, &cur, pEdit);
      prollyCursorClose(&cur);
      return rc;
    }
    if( cmp>=0 || idx<0 || idx>=(int)pLeaf->nItems ){
      prollyCursorClose(&cur);
      return SQLITE_NOTFOUND;
    }
  }
  rc = applySingleLeafEdit(pMut, &cur, -1, idx, res, pEdit,
                           bValidate, countDelta);
  prollyCursorClose(&cur);
  return rc;
}

static int tryDeleteSingleNoRechunk(ProllyMutator *pMut){
  ProllyMutMapEntry *pEdit;
  ProllyCursor cur;
  const ProllyNode *pLeaf;
  int idx, rc, res = 0;

  rc = prepareSingleEditCursor(pMut, PROLLY_EDIT_DELETE, &pEdit, &cur, &res);
  if( rc!=SQLITE_OK ) return rc;
  pLeaf = &cur.aLevel[cur.iLevel].pEntry->node;
  idx = cur.aLevel[cur.iLevel].idx;
  if( res!=0 || pLeaf->nItems<=1 || idx==(int)pLeaf->nItems - 1 ){
    prollyCursorClose(&cur);
    return SQLITE_NOTFOUND;
  }
  rc = applySingleLeafEdit(pMut, &cur, idx, -1, 0, 0, 1, -1);
  prollyCursorClose(&cur);
  return rc;
}

static int applyPairDistinctLeaves(
  ProllyMutator *pMut, ProllyCursor *pDelCur, ProllyCursor *pInsCur,
  const ProllyMutMapEntry *pIns, int insRes, int lca
){
  int leafDepth = pDelCur->iLevel;
  const ProllyNode *pDelLeaf = &pDelCur->aLevel[leafDepth].pEntry->node;
  const ProllyNode *pInsLeaf = &pInsCur->aLevel[leafDepth].pEntry->node;
  int delIdx = pDelCur->aLevel[leafDepth].idx;
  int insIdx = pInsCur->aLevel[leafDepth].idx;
  int insDelta = (insRes==0) ? 0 : 1, bInsSameSize = 0, nData = 0, lvl, rc;
  u8 *pData = 0;
  ProllyHash delHash, insHash, lcaHash;

  /* Validate both leaves before allocating or staging any chunks. */
  if( !leafEditKeepsChunkShape(pDelLeaf, delIdx, -1, 0, 0,
                               !cursorLeafIsRightmost(pDelCur)) ){
    return SQLITE_NOTFOUND;
  }
  if( insRes==0 ){
    const u8 *pOldVal;
    int nOldVal;
    prollyNodeValue(pInsLeaf, insIdx, &pOldVal, &nOldVal);
    (void)pOldVal;
    bInsSameSize = (nOldVal==pIns->nVal);
  }
  if( !bInsSameSize
   && !leafEditKeepsChunkShape(pInsLeaf, -1, insIdx, insRes, pIns,
                               !cursorLeafIsRightmost(pInsCur)) ){
    return SQLITE_NOTFOUND;
  }

  {
    u64 dirty = 0;
    ProllyCacheEntry *pInsEntry = pInsCur->aLevel[leafDepth].pEntry;
    rc = buildEditedLeaf(pDelLeaf, pMut->flags, delIdx, -1, 0, 0,
                         &pData, &nData, &dirty);
    if( rc==SQLITE_OK ){
      rc = writeOwnedNode(pMut->pStore, pMut->pCache, pData, nData, &delHash);
    }
    if( rc==SQLITE_OK ){
      rc = buildEditedLeaf(pInsLeaf, pMut->flags, -1, insIdx, insRes, pIns,
                           &pData, &nData, &dirty);
      if( rc==SQLITE_OK ){
        rc = writeOwnedNodeEx(pMut->pStore, pMut->pCache, pInsEntry, dirty,
                              dirty ? pInsLeaf : 0, pData, nData, &insHash);
      }
    }
  }
  if( rc!=SQLITE_OK ) return rc;

  for(lvl=leafDepth - 1; lvl>lca; lvl--){
    rc = patchAndWriteInternal(pMut, pDelCur->aLevel[lvl].pEntry,
                               pDelCur->aLevel[lvl].idx, &delHash, -1,
                               -1, 0, 0, 0, 0, &delHash);
    if( rc==SQLITE_OK ){
      rc = patchAndWriteInternal(pMut, pInsCur->aLevel[lvl].pEntry,
                                 pInsCur->aLevel[lvl].idx, &insHash, insDelta,
                                 -1, 0, 0, 0, 0, &insHash);
    }
    if( rc!=SQLITE_OK ) return rc;
  }

  rc = patchAndWriteInternal(pMut, pDelCur->aLevel[lca].pEntry,
                             pDelCur->aLevel[lca].idx, &delHash, -1,
                             pInsCur->aLevel[lca].idx, &insHash, insDelta,
                             0, 0, &lcaHash);
  if( rc==SQLITE_OK && lca>0 ){
    rc = rewriteAncestorSpine(pMut, pDelCur, lca, &lcaHash,
                              -1 + insDelta, 0, 0);
  }
  if( rc==SQLITE_OK ) pMut->newRoot = lcaHash;
  return rc;
}

static int tryDeleteInsertPairNoRechunk(ProllyMutator *pMut){
  ProllyMutMapEntry *pDel = 0, *pIns = 0;
  ProllyCursor delCur, insCur;
  const ProllyNode *pDelLeaf, *pInsLeaf;
  int delRes = 0, insRes = 0, delIdx, insIdx, leafDepth, lca = -1, i, rc;

  if( !pMut->pCache || prollyHashIsEmpty(&pMut->oldRoot)
   || prollyMutMapCount(pMut->pEdits)!=2 ) return SQLITE_NOTFOUND;
  for(i=0; i<2; i++){
    ProllyMutMapEntry *pE = &pMut->pEdits->aEntries[i];
    if( pE->op==PROLLY_EDIT_DELETE && !pDel ) pDel = pE;
    else if( pE->op==PROLLY_EDIT_INSERT && !pIns ) pIns = pE;
    else return SQLITE_NOTFOUND;
  }
  if( !pDel || !pIns || pIns->nZeroTail
   || ((pMut->flags & PROLLY_NODE_INTKEY) && (pDel->nKey!=8 || pIns->nKey!=8))
   || prollyKeyCmp(pDel->pKey, pDel->nKey, pIns->pKey, pIns->nKey)==0 ){
    return SQLITE_NOTFOUND;
  }

  memset(&delCur, 0, sizeof(delCur));
  memset(&insCur, 0, sizeof(insCur));
  rc = seekEditCursor(pMut, pDel, &delCur, &delRes);
  if( rc!=SQLITE_OK ) goto pair_out;
  leafDepth = delCur.iLevel;
  pDelLeaf = &delCur.aLevel[leafDepth].pEntry->node;
  delIdx = delCur.aLevel[leafDepth].idx;
  if( delRes!=0 || pDelLeaf->nItems<=1 || delIdx==(int)pDelLeaf->nItems - 1 ){
    rc = SQLITE_NOTFOUND;
    goto pair_out;
  }

  rc = seekEditCursor(pMut, pIns, &insCur, &insRes);
  if( rc!=SQLITE_OK ) goto pair_out;
  pInsLeaf = &insCur.aLevel[leafDepth].pEntry->node;
  insIdx = insCur.aLevel[leafDepth].idx;
  if( insCur.iLevel!=leafDepth || insIdx<0 || insIdx>=(int)pInsLeaf->nItems
   || (insRes!=0 && compareEditToCursorKey(pMut, pIns, &insCur)>=0) ){
    rc = SQLITE_NOTFOUND;
    goto pair_out;
  }

  for(i=0; i<leafDepth; i++){
    if( delCur.aLevel[i].idx!=insCur.aLevel[i].idx ){ lca = i; break; }
  }
  if( lca<0 ){
    rc = applySingleLeafEdit(pMut, &delCur, delIdx, insIdx, insRes, pIns,
                             1, insRes==0 ? -1 : 0);
  }else{
    rc = applyPairDistinctLeaves(pMut, &delCur, &insCur, pIns, insRes, lca);
  }
pair_out:
  prollyCursorClose(&insCur);
  prollyCursorClose(&delCur);
  return rc;
}

static int mutmapHasOnlyInserts(ProllyMutMap *pMap){
  int i;
  if( prollyMutMapIsEmpty(pMap) ) return 0;
  for(i=0; i<prollyMutMapCount(pMap); i++){
    if( pMap->aEntries[i].op!=PROLLY_EDIT_INSERT ){
      return 0;
    }
  }
  return 1;
}

static int batchReplacementProbe(ProllyMutator *pMut){
  ProllyCursor cur;
  int nEdits = prollyMutMapCount(pMut->pEdits);
  int nProbe = nEdits < 16 ? nEdits : 16;
  int i;
  int rc = SQLITE_OK;

  prollyCursorInit(&cur, pMut->pStore, pMut->pCache, &pMut->oldRoot,
                   pMut->flags);
  for(i=0; i<nProbe; i++){
    ProllyMutMapEntry *pEdit;
    int idx = (int)(((i64)i * nEdits) / nProbe);
    int res = 0;
    rc = prollyMutMapEntryAt(pMut->pEdits, idx, &pEdit);
    if( rc!=SQLITE_OK ) break;
    if( pMut->flags & PROLLY_NODE_INTKEY ){
      rc = prollyCursorSeekInt(&cur, prollyMutMapEntryIntKey(pEdit), &res);
    }else{
      rc = prollyCursorSeekBlob(&cur, pEdit->pKey, pEdit->nKey, &res);
    }
    if( rc!=SQLITE_OK || res!=0 || !prollyCursorIsValid(&cur) ){
      if( rc==SQLITE_OK ) rc = SQLITE_NOTFOUND;
      break;
    }
    {
      const u8 *pOldVal;
      int nOldVal;
      prollyCursorValue(&cur, &pOldVal, &nOldVal);
      (void)pOldVal;
      if( pEdit->nZeroTail || pEdit->nVal!=nOldVal ){
        rc = SQLITE_NOTFOUND;
        break;
      }
    }
  }
  prollyCursorClose(&cur);
  return rc;
}

static int tryReplaceBatchLeafDirect(
  ProllyMutator *pMut,
  const ProllyNode *pLeaf,
  ProllyMutMapIter *pIter,
  int isLast,
  ProllyHash *pHash,
  int *pChanged,
  u8 **ppData
){
  ProllyMutMapIter iter = *pIter;
  u8 *pData = 0;
  const u8 *pLastKey;
  int nLastKey;
  int nChanged = 0;
  int nCopied = 0;
  int i = -1;
  int rc;
  ProllyStats *pStats;

  pStats = pMut->pCache ? pMut->pCache->pStats : 0;
  if( !pStats && pMut->pEdits ) pStats = pMut->pEdits->pStats;
  if( pLeaf->nItems==0
   || (pLeaf->nDataPhys!=pLeaf->nData && !pLeaf->nValuePrefix) ){
    return SQLITE_NOTFOUND;
  }
  prollyNodeKey(pLeaf, pLeaf->nItems - 1, &pLastKey, &nLastKey);
  while( prollyMutMapIterValid(&iter) ){
    ProllyMutMapEntry *pEd = prollyMutMapIterEntry(&iter);
    const u8 *pVal;
    int nVal, nAvail;
    int res = 1;
    if( ++i<(int)pLeaf->nItems ){
      const u8 *pKey;
      int nKey;
      prollyNodeKey(pLeaf, i, &pKey, &nKey);
      res = prollyKeyCmp(pEd->pKey, pEd->nKey, pKey, nKey);
    }
    if( res!=0 ){
      if( prollyKeyCmp(pEd->pKey, pEd->nKey, pLastKey, nLastKey)>0 ) break;
      if( pLeaf->flags & PROLLY_NODE_INTKEY ){
        i = prollyNodeSearchInt(pLeaf, prollyMutMapEntryIntKey(pEd), &res,
                                pStats);
      }else{
        i = prollyNodeSearchBlob(pLeaf, pEd->pKey, pEd->nKey, &res, pStats);
      }
    }
    if( res!=0 || pEd->op!=PROLLY_EDIT_INSERT || pEd->nZeroTail ){
      sqlite3_free(pData);
      return SQLITE_NOTFOUND;
    }
    if( pLeaf->nValuePrefix && i!=nChanged ){
      sqlite3_free(pData);
      return SQLITE_NOTFOUND;
    }
    prollyNodeValueSpan(pLeaf, i, &pVal, &nVal, &nAvail);
    if( pEd->nVal!=nVal ){
      sqlite3_free(pData);
      return SQLITE_NOTFOUND;
    }
    if( !pData ){
      sqlite3BeginBenignMalloc();
      pData = sqlite3_malloc(pLeaf->nData);
      sqlite3EndBenignMalloc();
      if( !pData ) return SQLITE_NOTFOUND;
    }
    {
      int iVal = (int)(pLeaf->pValData-pLeaf->pData)
               + (int)PROLLY_GET_U32((const u8*)&pLeaf->aValOff[i]);
      if( iVal>nCopied ){
        memcpy(pData+nCopied, pLeaf->pData+nCopied, iVal-nCopied);
      }
      if( nVal>0 ) memcpy(pData+iVal, pEd->pVal, nVal);
      nCopied = iVal+nVal;
    }
    nChanged++;
    prollyMutMapIterNext(&iter);
  }
  if( (isLast && prollyMutMapIterValid(&iter))
   || (pLeaf->nValuePrefix && nChanged!=pLeaf->nItems) ){
    sqlite3_free(pData);
    return SQLITE_NOTFOUND;
  }
  if( nChanged ){
    if( nCopied<pLeaf->nData ){
      memcpy(pData+nCopied, pLeaf->pData+nCopied, pLeaf->nData-nCopied);
    }
    if( ppData ){
      *ppData = pData;
    }else{
      rc = writeOwnedNode(pMut->pStore, 0, pData, pLeaf->nData, pHash);
      if( rc!=SQLITE_OK ) return rc;
    }
    pData = 0;
    prollyStatAdd(pStats, nPendingMerge, nChanged);
  }
  sqlite3_free(pData);
  *pIter = iter;
  *pChanged = nChanged!=0;
  return SQLITE_OK;
}

static int replaceBatchLeafNoRechunk(
  ProllyMutator *pMut,
  const ProllyNode *pLeaf,
  ProllyMutMapIter *pIter,
  int isLast,
  ProllyHash *pHash,
  int *pChanged,
  u8 **ppData,
  int *pnData
){
  ProllyNodeBuilder b;
  int rc = SQLITE_OK;
  int changed = 0;
  int sizeChanged = 0;
  int i;

  rc = tryReplaceBatchLeafDirect(pMut, pLeaf, pIter, isLast,
                                 pHash, pChanged, ppData);
  if( rc!=SQLITE_NOTFOUND ){
    if( ppData && *ppData ) *pnData = pLeaf->nData;
    return rc;
  }

  prollyNodeBuilderInit(&b, 0, pMut->flags);
  for(i=0; i<(int)pLeaf->nItems; i++){
    const u8 *pCurKey;
    const u8 *pVal;
    int nCurKey;
    int nVal;
    ProllyMutMapEntry *pEd = 0;
    int cmp = 1;

    prollyNodeKey(pLeaf, i, &pCurKey, &nCurKey);
    prollyNodeValue(pLeaf, i, &pVal, &nVal);
    if( prollyMutMapIterValid(pIter) ){
      pEd = prollyMutMapIterEntry(pIter);
      cmp = prollyKeyCmp(pEd->pKey, pEd->nKey, pCurKey, nCurKey);
    }
    if( cmp<0 ){
      prollyNodeBuilderFree(&b);
      return SQLITE_NOTFOUND;
    }else if( cmp==0 ){
      if( pEd->nZeroTail ){
        prollyNodeBuilderFree(&b);
        return SQLITE_NOTFOUND;
      }
      rc = prollyNodeBuilderAdd(&b, pCurKey, nCurKey,
                                pEd->pVal, pEd->nVal);
      changed = 1;
      if( pEd->nVal!=nVal ) sizeChanged = 1;
      prollyMutMapIterNext(pIter);
    }else{
      rc = prollyNodeBuilderAdd(&b, pCurKey, nCurKey, pVal, nVal);
    }
    if( rc!=SQLITE_OK ){
      prollyNodeBuilderFree(&b);
      return rc;
    }
  }

  if( isLast && prollyMutMapIterValid(pIter) ){
    prollyNodeBuilderFree(&b);
    return SQLITE_NOTFOUND;
  }

  if( changed && ppData ){
    u8 *pData = 0;
    int nData = 0;
    rc = prollyNodeBuilderFinish(&b, &pData, &nData);
    if( rc==SQLITE_OK && sizeChanged ){
      ProllyNode node;
      rc = prollyNodeParse(&node, pData, nData);
      if( rc==SQLITE_OK && !nodeHasSameChunkShape(&node, !isLast) ){
        rc = SQLITE_NOTFOUND;
      }
    }
    if( rc==SQLITE_OK ){
      *ppData = pData;
      *pnData = nData;
    }else{
      sqlite3_free(pData);
    }
  }else if( changed ){
    if( sizeChanged ){
      /* A length-changing replacement may move chunk boundaries. Validate and
      ** rechunk if they moved; history independence forbids freezing the old shape. */
      rc = finishAndWriteBuilderNode(pMut->pStore, 0, &b, !isLast, pHash);
    }else{
      rc = writeBuilderNode(pMut->pStore, 0, &b, pHash);
    }
  }
  prollyNodeBuilderFree(&b);
  if( rc!=SQLITE_OK ) return rc;
  *pChanged = changed;
  return SQLITE_OK;
}

#define REPLACE_BATCH_HELD 16

typedef struct ReplaceHeldLeaf ReplaceHeldLeaf;
struct ReplaceHeldLeaf {
  u8 *pData;
  int nData;
  int iHash;
};

static void freeHeldLeaves(ReplaceHeldLeaf *a, int n){
  int i;
  for(i=0; i<n; i++) sqlite3_free(a[i].pData);
}

/* Hash the held leaves as one SIMD batch, stage them in order, and patch
** each hash into its slot of the parent image. */
static int writeHeldLeaves(
  ChunkStore *pStore,
  ReplaceHeldLeaf *a,
  int n,
  u8 *pParent
){
  const u8 *apData[REPLACE_BATCH_HELD];
  int anData[REPLACE_BATCH_HELD];
  ProllyHash aHash[REPLACE_BATCH_HELD];
  int rc = SQLITE_OK;
  int i;
  for(i=0; i<n; i++){
    apData[i] = a[i].pData;
    anData[i] = a[i].nData;
  }
  if( n>0 ) prollyHashComputeMany(apData, anData, n, aHash);
  for(i=0; i<n && rc==SQLITE_OK; i++){
    rc = chunkStorePutHashed(pStore, a[i].pData, a[i].nData, &aHash[i]);
    if( rc==SQLITE_OK ){
      memcpy(pParent + a[i].iHash, aHash[i].data, PROLLY_HASH_SIZE);
    }
  }
  freeHeldLeaves(a, n);
  return rc;
}

static int replaceBatchNodeNoRechunk(
  ProllyMutator *pMut,
  const ProllyNode *pNode,
  ProllyMutMapIter *pIter,
  int isLast,
  ProllyHash *pHash,
  int *pChanged
){
  ProllyNodeBuilder b;
  ReplaceHeldLeaf aHeld[REPLACE_BATCH_HELD];
  int nHeld = 0;
  u8 *pData;
  int rc = SQLITE_OK;
  int changed = 0;
  int i;

  if( pNode->level==0 ){
    return replaceBatchLeafNoRechunk(pMut, pNode, pIter, isLast,
                                     pHash, pChanged, 0, 0);
  }

  prollyNodeBuilderInit(&b, pNode->level, pMut->flags);
  pData = copyNodeData(pNode);
  if( pData && !prollyNodeHasSubtreeCounts(pNode) ){
    sqlite3_free(pData);
    pData = 0;
  }
  for(i=0; i<(int)pNode->nItems; i++){
    const u8 *pBoundKey;
    const u8 *pChildVal;
    int nBoundKey;
    int nChildVal;
    int childIsLast = isLast && (i==(int)pNode->nItems - 1);
    int forceDescend = childIsLast && prollyMutMapIterValid(pIter);
    ProllyHash childHash;
    ProllyHash newChildHash;
    u64 childCount = 0;
    int childChanged = 0;
    u8 *pLeafData = 0;
    int nLeafData = 0;
    int bHold = pData!=0 && pNode->level==1;

    prollyNodeKey(pNode, i, &pBoundKey, &nBoundKey);
    prollyNodeValue(pNode, i, &pChildVal, &nChildVal);
    if( nChildVal!=PROLLY_HASH_SIZE ){
      rc = SQLITE_CORRUPT;
      goto batch_done;
    }
    memcpy(&childHash, pChildVal, PROLLY_HASH_SIZE);
    newChildHash = childHash;
    if( pData==0 ){
      rc = parentChildSubtreeCount(pMut->pStore, pMut->pCache,
                                   pNode, i, &childCount);
      if( rc!=SQLITE_OK ) goto batch_done;
    }

    if( forceDescend || subtreeHasEdits(pIter, pBoundKey, nBoundKey) ){
      ProllyCacheEntry *pChildEntry;

      pChildEntry = prollyCacheGetPrefix(pMut->pCache, &childHash, 0);
      rc = SQLITE_NOTFOUND;
      if( pChildEntry
       && (pChildEntry->node.level != pNode->level - 1
           || !prollyNodeKeyFlagsMatch(&pChildEntry->node, pMut->flags)) ){
        prollyCacheRelease(pMut->pCache, pChildEntry);
        pChildEntry = 0;
        rc = SQLITE_CORRUPT;
      }else if( pChildEntry && pChildEntry->node.nValuePrefix ){
        nLeafData = pChildEntry->node.nData;
        rc = tryReplaceBatchLeafDirect(pMut, &pChildEntry->node, pIter,
                                       childIsLast, &newChildHash,
                                       &childChanged,
                                       bHold ? &pLeafData : 0);
        prollyCacheRelease(pMut->pCache, pChildEntry);
        pChildEntry = 0;
      }
      if( rc==SQLITE_NOTFOUND ){
        if( !pChildEntry ){
          rc = prollyLoadNode(pMut->pStore, pMut->pCache,
                              &childHash, &pChildEntry);
        }else{
          rc = SQLITE_OK;
        }
        if( rc==SQLITE_OK ){
          if( pChildEntry->node.level != pNode->level - 1
           || !prollyNodeKeyFlagsMatch(&pChildEntry->node, pMut->flags) ){
            rc = SQLITE_CORRUPT;
          }else if( bHold && pChildEntry->node.level==0 ){
            rc = replaceBatchLeafNoRechunk(pMut, &pChildEntry->node, pIter,
                                           childIsLast, &newChildHash,
                                           &childChanged,
                                           &pLeafData, &nLeafData);
          }else{
            rc = replaceBatchNodeNoRechunk(pMut, &pChildEntry->node, pIter,
                                           childIsLast, &newChildHash,
                                           &childChanged);
          }
          prollyCacheRelease(pMut->pCache, pChildEntry);
        }
      }
      if( rc==SQLITE_OK && pLeafData ){
        aHeld[nHeld].pData = pLeafData;
        aHeld[nHeld].nData = nLeafData;
        aHeld[nHeld].iHash = (int)(pChildVal - pNode->pData);
        nHeld++;
        pLeafData = 0;
        if( nHeld==REPLACE_BATCH_HELD ){
          rc = writeHeldLeaves(pMut->pStore, aHeld, nHeld, pData);
          nHeld = 0;
        }
        childChanged = 0;
        changed = 1;
      }
      if( rc!=SQLITE_OK ){
        sqlite3_free(pLeafData);
        goto batch_done;
      }
      if( childChanged ){
        changed = 1;
        if( pData ){
          memcpy(pData + (pChildVal - pNode->pData), newChildHash.data,
                 PROLLY_HASH_SIZE);
        }
      }
    }

    if( pData==0 ){
      rc = prollyNodeBuilderAddWithCount(
          &b, pBoundKey, nBoundKey,
          (childChanged ? newChildHash.data : childHash.data),
          PROLLY_HASH_SIZE, childCount);
      if( rc!=SQLITE_OK ) goto batch_done;
    }
  }

  if( nHeld ){
    rc = writeHeldLeaves(pMut->pStore, aHeld, nHeld, pData);
    nHeld = 0;
    if( rc!=SQLITE_OK ) goto batch_done;
  }
  if( changed ){
    if( pData ){
      rc = writeOwnedNode(pMut->pStore, 0, pData, pNode->nData, pHash);
      pData = 0;
    }else{
      rc = writeBuilderNode(pMut->pStore, 0, &b, pHash);
    }
  }
batch_done:
  freeHeldLeaves(aHeld, nHeld);
  sqlite3_free(pData);
  prollyNodeBuilderFree(&b);
  if( rc!=SQLITE_OK ) return rc;
  *pChanged = changed;
  return SQLITE_OK;
}

static int tryReplaceBatchNoRechunk(ProllyMutator *pMut){
  ProllyMutMapIter iter;
  ProllyCacheEntry *pRootEntry = 0;
  u8 *pRootData = 0;
  ProllyNode rootNode, *pRootNode = 0;
  ProllyHash newRoot;
  int changed = 0, rc;

  if( !pMut->pCache || prollyHashIsEmpty(&pMut->oldRoot)
   || prollyMutMapCount(pMut->pEdits)<=1
   || !mutmapHasOnlyInserts(pMut->pEdits) ) return SQLITE_NOTFOUND;
  rc = batchReplacementProbe(pMut);
  if( rc!=SQLITE_OK ) return rc;
  rc = loadMutateRoot(pMut, &rootNode, &pRootNode, &pRootEntry, &pRootData);
  if( rc!=SQLITE_OK ) return rc;

  rc = prollyMutMapIterFirst(&iter, pMut->pEdits);
  if( rc==SQLITE_OK && prollyMutMapIterValid(&iter) && pRootNode->nItems>0 ){
    ProllyMutMapEntry *pFirst = prollyMutMapIterEntry(&iter);
    const u8 *pMaxKey;
    int nMaxKey;
    prollyNodeKey(pRootNode, (int)pRootNode->nItems - 1, &pMaxKey, &nMaxKey);
    if( prollyKeyCmp(pFirst->pKey, pFirst->nKey, pMaxKey, nMaxKey)>0 ){
      rc = SQLITE_NOTFOUND;
    }
  }
  if( rc==SQLITE_OK ){
    rc = replaceBatchNodeNoRechunk(pMut, pRootNode, &iter, 1,
                                   &newRoot, &changed);
  }
  if( rc==SQLITE_OK ) pMut->newRoot = changed ? newRoot : pMut->oldRoot;
  if( pRootEntry ) prollyCacheRelease(pMut->pCache, pRootEntry);
  sqlite3_free(pRootData);
  return rc;
}

int prollyMutateFlush(ProllyMutator *pMut){
  int rc;

  assert( pMut!=0 && pMut->pEdits!=0 && pMut->pStore!=0 );
  if( prollyMutMapIsEmpty(pMut->pEdits) ){
    memcpy(&pMut->newRoot, &pMut->oldRoot, sizeof(ProllyHash));
    return SQLITE_OK;
  }

  /* Materialize edit sort order first. Lazy OOM would leave a stale order
  ** and emit keys out of order. */
  rc = prollyMutMapEnsureOrder(pMut->pEdits);
  if( rc!=SQLITE_OK ) return rc;

  if( prollyHashIsEmpty(&pMut->oldRoot) ){
    rc = buildFromEdits(pMut);
  }else{
    rc = tryInsertOrReplaceSingleNoRechunk(pMut);
    if( rc==SQLITE_NOTFOUND ){
      rc = tryDeleteSingleNoRechunk(pMut);
    }
    if( rc==SQLITE_NOTFOUND ){
      rc = tryDeleteInsertPairNoRechunk(pMut);
    }
    if( rc==SQLITE_NOTFOUND ){
      rc = tryReplaceBatchNoRechunk(pMut);
    }
    if( rc==SQLITE_NOTFOUND ){
      rc = streamingMerge(pMut);
    }
  }

#ifdef DOLTLITE_PROLLY_CHECK
  if( rc==SQLITE_OK ){
    if( !prollyHashIsEmpty(&pMut->oldRoot)
     && prollyHashIsEmpty(&pMut->newRoot) ){
      ProllyMutMapIter it;
      int hasInsert = 0;
      (void)prollyMutMapIterFirst(&it, pMut->pEdits);
      while( prollyMutMapIterValid(&it) ){
        ProllyMutMapEntry *pEntry = prollyMutMapIterEntry(&it);
        if( pEntry->op==PROLLY_EDIT_INSERT ){
          hasInsert = 1;
          break;
        }
        prollyMutMapIterNext(&it);
      }
      if( hasInsert ){
        fprintf(stderr,
                "doltlite: prolly mutate produced empty root from non-empty"
                " input with INSERT in edit set (S5)\n");
        sqlite3_log(SQLITE_CORRUPT,
                    "prolly mutate empty-root regression: oldRoot non-empty,"
                    " edits include INSERT, newRoot is empty");
        abort();
      }
    }

    {
      char *zErr = 0;
      int crc = prollyCheckTree(pMut->pStore, &pMut->newRoot,
                                pMut->flags, &zErr);
      if( crc==SQLITE_CORRUPT ){
        fprintf(stderr, "doltlite: prolly tree invariant violated: %s\n",
                zErr ? zErr : "(no detail)");
        sqlite3_log(SQLITE_CORRUPT,
                    "prolly tree invariant violated after mutate: %s",
                    zErr ? zErr : "(no detail)");
        sqlite3_free(zErr);
        abort();
      }
      if( crc!=SQLITE_OK ){
        rc = crc;
      }
      sqlite3_free(zErr);
    }
  }
#endif

  return rc;
}

int prollyMutateInsert(
  ChunkStore *pStore,
  ProllyCache *pCache,
  const ProllyHash *pRoot,
  u8 flags,
  const u8 *pKey, int nKey, i64 intKey,
  const u8 *pVal, int nVal,
  ProllyHash *pNewRoot
){
  ProllyMutMap mm;
  ProllyMutator mut;
  int rc;
  u8 isIntKey = (flags & PROLLY_NODE_INTKEY) ? 1 : 0;

  rc = prollyMutMapInit(&mm, isIntKey);
  if( rc!=SQLITE_OK ) return rc;

  rc = prollyMutMapInsert(&mm, pKey, nKey, intKey, pVal, nVal);
  if( rc!=SQLITE_OK ){
    prollyMutMapFree(&mm);
    return rc;
  }

  memset(&mut, 0, sizeof(mut));
  mut.pStore = pStore;
  mut.pCache = pCache;
  memcpy(&mut.oldRoot, pRoot, sizeof(ProllyHash));
  mut.pEdits = &mm;
  mut.flags = flags;

  rc = prollyMutateFlush(&mut);
  if( rc==SQLITE_OK ){
    memcpy(pNewRoot, &mut.newRoot, sizeof(ProllyHash));
  }

  prollyMutMapFree(&mm);
  return rc;
}

#endif
