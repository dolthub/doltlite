
#ifdef DOLTLITE_PROLLY

#include "prolly_mutate.h"
#include "prolly_cursor.h"
#include "prolly_check.h"
#include "prolly_xxhash.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

typedef int (*DirectReserveFn)(void*, int, ChunkWriteSlot*);

static int tryReplaceBatchLeafDirect(
  ProllyMutator*, const ProllyNode*, ProllyMutMapIter*, int,
  ProllyHash*, int*, u8**, int*, u64*,
  DirectReserveFn, void*, ChunkWriteSlot*
);

typedef struct ChunkerReserveCtx ChunkerReserveCtx;
struct ChunkerReserveCtx { ProllyChunker *pCh; u8 *pL1; };
static int reserveFromChunker(void *pCtx, int nData, ChunkWriteSlot *pSlot){
  ChunkerReserveCtx *c = (ChunkerReserveCtx*)pCtx;
  return prollyChunkerReserveLeafSlot(c->pCh, nData, c->pL1, pSlot);
}

static int prollyNodeKeyFlagsMatch(const ProllyNode *pNode, u8 flags){
  return (pNode->flags & (PROLLY_NODE_INTKEY | PROLLY_NODE_BLOBKEY))
      == (flags & (PROLLY_NODE_INTKEY | PROLLY_NODE_BLOBKEY));
}

static SQLITE_INLINE int nodeHasZeroValues(const ProllyNode *pNode){
  return pNode->aValOff!=0
      && PROLLY_GET_U32((const u8*)&pNode->aValOff[pNode->nItems])==0;
}

static int parentChildSubtreeCount(
  ChunkStore *pStore, ProllyCache *pCache, const ProllyNode *pParent, int i, u64 *pCount
){
  if( prollyNodeHasSubtreeCounts(pParent) ){
    *pCount = prollyNodeChildSubtreeCount(pParent, i);
    return SQLITE_OK;
  }
  {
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
  if( pMut->pEdits->orderIdentity && pMut->pEdits->nEntries>0 ){
    return prollyChunkerBuildFromEditsDirect(pMut->pStore, pMut->pCache,
               pMut->flags, pMut->pEdits, &pMut->newRoot);
  }
  rc = prollyChunkerInitWithCache(&chunker, pMut->pStore, pMut->pCache, pMut->flags);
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

static int subtreeHasEdits(ProllyMutMapIter *pIter, const u8 *pBoundKey, int nBoundKey){
  ProllyMutMapEntry *pEd;
  if( !prollyMutMapIterValid(pIter) ) return 0;
  pEd = prollyMutMapIterEntry(pIter);
  return prollyKeyCmp(pEd->pKey, pEd->nKey, pBoundKey, nBoundKey) <= 0;
}

/* Whether the edits up to pBound delete exactly the nChild rows beneath it. */
static int subtreeFullyDeleted(
  ProllyMutMapIter *pIter, const u8 *pBound, int nBound, u64 nChild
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
        rc = prollyChunkerAddLeafRun(pCh, pLeaf, j, runEnd);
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
  ProllyMutator *pMut, const ProllyNode *pNode, ProllyCacheEntry *pNodeEntry,
  ProllyChunker *pChunker, ProllyMutMapIter *pIter, int isLast
){
  ProllyCache *pCache = pMut->pCache;
  int rc = SQLITE_OK, i, bL1Changed = 0;
  int bPrune = prollyNodeHasSubtreeCounts(pNode)
            && prollyMutMapInTreeRootIs(pMut->pEdits, &pMut->oldRoot);
  int bPatchL1 = (pNode->level==1 && pNodeEntry!=0
               && prollyChunkerLevelsBelowEmpty(pChunker, 2)
               && prollyNodeHasSubtreeCounts(pNode)
               && pNode->nDataPhys==pNode->nData && pNode->nItems>0
               && pNode->flags==(u8)(pMut->flags | PROLLY_NODE_SUBTREE_COUNTS));
  u8 *pL1Data = 0;
  u64 l1Dirty = 0;

#ifdef DOLTLITE_PROLLY_CHECK
  if( pNode->level == 0 ){
    fprintf(stderr, "doltlite: E8 invariant: streamingMergeNode called on leaf\n");
    abort();
  }
#endif

  for(i=0; i<pNode->nItems; i++){
    const u8 *pBoundKey, *pChildVal;
    int nBoundKey, nChildVal;
    int childIsLast = isLast && (i == pNode->nItems - 1);
    int forceDescend = childIsLast && prollyMutMapIterValid(pIter);

    prollyNodeKey(pNode, i, &pBoundKey, &nBoundKey);
    prollyNodeValue(pNode, i, &pChildVal, &nChildVal);

    if( bPrune && !childIsLast
     && subtreeFullyDeleted(pIter, pBoundKey, nBoundKey,
                            prollyNodeChildSubtreeCount(pNode, i)) ){
      if( bPatchL1 ){
        rc = prollyChunkerAbortPatchedL1(pChunker, pNode, pL1Data, i);
        pL1Data = 0; bPatchL1 = 0;
        if( rc!=SQLITE_OK ) return rc;
      }
      continue;
    }
    if( !forceDescend && !subtreeHasEdits(pIter, pBoundKey, nBoundKey)
     && (bPatchL1 || prollyChunkerLevelsBelowEmpty(pChunker, pNode->level)) ){
      if( !bPatchL1 ){
        u64 childCount = 0;
        rc = parentChildSubtreeCount(pMut->pStore, pMut->pCache, pNode, i, &childCount);
        if( rc==SQLITE_OK ){
          rc = prollyChunkerAddAtLevelWithCount(pChunker, pNode->level,
                   pBoundKey, nBoundKey, pChildVal, nChildVal, childCount);
        }
        if( rc!=SQLITE_OK ) return rc;
      }
    }else{
      ProllyHash childHash;
      ProllyCacheEntry *pChildEntry;
      assert( nChildVal == PROLLY_HASH_SIZE );
      memcpy(&childHash, pChildVal, PROLLY_HASH_SIZE);
      rc = prollyLoadNode(pMut->pStore, pCache, &childHash, &pChildEntry);
      if( rc!=SQLITE_OK ){ sqlite3_free(pL1Data); return rc; }
      if( pChildEntry->node.level != pNode->level - 1
       || !prollyNodeKeyFlagsMatch(&pChildEntry->node, pMut->flags) ){
        prollyCacheRelease(pCache, pChildEntry);
        sqlite3_free(pL1Data);
        return SQLITE_CORRUPT;
      }
      if( pChildEntry->node.level == 0 ){
        rc = SQLITE_NOTFOUND;
        if( (bPatchL1 || prollyChunkerLevelsBelowEmpty(pChunker, 1))
         && !nodeHasZeroValues(&pChildEntry->node) ){
          int changed = 0, nLeafData = 0;
          u8 *pLeafData = 0;
          u64 leafDirty = 0;
          ChunkWriteSlot leafSlot;
          ChunkerReserveCtx rCtx;
          DirectReserveFn xRes = 0;
          memset(&leafSlot, 0, sizeof(leafSlot));
          if( pMut->pStore->isMemory || !pCache ){
            rCtx.pCh = pChunker; rCtx.pL1 = bPatchL1 ? pL1Data : 0;
            xRes = reserveFromChunker;
          }
          rc = tryReplaceBatchLeafDirect(pMut, &pChildEntry->node, pIter,
                   childIsLast, &childHash, &changed, &pLeafData, &nLeafData,
                   &leafDirty, xRes, &rCtx, &leafSlot);
          if( rc==SQLITE_OK && (pLeafData || leafSlot.pPayload) ){
            const ProllyNode *pLeaf = &pChildEntry->node;
            int bKeep = (pLeaf->nDataPhys==pLeaf->nData && pLeaf->nValuePrefix==0
                      && pLeaf->flags==(u8)(pMut->flags & (u8)~PROLLY_NODE_SUBTREE_COUNTS));
            if( bPatchL1 && !pL1Data ){
              pL1Data = prollyNodeCopyData(pNode);
              if( !pL1Data ){
                if( leafSlot.pPayload ){
                  pLeafData = (u8*)sqlite3_malloc(nLeafData + PROLLY_NODE_BUFFER_SLOP);
                  if( pLeafData ){
                    memcpy(pLeafData, leafSlot.pPayload, nLeafData);
                    memset(pLeafData + nLeafData, 0, PROLLY_NODE_BUFFER_SLOP);
                  }
                  chunkStoreAbortReservedBatch(&pChunker->leafBatch);
                  leafSlot.pPayload = 0;
                  rc = pLeafData ? SQLITE_OK : SQLITE_NOMEM;
                }
                if( rc==SQLITE_OK ) rc = prollyChunkerAbortPatchedL1(pChunker, pNode, 0, i);
                bPatchL1 = 0;
                if( rc!=SQLITE_OK ){ sqlite3_free(pLeafData); pLeafData = 0; }
              }
            }
            if( rc==SQLITE_OK && bPatchL1 ){
              int slotOff = (int)(pChildVal - pNode->pData);
              l1Dirty |= prollyHashDirtyRange(slotOff, PROLLY_HASH_SIZE);
              bL1Changed = 1;
              rc = leafSlot.pPayload
                ? prollyChunkerDeferPatchedDirectLeaf(pChunker, slotOff,
                      &leafSlot, pChildEntry, leafDirty, bKeep)
                : prollyChunkerDeferPatchedLeaf(pChunker, pL1Data, slotOff,
                      pLeafData, nLeafData, pChildEntry, leafDirty, bKeep);
            }else if( rc==SQLITE_OK ){
              rc = leafSlot.pPayload
                ? prollyChunkerAddDirectLeaf(pChunker, pBoundKey, nBoundKey,
                      &leafSlot, pLeaf->nItems, pChildEntry, leafDirty, bKeep)
                : prollyChunkerAddLeafNode(pChunker, pBoundKey, nBoundKey,
                      pLeafData, nLeafData, pLeaf->nItems, pChildEntry, leafDirty, bKeep);
            }
          }else if( rc==SQLITE_OK && !bPatchL1 ){
            rc = prollyChunkerAddAtLevelWithCount(pChunker, 1, pBoundKey, nBoundKey,
                     childHash.data, PROLLY_HASH_SIZE, pChildEntry->node.nItems);
          }
        }
        if( rc==SQLITE_NOTFOUND ){
          rc = SQLITE_OK;
          if( bPatchL1 ){
            rc = prollyChunkerAbortPatchedL1(pChunker, pNode, bL1Changed ? pL1Data : 0, i);
            if( !bL1Changed ) sqlite3_free(pL1Data);
            pL1Data = 0; bPatchL1 = 0; bL1Changed = 0;
          }
          if( rc==SQLITE_OK ){
            rc = mergeLeaf(&pChildEntry->node, pChunker, pIter, childIsLast);
          }
        }
      }else{
        rc = streamingMergeNode(pMut, &pChildEntry->node, pChildEntry,
                                pChunker, pIter, childIsLast);
      }
      prollyCacheRelease(pCache, pChildEntry);
      if( rc!=SQLITE_OK ){ sqlite3_free(pL1Data); return rc; }
    }
  }
  if( bPatchL1 ){
    if( !bL1Changed ){ sqlite3_free(pL1Data); pL1Data = 0; }
    return prollyChunkerCommitPatchedL1(pChunker, pNodeEntry, pL1Data, l1Dirty);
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
    if( rc!=SQLITE_OK ){ sqlite3_free(*ppData); *ppData = 0; return rc; }
    *ppNode = pScratch;
  }
  if( (*ppNode)->level>=PROLLY_CURSOR_MAX_DEPTH
   || !prollyNodeKeyFlagsMatch(*ppNode, pMut->flags) ){
    if( *ppEntry ) prollyCacheRelease(pMut->pCache, *ppEntry);
    *ppEntry = 0; sqlite3_free(*ppData); *ppData = 0;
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
    rc = prollyChunkerInitWithCache(&chunker, pMut->pStore, pMut->pCache, pMut->flags);
  }
  if( rc!=SQLITE_OK ){
    if( pRootEntry ) prollyCacheRelease(pMut->pCache, pRootEntry);
    sqlite3_free(pRootData);
    return rc;
  }
  rc = (pRootNode->level==0)
     ? mergeLeaf(pRootNode, &chunker, &iter, 1)
     : streamingMergeNode(pMut, pRootNode, pRootEntry, &chunker, &iter, 1);
  if( rc==SQLITE_OK ) rc = prollyChunkerFinish(&chunker);
  if( rc==SQLITE_OK ) prollyChunkerGetRoot(&chunker, &pMut->newRoot);
  if( pRootEntry ) prollyCacheRelease(pMut->pCache, pRootEntry);
  prollyChunkerFree(&chunker);
  sqlite3_free(pRootData);
  return rc;
}

static int appendNodeEntryToBuilder(
  ProllyNodeBuilder *pBuilder, const ProllyNode *pNode, int i, u64 subtreeCount
){
  const u8 *pKey, *pVal;
  int nKey, nVal;
  prollyNodeKey(pNode, i, &pKey, &nKey);
  prollyNodeValue(pNode, i, &pVal, &nVal);
  return pNode->level==0
    ? prollyNodeBuilderAdd(pBuilder, pKey, nKey, pVal, nVal)
    : prollyNodeBuilderAddWithCount(pBuilder, pKey, nKey, pVal, nVal, subtreeCount);
}

#define writeOwnedNodeEx prollyChunkerWriteNodeEx
static int writeOwnedNode(ChunkStore *pStore, ProllyCache *pCache,
                          u8 *pData, int nData, ProllyHash *pHash){
  return prollyChunkerWriteNodeEx(pStore, pCache, 0, 0, 0, pData, nData, pHash);
}
static int writeBuilderNode(ChunkStore *pStore, ProllyCache *pCache,
                            ProllyNodeBuilder *pBuilder, ProllyHash *pHash){
  u8 *pData = 0;
  int nData = 0, rc = prollyNodeBuilderFinish(pBuilder, &pData, &nData);
  return rc==SQLITE_OK ? writeOwnedNode(pStore, pCache, pData, nData, pHash) : rc;
}
static int finishAndWriteBuilderNode(ChunkStore *pStore, ProllyCache *pCache,
                                     ProllyNodeBuilder *pBuilder,
                                     int requireBoundary, ProllyHash *pHash){
  u8 *pData = 0;
  int nData = 0, rc = prollyNodeBuilderFinish(pBuilder, &pData, &nData);
  ProllyNode node;
  if( rc!=SQLITE_OK ) return rc;
  prollyNodeInitFromTrusted(&node, pData, nData);
  if( !prollyNodeHasSameChunkShape(&node, requireBoundary) ){
    sqlite3_free(pData); return SQLITE_NOTFOUND;
  }
  return writeOwnedNodeEx(pStore, pCache, 0, 0, &node, pData, nData, pHash);
}

static int cursorRightmost(ProllyCursor *pCur, int depth){
  int i;
  for(i=0; i<depth; i++){
    if( pCur->aLevel[i].idx != (int)pCur->aLevel[i].pEntry->node.nItems - 1 ) return 0;
  }
  return 1;
}
#define cursorLeafIsRightmost(c) cursorRightmost((c), (c)->iLevel)
#define cursorParentIsRightmost(c) cursorRightmost((c), (c)->iLevel - 1)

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
      u8 *pData = prollyNodeCopyData(pNode);
      if( pData ){
        u64 dirty = 0;
        if( pReplaceKey && nReplaceKey>0 ){
          int keyOff = (int)(pOldKey - pNode->pData);
          memcpy(pData + keyOff, pReplaceKey, (size_t)nReplaceKey);
          dirty |= prollyHashDirtyRange(keyOff, nReplaceKey);
        }
        rc = prollyNodePatchInternalSlot(pNode, pData, idx1, pHash1, delta1, &dirty);
        if( rc==SQLITE_OK && idx2>=0 ){
          rc = prollyNodePatchInternalSlot(pNode, pData, idx2, pHash2, delta2, &dirty);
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
  ProllyNode patchedNode;
  const ProllyNode *pParsed;
  int rc = buildPatchedInternalNode(pMut, pNode, idx1, pHash1, delta1,
      idx2, pHash2, delta2, pReplaceKey, nReplaceKey, &pData, &nData, &dirty);
  if( rc!=SQLITE_OK ) return rc;
  pParsed = dirty
    ? prollyCacheInitPatchedInternalNode(&patchedNode, pNode, idx1, pReplaceKey)
    : 0;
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

static int buildEditedLeaf(
  const ProllyNode *pLeaf, u8 flags, int delIdx, int insIdx, int insRes,
  const ProllyMutMapEntry *pIns, u8 **ppData, int *pnData, u64 *pDirty,
  ProllyNode *pParsedOut, const ProllyNode **ppParsed
){
  ProllyNodeBuilder b;
  int rc = SQLITE_OK, i;
  int bFlat = (pLeaf->level==0 && pLeaf->nDataPhys==pLeaf->nData
            && pLeaf->nValuePrefix==0
            && (const u8*)pLeaf->aKeyOff==pLeaf->pData + 8);
  *ppData = 0; *pnData = 0; *pDirty = 0;
  if( ppParsed ) *ppParsed = 0;
  if( bFlat && ((delIdx>=0 && insIdx<0 && pLeaf->nItems>=2)
             || (delIdx<0 && insIdx>=0 && insRes!=0)) ){
    int isIns = (insIdx>=0);
    int sIdx = isIns ? insIdx : delIdx;
    rc = prollyNodeSpliceLeaf(pLeaf, flags, sIdx, isIns,
                              isIns ? pIns->pKey : 0, isIns ? pIns->nKey : 0,
                              isIns ? pIns->pVal : 0, isIns ? pIns->nVal : 0,
                              ppData, pnData);
    if( rc==SQLITE_OK && pParsedOut && ppParsed
     && prollyCacheInitSplicedLeafNode(pParsedOut, pLeaf, flags,
                                       *ppData, *pnData, sIdx, isIns,
                                       isIns ? pIns->nKey : 0) ){
      *ppParsed = pParsedOut;
    }
    return rc;
  }
  if( delIdx<0 && insIdx>=0 && insRes==0 ){
    const u8 *pOldVal;
    int nOldVal;
    prollyNodeValue(pLeaf, insIdx, &pOldVal, &nOldVal);
    if( nOldVal==pIns->nVal ){
      u8 *pData = prollyNodeCopyData(pLeaf);
      if( pData ){
        if( pIns->nVal>0 ){
          int valOff = (int)(pOldVal - pLeaf->pData);
          memcpy(pData + valOff, pIns->pVal, pIns->nVal);
          *pDirty = prollyHashDirtyRange(valOff, pIns->nVal);
        }
        *ppData = pData; *pnData = pLeaf->nData;
        if( ppParsed ) *ppParsed = pLeaf;
        return SQLITE_OK;
      }
    }else if( bFlat ){
      rc = prollyNodeSpliceLeafReplace(pLeaf, flags, insIdx, pIns->pVal,
                                       pIns->nVal, ppData, pnData, pDirty);
      if( rc==SQLITE_OK ){
        if( ppParsed && pLeaf->flags==(u8)(flags & (u8)~PROLLY_NODE_SUBTREE_COUNTS) ){
          *ppParsed = pLeaf;
        }
        return SQLITE_OK;
      }
      if( rc!=SQLITE_TOOBIG ) return rc;
    }
  }
  prollyNodeBuilderInit(&b, 0, flags);
  for(i=0; rc==SQLITE_OK && i<(int)pLeaf->nItems; i++){
    if( insIdx>=0 && insRes!=0 && i==insIdx ){
      rc = prollyNodeBuilderAdd(&b, pIns->pKey, pIns->nKey, pIns->pVal, pIns->nVal);
    }
    if( rc!=SQLITE_OK || i==delIdx ) continue;
    if( insIdx>=0 && insRes==0 && i==insIdx ){
      rc = prollyNodeBuilderAdd(&b, pIns->pKey, pIns->nKey, pIns->pVal, pIns->nVal);
    }else{
      rc = appendNodeEntryToBuilder(&b, pLeaf, i, 0);
    }
  }
  if( rc==SQLITE_OK ) rc = prollyNodeBuilderFinish(&b, ppData, pnData);
  prollyNodeBuilderFree(&b);
  return rc;
}

static int applyAppendSingleNoSplit(
  ProllyMutator *pMut, ProllyCursor *pCur, const ProllyMutMapEntry *pEdit
){
  ProllyHash childHash;
  ProllyNodeBuilder b;
  const u8 *pNewKey = pEdit->pKey;
  int nNewKey = pEdit->nKey, level = pCur->iLevel, j, rc;
  const ProllyNode *pLeaf = &pCur->aLevel[level].pEntry->node;

  if( !prollyNodeEndsAtBoundary(pLeaf) ) return SQLITE_NOTFOUND;
  for(j=0; j<level; j++){
    if( prollyNodeEndsAtBoundary(&pCur->aLevel[j].pEntry->node) ) return SQLITE_NOTFOUND;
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
    if( prollyNodeAppendWouldSplit(pParent, pNewKey, nNewKey, PROLLY_HASH_SIZE) ){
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
  rc = rewriteAncestorSpine(pMut, pCur, level, &childHash, 1, pNewKey, nNewKey);
  if( rc==SQLITE_OK ) pMut->newRoot = childHash;
  return rc;
}

static int applyLocalWindowSingle(
  ProllyMutator *pMut, ProllyCursor *pCur,
  int delIdx, int insIdx, int insRes, const ProllyMutMapEntry *pIns,
  int countDelta
){
  int leafDepth = pCur->iLevel, nKeyCopy = 0, rc;
  const ProllyNode *pParent;
  ProllyLocalLeafEdit ed;
  ProllyLocalRechunk plan;
  ProllyHash parentHash;
  u8 *pKeyCopy = 0;

  if( leafDepth < 1 ) return SQLITE_NOTFOUND;
  pParent = &pCur->aLevel[leafDepth - 1].pEntry->node;
  ed.delIdx = delIdx; ed.insIdx = insIdx; ed.insRes = insRes;
  ed.pInsKey = pIns ? pIns->pKey : 0; ed.nInsKey = pIns ? pIns->nKey : 0;
  ed.pInsVal = pIns ? pIns->pVal : 0; ed.nInsVal = pIns ? pIns->nVal : 0;
  rc = prollyChunkerPlanLocalLeafWindow(pMut->pStore, pMut->pCache, pMut->flags,
           pParent, pCur->aLevel[leafDepth - 1].idx,
           &pCur->aLevel[leafDepth].pEntry->node, &ed,
           cursorParentIsRightmost(pCur), &plan);
  if( rc != SQLITE_OK ) return rc;
  if( leafDepth > 1 ){
    rc = prollyLocalRechunkCopyChangedLastKey(pParent, &plan, 1, &pKeyCopy, &nKeyCopy);
    if( rc != SQLITE_OK ){ prollyLocalRechunkFree(&plan); return rc; }
  }
  rc = prollyChunkerCommitLocalRechunk(pMut->pStore, pMut->pCache, pMut->flags,
           pParent, &plan, -1, 0, 0, &parentHash);
  if( rc == SQLITE_OK && leafDepth > 1 ){
    rc = rewriteAncestorSpine(pMut, pCur, leafDepth - 1, &parentHash,
                              countDelta, pKeyCopy, nKeyCopy);
  }
  sqlite3_free(pKeyCopy);
  if( rc == SQLITE_OK ) pMut->newRoot = parentHash;
  return rc;
}

static int mergePairSpinesFrom(
  ProllyMutator *pMut, ProllyCursor *pDelCur, ProllyCursor *pInsCur,
  int startLvl, int lca, ProllyHash delHash, ProllyHash insHash, int insDelta
){
  ProllyHash lcaHash;
  int lvl, rc;
  for(lvl=startLvl; lvl>lca; lvl--){
    ProllyCacheEntry *pDelE = pDelCur->aLevel[lvl].pEntry;
    ProllyCacheEntry *pInsE = pInsCur->aLevel[lvl].pEntry;
    u8 *pDelD = 0, *pInsD = 0;
    int nDelD = 0, nInsD = 0;
    u64 delDirty = 0, insDirty = 0;
    rc = buildPatchedInternalNode(pMut, &pDelE->node, pDelCur->aLevel[lvl].idx,
             &delHash, -1, -1, 0, 0, 0, 0, &pDelD, &nDelD, &delDirty);
    if( rc==SQLITE_OK ){
      rc = buildPatchedInternalNode(pMut, &pInsE->node, pInsCur->aLevel[lvl].idx,
               &insHash, insDelta, -1, 0, 0, 0, 0, &pInsD, &nInsD, &insDirty);
    }
    if( rc!=SQLITE_OK ){ sqlite3_free(pDelD); sqlite3_free(pInsD); return rc; }
    rc = prollyChunkerWriteNodePair(pMut->pStore, pMut->pCache,
             pDelE, delDirty, delDirty ? &pDelE->node : 0, pDelD, nDelD, &delHash,
             pInsE, insDirty, insDirty ? &pInsE->node : 0, pInsD, nInsD, &insHash);
    if( rc!=SQLITE_OK ) return rc;
  }
  rc = patchAndWriteInternal(pMut, pDelCur->aLevel[lca].pEntry,
           pDelCur->aLevel[lca].idx, &delHash, -1,
           pInsCur->aLevel[lca].idx, &insHash, insDelta, 0, 0, &lcaHash);
  if( rc==SQLITE_OK && lca>0 ){
    rc = rewriteAncestorSpine(pMut, pDelCur, lca, &lcaHash, -1 + insDelta, 0, 0);
  }
  if( rc==SQLITE_OK ) pMut->newRoot = lcaHash;
  return rc;
}

static int applyPairLocalRechunk(
  ProllyMutator *pMut, ProllyCursor *pDelCur, ProllyCursor *pInsCur,
  const ProllyMutMapEntry *pIns, int insRes, int lca, int bBadIsDel
){
  int leafDepth = pDelCur->iLevel, insDelta = (insRes==0) ? 0 : 1, nGoodData = 0, nKeyCopy = 0, rc;
  ProllyCursor *pBadCur = bBadIsDel ? pDelCur : pInsCur;
  ProllyCursor *pGoodCur = bBadIsDel ? pInsCur : pDelCur;
  const ProllyNode *pBadParent = &pBadCur->aLevel[leafDepth - 1].pEntry->node;
  ProllyCacheEntry *pGoodEntry = pGoodCur->aLevel[leafDepth].pEntry;
  ProllyLocalLeafEdit ed;
  ProllyLocalRechunk plan;
  ProllyHash goodHash, badL1Hash, goodL1Hash;
  u8 *pGoodData = 0, *pKeyCopy = 0;
  ProllyNode goodParsedNode;
  const ProllyNode *pGoodParsed = 0;
  u64 goodDirty = 0;
  int goodSlot = pGoodCur->aLevel[leafDepth - 1].idx, goodDelta = bBadIsDel ? insDelta : -1;

  ed.delIdx = bBadIsDel ? pDelCur->aLevel[leafDepth].idx : -1;
  ed.insIdx = bBadIsDel ? -1 : pInsCur->aLevel[leafDepth].idx;
  ed.insRes = bBadIsDel ? 0 : insRes;
  ed.pInsKey = bBadIsDel ? 0 : pIns->pKey; ed.nInsKey = bBadIsDel ? 0 : pIns->nKey;
  ed.pInsVal = bBadIsDel ? 0 : pIns->pVal; ed.nInsVal = bBadIsDel ? 0 : pIns->nVal;
  rc = prollyChunkerPlanLocalLeafWindow(pMut->pStore, pMut->pCache, pMut->flags,
           pBadParent, pBadCur->aLevel[leafDepth - 1].idx,
           &pBadCur->aLevel[leafDepth].pEntry->node, &ed,
           cursorParentIsRightmost(pBadCur), &plan);
  if( rc!=SQLITE_OK ) return rc;
  if( lca==leafDepth - 1 && goodSlot>=plan.s0 && goodSlot<=plan.s1 ){
    prollyLocalRechunkFree(&plan); return SQLITE_NOTFOUND;
  }
  if( lca!=leafDepth - 1 || leafDepth>1 ){
    rc = prollyLocalRechunkCopyChangedLastKey(pBadParent, &plan,
             lca==leafDepth - 1, &pKeyCopy, &nKeyCopy);
    if( rc!=SQLITE_OK ){ prollyLocalRechunkFree(&plan); return rc; }
  }
  rc = buildEditedLeaf(&pGoodEntry->node, pMut->flags,
           bBadIsDel ? -1 : pDelCur->aLevel[leafDepth].idx,
           bBadIsDel ? pInsCur->aLevel[leafDepth].idx : -1,
           bBadIsDel ? insRes : 0, bBadIsDel ? pIns : 0,
           &pGoodData, &nGoodData, &goodDirty, &goodParsedNode, &pGoodParsed);
  if( rc==SQLITE_OK ){
    rc = writeOwnedNodeEx(pMut->pStore, pMut->pCache, pGoodEntry, goodDirty,
                          pGoodParsed, pGoodData, nGoodData, &goodHash);
  }
  if( rc!=SQLITE_OK ){ prollyLocalRechunkFree(&plan); sqlite3_free(pKeyCopy); return rc; }
  if( lca == leafDepth - 1 ){
    rc = prollyChunkerCommitLocalRechunk(pMut->pStore, pMut->pCache, pMut->flags,
             pBadParent, &plan, goodSlot, &goodHash, goodDelta, &badL1Hash);
    if( rc==SQLITE_OK && lca>0 ){
      rc = rewriteAncestorSpine(pMut, pDelCur, lca, &badL1Hash, -1 + insDelta, pKeyCopy, nKeyCopy);
    }
    sqlite3_free(pKeyCopy);
    if( rc==SQLITE_OK ) pMut->newRoot = badL1Hash;
    return rc;
  }
  rc = prollyChunkerCommitLocalRechunk(pMut->pStore, pMut->pCache, pMut->flags,
           pBadParent, &plan, -1, 0, 0, &badL1Hash);
  if( rc==SQLITE_OK ){
    rc = patchAndWriteInternal(pMut, pGoodCur->aLevel[leafDepth - 1].pEntry,
             goodSlot, &goodHash, goodDelta, -1, 0, 0, 0, 0, &goodL1Hash);
  }
  if( rc!=SQLITE_OK ) return rc;
  return mergePairSpinesFrom(pMut, pDelCur, pInsCur, leafDepth - 2, lca,
             bBadIsDel ? badL1Hash : goodL1Hash,
             bBadIsDel ? goodL1Hash : badL1Hash, insDelta);
}

#define SYNC_MAX_MUT 6
#define SYNC_MAX_WAVE (SYNC_MAX_MUT * 2)

typedef struct SyncMutState SyncMutState;
struct SyncMutState {
  ProllyMutator *pMut;
  ProllyCursor cur[2];
  u8 bCurOpen[2];
  int iOrig, nLeaf, lca, delta[2], nRepKey, nLeafData[2];
  const u8 *pRepKey;
  ProllyHash h[2];
  u8 *pLeafData[2];
  u64 leafDirty[2];
  ProllyNode leafParsed[2];
  const ProllyNode *pLeafParsed[2];
};

static void freeSyncState(SyncMutState *pS){
  sqlite3_free(pS->pLeafData[0]); sqlite3_free(pS->pLeafData[1]);
  pS->pLeafData[0] = pS->pLeafData[1] = 0;
  if( pS->bCurOpen[1] ){ prollyCursorClose(&pS->cur[1]); pS->bCurOpen[1] = 0; }
  if( pS->bCurOpen[0] ){ prollyCursorClose(&pS->cur[0]); pS->bCurOpen[0] = 0; }
}

static int prepareSyncSingleOrPair(ProllyMutator *pMut, SyncMutState *pS, int bFb){
  int nEd = prollyMutMapCount(pMut->pEdits), rc = SQLITE_NOTFOUND;
  pS->pMut = pMut; pS->nLeaf = 0; pS->lca = -1;
  pS->bCurOpen[0] = pS->bCurOpen[1] = 0;
  pS->pRepKey = 0; pS->nRepKey = 0;
  pS->pLeafData[0] = pS->pLeafData[1] = 0;
  pS->leafDirty[0] = pS->leafDirty[1] = 0;
  pS->pLeafParsed[0] = pS->pLeafParsed[1] = 0;
  if( !pMut->pCache || prollyHashIsEmpty(&pMut->oldRoot) || (nEd!=1 && nEd!=2) ){
    return SQLITE_NOTFOUND;
  }
  if( nEd==1 ){
    ProllyMutMapEntry *pEd = &pMut->pEdits->aEntries[0];
    const ProllyNode *pLeaf;
    int res = 0, idx, bRight, delIdx = -1, insIdx = -1, insRes = 0, delta = 0;
    if( (pEd->op==PROLLY_EDIT_INSERT && pEd->nZeroTail)
     || ((pMut->flags & PROLLY_NODE_INTKEY) && pEd->nKey!=8) ) return SQLITE_NOTFOUND;
    pS->bCurOpen[0] = 1;
    rc = seekEditCursor(pMut, pEd, &pS->cur[0], &res);
    if( rc!=SQLITE_OK ) goto prep_fail;
    pLeaf = &pS->cur[0].aLevel[pS->cur[0].iLevel].pEntry->node;
    idx = pS->cur[0].aLevel[pS->cur[0].iLevel].idx;
    bRight = cursorLeafIsRightmost(&pS->cur[0]);
    if( pEd->op==PROLLY_EDIT_DELETE ){
      if( res!=0 ){ rc = SQLITE_NOTFOUND; goto prep_fail; }
      if( pLeaf->nItems<=1 || idx>=(int)pLeaf->nItems - 1
       || !prollyLeafEditKeepsChunkShape(pLeaf, idx, -1, 0, 0, 0, 0, !bRight) ){
        rc = bFb ? applyLocalWindowSingle(pMut, &pS->cur[0], idx, -1, 0, 0, -1) : SQLITE_NOTFOUND;
        if( rc==SQLITE_OK ) rc = SQLITE_DONE;
        goto prep_fail;
      }
      delIdx = idx; delta = -1;
    }else if( res==0 ){
      const u8 *pOldV; int nOldV;
      prollyNodeValue(pLeaf, idx, &pOldV, &nOldV); (void)pOldV;
      if( nOldV!=pEd->nVal && !prollyLeafEditKeepsChunkShape(
            pLeaf, -1, idx, 0, pEd->pKey, pEd->nKey, pEd->nVal, !bRight) ){
        rc = bFb ? applyLocalWindowSingle(pMut, &pS->cur[0], -1, idx, 0, pEd, 0) : SQLITE_NOTFOUND;
        if( rc==SQLITE_OK ) rc = SQLITE_DONE;
        goto prep_fail;
      }
      insIdx = idx;
    }else{
      int cmp = compareEditToCursorKey(pMut, pEd, &pS->cur[0]);
      if( cmp>0 && bRight && idx==(int)pLeaf->nItems - 1 ){
        if( pLeaf->level==0 && pLeaf->nDataPhys==pLeaf->nData
         && pLeaf->nValuePrefix==0 && (const u8*)pLeaf->aKeyOff==pLeaf->pData + 8
         && !prollyNodeEndsAtBoundary(pLeaf)
         && !prollyNodeAppendWouldSplit(pLeaf, pEd->pKey, pEd->nKey, pEd->nVal) ){
          rc = prollyNodeSpliceLeaf(pLeaf, pMut->flags, (int)pLeaf->nItems, 1,
                   pEd->pKey, pEd->nKey, pEd->pVal, pEd->nVal,
                   &pS->pLeafData[0], &pS->nLeafData[0]);
          if( rc!=SQLITE_OK ) goto prep_fail;
          if( prollyCacheInitSplicedLeafNode(&pS->leafParsed[0], pLeaf, pMut->flags,
                pS->pLeafData[0], pS->nLeafData[0], (int)pLeaf->nItems, 1, pEd->nKey) ){
            pS->pLeafParsed[0] = &pS->leafParsed[0];
          }
          pS->nLeaf = 1; pS->delta[0] = 1; pS->pRepKey = pEd->pKey; pS->nRepKey = pEd->nKey;
          return SQLITE_OK;
        }
        if( bFb ){
          rc = applyAppendSingleNoSplit(pMut, &pS->cur[0], pEd);
          if( rc==SQLITE_NOTFOUND ){
            rc = applyLocalWindowSingle(pMut, &pS->cur[0], -1, (int)pLeaf->nItems, -1, pEd, 1);
          }
          if( rc==SQLITE_OK ) rc = SQLITE_DONE;
        }else rc = SQLITE_NOTFOUND;
        goto prep_fail;
      }
      if( cmp>=0 || idx<0 || idx>=(int)pLeaf->nItems ){ rc = SQLITE_NOTFOUND; goto prep_fail; }
      if( !prollyLeafEditKeepsChunkShape(pLeaf, -1, idx, res,
            pEd->pKey, pEd->nKey, pEd->nVal, !bRight) ){
        rc = bFb ? applyLocalWindowSingle(pMut, &pS->cur[0], -1, idx, res, pEd, 1) : SQLITE_NOTFOUND;
        if( rc==SQLITE_OK ) rc = SQLITE_DONE;
        goto prep_fail;
      }
      insIdx = idx; insRes = res; delta = 1;
    }
    rc = buildEditedLeaf(pLeaf, pMut->flags, delIdx, insIdx, insRes,
             insIdx>=0 ? pEd : 0, &pS->pLeafData[0], &pS->nLeafData[0],
             &pS->leafDirty[0], &pS->leafParsed[0], &pS->pLeafParsed[0]);
    if( rc!=SQLITE_OK ) goto prep_fail;
    pS->nLeaf = 1; pS->delta[0] = delta;
    return SQLITE_OK;
  }
  {
    ProllyMutMapEntry *pDel = 0, *pIns = 0;
    const ProllyNode *pDelLeaf, *pInsLeaf;
    int i, delRes = 0, insRes = 0, leafDepth, delIdx, insIdx, lca = -1;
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
    pS->bCurOpen[0] = 1;
    rc = seekEditCursor(pMut, pDel, &pS->cur[0], &delRes);
    if( rc!=SQLITE_OK ) goto prep_fail;
    if( delRes!=0 ){ rc = SQLITE_NOTFOUND; goto prep_fail; }
    pS->bCurOpen[1] = 1;
    rc = seekEditCursor(pMut, pIns, &pS->cur[1], &insRes);
    if( rc!=SQLITE_OK ) goto prep_fail;
    leafDepth = pS->cur[0].iLevel;
    pDelLeaf = &pS->cur[0].aLevel[leafDepth].pEntry->node;
    pInsLeaf = &pS->cur[1].aLevel[leafDepth].pEntry->node;
    delIdx = pS->cur[0].aLevel[leafDepth].idx;
    insIdx = pS->cur[1].aLevel[leafDepth].idx;
    if( pS->cur[1].iLevel!=leafDepth || insIdx<0 || insIdx>=(int)pInsLeaf->nItems
     || (insRes!=0 && compareEditToCursorKey(pMut, pIns, &pS->cur[1])>=0) ){
      rc = SQLITE_NOTFOUND; goto prep_fail;
    }
    for(i=0; i<leafDepth; i++){
      if( pS->cur[0].aLevel[i].idx!=pS->cur[1].aLevel[i].idx ){ lca = i; break; }
    }
    if( lca<0 ){
      int delta = insRes==0 ? -1 : 0;
      if( pDelLeaf->nItems<=1 || delIdx>=(int)pDelLeaf->nItems - 1
       || !prollyLeafEditKeepsChunkShape(pDelLeaf, delIdx, insIdx, insRes,
            pIns->pKey, pIns->nKey, pIns->nVal, !cursorLeafIsRightmost(&pS->cur[0])) ){
        rc = bFb ? applyLocalWindowSingle(pMut, &pS->cur[0], delIdx, insIdx, insRes, pIns, delta) : SQLITE_NOTFOUND;
        if( rc==SQLITE_OK ) rc = SQLITE_DONE;
        goto prep_fail;
      }
      rc = buildEditedLeaf(pDelLeaf, pMut->flags, delIdx, insIdx, insRes, pIns,
               &pS->pLeafData[0], &pS->nLeafData[0], &pS->leafDirty[0],
               &pS->leafParsed[0], &pS->pLeafParsed[0]);
      if( rc!=SQLITE_OK ) goto prep_fail;
      prollyCursorClose(&pS->cur[1]); pS->bCurOpen[1] = 0;
      pS->nLeaf = 1; pS->delta[0] = delta;
      return SQLITE_OK;
    }
    {
      int bInsSame = 0, bDelKeep, bInsKeep;
      bDelKeep = (pDelLeaf->nItems>1 && delIdx<(int)pDelLeaf->nItems - 1
               && prollyLeafEditKeepsChunkShape(pDelLeaf, delIdx, -1, 0, 0, 0, 0,
                    !cursorLeafIsRightmost(&pS->cur[0])));
      if( insRes==0 ){
        const u8 *pOldV; int nOldV;
        prollyNodeValue(pInsLeaf, insIdx, &pOldV, &nOldV); (void)pOldV;
        bInsSame = (nOldV==pIns->nVal);
      }
      bInsKeep = (bInsSame || prollyLeafEditKeepsChunkShape(pInsLeaf, -1, insIdx, insRes,
                    pIns->pKey, pIns->nKey, pIns->nVal, !cursorLeafIsRightmost(&pS->cur[1])));
      if( !bDelKeep || !bInsKeep ){
        if( bFb && bDelKeep!=bInsKeep && leafDepth>=1 ){
          rc = applyPairLocalRechunk(pMut, &pS->cur[0], &pS->cur[1], pIns, insRes, lca, !bDelKeep);
          if( rc==SQLITE_OK ) rc = SQLITE_DONE;
        }else rc = SQLITE_NOTFOUND;
        goto prep_fail;
      }
      rc = buildEditedLeaf(pDelLeaf, pMut->flags, delIdx, -1, 0, 0,
               &pS->pLeafData[0], &pS->nLeafData[0], &pS->leafDirty[0],
               &pS->leafParsed[0], &pS->pLeafParsed[0]);
      if( rc==SQLITE_OK ){
        rc = buildEditedLeaf(pInsLeaf, pMut->flags, -1, insIdx, insRes, pIns,
                 &pS->pLeafData[1], &pS->nLeafData[1], &pS->leafDirty[1],
                 &pS->leafParsed[1], &pS->pLeafParsed[1]);
      }
      if( rc!=SQLITE_OK ) goto prep_fail;
      pS->nLeaf = 2; pS->lca = lca;
      pS->delta[0] = -1; pS->delta[1] = (insRes==0 ? 0 : 1);
      return SQLITE_OK;
    }
  }
prep_fail:
  freeSyncState(pS);
  return rc;
}

static SQLITE_NOINLINE int runSyncWaves(SyncMutState *aS, int nS){
  ProllyWriteNodeItem aW[SYNC_MAX_WAVE];
  ProllyNode aPatched[SYNC_MAX_WAVE];
  ChunkStore *pStore = aS[0].pMut->pStore;
  ProllyCache *pCache = aS[0].pMut->pCache;
  int maxDepth = 0, t, h, nW = 0, rc = SQLITE_OK;

  for(t=0; t<nS; t++){
    int b;
    if( aS[t].cur[0].iLevel > maxDepth ) maxDepth = aS[t].cur[0].iLevel;
    for(b=0; b<aS[t].nLeaf; b++){
      int d = aS[t].cur[b].iLevel;
      aW[nW].pOld = aS[t].cur[b].aLevel[d].pEntry;
      aW[nW].dirtyMask = aS[t].leafDirty[b];
      aW[nW].pParsed = aS[t].pLeafParsed[b];
      aW[nW].pData = aS[t].pLeafData[b]; aW[nW].nData = aS[t].nLeafData[b];
      aW[nW].pOutHash = &aS[t].h[b];
      aS[t].pLeafData[b] = 0;
      nW++;
    }
  }
  rc = prollyChunkerWriteNodeBatch(pStore, pCache, aW, nW);
  for(h=1; h<=maxDepth && rc==SQLITE_OK; h++){
    nW = 0;
    for(t=0; t<nS && rc==SQLITE_OK; t++){
      SyncMutState *pS = &aS[t];
      int lvl = pS->cur[0].iLevel - h;
      if( lvl<0 ) continue;
      if( pS->nLeaf==2 && lvl>pS->lca ){
        int b;
        for(b=0; b<2 && rc==SQLITE_OK; b++){
          ProllyCacheEntry *pE = pS->cur[b].aLevel[lvl].pEntry;
          u8 *pD = 0; int nD = 0; u64 dirty = 0;
          rc = buildPatchedInternalNode(pS->pMut, &pE->node,
                   pS->cur[b].aLevel[lvl].idx, &pS->h[b], pS->delta[b],
                   -1, 0, 0, 0, 0, &pD, &nD, &dirty);
          if( rc==SQLITE_OK ){
            aW[nW].pOld = pE; aW[nW].dirtyMask = dirty;
            aW[nW].pParsed = dirty ? &pE->node : 0;
            aW[nW].pData = pD; aW[nW].nData = nD; aW[nW].pOutHash = &pS->h[b];
            nW++;
          }
        }
      }else if( pS->nLeaf==2 && lvl==pS->lca ){
        ProllyCacheEntry *pE = pS->cur[0].aLevel[lvl].pEntry;
        u8 *pD = 0; int nD = 0; u64 dirty = 0;
        rc = buildPatchedInternalNode(pS->pMut, &pE->node,
                 pS->cur[0].aLevel[lvl].idx, &pS->h[0], pS->delta[0],
                 pS->cur[1].aLevel[lvl].idx, &pS->h[1], pS->delta[1],
                 0, 0, &pD, &nD, &dirty);
        if( rc==SQLITE_OK ){
          aW[nW].pOld = pE; aW[nW].dirtyMask = dirty;
          aW[nW].pParsed = dirty ? &pE->node : 0;
          aW[nW].pData = pD; aW[nW].nData = nD; aW[nW].pOutHash = &pS->h[0];
          nW++; pS->nLeaf = 1; pS->delta[0] += pS->delta[1];
        }
      }else{
        ProllyCacheEntry *pE = pS->cur[0].aLevel[lvl].pEntry;
        u8 *pD = 0; int nD = 0; u64 dirty = 0;
        rc = buildPatchedInternalNode(pS->pMut, &pE->node,
                 pS->cur[0].aLevel[lvl].idx, &pS->h[0], pS->delta[0],
                 -1, 0, 0, pS->pRepKey, pS->nRepKey, &pD, &nD, &dirty);
        if( rc==SQLITE_OK ){
          aW[nW].pOld = pE; aW[nW].dirtyMask = dirty;
          aW[nW].pParsed = dirty ? prollyCacheInitPatchedInternalNode(
              &aPatched[nW], &pE->node, pS->cur[0].aLevel[lvl].idx, pS->pRepKey) : 0;
          aW[nW].pData = pD; aW[nW].nData = nD; aW[nW].pOutHash = &pS->h[0];
          nW++;
        }
      }
    }
    if( rc==SQLITE_OK && nW>0 ){
      rc = prollyChunkerWriteNodeBatch(pStore, pCache, aW, nW);
    }else if( rc!=SQLITE_OK ){
      int k;
      for(k=0; k<nW; k++) sqlite3_free(aW[k].pData);
    }
  }
  for(t=0; t<nS; t++){
    freeSyncState(&aS[t]);
    if( rc==SQLITE_OK ) aS[t].pMut->newRoot = aS[t].h[0];
  }
  return rc;
}

static SQLITE_NOINLINE int trySingleOrPairNoRechunk(ProllyMutator *pMut){
  SyncMutState s;
  int rc = prepareSyncSingleOrPair(pMut, &s, 1);
  if( rc==SQLITE_DONE ) return SQLITE_OK;
  if( rc!=SQLITE_OK ) return rc;
  if( s.nLeaf==1 ){
    int d = s.cur[0].iLevel;
    rc = writeOwnedNodeEx(pMut->pStore, pMut->pCache,
                          s.cur[0].aLevel[d].pEntry, s.leafDirty[0],
                          s.pLeafParsed[0], s.pLeafData[0], s.nLeafData[0],
                          &s.h[0]);
    s.pLeafData[0] = 0;
    if( rc==SQLITE_OK ){
      rc = rewriteAncestorSpine(pMut, &s.cur[0], d, &s.h[0], s.delta[0],
                                s.pRepKey, s.nRepKey);
    }
    if( rc==SQLITE_OK ) pMut->newRoot = s.h[0];
    freeSyncState(&s);
    return rc;
  }
  return runSyncWaves(&s, 1);
}

int prollyMutateFlushMany(ProllyMutator *aMut, int nMut, u8 *aDone){
  SyncMutState aS[SYNC_MAX_MUT];
  int nReady = 0, i, rc = SQLITE_OK;
  if( nMut>SYNC_MAX_MUT ) nMut = SYNC_MAX_MUT;
  for(i=0; i<nMut; i++) aDone[i] = 0;
  for(i=0; i<nMut; i++){
    rc = prepareSyncSingleOrPair(&aMut[i], &aS[nReady], 0);
    if( rc==SQLITE_OK ){
      aS[nReady++].iOrig = i;
    }else if( rc!=SQLITE_NOTFOUND ){
      int t;
      for(t=0; t<nReady; t++) freeSyncState(&aS[t]);
      return rc;
    }
  }
  if( nReady==0 ) return SQLITE_OK;
  rc = runSyncWaves(aS, nReady);
  if( rc==SQLITE_OK ){
    for(i=0; i<nReady; i++){
      int idx = aS[i].iOrig;
      aDone[idx] = 1;
#ifdef DOLTLITE_PROLLY_CHECK
      {
        char *zErr = 0;
        int crc = prollyCheckTree(aMut[idx].pStore, &aMut[idx].newRoot,
                                  aMut[idx].flags, &zErr);
        if( crc==SQLITE_CORRUPT ){ sqlite3_free(zErr); abort(); }
        sqlite3_free(zErr);
        if( crc!=SQLITE_OK ) return crc;
      }
#endif
    }
  }
  return rc;
}

static int mutmapHasOnlyInserts(ProllyMutMap *pMap){
  int i;
  if( prollyMutMapIsEmpty(pMap) ) return 0;
  for(i=0; i<prollyMutMapCount(pMap); i++){
    if( pMap->aEntries[i].op!=PROLLY_EDIT_INSERT ) return 0;
  }
  return 1;
}

static int batchReplacementProbe(ProllyMutator *pMut){
  ProllyCursor cur;
  int nEdits = prollyMutMapCount(pMut->pEdits);
  int nProbe = nEdits < 16 ? nEdits : 16, i, rc = SQLITE_OK;

  prollyCursorInit(&cur, pMut->pStore, pMut->pCache, &pMut->oldRoot, pMut->flags);
  for(i=0; i<nProbe; i++){
    ProllyMutMapEntry *pEdit;
    const u8 *pOldVal;
    int idx = (int)(((i64)i * nEdits) / nProbe), res = 0, nOldVal;
    rc = prollyMutMapEntryAt(pMut->pEdits, idx, &pEdit);
    if( rc!=SQLITE_OK ) break;
    rc = (pMut->flags & PROLLY_NODE_INTKEY)
       ? prollyCursorSeekInt(&cur, prollyMutMapEntryIntKey(pEdit), &res)
       : prollyCursorSeekBlob(&cur, pEdit->pKey, pEdit->nKey, &res);
    if( rc!=SQLITE_OK || res!=0 || !prollyCursorIsValid(&cur) ){
      if( rc==SQLITE_OK ) rc = SQLITE_NOTFOUND;
      break;
    }
    prollyCursorValue(&cur, &pOldVal, &nOldVal);
    (void)pOldVal;
    if( pEdit->nZeroTail || pEdit->nVal!=nOldVal ){ rc = SQLITE_NOTFOUND; break; }
  }
  prollyCursorClose(&cur);
  return rc;
}

#define LEAF_SPLICE_MAX 128

static int tryReplaceBatchLeafDirect(
  ProllyMutator *pMut, const ProllyNode *pLeaf, ProllyMutMapIter *pIter,
  int isLast, ProllyHash *pHash, int *pChanged,
  u8 **ppData, int *pnData, u64 *pDirty,
  DirectReserveFn xReserve, void *pReserveCtx, ChunkWriteSlot *pOutSlot
){
  ProllyMutMapIter iter = *pIter;
  u8 *pData = 0;
  int nChanged = 0, nCopied = 0, i = 0, bLenChanged = 0, rc;
  int bFlat = (pLeaf->level==0 && pLeaf->nDataPhys==pLeaf->nData
            && pLeaf->nValuePrefix==0
            && (const u8*)pLeaf->aKeyOff==pLeaf->pData + 8);
  int bInt = (pLeaf->flags & PROLLY_NODE_INTKEY)!=0;
  u64 lastIntWord = 0, dirty = 0;
  int valBase;
  int aIdx[LEAF_SPLICE_MAX], anVal[LEAF_SPLICE_MAX];
  const u8 *apVal[LEAF_SPLICE_MAX];
  ProllyStats *pStats = pMut->pCache ? pMut->pCache->pStats : 0;

  if( pOutSlot ) pOutSlot->pPayload = 0;
  if( !pStats && pMut->pEdits ) pStats = pMut->pEdits->pStats;
  if( pLeaf->nItems==0 || (pLeaf->nDataPhys!=pLeaf->nData && !pLeaf->nValuePrefix) ){
    return SQLITE_NOTFOUND;
  }
  valBase = (int)(pLeaf->pValData - pLeaf->pData);
  if( bInt ) lastIntWord = PROLLY_GET_BE64(pLeaf->pKeyData + (size_t)(pLeaf->nItems - 1) * 8);
  while( prollyMutMapIterValid(&iter) ){
    ProllyMutMapEntry *pEd = prollyMutMapIterEntry(&iter);
    const u8 *pVal;
    int nVal, nAvail, exact = 0;
    if( i>=(int)pLeaf->nItems ) break;
    if( pEd->op!=PROLLY_EDIT_INSERT || pEd->nZeroTail ){
      if( bInt && pEd->nKey==8 ){
        if( PROLLY_GET_BE64(pEd->pKey)>lastIntWord ) break;
      }else{
        const u8 *pLastKey; int nLastKey;
        prollyNodeKey(pLeaf, pLeaf->nItems - 1, &pLastKey, &nLastKey);
        if( prollyKeyCmp(pEd->pKey, pEd->nKey, pLastKey, nLastKey)>0 ) break;
      }
      sqlite3_free(pData); return SQLITE_NOTFOUND;
    }
    if( bInt && pEd->nKey==8 ){
      u64 edWord = PROLLY_GET_BE64(pEd->pKey);
      if( edWord>lastIntWord ) break;
      if( PROLLY_GET_BE64(pLeaf->pKeyData + (size_t)i * 8)==edWord ) exact = 1;
      else i = prollyNodeFindRunEnd(pLeaf, i, pEd->pKey, pEd->nKey, &exact);
    }else{
      i = prollyNodeFindRunEnd(pLeaf, i, pEd->pKey, pEd->nKey, &exact);
    }
    if( !exact ){
      if( i>=(int)pLeaf->nItems ) break;
      sqlite3_free(pData); return SQLITE_NOTFOUND;
    }
    if( pLeaf->nValuePrefix && i!=nChanged ){ sqlite3_free(pData); return SQLITE_NOTFOUND; }
    prollyNodeValueSpan(pLeaf, i, &pVal, &nVal, &nAvail);
    if( pEd->nVal!=nVal ){
      if( !ppData || !bFlat || pData || nChanged>=LEAF_SPLICE_MAX ){
        sqlite3_free(pData); return SQLITE_NOTFOUND;
      }
      bLenChanged = 1;
    }
    if( nChanged<LEAF_SPLICE_MAX ){
      assert( nChanged==0 || i>aIdx[nChanged-1] );
      aIdx[nChanged] = i; apVal[nChanged] = pEd->pVal; anVal[nChanged] = pEd->nVal;
    }else{
      int iVal;
      if( bLenChanged ) return SQLITE_NOTFOUND;
      if( !pData ){
        pData = prollyNodeApplySameLenEdits(pLeaf, valBase, aIdx, apVal, anVal,
                                            LEAF_SPLICE_MAX, &nCopied, &dirty);
        if( !pData ) return SQLITE_NOTFOUND;
      }
      iVal = valBase + (int)PROLLY_GET_U32((const u8*)&pLeaf->aValOff[i]);
      if( iVal>nCopied ) memcpy(pData+nCopied, pLeaf->pData+nCopied, iVal-nCopied);
      if( nVal>0 ){ memcpy(pData+iVal, pEd->pVal, nVal); dirty |= prollyHashDirtyRange(iVal, nVal); }
      nCopied = iVal + nVal;
    }
    i++; nChanged++;
    prollyMutMapIterNext(&iter);
  }
  if( (isLast && prollyMutMapIterValid(&iter)) || (pLeaf->nValuePrefix && nChanged!=pLeaf->nItems) ){
    sqlite3_free(pData); return SQLITE_NOTFOUND;
  }
  if( bLenChanged ){
    int nOutData = 0;
    if( !prollyLeafMultiReplaceKeepsChunkShape(pLeaf, aIdx, anVal, nChanged, !isLast) ){
      return SQLITE_NOTFOUND;
    }
    if( xReserve && pOutSlot ){
      rc = prollyLeafSpliceMultiReplaceSize(pLeaf, aIdx, anVal, nChanged, &nOutData);
      if( rc==SQLITE_TOOBIG ) return SQLITE_NOTFOUND;
      rc = xReserve(pReserveCtx, nOutData, pOutSlot);
      if( rc!=SQLITE_OK ) return rc;
      prollyLeafSpliceMultiReplaceInto(pLeaf, pMut->flags, aIdx, apVal, anVal,
                                       nChanged, pOutSlot->pPayload, nOutData, &dirty);
    }else{
      sqlite3BeginBenignMalloc();
      rc = prollyLeafSpliceMultiReplace(pLeaf, pMut->flags, aIdx, apVal, anVal,
                                        nChanged, &pData, &nOutData, &dirty);
      sqlite3EndBenignMalloc();
      if( rc==SQLITE_TOOBIG || rc==SQLITE_NOMEM ) return SQLITE_NOTFOUND;
      if( rc!=SQLITE_OK ) return rc;
    }
#ifdef SQLITE_DEBUG
    {
      ProllyNode dbg;
      const u8 *pChk = (xReserve && pOutSlot && pOutSlot->pPayload) ? pOutSlot->pPayload : pData;
      assert( prollyNodeParse(&dbg, pChk, nOutData)==SQLITE_OK );
      assert( !prollyNodeHasSameChunkShape(pLeaf, 0) || prollyNodeHasSameChunkShape(&dbg, !isLast) );
    }
#endif
    *ppData = pData;
    if( pnData ){ *pnData = nOutData; }
    if( pDirty ){ *pDirty = dirty; }
    *pIter = iter; *pChanged = 1;
    return SQLITE_OK;
  }
  if( nChanged ){
    if( !pData && xReserve && pOutSlot ){
      rc = xReserve(pReserveCtx, pLeaf->nData, pOutSlot);
      if( rc!=SQLITE_OK ) return rc;
      prollyNodeApplySameLenEditsInto(pLeaf, valBase, aIdx, apVal, anVal,
                                      nChanged, pOutSlot->pPayload, &nCopied, &dirty);
      if( nCopied<pLeaf->nData ){
        memcpy(pOutSlot->pPayload + nCopied, pLeaf->pData + nCopied, pLeaf->nData - nCopied);
      }
      if( ppData ){ *ppData = 0; }
      if( pnData ){ *pnData = pLeaf->nData; }
      if( pDirty ){ *pDirty = dirty; }
    }else{
      if( !pData ){
        pData = prollyNodeApplySameLenEdits(pLeaf, valBase, aIdx, apVal, anVal,
                                            nChanged, &nCopied, &dirty);
        if( !pData ) return SQLITE_NOTFOUND;
      }
      if( nCopied<pLeaf->nData ) memcpy(pData+nCopied, pLeaf->pData+nCopied, pLeaf->nData-nCopied);
      memset(pData + pLeaf->nData, 0, PROLLY_NODE_BUFFER_SLOP);
      if( ppData ){ *ppData = pData; if( pnData ){ *pnData = pLeaf->nData; } if( pDirty ){ *pDirty = dirty; } }
      else{ rc = writeOwnedNode(pMut->pStore, 0, pData, pLeaf->nData, pHash); if( rc!=SQLITE_OK ) return rc; }
      pData = 0;
    }
    prollyStatAdd(pStats, nPendingMerge, nChanged);
  }
  sqlite3_free(pData);
  *pIter = iter; *pChanged = nChanged!=0;
  return SQLITE_OK;
}

static int replaceBatchLeafNoRechunk(
  ProllyMutator *pMut, const ProllyNode *pLeaf, ProllyMutMapIter *pIter,
  int isLast, ProllyHash *pHash, int *pChanged,
  u8 **ppData, int *pnData, u64 *pDirty,
  DirectReserveFn xReserve, void *pReserveCtx, ChunkWriteSlot *pOutSlot
){
  ProllyNodeBuilder b;
  int rc = SQLITE_OK, changed = 0, sizeChanged = 0, i;

  if( pDirty ) *pDirty = 0;
  rc = tryReplaceBatchLeafDirect(pMut, pLeaf, pIter, isLast,
                                 pHash, pChanged, ppData, pnData, pDirty,
                                 xReserve, pReserveCtx, pOutSlot);
  if( rc!=SQLITE_NOTFOUND ) return rc;

  prollyNodeBuilderInit(&b, 0, pMut->flags);
  for(i=0; i<(int)pLeaf->nItems; i++){
    const u8 *pCurKey, *pVal;
    int nCurKey, nVal, cmp = 1;
    ProllyMutMapEntry *pEd = 0;

    prollyNodeKey(pLeaf, i, &pCurKey, &nCurKey);
    prollyNodeValue(pLeaf, i, &pVal, &nVal);
    if( prollyMutMapIterValid(pIter) ){
      pEd = prollyMutMapIterEntry(pIter);
      cmp = prollyKeyCmp(pEd->pKey, pEd->nKey, pCurKey, nCurKey);
    }
    if( cmp<0 ){ rc = SQLITE_NOTFOUND; break; }
    if( cmp==0 ){
      if( pEd->nZeroTail ){ rc = SQLITE_NOTFOUND; break; }
      rc = prollyNodeBuilderAdd(&b, pCurKey, nCurKey, pEd->pVal, pEd->nVal);
      changed = 1;
      if( pEd->nVal!=nVal ) sizeChanged = 1;
      prollyMutMapIterNext(pIter);
    }else{
      rc = prollyNodeBuilderAdd(&b, pCurKey, nCurKey, pVal, nVal);
    }
    if( rc!=SQLITE_OK ) break;
  }
  if( rc==SQLITE_OK && isLast && prollyMutMapIterValid(pIter) ){
    rc = SQLITE_NOTFOUND;
  }
  if( rc==SQLITE_OK && changed ){
    if( ppData ){
      u8 *pData = 0;
      int nData = 0;
      rc = prollyNodeBuilderFinish(&b, &pData, &nData);
      if( rc==SQLITE_OK && sizeChanged ){
        ProllyNode node;
        rc = prollyNodeParse(&node, pData, nData);
        if( rc==SQLITE_OK && !prollyNodeHasSameChunkShape(&node, !isLast) ){
          rc = SQLITE_NOTFOUND;
        }
      }
      if( rc==SQLITE_OK ){ *ppData = pData; *pnData = nData; }
      else sqlite3_free(pData);
    }else if( sizeChanged ){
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

#define REPLACE_BATCH_HELD 64

typedef struct ReplaceHeldItem ReplaceHeldItem;
struct ReplaceHeldItem {
  u8 *pData;
  int nData;
  u8 *pParentData;
  int iHash;
  ProllyCacheEntry *pOldEntry;
  u64 dirtyMask;
  ChunkWriteSlot slot;
  u8 bDirect;
};

typedef struct ReplaceHeldBatch ReplaceHeldBatch;
struct ReplaceHeldBatch {
  ReplaceHeldItem aLeaf[REPLACE_BATCH_HELD];
  int nLeaf;
  ReplaceHeldItem aInt[REPLACE_BATCH_HELD];
  int nInt;
  ChunkWriteBatch leafBatch;
};

static void freeHeldItems(ProllyCache *pCache, ReplaceHeldItem *a, int *pn){
  int i, n = *pn;
  for(i=0; i<n; i++){
    if( a[i].pOldEntry && pCache ) prollyCacheRelease(pCache, a[i].pOldEntry);
    if( !a[i].bDirect ) sqlite3_free(a[i].pData);
  }
  *pn = 0;
}

static void freeHeldBatch(ProllyCache *pCache, ReplaceHeldBatch *pBatch){
  if( !pBatch ) return;
  chunkStoreAbortReservedBatch(&pBatch->leafBatch);
  freeHeldItems(pCache, pBatch->aLeaf, &pBatch->nLeaf);
  freeHeldItems(pCache, pBatch->aInt, &pBatch->nInt);
}

static SQLITE_NOINLINE int flushHeldItems(
  ChunkStore *pStore, ProllyCache *pCache, ChunkWriteBatch *pWBatch,
  ReplaceHeldItem *a, int *pn
){
  ProllyHash aHash[REPLACE_BATCH_HELD];
  int rc = SQLITE_OK, bHasDirty = 0, i, n = *pn, bDirect = (pWBatch && pWBatch->bActive);
  if( n<=0 ) return SQLITE_OK;
  for(i=0; i<n; i++){
    if( a[i].pOldEntry && a[i].pOldEntry->aChunkCV && a[i].dirtyMask ){ bHasDirty = 1; break; }
  }
  if( bHasDirty ){
    ProllyDirtyHashItem aItems[REPLACE_BATCH_HELD];
    memset(aItems, 0, (size_t)n * sizeof(aItems[0]));
    for(i=0; i<n; i++){
      aItems[i].pData = a[i].pData; aItems[i].nData = a[i].nData; aItems[i].pOutHash = &aHash[i];
      if( a[i].pOldEntry && a[i].pOldEntry->aChunkCV && a[i].dirtyMask ){
        aItems[i].aOldCVs = a[i].pOldEntry->aChunkCV;
        aItems[i].nOldCVs = (int)a[i].pOldEntry->nChunkCV;
        aItems[i].dirtyMask = a[i].dirtyMask;
      }
    }
    prollyHashRehashDirtyMany(aItems, n);
  }else{
    const u8 *apData[REPLACE_BATCH_HELD];
    int anData[REPLACE_BATCH_HELD];
    for(i=0; i<n; i++){ apData[i] = a[i].pData; anData[i] = a[i].nData; }
    prollyHashComputeMany(apData, anData, n, aHash);
  }
  if( bDirect ){
    ChunkWriteSlot aSlot[REPLACE_BATCH_HELD];
    for(i=0; i<n; i++){ assert( a[i].bDirect ); aSlot[i] = a[i].slot; }
    rc = chunkStoreCommitReservedBatch(pWBatch, aSlot, aHash, n, 0);
  }
  for(i=0; i<n && rc==SQLITE_OK; i++){
    if( !bDirect ) rc = chunkStorePutHashed(pStore, a[i].pData, a[i].nData, &aHash[i]);
    if( rc==SQLITE_OK ){
      memcpy(a[i].pParentData + a[i].iHash, aHash[i].data, PROLLY_HASH_SIZE);
      prollyCacheDemoteIfChanged(pCache, a[i].pOldEntry, &aHash[i]);
    }
  }
  freeHeldItems(pCache, a, pn);
  return rc;
}

typedef struct HeldReserveCtx HeldReserveCtx;
struct HeldReserveCtx {
  ChunkStore *pStore; ProllyCache *pCache; ReplaceHeldBatch *pBatch;
};
static int reserveFromHeldBatch(void *pCtx, int nData, ChunkWriteSlot *pSlot){
  HeldReserveCtx *c = (HeldReserveCtx*)pCtx;
  ReplaceHeldBatch *pB = c->pBatch;
  int rc;
  if( pB->nLeaf>0 && (!pB->leafBatch.bActive || pB->nLeaf>=REPLACE_BATCH_HELD) ){
    rc = flushHeldItems(c->pStore, c->pCache, &pB->leafBatch, pB->aLeaf, &pB->nLeaf);
    if( rc!=SQLITE_OK ) return rc;
  }
  rc = chunkStoreReserveBatchSlot(&pB->leafBatch, nData, pSlot);
  if( rc==SQLITE_FULL && pB->nLeaf>0 ){
    rc = flushHeldItems(c->pStore, c->pCache, &pB->leafBatch, pB->aLeaf, &pB->nLeaf);
    if( rc==SQLITE_OK ) rc = chunkStoreReserveBatchSlot(&pB->leafBatch, nData, pSlot);
  }
  return rc;
}

static int flushHeldBatchAll(ProllyMutator *pMut, ReplaceHeldBatch *pBatch){
  int rc = flushHeldItems(pMut->pStore, pMut->pCache, &pBatch->leafBatch,
                          pBatch->aLeaf, &pBatch->nLeaf);
  if( rc==SQLITE_OK ){
    rc = flushHeldItems(pMut->pStore, pMut->pCache, 0,
                        pBatch->aInt, &pBatch->nInt);
  }
  return rc;
}

static void pushHeldItem(
  ReplaceHeldItem *a, int *pn, u8 *pData, int nData,
  const ChunkWriteSlot *pSlot, u8 *pParentData, int iHash,
  ProllyCacheEntry *pOld, u64 dirtyMask
){
  ReplaceHeldItem *pItem = &a[(*pn)++];
  pItem->pData = pSlot ? pSlot->pPayload : pData;
  pItem->nData = pSlot ? pSlot->nData : nData;
  pItem->pParentData = pParentData; pItem->iHash = iHash;
  pItem->pOldEntry = pOld; pItem->dirtyMask = dirtyMask;
  pItem->bDirect = pSlot ? 1 : 0;
  if( pSlot ) pItem->slot = *pSlot;
}

static int replaceBatchNodeNoRechunk(
  ProllyMutator *pMut, const ProllyNode *pNode, ProllyCacheEntry *pNodeEntry,
  ProllyMutMapIter *pIter, int isLast, ProllyHash *pHash, int *pChanged,
  ReplaceHeldBatch *pBatch, u8 *pParentBuf, int iParentHash
){
  ProllyNodeBuilder b;
  u8 *pData;
  int rc = SQLITE_OK, changed = 0, i;
  u64 nodeDirty = 0;

  if( pNode->level==0 ){
    return replaceBatchLeafNoRechunk(pMut, pNode, pIter, isLast,
                                     pHash, pChanged, 0, 0, 0, 0, 0, 0);
  }
  prollyNodeBuilderInit(&b, pNode->level, pMut->flags);
  pData = prollyNodeCopyData(pNode);
  if( pData && !prollyNodeHasSubtreeCounts(pNode) ){ sqlite3_free(pData); pData = 0; }
  for(i=0; i<(int)pNode->nItems; i++){
    const u8 *pBoundKey, *pChildVal;
    int nBoundKey, nChildVal, childChanged = 0, nLeafData = 0;
    int childIsLast = isLast && (i==(int)pNode->nItems - 1);
    int forceDescend = childIsLast && prollyMutMapIterValid(pIter);
    ProllyHash childHash, newChildHash;
    u64 childCount = 0, leafDirty = 0;
    u8 *pLeafData = 0;
    ProllyCacheEntry *pLeafOld = 0;
    ChunkWriteSlot leafSlot;
    int bHold = pData!=0 && pNode->level==1 && pBatch!=0;
    HeldReserveCtx hCtx;
    hCtx.pStore = pMut->pStore; hCtx.pCache = pMut->pCache; hCtx.pBatch = pBatch;
    memset(&leafSlot, 0, sizeof(leafSlot));

    prollyNodeKey(pNode, i, &pBoundKey, &nBoundKey);
    prollyNodeValue(pNode, i, &pChildVal, &nChildVal);
    if( nChildVal!=PROLLY_HASH_SIZE ){ rc = SQLITE_CORRUPT; goto batch_done; }
    memcpy(&childHash, pChildVal, PROLLY_HASH_SIZE);
    newChildHash = childHash;
    if( pData==0 ){
      rc = parentChildSubtreeCount(pMut->pStore, pMut->pCache, pNode, i, &childCount);
      if( rc!=SQLITE_OK ) goto batch_done;
    }
    if( forceDescend || subtreeHasEdits(pIter, pBoundKey, nBoundKey) ){
      ProllyCacheEntry *pChildEntry = prollyCacheGetPrefix(pMut->pCache, &childHash, 0);
      int slotOff = (int)(pChildVal - pNode->pData);
      rc = SQLITE_NOTFOUND;
      if( pChildEntry
       && (pChildEntry->node.level != pNode->level - 1
           || !prollyNodeKeyFlagsMatch(&pChildEntry->node, pMut->flags)) ){
        prollyCacheRelease(pMut->pCache, pChildEntry);
        pChildEntry = 0; rc = SQLITE_CORRUPT;
      }else if( pChildEntry && pChildEntry->node.nValuePrefix ){
        rc = tryReplaceBatchLeafDirect(pMut, &pChildEntry->node, pIter,
                 childIsLast, &newChildHash, &childChanged,
                 bHold ? &pLeafData : 0, &nLeafData, &leafDirty,
                 bHold ? reserveFromHeldBatch : 0, &hCtx, &leafSlot);
        prollyCacheRelease(pMut->pCache, pChildEntry);
        pChildEntry = 0;
      }
      if( rc==SQLITE_NOTFOUND ){
        rc = pChildEntry ? SQLITE_OK
                         : prollyLoadNode(pMut->pStore, pMut->pCache, &childHash, &pChildEntry);
        if( rc==SQLITE_OK ){
          if( pChildEntry->node.level != pNode->level - 1
           || !prollyNodeKeyFlagsMatch(&pChildEntry->node, pMut->flags) ){
            rc = SQLITE_CORRUPT;
          }else if( bHold && pChildEntry->node.level==0 ){
            rc = replaceBatchLeafNoRechunk(pMut, &pChildEntry->node, pIter,
                     childIsLast, &newChildHash, &childChanged,
                     &pLeafData, &nLeafData, &leafDirty,
                     reserveFromHeldBatch, &hCtx, &leafSlot);
            if( rc==SQLITE_OK && (pLeafData || leafSlot.pPayload)
             && pChildEntry->aChunkCV && leafDirty ){
              pChildEntry->nRef++; pLeafOld = pChildEntry;
            }
          }else{
            u8 *pSubParent = (pNode->level==2 && pData!=0) ? pData : 0;
            rc = replaceBatchNodeNoRechunk(pMut, &pChildEntry->node, pChildEntry, pIter,
                     childIsLast, &newChildHash, &childChanged, pBatch, pSubParent, slotOff);
          }
          prollyCacheRelease(pMut->pCache, pChildEntry);
        }
      }
    if( rc==SQLITE_OK && (pLeafData || leafSlot.pPayload) ){
      if( pLeafData && pBatch->leafBatch.bActive ){
        rc = flushHeldItems(pMut->pStore, pMut->pCache, &pBatch->leafBatch, pBatch->aLeaf, &pBatch->nLeaf);
      }
      if( rc==SQLITE_OK ){
        pushHeldItem(pBatch->aLeaf, &pBatch->nLeaf, pLeafData, nLeafData,
                     leafSlot.pPayload ? &leafSlot : 0, pData, slotOff, pLeafOld, leafDirty);
        pLeafData = 0; pLeafOld = 0;
        nodeDirty |= prollyHashDirtyRange(slotOff, PROLLY_HASH_SIZE);
        if( pBatch->nLeaf==REPLACE_BATCH_HELD ){
          rc = flushHeldItems(pMut->pStore, pMut->pCache, &pBatch->leafBatch, pBatch->aLeaf, &pBatch->nLeaf);
        }
        childChanged = 0; changed = 1;
      }
    }
    if( pLeafOld ) prollyCacheRelease(pMut->pCache, pLeafOld);
    if( rc!=SQLITE_OK ){ sqlite3_free(pLeafData); goto batch_done; }
    if( childChanged ){
      changed = 1; nodeDirty |= prollyHashDirtyRange(slotOff, PROLLY_HASH_SIZE);
      if( pData && childChanged==1 ) memcpy(pData + slotOff, newChildHash.data, PROLLY_HASH_SIZE);
    }
    }
    if( pData==0 ){
      rc = prollyNodeBuilderAddWithCount(&b, pBoundKey, nBoundKey,
               (childChanged ? newChildHash.data : childHash.data), PROLLY_HASH_SIZE, childCount);
      if( rc!=SQLITE_OK ) goto batch_done;
    }
  }
  if( pNode->level==2 && pBatch ){
    rc = flushHeldBatchAll(pMut, pBatch);
    if( rc!=SQLITE_OK ) goto batch_done;
  }
  if( changed ){
    if( pNode->level==1 && pData && pBatch && pParentBuf ){
      ProllyCacheEntry *pIntOld = 0;
      if( pNodeEntry && pNodeEntry->aChunkCV && nodeDirty ){ pNodeEntry->nRef++; pIntOld = pNodeEntry; }
      pushHeldItem(pBatch->aInt, &pBatch->nInt, pData, pNode->nData, 0,
                   pParentBuf, iParentHash, pIntOld, nodeDirty);
      pData = 0; changed = 2;
      if( pBatch->nInt==REPLACE_BATCH_HELD ){
        rc = flushHeldBatchAll(pMut, pBatch);
        if( rc!=SQLITE_OK ) goto batch_done;
      }
    }else{
      if( pNode->level==1 && pBatch && pBatch->nLeaf ){
        rc = flushHeldItems(pMut->pStore, pMut->pCache, &pBatch->leafBatch, pBatch->aLeaf, &pBatch->nLeaf);
        if( rc!=SQLITE_OK ) goto batch_done;
      }
      if( pData ){
        rc = writeOwnedNodeEx(pMut->pStore, 0, pNodeEntry, nodeDirty, 0, pData, pNode->nData, pHash);
        pData = 0;
      }else{
        rc = writeBuilderNode(pMut->pStore, 0, &b, pHash);
      }
    }
  }
batch_done:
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
  ReplaceHeldBatch *pBatch = 0;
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
    if( prollyKeyCmp(pFirst->pKey, pFirst->nKey, pMaxKey, nMaxKey)>0 ) rc = SQLITE_NOTFOUND;
  }
  if( rc==SQLITE_OK ){
    sqlite3BeginBenignMalloc();
    pBatch = (ReplaceHeldBatch*)sqlite3_malloc(sizeof(ReplaceHeldBatch));
    sqlite3EndBenignMalloc();
    if( pBatch ){
      pBatch->nLeaf = 0; pBatch->nInt = 0;
      chunkStoreWriteBatchInit(pMut->pStore, &pBatch->leafBatch);
    }
    rc = replaceBatchNodeNoRechunk(pMut, pRootNode, pRootEntry, &iter, 1,
                                   &newRoot, &changed, pBatch, 0, 0);
    assert( rc!=SQLITE_OK || !pBatch || (pBatch->nLeaf==0 && pBatch->nInt==0) );
    freeHeldBatch(pMut->pCache, pBatch);
    sqlite3_free(pBatch);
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
    rc = trySingleOrPairNoRechunk(pMut);
    if( rc==SQLITE_NOTFOUND ) rc = tryReplaceBatchNoRechunk(pMut);
    if( rc==SQLITE_NOTFOUND ) rc = streamingMerge(pMut);
  }
#ifdef DOLTLITE_PROLLY_CHECK
  if( rc==SQLITE_OK ){
    if( !prollyHashIsEmpty(&pMut->oldRoot) && prollyHashIsEmpty(&pMut->newRoot) ){
      ProllyMutMapIter it;
      int hasInsert = 0;
      (void)prollyMutMapIterFirst(&it, pMut->pEdits);
      while( prollyMutMapIterValid(&it) ){
        if( prollyMutMapIterEntry(&it)->op==PROLLY_EDIT_INSERT ){ hasInsert = 1; break; }
        prollyMutMapIterNext(&it);
      }
      if( hasInsert ){
        fprintf(stderr, "doltlite: empty root from non-empty input with INSERT (S5)\n");
        sqlite3_log(SQLITE_CORRUPT, "prolly mutate empty-root regression");
        abort();
      }
    }
    {
      char *zErr = 0;
      int crc = prollyCheckTree(pMut->pStore, &pMut->newRoot, pMut->flags, &zErr);
      if( crc==SQLITE_CORRUPT ){
        fprintf(stderr, "doltlite: prolly tree invariant violated: %s\n", zErr ? zErr : "");
        sqlite3_free(zErr); abort();
      }
      if( crc!=SQLITE_OK ) rc = crc;
      sqlite3_free(zErr);
    }
  }
#endif
  return rc;
}

int prollyMutateInsert(
  ChunkStore *pStore, ProllyCache *pCache, const ProllyHash *pRoot, u8 flags,
  const u8 *pKey, int nKey, i64 intKey, const u8 *pVal, int nVal,
  ProllyHash *pNewRoot
){
  ProllyMutMap mm;
  ProllyMutator mut;
  int rc = prollyMutMapInit(&mm, (flags & PROLLY_NODE_INTKEY) ? 1 : 0);
  if( rc!=SQLITE_OK ) return rc;
  rc = prollyMutMapInsert(&mm, pKey, nKey, intKey, pVal, nVal);
  if( rc==SQLITE_OK ){
    memset(&mut, 0, sizeof(mut));
    mut.pStore = pStore; mut.pCache = pCache;
    memcpy(&mut.oldRoot, pRoot, sizeof(ProllyHash));
    mut.pEdits = &mm; mut.flags = flags;
    rc = prollyMutateFlush(&mut);
    if( rc==SQLITE_OK ) memcpy(pNewRoot, &mut.newRoot, sizeof(ProllyHash));
  }
  prollyMutMapFree(&mm);
  return rc;
}

#endif
