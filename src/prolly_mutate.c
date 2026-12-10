
#ifdef DOLTLITE_PROLLY

#include "prolly_mutate.h"
#include "prolly_cursor.h"
#include "prolly_check.h"
#include "prolly_xxhash.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

typedef ProllyDirectReserveFn DirectReserveFn;

static int tryReplaceBatchLeafDirect(
  ProllyMutator*, const ProllyNode*, ProllyMutMapIter*, int,
  ProllyHash*, int*, u8**, int*, u64*,
  DirectReserveFn, void*, ChunkWriteSlot*
);

typedef struct ChunkerReserveCtx ChunkerReserveCtx;
struct ChunkerReserveCtx {
  ProllyChunker *pCh;
  const ProllyNode *pL1Node;
  u8 **ppL1;
  int *pbPatchL1;
  int iItem;
};
static int reserveFromChunker(void *pCtx, int nData, ChunkWriteSlot *pSlot){
  ChunkerReserveCtx *c = (ChunkerReserveCtx*)pCtx;
  if( c->pbPatchL1 && *c->pbPatchL1 && !*c->ppL1 ){
    *c->ppL1 = prollyNodeCopyData(c->pL1Node);
    if( !*c->ppL1 ){
      int rc = prollyChunkerAbortPatchedL1(c->pCh, c->pL1Node, 0, c->iItem);
      *c->pbPatchL1 = 0;
      if( rc!=SQLITE_OK ) return rc;
    }
  }
  return prollyChunkerReserveLeafSlot(c->pCh, nData, pSlot);
}

static int prollyNodeKeyFlagsMatch(const ProllyNode *pNode, u8 flags){
  return (pNode->flags & (PROLLY_NODE_INTKEY | PROLLY_NODE_BLOBKEY))
      == (flags & (PROLLY_NODE_INTKEY | PROLLY_NODE_BLOBKEY));
}

static SQLITE_INLINE int nodeHasZeroValues(const ProllyNode *pNode){
  return pNode->pValOff!=0
      && prollyNodeOffset(pNode->pValOff, pNode->nItems)==0;
}

#define parentChildSubtreeCount prollyMutateParentChildCount
#define appendNodeEntryToBuilder prollyMutateAppendNodeEntry
#define buildPatchedInternalNode prollyMutateBuildPatchedInternal
#define buildEditedLeaf prollyMutateBuildEditedLeaf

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
      u32 off = prollyNodeOffset(pLeaf->pKeyOff, j);
      const u8 *pCurKey = pLeaf->pKeyData + off;
      int nCurKey = (int)(prollyNodeOffset(pLeaf->pKeyOff, j+1) - off);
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
        if( bPatchL1 || prollyChunkerLevelsBelowEmpty(pChunker, 1) ){
          int changed = 0, nLeafData = 0;
          int nOutItems = (int)pChildEntry->node.nItems;
          int bZeroVal = nodeHasZeroValues(&pChildEntry->node);
          u8 *pLeafData = 0;
          u64 leafDirty = 0;
          ChunkWriteSlot leafSlot;
          ChunkerReserveCtx rCtx;
          DirectReserveFn xRes = 0;
          memset(&leafSlot, 0, sizeof(leafSlot));
          if( pMut->pStore->isMemory || !pCache || pChunker->bNoLeafCache ){
            rCtx.pCh = pChunker; rCtx.pL1Node = pNode;
            rCtx.ppL1 = &pL1Data; rCtx.pbPatchL1 = &bPatchL1; rCtx.iItem = i;
            xRes = reserveFromChunker;
          }
          rc = bZeroVal
            ? prollyMutateTrySpliceZeroValLeafDirect(pMut, &pChildEntry->node,
                  pIter, childIsLast, &nOutItems, &pLeafData, &nLeafData,
                  &leafDirty, xRes, &rCtx, &leafSlot)
            : tryReplaceBatchLeafDirect(pMut, &pChildEntry->node, pIter,
                  childIsLast, &childHash, &changed, &pLeafData, &nLeafData,
                  &leafDirty, xRes, &rCtx, &leafSlot);
          if( rc==SQLITE_OK && (pLeafData || leafSlot.pPayload) ){
            const ProllyNode *pLeaf = &pChildEntry->node;
            int bKeep = (!bZeroVal && pLeaf->nDataPhys==pLeaf->nData
                      && pLeaf->nValuePrefix==0
                      && pLeaf->flags==(u8)(pMut->flags & (u8)~PROLLY_NODE_SUBTREE_COUNTS));
            if( bPatchL1 && !pL1Data ){
              assert( !leafSlot.pPayload );
              pL1Data = prollyNodeCopyData(pNode);
              if( !pL1Data ){
                rc = prollyChunkerAbortPatchedL1(pChunker, pNode, 0, i);
                bPatchL1 = 0;
                if( rc!=SQLITE_OK ){ sqlite3_free(pLeafData); pLeafData = 0; }
              }
            }
            if( rc==SQLITE_OK && bPatchL1 ){
              int slotOff = (int)(pChildVal - pNode->pData);
              l1Dirty |= prollyHashDirtyRange(slotOff, PROLLY_HASH_SIZE);
              if( nOutItems!=(int)pLeaf->nItems ){
                int cntOff = (int)(pNode->pSubtreeCounts - pNode->pData) + i * 8;
                u64 cnt = (u64)nOutItems;
                PROLLY_PUT_U32(pL1Data + cntOff, (u32)cnt);
                PROLLY_PUT_U32(pL1Data + cntOff + 4, (u32)(cnt >> 32));
                l1Dirty |= prollyHashDirtyRange(cntOff, 8);
              }
              bL1Changed = 1;
              rc = leafSlot.pPayload
                ? prollyChunkerDeferPatchedDirectLeaf(pChunker, pL1Data, slotOff,
                      &leafSlot, pChildEntry, leafDirty, bKeep)
                : prollyChunkerDeferPatchedLeaf(pChunker, pL1Data, slotOff,
                      pLeafData, nLeafData, pChildEntry, leafDirty, bKeep);
            }else if( rc==SQLITE_OK ){
              rc = leafSlot.pPayload
                ? prollyChunkerAddDirectLeaf(pChunker, pBoundKey, nBoundKey,
                      &leafSlot, (u64)nOutItems, pChildEntry, leafDirty, bKeep)
                : prollyChunkerAddLeafNode(pChunker, pBoundKey, nBoundKey,
                      pLeafData, nLeafData, (u64)nOutItems, pChildEntry, leafDirty, bKeep);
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
    if( rc==SQLITE_OK && pRootNode->level>=2 && pMut->pEdits->nEntries>=1024 ){
      chunker.bNoLeafCache = 1;
    }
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

static int patchAndWriteInternal(
  ProllyMutator *pMut, ProllyCacheEntry *pEntry,
  int idx1, const ProllyHash *pHash1, int delta1,
  int idx2, const ProllyHash *pHash2, int delta2,
  const u8 *pReplaceKey, int nReplaceKey, ProllyHash *pOut
){
  u8 *pData = 0, bStolen = 0;
  int nData = 0;
  u64 dirty = 0;
  const ProllyNode *pNode = &pEntry->node;
  ProllyNode patchedNode;
  int rc = buildPatchedInternalNode(pMut, pNode, pEntry, idx1, pHash1, delta1,
      idx2, pHash2, delta2, pReplaceKey, nReplaceKey, &pData, &nData, &dirty,
      0, 0, &bStolen, 0);
  if( rc!=SQLITE_OK ) return rc;
  if( bStolen ){
    ProllyWriteNodeItem item;
    memset(&item, 0, sizeof(item));
    item.pOld = pEntry; item.dirtyMask = dirty; item.pData = pData;
    item.nData = nData; item.pOutHash = pOut; item.bStolen = 1;
    return prollyChunkerWriteNodeBatchDirect(pMut->pStore, pMut->pCache, 0, &item, 1);
  }
  return writeOwnedNodeEx(pMut->pStore, pMut->pCache, pEntry, dirty,
      dirty ? prollyCacheInitPatchedInternalNode(&patchedNode, pNode, idx1, pReplaceKey) : 0,
      pData, nData, pOut);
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
    rc = buildPatchedInternalNode(pMut, &pDelE->node, pDelE, pDelCur->aLevel[lvl].idx,
             &delHash, -1, -1, 0, 0, 0, 0, &pDelD, &nDelD, &delDirty, 0, 0, 0, 0);
    if( rc==SQLITE_OK ){
      rc = buildPatchedInternalNode(pMut, &pInsE->node, pInsE, pInsCur->aLevel[lvl].idx,
               &insHash, insDelta, -1, 0, 0, 0, 0, &pInsD, &nInsD, &insDirty, 0, 0, 0, 0);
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
  u8 *pGoodData = 0, *pKeyCopy = 0, bGoodStolen = 0;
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
  rc = buildEditedLeaf(pMut->pCache, pGoodEntry, pMut->flags,
           bBadIsDel ? -1 : pDelCur->aLevel[leafDepth].idx,
           bBadIsDel ? pInsCur->aLevel[leafDepth].idx : -1,
           bBadIsDel ? insRes : 0, bBadIsDel ? pIns : 0,
           &pGoodData, &nGoodData, &goodDirty, &goodParsedNode, &pGoodParsed,
           0, 0, &bGoodStolen, 0);
  if( rc==SQLITE_OK ){
    if( bGoodStolen ){
      ProllyWriteNodeItem item;
      memset(&item, 0, sizeof(item));
      item.pOld = pGoodEntry; item.dirtyMask = goodDirty; item.pParsed = pGoodParsed;
      item.pData = pGoodData; item.nData = nGoodData; item.pOutHash = &goodHash;
      item.bStolen = bGoodStolen;
      rc = prollyChunkerWriteNodeBatchDirect(pMut->pStore, pMut->pCache, 0, &item, 1);
    }else{
      rc = writeOwnedNodeEx(pMut->pStore, pMut->pCache, pGoodEntry, goodDirty,
                            pGoodParsed, pGoodData, nGoodData, &goodHash);
    }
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
  u8 bLeafStolen[2];
  u8 bLeafDirect[2];
  u8 rechunkKind;
  int iOrig, nLeaf, lca, delta[2], nRepKey, nLeafData[2];
  int rDelIdx, rInsIdx, rInsRes;
  const ProllyMutMapEntry *pRIns;
  const u8 *pRepKey;
  ProllyHash h[2];
  u8 *pLeafData[2];
  i64 iLeafSlotOff[2];
  u64 leafDirty[2];
  ProllyNode leafParsed[2];
  const ProllyNode *pLeafParsed[2];
};

static void freeSyncState(SyncMutState *pS){
  int b;
  for(b=0; b<2; b++){
    if( !pS->bLeafDirect[b] && !pS->bLeafStolen[b] ) sqlite3_free(pS->pLeafData[b]);
    pS->pLeafData[b] = 0;
  }
  if( pS->bCurOpen[1] ){ prollyCursorClose(&pS->cur[1]); pS->bCurOpen[1] = 0; }
  if( pS->bCurOpen[0] ){ prollyCursorClose(&pS->cur[0]); pS->bCurOpen[0] = 0; }
}

static void clearVerifiedDelete(ProllyMutator *pMut, ProllyMutMapEntry *pDel){
  if( pDel->bNeedVerify ){
    pDel->bNeedVerify = 0;
    pMut->pEdits->nNeedVerify--;
    prollyMutMapNoteInTree(pMut->pEdits, pDel, &pMut->oldRoot);
  }
}

static int setDeferredRechunk(
  SyncMutState *pS, u8 kind, int delIdx, int insIdx, int insRes,
  const ProllyMutMapEntry *pIns, int delta, int lca
){
  pS->rechunkKind = kind;
  pS->rDelIdx = delIdx; pS->rInsIdx = insIdx; pS->rInsRes = insRes;
  pS->pRIns = pIns; pS->delta[0] = delta; pS->lca = lca;
  return SQLITE_ROW;
}

static int runDeferredRechunk(SyncMutState *pS){
  int rc = SQLITE_NOTFOUND;
  if( pS->rechunkKind==1 ){
    rc = applyLocalWindowSingle(pS->pMut, &pS->cur[0], pS->rDelIdx,
             pS->rInsIdx, pS->rInsRes, pS->pRIns, pS->delta[0]);
  }else if( pS->rechunkKind==2 ){
    rc = applyAppendSingleNoSplit(pS->pMut, &pS->cur[0], pS->pRIns);
    if( rc==SQLITE_NOTFOUND ){
      rc = applyLocalWindowSingle(pS->pMut, &pS->cur[0], -1,
               pS->rInsIdx, -1, pS->pRIns, 1);
    }
  }else if( pS->rechunkKind==3 ){
    rc = applyPairLocalRechunk(pS->pMut, &pS->cur[0], &pS->cur[1],
             pS->pRIns, pS->rInsRes, pS->lca, pS->rDelIdx);
  }
  freeSyncState(pS);
  return rc;
}

static int prepareSyncSingleOrPair(
  ProllyMutator *pMut, SyncMutState *pS, ChunkWriteBatch *pWBatch
){
  int nEd = prollyMutMapCount(pMut->pEdits), rc = SQLITE_NOTFOUND;
  pS->pMut = pMut; pS->nLeaf = 0; pS->lca = -1; pS->rechunkKind = 0;
  pS->bCurOpen[0] = pS->bCurOpen[1] = 0;
  pS->bLeafStolen[0] = pS->bLeafStolen[1] = 0;
  pS->bLeafDirect[0] = pS->bLeafDirect[1] = 0;
  pS->pRepKey = 0; pS->nRepKey = 0;
  pS->pLeafData[0] = pS->pLeafData[1] = 0;
  pS->iLeafSlotOff[0] = pS->iLeafSlotOff[1] = 0;
  pS->leafDirty[0] = pS->leafDirty[1] = 0;
  pS->pLeafParsed[0] = pS->pLeafParsed[1] = 0;
  if( !pMut->pCache || prollyHashIsEmpty(&pMut->oldRoot) || (nEd!=1 && nEd!=2) ){
    return SQLITE_NOTFOUND;
  }
  if( nEd==1 ){
    ProllyMutMapEntry *pEd = &pMut->pEdits->aEntries[0];
    ProllyCacheEntry *pLeafEntry;
    const ProllyNode *pLeaf;
    int res = 0, idx, bRight, delIdx = -1, insIdx = -1, insRes = 0, delta = 0;
    if( (pEd->op==PROLLY_EDIT_INSERT && pEd->nZeroTail)
     || ((pMut->flags & PROLLY_NODE_INTKEY) && pEd->nKey!=8) ) return SQLITE_NOTFOUND;
    pS->bCurOpen[0] = 1;
    rc = seekEditCursor(pMut, pEd, &pS->cur[0], &res);
    if( rc!=SQLITE_OK ) goto prep_fail;
    pLeafEntry = pS->cur[0].aLevel[pS->cur[0].iLevel].pEntry;
    pLeaf = &pLeafEntry->node;
    idx = pS->cur[0].aLevel[pS->cur[0].iLevel].idx;
    bRight = cursorLeafIsRightmost(&pS->cur[0]);
    if( pEd->op==PROLLY_EDIT_DELETE ){
      if( res!=0 ){ rc = SQLITE_NOTFOUND; goto prep_fail; }
      clearVerifiedDelete(pMut, pEd);
      if( pLeaf->nItems<=1 || idx>=(int)pLeaf->nItems - 1
       || !prollyLeafEditKeepsChunkShape(pLeaf, idx, -1, 0, 0, 0, 0, !bRight) ){
        if( pS->cur[0].iLevel>=1 ){
          return setDeferredRechunk(pS, 1, idx, -1, 0, 0, -1, -1);
        }
        rc = SQLITE_NOTFOUND; goto prep_fail;
      }
      delIdx = idx; delta = -1;
    }else if( res==0 ){
      const u8 *pOldV; int nOldV;
      prollyNodeValue(pLeaf, idx, &pOldV, &nOldV); (void)pOldV;
      if( nOldV!=pEd->nVal && !prollyLeafEditKeepsChunkShape(
            pLeaf, -1, idx, 0, pEd->pKey, pEd->nKey, pEd->nVal, !bRight) ){
        if( pS->cur[0].iLevel>=1 ){
          return setDeferredRechunk(pS, 1, -1, idx, 0, pEd, 0, -1);
        }
        rc = SQLITE_NOTFOUND; goto prep_fail;
      }
      insIdx = idx;
    }else{
      int cmp = compareEditToCursorKey(pMut, pEd, &pS->cur[0]);
      if( cmp>0 && bRight && idx==(int)pLeaf->nItems - 1 ){
        if( pLeaf->level==0 && pLeaf->nDataPhys==pLeaf->nData
         && pLeaf->nValuePrefix==0 && pLeaf->pKeyOff==pLeaf->pData + 8
         && !prollyNodeEndsAtBoundary(pLeaf)
         && !prollyNodeAppendWouldSplit(pLeaf, pEd->pKey, pEd->nKey, pEd->nVal) ){
          rc = buildEditedLeaf(pMut->pCache, pLeafEntry, pMut->flags, -1,
                   (int)pLeaf->nItems, -1, pEd, &pS->pLeafData[0], &pS->nLeafData[0],
                   &pS->leafDirty[0], &pS->leafParsed[0], &pS->pLeafParsed[0],
                   pWBatch, &pS->iLeafSlotOff[0], &pS->bLeafStolen[0], &pS->bLeafDirect[0]);
          if( rc!=SQLITE_OK ) goto prep_fail;
          pS->nLeaf = 1; pS->delta[0] = 1; pS->pRepKey = pEd->pKey; pS->nRepKey = pEd->nKey;
          return SQLITE_OK;
        }
        return setDeferredRechunk(pS, 2, -1, (int)pLeaf->nItems, -1, pEd, 1, -1);
      }
      if( cmp>=0 || idx<0 || idx>=(int)pLeaf->nItems ){ rc = SQLITE_NOTFOUND; goto prep_fail; }
      if( !prollyLeafEditKeepsChunkShape(pLeaf, -1, idx, res,
            pEd->pKey, pEd->nKey, pEd->nVal, !bRight) ){
        if( pS->cur[0].iLevel>=1 ){
          return setDeferredRechunk(pS, 1, -1, idx, res, pEd, 1, -1);
        }
        rc = SQLITE_NOTFOUND; goto prep_fail;
      }
      insIdx = idx; insRes = res; delta = 1;
    }
    rc = buildEditedLeaf(pMut->pCache, pLeafEntry, pMut->flags, delIdx, insIdx, insRes,
             insIdx>=0 ? pEd : 0, &pS->pLeafData[0], &pS->nLeafData[0],
             &pS->leafDirty[0], &pS->leafParsed[0], &pS->pLeafParsed[0],
             pWBatch, &pS->iLeafSlotOff[0], &pS->bLeafStolen[0], &pS->bLeafDirect[0]);
    if( rc!=SQLITE_OK ) goto prep_fail;
    pS->nLeaf = 1; pS->delta[0] = delta;
    return SQLITE_OK;
  }
  {
    ProllyMutMapEntry *pDel = 0, *pIns = 0;
    ProllyCacheEntry *pDelEntry, *pInsEntry;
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
    clearVerifiedDelete(pMut, pDel);
    pS->bCurOpen[1] = 1;
    rc = seekEditCursor(pMut, pIns, &pS->cur[1], &insRes);
    if( rc!=SQLITE_OK ) goto prep_fail;
    leafDepth = pS->cur[0].iLevel;
    pDelEntry = pS->cur[0].aLevel[leafDepth].pEntry;
    pInsEntry = pS->cur[1].aLevel[leafDepth].pEntry;
    pDelLeaf = &pDelEntry->node; pInsLeaf = &pInsEntry->node;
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
        if( leafDepth>=1 ){
          prollyCursorClose(&pS->cur[1]); pS->bCurOpen[1] = 0;
          return setDeferredRechunk(pS, 1, delIdx, insIdx, insRes, pIns, delta, -1);
        }
        rc = SQLITE_NOTFOUND; goto prep_fail;
      }
      prollyCursorClose(&pS->cur[1]); pS->bCurOpen[1] = 0;
      rc = buildEditedLeaf(pMut->pCache, pDelEntry, pMut->flags, delIdx, insIdx, insRes, pIns,
               &pS->pLeafData[0], &pS->nLeafData[0], &pS->leafDirty[0],
               &pS->leafParsed[0], &pS->pLeafParsed[0],
               pWBatch, &pS->iLeafSlotOff[0], &pS->bLeafStolen[0], &pS->bLeafDirect[0]);
      if( rc!=SQLITE_OK ) goto prep_fail;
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
        if( bDelKeep!=bInsKeep && leafDepth>=1 ){
          return setDeferredRechunk(pS, 3, !bDelKeep, -1, insRes, pIns, 0, lca);
        }
        rc = SQLITE_NOTFOUND; goto prep_fail;
      }
      rc = buildEditedLeaf(pMut->pCache, pDelEntry, pMut->flags, delIdx, -1, 0, 0,
               &pS->pLeafData[0], &pS->nLeafData[0], &pS->leafDirty[0],
               &pS->leafParsed[0], &pS->pLeafParsed[0],
               pWBatch, &pS->iLeafSlotOff[0], &pS->bLeafStolen[0], &pS->bLeafDirect[0]);
      if( rc==SQLITE_OK ){
        rc = buildEditedLeaf(pMut->pCache, pInsEntry, pMut->flags, -1, insIdx, insRes, pIns,
                 &pS->pLeafData[1], &pS->nLeafData[1], &pS->leafDirty[1],
                 &pS->leafParsed[1], &pS->pLeafParsed[1],
                 pWBatch, &pS->iLeafSlotOff[1], &pS->bLeafStolen[1], &pS->bLeafDirect[1]);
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

static SQLITE_NOINLINE int runSyncWaves(
  SyncMutState *aS, int nS, ChunkWriteBatch *pLeafWBatch
){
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
      aW[nW].iSlotOff = aS[t].iLeafSlotOff[b];
      aW[nW].bStolen = aS[t].bLeafStolen[b];
      aW[nW].bDirect = aS[t].bLeafDirect[b];
      aS[t].pLeafData[b] = 0;
      nW++;
    }
  }
  rc = prollyChunkerWriteNodeBatchDirect(pStore, pCache, pLeafWBatch, aW, nW);
  for(h=1; h<=maxDepth && rc==SQLITE_OK; h++){
    ChunkWriteBatch wIntBatch;
    ChunkWriteBatch *pIntWB = 0;
    if( pStore->isMemory ){
      chunkStoreWriteBatchInit(pStore, &wIntBatch);
      pIntWB = &wIntBatch;
    }
    nW = 0;
    for(t=0; t<nS && rc==SQLITE_OK; t++){
      SyncMutState *pS = &aS[t];
      int lvl = pS->cur[0].iLevel - h;
      if( lvl<0 ) continue;
      if( pS->nLeaf==2 && lvl>pS->lca ){
        int b;
        for(b=0; b<2 && rc==SQLITE_OK; b++){
          ProllyCacheEntry *pE = pS->cur[b].aLevel[lvl].pEntry;
          u8 *pD = 0, bStolen = 0, bDirect = 0;
          int nD = 0; u64 dirty = 0; i64 slotOff = 0;
          rc = buildPatchedInternalNode(pS->pMut, &pE->node, pE,
                   pS->cur[b].aLevel[lvl].idx, &pS->h[b], pS->delta[b],
                   -1, 0, 0, 0, 0, &pD, &nD, &dirty,
                   pIntWB, &slotOff, &bStolen, &bDirect);
          if( rc==SQLITE_OK ){
            aW[nW].pOld = pE; aW[nW].dirtyMask = dirty;
            aW[nW].pParsed = dirty ? &pE->node : 0;
            aW[nW].pData = pD; aW[nW].nData = nD; aW[nW].pOutHash = &pS->h[b];
            aW[nW].iSlotOff = slotOff; aW[nW].bStolen = bStolen; aW[nW].bDirect = bDirect;
            nW++;
          }
        }
      }else if( pS->nLeaf==2 && lvl==pS->lca ){
        ProllyCacheEntry *pE = pS->cur[0].aLevel[lvl].pEntry;
        int idx2 = pS->cur[1].aLevel[lvl].idx;
        u8 *pD = 0, bStolen = 0, bDirect = 0;
        int nD = 0; u64 dirty = 0; i64 slotOff = 0;
        prollyCursorClose(&pS->cur[1]); pS->bCurOpen[1] = 0;
        rc = buildPatchedInternalNode(pS->pMut, &pE->node, pE,
                 pS->cur[0].aLevel[lvl].idx, &pS->h[0], pS->delta[0],
                 idx2, &pS->h[1], pS->delta[1], 0, 0, &pD, &nD, &dirty,
                 pIntWB, &slotOff, &bStolen, &bDirect);
        if( rc==SQLITE_OK ){
          aW[nW].pOld = pE; aW[nW].dirtyMask = dirty;
          aW[nW].pParsed = dirty ? &pE->node : 0;
          aW[nW].pData = pD; aW[nW].nData = nD; aW[nW].pOutHash = &pS->h[0];
          aW[nW].iSlotOff = slotOff; aW[nW].bStolen = bStolen; aW[nW].bDirect = bDirect;
          nW++; pS->nLeaf = 1; pS->delta[0] += pS->delta[1];
        }
      }else{
        ProllyCacheEntry *pE = pS->cur[0].aLevel[lvl].pEntry;
        u8 *pD = 0, bStolen = 0, bDirect = 0;
        int nD = 0; u64 dirty = 0; i64 slotOff = 0;
        rc = buildPatchedInternalNode(pS->pMut, &pE->node, pE,
                 pS->cur[0].aLevel[lvl].idx, &pS->h[0], pS->delta[0],
                 -1, 0, 0, pS->pRepKey, pS->nRepKey, &pD, &nD, &dirty,
                 pIntWB, &slotOff, &bStolen, &bDirect);
        if( rc==SQLITE_OK ){
          aW[nW].pOld = pE; aW[nW].dirtyMask = dirty;
          aW[nW].pParsed = (dirty && !bStolen) ? prollyCacheInitPatchedInternalNode(
              &aPatched[nW], &pE->node, pS->cur[0].aLevel[lvl].idx, pS->pRepKey) : 0;
          aW[nW].pData = pD; aW[nW].nData = nD; aW[nW].pOutHash = &pS->h[0];
          aW[nW].iSlotOff = slotOff; aW[nW].bStolen = bStolen; aW[nW].bDirect = bDirect;
          nW++;
        }
      }
    }
    if( rc==SQLITE_OK && nW>0 ){
      rc = prollyChunkerWriteNodeBatchDirect(pStore, pCache, pIntWB, aW, nW);
    }else if( rc!=SQLITE_OK ){
      int k;
      chunkStoreAbortReservedBatch(pIntWB);
      for(k=0; k<nW; k++){
        if( !aW[k].bDirect && !aW[k].bStolen ) sqlite3_free(aW[k].pData);
      }
    }
  }
  for(t=0; t<nS; t++){
    freeSyncState(&aS[t]);
    if( rc==SQLITE_OK ) aS[t].pMut->newRoot = aS[t].h[0];
  }
  return rc;
}

#ifdef DOLTLITE_PROLLY_CHECK
static int checkMutatedRoot(const ProllyMutator *pMut){
  char *zErr = 0;
  int crc = prollyCheckTree(pMut->pStore, &pMut->newRoot, pMut->flags, &zErr);
  if( crc==SQLITE_CORRUPT ){ sqlite3_free(zErr); abort(); }
  sqlite3_free(zErr);
  return crc;
}
#endif

static SQLITE_NOINLINE int trySingleOrPairNoRechunk(ProllyMutator *pMut){
  SyncMutState s;
  ChunkWriteBatch wBatch;
  ChunkWriteBatch *pWB = 0;
  int rc;
  if( pMut->pStore->isMemory ){
    chunkStoreWriteBatchInit(pMut->pStore, &wBatch);
    pWB = &wBatch;
  }
  rc = prepareSyncSingleOrPair(pMut, &s, pWB);
  if( rc==SQLITE_ROW ){
    chunkStoreAbortReservedBatch(pWB);
    return runDeferredRechunk(&s);
  }
  if( rc!=SQLITE_OK ){
    chunkStoreAbortReservedBatch(pWB);
    return rc;
  }
  return runSyncWaves(&s, 1, pWB);
}

int prollyMutateFlushMany(ProllyMutator *aMut, int nMut, u8 *aDone){
  SyncMutState aS[SYNC_MAX_MUT];
  ChunkWriteBatch wBatch;
  ChunkWriteBatch *pWB = 0;
  int nReady = 0, nRechunk = 0, i, rc = SQLITE_OK;
  if( nMut>SYNC_MAX_MUT ) nMut = SYNC_MAX_MUT;
  for(i=0; i<nMut; i++) aDone[i] = 0;
  if( nMut>0 && aMut[0].pStore->isMemory ){
    chunkStoreWriteBatchInit(aMut[0].pStore, &wBatch);
    pWB = &wBatch;
  }
  for(i=0; i<nMut; i++){
    ChunkWriteBatch *pUseWB = (pWB && aMut[i].pStore==aMut[0].pStore) ? pWB : 0;
    rc = prepareSyncSingleOrPair(&aMut[i], &aS[nReady], pUseWB);
    if( rc==SQLITE_OK ){
      aS[nReady++].iOrig = i;
    }else if( rc==SQLITE_ROW ){
      int rSlot = SYNC_MAX_MUT - 1 - nRechunk++;
      aS[nReady].iOrig = i;
      if( rSlot!=nReady ) aS[rSlot] = aS[nReady];
    }else if( rc!=SQLITE_NOTFOUND ){
      int t;
      chunkStoreAbortReservedBatch(pWB);
      for(t=0; t<nReady; t++) freeSyncState(&aS[t]);
      for(t=0; t<nRechunk; t++) freeSyncState(&aS[SYNC_MAX_MUT - 1 - t]);
      return rc;
    }
  }
  if( nReady>0 ) rc = runSyncWaves(aS, nReady, pWB);
  else{ chunkStoreAbortReservedBatch(pWB); rc = SQLITE_OK; }
  for(i=0; i<nReady && rc==SQLITE_OK; i++){
    int idx = aS[i].iOrig;
    aDone[idx] = 1;
#ifdef DOLTLITE_PROLLY_CHECK
    rc = checkMutatedRoot(&aMut[idx]);
#endif
  }
  for(i=0; i<nRechunk; i++){
    SyncMutState *pR = &aS[SYNC_MAX_MUT - 1 - i];
    if( rc!=SQLITE_OK ){
      freeSyncState(pR);
      continue;
    }
    rc = runDeferredRechunk(pR);
    if( rc==SQLITE_OK ){
      int idx = pR->iOrig;
      aDone[idx] = 1;
#ifdef DOLTLITE_PROLLY_CHECK
      rc = checkMutatedRoot(&aMut[idx]);
#endif
    }else if( rc==SQLITE_NOTFOUND ){
      rc = SQLITE_OK;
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
            && pLeaf->pKeyOff==pLeaf->pData + 8);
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
      iVal = valBase + (int)prollyNodeOffset(pLeaf->pValOff, i);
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
        if( rc==SQLITE_OK && (pLeafData || leafSlot.pPayload)
         && pChildEntry->aChunkCV && leafDirty ){
          pChildEntry->nRef++; pLeafOld = pChildEntry;
        }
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
