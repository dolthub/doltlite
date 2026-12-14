
#ifndef SQLITE_PROLLY_MUTATE_H
#define SQLITE_PROLLY_MUTATE_H

#include "sqliteInt.h"
#include "prolly_hash.h"
#include "prolly_node.h"
#include "prolly_cursor.h"
#include "prolly_mutmap.h"
#include "prolly_chunker.h"
#include "chunk_store.h"
#include "prolly_cache.h"

typedef struct ProllyMutator ProllyMutator;

struct ProllyMutator {
  ChunkStore *pStore;
  ProllyCache *pCache;
  ProllyHash oldRoot;
  ProllyMutMap *pEdits;
  u8 flags;
  ProllyHash newRoot;
};

int prollyMutateFlush(ProllyMutator *pMut);
/* The flush itself, once every value that needs one is a reference. */
int prollyMutateFlushEdits(ProllyMutator *pMut);

/* Level-synchronous batched flush across multiple 1- or 2-edit mutators so
** BLAKE3 SIMD lanes fill across tables at each tree level. Sets aDone[i]=1
** for each mutator flushed into aMut[i].newRoot; leaves ineligible ones 0. */
int prollyMutateFlushMany(ProllyMutator *aMut, int nMut, u8 *aDone);

int prollyMutateInsert(ChunkStore *pStore, ProllyCache *pCache,
                       const ProllyHash *pRoot, u8 flags,
                       const u8 *pKey, int nKey, i64 intKey,
                       const u8 *pVal, int nVal,
                       ProllyHash *pNewRoot);

static SQLITE_INLINE int prollyMutateParentChildCount(
  ChunkStore *pStore, ProllyCache *pCache, const ProllyNode *pParent,
  int i, u64 *pCount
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

static SQLITE_INLINE int prollyMutateAppendNodeEntry(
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

typedef int (*ProllyDirectReserveFn)(void*, int, ChunkWriteSlot*);

int prollyMutateTrySpliceZeroValLeafDirect(
  ProllyMutator *pMut, const ProllyNode *pLeaf, ProllyMutMapIter *pIter,
  int isLast, int *pOutItems, u8 **ppData, int *pnData, u64 *pDirty,
  ProllyDirectReserveFn xReserve, void *pReserveCtx, ChunkWriteSlot *pOutSlot
);

int prollyMutateBuildPatchedInternal(
  ProllyMutator *pMut, const ProllyNode *pNode, ProllyCacheEntry *pEntry,
  int idx1, const ProllyHash *pHash1, int delta1,
  int idx2, const ProllyHash *pHash2, int delta2,
  const u8 *pReplaceKey, int nReplaceKey,
  u8 **ppData, int *pnData, u64 *pDirty,
  ChunkWriteBatch *pWBatch, i64 *pSlotOff, u8 *pbStolen, u8 *pbDirect
);
int prollyMutateBuildEditedLeaf(
  ProllyCache *pCache, ProllyCacheEntry *pLeafEntry, u8 flags,
  int delIdx, int insIdx, int insRes, const ProllyMutMapEntry *pIns,
  u8 **ppData, int *pnData, u64 *pDirty,
  ProllyNode *pParsedOut, const ProllyNode **ppParsed,
  ChunkWriteBatch *pWBatch, i64 *pSlotOff, u8 *pbStolen, u8 *pbDirect
);

/* Splice one leaf item directly into a reserved ChunkWriteBatch slot.
** Returns SQLITE_FULL if the current writeBuf segment lacks room (caller falls
** back to heap allocation). */
static SQLITE_INLINE int prollyMutateSpliceLeafDirect(
  ChunkWriteBatch *pWBatch, const ProllyNode *pLeaf, u8 flags,
  int idx, int isIns, const u8 *pKey, int nKey, const u8 *pVal, int nVal,
  ChunkWriteSlot *pSlot
){
  ProllyLeafSplice sp;
  int rc = prollyNodeSpliceLeafPlan(&sp, pLeaf, flags, idx, isIns, nKey, nVal);
  if( rc!=SQLITE_OK ) return rc;
  rc = chunkStoreReserveBatchSlot(pWBatch, (int)sp.nTotal, pSlot);
  if( rc!=SQLITE_OK ) return rc;
  prollyNodeSpliceLeafInto(&sp, pLeaf, idx, isIns, pKey, pVal, pSlot->pPayload);
  return SQLITE_OK;
}

#endif
