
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
int prollyMutateSpliceLeafInPlace(
  ProllyCache *pCache, ProllyCacheEntry *pLeafEntry, u8 flags,
  int idx, int isIns, const u8 *pKey, int nKey, const u8 *pVal, int nVal,
  u8 **ppData, int *pnData, u8 *pbStolen
);
void prollyCacheStealFinishResized(
  ProllyCache *cache, ProllyCacheEntry *pOld, const ProllyHash *pNewHash,
  int nData, const ProllyNode *pParsed, const u8 *aCVs, int nCVs
);

static SQLITE_INLINE void prollyMutateWriteSplicedOffs(
  u8 *pOut, const u8 *pOff, int nOld, int idx, int isIns, u32 delta
){
  int i;
  memcpy(pOut, pOff, (size_t)(idx + 1) * 4);
  if( isIns ){
    for(i=idx; i<=nOld; i++){
      PROLLY_PUT_U32(pOut + (i + 1) * 4,
                     prollyNodeOffset(pOff, i) + delta);
    }
  }else{
    for(i=idx + 1; i<nOld; i++){
      PROLLY_PUT_U32(pOut + i * 4,
                     prollyNodeOffset(pOff, i + 1) - delta);
    }
  }
}

static SQLITE_INLINE u8 *prollyMutateCopySpliced(
  u8 *pCur, const u8 *pSrc, u32 off0, u32 off1, u32 nOldTotal,
  const u8 *pAdd, u32 nAdd
){
  if( off0>0 ){ memcpy(pCur, pSrc, off0); pCur += off0; }
  if( nAdd>0 ){ memcpy(pCur, pAdd, nAdd); pCur += nAdd; }
  if( nOldTotal>off1 ){
    memcpy(pCur, pSrc + off1, nOldTotal - off1);
    pCur += nOldTotal - off1;
  }
  return pCur;
}

/* Splice one leaf item directly into a reserved ChunkWriteBatch slot.
** Returns SQLITE_FULL if the current writeBuf segment lacks room (caller falls
** back to heap allocation). */
static SQLITE_INLINE int prollyMutateSpliceLeafDirect(
  ChunkWriteBatch *pWBatch, const ProllyNode *pLeaf, u8 flags,
  int idx, int isIns, const u8 *pKey, int nKey, const u8 *pVal, int nVal,
  ChunkWriteSlot *pSlot
){
  int nOld = (int)pLeaf->nItems;
  int nNew = isIns ? nOld + 1 : nOld - 1;
  u32 nOldK = prollyNodeOffset(pLeaf->pKeyOff, nOld);
  u32 nOldV = prollyNodeOffset(pLeaf->pValOff, nOld);
  u32 k0 = prollyNodeOffset(pLeaf->pKeyOff, idx);
  u32 v0 = prollyNodeOffset(pLeaf->pValOff, idx);
  u32 k1 = isIns ? k0 : prollyNodeOffset(pLeaf->pKeyOff, idx + 1);
  u32 v1 = isIns ? v0 : prollyNodeOffset(pLeaf->pValOff, idx + 1);
  u32 dk = isIns ? (u32)nKey : (k1 - k0);
  u32 dv = isIns ? (u32)nVal : (v1 - v0);
  i64 nNewK = isIns ? ((i64)nOldK + dk) : ((i64)nOldK - dk);
  i64 nNewV = isIns ? ((i64)nOldV + dv) : ((i64)nOldV - dv);
  i64 nOff = (i64)(nNew + 1) * 4, nTotal = 8 + nOff * 2 + nNewK + nNewV;
  u8 *pBuf, *pCur;
  int rc;

  if( nNew<=0 || nNew>PROLLY_NODE_MAX_ITEMS
   || nTotal>(i64)0x7fffffff - PROLLY_NODE_BUFFER_SLOP ){
    return SQLITE_TOOBIG;
  }
  rc = chunkStoreReserveBatchSlot(pWBatch, (int)nTotal, pSlot);
  if( rc!=SQLITE_OK ) return rc;
  pBuf = pSlot->pPayload;
  memcpy(pBuf, pLeaf->pData, 8);
  PROLLY_PUT_U16(pBuf + 5, (u16)nNew);
  pBuf[7] = (u8)(flags & (u8)~PROLLY_NODE_SUBTREE_COUNTS);
  pCur = pBuf + 8;
  prollyMutateWriteSplicedOffs(pCur, pLeaf->pKeyOff, nOld, idx, isIns, dk);
  pCur += nOff;
  if( nNewV==0 ) memset(pCur, 0, (size_t)nOff);
  else prollyMutateWriteSplicedOffs(pCur, pLeaf->pValOff, nOld, idx, isIns, dv);
  pCur += nOff;
  pCur = prollyMutateCopySpliced(pCur, pLeaf->pKeyData, k0, k1, nOldK,
                                 isIns ? pKey : 0, isIns ? dk : 0);
  if( nNewV>0 ){
    pCur = prollyMutateCopySpliced(pCur, pLeaf->pValData, v0, v1, nOldV,
                                   isIns ? pVal : 0, isIns ? dv : 0);
  }
  assert( (int)(pCur - pBuf)==(int)nTotal );
  return SQLITE_OK;
}

#endif
