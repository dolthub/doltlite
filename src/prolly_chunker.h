
#ifndef SQLITE_PROLLY_CHUNKER_H
#define SQLITE_PROLLY_CHUNKER_H

#include "sqliteInt.h"
#include "prolly_hash.h"
#include "prolly_node.h"
#include "prolly_cursor.h"
#include "prolly_cache.h"
#include "chunk_store.h"

/* May split after min if Weibull fires; must split at max. */
#define PROLLY_CHUNK_MIN     512
#define PROLLY_CHUNK_MAX     16384

typedef struct ProllyChunker ProllyChunker;
typedef struct ProllyChunkerLevel ProllyChunkerLevel;
typedef struct ProllyChunkerLeaf ProllyChunkerLeaf;
typedef struct ProllyChunkerL1 ProllyChunkerL1;
typedef struct ProllyChunkerWire ProllyChunkerWire;

struct ProllyChunkerWire {
  int iSlot;
  ProllyCacheEntry *pChild;
};

struct ProllyChunkerLevel {
  ProllyNodeBuilder builder;
  int nItems;
  i64 nBytes;
  u64 subtreeCount;
  ProllyChunkerWire *aWire;
  int nWire;
  int nWireAlloc;
  u32 wireGen;
};

struct ProllyChunkerLeaf {
  u8 *pData;
  u8 *pHashDst;
  int nData;
  int iItem;
  u8 bCache;
  u8 bKeepParsed;
  u8 bDirect;
  ChunkWriteSlot slot;
  ProllyCacheEntry *pOldEntry;
  u64 dirtyMask;
};

struct ProllyChunkerL1 {
  u8 *pData;
  int nData;
  int iItem;
  ProllyCacheEntry *pOldEntry;
  u64 dirtyMask;
};

/* Leaves whose hashes are still zero in the level-1 builder. They are hashed
** together, SIMD lanes filled across nodes, before that builder is read. */
struct ProllyChunker {
  ChunkStore *pStore;
  ProllyCache *pCache;
  u8 flags;
  u8 bNoLeafCache;
  int nLevels;
  ProllyChunkerLevel aLevel[PROLLY_CURSOR_MAX_DEPTH];
  ProllyHash root;
  ProllyChunkerLeaf *aLeaf;
  int nLeaf;
  int nLeafAlloc;
  int nLeafCVs;
  u8 *pCVPool;
  ProllyChunkerL1 *aL1;
  int nL1;
  int nL1Alloc;
  ChunkWriteBatch leafBatch;
};

int prollyChunkerInit(ProllyChunker *ch, ChunkStore *pStore, u8 flags);
int prollyChunkerInitWithCache(ProllyChunker *ch, ChunkStore *pStore,
                               ProllyCache *pCache, u8 flags);

int prollyChunkerAdd(ProllyChunker *ch,
                     const u8 *pKey, int nKey,
                     const u8 *pVal, int nVal);

int prollyChunkerAddZeroTail(ProllyChunker *ch,
                             const u8 *pKey, int nKey,
                             const u8 *pVal, int nValPrefix,
                             i64 nZeroTail);

int prollyChunkerFinish(ProllyChunker *ch);

void prollyChunkerGetRoot(ProllyChunker *ch, ProllyHash *pRoot);

void prollyChunkerFree(ProllyChunker *ch);

int prollyChunkerAddAtLevelWithCount(ProllyChunker *ch, int level,
                                     const u8 *pKey, int nKey,
                                     const u8 *pVal, int nVal,
                                     u64 subtreeCount);

int prollyChunkerAddLeafNode(ProllyChunker *ch,
                             const u8 *pKey, int nKey,
                             u8 *pData, int nData, u64 nItems,
                             ProllyCacheEntry *pOldEntry,
                             u64 dirtyMask, int bKeepParsed);
int prollyChunkerReserveLeafSlot(ProllyChunker *ch, int nData,
                                 ChunkWriteSlot *pSlot);
int prollyChunkerAddDirectLeaf(ProllyChunker *ch,
                               const u8 *pKey, int nKey,
                               const ChunkWriteSlot *pSlot, u64 nItems,
                               ProllyCacheEntry *pOldEntry,
                               u64 dirtyMask, int bKeepParsed);
int prollyChunkerDeferPatchedLeaf(ProllyChunker *ch, u8 *pL1Data, int slotOff,
                                  u8 *pData, int nData,
                                  ProllyCacheEntry *pOldEntry,
                                  u64 dirtyMask, int bKeepParsed);
int prollyChunkerDeferPatchedDirectLeaf(ProllyChunker *ch,
                                        u8 *pL1Data, int slotOff,
                                        const ChunkWriteSlot *pSlot,
                                        ProllyCacheEntry *pOldEntry,
                                        u64 dirtyMask, int bKeepParsed);
struct ProllyMutMap;
int prollyChunkerBuildFromEditsDirect(ChunkStore *pStore, ProllyCache *pCache,
                                      u8 flags, struct ProllyMutMap *pEdits,
                                      ProllyHash *pOutRoot);
int prollyChunkerCommitPatchedL1(ProllyChunker *ch, ProllyCacheEntry *pL1Entry,
                                 u8 *pL1Data, u64 l1Dirty);
int prollyChunkerAbortPatchedL1(ProllyChunker *ch, const ProllyNode *pL1,
                                u8 *pL1Data, int nDone);
int prollyChunkerAddLeafRun(ProllyChunker *pCh, const ProllyNode *pLeaf,
                            int j, int runEnd);
int prollyChunkerStageAndCacheNodeWithCVs(
  ChunkStore *pStore, ProllyCache *pCache,
  const ProllyHash *pHash, const ProllyNode *pParsed,
  const u8 *aCVs, int nCVs, u8 *pData, int nData
);
int prollyChunkerWriteNodeEx(ChunkStore *pStore, ProllyCache *pCache,
                             ProllyCacheEntry *pOld, u64 dirtyMask,
                             const ProllyNode *pParsed, u8 *pData, int nData,
                             ProllyHash *pHash);
int prollyChunkerWriteNodePair(
  ChunkStore *pStore, ProllyCache *pCache,
  ProllyCacheEntry *pOld0, u64 dirty0, const ProllyNode *pParsed0,
  u8 *pData0, int nData0, ProllyHash *pHash0,
  ProllyCacheEntry *pOld1, u64 dirty1, const ProllyNode *pParsed1,
  u8 *pData1, int nData1, ProllyHash *pHash1
);
int prollyChunkerWriteNodeBatchDirect(
  ChunkStore *pStore, ProllyCache *pCache, ChunkWriteBatch *pWBatch,
  ProllyWriteNodeItem *aItems, int nItems
);

int prollyChunkerLevelsBelowEmpty(const ProllyChunker *ch, int level);

int prollyNodeAppendWouldSplit(const ProllyNode *pNode,
                               const u8 *pKey, int nKey, int nVal);
int prollyNodeEndsAtBoundary(const ProllyNode *pNode);
int prollyNodeHasSameChunkShape(const ProllyNode *pNode,
                                int requireFinalBoundary);
int prollyLeafEditKeepsChunkShape(
  const ProllyNode *pLeaf, int delIdx, int insIdx, int insRes,
  const u8 *pInsKey, int nInsKey, int nInsVal, int requireFinalBoundary
);
int prollyLeafMultiReplaceKeepsChunkShape(
  const ProllyNode *pLeaf, const int *aIdx, const int *aNewValLen,
  int nEdits, int requireFinalBoundary
);
int prollyLeafSpliceMultiReplace(
  const ProllyNode *pLeaf, u8 flags,
  const int *aIdx, const u8 *const *apVal, const int *anVal, int nEdits,
  u8 **ppData, int *pnData, u64 *pDirty
);
int prollyLeafSpliceMultiReplaceSize(
  const ProllyNode *pLeaf, const int *aIdx, const int *anVal,
  int nEdits, int *pnOut
);
void prollyLeafSpliceMultiReplaceInto(
  const ProllyNode *pLeaf, u8 flags,
  const int *aIdx, const u8 *const *apVal, const int *anVal, int nEdits,
  u8 *pBuf, int nTotal, u64 *pDirty
);
u8 *prollyNodeCopyData(const ProllyNode *pNode);
int prollyNodePatchInternalSlot(
  const ProllyNode *pNode, u8 *pData,
  int idx, const ProllyHash *pHash, int countDelta, u64 *pDirty
);
u8 *prollyNodeApplySameLenEdits(
  const ProllyNode *pLeaf, int valBase,
  const int *aIdx, const u8 *const *apVal, const int *anVal, int n,
  int *pCopied, u64 *pDirty
);
void prollyNodeApplySameLenEditsInto(
  const ProllyNode *pLeaf, int valBase,
  const int *aIdx, const u8 *const *apVal, const int *anVal, int n,
  u8 *pData, int *pCopied, u64 *pDirty
);

#define PROLLY_LOCAL_WIN_MAX 4
#define PROLLY_LOCAL_OUT_MAX 6

typedef struct ProllyLocalLeafEdit ProllyLocalLeafEdit;
struct ProllyLocalLeafEdit {
  int delIdx;
  int insIdx;
  int insRes;
  const u8 *pInsKey;
  int nInsKey;
  const u8 *pInsVal;
  int nInsVal;
};

typedef struct ProllyLocalLeafOut ProllyLocalLeafOut;
struct ProllyLocalLeafOut {
  u8 *pData;
  int nData;
  u64 nItems;
  const u8 *pLastKey;
  int nLastKey;
  ProllyHash hash;
};

typedef struct ProllyLocalRechunk ProllyLocalRechunk;
struct ProllyLocalRechunk {
  int s0;
  int s1;
  int nOut;
  ProllyLocalLeafOut aOut[PROLLY_LOCAL_OUT_MAX];
};

void prollyLocalRechunkFree(ProllyLocalRechunk *pPlan);
int prollyLocalRechunkCopyChangedLastKey(
  const ProllyNode *pParent, const ProllyLocalRechunk *pPlan,
  int bCopy, u8 **ppKeyCopy, int *pnKeyCopy
);
int prollyChunkerPlanLocalLeafWindow(
  ChunkStore *pStore, ProllyCache *pCache, u8 flags,
  const ProllyNode *pParent, int slot, const ProllyNode *pLeaf0,
  const ProllyLocalLeafEdit *pEdit, int isRightmostParent,
  ProllyLocalRechunk *pOut
);
int prollyChunkerCommitLocalRechunk(
  ChunkStore *pStore, ProllyCache *pCache, u8 flags,
  const ProllyNode *pParent, ProllyLocalRechunk *pPlan,
  int extraSlot, const ProllyHash *pExtraHash, int extraCountDelta,
  ProllyHash *pOutParentHash
);

#if defined(__GNUC__) || defined(__clang__)
static SQLITE_INLINE void prollyChunkerEnsureWeibull(void){
#if !defined(__wasm__)
  if( __builtin_expect(
        __atomic_load_n(&prollyWeibullInitState, __ATOMIC_RELAXED)!=2, 0) ){
    prollyWeibullEnsureInit();
  }
#else
  if( __builtin_expect(
        __atomic_load_n(&prollyWeibullInitState, __ATOMIC_ACQUIRE)!=2, 0) ){
    prollyWeibullEnsureInit();
  }
#endif
}

static SQLITE_INLINE int prollyChunkerWeibullStep(
  double startW, double endW, u32 hash
){
  double d = 1.0 - startW;
  double diff, lhs;
  if( d <= 0.0 ) return 1;
  diff = endW - startW;
  lhs = (double)hash * d;
  if( __builtin_expect(lhs > diff * PROLLY_WEIBULL_HI, 1) ) return 0;
  if( __builtin_expect(lhs < diff * PROLLY_WEIBULL_LO, 0) ) return 1;
  return prollyWeibullCheckExact(diff, d, hash);
}

/* Conservative 4-key Weibull window test. When this returns 1, none of the 4
** keys spanning [startW..endW] can trigger a boundary (100% bit-identical to
** 4 individual prollyChunkerWeibullStep calls under IEEE-754 monotonicity). */
static SQLITE_INLINE int prollyChunkerWeibullSkip4(
  double startW, double endW, u32 hMin
){
  double dMin = 1.0 - endW;
  return dMin > 0.0
      && (double)hMin * dMin > (endW - startW) * PROLLY_WEIBULL_HI;
}
#endif

/* Weibull monotonicity shrink-run skip: when pLevel->nBytes <= origBefore(j)
** and origCum(stop) <= 8192 (or exact match with origCum(stop) < CHUNK_MAX),
** no interior item in [j, stop) of a canonical leaf can trigger a boundary. */
static SQLITE_INLINE int prollyChunkerSkipLeafShrinkRun(
  ProllyChunkerLevel *pLevel, const ProllyNode *pLeaf,
  int *pJ, int runEnd
){
  int j = *pJ;
  int stop = runEnd < (int)pLeaf->nItems ? runEnd : (int)pLeaf->nItems - 1;
  if( stop > j ){
    i64 origBefore = (i64)prollyNodeOffset(pLeaf->pKeyOff, j)
                   + (i64)prollyNodeOffset(pLeaf->pValOff, j) + (i64)j * 8;
    i64 origStop = (i64)prollyNodeOffset(pLeaf->pKeyOff, stop)
                 + (i64)prollyNodeOffset(pLeaf->pValOff, stop) + (i64)stop * 8;
    if( (pLevel->nBytes == origBefore
         && (stop == 1 || origStop < PROLLY_CHUNK_MAX))
     || (pLevel->nBytes < origBefore && origStop <= 8192) ){
      int nRun = stop - j;
      int rc = prollyNodeBuilderAddRun(&pLevel->builder, pLeaf, j, stop);
      if( rc != SQLITE_OK ) return rc;
      pLevel->nItems += nRun;
      pLevel->nBytes += origStop - origBefore;
      pLevel->subtreeCount += (u64)nRun;
      *pJ = stop;
    }
  }
  return SQLITE_OK;
}

/* 4-way SIMD XXH32 + conservative 4-key Weibull scan helpers (prolly_xxhash.c). */
int prollyScanFixedZeroValBoundary(
  const u8 *pKeyData, int nK, int k, int runEnd, i64 nCurBytes,
  int *pOutK
);
int prollyScanVarZeroValBoundary(
  const u8 *pKeyOff, const u8 *pKeyData, int k, int runEnd,
  i64 nCurBytes, u32 *pPrevK, int *pOutK
);
int prollyScanEditsDirectChunk(
  const struct ProllyMutMap *pEdits, int i0, int *pOutEnd,
  int *pOutItems, i64 *pOutKeyBytes, i64 *pOutValBytes
);
int prollyLeafInsertKeepsShapeFast(
  const ProllyNode *pLeaf, int insIdx,
  const u8 *pInsKey, int nInsKey, int nInsVal,
  int requireFinalBoundary
);

#endif
