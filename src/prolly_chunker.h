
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

struct ProllyChunkerLevel {
  ProllyNodeBuilder builder;
  int nItems;
  i64 nBytes;
  u64 subtreeCount;
};

struct ProllyChunkerLeaf {
  u8 *pData;
  int nData;
  int iItem;
  u8 bCache;
  u8 bKeepParsed;
  u8 bDirect;
  ChunkWriteSlot slot;
  ProllyCacheEntry *pOldEntry;
  u64 dirtyMask;
};

/* Leaves whose hashes are still zero in the level-1 builder. They are hashed
** together, SIMD lanes filled across nodes, before that builder is read. */
struct ProllyChunker {
  ChunkStore *pStore;
  ProllyCache *pCache;
  u8 flags;
  int nLevels;
  ProllyChunkerLevel aLevel[PROLLY_CURSOR_MAX_DEPTH];
  ProllyHash root;
  ProllyChunkerLeaf *aLeaf;
  int nLeaf;
  int nLeafAlloc;
  int nLeafCVs;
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
int prollyChunkerReserveLeafSlot(ProllyChunker *ch, int nData, u8 *pDirectL1,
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
int prollyChunkerDeferPatchedDirectLeaf(ProllyChunker *ch, int slotOff,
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
int prollyChunkerWriteNodeBatch(
  ChunkStore *pStore, ProllyCache *pCache,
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

#endif
