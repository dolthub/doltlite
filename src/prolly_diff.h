
#ifndef SQLITE_PROLLY_DIFF_H
#define SQLITE_PROLLY_DIFF_H

#include "sqliteInt.h"
#include "prolly_hash.h"
#include "prolly_node.h"
#include "prolly_cursor.h"
#include "prolly_cache.h"
#include "chunk_store.h"

#define PROLLY_DIFF_ADD     1
#define PROLLY_DIFF_DELETE  2
#define PROLLY_DIFF_MODIFY  3

static SQLITE_INLINE const char *prollyDiffTypeName(u8 type){
  switch( type ){
    case PROLLY_DIFF_ADD:    return "added";
    case PROLLY_DIFF_DELETE: return "removed";
    case PROLLY_DIFF_MODIFY: return "modified";
  }
  return 0;
}

typedef struct ProllyDiffChange ProllyDiffChange;

struct ProllyDiffChange {
  u8 type;
  u8 keyIsIntKey;
  const u8 *pKey;
  int nKey;
  i64 intKey;
  const u8 *pOldVal;
  int nOldVal;
  const u8 *pNewVal;
  int nNewVal;
};

typedef int (*ProllyFieldAbsentIsNull)(void *pCtx, int iField);

int prollyValuesInterchangeable(
  const u8 *pOld, int nOld,
  const u8 *pNew, int nNew,
  int nSchemaField,
  ProllyFieldAbsentIsNull xAbsentIsNull,
  void *pAbsentCtx,
  int *pOk
);

int prollyValuesEqual(
  const u8 *pA, int nA,
  const u8 *pB, int nB,
  int *pEqual
);

/* One partially-walked pair of same-level internal nodes. The walk skips
** children whose subtree hashes match; only differing subtrees descend. */
typedef struct DiffIterFrame DiffIterFrame;
struct DiffIterFrame {
  ProllyHash oldHash;
  ProllyHash newHash;
  ProllyCacheEntry *pOldEntry;
  ProllyCacheEntry *pNewEntry;
  int i;
  int j;
  int iPrefetched;
  int jPrefetched;
};

typedef struct ProllyDiffIter ProllyDiffIter;
typedef int (*ProllyDiffCompare)(void*, const u8*, int, const u8*, int, int*);
struct ProllyDiffIter {
  ChunkStore *pStore;
  ProllyCache *pCache;
  u8 flags;
  u8 oldFlags;
  u8 newFlags;
  /* Different key shapes: drain old as deletes, new as adds (drop+recreate). */
  u8 shapeMismatch;
  ProllyDiffCompare xEqual;
  void *pCompare;

  ProllyCursor *pCurOld;
  ProllyCursor *pCurNew;
  /* Cursors cover a bounded differing range; frames hold suspended
  ** internal-node walks above it. */
  u8 cursorsActive;
  /* Direct pinned leaf pair walk: avoids freeing/re-fetching leaves and
  ** allocating cursors for aligned differing level-0 pairs. */
  u8 leavesActive;
  ProllyCacheEntry *pLeafOld;
  ProllyCacheEntry *pLeafNew;
  int iLeafOld;
  int iLeafNew;
  /* Only the row at pointKey is compared. */
  u8 pointOnly;
  i64 pointKey;
  DiffIterFrame *aFrames;
  int nFrames;
  int nFramesAlloc;

  u8 eof;
  int rc;

  ProllyDiffChange current;

  u8 *pKeyCopy;
  int nKeyCopy;
  int nKeyCap;

  u8 *pOldValCopy;
  int nOldValCopy;
  int nOldValCap;
  u8 *pNewValCopy;
  int nNewValCopy;
  int nNewValCap;

  /* Heap prefetch workspace. Local diffs skip this entirely. */
  void *pPrefetchPairs;
  void *pPrefetchHashes;
};

int prollyDiffIterOpen(ProllyDiffIter *pIter, ChunkStore *pStore,
                       ProllyCache *pCache,
                       const ProllyHash *pOldRoot, const ProllyHash *pNewRoot,
                       u8 oldFlags, u8 newFlags);
int prollyDiffIterOpenCompare(ProllyDiffIter *pIter, ChunkStore *pStore,
                       ProllyCache *pCache,
                       const ProllyHash *pOldRoot, const ProllyHash *pNewRoot,
                       u8 oldFlags, u8 newFlags,
                       ProllyDiffCompare xEqual, void *pCompare);
int prollyDiffIterOpenIntKey(ProllyDiffIter *pIter, ChunkStore *pStore,
                       ProllyCache *pCache,
                       const ProllyHash *pOldRoot, const ProllyHash *pNewRoot,
                       ProllyDiffCompare xEqual, void *pCompare, i64 intKey);
int prollyDiffIterStep(ProllyDiffIter *pIter, ProllyDiffChange **ppChange);
void prollyDiffIterClose(ProllyDiffIter *pIter);

#endif
