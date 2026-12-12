
#ifndef DOLTLITE_CHUNK_INDEX_H
#define DOLTLITE_CHUNK_INDEX_H

#include "sqliteInt.h"
#include "prolly_hash.h"

typedef struct ChunkIndexEntry ChunkIndexEntry;
typedef struct ChunkIndex ChunkIndex;
typedef struct ChunkIndexLazy ChunkIndexLazy;
typedef struct ChunkIndexCache ChunkIndexCache;

typedef struct ChunkIndexCachePage ChunkIndexCachePage;
struct ChunkIndexCachePage {
  ProllyHash hash;
  i64 iOffset;
  i64 iDataEnd;
  int nBody;
  u8 *aBody;
  u64 lastUse;
};

struct ChunkIndexCache {
  u64 clock;
  i64 nByte;
  int nSlot;
  ChunkIndexCachePage aPage[1];
};

#if defined(__GNUC__) || defined(__clang__)
#  define DOLTLITE_PACKED __attribute__((__packed__))
#elif defined(_MSC_VER)
#  define DOLTLITE_PACKED
#  pragma pack(push, 1)
#else
#  define DOLTLITE_PACKED
#endif

struct DOLTLITE_PACKED ChunkIndexEntry {
  ProllyHash hash;
  i64 offset;
  int size;
};

#if defined(_MSC_VER)
#  pragma pack(pop)
#endif

/* One sorted page tree of a checkpoint. Its entries point below iDataEnd
** and its pages sit at or above it. */
typedef struct ChunkIndexRun ChunkIndexRun;
struct ChunkIndexRun {
  i64 iRootOffset;
  i64 iDataEnd;
  int nRootSize;
  int nEntries;
  ProllyHash rootHash;
};

#define CS_INDEX_MAX_RUNS 8

/* Runs are oldest first; a later run shadows an earlier one. */
struct ChunkIndexLazy {
  ChunkIndexRun aRun[CS_INDEX_MAX_RUNS];
  int nRun;
  int nEntries;
  u8 active;
};

struct ChunkIndex {
  ChunkIndexEntry *aIndex;
  int nIndex;
  int nChunks;
  i64 iIndexOffset;
  i64 nIndexSize;
  ChunkIndexLazy lazy;
  u64 *aBloom;
  u32 nBloomMask;
  const ChunkIndexEntry *pBloomFor;
  int nBloomFor;
  u64 bloomTag;
  u32 nBloomMisses;
  u32 *aDir;
  const ChunkIndexEntry *pDirFor;
  int nDirFor;
  u32 nDirLookups;
};

void chunkIndexGetEntries(const ChunkIndex *idx, int *pn, const ChunkIndexEntry **par);
int chunkIndexCount(const ChunkIndex *idx);

void chunkIndexSetMetadata(ChunkIndex *idx, int nChunks, i64 iOffset, i64 nSize);
void chunkIndexReplaceEntries(ChunkIndex *idx, ChunkIndexEntry *aNew, int nNew);

struct ChunkStore;
typedef struct ChunkIndexSpool ChunkIndexSpool;
typedef int (*CsIndexVisitor)(void*, const ChunkIndexEntry*);
int csVisitIndex(struct ChunkStore*, CsIndexVisitor, void*);
int csVisitIndexFrom(struct ChunkStore*, i64, CsIndexVisitor, void*);
int csIndexSpoolInit(sqlite3_vfs*, ChunkIndexSpool**);
void csIndexSpoolFree(ChunkIndexSpool*);
int csIndexSpoolAdd(void*, const ChunkIndexEntry*);
int csIndexSpoolFinish(ChunkIndexSpool*);
int csIndexSpoolCount(const ChunkIndexSpool*);
int csIndexSpoolGet(ChunkIndexSpool*, int, ChunkIndexEntry*);
int csIndexSpoolFind(ChunkIndexSpool*, const ProllyHash*, int*);
int csIndexSpoolFromSortedAndRecent(struct ChunkStore*, i64, ChunkIndexSpool**);
int csIndexSnapshot(struct ChunkStore*, int, ChunkIndexSpool**);
void csIndexInstallFlat(ChunkIndex*);
int csReadIndex(struct ChunkStore *cs);
int csIndexLookup(struct ChunkStore *cs, const ProllyHash *pHash,
                  ChunkIndexEntry *pEntry, int *pFound);
int csIndexLookupDirect(struct ChunkStore *cs, const ProllyHash *pHash,
                        ChunkIndexEntry *pEntry, int *pFound);
void csIndexCacheFree(struct ChunkStore *cs);
i64 csIndexCacheSetBudget(struct ChunkStore *cs, i64 nByte);
i64 csIndexCacheBudgetFor(struct ChunkStore *cs, i64 nByte);
int csMaterializeIndex(struct ChunkStore *cs);
int csSearchIndex(const ChunkIndexEntry *aIdx, int nIdx, const ProllyHash *pHash);
int csIndexEntryCmp(const void *a, const void *b);
int csMergeIndex(struct ChunkStore *cs, ChunkIndexEntry **ppMerged, int *pnMerged);
int csDeserializeIndexEntry(const u8 *aBuf, ChunkIndexEntry *e);
int csVerifyIndexPageChunk(struct ChunkStore *cs, i64 iOffset, int nBody,
                           const ProllyHash *pHash, int bCheckShape, u8 *aOut);

static SQLITE_INLINE int csIndexEntryInBounds(
  const ChunkIndexEntry *e,
  i64 iMinOffset,
  i64 iDataEnd
){
  return e->size >= 0
      && e->offset >= iMinOffset
      && e->offset <= iDataEnd - 4
      && (i64)e->size <= iDataEnd - e->offset - 4;
}

#endif
