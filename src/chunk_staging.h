
#ifndef DOLTLITE_CHUNK_STAGING_H
#define DOLTLITE_CHUNK_STAGING_H

#include "sqliteInt.h"
#include "chunk_index.h"

typedef struct ChunkStaging ChunkStaging;
typedef struct ChunkMemSeg ChunkMemSeg;

/* Committed bytes of an in-memory store. They never move or change, so cache
** entries borrow them; the store holds one reference. */
struct ChunkMemSeg {
  u8 *a;
  i64 iBase;
  i64 n;
  int nRef;
};

struct ChunkStaging {
  ChunkIndexEntry *aPending;
  int nPending;
  int nPendingAlloc;
  i64 *aPendingZeroTail;  /* parallel to aPending: symbolic zero tails */
  ChunkIndexEntry *aRecent;
  i64 *aRecentZeroTail;   /* parallel to aRecent: symbolic zero tails */
  int nRecent;
  int nRecentAlloc;
  int nRecentUncommitted;
  i64 iUncommittedStart;
  i64 iUncommittedBatchStart;
  sqlite3_file *pSpillFile; /* temp spill file for drains on an empty DB */
  i64 nSpillSize;           /* bytes written to pSpillFile */
  int *aRecentHT;
  int *aRecentHTNext;
  int nRecentHTBuilt;
  int nRecentHTNextAlloc;
  int nRecentHTSize;
  int *aPendingHT;
  int *aPendingHTNext;
  int nPendingHTBuilt;
  int nPendingHTNextAlloc;
  int nPendingHTSize;
  u8 *pWriteBuf;
  i64 nWriteBuf;
  i64 nWriteBufAlloc;
  i64 nCommittedWriteBuf;
  ChunkMemSeg **aMemSeg;
  int nMemSeg;
  int nMemSegAlloc;
  i64 iMemBase;
};

void chunkStagingGetPending(const ChunkStaging *st, int *pn, const ChunkIndexEntry **par);
void chunkStagingGetRecent(const ChunkStaging *st, int *pn, const ChunkIndexEntry **par);
int chunkStagingPendingCount(const ChunkStaging *st);
int chunkStagingRecentCount(const ChunkStaging *st);

void chunkStagingResetAfterSweep(ChunkStaging *st);
void chunkStagingCloseSpill(ChunkStaging *st);

#include "prolly_hash.h"

struct ChunkStore;
void csPendHTClear(struct ChunkStore *cs);
void csPendHTReset(struct ChunkStore *cs);
void csRecentHTClear(struct ChunkStore *cs);
int csGrowPending(struct ChunkStore *cs);
int csGrowRecent(struct ChunkStore *cs, int nAdd);
int csGrowWriteBuf(struct ChunkStore *cs, i64 nNeeded);
int csSearchPending(struct ChunkStore *cs, const ProllyHash *pHash, int *pIdx);
int csSearchRecent(struct ChunkStore *cs, const ProllyHash *pHash, int *pIdx);
int csMemSeal(struct ChunkStore *cs);
const u8 *csMemChunk(struct ChunkStore *cs, i64 iOffset, int nData,
                     ChunkMemSeg **ppSeg);
void csMemSegRelease(ChunkMemSeg *pSeg);
void csMemSegFreeAll(struct ChunkStore *cs);

#endif
