
#ifndef DOLTLITE_CHUNK_WAL_H
#define DOLTLITE_CHUNK_WAL_H

#include "sqliteInt.h"
#include "chunk_index.h"
#include "chunk_refs.h"

#define CS_STORE_ID_SIZE 16

typedef struct WalState WalState;
typedef struct ChunkStoreReplayState ChunkStoreReplayState;
typedef struct ChunkStoreReloadState ChunkStoreReloadState;

struct WalState {
  i64 iWalOffset;
  i64 nWalData;
  i64 iCheckpointOffset;
  i64 nCheckpointIndex;
  i64 iCheckpointReplay;
  i64 iCheckpointDataEnd;
  int nCheckpointEntries;
  ProllyHash checkpointHash;
  u32 checkpointMagic;
  int nCheckpointRun;
  ChunkIndexRun aCheckpointRun[CS_INDEX_MAX_RUNS];
  u8 recoveredMidStream;
  u8 cleanCloseMarker;
};

struct ChunkStoreReplayState {
  ChunkIndexEntry *aIndex;
  int nIndex;
  ChunkIndexLazy lazy;
  SavedRefsState refs;
  /* Value state the replay loop mutates in place. Rollback must restore
  ** it or a live store (tail refresh) is left claiming the new size with
  ** the old index, never re-detecting the change. */
  ProllyHash refsHash;
  int nChunks;
  int nRecent;
  i64 iFileSize;
  WalState wal;
  u8 aStoreId[CS_STORE_ID_SIZE];
};

struct ChunkStoreReloadState {
  sqlite3_file *pFile;
  ChunkIndexEntry *aIndex;
  SavedRefsState refs;
};


void walStateSetOffset(WalState *w, i64 iOffset);
void walStateSetDataSize(WalState *w, i64 nData);

struct ChunkStore;
int csReplayWalSkipping(struct ChunkStore *cs, i64 iSkipStart, i64 iSkipEnd,
                        i64 iEnd);
static inline int csReplayWal(struct ChunkStore *cs){
  return csReplayWalSkipping(cs, 0, 0, -1);
}
int csReplayWalTail(struct ChunkStore *cs, i64 iStart);
int csVerifyWalTailPrefix(const struct ChunkStore *cs,
                          const ProllyHash *pRefsHash);
int csReplayWalTailIntoTemp(struct ChunkStore *cs, struct ChunkStore *pTmp);
int csTryLoadWalCheckpoint(struct ChunkStore *cs, int *pLoaded,
                           i64 *pSkipStart, i64 *pSkipEnd, i64 iEnd);
int csWriteWalCheckpoint(struct ChunkStore *cs, int sectorSize, int *pWritten);
int csWalCheckpointDue(const struct ChunkStore *cs);
void csStampWalCheckpoint(const struct ChunkStore *cs, u8 *aManifest);
typedef struct CsIndexTreeWriter CsIndexTreeWriter;
int csIndexTreeWriterOpen(sqlite3_file *pFile, i64 iOffset,
                          CsIndexTreeWriter **pp);
int csIndexTreeWriterAdd(CsIndexTreeWriter *p, const ChunkIndexEntry *e);
int csIndexTreeWriterFinish(CsIndexTreeWriter *p, struct ChunkStore *cs,
                            i64 *piEnd);
void csCaptureReloadState(struct ChunkStore *cs, ChunkStoreReloadState *pSaved);
void csFreeReloadState(ChunkStoreReloadState *pSaved);
void csAdoptOpenedStoreState(struct ChunkStore *pDst, struct ChunkStore *pSrc);

#endif
