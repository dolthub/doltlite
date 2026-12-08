#ifndef DOLTLITE_REMOTE_H
#define DOLTLITE_REMOTE_H

#ifndef DOLTLITE_ENABLE_REMOTES
#define DOLTLITE_ENABLE_REMOTES 1
#endif

#include "chunk_store.h"

struct ProllyHashSet;

typedef struct DoltliteRemote DoltliteRemote;
struct DoltliteRemote {
  int (*xGetChunk)(DoltliteRemote*, const ProllyHash*, u8**, int*);
  int (*xPutChunk)(DoltliteRemote*, const ProllyHash*, const u8*, int);
  /* Optional put for bytes the caller already verified against pHash. */
  int (*xPutChunkVerified)(DoltliteRemote*, const ProllyHash*, const u8*, int);
  int (*xHasChunks)(DoltliteRemote*, const ProllyHash*, int nHash, u8 *aResult);
  /* Optional batch get. OK fills apData/anData (free non-NULL); NULL slot
  ** is absent. NULL method uses xGetChunk. */
  int (*xGetChunks)(DoltliteRemote*, const ProllyHash *aHash, int nHash,
                    u8 **apData, int *anData);
  int (*xGetRefs)(DoltliteRemote*, u8**, int*);
  /* Push scope; reject other ref changes and non-fast-forwards unless bForce. */
  int (*xSetRefs)(DoltliteRemote*, const char *zBranch, int bForce,
                  const u8*, int);
  int (*xSetRefsIf)(DoltliteRemote*, const ProllyHash*, const char *zBranch,
                    int bForce, const u8*, int);
  int (*xCheckRefsIf)(DoltliteRemote*, const ProllyHash*, const char *zBranch,
                      int bForce, const u8*, int);
  int (*xCommit)(DoltliteRemote*);
  void (*xClose)(DoltliteRemote*);
  /* Last remote error, or NULL. Valid until the next op or xClose. */
  const char *(*xErrMsg)(DoltliteRemote*);
  int bResumePartialPuts;
  /* The remote rejected a refs update for missing chunks; the next sync
  ** rescans below chunks it already has. */
  int bForceResumeScan;
  int bCacheForChunkSource;
  /* xPutChunk rejects data that does not hash to the name it is given. */
  int bPutVerifies;
  /* xGetChunk/xGetChunks verify returned bytes against the requested hash. */
  int bGetVerifies;
  /* Transient set of verified leaf chunks written by syncChunks in this
  ** operation; cleared immediately after xSetRefsIf / xSetRefs. */
  struct ProllyHashSet *pSyncedLeaves;
  /* Last commit validated on pValidatedStore during this remote handle's
  ** lifetime, valid while reloadGen is unchanged (no GC file replacement). */
  ChunkStore *pValidatedStore;
  ProllyHash validatedCommit;
  u32 validatedReloadGen;
  /* Lock waits on a file-backed remote consult the opening connection's busy
  ** handler. Without one, a contended remote gives up on a fixed schedule
  ** instead of honouring busy_timeout. */
  int (*xBusy)(void*);
  void *pBusyArg;
  sqlite3 *db;
  char zMissingChunkError[96];
};

static inline int doltliteRemotePersistRefs(ChunkStore *cs){
  int rc = chunkStoreSerializeRefs(cs);
  if( rc==SQLITE_OK ) rc = chunkStoreCommit(cs);
  return rc;
}

static inline int doltliteRemoteDefaultBusyRetry(int nBusy){
  if( nBusy>=20 ) return 0;
  sqlite3_sleep(50);
  return 1;
}

int doltliteCheckLandingWorkingSetConflicts(ChunkStore *cs);

int doltliteSyncChunks(
  DoltliteRemote *pSrc,
  DoltliteRemote *pDst,
  ProllyHash *aRoots,
  int nRoots
);

int doltliteRemoteInterrupted(DoltliteRemote *p);
void doltliteRemoteInstalled(DoltliteRemote *p);

/* pExpectedTip is the leased remote tip. A zero hash expects an absent ref. */
int doltlitePushAs(ChunkStore *pLocal, DoltliteRemote *pRemote,
                   const char *zLocal, const char *zRef, int bForce,
                   const ProllyHash *pSrcCommit,
                   const ProllyHash *pExpectedTip);

int doltlitePushTag(ChunkStore *pLocal, DoltliteRemote *pRemote,
                    const char *zTag, int bLease);
int doltliteDeleteRemoteTag(DoltliteRemote *pRemote, const char *zTag,
                            int bLease);

/* Allow only the declared branch or tag update; every other ref must match. */
/* Optional *pbMissing: set when the update failed because the store lacks
** chunks of the pushed history rather than holding unreadable ones. */
int doltliteValidateScopedRefsUpdate(ChunkStore *pStore, const u8 *pBlob,
                                     int nBlob, const char *zRef,
                                     int bForce, int *pbMissing);

int doltliteInstallPushedRefsBlob(ChunkStore *pStore, const u8 *pBlob,
                                  int nBlob, const char *zRef);

int doltliteStoreGraphIncomplete(ChunkStore *pStore, int *pbMissing);

int doltliteValidateRefsTargetGraph(ChunkStore *pStore, const u8 *pBlob,
                                    int nBlob, const char *zRef,
                                    int *pbMissing);

int doltliteValidateFetchedGraphWithLeaves(ChunkStore *pStore,
                                           const ProllyHash *pCommit,
                                           const char *zRemoteName,
                                           const char *zBranch,
                                           struct ProllyHashSet *pLeaves);

int doltliteMergeScopedRefsUpdate(
  ChunkStore *pStore, const ProllyHash *pExpectedRefsHash,
  const u8 *pBlob, int nBlob, const char *zRef, int bForce,
  u8 **ppMerged, int *pnMerged, int *pbMissing);

int doltliteFetchInto(ChunkStore *pLocal, DoltliteRemote *pRemote,
                      const char *zRemoteName, const char *zBranch,
                      const char *zTrack, int *pbMissingBranch);

int doltliteCloneTargetOccupied(ChunkStore *pLocal);

/* *pbMissingBranch is set when the refs that would be installed have no
** checkout branch. *pbOccupied is 1 when the target is not empty,
** and 2 when its root has a dirty working set. Nothing is committed
** in either case. */
int doltliteClone(ChunkStore *pLocal, DoltliteRemote *pRemote,
                  const char *zUrl, const char *zKeepBranch,
                  const char *zRemoteName, int bSingleBranch,
                  int *pbMissingBranch, int *pbOccupied);

int doltliteCloneLazy(ChunkStore *pLocal, DoltliteRemote *pRemote,
                      const char *zUrl, const char *zKeepBranch,
                      const char *zRemoteName, int bSingleBranch,
                      int *pbOccupied);

DoltliteRemote *doltliteFsRemoteOpen(sqlite3_vfs *pVfs, const char *zPath);
void doltliteRemoteSetBusyHandler(DoltliteRemote *p, int (*xBusy)(void*),
                                  void *pBusyArg);

DoltliteRemote *doltliteRemoteOpenReadOnly(sqlite3_vfs *pVfs,
                                           const char *zUrl);
sqlite3_vfs *doltliteRemoteFileVfs(sqlite3 *db, ChunkStore *cs);

DoltliteRemote *doltliteHttpRemoteOpen(const char *zUrl);
void doltliteHttpRemoteSetConnection(DoltliteRemote*, sqlite3*);
char *doltliteHttpFormatHostHeader(const char *zHost, int port, int useTls);

int doltliteHttpParseResponseForTest(const u8 *pRaw, int nRaw, int nHash);

#endif
