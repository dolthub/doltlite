#ifndef DOLTLITE_REMOTE_INT_H
#define DOLTLITE_REMOTE_INT_H

#include "doltlite_remote.h"
#include "prolly_hashset.h"

#define REMOTE_TAG_SCOPE_PREFIX "tag:"

void remoteClearStoreMissingErrors(ChunkStore *pStore);
const char *remoteScopedTagName(const char *zRef);
int remoteCollectRootsFromRefsBlob(
  const u8 *pData,
  int nData,
  ProllyHash **paRoots,
  int *pnRoots
);
int remoteValidateGraphEx(
  ChunkStore *pStore,
  const ProllyHash *aRoots,
  int nRoots,
  ProllyHashSet *pTrusted,
  ProllyHashSet *pLeaves,
  int *pbMissing
);
int remoteValidateFetchedGraph(
  ChunkStore *pStore,
  const ProllyHash *pCommit,
  const char *zRemoteName,
  const char *zBranch
);
int syncChunks(
  DoltliteRemote *pSrc,
  DoltliteRemote *pDst,
  ProllyHash *aRoots,
  int nRoots,
  const ChunkStore *pDstRefs,
  ProllyHashSet *pLeaves
);
int localLockWithBusy(DoltliteRemote *pRemote, ChunkStore *cs);
typedef struct RemoteWsMaskGuard RemoteWsMaskGuard;
struct RemoteWsMaskGuard {
  CsWorkingSetMask *aMask;
  int nMask;
  int nMasked;
};
int remoteMaskWorkingSets(ChunkStore *cs, RemoteWsMaskGuard *pGuard);
int remoteFinishWorkingSetMask(
  ChunkStore *cs,
  RemoteWsMaskGuard *pGuard,
  int bUnmask
);
int remoteWaitForPauseFile(
  const char *zEnvName,
  int bRequireExisting,
  int maxWaitMs,
  int bCheckFail
);
DoltliteRemote *doltliteLocalAsRemote(
  ChunkStore *pLocal,
  DoltliteRemote *pPeer
);
int syncIsAncestor(
  ChunkStore *cs,
  const ProllyHash *pAncestor,
  const ProllyHash *pDescendant,
  int *pIsAncestor,
  int *pbMissing
);

#endif
