
#ifndef DOLTLITE_CHUNK_REFS_H
#define DOLTLITE_CHUNK_REFS_H

#include "sqliteInt.h"
#include "prolly_hash.h"

typedef struct BranchRef BranchRef;
typedef struct TagRef TagRef;
typedef struct RemoteRef RemoteRef;
typedef struct TrackingBranch TrackingBranch;
typedef struct SequenceRef SequenceRef;
typedef struct UpstreamRef UpstreamRef;
typedef struct RefsTable RefsTable;
typedef int (*CsRefsHashCb)(void *ctx, const ProllyHash *pHash);

struct BranchRef {
  char *zName;
  ProllyHash commitHash;
  ProllyHash workingSetHash;
};

struct TagRef {
  char *zName;
  ProllyHash commitHash;
  char *zTagger;
  char *zEmail;
  i64 timestamp;
  char *zMessage;
};

struct RemoteRef {
  char *zName;
  char *zUrl;
};

struct TrackingBranch {
  char *zRemote;
  char *zBranch;
  ProllyHash commitHash;
};

/* Local configuration, like remotes: a push never carries it. */
struct UpstreamRef {
  char *zName;
  char *zRemote;
  char *zBranch;
};

/* Non-versioned AUTOINCREMENT high-water, shared across branches. */
struct SequenceRef {
  char *zTableName;
  i64 iSeq;
};

struct RefsTable {
  ProllyHash refsHash;
  ProllyHash committedRefsHash;
  /* One block holding the branch and tag strings a decode produced. A string
  ** inside it is not a separate allocation; csRefStrFree() tells them apart. */
  char *zArena;
  char *zArenaEnd;
  BranchRef *aBranches;
  int nBranches;
  char *zDefaultBranch;
  /* Set when dolt_default_branch chose zDefaultBranch. A push leaves this
  ** alone until it adopts a different default. Not a separate allocation. */
  int bDefaultExplicit;
  TagRef *aTags;
  int nTags;
  RemoteRef *aRemotes;
  int nRemotes;
  TrackingBranch *aTracking;
  int nTracking;
  SequenceRef *aSequences;
  int nSequences;
  UpstreamRef *aUpstreams;
  int nUpstreams;
};

void refsTableGetBranches(const RefsTable *rt, int *pn, const BranchRef **par);
void refsTableGetTags(const RefsTable *rt, int *pn, const TagRef **par);
void refsTableGetRemotes(const RefsTable *rt, int *pn, const RemoteRef **par);
void refsTableGetTracking(const RefsTable *rt, int *pn, const TrackingBranch **par);
void refsTableGetSequences(const RefsTable *rt, int *pn, const SequenceRef **par);

int csFindNamedRef(const void *aBase, int n, int stride, const char *zName);
int csRefArrayGrow(void **paBase, int n, int stride);

int refsTableBranchCount(const RefsTable *rt);

i64 refsTableGetSequence(const RefsTable *rt, const char *zTableName);

const ProllyHash *refsTableGetHash(const RefsTable *rt);

void refsTableSetHash(RefsTable *rt, const ProllyHash *h);

typedef struct SavedRefsState SavedRefsState;
struct SavedRefsState {
  char *zArena;
  char *zArenaEnd;
  char *zDefaultBranch;
  int bDefaultExplicit;
  BranchRef *aBranches;
  int nBranches;
  TagRef *aTags;
  int nTags;
  RemoteRef *aRemotes;
  int nRemotes;
  TrackingBranch *aTracking;
  int nTracking;
  SequenceRef *aSequences;
  int nSequences;
  UpstreamRef *aUpstreams;
  int nUpstreams;
};

#define REFS_OWNED_COPY(D, S) do {             \
  (D).zArena           = (S).zArena;           \
  (D).zArenaEnd        = (S).zArenaEnd;        \
  (D).zDefaultBranch   = (S).zDefaultBranch;   \
  (D).bDefaultExplicit = (S).bDefaultExplicit; \
  (D).aBranches        = (S).aBranches;        \
  (D).nBranches        = (S).nBranches;        \
  (D).aTags            = (S).aTags;            \
  (D).nTags            = (S).nTags;            \
  (D).aRemotes         = (S).aRemotes;         \
  (D).nRemotes         = (S).nRemotes;         \
  (D).aTracking        = (S).aTracking;        \
  (D).nTracking        = (S).nTracking;        \
  (D).aSequences       = (S).aSequences;       \
  (D).nSequences       = (S).nSequences;       \
  (D).aUpstreams       = (S).aUpstreams;       \
  (D).nUpstreams       = (S).nUpstreams;       \
} while(0)

#define REFS_OWNED_CLEAR(D) do {             \
  (D).zArena         = 0;                    \
  (D).zArenaEnd      = 0;                    \
  (D).zDefaultBranch = 0;                    \
  (D).bDefaultExplicit = 0;                  \
  (D).aBranches      = 0;                    \
  (D).nBranches      = 0;                    \
  (D).aTags          = 0;                    \
  (D).nTags          = 0;                    \
  (D).aRemotes       = 0;                    \
  (D).nRemotes       = 0;                    \
  (D).aTracking      = 0;                    \
  (D).nTracking      = 0;                    \
  (D).aSequences     = 0;                    \
  (D).nSequences     = 0;                    \
  (D).aUpstreams     = 0;                    \
  (D).nUpstreams     = 0;                    \
} while(0)

struct ChunkStore;
void csCaptureSavedRefsState(struct ChunkStore *cs, SavedRefsState *pSaved);
void csRestoreSavedRefsState(struct ChunkStore *cs, const SavedRefsState *pSaved);
void csFreeSavedRefsState(SavedRefsState *pSaved);
int csReplaceRefsStateFromBlob(struct ChunkStore *cs, const u8 *data, int nData,
                               int adopt);
void csFreeRefsState(struct ChunkStore *cs);
void csAdoptRefsState(struct ChunkStore *pDst, struct ChunkStore *pSrc);
int csMergeSavedRefsOntoDisk(struct ChunkStore *cs,
                             const SavedRefsState *pLocal,
                             const RefsTable *pBase);
int csEnsureDefaultBranch(struct ChunkStore *cs);

void csRefStrFree(const RefsTable *rt, char *z);

/* The kinds of ref, in the order the refs record holds them. */
#define CS_REFS_DEFAULT  0
#define CS_REFS_BRANCH   1
#define CS_REFS_TAG      2
#define CS_REFS_REMOTE   3
#define CS_REFS_TRACKING 4
#define CS_REFS_SEQUENCE 5
#define CS_REFS_UPSTREAM 6
#define CS_REFS_NGROUP   7

/* A ref by name; z2 is a tracking branch's branch name. */
typedef struct CsRefsKey CsRefsKey;
struct CsRefsKey {
  u8 group;
  char *z;
  char *z2;
};

void csRefsNoteAll(struct ChunkStore *cs);
int csRefsFind(struct ChunkStore *cs, int g, const char *zName);
int csRefsChanged(struct ChunkStore *cs, const ProllyHash **ppAnchor,
                  const CsRefsKey **paKey, int *pnKey);
void csRefsSetAnchor(struct ChunkStore *cs, const ProllyHash *pRoot);
int csRefsEdit(struct ChunkStore *cs, int g, int idx);
void csRefsEditNoFail(struct ChunkStore *cs, int g, int idx);
int csRefsReserve(struct ChunkStore *cs, int n);
int csRefsSetStr(struct ChunkStore *cs, int g, int idx, int iField,
                 char *zNew);
int csRefsAppend(struct ChunkStore *cs, int g, const void *pEntry);
void csRefsRemove(struct ChunkStore *cs, int g, int idx, int bKeepOrder);
int csRefsSetDefault(struct ChunkStore *cs, char *zNew, int bExplicit);
void csRefsCheckpoint(struct ChunkStore *cs);
void csRefsTrackFree(struct ChunkStore *cs);
int csRefsGroupDrop(struct ChunkStore *cs, int g);
int csRefsArenaDrop(struct ChunkStore *cs);
void csFreeRefsArena(struct ChunkStore *cs);
void csFreeBranches(struct ChunkStore *cs);
void csFreeTags(struct ChunkStore *cs);
void csFreeRemotes(struct ChunkStore *cs);
void csFreeUpstreams(struct ChunkStore *cs);
void csFreeTracking(struct ChunkStore *cs);
void csFreeSequences(struct ChunkStore *cs);
/* Savepoint rollback has to put back the counter a rolled-back
** statement bumped. The array holds one entry per table that has
** allocated an id, so copying it is cheaper than journalling. */
int csCopySequences(struct ChunkStore *cs, SequenceRef **paOut, int *pnOut);
void csInstallSequences(struct ChunkStore *cs, SequenceRef *a, int n);
void csFreeSequenceArray(SequenceRef *a, int n);
void csRestoreTxnSequences(struct ChunkStore *cs);
void csDropTxnSequences(struct ChunkStore *cs);

i64 chunkStoreGetSequenceValue(struct ChunkStore *cs, const char *zTableName);
/* max(existing, newSeq); creates the row if absent. Caller holds the lock. */
int chunkStoreBumpSequence(struct ChunkStore *cs, const char *zTableName,
                           i64 newSeq);
int chunkStoreSetSequence(struct ChunkStore *cs, const char *zTableName,
                          i64 seq);
void chunkStoreDropSequence(struct ChunkStore *cs, const char *zTableName);
int chunkStoreRenameSequence(struct ChunkStore *cs, const char *zOld,
                             const char *zNew);
void csMarkRefsCommitted(struct ChunkStore *cs);
void csRestoreCommittedRefsHash(struct ChunkStore *cs);
void csDetachSavedRefsState(struct ChunkStore *cs, SavedRefsState *pSaved);
int csDeserializeRefs(struct ChunkStore *cs, const u8 *data, int nData);
int csDeserializeRefsIntoTemp(struct ChunkStore *pTmp, const u8 *data, int nData);

#endif
