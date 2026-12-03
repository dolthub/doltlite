#ifdef DOLTLITE_PROLLY

#include "sqliteInt.h"
#include "prolly_hash.h"
#include "prolly_hashset.h"
#include "chunk_store.h"
#include "prolly_cursor.h"
#include "prolly_cache.h"
#include "prolly_diff.h"
#include "doltlite_commit.h"
#include "doltlite_record.h"
#include "doltlite_internal.h"
#include <stdio.h>
#include <stddef.h>
#include "doltlite_ignore.h"

#include <string.h>
#include <ctype.h>
#include <time.h>

typedef struct RebaseFinalizeRefsCtx RebaseFinalizeRefsCtx;
struct RebaseFinalizeRefsCtx {
  const char *zOrigBranch;
  const char *zReturnBranch;
  const char *zWorkingBranch;
  const ProllyHash *pExpectedOrigHead;
  const ProllyHash *pExpectedOrigCat;
  const ProllyHash *pCurHead;
  const ProllyHash *pCurCat;
};

typedef struct RebaseCreateRefsCtx RebaseCreateRefsCtx;
struct RebaseCreateRefsCtx {
  const char *zWorkingBranch;
  const ProllyHash *pHead;
  const ProllyHash *pCatalog;
  const char *zOrigBranch;
  const char *zReturnBranch;
  const ProllyHash *pOrigHead;
  const ProllyHash *pOrigCatalog;
  u8 flags;
};

typedef struct RebaseAbortRefsCtx RebaseAbortRefsCtx;
struct RebaseAbortRefsCtx {
  const char *zOrigBranch;
  const char *zReturnBranch;
  const char *zWorkingBranch;
};

typedef struct RebaseResetWorkingCtx RebaseResetWorkingCtx;
struct RebaseResetWorkingCtx {
  const char *zWorkingBranch;
  const ProllyHash *pHead;
  const ProllyHash *pCatalog;
};

static char *rebaseBuildWorkingBranchName(const char *zOrigBranch);
static int rebaseRestoreBranchState(sqlite3 *db, const char *zBranch);
static int rebaseRestoreReturnBranchWorkingState(sqlite3 *db, const char *zBranch);
static int rebaseFinalizeContinueRefs(sqlite3*, ChunkStore*, void*);
static int rebaseFinalizeLinearRefs(sqlite3*, ChunkStore*, void*);
static int rebaseDeleteWorkingBranchRefs(sqlite3*, ChunkStore*, void*);
static int rebaseResetWorkingBranchRefs(sqlite3*, ChunkStore*, void*);
static int rebaseHasUncommittedChanges(sqlite3 *db, int *pDirty);
static int rebasePauseLinearConflict(
  sqlite3 *db,
  sqlite3_context *context,
  ChunkStore *cs,
  const ProllyHash *aReplay,
  int iConflict,
  int nReplay,
  const ProllyHash *pOrigCat,
  const ProllyHash *pOrigHead,
  const char *zOrig,
  const char *zMessage,
  int keepEmpty,
  int *pGraphLocked
);

static int rebaseCreateWorkingBranchRefs(
  sqlite3 *db,
  ChunkStore *cs,
  void *pArg
){
  RebaseCreateRefsCtx *p = (RebaseCreateRefsCtx*)pArg;
  ProllyHash probe;
  int rc;
  rc = chunkStoreFindBranch(cs, p->zWorkingBranch, &probe);
  if( rc==SQLITE_OK ) return SQLITE_CONSTRAINT;
  if( rc!=SQLITE_NOTFOUND ) return rc;
  rc = chunkStoreAddBranch(cs, p->zWorkingBranch, p->pHead);
  if( rc!=SQLITE_OK ) return rc;
  rc = doltliteWriteBranchCleanWorkingState(
      db, p->zWorkingBranch, p->pCatalog, p->pHead);
  if( rc!=SQLITE_OK ) return rc;
  rc = doltliteWriteBranchRebaseMetadata(
      db, p->zWorkingBranch, p->flags,
      p->pOrigCatalog, p->pOrigHead, p->zOrigBranch, p->zReturnBranch);
  if( rc!=SQLITE_OK ) return rc;
  if( (p->flags & WS_REBASE_FLAG_META_MIRROR)==0
   || sqlite3_stricmp(p->zReturnBranch, p->zWorkingBranch)==0 ){
    return SQLITE_OK;
  }
  return doltliteWriteBranchRebaseMetadata(
      db, p->zReturnBranch,
      (u8)(WS_REBASE_FLAG_ACTIVE | WS_REBASE_FLAG_META_MIRROR),
      p->pOrigCatalog, p->pOrigHead, p->zOrigBranch, p->zReturnBranch);
}

static char *rebaseWorkingBranchExistsMsg(sqlite3 *db, const char *zWorking){
  char *zOrig = 0;
  u8 flags = 0;
  int abortable = 0;
  if( doltliteBranchWorkingSetRebaseOrig(db, zWorking, &flags, &zOrig, 0)
        ==SQLITE_OK ){
    abortable = flags!=0
        || (zOrig && strncmp(zWorking, "dolt_rebase_", 12)==0
            && sqlite3_stricmp(zWorking+12, zOrig)==0);
  }
  sqlite3_free(zOrig);
  if( abortable ){
    return sqlite3_mprintf("rebase working branch already exists: %s; a rebase "
        "is in progress there, run dolt_rebase('--abort') to discard it",
        zWorking);
  }
  return sqlite3_mprintf("rebase working branch already exists: %s", zWorking);
}

static int rebaseAbortLinearRefs(
  sqlite3 *db,
  ChunkStore *cs,
  void *pArg
){
  RebaseAbortRefsCtx *p = (RebaseAbortRefsCtx*)pArg;
  int rc;
  rc = doltliteClearBranchRebaseMetadata(db, p->zOrigBranch);
  if( rc!=SQLITE_OK ) return rc;
  if( p->zReturnBranch && p->zReturnBranch[0]
   && sqlite3_stricmp(p->zReturnBranch, p->zOrigBranch)!=0 ){
    rc = rebaseRestoreReturnBranchWorkingState(db, p->zReturnBranch);
    if( rc!=SQLITE_OK ) return rc;
  }
  rc = chunkStoreDeleteBranch(cs, p->zWorkingBranch);
  return rc==SQLITE_NOTFOUND ? SQLITE_OK : rc;
}

static int rebaseRestoreReturnBranchWorkingState(
  sqlite3 *db,
  const char *zBranch
){
  ChunkStore *cs = doltliteGetChunkStore(db);
  DoltliteCommit c;
  ProllyHash headHash;
  u8 flags = 0;
  int rc;

  if( !cs || !zBranch || !zBranch[0] ) return SQLITE_OK;
  rc = doltliteBranchWorkingSetRebaseFlags(db, zBranch, &flags);
  if( rc!=SQLITE_OK ) return rc;
  if( flags & WS_REBASE_FLAG_META_MIRROR ){
    return doltliteClearBranchRebaseMetadata(db, zBranch);
  }
  if( (flags & WS_REBASE_FLAG_ACTIVE)==0 ) return SQLITE_OK;
  rc = chunkStoreFindBranch(cs, zBranch, &headHash);
  if( rc!=SQLITE_OK ) return rc;
  memset(&c, 0, sizeof(c));
  rc = doltliteLoadCommit(db, &headHash, &c);
  if( rc==SQLITE_OK ){
    rc = doltliteWriteBranchCleanWorkingState(db, zBranch, &c.catalogHash, &headHash);
  }
  doltliteCommitClear(&c);
  return rc;
}

typedef struct RebaseWalkCommit RebaseWalkCommit;
struct RebaseWalkCommit {
  ProllyHash hash;
  ProllyHash aParents[DOLTLITE_MAX_PARENTS];
  int nParents;
  i64 timestamp;
  int height;
  int replay;
  int queued;
};

static u32 rebaseWalkSlot(const ProllyHash *pHash, int nSlot){
  u32 h;
  memcpy(&h, pHash->data, sizeof(h));
  return h & (u32)(nSlot-1);
}

static int rebaseWalkFind(
  const RebaseWalkCommit *a,
  const int *aSlot,
  int nSlot,
  const ProllyHash *pHash
){
  u32 i = rebaseWalkSlot(pHash, nSlot);
  while( aSlot[i]>=0 ){
    if( prollyHashCompare(&a[aSlot[i]].hash, pHash)==0 ) return aSlot[i];
    i = (i+1) & (u32)(nSlot-1);
  }
  return -1;
}

/* Higher generation, then newer timestamp. Equal keys are not ordered, so
** the heap keeps whichever commit was pushed first, matching Dolt's walk. */
static int rebaseHeapLess(
  const RebaseWalkCommit *aAll,
  const int *h,
  int i,
  int j
){
  const RebaseWalkCommit *ai = &aAll[h[i]];
  const RebaseWalkCommit *aj = &aAll[h[j]];
  if( ai->height!=aj->height ) return ai->height>aj->height;
  if( ai->timestamp!=aj->timestamp ) return ai->timestamp>aj->timestamp;
  return 0;
}

static void rebaseHeapSwap(int *h, int i, int j){
  int tmp = h[i];
  h[i] = h[j];
  h[j] = tmp;
}

static void rebaseHeapUp(const RebaseWalkCommit *aAll, int *h, int j){
  while( 1 ){
    int i = (j - 1) / 2;
    if( i==j || !rebaseHeapLess(aAll, h, j, i) ) break;
    rebaseHeapSwap(h, i, j);
    j = i;
  }
}

static void rebaseHeapDown(const RebaseWalkCommit *aAll, int *h, int i0, int n){
  int i = i0;
  while( 1 ){
    int j1 = 2*i + 1;
    int j, j2;
    if( j1>=n || j1<0 ) break;
    j = j1;
    j2 = j1 + 1;
    if( j2<n && rebaseHeapLess(aAll, h, j2, j1) ) j = j2;
    if( !rebaseHeapLess(aAll, h, j, i) ) break;
    rebaseHeapSwap(h, i, j);
    i = j;
  }
}

static void rebaseHeapPush(
  const RebaseWalkCommit *aAll,
  int *h,
  int *pn,
  int idx
){
  int n = *pn;
  h[n] = idx;
  *pn = n + 1;
  rebaseHeapUp(aAll, h, n);
}

static int rebaseHeapPop(const RebaseWalkCommit *aAll, int *h, int *pn){
  int n = *pn - 1;
  int out;
  rebaseHeapSwap(h, 0, n);
  rebaseHeapDown(aAll, h, 0, n);
  out = h[n];
  *pn = n;
  return out;
}

/* Dolt replays the dot-dot walk with merges removed: higher generation
** and newer timestamps come first, then that list is reversed. A reversed
** breadth-first walk plays a side-branch child before its parent when a
** merge reaches that parent by a longer path, and replaying the whole
** first-parent chain before every other commit plays a later mainline
** commit before the merge's other parent. */
static int rebaseOrderReplayCommits(
  sqlite3 *db,
  const ProllyHash *pHeadHash,
  ProllyHashSet *pUpstream,
  ProllyHash *aReplay,
  int nReplay
){
  RebaseWalkCommit *aAll = 0;
  ProllyHash *queue = 0;
  ProllyHash *aNewest = 0;
  ProllyHashSet seen;
  int *aSlot = 0;
  int *aStack = 0;
  int *aHeap = 0;
  int nAll = 0, nAlloc = 0;
  int qHead = 0, qTail = 0, qAlloc = 0;
  int nHeap = 0;
  int nNewest = 0;
  int seenInit = 0;
  int nSlot = 0;
  int rc = SQLITE_OK;
  int i;

  memset(&seen, 0, sizeof(seen));
  if( nReplay<=1 ) return SQLITE_OK;

  qAlloc = 16;
  queue = sqlite3_malloc(qAlloc * (int)sizeof(ProllyHash));
  if( !queue ) return SQLITE_NOMEM;
  queue[qTail++] = *pHeadHash;
  rc = prollyHashSetInit(&seen, nReplay);
  if( rc!=SQLITE_OK ) goto done;
  seenInit = 1;

  while( qHead<qTail ){
    ProllyHash cur = queue[qHead++];
    DoltliteCommit c;
    RebaseWalkCommit *p;
    int nParents;
    if( prollyHashIsEmpty(&cur) ) continue;
    if( prollyHashSetContains(&seen, &cur) ) continue;
    rc = prollyHashSetAdd(&seen, &cur);
    if( rc!=SQLITE_OK ) goto done;

    memset(&c, 0, sizeof(c));
    rc = doltliteLoadCommit(db, &cur, &c);
    if( rc!=SQLITE_OK ){
      doltliteCommitClear(&c);
      goto done;
    }
    if( nAll>=nAlloc ){
      int nNew = nAlloc ? nAlloc*2 : 16;
      RebaseWalkCommit *tmp = sqlite3_realloc(
          aAll, nNew*(int)sizeof(RebaseWalkCommit));
      if( !tmp ){
        doltliteCommitClear(&c);
        rc = SQLITE_NOMEM;
        goto done;
      }
      aAll = tmp;
      nAlloc = nNew;
    }
    p = &aAll[nAll++];
    memset(p, 0, sizeof(*p));
    p->hash = cur;
    p->timestamp = c.timestamp;
    p->height = -1;
    nParents = doltliteCommitParentCount(&c);
    if( nParents>DOLTLITE_MAX_PARENTS ) nParents = DOLTLITE_MAX_PARENTS;
    p->nParents = nParents;
    p->replay = nParents<=1 && !prollyHashSetContains(pUpstream, &cur);
    for(i=0; i<nParents; i++){
      const ProllyHash *pp = doltliteCommitParentHash(&c, i);
      if( pp ) p->aParents[i] = *pp;
    }
    for(i=0; i<nParents; i++){
      if( prollyHashIsEmpty(&p->aParents[i]) ) continue;
      if( prollyHashSetContains(&seen, &p->aParents[i]) ) continue;
      if( qTail>=qAlloc ){
        int nNew = qAlloc*2;
        ProllyHash *tmp = sqlite3_realloc(queue, nNew*(int)sizeof(ProllyHash));
        if( !tmp ){
          doltliteCommitClear(&c);
          rc = SQLITE_NOMEM;
          goto done;
        }
        queue = tmp;
        qAlloc = nNew;
      }
      queue[qTail++] = p->aParents[i];
    }
    doltliteCommitClear(&c);
  }

  nSlot = 16;
  while( nSlot/2<nAll ) nSlot *= 2;
  aSlot = sqlite3_malloc64((u64)nSlot*sizeof(int));
  aStack = sqlite3_malloc64((u64)(nAll+1)*sizeof(int));
  if( !aSlot || !aStack ){ rc = SQLITE_NOMEM; goto done; }
  for(i=0; i<nSlot; i++) aSlot[i] = -1;
  for(i=0; i<nAll; i++){
    u32 iSlot = rebaseWalkSlot(&aAll[i].hash, nSlot);
    while( aSlot[iSlot]>=0 ) iSlot = (iSlot+1) & (u32)(nSlot-1);
    aSlot[iSlot] = i;
  }
  /* Height 0 marks a commit whose parents are still being resolved. */
  for(i=0; i<nAll; i++){
    int nStack = 0;
    if( aAll[i].height>0 ) continue;
    aAll[i].height = 0;
    aStack[nStack++] = i;
    while( nStack>0 ){
      RebaseWalkCommit *p = &aAll[aStack[nStack-1]];
      int maxH = 0;
      int iWait = -1;
      int pidx;
      for(pidx=0; pidx<p->nParents; pidx++){
        int pi;
        if( prollyHashIsEmpty(&p->aParents[pidx]) ) continue;
        pi = rebaseWalkFind(aAll, aSlot, nSlot, &p->aParents[pidx]);
        if( pi<0 || aAll[pi].height==0 ){
          rc = SQLITE_CORRUPT;
          goto done;
        }
        if( aAll[pi].height<0 ){
          iWait = pi;
          break;
        }
        if( aAll[pi].height>maxH ) maxH = aAll[pi].height;
      }
      if( iWait>=0 ){
        aAll[iWait].height = 0;
        aStack[nStack++] = iWait;
      }else{
        p->height = maxH + 1;
        nStack--;
      }
    }
  }

  aHeap = sqlite3_malloc(nAll>0 ? nAll*(int)sizeof(int) : (int)sizeof(int));
  aNewest = sqlite3_malloc(nReplay * (int)sizeof(ProllyHash));
  if( !aHeap || !aNewest ){ rc = SQLITE_NOMEM; goto done; }
  {
    int headIdx = rebaseWalkFind(aAll, aSlot, nSlot, pHeadHash);
    int pidx;
    if( headIdx<0 ){ rc = SQLITE_CORRUPT; goto done; }
    aAll[headIdx].queued = 1;
    rebaseHeapPush(aAll, aHeap, &nHeap, headIdx);
    while( nHeap>0 ){
      int idx = rebaseHeapPop(aAll, aHeap, &nHeap);
      for(pidx=0; pidx<aAll[idx].nParents; pidx++){
        int pi;
        if( prollyHashIsEmpty(&aAll[idx].aParents[pidx]) ) continue;
        if( prollyHashSetContains(pUpstream, &aAll[idx].aParents[pidx]) ) continue;
        pi = rebaseWalkFind(aAll, aSlot, nSlot, &aAll[idx].aParents[pidx]);
        if( pi<0 ){ rc = SQLITE_CORRUPT; goto done; }
        if( aAll[pi].queued ) continue;
        aAll[pi].queued = 1;
        rebaseHeapPush(aAll, aHeap, &nHeap, pi);
      }
      if( !aAll[idx].replay ) continue;
      if( nNewest>=nReplay ){ rc = SQLITE_CORRUPT; goto done; }
      aNewest[nNewest++] = aAll[idx].hash;
    }
  }
  if( nNewest!=nReplay ){ rc = SQLITE_CORRUPT; goto done; }
  for(i=0; i<nNewest; i++) aReplay[i] = aNewest[nNewest-1-i];

done:
  sqlite3_free(queue);
  sqlite3_free(aAll);
  sqlite3_free(aSlot);
  sqlite3_free(aStack);
  sqlite3_free(aHeap);
  sqlite3_free(aNewest);
  if( seenInit ) prollyHashSetFree(&seen);
  return rc;
}

static int doltliteRebaseCollectReplaySet(
  sqlite3 *db,
  const ProllyHash *pHeadHash,
  const ProllyHash *pUpstreamHash,
  ProllyHash **paReplay,
  int *pnReplay
){
  ProllyHashSet upstreamAncestors;
  ProllyHashSet visited;
  ProllyHash *queue = 0;
  int qHead = 0, qTail = 0, qAlloc = 0;
  ProllyHash *aReplay = 0;
  int nReplay = 0, nAllocReplay = 0;
  int rc;
  int upstreamInit = 0;
  int visitedInit = 0;
  int i, j;
  assert( db!=0 && pHeadHash!=0 && pUpstreamHash!=0 );
  assert( paReplay!=0 && pnReplay!=0 );

  *paReplay = 0;
  *pnReplay = 0;

  rc = prollyHashSetInit(&upstreamAncestors, 256);
  if( rc!=SQLITE_OK ) return rc;
  upstreamInit = 1;

  qAlloc = 64;
  queue = sqlite3_malloc(qAlloc * (int)sizeof(ProllyHash));
  if( !queue ){ rc = SQLITE_NOMEM; goto cleanup; }
  queue[qTail++] = *pUpstreamHash;

  while( qHead < qTail ){
    ProllyHash cur = queue[qHead++];
    DoltliteCommit c;

    if( prollyHashIsEmpty(&cur) ) continue;
    if( prollyHashSetContains(&upstreamAncestors, &cur) ) continue;
    rc = prollyHashSetAdd(&upstreamAncestors, &cur);
    if( rc!=SQLITE_OK ) goto cleanup;

    memset(&c, 0, sizeof(c));
    rc = sqlite3FaultSim(956) ? SQLITE_IOERR
                              : doltliteLoadCommit(db, &cur, &c);
    if( rc!=SQLITE_OK ){
      doltliteCommitClear(&c);
      goto cleanup;
    }
    for(i=0; i<doltliteCommitParentCount(&c); i++){
      const ProllyHash *pp = doltliteCommitParentHash(&c, i);
      if( !pp || prollyHashIsEmpty(pp) ) continue;
      if( prollyHashSetContains(&upstreamAncestors, pp) ) continue;
      if( qTail >= qAlloc ){
        int nNew = qAlloc * 2;
        ProllyHash *tmp = sqlite3_realloc(queue, nNew*(int)sizeof(ProllyHash));
        if( !tmp ){ doltliteCommitClear(&c); rc = SQLITE_NOMEM; goto cleanup; }
        queue = tmp;
        qAlloc = nNew;
      }
      queue[qTail++] = *pp;
    }
    doltliteCommitClear(&c);
  }

  qHead = qTail = 0;
  queue[qTail++] = *pHeadHash;

  rc = prollyHashSetInit(&visited, 256);
  if( rc!=SQLITE_OK ) goto cleanup;
  visitedInit = 1;

  while( qHead < qTail ){
    ProllyHash cur = queue[qHead++];
    DoltliteCommit c;
    int nParents;

    if( prollyHashIsEmpty(&cur) ) continue;
    if( prollyHashSetContains(&upstreamAncestors, &cur) ) continue;
    if( prollyHashSetContains(&visited, &cur) ) continue;
    rc = prollyHashSetAdd(&visited, &cur);
    if( rc!=SQLITE_OK ) goto cleanup;

    memset(&c, 0, sizeof(c));
    rc = doltliteLoadCommit(db, &cur, &c);
    if( rc!=SQLITE_OK ) goto cleanup;
    nParents = doltliteCommitParentCount(&c);

    if( nParents<=1 ){
      if( nReplay >= nAllocReplay ){
        int nNew = nAllocReplay ? nAllocReplay*2 : 16;
        ProllyHash *tmp = sqlite3_realloc(aReplay, nNew*(int)sizeof(ProllyHash));
        if( !tmp ){ doltliteCommitClear(&c); rc = SQLITE_NOMEM; goto cleanup; }
        aReplay = tmp;
        nAllocReplay = nNew;
      }
      aReplay[nReplay++] = cur;
    }

    for( j=0; j<nParents; j++ ){
      const ProllyHash *pp = doltliteCommitParentHash(&c, j);
      if( !pp || prollyHashIsEmpty(pp) ) continue;
      if( prollyHashSetContains(&upstreamAncestors, pp) ) continue;
      if( prollyHashSetContains(&visited, pp) ) continue;
      if( qTail >= qAlloc ){
        int nNew = qAlloc * 2;
        ProllyHash *tmp = sqlite3_realloc(queue, nNew*(int)sizeof(ProllyHash));
        if( !tmp ){ doltliteCommitClear(&c); rc = SQLITE_NOMEM; goto cleanup; }
        queue = tmp;
        qAlloc = nNew;
      }
      queue[qTail++] = *pp;
    }
    doltliteCommitClear(&c);
  }

  rc = rebaseOrderReplayCommits(db, pHeadHash, &upstreamAncestors,
                                aReplay, nReplay);
  if( rc!=SQLITE_OK ) goto cleanup;

  *paReplay = aReplay;
  *pnReplay = nReplay;
  aReplay = 0;
  rc = SQLITE_OK;

cleanup:
  sqlite3_free(queue);
  sqlite3_free(aReplay);
  if( upstreamInit ) prollyHashSetFree(&upstreamAncestors);
  if( visitedInit ) prollyHashSetFree(&visited);
  return rc;
}

static int rebaseRejectAttachedBranch(
  sqlite3_context *context,
  sqlite3 *db,
  const char *zBranch
){
  if( zBranch && zBranch[0] && doltliteStoreSiblingBranch(db, zBranch, 1) ){
    char *zErr = sqlite3_mprintf(
        "branch '%s' is attached in this connection", zBranch);
    sqlite3_result_error(context, zErr ? zErr : "branch is attached", -1);
    sqlite3_free(zErr);
    return 1;
  }
  return 0;
}

static int rebaseSwitchToWorkingBranch(sqlite3 *db, const char *zBranch){
  ChunkStore *cs = doltliteGetChunkStore(db);
  DoltliteCommit c;
  ProllyHash headHash;
  ProllyHash emptyHash;
  int rc;

  if( !cs || !zBranch || !zBranch[0] ) return SQLITE_ERROR;
  if( doltliteStoreSiblingBranch(db, zBranch, 1) ) return SQLITE_LOCKED;
  rc = chunkStoreFindBranch(cs, zBranch, &headHash);
  if( rc!=SQLITE_OK ) return rc;
  memset(&c, 0, sizeof(c));
  rc = doltliteLoadCommit(db, &headHash, &c);
  if( rc!=SQLITE_OK ) return rc;
  rc = doltliteSetSessionBranch(db, zBranch);
  if( rc==SQLITE_OK ) doltliteSetSessionHead(db, &headHash);
  if( rc==SQLITE_OK ) rc = doltliteSetSessionStaged(db, &c.catalogHash);
  if( rc==SQLITE_OK ) rc = doltliteSwitchCatalog(db, &c.catalogHash);
  if( rc==SQLITE_OK ) rc = doltliteClearSessionMergeState(db);
  memset(&emptyHash, 0, sizeof(emptyHash));
  if( rc==SQLITE_OK ){
    rc = doltliteSetSessionConstraintViolationsCatalog(db, &emptyHash);
  }
  if( rc==SQLITE_OK ) rc = doltliteLoadWorkingSet(db, zBranch);
  doltliteCommitClear(&c);
  return rc;
}

static int doltliteRebaseLinearReplay(
  sqlite3 *db,
  sqlite3_context *context,
  const char *zUpstream,
  int keepEmpty,
  char **pzFinalMessage,
  int *pbPaused
){
  ChunkStore *cs;
  int sealTopLevel;
  ProllyHash upstreamHash, headHash;
  ProllyHash lockedHead;
  ProllyHash curHead, curCat;
  ProllyHash origCat;
  ProllyHash *aReplay = 0;
  int nReplay = 0;
  DoltliteCommit upstreamCommit;
  DoltliteCommit origCommit;
  DoltliteCommit finalCommit;
  RebaseCreateRefsCtx createCtx;
  RebaseAbortRefsCtx abortCtx;
  RebaseFinalizeRefsCtx refsCtx;
  char *zOrig = 0;
  char *zWorking = 0;
  int workingCreated = 0;
  int workingExists = 0;
  int finalized = 0;
  int recoveryRc = SQLITE_OK;
  int restoreRc;
  int graphLocked = 0;
  int rc;
  int i;
  int dirty = 0;
  char *zFailedMsg = 0;
  char *zApplyErr = 0;
  int bConflict = 0;
  int bViolation = 0;
  DoltliteTxnState savedCaller;
  int haveSavedCaller = 0;
  void *pSavedBaseline = 0;
  assert( db!=0 && context!=0 && zUpstream!=0 && pzFinalMessage!=0 );
  assert( pbPaused!=0 );
  cs = doltliteGetChunkStore(db);
  sealTopLevel = db->pSavepoint!=0 && db->nSavepoint==0;

  *pzFinalMessage = 0;
  *pbPaused = 0;
  memset(&savedCaller, 0, sizeof(savedCaller));
  memset(&upstreamCommit, 0, sizeof(upstreamCommit));
  memset(&origCommit, 0, sizeof(origCommit));
  memset(&finalCommit, 0, sizeof(finalCommit));
  memset(&curHead, 0, sizeof(curHead));
  memset(&curCat, 0, sizeof(curCat));
  memset(&origCat, 0, sizeof(origCat));
  memset(&lockedHead, 0, sizeof(lockedHead));

  {
    u8 curIsRebasing = 0;
    doltliteGetSessionRebaseState(db, &curIsRebasing, 0, 0, 0, 0);
    if( curIsRebasing ){
      sqlite3_result_error(context,
        "rebase already in progress; use --continue or --abort", -1);
      return SQLITE_ERROR;
    }
    if( doltliteSessionHasConstraintViolations(db) ){
      sqlite3_result_error(context,
        "cannot rebase with unresolved constraint violations", -1);
      return SQLITE_ERROR;
    }
  }

  rc = doltliteHasUncommittedChanges(db, &dirty);
  if( rc!=SQLITE_OK ){
    sqlite3_result_error_code(context, rc);
    if( sealTopLevel ) (void)doltliteVcSealTopLevelSavepointTxn(db);
    return rc;
  }
  if( dirty ){
    sqlite3_result_error(context,
      "cannot start a rebase with uncommitted changes", -1);
    if( sealTopLevel ) (void)doltliteVcSealTopLevelSavepointTxn(db);
    return SQLITE_ERROR;
  }

  zOrig = sqlite3_mprintf("%s", doltliteGetSessionBranch(db));
  zWorking = rebaseBuildWorkingBranchName(zOrig);
  if( !zOrig || !zWorking ){
    sqlite3_free(zOrig);
    sqlite3_free(zWorking);
    sqlite3_result_error_code(context, SQLITE_NOMEM);
    if( sealTopLevel ) (void)doltliteVcSealTopLevelSavepointTxn(db);
    return SQLITE_NOMEM;
  }
  if( strlen(zOrig)>=WS_REBASE_BRANCH_LEN ){
    sqlite3_result_error(context,
      "cannot start rebase: current branch name exceeds "
      "the 63-byte persisted-state limit", -1);
    sqlite3_free(zOrig);
    sqlite3_free(zWorking);
    if( sealTopLevel ) (void)doltliteVcSealTopLevelSavepointTxn(db);
    return SQLITE_ERROR;
  }
  if( rebaseRejectAttachedBranch(context, db, zWorking) ){
    sqlite3_free(zOrig);
    sqlite3_free(zWorking);
    if( sealTopLevel ) (void)doltliteVcSealTopLevelSavepointTxn(db);
    return SQLITE_ERROR;
  }

  rc = doltliteResolveRef(db, zUpstream, &upstreamHash);
  if( rc!=SQLITE_OK ){
    char *zErr = sqlite3_mprintf("branch not found: %s", zUpstream);
    doltliteLookupResultError(context, rc, zErr ? zErr : "branch not found");
    sqlite3_free(zErr);
    sqlite3_free(zOrig);
    sqlite3_free(zWorking);
    if( sealTopLevel ) (void)doltliteVcSealTopLevelSavepointTxn(db);
    return doltliteLookupRcIsStoreError(rc) ? rc : SQLITE_ERROR;
  }

  doltliteGetSessionHead(db, &headHash);
  if( prollyHashIsEmpty(&headHash) ){
    sqlite3_result_error(context, "no commits on current branch", -1);
    sqlite3_free(zOrig);
    sqlite3_free(zWorking);
    if( sealTopLevel ) (void)doltliteVcSealTopLevelSavepointTxn(db);
    return SQLITE_ERROR;
  }

  rc = doltliteRebaseCollectReplaySet(db, &headHash, &upstreamHash,
                                      &aReplay, &nReplay);
  if( rc!=SQLITE_OK ){
    sqlite3_free(zOrig);
    sqlite3_free(zWorking);
    sqlite3_result_error_code(context, rc);
    if( sealTopLevel ) (void)doltliteVcSealTopLevelSavepointTxn(db);
    return rc;
  }
  if( nReplay==0 ){
    sqlite3_free(aReplay);
    sqlite3_free(zOrig);
    sqlite3_free(zWorking);
    sqlite3_result_error(context, "didn't identify any commits!", -1);
    if( sealTopLevel ) (void)doltliteVcSealTopLevelSavepointTxn(db);
    return SQLITE_ERROR;
  }

  rc = doltliteLoadCommit(db, &headHash, &origCommit);
  if( rc!=SQLITE_OK ) goto rollback;
  origCat = origCommit.catalogHash;
  rc = doltliteLoadCommit(db, &upstreamHash, &upstreamCommit);
  if( rc!=SQLITE_OK ) goto rollback;

  rc = chunkStoreLockAndRefresh(cs);
  if( rc!=SQLITE_OK ) goto rollback;
  graphLocked = 1;
  rc = chunkStoreForceRefresh(cs);
  if( rc!=SQLITE_OK ) goto rollback;
  rc = chunkStoreFindBranch(cs, zOrig, &lockedHead);
  if( rc!=SQLITE_OK ) goto rollback;
  if( prollyHashCompare(&lockedHead, &headHash)!=0 ){
    rc = SQLITE_BUSY;
    goto rollback;
  }
  rc = doltliteConfirmBranchWorkingCatalog(db, zOrig, &origCat, &headHash);
  if( rc!=SQLITE_OK ) goto rollback;

  memset(&createCtx, 0, sizeof(createCtx));
  createCtx.zWorkingBranch = zWorking;
  createCtx.pHead = &upstreamHash;
  createCtx.pCatalog = &upstreamCommit.catalogHash;
  createCtx.zOrigBranch = zOrig;
  createCtx.zReturnBranch = zOrig;
  createCtx.pOrigHead = &headHash;
  createCtx.pOrigCatalog = &origCat;
  createCtx.flags = WS_REBASE_FLAG_ACTIVE;
  {
    ProllyHash probe;
    rc = chunkStoreFindBranch(cs, zWorking, &probe);
    if( rc==SQLITE_OK ){
      workingExists = 1;
      rc = SQLITE_BUSY;
      goto rollback;
    }
    if( rc!=SQLITE_NOTFOUND ) goto rollback;
  }
  {
    DoltliteBranchExpectation expected;
    expected.zBranch = zWorking;
    expected.pTip = 0;
    rc = doltliteMutateRefsExpected(
        db, &expected, 1, rebaseCreateWorkingBranchRefs, &createCtx);
  }
  if( rc==SQLITE_OK ) workingCreated = 1;
  doltliteCommitClear(&upstreamCommit);
  memset(&upstreamCommit, 0, sizeof(upstreamCommit));
  if( rc!=SQLITE_OK ) goto rollback;

  if( !db->autoCommit ){
    rc = doltliteEnsureWriteTxnAndSavepoints(db);
    if( rc==SQLITE_OK ) rc = doltliteSaveTxnState(db, &savedCaller);
    if( rc==SQLITE_OK ){
      haveSavedCaller = 1;
      pSavedBaseline = doltliteSaveRollbackBaseline(db);
      if( !pSavedBaseline ) rc = SQLITE_NOMEM;
    }
    if( rc!=SQLITE_OK ) goto rollback;
  }

  rc = rebaseSwitchToWorkingBranch(db, zWorking);
  if( rc!=SQLITE_OK ) goto rollback;

  for(i=0; i<nReplay; i++){
    DoltliteCommit replayCommit, parentCommit, curHeadCommit;
    ProllyHash curHead;
    int nConflicts = 0;
    int nViolations = 0;
    char hexBuf[PROLLY_HASH_SIZE*2+1];

    memset(&replayCommit, 0, sizeof(replayCommit));
    memset(&parentCommit, 0, sizeof(parentCommit));
    memset(&curHeadCommit, 0, sizeof(curHeadCommit));

    rc = doltliteLoadCommit(db, &aReplay[i], &replayCommit);
    if( rc!=SQLITE_OK ) goto rollback;

    sqlite3_free(zFailedMsg);
    zFailedMsg = sqlite3_mprintf("%.200s",
        replayCommit.zMessage ? replayCommit.zMessage : "");

    if( doltliteCommitParentCount(&replayCommit)==0 ){
      doltliteCommitClear(&replayCommit);
      rc = SQLITE_ERROR;
      goto rollback;
    }
    rc = doltliteLoadFirstParentCommit(db, &replayCommit, &parentCommit);
    if( rc!=SQLITE_OK ){
      doltliteCommitClear(&replayCommit);
      goto rollback;
    }

    doltliteGetSessionHead(db, &curHead);
    rc = doltliteLoadCommit(db, &curHead, &curHeadCommit);
    if( rc!=SQLITE_OK ){
      doltliteCommitClear(&replayCommit);
      doltliteCommitClear(&parentCommit);
      goto rollback;
    }

    rc = applyMergedCatalogAndCommitNoSeal(db, context,
        &parentCommit.catalogHash,
        &curHeadCommit.catalogHash,
        &replayCommit.catalogHash,
        &curHead, 0,
        replayCommit.zMessage ? replayCommit.zMessage : "",
        0, 0, 0, keepEmpty ? 0 : 1, &aReplay[i],
        &nConflicts, &nViolations, &zApplyErr, hexBuf);

    doltliteCommitClear(&replayCommit);
    doltliteCommitClear(&parentCommit);
    doltliteCommitClear(&curHeadCommit);

    if( rc==SQLITE_DONE ){
      sqlite3_free(zApplyErr);
      zApplyErr = 0;
      continue;
    }
    if( rc!=SQLITE_OK ) goto rollback;
    /* Inside BEGIN conflicts and violations pause for resolution, as in
    ** Dolt; autocommit and a nested savepoint abort. */
    if( nViolations>0 && doltliteVcTxnMode(db)!=DOLTLITE_VC_TXN_PLAIN ){
      bViolation = 1;
      rc = SQLITE_ERROR;
      goto rollback;
    }
    if( nConflicts>0 || nViolations>0 ){
      if( doltliteVcTxnMode(db)==DOLTLITE_VC_TXN_PLAIN ){
        int pauseRc = rebasePauseLinearConflict(
            db, context, cs, aReplay, i, nReplay,
            &origCat, &headHash, zOrig, zFailedMsg, keepEmpty, &graphLocked);
        if( pauseRc==SQLITE_OK ){
          *pbPaused = 1;
          if( haveSavedCaller ) doltliteTxnStateClear(&savedCaller);
          sqlite3_free(pSavedBaseline);
          doltliteCommitClear(&upstreamCommit);
          doltliteCommitClear(&finalCommit);
          doltliteCommitClear(&origCommit);
          sqlite3_free(aReplay);
          sqlite3_free(zFailedMsg);
          sqlite3_free(zApplyErr);
          sqlite3_free(zOrig);
          sqlite3_free(zWorking);
          return SQLITE_ERROR;
        }
      }
      bConflict = 1;
      rc = SQLITE_ERROR;
      goto rollback;
    }
  }

  doltliteGetSessionHead(db, &curHead);
  rc = doltliteLoadCommit(db, &curHead, &finalCommit);
  if( rc!=SQLITE_OK ) goto rollback;
  curCat = finalCommit.catalogHash;
  doltliteCommitClear(&finalCommit);
  memset(&finalCommit, 0, sizeof(finalCommit));

  memset(&refsCtx, 0, sizeof(refsCtx));
  refsCtx.zOrigBranch = zOrig;
  refsCtx.zWorkingBranch = zWorking;
  refsCtx.pExpectedOrigHead = &headHash;
  refsCtx.pExpectedOrigCat = &origCat;
  refsCtx.pCurHead = &curHead;
  refsCtx.pCurCat = &curCat;
  {
    DoltliteBranchExpectation expected[2];
    expected[0].zBranch = zOrig;
    expected[0].pTip = &headHash;
    expected[1].zBranch = zWorking;
    expected[1].pTip = &curHead;
    doltliteTestCrashFinalize("rebase");
    rc = doltliteMutateRefsExpected(
        db, expected, 2, rebaseFinalizeLinearRefs, &refsCtx);
  }
  if( rc!=SQLITE_OK ) goto rollback;
  workingCreated = 0;
  finalized = 1;

  rc = rebaseRestoreBranchState(db, zOrig);
  if( rc!=SQLITE_OK ) goto rollback;

  chunkStoreUnlock(cs);
  graphLocked = 0;
  if( haveSavedCaller ){
    doltliteTxnStateClear(&savedCaller);
    haveSavedCaller = 0;
  }
  sqlite3_free(pSavedBaseline);
  pSavedBaseline = 0;
  doltliteCommitClear(&origCommit);
  sqlite3_free(aReplay);
  sqlite3_free(zFailedMsg);
  sqlite3_free(zApplyErr);
  rc = doltliteVcSealEnclosingTxn(db);
  if( rc!=SQLITE_OK ){
    doltliteVcResultSealError(context, db, rc);
    sqlite3_free(zOrig);
    sqlite3_free(zWorking);
    return rc;
  }
  *pzFinalMessage = sqlite3_mprintf(
    "Successfully rebased and updated refs/heads/%s",
    zOrig);
  sqlite3_free(zOrig);
  sqlite3_free(zWorking);
  return SQLITE_OK;

rollback:
  doltliteCommitClear(&upstreamCommit);
  doltliteCommitClear(&finalCommit);
  if( workingCreated ){
    memset(&abortCtx, 0, sizeof(abortCtx));
    abortCtx.zOrigBranch = zOrig;
    abortCtx.zWorkingBranch = zWorking;
    recoveryRc = doltliteMutateRefs(db, rebaseAbortLinearRefs, &abortCtx);
  }
  doltliteCommitClear(&origCommit);
  if( !finalized && haveSavedCaller && !db->autoCommit ){
    savedCaller.refsHash = cs->refs.refsHash;
    restoreRc = doltliteRestoreTxnState(db, &savedCaller);
    doltliteTxnStateClear(&savedCaller);
    haveSavedCaller = 0;
    if( pSavedBaseline ){
      if( restoreRc==SQLITE_OK ){
        doltliteRestoreRollbackBaseline(db, pSavedBaseline);
      }else{
        sqlite3_free(pSavedBaseline);
      }
      pSavedBaseline = 0;
    }
  }else{
    if( haveSavedCaller ){
      doltliteTxnStateClear(&savedCaller);
      haveSavedCaller = 0;
    }
    sqlite3_free(pSavedBaseline);
    pSavedBaseline = 0;
    restoreRc = rebaseRestoreBranchState(db, zOrig);
  }
  if( graphLocked ) chunkStoreUnlock(cs);
  sqlite3_free(aReplay);
  {
    char *zErr;
    if( recoveryRc!=SQLITE_OK ){
      zErr = sqlite3_mprintf(
          "rebase cleanup failed; resolve the error and retry dolt_rebase('--abort')");
      rc = recoveryRc;
    }else if( restoreRc!=SQLITE_OK ){
      zErr = sqlite3_mprintf(finalized ?
          "rebase completed but restoring the session failed" :
          "rebase recovery failed; pre-rebase state may not have been fully restored");
      rc = restoreRc;
    }else if( workingExists ){
      zErr = rebaseWorkingBranchExistsMsg(db, zWorking);
    }else if( finalized ){
      zErr = sqlite3_mprintf("rebase completed; session restoration encountered an error");
    }else if( !workingCreated ){
      zErr = sqlite3_mprintf("could not start rebase");
    }else if( zApplyErr ){
      zErr = zApplyErr;
      zApplyErr = 0;
    }else if( bConflict && zFailedMsg && zFailedMsg[0] ){
      zErr = sqlite3_mprintf(
          "conflict rebasing \"%s\"; rebase aborted, branch restored to pre-rebase state",
          zFailedMsg);
    }else if( bViolation && zFailedMsg && zFailedMsg[0] ){
      zErr = sqlite3_mprintf(
          "constraint violations rebasing \"%s\"; rebase aborted, "
          "branch restored to pre-rebase state",
          zFailedMsg);
    }else if( zFailedMsg && zFailedMsg[0] ){
      zErr = sqlite3_mprintf(
          "error rebasing \"%s\"; rebase aborted, branch restored to pre-rebase state",
          zFailedMsg);
    }else{
      zErr = sqlite3_mprintf(
          "rebase aborted, branch restored to pre-rebase state");
    }
    if( zErr ){
      doltliteVcResultErrorCode(context, db, zErr, rc);
      sqlite3_free(zErr);
    }else{
      sqlite3_result_error_code(context, rc);
    }
  }
  sqlite3_free(zFailedMsg);
  sqlite3_free(zApplyErr);
  sqlite3_free(zOrig);
  sqlite3_free(zWorking);
  if( sealTopLevel ) (void)doltliteVcSealTopLevelSavepointTxn(db);
  return SQLITE_ERROR;
}

typedef struct RebasePlanRow RebasePlanRow;
struct RebasePlanRow {
  double order;
  char *zAction;
  ProllyHash commitHash;
  char *zCommitMessage;
};

enum DoltliteRebaseSchemaState {
  DOLTLITE_REBASE_SCHEMA_ABSENT = 0,
  DOLTLITE_REBASE_SCHEMA_OK = 1,
  DOLTLITE_REBASE_SCHEMA_BAD = 2
};

static int doltliteRebaseSchemaState(sqlite3 *db, int *pState){
  sqlite3_stmt *pStmt = 0;
  int rc;
  int nCol = 0;

  *pState = DOLTLITE_REBASE_SCHEMA_ABSENT;
  rc = sqlite3_prepare_v2(db, "PRAGMA main.table_info(\"dolt_rebase\")",
                          -1, &pStmt, 0);
  if( rc!=SQLITE_OK ) return rc;

  while( (rc = sqlite3_step(pStmt))==SQLITE_ROW ){
    const char *zName = (const char*)sqlite3_column_text(pStmt, 1);
    const char *zType = (const char*)sqlite3_column_text(pStmt, 2);
    int notNull = sqlite3_column_int(pStmt, 3);
    int pkPos = sqlite3_column_int(pStmt, 5);
    char aff;
    if( !zName ) goto bad;
    aff = sqlite3AffinityType(zType ? zType : "", 0);
    if( nCol==0 ){
      if( sqlite3_stricmp(zName, "rebase_order")!=0 ) goto bad;
      if( aff!=SQLITE_AFF_REAL && aff!=SQLITE_AFF_NUMERIC ) goto bad;
      if( !notNull ) goto bad;
      if( pkPos!=1 ) goto bad;
    }else if( nCol==1 ){
      if( sqlite3_stricmp(zName, "action")!=0 ) goto bad;
      if( aff!=SQLITE_AFF_TEXT ) goto bad;
      if( pkPos!=0 ) goto bad;
    }else if( nCol==2 ){
      if( sqlite3_stricmp(zName, "commit_hash")!=0 ) goto bad;
      if( aff!=SQLITE_AFF_TEXT ) goto bad;
      if( pkPos!=0 ) goto bad;
    }else if( nCol==3 ){
      if( sqlite3_stricmp(zName, "commit_message")!=0 ) goto bad;
      if( aff!=SQLITE_AFF_TEXT ) goto bad;
      if( pkPos!=0 ) goto bad;
    }else{
      goto bad;
    }
    nCol++;
  }
  if( rc!=SQLITE_DONE ){
    sqlite3_finalize(pStmt);
    return rc;
  }
  sqlite3_finalize(pStmt);

  if( nCol==0 ){
    *pState = DOLTLITE_REBASE_SCHEMA_ABSENT;
  }else if( nCol==4 ){
    *pState = DOLTLITE_REBASE_SCHEMA_OK;
  }else{
    *pState = DOLTLITE_REBASE_SCHEMA_BAD;
  }
  return SQLITE_OK;

bad:
  *pState = DOLTLITE_REBASE_SCHEMA_BAD;
  sqlite3_finalize(pStmt);
  return SQLITE_OK;
}

static int doltliteValidateRebasePlanTable(sqlite3 *db, char **pzErr){
  int rc;
  int state;
  if( pzErr ) *pzErr = 0;
  rc = doltliteRebaseSchemaState(db, &state);
  if( rc!=SQLITE_OK ) return rc;
  if( state==DOLTLITE_REBASE_SCHEMA_OK ) return SQLITE_OK;
  if( state==DOLTLITE_REBASE_SCHEMA_ABSENT ){
    if( pzErr ) *pzErr = sqlite3_mprintf("no rebase in progress");
    return SQLITE_NOTFOUND;
  }
  if( pzErr ){
    *pzErr = sqlite3_mprintf(
      "dolt_rebase has an unexpected schema; expected: "
      "CREATE TABLE dolt_rebase("
      "rebase_order REAL PRIMARY KEY, "
      "action TEXT, "
      "commit_hash TEXT, "
      "commit_message TEXT NOT NULL)");
  }
  return SQLITE_CONSTRAINT;
}

static void rebaseFreePlan(RebasePlanRow *aPlan, int nPlan){
  int i;
  for(i=0; i<nPlan; i++){
    sqlite3_free(aPlan[i].zAction);
    sqlite3_free(aPlan[i].zCommitMessage);
  }
  sqlite3_free(aPlan);
}

static int rebaseReadPlan(sqlite3 *db, RebasePlanRow **paPlan, int *pnPlan){
  sqlite3_stmt *pStmt = 0;
  RebasePlanRow *aPlan = 0;
  int nPlan = 0, nAlloc = 0;
  int rc;
  char *zErr = 0;

  *paPlan = 0;
  *pnPlan = 0;

  rc = doltliteValidateRebasePlanTable(db, &zErr);
  if( rc!=SQLITE_OK ){
    sqlite3_free(zErr);
    return rc;
  }

  rc = sqlite3_prepare_v2(db,
    "SELECT rebase_order, action, commit_hash, commit_message "
    "FROM main.dolt_rebase ORDER BY rebase_order", -1, &pStmt, 0);
  if( rc!=SQLITE_OK ) return rc;

  while( (rc = sqlite3_step(pStmt))==SQLITE_ROW ){
    RebasePlanRow *r;
    const char *zHex;
    int orderType;
    double orderVal;

    orderType = sqlite3_column_type(pStmt, 0);
    if( orderType!=SQLITE_INTEGER && orderType!=SQLITE_FLOAT ){
      rc = SQLITE_CONSTRAINT_DATATYPE;
      goto fail;
    }
    orderVal = sqlite3_column_double(pStmt, 0);
    if( sqlite3IsNaN(orderVal) ){
      rc = SQLITE_CONSTRAINT_DATATYPE;
      goto fail;
    }
    if( sqlite3_column_type(pStmt, 3)==SQLITE_NULL ){
      rc = SQLITE_CONSTRAINT_NOTNULL;
      goto fail;
    }
    if( nPlan >= nAlloc ){
      int nNew = nAlloc ? nAlloc*2 : 16;
      RebasePlanRow *tmp = sqlite3_realloc(aPlan, nNew*(int)sizeof(RebasePlanRow));
      if( !tmp ){ rc = SQLITE_NOMEM; goto fail; }
      aPlan = tmp;
      nAlloc = nNew;
    }
    r = &aPlan[nPlan];
    memset(r, 0, sizeof(*r));
    r->order = orderVal;
    r->zAction = sqlite3_mprintf("%s",
        (const char*)sqlite3_column_text(pStmt, 1));
    zHex = (const char*)sqlite3_column_text(pStmt, 2);
    if( !zHex || doltliteHexToHash(zHex, &r->commitHash)!=SQLITE_OK ){
      rc = SQLITE_CORRUPT;
      sqlite3_free(r->zAction);
      goto fail;
    }
    r->zCommitMessage = sqlite3_mprintf("%s",
        (const char*)sqlite3_column_text(pStmt, 3));
    if( !r->zAction || !r->zCommitMessage ){
      rc = SQLITE_NOMEM;
      sqlite3_free(r->zAction);
      sqlite3_free(r->zCommitMessage);
      goto fail;
    }
    nPlan++;
    if( sqlite3FaultSim(951) ){
      rc = SQLITE_IOERR;
      break;
    }
  }
  if( rc!=SQLITE_DONE ) goto fail;
  sqlite3_finalize(pStmt);

  *paPlan = aPlan;
  *pnPlan = nPlan;
  return SQLITE_OK;

fail:
  sqlite3_finalize(pStmt);
  rebaseFreePlan(aPlan, nPlan);
  return rc;
}

static char *rebaseBuildWorkingBranchName(const char *zOrigBranch){
  if( !zOrigBranch ) return 0;
  return sqlite3_mprintf("dolt_rebase_%s", zOrigBranch);
}

static int rebaseRestoreBranchState(sqlite3 *db, const char *zBranch){
  ChunkStore *cs = doltliteGetChunkStore(db);
  ProllyHash headHash;
  ProllyHash workingCat;
  ProllyHash emptyHash;
  DoltliteCommit headCommit;
  int rc;

  if( !cs || !zBranch || !zBranch[0] ) return SQLITE_ERROR;
  if( doltliteStoreSiblingBranch(db, zBranch, 1) ) return SQLITE_LOCKED;
  if( sqlite3FaultSim(952) ) return SQLITE_IOERR;
  rc = chunkStoreFindBranch(cs, zBranch, &headHash);
  if( rc!=SQLITE_OK ) return rc;
  rc = doltliteLoadCommit(db, &headHash, &headCommit);
  if( rc!=SQLITE_OK ) return rc;
  rc = doltliteResolveBranchEffectiveCatalog(
      cs, zBranch, &headHash, &headCommit.catalogHash, &workingCat);
  if( rc==SQLITE_OK ) rc = doltliteSwitchCatalog(db, &workingCat);
  if( rc!=SQLITE_OK ){
    doltliteCommitClear(&headCommit);
    return rc;
  }
  rc = doltliteSetSessionBranch(db, zBranch);
  if( rc!=SQLITE_OK ){
    doltliteCommitClear(&headCommit);
    return rc;
  }
  doltliteSetSessionHead(db, &headHash);
  rc = doltliteSetSessionStaged(db, &headCommit.catalogHash);
  if( rc==SQLITE_OK ) rc = doltliteClearSessionMergeState(db);
  memset(&emptyHash, 0, sizeof(emptyHash));
  if( rc==SQLITE_OK ){
    rc = doltliteSetSessionConstraintViolationsCatalog(db, &emptyHash);
  }
  if( rc==SQLITE_OK ) rc = doltliteLoadWorkingSet(db, zBranch);
  if( rc==SQLITE_OK && !doltliteSessionHasUnresolvedConflicts(db)
   && prollyHashCompare(&workingCat, &headCommit.catalogHash)==0 ){
    doltliteAdoptRollbackBaseline(db, &headCommit.catalogHash);
  }
  doltliteCommitClear(&headCommit);
  return rc;
}

static int rebaseExecPlanDdl(sqlite3 *db, const char *zSql){
  int bWas = (db->mDbFlags & DBFLAG_RebasePlan)!=0;
  int rc;
  db->mDbFlags |= DBFLAG_RebasePlan;
  rc = sqlite3_exec(db, zSql, 0, 0, 0);
  if( !bWas ) db->mDbFlags &= ~DBFLAG_RebasePlan;
  return rc;
}

static int rebaseWritePlanRows(
  sqlite3 *db,
  const RebasePlanRow *aPlan,
  int nPlan
){
  sqlite3_stmt *pStmt = 0;
  int rc;
  int i;

  rc = rebaseExecPlanDdl(db,
    "DROP TABLE IF EXISTS main.dolt_rebase;"
    "CREATE TABLE main.dolt_rebase("
    "  rebase_order REAL PRIMARY KEY CHECK(typeof(rebase_order) IN ('integer','real')),"
    "  action TEXT NOT NULL CHECK(action IN ('pick','reword','squash','fixup','drop','edit')),"
    "  commit_hash TEXT NOT NULL CHECK(dolt_rebase_commit_check(commit_hash)),"
    "  commit_message TEXT NOT NULL"
    ")");
  if( rc!=SQLITE_OK || nPlan<=0 ) return rc;

  rc = sqlite3_prepare_v2(
      db, "INSERT INTO main.dolt_rebase VALUES (?1, ?2, ?3, ?4)", -1, &pStmt, 0);
  if( rc!=SQLITE_OK ) return rc;

  for(i=0; i<nPlan; i++){
    char zHex[PROLLY_HASH_SIZE*2+1];
    const char *zAction = aPlan[i].zAction ? aPlan[i].zAction : "pick";
    const char *zMsg = aPlan[i].zCommitMessage ? aPlan[i].zCommitMessage : "";
    sqlite3_reset(pStmt);
    sqlite3_clear_bindings(pStmt);
    doltliteHashToHex(&aPlan[i].commitHash, zHex);
    rc = sqlite3_bind_double(pStmt, 1, aPlan[i].order);
    if( rc==SQLITE_OK ){
      rc = sqlite3_bind_text(pStmt, 2, zAction, -1, SQLITE_TRANSIENT);
    }
    if( rc==SQLITE_OK ){
      rc = sqlite3_bind_text(pStmt, 3, zHex, -1, SQLITE_TRANSIENT);
    }
    if( rc==SQLITE_OK ){
      rc = sqlite3_bind_text(pStmt, 4, zMsg, -1, SQLITE_TRANSIENT);
    }
    if( rc!=SQLITE_OK ) break;
    rc = sqlite3_step(pStmt);
    if( rc!=SQLITE_DONE ){
      if( rc==SQLITE_OK || rc==SQLITE_ROW ) rc = SQLITE_ERROR;
      break;
    }
    rc = SQLITE_OK;
  }
  {
    int rc2 = sqlite3_finalize(pStmt);
    if( rc==SQLITE_OK ) rc = rc2;
  }
  return rc;
}


/* CAS reject must not delete the plan or working branch; --abort still
** needs them, matching Dolt. Reset the working branch back to its
** pre-replay tip so a later --continue does not double-replay steps, and
** preserve WS_REBASE_FLAG_EDIT so an edit pause keeps its anchor. */
static int rebaseRestoreInProgress(
  sqlite3 *db,
  const char *zWorkingBranch,
  const ProllyHash *pPreReplayHead,
  const ProllyHash *pPreReplayCat,
  const RebasePlanRow *aPlan,
  int nPlan,
  const ProllyHash *pPreRebaseCat,
  const ProllyHash *pExpectedOrigHead,
  const char *zOrigBranch,
  const char *zReturnBranch,
  int keepEmpty,
  int wasEdit,
  const ProllyHash *pEditCommit
){
  int rc = SQLITE_OK;
  if( zWorkingBranch && zWorkingBranch[0]
   && pPreReplayHead && !prollyHashIsEmpty(pPreReplayHead)
   && pPreReplayCat && !prollyHashIsEmpty(pPreReplayCat) ){
    RebaseResetWorkingCtx resetCtx;
    memset(&resetCtx, 0, sizeof(resetCtx));
    resetCtx.zWorkingBranch = zWorkingBranch;
    resetCtx.pHead = pPreReplayHead;
    resetCtx.pCatalog = pPreReplayCat;
    rc = doltliteMutateRefs(db, rebaseResetWorkingBranchRefs, &resetCtx);
    if( rc==SQLITE_OK ){
      rc = rebaseSwitchToWorkingBranch(db, zWorkingBranch);
    }
    if( rc!=SQLITE_OK ) return rc;
  }
  rc = rebaseWritePlanRows(db, aPlan, nPlan);
  if( rc==SQLITE_OK ){
    /* Persist overlays metadata on the return branch and keeps its catalog. */
    u8 flags = (u8)(WS_REBASE_FLAG_ACTIVE | WS_REBASE_FLAG_META_MIRROR
                    | (keepEmpty ? WS_REBASE_FLAG_EMPTY_KEEP : 0)
                    | (wasEdit ? WS_REBASE_FLAG_EDIT : 0));
    rc = doltliteSetSessionRebaseState(db, flags, pPreRebaseCat, pExpectedOrigHead,
                                       zOrigBranch, zReturnBranch);
    if( rc==SQLITE_OK && wasEdit && pEditCommit
     && !prollyHashIsEmpty(pEditCommit) ){
      doltliteSetSessionRebaseEditCommit(db, pEditCommit);
    }
  }
  if( rc==SQLITE_OK ) rc = doltlitePersistWorkingSet(db);
  if( rc==SQLITE_OK ) rc = doltliteVcSealBranchStyleTxn(db);
  if( rc==SQLITE_OK ){
    sqlite3ExpirePreparedStatements(db, 0);
    sqlite3ResetAllSchemasOfConnection(db);
  }
  return rc;
}

static int rebaseCreateAndPopulatePlanTable(
  sqlite3 *db,
  const ProllyHash *aReplay,
  int nReplay
){
  int rc;
  int i;

  rc = rebaseExecPlanDdl(db,
    "CREATE TABLE main.dolt_rebase("
    "  rebase_order REAL PRIMARY KEY CHECK(typeof(rebase_order) IN ('integer','real')),"
    "  action TEXT NOT NULL CHECK(action IN ('pick','reword','squash','fixup','drop','edit')),"
    "  commit_hash TEXT NOT NULL CHECK(dolt_rebase_commit_check(commit_hash)),"
    "  commit_message TEXT NOT NULL"
    ")");
  if( rc!=SQLITE_OK ) return rc;

  for(i=0; i<nReplay; i++){
    DoltliteCommit c;
    char zHex[PROLLY_HASH_SIZE*2+1];
    char zOrder[64];
    char *zSql;
    memset(&c, 0, sizeof(c));
    rc = doltliteLoadCommit(db, &aReplay[i], &c);
    if( rc!=SQLITE_OK ) break;
    doltliteHashToHex(&aReplay[i], zHex);
    sqlite3_snprintf(sizeof(zOrder), zOrder, "%!.17g", (double)(i + 1));
    zSql = sqlite3_mprintf(
      "INSERT INTO main.dolt_rebase VALUES (%s, 'pick', %Q, %Q)",
      zOrder,
      zHex,
      c.zMessage ? c.zMessage : ""
    );
    if( !zSql ){
      doltliteCommitClear(&c);
      return SQLITE_NOMEM;
    }
    rc = sqlite3_exec(db, zSql, 0, 0, 0);
    sqlite3_free(zSql);
    doltliteCommitClear(&c);
    if( rc!=SQLITE_OK ) break;
  }
  return rc;
}

/* BeginTrans pins the pre-pause catalog as the rollback snapshot. Pin the
** plan instead, and put the conflict hash back only on the live session,
** so ROLLBACK keeps the rebase and still drops the conflicts. ROLLBACK
** then discards chunks still staged in this transaction and saves a
** working set that names the pinned catalog, so those chunks have to be
** on disk before the pin. */
static int rebaseAnchorPauseBaseline(sqlite3 *db){
  ProllyHash savedConflicts;
  ProllyHash savedViolations;
  ProllyHash empty;
  ProllyHash cleanCat;
  ChunkStore *cs;
  int rc;
  int rc2;

  if( db->autoCommit ) return SQLITE_OK;
  memset(&savedConflicts, 0, sizeof(savedConflicts));
  memset(&savedViolations, 0, sizeof(savedViolations));
  memset(&empty, 0, sizeof(empty));
  memset(&cleanCat, 0, sizeof(cleanCat));
  rc = doltliteGetSessionConflictsCatalog(db, &savedConflicts);
  if( rc!=SQLITE_OK ) return rc;
  doltliteGetSessionConstraintViolationsCatalog(db, &savedViolations);
  rc = doltliteSetSessionConflictsCatalog(db, &empty);
  if( rc==SQLITE_OK ){
    rc = doltliteSetSessionConstraintViolationsCatalog(db, &empty);
  }
  if( rc!=SQLITE_OK ){
    if( !prollyHashIsEmpty(&savedConflicts) ){
      (void)doltliteSetSessionConflictsCatalog(db, &savedConflicts);
    }
    return rc;
  }
  rc = doltliteFlushCatalogToHash(db, &cleanCat);
  cs = doltliteGetChunkStore(db);
  if( rc==SQLITE_OK && !cs ) rc = SQLITE_ERROR;
  if( rc==SQLITE_OK ){
    rc = chunkStoreCommit(cs);
  }
  if( rc==SQLITE_OK ) doltliteAdoptRollbackBaseline(db, &cleanCat);
  if( !prollyHashIsEmpty(&savedConflicts) ){
    rc2 = doltliteSetSessionConflictsCatalog(db, &savedConflicts);
    if( rc==SQLITE_OK ) rc = rc2;
  }
  if( !prollyHashIsEmpty(&savedViolations) ){
    rc2 = doltliteSetSessionConstraintViolationsCatalog(db, &savedViolations);
    if( rc==SQLITE_OK ) rc = rc2;
  }
  return rc;
}

/* Data conflict inside BEGIN. Leave the working branch, plan, and
** conflict tables in place. META_MIRROR keeps a later save from copying
** the conflicted catalog onto the return branch. */
static int rebasePauseLinearConflict(
  sqlite3 *db,
  sqlite3_context *context,
  ChunkStore *cs,
  const ProllyHash *aReplay,
  int iConflict,
  int nReplay,
  const ProllyHash *pOrigCat,
  const ProllyHash *pOrigHead,
  const char *zOrig,
  const char *zMessage,
  int keepEmpty,
  int *pGraphLocked
){
  char zHex[PROLLY_HASH_SIZE*2+1];
  char *zReturn = 0;
  char *zErr = 0;
  u8 flags;
  int rc;

  if( !zOrig || !zOrig[0] || strlen(zOrig)>=WS_REBASE_BRANCH_LEN ){
    return SQLITE_TOOBIG;
  }
  zReturn = sqlite3_mprintf("%s",
      cs ? chunkStoreGetDefaultBranch(cs) : "");
  if( !zReturn ) return SQLITE_NOMEM;
  if( zReturn[0]==0 || strlen(zReturn)>=WS_REBASE_BRANCH_LEN ){
    sqlite3_free(zReturn);
    return SQLITE_TOOBIG;
  }

  rc = doltliteSetSessionPendingReplayCommit(db, 0);
  if( rc==SQLITE_OK ){
    rc = rebaseCreateAndPopulatePlanTable(
        db, aReplay + iConflict, nReplay - iConflict);
  }
  flags = (u8)(WS_REBASE_FLAG_ACTIVE | WS_REBASE_FLAG_PAUSED
               | WS_REBASE_FLAG_META_MIRROR
               | (keepEmpty ? WS_REBASE_FLAG_EMPTY_KEEP : 0));
  if( rc==SQLITE_OK ){
    rc = doltliteSetSessionRebaseState(
        db, flags, pOrigCat, pOrigHead, zOrig, zReturn);
  }
  if( rc==SQLITE_OK ) rc = rebaseAnchorPauseBaseline(db);
  if( rc!=SQLITE_OK ){
    (void)doltliteClearSessionRebaseState(db);
    sqlite3_free(zReturn);
    return rc;
  }

  if( pGraphLocked && *pGraphLocked && cs ){
    chunkStoreUnlock(cs);
    *pGraphLocked = 0;
  }

  doltliteHashToHex(&aReplay[iConflict], zHex);
  zErr = sqlite3_mprintf(
      "data conflict detected while rebasing commit %s (%s). \n\n"
      "Resolve the conflicts and remove them from the "
      "dolt_conflicts_<table> tables, "
      "then continue the rebase by calling dolt_rebase('--continue')",
      zHex, zMessage ? zMessage : "");
  sqlite3_free(zReturn);
  if( zErr ){
    sqlite3_result_error(context, zErr, -1);
    sqlite3_free(zErr);
  }else{
    sqlite3_result_error_nomem(context);
  }
  return SQLITE_OK;
}

/* Refresh now at lockDepth==1. A post-CreateAndStoreCommit ForceRefresh
** would drop the pending commit; CompareAndAdvance's reentrant refresh is
** a no-op. */
static int rebaseRefreshWorkingRefs(sqlite3 *db){
  ChunkStore *cs = doltliteGetChunkStore(db);
  if( !cs ) return SQLITE_ERROR;
  return chunkStoreForceRefresh(cs);
}

static int rebaseAdvanceWorkingBranch(
  sqlite3 *db,
  const ProllyHash *pExpectedHead,
  const ProllyHash *pNewHead,
  const ProllyHash *pCatalogHash,
  const ProllyHash *pWorkingCatHash
){
  return doltliteCompareAndAdvanceBranch(
      db, pExpectedHead, 0, pNewHead, pCatalogHash, pWorkingCatHash);
}

/* Squash and fixup rewrite the commit before them, as Dolt's cherry-pick
** --amend does: same parents, the step's catalog, and for squash both
** messages. pStepHead is the commit the step just made on top of it. */
static int rebaseAmendStep(
  sqlite3 *db,
  const ProllyHash *pStepHead,
  const ProllyHash *pCatalog,
  const ProllyHash *pWorkingCat,
  const DoltliteCommit *pPrev,
  const char *zSquashMsg
){
  ProllyHash newCommit;
  char *zMsg;
  int nParents = doltliteCommitParentCount(pPrev);
  int rc;
  if( nParents==0 ) return SQLITE_ERROR;
  zMsg = zSquashMsg
       ? sqlite3_mprintf("%s\n\n%s", pPrev->zMessage ? pPrev->zMessage : "",
                         zSquashMsg)
       : sqlite3_mprintf("%s", pPrev->zMessage ? pPrev->zMessage : "");
  if( !zMsg ) return SQLITE_NOMEM;
  rc = doltliteCreateAndStoreCommit(db, doltliteCommitParentHash(pPrev, 0),
                                    pCatalog, zMsg, NULL, NULL,
                                    nParents>1 ? &pPrev->aParents[1] : 0,
                                    nParents-1, &newCommit);
  sqlite3_free(zMsg);
  if( rc==SQLITE_OK ){
    rc = rebaseAdvanceWorkingBranch(db, pStepHead, &newCommit,
                                    pCatalog, pWorkingCat);
  }
  return rc;
}

/* One plan step, the way Dolt runs it: a cherry-pick of the commit, amended
** into the previous one for squash and fixup. Conflicts and violations are
** left for the caller to pause on or abort over. The cherry-pick commit ends
** the SQL transaction; bKeepTxn opens a new one, as Dolt does, so a later
** step still pauses inside a transaction. */
static int rebaseReplayStep(
  sqlite3 *db,
  sqlite3_context *context,
  const RebasePlanRow *pRow,
  int keepEmpty,
  int allowAmend,
  int *pnConflicts,
  int *pnViolations,
  char **pzErr
){
  DoltliteCommit replayC, parentC, headC;
  ProllyHash curHead;
  const char *zMsg;
  char hexBuf[PROLLY_HASH_SIZE*2+1];
  int bAmend;
  int rc;

  *pnConflicts = 0;
  *pnViolations = 0;
  if( strcmp(pRow->zAction, "drop")==0 ) return SQLITE_OK;
  bAmend = allowAmend
        && (strcmp(pRow->zAction, "squash")==0
         || strcmp(pRow->zAction, "fixup")==0);
  memset(&replayC, 0, sizeof(replayC));
  memset(&parentC, 0, sizeof(parentC));
  memset(&headC, 0, sizeof(headC));
  rc = doltliteLoadCommit(db, &pRow->commitHash, &replayC);
  if( rc!=SQLITE_OK ) return rc;
  if( doltliteCommitParentCount(&replayC)!=1 ){
    if( pzErr ){
      *pzErr = sqlite3_mprintf(
          doltliteCommitParentCount(&replayC)==0
            ? "cannot rebase the initial commit"
            : "rebasing a merge commit is not supported");
    }
    rc = SQLITE_ERROR;
    goto step_done;
  }
  rc = doltliteLoadFirstParentCommit(db, &replayC, &parentC);
  if( rc!=SQLITE_OK ) goto step_done;
  if( !keepEmpty
   && prollyHashCompare(&parentC.catalogHash, &replayC.catalogHash)==0 ){
    rc = SQLITE_OK;
    goto step_done;
  }
  doltliteGetSessionHead(db, &curHead);
  rc = doltliteLoadCommit(db, &curHead, &headC);
  if( rc!=SQLITE_OK ) goto step_done;

  zMsg = replayC.zMessage;
  if( strcmp(pRow->zAction, "reword")==0 && pRow->zCommitMessage[0] ){
    zMsg = pRow->zCommitMessage;
  }
  rc = applyMergedCatalogAndCommitNoSeal(db, context,
      &parentC.catalogHash, &headC.catalogHash, &replayC.catalogHash,
      &curHead, 0, zMsg ? zMsg : "",
      0, 0, 0, keepEmpty ? 0 : 1, &pRow->commitHash,
      pnConflicts, pnViolations, pzErr, hexBuf);
  if( rc==SQLITE_DONE ){
    rc = SQLITE_OK;
    goto step_done;
  }
  if( rc!=SQLITE_OK || *pnConflicts>0 || *pnViolations>0 ) goto step_done;
  if( bAmend ){
    ProllyHash stepHead, stepCat;
    doltliteGetSessionHead(db, &stepHead);
    rc = doltliteFlushCatalogToHash(db, &stepCat);
    if( rc==SQLITE_OK ){
      rc = rebaseAmendStep(db, &stepHead, &stepCat, 0, &headC,
          strcmp(pRow->zAction, "squash")==0
            ? (replayC.zMessage ? replayC.zMessage : "") : 0);
    }
  }

step_done:
  doltliteCommitClear(&replayC);
  doltliteCommitClear(&parentC);
  doltliteCommitClear(&headC);
  return rc;
}

static void rebaseResultDataConflict(
  sqlite3_context *context,
  const char *zHash,
  const char *zMessage
);

/* Leave the rebase paused at aRows[0], as Dolt does inside a transaction:
** the plan from that step on, the working branch, and the conflict or
** violation tables stay for the user to resolve and --continue. */
static int rebaseEnterPause(
  sqlite3 *db,
  sqlite3_context *context,
  const RebasePlanRow *aRows,
  int nRows,
  const ProllyHash *pOrigCat,
  const ProllyHash *pOrigHead,
  const char *zOrig,
  const char *zReturn,
  int keepEmpty
){
  char zHex[PROLLY_HASH_SIZE*2+1];
  u8 flags = (u8)(WS_REBASE_FLAG_ACTIVE | WS_REBASE_FLAG_PAUSED
                  | WS_REBASE_FLAG_META_MIRROR
                  | (keepEmpty ? WS_REBASE_FLAG_EMPTY_KEEP : 0));
  int rc;
  if( !zOrig || !zOrig[0] || strlen(zOrig)>=WS_REBASE_BRANCH_LEN
   || !zReturn || !zReturn[0] || strlen(zReturn)>=WS_REBASE_BRANCH_LEN ){
    return SQLITE_TOOBIG;
  }
  rc = doltliteSetSessionPendingReplayCommit(db, 0);
  if( rc==SQLITE_OK ) rc = rebaseWritePlanRows(db, aRows, nRows);
  if( rc==SQLITE_OK ){
    rc = doltliteSetSessionRebaseState(
        db, flags, pOrigCat, pOrigHead, zOrig, zReturn);
  }
  if( rc==SQLITE_OK ) rc = rebaseAnchorPauseBaseline(db);
  if( rc!=SQLITE_OK ) return rc;
  doltliteHashToHex(&aRows[0].commitHash, zHex);
  rebaseResultDataConflict(context, zHex,
      aRows[0].zCommitMessage ? aRows[0].zCommitMessage : "");
  return SQLITE_OK;
}

/* The edit step is already a commit on the working branch. Save the plan
** rows after it and stay active, without the conflict-pause bit, so the
** next --continue replays the rest and dolt_commit --amend can rewrite
** this commit. */
static int rebaseEnterEditPause(
  sqlite3 *db,
  sqlite3_context *context,
  const RebasePlanRow *aRest,
  int nRest,
  const RebasePlanRow *pEdited,
  const ProllyHash *pOrigCat,
  const ProllyHash *pOrigHead,
  const char *zOrig,
  const char *zReturn,
  int keepEmpty
){
  char zHex[PROLLY_HASH_SIZE*2+1];
  char *zMsg;
  u8 flags = (u8)(WS_REBASE_FLAG_ACTIVE | WS_REBASE_FLAG_META_MIRROR
                  | WS_REBASE_FLAG_EDIT
                  | (keepEmpty ? WS_REBASE_FLAG_EMPTY_KEEP : 0));
  int rc;
  if( !zOrig || !zOrig[0] || strlen(zOrig)>=WS_REBASE_BRANCH_LEN
   || !zReturn || !zReturn[0] || strlen(zReturn)>=WS_REBASE_BRANCH_LEN ){
    return SQLITE_TOOBIG;
  }
  doltliteHashToHex(&pEdited->commitHash, zHex);
  zMsg = sqlite3_mprintf(
      "edit action paused at commit %s (%s). \n\n"
      "You can now modify the working directory and stage changes. "
      "When ready, continue the rebase by calling dolt_rebase('--continue')",
      zHex,
      pEdited->zCommitMessage ? pEdited->zCommitMessage : "");
  if( !zMsg ) return SQLITE_NOMEM;
  rc = doltliteSetSessionPendingReplayCommit(db, 0);
  if( rc==SQLITE_OK ) rc = rebaseWritePlanRows(db, aRest, nRest);
  if( rc==SQLITE_OK ){
    rc = doltliteSetSessionRebaseState(
        db, flags, pOrigCat, pOrigHead, zOrig, zReturn);
  }
  /* An open BEGIN already holds the plan and the flag. Persisting here
  ** races the in-transaction catalog and the later COMMIT reloads a
  ** working set from before this pause. Autocommit has no such txn, so
  ** the pause has to be saved before the statement ends. */
  if( rc==SQLITE_OK && db->autoCommit ){
    rc = doltlitePersistWorkingSet(db);
    if( rc==SQLITE_OK ) rc = doltliteVcSealBranchStyleTxn(db);
  }else if( rc==SQLITE_OK ){
    rc = rebaseAnchorPauseBaseline(db);
  }
  if( rc!=SQLITE_OK ){
    sqlite3_free(zMsg);
    return rc;
  }
  {
    ProllyHash headNow;
    memset(&headNow, 0, sizeof(headNow));
    doltliteGetSessionHead(db, &headNow);
    /* Staged changes at the next continue reuse this step's message. */
    doltliteSetSessionRebaseEditCommit(db, &headNow);
  }
  sqlite3ExpirePreparedStatements(db, 0);
  sqlite3ResetAllSchemasOfConnection(db);
  sqlite3_result_text(context, zMsg, -1, sqlite3_free);
  return SQLITE_OK;
}

static int rebasePauseIfEdit(
  sqlite3 *db,
  sqlite3_context *context,
  const RebasePlanRow *pRow,
  const RebasePlanRow *aRest,
  int nRest,
  const ProllyHash *pHeadBefore,
  const ProllyHash *pOrigCat,
  const ProllyHash *pOrigHead,
  const char *zOrig,
  const char *zReturn,
  int keepEmpty,
  int *pbPaused
){
  ProllyHash headAfter;
  int rc;
  *pbPaused = 0;
  if( !pRow->zAction || strcmp(pRow->zAction, "edit")!=0 ) return SQLITE_OK;
  memset(&headAfter, 0, sizeof(headAfter));
  doltliteGetSessionHead(db, &headAfter);
  if( prollyHashCompare(pHeadBefore, &headAfter)==0 ) return SQLITE_OK;
  rc = rebaseEnterEditPause(db, context, aRest, nRest, pRow,
                            pOrigCat, pOrigHead, zOrig, zReturn, keepEmpty);
  if( rc==SQLITE_OK ) *pbPaused = 1;
  return rc;
}

static int rebaseFinalizeContinueRefs(sqlite3 *db, ChunkStore *cs, void *pArg){
  RebaseFinalizeRefsCtx *p = (RebaseFinalizeRefsCtx*)pArg;
  ProllyHash origHead;
  int rc;
  rc = chunkStoreFindBranch(cs, p->zOrigBranch, &origHead);
  if( rc!=SQLITE_OK ) return rc;
  if( prollyHashCompare(&origHead, p->pExpectedOrigHead)!=0 ){
    return SQLITE_BUSY;
  }
  rc = doltliteConfirmBranchWorkingCatalog(
      db, p->zOrigBranch, p->pExpectedOrigCat, p->pExpectedOrigHead);
  if( rc!=SQLITE_OK ) return rc;
  rc = chunkStoreUpdateBranch(cs, p->zOrigBranch, p->pCurHead);
  if( rc!=SQLITE_OK ) return rc;
  rc = doltliteWriteBranchCleanWorkingState(
      db, p->zOrigBranch, p->pCurCat, p->pCurHead);
  if( rc!=SQLITE_OK ) return rc;
  return SQLITE_OK;
}

static int rebaseFinalizeLinearRefs(sqlite3 *db, ChunkStore *cs, void *pArg){
  RebaseFinalizeRefsCtx *p = (RebaseFinalizeRefsCtx*)pArg;
  int rc;
  rc = rebaseFinalizeContinueRefs(db, cs, pArg);
  if( rc!=SQLITE_OK ) return rc;
  if( p->zReturnBranch && p->zReturnBranch[0]
   && sqlite3_stricmp(p->zReturnBranch, p->zOrigBranch)!=0 ){
    rc = rebaseRestoreReturnBranchWorkingState(db, p->zReturnBranch);
    if( rc!=SQLITE_OK ) return rc;
  }
  rc = chunkStoreDeleteBranch(cs, p->zWorkingBranch);
  return rc==SQLITE_NOTFOUND ? SQLITE_OK : rc;
}

static int rebaseDeleteWorkingBranchRefs(sqlite3 *db, ChunkStore *cs, void *pArg){
  const char *zWorkingBranch = (const char*)pArg;
  int rc;
  UNUSED_PARAMETER(db);
  rc = chunkStoreDeleteBranch(cs, zWorkingBranch);
  return rc==SQLITE_NOTFOUND ? SQLITE_OK : rc;
}

static int rebaseResetWorkingBranchRefs(sqlite3 *db, ChunkStore *cs, void *pArg){
  RebaseResetWorkingCtx *p = (RebaseResetWorkingCtx*)pArg;
  int rc;
  rc = chunkStoreUpdateBranch(cs, p->zWorkingBranch, p->pHead);
  if( rc!=SQLITE_OK ) return rc;
  return doltliteWriteBranchCleanWorkingState(
      db, p->zWorkingBranch, p->pCatalog, p->pHead);
}

static void rebaseKeepFirstError(int *pRc, int rc){
  if( *pRc==SQLITE_OK && rc!=SQLITE_OK ) *pRc = rc;
}

static void rebaseResultRecoveryFailure(sqlite3_context *context, int rc){
  sqlite3_result_error(context,
    "rebase recovery failed — pre-rebase state may not have been fully restored",
    -1);
  sqlite3_result_error_code(context, rc);
}

static int rebaseReadActive(
  sqlite3 *db,
  const char *zWorkingBranch,
  int *pActive
){
  ChunkStore *cs = doltliteGetChunkStore(db);
  u8 isRebasing = 0;
  int rc;

  *pActive = 0;
  rc = chunkStoreLockAndRefresh(cs);
  if( rc!=SQLITE_OK ) return rc;
  rc = chunkStoreForceRefresh(cs);
  if( rc==SQLITE_OK ) rc = doltliteLoadWorkingSet(db, zWorkingBranch);
  if( rc==SQLITE_OK ){
    doltliteGetSessionRebaseState(db, &isRebasing, 0, 0, 0, 0);
    *pActive = isRebasing!=0;
  }
  chunkStoreUnlock(cs);
  return rc;
}

/* Restore claim ownership for a later abort/continue. Rollback persist
** must not share the claim-commit fault point. */
static int rebaseUnclaimActiveEnd(
  sqlite3 *db,
  u8 flags,
  const ProllyHash *pPreRebaseCat,
  const ProllyHash *pRebaseOnto,
  const char *zOrigBranch,
  const char *zReturnBranch
){
  ChunkStore *cs = doltliteGetChunkStore(db);
  int rc;

  if( !cs ) return SQLITE_ERROR;
  rc = doltliteSetSessionRebaseState(db, flags, pPreRebaseCat, pRebaseOnto,
                                     zOrigBranch, zReturnBranch);
  if( rc!=SQLITE_OK ) return rc;
  rc = doltliteSaveWorkingSet(db);
  if( rc!=SQLITE_OK ) return rc;
  rc = chunkStoreSerializeRefs(cs);
  if( rc!=SQLITE_OK ) return rc;
  return chunkStoreCommit(cs);
}

/* The working branch and original branch for the session: on the working
** branch itself, or on the branch it was cut from. */
static int rebaseSessionWorkingNames(
  sqlite3 *db,
  char **pzWorking,
  char **pzOrig
){
  const char *zCur = doltliteGetSessionBranch(db);
  static const char zPrefix[] = "dolt_rebase_";
  int nPrefix = (int)sizeof(zPrefix)-1;

  *pzWorking = 0;
  *pzOrig = 0;
  if( !zCur || !zCur[0] ) return SQLITE_OK;
  if( strncmp(zCur, zPrefix, nPrefix)==0 && zCur[nPrefix] ){
    *pzWorking = sqlite3_mprintf("%s", zCur);
    *pzOrig = sqlite3_mprintf("%s", zCur+nPrefix);
  }else{
    *pzWorking = sqlite3_mprintf("%s%s", zPrefix, zCur);
    *pzOrig = sqlite3_mprintf("%s", zCur);
  }
  if( !*pzWorking || !*pzOrig ){
    sqlite3_free(*pzWorking);
    sqlite3_free(*pzOrig);
    *pzWorking = *pzOrig = 0;
    return SQLITE_NOMEM;
  }
  return SQLITE_OK;
}

/* A claimed rebase: the working branch exists with its flags clear but its
** original-branch field still naming zOrig. */
static int rebaseWorkingBranchClaimed(
  sqlite3 *db,
  const char *zWorking,
  const char *zOrig,
  int *pClaimed
){
  ChunkStore *cs = doltliteGetChunkStore(db);
  char *zField = 0;
  u8 flags = 0;
  int rc;

  *pClaimed = 0;
  if( !cs || chunkStoreFindBranch(cs, zWorking, 0)!=SQLITE_OK ) return SQLITE_OK;
  rc = doltliteBranchWorkingSetRebaseOrig(db, zWorking, &flags, &zField, 0);
  if( rc==SQLITE_OK ){
    *pClaimed = flags==0 && zField && sqlite3_stricmp(zField, zOrig)==0;
  }
  sqlite3_free(zField);
  return rc;
}

/* Exclusive claim to end the rebase. DONE if isRebasing already clear;
** OK after this connection clears it. Storage failure restores ownership. */
static int rebaseClaimActiveEnd(
  sqlite3 *db,
  const char *zWorkingBranch
){
  ChunkStore *cs = doltliteGetChunkStore(db);
  const char *zBranch;
  const char *zReturnBranchConst = 0;
  const char *zOrigBranchConst = 0;
  char *zReturnBranch = 0;
  char *zSavedOrig = 0;
  ProllyHash savedPre;
  ProllyHash savedOnto;
  u8 isRebasing = 0;
  u8 savedFlags = 0;
  int rc;
  int locked = 0;
  int mutated = 0;

  memset(&savedPre, 0, sizeof(savedPre));
  memset(&savedOnto, 0, sizeof(savedOnto));
  if( !cs || !db || !zWorkingBranch || !zWorkingBranch[0] ){
    return SQLITE_ERROR;
  }
  zBranch = doltliteGetSessionBranch(db);
  if( !zBranch || !zBranch[0] ) zBranch = "main";

  rc = chunkStoreLockAndRefresh(cs);
  if( rc!=SQLITE_OK ) return rc;
  locked = 1;
  rc = chunkStoreForceRefresh(cs);
  if( rc!=SQLITE_OK ) goto claim_done;
  /* Return branch is a reopen mirror; the temp working branch owns terminal ops.
  ** Inside a transaction the session can be ahead of that blob: claim cleared
  ** it, then an edit pause put the flag back without a COMMIT. Loading here
  ** would drop that pause. */
  {
    int diskActive = 0;
    int sessionActive = (doltliteGetSessionRebaseFlags(db) & WS_REBASE_FLAG_ACTIVE)!=0;
    int onWorking = sqlite3_stricmp(zBranch, zWorkingBranch)==0;
    rc = doltliteBranchWorkingSetIsRebasing(db, zWorkingBranch, &diskActive);
    if( rc==SQLITE_OK && !diskActive && sessionActive && onWorking && !db->autoCommit ){
      rc = SQLITE_OK;
    }else if( rc==SQLITE_OK ){
      rc = doltliteLoadWorkingSet(db, zWorkingBranch);
    }
  }
  if( rc!=SQLITE_OK ) goto claim_done;
  savedFlags = doltliteGetSessionRebaseFlags(db);
  doltliteGetSessionRebaseState(db, &isRebasing, &savedPre, &savedOnto,
                                &zOrigBranchConst, &zReturnBranchConst);
  if( !isRebasing ){
    rc = SQLITE_DONE;
    goto claim_done;
  }
  zReturnBranch = sqlite3_mprintf("%s", zReturnBranchConst ? zReturnBranchConst : "");
  zSavedOrig = sqlite3_mprintf("%s", zOrigBranchConst ? zOrigBranchConst : "");
  if( !zReturnBranch || !zSavedOrig ){
    rc = SQLITE_NOMEM;
    goto claim_done;
  }

  /* Clear the flags but keep the fields: if this connection dies before it
  ** finishes, --abort can still tell an interrupted rebase from a branch
  ** that merely carries the working-branch name. */
  rc = doltliteSetSessionRebaseState(db, 0, &savedPre, &savedOnto,
                                     zSavedOrig, zReturnBranch);
  if( rc!=SQLITE_OK ) goto claim_done;
  mutated = 1;
  rc = doltliteSaveWorkingSet(db);
  if( rc!=SQLITE_OK ) goto claim_done;
  if( zReturnBranch[0]
   && sqlite3_stricmp(zBranch, zReturnBranch)!=0 ){
    rc = rebaseRestoreReturnBranchWorkingState(db, zReturnBranch);
    if( rc!=SQLITE_OK ) goto claim_done;
  }
  if( zWorkingBranch[0] && sqlite3_stricmp(zBranch, zWorkingBranch)!=0 ){
    rc = rebaseRestoreReturnBranchWorkingState(db, zWorkingBranch);
    if( rc!=SQLITE_OK ) goto claim_done;
  }
  rc = chunkStoreSerializeRefs(cs);
  if( rc==SQLITE_OK && sqlite3FaultSim(961) ) rc = SQLITE_IOERR;
  if( rc==SQLITE_OK ) rc = chunkStoreCommit(cs);

claim_done:
  if( mutated && rc!=SQLITE_OK ){
    (void)rebaseUnclaimActiveEnd(db, savedFlags, &savedPre, &savedOnto,
                                 zSavedOrig, zReturnBranch);
  }
  if( locked ) chunkStoreUnlock(cs);
  sqlite3_free(zReturnBranch);
  sqlite3_free(zSavedOrig);
  return rc;
}

static int rebaseDropPlan(sqlite3 *db){
  return sqlite3FaultSim(953) ? SQLITE_IOERR :
      sqlite3_exec(db, "DROP TABLE IF EXISTS main.dolt_rebase", 0, 0, 0);
}

/* Checkout original and drop the temp working branch (ok if missing).
** Assumes claim already cleared isRebasing and the plan table. */
static int rebaseCleanupAfterClaim(
  sqlite3 *db,
  const char *zOrigBranch,
  const char *zWorkingBranch,
  int *pOrigMissing
){
  ChunkStore *cs = doltliteGetChunkStore(db);
  const char *zSession = doltliteGetSessionBranch(db);
  int rc = SQLITE_OK;
  int rc2;
  /* A start that failed before its checkout never left the original
  ** branch; that branch's working set may be a peer's write since. */
  int bOnOrig = zOrigBranch && zSession
      && sqlite3_stricmp(zSession, zOrigBranch)==0;

  if( pOrigMissing ) *pOrigMissing = 0;
  if( zOrigBranch && zOrigBranch[0] && !bOnOrig ){
    rc2 = doltliteCheckoutBranchForRebase(db, zOrigBranch);
    if( rc2!=SQLITE_OK ){
      rc2 = rebaseRestoreBranchState(db, zOrigBranch);
    }
    if( rc2==SQLITE_NOTFOUND && cs ){
      char *zDefault = sqlite3_mprintf("%s", chunkStoreGetDefaultBranch(cs));
      if( !zDefault ) return SQLITE_NOMEM;
      rc2 = doltliteCheckoutBranchForRebase(db, zDefault);
      sqlite3_free(zDefault);
      if( rc2!=SQLITE_OK ) return rc2;
      if( pOrigMissing ) *pOrigMissing = 1;
    }
    rebaseKeepFirstError(&rc, rc2);
  }
  if( cs && zWorkingBranch && zWorkingBranch[0] ){
    rc2 = doltliteMutateRefs(db, rebaseDeleteWorkingBranchRefs,
                             (void*)zWorkingBranch);
    rebaseKeepFirstError(&rc, rc2);
    if( !bOnOrig ){
      rc2 = doltlitePersistWorkingSet(db);
      rebaseKeepFirstError(&rc, rc2);
    }
  }
  return rc;
}

static int rebaseDiscardWorkingBranch(
  sqlite3 *db,
  const char *zOrigBranch,
  const char *zWorkingBranch
){
  int rc;

  rc = rebaseClaimActiveEnd(db, zWorkingBranch);
  if( rc!=SQLITE_OK && rc!=SQLITE_DONE ) return rc;
  rc = rebaseDropPlan(db);
  if( rc!=SQLITE_OK ) return rc;
  return rebaseCleanupAfterClaim(db, zOrigBranch, zWorkingBranch, 0);
}

static int rebaseAbortConflictedContinue(
  sqlite3 *db,
  const char *zOrigBranch,
  const char *zReturnBranch,
  const char *zWorkingBranch
){
  ChunkStore *cs = doltliteGetChunkStore(db);
  int rc = SQLITE_OK;
  int rc2;

  rc2 = doltliteClearSessionMergeState(db);
  rebaseKeepFirstError(&rc, rc2);
  if( zOrigBranch && zOrigBranch[0] ){
    rc2 = rebaseRestoreBranchState(db, zOrigBranch);
    rebaseKeepFirstError(&rc, rc2);
    rc2 = doltliteClearSessionRebaseState(db);
    rebaseKeepFirstError(&rc, rc2);
  }
  if( cs && zReturnBranch && zReturnBranch[0] ){
    rc2 = rebaseRestoreReturnBranchWorkingState(db, zReturnBranch);
    rebaseKeepFirstError(&rc, rc2);
  }
  if( cs && zWorkingBranch && zWorkingBranch[0] ){
    rc2 = doltliteMutateRefs(db, rebaseDeleteWorkingBranchRefs,
                             (void*)zWorkingBranch);
    rebaseKeepFirstError(&rc, rc2);
    rc2 = doltlitePersistWorkingSet(db);
    rebaseKeepFirstError(&rc, rc2);
  }
  return rc;
}

static void doltliteRebaseInteractiveStart(
  sqlite3_context *context,
  sqlite3 *db,
  const char *zUpstream,
  int keepEmpty
){
  ChunkStore *cs = doltliteGetChunkStore(db);
  char *zOrig = 0;
  char *zReturnBranch = 0;
  char *zWorking = 0;
  ProllyHash upstreamHash, headHash;
  ProllyHash preRebaseCat;
  ProllyHash *aReplay = 0;
  DoltliteCommit upstreamCommit;
  int nReplay = 0;
  int rc;
  int dirty = 0;
  u8 curIsRebasing = 0;
  u8 rebaseFlags = (u8)(WS_REBASE_FLAG_ACTIVE | WS_REBASE_FLAG_META_MIRROR
                        | (keepEmpty ? WS_REBASE_FLAG_EMPTY_KEEP : 0));
  int bWorkingBranchCreated = 0;
  const char *zFailMsg = 0;

  memset(&preRebaseCat, 0, sizeof(preRebaseCat));
  memset(&upstreamCommit, 0, sizeof(upstreamCommit));

  doltliteGetSessionRebaseState(db, &curIsRebasing, 0, 0, 0, 0);
  if( curIsRebasing ){
    sqlite3_result_error(context,
      "rebase already in progress; use --continue or --abort", -1);
    return;
  }

  rc = doltliteEnsureWriteTxnAndSavepoints(db);
  if( rc!=SQLITE_OK ){
    sqlite3_result_error_code(context, rc);
    return;
  }

  rc = doltliteHasUncommittedChanges(db, &dirty);
  if( rc!=SQLITE_OK ){
    sqlite3_result_error_code(context, rc);
    return;
  }
  if( dirty ){
    sqlite3_result_error(context,
      "cannot start a rebase with uncommitted changes", -1);
    return;
  }

  rc = doltliteResolveRef(db, zUpstream, &upstreamHash);
  if( rc!=SQLITE_OK ){
    char *zErr = sqlite3_mprintf("branch not found: %s", zUpstream);
    doltliteLookupResultError(context, rc, zErr ? zErr : "branch not found");
    sqlite3_free(zErr);
    return;
  }

  doltliteGetSessionHead(db, &headHash);
  if( prollyHashIsEmpty(&headHash) ){
    sqlite3_result_error(context, "no commits on current branch", -1);
    return;
  }

  rc = doltliteRebaseCollectReplaySet(db, &headHash, &upstreamHash,
                                      &aReplay, &nReplay);
  if( rc!=SQLITE_OK ){
    sqlite3_result_error_code(context, rc);
    return;
  }
  if( nReplay==0 ){
    sqlite3_free(aReplay);
    sqlite3_result_error(context, "didn't identify any commits!", -1);
    return;
  }

  zOrig = sqlite3_mprintf("%s", doltliteGetSessionBranch(db));
  zReturnBranch = sqlite3_mprintf("%s", chunkStoreGetDefaultBranch(cs));
  zWorking = sqlite3_mprintf("dolt_rebase_%s", zOrig ? zOrig : "");
  if( !zOrig || !zWorking || !zReturnBranch ){
    sqlite3_free(zOrig);
    sqlite3_free(zReturnBranch);
    sqlite3_free(zWorking);
    sqlite3_free(aReplay);
    sqlite3_result_error_code(context, SQLITE_NOMEM);
    return;
  }
  if( strlen(zOrig)>=WS_REBASE_BRANCH_LEN ){
    sqlite3_free(zOrig);
    sqlite3_free(zReturnBranch);
    sqlite3_free(zWorking);
    sqlite3_free(aReplay);
    sqlite3_result_error(context,
      "cannot start interactive rebase: current branch name exceeds "
      "the 63-byte persisted-state limit", -1);
    return;
  }
  if( rebaseRejectAttachedBranch(context, db, zWorking) ){
    sqlite3_free(zOrig);
    sqlite3_free(zReturnBranch);
    sqlite3_free(zWorking);
    sqlite3_free(aReplay);
    return;
  }
  {
    ProllyHash probe;
    if( chunkStoreFindBranch(cs, zWorking, &probe)==SQLITE_OK ){
      char *zMsg = rebaseWorkingBranchExistsMsg(db, zWorking);
      sqlite3_free(zOrig);
      sqlite3_free(zReturnBranch);
      sqlite3_free(zWorking);
      sqlite3_free(aReplay);
      if( zMsg ){
        sqlite3_result_error(context, zMsg, -1);
        sqlite3_free(zMsg);
      }else{
        sqlite3_result_error_nomem(context);
      }
      return;
    }
  }

  if( strlen(zReturnBranch)>=WS_REBASE_BRANCH_LEN ){
    sqlite3_free(zOrig);
    sqlite3_free(zReturnBranch);
    sqlite3_free(zWorking);
    sqlite3_free(aReplay);
    sqlite3_result_error(context,
      "cannot start interactive rebase: default branch name exceeds "
      "the 63-byte persisted-state limit", -1);
    return;
  }

  rc = doltliteFlushCatalogToHash(db, &preRebaseCat);
  if( rc!=SQLITE_OK ) goto fail;

  rc = doltliteLoadCommit(db, &upstreamHash, &upstreamCommit);
  if( rc!=SQLITE_OK ) goto fail;
  /* The branch is durable with its rebase metadata in one write, so a crash
  ** before the session state is persisted leaves a rebase --abort finds. */
  {
    RebaseCreateRefsCtx createCtx;
    DoltliteBranchExpectation expected;
    memset(&createCtx, 0, sizeof(createCtx));
    createCtx.zWorkingBranch = zWorking;
    createCtx.pHead = &upstreamHash;
    createCtx.pCatalog = &upstreamCommit.catalogHash;
    createCtx.zOrigBranch = zOrig;
    createCtx.zReturnBranch = zReturnBranch;
    createCtx.pOrigHead = &headHash;
    createCtx.pOrigCatalog = &preRebaseCat;
    createCtx.flags = rebaseFlags;
    expected.zBranch = zWorking;
    expected.pTip = 0;
    rc = doltliteMutateRefsExpected(
        db, &expected, 1, rebaseCreateWorkingBranchRefs, &createCtx);
  }
  doltliteCommitClear(&upstreamCommit);
  if( rc==SQLITE_CONSTRAINT ){
    zFailMsg = "rebase working branch already exists";
    goto fail;
  }
  if( rc==SQLITE_OK ) bWorkingBranchCreated = 1;
  if( rc==SQLITE_OK && sqlite3FaultSim(960) ) rc = SQLITE_BUSY;
  if( rc!=SQLITE_OK ) goto fail;
  rc = doltliteCheckoutBranchForRebase(db, zWorking);
  if( rc!=SQLITE_OK ) goto fail;

  rc = rebaseCreateAndPopulatePlanTable(db, aReplay, nReplay);
  if( rc!=SQLITE_OK ){
    zFailMsg = "failed to create dolt_rebase table";
    goto fail;
  }

  rc = doltliteSetSessionRebaseState(db, rebaseFlags, &preRebaseCat, &headHash,
                                     zOrig, zReturnBranch);
  if( rc==SQLITE_OK ) rc = doltlitePersistWorkingSet(db);
  if( rc!=SQLITE_OK ) goto fail;
  rc = doltliteVcSealBranchStyleTxn(db);
  if( rc!=SQLITE_OK ) goto fail;
  sqlite3ExpirePreparedStatements(db, 0);
  sqlite3ResetAllSchemasOfConnection(db);

  sqlite3_free(zOrig);
  sqlite3_free(zReturnBranch);
  sqlite3_free(aReplay);
  {
    char *zMsg = sqlite3_mprintf(
      "interactive rebase started on branch %s; adjust the rebase plan "
      "in the dolt_rebase table, then continue rebasing by calling "
      "dolt_rebase('--continue')", zWorking);
    sqlite3_free(zWorking);
    if( zMsg ) sqlite3_result_text(context, zMsg, -1, sqlite3_free);
    else sqlite3_result_text(context, "interactive rebase started", -1, SQLITE_STATIC);
  }
  return;

fail:
  if( bWorkingBranchCreated ){
    int recoveryRc = rebaseDiscardWorkingBranch(db, zOrig, zWorking);
    if( recoveryRc!=SQLITE_OK ){
      rc = recoveryRc;
      zFailMsg = 0;
    }
  }
  sqlite3_free(zOrig);
  sqlite3_free(zReturnBranch);
  sqlite3_free(zWorking);
  sqlite3_free(aReplay);
  if( zFailMsg ){
    doltliteVcResultErrorCode(context, db, zFailMsg, rc);
  }else{
    sqlite3_result_error_code(context, rc);
  }
}

/* Reopen of $db lands on the default branch; continue/abort must run on
** dolt_rebase_<orig> so replay CASes that tip, not feat. */
static int rebaseAdoptPersistedRebase(sqlite3_context *context, sqlite3 *db){
  const char *zCur;
  const char *zOrig = 0;
  char *zWorking = 0;
  u8 isRebasing = 0;
  int active = 0;
  int onWorking;
  int rc;

  zCur = doltliteGetSessionBranch(db);
  doltliteGetSessionRebaseState(db, &isRebasing, 0, 0, &zOrig, 0);
  if( isRebasing && zOrig && zOrig[0] ){
    zWorking = rebaseBuildWorkingBranchName(zOrig);
  }else if( zCur && zCur[0] ){
    zWorking = rebaseBuildWorkingBranchName(zCur);
  }else{
    return SQLITE_OK;
  }
  if( !zWorking ) return SQLITE_NOMEM;
  onWorking = zCur && sqlite3_stricmp(zCur, zWorking)==0;
  rc = doltliteBranchWorkingSetIsRebasing(db, zWorking, &active);
  /* Claim clears the blob before replay. An edit pause inside the open
  ** transaction puts the flag back in the session before COMMIT writes
  ** the blob, so this connection is still the rebase. */
  if( rc==SQLITE_OK && !active && !(isRebasing && onWorking) ){
    rc = SQLITE_DONE;
  }
  if( rc==SQLITE_OK
   && (!zCur || sqlite3_stricmp(zCur, zWorking)!=0) ){
    if( rebaseRejectAttachedBranch(context, db, zWorking) ){
      sqlite3_free(zWorking);
      return SQLITE_LOCKED;
    }
    rc = doltliteCheckoutPersistedRebase(db, zWorking);
  }
  if( rc==SQLITE_NOTFOUND ) rc = SQLITE_DONE;
  sqlite3_free(zWorking);
  return rc;
}

static int rebaseSessionIsPaused(sqlite3 *db){
  u8 flags = doltliteGetSessionRebaseFlags(db);
  return (flags & (WS_REBASE_FLAG_ACTIVE|WS_REBASE_FLAG_PAUSED))
      == (u8)(WS_REBASE_FLAG_ACTIVE|WS_REBASE_FLAG_PAUSED);
}

static int rebaseFormatConflictTables(sqlite3 *db, char **pzNames){
  sqlite3_stmt *pStmt = 0;
  sqlite3_str *pStr;
  int rc;
  int err;
  int n = 0;

  *pzNames = 0;
  rc = sqlite3_prepare_v2(db, "SELECT \"table\" FROM main.dolt_conflicts",
                          -1, &pStmt, 0);
  if( rc!=SQLITE_OK ) return rc;
  pStr = sqlite3_str_new(db);
  if( !pStr ){
    sqlite3_finalize(pStmt);
    return SQLITE_NOMEM;
  }
  while( (rc = sqlite3_step(pStmt))==SQLITE_ROW ){
    const char *z = (const char*)sqlite3_column_text(pStmt, 0);
    if( !z || !z[0] ) continue;
    if( n ) sqlite3_str_appendall(pStr, ", ");
    sqlite3_str_appendall(pStr, z);
    n++;
  }
  if( rc==SQLITE_DONE ) rc = SQLITE_OK;
  {
    int frc = sqlite3_finalize(pStmt);
    if( rc==SQLITE_OK ) rc = frc;
  }
  err = sqlite3_str_errcode(pStr);
  *pzNames = sqlite3_str_finish(pStr);
  if( rc!=SQLITE_OK ){
    sqlite3_free(*pzNames);
    *pzNames = 0;
    return rc;
  }
  if( err!=SQLITE_OK ) return err;
  if( !*pzNames ) *pzNames = sqlite3_mprintf("");
  return *pzNames ? SQLITE_OK : SQLITE_NOMEM;
}

static int rebaseHasUnstagedResolution(sqlite3 *db, int *pUnstaged){
  sqlite3_stmt *pStmt = 0;
  int rc;

  *pUnstaged = 0;
  rc = sqlite3_prepare_v2(db,
      "SELECT staged, status FROM main.dolt_status "
      "WHERE table_name<>'dolt_rebase'",
      -1, &pStmt, 0);
  if( rc!=SQLITE_OK ) return rc;
  while( (rc = sqlite3_step(pStmt))==SQLITE_ROW ){
    const char *zStatus = (const char*)sqlite3_column_text(pStmt, 1);
    int staged = sqlite3_column_int(pStmt, 0);
    if( zStatus
     && (sqlite3_stricmp(zStatus, "conflict")==0
      || sqlite3_stricmp(zStatus, "schema conflict")==0) ){
      continue;
    }
    if( !staged ){
      *pUnstaged = 1;
      break;
    }
  }
  if( rc==SQLITE_ROW || rc==SQLITE_DONE ) rc = SQLITE_OK;
  {
    int frc = sqlite3_finalize(pStmt);
    if( rc==SQLITE_OK ) rc = frc;
  }
  return rc;
}

/* Drop the conflicted working-set blob, then delete the temp branch and
** return the session to the pre-rebase branch. */
static int rebaseAbortPausedSession(sqlite3 *db){
  const char *zOrigConst = 0;
  const char *zReturnConst = 0;
  char *zOrig = 0;
  char *zReturn = 0;
  char *zWorking = 0;
  ProllyHash head;
  ProllyHash empty;
  DoltliteCommit c;
  RebaseAbortRefsCtx abortCtx;
  int rc;

  memset(&head, 0, sizeof(head));
  memset(&empty, 0, sizeof(empty));
  memset(&c, 0, sizeof(c));
  doltliteGetSessionRebaseState(db, 0, 0, 0, &zOrigConst, &zReturnConst);
  if( !zOrigConst || !zOrigConst[0] ) return SQLITE_ERROR;
  zOrig = sqlite3_mprintf("%s", zOrigConst);
  if( zReturnConst && zReturnConst[0] ){
    zReturn = sqlite3_mprintf("%s", zReturnConst);
    if( !zReturn ){
      sqlite3_free(zOrig);
      return SQLITE_NOMEM;
    }
  }
  zWorking = rebaseBuildWorkingBranchName(zOrig);
  if( !zOrig || !zWorking ){
    sqlite3_free(zOrig);
    sqlite3_free(zReturn);
    sqlite3_free(zWorking);
    return SQLITE_NOMEM;
  }

  doltliteGetSessionHead(db, &head);
  rc = doltliteLoadCommit(db, &head, &c);
  if( rc==SQLITE_OK ){
    rc = doltliteWriteBranchCleanWorkingState(
        db, zWorking, &c.catalogHash, &head);
  }
  doltliteCommitClear(&c);
  if( rc==SQLITE_OK ) rc = doltliteSetSessionConflictsCatalog(db, &empty);
  if( rc==SQLITE_OK ) rc = doltliteSetSessionPendingReplayCommit(db, 0);
  if( rc==SQLITE_OK ) rc = doltliteClearSessionMergeState(db);
  if( rc==SQLITE_OK ) rc = doltliteClearSessionRebaseState(db);
  if( rc==SQLITE_OK ){
    memset(&abortCtx, 0, sizeof(abortCtx));
    abortCtx.zOrigBranch = zOrig;
    abortCtx.zReturnBranch = zReturn;
    abortCtx.zWorkingBranch = zWorking;
    rc = doltliteMutateRefs(db, rebaseAbortLinearRefs, &abortCtx);
  }
  if( rc==SQLITE_OK ) rc = rebaseRestoreBranchState(db, zOrig);
  sqlite3_free(zOrig);
  sqlite3_free(zReturn);
  sqlite3_free(zWorking);
  return rc;
}

static int rebaseStripPlanFromCatalog(
  sqlite3 *db,
  const ProllyHash *pWorkingCat,
  ProllyHash *pCat
){
  ChunkStore *cs = doltliteGetChunkStore(db);
  struct TableEntry *aStaged = 0;
  struct TableEntry *aWorking = 0;
  struct TableEntry *pStagedMaster = 0;
  struct TableEntry *pWorkMaster = 0;
  ProllyHash newMasterRoot;
  u8 *buf = 0;
  int nBuf = 0;
  int nStaged = 0;
  int nWorking = 0;
  int idx = -1;
  int i;
  int rc;
  const char *zPlan = "dolt_rebase";

  if( !cs || !pCat || prollyHashIsEmpty(pCat) ) return SQLITE_OK;
  rc = doltliteLoadCatalog(db, pCat, &aStaged, &nStaged, 0);
  if( rc!=SQLITE_OK ) return rc;
  for(i=0; i<nStaged; i++){
    if( aStaged[i].iTable>1 && aStaged[i].zName
     && sqlite3_stricmp(aStaged[i].zName, zPlan)==0 ){
      idx = i;
      break;
    }
  }
  if( idx<0 ){
    doltliteFreeCatalog(aStaged, nStaged);
    return SQLITE_OK;
  }
  sqlite3_free(aStaged[idx].zName);
  if( idx+1<nStaged ){
    memmove(&aStaged[idx], &aStaged[idx+1],
            (nStaged-idx-1)*(int)sizeof(struct TableEntry));
  }
  nStaged--;
  rc = doltliteLoadCatalog(db, pWorkingCat, &aWorking, &nWorking, 0);
  if( rc==SQLITE_OK ){
    pWorkMaster = doltliteFindTableByNumber(aWorking, nWorking, 1);
    pStagedMaster = doltliteFindTableByNumber(aStaged, nStaged, 1);
    if( !pWorkMaster || !pStagedMaster ){
      rc = SQLITE_CORRUPT;
    }
  }
  if( rc==SQLITE_OK ){
    rc = doltliteBuildNamedStageMasterRoot(db,
        &pWorkMaster->root, pWorkMaster->flags,
        &pStagedMaster->root, pStagedMaster->flags,
        &zPlan, 1, aStaged, nStaged, 0, &newMasterRoot, 0);
  }
  if( rc==SQLITE_OK ){
    pStagedMaster->root = newMasterRoot;
    rc = doltliteSerializeCatalogEntries(db, aStaged, nStaged, &buf, &nBuf);
  }
  if( rc==SQLITE_OK ){
    rc = chunkStorePut(cs, buf, nBuf, pCat);
  }
  sqlite3_free(buf);
  doltliteFreeCatalog(aWorking, nWorking);
  doltliteFreeCatalog(aStaged, nStaged);
  return rc;
}

/* Commit what the user resolved for the paused step. Squash and fixup
** amend the commit before it, as the step itself would have. */
static int rebaseCommitResolvedStep(
  sqlite3 *db,
  sqlite3_context *context,
  const RebasePlanRow *pRow,
  int keepEmpty,
  int *pCommitted,
  int *pbErrReported
){
  ProllyHash cat;
  ProllyHash workingCat;
  ProllyHash headCat;
  ProllyHash curHead;
  ProllyHash newCommit;
  int rc;

  *pCommitted = 0;
  if( pbErrReported ) *pbErrReported = 0;
  memset(&cat, 0, sizeof(cat));
  memset(&workingCat, 0, sizeof(workingCat));
  memset(&headCat, 0, sizeof(headCat));
  memset(&curHead, 0, sizeof(curHead));
  memset(&newCommit, 0, sizeof(newCommit));
  rc = doltliteFlushCatalogToHash(db, &workingCat);
  if( rc!=SQLITE_OK ) return rc;
  rc = doltliteGetHeadCatalogHash(db, &headCat);
  if( rc!=SQLITE_OK ) return rc;
  doltliteGetSessionStaged(db, &cat);
  if( prollyHashIsEmpty(&cat) ){
    cat = headCat;
  }
  rc = rebaseStripPlanFromCatalog(db, &workingCat, &cat);
  if( rc!=SQLITE_OK ) return rc;
  if( prollyHashIsEmpty(&cat)
   || (!keepEmpty && prollyHashCompare(&cat, &headCat)==0) ){
    return SQLITE_OK;
  }
  rc = doltliteCommitValidateForeignKeyParents(db, context, &cat);
  if( rc!=SQLITE_OK ){
    if( pbErrReported ) *pbErrReported = 1;
    return rc;
  }
  doltliteGetSessionHead(db, &curHead);
  if( strcmp(pRow->zAction, "squash")==0
   || strcmp(pRow->zAction, "fixup")==0 ){
    DoltliteCommit prev, replay;
    memset(&prev, 0, sizeof(prev));
    memset(&replay, 0, sizeof(replay));
    rc = doltliteLoadCommit(db, &curHead, &prev);
    if( rc==SQLITE_OK && strcmp(pRow->zAction, "squash")==0 ){
      rc = doltliteLoadCommit(db, &pRow->commitHash, &replay);
    }
    if( rc==SQLITE_OK ){
      rc = rebaseAmendStep(db, &curHead, &cat, &workingCat, &prev,
          strcmp(pRow->zAction, "squash")==0
            ? (replay.zMessage ? replay.zMessage : "") : 0);
    }
    doltliteCommitClear(&prev);
    doltliteCommitClear(&replay);
    if( rc==SQLITE_OK ) *pCommitted = 1;
    return rc;
  }
  {
    DoltliteCommit replayC;
    const char *zMsg = pRow->zCommitMessage;
    memset(&replayC, 0, sizeof(replayC));
    if( !prollyHashIsEmpty(&pRow->commitHash) ){
      rc = doltliteLoadCommit(db, &pRow->commitHash, &replayC);
      if( rc!=SQLITE_OK ){
        doltliteCommitClear(&replayC);
        return rc;
      }
      zMsg = replayC.zMessage;
      if( pRow->zAction && strcmp(pRow->zAction, "reword")==0
       && pRow->zCommitMessage && pRow->zCommitMessage[0] ){
        zMsg = pRow->zCommitMessage;
      }
    }
    rc = doltliteCreateAndStoreCommit(
        db, &curHead, &cat, zMsg ? zMsg : "",
        0, 0, 0, 0, &newCommit);
    doltliteCommitClear(&replayC);
  }
  if( rc!=SQLITE_OK ) return rc;
  rc = rebaseAdvanceWorkingBranch(db, &curHead, &newCommit, &cat, &workingCat);
  if( rc==SQLITE_OK ) *pCommitted = 1;
  return rc;
}

/* The edited step is no longer in the plan. Commit staged work as a new
** commit with that step's message, then let continue replay the rest.
** A clean tree, including one just amended, commits nothing. */
static int rebaseCommitEditedStaged(
  sqlite3 *db,
  sqlite3_context *context,
  int *pbErrReported
){
  DoltliteCommit src;
  RebasePlanRow row;
  ProllyHash srcHash;
  ProllyHash curHead;
  int committed = 0;
  int rc;

  if( pbErrReported ) *pbErrReported = 0;
  memset(&src, 0, sizeof(src));
  memset(&row, 0, sizeof(row));
  memset(&srcHash, 0, sizeof(srcHash));
  memset(&curHead, 0, sizeof(curHead));
  doltliteGetSessionRebaseEditCommit(db, &srcHash);
  if( prollyHashIsEmpty(&srcHash) ){
    doltliteGetSessionHead(db, &srcHash);
  }
  rc = doltliteLoadCommit(db, &srcHash, &src);
  if( rc!=SQLITE_OK ){
    doltliteCommitClear(&src);
    doltliteGetSessionHead(db, &curHead);
    if( prollyHashCompare(&curHead, &srcHash)==0 ) return rc;
    rc = doltliteLoadCommit(db, &curHead, &src);
    if( rc!=SQLITE_OK ){
      doltliteCommitClear(&src);
      return rc;
    }
  }
  row.zAction = "pick";
  row.zCommitMessage = src.zMessage ? src.zMessage : "";
  rc = rebaseCommitResolvedStep(db, context, &row, 0, &committed, pbErrReported);
  doltliteCommitClear(&src);
  (void)committed;
  return rc;
}

static void rebaseResultDataConflict(
  sqlite3_context *context,
  const char *zHash,
  const char *zMessage
){
  char *zErr = sqlite3_mprintf(
      "data conflict detected while rebasing commit %s (%s). \n\n"
      "Resolve the conflicts and remove them from the "
      "dolt_conflicts_<table> tables, "
      "then continue the rebase by calling dolt_rebase('--continue')",
      zHash ? zHash : "", zMessage ? zMessage : "");
  if( zErr ){
    sqlite3_result_error(context, zErr, -1);
    sqlite3_free(zErr);
  }else{
    sqlite3_result_error_nomem(context);
  }
}

static int rebaseValidatePlan(
  sqlite3 *db,
  sqlite3_context *context,
  const RebasePlanRow *aPlan,
  int nPlan,
  int seenAnchor,
  int bPaused
){
  int i;
  int rc;

  /* Unknown plan verbs (typos in dolt_rebase.action) are not silent picks.
  ** Stay in progress and name the action so --continue can retry. */
  for(i=0; i<nPlan; i++){
    const char *zAct = aPlan[i].zAction;
    if( strcmp(zAct,"pick")!=0 && strcmp(zAct,"reword")!=0
     && strcmp(zAct,"squash")!=0 && strcmp(zAct,"fixup")!=0
     && strcmp(zAct,"drop")!=0 && strcmp(zAct,"edit")!=0 ){
      char *zMsg = sqlite3_mprintf(
          "unknown rebase action \"%s\": expected pick, reword, squash, "
          "fixup, drop or edit", zAct);
      if( zMsg ){
        sqlite3_result_error(context, zMsg, -1);
        sqlite3_free(zMsg);
      }else{
        sqlite3_result_error_nomem(context);
      }
      return SQLITE_ERROR;
    }
  }

  /* During a conflict/CV pause, row 0 is the paused step whose resolution is
  ** currently in the working set; it cannot be dropped into row 1. */
  if( bPaused && nPlan>0 ){
    if( strcmp(aPlan[0].zAction, "drop")==0 ){
      sqlite3_result_error(context,
        "cannot drop the currently paused rebase step", -1);
      return SQLITE_ERROR;
    }
    if( strcmp(aPlan[0].zAction, "squash")==0
     || strcmp(aPlan[0].zAction, "fixup")==0 ){
      ProllyHash curHead;
      DoltliteCommit headC;
      memset(&curHead, 0, sizeof(curHead));
      memset(&headC, 0, sizeof(headC));
      doltliteGetSessionHead(db, &curHead);
      rc = doltliteLoadCommit(db, &curHead, &headC);
      if( rc!=SQLITE_OK ){
        doltliteCommitClear(&headC);
        sqlite3_result_error_code(context, rc);
        return rc;
      }
      if( doltliteCommitParentCount(&headC)==0 ){
        doltliteCommitClear(&headC);
        sqlite3_result_error(context,
          "first non-drop action must be pick or reword", -1);
        return SQLITE_ERROR;
      }
      doltliteCommitClear(&headC);
    }
    seenAnchor = 1;
  }

  /* Squash and fixup amend the commit before them, so a pick, reword,
  ** or edit has to come first. */
  for(i=0; i<nPlan; i++){
    const char *zAct = aPlan[i].zAction;
    if( strcmp(zAct, "pick")==0 || strcmp(zAct, "reword")==0
     || strcmp(zAct, "edit")==0 ){
      seenAnchor = 1;
    }else if( (strcmp(zAct, "squash")==0 || strcmp(zAct, "fixup")==0)
           && !seenAnchor ){
      sqlite3_result_error(context,
        "first non-drop action must be pick or reword", -1);
      return SQLITE_ERROR;
    }
  }

  for(i=0; i<nPlan; i++){
    DoltliteCommit commit;
    int nParents;
    memset(&commit, 0, sizeof(commit));
    rc = doltliteLoadCommit(db, &aPlan[i].commitHash, &commit);
    if( rc!=SQLITE_OK ){
      doltliteCommitClear(&commit);
      if( rc==SQLITE_NOTFOUND || rc==SQLITE_CORRUPT ){
        char zHex[PROLLY_HASH_SIZE*2+1];
        char *zMsg;
        doltliteHashToHex(&aPlan[i].commitHash, zHex);
        zMsg = sqlite3_mprintf("invalid commit hash: %s", zHex);
        if( zMsg ){
          sqlite3_result_error(context, zMsg, -1);
          sqlite3_free(zMsg);
        }else{
          sqlite3_result_error_nomem(context);
        }
      }else{
        sqlite3_result_error_code(context, rc);
      }
      return rc;
    }
    nParents = doltliteCommitParentCount(&commit);
    doltliteCommitClear(&commit);
    if( strcmp(aPlan[i].zAction, "drop")!=0 ){
      if( nParents==0 ){
        sqlite3_result_error(context, "cannot rebase the initial commit", -1);
        return SQLITE_ERROR;
      }
      if( nParents>1 ){
        sqlite3_result_error(context,
            "rebasing a merge commit is not supported", -1);
        return SQLITE_ERROR;
      }
    }
  }

  return SQLITE_OK;
}

/* Replay plan rows after the paused step. A later conflict or violation
** inside BEGIN pauses again. Anything else asks the caller to abort. */
static int rebaseReplayPausedTail(
  sqlite3 *db,
  sqlite3_context *context,
  RebasePlanRow *aPlan,
  int iStart,
  int nPlan,
  int keepEmpty,
  int hasReplayedCommit,
  const ProllyHash *pOrigCat,
  const ProllyHash *pOrigHead,
  const char *zOrig,
  const char *zReturn,
  int *pbPaused
){
  int i;

  *pbPaused = 0;
  for(i=iStart; i<nPlan; i++){
    int nConflicts = 0;
    int nViolations = 0;
    ProllyHash headBefore;
    ProllyHash headAfter;
    char *zApplyErr = 0;
    int rc;
    memset(&headBefore, 0, sizeof(headBefore));
    memset(&headAfter, 0, sizeof(headAfter));
    doltliteGetSessionHead(db, &headBefore);
    rc = rebaseReplayStep(db, context, &aPlan[i], keepEmpty,
                          hasReplayedCommit,
                          &nConflicts, &nViolations, &zApplyErr);
    sqlite3_free(zApplyErr);
    if( rc!=SQLITE_OK ) return rc;
    if( nConflicts>0 || nViolations>0 ){
      if( doltliteVcTxnMode(db)!=DOLTLITE_VC_TXN_PLAIN ){
        return SQLITE_CONSTRAINT;
      }
      if( !hasReplayedCommit
       && (strcmp(aPlan[i].zAction, "squash")==0
        || strcmp(aPlan[i].zAction, "fixup")==0) ){
        char *zPick = sqlite3_mprintf("pick");
        if( !zPick ) return SQLITE_NOMEM;
        sqlite3_free(aPlan[i].zAction);
        aPlan[i].zAction = zPick;
      }
      rc = doltliteSetSessionPendingReplayCommit(db, 0);
      if( rc==SQLITE_OK ) rc = rebaseWritePlanRows(db, aPlan+i, nPlan-i);
      if( rc==SQLITE_OK ) rc = rebaseAnchorPauseBaseline(db);
      if( rc!=SQLITE_OK ) return rc;
      {
        char zHex[PROLLY_HASH_SIZE*2+1];
        doltliteHashToHex(&aPlan[i].commitHash, zHex);
        rebaseResultDataConflict(context, zHex,
            aPlan[i].zCommitMessage ? aPlan[i].zCommitMessage : "");
      }
      *pbPaused = 1;
      return SQLITE_OK;
    }
    doltliteGetSessionHead(db, &headAfter);
    if( prollyHashCompare(&headBefore, &headAfter)!=0 ){
      hasReplayedCommit = 1;
    }
    if( strcmp(aPlan[i].zAction, "edit")==0 ){
      int bEditPause = 0;
      rc = rebasePauseIfEdit(db, context, &aPlan[i], aPlan+i+1, nPlan-i-1,
                             &headBefore, pOrigCat, pOrigHead, zOrig, zReturn,
                             keepEmpty, &bEditPause);
      if( rc!=SQLITE_OK ) return rc;
      if( bEditPause ){
        *pbPaused = 1;
        return SQLITE_OK;
      }
    }
  }
  return SQLITE_OK;
}

static int rebaseFinishPaused(
  sqlite3 *db,
  const char *zOrig,
  const char *zReturn,
  const char *zWorking
){
  ProllyHash expectedOrig;
  ProllyHash expectedOrigCat;
  ProllyHash curHead;
  ProllyHash curCat;
  ProllyHash empty;
  RebaseFinalizeRefsCtx refsCtx;
  int rc;

  memset(&expectedOrig, 0, sizeof(expectedOrig));
  memset(&expectedOrigCat, 0, sizeof(expectedOrigCat));
  memset(&curHead, 0, sizeof(curHead));
  memset(&curCat, 0, sizeof(curCat));
  memset(&empty, 0, sizeof(empty));
  doltliteGetSessionRebaseState(db, 0, &expectedOrigCat, &expectedOrig, 0, 0);
  doltliteGetSessionHead(db, &curHead);
  rc = doltliteFlushCatalogToHash(db, &curCat);
  if( rc!=SQLITE_OK ) return rc;
  rc = doltliteWriteBranchCleanWorkingState(db, zWorking, &curCat, &curHead);
  if( rc!=SQLITE_OK ) return rc;

  memset(&refsCtx, 0, sizeof(refsCtx));
  refsCtx.zOrigBranch = zOrig;
  refsCtx.zReturnBranch = zReturn;
  refsCtx.zWorkingBranch = zWorking;
  refsCtx.pExpectedOrigHead = &expectedOrig;
  refsCtx.pExpectedOrigCat = &expectedOrigCat;
  refsCtx.pCurHead = &curHead;
  refsCtx.pCurCat = &curCat;
  {
    DoltliteBranchExpectation expected[2];
    expected[0].zBranch = zOrig;
    expected[0].pTip = &expectedOrig;
    expected[1].zBranch = zWorking;
    expected[1].pTip = &curHead;
    doltliteTestCrashFinalize("rebase");
    rc = doltliteMutateRefsExpected(
        db, expected, 2, rebaseFinalizeLinearRefs, &refsCtx);
  }
  if( rc!=SQLITE_OK ) return rc;
  rc = doltliteSetSessionConflictsCatalog(db, &empty);
  if( rc==SQLITE_OK ) rc = doltliteSetSessionPendingReplayCommit(db, 0);
  if( rc==SQLITE_OK ) rc = doltliteClearSessionRebaseState(db);
  if( rc==SQLITE_OK ) rc = rebaseRestoreBranchState(db, zOrig);
  if( rc!=SQLITE_OK ) return rc;
  return doltliteVcSealEnclosingTxn(db);
}

static void doltliteRebasePausedAbort(
  sqlite3_context *context,
  sqlite3 *db
){
  const char *zOrigConst = 0;
  int rc;
  doltliteGetSessionRebaseState(db, 0, 0, 0, &zOrigConst, 0);
  if( rebaseRejectAttachedBranch(context, db, zOrigConst) ) return;
  rc = rebaseAbortPausedSession(db);
  if( rc!=SQLITE_OK ){
    rebaseResultRecoveryFailure(context, rc);
  }else{
    sqlite3_result_text(context,
        "Interactive rebase aborted", -1, SQLITE_STATIC);
  }
}

static void doltliteRebasePausedContinue(
  sqlite3_context *context,
  sqlite3 *db
){
  const char *zOrigConst = 0;
  const char *zReturnConst = 0;
  char zPauseOrig[WS_REBASE_BRANCH_LEN];
  char zPauseReturn[WS_REBASE_BRANCH_LEN];
  char *zOrig = 0;
  char *zWorking = 0;
  char *zNames = 0;
  char *zErr = 0;
  char *zPlanErr = 0;
  RebasePlanRow *aPlan = 0;
  int nPlan = 0;
  int unstaged = 0;
  int bDropped = 0;
  int committed = 0;
  int pausedAgain = 0;
  int keepEmpty = 0;
  int hasReplayedCommit = 0;
  int rc;
  ProllyHash pauseCat;
  ProllyHash pauseHead;

  memset(&pauseCat, 0, sizeof(pauseCat));
  memset(&pauseHead, 0, sizeof(pauseHead));
  zPauseOrig[0] = 0;
  zPauseReturn[0] = 0;
  /* Copy the rebase identity before replay. A later commit can free the
  ** session strings while this transaction still owns the pause. */
  doltliteGetSessionRebaseState(db, 0, &pauseCat, &pauseHead,
                                &zOrigConst, &zReturnConst);
  if( !zOrigConst || !zOrigConst[0]
   || !zReturnConst || !zReturnConst[0] ){
    sqlite3_result_error(context, "no rebase in progress", -1);
    return;
  }
  sqlite3_snprintf(sizeof(zPauseOrig), zPauseOrig, "%s", zOrigConst);
  sqlite3_snprintf(sizeof(zPauseReturn), zPauseReturn, "%s", zReturnConst);
  zOrig = sqlite3_mprintf("%s", zPauseOrig);
  zWorking = rebaseBuildWorkingBranchName(zOrig);
  if( !zOrig || !zWorking ){
    sqlite3_free(zOrig);
    sqlite3_free(zWorking);
    sqlite3_result_error_nomem(context);
    return;
  }
  if( rebaseRejectAttachedBranch(context, db, zOrig) ){
    sqlite3_free(zOrig);
    sqlite3_free(zWorking);
    return;
  }

  if( doltliteSessionHasUnresolvedConflicts(db) ){
    rc = rebaseFormatConflictTables(db, &zNames);
    sqlite3_free(zOrig);
    sqlite3_free(zWorking);
    if( rc!=SQLITE_OK ){
      sqlite3_result_error_code(context, rc);
      return;
    }
    zErr = sqlite3_mprintf(
        "conflicts detected in tables %s; resolve conflicts before "
        "continuing the rebase",
        (zNames && zNames[0]) ? zNames : "?");
    sqlite3_free(zNames);
    if( zErr ){
      sqlite3_result_error(context, zErr, -1);
      sqlite3_free(zErr);
    }else{
      sqlite3_result_error_nomem(context);
    }
    return;
  }

  {
    ProllyHash cv;
    doltliteGetSessionConstraintViolationsCatalog(db, &cv);
    if( !prollyHashIsEmpty(&cv) ){
      sqlite3_free(zOrig);
      sqlite3_free(zWorking);
      sqlite3_result_error(context,
          "constraint violations remain; resolve them and remove them from "
          "the dolt_constraint_violations_<table> tables before continuing "
          "the rebase", -1);
      return;
    }
  }

  rc = rebaseHasUnstagedResolution(db, &unstaged);
  if( rc!=SQLITE_OK ){
    sqlite3_free(zOrig);
    sqlite3_free(zWorking);
    sqlite3_result_error_code(context, rc);
    return;
  }
  if( unstaged ){
    sqlite3_free(zOrig);
    sqlite3_free(zWorking);
    sqlite3_result_error(context,
        "cannot continue a rebase with unstaged changes. "
        "Use dolt_add() to stage tables and then continue the rebase",
        -1);
    return;
  }

  rc = doltliteValidateRebasePlanTable(db, &zPlanErr);
  if( rc!=SQLITE_OK ){
    sqlite3_free(zOrig);
    sqlite3_free(zWorking);
    if( zPlanErr ){
      sqlite3_result_error(context, zPlanErr, -1);
    }else{
      sqlite3_result_error_code(context, rc);
    }
    sqlite3_free(zPlanErr);
    return;
  }

  rc = rebaseReadPlan(db, &aPlan, &nPlan);
  if( rc!=SQLITE_OK ){
    sqlite3_free(zOrig);
    sqlite3_free(zWorking);
    if( rc==SQLITE_CONSTRAINT_NOTNULL ){
      sqlite3_result_error(context,
        "dolt_rebase.commit_message must not be NULL", -1);
    }else if( rc==SQLITE_CONSTRAINT_DATATYPE ){
      sqlite3_result_error(context,
        "dolt_rebase.rebase_order must be a number", -1);
    }else{
      sqlite3_result_error_code(context, rc);
    }
    return;
  }

  if( nPlan==0 ){
    int dirty = 0;
    rc = rebaseHasUncommittedChanges(db, &dirty);
    if( rc!=SQLITE_OK ){
      rebaseFreePlan(aPlan, nPlan);
      sqlite3_free(zOrig);
      sqlite3_free(zWorking);
      sqlite3_result_error_code(context, rc);
      return;
    }
    if( dirty ){
      rebaseFreePlan(aPlan, nPlan);
      sqlite3_free(zOrig);
      sqlite3_free(zWorking);
      sqlite3_result_error(context,
        "cannot continue a paused rebase with an empty plan while staged "
        "changes remain", -1);
      return;
    }
  }else{
    rc = rebaseValidatePlan(db, context, aPlan, nPlan, 0, 1);
    if( rc!=SQLITE_OK ){
      rebaseFreePlan(aPlan, nPlan);
      sqlite3_free(zOrig);
      sqlite3_free(zWorking);
      return;
    }
  }

  keepEmpty = (doltliteGetSessionRebaseFlags(db) & WS_REBASE_FLAG_EMPTY_KEEP)!=0;

  {
    int bErrReported = 0;
    rc = rebaseDropPlan(db);
    if( rc==SQLITE_OK ) bDropped = 1;
    if( rc==SQLITE_OK && nPlan>0 ){
      rc = rebaseCommitResolvedStep(db, context, &aPlan[0], keepEmpty,
                                    &committed, &bErrReported);
    }
    if( rc!=SQLITE_OK ){
      if( bDropped ){
        (void)rebaseWritePlanRows(db, aPlan, nPlan);
      }
      rebaseFreePlan(aPlan, nPlan);
      sqlite3_free(zOrig);
      sqlite3_free(zWorking);
      if( !bErrReported ){
        sqlite3_result_error_code(context, rc);
      }
      return;
    }
  }

  if( nPlan>0 && committed
   && aPlan[0].zAction && strcmp(aPlan[0].zAction, "edit")==0 ){
    rc = rebaseEnterEditPause(
        db, context, aPlan + 1, nPlan - 1, &aPlan[0],
        &pauseCat, &pauseHead, zPauseOrig, zPauseReturn, keepEmpty);
    if( rc!=SQLITE_OK ){
      int arc = rebaseAbortPausedSession(db);
      rebaseFreePlan(aPlan, nPlan);
      sqlite3_free(zOrig);
      sqlite3_free(zWorking);
      if( arc!=SQLITE_OK ){
        rebaseResultRecoveryFailure(context, arc);
      }else{
        doltliteCommandKeepEffects(db);
        doltliteVcResultErrorCode(context, db,
            "rebase failed — branch restored to pre-rebase state", rc);
      }
      return;
    }
    rebaseFreePlan(aPlan, nPlan);
    sqlite3_free(zOrig);
    sqlite3_free(zWorking);
    return;
  }

  hasReplayedCommit = committed
      || (nPlan>0 && (strcmp(aPlan[0].zAction, "squash")==0
                   || strcmp(aPlan[0].zAction, "fixup")==0));

  rc = rebaseReplayPausedTail(
      db, context, aPlan, nPlan>0 ? 1 : 0, nPlan,
      keepEmpty, hasReplayedCommit,
      &pauseCat, &pauseHead, zPauseOrig, zPauseReturn, &pausedAgain);
  if( pausedAgain ){
    rebaseFreePlan(aPlan, nPlan);
    sqlite3_free(zOrig);
    sqlite3_free(zWorking);
    return;
  }
  if( rc!=SQLITE_OK ){
    int arc = rebaseAbortPausedSession(db);
    rebaseFreePlan(aPlan, nPlan);
    sqlite3_free(zOrig);
    sqlite3_free(zWorking);
    if( arc!=SQLITE_OK ){
      rebaseResultRecoveryFailure(context, arc);
      return;
    }
    doltliteCommandKeepEffects(db);
    if( rc==SQLITE_CONSTRAINT ){
      doltliteVcResultErrorCode(context, db,
          "data conflicts from rebase — rebase has been aborted", rc);
    }else{
      doltliteVcResultErrorCode(context, db,
          "rebase failed — branch restored to pre-rebase state", rc);
    }
    return;
  }

  rc = rebaseFinishPaused(db, zOrig, zPauseReturn, zWorking);
  rebaseFreePlan(aPlan, nPlan);
  if( rc!=SQLITE_OK ){
    if( rebaseSessionIsPaused(db) ){
      (void)rebaseWritePlanRows(db, 0, 0);
    }
    sqlite3_free(zOrig);
    sqlite3_free(zWorking);
    sqlite3_result_error_code(context, rc);
    return;
  }
  {
    char *zOk = sqlite3_mprintf(
        "Successfully rebased and updated refs/heads/%s", zOrig);
    sqlite3_free(zOrig);
    sqlite3_free(zWorking);
    if( zOk ) sqlite3_result_text(context, zOk, -1, sqlite3_free);
    else sqlite3_result_text(context, "Successfully rebased", -1, SQLITE_STATIC);
  }
}

/* A --continue that died after its claim left the working branch with its
** flags clear and nothing else will ever finish or discard it. A live
** continue holds the graph lock this command holds, so a claim seen here
** was abandoned. DONE when there is nothing to recover. */
static int rebaseAbortAbandonedClaim(sqlite3 *db){
  char *zWorking = 0;
  char *zOrig = 0;
  char *zReturn = 0;
  u8 flags = 0;
  int claimed = 0;
  int origMissing = 0;
  int rc;

  rc = rebaseSessionWorkingNames(db, &zWorking, &zOrig);
  if( rc==SQLITE_OK && zWorking ){
    rc = rebaseWorkingBranchClaimed(db, zWorking, zOrig, &claimed);
  }
  if( rc!=SQLITE_OK || !claimed ) goto abandon_done;
  {
    char *zField = 0;
    rc = doltliteBranchWorkingSetRebaseOrig(db, zWorking, &flags, &zField,
                                            &zReturn);
    sqlite3_free(zField);
  }
  if( rc!=SQLITE_OK ) goto abandon_done;
  rc = rebaseCleanupAfterClaim(db, zOrig, zWorking, &origMissing);
  if( zReturn && zReturn[0] ){
    int rc2 = rebaseRestoreReturnBranchWorkingState(db, zReturn);
    rebaseKeepFirstError(&rc, rc2);
  }
  {
    int rc2 = doltlitePersistWorkingSet(db);
    rebaseKeepFirstError(&rc, rc2);
  }
  {
    int rc2 = doltliteVcSealBranchStyleTxn(db);
    rebaseKeepFirstError(&rc, rc2);
  }

abandon_done:
  sqlite3_free(zWorking);
  sqlite3_free(zOrig);
  sqlite3_free(zReturn);
  if( rc==SQLITE_OK && !claimed ) rc = SQLITE_DONE;
  return rc;
}

static void doltliteRebaseInteractiveAbort(
  sqlite3_context *context,
  sqlite3 *db
){
  ChunkStore *cs = doltliteGetChunkStore(db);
  u8 isRebasing = 0;
  const char *zOrigBranchConst = 0;
  const char *zReturnBranchConst = 0;
  char *zReturnBranch = 0;
  char *zOrigBranch = 0;
  char *zWorking = 0;
  int rc;
  int origMissing = 0;

  if( rebaseSessionIsPaused(db) ){
    doltliteRebasePausedAbort(context, db);
    return;
  }

  rc = rebaseAdoptPersistedRebase(context, db);
  if( rc==SQLITE_LOCKED ) return;
  if( rc==SQLITE_DONE ){
    rc = rebaseAbortAbandonedClaim(db);
    if( rc==SQLITE_OK ){
      sqlite3_result_text(context, "Interactive rebase aborted", -1,
                          SQLITE_STATIC);
    }else if( rc==SQLITE_DONE ){
      sqlite3_result_error(context, "no rebase in progress", -1);
    }else{
      rebaseResultRecoveryFailure(context, rc);
    }
    return;
  }
  if( rc!=SQLITE_OK ){
    sqlite3_result_error_code(context, rc);
    return;
  }
  doltliteGetSessionRebaseState(db, &isRebasing, 0, 0,
                                &zOrigBranchConst, &zReturnBranchConst);
  if( !isRebasing || !zOrigBranchConst || !zReturnBranchConst ){
    sqlite3_result_error(context, "no rebase in progress", -1);
    return;
  }
  zOrigBranch = sqlite3_mprintf("%s", zOrigBranchConst);
  zReturnBranch = sqlite3_mprintf("%s", zReturnBranchConst);
  zWorking = rebaseBuildWorkingBranchName(zOrigBranchConst);
  if( !zReturnBranch || !zWorking || !zOrigBranch ){
    sqlite3_free(zReturnBranch);
    sqlite3_free(zWorking);
    sqlite3_free(zOrigBranch);
    sqlite3_result_error_code(context, SQLITE_NOMEM);
    return;
  }
  if( rebaseRejectAttachedBranch(context, db, zOrigBranch) ){
    sqlite3_free(zReturnBranch);
    sqlite3_free(zWorking);
    sqlite3_free(zOrigBranch);
    return;
  }

  /* Names before claim clears session rebase state. */
  rc = rebaseClaimActiveEnd(db, zWorking);
  if( rc==SQLITE_DONE ){
    sqlite3_free(zReturnBranch);
    sqlite3_free(zWorking);
    sqlite3_free(zOrigBranch);
    sqlite3_result_error(context, "no rebase in progress", -1);
    return;
  }
  if( rc!=SQLITE_OK ){
    /* Only claim returns DONE when a durable read showed isRebasing clear.
    ** Any other error is recovery failure. */
    sqlite3_free(zReturnBranch);
    sqlite3_free(zWorking);
    sqlite3_free(zOrigBranch);
    rebaseResultRecoveryFailure(context, rc);
    return;
  }

  rc = rebaseDropPlan(db);
  if( rc!=SQLITE_OK ){
    sqlite3_free(zReturnBranch);
    sqlite3_free(zWorking);
    sqlite3_free(zOrigBranch);
    rebaseResultRecoveryFailure(context, rc);
    return;
  }

  rc = rebaseCleanupAfterClaim(db, zOrigBranch, zWorking, &origMissing);
  if( cs && zReturnBranch && zReturnBranch[0] ){
    int rc2 = rebaseRestoreReturnBranchWorkingState(db, zReturnBranch);
    rebaseKeepFirstError(&rc, rc2);
  }
  {
    int rc2 = doltlitePersistWorkingSet(db);
    rebaseKeepFirstError(&rc, rc2);
  }
  {
    int rc2 = doltliteVcSealBranchStyleTxn(db);
    rebaseKeepFirstError(&rc, rc2);
  }
  if( rc!=SQLITE_OK ){
    sqlite3_free(zReturnBranch);
    sqlite3_free(zWorking);
    sqlite3_free(zOrigBranch);
    rebaseResultRecoveryFailure(context, rc);
    return;
  }

  if( origMissing ){
    char *zErr = sqlite3_mprintf(
        "branch not found: %s; interactive rebase aborted", zOrigBranch);
    doltliteCommandKeepEffects(db);
    if( zErr ) sqlite3_result_error(context, zErr, -1);
    else sqlite3_result_error_nomem(context);
    sqlite3_free(zErr);
  }else{
    sqlite3_result_text(context, "Interactive rebase aborted", -1, SQLITE_STATIC);
  }
  sqlite3_free(zReturnBranch);
  sqlite3_free(zWorking);
  sqlite3_free(zOrigBranch);
}

static int rebaseHasUncommittedChanges(sqlite3 *db, int *pDirty){
  sqlite3_stmt *pStmt = 0;
  int rc;
  int rc2;
  *pDirty = 0;
  rc = sqlite3_prepare_v2(db,
      "SELECT 1 FROM main.dolt_status WHERE table_name<>'dolt_rebase' LIMIT 1",
      -1, &pStmt, 0);
  if( rc!=SQLITE_OK ) return rc;
  rc = sqlite3_step(pStmt);
  if( rc==SQLITE_ROW ){
    *pDirty = 1;
    rc = SQLITE_OK;
  }else if( rc==SQLITE_DONE ){
    rc = SQLITE_OK;
  }
  rc2 = sqlite3_finalize(pStmt);
  return rc==SQLITE_OK ? rc2 : rc;
}

static void doltliteRebaseInteractiveContinue(
  sqlite3_context *context,
  sqlite3 *db
){
  ChunkStore *cs = doltliteGetChunkStore(db);
  u8 isRebasing = 0;
  const char *zOrigBranchConst = 0;
  const char *zReturnBranchConst = 0;
  char *zReturnBranch = 0;
  char *zOrigBranch = 0;
  char *zWorking = 0;
  RebasePlanRow *aPlan = 0;
  int nPlan = 0;
  int rc;
  int rc2;
  int recoveryRc;
  int stateRc;
  int rebaseActive = 1;
  int i;
  int bPlanDropped = 0;
  int bEditPlanDropped = 0;
  int dirty = 0;
  int keepEmpty = 0;
  int wasEdit = 0;
  int hasReplayedCommit = 0;
  ProllyHash curCat;
  ProllyHash curHead;
  ProllyHash preReplayHead;
  ProllyHash preReplayCat;
  ProllyHash savedEditCommit;
  ProllyHash expectedOrigHead;
  ProllyHash preRebaseCat;
  RebaseFinalizeRefsCtx refsCtx;
  char *zPlanErr = 0;
  char *zReplayErr = 0;
  char *zPrevBranch = 0;

  if( rebaseSessionIsPaused(db) ){
    doltliteRebasePausedContinue(context, db);
    return;
  }

  memset(&curCat, 0, sizeof(curCat));
  memset(&curHead, 0, sizeof(curHead));
  memset(&preReplayHead, 0, sizeof(preReplayHead));
  memset(&preReplayCat, 0, sizeof(preReplayCat));
  memset(&savedEditCommit, 0, sizeof(savedEditCommit));
  memset(&expectedOrigHead, 0, sizeof(expectedOrigHead));
  memset(&preRebaseCat, 0, sizeof(preRebaseCat));

  zPrevBranch = sqlite3_mprintf("%s", doltliteGetSessionBranch(db));
  if( !zPrevBranch ){
    sqlite3_result_error_nomem(context);
    return;
  }
  rc = rebaseAdoptPersistedRebase(context, db);
  if( rc==SQLITE_LOCKED ){
    sqlite3_free(zPrevBranch);
    return;
  }
  if( rc==SQLITE_DONE ){
    sqlite3_free(zPrevBranch);
    sqlite3_result_error(context, "no rebase in progress", -1);
    return;
  }
  if( rc!=SQLITE_OK ){
    sqlite3_free(zPrevBranch);
    sqlite3_result_error_code(context, rc);
    return;
  }
  doltliteGetSessionRebaseState(db, &isRebasing, &preRebaseCat, &expectedOrigHead,
                                &zOrigBranchConst, &zReturnBranchConst);
  if( !isRebasing || !zOrigBranchConst || !zReturnBranchConst ){
    sqlite3_free(zPrevBranch);
    sqlite3_result_error(context, "no rebase in progress", -1);
    return;
  }
  if( rebaseSessionIsPaused(db) ){
    sqlite3_free(zPrevBranch);
    doltliteRebasePausedContinue(context, db);
    return;
  }
  keepEmpty = (doltliteGetSessionRebaseFlags(db) & WS_REBASE_FLAG_EMPTY_KEEP)!=0;
  wasEdit = (doltliteGetSessionRebaseFlags(db) & WS_REBASE_FLAG_EDIT)!=0;
  if( wasEdit ) doltliteGetSessionRebaseEditCommit(db, &savedEditCommit);
  zOrigBranch = sqlite3_mprintf("%s", zOrigBranchConst);
  zReturnBranch = sqlite3_mprintf("%s", zReturnBranchConst);
  zWorking = rebaseBuildWorkingBranchName(zOrigBranchConst);
  if( !zReturnBranch || !zWorking || !zOrigBranch ){ rc = SQLITE_NOMEM; goto abort_err; }
  if( rebaseRejectAttachedBranch(context, db, zOrigBranch) ){
    goto abort_err_silent;
  }

  (void)sqlite3_exec(db, "SELECT 1 FROM main.dolt_rebase LIMIT 0", 0, 0, 0);

  rc = doltliteValidateRebasePlanTable(db, &zPlanErr);
  if( rc==SQLITE_NOTFOUND ){
    /* A rebase without a plan (an interrupted start or a non-interactive
    ** leftover) can only be aborted; leave the session where it was. */
    char *zMsg = sqlite3_mprintf("rebase on %s has no plan to continue; "
        "run dolt_rebase('--abort') to discard it", zWorking);
    if( sqlite3_stricmp(zPrevBranch, doltliteGetSessionBranch(db))!=0 ){
      (void)doltliteCheckoutBranchForRebase(db, zPrevBranch);
    }
    if( zMsg ){
      sqlite3_result_error(context, zMsg, -1);
      sqlite3_free(zMsg);
    }else{
      sqlite3_result_error_nomem(context);
    }
    sqlite3_free(zPlanErr);
    goto abort_err_silent;
  }
  if( rc!=SQLITE_OK ){
    if( zPlanErr ){
      sqlite3_result_error(context, zPlanErr, -1);
    }else{
      sqlite3_result_error_code(context, rc);
    }
    sqlite3_free(zPlanErr);
    goto abort_err_silent;
  }
  sqlite3_free(zPrevBranch);
  zPrevBranch = 0;

  rc = rebaseReadPlan(db, &aPlan, &nPlan);
  if( rc==SQLITE_CONSTRAINT_NOTNULL ){
    sqlite3_result_error(context,
      "dolt_rebase.commit_message must not be NULL", -1);
    goto abort_err_silent;
  }
  if( rc==SQLITE_CONSTRAINT_DATATYPE ){
    sqlite3_result_error(context,
      "dolt_rebase.rebase_order must be a number", -1);
    goto abort_err_silent;
  }
  if( rc!=SQLITE_OK ) goto abort_err;

  rc = rebaseValidatePlan(db, context, aPlan, nPlan, wasEdit, 0);
  if( rc!=SQLITE_OK ) goto abort_err_silent;

  if( doltliteSessionHasUnresolvedConflicts(db) ){
    char *zNames = 0;
    char *zErr = 0;
    rc = rebaseFormatConflictTables(db, &zNames);
    if( rc!=SQLITE_OK ){
      sqlite3_result_error_code(context, rc);
      goto abort_err_silent;
    }
    zErr = sqlite3_mprintf(
        "conflicts detected in tables %s; resolve conflicts before "
        "continuing the rebase",
        (zNames && zNames[0]) ? zNames : "?");
    sqlite3_free(zNames);
    if( zErr ){
      sqlite3_result_error(context, zErr, -1);
      sqlite3_free(zErr);
    }else{
      sqlite3_result_error_nomem(context);
    }
    goto abort_err_silent;
  }

  if( doltliteSessionHasConstraintViolations(db) ){
    sqlite3_result_error(context,
        "constraint violations remain; resolve them and remove them from "
        "the dolt_constraint_violations_<table> tables before continuing "
        "the rebase", -1);
    goto abort_err_silent;
  }

  if( (doltliteGetSessionRebaseFlags(db) & WS_REBASE_FLAG_EDIT)!=0 ){
    int unstaged = 0;
    int bErrReported = 0;
    rc = rebaseHasUnstagedResolution(db, &unstaged);
    if( rc!=SQLITE_OK ){
      sqlite3_result_error_code(context, rc);
      goto abort_err_silent;
    }
    if( unstaged ){
      sqlite3_result_error(context,
        "cannot continue a rebase with unstaged changes. "
        "Use dolt_add() to stage tables and then continue the rebase",
        -1);
      goto abort_err_silent;
    }
    /* Drop the plan before the commit so the new commit does not contain
    ** dolt_rebase. Replay still has aPlan. Put the plan back on failure. */
    rc = rebaseDropPlan(db);
    if( rc!=SQLITE_OK ){
      sqlite3_result_error_code(context, rc);
      goto abort_err_silent;
    }
    bEditPlanDropped = 1;
    rc = rebaseCommitEditedStaged(db, context, &bErrReported);
    if( rc!=SQLITE_OK ){
      (void)rebaseWritePlanRows(db, aPlan, nPlan);
      if( !bErrReported ){
        sqlite3_result_error_code(context, rc);
      }
      goto abort_err_silent;
    }
  }

  rc = rebaseHasUncommittedChanges(db, &dirty);
  if( rc!=SQLITE_OK ){
    if( bEditPlanDropped ) (void)rebaseWritePlanRows(db, aPlan, nPlan);
    sqlite3_result_error_code(context, rc);
    goto abort_err_silent;
  }
  if( dirty ){
    if( bEditPlanDropped ) (void)rebaseWritePlanRows(db, aPlan, nPlan);
    sqlite3_result_error(context,
      "cannot start a rebase with uncommitted changes", -1);
    goto abort_err_silent;
  }

  /* Claim before replay so a concurrent --abort loses with "no rebase
  ** in progress" rather than both failing mid-recovery. */
  rc = rebaseClaimActiveEnd(db, zWorking);
  if( rc==SQLITE_DONE ){
    sqlite3_result_error(context, "no rebase in progress", -1);
    goto abort_err_silent;
  }
  if( rc!=SQLITE_OK ){
    if( bEditPlanDropped ) (void)rebaseWritePlanRows(db, aPlan, nPlan);
    goto abort_err;
  }
  bPlanDropped = 1;

  /* Peer may still read main.dolt_rebase; a transient lock on DROP must
  ** not abort a claimed rebase. rebaseCleanupAfterClaim drops it this way. */
  rc = rebaseDropPlan(db);
  if( rc!=SQLITE_OK ) goto abort_err;

  /* Seal savepoints and enclosing BEGIN: replay constraint detection needs
  ** claim/plan-drop committed. Releasing savepoints alone leaves BEGIN open. */
  rc = doltliteVcSealActiveSavepoints(db);
  if( rc==SQLITE_OK ) rc = doltliteVcSealBranchStyleTxn(db);
  if( rc!=SQLITE_OK ) goto abort_err;

  rc = doltliteEnsureWriteTxnAndSavepoints(db);
  if( rc!=SQLITE_OK ) goto abort_err;

  rc = rebaseRefreshWorkingRefs(db);
  if( rc!=SQLITE_OK ) goto abort_err;

  rc = doltliteFlushCatalogToHash(db, &curCat);
  if( rc!=SQLITE_OK ) goto abort_err;
  doltliteGetSessionHead(db, &curHead);
  preReplayHead = curHead;
  preReplayCat = curCat;
  hasReplayedCommit = wasEdit ? 1 : 0;

  for(i=0; i<nPlan; i++){
    int nConflicts = 0;
    int nViolations = 0;
    ProllyHash headBefore;
    ProllyHash headAfter;
    memset(&headBefore, 0, sizeof(headBefore));
    memset(&headAfter, 0, sizeof(headAfter));
    sqlite3_free(zReplayErr);
    zReplayErr = 0;
    doltliteGetSessionHead(db, &headBefore);
    rc = rebaseReplayStep(db, context, &aPlan[i], keepEmpty,
                          hasReplayedCommit,
                          &nConflicts, &nViolations, &zReplayErr);
    if( rc==SQLITE_BUSY ) goto abort_err_cas;
    if( rc!=SQLITE_OK ) goto abort_err;
    if( nConflicts>0 || nViolations>0 ){
      if( doltliteVcTxnMode(db)!=DOLTLITE_VC_TXN_PLAIN ){
        goto abort_err_conflict;
      }
      if( !hasReplayedCommit
       && (strcmp(aPlan[i].zAction, "squash")==0
        || strcmp(aPlan[i].zAction, "fixup")==0) ){
        char *zPick = sqlite3_mprintf("pick");
        if( !zPick ){ rc = SQLITE_NOMEM; goto abort_err; }
        sqlite3_free(aPlan[i].zAction);
        aPlan[i].zAction = zPick;
      }
      rc = rebaseEnterPause(db, context, aPlan+i, nPlan-i,
                            &preRebaseCat, &expectedOrigHead,
                            zOrigBranch, zReturnBranch, keepEmpty);
      if( rc!=SQLITE_OK ) goto abort_err;
      rebaseFreePlan(aPlan, nPlan);
      sqlite3_free(zReplayErr);
      sqlite3_free(zOrigBranch);
      sqlite3_free(zReturnBranch);
      sqlite3_free(zWorking);
      return;
    }
    doltliteGetSessionHead(db, &headAfter);
    if( prollyHashCompare(&headBefore, &headAfter)!=0 ){
      hasReplayedCommit = 1;
    }
    if( strcmp(aPlan[i].zAction, "edit")==0 ){
      int bEditPause = 0;
      rc = rebasePauseIfEdit(db, context, &aPlan[i], aPlan+i+1, nPlan-i-1,
                             &headBefore, &preRebaseCat, &expectedOrigHead,
                             zOrigBranch, zReturnBranch, keepEmpty,
                             &bEditPause);
      /* Claim already cleared rebase state. A failed pause may have put it
      ** back; drop that so recovery does not publish it onto the branch. */
      if( rc!=SQLITE_OK ){
        (void)doltliteClearSessionRebaseState(db);
        goto abort_err;
      }
      if( bEditPause ){
        rebaseFreePlan(aPlan, nPlan);
        sqlite3_free(zReplayErr);
        sqlite3_free(zOrigBranch);
        sqlite3_free(zReturnBranch);
        sqlite3_free(zWorking);
        return;
      }
    }
  }
  doltliteGetSessionHead(db, &curHead);
  rc = doltliteFlushCatalogToHash(db, &curCat);
  if( rc!=SQLITE_OK ) goto abort_err;

  memset(&refsCtx, 0, sizeof(refsCtx));
  refsCtx.zOrigBranch = zOrigBranch;
  refsCtx.zWorkingBranch = zWorking;
  refsCtx.pExpectedOrigHead = &expectedOrigHead;
  refsCtx.pExpectedOrigCat = &preRebaseCat;
  refsCtx.pCurHead = &curHead;
  refsCtx.pCurCat = &curCat;
  {
    DoltliteBranchExpectation expected[2];
    expected[0].zBranch = zOrigBranch;
    expected[0].pTip = &expectedOrigHead;
    expected[1].zBranch = zWorking;
    expected[1].pTip = &curHead;
    doltliteTestCrashFinalize("rebase");
    rc = doltliteMutateRefsExpected(
        db, expected, 2, rebaseFinalizeContinueRefs, &refsCtx);
  }
  if( rc==SQLITE_BUSY ) goto abort_err_cas;
  if( rc!=SQLITE_OK ) goto abort_err;

  /* Claim already cleared durable isRebasing; finish checkout, working-branch
  ** delete, and return-branch restore. The working branch keeps the claim's
  ** fields until it is deleted, so a crash before then is still abortable. */
  rc = doltlitePersistWorkingSet(db);
  if( rc==SQLITE_OK && sqlite3FaultSim(965) ) rc = SQLITE_IOERR;
  if( rc!=SQLITE_OK ) goto finish_err;

  /* curCat is the flushed catalog just persisted; do not re-serialize the
  ** discarded branch while schema is transitional. */
  rc = doltliteCheckoutBranchForRebaseWithOldCatalog(
      db, zOrigBranch, &curCat);
  if( rc!=SQLITE_OK ) goto finish_err;
  rc = doltliteMutateRefs(db, rebaseDeleteWorkingBranchRefs, zWorking);
  if( rc!=SQLITE_OK ) goto finish_err;
  rc = rebaseRestoreReturnBranchWorkingState(db, zReturnBranch);
  if( rc!=SQLITE_OK ) goto finish_err;
  rc = doltlitePersistWorkingSet(db);
  if( rc!=SQLITE_OK ) goto finish_err;
  rc = doltliteVcSealBranchStyleTxn(db);
  if( rc!=SQLITE_OK ) goto finish_err;

  rebaseFreePlan(aPlan, nPlan);
  sqlite3_free(zReplayErr);
  {
    char *zMsg = sqlite3_mprintf(
      "Successfully rebased and updated refs/heads/%s", zOrigBranch);
    sqlite3_free(zOrigBranch);
    sqlite3_free(zReturnBranch);
    sqlite3_free(zWorking);
    if( zMsg ) sqlite3_result_text(context, zMsg, -1, sqlite3_free);
    else sqlite3_result_text(context, "Successfully rebased", -1, SQLITE_STATIC);
  }
  return;

abort_err_conflict:
  rebaseFreePlan(aPlan, nPlan);
  sqlite3_free(zReplayErr);
  recoveryRc = rebaseAbortConflictedContinue(
      db, zOrigBranch, zReturnBranch, zWorking);
  if( !db->autoCommit
   && doltliteVcTxnMode(db)==DOLTLITE_VC_TXN_AUTOCOMMIT_LIKE ){
    (void)sqlite3_exec(db, "COMMIT", 0, 0, 0);
  }
  sqlite3_free(zOrigBranch);
  sqlite3_free(zReturnBranch);
  sqlite3_free(zWorking);
  if( recoveryRc!=SQLITE_OK ){
    rebaseResultRecoveryFailure(context, recoveryRc);
  }else{
    doltliteCommandKeepEffects(db);
    doltliteVcResultErrorCode(context, db,
      "data conflicts from rebase — rebase has been aborted", rc);
  }
  return;

abort_err_cas:
  recoveryRc = rebaseRestoreInProgress(
      db, zWorking, &preReplayHead, &preReplayCat,
      aPlan, nPlan, &preRebaseCat, &expectedOrigHead,
      zOrigBranch, zReturnBranch, keepEmpty, wasEdit, &savedEditCommit);
  rebaseFreePlan(aPlan, nPlan);
  sqlite3_free(zReplayErr);
  if( recoveryRc!=SQLITE_OK ){
    sqlite3_free(zOrigBranch);
    sqlite3_free(zReturnBranch);
    sqlite3_free(zWorking);
    rebaseResultRecoveryFailure(context, recoveryRc);
    return;
  }
  {
    char *zMsg = sqlite3_mprintf(
        "rebase aborted due to changes in branch %s",
        zOrigBranch ? zOrigBranch : "main");
    sqlite3_free(zOrigBranch);
    sqlite3_free(zReturnBranch);
    sqlite3_free(zWorking);
    if( zMsg ){
      doltliteVcResultErrorCode(context, db, zMsg, rc);
      sqlite3_free(zMsg);
    }else{
      doltliteVcResultErrorCode(context, db,
        "rebase aborted due to changes in the source branch", SQLITE_NOMEM);
    }
  }
  return;

/* The original branch already names the rebased commits, so the abort
** cleanup would delete the working branch while reporting a restore that
** did not happen. Leave it: a command transaction discards the whole
** --continue, and otherwise the working branch keeps the claim to abort. */
finish_err:
  sqlite3_free(zPrevBranch);
  rebaseFreePlan(aPlan, nPlan);
  sqlite3_free(zOrigBranch);
  sqlite3_free(zReturnBranch);
  sqlite3_free(zWorking);
  sqlite3_free(zReplayErr);
  doltliteVcResultErrorCode(context, db,
    "rebase failed while finishing; the rebase is still in progress", rc);
  return;

abort_err:
  sqlite3_free(zPrevBranch);
  rebaseFreePlan(aPlan, nPlan);
  if( !bPlanDropped ){
    stateRc = zWorking ?
        rebaseReadActive(db, zWorking, &rebaseActive) : SQLITE_MISUSE;
    sqlite3_free(zOrigBranch);
    sqlite3_free(zReturnBranch);
    sqlite3_free(zWorking);
    sqlite3_free(zReplayErr);
    if( (stateRc==SQLITE_OK && !rebaseActive) || rc==SQLITE_NOTFOUND ){
      sqlite3_result_error(context, "no rebase in progress", -1);
    }else{
      doltliteVcResultErrorCode(context, db, "rebase failed", rc);
    }
    return;
  }
  recoveryRc = SQLITE_OK;
  recoveryRc = rebaseCleanupAfterClaim(
      db, zOrigBranch ? zOrigBranch : "main", zWorking, 0);
  if( cs && zReturnBranch && zReturnBranch[0] ){
    rc2 = rebaseRestoreReturnBranchWorkingState(db, zReturnBranch);
    rebaseKeepFirstError(&recoveryRc, rc2);
  }
  sqlite3_free(zOrigBranch);
  sqlite3_free(zReturnBranch);
  sqlite3_free(zWorking);
  if( recoveryRc!=SQLITE_OK ){
    sqlite3_free(zReplayErr);
    rebaseResultRecoveryFailure(context, recoveryRc);
    return;
  }
  doltliteCommandKeepEffects(db);
  if( zReplayErr ){
    char *zMsg = sqlite3_mprintf(
      "rebase failed — %s — branch restored to pre-rebase state", zReplayErr);
    sqlite3_free(zReplayErr);
    if( zMsg ){
      doltliteVcResultErrorCode(context, db, zMsg, rc);
      sqlite3_free(zMsg);
    }else{
      sqlite3_result_error_nomem(context);
    }
  }else{
    doltliteVcResultErrorCode(context, db,
      "rebase failed — branch restored to pre-rebase state", rc);
  }
  return;

abort_err_silent:
  sqlite3_free(zPrevBranch);
  rebaseFreePlan(aPlan, nPlan);
  sqlite3_free(zReplayErr);
  sqlite3_free(zOrigBranch);
  sqlite3_free(zReturnBranch);
  sqlite3_free(zWorking);
}

static void doltliteRebaseFunc(
  sqlite3_context *context,
  int argc,
  sqlite3_value **argv
){
  sqlite3 *db = sqlite3_context_db_handle(context);
  ChunkStore *cs = doltliteGetChunkStore(db);
  DoltliteCmdArgs args;
  const char *zArg0 = 0;
  const char *zEmpty = 0;
  int isAbort = 0, isContinue = 0, isInteractive = 0;
  int keepEmpty = 0;
  DoltliteCmdOption aOption[] = {
    { "abort", 0, DOLTLITE_CMD_OPTION_FLAG, &isAbort, 0 },
    { "continue", 0, DOLTLITE_CMD_OPTION_FLAG, &isContinue, 0 },
    { "interactive", 'i', DOLTLITE_CMD_OPTION_FLAG, &isInteractive, 0 },
    { "empty", 0, DOLTLITE_CMD_OPTION_VALUE, 0, &zEmpty }
  };
  int sealTopLevel = db->pSavepoint!=0 && db->nSavepoint==0;
  int keepTopLevelSavepoint = 0;
  int rc;

  if( doltliteCmdRejectInWriteStatement(context, "rebase") ) return;
  memset(&args, 0, sizeof(args));

  if( doltliteCmdRejectDetached(context) ) return;
  if( doltliteCmdRejectReadOnly(context) ) return;
  if( !cs ){ sqlite3_result_error(context, "no database", -1); goto rebase_cleanup; }
  if( argc<1 ){
    sqlite3_result_error(context, "usage: dolt_rebase('upstream_branch')", -1);
    goto rebase_cleanup;
  }

  rc = doltliteCmdParseArgs(context, argc, argv, aOption, ArraySize(aOption),
                            0, &args);
  if( rc!=SQLITE_OK ) goto rebase_cleanup;
  if( zEmpty ){
    if( strcmp(zEmpty, "keep")==0 ){
      keepEmpty = 1;
    }else if( strcmp(zEmpty, "drop")!=0 ){
      sqlite3_result_error(context,
          "invalid value for --empty: expected \"keep\" or \"drop\"", -1);
      goto rebase_cleanup;
    }
  }
  if( isAbort + isContinue + isInteractive > 1 ){
    sqlite3_result_error(context, "conflicting flags", -1);
    goto rebase_cleanup;
  }
  if( args.nPositional>0 ) zArg0 = args.azPositional[0];

  if( isAbort ){
    if( args.nPositional!=0 || zEmpty!=0 ){
      sqlite3_result_error(context, "--abort does not take other arguments", -1);
      goto rebase_cleanup;
    }
    doltliteRebaseInteractiveAbort(context, db);
    goto rebase_cleanup;
  }
  if( isContinue ){
    if( args.nPositional!=0 || zEmpty!=0 ){
      sqlite3_result_error(context, "--continue does not take other arguments", -1);
      goto rebase_cleanup;
    }
    keepTopLevelSavepoint = 1;
    doltliteRebaseInteractiveContinue(context, db);
    goto rebase_cleanup;
  }
  {
    u8 curIsRebasing = 0;
    doltliteGetSessionRebaseState(db, &curIsRebasing, 0, 0, 0, 0);
    if( curIsRebasing ){
      sqlite3_result_error(context,
        "rebase already in progress; use --continue or --abort", -1);
      keepTopLevelSavepoint = 1;
      goto rebase_cleanup;
    }
  }
  {
    u8 isMerging = 0;
    doltliteGetSessionMergeState(db, &isMerging, 0, 0);
    if( isMerging || doltliteSessionHasUnresolvedConflicts(db) ){
      sqlite3_result_error(context,
        "unable to start rebase while a merge is in progress; "
        "abort the current merge before proceeding", -1);
      keepTopLevelSavepoint = 1;
      goto rebase_cleanup;
    }
    if( doltliteSessionHasConstraintViolations(db) ){
      sqlite3_result_error(context,
        "cannot rebase with unresolved constraint violations", -1);
      keepTopLevelSavepoint = 1;
      goto rebase_cleanup;
    }
    if( doltliteSessionHasPendingReplayCommit(db) ){
      u8 replayKind = 0;
      doltliteGetSessionReplayState(db, &replayKind, 0, 0, 0, 0);
      sqlite3_result_error(context,
        replayKind==DOLTLITE_REPLAY_REVERT
          ? "unable to start rebase while a revert is in progress; "
            "continue or abort the current revert before proceeding"
          : "unable to start rebase while a cherry-pick is in progress; "
            "continue or abort the current cherry-pick before proceeding", -1);
      keepTopLevelSavepoint = 1;
      goto rebase_cleanup;
    }
  }
  if( isInteractive ){
    const char *zUpstream;
    keepTopLevelSavepoint = 1;
    if( args.nPositional<1 ){
      sqlite3_result_error(context,
        "interactive rebase requires upstream branch: "
        "dolt_rebase('-i', 'upstream')", -1);
      goto rebase_cleanup;
    }
    if( args.nPositional!=1 ){
      sqlite3_result_error(context,
        "interactive rebase takes exactly one upstream branch", -1);
      goto rebase_cleanup;
    }
    zUpstream = args.azPositional[0];
    doltliteRebaseInteractiveStart(context, db, zUpstream, keepEmpty);
    goto rebase_cleanup;
  }

  if( !zArg0 ){
    sqlite3_result_error(context, "upstream ref required", -1);
    goto rebase_cleanup;
  }
  if( args.nPositional!=1 ){
    sqlite3_result_error(context,
      "too many positional arguments to dolt_rebase", -1);
    goto rebase_cleanup;
  }

  {
    char *zFinalMessage = 0;
    int paused = 0;
    int rc = doltliteRebaseLinearReplay(
        db, context, zArg0, keepEmpty, &zFinalMessage, &paused);
    if( paused ) keepTopLevelSavepoint = 1;
    if( rc==SQLITE_OK && zFinalMessage ){
      sqlite3_result_text(context, zFinalMessage, -1, sqlite3_free);
    }
  }

rebase_cleanup:
  doltliteCmdArgsClear(&args);
  if( sealTopLevel && !keepTopLevelSavepoint ){
    (void)doltliteVcSealTopLevelSavepointTxn(db);
  }
}


/* Plan edits must name an existing commit at write time, as in Dolt, so a
** bad hash is refused before --continue rather than during it. */
static void doltliteRebaseCommitCheckFunc(
  sqlite3_context *context,
  int argc,
  sqlite3_value **argv
){
  sqlite3 *db = sqlite3_context_db_handle(context);
  const char *zHex;
  ProllyHash h;
  DoltliteCommit commit;
  char *zMsg;
  int rc;

  (void)argc;
  if( sqlite3_value_type(argv[0])==SQLITE_NULL ){
    sqlite3_result_int(context, 1);
    return;
  }
  zHex = (const char*)sqlite3_value_text(argv[0]);
  if( !zHex ){
    sqlite3_result_error_nomem(context);
    return;
  }
  if( strlen(zHex)!=PROLLY_HASH_SIZE*2 || doltliteHexToHash(zHex, &h)!=SQLITE_OK ){
    zMsg = sqlite3_mprintf("invalid commit hash: %s", zHex);
  }else{
    memset(&commit, 0, sizeof(commit));
    rc = doltliteLoadCommit(db, &h, &commit);
    doltliteCommitClear(&commit);
    if( rc==SQLITE_OK ){
      sqlite3_result_int(context, 1);
      return;
    }
    if( rc!=SQLITE_NOTFOUND && rc!=SQLITE_CORRUPT ){
      sqlite3_result_error_code(context, rc);
      return;
    }
    zMsg = sqlite3_mprintf(
        "unable to resolve commit hash %s: target commit not found", zHex);
  }
  if( !zMsg ){
    sqlite3_result_error_nomem(context);
    return;
  }
  sqlite3_result_error(context, zMsg, -1);
  sqlite3_free(zMsg);
}

int doltliteRebaseRegister(sqlite3 *db){
  int rc = sqlite3_create_function(db, "dolt_rebase_commit_check", 1,
      SQLITE_UTF8|SQLITE_INNOCUOUS, 0,
      doltliteRebaseCommitCheckFunc, 0, 0);
  if( rc!=SQLITE_OK ) return rc;
  return doltliteCreateCommandFunc(db, "dolt_rebase", -1,
                                 doltliteRebaseFunc);
}

#endif
