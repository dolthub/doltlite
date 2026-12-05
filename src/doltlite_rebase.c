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
#include "doltlite_merge_int.h"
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

typedef struct RebaseStartSetup RebaseStartSetup;
struct RebaseStartSetup {
  ProllyHash upstreamHash;
  ProllyHash headHash;
  ProllyHash origCat;
  ProllyHash *aReplay;
  int nReplay;
  char *zOrig;
  char *zReturnBranch;
  char *zWorking;
  int graphLocked;
};

static char *rebaseBuildWorkingBranchName(const char *zOrigBranch);
static int rebaseLoadBranchState(sqlite3 *db, const char *zBranch, int bRestore);
static int rebaseRestoreReturnBranchWorkingState(sqlite3 *db, const char *zBranch);
static int rebaseMutateFinalizeRefs(
  sqlite3 *db,
  const char *zOrigBranch,
  const char *zReturnBranch,
  const char *zWorkingBranch,
  const ProllyHash *pExpectedOrigHead,
  const ProllyHash *pExpectedOrigCat,
  const ProllyHash *pCurHead,
  const ProllyHash *pCurCat,
  int bLinear
);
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

static int rebaseHashVecPush(
  ProllyHash **ppVec,
  int *pnLen,
  int *pnAlloc,
  const ProllyHash *pHash
){
  if( *pnLen >= *pnAlloc ){
    int nNew = *pnAlloc ? (*pnAlloc)*2 : 16;
    ProllyHash *tmp = sqlite3_realloc(*ppVec, nNew*(int)sizeof(ProllyHash));
    if( !tmp ) return SQLITE_NOMEM;
    *ppVec = tmp;
    *pnAlloc = nNew;
  }
  (*ppVec)[(*pnLen)++] = *pHash;
  return SQLITE_OK;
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
    p->timestamp = c.timestamp*1000 + c.iMillis;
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
      rc = rebaseHashVecPush(&queue, &qTail, &qAlloc, &p->aParents[i]);
      if( rc!=SQLITE_OK ){
        doltliteCommitClear(&c);
        goto done;
      }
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
      rc = rebaseHashVecPush(&queue, &qTail, &qAlloc, pp);
      if( rc!=SQLITE_OK ){ doltliteCommitClear(&c); goto cleanup; }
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
      rc = rebaseHashVecPush(&aReplay, &nReplay, &nAllocReplay, &cur);
      if( rc!=SQLITE_OK ){ doltliteCommitClear(&c); goto cleanup; }
    }

    for( j=0; j<nParents; j++ ){
      const ProllyHash *pp = doltliteCommitParentHash(&c, j);
      if( !pp || prollyHashIsEmpty(pp) ) continue;
      if( prollyHashSetContains(&upstreamAncestors, pp) ) continue;
      if( prollyHashSetContains(&visited, pp) ) continue;
      rc = rebaseHashVecPush(&queue, &qTail, &qAlloc, pp);
      if( rc!=SQLITE_OK ){ doltliteCommitClear(&c); goto cleanup; }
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

static int rebaseLoadBranchState(
  sqlite3 *db,
  const char *zBranch,
  int bRestore
){
  ChunkStore *cs = doltliteGetChunkStore(db);
  ProllyHash headHash;
  ProllyHash targetCat;
  ProllyHash emptyHash;
  DoltliteCommit headCommit;
  int rc;

  if( !cs || !zBranch || !zBranch[0] ) return SQLITE_ERROR;
  if( doltliteStoreSiblingBranch(db, zBranch, 1) ) return SQLITE_LOCKED;
  if( bRestore && sqlite3FaultSim(952) ) return SQLITE_IOERR;
  rc = chunkStoreFindBranch(cs, zBranch, &headHash);
  if( rc!=SQLITE_OK ) return rc;
  memset(&headCommit, 0, sizeof(headCommit));
  rc = doltliteLoadCommit(db, &headHash, &headCommit);
  if( rc!=SQLITE_OK ) return rc;
  if( bRestore ){
    rc = doltliteResolveBranchEffectiveCatalog(
        cs, zBranch, &headHash, &headCommit.catalogHash, &targetCat);
  }else{
    targetCat = headCommit.catalogHash;
  }
  if( rc==SQLITE_OK ) rc = doltliteSwitchCatalog(db, &targetCat);
  if( rc==SQLITE_OK ) rc = doltliteSetSessionBranch(db, zBranch);
  if( rc==SQLITE_OK ){
    doltliteSetSessionHead(db, &headHash);
    rc = doltliteSetSessionStaged(db, &headCommit.catalogHash);
  }
  if( rc==SQLITE_OK ) rc = doltliteClearSessionMergeState(db);
  memset(&emptyHash, 0, sizeof(emptyHash));
  if( rc==SQLITE_OK ){
    rc = doltliteSetSessionConstraintViolationsCatalog(db, &emptyHash);
  }
  if( rc==SQLITE_OK ) rc = doltliteLoadWorkingSet(db, zBranch);
  if( bRestore && rc==SQLITE_OK && !doltliteSessionHasUnresolvedConflicts(db)
   && prollyHashCompare(&targetCat, &headCommit.catalogHash)==0 ){
    doltliteAdoptRollbackBaseline(db, &headCommit.catalogHash);
  }
  doltliteCommitClear(&headCommit);
  return rc;
}

static void rebaseStartSetupClear(RebaseStartSetup *p){
  sqlite3_free(p->aReplay);
  sqlite3_free(p->zOrig);
  sqlite3_free(p->zReturnBranch);
  sqlite3_free(p->zWorking);
  memset(p, 0, sizeof(*p));
}

static int rebasePrepareStart(
  sqlite3 *db,
  sqlite3_context *context,
  const char *zUpstream,
  int bInteractive,
  u8 createFlags,
  RebaseStartSetup *pOut
){
  ChunkStore *cs = doltliteGetChunkStore(db);
  DoltliteCommit upstreamCommit;
  DoltliteCommit origCommit;
  RebaseCreateRefsCtx createCtx;
  DoltliteBranchExpectation expected;
  ProllyHash probe;
  int dirty = 0;
  int workingExists = 0;
  int rc;

  memset(pOut, 0, sizeof(*pOut));
  memset(&upstreamCommit, 0, sizeof(upstreamCommit));
  memset(&origCommit, 0, sizeof(origCommit));

  if( bInteractive ){
    rc = doltliteEnsureWriteTxnAndSavepoints(db);
    if( rc!=SQLITE_OK ){
      sqlite3_result_error_code(context, rc);
      return rc;
    }
  }

  rc = doltliteHasUncommittedChanges(db, &dirty);
  if( rc!=SQLITE_OK ){
    sqlite3_result_error_code(context, rc);
    return rc;
  }
  if( dirty ){
    sqlite3_result_error(context,
      "cannot start a rebase with uncommitted changes", -1);
    return SQLITE_ERROR;
  }

  pOut->zOrig = sqlite3_mprintf("%s", doltliteGetSessionBranch(db));
  pOut->zWorking = rebaseBuildWorkingBranchName(pOut->zOrig);
  if( bInteractive ){
    pOut->zReturnBranch = sqlite3_mprintf("%s", chunkStoreGetDefaultBranch(cs));
  }
  if( !pOut->zOrig || !pOut->zWorking || (bInteractive && !pOut->zReturnBranch) ){
    sqlite3_result_error_code(context, SQLITE_NOMEM);
    rc = SQLITE_NOMEM;
    goto fail_early;
  }
  if( strlen(pOut->zOrig)>=WS_REBASE_BRANCH_LEN ){
    sqlite3_result_error(context,
      bInteractive
        ? "cannot start interactive rebase: current branch name exceeds "
          "the 63-byte persisted-state limit"
        : "cannot start rebase: current branch name exceeds "
          "the 63-byte persisted-state limit", -1);
    rc = SQLITE_ERROR;
    goto fail_early;
  }
  if( rebaseRejectAttachedBranch(context, db, pOut->zWorking) ){
    rc = SQLITE_ERROR;
    goto fail_early;
  }

  rc = doltliteResolveRef(db, zUpstream, &pOut->upstreamHash);
  if( rc!=SQLITE_OK ){
    char *zErr = sqlite3_mprintf("branch not found: %s", zUpstream);
    doltliteLookupResultError(context, rc, zErr ? zErr : "branch not found");
    sqlite3_free(zErr);
    rc = doltliteLookupRcIsStoreError(rc) ? rc : SQLITE_ERROR;
    goto fail_early;
  }

  doltliteGetSessionHead(db, &pOut->headHash);
  if( prollyHashIsEmpty(&pOut->headHash) ){
    sqlite3_result_error(context, "no commits on current branch", -1);
    rc = SQLITE_ERROR;
    goto fail_early;
  }

  rc = doltliteRebaseCollectReplaySet(db, &pOut->headHash, &pOut->upstreamHash,
                                      &pOut->aReplay, &pOut->nReplay);
  if( rc!=SQLITE_OK ){
    sqlite3_result_error_code(context, rc);
    goto fail_early;
  }
  if( pOut->nReplay==0 ){
    sqlite3_result_error(context, "didn't identify any commits!", -1);
    rc = SQLITE_ERROR;
    goto fail_early;
  }

  if( bInteractive ){
    if( chunkStoreFindBranch(cs, pOut->zWorking, &probe)==SQLITE_OK ){
      char *zMsg = rebaseWorkingBranchExistsMsg(db, pOut->zWorking);
      if( zMsg ){
        sqlite3_result_error(context, zMsg, -1);
        sqlite3_free(zMsg);
      }else{
        sqlite3_result_error_nomem(context);
      }
      rc = SQLITE_ERROR;
      goto fail_early;
    }
    if( strlen(pOut->zReturnBranch)>=WS_REBASE_BRANCH_LEN ){
      sqlite3_result_error(context,
        "cannot start interactive rebase: default branch name exceeds "
        "the 63-byte persisted-state limit", -1);
      rc = SQLITE_ERROR;
      goto fail_early;
    }
    rc = doltliteFlushCatalogToHash(db, &pOut->origCat);
    if( rc!=SQLITE_OK ) goto fail_start;
  }else{
    rc = doltliteLoadCommit(db, &pOut->headHash, &origCommit);
    if( rc!=SQLITE_OK ) goto fail_start;
    pOut->origCat = origCommit.catalogHash;
    doltliteCommitClear(&origCommit);
    memset(&origCommit, 0, sizeof(origCommit));
  }

  rc = doltliteLoadCommit(db, &pOut->upstreamHash, &upstreamCommit);
  if( rc!=SQLITE_OK ) goto fail_start;

  if( !bInteractive ){
    ProllyHash lockedHead;
    memset(&lockedHead, 0, sizeof(lockedHead));
    rc = chunkStoreLockAndRefresh(cs);
    if( rc!=SQLITE_OK ) goto fail_start;
    pOut->graphLocked = 1;
    rc = chunkStoreForceRefresh(cs);
    if( rc!=SQLITE_OK ) goto fail_start;
    rc = chunkStoreFindBranch(cs, pOut->zOrig, &lockedHead);
    if( rc!=SQLITE_OK ) goto fail_start;
    if( prollyHashCompare(&lockedHead, &pOut->headHash)!=0 ){
      rc = SQLITE_BUSY;
      goto fail_start;
    }
    rc = doltliteConfirmBranchWorkingCatalog(
        db, pOut->zOrig, &pOut->origCat, &pOut->headHash);
    if( rc!=SQLITE_OK ) goto fail_start;
    rc = chunkStoreFindBranch(cs, pOut->zWorking, &probe);
    if( rc==SQLITE_OK ){
      workingExists = 1;
      rc = SQLITE_BUSY;
      goto fail_start;
    }
    if( rc!=SQLITE_NOTFOUND ) goto fail_start;
  }

  /* The branch is durable with its rebase metadata in one write, so a crash
  ** before the session state is persisted leaves a rebase --abort finds. */
  memset(&createCtx, 0, sizeof(createCtx));
  createCtx.zWorkingBranch = pOut->zWorking;
  createCtx.pHead = &pOut->upstreamHash;
  createCtx.pCatalog = &upstreamCommit.catalogHash;
  createCtx.zOrigBranch = pOut->zOrig;
  createCtx.zReturnBranch = bInteractive ? pOut->zReturnBranch : pOut->zOrig;
  createCtx.pOrigHead = &pOut->headHash;
  createCtx.pOrigCatalog = &pOut->origCat;
  createCtx.flags = createFlags;
  expected.zBranch = pOut->zWorking;
  expected.pTip = 0;
  rc = doltliteMutateRefsExpected(
      db, &expected, 1, rebaseCreateWorkingBranchRefs, &createCtx);
  doltliteCommitClear(&upstreamCommit);
  memset(&upstreamCommit, 0, sizeof(upstreamCommit));
  if( rc!=SQLITE_OK ) goto fail_start;
  return SQLITE_OK;

fail_start:
  doltliteCommitClear(&upstreamCommit);
  doltliteCommitClear(&origCommit);
  if( bInteractive ){
    if( rc==SQLITE_CONSTRAINT ){
      doltliteVcResultErrorCode(context, db,
        "rebase working branch already exists", rc);
    }else{
      sqlite3_result_error_code(context, rc);
    }
  }else{
    int restoreRc = rebaseLoadBranchState(db, pOut->zOrig, 1);
    char *zErr;
    if( pOut->graphLocked ){
      chunkStoreUnlock(cs);
      pOut->graphLocked = 0;
    }
    if( restoreRc!=SQLITE_OK ){
      zErr = sqlite3_mprintf(
          "rebase recovery failed; pre-rebase state may not have been fully restored");
      rc = restoreRc;
    }else if( workingExists ){
      zErr = rebaseWorkingBranchExistsMsg(db, pOut->zWorking);
    }else{
      zErr = sqlite3_mprintf("could not start rebase");
    }
    if( zErr ){
      doltliteVcResultErrorCode(context, db, zErr, rc);
      sqlite3_free(zErr);
    }else{
      sqlite3_result_error_code(context, rc);
    }
  }
  rebaseStartSetupClear(pOut);
  return SQLITE_ERROR;

fail_early:
  rebaseStartSetupClear(pOut);
  return rc;
}

/* Load a commit, its first parent, and the current session HEAD, then
** replay the commit onto HEAD via applyMergedCatalogAndCommitNoSeal.
** When bInteractive is set, reject merge commits (parentCount!=1) with an
** error message in *pzErr and short-circuit empty commits when !keepEmpty.
** Otherwise require parentCount>0 and capture the commit message summary in
** *pzFailedMsg when requested. If pReplayOut/pHeadOut are non-NULL and the
** apply produces a clean commit, ownership of replayC/headC transfers to them.
** Returns SQLITE_DONE when the commit was skipped as empty. */
static int rebaseLoadAndApplyCommit(
  sqlite3 *db,
  sqlite3_context *context,
  const ProllyHash *pCommitHash,
  const char *zMsgOverride,
  int keepEmpty,
  int bInteractive,
  int *pnConflicts,
  int *pnViolations,
  char **pzErr,
  char **pzFailedMsg,
  DoltliteCommit *pReplayOut,
  DoltliteCommit *pHeadOut
){
  DoltliteCommit replayC, parentC, headC;
  ProllyHash curHead;
  const char *zMsg;
  char hexBuf[PROLLY_HASH_SIZE*2+1];
  int nParents;
  int rc;

  *pnConflicts = 0;
  *pnViolations = 0;
  memset(&replayC, 0, sizeof(replayC));
  memset(&parentC, 0, sizeof(parentC));
  memset(&headC, 0, sizeof(headC));

  rc = doltliteLoadCommit(db, pCommitHash, &replayC);
  if( rc!=SQLITE_OK ) return rc;

  if( pzFailedMsg ){
    sqlite3_free(*pzFailedMsg);
    *pzFailedMsg = sqlite3_mprintf("%.200s",
        replayC.zMessage ? replayC.zMessage : "");
  }

  nParents = doltliteCommitParentCount(&replayC);
  if( bInteractive ? (nParents!=1) : (nParents==0) ){
    if( bInteractive && pzErr ){
      *pzErr = sqlite3_mprintf(
          nParents==0
            ? "cannot rebase the initial commit"
            : "rebasing a merge commit is not supported");
    }
    rc = SQLITE_ERROR;
    goto done;
  }

  rc = doltliteLoadFirstParentCommit(db, &replayC, &parentC);
  if( rc!=SQLITE_OK ) goto done;

  if( bInteractive && !keepEmpty
   && prollyHashCompare(&parentC.catalogHash, &replayC.catalogHash)==0 ){
    rc = SQLITE_DONE;
    goto done;
  }

  doltliteGetSessionHead(db, &curHead);
  rc = doltliteLoadCommit(db, &curHead, &headC);
  if( rc!=SQLITE_OK ) goto done;

  zMsg = (zMsgOverride && zMsgOverride[0]) ? zMsgOverride : replayC.zMessage;
  rc = applyMergedCatalogAndCommitNoSeal(db, context,
      &parentC.catalogHash, &headC.catalogHash, &replayC.catalogHash,
      &curHead, 0, zMsg ? zMsg : "",
      0, 0, 0, keepEmpty ? 0 : 1, pCommitHash,
      pnConflicts, pnViolations, pzErr, hexBuf);

  if( rc==SQLITE_OK && *pnConflicts==0 && *pnViolations==0 ){
    if( pReplayOut ){
      *pReplayOut = replayC;
      memset(&replayC, 0, sizeof(replayC));
    }
    if( pHeadOut ){
      *pHeadOut = headC;
      memset(&headC, 0, sizeof(headC));
    }
  }

done:
  doltliteCommitClear(&replayC);
  doltliteCommitClear(&parentC);
  doltliteCommitClear(&headC);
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
  RebaseStartSetup setup;
  ProllyHash curHead, curCat;
  DoltliteCommit finalCommit;
  RebaseAbortRefsCtx abortCtx;
  int workingCreated = 0;
  int finalized = 0;
  int recoveryRc = SQLITE_OK;
  int restoreRc;
  int rc;
  int i;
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

  *pzFinalMessage = 0;
  *pbPaused = 0;
  memset(&setup, 0, sizeof(setup));
  memset(&savedCaller, 0, sizeof(savedCaller));
  memset(&finalCommit, 0, sizeof(finalCommit));
  memset(&curHead, 0, sizeof(curHead));
  memset(&curCat, 0, sizeof(curCat));

  rc = rebasePrepareStart(db, context, zUpstream, 0,
                          WS_REBASE_FLAG_ACTIVE, &setup);
  if( rc!=SQLITE_OK ) return rc;
  workingCreated = 1;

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

  rc = rebaseLoadBranchState(db, setup.zWorking, 0);
  if( rc!=SQLITE_OK ) goto rollback;

  for(i=0; i<setup.nReplay; i++){
    int nConflicts = 0;
    int nViolations = 0;

    rc = rebaseLoadAndApplyCommit(db, context, &setup.aReplay[i], 0,
        keepEmpty, 0, &nConflicts, &nViolations, &zApplyErr, &zFailedMsg,
        0, 0);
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
            db, context, cs, setup.aReplay, i, setup.nReplay,
            &setup.origCat, &setup.headHash, setup.zOrig,
            zFailedMsg, keepEmpty, &setup.graphLocked);
        if( pauseRc==SQLITE_OK ){
          *pbPaused = 1;
          if( haveSavedCaller ) doltliteTxnStateClear(&savedCaller);
          sqlite3_free(pSavedBaseline);
          doltliteCommitClear(&finalCommit);
          sqlite3_free(zFailedMsg);
          sqlite3_free(zApplyErr);
          rebaseStartSetupClear(&setup);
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

  rc = rebaseMutateFinalizeRefs(
      db, setup.zOrig, 0, setup.zWorking,
      &setup.headHash, &setup.origCat, &curHead, &curCat, 1);
  if( rc!=SQLITE_OK ) goto rollback;
  workingCreated = 0;
  finalized = 1;

  rc = rebaseLoadBranchState(db, setup.zOrig, 1);
  if( rc!=SQLITE_OK ) goto rollback;

  chunkStoreUnlock(cs);
  setup.graphLocked = 0;
  if( haveSavedCaller ){
    doltliteTxnStateClear(&savedCaller);
    haveSavedCaller = 0;
  }
  sqlite3_free(pSavedBaseline);
  pSavedBaseline = 0;
  sqlite3_free(zFailedMsg);
  sqlite3_free(zApplyErr);
  rc = doltliteVcSealEnclosingTxn(db);
  if( rc!=SQLITE_OK ){
    doltliteVcResultSealError(context, db, rc);
    rebaseStartSetupClear(&setup);
    return rc;
  }
  *pzFinalMessage = sqlite3_mprintf(
    "Successfully rebased and updated refs/heads/%s",
    setup.zOrig);
  rebaseStartSetupClear(&setup);
  return SQLITE_OK;

rollback:
  doltliteCommitClear(&finalCommit);
  if( workingCreated ){
    memset(&abortCtx, 0, sizeof(abortCtx));
    abortCtx.zOrigBranch = setup.zOrig;
    abortCtx.zWorkingBranch = setup.zWorking;
    recoveryRc = doltliteMutateRefs(db, rebaseAbortLinearRefs, &abortCtx);
  }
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
    restoreRc = rebaseLoadBranchState(db, setup.zOrig, 1);
  }
  if( setup.graphLocked ) chunkStoreUnlock(cs);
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
    }else if( finalized ){
      zErr = sqlite3_mprintf("rebase completed; session restoration encountered an error");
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
  rebaseStartSetupClear(&setup);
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

static int rebaseExecPlanDdl(sqlite3 *db, const char *zSql){
  int bWas = (db->mDbFlags & DBFLAG_RebasePlan)!=0;
  int rc;
  db->mDbFlags |= DBFLAG_RebasePlan;
  rc = sqlite3_exec(db, zSql, 0, 0, 0);
  if( !bWas ) db->mDbFlags &= ~DBFLAG_RebasePlan;
  return rc;
}

#define REBASE_PLAN_CREATE_DDL \
  "CREATE TABLE main.dolt_rebase(" \
  "  rebase_order REAL PRIMARY KEY CHECK(typeof(rebase_order) IN ('integer','real'))," \
  "  action TEXT NOT NULL CHECK(action IN ('pick','reword','squash','fixup','drop','edit'))," \
  "  commit_hash TEXT NOT NULL CHECK(dolt_rebase_commit_check(commit_hash))," \
  "  commit_message TEXT NOT NULL" \
  ")"

static int rebaseInsertPlanRow(
  sqlite3_stmt *pStmt,
  double order,
  const char *zAction,
  const ProllyHash *pHash,
  const char *zMsg
){
  char zHex[PROLLY_HASH_SIZE*2+1];
  int rc;

  sqlite3_reset(pStmt);
  sqlite3_clear_bindings(pStmt);
  doltliteHashToHex(pHash, zHex);
  rc = sqlite3_bind_double(pStmt, 1, order);
  if( rc==SQLITE_OK ){
    rc = sqlite3_bind_text(pStmt, 2, zAction ? zAction : "pick", -1,
                           SQLITE_TRANSIENT);
  }
  if( rc==SQLITE_OK ){
    rc = sqlite3_bind_text(pStmt, 3, zHex, -1, SQLITE_TRANSIENT);
  }
  if( rc==SQLITE_OK ){
    rc = sqlite3_bind_text(pStmt, 4, zMsg ? zMsg : "", -1, SQLITE_TRANSIENT);
  }
  if( rc!=SQLITE_OK ) return rc;
  rc = sqlite3_step(pStmt);
  if( rc!=SQLITE_DONE ){
    return (rc==SQLITE_OK || rc==SQLITE_ROW) ? SQLITE_ERROR : rc;
  }
  return SQLITE_OK;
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
      "DROP TABLE IF EXISTS main.dolt_rebase;" REBASE_PLAN_CREATE_DDL);
  if( rc!=SQLITE_OK || nPlan<=0 ) return rc;

  rc = sqlite3_prepare_v2(
      db, "INSERT INTO main.dolt_rebase VALUES (?1, ?2, ?3, ?4)", -1, &pStmt, 0);
  if( rc!=SQLITE_OK ) return rc;

  for(i=0; i<nPlan; i++){
    rc = rebaseInsertPlanRow(pStmt, aPlan[i].order, aPlan[i].zAction,
                             &aPlan[i].commitHash, aPlan[i].zCommitMessage);
    if( rc!=SQLITE_OK ) break;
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
      rc = rebaseLoadBranchState(db, zWorkingBranch, 0);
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
  sqlite3_stmt *pStmt = 0;
  int rc;
  int i;

  rc = rebaseExecPlanDdl(db, REBASE_PLAN_CREATE_DDL);
  if( rc!=SQLITE_OK || nReplay<=0 ) return rc;

  rc = sqlite3_prepare_v2(
      db, "INSERT INTO main.dolt_rebase VALUES (?1, ?2, ?3, ?4)", -1, &pStmt, 0);
  if( rc!=SQLITE_OK ) return rc;

  for(i=0; i<nReplay; i++){
    DoltliteCommit c;
    memset(&c, 0, sizeof(c));
    rc = doltliteLoadCommit(db, &aReplay[i], &c);
    if( rc!=SQLITE_OK ) break;
    rc = rebaseInsertPlanRow(pStmt, (double)(i + 1), "pick",
                             &aReplay[i], c.zMessage);
    doltliteCommitClear(&c);
    if( rc!=SQLITE_OK ) break;
  }
  {
    int rc2 = sqlite3_finalize(pStmt);
    if( rc==SQLITE_OK ) rc = rc2;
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

/* Leave the rebase paused at the conflicting commit, as Dolt does inside a
** transaction: the plan from that step on, the working branch, and the
** conflict or violation tables stay for the user to resolve and --continue. */
static int rebaseEnterPause(
  sqlite3 *db,
  sqlite3_context *context,
  int bAlreadyPaused,
  const RebasePlanRow *aRows,
  const ProllyHash *aReplay,
  int nRows,
  const ProllyHash *pOrigCat,
  const ProllyHash *pOrigHead,
  const char *zOrig,
  const char *zReturn,
  const char *zConflictMsg,
  int keepEmpty
){
  char zHex[PROLLY_HASH_SIZE*2+1];
  const ProllyHash *pConflictHash = aRows ? &aRows[0].commitHash : &aReplay[0];
  u8 flags = (u8)(WS_REBASE_FLAG_ACTIVE | WS_REBASE_FLAG_PAUSED
                  | WS_REBASE_FLAG_META_MIRROR
                  | (keepEmpty ? WS_REBASE_FLAG_EMPTY_KEEP : 0));
  int rc;

  if( !bAlreadyPaused
   && (!zOrig || !zOrig[0] || strlen(zOrig)>=WS_REBASE_BRANCH_LEN
    || !zReturn || !zReturn[0] || strlen(zReturn)>=WS_REBASE_BRANCH_LEN) ){
    return SQLITE_TOOBIG;
  }
  rc = doltliteSetSessionPendingReplayCommit(db, 0);
  if( rc==SQLITE_OK ){
    rc = aRows
       ? rebaseWritePlanRows(db, aRows, nRows)
       : rebaseCreateAndPopulatePlanTable(db, aReplay, nRows);
  }
  if( !bAlreadyPaused && rc==SQLITE_OK ){
    rc = doltliteSetSessionRebaseState(
        db, flags, pOrigCat, pOrigHead, zOrig, zReturn);
  }
  if( rc==SQLITE_OK ) rc = rebaseAnchorPauseBaseline(db);
  if( rc!=SQLITE_OK ){
    if( !bAlreadyPaused ) (void)doltliteClearSessionRebaseState(db);
    return rc;
  }
  doltliteHashToHex(pConflictHash, zHex);
  rebaseResultDataConflict(context, zHex, zConflictMsg ? zConflictMsg : "");
  return SQLITE_OK;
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
  char *zReturn;
  int rc;

  if( !zOrig || !zOrig[0] || strlen(zOrig)>=WS_REBASE_BRANCH_LEN ){
    return SQLITE_TOOBIG;
  }
  zReturn = sqlite3_mprintf("%s",
      cs ? chunkStoreGetDefaultBranch(cs) : "");
  if( !zReturn ) return SQLITE_NOMEM;
  rc = rebaseEnterPause(db, context, 0, 0,
                        aReplay + iConflict, nReplay - iConflict,
                        pOrigCat, pOrigHead, zOrig, zReturn,
                        zMessage, keepEmpty);
  sqlite3_free(zReturn);
  if( rc==SQLITE_OK && pGraphLocked && *pGraphLocked && cs ){
    chunkStoreUnlock(cs);
    *pGraphLocked = 0;
  }
  return rc;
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
  DoltliteCommit replayC, headC;
  const char *zMsgOverride = 0;
  int bAmend;
  int rc;

  *pnConflicts = 0;
  *pnViolations = 0;
  if( strcmp(pRow->zAction, "drop")==0 ) return SQLITE_OK;
  bAmend = allowAmend
        && (strcmp(pRow->zAction, "squash")==0
         || strcmp(pRow->zAction, "fixup")==0);
  if( strcmp(pRow->zAction, "reword")==0 && pRow->zCommitMessage[0] ){
    zMsgOverride = pRow->zCommitMessage;
  }
  memset(&replayC, 0, sizeof(replayC));
  memset(&headC, 0, sizeof(headC));
  rc = rebaseLoadAndApplyCommit(db, context, &pRow->commitHash,
      zMsgOverride, keepEmpty, 1, pnConflicts, pnViolations, pzErr, 0,
      bAmend ? &replayC : 0, bAmend ? &headC : 0);
  if( rc==SQLITE_DONE ) return SQLITE_OK;
  if( rc==SQLITE_OK && *pnConflicts==0 && *pnViolations==0 && bAmend ){
    ProllyHash stepHead, stepCat;
    doltliteGetSessionHead(db, &stepHead);
    rc = doltliteFlushCatalogToHash(db, &stepCat);
    if( rc==SQLITE_OK ){
      rc = rebaseAmendStep(db, &stepHead, &stepCat, 0, &headC,
          strcmp(pRow->zAction, "squash")==0
            ? (replayC.zMessage ? replayC.zMessage : "") : 0);
    }
  }
  doltliteCommitClear(&replayC);
  doltliteCommitClear(&headC);
  return rc;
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

static int rebaseMutateFinalizeRefs(
  sqlite3 *db,
  const char *zOrigBranch,
  const char *zReturnBranch,
  const char *zWorkingBranch,
  const ProllyHash *pExpectedOrigHead,
  const ProllyHash *pExpectedOrigCat,
  const ProllyHash *pCurHead,
  const ProllyHash *pCurCat,
  int bLinear
){
  RebaseFinalizeRefsCtx refsCtx;
  DoltliteBranchExpectation expected[2];

  memset(&refsCtx, 0, sizeof(refsCtx));
  refsCtx.zOrigBranch = zOrigBranch;
  refsCtx.zReturnBranch = zReturnBranch;
  refsCtx.zWorkingBranch = zWorkingBranch;
  refsCtx.pExpectedOrigHead = pExpectedOrigHead;
  refsCtx.pExpectedOrigCat = pExpectedOrigCat;
  refsCtx.pCurHead = pCurHead;
  refsCtx.pCurCat = pCurCat;

  expected[0].zBranch = zOrigBranch;
  expected[0].pTip = pExpectedOrigHead;
  expected[1].zBranch = zWorkingBranch;
  expected[1].pTip = pCurHead;
  doltliteTestCrashFinalize("rebase");
  return doltliteMutateRefsExpected(
      db, expected, 2,
      bLinear ? rebaseFinalizeLinearRefs : rebaseFinalizeContinueRefs,
      &refsCtx);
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
      rc2 = rebaseLoadBranchState(db, zOrigBranch, 1);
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
    rc2 = rebaseLoadBranchState(db, zOrigBranch, 1);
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
  RebaseStartSetup setup;
  u8 rebaseFlags = (u8)(WS_REBASE_FLAG_ACTIVE | WS_REBASE_FLAG_META_MIRROR
                        | (keepEmpty ? WS_REBASE_FLAG_EMPTY_KEEP : 0));
  const char *zFailMsg = 0;
  int rc;

  rc = rebasePrepareStart(db, context, zUpstream, 1, rebaseFlags, &setup);
  if( rc!=SQLITE_OK ) return;

  if( sqlite3FaultSim(960) ){
    rc = SQLITE_BUSY;
    goto fail;
  }
  rc = doltliteCheckoutBranchForRebase(db, setup.zWorking);
  if( rc!=SQLITE_OK ) goto fail;

  rc = rebaseCreateAndPopulatePlanTable(db, setup.aReplay, setup.nReplay);
  if( rc!=SQLITE_OK ){
    zFailMsg = "failed to create dolt_rebase table";
    goto fail;
  }

  rc = doltliteSetSessionRebaseState(db, rebaseFlags, &setup.origCat,
                                     &setup.headHash, setup.zOrig,
                                     setup.zReturnBranch);
  if( rc==SQLITE_OK ) rc = doltlitePersistWorkingSet(db);
  if( rc!=SQLITE_OK ) goto fail;
  rc = doltliteVcSealBranchStyleTxn(db);
  if( rc!=SQLITE_OK ) goto fail;
  sqlite3ExpirePreparedStatements(db, 0);
  sqlite3ResetAllSchemasOfConnection(db);

  {
    char *zMsg = sqlite3_mprintf(
      "interactive rebase started on branch %s; adjust the rebase plan "
      "in the dolt_rebase table, then continue rebasing by calling "
      "dolt_rebase('--continue')", setup.zWorking);
    rebaseStartSetupClear(&setup);
    if( zMsg ) sqlite3_result_text(context, zMsg, -1, sqlite3_free);
    else sqlite3_result_text(context, "interactive rebase started", -1, SQLITE_STATIC);
  }
  return;

fail:
  {
    int recoveryRc = rebaseDiscardWorkingBranch(db, setup.zOrig, setup.zWorking);
    if( recoveryRc!=SQLITE_OK ){
      rc = recoveryRc;
      zFailMsg = 0;
    }
  }
  rebaseStartSetupClear(&setup);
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
  if( rc==SQLITE_OK ) rc = rebaseLoadBranchState(db, zOrig, 1);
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

static void rebaseResultSuccess(
  sqlite3_context *context,
  const char *zOrigBranch
){
  char *zMsg = sqlite3_mprintf(
      "Successfully rebased and updated refs/heads/%s", zOrigBranch);
  if( zMsg ) sqlite3_result_text(context, zMsg, -1, sqlite3_free);
  else sqlite3_result_text(context, "Successfully rebased", -1, SQLITE_STATIC);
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

static int rebaseCheckContinueClean(
  sqlite3 *db,
  sqlite3_context *context,
  int bCheckUnstaged
){
  int rc;

  if( doltliteSessionHasUnresolvedConflicts(db) ){
    char *zNames = 0;
    char *zErr = 0;
    rc = rebaseFormatConflictTables(db, &zNames);
    if( rc!=SQLITE_OK ){
      sqlite3_result_error_code(context, rc);
      return rc;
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
    return SQLITE_ERROR;
  }

  if( doltliteSessionHasConstraintViolations(db) ){
    sqlite3_result_error(context,
        "constraint violations remain; resolve them and remove them from "
        "the dolt_constraint_violations_<table> tables before continuing "
        "the rebase", -1);
    return SQLITE_ERROR;
  }

  if( bCheckUnstaged ){
    int unstaged = 0;
    rc = rebaseHasUnstagedResolution(db, &unstaged);
    if( rc!=SQLITE_OK ){
      sqlite3_result_error_code(context, rc);
      return rc;
    }
    if( unstaged ){
      sqlite3_result_error(context,
          "cannot continue a rebase with unstaged changes. "
          "Use dolt_add() to stage tables and then continue the rebase",
          -1);
      return SQLITE_ERROR;
    }
  }
  return SQLITE_OK;
}

static int rebaseCheckContinueCleanAndLoadPlan(
  sqlite3 *db,
  sqlite3_context *context,
  int bPaused,
  int bCheckUnstaged,
  const char *zWorking,
  const char *zPrevBranch,
  int seenAnchor,
  RebasePlanRow **paPlan,
  int *pnPlan,
  int *pbErrReported
){
  char *zPlanErr = 0;
  int rc;

  *paPlan = 0;
  *pnPlan = 0;
  if( pbErrReported ) *pbErrReported = 0;

  if( bPaused ){
    rc = rebaseCheckContinueClean(db, context, bCheckUnstaged);
    if( rc!=SQLITE_OK ){
      if( pbErrReported ) *pbErrReported = 1;
      return rc;
    }
  }else{
    (void)sqlite3_exec(db, "SELECT 1 FROM main.dolt_rebase LIMIT 0", 0, 0, 0);
  }

  rc = doltliteValidateRebasePlanTable(db, &zPlanErr);
  if( rc!=SQLITE_OK ){
    if( !bPaused && rc==SQLITE_NOTFOUND ){
      /* A rebase without a plan (an interrupted start or a non-interactive
      ** leftover) can only be aborted; leave the session where it was. */
      char *zMsg = sqlite3_mprintf("rebase on %s has no plan to continue; "
          "run dolt_rebase('--abort') to discard it", zWorking);
      if( zPrevBranch
       && sqlite3_stricmp(zPrevBranch, doltliteGetSessionBranch(db))!=0 ){
        (void)doltliteCheckoutBranchForRebase(db, zPrevBranch);
      }
      if( zMsg ){
        sqlite3_result_error(context, zMsg, -1);
        sqlite3_free(zMsg);
      }else{
        sqlite3_result_error_nomem(context);
      }
    }else if( zPlanErr ){
      sqlite3_result_error(context, zPlanErr, -1);
    }else{
      sqlite3_result_error_code(context, rc);
    }
    sqlite3_free(zPlanErr);
    if( pbErrReported ) *pbErrReported = 1;
    return rc;
  }

  rc = rebaseReadPlan(db, paPlan, pnPlan);
  if( rc!=SQLITE_OK ){
    if( rc==SQLITE_CONSTRAINT_NOTNULL ){
      sqlite3_result_error(context,
        "dolt_rebase.commit_message must not be NULL", -1);
      if( pbErrReported ) *pbErrReported = 1;
    }else if( rc==SQLITE_CONSTRAINT_DATATYPE ){
      sqlite3_result_error(context,
        "dolt_rebase.rebase_order must be a number", -1);
      if( pbErrReported ) *pbErrReported = 1;
    }else if( bPaused ){
      sqlite3_result_error_code(context, rc);
      if( pbErrReported ) *pbErrReported = 1;
    }
    return rc;
  }

  if( bPaused && *pnPlan==0 ){
    int dirty = 0;
    rc = rebaseHasUncommittedChanges(db, &dirty);
    if( rc!=SQLITE_OK ){
      sqlite3_result_error_code(context, rc);
    }else if( dirty ){
      sqlite3_result_error(context,
        "cannot continue a paused rebase with an empty plan while staged "
        "changes remain", -1);
      rc = SQLITE_ERROR;
    }
  }else{
    rc = rebaseValidatePlan(db, context, *paPlan, *pnPlan, seenAnchor, bPaused);
  }
  if( rc==SQLITE_OK && !bPaused ){
    rc = rebaseCheckContinueClean(db, context, bCheckUnstaged);
  }
  if( rc!=SQLITE_OK ){
    rebaseFreePlan(*paPlan, *pnPlan);
    *paPlan = 0;
    *pnPlan = 0;
    if( pbErrReported ) *pbErrReported = 1;
    return rc;
  }
  return SQLITE_OK;
}

/* Replay plan rows [iStart..nPlan). A conflict or violation inside BEGIN
** pauses (or stays paused when bAlreadyPaused); outside BEGIN it sets
** *pbConflict so the caller aborts. */
static int rebaseReplayPlanLoop(
  sqlite3 *db,
  sqlite3_context *context,
  RebasePlanRow *aPlan,
  int iStart,
  int nPlan,
  int keepEmpty,
  int hasReplayedCommit,
  int bAlreadyPaused,
  const ProllyHash *pOrigCat,
  const ProllyHash *pOrigHead,
  const char *zOrig,
  const char *zReturn,
  char **pzReplayErr,
  int *pbPaused,
  int *pbConflict
){
  int i;

  *pbPaused = 0;
  *pbConflict = 0;
  for(i=iStart; i<nPlan; i++){
    int nConflicts = 0;
    int nViolations = 0;
    ProllyHash headBefore;
    ProllyHash headAfter;
    char *zLocalErr = 0;
    char **ppErr = pzReplayErr ? pzReplayErr : &zLocalErr;
    int rc;

    memset(&headBefore, 0, sizeof(headBefore));
    memset(&headAfter, 0, sizeof(headAfter));
    if( pzReplayErr ){
      sqlite3_free(*pzReplayErr);
      *pzReplayErr = 0;
    }
    doltliteGetSessionHead(db, &headBefore);
    rc = rebaseReplayStep(db, context, &aPlan[i], keepEmpty,
                          hasReplayedCommit,
                          &nConflicts, &nViolations, ppErr);
    if( !pzReplayErr ) sqlite3_free(zLocalErr);
    if( rc!=SQLITE_OK ) return rc;
    if( nConflicts>0 || nViolations>0 ){
      if( doltliteVcTxnMode(db)!=DOLTLITE_VC_TXN_PLAIN ){
        *pbConflict = 1;
        return SQLITE_OK;
      }
      if( !hasReplayedCommit
       && (strcmp(aPlan[i].zAction, "squash")==0
        || strcmp(aPlan[i].zAction, "fixup")==0) ){
        char *zPick = sqlite3_mprintf("pick");
        if( !zPick ) return SQLITE_NOMEM;
        sqlite3_free(aPlan[i].zAction);
        aPlan[i].zAction = zPick;
      }
      rc = rebaseEnterPause(db, context, bAlreadyPaused,
                            aPlan+i, 0, nPlan-i,
                            pOrigCat, pOrigHead, zOrig, zReturn,
                            aPlan[i].zCommitMessage, keepEmpty);
      if( rc!=SQLITE_OK ) return rc;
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
      /* Claim already cleared rebase state. A failed pause may have put it
      ** back; drop that so recovery does not publish it onto the branch. */
      if( rc!=SQLITE_OK ){
        if( !bAlreadyPaused ) (void)doltliteClearSessionRebaseState(db);
        return rc;
      }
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

  rc = rebaseMutateFinalizeRefs(
      db, zOrig, zReturn, zWorking,
      &expectedOrig, &expectedOrigCat, &curHead, &curCat, 1);
  if( rc!=SQLITE_OK ) return rc;
  rc = doltliteSetSessionConflictsCatalog(db, &empty);
  if( rc==SQLITE_OK ) rc = doltliteSetSessionPendingReplayCommit(db, 0);
  if( rc==SQLITE_OK ) rc = doltliteClearSessionRebaseState(db);
  if( rc==SQLITE_OK ) rc = rebaseLoadBranchState(db, zOrig, 1);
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

/* Copy the active session's rebase identity (orig, return, working branch
** names and optional pre-rebase hashes) before replay/claim can clear the
** session strings, and reject an orig branch that is ATTACHed. Reports the
** SQL error on context and returns non-OK on failure. */
static int rebaseCopySessionContext(
  sqlite3_context *context,
  sqlite3 *db,
  int bRequireActive,
  ProllyHash *pPreRebaseCat,
  ProllyHash *pExpectedOrigHead,
  char **pzOrig,
  char **pzReturn,
  char **pzWorking
){
  u8 isRebasing = 0;
  const char *zOrigConst = 0;
  const char *zReturnConst = 0;
  char *zOrig = 0;
  char *zReturn = 0;
  char *zWorking = 0;

  *pzOrig = 0;
  *pzReturn = 0;
  *pzWorking = 0;
  doltliteGetSessionRebaseState(db, bRequireActive ? &isRebasing : 0,
                                pPreRebaseCat, pExpectedOrigHead,
                                &zOrigConst, &zReturnConst);
  if( (bRequireActive && !isRebasing)
   || !zOrigConst || (!bRequireActive && !zOrigConst[0])
   || !zReturnConst || (!bRequireActive && !zReturnConst[0]) ){
    sqlite3_result_error(context, "no rebase in progress", -1);
    return SQLITE_ERROR;
  }
  zOrig = sqlite3_mprintf("%s", zOrigConst);
  zReturn = sqlite3_mprintf("%s", zReturnConst);
  zWorking = rebaseBuildWorkingBranchName(zOrigConst);
  if( !zOrig || !zReturn || !zWorking ){
    sqlite3_free(zOrig);
    sqlite3_free(zReturn);
    sqlite3_free(zWorking);
    sqlite3_result_error_nomem(context);
    return SQLITE_NOMEM;
  }
  if( rebaseRejectAttachedBranch(context, db, zOrig) ){
    sqlite3_free(zOrig);
    sqlite3_free(zReturn);
    sqlite3_free(zWorking);
    return SQLITE_ERROR;
  }
  *pzOrig = zOrig;
  *pzReturn = zReturn;
  *pzWorking = zWorking;
  return SQLITE_OK;
}

static void rebaseReportAbortOutcome(
  sqlite3_context *context,
  sqlite3 *db,
  int recoveryRc,
  int rc,
  int bConflict,
  const char *zDetail
){
  if( recoveryRc!=SQLITE_OK ){
    rebaseResultRecoveryFailure(context, recoveryRc);
    return;
  }
  doltliteCommandKeepEffects(db);
  if( bConflict ){
    doltliteVcResultErrorCode(context, db,
        "data conflicts from rebase — rebase has been aborted", rc);
  }else if( zDetail ){
    char *zMsg = sqlite3_mprintf(
        "rebase failed — %s — branch restored to pre-rebase state", zDetail);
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
}

static void doltliteRebasePausedContinue(
  sqlite3_context *context,
  sqlite3 *db
){
  char *zPauseOrig = 0;
  char *zPauseReturn = 0;
  char *zWorking = 0;
  RebasePlanRow *aPlan = 0;
  int nPlan = 0;
  int bDropped = 0;
  int committed = 0;
  int pausedAgain = 0;
  int bConflict = 0;
  int keepEmpty = 0;
  int hasReplayedCommit = 0;
  int rc;
  ProllyHash pauseCat;
  ProllyHash pauseHead;

  memset(&pauseCat, 0, sizeof(pauseCat));
  memset(&pauseHead, 0, sizeof(pauseHead));
  if( rebaseCopySessionContext(context, db, 0, &pauseCat, &pauseHead,
                               &zPauseOrig, &zPauseReturn, &zWorking)!=SQLITE_OK ){
    goto done;
  }

  rc = rebaseCheckContinueCleanAndLoadPlan(
      db, context, 1, 1, zWorking, 0, 0, &aPlan, &nPlan, 0);
  if( rc!=SQLITE_OK ) goto done;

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
      if( bDropped ) (void)rebaseWritePlanRows(db, aPlan, nPlan);
      if( !bErrReported ) sqlite3_result_error_code(context, rc);
      goto done;
    }
  }

  if( nPlan>0 && committed
   && aPlan[0].zAction && strcmp(aPlan[0].zAction, "edit")==0 ){
    rc = rebaseEnterEditPause(
        db, context, aPlan + 1, nPlan - 1, &aPlan[0],
        &pauseCat, &pauseHead, zPauseOrig, zPauseReturn, keepEmpty);
    if( rc!=SQLITE_OK ) goto abort_paused;
    goto done;
  }

  hasReplayedCommit = committed
      || (nPlan>0 && (strcmp(aPlan[0].zAction, "squash")==0
                   || strcmp(aPlan[0].zAction, "fixup")==0));

  rc = rebaseReplayPlanLoop(
      db, context, aPlan, nPlan>0 ? 1 : 0, nPlan,
      keepEmpty, hasReplayedCommit, 1,
      &pauseCat, &pauseHead, zPauseOrig, zPauseReturn,
      0, &pausedAgain, &bConflict);
  if( pausedAgain ) goto done;
  if( bConflict || rc!=SQLITE_OK ) goto abort_paused;

  rc = rebaseFinishPaused(db, zPauseOrig, zPauseReturn, zWorking);
  if( rc!=SQLITE_OK ){
    if( rebaseSessionIsPaused(db) ){
      (void)rebaseWritePlanRows(db, 0, 0);
    }
    sqlite3_result_error_code(context, rc);
    goto done;
  }
  rebaseResultSuccess(context, zPauseOrig);
  goto done;

abort_paused:
  rebaseReportAbortOutcome(context, db, rebaseAbortPausedSession(db),
                           bConflict ? SQLITE_CONSTRAINT : rc, bConflict, 0);

done:
  rebaseFreePlan(aPlan, nPlan);
  sqlite3_free(zPauseOrig);
  sqlite3_free(zPauseReturn);
  sqlite3_free(zWorking);
}

static int rebaseFinishAbortCleanup(
  sqlite3 *db,
  const char *zOrigBranch,
  const char *zReturnBranch,
  const char *zWorkingBranch,
  int *pOrigMissing
){
  int rc = rebaseCleanupAfterClaim(db, zOrigBranch, zWorkingBranch, pOrigMissing);
  int rc2;
  if( zReturnBranch && zReturnBranch[0] ){
    rc2 = rebaseRestoreReturnBranchWorkingState(db, zReturnBranch);
    rebaseKeepFirstError(&rc, rc2);
  }
  rc2 = doltlitePersistWorkingSet(db);
  rebaseKeepFirstError(&rc, rc2);
  rc2 = doltliteVcSealBranchStyleTxn(db);
  rebaseKeepFirstError(&rc, rc2);
  return rc;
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
  rc = rebaseFinishAbortCleanup(db, zOrig, zReturn, zWorking, &origMissing);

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
  if( rebaseCopySessionContext(context, db, 1, 0, 0,
                               &zOrigBranch, &zReturnBranch, &zWorking)!=SQLITE_OK ){
    goto done;
  }

  /* Names before claim clears session rebase state. */
  rc = rebaseClaimActiveEnd(db, zWorking);
  if( rc==SQLITE_DONE ){
    sqlite3_result_error(context, "no rebase in progress", -1);
    goto done;
  }
  /* Only claim returns DONE when a durable read showed isRebasing clear.
  ** Any other error is recovery failure. */
  if( rc==SQLITE_OK ) rc = rebaseDropPlan(db);
  if( rc==SQLITE_OK ){
    rc = rebaseFinishAbortCleanup(
        db, zOrigBranch, zReturnBranch, zWorking, &origMissing);
  }
  if( rc!=SQLITE_OK ){
    rebaseResultRecoveryFailure(context, rc);
    goto done;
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

done:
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
  int bPlanDropped = 0;
  int bEditPlanDropped = 0;
  int bErrReported = 0;
  int bPaused = 0;
  int bConflict = 0;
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
  if( rc==SQLITE_LOCKED ) goto abort_err_silent;
  if( rc==SQLITE_DONE ){
    sqlite3_result_error(context, "no rebase in progress", -1);
    goto abort_err_silent;
  }
  if( rc!=SQLITE_OK ){
    sqlite3_result_error_code(context, rc);
    goto abort_err_silent;
  }
  if( rebaseSessionIsPaused(db) ){
    sqlite3_free(zPrevBranch);
    doltliteRebasePausedContinue(context, db);
    return;
  }
  if( rebaseCopySessionContext(context, db, 1, &preRebaseCat, &expectedOrigHead,
                               &zOrigBranch, &zReturnBranch, &zWorking)!=SQLITE_OK ){
    goto abort_err_silent;
  }
  keepEmpty = (doltliteGetSessionRebaseFlags(db) & WS_REBASE_FLAG_EMPTY_KEEP)!=0;
  wasEdit = (doltliteGetSessionRebaseFlags(db) & WS_REBASE_FLAG_EDIT)!=0;
  if( wasEdit ) doltliteGetSessionRebaseEditCommit(db, &savedEditCommit);

  rc = rebaseCheckContinueCleanAndLoadPlan(
      db, context, 0, wasEdit, zWorking, zPrevBranch, wasEdit,
      &aPlan, &nPlan, &bErrReported);
  if( rc!=SQLITE_OK ){
    if( bErrReported ) goto abort_err_silent;
    goto abort_err;
  }
  sqlite3_free(zPrevBranch);
  zPrevBranch = 0;

  if( wasEdit ){
    int bEditErrReported = 0;
    /* Drop the plan before the commit so the new commit does not contain
    ** dolt_rebase. Replay still has aPlan. Put the plan back on failure. */
    rc = rebaseDropPlan(db);
    if( rc!=SQLITE_OK ){
      sqlite3_result_error_code(context, rc);
      goto abort_err_silent;
    }
    bEditPlanDropped = 1;
    rc = rebaseCommitEditedStaged(db, context, &bEditErrReported);
    if( rc!=SQLITE_OK ){
      (void)rebaseWritePlanRows(db, aPlan, nPlan);
      if( !bEditErrReported ){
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

  rc = rebaseReplayPlanLoop(
      db, context, aPlan, 0, nPlan,
      keepEmpty, hasReplayedCommit, 0,
      &preRebaseCat, &expectedOrigHead, zOrigBranch, zReturnBranch,
      &zReplayErr, &bPaused, &bConflict);
  if( bPaused ) goto abort_err_silent;
  if( bConflict ) goto abort_err_conflict;
  if( rc==SQLITE_BUSY ) goto abort_err_cas;
  if( rc!=SQLITE_OK ) goto abort_err;

  doltliteGetSessionHead(db, &curHead);
  rc = doltliteFlushCatalogToHash(db, &curCat);
  if( rc!=SQLITE_OK ) goto abort_err;

  rc = rebaseMutateFinalizeRefs(
      db, zOrigBranch, 0, zWorking,
      &expectedOrigHead, &preRebaseCat, &curHead, &curCat, 0);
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

  rebaseResultSuccess(context, zOrigBranch);
  goto abort_err_silent;

abort_err_conflict:
  recoveryRc = rebaseAbortConflictedContinue(
      db, zOrigBranch, zReturnBranch, zWorking);
  if( !db->autoCommit
   && doltliteVcTxnMode(db)==DOLTLITE_VC_TXN_AUTOCOMMIT_LIKE ){
    (void)sqlite3_exec(db, "COMMIT", 0, 0, 0);
  }
  rebaseReportAbortOutcome(context, db, recoveryRc, rc, 1, 0);
  goto abort_err_silent;

abort_err_cas:
  recoveryRc = rebaseRestoreInProgress(
      db, zWorking, &preReplayHead, &preReplayCat,
      aPlan, nPlan, &preRebaseCat, &expectedOrigHead,
      zOrigBranch, zReturnBranch, keepEmpty, wasEdit, &savedEditCommit);
  if( recoveryRc!=SQLITE_OK ){
    rebaseResultRecoveryFailure(context, recoveryRc);
  }else{
    char *zMsg = sqlite3_mprintf(
        "rebase aborted due to changes in branch %s",
        zOrigBranch ? zOrigBranch : "main");
    if( zMsg ){
      doltliteVcResultErrorCode(context, db, zMsg, rc);
      sqlite3_free(zMsg);
    }else{
      doltliteVcResultErrorCode(context, db,
        "rebase aborted due to changes in the source branch", SQLITE_NOMEM);
    }
  }
  goto abort_err_silent;

/* The original branch already names the rebased commits, so the abort
** cleanup would delete the working branch while reporting a restore that
** did not happen. Leave it: a command transaction discards the whole
** --continue, and otherwise the working branch keeps the claim to abort. */
finish_err:
  doltliteVcResultErrorCode(context, db,
    "rebase failed while finishing; the rebase is still in progress", rc);
  goto abort_err_silent;

abort_err:
  if( !bPlanDropped ){
    stateRc = zWorking ?
        rebaseReadActive(db, zWorking, &rebaseActive) : SQLITE_MISUSE;
    if( (stateRc==SQLITE_OK && !rebaseActive) || rc==SQLITE_NOTFOUND ){
      sqlite3_result_error(context, "no rebase in progress", -1);
    }else{
      doltliteVcResultErrorCode(context, db, "rebase failed", rc);
    }
    goto abort_err_silent;
  }
  recoveryRc = rebaseCleanupAfterClaim(
      db, zOrigBranch ? zOrigBranch : "main", zWorking, 0);
  if( cs && zReturnBranch && zReturnBranch[0] ){
    rc2 = rebaseRestoreReturnBranchWorkingState(db, zReturnBranch);
    rebaseKeepFirstError(&recoveryRc, rc2);
  }
  rebaseReportAbortOutcome(context, db, recoveryRc, rc, 0, zReplayErr);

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

  if( doltliteMergeRejectLifecycleArgs(context, isAbort, isContinue,
      args.nPositional!=0 || zEmpty!=0, 0) ){
    goto rebase_cleanup;
  }
  if( isAbort ){
    doltliteRebaseInteractiveAbort(context, db);
    goto rebase_cleanup;
  }
  if( isContinue ){
    keepTopLevelSavepoint = 1;
    doltliteRebaseInteractiveContinue(context, db);
    goto rebase_cleanup;
  }
  if( doltliteMergeRejectActiveOpState(context, "rebase", 1) ){
    keepTopLevelSavepoint = 1;
    goto rebase_cleanup;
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
