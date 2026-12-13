
#ifndef DOLTLITE_ENABLE_REMOTES
#define DOLTLITE_ENABLE_REMOTES 1
#endif

#if defined(DOLTLITE_PROLLY) && DOLTLITE_ENABLE_REMOTES

#include "doltlite_remote_int.h"
#include "doltlite_commit.h"
#include "doltlite_internal.h"
#include "prolly_node.h"
#include "prolly_chunk_walk.h"
#include <stdlib.h>
#include <string.h>
#ifndef _WIN32
#include <errno.h>
#include <unistd.h>
#endif

typedef struct SyncQueue SyncQueue;
struct SyncQueue {
  ProllyHash *aItems;
  int nItems;
  int nAlloc;
  int iHead;
};

static int syncQueueInit(SyncQueue *q){
  q->nAlloc = 256;
  q->aItems = sqlite3_malloc(q->nAlloc * sizeof(ProllyHash));
  if( !q->aItems ) return SQLITE_NOMEM;
  q->nItems = 0;
  q->iHead = 0;
  return SQLITE_OK;
}

static void syncQueueFree(SyncQueue *q){
  sqlite3_free(q->aItems);
  memset(q, 0, sizeof(*q));
}

static int syncQueuePush(SyncQueue *q, const ProllyHash *h){
  int rc;
  if( prollyHashIsEmpty(h) ) return SQLITE_OK;
  rc = DOLTLITE_GROW_ARRAY(&q->aItems, &q->nAlloc, q->nItems + 1, 16);
  if( rc!=SQLITE_OK ) return rc;
  memcpy(&q->aItems[q->nItems], h, sizeof(ProllyHash));
  q->nItems++;
  return SQLITE_OK;
}

static int syncQueuePop(SyncQueue *q, ProllyHash *h){
  if( q->iHead >= q->nItems ) return 0;
  memcpy(h, &q->aItems[q->iHead], sizeof(ProllyHash));
  q->iHead++;
  return 1;
}

static int syncQueuePending(SyncQueue *q){
  return q->nItems - q->iHead;
}

void remoteClearStoreMissingErrors(ChunkStore *pStore){
  sqlite3_free(chunkStoreSourceTakeError(pStore, 0));
  sqlite3_free(chunkStoreTakeMissingChunkError(pStore));
}

int remoteLoadRefsView(const u8 *pData, int nData, ChunkStore *pRefs){
  memset(pRefs, 0, sizeof(*pRefs));
  if( !pData || nData<=0 ) return SQLITE_NOTFOUND;
  return chunkStoreLoadRefsFromBlob(pRefs, pData, nData);
}

const char *remoteScopedTagName(const char *zRef){
  int nPrefix = (int)sizeof(REMOTE_TAG_SCOPE_PREFIX) - 1;
  if( !zRef || strncmp(zRef, REMOTE_TAG_SCOPE_PREFIX, nPrefix)!=0 ) return 0;
  return zRef[nPrefix] ? zRef + nPrefix : 0;
}

static int syncEnqueueIfNew(
  SyncQueue *q,
  ProllyHashSet *seen,
  const ProllyHash *h
){
  int rc;
  if( !h || prollyHashIsEmpty(h) || prollyHashSetContains(seen, h) ){
    return SQLITE_OK;
  }
  rc = prollyHashSetAdd(seen, h);
  if( rc==SQLITE_OK ) rc = syncQueuePush(q, h);
  return rc;
}

typedef struct SyncEnqCtx SyncEnqCtx;
struct SyncEnqCtx {
  SyncQueue *q;
  ProllyHashSet *seen;
  ProllyHashSet *pChildless;
  ProllyHashSet *pWalk;
  int nChild;
};

/* A hash is childless only while every reference to it sits where a data
** chunk belongs. One reference from anywhere else queues it again to be
** walked, or a pushed graph could hide a node behind a data-chunk slot. */
static int syncChildCb(void *pCtx, const ProllyHash *pHash){
  SyncEnqCtx *ctx = (SyncEnqCtx*)pCtx;
  if( prollyHashIsEmpty(pHash) ) return SQLITE_OK;
  ctx->nChild++;
  if( ctx->pChildless && prollyHashSetContains(ctx->pChildless, pHash)
   && !prollyHashSetContains(ctx->pWalk, pHash) ){
    int rc = prollyHashSetAdd(ctx->pWalk, pHash);
    return rc==SQLITE_OK ? syncQueuePush(ctx->q, pHash) : rc;
  }
  return syncEnqueueIfNew(ctx->q, ctx->seen, pHash);
}

static int syncChildlessCb(void *pCtx, const ProllyHash *pHash){
  SyncEnqCtx *ctx = (SyncEnqCtx*)pCtx;
  int rc = SQLITE_OK;
  if( prollyHashIsEmpty(pHash) ) return SQLITE_OK;
  ctx->nChild++;
  if( ctx->pChildless && !prollyHashSetContains(ctx->seen, pHash) ){
    rc = prollyHashSetAdd(ctx->pChildless, pHash);
  }
  return rc==SQLITE_OK ? syncEnqueueIfNew(ctx->q, ctx->seen, pHash) : rc;
}

static int syncIsChildless(
  ProllyHashSet *pChildless, ProllyHashSet *pWalk, const ProllyHash *pHash
){
  return prollyHashSetContains(pChildless, pHash)
      && !prollyHashSetContains(pWalk, pHash);
}

/* pChildless, when set, collects the children that need no walk of their
** own. */
static int syncEnqueueChildrenEx(
  const u8 *data,
  int nData,
  SyncQueue *q,
  ProllyHashSet *seen,
  ProllyHashSet *pChildless,
  ProllyHashSet *pWalk,
  int *pnChild
){
  SyncEnqCtx ctx;
  int rc;
  ctx.q = q;
  ctx.seen = seen;
  ctx.pChildless = pChildless;
  ctx.pWalk = pWalk;
  ctx.nChild = 0;
  rc = doltliteEnumerateChunkChildrenEx(data, nData, syncChildCb,
                                        syncChildlessCb, &ctx);
  if( pnChild ) *pnChild = ctx.nChild;
  return rc;
}

static int syncEnqueueChildren(
  const u8 *data,
  int nData,
  SyncQueue *q,
  ProllyHashSet *seen,
  int *pnChild
){
  return syncEnqueueChildrenEx(data, nData, q, seen, 0, 0, pnChild);
}

typedef int (*RemoteBatchChunkCb)(
  void *pCtx, const ProllyHash *pHash, const u8 *pData, int nData
);

static int remoteReadBatchCb(
  ChunkStore *pStore, const ProllyHash *aBatch, int nBatch,
  RemoteBatchChunkCb xCb, void *pCtx
){
  u8 *apData[CHUNK_READ_BATCH_MAX];
  int anData[CHUNK_READ_BATCH_MAX];
  int off = 0, rc = SQLITE_OK;
  while( off<nBatch && rc==SQLITE_OK ){
    int nRead = 0, k;
    int nChunk = MIN(nBatch - off, CHUNK_READ_BATCH_MAX);
    rc = chunkStoreReadBatch(pStore, &aBatch[off], nChunk,
                             apData, anData, &nRead);
    if( rc!=SQLITE_OK ) break;
    for(k=0; k<nRead; k++){
      if( rc==SQLITE_OK ) rc = xCb(pCtx, &aBatch[off + k], apData[k], anData[k]);
      sqlite3_free(apData[k]);
    }
    off += nRead;
  }
  return rc;
}

typedef struct RootBatchCtx RootBatchCtx;
struct RootBatchCtx {
  SyncQueue *pQueue;
  ProllyHashSet *pSeen;
  ProllyHashSet *pChildless;
  ProllyHashSet *pWalk;
  int *pbMissing;
};

static int rootBatchChunkCb(void *pCtx, const ProllyHash *pHash,
                            const u8 *pData, int nData){
  RootBatchCtx *ctx = (RootBatchCtx*)pCtx;
  (void)pHash;
  if( !pData ){
    if( ctx->pbMissing ) *ctx->pbMissing = 1;
    return SQLITE_CORRUPT;
  }
  return syncEnqueueChildrenEx(pData, nData, ctx->pQueue, ctx->pSeen,
                               ctx->pChildless, ctx->pWalk, 0);
}

static int remoteCheckLeafPresent(ChunkStore *pStore, const ProllyHash *pHash,
                                  int *pbMissing){
  int has = 0;
  int rc = chunkStoreHas(pStore, pHash, &has);
  if( rc==SQLITE_OK && !has ){
    if( pbMissing ) *pbMissing = 1;
    rc = SQLITE_CORRUPT;
  }
  return rc;
}

int remoteValidateGraphEx(
  ChunkStore *pStore, const ProllyHash *aRoots, int nRoots,
  ProllyHashSet *pTrusted, ProllyHashSet *pLeaves, int *pbMissing
){
  SyncQueue queue;
  ProllyHashSet seen;
  ProllyHashSet childless, walk;
  ProllyHash aBatch[CHUNK_READ_BATCH_MAX];
  RootBatchCtx ctx;
  ProllyHash hash;
  int rc, i;

  rc = syncQueueInit(&queue);
  if( rc!=SQLITE_OK ) return rc;
  rc = prollyHashSetInit(&seen, 256);
  if( rc!=SQLITE_OK ){
    syncQueueFree(&queue);
    return rc;
  }
  rc = prollyHashSetInit(&childless, 256);
  if( rc!=SQLITE_OK ){
    prollyHashSetFree(&seen);
    syncQueueFree(&queue);
    return rc;
  }
  rc = prollyHashSetInit(&walk, 256);
  if( rc!=SQLITE_OK ){
    prollyHashSetFree(&childless);
    prollyHashSetFree(&seen);
    syncQueueFree(&queue);
    return rc;
  }
  ctx.pQueue = &queue;
  ctx.pSeen = &seen;
  ctx.pChildless = &childless;
  ctx.pWalk = &walk;
  ctx.pbMissing = pbMissing;
  for(i=0; i<nRoots && rc==SQLITE_OK; i++){
    rc = syncEnqueueIfNew(&queue, &seen, &aRoots[i]);
  }
  while( rc==SQLITE_OK && syncQueuePending(&queue)>0 ){
    int nBatch = 0;
    while( nBatch<CHUNK_READ_BATCH_MAX && rc==SQLITE_OK
        && syncQueuePop(&queue, &hash) ){
      if( pTrusted && prollyHashSetContains(pTrusted, &hash) ) continue;
      if( (pLeaves && prollyHashSetContains(pLeaves, &hash))
       || syncIsChildless(&childless, &walk, &hash) ){
        rc = remoteCheckLeafPresent(pStore, &hash, pbMissing);
        continue;
      }
      aBatch[nBatch++] = hash;
    }
    if( rc==SQLITE_OK && nBatch>0 ){
      rc = remoteReadBatchCb(pStore, aBatch, nBatch, rootBatchChunkCb, &ctx);
    }
  }
  prollyHashSetFree(&walk);
  prollyHashSetFree(&childless);
  prollyHashSetFree(&seen);
  syncQueueFree(&queue);
  return rc;
}

typedef struct AnchorBatchCtx AnchorBatchCtx;
struct AnchorBatchCtx {
  ChunkStore *pStore;
  SyncQueue *pQueue;
  ProllyHashSet *pAnchorSeen;
  ProllyHashSet *pTrusted;
  int bVerifyLeaves;
};

static int anchorChildCb(void *pCtx, const ProllyHash *pHash){
  AnchorBatchCtx *ctx = (AnchorBatchCtx*)pCtx;
  int rc;
  if( !pHash || prollyHashIsEmpty(pHash) ) return SQLITE_OK;
  rc = prollyHashSetAdd(ctx->pTrusted, pHash);
  if( rc==SQLITE_OK ) rc = syncEnqueueIfNew(ctx->pQueue, ctx->pAnchorSeen, pHash);
  return rc;
}

static int anchorBatchChunkCb(void *pCtx, const ProllyHash *pHash,
                              const u8 *pData, int nData){
  AnchorBatchCtx *ctx = (AnchorBatchCtx*)pCtx;
  int rc;
  if( !pData ) return SQLITE_NOTFOUND;
  rc = prollyHashSetAdd(ctx->pTrusted, pHash);
  if( rc!=SQLITE_OK ) return rc;
  switch( doltliteClassifyChunk(pData, nData) ){
    case CHUNK_PROLLY_NODE: {
      ProllyNode node;
      int j;
      rc = prollyNodeParse(&node, pData, nData);
      /* A map's leaves name what the map keeps, so they are read. */
      if( rc==SQLITE_OK && (node.flags & PROLLY_NODE_ADDRS) ){
        rc = doltliteEnumerateChunkChildren(pData, nData, anchorChildCb, ctx);
        break;
      }
      for(j=0; rc==SQLITE_OK && node.level>0 && j<(int)node.nItems; j++){
        ProllyHash child;
        prollyNodeChildHash(&node, j, &child);
        if( prollyHashSetContains(ctx->pTrusted, &child) ) continue;
        if( ctx->bVerifyLeaves && node.level==1 ){
          int has = 0;
          rc = chunkStoreHas(ctx->pStore, &child, &has);
          if( rc==SQLITE_OK && !has ) rc = SQLITE_NOTFOUND;
        }
        if( rc==SQLITE_OK ) rc = prollyHashSetAdd(ctx->pTrusted, &child);
        if( rc==SQLITE_OK && node.level>1 ){
          rc = syncEnqueueIfNew(ctx->pQueue, ctx->pAnchorSeen, &child);
        }
      }
      break;
    }
    case CHUNK_COMMIT: {
      DoltliteCommit commit;
      int j;
      memset(&commit, 0, sizeof(commit));
      rc = doltliteCommitDeserialize(pData, nData, &commit);
      for(j=0; rc==SQLITE_OK && j<doltliteCommitParentCount(&commit); j++){
        const ProllyHash *pPar = doltliteCommitParentHash(&commit, j);
        if( pPar && !prollyHashIsEmpty(pPar) ){
          int has = 0;
          rc = chunkStoreHas(ctx->pStore, pPar, &has);
          if( rc==SQLITE_OK && !has ) rc = SQLITE_NOTFOUND;
          if( rc==SQLITE_OK && !ctx->bVerifyLeaves ){
            rc = prollyHashSetAdd(ctx->pTrusted, pPar);
          }
        }
      }
      if( rc==SQLITE_OK && !prollyHashIsEmpty(&commit.catalogHash) ){
        int has = 0;
        rc = chunkStoreHas(ctx->pStore, &commit.catalogHash, &has);
        if( rc==SQLITE_OK && !has ) rc = SQLITE_NOTFOUND;
        if( rc==SQLITE_OK ) rc = anchorChildCb(ctx, &commit.catalogHash);
      }
      if( rc==SQLITE_OK && commit.bClosure ){
        rc = anchorChildCb(ctx, &commit.closure);
      }
      doltliteCommitClear(&commit);
      break;
    }
    default:
      rc = doltliteEnumerateChunkChildren(pData, nData, anchorChildCb, ctx);
      break;
  }
  return rc;
}

static int remoteExpandAnchorWave(
  AnchorBatchCtx *ctx, int waveEnd, ProllyHashSet *pPruned
){
  ProllyHash aBatch[CHUNK_READ_BATCH_MAX];
  int rc = SQLITE_OK;
  while( rc==SQLITE_OK && ctx->pQueue->iHead<waveEnd ){
    int nBatch = 0;
    while( nBatch<CHUNK_READ_BATCH_MAX && ctx->pQueue->iHead<waveEnd ){
      ProllyHash hash;
      if( !syncQueuePop(ctx->pQueue, &hash) ){ waveEnd = ctx->pQueue->iHead; break; }
      if( pPruned && prollyHashSetContains(pPruned, &hash) ) continue;
      aBatch[nBatch++] = hash;
    }
    if( nBatch>0 ){
      rc = remoteReadBatchCb(ctx->pStore, aBatch, nBatch, anchorBatchChunkCb, ctx);
    }
  }
  return rc;
}

/* Lockstep top-down frontier diff for non-lazy stores: shared catalogs and
** level >= 1 subtrees are pruned without reading them or probing their leaves.
** If any anchor read fails, *pbBroken triggers full unanchored validation. */
static int remoteValidateGraphDiff(
  ChunkStore *pStore, const ProllyHash *aRoots, int nRoots,
  const ProllyHash *aAnchors, int nAnchors,
  ProllyHashSet *pLeaves, int *pbMissing, int *pbBroken
){
  struct {
    SyncQueue rootQ, anchorQ, waveWork;
    ProllyHashSet rootSeen, anchorSeen, trusted, pruned, childless, walk;
  } s;
  ProllyHash aBatch[CHUNK_READ_BATCH_MAX];
  AnchorBatchCtx aCtx;
  RootBatchCtx rCtx;
  int bFirstWave = 1, rc, i;

  *pbBroken = 0;
  memset(&s, 0, sizeof(s));
  rc = syncQueueInit(&s.rootQ);
  if( rc==SQLITE_OK ) rc = syncQueueInit(&s.anchorQ);
  if( rc==SQLITE_OK ) rc = syncQueueInit(&s.waveWork);
  if( rc==SQLITE_OK ) rc = prollyHashSetInit(&s.rootSeen, 256);
  if( rc==SQLITE_OK ) rc = prollyHashSetInit(&s.anchorSeen, 256);
  if( rc==SQLITE_OK ) rc = prollyHashSetInit(&s.trusted, 256);
  if( rc==SQLITE_OK ) rc = prollyHashSetInit(&s.pruned, 256);
  if( rc==SQLITE_OK ) rc = prollyHashSetInit(&s.childless, 256);
  if( rc==SQLITE_OK ) rc = prollyHashSetInit(&s.walk, 256);
  for(i=0; i<nRoots && rc==SQLITE_OK; i++){
    rc = syncEnqueueIfNew(&s.rootQ, &s.rootSeen, &aRoots[i]);
  }
  for(i=0; i<nAnchors && rc==SQLITE_OK; i++){
    rc = syncEnqueueIfNew(&s.anchorQ, &s.anchorSeen, &aAnchors[i]);
  }
  aCtx.pStore = pStore;
  aCtx.pQueue = &s.anchorQ;
  aCtx.pAnchorSeen = &s.anchorSeen;
  aCtx.pTrusted = &s.trusted;
  aCtx.bVerifyLeaves = 0;
  rCtx.pQueue = &s.rootQ;
  rCtx.pSeen = &s.rootSeen;
  rCtx.pChildless = &s.childless;
  rCtx.pWalk = &s.walk;
  rCtx.pbMissing = pbMissing;
  if( rc==SQLITE_OK && syncQueuePending(&s.anchorQ)>0 ){
    rc = remoteExpandAnchorWave(&aCtx, s.anchorQ.nItems, 0);
    if( rc!=SQLITE_OK && rc!=SQLITE_NOMEM ){
      *pbBroken = 1;
      remoteClearStoreMissingErrors(pStore);
      rc = SQLITE_OK;
      goto diff_done;
    }
  }
  while( rc==SQLITE_OK && syncQueuePending(&s.rootQ)>0 ){
    int rootEnd = s.rootQ.nItems, anchorEnd = s.anchorQ.nItems;
    ProllyHash hash;
    s.waveWork.iHead = s.waveWork.nItems = 0;
    while( rc==SQLITE_OK && s.rootQ.iHead<rootEnd ){
      syncQueuePop(&s.rootQ, &hash);
      if( prollyHashSetContains(&s.trusted, &hash) ){
        rc = prollyHashSetAdd(&s.pruned, &hash);
      }else if( (pLeaves && prollyHashSetContains(pLeaves, &hash))
             || syncIsChildless(&s.childless, &s.walk, &hash) ){
        rc = remoteCheckLeafPresent(pStore, &hash, pbMissing);
      }else{
        rc = syncQueuePush(&s.waveWork, &hash);
      }
    }
    if( rc!=SQLITE_OK ) break;
    if( syncQueuePending(&s.waveWork)==0 ){
      bFirstWave = 0;
      continue;
    }
    if( !bFirstWave && s.anchorQ.iHead<anchorEnd ){
      rc = remoteExpandAnchorWave(&aCtx, anchorEnd, &s.pruned);
      if( rc!=SQLITE_OK ){
        if( rc!=SQLITE_NOMEM ){
          *pbBroken = 1;
          remoteClearStoreMissingErrors(pStore);
          rc = SQLITE_OK;
        }
        break;
      }
    }
    bFirstWave = 0;
    while( rc==SQLITE_OK && syncQueuePending(&s.waveWork)>0 ){
      int nBatch = 0;
      while( nBatch<CHUNK_READ_BATCH_MAX && syncQueuePop(&s.waveWork, &hash) ){
        if( prollyHashSetContains(&s.trusted, &hash) ) continue;
        aBatch[nBatch++] = hash;
      }
      if( nBatch>0 ){
        rc = remoteReadBatchCb(pStore, aBatch, nBatch, rootBatchChunkCb, &rCtx);
      }
    }
  }
diff_done:
  prollyHashSetFree(&s.childless);
  prollyHashSetFree(&s.walk);
  prollyHashSetFree(&s.pruned);
  prollyHashSetFree(&s.trusted);
  prollyHashSetFree(&s.anchorSeen);
  prollyHashSetFree(&s.rootSeen);
  syncQueueFree(&s.waveWork);
  syncQueueFree(&s.anchorQ);
  syncQueueFree(&s.rootQ);
  return rc;
}

static int remoteValidateGraphWithAnchors(
  ChunkStore *pStore, const ProllyHash *aRoots, int nRoots,
  const ProllyHash *aAnchors, int nAnchors,
  ProllyHashSet *pLeaves, int *pbMissing
){
  ProllyHashSet trusted, anchorSeen;
  SyncQueue anchorQ;
  int bTrusted = 0, rc, i;

  if( nAnchors>0 && chunkStoreFindRemote(pStore, "origin", 0)!=SQLITE_OK ){
    int bBroken = 0;
    rc = remoteValidateGraphDiff(pStore, aRoots, nRoots, aAnchors, nAnchors,
                                 pLeaves, pbMissing, &bBroken);
    if( rc!=SQLITE_OK || !bBroken ) return rc;
    return remoteValidateGraphEx(pStore, aRoots, nRoots, 0, pLeaves, pbMissing);
  }
  if( nAnchors<=0 ){
    return remoteValidateGraphEx(pStore, aRoots, nRoots, 0, pLeaves, pbMissing);
  }
  /* Stores with an origin remote may be partially hydrated lazy clones: verify
  ** every level-1 leaf and commit parent of anchors before trusting (#6144). */
  memset(&anchorQ, 0, sizeof(anchorQ));
  memset(&anchorSeen, 0, sizeof(anchorSeen));
  rc = prollyHashSetInit(&trusted, 1024);
  if( rc==SQLITE_OK ) rc = syncQueueInit(&anchorQ);
  if( rc==SQLITE_OK ) rc = prollyHashSetInit(&anchorSeen, 256);
  if( rc==SQLITE_OK ){
    AnchorBatchCtx aCtx = { pStore, &anchorQ, &anchorSeen, &trusted, 1 };
    for(i=0; i<nAnchors && rc==SQLITE_OK; i++){
      rc = syncEnqueueIfNew(&anchorQ, &anchorSeen, &aAnchors[i]);
    }
    while( rc==SQLITE_OK && syncQueuePending(&anchorQ)>0 ){
      rc = remoteExpandAnchorWave(&aCtx, anchorQ.nItems, 0);
    }
    if( rc==SQLITE_OK ){
      bTrusted = 1;
    }else if( rc!=SQLITE_NOMEM ){
      remoteClearStoreMissingErrors(pStore);
      rc = SQLITE_OK;
    }
  }
  prollyHashSetFree(&anchorSeen);
  syncQueueFree(&anchorQ);
  if( rc==SQLITE_OK ){
    rc = remoteValidateGraphEx(pStore, aRoots, nRoots,
                               bTrusted ? &trusted : 0, pLeaves, pbMissing);
  }
  prollyHashSetFree(&trusted);
  return rc;
}

static int remoteValidateGraphTrusted(
  ChunkStore *pStore, const ProllyHash *aRoots, int nRoots,
  const char *zBranch, ProllyHashSet *pLeaves, int *pbMissing
){
  ProllyHash aAnchors[4];
  const char *zDefault = chunkStoreGetDefaultBranch(pStore);
  int nAnchors = 0;

  memset(aAnchors, 0, sizeof(aAnchors));
  if( zBranch
   && chunkStoreFindBranch(pStore, zBranch, &aAnchors[nAnchors])==SQLITE_OK ){
    nAnchors++;
    if( chunkStoreGetBranchWorkingSet(pStore, zBranch,
                                      &aAnchors[nAnchors])==SQLITE_OK ){
      nAnchors++;
    }
  }
  if( zDefault
   && chunkStoreFindBranch(pStore, zDefault, &aAnchors[nAnchors])==SQLITE_OK ){
    nAnchors++;
  }
  return remoteValidateGraphWithAnchors(
      pStore, aRoots, nRoots, aAnchors, nAnchors, pLeaves, pbMissing);
}

int doltliteValidateFetchedGraphWithLeaves(
  ChunkStore *pStore, const ProllyHash *pCommit,
  const char *zRemoteName, const char *zBranch, ProllyHashSet *pLeaves
){
  const BranchRef *aBranch;
  const TrackingBranch *aTracking;
  ProllyHash *aAnchors;
  int nBranch, nTracking, nAnchors = 0, bInstalled = 0, rc, i;

  refsTableGetBranches(&pStore->refs, &nBranch, &aBranch);
  refsTableGetTracking(&pStore->refs, &nTracking, &aTracking);
  /* A commit an installed ref names was validated when that ref landed, and
  ** gc has kept it whole since. Stores with an origin remote may be
  ** partially hydrated lazy clones, so verify its tree and leaf presence
  ** through the trusted-set check instead of returning unconditionally. */
  for(i=0; i<nBranch && !bInstalled; i++){
    if( prollyHashCompare(&aBranch[i].commitHash, pCommit)==0 ) bInstalled = 1;
  }
  for(i=0; i<nTracking && !bInstalled; i++){
    if( prollyHashCompare(&aTracking[i].commitHash, pCommit)==0 ) bInstalled = 1;
  }
  if( bInstalled ){
    if( chunkStoreFindRemote(pStore, "origin", 0)!=SQLITE_OK ) return SQLITE_OK;
    return remoteValidateGraphWithAnchors(
        pStore, pCommit, 1, pCommit, 1, pLeaves, 0);
  }
  aAnchors = sqlite3_malloc64(((sqlite3_uint64)nBranch+1)*sizeof(*aAnchors));
  if( !aAnchors ) return SQLITE_NOMEM;
  for(i=0; i<nBranch; i++) aAnchors[nAnchors++] = aBranch[i].commitHash;
  rc = chunkStoreFindTracking(pStore, zRemoteName, zBranch, &aAnchors[nAnchors]);
  if( rc==SQLITE_OK ) nAnchors++;
  if( rc==SQLITE_NOTFOUND ) rc = SQLITE_OK;
  if( rc==SQLITE_OK ){
    rc = remoteValidateGraphWithAnchors(
        pStore, pCommit, 1, aAnchors, nAnchors, pLeaves, 0);
  }
  sqlite3_free(aAnchors);
  return rc;
}

int remoteValidateFetchedGraph(
  ChunkStore *pStore, const ProllyHash *pCommit,
  const char *zRemoteName, const char *zBranch
){
  return doltliteValidateFetchedGraphWithLeaves(
      pStore, pCommit, zRemoteName, zBranch, 0);
}

/* *pbMissing: the graph is incomplete rather than unreadable, as when a
** push was interrupted or a gc swept chunks not yet referenced. */
static int remoteValidateRefsTargetGraphEx(
  ChunkStore *pStore, const u8 *pBlob, int nBlob,
  const char *zRef, ProllyHashSet *pLeaves, int *pbMissing
){
  ChunkStore refsView;
  ProllyHash aRoots[2];
  const BranchRef *aBranch;
  const TagRef *aTag;
  const char *zTag = remoteScopedTagName(zRef);
  int nBranch, nTag, rc, i;

  rc = remoteLoadRefsView(pBlob, nBlob, &refsView);
  if( rc!=SQLITE_OK ) return rc;
  if( zRef && zRef[0]==':' ){
    chunkStoreClose(&refsView);
    return SQLITE_OK;
  }
  if( zTag ){
    refsTableGetTags(&refsView.refs, &nTag, &aTag);
    i = csFindNamedRef(aTag, nTag, (int)sizeof(TagRef), zTag);
    rc = i>=0
       ? remoteValidateGraphTrusted(pStore, &aTag[i].commitHash, 1, 0,
                                    pLeaves, pbMissing)
       : SQLITE_NOTFOUND;
  }else{
    refsTableGetBranches(&refsView.refs, &nBranch, &aBranch);
    i = csFindNamedRef(aBranch, nBranch, (int)sizeof(BranchRef), zRef);
    if( i>=0 ){
      aRoots[0] = aBranch[i].commitHash;
      aRoots[1] = aBranch[i].workingSetHash;
      rc = remoteValidateGraphTrusted(pStore, aRoots, 2, zRef, pLeaves, pbMissing);
    }else{
      rc = SQLITE_NOTFOUND;
    }
  }
  chunkStoreClose(&refsView);
  return rc;
}

int doltliteValidateRefsTargetGraph(
  ChunkStore *pStore, const u8 *pBlob, int nBlob,
  const char *zRef, int *pbMissing
){
  return remoteValidateRefsTargetGraphEx(pStore, pBlob, nBlob, zRef, 0, pbMissing);
}

#define SYNC_BATCH_SIZE 4096

typedef struct SyncBatchBuf SyncBatchBuf;
struct SyncBatchBuf {
  ProllyHash aBatch[SYNC_BATCH_SIZE];
  ProllyHash aFetch[SYNC_BATCH_SIZE];
  u8 aPresent[SYNC_BATCH_SIZE];
  u8 aPut[SYNC_BATCH_SIZE];
  u8 *apData[SYNC_BATCH_SIZE];
  int anData[SYNC_BATCH_SIZE];
};

/* Fetched chunk must hash to the requested address, else wrong bytes are
** stored under their own hash and still walked by syncEnqueueChildren. */
static int syncVerifyFetchedChunk(
  const ProllyHash *pWant,
  const u8 *pData,
  int nData
){
  ProllyHash computed;
  if( !pData || nData<0 ) return SQLITE_CORRUPT;
  prollyHashCompute(pData, nData, &computed);
  if( prollyHashCompare(&computed, pWant)!=0 ) return SQLITE_CORRUPT;
  return SQLITE_OK;
}

/* A ref is published only after its whole graph is uploaded, so a root
** the destination already names as a branch, tag, or tracking target needs
** no partial-put rescan. */
static int syncRootIsPublished(const ChunkStore *pDstRefs,
                               const ProllyHash *pRoot){
  const BranchRef *aBranch;
  const TagRef *aTag;
  const TrackingBranch *aTracking;
  int nBranch;
  int nTag;
  int nTracking;
  int i;
  if( !pDstRefs ) return 0;
  refsTableGetBranches(&pDstRefs->refs, &nBranch, &aBranch);
  for(i=0; i<nBranch; i++){
    if( prollyHashCompare(&aBranch[i].commitHash, pRoot)==0 ) return 1;
  }
  refsTableGetTags(&pDstRefs->refs, &nTag, &aTag);
  for(i=0; i<nTag; i++){
    if( prollyHashCompare(&aTag[i].commitHash, pRoot)==0 ) return 1;
  }
  refsTableGetTracking(&pDstRefs->refs, &nTracking, &aTracking);
  for(i=0; i<nTracking; i++){
    if( prollyHashCompare(&aTracking[i].commitHash, pRoot)==0 ) return 1;
  }
  return 0;
}

static int syncMissingChunk(DoltliteRemote *pRemote, const ProllyHash *pHash){
  char zHex[PROLLY_HASH_SIZE*2+1];
  doltliteHashToHex(pHash, zHex);
  sqlite3_snprintf(sizeof(pRemote->zMissingChunkError),
      pRemote->zMissingChunkError, "remote is missing chunk %s", zHex);
  return SQLITE_NOTFOUND;
}

static int syncProcessFetchedChunk(
  DoltliteRemote *pSrc,
  DoltliteRemote *pDst,
  const ProllyHash *pHash,
  int bPut,
  const u8 *pData,
  int nData,
  SyncQueue *pQueue,
  ProllyHashSet *pSeen,
  ProllyHashSet *pLeaves
){
  int rc = SQLITE_OK;
  int bVerified = pSrc->bGetVerifies && pData && nData>=0;
  if( !bVerified && (!bPut || !pDst->bPutVerifies) ){
    rc = syncVerifyFetchedChunk(pHash, pData, nData);
    if( rc!=SQLITE_OK ) return rc;
    bVerified = 1;
  }
  if( bPut ){
    if( bVerified && pDst->xPutChunkVerified ){
      rc = pDst->xPutChunkVerified(pDst, pHash, pData, nData);
    }else{
      rc = pDst->xPutChunk(pDst, pHash, pData, nData);
    }
  }
  if( rc==SQLITE_OK ){
    int nChild = 0;
    rc = syncEnqueueChildren(pData, nData, pQueue, pSeen, &nChild);
    if( rc==SQLITE_OK && pLeaves && bPut && nChild==0 ){
      rc = prollyHashSetAdd(pLeaves, pHash);
    }
  }
  return rc;
}

/* pDstRefs, when set, holds the destination's refs: roots that are
** already published ref targets skip the partial-put resume scan. */
int syncChunks(
  DoltliteRemote *pSrc,
  DoltliteRemote *pDst,
  ProllyHash *aRoots,
  int nRoots,
  const ChunkStore *pDstRefs,
  ProllyHashSet *pLeaves
){
  SyncQueue queue;
  ProllyHashSet seen;
  SyncBatchBuf *pB;
  int bFirstBatch = 1;
  int bResumeScan = 0;
  int rc, i;

  pSrc->zMissingChunkError[0] = 0;
  if( doltliteRemoteInterrupted(pSrc) || doltliteRemoteInterrupted(pDst) ){
    return SQLITE_INTERRUPT;
  }
  pB = sqlite3_malloc64(sizeof(*pB));
  if( !pB ) return SQLITE_NOMEM;

  rc = syncQueueInit(&queue);
  if( rc!=SQLITE_OK ){
    sqlite3_free(pB);
    return rc;
  }

  rc = prollyHashSetInit(&seen, 256);
  if( rc!=SQLITE_OK ){
    syncQueueFree(&queue);
    sqlite3_free(pB);
    return rc;
  }

  for(i=0; i<nRoots && rc==SQLITE_OK; i++){
    rc = syncEnqueueIfNew(&queue, &seen, &aRoots[i]);
  }

  while( rc==SQLITE_OK && syncQueuePending(&queue) > 0 ){
    int nBatch = 0;

    if( doltliteRemoteInterrupted(pSrc) || doltliteRemoteInterrupted(pDst) ){
      rc = SQLITE_INTERRUPT;
      break;
    }
    while( nBatch < SYNC_BATCH_SIZE
        && syncQueuePop(&queue, &pB->aBatch[nBatch]) ){
      nBatch++;
    }
    if( nBatch == 0 ) break;

    rc = pDst->xHasChunks(pDst, pB->aBatch, nBatch, pB->aPresent);
    if( rc!=SQLITE_OK ) break;
    if( bFirstBatch && pDst->bForceResumeScan ){
      bResumeScan = 1;
      pDst->bForceResumeScan = 0;
    }else if( bFirstBatch && pDst->bResumePartialPuts ){
      for(i=0; i<nBatch; i++){
        if( pB->aPresent[i]
         && !syncRootIsPublished(pDstRefs, &pB->aBatch[i]) ){
          bResumeScan = 1;
          break;
        }
      }
    }
    bFirstBatch = 0;

    /* A resumed partial put may have persisted a parent before missing
    ** descendants; scan below present roots. */
    {
      int nFetch = 0;

      for(i=0; i<nBatch; i++){
        if( !pB->aPresent[i] || bResumeScan ){
          pB->aFetch[nFetch] = pB->aBatch[i];
          pB->aPut[nFetch] = !pB->aPresent[i];
          nFetch++;
        }
      }
      if( nFetch==0 ) continue;

      if( pSrc->xGetChunks ){
        memset(pB->apData, 0, sizeof(pB->apData[0]) * nFetch);
        rc = pSrc->xGetChunks(pSrc, pB->aFetch, nFetch, pB->apData, pB->anData);
        for(i=0; i<nFetch && rc==SQLITE_OK; i++){
          if( !pB->apData[i] ){
            rc = syncMissingChunk(pSrc, &pB->aFetch[i]);
          }else{
            rc = syncProcessFetchedChunk(pSrc, pDst, &pB->aFetch[i], pB->aPut[i],
                                         pB->apData[i], pB->anData[i],
                                         &queue, &seen, pLeaves);
          }
        }
        for(i=0; i<nFetch; i++) sqlite3_free(pB->apData[i]);
      }else{
        for(i=0; i<nFetch && rc==SQLITE_OK; i++){
          u8 *data = 0;
          int nData = 0;
          rc = pSrc->xGetChunk(pSrc, &pB->aFetch[i], &data, &nData);
          if( rc==SQLITE_NOTFOUND ){
            rc = syncMissingChunk(pSrc, &pB->aFetch[i]);
          }
          if( rc==SQLITE_OK ){
            rc = syncProcessFetchedChunk(pSrc, pDst, &pB->aFetch[i], pB->aPut[i],
                                         data, nData, &queue, &seen, pLeaves);
          }
          sqlite3_free(data);
        }
      }
    }
  }

  prollyHashSetFree(&seen);
  syncQueueFree(&queue);
  sqlite3_free(pB);
  if( rc==SQLITE_OK
   && (doltliteRemoteInterrupted(pSrc) || doltliteRemoteInterrupted(pDst)) ){
    rc = SQLITE_INTERRUPT;
  }
  return rc;
}

/* FsRemote and LocalAsRemote both start with this prefix so chunk/refs
** reads, locking, and scoped refs checks share one implementation. */
typedef struct RemoteStoreHdr RemoteStoreHdr;
struct RemoteStoreHdr {
  DoltliteRemote base;
  ChunkStore *pStore;
  int locked;
  int bTolerateEmptyRefresh;
};

/* A sync asks the remote about every child of each node it walks, and those
** hashes land on index pages at random. */
#define FS_REMOTE_CACHE_BYTES ((i64)64*1024*1024)
#define FS_PENDING_DRAIN_LIMIT ((i64)64*1024*1024)

typedef struct FsRemote FsRemote;
struct FsRemote {
  DoltliteRemote base;
  ChunkStore *pStore;
  int locked;
  int bTolerateEmptyRefresh;
  i64 nDrainLimit;
  ChunkStore store;
};

static int remoteGetChunk(DoltliteRemote *pRemote, const ProllyHash *pHash,
                          u8 **ppData, int *pnData){
  return chunkStoreGet(((RemoteStoreHdr*)pRemote)->pStore, pHash, ppData, pnData);
}

int doltliteSyncChunks(
  DoltliteRemote *pSrc,
  DoltliteRemote *pDst,
  ProllyHash *aRoots,
  int nRoots
){
  ChunkStore *pDstRefs = (pDst && pDst->xGetChunk==remoteGetChunk)
      ? ((RemoteStoreHdr*)pDst)->pStore : 0;
  return syncChunks(pSrc, pDst, aRoots, nRoots, pDstRefs,
                    pDst ? pDst->pSyncedLeaves : 0);
}

static int remoteGetChunks(DoltliteRemote *pRemote, const ProllyHash *aHash,
                           int nHash, u8 **apData, int *anData){
  ChunkStore *pStore = ((RemoteStoreHdr*)pRemote)->pStore;
  int i = 0;
  int iPrefetched = 0;
  int rc = SQLITE_OK;
  if( nHash<0 ) return SQLITE_MISUSE;
  if( nHash==0 ) return SQLITE_OK;
  memset(apData, 0, nHash*sizeof(*apData));
  memset(anData, 0, nHash*sizeof(*anData));
  while( i<nHash && rc==SQLITE_OK ){
    int nRead;
    if( doltliteRemoteInterrupted(pRemote) ) return SQLITE_INTERRUPT;
    /* A lazy store faults each absent chunk with its own origin request;
    ** fetch this batch's absent chunks in one batched request first. */
    if( pStore->pChunkSource && i>=iPrefetched ){
      int nPrefetch = MIN(nHash-i, CHUNK_READ_BATCH_MAX);
      rc = chunkStoreSourcePrefetchMany(pStore, &aHash[i], nPrefetch);
      if( rc!=SQLITE_OK ) break;
      iPrefetched = i + nPrefetch;
    }
    rc = chunkStoreReadBatch(pStore, &aHash[i],
                             MIN(nHash-i, CHUNK_READ_BATCH_MAX),
                             &apData[i], &anData[i], &nRead);
    i += nRead;
  }
  return rc;
}

static int remotePutChunkEx(DoltliteRemote *pRemote, const ProllyHash *pHash,
                            const u8 *pData, int nData, int bVerified){
  ChunkStore *pStore = ((RemoteStoreHdr*)pRemote)->pStore;
  if( !pData || nData<0 ) return SQLITE_CORRUPT;
  return bVerified ? chunkStorePutHashed(pStore, pData, nData, pHash)
                   : chunkStorePutChecked(pStore, pHash, pData, nData);
}

static int remoteHasChunks(DoltliteRemote *pRemote, const ProllyHash *aHash,
                           int nHash, u8 *aResult){
  ChunkStore *pStore = ((RemoteStoreHdr*)pRemote)->pStore;
  int i;
  for(i=0; i<nHash; i++){
    int has = 0;
    int rc = chunkStoreHas(pStore, &aHash[i], &has);
    if( rc!=SQLITE_OK ) return rc;
    aResult[i] = has ? 1 : 0;
  }
  return SQLITE_OK;
}

static int remoteGetRefs(DoltliteRemote *pRemote, u8 **ppData, int *pnData){
  ChunkStore *pStore = ((RemoteStoreHdr*)pRemote)->pStore;
  *ppData = 0;
  *pnData = 0;
  if( prollyHashIsEmpty(refsTableGetHash(&pStore->refs)) ){
    return SQLITE_NOTFOUND;
  }
  return chunkStoreGetRefsBlob(pStore, refsTableGetHash(&pStore->refs),
                               ppData, pnData);
}

void doltliteRemoteSetBusyHandler(
  DoltliteRemote *p,
  int (*xBusy)(void*),
  void *pBusyArg
){
  if( !p ) return;
  p->xBusy = xBusy;
  p->pBusyArg = pBusyArg;
}

int doltliteRemoteInterrupted(DoltliteRemote *p){
  return p && p->db && sqlite3_is_interrupted(p->db)
      && !doltliteVcInterruptDeferred(p->db, 0);
}

void doltliteRemoteInstalled(DoltliteRemote *p){
  if( p->db ) doltliteVcCommandInstalled(p->db);
}

/* A remote opened outside a connection has no busy handler to consult; keep
** the fixed schedule for it rather than failing on the first contention. */
static int fsBusyRetry(DoltliteRemote *pRemote, int nBusy){
  if( doltliteRemoteInterrupted(pRemote) ) return 0;
  if( pRemote && pRemote->xBusy ) return pRemote->xBusy(pRemote->pBusyArg);
  return doltliteRemoteDefaultBusyRetry(nBusy);
}

int localLockWithBusy(DoltliteRemote *pRemote, ChunkStore *cs){
  int nBusy = 0;
  int rc;
  if( doltliteRemoteInterrupted(pRemote) ) return SQLITE_INTERRUPT;
  do {
    rc = chunkStoreLockAndRefresh(cs);
  }while( rc==SQLITE_BUSY && fsBusyRetry(pRemote, nBusy++) );
  if( rc==SQLITE_BUSY && doltliteRemoteInterrupted(pRemote) ){
    rc = SQLITE_INTERRUPT;
  }
  return rc;
}

static int remoteEnsureLocked(RemoteStoreHdr *p){
  int nBusy = 0;
  int rc;
  if( p->bTolerateEmptyRefresh && doltliteRemoteInterrupted(&p->base) ){
    return SQLITE_INTERRUPT;
  }
  if( p->locked ) return SQLITE_OK;
  do {
    rc = chunkStoreLockAndRefresh(p->pStore);
  }while( rc==SQLITE_BUSY && fsBusyRetry(&p->base, nBusy++) );
  if( rc==SQLITE_OK ){
    rc = chunkStoreForceRefresh(p->pStore);
    if( p->bTolerateEmptyRefresh
     && (rc==SQLITE_CANTOPEN || rc==SQLITE_NOTADB) ){
      rc = SQLITE_OK;
    }
  }
  if( rc!=SQLITE_OK ){
    chunkStoreUnlock(p->pStore);
    return rc;
  }
  p->locked = 1;
  return SQLITE_OK;
}

static int fsPutChunkImpl(DoltliteRemote *pRemote, const ProllyHash *pHash,
                          const u8 *pData, int nData, int bVerified){
  FsRemote *p = (FsRemote*)pRemote;
  int rc = remoteEnsureLocked((RemoteStoreHdr*)pRemote);
  if( rc!=SQLITE_OK ) return rc;
  if( !pData || nData<0 ) return SQLITE_CORRUPT;
  /* On an empty remote.db, commit the first batch unrooted before staging
  ** crosses the drain limit so subsequent drains append directly to remote.db
  ** instead of a transient spill file. */
  if( !p->store.isMemory
   && (p->store.file.pFile==0 || p->store.file.iFileSize<=0)
   && p->store.staging.nPending>0
   && p->store.staging.nWriteBuf + (i64)CS_WAL_CHUNK_HDR_SIZE + (i64)nData
        >= p->nDrainLimit ){
    rc = chunkStoreCommit(&p->store);
    if( rc!=SQLITE_OK ) return rc;
  }
  return remotePutChunkEx(pRemote, pHash, pData, nData, bVerified);
}

static int fsPutChunk(DoltliteRemote *pRemote, const ProllyHash *pHash,
                      const u8 *pData, int nData){
  return fsPutChunkImpl(pRemote, pHash, pData, nData, 0);
}

static int fsPutChunkVerified(DoltliteRemote *pRemote, const ProllyHash *pHash,
                              const u8 *pData, int nData){
  return fsPutChunkImpl(pRemote, pHash, pData, nData, 1);
}

static int fsGetRefs(DoltliteRemote *pRemote, u8 **ppData, int *pnData){
  FsRemote *p = (FsRemote*)pRemote;
  int changed = 0;
  int rc;
  if( doltliteRemoteInterrupted(pRemote) ) return SQLITE_INTERRUPT;
  if( p->locked ){
    return remoteGetRefs(pRemote, ppData, pnData);
  }
  /* Committed refs are a read. The graph lock is exclusive, so taking it
  ** fails a fetch while a writer holds a transaction. */
  rc = chunkStoreRefreshIfChanged(&p->store, &changed);
  if( rc!=SQLITE_OK ) return rc;
  return remoteGetRefs(pRemote, ppData, pnData);
}

static int remoteSetRefs(DoltliteRemote *pRemote, const char *zBranch,
                         int bForce, const u8 *pData, int nData){
  RemoteStoreHdr *p = (RemoteStoreHdr*)pRemote;
  int bMissing = 0;
  int rc = doltliteValidateScopedRefsUpdate(p->pStore, pData, nData,
                                            zBranch, bForce, &bMissing);
  if( rc==SQLITE_OK ){
    rc = remoteValidateRefsTargetGraphEx(p->pStore, pData, nData, zBranch,
                                         pRemote->pSyncedLeaves, &bMissing);
    if( rc==SQLITE_CORRUPT && bMissing ) rc = SQLITE_BUSY_SNAPSHOT;
  }
  if( bMissing ) p->base.bForceResumeScan = 1;
  if( rc!=SQLITE_OK ) return rc;
  return doltliteInstallPushedRefsBlob(p->pStore, pData, nData, zBranch);
}

static int fsSetRefsIf(
  DoltliteRemote *pRemote, const ProllyHash *pExpectedRefsHash,
  const char *zBranch, int bForce, const u8 *pData, int nData
){
  FsRemote *p = (FsRemote*)pRemote;
  ProllyHash expected;
  int rc;
  if( pExpectedRefsHash ) expected = *pExpectedRefsHash;
  else memset(&expected, 0, sizeof(expected));
  rc = remoteEnsureLocked((RemoteStoreHdr*)p);
  if( rc!=SQLITE_OK ) return rc;
  if( prollyHashCompare(refsTableGetHash(&p->store.refs), &expected)!=0 ){
    rc = SQLITE_BUSY_SNAPSHOT;
  }else{
    rc = remoteSetRefs(pRemote, zBranch, bForce, pData, nData);
  }
  if( rc!=SQLITE_OK ){
    chunkStoreRollback(&p->store);
    chunkStoreUnlock(&p->store);
    p->locked = 0;
  }
  return rc;
}

static int remoteCheckRefsIf(
  DoltliteRemote *pRemote, const ProllyHash *pExpectedRefsHash,
  const char *zBranch, int bForce, const u8 *pData, int nData
){
  RemoteStoreHdr *p = (RemoteStoreHdr*)pRemote;
  int rc = remoteEnsureLocked(p);
  if( rc!=SQLITE_OK ) return rc;
  if( prollyHashCompare(refsTableGetHash(&p->pStore->refs),
                        pExpectedRefsHash)!=0 ){
    rc = SQLITE_BUSY_SNAPSHOT;
  }
  if( rc==SQLITE_OK ){
    int bMissing = 0;
    rc = doltliteValidateScopedRefsUpdate(p->pStore, pData, nData,
                                          zBranch, bForce, &bMissing);
    if( bMissing ) p->base.bForceResumeScan = 1;
  }
  chunkStoreUnlock(p->pStore);
  p->locked = 0;
  return rc;
}

static int fsCommit(DoltliteRemote *pRemote){
  FsRemote *p = (FsRemote*)pRemote;
  int rc = doltliteRemoteInterrupted(pRemote) ? SQLITE_INTERRUPT
         : doltliteRemotePersistRefs(&p->store);
  if( rc==SQLITE_OK ) doltliteRemoteInstalled(pRemote);
  if( p->locked ){
    if( rc!=SQLITE_OK ) chunkStoreRollback(&p->store);
    chunkStoreUnlock(&p->store);
    p->locked = 0;
  }
  return rc;
}

static void fsClose(DoltliteRemote *pRemote){
  FsRemote *p = (FsRemote*)pRemote;
  if( p->locked ){
    chunkStoreRollback(&p->store);
    chunkStoreUnlock(&p->store);
  }
  chunkStoreClose(&p->store);
  sqlite3_free(p);
}

static void remoteInitCommonVtable(DoltliteRemote *p){
  p->xGetChunk = remoteGetChunk;
  p->xGetChunks = remoteGetChunks;
  p->bResumePartialPuts = 1;
  p->bPutVerifies = 1;
  p->bGetVerifies = 1;
  p->xHasChunks = remoteHasChunks;
  p->xSetRefs = remoteSetRefs;
  p->xCheckRefsIf = remoteCheckRefsIf;
}

static DoltliteRemote *fsRemoteOpen(sqlite3_vfs *pVfs, const char *zPath,
                                    int flags){
  FsRemote *p = sqlite3_malloc(sizeof(FsRemote));
  int rc;
  if( !p ) return 0;
  memset(p, 0, sizeof(FsRemote));
  remoteInitCommonVtable(&p->base);
  p->base.xPutChunk = fsPutChunk;
  p->base.xPutChunkVerified = fsPutChunkVerified;
  p->base.xGetRefs = fsGetRefs;
  p->base.xSetRefsIf = fsSetRefsIf;
  p->base.xCommit = fsCommit;
  p->base.xClose = fsClose;
  p->pStore = &p->store;
  p->bTolerateEmptyRefresh = 1;
  p->nDrainLimit = FS_PENDING_DRAIN_LIMIT;
#if defined(SQLITE_TEST) || defined(DOLTLITE_MECH_REPRO)
  {
    const char *zDrain = getenv("DOLTLITE_CHUNK_PENDING_DRAIN_LIMIT");
    if( zDrain && zDrain[0] && atoi(zDrain)>0 ) p->nDrainLimit = (i64)atoi(zDrain);
  }
#endif
  rc = chunkStoreOpen(&p->store, pVfs, zPath, flags);
  if( rc!=SQLITE_OK ){
    sqlite3_free(p);
    return 0;
  }
  /* A zero-byte or torn creation file opens as an empty database. It has
  ** no repository, so a read-only remote cannot fetch or clone it. A
  ** foreign file still opens and fails later as not a database. */
  if( (flags & SQLITE_OPEN_READONLY)!=0
   && !p->store.notADatabase && !p->store.corruptHeader
   && chunkStoreIsEmpty(&p->store) ){
    chunkStoreClose(&p->store);
    sqlite3_free(p);
    return 0;
  }
  csIndexCacheSetBudget(&p->store,
      csIndexCacheBudgetFor(&p->store, FS_REMOTE_CACHE_BYTES));
  return &p->base;
}

DoltliteRemote *doltliteFsRemoteOpen(sqlite3_vfs *pVfs, const char *zPath){
  return fsRemoteOpen(pVfs, zPath,
      SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_MAIN_DB);
}

DoltliteRemote *doltliteRemoteOpenReadOnly(sqlite3_vfs *pVfs, const char *zUrl){
  if( strncmp(zUrl, "file://", 7)==0 ){
    return fsRemoteOpen(pVfs, zUrl + 7,
                        SQLITE_OPEN_READONLY | SQLITE_OPEN_MAIN_DB);
  }
  if( sqlite3_strnicmp(zUrl, "http://", 7)==0
   || sqlite3_strnicmp(zUrl, "https://", 8)==0 ){
    return doltliteHttpRemoteOpen(zUrl);
  }
  return 0;
}

ChunkStore *doltliteFsRemoteStoreForTest(DoltliteRemote *pRemote){
  FsRemote *p = (FsRemote*)pRemote;
  return p ? p->pStore : 0;
}

typedef struct LocalAsRemote LocalAsRemote;
struct LocalAsRemote {
  DoltliteRemote base;
  ChunkStore *pStore;
  int locked;
  int bTolerateEmptyRefresh;
  int bHadPending;
  int bCheckPauseFile;
  i64 nFlushBytes;
};

static void remoteRestoreMaskedWorkingSets(
  ChunkStore *cs, CsWorkingSetMask *a, int n
){
  int i;
  for(i=0; i<n; i++){
    int j;
    if( !a[i].bMasked ) continue;
    a[i].bMasked = 0;
    j = csFindNamedRef(cs->refs.aBranches, cs->refs.nBranches,
                       (int)sizeof(BranchRef), a[i].zBranch);
    if( j>=0 ) cs->refs.aBranches[j].workingSetHash = a[i].hash;
  }
}

int remoteMaskWorkingSets(ChunkStore *cs, RemoteWsMaskGuard *pGuard){
  int rc;
  memset(pGuard, 0, sizeof(*pGuard));
  if( cs->bDeferPublish ) return SQLITE_OK;
  rc = chunkStoreCaptureWorkingSets(cs, &pGuard->aMask, &pGuard->nMask);
  if( rc==SQLITE_OK ){
    rc = chunkStoreMaskDeferredWorkingSets(
        cs, pGuard->aMask, pGuard->nMask, &pGuard->nMasked);
  }
  return rc;
}

int remoteFinishWorkingSetMask(
  ChunkStore *cs, RemoteWsMaskGuard *pGuard, int bUnmask
){
  int bDidUnmask = 0;
  if( pGuard->nMasked>0 ){
    if( bUnmask ){
      chunkStoreUnmaskWorkingSets(cs, pGuard->aMask, pGuard->nMask);
      bDidUnmask = 1;
    }else{
      remoteRestoreMaskedWorkingSets(cs, pGuard->aMask, pGuard->nMask);
    }
  }
  chunkStoreFreeWorkingSetMask(pGuard->aMask, pGuard->nMask);
  memset(pGuard, 0, sizeof(*pGuard));
  return bDidUnmask;
}

/* The commit adopts peer refs under the graph lock while preserving any
** deferred in-transaction working sets in memory. A caller already holding
** the lock publishes the batch in its own commit. */
static int localFlushChunks(LocalAsRemote *p){
  ChunkStore *cs = p->pStore;
  RemoteWsMaskGuard wsMask;
  int rc, nBusy = 0;

  if( cs->staging.nPending==0 && cs->staging.nRecentUncommitted==0 ){
    return SQLITE_OK;
  }
  if( p->locked || cs->lockDepth>0 ) return SQLITE_OK;
  do {
    rc = chunkStoreLockAndRefresh(cs);
  }while( rc==SQLITE_BUSY && fsBusyRetry(&p->base, nBusy++) );
  if( rc!=SQLITE_OK ) return rc;
  p->locked = 1;
  rc = remoteMaskWorkingSets(cs, &wsMask);
  if( rc==SQLITE_OK ) rc = chunkStoreAdoptDiskState(cs);
  if( rc==SQLITE_OK ){
    nBusy = 0;
    do {
      rc = chunkStoreCommitWithBusyHandler(cs, 0, 0);
    }while( rc==SQLITE_BUSY && fsBusyRetry(&p->base, nBusy++) );
  }
  if( rc==SQLITE_OK ){
    p->bHadPending = 0;
  }else if( !p->bHadPending ){
    chunkStoreRollback(cs);
  }
  (void)remoteFinishWorkingSetMask(cs, &wsMask, rc==SQLITE_OK);
  chunkStoreUnlock(cs);
  p->locked = 0;
  return rc;
}

/* Test pause hook: when env var zEnvName names a path (and exists if
** bRequireExisting), write <path>.ready and wait until <path> disappears
** (bounded by maxWaitMs when > 0). If bCheckFail and <path>.fail exists
** after the wait, return SQLITE_ERROR. */
int remoteWaitForPauseFile(const char *zEnvName, int bRequireExisting,
                           int maxWaitMs, int bCheckFail){
  const char *zPause = getenv(zEnvName);
  sqlite3_vfs *pVfs;
  sqlite3_file *pReady = 0;
  char zReady[512];
  int exists = 0, waited = 0;

  if( !zPause || !zPause[0] ) return SQLITE_OK;
  pVfs = sqlite3_vfs_find(0);
  if( !pVfs ) return SQLITE_OK;
  if( bRequireExisting
   && (sqlite3OsAccess(pVfs, zPause, SQLITE_ACCESS_EXISTS, &exists)!=SQLITE_OK
       || !exists) ){
    return SQLITE_OK;
  }
  memset(zReady, 0, sizeof(zReady));
  sqlite3_snprintf(sizeof(zReady)-1, zReady, "%s.ready", zPause);
  if( sqlite3OsOpenMalloc(pVfs, zReady, &pReady,
        SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_MAIN_DB, 0)
      ==SQLITE_OK ){
    /* xAccess reports an empty file as missing. */
    sqlite3OsWrite(pReady, "x", 1, 0);
    sqlite3OsCloseFree(pReady);
  }
  while( (maxWaitMs<=0 || waited<maxWaitMs)
      && sqlite3OsAccess(pVfs, zPause, SQLITE_ACCESS_EXISTS, &exists)==SQLITE_OK
      && exists ){
    sqlite3_sleep(20);
    waited += 20;
  }
  if( bCheckFail ){
    char zFail[512];
    int failExists = 0;
    sqlite3_snprintf(sizeof(zFail), zFail, "%s.fail", zPause);
    if( sqlite3OsAccess(pVfs, zFail, SQLITE_ACCESS_EXISTS, &failExists)==SQLITE_OK
     && failExists ){
      return SQLITE_ERROR;
    }
  }
  return SQLITE_OK;
}

static int localPutChunkImpl(DoltliteRemote *pRemote, const ProllyHash *pHash,
                             const u8 *pData, int nData, int bVerified){
  LocalAsRemote *p = (LocalAsRemote*)pRemote;
  int rc;
  if( doltliteRemoteInterrupted(pRemote) ) return SQLITE_INTERRUPT;
  /* Chunks are content-addressed and unreferenced until the tracking ref is
  ** installed, so the download itself does not hold the graph lock. */
  rc = remotePutChunkEx(pRemote, pHash, pData, nData, bVerified);
  if( rc!=SQLITE_OK ) return rc;
  if( p->bCheckPauseFile ){
    rc = remoteWaitForPauseFile("DOLTLITE_PAUSE_DURING_LOCAL_PUT", 1, 30000, 1);
    if( rc!=SQLITE_OK ) return rc;
  }
  if( p->locked || p->pStore->lockDepth>0 ) return SQLITE_OK;
  if( p->nFlushBytes>0 ? (p->pStore->staging.nWriteBuf >= p->nFlushBytes)
                       : chunkStoreStagingExceedsDrain(p->pStore) ){
    return localFlushChunks(p);
  }
  return SQLITE_OK;
}

static int localPutChunk(DoltliteRemote *pRemote, const ProllyHash *pHash,
                         const u8 *pData, int nData){
  return localPutChunkImpl(pRemote, pHash, pData, nData, 0);
}

static int localPutChunkVerified(DoltliteRemote *pRemote,
                                 const ProllyHash *pHash,
                                 const u8 *pData, int nData){
  return localPutChunkImpl(pRemote, pHash, pData, nData, 1);
}

static int localSetRefsIf(
  DoltliteRemote *pRemote, const ProllyHash *pExpectedRefsHash,
  const char *zBranch, int bForce, const u8 *pData, int nData
){
  LocalAsRemote *p = (LocalAsRemote*)pRemote;
  ProllyHash expected;
  if( pExpectedRefsHash ) expected = *pExpectedRefsHash;
  else memset(&expected, 0, sizeof(expected));
  if( prollyHashCompare(refsTableGetHash(&p->pStore->refs), &expected)!=0 ){
    return SQLITE_BUSY_SNAPSHOT;
  }
  return remoteSetRefs(pRemote, zBranch, bForce, pData, nData);
}

static int localCommit(DoltliteRemote *pRemote){
  LocalAsRemote *p = (LocalAsRemote*)pRemote;
  int rc;
  if( p->locked ){
    rc = chunkStoreCommit(p->pStore);
    if( rc!=SQLITE_OK ) chunkStoreRollback(p->pStore);
    chunkStoreUnlock(p->pStore);
    p->locked = 0;
    return rc;
  }
  /* The caller already holds the graph lock. Leave the batch for that
  ** commit, and do not drop their hold. */
  if( p->pStore->lockDepth>0 ) return SQLITE_OK;
  return localFlushChunks(p);
}

static void localClose(DoltliteRemote *pRemote){
  LocalAsRemote *p = (LocalAsRemote*)pRemote;
  ChunkStore *cs = p->pStore;
  if( p->locked ){
    chunkStoreRollback(cs);
    chunkStoreUnlock(cs);
  }else if( !p->bHadPending && cs->lockDepth<=0
         && cs->staging.nRecentUncommitted==0 && cs->staging.nPending>0 ){
    /* A failed download must not leave staged chunks for a later commit.
    ** Batches already committed are unreferenced until gc. */
    chunkStoreRollback(cs);
  }
  sqlite3_free(p);
}

/* The local store waits on its lock under the same busy handler as the
** remote it is syncing with: both belong to the calling connection. */
DoltliteRemote *doltliteLocalAsRemote(ChunkStore *pLocal,
                                      DoltliteRemote *pPeer){
  LocalAsRemote *p = sqlite3_malloc(sizeof(LocalAsRemote));
  const char *zPause, *zFlush;
  if( !p ) return 0;
  memset(p, 0, sizeof(LocalAsRemote));
  if( pPeer ){
    p->base.xBusy = pPeer->xBusy;
    p->base.pBusyArg = pPeer->pBusyArg;
    p->base.db = pPeer->db;
  }
  remoteInitCommonVtable(&p->base);
  p->base.xPutChunk = localPutChunk;
  p->base.xPutChunkVerified = localPutChunkVerified;
  p->base.xGetRefs = remoteGetRefs;
  p->base.xSetRefsIf = localSetRefsIf;
  p->base.xCommit = localCommit;
  p->base.xClose = localClose;
  p->pStore = pLocal;
  p->bHadPending = pLocal->staging.nPending > 0;
  zPause = getenv("DOLTLITE_PAUSE_DURING_LOCAL_PUT");
  zFlush = getenv("DOLTLITE_FETCH_FLUSH_BYTES");
  p->bCheckPauseFile = (zPause && zPause[0]) ? 1 : 0;
  if( zFlush && zFlush[0] && atoi(zFlush)>0 ) p->nFlushBytes = (i64)atoi(zFlush);
  return &p->base;
}

int syncIsAncestor(
  ChunkStore *cs, const ProllyHash *pAncestor, const ProllyHash *pDescendant,
  int *pIsAncestor, int *pbMissing
){
  SyncQueue queue;
  ProllyHashSet visited;
  int rc;

  *pIsAncestor = 0;
  if( prollyHashCompare(pAncestor, pDescendant)==0 ){
    *pIsAncestor = 1;
    return SQLITE_OK;
  }
  rc = syncQueueInit(&queue);
  if( rc!=SQLITE_OK ) return rc;
  rc = prollyHashSetInit(&visited, 256);
  if( rc!=SQLITE_OK ){
    syncQueueFree(&queue);
    return rc;
  }
  rc = syncEnqueueIfNew(&queue, &visited, pDescendant);
  while( rc==SQLITE_OK && !*pIsAncestor ){
    ProllyHash current;
    u8 *data = 0;
    int nData = 0;
    if( !syncQueuePop(&queue, &current) ) break;
    rc = chunkStoreGet(cs, &current, &data, &nData);
    if( rc==SQLITE_NOTFOUND && !chunkStoreSourceEnabled(cs) ){
      remoteClearStoreMissingErrors(cs);
      if( pbMissing ) *pbMissing = 1;
      rc = SQLITE_OK;
    }
    if( rc!=SQLITE_OK || !data ) break;
    if( doltliteClassifyChunk(data, nData)==CHUNK_COMMIT ){
      DoltliteCommit commit;
      memset(&commit, 0, sizeof(commit));
      rc = doltliteCommitDeserialize(data, nData, &commit);
      if( rc==SQLITE_OK ){
        int pi;
        for(pi=0; pi<doltliteCommitParentCount(&commit) && rc==SQLITE_OK; pi++){
          const ProllyHash *pParent = doltliteCommitParentHash(&commit, pi);
          if( !pParent || prollyHashIsEmpty(pParent) ) continue;
          if( prollyHashCompare(pParent, pAncestor)==0 ){
            *pIsAncestor = 1;
            break;
          }
          rc = syncEnqueueIfNew(&queue, &visited, pParent);
        }
      }
      doltliteCommitClear(&commit);
    }
    sqlite3_free(data);
  }
  prollyHashSetFree(&visited);
  syncQueueFree(&queue);
  return rc;
}

#endif
