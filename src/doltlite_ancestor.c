
#ifdef DOLTLITE_PROLLY

#include "doltlite_ancestor.h"
#include "doltlite_closure.h"
#include "doltlite_commit.h"
#include "chunk_store.h"
#include "doltlite_internal.h"
#include "doltlite_register.h"
#include "doltlite_vtab_util.h"
#include "doltlite_cmd.h"
#include <string.h>

static int loadCommitByHash(sqlite3 *db, const ProllyHash *hash,
                            DoltliteCommit *pCommit){
  if( prollyHashIsEmpty(hash) ) return SQLITE_NOTFOUND;
  (void)sqlite3FaultSim(959);
  return doltliteLoadCommit(db, hash, pCommit);
}

typedef struct AncestorNode AncestorNode;
typedef struct AncestorGraph AncestorGraph;

struct AncestorNode {
  ProllyHash hash;
  int aParent[DOLTLITE_MAX_PARENTS];
  int nParent;
  int aDistance[2];
  /* 1 + max(parent heights). Matches Dolt's commit height. */
  i64 height;
  u8 redundant;
};

struct AncestorGraph {
  AncestorNode *aNode;
  int nNode;
  int nAlloc;
  int *aSlot;
  int nSlot;
  int nUsed;
};

static int ancestorGraphInit(AncestorGraph *pGraph){
  memset(pGraph, 0, sizeof(*pGraph));
  pGraph->nSlot = 256;
  pGraph->aSlot = sqlite3_malloc64(
      (sqlite3_uint64)pGraph->nSlot * sizeof(int));
  if( !pGraph->aSlot ) return SQLITE_NOMEM;
  memset(pGraph->aSlot, 0, (size_t)pGraph->nSlot * sizeof(int));
  return SQLITE_OK;
}

static void ancestorGraphClear(AncestorGraph *pGraph){
  sqlite3_free(pGraph->aNode);
  sqlite3_free(pGraph->aSlot);
  memset(pGraph, 0, sizeof(*pGraph));
}

static int ancestorGraphFind(
  const AncestorGraph *pGraph,
  const ProllyHash *pHash
){
  u32 iSlot = doltliteHashSlot(pHash, pGraph->nSlot);
  int i;
  for(i=0; i<pGraph->nSlot; i++){
    int iNode = pGraph->aSlot[(iSlot + (u32)i) & (pGraph->nSlot - 1)];
    if( iNode==0 ) return -1;
    iNode--;
    if( prollyHashCompare(&pGraph->aNode[iNode].hash, pHash)==0 ){
      return iNode;
    }
  }
  return -1;
}

static void ancestorGraphInsertSlot(
  AncestorGraph *pGraph,
  int *aSlot,
  int nSlot,
  int iNode
){
  u32 iSlot = doltliteHashSlot(&pGraph->aNode[iNode].hash, nSlot);
  while( aSlot[iSlot]!=0 ) iSlot = (iSlot + 1) & (nSlot - 1);
  aSlot[iSlot] = iNode + 1;
}

static int ancestorGraphGrowSlots(AncestorGraph *pGraph){
  int *aSlot;
  int nSlot;
  int i;
  if( pGraph->nSlot > 0x3fffffff ) return SQLITE_NOMEM;
  nSlot = pGraph->nSlot * 2;
  aSlot = sqlite3_malloc64((sqlite3_uint64)nSlot * sizeof(int));
  if( !aSlot ) return SQLITE_NOMEM;
  memset(aSlot, 0, (size_t)nSlot * sizeof(int));
  for(i=0; i<pGraph->nNode; i++){
    ancestorGraphInsertSlot(pGraph, aSlot, nSlot, i);
  }
  sqlite3_free(pGraph->aSlot);
  pGraph->aSlot = aSlot;
  pGraph->nSlot = nSlot;
  return SQLITE_OK;
}

static int ancestorGraphAdd(
  AncestorGraph *pGraph,
  const ProllyHash *pHash,
  int *pIndex
){
  int iNode;
  int rc;

  iNode = ancestorGraphFind(pGraph, pHash);
  if( iNode>=0 ){
    *pIndex = iNode;
    return SQLITE_OK;
  }
  if( pGraph->nUsed >= pGraph->nSlot/2 ){
    rc = ancestorGraphGrowSlots(pGraph);
    if( rc!=SQLITE_OK ) return rc;
  }
  rc = DOLTLITE_GROW_ARRAY(&pGraph->aNode, &pGraph->nAlloc,
                           pGraph->nNode + 1, 64);
  if( rc!=SQLITE_OK ) return rc;
  iNode = pGraph->nNode++;
  memset(&pGraph->aNode[iNode], 0, sizeof(AncestorNode));
  pGraph->aNode[iNode].hash = *pHash;
  pGraph->aNode[iNode].aDistance[0] = -1;
  pGraph->aNode[iNode].aDistance[1] = -1;
  ancestorGraphInsertSlot(pGraph, pGraph->aSlot, pGraph->nSlot, iNode);
  pGraph->nUsed++;
  *pIndex = iNode;
  return SQLITE_OK;
}

static int ancestorGraphBuild(
  sqlite3 *db,
  AncestorGraph *pGraph,
  const ProllyHash *pLeft,
  const ProllyHash *pRight,
  int *pLeftIndex,
  int *pRightIndex
){
  DoltliteCommit commit;
  int rc;
  int i;

  rc = ancestorGraphAdd(pGraph, pLeft, pLeftIndex);
  if( rc!=SQLITE_OK ) return rc;
  rc = ancestorGraphAdd(pGraph, pRight, pRightIndex);
  if( rc!=SQLITE_OK ) return rc;
  for(i=0; i<pGraph->nNode; i++){
    int j;
    memset(&commit, 0, sizeof(commit));
    rc = loadCommitByHash(db, &pGraph->aNode[i].hash, &commit);
    if( rc!=SQLITE_OK ) return rc;
    for(j=0; j<doltliteCommitParentCount(&commit); j++){
      const ProllyHash *pParent = doltliteCommitParentHash(&commit, j);
      int iParent;
      if( !pParent || prollyHashIsEmpty(pParent) ) continue;
      rc = ancestorGraphAdd(pGraph, pParent, &iParent);
      if( rc!=SQLITE_OK ) break;
      pGraph->aNode[i].aParent[pGraph->aNode[i].nParent++] = iParent;
    }
    doltliteCommitClear(&commit);
    if( rc!=SQLITE_OK ) return rc;
  }
  return SQLITE_OK;
}

static int ancestorGraphBfs(
  AncestorGraph *pGraph,
  int iStart,
  int iSide
){
  int *aQueue;
  int iHead = 0;
  int iTail = 0;

  aQueue = sqlite3_malloc64((sqlite3_uint64)pGraph->nNode * sizeof(int));
  if( !aQueue ) return SQLITE_NOMEM;
  pGraph->aNode[iStart].aDistance[iSide] = 0;
  aQueue[iTail++] = iStart;
  while( iHead<iTail ){
    AncestorNode *pNode = &pGraph->aNode[aQueue[iHead++]];
    int i;
    for(i=0; i<pNode->nParent; i++){
      AncestorNode *pParent = &pGraph->aNode[pNode->aParent[i]];
      if( pParent->aDistance[iSide]<0 ){
        pParent->aDistance[iSide] = pNode->aDistance[iSide] + 1;
        aQueue[iTail++] = pNode->aParent[i];
      }
    }
  }
  sqlite3_free(aQueue);
  return SQLITE_OK;
}

static int ancestorGraphMarkRedundant(AncestorGraph *pGraph){
  int *aQueue;
  u8 *aSeen;
  int iHead = 0;
  int iTail = 0;
  int i;

  aQueue = sqlite3_malloc64((sqlite3_uint64)pGraph->nNode * sizeof(int));
  aSeen = sqlite3_malloc64((sqlite3_uint64)pGraph->nNode);
  if( !aQueue || !aSeen ){
    sqlite3_free(aSeen);
    sqlite3_free(aQueue);
    return SQLITE_NOMEM;
  }
  memset(aSeen, 0, (size_t)pGraph->nNode);
  for(i=0; i<pGraph->nNode; i++){
    AncestorNode *pNode = &pGraph->aNode[i];
    int j;
    if( pNode->aDistance[0]<0 || pNode->aDistance[1]<0 ) continue;
    for(j=0; j<pNode->nParent; j++){
      int iParent = pNode->aParent[j];
      if( !aSeen[iParent] ){
        aSeen[iParent] = 1;
        aQueue[iTail++] = iParent;
      }
    }
  }
  while( iHead<iTail ){
    AncestorNode *pNode = &pGraph->aNode[aQueue[iHead++]];
    int j;
    if( pNode->aDistance[0]>=0 && pNode->aDistance[1]>=0 ){
      pNode->redundant = 1;
    }
    for(j=0; j<pNode->nParent; j++){
      int iParent = pNode->aParent[j];
      if( !aSeen[iParent] ){
        aSeen[iParent] = 1;
        aQueue[iTail++] = iParent;
      }
    }
  }
  sqlite3_free(aSeen);
  sqlite3_free(aQueue);
  return SQLITE_OK;
}

/* Negative when pLeft is the better ancestor: greater height, then the
** smaller hash. */
static int ancestorGraphCompareCandidate(
  const AncestorNode *pLeft,
  const AncestorNode *pRight
){
  if( pLeft->height!=pRight->height ){
    return pLeft->height>pRight->height ? -1 : 1;
  }
  return prollyHashCompare(&pLeft->hash, &pRight->hash);
}

/* Depth-first, so every commit is settled once however the nodes are
** ordered. A node met again before it has a height is still on the stack,
** which only a cycle can cause. */
static int ancestorGraphHeights(AncestorGraph *pGraph){
  int *aStack;
  u8 *aPushed;
  int nStack = 0;
  int rc = SQLITE_OK;
  int i;

  if( pGraph->nNode<=0 ) return SQLITE_OK;
  aStack = sqlite3_malloc64((sqlite3_uint64)pGraph->nNode * sizeof(int));
  aPushed = sqlite3MallocZero((u64)pGraph->nNode);
  if( !aStack || !aPushed ){
    sqlite3_free(aStack);
    sqlite3_free(aPushed);
    return SQLITE_NOMEM;
  }
  for(i=0; i<pGraph->nNode && rc==SQLITE_OK; i++){
    if( pGraph->aNode[i].height>0 ) continue;
    aPushed[i] = 1;
    aStack[nStack++] = i;
    while( nStack>0 ){
      AncestorNode *pNode = &pGraph->aNode[aStack[nStack-1]];
      i64 best = 0;
      int iPending = -1;
      int j;
      for(j=0; j<pNode->nParent; j++){
        i64 h = pGraph->aNode[pNode->aParent[j]].height;
        if( h<=0 ){ iPending = pNode->aParent[j]; break; }
        if( h>best ) best = h;
      }
      if( iPending<0 ){
        pNode->height = best + 1;
        nStack--;
      }else if( aPushed[iPending] ){
        rc = SQLITE_CORRUPT;
        break;
      }else{
        aPushed[iPending] = 1;
        aStack[nStack++] = iPending;
      }
    }
  }
  sqlite3_free(aStack);
  sqlite3_free(aPushed);
  return rc;
}

int doltliteFindAncestors(
  sqlite3 *db,
  const ProllyHash *commitHash1,
  const ProllyHash *commitHash2,
  ProllyHash **paAncestors,
  int *pnAncestors
){
  AncestorGraph graph;
  int iLeft;
  int iRight;
  int *aCandidate = 0;
  ProllyHash *aAncestor = 0;
  int nAncestor = 0;
  int i;
  int rc;

  *paAncestors = 0;
  *pnAncestors = 0;

  if( prollyHashIsEmpty(commitHash1) || prollyHashIsEmpty(commitHash2) ){
    return SQLITE_NOTFOUND;
  }

  if( prollyHashCompare(commitHash1, commitHash2)==0 ){
    aAncestor = sqlite3_malloc(sizeof(*aAncestor));
    if( !aAncestor ) return SQLITE_NOMEM;
    aAncestor[0] = *commitHash1;
    *paAncestors = aAncestor;
    *pnAncestors = 1;
    return SQLITE_OK;
  }

  {
    ProllyHash one;
    int eAnswer = DOLTLITE_CLOSURE_UNKNOWN;
    /* An error here is the full walk's to report. */
    if( doltliteClosureAncestor(db, commitHash1, commitHash2, &one,
                                &eAnswer)==SQLITE_OK ){
      if( eAnswer==DOLTLITE_CLOSURE_NO ) return SQLITE_NOTFOUND;
      if( eAnswer==DOLTLITE_CLOSURE_YES ){
        aAncestor = sqlite3_malloc(sizeof(*aAncestor));
        if( !aAncestor ) return SQLITE_NOMEM;
        aAncestor[0] = one;
        *paAncestors = aAncestor;
        *pnAncestors = 1;
        return SQLITE_OK;
      }
    }
  }

  rc = ancestorGraphInit(&graph);
  if( rc!=SQLITE_OK ) return rc;
  rc = ancestorGraphBuild(db, &graph, commitHash1, commitHash2,
                          &iLeft, &iRight);
  if( rc!=SQLITE_OK ) goto done;
  rc = ancestorGraphHeights(&graph);
  if( rc!=SQLITE_OK ) goto done;
  rc = ancestorGraphBfs(&graph, iLeft, 0);
  if( rc!=SQLITE_OK ) goto done;
  rc = ancestorGraphBfs(&graph, iRight, 1);
  if( rc!=SQLITE_OK ) goto done;
  rc = ancestorGraphMarkRedundant(&graph);
  if( rc!=SQLITE_OK ) goto done;
  for(i=0; i<graph.nNode; i++){
    AncestorNode *pNode = &graph.aNode[i];
    if( pNode->aDistance[0]>=0 && pNode->aDistance[1]>=0 && !pNode->redundant ){
      nAncestor++;
    }
  }
  if( nAncestor==0 ){ rc = SQLITE_NOTFOUND; goto done; }
  aCandidate = sqlite3_malloc64((sqlite3_uint64)nAncestor*sizeof(int));
  aAncestor = sqlite3_malloc64(
      (sqlite3_uint64)nAncestor*sizeof(*aAncestor));
  if( !aCandidate || !aAncestor ){
    rc = SQLITE_NOMEM;
    goto done;
  }
  nAncestor = 0;
  for(i=0; i<graph.nNode; i++){
    AncestorNode *pNode = &graph.aNode[i];
    int j;
    if( pNode->aDistance[0]<0 || pNode->aDistance[1]<0 || pNode->redundant ){
      continue;
    }
    for(j=nAncestor; j>0; j--){
      if( ancestorGraphCompareCandidate(pNode,
                                        &graph.aNode[aCandidate[j-1]])>=0 ){
        break;
      }
      aCandidate[j] = aCandidate[j-1];
    }
    aCandidate[j] = i;
    nAncestor++;
  }
  for(i=0; i<nAncestor; i++){
    aAncestor[i] = graph.aNode[aCandidate[i]].hash;
  }
  *paAncestors = aAncestor;
  *pnAncestors = nAncestor;
  aAncestor = 0;
  rc = SQLITE_OK;

done:
  sqlite3_free(aCandidate);
  sqlite3_free(aAncestor);
  ancestorGraphClear(&graph);
  return rc;
}

static int ancestorCompareOldest(const void *a, const void *b){
  const DoltliteDatedAncestor *p = a, *q = b;
  if( p->timestamp!=q->timestamp ) return p->timestamp<q->timestamp ? -1 : 1;
  return prollyHashCompare(&p->hash, &q->hash);
}

static int ancestorCompareNewest(const void *a, const void *b){
  const DoltliteDatedAncestor *p = a, *q = b;
  if( p->timestamp!=q->timestamp ) return p->timestamp>q->timestamp ? -1 : 1;
  return prollyHashCompare(&p->hash, &q->hash);
}

int doltliteSortAncestorsByDate(
  sqlite3 *db,
  const ProllyHash *aAncestor,
  int nAncestor,
  int bNewestFirst,
  DoltliteDatedAncestor **paDated
){
  DoltliteDatedAncestor *aDated;
  int i;
  assert( nAncestor>1 );
  *paDated = 0;
  aDated = sqlite3_malloc64((sqlite3_uint64)nAncestor*sizeof(*aDated));
  if( !aDated ) return SQLITE_NOMEM;
  for(i=0; i<nAncestor; i++){
    DoltliteCommit commit = {0};
    int rc = doltliteLoadCommit(db, &aAncestor[i], &commit);
    aDated[i].hash = aAncestor[i];
    aDated[i].timestamp = commit.timestamp*1000 + commit.iMillis;
    doltliteCommitClear(&commit);
    if( rc!=SQLITE_OK ){
      sqlite3_free(aDated);
      return rc;
    }
  }
  qsort(aDated, nAncestor, sizeof(*aDated),
        bNewestFirst ? ancestorCompareNewest : ancestorCompareOldest);
  *paDated = aDated;
  return SQLITE_OK;
}

int doltliteFindAncestor(
  sqlite3 *db,
  const ProllyHash *pLeft,
  const ProllyHash *pRight,
  ProllyHash *pAncestor
){
  ProllyHash *aAncestor = 0;
  int nAncestor = 0;
  int rc;
  memset(pAncestor, 0, sizeof(*pAncestor));
  rc = doltliteFindAncestors(db, pLeft, pRight, &aAncestor, &nAncestor);
  if( rc==SQLITE_OK ) *pAncestor = aAncestor[0];
  sqlite3_free(aAncestor);
  return rc;
}

int doltliteCommitIsReachable(
  sqlite3 *db,
  const ProllyHash *pHead,
  const ProllyHash *pTarget,
  int *pReachable
){
  DoltliteCommitQueue queue;
  int rc;

  *pReachable = 0;
  if( !pHead || !pTarget
   || prollyHashIsEmpty(pHead) || prollyHashIsEmpty(pTarget) ){
    return SQLITE_OK;
  }
  if( prollyHashCompare(pHead, pTarget)==0 ){
    *pReachable = 1;
    return SQLITE_OK;
  }

  {
    int eAnswer = DOLTLITE_CLOSURE_UNKNOWN;
    if( doltliteClosureReachable(db, pHead, pTarget, &eAnswer)==SQLITE_OK
     && eAnswer!=DOLTLITE_CLOSURE_UNKNOWN ){
      *pReachable = eAnswer==DOLTLITE_CLOSURE_YES;
      return SQLITE_OK;
    }
  }

  memset(&queue, 0, sizeof(queue));
  rc = doltliteCommitQueueInit(&queue, pHead);
  while( rc==SQLITE_OK ){
    ProllyHash hash;
    DoltliteCommit commit;
    int hasHash = 0;
    rc = doltliteCommitQueueNext(&queue, &hash, &hasHash);
    if( rc!=SQLITE_OK || !hasHash ) break;
    if( prollyHashCompare(&hash, pTarget)==0 ){
      *pReachable = 1;
      break;
    }
    memset(&commit, 0, sizeof(commit));
    rc = doltliteLoadCommit(db, &hash, &commit);
    if( rc==SQLITE_OK ){
      rc = doltliteCommitQueueEnqueueParents(&queue, &commit);
    }
    doltliteCommitClear(&commit);
  }
  doltliteCommitQueueClear(&queue);
  return rc;
}

static void doltMergeBaseFunc(
  sqlite3_context *ctx,
  int argc,
  sqlite3_value **argv
){
  sqlite3 *db = sqlite3_context_db_handle(ctx);
  ProllyHash hash1, hash2, ancestor;
  const char *zRef1, *zRef2;
  int rc;

  if( argc!=2 ){
    sqlite3_result_error(ctx, "dolt_merge_base requires 2 arguments", -1);
    return;
  }

  rc = doltliteValueText(argv[0], &zRef1);
  if( rc==SQLITE_OK ) rc = doltliteValueText(argv[1], &zRef2);
  if( rc!=SQLITE_OK ){
    sqlite3_result_error_code(ctx, rc);
    return;
  }
  if( !zRef1 || !zRef2 ){
    sqlite3_result_error(ctx, "invalid arguments", -1);
    return;
  }
  if( doltliteValueHasNul(argv[0]) || doltliteValueHasNul(argv[1]) ){
    sqlite3_result_error(ctx,
        "dolt_merge_base: invalid argument: contains a NUL byte", -1);
    return;
  }

  if( doltliteGetChunkStore(db) ){
    rc = doltliteRefreshAutocommitWorkingState(db);
    if( rc!=SQLITE_OK ){
      sqlite3_result_error_code(ctx, rc);
      return;
    }
  }

  rc = doltliteResolveRef(db,zRef1, &hash1);
  if( rc!=SQLITE_OK ){
    doltliteLookupResultError(ctx, rc,
        "could not resolve first argument to a commit");
    return;
  }
  rc = doltliteResolveRef(db,zRef2, &hash2);
  if( rc!=SQLITE_OK ){
    doltliteLookupResultError(ctx, rc,
        "could not resolve second argument to a commit");
    return;
  }

  rc = doltliteFindAncestor(db, &hash1, &hash2, &ancestor);
  if( rc==SQLITE_OK ){
    char hexBuf[PROLLY_HASH_SIZE*2+1];
    doltliteHashToHex(&ancestor, hexBuf);
    sqlite3_result_text(ctx, hexBuf, -1, SQLITE_TRANSIENT);
  }else if( rc==SQLITE_NOTFOUND ){
    ChunkStore *cs = doltliteGetChunkStore(db);
    if( !cs || !doltliteCmdSourceResultError(ctx, cs, &rc) ){
      sqlite3_result_null(ctx);
    }
  }else{
    doltliteVcResultErrorCode(ctx, db, "error finding common ancestor", rc);
  }
}

typedef struct MergeBasesCursor MergeBasesCursor;
struct MergeBasesCursor {
  sqlite3_vtab_cursor base;
  ProllyHash *aBase;
  sqlite3_value *aRef[2];
  int nBase;
  int iBase;
};

static const DoltliteSimpleVtabSpec mergeBasesSpec = {
  "CREATE TABLE x(merge_base TEXT, left_ref HIDDEN, right_ref HIDDEN)",
  sizeof(MergeBasesCursor)
};

static void mergeBasesReset(MergeBasesCursor *pCur){
  sqlite3_free(pCur->aBase);
  sqlite3_value_free(pCur->aRef[0]);
  sqlite3_value_free(pCur->aRef[1]);
  pCur->aBase = 0;
  pCur->aRef[0] = pCur->aRef[1] = 0;
  pCur->nBase = pCur->iBase = 0;
}

static int mergeBasesClose(sqlite3_vtab_cursor *pCursor){
  mergeBasesReset((MergeBasesCursor*)pCursor);
  sqlite3_free(pCursor);
  return SQLITE_OK;
}

static int mergeBasesBestIndex(sqlite3_vtab *pVtab, sqlite3_index_info *pInfo){
  int rc = doltliteBestIndexRefs(pInfo, 1, 2, -1);
  if( rc!=SQLITE_OK ) return rc;
  if( pInfo->idxNum!=3 ){
    return doltliteVtabSetErr(pVtab, SQLITE_ERROR,
                             "dolt_merge_bases requires 2 arguments");
  }
  return SQLITE_OK;
}

static int mergeBasesFilter(
  sqlite3_vtab_cursor *pCursor, int idxNum, const char *idxStr,
  int argc, sqlite3_value **argv
){
  MergeBasesCursor *pCur = (MergeBasesCursor*)pCursor;
  sqlite3_vtab *pVtab = pCursor->pVtab;
  sqlite3 *db = ((DoltliteSimpleVtab*)pVtab)->db;
  ProllyHash aHash[2];
  const char *azRef[2];
  int i, rc;
  (void)idxNum;
  (void)idxStr;
  assert( argc==2 );
  (void)argc;
  mergeBasesReset(pCur);
  for(i=0; i<2; i++){
    int type = sqlite3_value_type(argv[i]);
    if( type==SQLITE_NULL ) return SQLITE_OK;
    if( type!=SQLITE_TEXT ){
      return doltliteVtabSetErr(pVtab, SQLITE_ERROR,
                               "dolt_merge_bases requires text arguments");
    }
    rc = doltliteVtabArgText2(pVtab, argv[i], "dolt_merge_bases", 0, &azRef[i]);
    if( rc!=SQLITE_OK ) return rc;
  }
  if( doltliteGetChunkStore(db) ){
    rc = doltliteRefreshAutocommitWorkingState(db);
    if( rc!=SQLITE_OK ) return rc;
  }
  for(i=0; i<2; i++){
    rc = doltliteResolveRef(db, azRef[i], &aHash[i]);
    if( rc==SQLITE_NOTFOUND ){
      return doltliteVtabSetNotFoundError(pVtab, db, rc,
                                         "could not resolve commit: %s", azRef[i]);
    }
    if( rc!=SQLITE_OK ) return rc;
    pCur->aRef[i] = sqlite3_value_dup(argv[i]);
    if( !pCur->aRef[i] ) return SQLITE_NOMEM;
  }
  rc = doltliteFindAncestors(db, &aHash[0], &aHash[1], &pCur->aBase, &pCur->nBase);
  if( rc==SQLITE_NOTFOUND ){
    return doltliteVtabMapChunkSourceError(pVtab, db, rc, SQLITE_OK);
  }
  if( rc==SQLITE_OK && pCur->nBase>1 ){
    DoltliteDatedAncestor *aDated;
    rc = doltliteSortAncestorsByDate(db, pCur->aBase, pCur->nBase, 1, &aDated);
    if( rc==SQLITE_OK ){
      for(i=0; i<pCur->nBase; i++) pCur->aBase[i] = aDated[i].hash;
      sqlite3_free(aDated);
    }
  }
  return rc;
}

static int mergeBasesNext(sqlite3_vtab_cursor *pCursor){
  ((MergeBasesCursor*)pCursor)->iBase++;
  return SQLITE_OK;
}

static int mergeBasesEof(sqlite3_vtab_cursor *pCursor){
  MergeBasesCursor *pCur = (MergeBasesCursor*)pCursor;
  return pCur->iBase>=pCur->nBase;
}

static int mergeBasesColumn(
  sqlite3_vtab_cursor *pCursor, sqlite3_context *ctx, int iCol
){
  MergeBasesCursor *pCur = (MergeBasesCursor*)pCursor;
  if( iCol==0 ){
    char zHash[PROLLY_HASH_SIZE*2+1];
    doltliteHashToHex(&pCur->aBase[pCur->iBase], zHash);
    sqlite3_result_text(ctx, zHash, -1, SQLITE_TRANSIENT);
  }else{
    sqlite3_result_value(ctx, pCur->aRef[iCol-1]);
  }
  return SQLITE_OK;
}

static int mergeBasesRowid(sqlite3_vtab_cursor *pCursor, sqlite3_int64 *pRowid){
  *pRowid = ((MergeBasesCursor*)pCursor)->iBase + 1;
  return SQLITE_OK;
}

static const sqlite3_module mergeBasesModule = {
  0, 0,
  doltliteVtabConnectSpec, mergeBasesBestIndex, doltliteVtabDisconnect, 0,
  doltliteVtabOpenSpec, mergeBasesClose, mergeBasesFilter, mergeBasesNext,
  mergeBasesEof, mergeBasesColumn, mergeBasesRowid,
  0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0
};

void doltliteAncestorRegisterBuiltins(void){
  static FuncDef def;
  doltliteRegisterBuiltinScalarFunc(&def, "dolt_merge_base", 2,
      SQLITE_UTF8, 0, doltMergeBaseFunc);
}

int doltliteAncestorRegister(sqlite3 *db){
  return doltliteCreateShieldedModule(db, "dolt_merge_bases", &mergeBasesModule,
                                     (void*)&mergeBasesSpec);
}

#endif
