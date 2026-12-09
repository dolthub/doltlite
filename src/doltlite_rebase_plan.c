#ifdef DOLTLITE_PROLLY

#include "doltlite_rebase_int.h"
#include "prolly_hashset.h"

#include <string.h>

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
  int rc = DOLTLITE_GROW_ARRAY(ppVec, pnAlloc, *pnLen + 1, 16);
  if( rc!=SQLITE_OK ) return rc;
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
    rc = DOLTLITE_GROW_ARRAY(&aAll, &nAlloc, nAll + 1, 16);
    if( rc!=SQLITE_OK ){
      doltliteCommitClear(&c);
      goto done;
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

int doltliteRebaseCollectReplaySet(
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

int doltliteValidateRebasePlanTable(sqlite3 *db, char **pzErr){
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

void rebaseFreePlan(RebasePlanRow *aPlan, int nPlan){
  int i;
  for(i=0; i<nPlan; i++){
    sqlite3_free(aPlan[i].zAction);
    sqlite3_free(aPlan[i].zCommitMessage);
  }
  sqlite3_free(aPlan);
}

int rebaseReadPlan(sqlite3 *db, RebasePlanRow **paPlan, int *pnPlan){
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
    rc = DOLTLITE_GROW_ARRAY(&aPlan, &nAlloc, nPlan + 1, 16);
    if( rc!=SQLITE_OK ) goto fail;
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

char *rebaseBuildWorkingBranchName(const char *zOrigBranch){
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

int rebaseWritePlanRows(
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

int rebaseCreateAndPopulatePlanTable(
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

int rebaseDropPlan(sqlite3 *db){
  return sqlite3FaultSim(953) ? SQLITE_IOERR :
      sqlite3_exec(db, "DROP TABLE IF EXISTS main.dolt_rebase", 0, 0, 0);
}

int rebaseStripPlanFromCatalog(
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
    rc = chunkStorePutCatalog(cs, buf, nBuf, pCat);
  }
  sqlite3_free(buf);
  doltliteFreeCatalog(aWorking, nWorking);
  doltliteFreeCatalog(aStaged, nStaged);
  return rc;
}

int rebaseValidatePlan(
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

#endif
