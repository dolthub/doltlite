#ifdef DOLTLITE_PROLLY

#include "prolly_btree_int.h"

static void commitJoinedForget(Btree *p);

struct DoltliteNonlocal **doltliteNonlocalSlot(sqlite3 *db){
  Btree *p = db && db->nDb>0 ? db->aDb[0].pBt : 0;
  if( !btreeIsProlly(p) ) return 0;
  return &p->pNonlocal;
}

/* Only after doltliteNonlocalSlot found the main Btree. */
DoltliteNoRules *doltliteNonlocalNoRules(sqlite3 *db){
  return &db->aDb[0].pBt->nonlocalNoRules;
}

static int btreePresenceEligible(const ChunkStore *cs){
  return cs && !cs->isMemory && !cs->isBuffer && !cs->noReadLock
      && cs->file.pFile && !cs->notADatabase && cs->file.zFilename;
}

static int btreePresenceOpen(Btree *p){
  ChunkStore *cs = p->pBt->pStore;
  DoltliteBranchPresence x = {DOLTLITE_PRESENCE_PROBE,0x50000000,0};
  int rc;
  if( p->pPresenceFile ) return SQLITE_OK;
  if( !btreePresenceEligible(cs) ) return SQLITE_NOTFOUND;
  rc = sqlite3OsFileControl(cs->file.pFile,SQLITE_FCNTL_DOLTLITE_BRANCH_PRESENCE,&x);
  if( rc!=SQLITE_OK ) return rc;
  return chunkStoreGetLockFile(cs,&p->pPresenceFile);
}

/* Slots live after the replacement proof in the lock sidecar. A name can
** change only while its slot has no holders and the registry lock is held. */
static int btreePresenceFind(Btree *p, int eOp, const char *zBranch, int *pbInUse){
  sqlite3_file *file = p->pPresenceFile;
  sqlite3_int64 size, pos = 4+2*PROLLY_HASH_SIZE, freeSlot = -1;
  DoltliteBranchPresence x = {DOLTLITE_PRESENCE_PROBE,0,0};
  int nName = sqlite3Strlen30(zBranch)+1, rc;
  char *zName = sqlite3_malloc(nName+4);
  if( !zName ) return SQLITE_NOMEM;
  rc = sqlite3OsFileSize(file,&size);
  while( rc==SQLITE_OK && pos<size ){
    u8 aSize[4]; u32 capacity;
    if( size-pos<4 ) break;
    rc = sqlite3OsRead(file,aSize,4,pos);
    if( rc!=SQLITE_OK ) break;
    capacity = sqlite3Get4byte(aSize);
    if( capacity==0 || (sqlite3_int64)capacity>size-pos-4 ) break;
    x.iOffset = 0x60000000 + pos;
    if( capacity>=(u32)nName ){
      rc = sqlite3OsRead(file,zName,nName,pos+4);
      if( rc!=SQLITE_OK ) break;
      if( memcmp(zName,zBranch,nName)==0 ){
        x.eOp = eOp;
        rc = sqlite3OsFileControl(file,SQLITE_FCNTL_DOLTLITE_BRANCH_PRESENCE,&x);
        if( rc!=SQLITE_OK ) break;
        if( eOp==DOLTLITE_PRESENCE_HOLD ){
          p->iPresenceOffset = x.iOffset; sqlite3_free(zName); return SQLITE_OK;
        }
        if( x.bInUse ){ *pbInUse = 1; sqlite3_free(zName); return SQLITE_OK; }
      }else if( eOp==DOLTLITE_PRESENCE_HOLD && freeSlot<0 ){
        x.eOp = DOLTLITE_PRESENCE_PROBE;
        rc = sqlite3OsFileControl(file,SQLITE_FCNTL_DOLTLITE_BRANCH_PRESENCE,&x);
        if( rc==SQLITE_OK && !x.bInUse ) freeSlot = pos;
      }
    }
    pos += 4 + (sqlite3_int64)capacity;
  }
  if( rc==SQLITE_OK && eOp==DOLTLITE_PRESENCE_HOLD ){
    if( freeSlot>=0 ){
      pos = freeSlot;
      rc = sqlite3OsWrite(file,zBranch,nName,pos+4);
    }else{
      if( size>pos ) rc = sqlite3OsTruncate(file,pos);
      sqlite3Put4byte((u8*)zName,(u32)nName);
      memcpy(zName+4,zBranch,nName);
      if( rc==SQLITE_OK ) rc = sqlite3OsWrite(file,zName,nName+4,pos);
    }
    if( rc==SQLITE_OK ){
      x.eOp = DOLTLITE_PRESENCE_HOLD; x.iOffset = 0x60000000 + pos;
      rc = sqlite3OsFileControl(file,SQLITE_FCNTL_DOLTLITE_BRANCH_PRESENCE,&x);
      if( rc==SQLITE_OK ) p->iPresenceOffset = x.iOffset;
    }
  }
  sqlite3_free(zName);
  return rc;
}

static int btreePresenceOp(Btree *p, int eOp, const char *zBranch, int *pbInUse){
  DoltliteBranchPresence x;
  int locked = 1, unlock = 0, rc, rc2, retries = 0;
  if( eOp==DOLTLITE_PRESENCE_RELEASE ){
    if( !p->pPresenceFile ) return SQLITE_OK;
    x.eOp = eOp; x.iOffset = p->iPresenceOffset; x.bInUse = 0;
    sqlite3OsFileControlHint(p->pPresenceFile,SQLITE_FCNTL_DOLTLITE_BRANCH_PRESENCE,&x);
    return SQLITE_OK;
  }
  rc = btreePresenceOpen(p);
  if( rc!=SQLITE_OK ) return rc;
  do{
    rc = sqlite3OsFileControl(p->pPresenceFile,SQLITE_FCNTL_DOLTLITE_GRAPH_LOCK,&locked);
    if( rc!=SQLITE_BUSY || retries++>=100 ) break;
    sqlite3_sleep(1);
  }while( rc==SQLITE_BUSY );
  if( rc!=SQLITE_OK ) return rc;
  rc = btreePresenceFind(p,eOp,zBranch,pbInUse);
  rc2 = sqlite3OsFileControl(p->pPresenceFile,SQLITE_FCNTL_DOLTLITE_GRAPH_LOCK,&unlock);
  if( rc2!=SQLITE_OK ){
    sqlite3OsFileControlHint(p->pPresenceFile,SQLITE_FCNTL_DOLTLITE_GRAPH_LOCK,&unlock);
    if( rc==SQLITE_OK && eOp==DOLTLITE_PRESENCE_HOLD ){
      (void)btreePresenceOp(p,DOLTLITE_PRESENCE_RELEASE,zBranch,0);
    }
  }
  return rc!=SQLITE_OK ? rc : rc2;
}

void doltliteBtreeReleasePresence(Btree *p){
  sqlite3BeginBenignMalloc();
  if( p->zPresenceBranch ){
    int bReleaseOs = (p->pPresenceFile!=0);
#if SQLITE_OS_UNIX && !defined(SQLITE_WASI) && !defined(__EMSCRIPTEN__)
    if( p->iPresenceOffset!=0 && p->pBt && btreePresenceEligible(p->pBt->pStore) ){
      ChunkStore *cs = p->pBt->pStore;
      doltliteOsPresenceRelease(cs->file.pVfs, cs->file.zFilename,
          p->zPresenceBranch, p->pPresenceFile, cs->pGraphLockName, &bReleaseOs);
    }
#endif
    if( bReleaseOs ) (void)btreePresenceOp(p,DOLTLITE_PRESENCE_RELEASE,p->zPresenceBranch,0);
  }
  p->pPresenceFile = 0; p->iPresenceOffset = 0; p->bPresenceSynced = 0;
  sqlite3EndBenignMalloc();
  sqlite3_free(p->zPresenceBranch); p->zPresenceBranch = 0;
}

void doltliteBtreeSyncPresence(Btree *p){
  const char *zWant;
  ChunkStore *cs;
  if( !btreeIsProlly(p) || p->bPresenceSynced ) return;
  if( !p->db || p->db->nDb<1 || p->db->aDb[0].pBt!=p ) return;
  zWant = p->isDetached ? 0 : (p->zBranch ? p->zBranch : "main");
  if( (zWant && p->zPresenceBranch && strcmp(zWant, p->zPresenceBranch)==0)
   || (!zWant && !p->zPresenceBranch) ){
    p->bPresenceSynced = 1; return;
  }
  doltliteBtreeReleasePresence(p);
  if( !zWant ){ p->bPresenceSynced = 1; return; }
  cs = p->pBt->pStore;
  /* A newly opened DB with no file yet cannot hold presence until first write. */
  if( cs && !cs->isMemory && !cs->isBuffer && !cs->noReadLock
   && !cs->notADatabase && !cs->file.pFile ) return;
  /* Presence is advisory: a connection that cannot advertise its branch
  ** only lets a peer's -d or -m through, as before presence existed. */
  sqlite3BeginBenignMalloc();
  p->zPresenceBranch = sqlite3_mprintf("%s", zWant);
  if( p->zPresenceBranch ){
    int bJoined = 0;
#if SQLITE_OS_UNIX && !defined(SQLITE_WASI) && !defined(__EMSCRIPTEN__)
    if( btreePresenceEligible(cs) ){
      bJoined = doltliteOsPresenceTryJoin(cs->file.pVfs, cs->file.zFilename,
                                          p->zPresenceBranch, &p->iPresenceOffset);
    }
#endif
    if( !bJoined ){
      int rc = btreePresenceOp(p, DOLTLITE_PRESENCE_HOLD, p->zPresenceBranch, 0);
      if( rc==SQLITE_OK ){
#if SQLITE_OS_UNIX && !defined(SQLITE_WASI) && !defined(__EMSCRIPTEN__)
        if( btreePresenceEligible(cs)
         && doltliteOsPresenceRegister(cs->file.pVfs, cs->file.zFilename,
                p->zPresenceBranch, p->pPresenceFile, p->iPresenceOffset) ){
          (void)btreePresenceOp(p, DOLTLITE_PRESENCE_RELEASE, p->zPresenceBranch, 0);
          p->pPresenceFile = 0;
        }
#endif
      }else{
        p->pPresenceFile = 0; p->iPresenceOffset = 0;
        /* Keep the name on permanent incapability to stop per-txn retries. */
        if( rc!=SQLITE_NOTFOUND && (rc&0xff)!=SQLITE_READONLY
         && (rc&0xff)!=SQLITE_PERM && (rc&0xff)!=SQLITE_CANTOPEN ){
          sqlite3_free(p->zPresenceBranch); p->zPresenceBranch = 0;
        }
      }
    }
  }
  if( p->zPresenceBranch ) p->bPresenceSynced = 1;
  sqlite3EndBenignMalloc();
}

/* Whether another connection has zBranch checked out. SQLITE_NOTFOUND
** when the VFS cannot tell. */
int doltliteBranchInUseElsewhere(sqlite3 *db, const char *zBranch, int *pbInUse){
  Btree *p = db->nDb>0 ? db->aDb[0].pBt : 0;
  *pbInUse = 0;
  if( !btreeIsProlly(p) ) return SQLITE_NOTFOUND;
#if SQLITE_OS_UNIX && !defined(SQLITE_WASI) && !defined(__EMSCRIPTEN__)
  if( p->pBt && btreePresenceEligible(p->pBt->pStore) ){
    ChunkStore *cs = p->pBt->pStore;
    int bHandled = 0;
    int bSelf = p->zPresenceBranch!=0 && p->iPresenceOffset!=0
             && strcmp(p->zPresenceBranch, zBranch)==0;
    int rc = doltliteOsPresenceCheckLocal(cs->file.pVfs, cs->file.zFilename,
                                          zBranch, bSelf, &bHandled, pbInUse);
    if( rc!=SQLITE_OK || bHandled ) return rc;
  }
#endif
  return btreePresenceOp(p, DOLTLITE_PRESENCE_PROBE, zBranch, pbInUse);
}

const char *doltliteBtreeBranchName(Btree *p){
  return p->zBranch ? p->zBranch : "main";
}

int doltliteBtreeTableLiveRoot(
  Btree *p,
  Pgno iTable,
  ProllyHash *pRoot,
  u8 *pFlags
){
  struct TableEntry *pTE;
  ProllyMutMap *pMap;
  if( !btreeIsProlly(p) ) return SQLITE_NOTFOUND;
  pTE = findTable(p, iTable);
  if( !pTE ) return SQLITE_NOTFOUND;
  *pFlags = pTE->flags;
  pMap = (ProllyMutMap*)pTE->pPending;
  if( pMap && !prollyMutMapIsEmpty(pMap) ){
    ProllyMutator mut;
    int rc;
    memset(&mut, 0, sizeof(mut));
    mut.pStore = p->pBt->pStore;
    mut.pCache = &p->pBt->cache;
    mut.oldRoot = pTE->root;
    mut.pEdits = pMap;
    mut.flags = pTE->flags;
    rc = prollyMutateFlush(&mut);
    if( rc!=SQLITE_OK ) return rc;
    *pRoot = mut.newRoot;
    return SQLITE_OK;
  }
  *pRoot = pTE->root;
  return SQLITE_OK;
}

int doltliteBtreeTableStamp(Btree *p, Pgno iTable, ProllyHash *pRoot, int *pbPending){
  struct TableEntry *pTE;
  if( !btreeIsProlly(p) ) return SQLITE_NOTFOUND;
  pTE = findTable(p, iTable);
  if( !pTE ) return SQLITE_NOTFOUND;
  *pRoot = pTE->root;
  *pbPending = pTE->pPending && !prollyMutMapIsEmpty((ProllyMutMap*)pTE->pPending);
  return SQLITE_OK;
}

int doltliteBtreeSameStore(Btree *a, Btree *b){
  return btreeIsProlly(a) && btreeIsProlly(b) && a->pBt->pStore==b->pBt->pStore;
}

/* Commits through phase two's write path. A command's transaction ends
** with the command, not here. */
static int btreeCommitsHere(Btree *p){
  return btreeIsProlly(p) && p->inTrans==TRANS_WRITE && !p->bCommandTxn;
}

/* Before a multi-database commit: branches of one store writing in this
** transaction publish together. */
void doltliteJoinStoreCommits(sqlite3 *db){
  int i, j;
  for(i=0; i<db->nDb; i++){
    Btree *p = db->aDb[i].pBt;
    if( !btreeCommitsHere(p) ) continue;
    for(j=0; j<db->nDb; j++){
      Btree *q = db->aDb[j].pBt;
      if( q!=p && btreeCommitsHere(q) && doltliteBtreeSameStore(p, q) ){
        p->bJoinedPublish = 1;
        break;
      }
    }
  }
}

void doltliteEndStoreCommits(sqlite3 *db){
  int i;
  for(i=0; i<db->nDb; i++){
    Btree *p = db->aDb[i].pBt;
    if( !btreeIsProlly(p) ) continue;
    p->bJoinedPublish = 0; commitJoinedForget(p);
  }
}

/* Another branch of the main database's store open in this connection:
** the one with uncommitted writes in the current transaction, else
** (zBranch set) the one on that branch. */
const char *doltliteStoreSiblingBranch(sqlite3 *db, const char *zBranch, int bSkipIdleNonlocal){
  Btree *pMain = db->nDb>0 ? db->aDb[0].pBt : 0;
  int i;
  for(i=1; btreeIsProlly(pMain) && i<db->nDb; i++){
    Btree *q = db->aDb[i].pBt;
    const char *zQ;
    if( !doltliteBtreeSameStore(pMain, q) ) continue;
    /* A nonlocal attachment the session leaves for its own branch is
    ** released before the next statement. */
    if( bSkipIdleNonlocal && doltliteNonlocalIsSchema(db->aDb[i].zDbSName)
     && q->inTrans==TRANS_NONE ) continue;
    zQ = q->zBranch ? q->zBranch : "main";
    if( zBranch ){
      if( strcmp(zQ, zBranch)==0 ) return zQ;
    }else if( q->inTrans==TRANS_WRITE && sqlite3BtreeHasPendingChanges(q) ){
      return zQ;
    }
  }
  return 0;
}

/* This connection moved zBranch's ref outside the branch's own Btree. An
** attachment still holding the old head would publish its next write as a
** working set of that superseded commit, which readers then discard. */
void doltliteStoreBranchMoved(sqlite3 *db, const char *zBranch){
  Btree *pMain = db->nDb>0 ? db->aDb[0].pBt : 0;
  int i;
  for(i=1; btreeIsProlly(pMain) && i<db->nDb; i++){
    Btree *q = db->aDb[i].pBt;
    if( !doltliteBtreeSameStore(pMain, q) || q->isDetached
     || strcmp(doltliteBtreeBranchName(q), zBranch)!=0 ) continue;
    q->iLoadedWorkingStateVersion = q->pBt->iWorkingStateVersion - 1;
  }
}

const char *doltliteBtreeMissingWriteBranch(Btree *p){
  if( !p || !p->bBeginTransBranchMissing ) return 0;
  return p->zBranch ? p->zBranch : "main";
}

const char *doltliteBtreeMissingReadRef(Btree *p, int *pDetached){
  if( !p || !p->bReadBranchMissing ) return 0;
  *pDetached = p->isDetached;
  p->bReadBranchMissing = 0;
  return p->zBranch ? p->zBranch : "main";
}

void doltliteBtreeNoteMissingWriteBranch(Btree *p){ if( p ) p->bBeginTransBranchMissing = 1; }
void doltliteBtreeClearMissingWriteBranch(Btree *p){ if( p ) p->bBeginTransBranchMissing = 0; }

static void commitJoinedForget(Btree *p){
  sqlite3_free(p->pJoinedCat);
  p->pJoinedCat = 0;
  p->nJoinedCat = 0;
  p->bJoinedStaged = 0;
}

/* A joined sibling of p that has not staged yet: it commits later and
** publishes for both. */
static int commitJoinedPending(Btree *p){
  sqlite3 *db = p->db;
  int i;
  for(i=0; db && i<db->nDb; i++){
    Btree *q = db->aDb[i].pBt;
    if( q && q!=p && q->pBt && q->pBt->pStore==p->pBt->pStore
     && q->bJoinedPublish && !q->bJoinedStaged ){
      return 1;
    }
  }
  return 0;
}

static int commitJoinedStage(Btree *p, BtShared *pBt){
  int rc;
  commitJoinedForget(p);
  PROLLY_ASSERT_GRAPH_LOCKED(pBt);
  if( pBt->pStore->bRefsStale ){
    rc = chunkStoreEnsureRefsFresh(pBt->pStore);
    if( rc!=SQLITE_OK ) return rc;
  }
  rc = flushAllPending(p, pBt, 0);
  if( rc==SQLITE_OK ){
    rc = commitPhaseTwoStageCatalog(p, pBt, &p->pJoinedCat, &p->nJoinedCat,
                                    &p->joinedCatHash);
  }
  if( rc!=SQLITE_OK ){
    commitJoinedForget(p);
    return rc;
  }
  p->bJoinedStaged = 1;
  return SQLITE_OK;
}

typedef struct JoinedReload JoinedReload;
struct JoinedReload {
  Btree *p;
  Btree reload;
  int bHave;
};

static int joinedPrepare(Btree *pAny, JoinedReload **pa, int *pn){
  sqlite3 *db = pAny->db;
  JoinedReload *a;
  int n = 0, i, rc = SQLITE_OK;
  *pa = 0;
  *pn = 0;
  a = sqlite3_malloc64(sizeof(*a)*(sqlite3_uint64)db->nDb);
  if( !a ) return SQLITE_NOMEM;
  for(i=0; rc==SQLITE_OK && i<db->nDb; i++){
    Btree *q = db->aDb[i].pBt;
    if( !q || !q->pBt || q->pBt->pStore!=pAny->pBt->pStore
     || !q->bJoinedStaged ){
      continue;
    }
    memset(&a[n], 0, sizeof(a[n]));
    a[n].p = q;
    if( q->bSchemaChangedTxn ){
      rc = commitPhaseTwoPrepSchemaReload(q, q->pBt, q->pJoinedCat,
                                          q->nJoinedCat, &a[n].reload);
      if( rc==SQLITE_OK ) a[n].bHave = 1;
    }
    n++;
  }
  *pa = a;
  *pn = n;
  return rc;
}

static void joinedFail(Btree *pAny, JoinedReload *a, int n, int rc){
  sqlite3 *db = pAny->db;
  int i;
  for(i=0; db && i<db->nDb; i++){
    Btree *q = db->aDb[i].pBt;
    Btree *pReload = 0;
    int noReload = 0;
    int *pbHave = &noReload;
    int j;
    if( !doltliteBtreeSameStore(pAny, q)
     || (!q->bJoinedPublish && !q->bJoinedStaged) ){
      continue;
    }
    for(j=0; j<n; j++){
      if( a[j].p==q ){
        pReload = &a[j].reload;
        pbHave = &a[j].bHave;
        break;
      }
    }
    (void)commitPhaseTwoFailRestore(q, q->pBt, rc, &q->pJoinedCat,
                                    pReload, pbHave);
    commitJoinedForget(q);
    if( rc!=SQLITE_BUSY ) q->bJoinedPublish = 0;
  }
  for(i=0; i<n; i++){
    if( a[i].bHave ){
      catFree(&a[i].reload.cat);
      a[i].bHave = 0;
    }
  }
  sqlite3_free(a);
}

static void joinedFinish(JoinedReload *a, int n){
  int i;
  for(i=0; i<n; i++){
    Btree *q = a[i].p;
    btreeClearTrustedClean(q);
    q->committedCatalogHash = q->joinedCatHash;
    q->committedVc = q->vc;
    memcpy(q->committedAMeta, q->aMeta, sizeof(q->committedAMeta));
    btreeMarkWorkingStateChanged(q, 1);
    if( q->bSchemaChangedTxn ){
      commitPhaseTwoAdoptReloadedCatalog(q, &a[i].reload, &a[i].bHave);
    }
    commitPhaseTwoEndWriteTxn(q);
    btreeTakeCatalogCache(q, &q->pJoinedCat, q->nJoinedCat, &q->joinedCatHash);
    commitJoinedForget(q);
    q->bJoinedPublish = 0;
  }
  for(i=0; i<n; i++) commitPhaseTwoReleaseGraph(a[i].p, a[i].p->pBt);
  sqlite3_free(a);
}

/* Every joined sibling has staged into the shared refs: publish them as
** one root, then finish each as an ordinary commit would. A failed
** publish restores all of them. */
static int commitJoinedPublish(Btree *pLast){
  JoinedReload *a;
  int n, rc;
  rc = joinedPrepare(pLast, &a, &n);
  if( rc==SQLITE_OK ) rc = commitChunkStore(pLast->pBt, 1);
  if( rc!=SQLITE_OK ){
    joinedFail(pLast, a, n, rc);
    return rc;
  }
  doltliteVcCommandInstalled(pLast->db);
  joinedFinish(a, n);
  return SQLITE_OK;
}

int btreeCommitJoinedWrite(Btree *p, BtShared *pBt){
  int rc = commitJoinedStage(p, pBt);
  if( rc!=SQLITE_OK ){
    joinedFail(p, 0, 0, rc);
    return rc;
  }
  if( commitJoinedPending(p) ) return SQLITE_OK;
  return commitJoinedPublish(p);
}

/* Another branch written in this transaction: its head, staged catalog,
** and working catalog as the transaction has it. */
int doltliteBtreeBranchSnapshot(
  Btree *q,
  ProllyHash *pHead,
  ProllyHash *pStaged,
  ProllyHash *pWorking
){
  u8 *data = 0;
  int nData = 0;
  int rc;
  if( !btreeIsProlly(q) || q->inTrans!=TRANS_WRITE ) return SQLITE_MISUSE;
  rc = flushAllPending(q, q->pBt, 0);
  if( rc==SQLITE_OK ){
    q->pBt->inCatalogSerialize = 1;
    rc = serializeCatalogForCommit(q, &data, &nData);
    q->pBt->inCatalogSerialize = 0;
  }
  if( rc==SQLITE_OK ) rc = chunkStorePut(q->pBt->pStore, data, nData, pWorking);
  sqlite3_free(data);
  *pHead = q->headCommit;
  *pStaged = q->vc.stagedCatalog;
  return rc;
}

/* BEGIN IMMEDIATE opens a write transaction on every attached database;
** only a write makes the branch dirty, as in Dolt. */
int doltliteBtreeTxnWrote(Btree *q){
  return btreeIsProlly(q) && q->inTrans==TRANS_WRITE
      && (q->bTxnWrote || btreeTxnStateChanged(q));
}

/* Branches of the main database's store this transaction wrote; *ppOnly is
** set when there is exactly one. */
int doltliteStoreDirtyBranches(sqlite3 *db, Btree **ppOnly){
  Btree *pMain = db->nDb>0 ? db->aDb[0].pBt : 0;
  int i, n = 0;
  *ppOnly = 0;
  for(i=0; btreeIsProlly(pMain) && i<db->nDb; i++){
    Btree *q = db->aDb[i].pBt;
    if( i==1 || !doltliteBtreeSameStore(pMain, q) || !doltliteBtreeTxnWrote(q) ){
      continue;
    }
    *ppOnly = n++ ? 0 : q;
  }
  return n;
}

/* The branch now has pCommit as its head; its working set records that when
** the command's publish stages it. A command that does not publish puts
** the old head back. */
void doltliteBtreeBranchCommitted(Btree *q, const ProllyHash *pCommit){
  if( !q->bCommitAllSaved ){
    q->commitAllHead = q->headCommit;
    q->commitAllStaged = q->vc.stagedCatalog;
    q->commitAllMerge = q->vc.mergeCommitHash;
    q->commitAllMerging = q->vc.isMerging;
    q->bCommitAllSaved = 1;
  }
  q->headCommit = *pCommit;
  memset(&q->vc.stagedCatalog, 0, sizeof(ProllyHash));
  memset(&q->vc.mergeCommitHash, 0, sizeof(ProllyHash));
  q->vc.isMerging = 0;
}

void doltliteEndBranchCommits(sqlite3 *db, int bPublished){
  int i;
  for(i=0; i<db->nDb; i++){
    Btree *q = db->aDb[i].pBt;
    if( !btreeIsProlly(q) || !q->bCommitAllSaved ) continue;
    if( !bPublished ){
      q->headCommit = q->commitAllHead;
      q->vc.stagedCatalog = q->commitAllStaged;
      q->vc.mergeCommitHash = q->commitAllMerge;
      q->vc.isMerging = q->commitAllMerging;
    }
    q->bCommitAllSaved = 0;
  }
}

typedef struct SiblingStage SiblingStage;
struct SiblingStage {
  JoinedReload *a;
  int n;
};

/* A failed publish leaves the caller's transaction open: each sibling
** keeps its flushed writes, whose chunks stay pending, and stages again
** when that transaction commits. */
static void siblingsUnstage(Btree *p, JoinedReload *a, int n){
  sqlite3 *db = p->db;
  int i;
  for(i=0; i<n; i++){
    if( a[i].bHave ) catFree(&a[i].reload.cat);
  }
  sqlite3_free(a);
  for(i=0; i<db->nDb; i++){
    Btree *q = db->aDb[i].pBt;
    if( q && q!=p && btreeIsProlly(q) && q->bJoinedStaged ){
      commitJoinedForget(q);
    }
  }
}

/* For a command that publishes the caller's transaction itself: the other
** branches of this store written in that transaction stage into the same
** refs, so the command's publish carries them. */
int doltliteStageStoreSiblings(Btree *p, void **ppStage){
  sqlite3 *db = p->db;
  SiblingStage *s;
  int i, rc = SQLITE_OK;
  *ppStage = 0;
  if( !btreeIsProlly(p) || !doltliteStoreSiblingBranch(db, 0, 0) ){
    return SQLITE_OK;
  }
  s = sqlite3_malloc64(sizeof(*s));
  if( !s ) return SQLITE_NOMEM;
  memset(s, 0, sizeof(*s));
  for(i=0; rc==SQLITE_OK && i<db->nDb; i++){
    Btree *q = db->aDb[i].pBt;
    if( q==p || !doltliteBtreeSameStore(p, q) || q->inTrans!=TRANS_WRITE
     || !sqlite3BtreeHasPendingChanges(q) ){
      continue;
    }
    rc = commitJoinedStage(q, q->pBt);
  }
  if( rc==SQLITE_OK ) rc = joinedPrepare(p, &s->a, &s->n);
  if( rc!=SQLITE_OK ){
    siblingsUnstage(p, s->a, s->n);
    sqlite3_free(s);
    return rc;
  }
  *ppStage = s;
  return SQLITE_OK;
}

void doltliteFinishStoreSiblings(Btree *p, void *pStage, int bPublished){
  SiblingStage *s = pStage;
  if( !s ) return;
  if( bPublished ){
    joinedFinish(s->a, s->n);
  }else{
    siblingsUnstage(p, s->a, s->n);
  }
  sqlite3_free(s);
}

static void commandForgetBranch(Btree *p){
  sqlite3_free(p->zCommandBranch);
  p->zCommandBranch = 0;
  sqlite3_free(p->zCommandParkedBranch);
  p->zCommandParkedBranch = 0;
  p->bCommandBranchSaved = 0;
}

/* Stage the command under one lock and publish once at its end. Take
** the lock before reading so the current holder can publish. A command
** that may do nothing waits only if it writes. */
int doltliteBtreeBeginCommandTxn(Btree *p, int bWait){
  BusyHandler saved;
  int rc;
  if( !p || p->pOps!=&prollyBtreeOps || p->bCommandTxn
   || p->inTrans==TRANS_WRITE || !p->db ){
    return SQLITE_DONE;
  }
  saved = p->db->busyHandler;
  if( !bWait ) p->db->busyHandler.xBusyHandler = 0;
  rc = sqlite3BtreeBeginTrans(p, 1, 0);
  p->db->busyHandler = saved;
  if( rc!=SQLITE_OK ){
    /* A refresh that failed partway may have spent the change signal. */
    if( (rc&0xff)!=SQLITE_BUSY && (rc&0xff)!=SQLITE_READONLY ){
      p->iLoadedWorkingStateVersion = p->pBt->iWorkingStateVersion - 1;
      p->bForceCatalogReload = 1;
    }
    return rc;
  }
  p->bCommandTxn = 1;
  p->bCommandWritesRows = 0;
  p->bCommandKeep = 0;
  p->nCommandBranchInstall = p->nBranchInstall;
  commandForgetBranch(p);
  p->pBt->pStore->bDeferPublish = 1;
  p->pBt->pStore->bPublishDeferred = 0;
  return SQLITE_OK;
}

/* A command inside an explicit transaction runs in the caller's
** transaction, which publishes as it always has. The command holds the
** graph lock from start to end, so no peer writes between the steps of one
** command; the steps nest inside this lock, so only this refresh reloads. */
int doltliteBtreeBeginJoinedCommand(Btree *p){
  if( !p || p->pOps!=&prollyBtreeOps || p->bCommandTxn || p->bCommandJoined
   || !p->db ){
    return SQLITE_DONE;
  }
  if( p->isDetached || (p->pBt->btsFlags & BTS_READ_ONLY)
   || (p->db->flags & SQLITE_QueryOnly)!=0 ){
    return SQLITE_READONLY;
  }
  p->bCommandJoined = 1;
  return SQLITE_OK;
}

void doltliteBtreeEndJoinedCommand(Btree *p){
  if( p ) p->bCommandJoined = 0;
}

typedef struct JoinedCatalog JoinedCatalog;
struct JoinedCatalog {
  Btree reload;
};

int doltliteBtreePrepareJoinedCatalog(
  Btree *p, const ProllyHash *pCatalog, void **ppPrepared
){
  JoinedCatalog *s;
  u8 *data = 0;
  int nData = 0;
  int rc;
  *ppPrepared = 0;
  if( !p->bSchemaChangedTxn ) return SQLITE_OK;
  s = sqlite3_malloc64(sizeof(*s));
  if( !s ) return SQLITE_NOMEM;
  memset(s, 0, sizeof(*s));
  rc = chunkStoreGet(p->pBt->pStore, pCatalog, &data, &nData);
  if( rc==SQLITE_OK ){
    rc = commitPhaseTwoPrepSchemaReload(
        p, p->pBt, data, nData, &s->reload);
  }
  sqlite3_free(data);
  if( rc!=SQLITE_OK ){
    catFree(&s->reload.cat);
    sqlite3_free(s);
  }else{
    *ppPrepared = s;
  }
  return rc;
}

void doltliteBtreeFinishJoinedCommand(
  Btree *p, const ProllyHash *pCatalog, void *pPrepared
){
  JoinedCatalog *s = pPrepared;
  if( pCatalog ){
    btreeStoreCommittedFromCurrent(p, pCatalog);
    btreeMarkWorkingStateChanged(p, 1);
    if( s ){
      int haveReload = 1;
      commitPhaseTwoAdoptReloadedCatalog(
          p, &s->reload, &haveReload);
    }
    csDropTxnSequences(p->pBt->pStore);
    commitPhaseTwoEndWriteTxn(p);
    commitPhaseTwoReleaseGraph(p, p->pBt);
  }
  if( s ){
    catFree(&s->reload.cat);
    sqlite3_free(s);
  }
  commandForgetBranch(p);
}

static int commandPublishStaged(BtShared *pBt){
  int rc = chunkStoreCommitWithBusyHandler(
      pBt->pStore, prollyInvokeBusyHandler, pBt);
  if( rc==SQLITE_OK ) csDropTxnSequences(pBt->pStore);
  return rc;
}

/* Drop what the command staged and reload the session from disk. The
** command began under the lock with the session equal to disk, so disk is
** the snapshot it started from. */
static void commandDiscard(Btree *p, BtShared *pBt){
  chunkStoreRollback(pBt->pStore);
  if( p->bCommandBranchSaved ){
    sqlite3_free(p->zBranch);
    p->zBranch = p->zCommandBranch; p->bPresenceSynced = 0;
    p->zCommandBranch = 0; p->bCommandBranchSaved = 0;
    p->nBranchInstall++;
    chunkStoreFollowWorkingSetBasis(pBt->pStore,
                                    p->zBranch ? p->zBranch : "main");
  }
  if( p->inTrans==TRANS_WRITE ){
    btreeDiscardAllSavepoints(p);
    p->inTrans = TRANS_NONE;
    p->inTransaction = TRANS_NONE;
    btreeReleaseTxnGraphLock(pBt);
    btreeUnpinSnapshot(pBt);
  }
  p->iLoadedWorkingStateVersion = pBt->iWorkingStateVersion - 1;
  p->bForceCatalogReload = 1;
  resetConnectionSchema(p);
  (void)btreeRefreshSharedWorkingState(p);
}

/* Discard a failed command before publication. An invalidated or deleted
** session branch has no working set to save. Ref-only commands fire
** neither SQL transaction hook. */
static int commandEnd(Btree *p, int bFailed, int bPublished);

int doltliteBtreeEndCommandTxn(Btree *p, int bFailed, int bPublished){
  int rc;
  if( p && p->db ) doltliteNestedTxnDrop(p->db);
  rc = commandEnd(p, bFailed, bPublished);
  if( p ) commandForgetBranch(p);
  return rc;
}

static int commandEnd(Btree *p, int bFailed, int bPublished){
  BtShared *pBt;
  sqlite3 *db;
  int bHooks;
  int bStaged;
  int bSwitched;
  int rc;
  (void)bPublished;
  if( !p || !p->bCommandTxn ) return SQLITE_OK;
  p->bCommandTxn = 0;
  pBt = p->pBt;
  pBt->pStore->bDeferPublish = 0;
  bStaged = pBt->pStore->bPublishDeferred;
  /* Past this point reads of the published refs must see disk again; a
  ** staged view left set would outlive the chunks it names. */
  pBt->pStore->bPublishDeferred = 0;
  db = p->db;
  bHooks = p->bCommandWritesRows && db;
  if( bFailed && !p->bCommandKeep ){
    /* A command that already rolled its transaction back fired the hook. */
    int bOpen = p->inTrans==TRANS_WRITE;
    commandDiscard(p, pBt);
    if( bHooks && bOpen && db->xRollbackCallback ){
      db->xRollbackCallback(db->pRollbackArg);
    }
    return SQLITE_OK;
  }
  if( p->inTrans!=TRANS_WRITE ){
    rc = bStaged ? commandPublishStaged(pBt) : SQLITE_OK;
    if( rc!=SQLITE_OK ) commandDiscard(p, pBt);
    return rc;
  }
  bSwitched = p->nCommandBranchInstall!=p->nBranchInstall;
  if( p->bForceCatalogReload || btreeBranchDeletedByPeer(p, pBt) ){
    rc = bStaged ? commandPublishStaged(pBt) : SQLITE_OK;
    commandDiscard(p, pBt);
    return rc;
  }
  if( bHooks && db->xCommitCallback && db->xCommitCallback(db->pCommitArg) ){
    commandDiscard(p, pBt);
    if( db->xRollbackCallback ) db->xRollbackCallback(db->pRollbackArg);
    return SQLITE_CONSTRAINT_COMMITHOOK;
  }
  /* A command that switched branches (checkout, rebase) leaves the session
  ** on the branch it switched to, with whatever its statements wrote there;
  ** commit that onto the new branch. */
  if( !p->bCommandWritesRows && !bSwitched ){
    rc = bStaged ? commandPublishStaged(pBt) : SQLITE_OK;
    if( rc!=SQLITE_OK ){
      commandDiscard(p, pBt);
      return rc;
    }
    if( pBt->pStore->staging.nPending==0
     && prollyHashCompare(&pBt->pStore->refs.refsHash,
                          &pBt->pStore->refs.committedRefsHash)==0 ){
      btreeDiscardAllSavepoints(p);
      commitPhaseTwoEndWriteTxn(p);
      commitPhaseTwoReleaseGraph(p, pBt);
      return SQLITE_OK;
    }
  }
  /* A rollback here would write back the in-transaction baseline, which
  ** names chunks the command only staged; discarding drops them, so the
  ** failed commit is only discarded. */
  rc = sqlite3BtreeCommit(p);
  if( rc!=SQLITE_OK ) commandDiscard(p, pBt);
  return rc;
}

/* A command that reports failure but whose recovery is itself the outcome,
** such as a rebase it had to abort, publishes what it did instead of being
** discarded. */
void doltliteCommandKeepEffects(sqlite3 *db){
  Btree *p = (db && db->nDb>0) ? db->aDb[0].pBt : 0;
  if( p && p->pOps==&prollyBtreeOps && p->bCommandTxn ) p->bCommandKeep = 1;
}

int doltliteInCommandTxn(sqlite3 *db){
  Btree *p = (db && db->nDb>0) ? db->aDb[0].pBt : 0;
  return p && p->pOps==&prollyBtreeOps && p->bCommandTxn
      && p->inTrans==TRANS_WRITE;
}

/* A rollback inside a command's transaction undoes the nested SQL
** transaction the command's code opened, or, with none, everything the
** command did so far; the command's transaction and lock stay. */
int btreeCommandRollback(Btree *p, BtShared *pBt, int tripCode){
  int rc;
  btreeClearTrustedClean(p);
  detachBtreeCursors(p, pBt, tripCode ? tripCode : SQLITE_ABORT, 0, 1);
  rc = p->db ? doltliteNestedTxnRestore(p->db) : SQLITE_NOTFOUND;
  if( rc==SQLITE_NOTFOUND ){
    ProllyHash loadedCatHash;
    chunkStoreRollback(pBt->pStore);
    pBt->pStore->bPublishDeferred = 0;
    if( p->bCommandBranchSaved ){
      sqlite3_free(p->zCommandParkedBranch);
      p->zCommandParkedBranch = p->zBranch;
      p->zBranch = p->zCommandBranch; p->bPresenceSynced = 0;
      p->zCommandBranch = 0; p->bCommandBranchSaved = 0;
      p->nBranchInstall++;
      chunkStoreFollowWorkingSetBasis(pBt->pStore,
                                      p->zBranch ? p->zBranch : "main");
    }
    memset(&loadedCatHash, 0, sizeof(loadedCatHash));
    p->bForceCatalogReload = 1;
    rc = btreeReloadBranchWorkingStateInto(p, 1, &loadedCatHash);
    if( rc==SQLITE_OK ) btreeStoreCommittedFromCurrent(p, &loadedCatHash);
  }
  resetConnectionSchema(p);
  return rc;
}

#define SYNC_MAX_TBL 6
/* Defer verify into commit/flush: explicit-txn clean indexes or autocommit. */
int btreeCanDeferVerifyToCommit(sqlite3 *db, Btree *p){
  Vdbe *pV, *pRun = 0;
  int i, nCand = 0;
  if( db && !db->autoCommit ) return btreeCanDeferVerifyExplicit(db, p);
  if( !db || !p || !p->pBt || !p->pBt->pStore || !db->autoCommit || db->pSavepoint
   || db->mallocFailed || db->nVdbeActive!=1 || db->nVdbeWrite!=1
   || db->xCommitCallback || db->nDeferredCons || db->nDeferredImmCons
   || (db->flags & SQLITE_CorruptRdOnly) || p->inTrans!=TRANS_WRITE
   || p->bCommandTxn || p->bJoinedPublish || p->nSavepoint>0
   || !prollyHashIsEmpty(&p->vc.conflictsCatalogHash)
   || p->pBt->pStore->bRefsStale || p->pBt->pCursor || p->pBt->inCatalogSerialize ){
    return 0;
  }
#ifndef SQLITE_OMIT_VIRTUALTABLE
  if( db->nVTrans!=0 ) return 0;
#endif
  for(i=1; i<db->nDb; i++){
    Btree *q = db->aDb[i].pBt;
    if( q && sqlite3BtreeTxnState(q)==SQLITE_TXN_WRITE ) return 0;
  }
  for(pV=db->pVdbe; pV; pV=pV->pVNext){
    if( pV->eVdbeState==VDBE_RUN_STATE ){ if( pRun ) return 0; pRun = pV; }
  }
  if( !pRun || pRun->readOnly || !pRun->bIsReader || pRun->rc!=SQLITE_OK
   || pRun->nFkConstraint || pRun->pProgram || pRun->nFrame || pRun->hasVUpdate ) return 0;
  for(i=0; i<p->cat.n; i++){
    struct TableEntry *pTE = &p->cat.a[i];
    ProllyMutMap *pMap = (ProllyMutMap*)pTE->pPending;
    if( pMap && !prollyMutMapIsEmpty(pMap) && !prollyHashIsEmpty(&pTE->root) ){
      int nEd = prollyMutMapCount(pMap);
      if( (nEd==1 || nEd==2) && ++nCand>=2 ) return 1;
    }
  }
  return 0;
}

int flushDeferredEditsBatch(Btree *pBtree, BtShared *pBt){
  struct TableEntry *aCand[SYNC_MAX_TBL];
  ProllyMutator aMut[SYNC_MAX_TBL];
  u8 aDone[SYNC_MAX_TBL];
  BtCursor *pCur;
  int nCand = 0, i, rc = SQLITE_OK;

  if( !pBtree || pBtree->nSavepoint>0 || !pBt->pStore ) return SQLITE_OK;
  for(i=0; i<pBtree->cat.n && nCand<SYNC_MAX_TBL; i++){
    struct TableEntry *pTE = &pBtree->cat.a[i];
    ProllyMutMap *pMap = (ProllyMutMap*)pTE->pPending;
    if( pMap && !prollyMutMapIsEmpty(pMap) && !prollyHashIsEmpty(&pTE->root) ){
      int nEd = prollyMutMapCount(pMap);
      if( nEd==1 || nEd==2 ) aCand[nCand++] = pTE;
    }
  }
  if( nCand<2 ) return SQLITE_OK;
  for(pCur=pBt->pCursor; pCur; pCur=pCur->pNext){
    if( pCur->pBtree==pBtree && pCur->isPinned ) return SQLITE_OK;
  }
  for(i=0; i<nCand; i++){
    struct TableEntry *pTE = aCand[i];
    ProllyMutMap *pMap = (ProllyMutMap*)pTE->pPending;
    if( pMap->nNeedVerify>0 ){
      int bFuse = 1, k;
      for(k=0; k<pMap->nEntries; k++){
        if( pMap->aEntries[k].bNeedVerify
         && pMap->aEntries[k].op!=PROLLY_EDIT_DELETE ){ bFuse = 0; break; }
      }
      if( !bFuse ){
        rc = prollyVerifyMutMapDeletes(pBt, &pTE->root, pTE->flags, pMap);
        if( rc==SQLITE_CORRUPT_INDEX ) btreeClearTrustedClean(pBtree);
        if( rc!=SQLITE_OK ) return rc;
      }
    }
    rc = prollyMutMapEnsureOrder(pMap);
    if( rc!=SQLITE_OK ) return rc;
    memset(&aMut[i], 0, sizeof(aMut[i]));
    aMut[i].pStore = pBt->pStore;
    aMut[i].pCache = &pBt->cache;
    aMut[i].oldRoot = pTE->root;
    aMut[i].pEdits = pMap;
    aMut[i].flags = pTE->flags;
    aDone[i] = 0;
  }
  rc = prollyMutateFlushMany(aMut, nCand, aDone);
  if( rc!=SQLITE_OK ) return rc;
  for(i=0; i<nCand; i++){
    struct TableEntry *pTE = aCand[i];
    ProllyMutMap *pMap = (ProllyMutMap*)pTE->pPending;
    if( !aDone[i] && pMap->nNeedVerify>0 ){
      rc = prollyVerifyMutMapDeletes(pBt, &pTE->root, pTE->flags, pMap);
      if( rc==SQLITE_CORRUPT_INDEX ){
        btreeClearTrustedClean(pBtree);
        rc = sqlite3ReportError(SQLITE_CORRUPT_INDEX, __LINE__, "index corruption");
      }
      if( rc!=SQLITE_OK ) return rc;
    }
  }
  for(i=0; i<nCand; i++){
    struct TableEntry *pTE;
    ProllyMutMap *pMap;
    if( !aDone[i] ) continue;
    pTE = aCand[i]; pMap = (ProllyMutMap*)pTE->pPending;
    doltliteBtreeCarryNocaseNulMemo(pTE, pMap, &aMut[i].newRoot);
    doltliteBtreeCarryNumericDescMemo(pTE, pMap, &aMut[i].newRoot);
    pTE->root = aMut[i].newRoot;
    if( pMap->aEntries==pMap->aInlineEntries
     && !pMap->aHash && !pMap->aOrder && !pMap->aPos && !pMap->pArena
     && !pMap->pBigArena && !pMap->aUndo && !pMap->aSortScratch ){
      int nRet = 0, k;
      for(k=0; k<pBtree->cat.n && nRet<8; k++){
        ProllyMutMap *pO = (ProllyMutMap*)pBtree->cat.a[k].pPending;
        if( pO && pO!=pMap && prollyMutMapIsEmpty(pO) ) nRet++;
      }
      if( nRet<8 ) prollyMutMapClear(pMap); else tableEntryFreePending(pTE);
    }else{
      tableEntryFreePending(pTE);
    }
    refreshCursorMutMapAliases(pBtree, pBt, pTE->iTable, (ProllyMutMap*)pTE->pPending);
    pTE->pendingFlushSeekEdits = 0;
  }
  return SQLITE_OK;
}

#endif /* DOLTLITE_PROLLY */
