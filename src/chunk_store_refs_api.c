#ifdef DOLTLITE_PROLLY

#include "chunk_store_int.h"
#include "prolly_hash.h"
#include <string.h>
#include <stdio.h>
#include <stdlib.h>

int chunkStoreSetDefaultBranch(ChunkStore *cs, const char *zName){
  char *zCopy = sqlite3_mprintf("%s", zName);
  if( !zCopy ) return SQLITE_NOMEM;
  return csRefsSetDefault(cs, zCopy, cs->refs.bDefaultExplicit);
}

static int findBranchIdx(ChunkStore *cs, const char *zName){
  return csRefsFind(cs, CS_REFS_BRANCH, zName);
}

static int findTagIdx(ChunkStore *cs, const char *zName){
  return csRefsFind(cs, CS_REFS_TAG, zName);
}

static int findRemoteIdx(ChunkStore *cs, const char *zName){
  return csFindNamedRef(cs->refs.aRemotes, cs->refs.nRemotes,
                        (int)sizeof(struct RemoteRef), zName);
}

static int findTrackingIdx(ChunkStore *cs, const char *zRemote, const char *zBranch){
  int i;
  for(i=0; i<cs->refs.nTracking; i++){
    if( strcmp(cs->refs.aTracking[i].zRemote, zRemote)==0
     && strcmp(cs->refs.aTracking[i].zBranch, zBranch)==0 ) return i;
  }
  return -1;
}

int chunkStoreFindBranch(ChunkStore *cs, const char *zName, ProllyHash *pCommit){
  int i = findBranchIdx(cs, zName);
  if( i<0 ) return SQLITE_NOTFOUND;
  if( pCommit ) memcpy(pCommit, &cs->refs.aBranches[i].commitHash, sizeof(ProllyHash));
  return SQLITE_OK;
}

/* Disk matches memory: same inode, size equals committed extent, and a
** sealed tail root carries this handle's live refs hash. */
int csDiskStateMatchesMemory(ChunkStore *cs){
  int bMoved = 0;
  i64 contentEnd;
  i64 physSize = 0;
  u8 aRoot[1 + CHUNK_MANIFEST_SIZE];
  if( cs->file.pFile==0 ) return 0;
  if( cs->wal.nWalData < 1 + CHUNK_MANIFEST_SIZE ) return 0;
  if( sqlite3OsFileControl(cs->file.pFile, SQLITE_FCNTL_HAS_MOVED,
                           &bMoved)!=SQLITE_OK || bMoved ){
    return 0;
  }
  contentEnd = cs->wal.iWalOffset + cs->wal.nWalData;
  if( csContentFileSize(cs, &physSize)!=SQLITE_OK
   || physSize!=contentEnd ){
    return 0;
  }
  if( sqlite3OsRead(cs->file.pFile, aRoot, (int)sizeof(aRoot),
                    contentEnd - (i64)sizeof(aRoot))!=SQLITE_OK ){
    return 0;
  }
  return csWalRootRecordValid(cs, aRoot, contentEnd - (i64)sizeof(aRoot), 1)
      && memcmp(aRoot + 1 + CS_MANIFEST_REFS_HASH_OFF,
                cs->refs.refsHash.data, PROLLY_HASH_SIZE)==0;
}

/* A peer's records followed by a zero tail: walk the record headers from
** the logical end to find where its content stops. */
static int csSkipZeroTail(ChunkStore *cs, i64 *pSize){
  i64 iPos = cs->file.iFileSize;
  i64 iEnd = *pSize;
  u8 bLast = 0;
  if( cs->wal.iWalOffset<=0 || iPos<=0 || iPos>=iEnd ) return SQLITE_OK;
  if( sqlite3OsRead(cs->file.pFile, &bLast, 1, iEnd-1)!=SQLITE_OK ){
    return SQLITE_IOERR;
  }
  if( bLast ) return SQLITE_OK;
  return csWalkWalTail(cs, iPos, iEnd, csClampedSectorSize(cs->file.pFile),
                       1, 0, 0, pSize);
}

/* Fresh refs hash from the sealed tail. committedRefsHash is a proxy
** (pre-merge restore can disagree). 0 means cannot prove disk unmoved. */
int csReadDiskRefsHash(ChunkStore *cs, ProllyHash *pOut){
  i64 physSize = 0;
  u8 aRoot[1 + CHUNK_MANIFEST_SIZE];
  int bMoved = 0;
  int rcMoved;

  if( cs->bPublishDeferred ){
    *pOut = cs->deferredRefsHash;
    return 1;
  }
  memset(pOut, 0, sizeof(*pOut));
  if( cs->file.pFile==0 ) return 0;
  rcMoved = sqlite3OsFileControl(cs->file.pFile, SQLITE_FCNTL_HAS_MOVED,
                                 &bMoved);
  if( rcMoved==SQLITE_NOTFOUND ){
    bMoved = 0;
  }else if( rcMoved!=SQLITE_OK || bMoved ){
    return 0;
  }
  /* Tail from the file, not WAL bookkeeping: a peer may have appended. */
  if( csContentFileSize(cs, &physSize)!=SQLITE_OK ) return 0;
  if( csSkipZeroTail(cs, &physSize)!=SQLITE_OK ) return 0;
  if( physSize < (i64)sizeof(aRoot) ) return 0;
  if( sqlite3OsRead(cs->file.pFile, aRoot, (int)sizeof(aRoot),
                    physSize - (i64)sizeof(aRoot))!=SQLITE_OK ){
    return 0;
  }
  /* Unsealed tail is unpublished; caller falls back to in-memory. */
  if( !csWalRootRecordValid(cs, aRoot, physSize-(i64)sizeof(aRoot), 1) ){
    return 0;
  }
  memcpy(pOut->data, aRoot + 1 + CS_MANIFEST_REFS_HASH_OFF, PROLLY_HASH_SIZE);
  return 1;
}

static int csReadDeferredBranch(
  ChunkStore *cs,
  const char *zName,
  ProllyHash *pTip,
  ProllyHash *pWorkingSet,
  int *pFound
){
  ChunkStore view;
  int rc = csLoadBranchesViewByHash(cs, &cs->deferredRefsHash, &view);
  if( rc==SQLITE_OK ){
    if( pTip && chunkStoreFindBranch(&view, zName, pTip)==SQLITE_OK ){
      *pFound = 1;
    }
    if( pWorkingSet
     && chunkStoreGetBranchWorkingSet(&view, zName, pWorkingSet)==SQLITE_OK ){
      *pFound = 1;
    }
  }
  csFreeRefsState(&view);
  return rc;
}

int chunkStoreCaptureWorkingSets(
  ChunkStore *cs,
  CsWorkingSetMask **pa,
  int *pn
){
  CsWorkingSetMask *a;
  int i;
  *pa = 0;
  *pn = 0;
  if( cs->refs.nBranches<=0 ) return SQLITE_OK;
  a = sqlite3_malloc64(cs->refs.nBranches*sizeof(CsWorkingSetMask));
  if( !a ) return SQLITE_NOMEM;
  memset(a, 0, cs->refs.nBranches*sizeof(CsWorkingSetMask));
  for(i=0; i<cs->refs.nBranches; i++){
    a[i].zBranch = sqlite3_mprintf("%s", cs->refs.aBranches[i].zName);
    if( !a[i].zBranch ){
      chunkStoreFreeWorkingSetMask(a, i);
      return SQLITE_NOMEM;
    }
    a[i].hash = cs->refs.aBranches[i].workingSetHash;
  }
  *pa = a;
  *pn = cs->refs.nBranches;
  return SQLITE_OK;
}

/* A commit that publishes now would carry working sets this handle has only
** deferred: another branch's uncommitted rows, which the transaction may
** still roll back. Each captured working set the caller left untouched goes
** out as the committed refs have it; chunkStoreUnmaskWorkingSets puts the
** deferred value back afterwards. */
int chunkStoreMaskDeferredWorkingSets(
  ChunkStore *cs,
  CsWorkingSetMask *a,
  int n,
  int *pnMasked
){
  ChunkStore view;
  int i, rc;
  *pnMasked = 0;
  if( n<=0 || prollyHashIsEmpty(&cs->refs.committedRefsHash) ) return SQLITE_OK;
  rc = csLoadBranchesViewByHash(cs, &cs->refs.committedRefsHash, &view);
  for(i=0; rc==SQLITE_OK && i<n; i++){
    ProllyHash committed;
    int j = findBranchIdx(cs, a[i].zBranch);
    if( j<0 || prollyHashCompare(&cs->refs.aBranches[j].workingSetHash,
                                 &a[i].hash)!=0 ) continue;
    if( chunkStoreGetBranchWorkingSet(&view, a[i].zBranch, &committed)
          !=SQLITE_OK
     || prollyHashCompare(&committed, &a[i].hash)==0 ) continue;
    rc = csRefsEdit(cs, CS_REFS_BRANCH, j);
    if( rc!=SQLITE_OK ) break;
    cs->refs.aBranches[j].workingSetHash = committed;
    a[i].bMasked = 1;
    (*pnMasked)++;
  }
  csFreeRefsState(&view);
  return rc;
}

/* *paLands[i] is 0 for each branch whose working set the committed refs
** already hold: publishing the refs does not land it again. */
int chunkStoreWorkingSetsToLand(ChunkStore *cs, u8 **paLands){
  ChunkStore view;
  u8 *a;
  int i, rc;
  *paLands = 0;
  if( cs->refs.nBranches<=0 ) return SQLITE_OK;
  a = sqlite3_malloc64(cs->refs.nBranches);
  if( !a ) return SQLITE_NOMEM;
  memset(a, 1, cs->refs.nBranches);
  *paLands = a;
  if( prollyHashIsEmpty(&cs->refs.committedRefsHash) ) return SQLITE_OK;
  {
    const ProllyHash *pAnchor = 0;
    const CsRefsKey *aKey = 0;
    int nKey = 0;
    if( csRefsChanged(cs, &pAnchor, &aKey, &nKey)
     && prollyHashCompare(pAnchor, &cs->refs.committedRefsHash)==0 ){
      /* Only a branch changed since the committed refs can differ. */
      memset(a, 0, cs->refs.nBranches);
      rc = SQLITE_OK;
      for(i=0; rc==SQLITE_OK && i<nKey; i++){
        ProllyHash ws;
        int found = 0;
        int j;
        if( aKey[i].group!=CS_REFS_BRANCH ) continue;
        j = findBranchIdx(cs, aKey[i].z);
        if( j<0 ) continue;
        rc = chunkStoreRefsMapBranchWorkingSet(
            cs, &cs->refs.committedRefsHash, aKey[i].z, &ws, &found);
        if( rc==SQLITE_OK
         && (!found || prollyHashCompare(
                 &ws, &cs->refs.aBranches[j].workingSetHash)!=0) ){
          a[j] = 1;
        }
      }
#ifdef DOLTLITE_PROLLY_CHECK
      if( rc==SQLITE_OK ){
        rc = csLoadBranchesViewByHash(cs, &cs->refs.committedRefsHash, &view);
        for(i=0; rc==SQLITE_OK && i<cs->refs.nBranches; i++){
          const BranchRef *p = &cs->refs.aBranches[i];
          int j = p->zName ? findBranchIdx(&view, p->zName) : -1;
          int bSame = j>=0 && prollyHashCompare(
              &view.refs.aBranches[j].workingSetHash, &p->workingSetHash)==0;
          if( p->zName && a[i]==bSame ) rc = SQLITE_CORRUPT;
        }
        csFreeRefsState(&view);
      }
#endif
      return rc;
    }
  }
  rc = csLoadBranchesViewByHash(cs, &cs->refs.committedRefsHash, &view);
  for(i=0; rc==SQLITE_OK && i<cs->refs.nBranches; i++){
    const BranchRef *p = &cs->refs.aBranches[i];
    int j = i;
    if( !p->zName ) continue;
    if( j>=view.refs.nBranches || !view.refs.aBranches[j].zName
     || strcmp(view.refs.aBranches[j].zName, p->zName)!=0 ){
      j = findBranchIdx(&view, p->zName);
    }
    if( j>=0 && prollyHashCompare(&view.refs.aBranches[j].workingSetHash,
                                  &p->workingSetHash)==0 ){
      a[i] = 0;
    }
  }
  csFreeRefsState(&view);
  return SQLITE_OK;
}

static int csWsTracks(const CsWsSession *w, const char *zBranch);

/* The commit in between published the masked value and ended the batch, so
** the deferred value put back here replaces that one. */
void chunkStoreUnmaskWorkingSets(ChunkStore *cs, CsWorkingSetMask *a, int n){
  int i;
  for(i=0; i<n; i++){
    CsWsSession *w;
    int j;
    if( !a[i].bMasked ) continue;
    a[i].bMasked = 0;
    j = findBranchIdx(cs, a[i].zBranch);
    if( j<0 ) continue;
    for(w=&cs->wsMain; w; w=w->pNext){
      if( !w->bWsReplacing && csWsTracks(w, a[i].zBranch) ){
        w->bWsReplacing = 1;
        w->wsReplaced = cs->refs.aBranches[j].workingSetHash;
        w->wsReplacedBasis = w->wsReplaced;
      }
    }
    csRefsEditNoFail(cs, CS_REFS_BRANCH, j);
    cs->refs.aBranches[j].workingSetHash = a[i].hash;
  }
}

void chunkStoreFreeWorkingSetMask(CsWorkingSetMask *a, int n){
  int i;
  for(i=0; a && i<n; i++) sqlite3_free(a[i].zBranch);
  sqlite3_free(a);
}

static int csOpenDiskBranchField(
  ChunkStore *cs,
  const char *zName,
  int bWorkingSet,
  ProllyHash *pOut,
  int *pFound
){
  ChunkStore tmp;
  int rc = csOpenWithOptions(&tmp, cs->file.pVfs, cs->file.zFilename,
                             SQLITE_OPEN_READONLY | SQLITE_OPEN_MAIN_DB,
                             cs->noReadLock);
  if( rc!=SQLITE_OK ) return rc;
  if( (bWorkingSet ? chunkStoreGetBranchWorkingSet(&tmp, zName, pOut)
                   : chunkStoreFindBranch(&tmp, zName, pOut))==SQLITE_OK ){
    *pFound = 1;
  }
  chunkStoreClose(&tmp);
  return SQLITE_OK;
}

static int csReadDiskBranchField(
  ChunkStore *cs,
  const char *zName,
  int bWorkingSet,
  ProllyHash *pOut,
  int *pFound
){
  *pFound = 0;
  if( bWorkingSet ) memset(pOut, 0, sizeof(*pOut));
  if( cs->bPublishDeferred ){
    return csReadDeferredBranch(cs, zName, bWorkingSet ? 0 : pOut,
                                bWorkingSet ? pOut : 0, pFound);
  }
  if( cs->isMemory || cs->isBuffer || !cs->file.zFilename
   || csDiskStateMatchesMemory(cs) ){
    if( (bWorkingSet ? chunkStoreGetBranchWorkingSet(cs, zName, pOut)
                     : chunkStoreFindBranch(cs, zName, pOut))==SQLITE_OK ){
      *pFound = 1;
    }
    return SQLITE_OK;
  }
  return csOpenDiskBranchField(cs, zName, bWorkingSet, pOut, pFound);
}

/* Read zName's disk tip without touching this handle. Skip the throwaway
** open when the tail root already matches. Caller holds the store lock. */
int chunkStoreReadDiskBranchTip(ChunkStore *cs, const char *zName,
                                ProllyHash *pTip, int *pFound){
  return csReadDiskBranchField(cs, zName, 0, pTip, pFound);
}

/* Same short-circuit as the tip read. An insert does not move the branch
** tip, so the tip check cannot see it. */
int chunkStoreReadDiskBranchWorkingSet(ChunkStore *cs, const char *zName,
                                       ProllyHash *pWorkingSet, int *pFound){
  return csReadDiskBranchField(cs, zName, 1, pWorkingSet, pFound);
}

int chunkStoreHasPeers(ChunkStore *cs){
  return !cs->isMemory && !cs->isBuffer && cs->file.zFilename!=0;
}

static const char *csWsBranch(const CsWsBranch *p){
  return p->zLong ? p->zLong : p->a;
}

static int csSetWsBranch(CsWsBranch *p, const char *zBranch){
  size_t n;
  char *zLong = 0;
  if( !p->bOom && strcmp(csWsBranch(p), zBranch)==0 ) return 1;
  n = strlen(zBranch);
  if( n>=sizeof(p->a) ){
    zLong = sqlite3_mprintf("%s", zBranch);
  }
  sqlite3_free(p->zLong);
  p->zLong = zLong;
  p->a[0] = 0;
  p->bOom = n>=sizeof(p->a) && zLong==0;
  if( n<sizeof(p->a) ) memcpy(p->a, zBranch, n+1);
  return !p->bOom;
}

static CsWsSession *csWs(ChunkStore *cs){
  return cs->pWs ? cs->pWs : &cs->wsMain;
}

/* The session working on zBranch, else the active one. */
static CsWsSession *csWsFor(ChunkStore *cs, const char *zBranch){
  CsWsSession *w;
  for(w=&cs->wsMain; zBranch && w; w=w->pNext){
    if( !w->wsBasisBranch.bOom
     && strcmp(csWsBranch(&w->wsBasisBranch), zBranch)==0 ){
      return w;
    }
  }
  return csWs(cs);
}

static int csWsTracks(const CsWsSession *w, const char *zBranch){
  return w->bWsBasis && strcmp(csWsBranch(&w->wsBasisBranch), zBranch)==0;
}

static void csFreeWsSession(CsWsSession *w){
  sqlite3_free(w->wsBasisBranch.zLong);
  sqlite3_free(w->wsSelfBranch.zLong);
  sqlite3_free(w->wsSelfPublishedBranch.zLong);
  w->wsBasisBranch.zLong = 0;
  w->wsSelfBranch.zLong = 0;
  w->wsSelfPublishedBranch.zLong = 0;
}

void chunkStoreFreeWsBranches(ChunkStore *cs){
  CsWsSession *w;
  for(w=&cs->wsMain; w; w=w->pNext) csFreeWsSession(w);
}

void chunkStoreAttachWsSession(ChunkStore *cs, CsWsSession *pSession){
  memset(pSession, 0, sizeof(*pSession));
  pSession->pNext = cs->wsMain.pNext;
  cs->wsMain.pNext = pSession;
}

void chunkStoreDetachWsSession(ChunkStore *cs, CsWsSession *pSession){
  CsWsSession *w;
  if( pSession==&cs->wsMain ){
    CsWsSession *pNext = cs->wsMain.pNext;
    csFreeWsSession(&cs->wsMain);
    memset(&cs->wsMain, 0, sizeof(cs->wsMain));
    cs->wsMain.pNext = pNext;
    if( cs->pWs==pSession ) cs->pWs = 0;
    return;
  }
  for(w=&cs->wsMain; w; w=w->pNext){
    if( w->pNext==pSession ){
      w->pNext = pSession->pNext;
      break;
    }
  }
  if( cs->pWs==pSession ) cs->pWs = 0;
  pSession->pNext = 0;
  csFreeWsSession(pSession);
}

CsWsSession *chunkStoreUseWsSession(ChunkStore *cs, CsWsSession *pSession){
  CsWsSession *pPrior = cs->pWs;
  cs->pWs = pSession;
  return pPrior;
}

void chunkStoreClearWorkingSetReplacing(ChunkStore *cs){
  CsWsSession *w;
  for(w=&cs->wsMain; w; w=w->pNext) w->bWsReplacing = 0;
}

void chunkStoreNoteSelfPublishedWorkingSet(ChunkStore *cs){
  CsWsSession *w;
  if( !cs->wsMain.pNext && cs->refs.nBranches==1 ){
    const char *zSelf;
    w = &cs->wsMain;
    if( !w->bWsSelfWritten ) return;
    zSelf = csWsBranch(&w->wsSelfBranch);
    if( prollyHashCompare(&cs->refs.aBranches[0].workingSetHash,
                          &w->wsSelfWritten)==0
     && strcmp(cs->refs.aBranches[0].zName, zSelf)==0 ){
      if( !w->bWsSelfPublished || w->wsSelfPublishedBranch.bOom
       || strcmp(csWsBranch(&w->wsSelfPublishedBranch), zSelf)!=0 ){
        w->bWsSelfPublished = csSetWsBranch(&w->wsSelfPublishedBranch, zSelf);
      }
      memcpy(&w->wsSelfPublished, &w->wsSelfWritten, sizeof(ProllyHash));
    }
    return;
  }
  for(w=&cs->wsMain; w; w=w->pNext){
    int i;
    if( !w->bWsSelfWritten ) continue;
    i = findBranchIdx(cs, csWsBranch(&w->wsSelfBranch));
    if( i>=0 && prollyHashCompare(&cs->refs.aBranches[i].workingSetHash,
                                  &w->wsSelfWritten)==0 ){
      w->bWsSelfPublished = csSetWsBranch(&w->wsSelfPublishedBranch,
                                          csWsBranch(&w->wsSelfBranch));
      memcpy(&w->wsSelfPublished, &w->wsSelfWritten, sizeof(ProllyHash));
    }
  }
}

int chunkStoreWorkingSetSelfPublished(
  ChunkStore *cs,
  const char *zBranch,
  const ProllyHash *pHash
){
  CsWsSession *w;
  if( !zBranch ) return 0;
  for(w=&cs->wsMain; w; w=w->pNext){
    if( w->bWsSelfPublished
     && strcmp(csWsBranch(&w->wsSelfPublishedBranch), zBranch)==0
     && prollyHashCompare(&w->wsSelfPublished, pHash)==0 ){
      return 1;
    }
  }
  return 0;
}

/* pHash is what this unpublished batch replaced on zBranch after reading
** it: the session's basis has moved on to its own pending write. */
int chunkStoreWorkingSetReplacedByBatch(
  ChunkStore *cs,
  const char *zBranch,
  const ProllyHash *pHash
){
  CsWsSession *w;
  if( !zBranch ) return 0;
  for(w=&cs->wsMain; w; w=w->pNext){
    if( w->bWsReplacing && csWsTracks(w, zBranch)
     && prollyHashCompare(&w->wsReplaced, pHash)==0
     && prollyHashCompare(&w->wsReplaced, &w->wsReplacedBasis)==0 ){
      return 1;
    }
  }
  return 0;
}

/* The published working set, ignoring refs this connection changed but has
** not committed; ReadDisk returns those when the tail has not moved. */
int chunkStoreReadPublishedBranchWorkingSet(
  ChunkStore *cs,
  const char *zName,
  ProllyHash *pWorkingSet,
  int *pFound
){
  ChunkStore view;
  ProllyHash refsHash;
  int bHas = 0;
  int rc;

  *pFound = 0;
  memset(pWorkingSet, 0, sizeof(*pWorkingSet));
  if( cs->isMemory || cs->isBuffer || !cs->file.zFilename ){
    return chunkStoreReadDiskBranchWorkingSet(cs, zName, pWorkingSet, pFound);
  }
  if( !csReadDiskRefsHash(cs, &refsHash) ){
    return csOpenDiskBranchField(cs, zName, 1, pWorkingSet, pFound);
  }
  /* A peer's refs blob enters this handle's index when the handle reloads,
  ** which a lock taken under a pinned snapshot or inside another hold does
  ** not do. */
  rc = chunkStoreHas(cs, &refsHash, &bHas);
  if( rc!=SQLITE_OK ) return rc;
  if( !bHas ){
    return csOpenDiskBranchField(cs, zName, 1, pWorkingSet, pFound);
  }
  rc = csLoadBranchesViewByHash(cs, &refsHash, &view);
  if( rc==SQLITE_OK
   && chunkStoreGetBranchWorkingSet(&view, zName, pWorkingSet)==SQLITE_OK ){
    *pFound = 1;
  }
  csFreeRefsState(&view);
  return rc;
}

int chunkStoreAddBranch(ChunkStore *cs, const char *zName, const ProllyHash *pCommit){
  BranchRef ref;
  if( chunkStoreFindBranch(cs, zName, 0)==SQLITE_OK ) return SQLITE_ERROR;
  memset(&ref, 0, sizeof(ref));
  ref.zName = sqlite3_mprintf("%s", zName);
  if( !ref.zName ) return SQLITE_NOMEM;
  memcpy(&ref.commitHash, pCommit, sizeof(ProllyHash));
  if( csRefsAppend(cs, CS_REFS_BRANCH, &ref) ){
    sqlite3_free(ref.zName);
    return SQLITE_NOMEM;
  }
  return SQLITE_OK;
}

int chunkStoreUpdateBranch(ChunkStore *cs, const char *zName, const ProllyHash *pCommit){
  int i = findBranchIdx(cs, zName);
  if( i<0 ) return SQLITE_NOTFOUND;
  if( csRefsEdit(cs, CS_REFS_BRANCH, i) ) return SQLITE_NOMEM;
  memcpy(&cs->refs.aBranches[i].commitHash, pCommit, sizeof(ProllyHash));
  return SQLITE_OK;
}

static int findUpstreamIdx(ChunkStore *cs, const char *zName){
  return csFindNamedRef(cs->refs.aUpstreams, cs->refs.nUpstreams,
                        (int)sizeof(struct UpstreamRef), zName);
}

int chunkStoreFindUpstream(ChunkStore *cs, const char *zName,
                           const char **pzRemote, const char **pzBranch){
  int i = findUpstreamIdx(cs, zName);
  if( i<0 ) return SQLITE_NOTFOUND;
  if( pzRemote ) *pzRemote = cs->refs.aUpstreams[i].zRemote;
  if( pzBranch ) *pzBranch = cs->refs.aUpstreams[i].zBranch;
  return SQLITE_OK;
}

int chunkStoreDeleteUpstream(ChunkStore *cs, const char *zName){
  int i = findUpstreamIdx(cs, zName);
  if( i<0 ) return SQLITE_NOTFOUND;
  csRefsRemove(cs, CS_REFS_UPSTREAM, i, 0);
  return SQLITE_OK;
}

int chunkStoreSetUpstream(ChunkStore *cs, const char *zName,
                          const char *zRemote, const char *zBranch){
  UpstreamRef up;
  int rc;
  up.zName = sqlite3_mprintf("%s", zName);
  up.zRemote = sqlite3_mprintf("%s", zRemote);
  up.zBranch = sqlite3_mprintf("%s", zBranch);
  /* The room is found first so that the append after the delete cannot
  ** fail and leave the branch with no upstream. */
  if( !up.zName || !up.zRemote || !up.zBranch
   || csRefsReserve(cs, 2)
   || csRefArrayGrow((void**)&cs->refs.aUpstreams, cs->refs.nUpstreams,
                     (int)sizeof(struct UpstreamRef)) ){
    sqlite3_free(up.zName);
    sqlite3_free(up.zRemote);
    sqlite3_free(up.zBranch);
    return SQLITE_NOMEM;
  }
  chunkStoreDeleteUpstream(cs, zName);
  rc = csRefsAppend(cs, CS_REFS_UPSTREAM, &up);
  assert( rc==SQLITE_OK );
  return rc;
}

/* Every upstream that names zRemote goes with the remote. */
static void csDropUpstreamsOfRemote(ChunkStore *cs, const char *zRemote){
  int i = 0;
  while( i<cs->refs.nUpstreams ){
    if( strcmp(cs->refs.aUpstreams[i].zRemote, zRemote)==0 ){
      chunkStoreDeleteUpstream(cs, cs->refs.aUpstreams[i].zName);
    }else{
      i++;
    }
  }
}

int chunkStoreDeleteBranch(ChunkStore *cs, const char *zName){
  int i = findBranchIdx(cs, zName);
  if( i<0 ) return SQLITE_NOTFOUND;
  chunkStoreDeleteUpstream(cs, zName);
  csRefsRemove(cs, CS_REFS_BRANCH, i, 0);
  return SQLITE_OK;
}

static int failNextGetBranchWorkingSet = 0;

void doltliteTestFailNextGetBranchWorkingSet(void){
  failNextGetBranchWorkingSet = 1;
}

int chunkStoreGetBranchWorkingSet(ChunkStore *cs, const char *zBranch, ProllyHash *pHash){
  int i;
  if( failNextGetBranchWorkingSet ){
    failNextGetBranchWorkingSet = 0;
    return SQLITE_IOERR;
  }
  i = findBranchIdx(cs, zBranch);
  if( i<0 ){
    memset(pHash, 0, sizeof(ProllyHash));
    return SQLITE_NOTFOUND;
  }
  memcpy(pHash, &cs->refs.aBranches[i].workingSetHash, sizeof(ProllyHash));
  return SQLITE_OK;
}

static void csSetWsBasis(
  CsWsSession *w,
  const char *zBranch,
  const ProllyHash *pHash
){
  w->bWsBasis = csSetWsBranch(&w->wsBasisBranch, zBranch);
  memcpy(&w->wsBasis, pHash, sizeof(ProllyHash));
}

void chunkStoreSetWorkingSetBasis(
  ChunkStore *cs,
  const char *zBranch,
  const ProllyHash *pHash
){
  csSetWsBasis(csWsFor(cs, zBranch), zBranch, pHash);
}

int chunkStoreSetBranchWorkingSet(ChunkStore *cs, const char *zBranch, const ProllyHash *pHash){
  CsWsSession *pActive;
  CsWsSession *w;
  int i;
  int bChanged;
  if( !cs->wsMain.pNext && (!cs->pWs || cs->pWs==&cs->wsMain)
   && cs->refs.nBranches==1 ){
    BranchRef *pBr = &cs->refs.aBranches[0];
    w = &cs->wsMain;
    if( !zBranch || strcmp(pBr->zName, zBranch)!=0 ) return SQLITE_NOTFOUND;
    bChanged = prollyHashCompare(&pBr->workingSetHash, pHash)!=0;
    if( bChanged && csRefsEdit(cs, CS_REFS_BRANCH, 0) ) return SQLITE_NOMEM;
    if( w->bWsBasis && strcmp(csWsBranch(&w->wsBasisBranch), zBranch)==0 ){
      if( bChanged && !w->bWsReplacing ){
        w->bWsReplacing = 1;
        w->wsReplaced = pBr->workingSetHash;
        w->wsReplacedBasis = w->wsBasis;
      }
      memcpy(&pBr->workingSetHash, pHash, sizeof(ProllyHash));
      memcpy(&w->wsBasis, pHash, sizeof(ProllyHash));
    }else{
      memcpy(&pBr->workingSetHash, pHash, sizeof(ProllyHash));
      if( !w->bWsBasis ) csSetWsBasis(w, zBranch, pHash);
    }
    if( !bChanged ) return SQLITE_OK;
    if( !w->bWsSelfWritten || w->wsSelfBranch.bOom
     || strcmp(csWsBranch(&w->wsSelfBranch), zBranch)!=0 ){
      w->bWsSelfWritten = csSetWsBranch(&w->wsSelfBranch, zBranch);
    }
    memcpy(&w->wsSelfWritten, pHash, sizeof(ProllyHash));
    return SQLITE_OK;
  }
  pActive = csWsFor(cs, zBranch);
  i = findBranchIdx(cs, zBranch);
  if( i<0 ) return SQLITE_NOTFOUND;
  bChanged = prollyHashCompare(&cs->refs.aBranches[i].workingSetHash, pHash)!=0;
  if( bChanged && csRefsEdit(cs, CS_REFS_BRANCH, i) ) return SQLITE_NOMEM;
  for(w=&cs->wsMain; bChanged && w; w=w->pNext){
    if( !w->bWsReplacing && csWsTracks(w, zBranch) ){
      w->bWsReplacing = 1;
      w->wsReplaced = cs->refs.aBranches[i].workingSetHash;
      w->wsReplacedBasis = w->wsBasis;
    }
  }
  memcpy(&cs->refs.aBranches[i].workingSetHash, pHash, sizeof(ProllyHash));
  /* A basis tracks its session's branch; writing another branch's working
  ** set must not retarget it, or a peer's write to that branch goes
  ** unnoticed. */
  if( !pActive->bWsBasis ) csSetWsBasis(pActive, zBranch, pHash);
  for(w=&cs->wsMain; w; w=w->pNext){
    if( csWsTracks(w, zBranch) ) csSetWsBasis(w, zBranch, pHash);
  }
  /* Rewriting the hash already there, as a statement over a reloaded peer
  ** working set does, is not a write of ours. */
  if( !bChanged ) return SQLITE_OK;
  pActive->bWsSelfWritten = csSetWsBranch(&pActive->wsSelfBranch, zBranch);
  memcpy(&pActive->wsSelfWritten, pHash, sizeof(ProllyHash));
  return SQLITE_OK;
}

void chunkStoreAdoptWorkingSetBasis(ChunkStore *cs, const char *zBranch){
  CsWsSession *w = csWsFor(cs, zBranch);
  int i = findBranchIdx(cs, zBranch);
  if( i<0 ){
    w->bWsBasis = 0;
    w->wsBasisBranch.bOom = 0;
    return;
  }
  csSetWsBasis(w, zBranch, &cs->refs.aBranches[i].workingSetHash);
}

void chunkStoreFollowWorkingSetBasis(ChunkStore *cs, const char *zBranch){
  if( csWsTracks(csWsFor(cs, zBranch), zBranch) ) return;
  chunkStoreAdoptWorkingSetBasis(cs, zBranch);
}

void chunkStoreReadoptWorkingSetBasis(ChunkStore *cs){
  CsWsSession *w;
  for(w=&cs->wsMain; w; w=w->pNext){
    int i;
    if( !w->bWsBasis ) continue;
    i = findBranchIdx(cs, csWsBranch(&w->wsBasisBranch));
    if( i<0 ){
      w->bWsBasis = 0;
      continue;
    }
    memcpy(&w->wsBasis, &cs->refs.aBranches[i].workingSetHash,
           sizeof(ProllyHash));
  }
}

void chunkStorePeekWorkingSetBasis(ChunkStore *cs, const char *zBranch,
                                   ProllyHash *pHash){
  CsWsSession *w = csWsFor(cs, zBranch);
  if( zBranch && csWsTracks(w, zBranch) ){
    memcpy(pHash, &w->wsBasis, sizeof(ProllyHash));
    return;
  }
  if( !zBranch
   || chunkStoreGetBranchWorkingSet(cs, zBranch, pHash)!=SQLITE_OK ){
    memset(pHash, 0, sizeof(ProllyHash));
  }
}

int chunkStoreWorkingSetMovedFromBasis(ChunkStore *cs, const char *zBranch){
  CsWsSession *w = csWsFor(cs, zBranch);
  int i;
  /* A basis we could not record must not read as unmoved. */
  if( zBranch && !w->bWsBasis && w->wsBasisBranch.bOom ) return 1;
  if( !zBranch || !csWsTracks(w, zBranch) ) return 0;
  i = findBranchIdx(cs, zBranch);
  if( i<0 ) return 0;
  return prollyHashCompare(&cs->refs.aBranches[i].workingSetHash,
                           &w->wsBasis)!=0;
}

/* Under the commit lock, before publishing. The batch may replace a
** session branch's working set only if what it replaces is the one the
** session read, or one this connection published itself. */
int csCheckWorkingSetReplace(ChunkStore *cs){
  CsWsSession *w;
  for(w=&cs->wsMain; w; w=w->pNext){
    if( !w->bWsReplacing ) continue;
    if( prollyHashCompare(&w->wsReplaced, &w->wsReplacedBasis)==0 ) continue;
    if( chunkStoreWorkingSetSelfPublished(cs, csWsBranch(&w->wsBasisBranch),
                                          &w->wsReplaced) ){
      continue;
    }
    return SQLITE_BUSY_SNAPSHOT;
  }
  return SQLITE_OK;
}

int chunkStoreFindTag(ChunkStore *cs, const char *zName, ProllyHash *pCommit){
  int i = findTagIdx(cs, zName);
  if( i<0 ) return SQLITE_NOTFOUND;
  if( pCommit ) memcpy(pCommit, &cs->refs.aTags[i].commitHash, sizeof(ProllyHash));
  return SQLITE_OK;
}

int chunkStoreAddTagFull(
  ChunkStore *cs,
  const char *zName,
  const ProllyHash *pCommit,
  const char *zTagger,
  const char *zEmail,
  i64 timestamp,
  const char *zMessage
){
  struct TagRef ref;
  struct TagRef *t = &ref;
  if( chunkStoreFindTag(cs, zName, 0)==SQLITE_OK ) return SQLITE_ERROR;
  memset(&ref, 0, sizeof(ref));
  t->zName = sqlite3_mprintf("%s", zName);
  if( !t->zName ) return SQLITE_NOMEM;
  memcpy(&t->commitHash, pCommit, sizeof(ProllyHash));
  t->zTagger  = sqlite3_mprintf("%s", zTagger  ? zTagger  : "");
  t->zEmail   = sqlite3_mprintf("%s", zEmail   ? zEmail   : "");
  t->zMessage = sqlite3_mprintf("%s", zMessage ? zMessage : "");
  t->timestamp = timestamp;
  if( !t->zTagger || !t->zEmail || !t->zMessage
   || csRefsAppend(cs, CS_REFS_TAG, t) ){
    sqlite3_free(t->zName);
    sqlite3_free(t->zTagger);
    sqlite3_free(t->zEmail);
    sqlite3_free(t->zMessage);
    return SQLITE_NOMEM;
  }
  return SQLITE_OK;
}

int chunkStoreDeleteTag(ChunkStore *cs, const char *zName){
  int i = findTagIdx(cs, zName);
  if( i<0 ) return SQLITE_NOTFOUND;
  csRefsRemove(cs, CS_REFS_TAG, i, 0);
  return SQLITE_OK;
}

int chunkStoreFindRemote(ChunkStore *cs, const char *zName, const char **pzUrl){
  int i = findRemoteIdx(cs, zName);
  if( i<0 ) return SQLITE_NOTFOUND;
  if( pzUrl ) *pzUrl = cs->refs.aRemotes[i].zUrl;
  return SQLITE_OK;
}

int chunkStoreAddRemote(ChunkStore *cs, const char *zName, const char *zUrl){
  RemoteRef ref;
  if( chunkStoreFindRemote(cs, zName, 0)==SQLITE_OK ) return SQLITE_ERROR;
  ref.zName = sqlite3_mprintf("%s", zName);
  ref.zUrl = sqlite3_mprintf("%s", zUrl);
  if( !ref.zName || !ref.zUrl || csRefsAppend(cs, CS_REFS_REMOTE, &ref) ){
    sqlite3_free(ref.zName);
    sqlite3_free(ref.zUrl);
    return SQLITE_NOMEM;
  }
  return SQLITE_OK;
}

int chunkStoreDeleteRemote(ChunkStore *cs, const char *zName){
  int i = findRemoteIdx(cs, zName);
  int j;
  if( i<0 ) return SQLITE_NOTFOUND;
  csDropUpstreamsOfRemote(cs, zName);
  csRefsRemove(cs, CS_REFS_REMOTE, i, 0);

  for(j=cs->refs.nTracking-1; j>=0; j--){
    if( strcmp(cs->refs.aTracking[j].zRemote, zName)==0 ){
      csRefsRemove(cs, CS_REFS_TRACKING, j, 0);
    }
  }
  return SQLITE_OK;
}

int chunkStoreFindTracking(ChunkStore *cs, const char *zRemote,
                           const char *zBranch, ProllyHash *pCommit){
  int i = findTrackingIdx(cs, zRemote, zBranch);
  if( i>=0 ){
    if( pCommit ) memcpy(pCommit, &cs->refs.aTracking[i].commitHash, sizeof(ProllyHash));
    return SQLITE_OK;
  }
  return SQLITE_NOTFOUND;
}

int chunkStoreDeleteTracking(ChunkStore *cs, const char *zRemote,
                              const char *zBranch){
  int i = findTrackingIdx(cs, zRemote, zBranch);
  if( i<0 ) return SQLITE_NOTFOUND;
  csRefsRemove(cs, CS_REFS_TRACKING, i, 0);
  return SQLITE_OK;
}

int chunkStoreUpdateTracking(ChunkStore *cs, const char *zRemote,
                             const char *zBranch, const ProllyHash *pCommit){
  int i = findTrackingIdx(cs, zRemote, zBranch);
  if( i>=0 ){
    if( csRefsEdit(cs, CS_REFS_TRACKING, i) ) return SQLITE_NOMEM;
    memcpy(&cs->refs.aTracking[i].commitHash, pCommit, sizeof(ProllyHash));
    return SQLITE_OK;
  }

  {
    TrackingBranch ref;
    memset(&ref, 0, sizeof(ref));
    ref.zRemote = sqlite3_mprintf("%s", zRemote);
    ref.zBranch = sqlite3_mprintf("%s", zBranch);
    memcpy(&ref.commitHash, pCommit, sizeof(ProllyHash));
    if( !ref.zRemote || !ref.zBranch
     || csRefsAppend(cs, CS_REFS_TRACKING, &ref) ){
      sqlite3_free(ref.zRemote);
      sqlite3_free(ref.zBranch);
      return SQLITE_NOMEM;
    }
  }
  return SQLITE_OK;
}

/* dolt_default_branch records itself as a trailing 0 on the default name
** and on that branch's name. A v7 reader still matches the two strings and
** stops at the first 0. */
static int refsExplicitNamePad(const ChunkStore *cs, const char *zName){
  const char *zDef = cs->refs.zDefaultBranch ? cs->refs.zDefaultBranch : "main";
  if( !cs->refs.bDefaultExplicit || !zName ) return 0;
  return strcmp(zName, zDef)==0;
}

static int refsAddSize(int *pSz, int inc){
  if( *pSz > INT_MAX - inc ) return SQLITE_TOOBIG;
  *pSz += inc;
  return SQLITE_OK;
}

static u8 *refsWriteLenStr(u8 *p, const char *z, int nPad){
  int n = z ? (int)strlen(z) : 0;
  CS_WRITE_U32(p, n + nPad); p += 4;
  if( n ){
    memcpy(p, z, n);
    p += n;
  }
  if( nPad ) *p++ = 0;
  return p;
}

static int csSerializeRefsBlob(ChunkStore *cs, u8 **ppOut, int *pnOut){
  const char *def = cs->refs.zDefaultBranch ? cs->refs.zDefaultBranch : "main";
  int defLen = (int)strlen(def);
  int defPad = cs->refs.bDefaultExplicit ? 1 : 0;
  int sz = 1 + 4 + defLen + defPad + 4*5;
  int i;
  u8 *buf, *bufCur;

  *ppOut = 0;
  *pnOut = 0;

  for(i=0; i<cs->refs.nBranches; i++){
    int inc = 4 + (int)strlen(cs->refs.aBranches[i].zName)
            + refsExplicitNamePad(cs, cs->refs.aBranches[i].zName)
            + PROLLY_HASH_SIZE*2;
    if( refsAddSize(&sz, inc) ) return SQLITE_TOOBIG;
  }
  for(i=0; i<cs->refs.nTags; i++){
    const TagRef *t = &cs->refs.aTags[i];
    int inc = 4 + (int)strlen(t->zName) + PROLLY_HASH_SIZE
            + 4 + (t->zTagger  ? (int)strlen(t->zTagger)  : 0)
            + 4 + (t->zEmail   ? (int)strlen(t->zEmail)   : 0)
            + 8
            + 4 + (t->zMessage ? (int)strlen(t->zMessage) : 0);
    if( refsAddSize(&sz, inc) ) return SQLITE_TOOBIG;
  }
  for(i=0; i<cs->refs.nRemotes; i++){
    int inc = 4 + (int)strlen(cs->refs.aRemotes[i].zName)
            + 4 + (int)strlen(cs->refs.aRemotes[i].zUrl);
    if( refsAddSize(&sz, inc) ) return SQLITE_TOOBIG;
  }
  for(i=0; i<cs->refs.nTracking; i++){
    int inc = 4 + (int)strlen(cs->refs.aTracking[i].zRemote)
            + 4 + (int)strlen(cs->refs.aTracking[i].zBranch)
            + PROLLY_HASH_SIZE;
    if( refsAddSize(&sz, inc) ) return SQLITE_TOOBIG;
  }
  if( refsAddSize(&sz, 4) ) return SQLITE_TOOBIG;
  for(i=0; i<cs->refs.nUpstreams; i++){
    int inc = 12 + (int)strlen(cs->refs.aUpstreams[i].zName)
            + (int)strlen(cs->refs.aUpstreams[i].zRemote)
            + (int)strlen(cs->refs.aUpstreams[i].zBranch);
    if( refsAddSize(&sz, inc) ) return SQLITE_TOOBIG;
  }
  for(i=0; i<cs->refs.nSequences; i++){
    int nameLen = cs->refs.aSequences[i].zTableName
                ? (int)strlen(cs->refs.aSequences[i].zTableName) : 0;
    if( refsAddSize(&sz, 4 + nameLen + 8) ) return SQLITE_TOOBIG;
  }
  buf = sqlite3_malloc(sz);
  if( !buf ) return SQLITE_NOMEM;
  bufCur = buf;
  *bufCur++ = CS_REFS_FORMAT;
  bufCur = refsWriteLenStr(bufCur, def, defPad);
  CS_WRITE_U32(bufCur, cs->refs.nBranches); bufCur += 4;
  for(i=0; i<cs->refs.nBranches; i++){
    const BranchRef *b = &cs->refs.aBranches[i];
    bufCur = refsWriteLenStr(bufCur, b->zName, refsExplicitNamePad(cs, b->zName));
    memcpy(bufCur, b->commitHash.data, PROLLY_HASH_SIZE); bufCur += PROLLY_HASH_SIZE;
    memcpy(bufCur, b->workingSetHash.data, PROLLY_HASH_SIZE); bufCur += PROLLY_HASH_SIZE;
  }
  CS_WRITE_U32(bufCur, cs->refs.nTags); bufCur += 4;
  for(i=0; i<cs->refs.nTags; i++){
    const TagRef *t = &cs->refs.aTags[i];
    bufCur = refsWriteLenStr(bufCur, t->zName, 0);
    memcpy(bufCur, t->commitHash.data, PROLLY_HASH_SIZE); bufCur += PROLLY_HASH_SIZE;
    bufCur = refsWriteLenStr(bufCur, t->zTagger, 0);
    bufCur = refsWriteLenStr(bufCur, t->zEmail, 0);
    CS_WRITE_I64(bufCur, t->timestamp); bufCur += 8;
    bufCur = refsWriteLenStr(bufCur, t->zMessage, 0);
  }
  CS_WRITE_U32(bufCur, cs->refs.nRemotes); bufCur += 4;
  for(i=0; i<cs->refs.nRemotes; i++){
    bufCur = refsWriteLenStr(bufCur, cs->refs.aRemotes[i].zName, 0);
    bufCur = refsWriteLenStr(bufCur, cs->refs.aRemotes[i].zUrl, 0);
  }
  CS_WRITE_U32(bufCur, cs->refs.nTracking); bufCur += 4;
  for(i=0; i<cs->refs.nTracking; i++){
    const TrackingBranch *tk = &cs->refs.aTracking[i];
    bufCur = refsWriteLenStr(bufCur, tk->zRemote, 0);
    bufCur = refsWriteLenStr(bufCur, tk->zBranch, 0);
    memcpy(bufCur, tk->commitHash.data, PROLLY_HASH_SIZE); bufCur += PROLLY_HASH_SIZE;
  }
  CS_WRITE_U32(bufCur, cs->refs.nSequences); bufCur += 4;
  for(i=0; i<cs->refs.nSequences; i++){
    bufCur = refsWriteLenStr(bufCur, cs->refs.aSequences[i].zTableName, 0);
    CS_WRITE_I64(bufCur, cs->refs.aSequences[i].iSeq); bufCur += 8;
  }
  CS_WRITE_U32(bufCur,cs->refs.nUpstreams); bufCur+=4;
  for(i=0; i<cs->refs.nUpstreams; i++){
    const char *az[3];
    int j;
    az[0] = cs->refs.aUpstreams[i].zName;
    az[1] = cs->refs.aUpstreams[i].zRemote;
    az[2] = cs->refs.aUpstreams[i].zBranch;
    for(j=0; j<3; j++){
      int n = (int)strlen(az[j]);
      CS_WRITE_U32(bufCur,n); bufCur+=4;
      memcpy(bufCur, az[j], n); bufCur+=n;
    }
  }
  assert( bufCur==buf+sz );
  *ppOut = buf;
  *pnOut = sz;
  return SQLITE_OK;
}

/* The bytes the refs record holds for one entry: entry idx of group g, or,
** with idx<0, an entry of that group named by pKey and otherwise empty. */
static int refsItemBytes(
  ChunkStore *cs, int g, int idx, const CsRefsKey *pKey, u8 **ppOut, int *pnOut
){
  static const TagRef noTag = {0, {{0}}, 0, 0, 0, 0};
  const char *az[4] = {0, 0, 0, 0};
  const ProllyHash *aHash[2] = {0, 0};
  ProllyHash zero;
  i64 iNum = 0;
  int nStr = 1, nHash = 0, bNum = 0, iHashAt = 1, iNumAt = 99;
  int nPad = 0;
  i64 sz = 0;
  int k;
  u8 *buf, *p;

  memset(&zero, 0, sizeof(zero));
  switch( g ){
    case CS_REFS_DEFAULT:
      az[0] = cs->refs.zDefaultBranch ? cs->refs.zDefaultBranch : "main";
      nPad = cs->refs.bDefaultExplicit ? 1 : 0;
      break;
    case CS_REFS_BRANCH: {
      const BranchRef *b = idx>=0 ? &cs->refs.aBranches[idx] : 0;
      az[0] = b ? b->zName : pKey->z;
      nPad = b ? refsExplicitNamePad(cs, b->zName) : 0;
      aHash[0] = b ? &b->commitHash : &zero;
      aHash[1] = b ? &b->workingSetHash : &zero;
      nHash = 2;
      break;
    }
    case CS_REFS_TAG: {
      const TagRef *t = idx>=0 ? &cs->refs.aTags[idx] : &noTag;
      az[0] = idx>=0 ? t->zName : pKey->z;
      az[1] = t->zTagger;
      az[2] = t->zEmail;
      az[3] = t->zMessage;
      aHash[0] = idx>=0 ? &t->commitHash : &zero;
      nStr = 4;
      nHash = 1;
      bNum = 1;
      iNum = t->timestamp;
      iNumAt = 3;
      break;
    }
    case CS_REFS_REMOTE:
      az[0] = idx>=0 ? cs->refs.aRemotes[idx].zName : pKey->z;
      az[1] = idx>=0 ? cs->refs.aRemotes[idx].zUrl : 0;
      nStr = 2;
      break;
    case CS_REFS_TRACKING:
      az[0] = idx>=0 ? cs->refs.aTracking[idx].zRemote : pKey->z;
      az[1] = idx>=0 ? cs->refs.aTracking[idx].zBranch : pKey->z2;
      aHash[0] = idx>=0 ? &cs->refs.aTracking[idx].commitHash : &zero;
      nStr = 2;
      nHash = 1;
      iHashAt = 2;
      break;
    case CS_REFS_SEQUENCE:
      az[0] = idx>=0 ? cs->refs.aSequences[idx].zTableName : pKey->z;
      bNum = 1;
      iNum = idx>=0 ? cs->refs.aSequences[idx].iSeq : 0;
      iNumAt = 1;
      break;
    default:
      az[0] = idx>=0 ? cs->refs.aUpstreams[idx].zName : pKey->z;
      az[1] = idx>=0 ? cs->refs.aUpstreams[idx].zRemote : 0;
      az[2] = idx>=0 ? cs->refs.aUpstreams[idx].zBranch : 0;
      nStr = 3;
      break;
  }
  for(k=0; k<nStr; k++) sz += 4 + (az[k] ? (i64)strlen(az[k]) : 0);
  sz += nPad + (i64)nHash*PROLLY_HASH_SIZE + (bNum ? 8 : 0);
  if( sz>INT_MAX ) return SQLITE_TOOBIG;
  buf = sqlite3_malloc64((sqlite3_uint64)sz);
  if( !buf ) return SQLITE_NOMEM;
  p = buf;
  for(k=0; k<=nStr; k++){
    if( k==iHashAt ){
      int h;
      for(h=0; h<nHash; h++){
        memcpy(p, aHash[h]->data, PROLLY_HASH_SIZE);
        p += PROLLY_HASH_SIZE;
      }
    }
    if( k==iNumAt ){
      CS_WRITE_I64(p, iNum);
      p += 8;
    }
    if( k<nStr ) p = refsWriteLenStr(p, az[k], k==0 ? nPad : 0);
  }
  assert( p==buf+sz );
  *ppOut = buf;
  *pnOut = (int)sz;
  return SQLITE_OK;
}

static int refsFindKey(ChunkStore *cs, const CsRefsKey *pKey){
  switch( pKey->group ){
    case CS_REFS_DEFAULT: return 0;
    case CS_REFS_BRANCH: return findBranchIdx(cs, pKey->z);
    case CS_REFS_TAG: return findTagIdx(cs, pKey->z);
    case CS_REFS_REMOTE: return findRemoteIdx(cs, pKey->z);
    case CS_REFS_TRACKING: return findTrackingIdx(cs, pKey->z, pKey->z2);
    case CS_REFS_SEQUENCE:
      return csFindNamedRef(cs->refs.aSequences, cs->refs.nSequences,
                            (int)sizeof(SequenceRef), pKey->z);
    default:
      return csFindNamedRef(cs->refs.aUpstreams, cs->refs.nUpstreams,
                            (int)sizeof(UpstreamRef), pKey->z);
  }
}

/* Stores the refs by editing the map they were last known to equal.
** *pbDone stays 0 when that map is not known or is gone. */
static int refsSerializeChanged(ChunkStore *cs, ProllyHash *pOut, int *pbDone){
  const ProllyHash *pAnchor = 0;
  const CsRefsKey *aKey = 0;
  int nKey = 0, has = 0, i, rc;
  u8 **apItem;
  int *anItem;
  u32 *aIdx;
  u8 *aGroup, *aDelete;

  *pbDone = 0;
  if( !csRefsChanged(cs, &pAnchor, &aKey, &nKey) ) return SQLITE_OK;
  if( prollyHashIsEmpty(pAnchor)
   || chunkStoreHas(cs, pAnchor, &has)!=SQLITE_OK || !has ){
    return SQLITE_OK;
  }
  if( nKey==0 ){
    *pOut = *pAnchor;
    *pbDone = 1;
    return SQLITE_OK;
  }
  apItem = sqlite3_malloc64((sqlite3_uint64)nKey*(sizeof(u8*)+sizeof(int)
                                                  +sizeof(u32)+2));
  if( !apItem ) return SQLITE_NOMEM;
  memset(apItem, 0, (size_t)nKey*sizeof(u8*));
  anItem = (int*)&apItem[nKey];
  aIdx = (u32*)&anItem[nKey];
  aGroup = (u8*)&aIdx[nKey];
  aDelete = &aGroup[nKey];
  rc = SQLITE_OK;
  for(i=0; i<nKey && rc==SQLITE_OK; i++){
    int idx = refsFindKey(cs, &aKey[i]);
    aGroup[i] = aKey[i].group;
    aDelete[i] = idx<0;
    aIdx[i] = idx<0 ? 0 : (u32)idx;
    rc = refsItemBytes(cs, aKey[i].group, idx, &aKey[i], &apItem[i],
                       &anItem[i]);
  }
  if( rc==SQLITE_OK ){
    rc = chunkStoreEditRefsMap(cs, pAnchor, (const u8*const*)apItem, anItem,
                               aGroup, aIdx, aDelete, nKey, pOut);
  }
  for(i=0; i<nKey; i++) sqlite3_free(apItem[i]);
  sqlite3_free(apItem);
#ifdef DOLTLITE_PROLLY_CHECK
  if( rc==SQLITE_OK ){
    u8 *pAll = 0;
    int nAll = 0;
    ProllyHash whole;
    rc = csSerializeRefsBlob(cs, &pAll, &nAll);
    if( rc==SQLITE_OK ) rc = chunkStorePutRefsBlob(cs, pAll, nAll, &whole);
    sqlite3_free(pAll);
    if( rc==SQLITE_OK && prollyHashCompare(&whole, pOut)!=0 ){
      rc = SQLITE_CORRUPT;
    }
  }
#endif
  if( rc==SQLITE_OK ) *pbDone = 1;
  return rc;
}

static int refsSerializeWhole(ChunkStore *cs);

int chunkStoreSerializeRefs(ChunkStore *cs){
  ProllyHash refsHash;
  int bDone = 0;
  int rc = refsSerializeChanged(cs, &refsHash, &bDone);
  if( rc==SQLITE_OK && !bDone ){
    rc = refsSerializeWhole(cs);
    if( rc==SQLITE_OK ) refsHash = cs->refs.refsHash;
  }
  if( rc==SQLITE_OK ){
    memcpy(&cs->refs.refsHash, &refsHash, sizeof(ProllyHash));
    csRefsSetAnchor(cs, &refsHash);
  }
  return rc;
}

static int refsSerializeWhole(ChunkStore *cs){
  int rc;
  u8 *buf = 0;
  int sz = 0;
  ProllyHash refsHash;
  if( cs->refs.nBranches==1
   && cs->refs.nTags==0
   && cs->refs.nRemotes==0
   && cs->refs.nTracking==0
   && cs->refs.nSequences==0
   && cs->refs.nUpstreams==0
   && !cs->refs.bDefaultExplicit
   && (!cs->refs.zDefaultBranch || strcmp(cs->refs.zDefaultBranch, "main")==0)
   && strcmp(cs->refs.aBranches[0].zName, "main")==0 ){
    u8 aBuf[81];
    u8 *p = aBuf;
    *p++ = CS_REFS_FORMAT;
    CS_WRITE_U32(p,4); p+=4;
    memcpy(p, "main", 4); p+=4;
    CS_WRITE_U32(p,1); p+=4;
    CS_WRITE_U32(p,4); p+=4;
    memcpy(p, "main", 4); p+=4;
    memcpy(p, cs->refs.aBranches[0].commitHash.data, PROLLY_HASH_SIZE);
    p += PROLLY_HASH_SIZE;
    memcpy(p, cs->refs.aBranches[0].workingSetHash.data, PROLLY_HASH_SIZE);
    p += PROLLY_HASH_SIZE;
    CS_WRITE_U32(p,0); p+=4;
    CS_WRITE_U32(p,0); p+=4;
    CS_WRITE_U32(p,0); p+=4;
    CS_WRITE_U32(p,0); p+=4;
    CS_WRITE_U32(p,0); p+=4;
    assert( p==aBuf+sizeof(aBuf) );
    rc = chunkStorePutRefsBlob(cs, aBuf, (int)sizeof(aBuf), &refsHash);
    if( rc==SQLITE_OK ) memcpy(&cs->refs.refsHash, &refsHash, sizeof(ProllyHash));
    return rc;
  }

  rc = csSerializeRefsBlob(cs, &buf, &sz);
  if( rc!=SQLITE_OK ) return rc;
  rc = chunkStorePutRefsBlob(cs, buf, sz, &refsHash);
  sqlite3_free(buf);
  if( rc==SQLITE_OK ) memcpy(&cs->refs.refsHash, &refsHash, sizeof(ProllyHash));
  return rc;
}

int chunkStoreLoadRefsFromBlob(ChunkStore *cs, const u8 *data, int nData){
  return csReplaceRefsStateFromBlob(cs, data, nData, 1);
}

int chunkStoreInstallRefsBlob(ChunkStore *cs, const u8 *data, int nData){
  ChunkStore refsView;
  ProllyHash refsHash;
  int rc;

  if( !data || nData<=0 ) return SQLITE_ERROR;
  rc = csDeserializeRefsIntoTemp(&refsView, data, nData);
  if( rc!=SQLITE_OK ){
    csFreeRefsState(&refsView);
    return rc;
  }

  rc = chunkStorePutRefsBlob(cs, data, nData, &refsHash);
  if( rc!=SQLITE_OK ){
    csFreeRefsState(&refsView);
    return rc;
  }

  csFreeRefsState(cs);
  csAdoptRefsState(cs, &refsView);
  refsTableSetHash(&cs->refs, &refsHash);
  cs->bRefsStale = 0;
  return SQLITE_OK;
}

int chunkStoreSerializeRefsToBlob(ChunkStore *cs, u8 **ppOut, int *pnOut){
  return csSerializeRefsBlob(cs, ppOut, pnOut);
}

#endif
