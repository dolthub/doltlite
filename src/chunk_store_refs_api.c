#ifdef DOLTLITE_PROLLY

#include "chunk_store_int.h"
#include "prolly_hash.h"
#include <string.h>
#include <stdio.h>
#include <stdlib.h>

int chunkStoreSetDefaultBranch(ChunkStore *cs, const char *zName){
  char *zCopy = sqlite3_mprintf("%s", zName);
  if( !zCopy ) return SQLITE_NOMEM;
  sqlite3_free(cs->refs.zDefaultBranch);
  cs->refs.zDefaultBranch = zCopy;
  return SQLITE_OK;
}

static int findBranchIdx(ChunkStore *cs, const char *zName){
  return csFindNamedRef(cs->refs.aBranches, cs->refs.nBranches,
                        (int)sizeof(struct BranchRef), zName);
}

static int findTagIdx(ChunkStore *cs, const char *zName){
  return csFindNamedRef(cs->refs.aTags, cs->refs.nTags,
                        (int)sizeof(struct TagRef), zName);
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
  int hashState;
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
  hashState = csManifestHashState(aRoot+1,
                                  contentEnd - (i64)sizeof(aRoot));
  if( hashState==CS_MANIFEST_HASH_BAD ){
    hashState = csManifestHashStateOffsetless(aRoot+1);
  }
  return aRoot[0]==CS_WAL_TAG_ROOT
      && hashState==CS_MANIFEST_HASH_OK
      && csValidateWalRootManifest(
           cs, aRoot+1, contentEnd-(i64)sizeof(aRoot))==SQLITE_OK
      && memcmp(aRoot + 1 + CS_MANIFEST_REFS_HASH_OFF,
                cs->refs.refsHash.data, PROLLY_HASH_SIZE)==0;
}

/* A peer's records followed by a zero tail: walk the record headers from
** the logical end to find where its content stops. */
static int csSkipZeroTail(ChunkStore *cs, i64 *pSize){
  i64 iPos = cs->file.iFileSize;
  i64 iEnd = *pSize;
  int sectorSize = csClampedSectorSize(cs->file.pFile);
  int bSkipped = 0;
  u8 a[1 + CHUNK_MANIFEST_SIZE];
  if( cs->wal.iWalOffset<=0 || iPos<=0 || iPos>=iEnd ) return SQLITE_OK;
  if( sqlite3OsRead(cs->file.pFile, a, 1, iEnd-1)!=SQLITE_OK ) return SQLITE_IOERR;
  if( a[0] ) return SQLITE_OK;
  while( iPos<iEnd ){
    int n = (int)MIN(iEnd - iPos, (i64)sizeof(a));
    i64 iNext;
    int rc = sqlite3OsRead(cs->file.pFile, a, n, iPos);
    if( rc==SQLITE_IOERR_SHORT_READ ) break;
    if( rc!=SQLITE_OK ) return rc;
    if( a[0]==CS_WAL_TAG_CHUNK && n>=CS_WAL_CHUNK_HDR_SIZE ){
      iNext = iPos + CS_WAL_CHUNK_HDR_SIZE
            + (i64)CS_READ_U32(a + CS_WAL_CHUNK_LEN_OFF);
    }else if( a[0]==CS_WAL_TAG_ROOT && n==(int)sizeof(a) ){
      int hashState = csManifestHashState(a + 1, iPos);
      if( hashState==CS_MANIFEST_HASH_BAD ){
        hashState = csManifestHashStateOffsetless(a + 1);
      }
      if( CS_READ_U32(a + 1)!=CHUNK_STORE_MAGIC
       || hashState!=CS_MANIFEST_HASH_OK
       || csValidateWalRootManifest(cs, a + 1, iPos)!=SQLITE_OK ){
        break;
      }
      iNext = iPos + (i64)sizeof(a);
      *pSize = iNext;
      if( CS_READ_I64(a + 1 + CS_MANIFEST_NEXT_OFF_OFF)>iNext ){
        iNext = CS_READ_I64(a + 1 + CS_MANIFEST_NEXT_OFF_OFF);
      }
      bSkipped = 0;
    }else if( a[0]==0 && sectorSize>1 && !bSkipped
           && (iPos % sectorSize)!=0 ){
      iNext = iPos + (sectorSize - (iPos % sectorSize));
      bSkipped = 1;
    }else{
      break;
    }
    if( iNext<=iPos ) break;
    iPos = iNext;
  }
  return SQLITE_OK;
}

/* Fresh refs hash from the sealed tail. committedRefsHash is a proxy
** (pre-merge restore can disagree). 0 means cannot prove disk unmoved. */
int csReadDiskRefsHash(ChunkStore *cs, ProllyHash *pOut){
  i64 physSize = 0;
  u8 aRoot[1 + CHUNK_MANIFEST_SIZE];
  int bMoved = 0;
  int rcMoved;
  int hashState;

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
  if( aRoot[0]!=CS_WAL_TAG_ROOT ) return 0;
  hashState = csManifestHashState(aRoot+1, physSize-(i64)sizeof(aRoot));
  if( hashState==CS_MANIFEST_HASH_BAD ){
    hashState = csManifestHashStateOffsetless(aRoot+1);
  }
  if( hashState!=CS_MANIFEST_HASH_OK
   || csValidateWalRootManifest(
        cs, aRoot+1, physSize-(i64)sizeof(aRoot))!=SQLITE_OK ){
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
  u8 *data = 0;
  int nData = 0;
  int rc = chunkStoreGet(cs, &cs->deferredRefsHash, &data, &nData);
  if( rc!=SQLITE_OK ) return rc;
  memset(&view, 0, sizeof(view));
  rc = csDeserializeRefsIntoTemp(&view, data, nData);
  sqlite3_free(data);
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
  u8 *data = 0;
  int nData = 0;
  int i, rc;
  *pnMasked = 0;
  if( n<=0 || prollyHashIsEmpty(&cs->refs.committedRefsHash) ) return SQLITE_OK;
  rc = chunkStoreGet(cs, &cs->refs.committedRefsHash, &data, &nData);
  if( rc!=SQLITE_OK ) return rc;
  memset(&view, 0, sizeof(view));
  rc = csDeserializeRefsIntoTemp(&view, data, nData);
  sqlite3_free(data);
  for(i=0; rc==SQLITE_OK && i<n; i++){
    ProllyHash committed;
    int j = findBranchIdx(cs, a[i].zBranch);
    if( j<0 || prollyHashCompare(&cs->refs.aBranches[j].workingSetHash,
                                 &a[i].hash)!=0 ) continue;
    if( chunkStoreGetBranchWorkingSet(&view, a[i].zBranch, &committed)
          !=SQLITE_OK
     || prollyHashCompare(&committed, &a[i].hash)==0 ) continue;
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
  u8 *data = 0;
  u8 *a;
  int nData = 0;
  int i, rc;
  *paLands = 0;
  if( cs->refs.nBranches<=0 ) return SQLITE_OK;
  a = sqlite3_malloc64(cs->refs.nBranches);
  if( !a ) return SQLITE_NOMEM;
  memset(a, 1, cs->refs.nBranches);
  *paLands = a;
  if( prollyHashIsEmpty(&cs->refs.committedRefsHash) ) return SQLITE_OK;
  rc = chunkStoreGet(cs, &cs->refs.committedRefsHash, &data, &nData);
  if( rc!=SQLITE_OK ) return SQLITE_OK;
  memset(&view, 0, sizeof(view));
  rc = csDeserializeRefsIntoTemp(&view, data, nData);
  sqlite3_free(data);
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
    cs->refs.aBranches[j].workingSetHash = a[i].hash;
  }
}

void chunkStoreFreeWorkingSetMask(CsWorkingSetMask *a, int n){
  int i;
  for(i=0; a && i<n; i++) sqlite3_free(a[i].zBranch);
  sqlite3_free(a);
}

/* Read zName's disk tip without touching this handle. Skip the throwaway
** open when the tail root already matches. Caller holds the store lock. */
int chunkStoreReadDiskBranchTip(ChunkStore *cs, const char *zName,
                                ProllyHash *pTip, int *pFound){
  ChunkStore tmp;
  int rc;

  *pFound = 0;
  if( cs->bPublishDeferred ){
    return csReadDeferredBranch(cs, zName, pTip, 0, pFound);
  }
  if( cs->isMemory || cs->isBuffer || !cs->file.zFilename ){
    if( chunkStoreFindBranch(cs, zName, pTip)==SQLITE_OK ) *pFound = 1;
    return SQLITE_OK;
  }

  if( csDiskStateMatchesMemory(cs) ){
    if( chunkStoreFindBranch(cs, zName, pTip)==SQLITE_OK ) *pFound = 1;
    return SQLITE_OK;
  }

  rc = csOpenWithOptions(&tmp, cs->file.pVfs, cs->file.zFilename,
                         SQLITE_OPEN_READONLY | SQLITE_OPEN_MAIN_DB,
                         cs->noReadLock);
  if( rc!=SQLITE_OK ) return rc;
  if( chunkStoreFindBranch(&tmp, zName, pTip)==SQLITE_OK ) *pFound = 1;
  chunkStoreClose(&tmp);
  return SQLITE_OK;
}

static int csOpenDiskBranchWorkingSet(ChunkStore *cs, const char *zName,
                                      ProllyHash *pWorkingSet, int *pFound){
  ChunkStore tmp;
  int rc = csOpenWithOptions(&tmp, cs->file.pVfs, cs->file.zFilename,
                             SQLITE_OPEN_READONLY | SQLITE_OPEN_MAIN_DB,
                             cs->noReadLock);
  if( rc!=SQLITE_OK ) return rc;
  if( chunkStoreGetBranchWorkingSet(&tmp, zName, pWorkingSet)==SQLITE_OK ){
    *pFound = 1;
  }
  chunkStoreClose(&tmp);
  return SQLITE_OK;
}

/* Same short-circuit as the tip read. An insert does not move the branch
** tip, so the tip check cannot see it. */
int chunkStoreReadDiskBranchWorkingSet(ChunkStore *cs, const char *zName,
                                       ProllyHash *pWorkingSet, int *pFound){
  *pFound = 0;
  memset(pWorkingSet, 0, sizeof(*pWorkingSet));
  if( cs->bPublishDeferred ){
    return csReadDeferredBranch(cs, zName, 0, pWorkingSet, pFound);
  }
  if( cs->isMemory || cs->isBuffer || !cs->file.zFilename ){
    if( chunkStoreGetBranchWorkingSet(cs, zName, pWorkingSet)==SQLITE_OK ){
      *pFound = 1;
    }
    return SQLITE_OK;
  }
  if( csDiskStateMatchesMemory(cs) ){
    if( chunkStoreGetBranchWorkingSet(cs, zName, pWorkingSet)==SQLITE_OK ){
      *pFound = 1;
    }
    return SQLITE_OK;
  }
  return csOpenDiskBranchWorkingSet(cs, zName, pWorkingSet, pFound);
}

int chunkStoreHasPeers(ChunkStore *cs){
  return !cs->isMemory && !cs->isBuffer && cs->file.zFilename!=0;
}

static const char *csWsBranch(const CsWsBranch *p){
  return p->zLong ? p->zLong : p->a;
}

static int csSetWsBranch(CsWsBranch *p, const char *zBranch){
  size_t n = strlen(zBranch);
  char *zLong = 0;
  if( !p->bOom && strcmp(csWsBranch(p), zBranch)==0 ) return 1;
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
  u8 *data = 0;
  int nData = 0;
  int bHas = 0;
  int rc;

  *pFound = 0;
  memset(pWorkingSet, 0, sizeof(*pWorkingSet));
  if( cs->isMemory || cs->isBuffer || !cs->file.zFilename ){
    return chunkStoreReadDiskBranchWorkingSet(cs, zName, pWorkingSet, pFound);
  }
  if( !csReadDiskRefsHash(cs, &refsHash) ){
    return csOpenDiskBranchWorkingSet(cs, zName, pWorkingSet, pFound);
  }
  /* A peer's refs blob enters this handle's index when the handle reloads,
  ** which a lock taken under a pinned snapshot or inside another hold does
  ** not do. */
  rc = chunkStoreHas(cs, &refsHash, &bHas);
  if( rc!=SQLITE_OK ) return rc;
  if( !bHas ){
    return csOpenDiskBranchWorkingSet(cs, zName, pWorkingSet, pFound);
  }
  rc = chunkStoreGet(cs, &refsHash, &data, &nData);
  if( rc!=SQLITE_OK ) return rc;
  memset(&view, 0, sizeof(view));
  rc = csDeserializeRefsIntoTemp(&view, data, nData);
  sqlite3_free(data);
  if( rc==SQLITE_OK
   && chunkStoreGetBranchWorkingSet(&view, zName, pWorkingSet)==SQLITE_OK ){
    *pFound = 1;
  }
  csFreeRefsState(&view);
  return rc;
}

int chunkStoreAddBranch(ChunkStore *cs, const char *zName, const ProllyHash *pCommit){
  int n = cs->refs.nBranches;
  if( chunkStoreFindBranch(cs, zName, 0)==SQLITE_OK ) return SQLITE_ERROR;
  if( csRefArrayGrow((void**)&cs->refs.aBranches, n, (int)sizeof(struct BranchRef)) ) return SQLITE_NOMEM;
  cs->refs.aBranches[n].zName = sqlite3_mprintf("%s", zName);
  if( !cs->refs.aBranches[n].zName ) return SQLITE_NOMEM;
  memcpy(&cs->refs.aBranches[n].commitHash, pCommit, sizeof(ProllyHash));
  cs->refs.nBranches++;
  return SQLITE_OK;
}

int chunkStoreUpdateBranch(ChunkStore *cs, const char *zName, const ProllyHash *pCommit){
  int i = findBranchIdx(cs, zName);
  if( i<0 ) return SQLITE_NOTFOUND;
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
  sqlite3_free(cs->refs.aUpstreams[i].zName);
  sqlite3_free(cs->refs.aUpstreams[i].zRemote);
  sqlite3_free(cs->refs.aUpstreams[i].zBranch);
  cs->refs.aUpstreams[i] = cs->refs.aUpstreams[cs->refs.nUpstreams-1];
  cs->refs.nUpstreams--;
  return SQLITE_OK;
}

int chunkStoreSetUpstream(ChunkStore *cs, const char *zName,
                          const char *zRemote, const char *zBranch){
  UpstreamRef up;
  int n;
  up.zName = sqlite3_mprintf("%s", zName);
  up.zRemote = sqlite3_mprintf("%s", zRemote);
  up.zBranch = sqlite3_mprintf("%s", zBranch);
  if( !up.zName || !up.zRemote || !up.zBranch
   || csRefArrayGrow((void**)&cs->refs.aUpstreams, cs->refs.nUpstreams,
                     (int)sizeof(struct UpstreamRef)) ){
    sqlite3_free(up.zName);
    sqlite3_free(up.zRemote);
    sqlite3_free(up.zBranch);
    return SQLITE_NOMEM;
  }
  chunkStoreDeleteUpstream(cs, zName);
  n = cs->refs.nUpstreams;
  cs->refs.aUpstreams[n] = up;
  cs->refs.nUpstreams++;
  return SQLITE_OK;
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
  sqlite3_free(cs->refs.aBranches[i].zName);
  cs->refs.aBranches[i] = cs->refs.aBranches[cs->refs.nBranches-1];
  cs->refs.nBranches--;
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
  CsWsSession *pActive = csWsFor(cs, zBranch);
  CsWsSession *w;
  int i = findBranchIdx(cs, zBranch);
  int bChanged;
  if( i<0 ) return SQLITE_NOTFOUND;
  bChanged = prollyHashCompare(&cs->refs.aBranches[i].workingSetHash, pHash)!=0;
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

void chunkStoreGetWorkingSetBasis(ChunkStore *cs, const char *zBranch,
                                  ProllyHash *pHash){
  chunkStorePeekWorkingSetBasis(cs, zBranch, pHash);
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
  struct TagRef *t;
  int n = cs->refs.nTags;
  if( chunkStoreFindTag(cs, zName, 0)==SQLITE_OK ) return SQLITE_ERROR;
  if( csRefArrayGrow((void**)&cs->refs.aTags, n, (int)sizeof(struct TagRef)) ) return SQLITE_NOMEM;
  t = &cs->refs.aTags[n];
  t->zName = sqlite3_mprintf("%s", zName);
  if( !t->zName ) return SQLITE_NOMEM;
  memcpy(&t->commitHash, pCommit, sizeof(ProllyHash));
  t->zTagger  = sqlite3_mprintf("%s", zTagger  ? zTagger  : "");
  t->zEmail   = sqlite3_mprintf("%s", zEmail   ? zEmail   : "");
  t->zMessage = sqlite3_mprintf("%s", zMessage ? zMessage : "");
  if( !t->zTagger || !t->zEmail || !t->zMessage ){
    sqlite3_free(t->zName);
    sqlite3_free(t->zTagger);
    sqlite3_free(t->zEmail);
    sqlite3_free(t->zMessage);
    memset(t, 0, sizeof(struct TagRef));
    return SQLITE_NOMEM;
  }
  t->timestamp = timestamp;
  cs->refs.nTags++;
  return SQLITE_OK;
}

int chunkStoreDeleteTag(ChunkStore *cs, const char *zName){
  int i = findTagIdx(cs, zName);
  if( i<0 ) return SQLITE_NOTFOUND;
  sqlite3_free(cs->refs.aTags[i].zName);
  sqlite3_free(cs->refs.aTags[i].zTagger);
  sqlite3_free(cs->refs.aTags[i].zEmail);
  sqlite3_free(cs->refs.aTags[i].zMessage);
  cs->refs.aTags[i] = cs->refs.aTags[cs->refs.nTags-1];
  cs->refs.nTags--;
  return SQLITE_OK;
}

int chunkStoreFindRemote(ChunkStore *cs, const char *zName, const char **pzUrl){
  int i = findRemoteIdx(cs, zName);
  if( i<0 ) return SQLITE_NOTFOUND;
  if( pzUrl ) *pzUrl = cs->refs.aRemotes[i].zUrl;
  return SQLITE_OK;
}

int chunkStoreAddRemote(ChunkStore *cs, const char *zName, const char *zUrl){
  int n = cs->refs.nRemotes;
  if( chunkStoreFindRemote(cs, zName, 0)==SQLITE_OK ) return SQLITE_ERROR;
  if( csRefArrayGrow((void**)&cs->refs.aRemotes, n, (int)sizeof(struct RemoteRef)) ) return SQLITE_NOMEM;
  cs->refs.aRemotes[n].zName = sqlite3_mprintf("%s", zName);
  if( !cs->refs.aRemotes[n].zName ) return SQLITE_NOMEM;
  cs->refs.aRemotes[n].zUrl = sqlite3_mprintf("%s", zUrl);
  if( !cs->refs.aRemotes[n].zUrl ){
    sqlite3_free(cs->refs.aRemotes[n].zName);
    return SQLITE_NOMEM;
  }
  cs->refs.nRemotes++;
  return SQLITE_OK;
}

int chunkStoreDeleteRemote(ChunkStore *cs, const char *zName){
  int i = findRemoteIdx(cs, zName);
  int j;
  if( i<0 ) return SQLITE_NOTFOUND;
  csDropUpstreamsOfRemote(cs, zName);
  sqlite3_free(cs->refs.aRemotes[i].zName);
  sqlite3_free(cs->refs.aRemotes[i].zUrl);
  cs->refs.aRemotes[i] = cs->refs.aRemotes[cs->refs.nRemotes-1];
  cs->refs.nRemotes--;

  for(j=cs->refs.nTracking-1; j>=0; j--){
    if( strcmp(cs->refs.aTracking[j].zRemote, zName)==0 ){
      sqlite3_free(cs->refs.aTracking[j].zRemote);
      sqlite3_free(cs->refs.aTracking[j].zBranch);
      cs->refs.aTracking[j] = cs->refs.aTracking[cs->refs.nTracking-1];
      cs->refs.nTracking--;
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
  sqlite3_free(cs->refs.aTracking[i].zRemote);
  sqlite3_free(cs->refs.aTracking[i].zBranch);
  cs->refs.aTracking[i] = cs->refs.aTracking[--cs->refs.nTracking];
  return SQLITE_OK;
}

int chunkStoreUpdateTracking(ChunkStore *cs, const char *zRemote,
                             const char *zBranch, const ProllyHash *pCommit){
  int i = findTrackingIdx(cs, zRemote, zBranch);
  if( i>=0 ){
    memcpy(&cs->refs.aTracking[i].commitHash, pCommit, sizeof(ProllyHash));
    return SQLITE_OK;
  }

  {
    int n = cs->refs.nTracking;
    if( csRefArrayGrow((void**)&cs->refs.aTracking, n, (int)sizeof(struct TrackingBranch)) ) return SQLITE_NOMEM;
    cs->refs.aTracking[n].zRemote = sqlite3_mprintf("%s", zRemote);
    if( !cs->refs.aTracking[n].zRemote ) return SQLITE_NOMEM;
    cs->refs.aTracking[n].zBranch = sqlite3_mprintf("%s", zBranch);
    if( !cs->refs.aTracking[n].zBranch ){
      sqlite3_free(cs->refs.aTracking[n].zRemote);
      return SQLITE_NOMEM;
    }
    memcpy(&cs->refs.aTracking[n].commitHash, pCommit, sizeof(ProllyHash));
    cs->refs.nTracking++;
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

static int csSerializeRefsBlob(ChunkStore *cs, u8 **ppOut, int *pnOut){
  const char *def = cs->refs.zDefaultBranch ? cs->refs.zDefaultBranch : "main";
  int defLen = (int)strlen(def);
  int defPad = cs->refs.bDefaultExplicit ? 1 : 0;
  int sz = 1 + 4 + defLen + defPad + 4 + 4 + 4 + 4;
  int i;
  u8 *buf, *bufCur;

  *ppOut = 0;
  *pnOut = 0;

  for(i=0; i<cs->refs.nBranches; i++){
    int inc = 4 + (int)strlen(cs->refs.aBranches[i].zName)
            + refsExplicitNamePad(cs, cs->refs.aBranches[i].zName)
            + PROLLY_HASH_SIZE*2;
    if( sz > INT_MAX - inc ){
      return SQLITE_TOOBIG;
    }
    sz += inc;
  }
  for(i=0; i<cs->refs.nTags; i++){
    int taggerLen  = cs->refs.aTags[i].zTagger  ? (int)strlen(cs->refs.aTags[i].zTagger)  : 0;
    int emailLen   = cs->refs.aTags[i].zEmail   ? (int)strlen(cs->refs.aTags[i].zEmail)   : 0;
    int messageLen = cs->refs.aTags[i].zMessage ? (int)strlen(cs->refs.aTags[i].zMessage) : 0;
    int inc = 4 + (int)strlen(cs->refs.aTags[i].zName) + PROLLY_HASH_SIZE
            + 4 + taggerLen
            + 4 + emailLen
            + 8
            + 4 + messageLen;
    if( sz > INT_MAX - inc ){
      return SQLITE_TOOBIG;
    }
    sz += inc;
  }
  for(i=0; i<cs->refs.nRemotes; i++){
    int inc = 4 + (int)strlen(cs->refs.aRemotes[i].zName) + 4 + (int)strlen(cs->refs.aRemotes[i].zUrl);
    if( sz > INT_MAX - inc ){
      return SQLITE_TOOBIG;
    }
    sz += inc;
  }
  for(i=0; i<cs->refs.nTracking; i++){
    int inc = 4 + (int)strlen(cs->refs.aTracking[i].zRemote) + 4 + (int)strlen(cs->refs.aTracking[i].zBranch) + PROLLY_HASH_SIZE;
    if( sz > INT_MAX - inc ){
      return SQLITE_TOOBIG;
    }
    sz += inc;
  }
  sz += 4 + 4;
  for(i=0; i<cs->refs.nUpstreams; i++){
    int inc = 12 + (int)strlen(cs->refs.aUpstreams[i].zName)
            + (int)strlen(cs->refs.aUpstreams[i].zRemote)
            + (int)strlen(cs->refs.aUpstreams[i].zBranch);
    if( sz > INT_MAX - inc ){
      return SQLITE_TOOBIG;
    }
    sz += inc;
  }
  for(i=0; i<cs->refs.nSequences; i++){
    int nameLen = cs->refs.aSequences[i].zTableName
                ? (int)strlen(cs->refs.aSequences[i].zTableName) : 0;
    int inc = 4 + nameLen + 8;
    if( sz > INT_MAX - inc ){
      return SQLITE_TOOBIG;
    }
    sz += inc;
  }
  buf = sqlite3_malloc(sz);
  if( !buf ) return SQLITE_NOMEM;
  bufCur = buf;
  *bufCur++ = CS_REFS_FORMAT;
  CS_WRITE_U32(bufCur,defLen+defPad); bufCur+=4;
  memcpy(bufCur, def, defLen); bufCur+=defLen;
  if( defPad ) *bufCur++ = 0;
  CS_WRITE_U32(bufCur,cs->refs.nBranches); bufCur+=4;
  for(i=0; i<cs->refs.nBranches; i++){
    int nameLen = (int)strlen(cs->refs.aBranches[i].zName);
    int namePad = refsExplicitNamePad(cs, cs->refs.aBranches[i].zName);
    CS_WRITE_U32(bufCur,nameLen+namePad); bufCur+=4;
    memcpy(bufCur, cs->refs.aBranches[i].zName, nameLen); bufCur+=nameLen;
    if( namePad ) *bufCur++ = 0;
    memcpy(bufCur, cs->refs.aBranches[i].commitHash.data, PROLLY_HASH_SIZE); bufCur+=PROLLY_HASH_SIZE;
    memcpy(bufCur, cs->refs.aBranches[i].workingSetHash.data, PROLLY_HASH_SIZE); bufCur+=PROLLY_HASH_SIZE;
  }
  CS_WRITE_U32(bufCur,cs->refs.nTags); bufCur+=4;
  for(i=0; i<cs->refs.nTags; i++){
    int nameLen    = (int)strlen(cs->refs.aTags[i].zName);
    int taggerLen  = cs->refs.aTags[i].zTagger  ? (int)strlen(cs->refs.aTags[i].zTagger)  : 0;
    int emailLen   = cs->refs.aTags[i].zEmail   ? (int)strlen(cs->refs.aTags[i].zEmail)   : 0;
    int messageLen = cs->refs.aTags[i].zMessage ? (int)strlen(cs->refs.aTags[i].zMessage) : 0;
    CS_WRITE_U32(bufCur,nameLen); bufCur+=4;
    memcpy(bufCur, cs->refs.aTags[i].zName, nameLen); bufCur+=nameLen;
    memcpy(bufCur, cs->refs.aTags[i].commitHash.data, PROLLY_HASH_SIZE); bufCur+=PROLLY_HASH_SIZE;
    CS_WRITE_U32(bufCur,taggerLen); bufCur+=4;
    if( taggerLen ) memcpy(bufCur, cs->refs.aTags[i].zTagger, taggerLen);
    bufCur+=taggerLen;
    CS_WRITE_U32(bufCur,emailLen); bufCur+=4;
    if( emailLen ) memcpy(bufCur, cs->refs.aTags[i].zEmail, emailLen);
    bufCur+=emailLen;
    CS_WRITE_I64(bufCur,cs->refs.aTags[i].timestamp); bufCur+=8;
    CS_WRITE_U32(bufCur,messageLen); bufCur+=4;
    if( messageLen ) memcpy(bufCur, cs->refs.aTags[i].zMessage, messageLen);
    bufCur+=messageLen;
  }
  CS_WRITE_U32(bufCur,cs->refs.nRemotes); bufCur+=4;
  for(i=0; i<cs->refs.nRemotes; i++){
    int nameLen = (int)strlen(cs->refs.aRemotes[i].zName);
    int urlLen = (int)strlen(cs->refs.aRemotes[i].zUrl);
    CS_WRITE_U32(bufCur,nameLen); bufCur+=4;
    memcpy(bufCur, cs->refs.aRemotes[i].zName, nameLen); bufCur+=nameLen;
    CS_WRITE_U32(bufCur,urlLen); bufCur+=4;
    memcpy(bufCur, cs->refs.aRemotes[i].zUrl, urlLen); bufCur+=urlLen;
  }
  CS_WRITE_U32(bufCur,cs->refs.nTracking); bufCur+=4;
  for(i=0; i<cs->refs.nTracking; i++){
    int remoteLen = (int)strlen(cs->refs.aTracking[i].zRemote);
    int branchLen = (int)strlen(cs->refs.aTracking[i].zBranch);
    CS_WRITE_U32(bufCur,remoteLen); bufCur+=4;
    memcpy(bufCur, cs->refs.aTracking[i].zRemote, remoteLen); bufCur+=remoteLen;
    CS_WRITE_U32(bufCur,branchLen); bufCur+=4;
    memcpy(bufCur, cs->refs.aTracking[i].zBranch, branchLen); bufCur+=branchLen;
    memcpy(bufCur, cs->refs.aTracking[i].commitHash.data, PROLLY_HASH_SIZE); bufCur+=PROLLY_HASH_SIZE;
  }
  CS_WRITE_U32(bufCur,cs->refs.nSequences); bufCur+=4;
  for(i=0; i<cs->refs.nSequences; i++){
    int nameLen = cs->refs.aSequences[i].zTableName
                ? (int)strlen(cs->refs.aSequences[i].zTableName) : 0;
    CS_WRITE_U32(bufCur,nameLen); bufCur+=4;
    if( nameLen ){
      memcpy(bufCur, cs->refs.aSequences[i].zTableName, nameLen);
      bufCur+=nameLen;
    }
    CS_WRITE_I64(bufCur, cs->refs.aSequences[i].iSeq); bufCur+=8;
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

int chunkStoreSerializeRefs(ChunkStore *cs){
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
    rc = chunkStorePut(cs, aBuf, (int)sizeof(aBuf), &refsHash);
    if( rc==SQLITE_OK ) memcpy(&cs->refs.refsHash, &refsHash, sizeof(ProllyHash));
    return rc;
  }

  rc = csSerializeRefsBlob(cs, &buf, &sz);
  if( rc!=SQLITE_OK ) return rc;
  rc = chunkStorePut(cs, buf, sz, &refsHash);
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

  rc = chunkStorePut(cs, data, nData, &refsHash);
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

int chunkStoreSnapshotRefs(ChunkStore *cs, ChunkStoreRefsSnapshot *pSnapshot){
  u8 *pRefs = 0;
  int nRefs = 0;
  int rc;

  memset(pSnapshot, 0, sizeof(*pSnapshot));
  rc = csSerializeRefsBlob(cs, &pRefs, &nRefs);
  if( rc!=SQLITE_OK ) return rc;
  pSnapshot->refsHash = cs->refs.refsHash;
  pSnapshot->committedRefsHash = cs->refs.committedRefsHash;
  csDetachSavedRefsState(cs, &pSnapshot->state);
  rc = csReplaceRefsStateFromBlob(cs, pRefs, nRefs, 0);
  sqlite3_free(pRefs);
  if( rc!=SQLITE_OK ){
    csRestoreSavedRefsState(cs, &pSnapshot->state);
    REFS_OWNED_CLEAR(pSnapshot->state);
    cs->refs.refsHash = pSnapshot->refsHash;
    cs->refs.committedRefsHash = pSnapshot->committedRefsHash;
    cs->bRefsStale = 0;
    memset(pSnapshot, 0, sizeof(*pSnapshot));
    return rc;
  }
  cs->refs.refsHash = pSnapshot->refsHash;
  cs->refs.committedRefsHash = pSnapshot->committedRefsHash;
  cs->bRefsStale = 0;
  return SQLITE_OK;
}

void chunkStoreRestoreRefsSnapshot(
  ChunkStore *cs,
  ChunkStoreRefsSnapshot *pSnapshot
){
  csFreeRefsState(cs);
  csRestoreSavedRefsState(cs, &pSnapshot->state);
  REFS_OWNED_CLEAR(pSnapshot->state);
  cs->refs.refsHash = pSnapshot->refsHash;
  cs->refs.committedRefsHash = pSnapshot->committedRefsHash;
  cs->bRefsStale = 0;
  memset(pSnapshot, 0, sizeof(*pSnapshot));
}

/* Put back what a transaction owns: each branch's working set and the id
** counters. Branch tips, tags, remotes and tracking refs written since the
** snapshot are durable and stay. */
void chunkStoreRestoreSnapshotWorkingSets(
  ChunkStore *cs,
  ChunkStoreRefsSnapshot *pSnapshot
){
  SavedRefsState *pSaved = &pSnapshot->state;
  SequenceRef *aSeq = cs->refs.aSequences;
  int nSeq = cs->refs.nSequences;
  int i;
  for(i=0; i<pSaved->nBranches; i++){
    int j = pSaved->aBranches[i].zName
          ? findBranchIdx(cs, pSaved->aBranches[i].zName) : -1;
    if( j>=0 ){
      cs->refs.aBranches[j].workingSetHash = pSaved->aBranches[i].workingSetHash;
    }
  }
  cs->refs.aSequences = pSaved->aSequences;
  cs->refs.nSequences = pSaved->nSequences;
  pSaved->aSequences = aSeq;
  pSaved->nSequences = nSeq;
  chunkStoreDiscardRefsSnapshot(pSnapshot);
}

void chunkStoreDiscardRefsSnapshot(ChunkStoreRefsSnapshot *pSnapshot){
  csFreeSavedRefsState(&pSnapshot->state);
  memset(pSnapshot, 0, sizeof(*pSnapshot));
}


#endif
