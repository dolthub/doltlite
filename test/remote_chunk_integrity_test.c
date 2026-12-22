#ifdef DOLTLITE_PROLLY

#include "doltlite_commit.h"
#include "doltlite_remote.h"
#include "doltlite_remote_int.h"
#include "doltlite_closure.h"
#include <stdio.h>
#include <string.h>
#include <unistd.h>
#include "lib/c_test_common.h"

typedef struct FakeRemote FakeRemote;
struct FakeRemote {
  DoltliteRemote base;
  const u8 *pData;
  int nData;
  int nPut;
  int failRc;
  int missing;
  ProllyHash missingHash;
};

int doltliteRemoteSrvStoreChunkBatchForTest(
  ChunkStore *pStore, const u8 *pBody, int nBody
);

static int fakeGetChunk(
  DoltliteRemote *pRemote,
  const ProllyHash *pHash,
  u8 **ppData,
  int *pnData
){
  FakeRemote *p = (FakeRemote*)pRemote;
  *ppData = 0;
  *pnData = 0;
  if( p->failRc ) return p->failRc;
  if( p->missing && prollyHashCompare(pHash, &p->missingHash)==0 ){
    return SQLITE_NOTFOUND;
  }
  *ppData = sqlite3_malloc(p->nData);
  if( !*ppData ) return SQLITE_NOMEM;
  memcpy(*ppData, p->pData, p->nData);
  *pnData = p->nData;
  return SQLITE_OK;
}

static int fakeGetChunks(
  DoltliteRemote *pRemote,
  const ProllyHash *aHash,
  int nHash,
  u8 **apData,
  int *anData
){
  int i;
  for(i=0; i<nHash; i++){
    int rc = fakeGetChunk(pRemote, &aHash[i], &apData[i], &anData[i]);
    if( rc==SQLITE_NOTFOUND ) continue;
    if( rc!=SQLITE_OK ) return rc;
  }
  return SQLITE_OK;
}

static int fakeHasChunks(
  DoltliteRemote *pRemote,
  const ProllyHash *aHash,
  int nHash,
  u8 *aResult
){
  (void)pRemote;
  (void)aHash;
  memset(aResult, 0, nHash);
  return SQLITE_OK;
}

static int fakePutChunk(
  DoltliteRemote *pRemote,
  const ProllyHash *pHash,
  const u8 *pData,
  int nData
){
  FakeRemote *p = (FakeRemote*)pRemote;
  (void)pHash;
  (void)pData;
  (void)nData;
  p->nPut++;
  return SQLITE_OK;
}

static int syncOnce(
  const u8 *pData,
  int nData,
  const ProllyHash *pRoot,
  int bBatch,
  int *pnPut
){
  FakeRemote src;
  FakeRemote dst;
  ProllyHash root = *pRoot;
  int rc;

  memset(&src, 0, sizeof(src));
  memset(&dst, 0, sizeof(dst));
  src.pData = pData;
  src.nData = nData;
  src.base.xGetChunk = fakeGetChunk;
  if( bBatch ) src.base.xGetChunks = fakeGetChunks;
  dst.base.xHasChunks = fakeHasChunks;
  dst.base.xPutChunk = fakePutChunk;
  rc = doltliteSyncChunks(&src.base, &dst.base, &root, 1);
  *pnPut = dst.nPut;
  return rc;
}

static void testVerifyingDestination(
  const u8 *pData,
  int nData,
  const ProllyHash *pHash
){
  int batch;
  for(batch=0; batch<2; batch++){
    char zPath[160];
    FakeRemote src;
    DoltliteRemote *pDst;
    ProllyHash wrong = *pHash;
    ProllyHash root;
    u8 has = 1;
    int rc;
    wrong.data[0] ^= 0xff;
    sqlite3_snprintf(sizeof(zPath), zPath,
        DOLTLITE_TEST_TMPDIR "/remote-integrity-%d.db", (int)getpid());
    dlTestRemoveDb(zPath);
    pDst = doltliteFsRemoteOpen(sqlite3_vfs_find(0), zPath);
    check("open verifying destination", pDst!=0 && pDst->bPutVerifies);
    if( !pDst ) return;
    memset(&src, 0, sizeof(src));
    src.pData = pData;
    src.nData = nData;
    src.base.xGetChunk = fakeGetChunk;
    if( batch ) src.base.xGetChunks = fakeGetChunks;
    root = wrong;
    rc = doltliteSyncChunks(&src.base, pDst, &root, 1);
    check("verifying destination rejects mismatched hash", rc==SQLITE_CORRUPT);
    rc = pDst->xHasChunks(pDst, &wrong, 1, &has);
    check("verifying destination stores nothing", rc==SQLITE_OK && !has);
    root = *pHash;
    rc = doltliteSyncChunks(&src.base, pDst, &root, 1);
    check("verifying destination accepts matching hash", rc==SQLITE_OK);
    rc = pDst->xHasChunks(pDst, pHash, 1, &has);
    check("verifying destination stores chunk", rc==SQLITE_OK && has);
    pDst->xClose(pDst);
    dlTestRemoveDb(zPath);
  }
}

static u8 *makeRefsBlob(const ProllyHash *pCommit, int *pnBlob){
  ChunkStore refs;
  u8 *pBlob = 0;
  memset(&refs, 0, sizeof(refs));
  if( chunkStoreSetDefaultBranch(&refs, "main")!=SQLITE_OK ) return 0;
  if( chunkStoreAddBranch(&refs, "main", pCommit)!=SQLITE_OK ){
    chunkStoreClose(&refs);
    return 0;
  }
  if( chunkStoreSerializeRefsToBlob(&refs, &pBlob, pnBlob)!=SQLITE_OK ){
    pBlob = 0;
  }
  chunkStoreClose(&refs);
  return pBlob;
}

static void testMissingChunks(
  const u8 *pData,
  int nData,
  const ProllyHash *pHash
){
  int batch;
  for(batch=0; batch<2; batch++){
    FakeRemote src;
    FakeRemote dst;
    ProllyHash roots[2];
    char zHash[PROLLY_HASH_SIZE*2+1];
    char zExpected[96];
    int rc;
    memset(&src, 0, sizeof(src));
    memset(&dst, 0, sizeof(dst));
    roots[0] = *pHash;
    roots[1] = *pHash;
    roots[1].data[0] ^= 0xff;
    src.pData = pData;
    src.nData = nData;
    src.missing = 1;
    src.missingHash = roots[1];
    src.base.xGetChunk = fakeGetChunk;
    if( batch ) src.base.xGetChunks = fakeGetChunks;
    dst.base.xHasChunks = fakeHasChunks;
    dst.base.xPutChunk = fakePutChunk;
    rc = doltliteSyncChunks(&src.base, &dst.base, roots, 2);
    check("missing chunk keeps NOTFOUND", rc==SQLITE_NOTFOUND);
    doltliteHashToHex(&roots[1], zHash);
    snprintf(zExpected, sizeof(zExpected), "remote is missing chunk %s", zHash);
    check("missing chunk names the absent hash after a present slot",
          strcmp(src.base.zMissingChunkError, zExpected)==0);
    check("present slot before missing chunk is transferred", dst.nPut==1);
    src.missing = 0;
    rc = doltliteSyncChunks(&src.base, &dst.base, roots, 1);
    check("a later successful transfer clears the missing-chunk error",
          rc==SQLITE_OK && src.base.zMissingChunkError[0]==0);
    src.missing = 1;
    rc = doltliteSyncChunks(&src.base, &dst.base, roots+1, 1);
    check("another missing chunk is reported", rc==SQLITE_NOTFOUND);
    src.failRc = SQLITE_IOERR;
    rc = doltliteSyncChunks(&src.base, &dst.base, roots, 1);
    check("I/O errors do not reuse the missing-chunk error",
          rc==SQLITE_IOERR && src.base.zMissingChunkError[0]==0);
  }
}

static int putIndexChunk(
  ChunkStore *pStore, u8 height, const ProllyHash *aChild, int nChild,
  ProllyHash *pOut
){
  u8 a[4 + 2*PROLLY_HASH_SIZE] = {'D','B','I',0};
  a[3] = height;
  memcpy(a+4, aChild, nChild*PROLLY_HASH_SIZE);
  return chunkStorePut(pStore, a, 4 + nChild*PROLLY_HASH_SIZE, pOut);
}

/* An index chunk named once where a data chunk belongs and once where an
** index chunk belongs still has to be walked. */
static void testLeafSlotDoesNotHideWalk(void){
  ChunkStore store;
  ProllyHash aAbsent[2], aSame[2], aTop[2], hidden, asLeaf, asIndex, root;
  int bMissing = 0;
  int rc;

  memset(&store, 0, sizeof(store));
  rc = chunkStoreOpen(&store, sqlite3_vfs_find(0), ":memory:",
      SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_MAIN_DB);
  check("leaf slot: open store", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) return;
  memset(aAbsent, 0x5a, sizeof(aAbsent));
  aAbsent[1].data[0] = 0x5b;
  rc = putIndexChunk(&store, 1, aAbsent, 2, &hidden);
  aSame[0] = aSame[1] = hidden;
  if( rc==SQLITE_OK ) rc = putIndexChunk(&store, 1, aSame, 2, &asLeaf);
  if( rc==SQLITE_OK ) rc = putIndexChunk(&store, 2, aSame, 2, &asIndex);
  aTop[0] = asLeaf;
  aTop[1] = asIndex;
  if( rc==SQLITE_OK ) rc = putIndexChunk(&store, 2, aTop, 2, &root);
  check("leaf slot: build graph", rc==SQLITE_OK);
  rc = remoteValidateGraphEx(&store, &root, 1, 0, 0, &bMissing);
  check("leaf slot: missing children are found", rc==SQLITE_CORRUPT && bMissing);
  chunkStoreClose(&store);
}

static int putCommit(
  ChunkStore *pStore, DoltliteCommit *pCommit, const ProllyHash *pParent,
  int bBuild, ProllyHash *pOut
){
  u8 *p = 0;
  int n = 0;
  int rc = SQLITE_OK;
  pCommit->nParents = pParent ? 1 : 0;
  if( pParent ) pCommit->aParents[0] = *pParent;
  if( bBuild ) rc = doltliteClosureBuild(pStore, 0, pCommit);
  if( rc==SQLITE_OK ) rc = doltliteCommitSerialize(pCommit, &p, &n);
  if( rc==SQLITE_OK ) rc = chunkStorePut(pStore, p, n, pOut);
  sqlite3_free(p);
  return rc;
}

static void testForgedClosure(void){
  ChunkStore store;
  DoltliteCommit c;
  ProllyHash root, mid, tip, forged, rootClosure;
  int rc;

  memset(&store, 0, sizeof(store));
  rc = chunkStoreOpen(&store, sqlite3_vfs_find(0), ":memory:",
      SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_MAIN_DB);
  check("closure: open store", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) return;
  memset(&c, 0, sizeof(c));
  c.timestamp = 1;
  c.zName = "n";
  c.zEmail = "e";
  c.zMessage = "m";
  rc = putCommit(&store, &c, 0, 1, &root);
  if( rc==SQLITE_OK ) rc = putCommit(&store, &c, &root, 1, &mid);
  rootClosure = c.closure;
  if( rc==SQLITE_OK ) rc = putCommit(&store, &c, &mid, 1, &tip);
  check("closure: build history", rc==SQLITE_OK && c.bClosure && c.height==3);
  rc = remoteValidateGraphEx(&store, &tip, 1, 0, 0, 0);
  check("closure: built history is accepted", rc==SQLITE_OK);

  c.zMessage = "forged closure";
  c.closure = rootClosure;
  rc = putCommit(&store, &c, &mid, 0, &forged);
  check("closure: store forged closure", rc==SQLITE_OK);
  rc = remoteValidateGraphEx(&store, &forged, 1, 0, 0, 0);
  check("closure: one that omits an ancestor is refused", rc==SQLITE_CORRUPT);

  c.zMessage = "forged height";
  rc = putCommit(&store, &c, &mid, 1, &forged);
  c.height = 9;
  if( rc==SQLITE_OK ) rc = putCommit(&store, &c, &mid, 0, &forged);
  check("closure: store forged height", rc==SQLITE_OK);
  rc = remoteValidateGraphEx(&store, &forged, 1, 0, 0, 0);
  check("closure: a wrong height is refused", rc==SQLITE_CORRUPT);
  chunkStoreClose(&store);
}

static void putLength(u8 *p, int n){
  p[0] = (u8)(n & 0xff);
  p[1] = (u8)((n >> 8) & 0xff);
  p[2] = (u8)((n >> 16) & 0xff);
  p[3] = (u8)((n >> 24) & 0xff);
}

int main(void){
  DoltliteCommit commit;
  ChunkStore store;
  ProllyHash actual;
  ProllyHash wrong;
  u8 *pCommit = 0;
  u8 *pBody = 0;
  u8 *pRefs = 0;
  int nCommit = 0;
  int nRecord;
  int nRefs = 0;
  int nPut = 0;
  int has = 0;
  int rc;

  sqlite3_initialize();
  memset(&commit, 0, sizeof(commit));
  commit.timestamp = 1;
  commit.zName = "n";
  commit.zEmail = "e";
  commit.zMessage = "m";
  rc = doltliteCommitSerialize(&commit, &pCommit, &nCommit);
  check("serialize commit", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) return 1;
  prollyHashCompute(pCommit, nCommit, &actual);
  testMissingChunks(pCommit, nCommit, &actual);
  testVerifyingDestination(pCommit, nCommit, &actual);
  testLeafSlotDoesNotHideWalk();
  testForgedClosure();
  wrong = actual;
  wrong.data[0] ^= 0xff;

  rc = syncOnce(pCommit, nCommit, &wrong, 0, &nPut);
  check("single fetch rejects mismatched hash", rc==SQLITE_CORRUPT);
  check("single fetch stores nothing", nPut==0);
  rc = syncOnce(pCommit, nCommit, &wrong, 1, &nPut);
  check("batch fetch rejects mismatched hash", rc==SQLITE_CORRUPT);
  check("batch fetch stores nothing", nPut==0);
  rc = syncOnce(pCommit, nCommit, &actual, 1, &nPut);
  check("batch fetch accepts matching hash", rc==SQLITE_OK);
  check("matching batch stores chunk", nPut==1);

  memset(&store, 0, sizeof(store));
  rc = chunkStoreOpen(&store, sqlite3_vfs_find(0), ":memory:",
      SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_MAIN_DB);
  check("open chunk store", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto done;

  nRecord = PROLLY_HASH_SIZE + 4 + nCommit;
  pBody = sqlite3_malloc64((sqlite3_uint64)nRecord * 2);
  check("allocate upload body", pBody!=0);
  if( !pBody ) goto close_store;
  memcpy(pBody, actual.data, PROLLY_HASH_SIZE);
  putLength(pBody+PROLLY_HASH_SIZE, nCommit);
  memcpy(pBody+PROLLY_HASH_SIZE+4, pCommit, nCommit);
  memcpy(pBody+nRecord, wrong.data, PROLLY_HASH_SIZE);
  putLength(pBody+nRecord+PROLLY_HASH_SIZE, nCommit);
  memcpy(pBody+nRecord+PROLLY_HASH_SIZE+4, pCommit, nCommit);

  rc = doltliteRemoteSrvStoreChunkBatchForTest(&store, pBody, nRecord*2);
  check("upload rejects mismatched declared hash", rc==SQLITE_PROTOCOL);
  rc = chunkStoreHas(&store, &actual, &has);
  check("rejected upload rolls back whole batch", rc==SQLITE_OK && !has);
  rc = doltliteRemoteSrvStoreChunkBatchForTest(&store, pBody, nRecord);
  check("upload accepts matching declared hash", rc==SQLITE_OK);
  rc = chunkStoreHas(&store, &actual, &has);
  check("accepted upload stores chunk", rc==SQLITE_OK && has);
  rc = doltliteRemoteSrvStoreChunkBatchForTest(&store, pBody, nRecord-1);
  check("upload rejects truncated record", rc==SQLITE_PROTOCOL);

  pRefs = makeRefsBlob(&wrong, &nRefs);
  check("serialize refs", pRefs!=0);
  if( pRefs ){
    rc = doltliteValidateRefsTargetGraph(&store, pRefs, nRefs, "main", 0);
    check("refs reject missing reachable graph", rc==SQLITE_CORRUPT);
    sqlite3_free(pRefs);
    pRefs = makeRefsBlob(&actual, &nRefs);
    check("serialize valid refs", pRefs!=0);
    if( pRefs ){
      rc = doltliteValidateRefsTargetGraph(&store, pRefs, nRefs, "main", 0);
      check("refs accept complete reachable graph", rc==SQLITE_OK);
    }
  }

close_store:
  chunkStoreClose(&store);
done:
  sqlite3_free(pRefs);
  sqlite3_free(pBody);
  sqlite3_free(pCommit);
  return dlTestSummary();
}

#else
int main(void){ return 0; }
#endif
