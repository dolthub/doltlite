#include "prolly_btree_int.h"
#include "chunk_store_int.h"
#include "doltlite_remote.h"
#include "doltlite_remotesrv.h"
#include <limits.h>
#include <unistd.h>
#include "lib/c_test_sql.h"

static sqlite3_mem_methods payloadAllocator;
static int nPayloadAlloc;
static int failPayloadAlloc;

static void *payloadMalloc(int n){
  nPayloadAlloc++;
  return failPayloadAlloc ? 0 : payloadAllocator.xMalloc(n);
}

static void *payloadRealloc(void *p, int n){
  nPayloadAlloc++;
  return failPayloadAlloc ? 0 : payloadAllocator.xRealloc(p, n);
}

static void testPayloadCopies(void){
  sqlite3_mem_methods methods;
  BtCursor *pCur;
  u8 data[303];
  u8 expected[128];
  u8 *pKey = 0;
  int nKey = 0;
  int nWarm;
  int i, rc;
  sqlite3_int64 nBefore;

  check("get payload allocator",
      sqlite3_config(SQLITE_CONFIG_GETMALLOC, &payloadAllocator)==SQLITE_OK);
  methods = payloadAllocator;
  methods.xMalloc = payloadMalloc;
  methods.xRealloc = payloadRealloc;
  check("install payload allocator",
      sqlite3_config(SQLITE_CONFIG_MALLOC, &methods)==SQLITE_OK);
  check("initialize payload allocator", sqlite3_initialize()==SQLITE_OK);
  nBefore = sqlite3_memory_used();
  pCur = sqlite3_malloc64(sizeof(*pCur));
  check("allocate payload cursor", pCur!=0);
  if( !pCur ) goto payload_done;
  memset(pCur, 0, sizeof(*pCur));
  memset(data, 0x5a, sizeof(data));
  check("warm payload copy", cacheCursorPayloadCopy(pCur, data, 128)==SQLITE_OK);
  nWarm = nPayloadAlloc;
  for(i=1; i<=128; i++){
    CLEAR_CACHED_PAYLOAD(pCur);
    memset(data, i, sizeof(data));
    rc = cacheCursorPayloadCopy(pCur, data, i);
    check("small payload copy bytes", rc==SQLITE_OK
        && pCur->nCachedPayload==i && memcmp(pCur->pCachedPayload, data, i)==0);
  }
  check("small payload copies reuse allocation", nPayloadAlloc==nWarm);
  memcpy(expected, data, 128);
  data[0] ^= 0xff;
  check("payload copy is independent", memcmp(pCur->pCachedPayload, expected, 128)==0);
  failPayloadAlloc = 1;
  rc = cacheCursorPayloadCopy(pCur, data, sizeof(data));
  failPayloadAlloc = 0;
  check("failed large copy preserves payload", rc==SQLITE_NOMEM
      && pCur->nCachedPayload==128 && memcmp(pCur->pCachedPayload, expected, 128)==0);
  failPayloadAlloc = 1;
  rc = cacheCursorPayloadCopy(pCur, data, 64);
  failPayloadAlloc = 0;
  check("warm copy needs no allocation", rc==SQLITE_OK
      && pCur->nCachedPayload==64 && memcmp(pCur->pCachedPayload, data, 64)==0);
  if( rc==SQLITE_OK ){
    memcpy(expected, pCur->pCachedPayload+1, 63);
    rc = cacheCursorPayloadCopy(pCur, pCur->pCachedPayload+1, 63);
    check("overlapping payload copy", rc==SQLITE_OK
        && pCur->nCachedPayload==63 && memcmp(pCur->pCachedPayload, expected, 63)==0);
  }
  rc = cacheCursorPayloadCopy(pCur, data, sizeof(data));
  check("large payload copy bytes", rc==SQLITE_OK
      && pCur->nCachedPayload==sizeof(data)
      && memcmp(pCur->pCachedPayload, data, sizeof(data))==0);
  rc = cacheCursorPayloadCopy(pCur, pCur->pCachedPayload+1, 64);
  check("small copy from large payload", rc==SQLITE_OK
      && pCur->nCachedPayload==64 && memcmp(pCur->pCachedPayload, data+1, 64)==0);
  check("copy buffer stays bounded", pCur->nReconPayloadAlloc<=128);
  data[0] = 3;
  data[1] = 0x84;
  data[2] = 0x64;
  rc = sortKeyFromRecord(data, sizeof(data), &pKey, &nKey);
  if( rc==SQLITE_OK ) rc = cacheCursorPayloadReconstructed(pCur, pKey, nKey);
  check("reconstruct after buffered copy", rc==SQLITE_OK
      && pCur->nCachedPayload==sizeof(data)
      && memcmp(pCur->pCachedPayload, data, sizeof(data))==0);
  sqlite3_free(pKey);
  rc = cacheCursorPayloadCopy(pCur, pCur->pCachedPayload+3, 64);
  check("copy reconstructed payload", rc==SQLITE_OK
      && pCur->nCachedPayload==64 && memcmp(pCur->pCachedPayload, data+3, 64)==0);
  rc = cacheCursorPayloadCopy(pCur, 0, 0);
  check("empty payload copy", rc==SQLITE_OK && pCur->nCachedPayload==0);
  CLEAR_CACHED_PAYLOAD(pCur);
  sqlite3_free(pCur->pReconPayload);
  sqlite3_free(pCur);
  check("payload copies release allocations", sqlite3_memory_used()==nBefore);
payload_done:
  check("shutdown payload allocator", sqlite3_shutdown()==SQLITE_OK);
  check("restore payload allocator",
      sqlite3_config(SQLITE_CONFIG_MALLOC, &payloadAllocator)==SQLITE_OK);
}

static void execSql(sqlite3 *db, const char *zSql){
  check(zSql, dlExecSql(db, zSql)==SQLITE_OK);
}

static i64 indexCacheBytes(const ChunkStore *cs){
  return cs->pIndexCache ? cs->pIndexCache->nByte : 0;
}

static sqlite3_int64 cacheBytes(ProllyCache *pCache){
  ProllyCacheEntry *p;
  int nShared = 0;
  int bWideOutside = 0;
  sqlite3_int64 nInternal = 0;
  sqlite3_int64 nWideFull = 0;
  sqlite3_int64 nCVByte = 0;
  sqlite3_int64 n = sqlite3_msize(pCache->aBucket);
  for(p=pCache->lruHead.pLruNext; p!=&pCache->lruTail; p=p->pLruNext){
    sqlite3_int64 nCV = (p->aChunkCV && !p->bInlineCV)
                      ? sqlite3_msize(p->aChunkCV) : 0;
    if( p->aChunkCV ) nCVByte += p->bInlineCV ? (sqlite3_int64)p->nChunkCV*32 : nCV;
    if( p->pPacked ) nShared++;
    if( p->bWideFull ){
      bWideOutside = 1;
      nWideFull += sqlite3_msize(p) + (p->pBorrow ? 0 : sqlite3_msize(p->pData))
                 + sqlite3_msize(p->pPacked) + nCV;
    }
    n += sqlite3_msize(p) + (p->pBorrow ? 0 : sqlite3_msize(p->pData))
       + sqlite3_msize(p->pPacked) + sqlite3_msize(p->apChild) + nCV;
  }
  for(p=pCache->rowHead.pLruNext; p!=&pCache->rowTail; p=p->pLruNext){
    sqlite3_int64 nCV = (p->aChunkCV && !p->bInlineCV)
                      ? sqlite3_msize(p->aChunkCV) : 0;
    if( p->aChunkCV ) nCVByte += p->bInlineCV ? (sqlite3_int64)p->nChunkCV*32 : nCV;
    if( p->pPacked ) nShared++;
    if( p->bWideFull ){
      bWideOutside = 1;
      nWideFull += sqlite3_msize(p) + (p->pBorrow ? 0 : sqlite3_msize(p->pData))
                 + sqlite3_msize(p->pPacked) + nCV;
    }
    n += sqlite3_msize(p) + (p->pBorrow ? 0 : sqlite3_msize(p->pData))
       + sqlite3_msize(p->pPacked) + sqlite3_msize(p->apChild) + nCV;
  }
  for(p=pCache->wideHead.pLruNext; p!=&pCache->wideTail; p=p->pLruNext){
    sqlite3_int64 nCV = (p->aChunkCV && !p->bInlineCV)
                      ? sqlite3_msize(p->aChunkCV) : 0;
    sqlite3_int64 nEntry = sqlite3_msize(p)
                         + (p->pBorrow ? 0 : sqlite3_msize(p->pData))
                         + sqlite3_msize(p->pPacked) + nCV;
    if( p->aChunkCV ) nCVByte += p->bInlineCV ? (sqlite3_int64)p->nChunkCV*32 : nCV;
    if( p->pPacked ) nShared++;
    if( p->bWideFull ) nWideFull += nEntry;
    else bWideOutside = 1;
    n += sqlite3_msize(p) + (p->pBorrow ? 0 : sqlite3_msize(p->pData))
       + sqlite3_msize(p->pPacked) + sqlite3_msize(p->apChild) + nCV;
  }
  for(p=pCache->prefixHead.pLruNext; p!=&pCache->prefixTail; p=p->pLruNext){
    sqlite3_int64 nCV = (p->aChunkCV && !p->bInlineCV)
                      ? sqlite3_msize(p->aChunkCV) : 0;
    if( p->aChunkCV ) nCVByte += p->bInlineCV ? (sqlite3_int64)p->nChunkCV*32 : nCV;
    if( p->pPacked ) nShared++;
    if( p->bWideFull ){
      bWideOutside = 1;
      nWideFull += sqlite3_msize(p) + (p->pBorrow ? 0 : sqlite3_msize(p->pData))
                 + sqlite3_msize(p->pPacked) + nCV;
    }
    n += sqlite3_msize(p) + (p->pBorrow ? 0 : sqlite3_msize(p->pData))
       + sqlite3_msize(p->pPacked) + sqlite3_msize(p->apChild) + nCV;
  }
  for(p=pCache->internalHead.pLruNext; p!=&pCache->internalTail;
      p=p->pLruNext){
    sqlite3_int64 nCV = (p->aChunkCV && !p->bInlineCV)
                      ? sqlite3_msize(p->aChunkCV) : 0;
    if( p->aChunkCV ) nCVByte += p->bInlineCV ? (sqlite3_int64)p->nChunkCV*32 : nCV;
    if( p->bWideFull ){
      bWideOutside = 1;
      nWideFull += sqlite3_msize(p) + (p->pBorrow ? 0 : sqlite3_msize(p->pData))
                 + sqlite3_msize(p->pPacked) + nCV;
    }
    nInternal += sqlite3_msize(p) + (p->pBorrow ? 0 : sqlite3_msize(p->pData))
               + sqlite3_msize(p->apChild) + nCV;
  }
  n += nInternal;
  check("shared-prefix entry count", nShared==pCache->nSharedPrefix);
  check("internal node byte count", nInternal==pCache->nInternal);
  check("wide-full entries stay on wide list", !bWideOutside);
  check("wide-full byte count", nWideFull==pCache->nWideFull);
  check("CV byte count", nCVByte==pCache->nCVByte);
  return n;
}

static sqlite3_int64 combinedCacheBytes(sqlite3 *db){
  return cacheBytes(doltliteGetCache(db))
       + indexCacheBytes(doltliteGetChunkStore(db));
}

static int budgetMatches(sqlite3 *db, sqlite3_int64 nByte){
  ProllyCache *pCache = doltliteGetCache(db);
  ChunkStore *pStore = doltliteGetChunkStore(db);
  return pCache->nMaxByte<=nByte && pCache->nMaxByte>=nByte-nByte/5*4
      && pCache->nMaxByte>=nByte-csIndexCacheBudgetFor(pStore, nByte)
      && combinedCacheBytes(db)<=nByte;
}

static void testReload(sqlite3 *db){
  ChunkStore *cs = doltliteGetChunkStore(db);
  int nSlot = cs->nIndexCacheSlot;
  int rc = chunkStoreLockAndRefresh(cs);
  check("lock for cache reload", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) return;
  rc = csReloadFromDiskPreservingLocalRefs(cs);
  chunkStoreUnlock(cs);
  check("reload cached store", rc==SQLITE_OK);
  check("reload preserves configured index cache slots", cs->nIndexCacheSlot==nSlot);
  check("reload discards differently sized index cache", indexCacheBytes(cs)==0);
}

static void scan(sqlite3 *db){
  sqlite3_stmt *p = 0;
  check("prepare scan", sqlite3_prepare_v2(db,
      "SELECT count(v), sum(length(v)), sum(id),"
      " sum(v=printf('%0100d',id)) FROM t", -1, &p, 0)
      ==SQLITE_OK);
  check("scan result", sqlite3_step(p)==SQLITE_ROW
      && sqlite3_column_int(p, 0)==100000
      && sqlite3_column_int(p, 1)==10000000
      && sqlite3_column_int64(p, 2)==5000050000LL
      && sqlite3_column_int(p, 3)==100000);
  check("finish scan", sqlite3_finalize(p)==SQLITE_OK);
}

static const sqlite3_io_methods *pReadMethods;
static int nRead;
static i64 nReadBytes;
static int nBatchRead;
static int eReadFault;
static i64 iReadAheadFault = -1;

/* Reads at or past the logical end probe the zero tail for a peer's commit;
** they fetch no chunk, which is what the cache checks count. */
static i64 iReadContentEnd = LARGEST_INT64;

static int countedRead(sqlite3_file *pFile, void *pData, int n, sqlite3_int64 off){
  int rc;
  if( off>=iReadContentEnd ) return pReadMethods->xRead(pFile, pData, n, off);
  nRead++;
  nReadBytes += n;
  if( n>16384 ){
    nBatchRead++;
    if( eReadFault==1 ) return SQLITE_IOERR_READ;
  }
  rc = pReadMethods->xRead(pFile, pData, n, off);
  if( rc==SQLITE_OK && iReadAheadFault>=off && iReadAheadFault-off<n ){
    ((u8*)pData)[iReadAheadFault-off] ^= 1;
  }
  if( rc==SQLITE_OK && n>16384 ){
    if( eReadFault==2 ) ((u8*)pData)[0] ^= 1;
    if( eReadFault==3 ) ((u8*)pData)[n-1] ^= 1;
  }
  return rc;
}

static void clearNodes(ProllyCache *pCache){
  sqlite3_int64 nBudget = pCache->nMaxByte;
  prollyCacheSetBudget(pCache, 4096);
  prollyCacheSetBudget(pCache, nBudget);
  nRead = nBatchRead = 0;
}

static void testReadAhead(sqlite3 *db){
  ProllyCache *pCache = doltliteGetCache(db);
  ChunkStore *pStore = doltliteGetChunkStore(db);
  ProllyCacheEntry *pEntry;
  sqlite3_io_methods methods;
  sqlite3_stmt *p = 0;
  char zSql[200];
  i64 boundary = 0;
  int nLeaf = 0;
  int i;

  for(pEntry=pCache->lruHead.pLruNext; pEntry!=&pCache->lruTail;
      pEntry=pEntry->pLruNext){
    ProllyNode *pNode = &pEntry->node;
    if( pNode->level==0 && pNode->nItems>0
     && (pNode->flags & PROLLY_NODE_INTKEY)!=0 ){
      i64 key = prollyNodeIntKey(pNode, pNode->nItems-1);
      nLeaf++;
      if( key>20000 && key<90000 ) boundary = key;
    }
  }
  check("read-ahead fixture spans many leaves", nLeaf>100 && boundary>0);
  pReadMethods = pStore->file.pFile->pMethods;
  methods = *pReadMethods;
  methods.xRead = countedRead;
  pStore->file.pFile->pMethods = &methods;
  clearNodes(pCache);
  scan(db);
  check("scan batches adjacent leaf reads", nBatchRead>0 && nRead<nLeaf/2);
  nRead = nBatchRead = 0;
  scan(db);
  check("cached scan needs no read-ahead", nBatchRead==0);

  clearNodes(pCache);
  check("prepare point read", sqlite3_prepare_v2(db,
      "SELECT length(v) FROM t WHERE id=50000", -1, &p, 0)==SQLITE_OK);
  check("point read result", sqlite3_step(p)==SQLITE_ROW
      && sqlite3_column_int(p, 0)==100);
  check("finish point read", sqlite3_finalize(p)==SQLITE_OK);
  check("point read avoids read-ahead", nBatchRead==0);

  clearNodes(pCache);
  sqlite3_snprintf(sizeof(zSql), zSql,
      "SELECT count(v), sum(length(v)) FROM t WHERE id BETWEEN %lld AND %lld",
      boundary, boundary+1);
  check("prepare short range", sqlite3_prepare_v2(db, zSql, -1, &p, 0)
      ==SQLITE_OK);
  check("short range crosses leaf boundary", sqlite3_step(p)==SQLITE_ROW
      && sqlite3_column_int(p, 0)==2 && sqlite3_column_int(p, 1)==200);
  check("finish short range", sqlite3_finalize(p)==SQLITE_OK);
  check("short range avoids read-ahead", nBatchRead==0);

  for(i=1; i<=3; i++){
    clearNodes(pCache);
    eReadFault = i;
    scan(db);
    check("speculative read failure falls back", nBatchRead>0);
    check("read-ahead obeys cache budget", pCache->nByte<=pCache->nMaxByte);
  }
  eReadFault = 0;
  execSql(db, "PRAGMA cache_size=-64");
  nRead = nBatchRead = 0;
  scan(db);
  check("small cache avoids read-ahead", nBatchRead==0);
  check("small scan stays within budget", pCache->nByte<=pCache->nMaxByte);
  pStore->file.pFile->pMethods = pReadMethods;
  execSql(db, "PRAGMA cache_size=-65536");
}

typedef struct ReadAheadCheck ReadAheadCheck;
struct ReadAheadCheck {
  ProllyCache *pCache;
  ProllyHash *aHash;
  int nCached;
  int nRead;
  int seen;
  int bEvict;
};

static int readAheadCached(void *pCtx, const ProllyHash *pHash){
  ReadAheadCheck *p = pCtx;
  ProllyCacheEntry *pEntry = prollyCacheGetForScan(p->pCache, pHash);
  if( !pEntry ) return 0;
  p->nCached++;
  prollyCacheRelease(p->pCache, pEntry);
  return 1;
}

static int readAheadReceived(
  void *pCtx, const ProllyHash *pHash, const u8 *pData, int nData
){
  ReadAheadCheck *p = pCtx;
  ProllyHash actual;
  int i;
  prollyHashCompute(pData, nData, &actual);
  check("read-ahead delivers verified bytes", prollyHashCompare(&actual, pHash)==0);
  p->nRead++;
  for(i=0; i<4; i++){
    if( prollyHashCompare(pHash, &p->aHash[i])==0 ) p->seen |= 1<<i;
  }
  if( p->bEvict ) prollyCacheShrink(p->pCache);
  return SQLITE_OK;
}

static void testCachedReadAhead(sqlite3 *db){
  ProllyCache *pCache = doltliteGetCache(db);
  ChunkStore *pStore = doltliteGetChunkStore(db);
  ProllyCacheEntry *pEntry;
  ChunkIndexEntry aEntry[4];
  ProllyHash aHash[4];
  sqlite3_io_methods methods;
  ReadAheadCheck ctx;
  int nHash = 0;
  int rc;
  int i;

  scan(db);
  for(pEntry=pCache->internalHead.pLruNext; pEntry!=&pCache->internalTail;
      pEntry=pEntry->pLruNext){
    if( pEntry->node.level!=1 || pEntry->node.nItems<4 ) continue;
    for(i=0; i<4; i++){
      int found = 0;
      prollyNodeChildHash(&pEntry->node, i, &aHash[i]);
      rc = csIndexLookup(pStore, &aHash[i], &aEntry[i], &found);
      if( rc!=SQLITE_OK || !found ) break;
      if( i>0 && (aEntry[i].offset<aEntry[i-1].offset+aEntry[i-1].size+4
       || aEntry[i].offset>aEntry[i-1].offset+aEntry[i-1].size+4
                                  +CS_WAL_CHUNK_HDR_SIZE) ) break;
      if( aEntry[i].offset+aEntry[i].size+4-aEntry[0].offset
          >CHUNK_READ_BATCH_BYTES ) break;
    }
    if( i==4 ){ nHash = 4; break; }
  }
  check("find adjacent read-ahead leaves", nHash==4);
  if( nHash!=4 ) return;
  pReadMethods = pStore->file.pFile->pMethods;
  methods = *pReadMethods;
  methods.xRead = countedRead;
  pStore->file.pFile->pMethods = &methods;

  prollyCacheShrink(pCache);
  rc = prollyLoadNode(pStore, pCache, &aHash[1], &pEntry);
  check("cache one read-ahead leaf", rc==SQLITE_OK);
  if( pEntry ) prollyCacheRelease(pCache, pEntry);
  for(i=0; i<3; i++){
    memset(&ctx, 0, sizeof(ctx));
    ctx.pCache = pCache;
    ctx.aHash = aHash;
    iReadAheadFault = i==0 ? -1 : aEntry[1].offset+(i==2 ? 4 : 0);
    rc = chunkStoreReadAhead(pStore, aHash, nHash,
                            readAheadCached, readAheadReceived, &ctx);
    check("cached leaf is not consumed from read-ahead", rc==SQLITE_OK
        && ctx.nCached==1 && ctx.nRead==3 && ctx.seen==13);
  }
  for(i=0; i<2; i++){
    memset(&ctx, 0, sizeof(ctx));
    ctx.pCache = pCache;
    ctx.aHash = aHash;
    iReadAheadFault = aEntry[2].offset+(i ? 4 : 0);
    rc = chunkStoreReadAhead(pStore, aHash, nHash,
                            readAheadCached, readAheadReceived, &ctx);
    check("uncached read-ahead corruption never reaches callback",
          rc==SQLITE_CORRUPT && ctx.nCached==1 && ctx.nRead==1
          && ctx.seen==1);
  }
  iReadAheadFault = -1;
  memset(&ctx, 0, sizeof(ctx));
  ctx.pCache = pCache;
  ctx.aHash = aHash;
  ctx.bEvict = 1;
  rc = chunkStoreReadAhead(pStore, aHash, nHash,
                          readAheadCached, readAheadReceived, &ctx);
  check("recheck cached leaf after earlier callback evicts it", rc==SQLITE_OK
      && ctx.nCached==0 && ctx.nRead==4 && ctx.seen==15);
  check("read-ahead cache accounting", pCache->nByte==cacheBytes(pCache)
      && pCache->nByte<=pCache->nMaxByte);
  pStore->file.pFile->pMethods = pReadMethods;
}

static void pointReads(sqlite3 *db){
  sqlite3_stmt *p = 0;
  check("prepare hot point reads", sqlite3_prepare_v2(db,
      "WITH RECURSIVE c(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM c"
      " WHERE i<200) SELECT sum(v=printf('%0100d',id)) FROM c JOIN t"
      " ON t.id=1+(i*313)%100000", -1, &p, 0)==SQLITE_OK);
  check("hot point results", sqlite3_step(p)==SQLITE_ROW
      && sqlite3_column_int(p, 0)==200);
  check("finish hot point reads", sqlite3_finalize(p)==SQLITE_OK);
}

static void smallScan(sqlite3 *db){
  sqlite3_stmt *p = 0;
  check("prepare small scan", sqlite3_prepare_v2(db,
      "SELECT count(*),sum(v=printf('%0100d',id)) FROM small", -1,
      &p, 0)==SQLITE_OK);
  check("small scan results", sqlite3_step(p)==SQLITE_ROW
      && sqlite3_column_int(p, 0)==5000
      && sqlite3_column_int(p, 1)==5000);
  check("finish small scan", sqlite3_finalize(p)==SQLITE_OK);
}

static void rangeScan(sqlite3 *db){
  sqlite3_stmt *p = 0;
  check("prepare bounded range", sqlite3_prepare_v2(db,
      "SELECT count(*),sum(v=printf('%0100d',id)) FROM t"
      " WHERE id BETWEEN 90001 AND 95000", -1, &p, 0)==SQLITE_OK);
  check("bounded range results", sqlite3_step(p)==SQLITE_ROW
      && sqlite3_column_int(p, 0)==5000
      && sqlite3_column_int(p, 1)==5000);
  check("finish bounded range", sqlite3_finalize(p)==SQLITE_OK);
}

static void testLargeScans(sqlite3 *db){
  ProllyCache *pCache = doltliteGetCache(db);
  ChunkStore *pStore = doltliteGetChunkStore(db);
  sqlite3_io_methods methods;
  int nCold;
  int nPoint;

  execSql(db, "CREATE TABLE small(id INTEGER PRIMARY KEY, v TEXT);"
      "INSERT INTO small SELECT * FROM t WHERE id<=5000");
  execSql(db, "PRAGMA cache_size=-2000");
  pReadMethods = pStore->file.pFile->pMethods;
  methods = *pReadMethods;
  methods.xRead = countedRead;
  pStore->file.pFile->pMethods = &methods;
  iReadContentEnd = pStore->file.iFileSize;

  clearNodes(pCache);
  scan(db);
  clearNodes(pCache);
  scan(db);
  nCold = nRead;
  nRead = 0;
  scan(db);
  check("large scan reuses part of previous pass", nCold>0
      && nRead<nCold*95/100);
  check("large scan accounting", cacheBytes(pCache)==pCache->nByte
      && budgetMatches(db, 2000*1024));

  clearNodes(pCache);
  pointReads(db);
  nPoint = nRead;
  pointReads(db);
  scan(db);
  nRead = 0;
  pointReads(db);
  check("large scan preserves hot point leaves", nPoint>0
      && nRead<nPoint/4);
  smallScan(db);
  nRead = 0;
  smallScan(db);
  check("small table still fills cache after large scan", nRead==0);
  scan(db);
  nRead = 0;
  smallScan(db);
  check("large scan preserves small table", nRead==0);
  rangeScan(db);
  nRead = 0;
  rangeScan(db);
  check("bounded range still fills cache", nRead==0);
  check("mixed scan accounting", cacheBytes(pCache)==pCache->nByte
      && budgetMatches(db, 2000*1024));
  pStore->file.pFile->pMethods = pReadMethods;
  iReadContentEnd = LARGEST_INT64;
  execSql(db, "PRAGMA cache_size=-65536");
}

static void testNearBudgetScans(sqlite3 *db){
  ProllyCache *pCache = doltliteGetCache(db);
  ChunkStore *pStore = doltliteGetChunkStore(db);
  sqlite3_io_methods methods;
  int nCold;

  execSql(db, "PRAGMA cache_size=-8192");
  pReadMethods = pStore->file.pFile->pMethods;
  methods = *pReadMethods;
  methods.xRead = countedRead;
  pStore->file.pFile->pMethods = &methods;
  clearNodes(pCache);
  scan(db);
  nCold = nRead;
  nRead = 0;
  scan(db);
  check("scan just beyond cache budget reuses previous pass", nCold>0
      && nRead<nCold*3/4);
  check("near-budget scan accounting", cacheBytes(pCache)==pCache->nByte
      && budgetMatches(db, 8192*1024));
  pStore->file.pFile->pMethods = pReadMethods;
  execSql(db, "PRAGMA cache_size=-65536");
}

static void wideScalarScan(sqlite3 *db){
  sqlite3_stmt *p = 0;
  check("prepare wide scalar scan", sqlite3_prepare_v2(db,
      "SELECT sum(v),sum(length(b)) FROM wide NOT INDEXED", -1, &p, 0)
      ==SQLITE_OK);
  check("wide scalar result", sqlite3_step(p)==SQLITE_ROW
      && sqlite3_column_int(p, 0)==32896
      && sqlite3_column_int(p, 1)==4194304);
  check("finish wide scalar scan", sqlite3_finalize(p)==SQLITE_OK);
}

static void testWidePrefixes(sqlite3 *db){
  ProllyCache *pCache = doltliteGetCache(db);
  ChunkStore *pStore = doltliteGetChunkStore(db);
  sqlite3_io_methods methods;
  sqlite3_stmt *p = 0;
  int nCold;
  int i;
  execSql(db, "CREATE TABLE wide(id TEXT PRIMARY KEY,v INTEGER,b BLOB,tail TEXT);"
      "WITH RECURSIVE c(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM c WHERE i<256)"
      " INSERT INTO wide SELECT printf('%08d',i),i,"
      " CAST(printf('%016384d',i) AS BLOB),printf('tail-%d',i) FROM c;"
      " PRAGMA cache_size=-512");
  pReadMethods = pStore->file.pFile->pMethods;
  methods = *pReadMethods;
  methods.xRead = countedRead;
  pStore->file.pFile->pMethods = &methods;
  clearNodes(pCache);
  execSql(db, "SELECT sum(v) FROM (SELECT v FROM wide ORDER BY id DESC)");
  execSql(db, "SELECT sum(v) FROM (SELECT v FROM wide ORDER BY id DESC)");
  nRead = 0;
  execSql(db, "SELECT sum(v) FROM (SELECT v FROM wide ORDER BY id DESC)");
  check("backward scan retains wide prefixes", nRead==0);
  clearNodes(pCache);
  execSql(db, "WITH RECURSIVE c(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM c"
      " WHERE i<512) SELECT sum((SELECT v FROM wide"
      " WHERE id=printf('%08d',1+(i*313)%256))) FROM c");
  nRead = 0;
  execSql(db, "WITH RECURSIVE c(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM c"
      " WHERE i<512) SELECT sum((SELECT v FROM wide"
      " WHERE id=printf('%08d',1+(i*313)%256))) FROM c");
  check("point lookups retain wide prefixes", nRead==0);
  clearNodes(pCache);
  wideScalarScan(db);
  nCold = nRead;
  nRead = 0;
  wideScalarScan(db);
  check("wide scalar scan retains prefixes without rereading payloads",
        nCold>0 && nRead==0);
  check("prefix cache accounting", cacheBytes(pCache)==pCache->nByte
      && budgetMatches(db, 512*1024));
  for(i=0; i<3; i++){
    execSql(db, "BEGIN; UPDATE wide SET tail=tail||'-pending' WHERE v%2=0");
    nRead = 0;
    wideScalarScan(db);
    check("updates retain prefixes for the first scalar scan", nRead==0);
    check("updated prefix cache accounting", cacheBytes(pCache)==pCache->nByte
        && budgetMatches(db, 512*1024));
    execSql(db, "ROLLBACK");
  }
  check("prepare pinned prefix scan", sqlite3_prepare_v2(db,
      "SELECT id,v FROM wide ORDER BY id", -1, &p, 0)==SQLITE_OK);
  check("pin prefix row", sqlite3_step(p)==SQLITE_ROW
      && sqlite3_column_int(p, 1)==1);
  execSql(db, "SELECT sum(b=CAST(printf('%016384d',v) AS BLOB)) FROM wide");
  execSql(db, "PRAGMA shrink_memory; PRAGMA cache_size=0");
  for(i=2; sqlite3_step(p)==SQLITE_ROW; i++){
    if( sqlite3_column_int(p, 1)!=i ) break;
  }
  check("pinned prefixes survive full reads and cache shrink", i==257);
  check("finish pinned prefix scan", sqlite3_finalize(p)==SQLITE_OK);
  check("prefix cache shrinks to minimum", budgetMatches(db, 4096));
  execSql(db, "PRAGMA cache_size=-512");
  wideScalarScan(db);
  check("prepare full wide values", sqlite3_prepare_v2(db,
      "SELECT sum(b=CAST(printf('%016384d',v) AS BLOB)),"
      " sum(tail=printf('tail-%d',v)) FROM wide", -1, &p, 0)==SQLITE_OK);
  check("reload nonzero payloads and columns beyond prefix",
      sqlite3_step(p)==SQLITE_ROW && sqlite3_column_int(p, 0)==256
      && sqlite3_column_int(p, 1)==256);
  check("finish full wide values", sqlite3_finalize(p)==SQLITE_OK);
  wideScalarScan(db);
  wideScalarScan(db);
  eReadFault = 1;
  check("prepare failing full value", sqlite3_prepare_v2(db,
      "SELECT hex(b) FROM wide WHERE id='00000128'", -1, &p, 0)==SQLITE_OK);
  check("prefix fallback propagates read errors", sqlite3_step(p)==SQLITE_IOERR);
  sqlite3_finalize(p);
  eReadFault = 0;
  eReadFault = 3;
  check("prepare corrupt full value", sqlite3_prepare_v2(db,
      "SELECT hex(b) FROM wide WHERE id='00000128'", -1, &p, 0)==SQLITE_OK);
  check("prefix fallback verifies the entire chunk",
        sqlite3_step(p)==SQLITE_CORRUPT);
  sqlite3_finalize(p);
  eReadFault = 0;
  pStore->file.pFile->pMethods = pReadMethods;
  execSql(db, "DROP TABLE wide; PRAGMA cache_size=-65536");
}

static void testWidePrefixPressure(sqlite3 *db){
  ProllyCache *pCache = doltliteGetCache(db);
  ChunkStore *pStore = doltliteGetChunkStore(db);
  sqlite3_io_methods methods;
  sqlite3_stmt *p = 0;
  int i, nCold;
  execSql(db, "CREATE TABLE wide_pressure(id TEXT PRIMARY KEY,v INTEGER,"
      " pad TEXT,b BLOB,tail TEXT);"
      "WITH RECURSIVE c(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM c WHERE i<4096)"
      " INSERT INTO wide_pressure SELECT printf('%016x',i),i,"
      " printf('%080d',i),CAST(printf('%016384d',i) AS BLOB),"
      " printf('tail-%d',i) FROM c; PRAGMA cache_size=-1024");
  pReadMethods = pStore->file.pFile->pMethods;
  methods = *pReadMethods;
  methods.xRead = countedRead;
  pStore->file.pFile->pMethods = &methods;
  clearNodes(pCache);
  nCold = 0;
  for(i=0; i<3; i++){
    nRead = 0;
    check("prepare pressure scan", sqlite3_prepare_v2(db,
        "SELECT sum(v),sum(length(b)) FROM wide_pressure", -1, &p, 0)
        ==SQLITE_OK);
    check("pressure scan result", sqlite3_step(p)==SQLITE_ROW
        && sqlite3_column_int(p, 0)==8390656
        && sqlite3_column_int(p, 1)==67108864);
    check("finish pressure scan", sqlite3_finalize(p)==SQLITE_OK);
    if( i==0 ) nCold = nRead;
  }
  check("wide prefix rescans never exceed a cold scan", nCold>0 && nRead<=nCold);
  check("compacted prefix accounting", cacheBytes(pCache)==pCache->nByte
      && budgetMatches(db, 1024*1024));
  for(i=0; i<3; i++){
    nRead = 0;
    check("prepare larger prefix scan", sqlite3_prepare_v2(db,
        "SELECT sum(pad=printf('%080d',v)) FROM wide_pressure", -1, &p, 0)
        ==SQLITE_OK);
    check("larger prefix scan result", sqlite3_step(p)==SQLITE_ROW
        && sqlite3_column_int(p, 0)==4096);
    check("finish larger prefix scan", sqlite3_finalize(p)==SQLITE_OK);
  }
  check("prefix fallback rescans never exceed a cold scan", nRead<=nCold);
  check("prepare compacted prefix fallback", sqlite3_prepare_v2(db,
      "SELECT sum(pad=printf('%080d',v)),"
      " sum(b=CAST(printf('%016384d',v) AS BLOB)),"
      " sum(tail=printf('tail-%d',v)) FROM wide_pressure", -1, &p, 0)
      ==SQLITE_OK);
  check("compacted prefixes reload complete rows", sqlite3_step(p)==SQLITE_ROW
      && sqlite3_column_int(p, 0)==4096 && sqlite3_column_int(p, 1)==4096
      && sqlite3_column_int(p, 2)==4096);
  check("finish compacted prefix fallback", sqlite3_finalize(p)==SQLITE_OK);
  execSql(db, "PRAGMA cache_size=-4096");
  clearNodes(pCache);
  for(i=0; i<3; i++){
    nRead = 0;
    execSql(db, "SELECT sum(pad=printf('%080d',v)) FROM wide_pressure");
  }
  check("larger prefixes survive without pressure", nRead==0);
  pStore->file.pFile->pMethods = pReadMethods;
  execSql(db, "DROP TABLE wide_pressure; PRAGMA cache_size=-65536");
}

static void narrowScalarScan(sqlite3 *db, int nPayload){
  sqlite3_stmt *p = 0;
  check("prepare narrow scalar scan", sqlite3_prepare_v2(db,
      "SELECT sum(v),sum(length(b)) FROM narrow NOT INDEXED",
      -1, &p, 0)==SQLITE_OK);
  check("narrow scalar result", sqlite3_step(p)==SQLITE_ROW
      && sqlite3_column_int(p, 0)==8390656
      && sqlite3_column_int(p, 1)==4096*nPayload);
  check("finish narrow scalar scan", sqlite3_finalize(p)==SQLITE_OK);
}

static void testNarrowPrefixes(sqlite3 *db, const char *zKey, int nPayload){
  ProllyCache *pCache = doltliteGetCache(db);
  ChunkStore *pStore = doltliteGetChunkStore(db);
  sqlite3_io_methods methods;
  sqlite3_stmt *p = 0;
  char *zSql = sqlite3_mprintf(
      "CREATE TABLE narrow(id %s PRIMARY KEY,v INTEGER,b BLOB,tail TEXT);"
      "WITH RECURSIVE c(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM c WHERE i<4096)"
      " INSERT INTO narrow SELECT i,i,CAST(printf('%%0*d',%d,i) AS BLOB),"
      " printf('tail-%%d',i) FROM c; PRAGMA cache_size=-512", zKey, nPayload);
  int nCold;
  execSql(db, zSql);
  sqlite3_free(zSql);
  pReadMethods = pStore->file.pFile->pMethods;
  methods = *pReadMethods;
  methods.xRead = countedRead;
  pStore->file.pFile->pMethods = &methods;
  clearNodes(pCache);
  narrowScalarScan(db, nPayload);
  nCold = nRead;
  narrowScalarScan(db, nPayload);
  nRead = 0;
  narrowScalarScan(db, nPayload);
  check("narrow prefixes retain metadata without payload reads",
      nCold>0 && nRead==0);
  check("narrow prefix cache accounting", cacheBytes(pCache)==pCache->nByte
      && budgetMatches(db, 512*1024));
  zSql = sqlite3_mprintf(
      "SELECT sum(b=CAST(printf('%%0*d',%d,v) AS BLOB)),"
      " sum(tail=printf('tail-%%d',v)) FROM narrow", nPayload);
  check("prepare narrow full values", sqlite3_prepare_v2(db, zSql,
      -1, &p, 0)==SQLITE_OK);
  sqlite3_free(zSql);
  check("narrow full values and trailing columns", sqlite3_step(p)==SQLITE_ROW
      && sqlite3_column_int(p, 0)==4096 && sqlite3_column_int(p, 1)==4096);
  check("finish narrow full values", sqlite3_finalize(p)==SQLITE_OK);
  pStore->file.pFile->pMethods = pReadMethods;
  execSql(db, "DROP TABLE narrow; PRAGMA cache_size=-65536");
}

static i64 scanAfterDeleteBytes(sqlite3 *db){
  sqlite3_stmt *p = 0;
  nReadBytes = 0;
  check("prepare scan after delete", sqlite3_prepare_v2(db,
      "SELECT count(*),sum(length(payload)) FROM read_ahead_delete"
      " WHERE grp=12 OR seq%2=0", -1, &p, 0)==SQLITE_OK);
  check("scan after delete result", sqlite3_step(p)==SQLITE_ROW);
  check("finish scan after delete", sqlite3_finalize(p)==SQLITE_OK);
  return nReadBytes;
}

static void testReadAheadOutlivesPrefixes(sqlite3 *db){
  ProllyCache *pCache = doltliteGetCache(db);
  ChunkStore *pStore = doltliteGetChunkStore(db);
  sqlite3_io_methods methods;
  i64 nClean, nAfter = 0;
  int i;
  execSql(db,
      "CREATE TABLE read_ahead_delete(id TEXT PRIMARY KEY,seq INTEGER NOT NULL,"
      " grp INTEGER NOT NULL,payload BLOB NOT NULL);"
      "WITH RECURSIVE c(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM c WHERE i<16384)"
      " INSERT INTO read_ahead_delete SELECT printf('%016x',i),i,i%256,"
      " CAST(printf('%01024d',i) AS BLOB) FROM c;"
      "PRAGMA cache_size=-1024");
  pReadMethods = pStore->file.pFile->pMethods;
  methods = *pReadMethods;
  methods.xRead = countedRead;
  pStore->file.pFile->pMethods = &methods;
  clearNodes(pCache);
  scanAfterDeleteBytes(db);
  nClean = scanAfterDeleteBytes(db);
  for(i=0; i<2; i++){
    execSql(db, "BEGIN;DELETE FROM read_ahead_delete WHERE seq%2=0");
    nAfter = scanAfterDeleteBytes(db);
    execSql(db, "ROLLBACK");
  }
  check("read-ahead chunks outlive cached prefixes",
      nClean>0 && nAfter<nClean*5/4);
  check("read-ahead prefix accounting", cacheBytes(pCache)==pCache->nByte
      && budgetMatches(db, 1024*1024));
  pStore->file.pFile->pMethods = pReadMethods;
  execSql(db, "DROP TABLE read_ahead_delete; PRAGMA cache_size=-65536");
}

static int selectiveScanReads(sqlite3 *db){
  sqlite3_stmt *p = 0;
  nRead = 0;
  check("prepare scan beside selective write", sqlite3_prepare_v2(db,
      "SELECT count(*),sum(seq) FROM selective_write WHERE seq%32=0",
      -1, &p, 0)==SQLITE_OK);
  check("scan beside selective write result", sqlite3_step(p)==SQLITE_ROW
      && sqlite3_column_int(p, 0)==2048
      && sqlite3_column_int64(p, 1)==67141632);
  check("finish scan beside selective write", sqlite3_finalize(p)==SQLITE_OK);
  return nRead;
}

static void testSelectiveWriteKeepsScanPrefixes(sqlite3 *db){
  ProllyCache *pCache = doltliteGetCache(db);
  ChunkStore *pStore = doltliteGetChunkStore(db);
  sqlite3_io_methods methods;
  int i, nCold, nAfter = 0;
  execSql(db,
      "CREATE TABLE selective_write(id INTEGER PRIMARY KEY,seq INTEGER NOT NULL,"
      " grp INTEGER NOT NULL,v INTEGER NOT NULL,tag TEXT NOT NULL,"
      " payload BLOB NOT NULL);"
      "WITH RECURSIVE c(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM c WHERE i<65536)"
      " INSERT INTO selective_write SELECT i,i,i%256,(i*7919)%1000000,"
      " printf('tag-%08x',i%10000),CAST(printf('%0256d',i) AS BLOB) FROM c;"
      "PRAGMA cache_size=-4096");
  pReadMethods = pStore->file.pFile->pMethods;
  methods = *pReadMethods;
  methods.xRead = countedRead;
  pStore->file.pFile->pMethods = &methods;
  clearNodes(pCache);
  nCold = selectiveScanReads(db);
  for(i=0; i<3; i++){
    execSql(db, "BEGIN;UPDATE selective_write SET v=v+1 WHERE seq%32=0");
    check("selective write changes its rows", sqlite3_changes(db)==2048);
    nAfter = selectiveScanReads(db);
    execSql(db, "ROLLBACK");
  }
  check("selective write keeps the prefixes a later scan reuses",
      nCold>0 && nAfter*4<nCold);
  check("selective write prefix accounting", cacheBytes(pCache)==pCache->nByte
      && budgetMatches(db, 4096*1024));
  pStore->file.pFile->pMethods = pReadMethods;
  execSql(db, "DROP TABLE selective_write; PRAGMA cache_size=-65536");
}

static void testShortPrefixWriteScan(sqlite3 *db){
  ProllyCache *pCache = doltliteGetCache(db);
  ChunkStore *pStore = doltliteGetChunkStore(db);
  sqlite3_io_methods methods;
  sqlite3_stmt *p = 0;
  int i;
  execSql(db,
      "CREATE TABLE prefix_delete(id TEXT PRIMARY KEY,seq INTEGER NOT NULL,"
      " grp INTEGER NOT NULL,v INTEGER NOT NULL,tag TEXT NOT NULL,"
      " payload BLOB NOT NULL);"
      "WITH RECURSIVE c(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM c WHERE i<16384)"
      " INSERT INTO prefix_delete SELECT printf('%016x',i),i,i%256,"
      " (i*7919)%1000000,printf('tag-%08x',i%10000),"
      " CAST(printf('%0256d',i) AS BLOB) FROM c;"
      "CREATE INDEX prefix_delete_gv ON prefix_delete(grp,v);"
      "PRAGMA cache_size=-4096");
  pReadMethods = pStore->file.pFile->pMethods;
  methods = *pReadMethods;
  methods.xRead = countedRead;
  pStore->file.pFile->pMethods = &methods;
  clearNodes(pCache);
  for(i=0; i<3; i++){
    execSql(db, "BEGIN;DELETE FROM prefix_delete WHERE seq%32=0");
    nRead = nBatchRead = 0;
    execSql(db, "UPDATE prefix_delete SET v=v+1 WHERE seq%32=0");
    check("empty write scan changes no rows", sqlite3_changes(db)==0);
    nRead = nBatchRead = 0;
    execSql(db,
        "SELECT sum(payload=CAST(printf('%0256d',seq) AS BLOB))"
        " FROM prefix_delete");
    check("short prefix fallback preserves batched write-scan reads",
        nRead>0 && nBatchRead>nRead/2);
    check("prepare scan after prefix fallback", sqlite3_prepare_v2(db,
        "SELECT count(*),sum(v),sum(seq),sum(length(payload))"
        " FROM prefix_delete", -1, &p, 0)==SQLITE_OK);
    check("scan after prefix fallback result", sqlite3_step(p)==SQLITE_ROW
        && sqlite3_column_int(p, 0)==15872
        && sqlite3_column_int64(p, 1)==7924494656LL
        && sqlite3_column_int64(p, 2)==130023424
        && sqlite3_column_int(p, 3)==4063232);
    check("finish scan after prefix fallback", sqlite3_finalize(p)==SQLITE_OK);
    check("write-scan prefix accounting", cacheBytes(pCache)==pCache->nByte
        && budgetMatches(db, 4096*1024));
    execSql(db, "ROLLBACK");
  }
  pStore->file.pFile->pMethods = pReadMethods;
  execSql(db, "DROP TABLE prefix_delete; PRAGMA cache_size=-65536");
}

static void testElidedTextPkPrefix(sqlite3 *db){
  ProllyCache *pCache = doltliteGetCache(db);
  ChunkStore *pStore = doltliteGetChunkStore(db);
  sqlite3_io_methods methods;
  sqlite3_stmt *p = 0;
  int nCold;
  execSql(db,
      "CREATE TABLE elide_pk(id TEXT PRIMARY KEY, seq INTEGER NOT NULL,"
      " grp INTEGER NOT NULL, v INTEGER NOT NULL, tag TEXT NOT NULL,"
      " payload BLOB NOT NULL);"
      "WITH RECURSIVE c(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM c WHERE i<16384)"
      " INSERT INTO elide_pk SELECT printf('%016x',i),i,i%16,"
      " (i*7919)%1000000,printf('tag-%08x',i%10000),"
      " CAST(printf('%0256d',i) AS BLOB) FROM c;"
      "PRAGMA cache_size=-4096");
  pReadMethods = pStore->file.pFile->pMethods;
  methods = *pReadMethods;
  methods.xRead = countedRead;
  pStore->file.pFile->pMethods = &methods;
  clearNodes(pCache);
  check("prepare elided scalar scan", sqlite3_prepare_v2(db,
      "SELECT sum(seq),sum(id=printf('%016x',seq)),sum(length(payload))"
      " FROM elide_pk NOT INDEXED", -1, &p, 0)==SQLITE_OK);
  check("elided scalar result", sqlite3_step(p)==SQLITE_ROW
      && sqlite3_column_int64(p, 0)==134225920
      && sqlite3_column_int(p, 1)==16384
      && sqlite3_column_int(p, 2)==4194304);
  check("finish elided scalar scan", sqlite3_finalize(p)==SQLITE_OK);
  nCold = nRead;
  nRead = 0;
  check("prepare warm elided scalar scan", sqlite3_prepare_v2(db,
      "SELECT sum(seq),sum(id=printf('%016x',seq)),sum(length(payload))"
      " FROM elide_pk NOT INDEXED", -1, &p, 0)==SQLITE_OK);
  check("warm elided scalar result", sqlite3_step(p)==SQLITE_ROW
      && sqlite3_column_int64(p, 0)==134225920
      && sqlite3_column_int(p, 1)==16384
      && sqlite3_column_int(p, 2)==4194304);
  check("finish warm elided scalar scan", sqlite3_finalize(p)==SQLITE_OK);
  check("elided text key reaches seq without rereading", nCold>0 && nRead==0);
  execSql(db, "DROP TABLE elide_pk");
  execSql(db,
      "CREATE TABLE elide_pk(id TEXT PRIMARY KEY, seq INTEGER NOT NULL,"
      " grp INTEGER NOT NULL, v INTEGER NOT NULL, tag TEXT NOT NULL,"
      " payload BLOB NOT NULL);"
      "WITH RECURSIVE c(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM c WHERE i<65536)"
      " INSERT INTO elide_pk SELECT printf('%016x',i),i,CASE WHEN i%10<9 THEN 0 ELSE i%16 END,"
      " (i*7919)%1000000,printf('tag-%08x',i%10000),"
      " CAST(printf('%0256d',i) AS BLOB) FROM c;"
      "CREATE INDEX elide_g ON elide_pk(grp);"
      "PRAGMA cache_size=-4096");
  clearNodes(pCache);
  execSql(db, "BEGIN; DELETE FROM elide_pk WHERE seq%8=0");
  execSql(db, "UPDATE elide_pk SET tag=printf('updated-%08x',seq) WHERE seq%8=0");
  check("empty update after delete changes no rows", sqlite3_changes(db)==0);
  execSql(db, "ROLLBACK");
  check("prepare 64k scalar", sqlite3_prepare_v2(db,
      "SELECT sum(seq),sum(id=printf('%016x',seq)) FROM elide_pk NOT INDEXED",
      -1, &p, 0)==SQLITE_OK);
  check("64k scalar", sqlite3_step(p)==SQLITE_ROW
      && sqlite3_column_int64(p, 0)==2147516416LL
      && sqlite3_column_int(p, 1)==65536);
  check("finish 64k scalar", sqlite3_finalize(p)==SQLITE_OK);
  check("prepare 64k scalar warm", sqlite3_prepare_v2(db,
      "SELECT sum(seq),sum(id=printf('%016x',seq)) FROM elide_pk NOT INDEXED",
      -1, &p, 0)==SQLITE_OK);
  check("64k scalar warm", sqlite3_step(p)==SQLITE_ROW
      && sqlite3_column_int64(p, 0)==2147516416LL
      && sqlite3_column_int(p, 1)==65536);
  check("finish 64k scalar warm", sqlite3_finalize(p)==SQLITE_OK);
  check("prepare payload past the elided prefix", sqlite3_prepare_v2(db,
      "SELECT sum(payload=CAST(printf('%0256d',seq) AS BLOB)) FROM elide_pk",
      -1, &p, 0)==SQLITE_OK);
  check("payload past the elided prefix", sqlite3_step(p)==SQLITE_ROW
      && sqlite3_column_int(p, 0)==65536);
  check("finish payload past the elided prefix", sqlite3_finalize(p)==SQLITE_OK);
  execSql(db,
      "CREATE TABLE nocase_pk(id TEXT PRIMARY KEY COLLATE NOCASE, seq INT,"
      " payload BLOB);"
      "INSERT INTO nocase_pk VALUES('ZzZzZzZz',7,"
      " CAST(printf('%0256d',7) AS BLOB));"
      "WITH RECURSIVE c(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM c WHERE i<2048)"
      " INSERT INTO nocase_pk SELECT printf('Key-%04d',i),i,"
      " CAST(printf('%0256d',i) AS BLOB) FROM c;"
      "PRAGMA cache_size=-128");
  clearNodes(pCache);
  execSql(db, "SELECT sum(seq) FROM nocase_pk NOT INDEXED");
  check("nocase scan compacted a prefix",
        pCache->prefixHead.pLruNext!=&pCache->prefixTail);
  check("prepare nocase key", sqlite3_prepare_v2(db,
      "SELECT id FROM nocase_pk WHERE id='zzzzzzzz'", -1, &p, 0)==SQLITE_OK);
  check("nocase key keeps original case", sqlite3_step(p)==SQLITE_ROW
      && strcmp((const char*)sqlite3_column_text(p, 0), "ZzZzZzZz")==0);
  check("finish nocase key", sqlite3_finalize(p)==SQLITE_OK);
  pStore->file.pFile->pMethods = pReadMethods;
  execSql(db, "DROP TABLE elide_pk; DROP TABLE nocase_pk; PRAGMA cache_size=-65536");
}

static void testCompactTextPkScan(sqlite3 *db){
  ProllyCache *pCache = doltliteGetCache(db);
  ChunkStore *pStore = doltliteGetChunkStore(db);
  sqlite3_io_methods methods;
  sqlite3_stmt *p = 0;
  int i, nCold = 0;
  execSql(db,
      "CREATE TABLE compact_pk(id TEXT PRIMARY KEY,seq INTEGER NOT NULL,"
      " grp INTEGER NOT NULL,v INTEGER NOT NULL,tag TEXT NOT NULL,"
      " payload BLOB NOT NULL);"
      "WITH RECURSIVE c(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM c WHERE i<16384)"
      " INSERT INTO compact_pk SELECT printf('%016x',i),i,i%16,"
      " (i*7919)%1000000,printf('tag-%08x',i%10000),"
      " CAST(printf('%01024d',i) AS BLOB) FROM c;"
      "PRAGMA cache_size=-2304");
  pReadMethods = pStore->file.pFile->pMethods;
  methods = *pReadMethods;
  methods.xRead = countedRead;
  pStore->file.pFile->pMethods = &methods;
  clearNodes(pCache);
  for(i=0; i<3; i++){
    nRead = 0;
    check("prepare compact text-key scan", sqlite3_prepare_v2(db,
        "SELECT sum(seq),sum(id=printf('%016x',seq)),sum(grp),"
        " sum(length(payload)) FROM compact_pk NOT INDEXED",
        -1, &p, 0)==SQLITE_OK);
    check("compact text-key scan result", sqlite3_step(p)==SQLITE_ROW
        && sqlite3_column_int64(p, 0)==134225920
        && sqlite3_column_int(p, 1)==16384
        && sqlite3_column_int(p, 2)==122880
        && sqlite3_column_int(p, 3)==16777216);
    check("finish compact text-key scan", sqlite3_finalize(p)==SQLITE_OK);
    if( i==0 ) nCold = nRead;
  }
  check("compact text-key scan reuses cached rows", nCold>0 && nRead==0);
  check("compact text-key cache accounting", cacheBytes(pCache)==pCache->nByte
      && budgetMatches(db, 2304*1024));
  check("prepare compact text-key full payload", sqlite3_prepare_v2(db,
      "SELECT sum(payload=CAST(printf('%01024d',seq) AS BLOB)),"
      " sum(tag=printf('tag-%08x',seq%10000)) FROM compact_pk NOT INDEXED",
      -1, &p, 0)==SQLITE_OK);
  check("compact text-key full payload result", sqlite3_step(p)==SQLITE_ROW
      && sqlite3_column_int(p, 0)==16384 && sqlite3_column_int(p, 1)==16384);
  check("finish compact text-key full payload", sqlite3_finalize(p)==SQLITE_OK);
  pStore->file.pFile->pMethods = pReadMethods;
  execSql(db, "DROP TABLE compact_pk; PRAGMA cache_size=-65536");
}

static void testBulkDeleteReadsOnce(sqlite3 *db){
  ProllyCache *pCache = doltliteGetCache(db);
  ChunkStore *pStore = doltliteGetChunkStore(db);
  sqlite3_io_methods methods;
  sqlite3_stmt *p = 0;
  i64 nScanBytes;
  execSql(db, "CREATE TABLE bulk_delete(id INTEGER PRIMARY KEY, g INT, v BLOB);"
      "WITH RECURSIVE c(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM c WHERE i<8192)"
      " INSERT INTO bulk_delete SELECT i, i%16, CAST(printf('%04096d',i) AS BLOB)"
      " FROM c;"
      "CREATE INDEX bulk_delete_g ON bulk_delete(g);"
      "PRAGMA cache_size=-4096");
  pReadMethods = pStore->file.pFile->pMethods;
  methods = *pReadMethods;
  methods.xRead = countedRead;
  pStore->file.pFile->pMethods = &methods;
  clearNodes(pCache);
  nReadBytes = 0;
  execSql(db, "SELECT sum(length(v)) FROM bulk_delete");
  nScanBytes = nReadBytes;
  clearNodes(pCache);
  nReadBytes = 0;
  execSql(db, "BEGIN;DELETE FROM bulk_delete WHERE id BETWEEN 1 AND 8000;COMMIT");
  check("bulk delete reads the table once",
      nScanBytes>0 && nReadBytes<nScanBytes*3/2);
  pStore->file.pFile->pMethods = pReadMethods;
  check("prepare bulk delete survivors", sqlite3_prepare_v2(db,
      "SELECT count(*),sum(id),sum(g) FROM bulk_delete", -1, &p, 0)==SQLITE_OK);
  check("bulk delete survivors", sqlite3_step(p)==SQLITE_ROW
      && sqlite3_column_int(p, 0)==192
      && sqlite3_column_int64(p, 1)==1554528
      && sqlite3_column_int(p, 2)==1440);
  check("finish bulk delete survivors", sqlite3_finalize(p)==SQLITE_OK);
  check("prepare bulk delete index", sqlite3_prepare_v2(db,
      "SELECT count(*) FROM bulk_delete INDEXED BY bulk_delete_g WHERE g>=0",
      -1, &p, 0)==SQLITE_OK);
  check("bulk delete index survivors", sqlite3_step(p)==SQLITE_ROW
      && sqlite3_column_int(p, 0)==192);
  check("finish bulk delete index", sqlite3_finalize(p)==SQLITE_OK);
  execSql(db, "DROP TABLE bulk_delete; PRAGMA cache_size=-65536");
}

static void testBulkUpdateReadsOnce(sqlite3 *db){
  ProllyCache *pCache = doltliteGetCache(db);
  ChunkStore *pStore = doltliteGetChunkStore(db);
  sqlite3_io_methods methods;
  sqlite3_stmt *p = 0;
  i64 nScanBytes;
  execSql(db, "CREATE TABLE bulk_update(id INTEGER PRIMARY KEY, g INT, v BLOB);"
      "WITH RECURSIVE c(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM c WHERE i<8192)"
      " INSERT INTO bulk_update SELECT i, 10, CAST(printf('%04096d',i) AS BLOB)"
      " FROM c; PRAGMA cache_size=-4096");
  pReadMethods = pStore->file.pFile->pMethods;
  methods = *pReadMethods;
  methods.xRead = countedRead;
  pStore->file.pFile->pMethods = &methods;
  clearNodes(pCache);
  nReadBytes = 0;
  execSql(db, "SELECT sum(length(v)) FROM bulk_update");
  nScanBytes = nReadBytes;
  clearNodes(pCache);
  nReadBytes = 0;
  execSql(db, "BEGIN; UPDATE bulk_update SET g=g+1; COMMIT");
  check("bulk update reads the table once",
      nScanBytes>0 && nReadBytes<nScanBytes*3/2);
  pStore->file.pFile->pMethods = pReadMethods;
  check("prepare bulk update result", sqlite3_prepare_v2(db,
      "SELECT count(*),sum(g),sum(length(v)),sum(CAST(v AS INT))"
      " FROM bulk_update", -1, &p, 0)==SQLITE_OK);
  check("bulk update preserves all payloads", sqlite3_step(p)==SQLITE_ROW
      && sqlite3_column_int(p, 0)==8192
      && sqlite3_column_int(p, 1)==90112
      && sqlite3_column_int(p, 2)==33554432
      && sqlite3_column_int(p, 3)==33558528);
  check("finish bulk update result", sqlite3_finalize(p)==SQLITE_OK);
  execSql(db, "DROP TABLE bulk_update; PRAGMA cache_size=-65536");
}

static sqlite3_vfs countVfs;
static sqlite3_vfs *pCountBase;
static sqlite3_io_methods countMethods;

static int countOpen(
  sqlite3_vfs *pVfs, sqlite3_filename zName, sqlite3_file *pFile,
  int flags, int *pOutFlags
){
  int rc = pCountBase->xOpen(pCountBase, zName, pFile, flags, pOutFlags);
  (void)pVfs;
  if( rc==SQLITE_OK && pFile->pMethods && (flags & SQLITE_OPEN_MAIN_DB) ){
    pReadMethods = pFile->pMethods;
    countMethods = *pReadMethods;
    countMethods.xRead = countedRead;
    pFile->pMethods = &countMethods;
  }
  return rc;
}

/* A push asks the server whether it has each chunk, and those hashes land
** on index pages at random: the server must not re-read a page per lookup. */
static void testServerCachesPagedIndex(const char *zPath){
  DoltliteServer *pSrv;
  DoltliteRemote *pRemote = 0;
  const char *zName = strrchr(zPath, '/');
  char zUrl[256];
  ProllyHash aHash[256];
  u8 aHas[256];
  int nLookup = 0;
  int i, j;

  pCountBase = sqlite3_vfs_find(0);
  countVfs = *pCountBase;
  countVfs.zName = "prolly-count-reads";
  countVfs.xOpen = countOpen;
  check("register counting vfs", sqlite3_vfs_register(&countVfs, 1)==SQLITE_OK);
  iReadContentEnd = LARGEST_INT64;
  pSrv = doltliteServeAsync(DOLTLITE_TEST_TMPDIR, 0, "127.0.0.1");
  check("start server", pSrv!=0 && zName!=0);
  if( pSrv && zName ){
    sqlite3_snprintf(sizeof(zUrl), zUrl, "http://127.0.0.1:%d%s",
                     doltliteServerPort(pSrv), zName);
    pRemote = doltliteHttpRemoteOpen(zUrl);
    check("open http remote", pRemote!=0);
  }
  if( pRemote ){
    int rc = SQLITE_OK;
    for(j=0; j<256; j++){
      sqlite3_randomness((int)sizeof(aHash[j]), &aHash[j]);
    }
    rc = pRemote->xHasChunks(pRemote, aHash, 256, aHas);
    nRead = 0;
    for(i=0; i<16 && rc==SQLITE_OK; i++){
      for(j=0; j<256; j++){
        sqlite3_randomness((int)sizeof(aHash[j]), &aHash[j]);
      }
      rc = pRemote->xHasChunks(pRemote, aHash, 256, aHas);
      nLookup += 256;
    }
    check("server answers has-chunk lookups", rc==SQLITE_OK);
    printf("  server reads for %d index lookups: %d\n", nLookup, nRead);
    check("server caches its paged index", nRead<nLookup/4);
    pRemote->xClose(pRemote);
  }
  if( pSrv ) doltliteServerStop(pSrv);
  sqlite3_vfs_unregister(&countVfs);
  sqlite3_vfs_register(pCountBase, 1);
}

static void testIndexCacheSizedByIndex(void){
  char zPath[160];
  sqlite3 *db = 0;
  ChunkStore *pStore;
  i64 nReserved;
  sqlite3_snprintf(sizeof(zPath), zPath, DOLTLITE_TEST_TMPDIR "/prolly-index-budget-%d.db",
                   (int)getpid());
  dlTestRemoveDb(zPath);
  check("open index budget db", sqlite3_open(zPath, &db)==SQLITE_OK);
  execSql(db, "CREATE TABLE big(id INTEGER PRIMARY KEY, v BLOB);"
      "WITH RECURSIVE c(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM c"
      " WHERE i<32768) INSERT INTO big SELECT i, CAST(printf('%02048d',i) AS BLOB)"
      " FROM c;"
      "SELECT dolt_commit('-Am','big');"
      "INSERT INTO big VALUES(40000, x'00');"
      "SELECT dolt_commit('-Am','checkpoint')");
  check("close index budget db", sqlite3_close(db)==SQLITE_OK);
  check("reopen index budget db", sqlite3_open(zPath, &db)==SQLITE_OK);
  execSql(db, "PRAGMA cache_size=-4096");
  pStore = doltliteGetChunkStore(db);
  nReserved = (i64)pStore->nIndexCacheSlot
            * (CS_INDEX_PAGE_SIZE + sizeof(ChunkIndexCachePage));
  check("large index is paged", pStore->index.lazy.active==1
      && pStore->index.lazy.nEntries>8192);
  check("paged index cache grows past a sixteenth",
      nReserved>4096*1024/16 && nReserved<=4096*1024/5*4);
  check("grown index cache stays within the budget",
      budgetMatches(db, 4096*1024));
  execSql(db, "SELECT sum(length(v)) FROM big");
  check("grown index cache fills within its reservation",
      budgetMatches(db, 4096*1024));
  execSql(db, "PRAGMA cache_size=-1024");
  nReserved = (i64)pStore->nIndexCacheSlot
            * (CS_INDEX_PAGE_SIZE + sizeof(ChunkIndexCachePage));
  check("index cache outgrows a quarter of a small budget",
      nReserved>1024*1024/4);
  check("small budget still holds the index and the node cache",
      budgetMatches(db, 1024*1024));
  check("close grown index db", sqlite3_close(db)==SQLITE_OK);
  {
    struct { DoltliteRemote base; ChunkStore *pStore; } *pRemote;
    pRemote = (void*)doltliteFsRemoteOpen(sqlite3_vfs_find(0), zPath);
    check("open file remote", pRemote!=0);
    if( pRemote ){
      pStore = pRemote->pStore;
      check("file remote index is paged", pStore->index.lazy.active==1
          && pStore->index.lazy.nEntries>8192);
      check("file remote caches its whole paged index",
          (i64)pStore->nIndexCacheSlot*((CS_INDEX_PAGE_SIZE
              -CS_INDEX_PAGE_HEADER_SIZE)/CHUNK_INDEX_ENTRY_SIZE)
          >=pStore->index.lazy.nEntries);
      pRemote->base.xClose(&pRemote->base);
    }
  }
  testServerCachesPagedIndex(zPath);
  dlTestRemoveDb(zPath);
}

static sqlite3_int64 indexFetchReads(sqlite3 *db){
  sqlite3_stmt *p = 0;
  nRead = 0;
  check("prepare index fetch", sqlite3_prepare_v2(db,
      "SELECT count(*),sum(seq) FROM (SELECT seq FROM scan_ws WHERE grp=5"
      " ORDER BY grp DESC,v DESC,id LIMIT 4096)", -1, &p, 0)==SQLITE_OK);
  check("index fetch result", sqlite3_step(p)==SQLITE_ROW
      && sqlite3_column_int(p, 0)==512
      && sqlite3_column_int64(p, 1)==1442048);
  check("finish index fetch", sqlite3_finalize(p)==SQLITE_OK);
  return nRead;
}

static void testLargeScanKeepsWorkingSet(sqlite3 *db){
  ProllyCache *pCache = doltliteGetCache(db);
  ChunkStore *pStore = doltliteGetChunkStore(db);
  sqlite3_io_methods methods;
  int nCold, nWarm, nAfter;
  execSql(db, "CREATE TABLE scan_ws(id INTEGER PRIMARY KEY, seq INT, grp INT,"
      " v INT, payload BLOB);"
      "WITH RECURSIVE c(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM c WHERE i<32768)"
      " INSERT INTO scan_ws SELECT i,i,(i-1)/512,(i*7919)%1000000,"
      " CAST(printf('%01024d',i) AS BLOB) FROM c;"
      "CREATE INDEX scan_ws_gv ON scan_ws(grp,v);"
      "PRAGMA cache_size=-1024");
  pReadMethods = pStore->file.pFile->pMethods;
  methods = *pReadMethods;
  methods.xRead = countedRead;
  pStore->file.pFile->pMethods = &methods;
  clearNodes(pCache);
  nCold = indexFetchReads(db);
  nWarm = indexFetchReads(db);
  execSql(db, "BEGIN; SELECT sum(length(payload)),sum(v) FROM scan_ws NOT INDEXED");
  nAfter = indexFetchReads(db);
  execSql(db, "ROLLBACK");
  check("index fetch working set is cached", nCold>0 && nWarm==0);
  check("a scan larger than the cache keeps the working set",
      nAfter*8<nCold);
  check("scan working set accounting", cacheBytes(pCache)==pCache->nByte
      && budgetMatches(db, 1024*1024));
  pStore->file.pFile->pMethods = pReadMethods;
  execSql(db, "DROP TABLE scan_ws; PRAGMA cache_size=-65536");
}

static int pointLookupReads(sqlite3 *db){
  sqlite3_stmt *p = 0;
  nRead = 0;
  check("prepare point lookups", sqlite3_prepare_v2(db,
      "WITH RECURSIVE c(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM c WHERE i<8192)"
      " SELECT count((SELECT v FROM point_ws WHERE id=1+(c.i*2654435761)%32768))"
      " FROM c", -1, &p, 0)==SQLITE_OK);
  check("point lookup result", sqlite3_step(p)==SQLITE_ROW
      && sqlite3_column_int(p, 0)==8192);
  check("finish point lookups", sqlite3_finalize(p)==SQLITE_OK);
  return nRead;
}

static void testPointReadsKeepInternalNodes(sqlite3 *db){
  ProllyCache *pCache = doltliteGetCache(db);
  ChunkStore *pStore = doltliteGetChunkStore(db);
  sqlite3_io_methods methods;
  int nReads;
  int nScan;
  execSql(db, "CREATE TABLE point_ws(id INTEGER PRIMARY KEY, v INT, payload BLOB);"
      "WITH RECURSIVE c(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM c WHERE i<32768)"
      " INSERT INTO point_ws SELECT i,(i*7919)%1000000,"
      " CAST(printf('%01024d',i) AS BLOB) FROM c;"
      "PRAGMA cache_size=-2048");
  pReadMethods = pStore->file.pFile->pMethods;
  methods = *pReadMethods;
  methods.xRead = countedRead;
  pStore->file.pFile->pMethods = &methods;
  clearNodes(pCache);
  pointLookupReads(db);
  nReads = pointLookupReads(db);
  check("point reads past the cache read at most the leaf", nReads<=8192+512);
  check("point read accounting", cacheBytes(pCache)==pCache->nByte
      && budgetMatches(db, 2048*1024));
  nRead = 0;
  execSql(db, "SELECT sum(v) FROM point_ws");
  nScan = nRead;
  clearNodes(pCache);
  nRead = 0;
  execSql(db, "SELECT sum(v) FROM point_ws");
  check("a scan after point reads reads no more than a clean scan",
      nScan<=nRead+nRead/8);
  pStore->file.pFile->pMethods = pReadMethods;
  execSql(db, "DROP TABLE point_ws; PRAGMA cache_size=-65536");
}

static sqlite3_int64 fullWideLeafBytes(ProllyCache *pCache){
  ProllyCacheEntry *heads[2] = {&pCache->lruHead, &pCache->wideHead};
  ProllyCacheEntry *tails[2] = {&pCache->lruTail, &pCache->wideTail};
  sqlite3_int64 n = 0;
  int i;
  for(i=0; i<2; i++){
    ProllyCacheEntry *p;
    for(p=heads[i]->pLruNext; p!=tails[i]; p=p->pLruNext){
      if( p->nRef==0 && p->node.level==0 && !p->node.nValuePrefix && p->pData
       && p->node.nItems>0 && p->node.nData/p->node.nItems>=2048 ){
        n += sqlite3_msize(p) + sqlite3_msize(p->pData);
      }
    }
  }
  return n;
}

static void testWideValuesStayOnDisk(sqlite3 *db){
  ProllyCache *pCache = doltliteGetCache(db);
  ChunkStore *pStore = doltliteGetChunkStore(db);
  sqlite3_io_methods methods;
  sqlite3_stmt *p = 0;
  execSql(db, "CREATE TABLE wide_blob(id INTEGER PRIMARY KEY, v INT, b BLOB);"
      "WITH RECURSIVE c(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM c WHERE i<1024)"
      " INSERT INTO wide_blob SELECT i, i*3, CAST(printf('%08192d',i) AS BLOB)"
      " FROM c;"
      "PRAGMA cache_size=-4096");
  clearNodes(pCache);
  check("prepare wide blob scan", sqlite3_prepare_v2(db,
      "SELECT sum(length(b)), sum(v), sum(unicode(substr(CAST(b AS TEXT),-1,1)))"
      " FROM wide_blob", -1, &p, 0)==SQLITE_OK);
  check("wide blob scan result", sqlite3_step(p)==SQLITE_ROW
      && sqlite3_column_int64(p, 0)==8388608
      && sqlite3_column_int64(p, 1)==1574400
      && sqlite3_column_int64(p, 2)>0);
  check("finish wide blob scan", sqlite3_finalize(p)==SQLITE_OK);
  check("released wide leaves stay compacted beyond the window",
      fullWideLeafBytes(pCache)<=pCache->nMaxByte/16+16384);
  check("wide leaf accounting", cacheBytes(pCache)==pCache->nByte
      && budgetMatches(db, 4096*1024));
  pReadMethods = pStore->file.pFile->pMethods;
  methods = *pReadMethods;
  methods.xRead = countedRead;
  pStore->file.pFile->pMethods = &methods;
  nReadBytes = 0;
  execSql(db, "SELECT sum(v) FROM wide_blob");
  check("small columns of wide rows come from cache", nReadBytes<256*1024);
  nReadBytes = 0;
  check("prepare wide blob reload", sqlite3_prepare_v2(db,
      "SELECT sum(b=CAST(printf('%08192d',id) AS BLOB)) FROM wide_blob",
      -1, &p, 0)==SQLITE_OK);
  check("wide blobs reload intact", sqlite3_step(p)==SQLITE_ROW
      && sqlite3_column_int(p, 0)==1024);
  check("finish wide blob reload", sqlite3_finalize(p)==SQLITE_OK);
  check("reading wide blobs goes to disk", nReadBytes>4*1024*1024);
  pStore->file.pFile->pMethods = pReadMethods;
  execSql(db, "DROP TABLE wide_blob; PRAGMA cache_size=-65536");
}

static ProllyHash nodeHash(int id){
  ProllyHash hash;
  memset(&hash, 0, sizeof(hash));
  memcpy(hash.data, &id, sizeof(id));
  return hash;
}

static ProllyCacheEntry *putNode(ProllyCache *pCache, int id, int nValue){
  ProllyNodeBuilder b;
  ProllyHash hash = nodeHash(id);
  u8 key[8];
  u8 *pValue = sqlite3_malloc(nValue);
  u8 *pData = 0;
  int nData = 0;
  int rc;
  memset(pValue, 'x', nValue);
  prollyEncodeIntKey(id, key);
  prollyNodeBuilderInit(&b, 0, PROLLY_NODE_INTKEY);
  rc = prollyNodeBuilderAdd(&b, key, sizeof(key), pValue, nValue);
  if( rc==SQLITE_OK ) rc = prollyNodeBuilderFinish(&b, &pData, &nData);
  prollyNodeBuilderFree(&b);
  sqlite3_free(pValue);
  if( rc!=SQLITE_OK ){
    check("build node", 0);
    return 0;
  }
  return prollyCachePutOwned(pCache, &hash, pData, nData, &rc);
}

static int hasNode(ProllyCache *pCache, int id){
  ProllyHash hash = nodeHash(id);
  ProllyCacheEntry *p = prollyCacheGet(pCache, &hash);
  if( p ) prollyCacheRelease(pCache, p);
  return p!=0;
}

static ProllyCacheEntry *putInternalNode(ProllyCache *pCache, int id){
  ProllyNodeBuilder builder;
  ProllyHash hash = nodeHash(id);
  u8 key[8];
  u8 *pData = 0;
  int nData = 0;
  int rc = SQLITE_OK;
  int i;
  prollyNodeBuilderInit(&builder, 1, PROLLY_NODE_INTKEY);
  for(i=0; i<32 && rc==SQLITE_OK; i++){
    prollyEncodeIntKey(id*100+i, key);
    rc = prollyNodeBuilderAdd(&builder, key, sizeof(key), hash.data,
                              PROLLY_HASH_SIZE);
  }
  if( rc==SQLITE_OK ) rc = prollyNodeBuilderFinish(&builder, &pData, &nData);
  prollyNodeBuilderFree(&builder);
  check("build internal node", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) return 0;
  return prollyCachePutOwned(pCache, &hash, pData, nData, &rc);
}

static ProllyCacheEntry *putPointInternalNode(ProllyCache *pCache, int id){
  ProllyCacheEntry *p = putInternalNode(pCache, id);
  if( p ) prollyCacheNotePointRead(pCache, p);
  return p;
}

static void testInternalNodes(void){
  ProllyCache cache;
  ProllyCacheEntry *p;
  ProllyCacheEntry *aPinned[4];
  int i;
  check("init scan internal cache", prollyCacheInit(&cache, 16384)==SQLITE_OK);
  p = putInternalNode(&cache, 1);
  if( p ) prollyCacheRelease(&cache, p);
  for(i=2; i<40; i++){
    p = putNode(&cache, i, 1200);
    if( p ) prollyCacheRelease(&cache, p);
  }
  check("internal node no point read used goes with the leaves",
      !hasNode(&cache, 1) && cache.nInternal==0);
  prollyCacheFree(&cache);

  check("init internal node cache", prollyCacheInit(&cache, 16384)==SQLITE_OK);
  p = putPointInternalNode(&cache, 1);
  check("cache internal node", p!=0);
  if( !p ){ prollyCacheFree(&cache); return; }
  prollyCacheRelease(&cache, p);
  check("one internal node is within its share",
      cache.nInternal>0 && cache.nInternal<=16384/4);
  for(i=2; i<200; i++){
    p = putNode(&cache, i, 1200);
    check("insert leaf under pressure", p!=0);
    if( p ) prollyCacheRelease(&cache, p);
  }
  check("internal node survives leaf churn", hasNode(&cache, 1));
  check("internal preference stays within budget", cache.nByte<=16384
      && cache.nByte==cacheBytes(&cache));
  for(i=200; i<206; i++){
    p = putPointInternalNode(&cache, i);
    check("insert internal node under pressure", p!=0);
    if( p ) prollyCacheRelease(&cache, p);
  }
  p = putNode(&cache, 206, 1200);
  if( p ) prollyCacheRelease(&cache, p);
  check("internal nodes past their share go oldest first",
      !hasNode(&cache, 1) && hasNode(&cache, 205)
      && cache.nInternal<=16384/4);
  check("internal share stays within budget", cache.nByte<=16384
      && cache.nByte==cacheBytes(&cache));
  prollyCacheFree(&cache);

  check("init all-internal cache", prollyCacheInit(&cache, 4096)==SQLITE_OK);
  for(i=80; i<100; i++){
    p = putPointInternalNode(&cache, i);
    check("all-internal cache admits nodes", p!=0);
    if( p ) prollyCacheRelease(&cache, p);
  }
  check("all-internal cache remains bounded", cache.nByte<=4096
      && cache.nByte==cacheBytes(&cache));
  prollyCacheFree(&cache);

  check("init pinned internal cache", prollyCacheInit(&cache, 16384)==SQLITE_OK);
  for(i=0; i<4; i++){
    aPinned[i] = putInternalNode(&cache, i);
    check("pin internal node", aPinned[i]!=0);
  }
  prollyCacheSetBudget(&cache, 4096);
  check("pinned internal nodes exceed reduced budget", cache.nByte>4096);
  for(i=0; i<4; i++){
    if( aPinned[i] ){
      check("pinned internal remains readable",
            prollyNodeIntKey(&aPinned[i]->node, 0)==i*100);
      prollyCacheRelease(&cache, aPinned[i]);
    }
  }
  check("internal nodes honor budget after unpin", cache.nByte<=4096
      && cache.nByte==cacheBytes(&cache));
  prollyCacheFree(&cache);
}

static void testNodes(void){
  ProllyCache cache;
  ProllyCacheEntry *a, *b, *c;
  int i;
  int nHit = 0;
  check("init small cache", prollyCacheInit(&cache, 4096)==SQLITE_OK);
  a = putNode(&cache, 1, 1200);
  b = putNode(&cache, 2, 1200);
  check("two pinned nodes", a && b);
  if( !a || !b ) return;
  prollyCacheRelease(&cache, a);
  prollyCacheRelease(&cache, b);
  check("refresh oldest", hasNode(&cache, 1));
  c = putNode(&cache, 3, 1200);
  check("third node", c!=0);
  if( !c ) return;
  prollyCacheRelease(&cache, c);
  check("evict least recently used", !hasNode(&cache, 2)
      && hasNode(&cache, 1) && hasNode(&cache, 3));
  check("account allocations", cache.nByte==cacheBytes(&cache));
  a = putNode(&cache, 1, 1200);
  b = putNode(&cache, 1, 1200);
  check("duplicate hash shares pinned entry", a==b && a->nRef==2);
  c = putNode(&cache, 4, 16000);
  check("oversized pinned node", c && cache.nByte>cache.nMaxByte);
  check("pinned node survives eviction", prollyNodeIntKey(&a->node, 0)==1);
  prollyCacheRelease(&cache, a);
  check("second reference remains valid", prollyNodeIntKey(&b->node, 0)==1);
  prollyCacheRelease(&cache, c);
  check("oversized node released", !hasNode(&cache, 4)
      && cache.nByte<=cache.nMaxByte);
  prollyCacheRelease(&cache, b);
  check("released accounting", cache.nByte==cacheBytes(&cache));
  prollyCacheFree(&cache);

  check("init large cache", prollyCacheInit(&cache, 16*1024*1024)==SQLITE_OK);
  for(i=0; i<17000; i++){
    a = putNode(&cache, i, 16);
    if( !a ) break;
    prollyCacheRelease(&cache, a);
  }
  check("retain more than old entry ceiling", cache.nUsed==17000);
  for(i=0; i<17000; i++) nHit += hasNode(&cache, i);
  check("reuse entire working set", nHit==17000);
  check("hash grows with actual usage", cache.nBucket>16);
  check("large accounting", cache.nByte==cacheBytes(&cache));
  prollyCacheSetBudget(&cache, 4096);
  check("shrink entries and hash storage", cache.nByte<=4096
      && cache.nByte==cacheBytes(&cache));
  check("most recent node survives rehash", hasNode(&cache, 16999));
  prollyCacheFree(&cache);
}

/* Evicting a narrow leaf only point reads touched frees it; its 16-byte
** prefix would rarely serve a later read and pushes out internal nodes those
** reads reuse. A scan's narrow leaf is still compacted. */
static void testPointReadLeavesNotCompacted(void){
  int bScan;
  for(bScan=0; bScan<2; bScan++){
    ProllyCache cache;
    ProllyCacheEntry *p;
    ProllyHash hash = nodeHash(1);
    int i;
    check("init point-read cache", prollyCacheInit(&cache, 8192)==SQLITE_OK);
    p = putNode(&cache, 1, 300);
    check("cache point-read leaf", p!=0);
    if( !p ){ prollyCacheFree(&cache); continue; }
    p->bAllowPrefix = 1;
    p->bScanOnly = bScan ? PROLLY_CACHE_SCAN_ONLY : 0;
    prollyCacheRelease(&cache, p);
    for(i=2; i<80; i++){
      p = putNode(&cache, i, 300);
      if( p ) prollyCacheRelease(&cache, p);
    }
    p = prollyCacheGetPrefix(&cache, &hash, 0);
    if( bScan ){
      check("scan leaf keeps a compacted prefix", p!=0);
    }else{
      check("point-read leaf is freed, not compacted", p==0);
    }
    if( p ) prollyCacheRelease(&cache, p);
    check("point-read cache accounting", cache.nByte<=8192
        && cache.nByte==cacheBytes(&cache));
    prollyCacheFree(&cache);
  }
}

static void sharedPrefixValue(u8 *pValue, int row, int varying){
  int j;
  for(j=0; j<256; j++) pValue[j] = (u8)(j^0xa5);
  if( varying==34 ){
    memset(pValue, 0, 256);
    pValue[0] = (u8)row;
    pValue[31] = 5;
  }else if( varying==32 ){
    for(j=0; j<32; j++) pValue[j] ^= (u8)row;
  }else if( varying>=0 ){
    pValue[varying] ^= (u8)row;
  }
}

static void testSharedPrefixes(void){
  int varying;
  for(varying=-1; varying<=34; varying++){
    ProllyCache cache;
    ProllyNodeBuilder builder;
    ProllyHash hash = nodeHash(varying+1);
    ProllyCacheEntry *pEntry, *pFull;
    u8 key[8], value[256];
    u8 *pData = 0, *pOriginal = 0;
    const u8 *pBorrowed;
    int nData = 0, nValue, nAvail;
    int nRowValue = varying==33 ? 145 : sizeof(value);
    int rc, i, pass;
    sqlite3_int64 nBefore = sqlite3_memory_used();
    check("init shared-prefix cache", prollyCacheInit(&cache, 65536)==SQLITE_OK);
    prollyNodeBuilderInit(&builder, 0, PROLLY_NODE_INTKEY);
    for(i=0; i<64; i++){
      prollyEncodeIntKey(i, key);
      sharedPrefixValue(value, i, varying);
      if( varying==34 ) nRowValue = i%8==0 ? i%32 : sizeof(value);
      check("build shared-prefix row", prollyNodeBuilderAdd(&builder,
          key, sizeof(key), value, nRowValue)==SQLITE_OK);
    }
    rc = prollyNodeBuilderFinish(&builder, &pData, &nData);
    prollyNodeBuilderFree(&builder);
    check("finish shared-prefix node", rc==SQLITE_OK);
    if( rc!=SQLITE_OK ){ prollyCacheFree(&cache); continue; }
    pOriginal = sqlite3_malloc(nData);
    check("save shared-prefix source", pOriginal!=0);
    if( !pOriginal ){
      sqlite3_free(pData);
      prollyCacheFree(&cache);
      continue;
    }
    memcpy(pOriginal, pData, nData);
    pEntry = prollyCachePutOwned(&cache, &hash, pData, nData, &rc);
    check("cache shared-prefix node", pEntry!=0 && rc==SQLITE_OK);
    if( !pEntry ){
      sqlite3_free(pOriginal);
      prollyCacheFree(&cache);
      continue;
    }
    pEntry->bAllowPrefix = 1;
    pEntry->bScanOnly = 1;
    prollyCacheRelease(&cache, pEntry);
    prollyCacheSetBudget(&cache, 4096);
    for(pass=0; pass<2; pass++){
      pEntry = prollyCacheGetPrefix(&cache, &hash, 1);
      check("retain shared-prefix node", pEntry!=0);
      if( !pEntry ) break;
      for(i=0; i<64; i++){
        prollyNodeValueSpan(&pEntry->node, i, &pBorrowed, &nValue, &nAvail);
        sharedPrefixValue(value, i, varying);
        if( varying==34 ) nRowValue = i%8==0 ? i%32 : sizeof(value);
        check("shared prefix reproduces bytes and keys", nValue==nRowValue
            && nAvail==MIN(nRowValue, varying==32 || varying==33 ? 16 : 32)
            && memcmp(pBorrowed, value, nAvail)==0
            && prollyNodeIntKey(&pEntry->node, i)==i);
      }
      prollyCacheRelease(&cache, pEntry);
      check("shared prefix stays within budget", cache.nByte<=4096
          && cache.nByte==cacheBytes(&cache));
    }
    pEntry = prollyCacheGetPrefix(&cache, &hash, 0);
    if( pEntry ){
      prollyNodeValueSpan(&pEntry->node, 31, &pBorrowed, &nValue, &nAvail);
      prollyCacheShrink(&cache);
      sharedPrefixValue(value, 31, varying);
      check("pinned prefix survives shrink", memcmp(pBorrowed, value, nAvail)==0);
      pFull = prollyCachePutOwned(&cache, &hash, pOriginal, nData, &rc);
      pOriginal = 0;
      check("replace prefix with full leaf", pFull!=0 && rc==SQLITE_OK);
      check("borrowed prefix survives replacement",
            memcmp(pBorrowed, value, nAvail)==0);
      if( pFull ) prollyCacheRelease(&cache, pFull);
      prollyCacheRelease(&cache, pEntry);
    }
    sqlite3_free(pOriginal);
    check("shared-prefix replacement accounting", cache.nByte<=4096
        && cache.nByte==cacheBytes(&cache));
    prollyCacheFree(&cache);
    check("shared prefixes release all allocations", sqlite3_memory_used()==nBefore);
  }
}

static void testWideReleaseScanAccounting(void){
  ProllyCache cache;
  ProllyCacheEntry *p;
  ProllyHash hash = nodeHash(1);
  int i;

  check("init wide release-scan cache", prollyCacheInit(&cache, 256*1024)==SQLITE_OK);
  p = putNode(&cache, 1, 8192);
  check("insert wide leaf", p!=0);
  if( !p ){ prollyCacheFree(&cache); return; }
  p->bAllowPrefix = 1;
  p->bScanOnly = PROLLY_CACHE_SCAN_ONLY;
  prollyCacheRelease(&cache, p);
  check("wide leaf tracked on wide list", cache.nWideFull>0
      && cache.nByte==cacheBytes(&cache));

  p = prollyCacheGetForScan(&cache, &hash);
  check("rescan wide leaf hits full entry", p!=0 && p->bWideFull);
  if( p ) prollyCacheReleaseScan(&cache, p);
  check("release-scan keeps wide-full accounting intact",
      cache.nWideFull>0 && cache.nByte==cacheBytes(&cache));

  for(i=2; i<50; i++){
    p = putNode(&cache, i, 8192);
    if( p ) prollyCacheRelease(&cache, p);
  }
  check("wide-full accounting survives compaction and eviction pressure",
      cache.nByte<=cache.nMaxByte && cache.nByte==cacheBytes(&cache));

  prollyCacheShrink(&cache);
  check("wide-full count returns to zero after shrink",
      cache.nUsed==0 && cache.nWideFull==0 && cache.nByte==cacheBytes(&cache));
  prollyCacheFree(&cache);
}

static void testOwnedBounds(void){
  ProllyCache cache;
  ProllyHash hash = nodeHash(9001);
  ProllyCacheEntry *p;
  u8 *pData;
  int rc;
  sqlite3_int64 nBefore;

  check("init owned-bounds cache", prollyCacheInit(&cache, 64*1024)==SQLITE_OK);
  nBefore = sqlite3_memory_used();

  pData = (u8*)sqlite3_malloc(16);
  check("alloc owned INT_MAX buf", pData!=0);
  rc = SQLITE_OK;
  p = prollyCachePutOwned(&cache, &hash, pData, INT_MAX, &rc);
  check("putOwned rejects INT_MAX without double-free",
      p==0 && rc==SQLITE_TOOBIG && sqlite3_memory_used()==nBefore);

  pData = (u8*)sqlite3_malloc(16);
  check("alloc owned overflow-edge buf", pData!=0);
  rc = SQLITE_OK;
  p = prollyCachePutOwned(&cache, &hash, pData,
      INT_MAX - PROLLY_NODE_BUFFER_SLOP + 1, &rc);
  check("putOwned rejects INT_MAX-SLOP+1 without double-free",
      p==0 && rc==SQLITE_TOOBIG && sqlite3_memory_used()==nBefore);

  pData = (u8*)sqlite3_malloc(16);
  check("alloc owned negative buf", pData!=0);
  rc = SQLITE_OK;
  p = prollyCachePutOwned(&cache, &hash, pData, -1, &rc);
  check("putOwned rejects -1 without double-free",
      p==0 && rc==SQLITE_CORRUPT && sqlite3_memory_used()==nBefore);

  pData = (u8*)sqlite3_malloc(16);
  check("alloc transient INT_MAX buf", pData!=0);
  rc = SQLITE_OK;
  p = prollyCachePutTransientOwned(&hash, pData, INT_MAX, INT_MAX, &rc);
  check("putTransientOwned rejects INT_MAX without double-free",
      p==0 && rc==SQLITE_TOOBIG && sqlite3_memory_used()==nBefore);

  pData = (u8*)sqlite3_malloc(16);
  check("alloc transient phys INT_MAX buf", pData!=0);
  rc = SQLITE_OK;
  p = prollyCachePutTransientOwned(&hash, pData, 16, INT_MAX, &rc);
  check("putTransientOwned rejects phys INT_MAX without double-free",
      p==0 && rc==SQLITE_TOOBIG && sqlite3_memory_used()==nBefore);

  pData = (u8*)sqlite3_malloc(16);
  check("alloc transient negative nData buf", pData!=0);
  rc = SQLITE_OK;
  p = prollyCachePutTransientOwned(&hash, pData, -1, 16, &rc);
  check("putTransientOwned rejects nData=-1 without double-free",
      p==0 && rc==SQLITE_CORRUPT && sqlite3_memory_used()==nBefore);

  pData = (u8*)sqlite3_malloc(16);
  check("alloc transient negative nDataPhys buf", pData!=0);
  rc = SQLITE_OK;
  p = prollyCachePutTransientOwned(&hash, pData, 16, -1, &rc);
  check("putTransientOwned rejects nDataPhys=-1 without double-free",
      p==0 && rc==SQLITE_CORRUPT && sqlite3_memory_used()==nBefore);

  prollyCacheFree(&cache);
}

static void testDirectChildPtrs(void){
  ProllyCache cache;
  ProllyStats stats;
  ProllyCacheEntry *pParent, *pChild, *pHit, *pOther, *pTrans;
  ProllyNodeBuilder b;
  ProllyHash hChild, hTrans;
  u8 key[8];
  u8 *pData = 0, *pFullData = 0;
  int nData = 0, rc = SQLITE_OK, i;
  u64 genBefore;
  sqlite3_int64 nBefore = sqlite3_memory_used();

  memset(&stats, 0, sizeof(stats));
  check("init child-ptr cache", prollyCacheInit(&cache, 512*1024)==SQLITE_OK);
  cache.pStats = &stats;
  check("initial evictGen is nonzero", cache.evictGen==1);

  pParent = putPointInternalNode(&cache, 100);
  pChild = putNode(&cache, 101, 256);
  check("alloc parent and child", pParent!=0 && pChild!=0);
  if( !pParent || !pChild ){
    if( pParent ) prollyCacheRelease(&cache, pParent);
    if( pChild ) prollyCacheRelease(&cache, pChild);
    prollyCacheFree(&cache);
    return;
  }

  /* Populate direct child slot and verify fast-path hit + byte accounting. */
  check("miss before apChild set",
      prollyCacheGetChild(&cache, pParent, 0, 0, 0)==0);
  prollyCacheSetChild(&cache, pParent, 0, pChild);
  check("apChild allocated and synced",
      pParent->apChild!=0 && pParent->childGen==cache.evictGen);
  check("apChild accounted in nByte and nInternal",
      cache.nByte==cacheBytes(&cache));

  pHit = prollyCacheGetChild(&cache, pParent, 0, 0, 0);
  check("direct child hit returns exact entry and bumps nRef/stats",
      pHit==pChild && pChild->nRef==2 && stats.nCacheHit==1);
  prollyCacheRelease(&cache, pHit);

  /* Transient child must never be stored in apChild. */
  hTrans = nodeHash(102);
  prollyEncodeIntKey(102, key);
  prollyNodeBuilderInit(&b, 0, PROLLY_NODE_INTKEY);
  check("build transient child",
      prollyNodeBuilderAdd(&b, key, sizeof(key), key, sizeof(key))==SQLITE_OK
      && prollyNodeBuilderFinish(&b, &pData, &nData)==SQLITE_OK);
  prollyNodeBuilderFree(&b);
  pTrans = prollyCachePutTransientOwned(&hTrans, pData, nData, nData, &rc);
  check("create transient child", pTrans!=0 && rc==SQLITE_OK);
  if( pTrans ){
    prollyCacheSetChild(&cache, pParent, 1, pTrans);
    check("transient child ignored by apChild",
        prollyCacheGetChild(&cache, pParent, 1, 0, 0)==0);
    prollyCacheRelease(&cache, pTrans);
  }

  /* Prefix-vs-full safety: prefix child served only when bPrefix=1. */
  pChild->node.nValuePrefix = 16;
  check("prefix child rejected when bPrefix=0",
      prollyCacheGetChild(&cache, pParent, 0, 0, 0)==0);
  pHit = prollyCacheGetChild(&cache, pParent, 0, 0, 1);
  check("prefix child allowed when bPrefix=1", pHit==pChild);
  if( pHit ) prollyCacheRelease(&cache, pHit);

  /* Replacing prefix child with a full entry bumps evictGen and invalidates
  ** stale apChild immediately. */
  genBefore = cache.evictGen;
  hChild = pChild->hash;
  pFullData = (u8*)sqlite3_malloc64((u64)pChild->node.nData + PROLLY_NODE_BUFFER_SLOP);
  check("alloc pre-padded replacement buf", pFullData!=0);
  if( pFullData ){
    memcpy(pFullData, pChild->pData, (size_t)pChild->node.nData);
    memset(pFullData + pChild->node.nData, 0xaa, PROLLY_NODE_BUFFER_SLOP);
    pOther = prollyCachePutOwned(&cache, &hChild, pFullData,
                                 pChild->node.nData, &rc);
    check("replace prefix with full entry", pOther!=0 && pOther!=pChild);
    check("replacement bumps evictGen and invalidates apChild",
        cache.evictGen!=genBefore
        && prollyCacheGetChild(&cache, pParent, 0, 0, 1)==0);
    if( pOther ){
      int bSlopZero = 1;
      for(i=0; i<PROLLY_NODE_BUFFER_SLOP; i++){
        if( pOther->pData[pOther->node.nData + i]!=0 ) bSlopZero = 0;
      }
      check("pre-padded buffer slop bytes zeroed", bSlopZero);
      prollyCacheRelease(&cache, pOther);
    }
  }
  prollyCacheRelease(&cache, pChild);

  /* Repopulate after eviction cooldown, then verify pressure eviction and
  ** shrink both invalidate apChild cleanly. */
  pChild = prollyCacheGet(&cache, &hChild);
  check("reload replacement child", pChild!=0);
  if( pChild ){
    for(i=0; i<32; i++){
      prollyCacheSetChild(&cache, pParent, 0, pChild);
    }
    check("apChild repopulates after cooldown",
        pParent->childGen==cache.evictGen
        && prollyCacheGetChild(&cache, pParent, 0, 0, 0)==pChild);
    prollyCacheRelease(&cache, pChild);

    /* Eviction via budget reduction bumps evictGen and invalidates apChild. */
    prollyCacheRelease(&cache, pChild);
    pOther = putNode(&cache, 104, 4000);
    if( pOther ) prollyCacheRelease(&cache, pOther);
    genBefore = cache.evictGen;
    prollyCacheSetBudget(&cache, 4096);
    check("budget eviction bumps evictGen and invalidates apChild",
        cache.evictGen!=genBefore
        && prollyCacheGetChild(&cache, pParent, 0, 0, 0)==0);

    /* Restore budget, reload, repopulate, then test prollyCacheShrink. */
    prollyCacheSetBudget(&cache, 512*1024);
    pChild = putNode(&cache, 103, 256);
    check("insert fresh child after budget restore", pChild!=0);
    if( pChild ){
      for(i=0; i<32; i++){
        prollyCacheSetChild(&cache, pParent, 0, pChild);
      }
      check("apChild repopulates after budget restore",
          pParent->childGen==cache.evictGen
          && prollyCacheGetChild(&cache, pParent, 0, 0, 0)==pChild);
      prollyCacheRelease(&cache, pChild);
      prollyCacheRelease(&cache, pChild);
      genBefore = cache.evictGen;
      prollyCacheShrink(&cache);
      check("shrink bumps evictGen and invalidates apChild",
          cache.evictGen!=genBefore
          && prollyCacheGetChild(&cache, pParent, 0, 0, 0)==0);
    }
  }
  prollyCacheRelease(&cache, pParent);
  check("direct child cache accounting", cache.nByte==cacheBytes(&cache));

  /* Verify hash table grows at load factor 1.0 (17 entries -> >=32 buckets). */
  prollyCacheShrink(&cache);
  for(i=1; i<=17; i++){
    pOther = putNode(&cache, 500+i, 64);
    if( pOther ) prollyCacheRelease(&cache, pOther);
  }
  check("hash table grows at load factor 1.0", cache.nBucket>=32);
  check("load factor accounting", cache.nByte==cacheBytes(&cache));

  prollyCacheFree(&cache);
  check("direct child ptrs release all allocations",
      sqlite3_memory_used()==nBefore);
}

static void testPutOwnedFastPathsAndCorrupt(void){
  ProllyCache cache;
  ProllyNodeBuilder b;
  ProllyHash h, hBad;
  ProllyCacheEntry *e1, *e2, *eBad;
  u8 *pData = 0, *pDup = 0, *pBad = 0;
  int nData = 0, rc = SQLITE_OK;
  u8 val[32];

  memset(val, 0x33, sizeof(val));
  memset(&hBad, 0x55, sizeof(hBad));
  check("init fast-path cache", prollyCacheInit(&cache, 128*1024)==SQLITE_OK);
  check("pressure limit matches 7/8 budget",
        cache.nPressureByte == (cache.nMaxByte - 65536 < (cache.nMaxByte*7)/8
                                ? cache.nMaxByte - 65536
                                : (cache.nMaxByte*7)/8));

  prollyNodeBuilderInit(&b, 0, PROLLY_NODE_INTKEY);
  {
    u8 k[8];
    prollyEncodeIntKey(1, k);
    check("build test leaf", prollyNodeBuilderAdd(&b, k, 8, val, sizeof(val))==SQLITE_OK);
  }
  check("finish test leaf", prollyNodeBuilderFinish(&b, &pData, &nData)==SQLITE_OK);
  prollyNodeBuilderFree(&b);
  prollyHashCompute(pData, nData, &h);

  pDup = sqlite3_malloc(nData);
  check("alloc duplicate leaf", pDup!=0);
  if( pDup ) memcpy(pDup, pData, nData);

  e1 = prollyCachePutOwned(&cache, &h, pData, nData, &rc);
  check("first PutOwned succeeds", e1!=0 && rc==SQLITE_OK && e1->nRef==1);
  check("first PutOwned accounting exact", cache.nByte==cacheBytes(&cache));

  e2 = prollyCachePutOwned(&cache, &h, pDup, nData, &rc);
  check("duplicate PutOwned returns existing entry",
        e2==e1 && rc==SQLITE_OK && e1->nRef==2);
  check("duplicate PutOwned accounting unchanged",
        cache.nByte==cacheBytes(&cache));
  prollyCacheRelease(&cache, e2);
  prollyCacheRelease(&cache, e1);

  /* Corrupt chunk passed to PutOwned must still be rejected with SQLITE_CORRUPT. */
  pBad = sqlite3_malloc(16);
  check("alloc corrupt buffer", pBad!=0);
  if( pBad ) memset(pBad, 0xff, 16);
  rc = SQLITE_OK;
  eBad = prollyCachePutOwned(&cache, &hBad, pBad, 16, &rc);
  check("PutOwned rejects corrupt node", eBad==0 && rc==SQLITE_CORRUPT);
  check("corrupt PutOwned leaves accounting intact",
        cache.nByte==cacheBytes(&cache));

  prollyCacheSetBudget(&cache, 4096);
  check("tiny budget pressure limit always triggers pressure",
        prollyCacheUnderPressure(&cache)!=0);
  prollyCacheFree(&cache);
}

static int refWeibullExact(i64 size, i64 thisSize, u32 hash){
  double start, end, d, p, target;
  if( size > PROLLY_WEIBULL_MAX ) return 1;
  if( size <= 0 || thisSize <= 0 ) return 0;
  if( thisSize > size ) thisSize = size;
  start = prollyWeibullTable[size - thisSize];
  end = prollyWeibullTable[size];
  d = 1.0 - start;
  if( d <= 0.0 ) return 1;
  p = (double)hash / 4294967295.0;
  target = (end - start) / d;
  return p < target;
}

static void testHashAndWeibullExact(void){
  ProllyHash h;
  int byteIdx, bitIdx, nBad = 0;
  static const i64 aStep[] = {1, 8, 16, 32, 48, 64, 100, 128, 256, 512};
  i64 s;

  memset(&h, 0, sizeof(h));
  check("prollyHashIsEmpty on zero hash", prollyHashIsEmpty(&h)==1);
  for(byteIdx=0; byteIdx<PROLLY_HASH_SIZE; byteIdx++){
    for(bitIdx=0; bitIdx<8; bitIdx++){
      memset(&h, 0, sizeof(h));
      h.data[byteIdx] = (u8)(1u << bitIdx);
      if( prollyHashIsEmpty(&h)!=0 ) nBad++;
    }
  }
  check("prollyHashIsEmpty detects every single nonzero bit", nBad==0);

  /* Force table init, then verify exact bit-for-bit Weibull equivalence at
  ** every boundary threshold across size in [1..16384] and d in [1..512]. */
  (void)prollyWeibullCheck(1024, 64, 0);
  nBad = 0;
  for(s=1; s<=PROLLY_WEIBULL_MAX; s += (s<1024 ? 1 : (s<8192 ? 3 : 17))){
    int k;
    for(k=0; k<(int)(sizeof(aStep)/sizeof(aStep[0])) + 1; k++){
      i64 dsz = (k < (int)(sizeof(aStep)/sizeof(aStep[0]))) ? aStep[k] : s;
      i64 clamped = dsz > s ? s : dsz;
      double start = prollyWeibullTable[s - clamped];
      double end = prollyWeibullTable[s];
      double surv = 1.0 - start;
      u32 aHashes[12];
      int nH = 0, j;
      aHashes[nH++] = 0u;
      aHashes[nH++] = 1u;
      aHashes[nH++] = 0x7fffffffu;
      aHashes[nH++] = 0xfffffffeu;
      aHashes[nH++] = 0xffffffffu;
      if( surv > 0.0 ){
        double thresh = ((end - start) / surv) * 4294967295.0;
        if( thresh >= 0.0 && thresh <= 4294967295.0 ){
          i64 base = (i64)thresh;
          i64 off;
          for(off=-3; off<=3; off++){
            i64 cand = base + off;
            if( cand>=0 && cand<=0xffffffffLL ){
              aHashes[nH++] = (u32)cand;
            }
          }
        }
      }
      for(j=0; j<nH; j++){
        int got = prollyWeibullCheck(s, dsz, aHashes[j]);
        int want = refWeibullExact(s, dsz, aHashes[j]);
        if( got!=want ) nBad++;
      }
    }
  }
  check("inline prollyWeibullCheck matches exact IEEE-754 division", nBad==0);
}

static void testChunkCVAndPutParsedOwned(void){
  ProllyCache cache;
  ProllyNodeBuilder b;
  ProllyNode parsed;
  ProllyHash h1, h2, hInt, hEmpty;
  ProllyCacheEntry *e1, *e2, *eDup, *eInt, *eEmpty;
  u8 *pData = 0, *pCopy = 0, *pUnpad = 0, *pIntData = 0, *pEmptyData = 0;
  u8 aCVs[16 * 32];
  int nData = 0, nIntData = 0, nEmptyData = 0, nCVs = 0, rc = SQLITE_OK;
  sqlite3_int64 nBefore;
  int i;

  nBefore = sqlite3_memory_used();
  check("init cv/parsed cache", prollyCacheInit(&cache, 128*1024)==SQLITE_OK);

  /* Build a multi-chunk blob-key leaf (>3 KiB) to test both CVs and parsed put. */
  prollyNodeBuilderInit(&b, 0, PROLLY_NODE_BLOBKEY);
  for(i=0; i<40; i++){
    char kbuf[24], vbuf[80];
    sqlite3_snprintf(sizeof(kbuf), kbuf, "prefix_key_%05d", i);
    sqlite3_snprintf(sizeof(vbuf), vbuf, "val_%060d", i);
    check("add blob leaf item",
          prollyNodeBuilderAdd(&b, (const u8*)kbuf, (int)strlen(kbuf),
                               (const u8*)vbuf, (int)strlen(vbuf))==SQLITE_OK);
  }
  check("finish blob leaf", prollyNodeBuilderFinish(&b, &pData, &nData)==SQLITE_OK);
  prollyNodeBuilderFree(&b);
  check("blob leaf is multi-chunk", nData > 3072);
  nCVs = prollyHashComputeWithCVs(pData, nData, &h1, aCVs, 16);
  check("compute leaf CVs", nCVs == (nData + 1023) / 1024 && nCVs >= 4);
  check("parse reference blob leaf",
        prollyNodeParse(&parsed, pData, nData)==SQLITE_OK);

  /* 1. PutParsedOwnedWithCVs (no CVs) with pre-padded buffer (in-place, no realloc). */
  e1 = prollyCachePutParsedOwnedWithCVs(&cache, &h1, pData, nData, &parsed, 0, 0, &rc);
  check("PutParsedOwned pre-padded succeeds",
        e1!=0 && rc==SQLITE_OK && e1->node.nItems==40
        && e1->node.commonPrefixLen==parsed.commonPrefixLen
        && e1->node.fixedKeyLen==parsed.fixedKeyLen);
  check("PutParsedOwned accounting", cache.nByte==cacheBytes(&cache));

  /* 2. Duplicate PutParsedOwned returns existing entry and frees buffer. */
  pCopy = sqlite3_malloc(nData);
  check("alloc duplicate leaf copy", pCopy!=0);
  if( pCopy ) memcpy(pCopy, e1->pData, nData);
  eDup = prollyCachePutParsedOwnedWithCVs(&cache, &h1, pCopy, nData, &e1->node, 0, 0, &rc);
  check("duplicate PutParsedOwned returns existing",
        eDup==e1 && rc==SQLITE_OK && e1->nRef==2);
  prollyCacheRelease(&cache, eDup);

  /* 3. Unpadded buffer + source-node rebasing (forces realloc move + rebase). */
  pUnpad = sqlite3_malloc(nData);
  check("alloc unpadded leaf copy", pUnpad!=0);
  if( pUnpad ) memcpy(pUnpad, e1->pData, nData);
  h2 = h1;
  h2.data[0] ^= 0x80;
  e2 = prollyCachePutParsedOwnedWithCVs(&cache, &h2, pUnpad, nData, &e1->node, 0, 0, &rc);
  check("PutParsedOwned unpadded rebases cleanly",
        e2!=0 && e2!=e1 && rc==SQLITE_OK && e2->node.pData==e2->pData
        && e2->node.pKeyData!=e1->node.pKeyData
        && e2->node.nItems==40);
  check("PutParsedOwned rebasing accounting", cache.nByte==cacheBytes(&cache));

  /* 4. Attach chunk CVs to leaf, verify duplicate no-op & invalid guards. */
  prollyCacheSetChunkCVs(&cache, e1, aCVs, 1);
  check("SetChunkCVs ignores nCVs<2", e1->aChunkCV==0 && e1->nChunkCV==0);
  prollyCacheSetChunkCVs(&cache, e1, aCVs, nCVs);
  check("SetChunkCVs attaches CVs",
        e1->aChunkCV!=0 && e1->nChunkCV==nCVs
        && memcmp(e1->aChunkCV, aCVs, (size_t)nCVs*32)==0);
  check("SetChunkCVs leaf accounting", cache.nByte==cacheBytes(&cache));
  {
    i64 nBeforeDup = cache.nByte;
    prollyCacheSetChunkCVs(&cache, e1, aCVs, nCVs);
    check("SetChunkCVs duplicate is no-op", cache.nByte==nBeforeDup);
  }

  /* 5. Internal node with subtree counts via PutParsedOwned + bPointInternal CV accounting. */
  prollyNodeBuilderInit(&b, 1, PROLLY_NODE_INTKEY | PROLLY_NODE_SUBTREE_COUNTS);
  for(i=0; i<64; i++){
    u8 k[8];
    ProllyHash ch;
    prollyEncodeIntKey((i64)i * 100, k);
    memset(&ch, i + 1, sizeof(ch));
    check("add internal item",
          prollyNodeBuilderAddWithCount(&b, k, 8, ch.data, PROLLY_HASH_SIZE,
                                        100)==SQLITE_OK);
  }
  check("finish internal", prollyNodeBuilderFinish(&b, &pIntData, &nIntData)==SQLITE_OK);
  prollyNodeBuilderFree(&b);
  nCVs = prollyHashComputeWithCVs(pIntData, nIntData, &hInt, aCVs, 16);
  check("parse ref internal", prollyNodeParse(&parsed, pIntData, nIntData)==SQLITE_OK);
  eInt = prollyCachePutParsedOwnedWithCVs(&cache, &hInt, pIntData, nIntData, &parsed, 0, 0, &rc);
  check("PutParsedOwned internal succeeds",
        eInt!=0 && rc==SQLITE_OK && eInt->node.pSubtreeCounts!=0);
  prollyCacheNotePointRead(&cache, eInt);
  prollyCacheSetChunkCVs(&cache, eInt, aCVs, nCVs);
  check("SetChunkCVs updates internal byte accounting",
        eInt->aChunkCV!=0 && cache.nByte==cacheBytes(&cache));

  /* 6. Empty leaf via PutParsedOwned (pKeyOff==0, pValOff==0). */
  prollyNodeBuilderInit(&b, 0, PROLLY_NODE_INTKEY);
  check("finish empty leaf", prollyNodeBuilderFinish(&b, &pEmptyData, &nEmptyData)==SQLITE_OK);
  prollyNodeBuilderFree(&b);
  prollyHashCompute(pEmptyData, nEmptyData, &hEmpty);
  check("parse ref empty leaf",
        prollyNodeParse(&parsed, pEmptyData, nEmptyData)==SQLITE_OK);
  eEmpty = prollyCachePutParsedOwnedWithCVs(&cache, &hEmpty, pEmptyData, nEmptyData,
                                            &parsed, 0, 0, &rc);
  check("PutParsedOwned empty leaf succeeds",
        eEmpty!=0 && rc==SQLITE_OK && eEmpty->node.nItems==0
        && eEmpty->node.pKeyOff==0 && eEmpty->node.pValOff==0);

  /* 7. Inline CV insertion via PutParsedOwnedWithCVs (pParsed==0 and pParsed!=0). */
  {
    u8 *pInl1 = sqlite3_malloc(nData);
    u8 *pInl2 = sqlite3_malloc(nData);
    ProllyHash hInl1 = h1, hInl2 = h1;
    ProllyCacheEntry *eInl1, *eInl2;
    int nLeafCVs = prollyHashComputeWithCVs(e1->pData, nData, &hInl1, aCVs, 16);
    hInl1.data[0] ^= 0x41;
    hInl2.data[0] ^= 0x42;
    check("alloc inline CV copies", pInl1!=0 && pInl2!=0);
    if( pInl1 ) memcpy(pInl1, e1->pData, nData);
    if( pInl2 ) memcpy(pInl2, e1->pData, nData);
    eInl1 = prollyCachePutParsedOwnedWithCVs(&cache, &hInl1, pInl1, nData,
                                             0, aCVs, nLeafCVs, &rc);
    check("PutOwnedWithCVs stores inline CVs",
          eInl1!=0 && rc==SQLITE_OK && eInl1->bInlineCV==1
          && eInl1->aChunkCV==(u8*)(eInl1+1) && eInl1->nChunkCV==nLeafCVs
          && memcmp(eInl1->aChunkCV, aCVs, (size_t)nLeafCVs*32)==0
          && cache.nByte==cacheBytes(&cache));
    eInl2 = prollyCachePutParsedOwnedWithCVs(&cache, &hInl2, pInl2, nData,
                                             &e1->node, aCVs, nLeafCVs, &rc);
    check("PutParsedOwnedWithCVs stores inline CVs",
          eInl2!=0 && rc==SQLITE_OK && eInl2->bInlineCV==1
          && eInl2->nChunkCV==nLeafCVs && cache.nByte==cacheBytes(&cache));
    if( eInl1 ) prollyCacheRelease(&cache, eInl1);
    if( eInl2 ) prollyCacheRelease(&cache, eInl2);
  }

  /* 8. Budget rejection on SetChunkCVs when cache is full, then clean eviction. */
  prollyCacheRelease(&cache, eEmpty);
  prollyCacheRelease(&cache, eInt);
  prollyCacheRelease(&cache, e1);
  prollyCacheSetBudget(&cache, 4096);
  prollyCacheSetChunkCVs(&cache, e2, aCVs, 16);
  check("SetChunkCVs rejects over-budget allocation",
        e2->aChunkCV==0 && cache.nByte==cacheBytes(&cache));
  prollyCacheRelease(&cache, e2);
  prollyCacheShrink(&cache);
  check("shrink frees all CV entries cleanly",
        cache.nUsed==0 && cache.nCVByte==0 && cache.nByte==cacheBytes(&cache));
  prollyCacheFree(&cache);
  check("CV and PutParsedOwned release all memory",
        sqlite3_memory_used()==nBefore);
}

static void testCVBudgetPressureAndDemote(void){
  ProllyCache cache;
  ProllyNodeBuilder bLeaf, bInt;
  u8 *pLeafTpl = 0, *pIntTpl = 0;
  int nLeafTpl = 0, nIntTpl = 0, nLeafCVs, nIntCVs, i, rc = SQLITE_OK;
  u8 aLeafCVs[16 * 32], aIntCVs[16 * 32];
  ProllyHash hLeafTpl, hIntTpl;
  sqlite3_int64 nBefore = sqlite3_memory_used();

  prollyNodeBuilderInit(&bLeaf, 0, PROLLY_NODE_INTKEY);
  for(i=0; i<40; i++){
    u8 k[8], v[96];
    prollyEncodeIntKey(i + 1, k);
    memset(v, (u8)(i + 1), sizeof(v));
    check("cv_budget leaf add", prollyNodeBuilderAdd(&bLeaf, k, 8, v, sizeof(v))==SQLITE_OK);
  }
  check("cv_budget leaf finish", prollyNodeBuilderFinish(&bLeaf, &pLeafTpl, &nLeafTpl)==SQLITE_OK);
  prollyNodeBuilderFree(&bLeaf);
  nLeafCVs = prollyHashComputeWithCVs(pLeafTpl, nLeafTpl, &hLeafTpl, aLeafCVs, 16);

  prollyNodeBuilderInit(&bInt, 1, PROLLY_NODE_INTKEY | PROLLY_NODE_SUBTREE_COUNTS);
  for(i=0; i<64; i++){
    u8 k[8];
    ProllyHash ch;
    prollyEncodeIntKey((i + 1) * 100, k);
    memset(ch.data, (u8)(i + 1), PROLLY_HASH_SIZE);
    check("cv_budget int add",
          prollyNodeBuilderAddWithCount(&bInt, k, 8, ch.data, PROLLY_HASH_SIZE, 100)==SQLITE_OK);
  }
  check("cv_budget int finish", prollyNodeBuilderFinish(&bInt, &pIntTpl, &nIntTpl)==SQLITE_OK);
  prollyNodeBuilderFree(&bInt);
  nIntCVs = prollyHashComputeWithCVs(pIntTpl, nIntTpl, &hIntTpl, aIntCVs, 16);
  check("cv_budget templates multi-chunk", nLeafCVs>=2 && nIntCVs>=2);

  /* 1. Tiny 32 KiB cache drops CVs under pressure (preserves hotspot_uncached). */
  check("cv_budget init 32K", prollyCacheInit(&cache, 32*1024)==SQLITE_OK);
  for(i=0; i<16; i++){
    u8 *pCopy = sqlite3_malloc(nLeafTpl);
    ProllyHash h = hLeafTpl;
    ProllyCacheEntry *e;
    h.data[0] ^= (u8)(i + 1);
    if( pCopy ) memcpy(pCopy, pLeafTpl, (size_t)nLeafTpl);
    e = prollyCachePutParsedOwnedWithCVs(&cache, &h, pCopy, nLeafTpl, 0, aLeafCVs, nLeafCVs, &rc);
    if( e ) prollyCacheRelease(&cache, e);
  }
  {
    u8 *pICopy = sqlite3_malloc(nIntTpl);
    ProllyHash hi = hIntTpl;
    ProllyCacheEntry *ei;
    hi.data[0] ^= 0xee;
    if( pICopy ) memcpy(pICopy, pIntTpl, (size_t)nIntTpl);
    ei = prollyCachePutParsedOwnedWithCVs(&cache, &hi, pICopy, nIntTpl, 0, aIntCVs, nIntCVs, &rc);
    check("32K cache drops internal CVs under pressure",
          ei!=0 && ei->aChunkCV==0 && cache.nByte==cacheBytes(&cache));
    if( ei ) prollyCacheRelease(&cache, ei);
  }
  prollyCacheFree(&cache);

  /* 2. 256 KiB cache keeps internal CVs under pressure, drops leaf CVs. */
  check("cv_budget init 256K", prollyCacheInit(&cache, 256*1024)==SQLITE_OK);
  for(i=0; i<80; i++){
    u8 *pCopy = sqlite3_malloc(nLeafTpl);
    ProllyHash h = hLeafTpl;
    ProllyCacheEntry *e;
    h.data[0] ^= (u8)i; h.data[1] ^= (u8)(i >> 4);
    if( pCopy ) memcpy(pCopy, pLeafTpl, (size_t)nLeafTpl);
    e = prollyCachePutParsedOwnedWithCVs(&cache, &h, pCopy, nLeafTpl, 0, aLeafCVs, nLeafCVs, &rc);
    if( e ) prollyCacheRelease(&cache, e);
  }
  {
    u8 *pICopy = sqlite3_malloc(nIntTpl);
    u8 *pLCopy = sqlite3_malloc(nLeafTpl);
    ProllyHash hi = hIntTpl, hl = hLeafTpl;
    ProllyCacheEntry *ei, *el;
    hi.data[0] ^= 0xd1; hl.data[0] ^= 0xd2;
    if( pICopy ) memcpy(pICopy, pIntTpl, (size_t)nIntTpl);
    if( pLCopy ) memcpy(pLCopy, pLeafTpl, (size_t)nLeafTpl);
    ei = prollyCachePutParsedOwnedWithCVs(&cache, &hi, pICopy, nIntTpl, 0, aIntCVs, nIntCVs, &rc);
    el = prollyCachePutParsedOwnedWithCVs(&cache, &hl, pLCopy, nLeafTpl, 0, aLeafCVs, nLeafCVs, &rc);
    check("256K cache keeps internal CVs under pressure",
          ei!=0 && ei->bInlineCV==1 && ei->nChunkCV==nIntCVs);
    check("256K cache drops leaf CVs under pressure",
          el!=0 && el->aChunkCV==0 && cache.nByte==cacheBytes(&cache));
    if( ei ) prollyCacheRelease(&cache, ei);
    if( el ) prollyCacheRelease(&cache, el);
  }
  prollyCacheFree(&cache);

  /* 3. 1 MiB cache keeps both internal and leaf CVs under pressure + Demote. */
  check("cv_budget init 1M", prollyCacheInit(&cache, 1024*1024)==SQLITE_OK);
  {
    ProllyHash hDemote = hIntTpl, hLive = hLeafTpl;
    ProllyCacheEntry *eDemote = 0, *eLive = 0;
    u8 *pD = sqlite3_malloc(nIntTpl), *pL = sqlite3_malloc(nLeafTpl);
    hDemote.data[0] ^= 0xaa; hLive.data[0] ^= 0xbb;
    if( pD ) memcpy(pD, pIntTpl, (size_t)nIntTpl);
    if( pL ) memcpy(pL, pLeafTpl, (size_t)nLeafTpl);
    eDemote = prollyCachePutParsedOwnedWithCVs(&cache, &hDemote, pD, nIntTpl, 0, aIntCVs, nIntCVs, &rc);
    eLive = prollyCachePutParsedOwnedWithCVs(&cache, &hLive, pL, nLeafTpl, 0, aLeafCVs, nLeafCVs, &rc);
    check("1M initial entries inserted", eDemote!=0 && eLive!=0);
    if( eDemote ){
      prollyCacheNotePointRead(&cache, eDemote);
      check("demote target is on internal list", eDemote->bPointInternal==1 && cache.nInternal>0);
      prollyCacheDemote(&cache, eDemote);
      check("demote clears bPointInternal and updates nInternal",
            eDemote->bPointInternal==0 && eDemote->bAllowPrefix==0
            && cache.nInternal==0 && eDemote->pLruNext==&cache.lruTail
            && cache.nByte==cacheBytes(&cache));
      prollyCacheRelease(&cache, eDemote);
    }
    if( eLive ) prollyCacheRelease(&cache, eLive);
    for(i=0; i<300; i++){
      u8 *pCopy = sqlite3_malloc(nLeafTpl);
      ProllyHash h = hLeafTpl;
      ProllyCacheEntry *e;
      h.data[2] = (u8)(i & 0xff); h.data[3] = (u8)(i >> 8);
      if( pCopy ) memcpy(pCopy, pLeafTpl, (size_t)nLeafTpl);
      e = prollyCachePutParsedOwnedWithCVs(&cache, &h, pCopy, nLeafTpl, 0, aLeafCVs, nLeafCVs, &rc);
      if( e ){
        if( i==299 ){
          check("1M cache keeps leaf CVs under pressure",
                e->bInlineCV==1 && e->nChunkCV==nLeafCVs);
        }
        prollyCacheRelease(&cache, e);
      }
    }
    check("demoted dead internal evicted before live working set",
          prollyCacheGet(&cache, &hDemote)==0 && cache.nByte==cacheBytes(&cache));
  }
  prollyCacheShrink(&cache);
  check("1M shrink zeroes nCVByte", cache.nUsed==0 && cache.nCVByte==0);
  prollyCacheFree(&cache);

  sqlite3_free(pLeafTpl);
  sqlite3_free(pIntTpl);
  check("cv_budget and demote release all memory", sqlite3_memory_used()==nBefore);
}

static void testBorrowedCacheWithCVsAndLifetime(void){
  ChunkStore cs;
  ChunkWriteBatch wb;
  ChunkWriteSlot aSlot[2];
  ProllyHash aHash[2];
  void *pBorrowSeg = 0;
  ProllyCache cache;
  ProllyNodeBuilder b;
  ProllyNode parsed;
  ProllyCacheEntry *e0 = 0, *e1 = 0, *eDup = 0;
  u8 aCV0[PROLLY_HASH_MAX_CVS * 32], aCV1[PROLLY_HASH_MAX_CVS * 32];
  u8 key[8], val[96];
  int nPhys = 0, nTotal = 0, nCV0 = 0, nCV1 = 0, i, rc;
  sqlite3_int64 nBefore = sqlite3_memory_used();

  memset(&cs, 0, sizeof(cs));
  check("borrow_cv open mem cs", chunkStoreOpen(&cs, 0, ":memory:", SQLITE_OPEN_CREATE)==SQLITE_OK);
  check("borrow_cv init cache", prollyCacheInit(&cache, 2*1024*1024)==SQLITE_OK);

  /* Warm up past the initial 4 KiB segment into the 16 KiB segment so two >4 KiB
  ** slots fit in one ChunkWriteBatch. */
  {
    u8 warm[4096];
    memset(warm, 0x11, sizeof(warm));
    check("borrow_cv warm", chunkStorePut(&cs, warm, (int)sizeof(warm), 0)==SQLITE_OK);
  }
  /* Build two >4 KiB leaf nodes directly into a ChunkWriteBatch on :memory:. */
  chunkStoreWriteBatchInit(&cs, &wb);
  for(i=0; i<2; i++){
    int j;
    prollyNodeBuilderInit(&b, 0, PROLLY_NODE_INTKEY);
    for(j=0; j<48; j++){
      i64 k = (i64)(i * 1000 + j + 1);
      int t;
      for(t=7; t>=0; t--){ key[t] = (u8)(k & 0xff); k >>= 8; }
      memset(val, (u8)('a' + ((i * 7 + j) % 26)), sizeof(val));
      check("borrow_cv add", prollyNodeBuilderAdd(&b, key, 8, val, (int)sizeof(val))==SQLITE_OK);
    }
    rc = prollyNodeBuilderSize(&b, &nPhys, &nTotal);
    check("borrow_cv size", rc==SQLITE_OK && nPhys>4096);
    rc = chunkStoreReserveBatchSlot(&wb, nPhys, &aSlot[i]);
    check("borrow_cv reserve", rc==SQLITE_OK && aSlot[i].pPayload!=0);
    if( rc==SQLITE_OK ){
      prollyNodeBuilderFinishInto(&b, aSlot[i].pPayload);
      if( i==0 ) nCV0 = prollyHashComputeWithCVs(aSlot[0].pPayload, nPhys, &aHash[0], aCV0, PROLLY_HASH_MAX_CVS);
      else nCV1 = prollyHashComputeWithCVs(aSlot[1].pPayload, nPhys, &aHash[1], aCV1, PROLLY_HASH_MAX_CVS);
    }
    prollyNodeBuilderFree(&b);
  }
  rc = chunkStoreCommitReservedBatch(&wb, aSlot, aHash, 2, &pBorrowSeg);
  check("borrow_cv commit batch", rc==SQLITE_OK && pBorrowSeg!=0 && nCV0>=4 && nCV1>=4);

  /* Insert slot 0 via PutParsedBorrowedWithCVs (pParsed==0) and slot 1 (pParsed!=0). */
  chunkStoreBorrowRef(pBorrowSeg);
  e0 = prollyCachePutParsedBorrowedWithCVs(&cache, &aHash[0], aSlot[0].pPayload, aSlot[0].nData,
                                           pBorrowSeg, 0, aCV0, nCV0, &rc);
  check("borrow_cv put0", rc==SQLITE_OK && e0!=0 && e0->pBorrow==pBorrowSeg
        && e0->bInlineCV==1 && e0->nChunkCV==nCV0);

  prollyNodeInitFromTrusted(&parsed, aSlot[1].pPayload, aSlot[1].nData);
  chunkStoreBorrowRef(pBorrowSeg);
  e1 = prollyCachePutParsedBorrowedWithCVs(&cache, &aHash[1], aSlot[1].pPayload, aSlot[1].nData,
                                           pBorrowSeg, &parsed, aCV1, nCV1, &rc);
  check("borrow_cv put1 parsed", rc==SQLITE_OK && e1!=0 && e1->pBorrow==pBorrowSeg
        && e1->bInlineCV==1 && e1->nChunkCV==nCV1 && e1->node.nItems==48);

  /* Duplicate insert hits existing entry and releases extra borrow ref cleanly. */
  chunkStoreBorrowRef(pBorrowSeg);
  eDup = prollyCachePutParsedBorrowedWithCVs(&cache, &aHash[0], aSlot[0].pPayload, aSlot[0].nData,
                                             pBorrowSeg, 0, aCV0, nCV0, &rc);
  check("borrow_cv dup hit", rc==SQLITE_OK && eDup==e0);
  if( eDup ) prollyCacheRelease(&cache, eDup);

  /* Borrowed entries charge entry + inline CVs to nByte/nCVByte, NOT the 4 KiB payload. */
  check("borrow_cv budget accounting",
        cache.nCVByte == (i64)(nCV0 + nCV1) * 32
        && cache.nByte < aSlot[0].nData + aSlot[1].nData);

  /* Close ChunkStore & drop our pBorrowSeg ref BEFORE freeing ProllyCache:
  ** borrowed bytes must remain intact via the cache entries' ChunkMemSeg refs! */
  chunkStoreBorrowRelease(pBorrowSeg);
  chunkStoreClose(&cs);
  {
    ProllyHash hChk0, hChk1;
    prollyHashCompute(e0->pData, e0->node.nData, &hChk0);
    prollyHashCompute(e1->pData, e1->node.nData, &hChk1);
    check("borrow_cv survives chunkStoreClose",
          prollyHashCompare(&hChk0, &aHash[0])==0
          && prollyHashCompare(&hChk1, &aHash[1])==0);
  }
  prollyCacheRelease(&cache, e0);
  prollyCacheRelease(&cache, e1);
  prollyCacheShrink(&cache);
  check("borrow_cv shrink frees entries & CVs", cache.nUsed==0 && cache.nCVByte==0);
  prollyCacheFree(&cache);
  check("borrow_cv zero leaks", sqlite3_memory_used()==nBefore);
}

static void testInitialBucketScalingAndIndexPrefixDir(void){
  ProllyCache cache;
  ChunkStore cs;
  ProllyHash aPresent[2048];
  int i, rc;
  sqlite3_int64 nBefore = sqlite3_memory_used();

  /* 1. Initial ProllyCache bucket scaling respects budget & caps at 1024. */
  check("bucket_scale_4k", prollyCacheInit(&cache, 4096)==SQLITE_OK
        && cache.nBucket==16 && cache.nByte==cacheBytes(&cache));
  prollyCacheFree(&cache);
  check("bucket_scale_16k", prollyCacheInit(&cache, 16*1024)==SQLITE_OK
        && cache.nBucket==16 && cache.nByte==cacheBytes(&cache));
  prollyCacheFree(&cache);
  check("bucket_scale_64k", prollyCacheInit(&cache, 64*1024)==SQLITE_OK
        && cache.nBucket==64 && cache.nByte==cacheBytes(&cache));
  prollyCacheFree(&cache);
  check("bucket_scale_2m", prollyCacheInit(&cache, 2*1024*1024)==SQLITE_OK
        && cache.nBucket==1024 && cache.nByte==cacheBytes(&cache));
  prollyCacheSetBudget(&cache, 4096);
  check("bucket_scale_shrink_4k", cache.nBucket<=32 && cache.nByte<=4096
        && cache.nByte==cacheBytes(&cache));
  prollyCacheFree(&cache);
  check("bucket_scale_64m", prollyCacheInit(&cache, 64*1024*1024)==SQLITE_OK
        && cache.nBucket==1024 && cache.nByte==cacheBytes(&cache));
  prollyCacheFree(&cache);

  /* 2. ChunkIndex 1024-entry prefix directory equivalence, merge rebuild & cleanup. */
  memset(&cs, 0, sizeof(cs));
  check("idx_dir_open", chunkStoreOpen(&cs, 0, ":memory:", SQLITE_OPEN_CREATE)==SQLITE_OK);
  for(i=0; i<32; i++){
    u8 buf[16];
    memset(buf, (u8)i, sizeof(buf));
    PROLLY_PUT_U32(buf, (u32)i);
    rc = chunkStorePut(&cs, buf, (int)sizeof(buf), &aPresent[i]);
    if( rc!=SQLITE_OK ) break;
  }
  check("idx_dir_commit_32", i==32 && chunkStoreCommit(&cs)==SQLITE_OK);
  {
    ChunkIndexEntry e;
    int found = 0;
    rc = csIndexLookupDirect(&cs, &aPresent[0], &e, &found);
    check("idx_dir_small_no_dir", rc==SQLITE_OK && found==1 && cs.index.aDir==0);
  }
  for(i=32; i<2048; i++){
    u8 buf[16];
    memset(buf, (u8)(i ^ 0x5a), sizeof(buf));
    PROLLY_PUT_U32(buf, (u32)i);
    rc = chunkStorePut(&cs, buf, (int)sizeof(buf), &aPresent[i]);
    if( rc!=SQLITE_OK ) break;
  }
  check("idx_dir_commit_2048", i==2048 && chunkStoreCommit(&cs)==SQLITE_OK);
  for(i=0; i<2048; i++){
    ChunkIndexEntry e1, e2;
    int f1 = 0, f2 = 0;
    int pos = csSearchIndex(cs.index.aIndex, cs.index.nIndex, &aPresent[i]);
    rc = csIndexLookupDirect(&cs, &aPresent[i], &e1, &f1);
    if( rc!=SQLITE_OK || !f1 || pos<0
     || e1.offset!=cs.index.aIndex[pos].offset
     || e1.size!=cs.index.aIndex[pos].size ){
      break;
    }
    rc = csIndexLookup(&cs, &aPresent[i], &e2, &f2);
    if( rc!=SQLITE_OK || !f2 || e2.offset!=e1.offset || e2.size!=e1.size ){
      break;
    }
  }
  check("idx_dir_all_2048_match", i==2048 && cs.index.aDir!=0
        && cs.index.pDirFor==cs.index.aIndex && cs.index.nDirFor==cs.index.nIndex);

  /* Absent hashes (including same 10-bit prefix as present hashes) must miss cleanly. */
  for(i=0; i<256; i++){
    ProllyHash hMiss = aPresent[i];
    ChunkIndexEntry e;
    int found = 1;
    hMiss.data[PROLLY_HASH_SIZE - 1] ^= 0xff;
    rc = csIndexLookupDirect(&cs, &hMiss, &e, &found);
    if( rc!=SQLITE_OK || found!=0 ) break;
  }
  check("idx_dir_absent_same_prefix_miss", i==256);

  /* Subsequent batch commit merges into cs.index, invalidating and rebuilding aDir. */
  {
    ProllyHash hExtra;
    ChunkIndexEntry e;
    int found = 0;
    for(i=0; i<256; i++){
      u8 extra[16];
      memset(extra, (u8)(0xa0 + (i & 0x3f)), sizeof(extra));
      PROLLY_PUT_U32(extra, (u32)(100000 + i));
      rc = chunkStorePut(&cs, extra, (int)sizeof(extra), &hExtra);
      if( rc!=SQLITE_OK ) break;
    }
    check("idx_dir_inc_put", i==256);
    check("idx_dir_inc_commit", chunkStoreCommit(&cs)==SQLITE_OK);
    check("idx_dir_inc_invalidated", cs.index.pDirFor==0 && cs.index.nIndex>=2048+256);
    check("idx_dir_inc_lookup",
          csIndexLookupDirect(&cs, &hExtra, &e, &found)==SQLITE_OK && found==1
       && cs.index.pDirFor==cs.index.aIndex && cs.index.nDirFor==cs.index.nIndex);
  }

  chunkStoreClose(&cs);
  check("idx_dir_zero_leaks", sqlite3_memory_used()==nBefore);
}

int main(void){
  char zPath[160];
  sqlite3 *db = 0;
  ProllyCache *pCache;
  sqlite3_stmt *p = 0;
  int i;
  testPayloadCopies();
  sqlite3_snprintf(sizeof(zPath), zPath, DOLTLITE_TEST_TMPDIR "/prolly-cache-budget-%d.db",
                   (int)getpid());
  dlTestRemoveDb(zPath);
  check("open", sqlite3_open(zPath, &db)==SQLITE_OK);
  execSql(db, "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);"
      "WITH RECURSIVE c(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM c"
      " WHERE i<100000) INSERT INTO t SELECT i, printf('%0100d',i) FROM c");
  check("close seed", sqlite3_close(db)==SQLITE_OK);
  check("reopen", sqlite3_open(zPath, &db)==SQLITE_OK);
  pCache = doltliteGetCache(db);
  scan(db);
  check("default cache retains scan", cacheBytes(pCache)>8*1024*1024);
  check("default budget", budgetMatches(db, 64*1024*1024));
  check("index cache allocated lazily within its reservation",
      indexCacheBytes(doltliteGetChunkStore(db))>0
      && indexCacheBytes(doltliteGetChunkStore(db))
         <=64*1024*1024-pCache->nMaxByte);
  testReadAhead(db);
  testCachedReadAhead(db);
  testLargeScans(db);
  testNearBudgetScans(db);
  testWidePrefixes(db);
  testWidePrefixPressure(db);
  testNarrowPrefixes(db, "INTEGER", 256);
  testNarrowPrefixes(db, "TEXT", 1024);
  testShortPrefixWriteScan(db);
  testSelectiveWriteKeepsScanPrefixes(db);
  testReadAheadOutlivesPrefixes(db);
  testElidedTextPkPrefix(db);
  testCompactTextPkScan(db);
  testBulkDeleteReadsOnce(db);
  testWideValuesStayOnDisk(db);
  testLargeScanKeepsWorkingSet(db);
  testPointReadsKeepInternalNodes(db);
  testBulkUpdateReadsOnce(db);
  testIndexCacheSizedByIndex();
  testReload(db);
  scan(db);
  check("reloaded cache respects default budget", budgetMatches(db, 64*1024*1024));
  {
    i64 nBudget = pCache->nMaxByte;
    int nSlot = doltliteGetChunkStore(db)->nIndexCacheSlot;
    check("release cache memory", sqlite3_db_release_memory(db)==SQLITE_OK);
    check("release frees unpinned node and index caches",
        pCache->nUsed==0 && pCache->nByte<=4096
        && indexCacheBytes(doltliteGetChunkStore(db))==0);
    check("release preserves configured budgets", pCache->nMaxByte==nBudget
        && doltliteGetChunkStore(db)->nIndexCacheSlot==nSlot);
    scan(db);
    check("cache refills after release", cacheBytes(pCache)>8*1024*1024
        && budgetMatches(db, 64*1024*1024));
    execSql(db, "PRAGMA shrink_memory");
    check("pragma releases both caches", pCache->nUsed==0
        && indexCacheBytes(doltliteGetChunkStore(db))==0);
  }
  execSql(db, "PRAGMA cache_size=-32768");
  scan(db);
  check("larger cache retains scan", cacheBytes(pCache)>8*1024*1024);
  execSql(db, "PRAGMA cache_size=100");
  check("positive budget shrinks immediately", combinedCacheBytes(db)<=100*4096);
  scan(db);
  check("positive budget bounds scan", combinedCacheBytes(db)<=100*4096);
  execSql(db, "PRAGMA cache_size=-2000");
  scan(db);
  check("negative budget bounds scan", combinedCacheBytes(db)<=2000*1024);
  check("prepare pinned scan", sqlite3_prepare_v2(db,
      "SELECT id, v FROM t ORDER BY id", -1, &p, 0)==SQLITE_OK);
  check("pin first row", sqlite3_step(p)==SQLITE_ROW);
  check("release with pinned cursor", sqlite3_db_release_memory(db)==SQLITE_OK);
  check("pinned row survives release", sqlite3_column_int(p, 0)==1
      && sqlite3_column_bytes(p, 1)==100);
  execSql(db, "PRAGMA cache_size=0");
  check("pinned row survives shrink", sqlite3_column_int(p, 0)==1
      && sqlite3_column_bytes(p, 1)==100);
  for(i=2; sqlite3_step(p)==SQLITE_ROW; i++){
    if( sqlite3_column_int(p, 0)!=i || sqlite3_column_bytes(p, 1)!=100 ) break;
  }
  check("pinned scan remains correct", i==100001);
  check("finalize pinned scan", sqlite3_finalize(p)==SQLITE_OK);
  check("minimum budget after unpin", combinedCacheBytes(db)<=4096);
  execSql(db, "PRAGMA cache_size=100; PRAGMA page_size=8192");
  check("positive budget follows page size", budgetMatches(db, 100*8192));
  execSql(db, "PRAGMA cache_size=-2000; PRAGMA page_size=4096");
  check("KiB budget is independent of page size",
      budgetMatches(db, 2000*1024));
  execSql(db, "PRAGMA cache_size=-2147483648");
  check("minimum signed integer KiB budget",
      budgetMatches(db, 2147483648LL*1024));
  check("large budget allocates lazily", combinedCacheBytes(db)<=4096);
  execSql(db, "PRAGMA page_size=8192; PRAGMA cache_size=2147483647");
  check("maximum signed integer page budget",
      budgetMatches(db, 2147483647LL*8192));
  execSql(db, "PRAGMA cache_size=-1");
  check("tiny KiB budget uses minimum", pCache->nMaxByte==4096);
  check("tiny budget disables index cache",
      doltliteGetChunkStore(db)->nIndexCacheSlot==0
      && indexCacheBytes(doltliteGetChunkStore(db))==0);
  testReload(db);
  scan(db);
  check("reloaded cache respects tiny budget", budgetMatches(db, 4096));

  check("close", sqlite3_close(db)==SQLITE_OK);
  dlTestRemoveDb(zPath);
  testNodes();
  testInternalNodes();
  testSharedPrefixes();
  testPointReadLeavesNotCompacted();
  testWideReleaseScanAccounting();
  testOwnedBounds();
  testDirectChildPtrs();
  testPutOwnedFastPathsAndCorrupt();
  testHashAndWeibullExact();
  testChunkCVAndPutParsedOwned();
  testCVBudgetPressureAndDemote();
  testBorrowedCacheWithCVsAndLifetime();
  testInitialBucketScalingAndIndexPrefixDir();
  {
    /* Steal-on-mutate (re-keying, refcount>1, error/OOM auto-free, dedup)
    ** and borrowed rebind + zero-growth ProllyCacheEntry check. */
    ProllyCache cache;
    ChunkStore cs;
    ProllyNodeBuilder b;
    ProllyHash h1, h2, hDup, hBor1, hBor2;
    ProllyCacheEntry *e1, *e2, *eDup, *eB;
    u8 *pData = 0, *pData2 = 0, *pDataDup = 0;
    u8 aCVs[16 * 32], aCVs2[16 * 32];
    int nData = 0, nCVs = 0, nCVs2 = 0, rc = SQLITE_OK, i;
    sqlite3_int64 nBefore = sqlite3_memory_used();

    check("ProllyCacheEntry zero growth on 64-bit",
          sizeof(void*)!=8 || sizeof(ProllyCacheEntry)==176);
    check("steal: init cache", prollyCacheInit(&cache, 256*1024)==SQLITE_OK);

    prollyNodeBuilderInit(&b, 0, PROLLY_NODE_INTKEY);
    for(i=0; i<30; i++){
      u8 k[8], v[96];
      prollyEncodeIntKey(i + 1, k);
      memset(v, (u8)(0x20 + i), sizeof(v));
      check("steal: add item", prollyNodeBuilderAdd(&b, k, 8, v, sizeof(v))==SQLITE_OK);
    }
    check("steal: finish node", prollyNodeBuilderFinish(&b, &pData, &nData)==SQLITE_OK);
    prollyNodeBuilderFree(&b);
    nCVs = prollyHashComputeWithCVs(pData, nData, &h1, aCVs, 16);
    check("steal: multi-chunk leaf", nCVs>=2);

    e1 = prollyCachePutParsedOwnedWithCVs(&cache, &h1, pData, nData, 0, aCVs, nCVs, &rc);
    check("steal: insert e1", e1!=0 && rc==SQLITE_OK && e1->nRef==1);
    check("steal: canSteal when nRef==1", prollyCacheCanSteal(&cache, e1)==1);

    /* Refcount > 1 must reject steal. */
    e2 = prollyCacheGet(&cache, &h1);
    check("steal: nRef==2 rejects canSteal",
          e2==e1 && e1->nRef==2 && prollyCacheCanSteal(&cache, e1)==0);
    prollyCacheRelease(&cache, e2);
    check("steal: nRef back to 1 allows canSteal", prollyCacheCanSteal(&cache, e1)==1);

    /* Mutate in-place and re-key under h2. */
    prollyCacheStealBegin(&cache, e1);
    check("steal: detached before mutate",
          e1->bTransient==1 && prollyCacheGet(&cache, &h1)==0 && cache.nUsed==0);
    {
      const u8 *pOldV; int nOldV;
      prollyNodeValue(&e1->node, 0, &pOldV, &nOldV);
      e1->pData[pOldV - e1->node.pData] ^= 0x55;
      prollyHashRehashDirty(e1->pData, nData, e1->aChunkCV,
                            prollyHashDirtyRange((int)(pOldV - e1->node.pData), 1), &h2);
    }
    prollyCacheStealFinish(&cache, e1, &h2, e1->aChunkCV, nCVs);
    check("steal: re-keyed under h2 with same pointer",
          e1->bTransient==0 && cache.nUsed==1 && cache.nByte==cacheBytes(&cache));
    e2 = prollyCacheGet(&cache, &h2);
    check("steal: lookup h2 returns stolen entry", e2==e1);
    prollyCacheRelease(&cache, e2);

    /* Simulate OOM/error after StealBegin: release auto-frees without leak or corruption. */
    prollyCacheStealBegin(&cache, e1);
    e1->pData[e1->node.pValData - e1->node.pData] ^= 0xaa;
    prollyCacheRelease(&cache, e1);
    check("steal: error abort leaves cache empty and consistent",
          cache.nUsed==0 && prollyCacheGet(&cache, &h2)==0
          && cache.nByte==cacheBytes(&cache));

    /* Dedup hit on StealFinish leaves stolen entry transient for clean free. */
    prollyNodeBuilderInit(&b, 0, PROLLY_NODE_INTKEY);
    {
      u8 k[8], v[64];
      prollyEncodeIntKey(7, k);
      memset(v, 0x11, sizeof(v));
      check("steal dedup: add", prollyNodeBuilderAdd(&b, k, 8, v, sizeof(v))==SQLITE_OK);
    }
    check("steal dedup: fin", prollyNodeBuilderFinish(&b, &pData2, &nData)==SQLITE_OK);
    prollyNodeBuilderFree(&b);
    pDataDup = (u8*)sqlite3_malloc(nData);
    check("steal dedup: alloc", pDataDup!=0);
    memcpy(pDataDup, pData2, nData);
    prollyHashCompute(pData2, nData, &hDup);
    pData2[nData - 1] ^= 0x01;
    prollyHashCompute(pData2, nData, &h1);
    eDup = prollyCachePutOwned(&cache, &hDup, pDataDup, nData, &rc);
    e1 = prollyCachePutOwned(&cache, &h1, pData2, nData, &rc);
    check("steal dedup: both inserted", eDup!=0 && e1!=0 && cache.nUsed==2);
    prollyCacheStealBegin(&cache, e1);
    e1->pData[nData - 1] ^= 0x01;
    prollyCacheStealFinish(&cache, e1, &hDup, 0, 0);
    check("steal dedup: collided entry stays transient", e1->bTransient==1 && cache.nUsed==1);
    prollyCacheRelease(&cache, e1);
    prollyCacheRelease(&cache, eDup);
    check("steal dedup: accounting exact", cache.nByte==cacheBytes(&cache));

    /* Borrowed entry cannot be stolen in-place, but can be rebound in-place. */
    check("rebind: open mem store",
          chunkStoreOpen(&cs, sqlite3_vfs_find(0), ":memory:", 0)==SQLITE_OK);
    {
      ChunkWriteBatch wb;
      ChunkWriteSlot s1, s2;
      void *pSeg1 = 0, *pSeg2 = 0;
      u8 *pTmp = 0; int nTmp = 0;
      prollyNodeBuilderInit(&b, 0, PROLLY_NODE_INTKEY);
      for(i=0; i<30; i++){
        u8 k[8], v[96];
        prollyEncodeIntKey(i + 100, k);
        memset(v, (u8)(0x40 + i), sizeof(v));
        check("rebind: add", prollyNodeBuilderAdd(&b, k, 8, v, sizeof(v))==SQLITE_OK);
      }
      check("rebind: fin", prollyNodeBuilderFinish(&b, &pTmp, &nTmp)==SQLITE_OK);
      prollyNodeBuilderFree(&b);
      chunkStoreWriteBatchInit(&cs, &wb);
      check("rebind: res1", chunkStoreReserveBatchSlot(&wb, nTmp, &s1)==SQLITE_OK);
      memcpy(s1.pPayload, pTmp, nTmp);
      nCVs = prollyHashComputeWithCVs(s1.pPayload, nTmp, &hBor1, aCVs, 16);
      check("rebind: com1", chunkStoreCommitReservedBatch(&wb, &s1, &hBor1, 1, &pSeg1)==SQLITE_OK);
      eB = prollyCacheInsertDirectWithCVs(&cache, &hBor1, s1.pPayload, nTmp, pSeg1, 0, aCVs, nCVs, &rc);
      chunkStoreBorrowRelease(pSeg1);
      check("rebind: borrowed cannot steal", eB!=0 && prollyCacheCanSteal(&cache, eB)==0);

      check("rebind: res2", chunkStoreReserveBatchSlot(&wb, nTmp, &s2)==SQLITE_OK);
      pTmp[nTmp - 1] ^= 0x77;
      memcpy(s2.pPayload, pTmp, nTmp);
      nCVs2 = prollyHashComputeWithCVs(s2.pPayload, nTmp, &hBor2, aCVs2, 16);
      check("rebind: com2", chunkStoreCommitReservedBatch(&wb, &s2, &hBor2, 1, &pSeg2)==SQLITE_OK);
      check("rebind: rebind succeeds in place",
            prollyCacheRebindBorrowed(&cache, eB, &hBor2, s2.pPayload, nTmp, pSeg2,
                                      &eB->node, aCVs2, nCVs2)==1);
      chunkStoreBorrowRelease(pSeg2);
      sqlite3_free(pTmp);
      check("rebind: old hash gone, new hash hits same entry",
            prollyCacheGet(&cache, &hBor1)==0 && cache.nByte==cacheBytes(&cache));
      e2 = prollyCacheGet(&cache, &hBor2);
      check("rebind: hBor2 returns eB", e2==eB);
      prollyCacheRelease(&cache, e2);
      prollyCacheRelease(&cache, eB);
    }
    prollyCacheFree(&cache);
    chunkStoreClose(&cs);
    check("steal/rebind: zero memory leaks", sqlite3_memory_used()==nBefore);
  }
  {
    /* File-backed in-place leaf-steal splice: delete, in-msize insert,
    ** realloc(+256) insert + follow-up zero-realloc insert, rightmost append,
    ** var-len delete (pParsed==0 fallback), CV chunk-count transitions
    ** (inline & heap), borrowed fallback, OOM safety, and file-backed SQL
    ** autocommit with secondary index. */
    ProllyCache cache;
    ProllyNodeBuilder b;
    ProllyHash hCur, hNext;
    ProllyCacheEntry *e1, *eLookup;
    u8 *pData = 0, *pRef = 0, *pSpliced = 0, *pOrigPtr = 0;
    u8 aCVs[16 * 32];
    int nData = 0, nRef = 0, nSpliced = 0, nCVs = 0, rc = SQLITE_OK, i;
    u8 bStolen = 0;
    ProllyNode parsed;
    sqlite3_int64 nBefore = sqlite3_memory_used();

    check("leaf_steal: init cache", prollyCacheInit(&cache, 512*1024)==SQLITE_OK);

    /* 1. Non-zero-val INTKEY leaf (~2.5 KB, 3 chunks): delete -> insert in msize
    ** -> insert triggering realloc(+256) -> second insert fitting without realloc
    ** -> rightmost append. */
    prollyNodeBuilderInit(&b, 0, PROLLY_NODE_INTKEY);
    for(i=0; i<24; i++){
      u8 k[8], v[96];
      prollyEncodeIntKey((i + 1) * 10, k);
      memset(v, (u8)(0x30 + i), sizeof(v));
      check("leaf_steal: add int", prollyNodeBuilderAdd(&b, k, 8, v, sizeof(v))==SQLITE_OK);
    }
    check("leaf_steal: fin int", prollyNodeBuilderFinish(&b, &pData, &nData)==SQLITE_OK);
    prollyNodeBuilderFree(&b);
    nCVs = prollyHashComputeWithCVs(pData, nData, &hCur, aCVs, 16);
    check("leaf_steal: 3 chunks", nCVs==3);
    e1 = prollyCachePutParsedOwnedWithCVs(&cache, &hCur, pData, nData, 0, aCVs, nCVs, &rc);
    check("leaf_steal: put e1", e1!=0 && rc==SQLITE_OK && e1->bInlineCV==1);
    pOrigPtr = e1->pData;

    /* Delete middle item (idx=10): fits in-place with zero realloc. */
    check("leaf_steal: ref del",
          prollyNodeSpliceLeaf(&e1->node, PROLLY_NODE_INTKEY, 10, 0, 0, 0, 0, 0, &pRef, &nRef)==SQLITE_OK);
    check("leaf_steal: inplace del",
          prollyMutateSpliceLeafInPlace(&cache, e1, PROLLY_NODE_INTKEY, 10, 0, 0, 0, 0, 0,
                                        &pSpliced, &nSpliced, &bStolen)==SQLITE_OK);
    check("leaf_steal: del zero realloc & byte exact",
          bStolen==2 && pSpliced==pOrigPtr && nSpliced==nRef && memcmp(pSpliced, pRef, nRef)==0);
    check("leaf_steal: del parsed",
          prollyCacheInitSplicedLeafNode(&parsed, &e1->node, PROLLY_NODE_INTKEY,
                                         pSpliced, nSpliced, 10, 0, 0)==1);
    nCVs = prollyHashComputeWithCVs(pSpliced, nSpliced, &hNext, aCVs, 16);
    prollyCacheStealFinishResized(&cache, e1, &hNext, nSpliced, &parsed, aCVs, nCVs);
    sqlite3_free(pRef); pRef = 0;
    check("leaf_steal: del accounting",
          e1->bTransient==0 && cache.nUsed==1 && cache.nByte==cacheBytes(&cache)
          && e1->node.nItems==23 && e1->node.nData==nSpliced);

    /* Insert at idx=10 right after delete: fits in existing msize with zero realloc. */
    {
      u8 kNew[8], vNew[96];
      prollyEncodeIntKey(115, kNew);
      memset(vNew, 0x77, sizeof(vNew));
      check("leaf_steal: ref ins1",
            prollyNodeSpliceLeaf(&e1->node, PROLLY_NODE_INTKEY, 10, 1, kNew, 8, vNew, 96, &pRef, &nRef)==SQLITE_OK);
      check("leaf_steal: inplace ins1",
            prollyMutateSpliceLeafInPlace(&cache, e1, PROLLY_NODE_INTKEY, 10, 1, kNew, 8, vNew, 96,
                                          &pSpliced, &nSpliced, &bStolen)==SQLITE_OK);
      check("leaf_steal: ins1 zero realloc & byte exact",
            bStolen==2 && pSpliced==pOrigPtr && nSpliced==nRef && memcmp(pSpliced, pRef, nRef)==0);
      check("leaf_steal: ins1 parsed",
            prollyCacheInitSplicedLeafNode(&parsed, &e1->node, PROLLY_NODE_INTKEY,
                                           pSpliced, nSpliced, 10, 1, 8)==1);
      nCVs = prollyHashComputeWithCVs(pSpliced, nSpliced, &hNext, aCVs, 16);
      prollyCacheStealFinishResized(&cache, e1, &hNext, nSpliced, &parsed, aCVs, nCVs);
      sqlite3_free(pRef); pRef = 0;
      check("leaf_steal: ins1 accounting", cache.nByte==cacheBytes(&cache) && e1->node.nItems==24);
    }

    /* Grow past original msize (triggers realloc +256 slack and CV count 3->4 -> heap CV),
    ** then append one more item at idx==nItems (rightmost append) fitting without realloc! */
    {
      u8 *pAfterGrow = 0;
      int grew = 0, step;
      for(step=0; step<8; step++){
        u8 kNew[8], vNew[96];
        int insIdx = (step == 7) ? (int)e1->node.nItems : 0;
        u64 prevAlloc = (u64)sqlite3_msize(e1->pData);
        prollyEncodeIntKey(step==7 ? 9999 : (5 - step), kNew);
        memset(vNew, (u8)(0x80 + step), sizeof(vNew));
        check("leaf_steal: ref grow",
              prollyNodeSpliceLeaf(&e1->node, PROLLY_NODE_INTKEY, insIdx, 1,
                                   kNew, 8, vNew, 96, &pRef, &nRef)==SQLITE_OK);
        check("leaf_steal: inplace grow",
              prollyMutateSpliceLeafInPlace(&cache, e1, PROLLY_NODE_INTKEY, insIdx, 1,
                                            kNew, 8, vNew, 96,
                                            &pSpliced, &nSpliced, &bStolen)==SQLITE_OK);
        check("leaf_steal: grow byte exact",
              bStolen==2 && nSpliced==nRef && memcmp(pSpliced, pRef, nRef)==0);
        if( (u64)nSpliced + PROLLY_NODE_BUFFER_SLOP > prevAlloc ){
          grew++;
          check("leaf_steal: realloc +256 slack",
                (u64)sqlite3_msize(e1->pData) >= (u64)nSpliced + PROLLY_NODE_BUFFER_SLOP + 256);
          pAfterGrow = e1->pData;
        }else if( pAfterGrow ){
          check("leaf_steal: follow-up insert reused slack without realloc",
                e1->pData==pAfterGrow);
          pAfterGrow = 0;
        }
        check("leaf_steal: grow parsed",
              prollyCacheInitSplicedLeafNode(&parsed, &e1->node, PROLLY_NODE_INTKEY,
                                             pSpliced, nSpliced, insIdx, 1, 8)==1);
        nCVs = prollyHashComputeWithCVs(pSpliced, nSpliced, &hNext, aCVs, 16);
        prollyCacheStealFinishResized(&cache, e1, &hNext, nSpliced, &parsed, aCVs, nCVs);
        sqlite3_free(pRef); pRef = 0;
        check("leaf_steal: grow accounting", cache.nByte==cacheBytes(&cache));
      }
      check("leaf_steal: triggered realloc growth and heap CV",
            grew>=1 && e1->aChunkCV!=0 && e1->bInlineCV==0 && e1->nChunkCV>=4);
      eLookup = prollyCacheGet(&cache, &hNext);
      check("leaf_steal: lookup after grow returns stolen entry", eLookup==e1);
      prollyCacheRelease(&cache, eLookup);
    }
    prollyCacheRelease(&cache, e1);

    /* 2. Zero-val BLOBKEY var-len leaf crossing 1024-byte CV boundary (2 chunks -> 1 chunk)
    ** with pParsed==0 fallback (var-len delete) -> clears aChunkCV cleanly! */
    {
      prollyNodeBuilderInit(&b, 0, PROLLY_NODE_BLOBKEY);
      for(i=0; i<36; i++){
        u8 k[36];
        int nK = 22 + (i % 7);
        memset(k, (u8)('a' + (i % 20)), (size_t)nK);
        k[0] = (u8)(i >> 8); k[1] = (u8)(i & 0xff);
        check("leaf_steal zv: add", prollyNodeBuilderAdd(&b, k, nK, 0, 0)==SQLITE_OK);
      }
      check("leaf_steal zv: fin", prollyNodeBuilderFinish(&b, &pData, &nData)==SQLITE_OK);
      prollyNodeBuilderFree(&b);
      nCVs = prollyHashComputeWithCVs(pData, nData, &hCur, aCVs, 16);
      check("leaf_steal zv: starts >1024", nData>1024 && nCVs==2);
      e1 = prollyCachePutParsedOwnedWithCVs(&cache, &hCur, pData, nData, 0, aCVs, nCVs, &rc);
      check("leaf_steal zv: put", e1!=0 && rc==SQLITE_OK && e1->aChunkCV!=0);
      while( e1->node.nData > 1024 && e1->node.nItems > 2 ){
        int delIdx = (e1->node.nItems % 2==0) ? 0 : (int)e1->node.nItems - 1;
        check("leaf_steal zv: ref del",
              prollyNodeSpliceLeaf(&e1->node, PROLLY_NODE_BLOBKEY, delIdx, 0, 0, 0, 0, 0, &pRef, &nRef)==SQLITE_OK);
        check("leaf_steal zv: inplace del",
              prollyMutateSpliceLeafInPlace(&cache, e1, PROLLY_NODE_BLOBKEY, delIdx, 0, 0, 0, 0, 0,
                                            &pSpliced, &nSpliced, &bStolen)==SQLITE_OK);
        check("leaf_steal zv: byte exact", nSpliced==nRef && memcmp(pSpliced, pRef, nRef)==0);
        if( nSpliced > 1024 ){
          nCVs = prollyHashComputeWithCVs(pSpliced, nSpliced, &hNext, aCVs, 16);
          prollyCacheStealFinishResized(&cache, e1, &hNext, nSpliced, 0, aCVs, nCVs);
        }else{
          prollyHashCompute(pSpliced, nSpliced, &hNext);
          prollyCacheStealFinishResized(&cache, e1, &hNext, nSpliced, 0, 0, 0);
        }
        sqlite3_free(pRef); pRef = 0;
        check("leaf_steal zv: accounting", cache.nByte==cacheBytes(&cache));
      }
      check("leaf_steal zv: CV cleared below 1024B",
            e1->node.nData<=1024 && e1->aChunkCV==0 && e1->nChunkCV==0);
      prollyCacheRelease(&cache, e1);
    }

    /* 3. Borrowed entry must NOT be stolen by prollyMutateBuildEditedLeaf. */
    {
      ChunkStore csB;
      ChunkWriteBatch wb;
      ChunkWriteSlot sl;
      void *pSeg = 0;
      u8 *pTmp = 0, *pOut = 0;
      int nTmp = 0, nOut = 0;
      u64 dirty = 0;
      const ProllyNode *pParsedOut = 0;
      u8 bOutStolen = 0, bOutDirect = 0;
      check("leaf_steal bor: open cs", chunkStoreOpen(&csB, sqlite3_vfs_find(0), ":memory:", 0)==SQLITE_OK);
      prollyNodeBuilderInit(&b, 0, PROLLY_NODE_BLOBKEY);
      for(i=0; i<10; i++){
        u8 k[16];
        memset(k, 'b', sizeof(k));
        k[0] = (u8)i;
        check("leaf_steal bor: add", prollyNodeBuilderAdd(&b, k, 16, 0, 0)==SQLITE_OK);
      }
      check("leaf_steal bor: fin", prollyNodeBuilderFinish(&b, &pTmp, &nTmp)==SQLITE_OK);
      prollyNodeBuilderFree(&b);
      chunkStoreWriteBatchInit(&csB, &wb);
      check("leaf_steal bor: res", chunkStoreReserveBatchSlot(&wb, nTmp, &sl)==SQLITE_OK);
      memcpy(sl.pPayload, pTmp, (size_t)nTmp);
      prollyHashCompute(sl.pPayload, nTmp, &hCur);
      check("leaf_steal bor: com", chunkStoreCommitReservedBatch(&wb, &sl, &hCur, 1, &pSeg)==SQLITE_OK);
      sqlite3_free(pTmp);
      e1 = prollyCacheInsertDirectWithCVs(&cache, &hCur, sl.pPayload, nTmp, pSeg, 0, 0, 0, &rc);
      chunkStoreBorrowRelease(pSeg);
      check("leaf_steal bor: inserted borrowed", e1!=0 && e1->pBorrow!=0 && !prollyCacheCanSteal(&cache, e1));
      rc = prollyMutateBuildEditedLeaf(&cache, e1, PROLLY_NODE_BLOBKEY, 3, -1, 0, 0,
                                       &pOut, &nOut, &dirty, &parsed, &pParsedOut,
                                       0, 0, &bOutStolen, &bOutDirect);
      check("leaf_steal bor: fell back to heap, did not steal borrowed",
            rc==SQLITE_OK && pOut!=0 && bOutStolen==0 && bOutDirect==0 && e1->bTransient==0);
      sqlite3_free(pOut);
      prollyCacheRelease(&cache, e1);
      chunkStoreClose(&csB);
    }

    prollyCacheFree(&cache);
    check("leaf_steal: zero memory leaks", sqlite3_memory_used()==nBefore);

    /* 4. OOM during sqlite3_realloc64 inside prollyMutateSpliceLeafInPlace:
    ** returns SQLITE_NOMEM, release auto-frees transient entry with 0 leaks. */
    {
      sqlite3_mem_methods methods;
      ProllyCache oomCache;
      u8 kBig[8], vBig[512];
      sqlite3_int64 nOomBefore;
      check("leaf_steal oom: shutdown", sqlite3_shutdown()==SQLITE_OK);
      check("leaf_steal oom: getmalloc", sqlite3_config(SQLITE_CONFIG_GETMALLOC, &payloadAllocator)==SQLITE_OK);
      methods = payloadAllocator;
      methods.xMalloc = payloadMalloc;
      methods.xRealloc = payloadRealloc;
      check("leaf_steal oom: setmalloc", sqlite3_config(SQLITE_CONFIG_MALLOC, &methods)==SQLITE_OK);
      check("leaf_steal oom: init", sqlite3_initialize()==SQLITE_OK);
      nOomBefore = sqlite3_memory_used();
      check("leaf_steal oom: init cache", prollyCacheInit(&oomCache, 64*1024)==SQLITE_OK);
      prollyNodeBuilderInit(&b, 0, PROLLY_NODE_INTKEY);
      for(i=0; i<4; i++){
        u8 k[8], v[32];
        prollyEncodeIntKey(i + 1, k);
        memset(v, (u8)(0x10 + i), sizeof(v));
        check("leaf_steal oom: add", prollyNodeBuilderAdd(&b, k, 8, v, sizeof(v))==SQLITE_OK);
      }
      check("leaf_steal oom: fin", prollyNodeBuilderFinish(&b, &pData, &nData)==SQLITE_OK);
      prollyNodeBuilderFree(&b);
      prollyHashCompute(pData, nData, &hCur);
      e1 = prollyCachePutOwned(&oomCache, &hCur, pData, nData, &rc);
      check("leaf_steal oom: put", e1!=0 && rc==SQLITE_OK);
      prollyEncodeIntKey(99, kBig);
      memset(vBig, 0xee, sizeof(vBig));
      failPayloadAlloc = 1;
      rc = prollyMutateSpliceLeafInPlace(&oomCache, e1, PROLLY_NODE_INTKEY, 2, 1,
                                         kBig, 8, vBig, sizeof(vBig),
                                         &pSpliced, &nSpliced, &bStolen);
      failPayloadAlloc = 0;
      check("leaf_steal oom: returns SQLITE_NOMEM & transient",
            rc==SQLITE_NOMEM && e1->bTransient==1);
      prollyCacheRelease(&oomCache, e1);
      check("leaf_steal oom: cache accounting clean", oomCache.nByte==cacheBytes(&oomCache));
      prollyCacheFree(&oomCache);
      check("leaf_steal oom: zero leaks", sqlite3_memory_used()==nOomBefore);
      check("leaf_steal oom: shutdown2", sqlite3_shutdown()==SQLITE_OK);
      check("leaf_steal oom: restore", sqlite3_config(SQLITE_CONFIG_MALLOC, &payloadAllocator)==SQLITE_OK);
      check("leaf_steal oom: reinit", sqlite3_initialize()==SQLITE_OK);
    }

    /* 5. File-backed SQL autocommit workload with secondary index exercising
    ** in-place leaf steal + fused prollyMutateFlushMany + exact cache accounting. */
    {
      sqlite3 *fDb = 0;
      ProllyCache *pFC;
      const char *zFPath = DOLTLITE_TEST_TMPDIR "/test_leaf_steal_sql.db";
      int j;
      dlTestRemoveDb(zFPath);
      check("leaf_steal sql: open", sqlite3_open(zFPath, &fDb)==SQLITE_OK);
      execSql(fDb, "PRAGMA synchronous=OFF");
      execSql(fDb, "CREATE TABLE t(id INTEGER PRIMARY KEY, k INTEGER, c TEXT)");
      execSql(fDb, "CREATE INDEX k_idx ON t(k)");
      execSql(fDb, "BEGIN");
      for(j=1; j<=1200; j++){
        char zSql[256];
        snprintf(zSql, sizeof(zSql),
                 "INSERT INTO t VALUES(%d, %d, printf('%%0100d', %d))",
                 j, (j * 73) % 1000, j);
        execSql(fDb, zSql);
      }
      execSql(fDb, "COMMIT");
      for(j=1; j<=200; j++){
        char zSql[256];
        snprintf(zSql, sizeof(zSql),
                 "UPDATE t SET k = k + 1 WHERE id = %d", ((j * 37) % 1200) + 1);
        execSql(fDb, zSql);
      }
      for(j=1201; j<=1240; j++){
        char zSql[256];
        snprintf(zSql, sizeof(zSql),
                 "INSERT INTO t VALUES(%d, %d, printf('%%0100d', %d))",
                 j, (j * 53) % 1000, j);
        execSql(fDb, zSql);
      }
      pFC = doltliteGetCache(fDb);
      check("leaf_steal sql: cache accounting exact",
            pFC && pFC->nByte==cacheBytes(pFC) && pFC->nByte<=pFC->nMaxByte);
      check("leaf_steal sql: integrity_check",
            strcmp(dlQueryScalarText(fDb, "PRAGMA integrity_check"), "ok")==0);
      check("leaf_steal sql: count",
            strcmp(dlQueryScalarText(fDb, "SELECT count(*) FROM t"), "1240")==0);
      check("leaf_steal sql: close", sqlite3_close(fDb)==SQLITE_OK);
      dlTestRemoveDb(zFPath);
    }
  }
  return dlTestSummary();
}
