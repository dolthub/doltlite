#ifndef DOLTLITE_ENABLE_CHUNK_SOURCE
# define DOLTLITE_ENABLE_CHUNK_SOURCE 1
#endif

#if defined(DOLTLITE_PROLLY) && DOLTLITE_ENABLE_CHUNK_SOURCE

#include "prolly_btree_int.h"
#include "doltlite_internal.h"
#include <sys/stat.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <unistd.h>
#include "lib/c_test_sql.h"

#define BASE_ROWS 2400
#define EXTRA_ROWS 100
#define ADVANCE_ROWS 25
#define PAYLOAD_BYTES 700
#define OVERSIZE_BYTES 17825792

#define SOURCE_NORMAL    0
#define SOURCE_NOTFOUND  1
#define SOURCE_CORRUPT   2
#define SOURCE_IOERR     3
#define SOURCE_BATCH_IOERR 4
#define SOURCE_ONE_NOTFOUND 5

typedef struct SourceCtx SourceCtx;
struct SourceCtx {
  ChunkStore store;
  int storeOpen;
  int mode;
  int failAfter;
  int nGet;
  int nGetMany;
  int nManyHash;
  int nMaxManyHash;
  int nRequest;
  int nReturned;
  int faultIssued;
  int lockSignalFd;
  int lockSignalArmed;
  unsigned char lastHash[PROLLY_HASH_SIZE];
  unsigned char faultHash[PROLLY_HASH_SIZE];
};

static int faultCode;

static int chunkSourceFaultCallback(int iCode){
  return iCode==faultCode;
}

static int runToError(sqlite3 *db, const char *zSql, char **pzErr);

static int openDb(const char *zPath, int flags, sqlite3 **ppDb){
  int rc = sqlite3_open_v2(zPath, ppDb, flags, 0);
  if( *ppDb ){
    sqlite3_extended_result_codes(*ppDb, 1);
    sqlite3_busy_timeout(*ppDb, 5000);
  }
  return rc;
}

static int queryInt64(sqlite3 *db, const char *zSql, sqlite3_int64 *pValue){
  sqlite3_stmt *pStmt = 0;
  int rc;
  *pValue = 0;
  rc = sqlite3_prepare_v2(db, zSql, -1, &pStmt, 0);
  if( rc==SQLITE_OK ){
    rc = sqlite3_step(pStmt);
    if( rc==SQLITE_ROW ){
      *pValue = sqlite3_column_int64(pStmt, 0);
      rc = SQLITE_OK;
    }else if( rc==SQLITE_DONE ){
      rc = SQLITE_NOTFOUND;
    }
  }
  if( pStmt ){
    int frc = sqlite3_finalize(pStmt);
    if( rc==SQLITE_OK && frc!=SQLITE_OK ) rc = frc;
  }
  return rc;
}

static int queryText(sqlite3 *db, const char *zSql, char **pzValue){
  sqlite3_stmt *pStmt = 0;
  int rc;
  *pzValue = 0;
  rc = sqlite3_prepare_v2(db, zSql, -1, &pStmt, 0);
  if( rc==SQLITE_OK ){
    rc = sqlite3_step(pStmt);
    if( rc==SQLITE_ROW ){
      const unsigned char *z = sqlite3_column_text(pStmt, 0);
      *pzValue = sqlite3_mprintf("%s", z ? (const char*)z : "");
      rc = *pzValue ? SQLITE_OK : SQLITE_NOMEM;
    }else if( rc==SQLITE_DONE ){
      rc = SQLITE_NOTFOUND;
    }
  }
  if( pStmt ){
    int frc = sqlite3_finalize(pStmt);
    if( rc==SQLITE_OK && frc!=SQLITE_OK ) rc = frc;
  }
  return rc;
}

static int queryResult(sqlite3 *db, const char *zSql, char **pzOut){
  sqlite3_stmt *pStmt = 0;
  sqlite3_str *pStr = 0;
  int rc;
  int nCol;
  *pzOut = 0;
  rc = sqlite3_prepare_v2(db, zSql, -1, &pStmt, 0);
  if( rc!=SQLITE_OK ) return rc;
  pStr = sqlite3_str_new(db);
  if( !pStr ){
    sqlite3_finalize(pStmt);
    return SQLITE_NOMEM;
  }
  nCol = sqlite3_column_count(pStmt);
  while( (rc=sqlite3_step(pStmt))==SQLITE_ROW ){
    int i;
    sqlite3_str_appendf(pStr, "R%d", nCol);
    for(i=0; i<nCol; i++){
      int eType = sqlite3_column_type(pStmt, i);
      if( eType==SQLITE_NULL ){
        sqlite3_str_appendall(pStr, "|N");
      }else{
        const unsigned char *z = sqlite3_column_text(pStmt, i);
        int n = sqlite3_column_bytes(pStmt, i);
        sqlite3_str_appendf(pStr, "|%d:%d:", eType, n);
        if( n>0 ) sqlite3_str_append(pStr, (const char*)z, n);
      }
    }
    sqlite3_str_appendchar(pStr, 1, '\n');
  }
  if( rc==SQLITE_DONE ) rc = SQLITE_OK;
  if( rc==SQLITE_OK && sqlite3_str_errcode(pStr)!=SQLITE_OK ){
    rc = sqlite3_str_errcode(pStr);
  }
  {
    int frc = sqlite3_finalize(pStmt);
    if( rc==SQLITE_OK && frc!=SQLITE_OK ) rc = frc;
  }
  if( rc==SQLITE_OK ){
    *pzOut = sqlite3_str_finish(pStr);
    if( !*pzOut ) rc = SQLITE_NOMEM;
  }else{
    sqlite3_free(sqlite3_str_finish(pStr));
  }
  return rc;
}

static void compareQuery(
  sqlite3 *a,
  sqlite3 *b,
  const char *zName,
  const char *zSql
){
  char *zA = 0;
  char *zB = 0;
  char zLabel[192];
  int rcA = queryResult(a, zSql, &zA);
  int rcB = queryResult(b, zSql, &zB);
  snprintf(zLabel, sizeof(zLabel), "%s executes on source", zName);
  check(zLabel, rcA==SQLITE_OK);
  snprintf(zLabel, sizeof(zLabel), "%s executes on lazy store", zName);
  check(zLabel, rcB==SQLITE_OK);
  snprintf(zLabel, sizeof(zLabel), "%s results match", zName);
  check(zLabel, rcA==SQLITE_OK && rcB==SQLITE_OK
                && zA && zB && strcmp(zA, zB)==0);
  if( rcA!=SQLITE_OK ){
    fprintf(stderr, "  source query error: %s\n  SQL: %s\n",
            sqlite3_errmsg(a), zSql);
  }
  if( rcB!=SQLITE_OK ){
    fprintf(stderr, "  lazy query error: %s\n  SQL: %s\n",
            sqlite3_errmsg(b), zSql);
  }
  sqlite3_free(zA);
  sqlite3_free(zB);
}

static void fillPayload(int iRow, char *zBuf){
  int i;
  int n = snprintf(zBuf, PAYLOAD_BYTES + 1, "row-%06d-", iRow);
  for(i=n; i<PAYLOAD_BYTES; i++){
    zBuf[i] = (char)('a' + ((iRow * 7 + i * 11) % 26));
  }
  zBuf[PAYLOAD_BYTES] = 0;
}

static int insertRows(sqlite3 *db, int iFirst, int nRow){
  sqlite3_stmt *pStmt = 0;
  char zPayload[PAYLOAD_BYTES + 1];
  int rc;
  int i;
  rc = sqlite3_prepare_v2(db,
      "INSERT INTO items(id,grp,payload) VALUES(?1,?2,?3)",
      -1, &pStmt, 0);
  if( rc!=SQLITE_OK ) return rc;
  for(i=0; i<nRow && rc==SQLITE_OK; i++){
    int iRow = iFirst + i;
    fillPayload(iRow, zPayload);
    sqlite3_bind_int(pStmt, 1, iRow);
    sqlite3_bind_int(pStmt, 2, iRow % 37);
    sqlite3_bind_text(pStmt, 3, zPayload, PAYLOAD_BYTES, SQLITE_TRANSIENT);
    rc = sqlite3_step(pStmt);
    if( rc==SQLITE_DONE ) rc = SQLITE_OK;
    sqlite3_reset(pStmt);
    sqlite3_clear_bindings(pStmt);
  }
  {
    int frc = sqlite3_finalize(pStmt);
    if( rc==SQLITE_OK && frc!=SQLITE_OK ) rc = frc;
  }
  return rc;
}

static int buildSource(const char *zPath, sqlite3 **ppDb){
  sqlite3 *db = 0;
  int rc;
  dlTestRemoveDb(zPath);
  rc = openDb(zPath, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE, &db);
  if( rc!=SQLITE_OK ) goto build_done;
  rc = dlExecSql(db,
      "CREATE TABLE items("
      " id INTEGER PRIMARY KEY, grp INTEGER NOT NULL, payload TEXT NOT NULL);"
      "CREATE INDEX items_grp ON items(grp);"
      "CREATE TABLE meta(k TEXT PRIMARY KEY, v TEXT NOT NULL);"
      "INSERT INTO meta VALUES('fixture','base');"
      "CREATE TABLE oversize_payload("
      " id INTEGER PRIMARY KEY, payload BLOB NOT NULL);"
      "INSERT INTO oversize_payload VALUES(1,randomblob(17825792));"
      "BEGIN");
  if( rc==SQLITE_OK ) rc = insertRows(db, 1, BASE_ROWS);
  if( rc==SQLITE_OK ) rc = dlExecSql(db, "COMMIT");
  else dlExecSql(db, "ROLLBACK");
  if( rc==SQLITE_OK ){
    rc = dlExecSql(db, "SELECT dolt_commit('-A','-m','base fixture')");
  }
  if( rc==SQLITE_OK ) rc = dlExecSql(db, "SELECT dolt_branch('sparse')");
  if( rc==SQLITE_OK ) rc = dlExecSql(db, "SELECT dolt_checkout('sparse')");
  if( rc==SQLITE_OK ){
    rc = dlExecSql(db,
      "UPDATE items SET payload=substr('sparse-'||payload,1,700) "
      "WHERE id%97=0;"
      "SELECT dolt_commit('-am','sparse changes')");
  }
  if( rc==SQLITE_OK ) rc = dlExecSql(db, "SELECT dolt_checkout('main')");
  if( rc==SQLITE_OK ) rc = dlExecSql(db, "SELECT dolt_branch('feature')");
  if( rc==SQLITE_OK ) rc = dlExecSql(db, "SELECT dolt_checkout('feature')");
  if( rc==SQLITE_OK ){
    rc = dlExecSql(db,
      "BEGIN;"
      "UPDATE items SET grp=grp+200, payload='feature-'||payload "
      " WHERE id%19=0;"
      "INSERT INTO items VALUES(9001,9,'feature-only');"
      "UPDATE meta SET v='feature';"
      "COMMIT;"
      "SELECT dolt_commit('-A','-m','feature work')");
  }
  if( rc==SQLITE_OK ) rc = dlExecSql(db, "SELECT dolt_checkout('main')");
  if( rc==SQLITE_OK ){
    rc = dlExecSql(db,
      "BEGIN;"
      "UPDATE items SET grp=grp+100, payload='main-'||payload "
      " WHERE id%17=0;"
      "DELETE FROM items WHERE id%41=0;"
      "UPDATE meta SET v='main';");
  }
  if( rc==SQLITE_OK ) rc = insertRows(db, 3001, EXTRA_ROWS);
  if( rc==SQLITE_OK ){
    rc = dlExecSql(db,
      "COMMIT; SELECT dolt_commit('-A','-m','main work')");
  }else{
    dlExecSql(db, "ROLLBACK");
  }
  if( rc==SQLITE_OK ){
    rc = dlExecSql(db,
      "SELECT dolt_remote('add','origin',"
      "'https://example.invalid/doltlite/chunks')");
  }

build_done:
  if( rc==SQLITE_OK ){
    *ppDb = db;
  }else if( db ){
    sqlite3_close(db);
  }
  return rc;
}

static int advanceSource(sqlite3 *db){
  int rc = dlExecSql(db,
      "BEGIN; UPDATE items SET grp=grp+1000, payload='advanced-'||payload "
      "WHERE id=1;");
  if( rc==SQLITE_OK ) rc = insertRows(db, 5001, ADVANCE_ROWS);
  if( rc==SQLITE_OK ){
    rc = dlExecSql(db,
      "COMMIT; SELECT dolt_commit('-A','-m','remote advance')");
  }else{
    dlExecSql(db, "ROLLBACK");
  }
  return rc;
}

static void sourceResetCounters(SourceCtx *p){
  p->nGet = 0;
  p->nGetMany = 0;
  p->nManyHash = 0;
  p->nMaxManyHash = 0;
  p->nRequest = 0;
  p->nReturned = 0;
  p->faultIssued = 0;
  memset(p->lastHash, 0, sizeof(p->lastHash));
  memset(p->faultHash, 0, sizeof(p->faultHash));
}

static int sourceOpen(SourceCtx *p, const char *zPath){
  int rc;
  memset(&p->store, 0, sizeof(p->store));
  rc = chunkStoreOpen(&p->store, sqlite3_vfs_find(0), zPath,
      SQLITE_OPEN_READONLY | SQLITE_OPEN_MAIN_DB);
  p->storeOpen = rc==SQLITE_OK;
  return rc;
}

static void sourceClose(SourceCtx *p){
  if( p->storeOpen ) chunkStoreClose(&p->store);
  p->storeOpen = 0;
}

static int sourceSignalLockRelease(SourceCtx *p){
  char c = 'x';
  if( !p->lockSignalArmed ) return DOLTLITE_SOURCE_OK;
  p->lockSignalArmed = 0;
  return write(p->lockSignalFd, &c, 1)==1
      ? DOLTLITE_SOURCE_OK : DOLTLITE_SOURCE_IOERR;
}

static int sourceFetchOne(
  SourceCtx *p,
  const unsigned char *aHash,
  unsigned char **ppBytes,
  int *pnBytes
){
  ProllyHash hash;
  int rc;
  *ppBytes = 0;
  *pnBytes = 0;
  p->nRequest++;
  memcpy(p->lastHash, aHash, PROLLY_HASH_SIZE);
  memcpy(&hash, aHash, sizeof(hash));
  if( p->mode==SOURCE_NOTFOUND ) return DOLTLITE_SOURCE_NOTFOUND;
  if( p->mode==SOURCE_ONE_NOTFOUND
   && memcmp(p->faultHash, aHash, PROLLY_HASH_SIZE)==0 ){
    p->faultIssued = 1;
    return DOLTLITE_SOURCE_NOTFOUND;
  }
  if( p->mode==SOURCE_IOERR && p->nRequest>p->failAfter ){
    p->faultIssued = 1;
    memcpy(p->faultHash, aHash, PROLLY_HASH_SIZE);
    return DOLTLITE_SOURCE_IOERR;
  }
  rc = chunkStoreGet(&p->store, &hash, ppBytes, pnBytes);
  if( rc==SQLITE_NOTFOUND ) return DOLTLITE_SOURCE_NOTFOUND;
  if( rc!=SQLITE_OK ) return DOLTLITE_SOURCE_IOERR;
  p->nReturned++;
  if( p->mode==SOURCE_CORRUPT && !p->faultIssued ){
    if( *pnBytes>0 ) (*ppBytes)[0] ^= 0x80;
    p->faultIssued = 1;
    memcpy(p->faultHash, aHash, PROLLY_HASH_SIZE);
  }
  return DOLTLITE_SOURCE_OK;
}

static int sourceGet(
  void *pCtx,
  const unsigned char aHash[PROLLY_HASH_SIZE],
  unsigned char **ppBytes,
  int *pnBytes
){
  SourceCtx *p = (SourceCtx*)pCtx;
  int rc;
  p->nGet++;
  rc = sourceFetchOne(p, aHash, ppBytes, pnBytes);
  if( rc==DOLTLITE_SOURCE_OK ) rc = sourceSignalLockRelease(p);
  return rc;
}

static int sourceGetMany(
  void *pCtx,
  int nHash,
  const unsigned char *aHash,
  unsigned char **apBytes,
  int *anBytes
){
  SourceCtx *p = (SourceCtx*)pCtx;
  int i;
  int rc = DOLTLITE_SOURCE_OK;
  p->nGetMany++;
  p->nManyHash += nHash;
  if( nHash>p->nMaxManyHash ) p->nMaxManyHash = nHash;
  for(i=0; i<nHash; i++){
    apBytes[i] = 0;
    anBytes[i] = 0;
  }
  if( p->mode==SOURCE_NOTFOUND || p->mode==SOURCE_IOERR ){
    return DOLTLITE_SOURCE_OK;
  }
  if( p->mode==SOURCE_BATCH_IOERR ){
    if( nHash<2 ) return DOLTLITE_SOURCE_IOERR;
    rc = sourceFetchOne(p, aHash, &apBytes[0], &anBytes[0]);
    if( rc!=DOLTLITE_SOURCE_OK ) return rc;
    p->nRequest++;
    p->faultIssued = 1;
    memcpy(p->lastHash, aHash + PROLLY_HASH_SIZE, PROLLY_HASH_SIZE);
    memcpy(p->faultHash, aHash + PROLLY_HASH_SIZE, PROLLY_HASH_SIZE);
    return DOLTLITE_SOURCE_IOERR;
  }
  for(i=0; i<nHash; i++){
    rc = sourceFetchOne(p, aHash + i*PROLLY_HASH_SIZE,
                        &apBytes[i], &anBytes[i]);
    if( rc==DOLTLITE_SOURCE_NOTFOUND ){
      rc = DOLTLITE_SOURCE_OK;
      continue;
    }
    if( rc!=DOLTLITE_SOURCE_OK ) return rc;
  }
  return sourceSignalLockRelease(p);
}

static void initSourceApi(SourceCtx *p, doltlite_chunk_source *pApi){
  memset(pApi, 0, sizeof(*pApi));
  pApi->iVersion = 1;
  pApi->pCtx = p;
  pApi->xGet = sourceGet;
  pApi->xGetMany = sourceGetMany;
}

static int serializeRefs(SourceCtx *p, unsigned char **ppRefs, int *pnRefs){
  *ppRefs = 0;
  *pnRefs = 0;
  return chunkStoreSerializeRefsToBlob(&p->store, ppRefs, pnRefs);
}

static int createLazyFile(
  const char *zPath,
  const unsigned char *pRefs,
  int nRefs
){
  sqlite3 *db = 0;
  int rc;
  dlTestRemoveDb(zPath);
  rc = openDb(zPath, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE, &db);
  if( rc==SQLITE_OK ) rc = doltlite_init_lazy(db, pRefs, nRefs);
  if( db ){
    int crc = sqlite3_close(db);
    if( rc==SQLITE_OK && crc!=SQLITE_OK ) rc = crc;
  }
  return rc;
}

static int createOriginLazyFile(const char *zPath, const char *zSource){
  sqlite3 *db = 0;
  char *zUrl = 0;
  char *zSql = 0;
  int rc;
  dlTestRemoveDb(zPath);
  rc = openDb(zPath, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE, &db);
  if( rc==SQLITE_OK ){
    zUrl = sqlite3_mprintf("file://%s", zSource);
    zSql = zUrl ? sqlite3_mprintf(
        "SELECT dolt_clone('--lazy',%Q)", zUrl) : 0;
    if( !zSql ) rc = SQLITE_NOMEM;
  }
  if( rc==SQLITE_OK ) rc = dlExecSql(db, zSql);
  sqlite3_free(zSql);
  sqlite3_free(zUrl);
  if( db ){
    int crc = sqlite3_close(db);
    if( rc==SQLITE_OK && crc!=SQLITE_OK ) rc = crc;
  }
  return rc;
}

static int collectMissingHashes(
  ChunkStore *pDest,
  const ChunkIndexEntry *aEntry,
  int nEntry,
  ProllyHash *aOut,
  int nWant,
  int bIncludeSource,
  int *pnOut
){
  int rc = SQLITE_OK;
  int i;
  for(i=0; i<nEntry && *pnOut<nWant; i++){
    int has = 0;
    rc = chunkStoreHas(pDest, &aEntry[i].hash, &has);
    if( rc!=SQLITE_OK ) return rc;
    if( !has && bIncludeSource ){
      rc = chunkStoreSourceHas(pDest, &aEntry[i].hash, &has);
      if( rc!=SQLITE_OK ) return rc;
    }
    if( !has ) aOut[(*pnOut)++] = aEntry[i].hash;
  }
  return SQLITE_OK;
}

static int findMissingHashesImpl(
  sqlite3 *db,
  SourceCtx *pCtx,
  ProllyHash *aOut,
  int nWant,
  int bIncludeSource
){
  Btree *pBtree = db->aDb[0].pBt;
  ChunkStore *pDest;
  const ChunkIndexEntry *aEntry = 0;
  int nEntry = 0;
  int nOut = 0;
  int rc;
  if( !pBtree || !sqlite3BtreeIsDoltliteFormat(pBtree) ){
    return SQLITE_NOTFOUND;
  }
  sqlite3_mutex_enter(db->mutex);
  sqlite3BtreeEnter(pBtree);
  pDest = doltliteBtreeChunkStore(pBtree);
  rc = csMaterializeIndex(&pCtx->store);
  if( rc==SQLITE_OK ){
    chunkIndexGetEntries(&pCtx->store.index, &nEntry, &aEntry);
    rc = collectMissingHashes(
        pDest, aEntry, nEntry, aOut, nWant, bIncludeSource, &nOut);
  }
  if( rc==SQLITE_OK && nOut<nWant ){
    chunkStagingGetRecent(&pCtx->store.staging, &nEntry, &aEntry);
    rc = collectMissingHashes(
        pDest, aEntry, nEntry, aOut, nWant, bIncludeSource, &nOut);
  }
  if( rc==SQLITE_OK && nOut<nWant ){
    chunkStagingGetPending(&pCtx->store.staging, &nEntry, &aEntry);
    rc = collectMissingHashes(
        pDest, aEntry, nEntry, aOut, nWant, bIncludeSource, &nOut);
  }
  sqlite3BtreeLeave(pBtree);
  sqlite3_mutex_leave(db->mutex);
  if( rc==SQLITE_OK && nOut<nWant ) rc = SQLITE_NOTFOUND;
  return rc;
}

static int findMissingHashes(
  sqlite3 *db,
  SourceCtx *pCtx,
  ProllyHash *aOut,
  int nWant
){
  return findMissingHashesImpl(db, pCtx, aOut, nWant, 0);
}

static int findUncachedHashes(
  sqlite3 *db,
  SourceCtx *pCtx,
  ProllyHash *aOut,
  int nWant
){
  return findMissingHashesImpl(db, pCtx, aOut, nWant, 1);
}

static int getDbChunk(
  sqlite3 *db,
  const ProllyHash *pHash,
  unsigned char **ppData,
  int *pnData
){
  Btree *pBtree = db->aDb[0].pBt;
  ChunkStore *pStore;
  int rc;
  if( !pBtree || !sqlite3BtreeIsDoltliteFormat(pBtree) ){
    return SQLITE_NOTFOUND;
  }
  sqlite3_mutex_enter(db->mutex);
  sqlite3BtreeEnter(pBtree);
  pStore = doltliteBtreeChunkStore(pBtree);
  rc = chunkStoreGet(pStore, pHash, ppData, pnData);
  sqlite3BtreeLeave(pBtree);
  sqlite3_mutex_leave(db->mutex);
  return rc;
}

static void testLocalGc(
  const char *zPrefix,
  sqlite3 *sourceDb,
  SourceCtx *pCtx,
  doltlite_chunk_source *pApi,
  const unsigned char *pRefs,
  int nRefs
){
  sqlite3 *db = 0;
  ProllyHash catalog, cachedRoot, missingTip;
  unsigned char *pData = 0;
  char *zSql = 0;
  char zPath[192], zCopy[192];
  sqlite3_int64 value = 0;
  int nData = 0;
  int mode, rc, has;

  snprintf(zPath, sizeof(zPath), "%s_gc.db", zPrefix);
  snprintf(zCopy, sizeof(zCopy), "%s_gc_copy.db", zPrefix);
  dlTestRemoveDb(zCopy);
  pCtx->mode = SOURCE_NORMAL;
  sqlite3_mutex_enter(sourceDb->mutex);
  sqlite3BtreeEnter(sourceDb->aDb[0].pBt);
  rc = doltliteResolveCatalogHashForRef(sourceDb, "feature", &catalog);
  if( rc==SQLITE_OK ){
    rc = doltliteLoadTableRootByName(sourceDb, &catalog, "items",
                                    &cachedRoot, 0, 0);
  }
  sqlite3BtreeLeave(sourceDb->aDb[0].pBt);
  sqlite3_mutex_leave(sourceDb->mutex);
  if( rc==SQLITE_OK ){
    rc = chunkStoreFindBranch(&pCtx->store, "feature", &missingTip);
  }
  check("find remote graph for local GC", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto local_gc_done;
  rc = createLazyFile(zPath, pRefs, nRefs);
  if( rc==SQLITE_OK ) rc = openDb(zPath, SQLITE_OPEN_READWRITE, &db);
  if( rc==SQLITE_OK ) rc = doltlite_set_chunk_source(db, "main", pApi);
  check("open partial store for local GC", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto local_gc_done;
  rc = queryInt64(db, "SELECT id FROM items WHERE id=1", &value);
  check("materialize one row before local GC", rc==SQLITE_OK && value==1);
  rc = dlExecSql(db,
      "CREATE TABLE local_work(id INTEGER PRIMARY KEY);"
      "INSERT INTO local_work VALUES(42);"
      "SELECT dolt_commit('-Am','local work');"
      "INSERT INTO local_work VALUES(43);");
  check("create committed and working local data before GC", rc==SQLITE_OK);
  rc = getDbChunk(db, &cachedRoot, &pData, &nData);
  check("cache a chunk below a missing branch tip", rc==SQLITE_OK && nData>0);
  sqlite3_free(pData);
  pData = 0;

  for(mode=0; mode<3; mode++){
    pCtx->mode = mode==0 ? SOURCE_NORMAL
                        : mode==1 ? SOURCE_IOERR : SOURCE_NOTFOUND;
    pCtx->failAfter = 0;
    sourceResetCounters(pCtx);
    has = 1;
    rc = chunkStoreHas(doltliteGetChunkStore(db), &missingTip, &has);
    check("GC fixture still has an uncached branch tip", rc==SQLITE_OK && !has);
    rc = dlExecSql(db, "SELECT dolt_gc(); SELECT dolt_gc();");
    check("repeated GC succeeds on partial store", rc==SQLITE_OK);
    check("GC never requests source chunks",
          pCtx->nGet==0 && pCtx->nGetMany==0 && pCtx->nRequest==0);
    sourceResetCounters(pCtx);
    rc = queryInt64(db, "PRAGMA wal_checkpoint", &value);
    check("partial checkpoint completes without busy", rc==SQLITE_OK && value==0);
    check("checkpoint never requests source chunks",
          pCtx->nGet==0 && pCtx->nGetMany==0 && pCtx->nRequest==0);
    sqlite3_close(db);
    db = 0;
    sourceResetCounters(pCtx);
    rc = openDb(zPath, SQLITE_OPEN_READWRITE, &db);
    if( rc==SQLITE_OK ) rc = doltlite_set_chunk_source(db, "main", pApi);
    check("reopen partial store after compaction", rc==SQLITE_OK);
    if( rc!=SQLITE_OK ) goto local_gc_done;
    rc = queryInt64(db, "SELECT id FROM items WHERE id=1", &value);
    check("cached row survives compaction and reopen", rc==SQLITE_OK && value==1);
    rc = queryInt64(db, "SELECT sum(id) FROM local_work", &value);
    check("committed and working local rows survive GC", rc==SQLITE_OK && value==85);
    rc = getDbChunk(db, &cachedRoot, &pData, &nData);
    check("cached descendant survives missing parent and reopen",
          rc==SQLITE_OK && nData>0);
    sqlite3_free(pData);
    pData = 0;
    check("reopen and cached reads need no source callbacks",
          pCtx->nGet==0 && pCtx->nGetMany==0 && pCtx->nRequest==0);
  }

  sourceResetCounters(pCtx);
  zSql = sqlite3_mprintf("VACUUM INTO %Q", zCopy);
  {
    char *zVacErr = 0;
    rc = zSql ? runToError(db, zSql, &zVacErr) : SQLITE_NOMEM;
    check("VACUUM INTO refuses incomplete partial store offline", rc!=SQLITE_OK);
    check("VACUUM INTO offline error names missing source chunk",
          zVacErr && strstr(zVacErr, "chunk source did not contain")!=0);
    sqlite3_free(zVacErr);
  }
  dlTestRemoveDb(zCopy);

  pCtx->mode = SOURCE_NORMAL;
  sourceResetCounters(pCtx);
  rc = zSql ? dlExecSql(db, zSql) : SQLITE_NOMEM;
  check("VACUUM INTO materializes partial store when source online", rc==SQLITE_OK);
  check("VACUUM INTO fetches missing source chunks when materializing",
        pCtx->nGet>0 || pCtx->nGetMany>0);
  if( rc!=SQLITE_OK ) goto local_gc_done;
  sqlite3_close(db);
  db = 0;
  rc = openDb(zCopy, SQLITE_OPEN_READWRITE, &db);
  check("reopen materialized VACUUM INTO copy without chunk source",
        rc==SQLITE_OK);
  if( rc==SQLITE_OK ){
    char *zCheck = 0;
    rc = queryText(db, "PRAGMA integrity_check", &zCheck);
    check("materialized VACUUM INTO copy passes integrity_check",
          rc==SQLITE_OK && zCheck && strcmp(zCheck, "ok")==0);
    sqlite3_free(zCheck);
  }
  if( rc==SQLITE_OK ) rc = getDbChunk(db, &cachedRoot, &pData, &nData);
  check("materialized VACUUM INTO copy keeps cached descendant standalone",
        rc==SQLITE_OK && nData>0);
  if( rc==SQLITE_OK ){
    rc = queryInt64(db, "SELECT sum(id) FROM local_work", &value);
    check("materialized VACUUM INTO copy keeps local work standalone",
          rc==SQLITE_OK && value==85);
  }

local_gc_done:
  sqlite3_free(zSql);
  sqlite3_free(pData);
  if( db ) sqlite3_close(db);
  pCtx->mode = SOURCE_NORMAL;
  sourceResetCounters(pCtx);
  dlTestRemoveDb(zPath);
  dlTestRemoveDb(zCopy);
}

static int resetTreeCache(sqlite3 *db){
  Btree *pBtree = db->aDb[0].pBt;
  int rc;
  if( !pBtree || !sqlite3BtreeIsDoltliteFormat(pBtree) ){
    return SQLITE_NOTFOUND;
  }
  sqlite3_mutex_enter(db->mutex);
  sqlite3BtreeEnter(pBtree);
  prollyCacheFree(&pBtree->pBt->cache);
  rc = prollyCacheInit(&pBtree->pBt->cache, PROLLY_DEFAULT_CACHE_BYTES);
  chunkStoreCatalogMapCacheFree(pBtree->pBt->pStore);
  sqlite3BtreeLeave(pBtree);
  sqlite3_mutex_leave(db->mutex);
  return rc;
}

static void testCompleteGcWithSource(
  const char *zPrefix,
  SourceCtx *pCtx,
  doltlite_chunk_source *pApi
){
  sqlite3 *db = 0;
  ProllyHash discarded;
  char zPath[192];
  char *zHash = 0;
  int rc, has = 0;

  snprintf(zPath, sizeof(zPath), "%s_complete_gc.db", zPrefix);
  dlTestRemoveDb(zPath);
  rc = openDb(zPath, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE, &db);
  if( rc==SQLITE_OK ){
    rc = dlExecSql(db,
        "CREATE TABLE t(id INTEGER PRIMARY KEY);"
        "SELECT dolt_commit('-Am','base');"
        "SELECT dolt_checkout('-b','garbage');"
        "INSERT INTO t VALUES(1);"
        "SELECT dolt_commit('-Am','discard');");
  }
  if( rc==SQLITE_OK ) rc = queryText(db, "SELECT dolt_hashof('HEAD')", &zHash);
  if( rc==SQLITE_OK ) rc = doltliteHexToHash(zHash, &discarded);
  if( rc==SQLITE_OK ){
    rc = dlExecSql(db,
        "SELECT dolt_checkout('main'); SELECT dolt_branch('-D','garbage');");
  }
  if( rc==SQLITE_OK ) rc = doltlite_set_chunk_source(db, "main", pApi);
  check("create complete local graph with source installed", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto complete_gc_done;
  rc = chunkStoreHas(doltliteGetChunkStore(db), &discarded, &has);
  check("discarded branch tip exists before GC", rc==SQLITE_OK && has);
  pCtx->mode = SOURCE_IOERR;
  pCtx->failAfter = 0;
  sourceResetCounters(pCtx);
  rc = dlExecSql(db, "SELECT dolt_gc()");
  check("complete graph GC succeeds with offline source", rc==SQLITE_OK);
  rc = chunkStoreHas(doltliteGetChunkStore(db), &discarded, &has);
  check("complete graph GC still collects unreachable chunks", rc==SQLITE_OK && !has);
  check("complete graph GC needs no source requests",
        pCtx->nGet==0 && pCtx->nGetMany==0 && pCtx->nRequest==0);

complete_gc_done:
  sqlite3_free(zHash);
  if( db ) sqlite3_close(db);
  pCtx->mode = SOURCE_NORMAL;
  sourceResetCounters(pCtx);
  dlTestRemoveDb(zPath);
}

static void testGcSkipsSourceCacheDiamond(const char *zPrefix){
  sqlite3 *srcDb = 0;
  sqlite3 *db = 0;
  SourceCtx ctx;
  doltlite_chunk_source api;
  unsigned char *pRefs = 0;
  int nRefs = 0;
  char zSrc[192], zLazy[192];
  char *zTipHex = 0;
  char *zSql = 0;
  ProllyHash diamondTip, localExtra;
  ChunkStore *cs;
  ChunkIndexSpool *pSpool = 0;
  sqlite3_int64 nLog = 0, val = 0;
  int i, rc, srcHas = 0, localIdx = -1, inTxn = 0, hasExtra = 0;
  const int nDiamond = 16;

  memset(&ctx, 0, sizeof(ctx));
  memset(&diamondTip, 0, sizeof(diamondTip));
  memset(&localExtra, 0, sizeof(localExtra));
  snprintf(zSrc, sizeof(zSrc), "%s_diamond_src.db", zPrefix);
  snprintf(zLazy, sizeof(zLazy), "%s_diamond_lazy.db", zPrefix);
  dlTestRemoveDb(zSrc);
  dlTestRemoveDb(zLazy);

  rc = openDb(zSrc, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE, &srcDb);
  if( rc==SQLITE_OK ){
    rc = dlExecSql(srcDb,
        "CREATE TABLE d(id INTEGER PRIMARY KEY, side TEXT NOT NULL);"
        "INSERT INTO d VALUES(0,'base');"
        "SELECT dolt_commit('-Am','diamond base');"
        "SELECT dolt_checkout('-b','diamond');");
  }
  for(i=1; rc==SQLITE_OK && i<=nDiamond; i++){
    zSql = sqlite3_mprintf(
        "SELECT dolt_branch('side');"
        "SELECT dolt_checkout('side');"
        "INSERT INTO d VALUES(%d,'side');"
        "SELECT dolt_commit('-Am','side %d');"
        "SELECT dolt_checkout('diamond');"
        "INSERT INTO d VALUES(%d,'main');"
        "SELECT dolt_commit('-Am','main %d');"
        "SELECT dolt_merge('side');"
        "SELECT dolt_branch('-D','side');",
        i*2, i, i*2+1, i);
    rc = zSql ? dlExecSql(srcDb, zSql) : SQLITE_NOMEM;
    sqlite3_free(zSql);
    zSql = 0;
  }
  if( rc==SQLITE_OK ){
    rc = queryText(srcDb, "SELECT dolt_hashof('HEAD')", &zTipHex);
  }
  if( rc==SQLITE_OK ){
    rc = doltliteHexToHash(zTipHex, &diamondTip);
  }
  if( rc==SQLITE_OK ){
    rc = dlExecSql(srcDb,
        "SELECT dolt_branch('diamond_alias');"
        "SELECT dolt_checkout('main');");
  }
  if( srcDb ){
    sqlite3_close(srcDb);
    srcDb = 0;
  }
  check("build diamond DAG source repository", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto diamond_done;

  rc = sourceOpen(&ctx, zSrc);
  if( rc==SQLITE_OK ){
    initSourceApi(&ctx, &api);
    rc = serializeRefs(&ctx, &pRefs, &nRefs);
  }
  if( rc==SQLITE_OK ) rc = createLazyFile(zLazy, pRefs, nRefs);
  if( rc==SQLITE_OK ) rc = openDb(zLazy, SQLITE_OPEN_READWRITE, &db);
  if( rc==SQLITE_OK ) rc = doltlite_set_chunk_source(db, "main", &api);
  check("open lazy store for diamond GC", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto diamond_done;

  /* Load the diamond DAG under a graph lock so chunks land in csSourceCache
  ** without being persisted into the local chunk store. */
  rc = dlExecSql(db, "BEGIN IMMEDIATE");
  if( rc==SQLITE_OK ) inTxn = 1;
  if( rc==SQLITE_OK ){
    rc = queryInt64(db, "SELECT count(*) FROM dolt_log('diamond')", &nLog);
  }
  if( inTxn ){
    int rrc = dlExecSql(db, "ROLLBACK");
    if( rc==SQLITE_OK ) rc = rrc;
    inTxn = 0;
  }
  check("cache diamond DAG in source memory cache",
        rc==SQLITE_OK && nLog==nDiamond*3+2);
  if( rc!=SQLITE_OK ) goto diamond_done;

  rc = dlExecSql(db,
      "CREATE TABLE local_keep(id INTEGER PRIMARY KEY);"
      "INSERT INTO local_keep VALUES(77);"
      "SELECT dolt_commit('-Am','local commit on cached diamond');"
      "SELECT dolt_checkout('-b','local_extra');"
      "INSERT INTO local_keep VALUES(88);"
      "SELECT dolt_commit('-Am','discarded local branch');");
  if( rc==SQLITE_OK ){
    sqlite3_free(zTipHex);
    zTipHex = 0;
    rc = queryText(db, "SELECT dolt_hashof('HEAD')", &zTipHex);
  }
  if( rc==SQLITE_OK ) rc = doltliteHexToHash(zTipHex, &localExtra);
  if( rc==SQLITE_OK ){
    rc = dlExecSql(db,
        "SELECT dolt_checkout('main');"
        "SELECT dolt_branch('-D','local_extra');");
  }
  check("create local commits referencing cached diamond", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto diamond_done;

  cs = doltliteGetChunkStore(db);
  sqlite3_mutex_enter(db->mutex);
  sqlite3BtreeEnter(db->aDb[0].pBt);
  rc = chunkStoreSourceHas(cs, &diamondTip, &srcHas);
  if( rc==SQLITE_OK ) rc = csIndexSnapshot(cs, 1, &pSpool);
  if( rc==SQLITE_OK ) rc = csIndexSpoolFind(pSpool, &diamondTip, &localIdx);
  csIndexSpoolFree(pSpool);
  pSpool = 0;
  sqlite3BtreeLeave(db->aDb[0].pBt);
  sqlite3_mutex_leave(db->mutex);
  check("diamond tip is in source cache only, not local index",
        rc==SQLITE_OK && srcHas && localIdx<0);
  if( rc!=SQLITE_OK ) goto diamond_done;

  ctx.mode = SOURCE_IOERR;
  ctx.failAfter = 0;
  sourceResetCounters(&ctx);
  rc = dlExecSql(db, "SELECT dolt_gc()");
  check("GC succeeds with cached remote diamond DAG", rc==SQLITE_OK);
  check("diamond GC never requests source chunks",
        ctx.nGet==0 && ctx.nGetMany==0 && ctx.nRequest==0);

  sqlite3_mutex_enter(db->mutex);
  sqlite3BtreeEnter(db->aDb[0].pBt);
  rc = chunkStoreHas(cs, &localExtra, &hasExtra);
  sqlite3BtreeLeave(db->aDb[0].pBt);
  sqlite3_mutex_leave(db->mutex);
  check("GC treats source-cache-only boundary as partial and keeps local chunks",
        rc==SQLITE_OK && hasExtra);

  sqlite3_close(db);
  db = 0;
  ctx.mode = SOURCE_NORMAL;
  sourceResetCounters(&ctx);
  rc = openDb(zLazy, SQLITE_OPEN_READWRITE, &db);
  if( rc==SQLITE_OK ) rc = doltlite_set_chunk_source(db, "main", &api);
  if( rc==SQLITE_OK ){
    rc = queryInt64(db, "SELECT id FROM local_keep", &val);
  }
  check("local data survives diamond GC and reopen",
        rc==SQLITE_OK && val==77);

diamond_done:
  if( inTxn && db ) dlExecSql(db, "ROLLBACK");
  csIndexSpoolFree(pSpool);
  sqlite3_free(zSql);
  sqlite3_free(zTipHex);
  sqlite3_free(pRefs);
  if( db ){
    doltlite_set_chunk_source(db, "main", 0);
    sqlite3_close(db);
  }
  if( srcDb ) sqlite3_close(srcDb);
  sourceClose(&ctx);
  dlTestRemoveDb(zSrc);
  dlTestRemoveDb(zLazy);
}

static int runToError(sqlite3 *db, const char *zSql, char **pzErr){
  sqlite3_stmt *pStmt = 0;
  int rc = sqlite3_prepare_v2(db, zSql, -1, &pStmt, 0);
  *pzErr = 0;
  if( rc==SQLITE_OK ){
    do {
      rc = sqlite3_step(pStmt);
    } while( rc==SQLITE_ROW );
    if( rc==SQLITE_DONE ) rc = SQLITE_OK;
  }
  if( rc!=SQLITE_OK ) *pzErr = sqlite3_mprintf("%s", sqlite3_errmsg(db));
  if( pStmt ) sqlite3_finalize(pStmt);
  return rc;
}

static void testNoSourceAncestorError(sqlite3 *db){
  char *zErr = 0;
  int rc = runToError(db, "SELECT dolt_hashof('HEAD~999')", &zErr);
  check("no-source past-root ancestor remains an error", rc==SQLITE_ERROR);
  check("no-source past-root keeps ancestor diagnostic",
        zErr && strstr(zErr, "invalid ancestor spec")!=0);
  sqlite3_free(zErr);
}

static void hashHex(const unsigned char *aHash, char zOut[41]){
  static const char zHex[] = "0123456789abcdef";
  int i;
  for(i=0; i<PROLLY_HASH_SIZE; i++){
    zOut[i*2] = zHex[aHash[i] >> 4];
    zOut[i*2+1] = zHex[aHash[i] & 0x0f];
  }
  zOut[40] = 0;
}

static int countReadBusy(void *pArg, int nBusy){
  int *pCount = (int*)pArg;
  (void)nBusy;
  (*pCount)++;
  return 0;
}

static void testOriginPeerWriter(
  const char *zPath,
  const char *zSource,
  sqlite3 *sourceDb,
  SourceCtx *pCtx
){
  sqlite3 *db = 0;
  sqlite3 *fresh = 0;
  ProllyHash aMissing[3];
  unsigned char *pData = 0;
  char *zUri = 0;
  sqlite3_int64 want = 0, got = 0;
  int readyFd[2] = {-1, -1}, releaseFd[2] = {-1, -1};
  int nData = 0, nBusy = 0, status = 0, childReady = 0;
  pid_t pid = -1;
  char c = 0;
  int rc;

  rc = queryInt64(sourceDb,
      "SELECT sum(id+grp+length(payload)) FROM items", &want);
  if( rc==SQLITE_OK ) rc = createOriginLazyFile(zPath, zSource);
  zUri = sqlite3_mprintf("file:%s?lazy_origin=1", zPath);
  if( rc==SQLITE_OK ){
    rc = zUri ? openDb(zUri, SQLITE_OPEN_READWRITE | SQLITE_OPEN_URI, &db)
              : SQLITE_NOMEM;
  }
  check("open lazy reader before peer writer", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto peer_done;
  rc = findUncachedHashes(db, pCtx, aMissing, 3);
  check("find lazy reader scalar and batch misses", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto peer_done;
  rc = pipe(readyFd);
  if( rc==0 ) rc = pipe(releaseFd);
  check("create lazy reader writer pipes", rc==0);
  if( rc!=0 ) goto peer_done;
  pid = fork();
  check("fork lazy peer writer", pid>=0);
  if( pid==0 ){
    sqlite3 *peer = 0;
    int childRc;
    close(readyFd[0]);
    close(releaseFd[1]);
    childRc = openDb(zUri, SQLITE_OPEN_READWRITE | SQLITE_OPEN_URI, &peer);
    if( childRc==SQLITE_OK ){
      childRc = dlExecSql(peer,
          "BEGIN; INSERT INTO meta VALUES('peer-writer','pending')");
    }
    c = childRc==SQLITE_OK ? '1' : '0';
    if( write(readyFd[1], &c, 1)!=1 ) childRc = SQLITE_IOERR;
    if( childRc==SQLITE_OK ){
      if( read(releaseFd[0], &c, 1)!=1 ) childRc = SQLITE_IOERR;
      else childRc = dlExecSql(peer, "COMMIT");
    }
    if( peer ) sqlite3_close(peer);
    close(readyFd[1]);
    close(releaseFd[0]);
    _exit(childRc==SQLITE_OK ? 0 : 1);
  }
  if( pid<0 ) goto peer_done;
  close(readyFd[1]);
  readyFd[1] = -1;
  close(releaseFd[0]);
  releaseFd[0] = -1;
  rc = read(readyFd[0], &c, 1)==1 && c=='1' ? SQLITE_OK : SQLITE_ERROR;
  check("lazy peer holds an uncommitted write", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto peer_done;
  childReady = 1;

  rc = openDb(zUri, SQLITE_OPEN_READWRITE | SQLITE_OPEN_URI, &fresh);
  check("open lazy reader during peer write", rc==SQLITE_OK);
  if( rc==SQLITE_OK ){
    sqlite3_busy_handler(fresh, countReadBusy, &nBusy);
    rc = queryInt64(fresh,
        "SELECT sum(id+grp+length(payload)) FROM items", &got);
    check("lazy_peer_read_committed", rc==SQLITE_OK && got==want);
    rc = queryInt64(fresh,
        "SELECT count(*) FROM meta WHERE k='peer-writer'", &got);
    check("lazy reader excludes peer uncommitted row", rc==SQLITE_OK && got==0);
  }
  sqlite3_busy_handler(db, countReadBusy, &nBusy);
  rc = getDbChunk(db, &aMissing[0], &pData, &nData);
  check("lazy scalar miss bypasses peer writer", rc==SQLITE_OK && pData && nData>0);
  sqlite3_free(pData);
  pData = 0;
  sqlite3_mutex_enter(db->mutex);
  sqlite3BtreeEnter(db->aDb[0].pBt);
  rc = chunkStoreSourcePrefetchMany(doltliteGetChunkStore(db), &aMissing[1], 2);
  sqlite3BtreeLeave(db->aDb[0].pBt);
  sqlite3_mutex_leave(db->mutex);
  check("lazy batch misses bypass peer writer", rc==SQLITE_OK);
  rc = getDbChunk(db, &aMissing[1], &pData, &nData);
  check("lazy batch miss remains readable from memory", rc==SQLITE_OK && pData && nData>0);
  check("lazy cache persistence never invokes read busy handler", nBusy==0);

peer_done:
  if( releaseFd[1]>=0 ){
    if( childReady ){
      c = 'x';
      check("release lazy peer writer", write(releaseFd[1], &c, 1)==1);
    }
    close(releaseFd[1]);
  }
  if( pid>0 ){
    waitpid(pid, &status, 0);
    check("lazy peer writer finishes cleanly", WIFEXITED(status) && WEXITSTATUS(status)==0);
    if( db && WIFEXITED(status) && WEXITSTATUS(status)==0 ){
      rc = queryInt64(db,
          "SELECT count(*) FROM meta WHERE k='peer-writer'", &got);
      check("lazy reader observes peer commit", rc==SQLITE_OK && got==1);
    }
  }
  if( readyFd[0]>=0 ) close(readyFd[0]);
  if( readyFd[1]>=0 ) close(readyFd[1]);
  if( releaseFd[0]>=0 ) close(releaseFd[0]);
  if( fresh ) sqlite3_close(fresh);
  if( db ) sqlite3_close(db);
  db = 0;
  if( childReady && WIFEXITED(status) && WEXITSTATUS(status)==0 ){
    rc = openDb(zUri, SQLITE_OPEN_READWRITE | SQLITE_OPEN_URI, &db);
    if( rc==SQLITE_OK ){
      rc = queryInt64(db,
          "SELECT count(*) FROM meta WHERE k='peer-writer'", &got);
    }
    check("lazy cache writer close preserves peer commit", rc==SQLITE_OK && got==1);
    if( db ) sqlite3_close(db);
  }
  sqlite3_free(pData);
  sqlite3_free(zUri);
}

static void testOriginRemoval(const char *zPath, const char *zSource){
  const char *azAction[] = {"remove", "rm"};
  int i;
  for(i=0; i<2; i++){
    sqlite3 *db = 0;
    sqlite3_int64 n = 0;
    char *zErr = 0;
    char *zSql;
    int rc = createOriginLazyFile(zPath, zSource);
    zSql = sqlite3_mprintf("file:%s?lazy_origin=1", zPath);
    if( rc==SQLITE_OK ){
      rc = zSql ? openDb(zSql, SQLITE_OPEN_READWRITE | SQLITE_OPEN_URI, &db)
                : SQLITE_NOMEM;
    }
    sqlite3_free(zSql);
    check("open lazy clone for origin removal", rc==SQLITE_OK);
    if( rc==SQLITE_OK ){
      zSql = sqlite3_mprintf("SELECT dolt_remote('%s',' origin ')", azAction[i]);
      rc = zSql ? runToError(db, zSql, &zErr) : SQLITE_NOMEM;
      sqlite3_free(zSql);
      check("lazy origin removal is refused with a useful error",
            rc==SQLITE_ERROR && zErr && strstr(zErr, "lazy")!=0);
      rc = queryInt64(db, "SELECT count(*) FROM dolt_remotes WHERE name='origin'", &n);
      check("failed lazy origin removal preserves configuration", rc==SQLITE_OK && n==1);
      rc = queryInt64(db, "SELECT count(*) FROM items", &n);
      check("uncached data remains readable after refused origin removal", rc==SQLITE_OK && n>0);
      rc = dlExecSql(db,
          "SELECT dolt_remote('add','backup','file:///unused');"
          "SELECT dolt_remote('remove','backup')");
      check("lazy clone can remove another remote", rc==SQLITE_OK);
    }
    sqlite3_free(zErr);
    if( db ) sqlite3_close(db);
  }
}

static void testOriginPrecedenceAndReuse(
  const char *zPath,
  const char *zSource,
  const char *zSourceAway,
  SourceCtx *pCtx,
  doltlite_chunk_source *pApi
){
  sqlite3 *db = 0;
  ProllyHash aMissing[3];
  unsigned char *pData = 0;
  int nData = 0;
  int nHostRequest = 0;
  int sourceMoved = 0;
  int sourceErrRc = SQLITE_OK;
  sqlite3_int64 value = 0;
  char zHash[41];
  char *zErr = 0;
  char *zUri = 0;
  int rc;

  dlTestRemoveDb(zPath);
  dlTestRemoveDb(zSourceAway);
  rc = createOriginLazyFile(zPath, zSource);
  check("create origin-backed lazy clone", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto origin_done;
  zUri = sqlite3_mprintf(
      "file:%s?lazy_origin=1", zPath);
  rc = zUri ? openDb(
      zUri, SQLITE_OPEN_READWRITE | SQLITE_OPEN_URI, &db) : SQLITE_NOMEM;
  sqlite3_free(zUri);
  zUri = 0;
  check("reopen lazy clone with origin chunk source URI", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto origin_done;
  rc = queryInt64(db, "SELECT id FROM items WHERE id=1", &value);
  check("warm origin-backed row before offline compaction", rc==SQLITE_OK && value==1);
  if( rc!=SQLITE_OK ) goto origin_done;

  sourceResetCounters(pCtx);
  pCtx->mode = SOURCE_NORMAL;
  rc = doltlite_set_chunk_source(db, "main", pApi);
  check("host source overrides built-in source", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto origin_done;
  sourceResetCounters(pCtx);
  rc = findUncachedHashes(db, pCtx, aMissing, 3);
  check("find distinct uncached chunks for source precedence", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto origin_done;

  rc = rename(zSource, zSourceAway);
  check("make built-in origin unavailable under host override", rc==0);
  if( rc!=0 ) goto origin_done;
  sourceMoved = 1;
  rc = getDbChunk(db, &aMissing[0], &pData, &nData);
  check("host callback serves miss while built-in is offline",
        rc==SQLITE_OK && pData!=0 && nData>0 && pCtx->nRequest>0);
  sqlite3_free(pData);
  pData = 0;
  nData = 0;
  nHostRequest = pCtx->nRequest;
  rc = rename(zSourceAway, zSource);
  check("restore built-in origin after host override", rc==0);
  if( rc!=0 ) goto origin_done;
  sourceMoved = 0;

  rc = doltlite_set_chunk_source(db, "main", 0);
  check("clear host source falls back to built-in", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto origin_done;
  rc = getDbChunk(db, &aMissing[1], &pData, &nData);
  check("built-in source serves distinct miss after host clear",
        rc==SQLITE_OK && pData!=0 && nData>0);
  check("built-in fallback does not call cleared host",
        pCtx->nRequest==nHostRequest);
  sqlite3_free(pData);
  pData = 0;
  nData = 0;

  rc = rename(zSource, zSourceAway);
  check("make built-in origin unavailable", rc==0);
  if( rc!=0 ) goto origin_done;
  sourceMoved = 1;
  rc = getDbChunk(db, &aMissing[2], &pData, &nData);
  check("offline built-in miss returns chunk-source IOERR",
        rc==SQLITE_IOERR_CHUNK_SOURCE);
  sqlite3_free(pData);
  pData = 0;
  nData = 0;
  zErr = doltliteTakeChunkSourceError(db, &sourceErrRc);
  hashHex(aMissing[2].data, zHash);
  check("offline built-in IOERR names requested hash",
        sourceErrRc==SQLITE_IOERR_CHUNK_SOURCE
        && zErr && strstr(zErr, zHash)!=0);
  sqlite3_free(zErr);
  zErr = 0;

  rc = dlExecSql(db, "SELECT dolt_gc(); SELECT dolt_gc();");
  check("origin-backed GC succeeds while origin is offline", rc==SQLITE_OK);
  rc = queryInt64(db, "PRAGMA wal_checkpoint", &value);
  check("origin-backed checkpoint succeeds offline", rc==SQLITE_OK && value==0);
  rc = queryInt64(db, "SELECT id FROM items WHERE id=1", &value);
  check("origin-backed cached row survives offline compaction",
        rc==SQLITE_OK && value==1);

  rc = rename(zSourceAway, zSource);
  check("restore built-in origin after IOERR", rc==0);
  if( rc!=0 ) goto origin_done;
  sourceMoved = 0;
  rc = queryInt64(db, "SELECT 42", &value);
  check("connection remains usable after built-in IOERR",
        rc==SQLITE_OK && value==42);
  rc = getDbChunk(db, &aMissing[2], &pData, &nData);
  check("same connection retries built-in miss after origin recovers",
        rc==SQLITE_OK && pData!=0 && nData>0);
  check("recovered built-in source still bypasses cleared host",
        pCtx->nRequest==nHostRequest);

origin_done:
  sqlite3_free(pData);
  sqlite3_free(zErr);
  sqlite3_free(zUri);
  if( sourceMoved ){
    rc = rename(zSourceAway, zSource);
    check("restore origin during precedence cleanup", rc==0);
  }
  if( db ){
    (void)doltlite_set_chunk_source(db, "main", 0);
    sqlite3_close(db);
  }
  pCtx->mode = SOURCE_NORMAL;
}

static void runOracleComparisons(sqlite3 *a, sqlite3 *b){
  compareQuery(a, b, "point rows",
      "SELECT id,grp,payload FROM items "
      "WHERE id IN (1,17,999,2399,3001) ORDER BY id");
  compareQuery(a, b, "full table scan",
      "SELECT id,grp,payload FROM items ORDER BY id");
  compareQuery(a, b, "full zero-tail chunk",
      "SELECT id,length(payload) FROM oversize_payload");
  compareQuery(a, b, "dolt_log",
      "SELECT commit_hash,committer,date,message FROM dolt_log");
  compareQuery(a, b, "dolt_branches",
      "SELECT name,hash FROM dolt_branches ORDER BY name");
  compareQuery(a, b, "dolt_remotes",
      "SELECT name,url FROM dolt_remotes ORDER BY name");
  compareQuery(a, b, "dolt_diff_stat",
      "SELECT table_name,rows_unmodified,rows_added,rows_deleted,"
      "rows_modified,cells_added,cells_deleted,cells_modified "
      "FROM dolt_diff_stat('HEAD~1','HEAD','items') ORDER BY table_name");
  compareQuery(a, b, "dolt_at_items",
      "SELECT id,grp,payload FROM dolt_at_items('feature') ORDER BY id");
}

static void testOracleWriteThroughAndRefresh(
  const char *zSource,
  const char *zLazy,
  sqlite3 *a,
  SourceCtx *pCtx,
  doltlite_chunk_source *pApi,
  const unsigned char *pRefs,
  int nRefs,
  unsigned char **ppNewRefs,
  int *pnNewRefs
){
  sqlite3 *b = 0;
  char *zOldHead = 0;
  char *zOldBefore = 0;
  char *zOldAfter = 0;
  char zOldSql[256];
  int rc;
  int nCallback;

  zOldSql[0] = 0;

  check("create writable refs-only store",
        createLazyFile(zLazy, pRefs, nRefs)==SQLITE_OK);
  rc = openDb(zLazy, SQLITE_OPEN_READWRITE, &b);
  check("reopen writable refs-only store", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto oracle_done;
  rc = doltlite_set_chunk_source(b, "main", pApi);
  check("register source on writable store", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto oracle_done;

  sourceResetCounters(pCtx);
  pCtx->mode = SOURCE_NORMAL;
  runOracleComparisons(a, b);
  nCallback = pCtx->nGet + pCtx->nGetMany;
  check("writable scan uses xGetMany", pCtx->nGetMany>0);
  check("xGetMany receives multiple child hashes",
        pCtx->nManyHash>pCtx->nGetMany);
  check("batched callbacks are well below scanned rows",
        nCallback>0 && nCallback<BASE_ROWS/16);
  check("batched callbacks are well below fetched chunks",
        nCallback>0 && nCallback*4<pCtx->nReturned);

  rc = queryText(a,
      "SELECT commit_hash FROM dolt_log LIMIT 1", &zOldHead);
  check("capture old source head", rc==SQLITE_OK && zOldHead!=0);
  if( rc==SQLITE_OK ){
    snprintf(zOldSql, sizeof(zOldSql),
      "SELECT id,grp,payload FROM dolt_at_items('%s') "
      "WHERE id IN (1,17,2399) ORDER BY id", zOldHead);
    rc = queryResult(b, zOldSql, &zOldBefore);
    check("cache old-head rows before refs refresh", rc==SQLITE_OK);
  }

  sourceClose(pCtx);
  rc = advanceSource(a);
  check("advance source repository", rc==SQLITE_OK);
  if( rc==SQLITE_OK ) rc = sourceOpen(pCtx, zSource);
  check("reopen source chunk store after advance", rc==SQLITE_OK);
  if( rc==SQLITE_OK ) rc = serializeRefs(pCtx, ppNewRefs, pnNewRefs);
  check("serialize advanced refs", rc==SQLITE_OK && *ppNewRefs!=0);
  if( rc==SQLITE_OK ){
    rc = doltlite_init_lazy(b, *ppNewRefs, *pnNewRefs);
    check("install updated refs on live lazy store", rc==SQLITE_OK);
  }
  if( rc==SQLITE_OK ){
    compareQuery(a, b, "advanced head rows",
      "SELECT id,grp,payload FROM items "
      "WHERE id IN (1,5001,5025) ORDER BY id");
    compareQuery(a, b, "advanced head log",
      "SELECT commit_hash,message FROM dolt_log");
    if( zOldBefore ){
      rc = queryResult(b, zOldSql, &zOldAfter);
      check("read old cached head after refs refresh", rc==SQLITE_OK);
      check("old cached head is unchanged",
            zOldAfter && strcmp(zOldBefore, zOldAfter)==0);
    }
    compareQuery(a, b, "advanced full scan before source clear",
      "SELECT id,grp,payload FROM items ORDER BY id");
  }

  rc = doltlite_set_chunk_source(b, "main", 0);
  check("clear writable chunk source", rc==SQLITE_OK);
  sqlite3_close(b);
  b = 0;
  nCallback = pCtx->nGet + pCtx->nGetMany;
  rc = openDb(zLazy, SQLITE_OPEN_READWRITE, &b);
  check("reopen write-through store without source", rc==SQLITE_OK);
  if( rc==SQLITE_OK ){
    compareQuery(a, b, "write-through full scan",
      "SELECT id,grp,payload FROM items ORDER BY id");
    compareQuery(a, b, "write-through full zero-tail chunk",
      "SELECT id,length(payload) FROM oversize_payload");
    check("local read does not call cleared source",
          nCallback==pCtx->nGet+pCtx->nGetMany);
  }

oracle_done:
  sqlite3_free(zOldHead);
  sqlite3_free(zOldBefore);
  sqlite3_free(zOldAfter);
  if( b ) sqlite3_close(b);
}

static void testReadOnlyCacheAndBatching(
  const char *zPath,
  sqlite3 *a,
  SourceCtx *pCtx,
  doltlite_chunk_source *pApi,
  const unsigned char *pRefs,
  int nRefs
){
  sqlite3 *b = 0;
  sqlite3_int64 want = 0;
  sqlite3_int64 got = 0;
  sqlite3_int64 again = 0;
  sqlite3_int64 oversize = 0;
  int rc;
  int nGet;
  int nMany;
  int nCalls;
  const char *zScan =
      "SELECT sum(id+grp+length(payload)) FROM items WHERE payload IS NOT NULL";

  check("create read-only refs-only store",
        createLazyFile(zPath, pRefs, nRefs)==SQLITE_OK);
  rc = openDb(zPath, SQLITE_OPEN_READONLY, &b);
  check("reopen refs-only store read-only", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto readonly_done;
  sourceResetCounters(pCtx);
  pCtx->mode = SOURCE_NORMAL;
  rc = doltlite_set_chunk_source(b, "main", pApi);
  check("register source on read-only store", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto readonly_done;
  rc = queryInt64(a, zScan, &want);
  check("source aggregate scan succeeds", rc==SQLITE_OK);
  rc = queryInt64(b, zScan, &got);
  check("lazy read-only aggregate scan succeeds", rc==SQLITE_OK);
  check("read-only aggregate matches source", got==want);
  nGet = pCtx->nGet;
  nMany = pCtx->nGetMany;
  nCalls = nGet + nMany;
  check("read-only scan invokes xGetMany", nMany>0);
  check("read-only xGetMany batches child hashes",
        pCtx->nManyHash>nMany);
  check("read-only callbacks are materially below row count",
        nCalls>0 && nCalls<BASE_ROWS/16);
  check("read-only callbacks are materially below fetched chunks",
        nCalls>0 && nCalls*4<pCtx->nReturned);
  rc = resetTreeCache(b);
  check("drop ordinary prolly cache", rc==SQLITE_OK);
  rc = queryInt64(b, zScan, &again);
  check("repeat read-only scan succeeds", rc==SQLITE_OK);
  check("repeat read-only result is stable", again==got);
  check("repeat scan is served by source memory cache",
        pCtx->nGet==nGet && pCtx->nGetMany==nMany);
  rc = queryInt64(
      b, "SELECT length(payload) FROM oversize_payload WHERE id=1", &oversize);
  check("read-only oversized chunk succeeds",
        rc==SQLITE_OK && oversize==OVERSIZE_BYTES);
  nGet = pCtx->nGet;
  nMany = pCtx->nGetMany;
  rc = resetTreeCache(b);
  check("drop prolly cache after oversized read", rc==SQLITE_OK);
  oversize = 0;
  rc = queryInt64(
      b, "SELECT length(payload) FROM oversize_payload WHERE id=1", &oversize);
  check("repeat oversized read succeeds",
        rc==SQLITE_OK && oversize==OVERSIZE_BYTES);
  check("oversized chunk remains in bounded source cache",
        pCtx->nGet==nGet && pCtx->nGetMany==nMany);

readonly_done:
  if( b ) sqlite3_close(b);
}

static void testDiffFrontierBatching(
  const char *zPath,
  SourceCtx *pCtx,
  doltlite_chunk_source *pApi,
  const unsigned char *pRefs,
  int nRefs
){
  sqlite3 *db = 0;
  sqlite3_int64 nModified = 0;
  int rc;

  check("create diff-frontier refs-only store",
        createLazyFile(zPath, pRefs, nRefs)==SQLITE_OK);
  rc = openDb(zPath, SQLITE_OPEN_READONLY, &db);
  check("open diff-frontier refs-only store", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto diff_batch_done;
  pCtx->mode = SOURCE_NORMAL;
  rc = doltlite_set_chunk_source(db, "main", pApi);
  check("register diff-frontier source", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto diff_batch_done;

  sourceResetCounters(pCtx);
  rc = queryInt64(db,
      "SELECT rows_modified FROM "
      "dolt_diff_stat('sparse~1','sparse','items')", &nModified);
  check("lazy sparse diff succeeds", rc==SQLITE_OK && nModified==24);
  check("sparse diff uses batch source reads", pCtx->nGetMany>0);
  check("sparse diff batches a frontier",
        pCtx->nMaxManyHash>2 && pCtx->nManyHash>pCtx->nGetMany);
  check("sparse diff bounds frontier round trips", pCtx->nGetMany<=2);

diff_batch_done:
  if( db ){
    (void)doltlite_set_chunk_source(db, "main", 0);
    sqlite3_close(db);
  }
}

static void testFailedRegistrationDetaches(
  const char *zPath,
  SourceCtx *pCtx,
  doltlite_chunk_source *pApi,
  const unsigned char *pRefs,
  int nRefs
){
  sqlite3 *db = 0;
  ProllyHash missing;
  unsigned char *pData = 0;
  int nData = 0;
  int nCall;
  int nRequest;
  int rc;
  memset(&missing, 0, sizeof(missing));
  check("create failed-registration lazy store",
        createLazyFile(zPath, pRefs, nRefs)==SQLITE_OK);
  rc = openDb(zPath, SQLITE_OPEN_READONLY, &db);
  check("open failed-registration lazy store", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto detach_done;
  sourceResetCounters(pCtx);
  pCtx->mode = SOURCE_NOTFOUND;
  rc = doltlite_set_chunk_source(db, "main", pApi);
  check("deferred registration reports source miss",
        (rc & 0xff)==SQLITE_NOTFOUND);
  check("failed registration invoked source", pCtx->nRequest>0);
  if( pCtx->nRequest==0 ) goto detach_done;
  memcpy(missing.data, pCtx->lastHash, sizeof(missing.data));
  nCall = pCtx->nGet + pCtx->nGetMany;
  nRequest = pCtx->nRequest;
  rc = getDbChunk(db, &missing, &pData, &nData);
  check("failed registration leaves no source",
        (rc & 0xff)==SQLITE_NOTFOUND);
  check("detached callback is not called by direct chunk get",
        pCtx->nGet+pCtx->nGetMany==nCall && pCtx->nRequest==nRequest);

detach_done:
  sqlite3_free(pData);
  if( db ) sqlite3_close(db);
  pCtx->mode = SOURCE_NORMAL;
}

static void testWorkingSetNotFound(
  const char *zPath,
  SourceCtx *pCtx,
  doltlite_chunk_source *pApi,
  const unsigned char *pRefs,
  int nRefs
){
  sqlite3 *db = 0;
  ProllyHash workingSet;
  const char *zBranch;
  char zHash[41];
  int rc;
  memset(&workingSet, 0, sizeof(workingSet));
  check("create working-set-miss lazy store",
        createLazyFile(zPath, pRefs, nRefs)==SQLITE_OK);
  rc = openDb(zPath, SQLITE_OPEN_READONLY, &db);
  check("open working-set-miss lazy store", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto ws_miss_done;
  zBranch = chunkStoreGetDefaultBranch(&pCtx->store);
  if( !zBranch ) zBranch = "main";
  rc = chunkStoreGetBranchWorkingSet(&pCtx->store, zBranch, &workingSet);
  check("source refs name a working-set chunk",
        rc==SQLITE_OK && !prollyHashIsEmpty(&workingSet));
  if( rc!=SQLITE_OK || prollyHashIsEmpty(&workingSet) ) goto ws_miss_done;
  sourceResetCounters(pCtx);
  pCtx->mode = SOURCE_ONE_NOTFOUND;
  memcpy(pCtx->faultHash, workingSet.data, PROLLY_HASH_SIZE);
  rc = doltlite_set_chunk_source(db, "main", pApi);
  check("referenced working-set miss is not treated as absent",
        (rc & 0xff)==SQLITE_NOTFOUND && pCtx->faultIssued);
  hashHex(workingSet.data, zHash);
  check("working-set miss names the referenced hash",
        strstr(sqlite3_errmsg(db), zHash)!=0);

ws_miss_done:
  if( db ) sqlite3_close(db);
  pCtx->mode = SOURCE_NORMAL;
}

static void testOtherBranchWorkingSetNotFound(
  const char *zPath,
  SourceCtx *pCtx,
  doltlite_chunk_source *pApi,
  const unsigned char *pRefs,
  int nRefs
){
  sqlite3 *db = 0;
  Btree *pBtree = 0;
  ChunkStore *cs = 0;
  ProllyHash workingSet;
  ProllyHash savedStaged;
  char zHash[41];
  char *zErr = 0;
  int active = 1;
  int stateUnchanged = 0;
  int rc;
  memset(&workingSet, 0, sizeof(workingSet));
  memset(&savedStaged, 0, sizeof(savedStaged));
  check("create other-branch working-set-miss store",
        createLazyFile(zPath, pRefs, nRefs)==SQLITE_OK);
  rc = openDb(zPath, SQLITE_OPEN_READONLY, &db);
  check("open other-branch working-set-miss store", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto other_ws_done;
  pCtx->mode = SOURCE_NORMAL;
  rc = doltlite_set_chunk_source(db, "main", pApi);
  check("register other-branch working-set source", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto other_ws_done;
  rc = chunkStoreGetBranchWorkingSet(
      &pCtx->store, "feature", &workingSet);
  check("other branch refs name a working-set chunk",
        rc==SQLITE_OK && !prollyHashIsEmpty(&workingSet));
  if( rc!=SQLITE_OK || prollyHashIsEmpty(&workingSet) ) goto other_ws_done;

  sourceResetCounters(pCtx);
  pCtx->mode = SOURCE_ONE_NOTFOUND;
  memcpy(pCtx->faultHash, workingSet.data, PROLLY_HASH_SIZE);
  pBtree = sqlite3DbNameToBtree(db, "main");
  sqlite3_mutex_enter(db->mutex);
  sqlite3BtreeEnter(pBtree);
  cs = doltliteBtreeChunkStore(pBtree);
  rc = doltliteBranchWorkingSetIsRebasing(db, "feature", &active);
  zErr = chunkStoreSourceTakeError(cs, 0);
  sqlite3BtreeLeave(pBtree);
  sqlite3_mutex_leave(db->mutex);
  check("other-branch rebase probe propagates referenced miss",
        (rc & 0xff)==SQLITE_NOTFOUND && pCtx->faultIssued);
  hashHex(workingSet.data, zHash);
  check("other-branch rebase miss names the referenced hash",
        zErr && strstr(zErr, zHash)!=0);
  sqlite3_free(zErr);
  zErr = 0;

  sourceResetCounters(pCtx);
  pCtx->mode = SOURCE_ONE_NOTFOUND;
  memcpy(pCtx->faultHash, workingSet.data, PROLLY_HASH_SIZE);
  sqlite3_mutex_enter(db->mutex);
  sqlite3BtreeEnter(pBtree);
  savedStaged = pBtree->vc.stagedCatalog;
  rc = doltliteLoadWorkingSet(db, "feature");
  stateUnchanged = prollyHashCompare(
      &savedStaged, &pBtree->vc.stagedCatalog)==0;
  zErr = chunkStoreSourceTakeError(cs, 0);
  sqlite3BtreeLeave(pBtree);
  sqlite3_mutex_leave(db->mutex);
  check("other-branch working-set load propagates referenced miss",
        (rc & 0xff)==SQLITE_NOTFOUND && pCtx->faultIssued);
  check("failed other-branch working-set load preserves session state",
        stateUnchanged);
  check("other-branch load miss names the referenced hash",
        zErr && strstr(zErr, zHash)!=0);

other_ws_done:
  sqlite3_free(zErr);
  if( db ) sqlite3_close(db);
  pCtx->mode = SOURCE_NORMAL;
}

static void testGraphLockFetch(
  const char *zPath,
  const char *zAuxPath,
  SourceCtx *pCtx,
  doltlite_chunk_source *pApi,
  const unsigned char *pRefs,
  int nRefs
){
  sqlite3 *db = 0;
  sqlite3 *auxDb = 0;
  Btree *pAux = 0;
  ChunkStore *pAuxStore = 0;
  ProllyHash missing;
  unsigned char *pData = 0;
  char *zAttach = 0;
  int nData = 0;
  int auxLocked = 0;
  int inTxn = 0;
  int rc;
  memset(&missing, 0, sizeof(missing));
  dlTestRemoveDb(zAuxPath);
  rc = openDb(zAuxPath, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE, &auxDb);
  check("create graph-lock peer database", rc==SQLITE_OK);
  if( auxDb ) sqlite3_close(auxDb);
  auxDb = 0;
  if( rc!=SQLITE_OK ) goto graph_lock_done;
  check("create graph-lock lazy store",
        createLazyFile(zPath, pRefs, nRefs)==SQLITE_OK);
  rc = openDb(zPath, SQLITE_OPEN_READWRITE, &db);
  check("open graph-lock lazy store", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto graph_lock_done;
  pCtx->mode = SOURCE_NORMAL;
  rc = doltlite_set_chunk_source(db, "main", pApi);
  check("register graph-lock source", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto graph_lock_done;
  rc = findMissingHashes(db, pCtx, &missing, 1);
  check("find graph-lock source miss", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto graph_lock_done;
  rc = dlExecSql(db, "BEGIN IMMEDIATE");
  check("begin graph-lock transaction", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto graph_lock_done;
  inTxn = 1;
  sourceResetCounters(pCtx);
  rc = getDbChunk(db, &missing, &pData, &nData);
  check("graph-lock miss fetches into memory", rc==SQLITE_OK);
  check("graph-lock miss invokes callback", pCtx->nRequest>0);
  sqlite3_free(pData);
  pData = 0;
  rc = dlExecSql(db, "ROLLBACK");
  check("rollback graph-lock transaction", rc==SQLITE_OK);
  if( rc==SQLITE_OK ) inTxn = 0;
  if( rc!=SQLITE_OK ) goto graph_lock_done;
  sourceResetCounters(pCtx);
  rc = getDbChunk(db, &missing, &pData, &nData);
  check("graph-lock fetch remains cached after rollback", rc==SQLITE_OK);
  check("post-rollback cache hit skips callback", pCtx->nRequest==0);
  sqlite3_free(pData);
  pData = 0;
  zAttach = sqlite3_mprintf("ATTACH %Q AS aux", zAuxPath);
  rc = zAttach ? dlExecSql(db, zAttach) : SQLITE_NOMEM;
  sqlite3_free(zAttach);
  zAttach = 0;
  check("attach graph-lock peer database", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto graph_lock_done;
  rc = findMissingHashes(db, pCtx, &missing, 1);
  check("find miss for cross-database graph lock", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto graph_lock_done;
  pAux = sqlite3DbNameToBtree(db, "aux");
  sqlite3_mutex_enter(db->mutex);
  sqlite3BtreeEnter(pAux);
  pAuxStore = doltliteBtreeChunkStore(pAux);
  rc = pAuxStore ? chunkStoreLockAndRefresh(pAuxStore) : SQLITE_ERROR;
  if( rc==SQLITE_OK ) auxLocked = 1;
  sqlite3BtreeLeave(pAux);
  sqlite3_mutex_leave(db->mutex);
  check("hold graph lock on another attached database", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto graph_lock_done;
  sourceResetCounters(pCtx);
  rc = getDbChunk(db, &missing, &pData, &nData);
  check("cross-database graph-lock miss fetches into memory", rc==SQLITE_OK);
  check("cross-database graph-lock miss invokes callback", pCtx->nRequest>0);

graph_lock_done:
  sqlite3_free(pData);
  sqlite3_free(zAttach);
  if( inTxn ) dlExecSql(db, "ROLLBACK");
  if( auxLocked ){
    sqlite3_mutex_enter(db->mutex);
    sqlite3BtreeEnter(pAux);
    chunkStoreUnlock(pAuxStore);
    sqlite3BtreeLeave(pAux);
    sqlite3_mutex_leave(db->mutex);
  }
  if( db ){
    doltlite_set_chunk_source(db, "main", 0);
    sqlite3_close(db);
  }
  dlTestRemoveDb(zAuxPath);
  pCtx->mode = SOURCE_NORMAL;
}

static void testSourcePersistenceBusyFallback(
  const char *zPath,
  sqlite3 *sourceDb,
  SourceCtx *pCtx,
  doltlite_chunk_source *pApi,
  const unsigned char *pRefs,
  int nRefs
){
  const char *zScan =
      "SELECT sum(id+grp+length(payload)) FROM items";
  sqlite3 *db = 0;
  sqlite3_int64 want = 0;
  sqlite3_int64 got = 0;
  sqlite3_int64 offline = 0;
  int readyFd[2] = {-1, -1};
  int releaseFd[2] = {-1, -1};
  pid_t pid = -1;
  int status = 0;
  int childReady = 0;
  int waited = 0;
  char c = 0;
  int rc;

  rc = queryInt64(sourceDb, zScan, &want);
  check("compute busy-retry source scan", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto retry_done;
  check("create busy-retry lazy store",
        createLazyFile(zPath, pRefs, nRefs)==SQLITE_OK);
  rc = openDb(zPath, SQLITE_OPEN_READWRITE, &db);
  check("open busy-retry lazy store", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto retry_done;
  sourceResetCounters(pCtx);
  pCtx->mode = SOURCE_NORMAL;
  rc = doltlite_set_chunk_source(db, "main", pApi);
  check("open busy-retry cache writer", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto retry_done;
  rc = sqlite3_busy_timeout(db, 0);
  check("use default source busy retry", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto retry_done;
  rc = pipe(readyFd);
  if( rc==0 ) rc = pipe(releaseFd);
  check("create busy-retry synchronization pipes", rc==0);
  if( rc!=0 ) goto retry_done;

  pid = fork();
  check("fork busy-retry lock holder", pid>=0);
  if( pid==0 ){
    ChunkStore lockStore;
    int storeOpen = 0;
    int locked = 0;
    int childRc;
    close(readyFd[0]);
    close(releaseFd[1]);
    memset(&lockStore, 0, sizeof(lockStore));
    childRc = chunkStoreOpen(&lockStore, sqlite3_vfs_find(0), zPath,
        SQLITE_OPEN_READWRITE | SQLITE_OPEN_MAIN_DB);
    if( childRc==SQLITE_OK ){
      storeOpen = 1;
      childRc = chunkStoreLockAndRefresh(&lockStore);
      if( childRc==SQLITE_OK ) locked = 1;
    }
    c = childRc==SQLITE_OK ? '1' : '0';
    if( write(readyFd[1], &c, 1)!=1 ) childRc = SQLITE_IOERR;
    if( childRc==SQLITE_OK ){
      if( read(releaseFd[0], &c, 1)==1 ){
        usleep(200000);
      }else{
        childRc = SQLITE_IOERR;
      }
    }
    if( locked ) chunkStoreUnlock(&lockStore);
    if( storeOpen ) chunkStoreClose(&lockStore);
    close(readyFd[1]);
    close(releaseFd[0]);
    _exit(childRc==SQLITE_OK ? 0 : 1);
  }
  if( pid<0 ) goto retry_done;
  close(readyFd[1]);
  readyFd[1] = -1;
  close(releaseFd[0]);
  releaseFd[0] = -1;
  childReady = read(readyFd[0], &c, 1)==1 && c=='1';
  check("child holds busy-retry graph lock", childReady);
  if( !childReady ) goto retry_done;

  sourceResetCounters(pCtx);
  pCtx->lockSignalFd = releaseFd[1];
  pCtx->lockSignalArmed = 1;
  rc = queryInt64(db, zScan, &got);
  if( pCtx->lockSignalArmed ){
    c = 'x';
    if( write(releaseFd[1], &c, 1)!=1 && rc==SQLITE_OK ){
      rc = SQLITE_IOERR;
    }
    pCtx->lockSignalArmed = 0;
  }
  close(releaseFd[1]);
  releaseFd[1] = -1;
  check("busy cache scan succeeds without a cache writer", rc==SQLITE_OK);
  check("busy-retry scan matches source", rc==SQLITE_OK && got==want);
  check("busy-retry scan fetched uncached chunks", pCtx->nRequest>0);
  waitpid(pid, &status, 0);
  waited = 1;
  check("busy-retry lock holder exits cleanly",
        WIFEXITED(status) && WEXITSTATUS(status)==0);
  if( rc!=SQLITE_OK ) goto retry_done;

  rc = doltlite_set_chunk_source(db, "main", 0);
  if( rc==SQLITE_OK ){
    rc = sqlite3_close(db);
    db = 0;
  }
  if( rc==SQLITE_OK ) rc = openDb(zPath, SQLITE_OPEN_READWRITE, &db);
  if( rc==SQLITE_OK ) rc = doltlite_set_chunk_source(db, "main", pApi);
  check("reopen after peer releases cache writer", rc==SQLITE_OK);
  if( rc==SQLITE_OK ) rc = queryInt64(db, zScan, &got);
  check("uncontended scan persists after busy cache fallback",
        rc==SQLITE_OK && got==want);
  if( rc!=SQLITE_OK ) goto retry_done;

  rc = doltlite_set_chunk_source(db, "main", 0);
  check("clear source after busy-retry scan", rc==SQLITE_OK);
  sqlite3_close(db);
  db = 0;
  sourceResetCounters(pCtx);
  pCtx->mode = SOURCE_NOTFOUND;
  rc = openDb(zPath, SQLITE_OPEN_READWRITE, &db);
  if( rc==SQLITE_OK ) rc = doltlite_set_chunk_source(db, "main", pApi);
  check("reopen busy-retry store with unavailable source", rc==SQLITE_OK);
  if( rc==SQLITE_OK ) rc = queryInt64(db, zScan, &offline);
  check("busy-retry scan persisted for offline reopen", rc==SQLITE_OK);
  check("offline busy-retry scan matches source",
        rc==SQLITE_OK && offline==want);
  check("offline busy-retry scan needs no source callback",
        pCtx->nGet==0 && pCtx->nGetMany==0 && pCtx->nRequest==0);

retry_done:
  pCtx->lockSignalArmed = 0;
  if( releaseFd[1]>=0 && childReady ){
    c = 'x';
    if( write(releaseFd[1], &c, 1)!=1 ) childReady = 0;
  }
  if( pid>0 && !waited ) waitpid(pid, &status, 0);
  if( readyFd[0]>=0 ) close(readyFd[0]);
  if( readyFd[1]>=0 ) close(readyFd[1]);
  if( releaseFd[0]>=0 ) close(releaseFd[0]);
  if( releaseFd[1]>=0 ) close(releaseFd[1]);
  if( db ){
    doltlite_set_chunk_source(db, "main", 0);
    sqlite3_close(db);
  }
  pCtx->mode = SOURCE_NORMAL;
}

static void testBatchPartialIoerr(
  const char *zPath,
  SourceCtx *pCtx,
  doltlite_chunk_source *pApi,
  const unsigned char *pRefs,
  int nRefs
){
  sqlite3 *db = 0;
  Btree *pBtree;
  ChunkStore *pStore;
  ChunkStore victim;
  ProllyHash aMissing[2];
  char zHash[41];
  char *zErr = 0;
  int victimOpen = 0;
  int has = 0;
  int rc;
  memset(&victim, 0, sizeof(victim));
  memset(aMissing, 0, sizeof(aMissing));
  check("create partial-batch lazy store",
        createLazyFile(zPath, pRefs, nRefs)==SQLITE_OK);
  rc = openDb(zPath, SQLITE_OPEN_READWRITE, &db);
  check("open partial-batch lazy store", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto batch_done;
  pCtx->mode = SOURCE_NORMAL;
  rc = doltlite_set_chunk_source(db, "main", pApi);
  check("register partial-batch source", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto batch_done;
  rc = findMissingHashes(db, pCtx, aMissing, 2);
  check("find two partial-batch source misses", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto batch_done;
  sourceResetCounters(pCtx);
  pCtx->mode = SOURCE_BATCH_IOERR;
  pBtree = db->aDb[0].pBt;
  sqlite3_mutex_enter(db->mutex);
  sqlite3BtreeEnter(pBtree);
  pStore = doltliteBtreeChunkStore(pBtree);
  rc = chunkStoreSourcePrefetchMany(pStore, aMissing, 2);
  zErr = chunkStoreSourceTakeError(pStore, 0);
  sqlite3BtreeLeave(pBtree);
  sqlite3_mutex_leave(db->mutex);
  check("partial batch returns chunk-source IOERR",
        rc==SQLITE_IOERR_CHUNK_SOURCE);
  check("partial batch returned one chunk before IOERR",
        pCtx->nGetMany==1 && pCtx->nReturned==1 && pCtx->faultIssued);
  hashHex(pCtx->faultHash, zHash);
  check("partial batch IOERR names failing hash",
        zErr && strstr(zErr, zHash)!=0);
  rc = chunkStoreOpen(&victim, sqlite3_vfs_find(0), zPath,
      SQLITE_OPEN_READONLY | SQLITE_OPEN_MAIN_DB);
  check("open partial-batch victim store", rc==SQLITE_OK);
  if( rc==SQLITE_OK ){
    victimOpen = 1;
    rc = chunkStoreHas(&victim, &aMissing[0], &has);
    check("partial batch persists no earlier output", rc==SQLITE_OK && !has);
  }

batch_done:
  if( victimOpen ) chunkStoreClose(&victim);
  sqlite3_free(zErr);
  pCtx->mode = SOURCE_NORMAL;
  if( db ){
    doltlite_set_chunk_source(db, "main", 0);
    sqlite3_close(db);
  }
}

static void testMovedWriterFallsBack(
  const char *zPath,
  const char *zAway,
  SourceCtx *pCtx,
  doltlite_chunk_source *pApi,
  const unsigned char *pRefs,
  int nRefs
){
  sqlite3 *db = 0;
  ProllyHash aMissing[2];
  unsigned char *pData = 0;
  struct stat beforeClear;
  struct stat afterClear;
  int nData = 0;
  int haveBeforeStat = 0;
  int moved = 0;
  int restored = 0;
  int rc;
  memset(aMissing, 0, sizeof(aMissing));
  memset(&beforeClear, 0, sizeof(beforeClear));
  memset(&afterClear, 0, sizeof(afterClear));
  dlTestRemoveDb(zAway);
  check("create moved-writer lazy store",
        createLazyFile(zPath, pRefs, nRefs)==SQLITE_OK);
  rc = openDb(zPath, SQLITE_OPEN_READWRITE, &db);
  check("open moved-writer lazy store", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto moved_done;
  pCtx->mode = SOURCE_NORMAL;
  rc = doltlite_set_chunk_source(db, "main", pApi);
  check("register moved-writer source", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto moved_done;
  rc = findMissingHashes(db, pCtx, aMissing, 2);
  check("find moved-writer source misses", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto moved_done;
  sourceResetCounters(pCtx);
  rc = getDbChunk(db, &aMissing[0], &pData, &nData);
  check("prime writable cache writer before move", rc==SQLITE_OK);
  sqlite3_free(pData);
  pData = 0;
  if( rc!=SQLITE_OK ) goto moved_done;
  sourceResetCounters(pCtx);
  rc = rename(zPath, zAway);
  check("rename active writable cache file", rc==0);
  if( rc!=0 ) goto moved_done;
  moved = 1;
  rc = getDbChunk(db, &aMissing[1], &pData, &nData);
  check("moved cache writer serves sourced read from memory", rc==SQLITE_OK);
  check("moved cache writer invokes source", pCtx->nRequest>0);
  haveBeforeStat = stat(zAway, &beforeClear)==0;
  check("stat moved cache file before source clear", haveBeforeStat);
  rc = doltlite_set_chunk_source(db, "main", 0);
  check("clear source while cache writer remains moved", rc==SQLITE_OK);
  check("stat moved cache file after source clear",
        stat(zAway, &afterClear)==0);
  check("moved writer close does not append through replacement lock",
        haveBeforeStat && beforeClear.st_size==afterClear.st_size);
  rc = rename(zAway, zPath);
  check("restore active writable cache file", rc==0);
  if( rc==0 ){
    moved = 0;
    restored = 1;
  }
  if( !restored ) goto moved_done;
  sqlite3_free(pData);
  pData = 0;
  rc = getDbChunk(db, &aMissing[1], &pData, &nData);
  check("moved-writer output was memory-only",
        (rc & 0xff)==SQLITE_NOTFOUND);

moved_done:
  sqlite3_free(pData);
  if( moved && rename(zAway, zPath)==0 ) moved = 0;
  if( db ) sqlite3_close(db);
  if( moved ) rename(zAway, zPath);
  dlTestRemoveDb(zAway);
  pCtx->mode = SOURCE_NORMAL;
}

static void testNotFound(
  const char *zPath,
  SourceCtx *pCtx,
  doltlite_chunk_source *pApi,
  const unsigned char *pRefs,
  int nRefs
){
  sqlite3 *db = 0;
  char *zErr = 0;
  char zHash[41];
  int rc;
  check("create NOTFOUND lazy store",
        createLazyFile(zPath, pRefs, nRefs)==SQLITE_OK);
  rc = openDb(zPath, SQLITE_OPEN_READONLY, &db);
  check("open NOTFOUND lazy store", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto notfound_done;
  sourceResetCounters(pCtx);
  pCtx->mode = SOURCE_NORMAL;
  rc = doltlite_set_chunk_source(db, "main", pApi);
  check("register NOTFOUND source", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto notfound_done;
  rc = dlExecSql(db,
      "SELECT count(*) FROM sqlite_master WHERE name='items'");
  check("warm schema before NOTFOUND injection", rc==SQLITE_OK);
  sourceResetCounters(pCtx);
  pCtx->mode = SOURCE_NOTFOUND;
  rc = runToError(db, "SELECT id FROM items ORDER BY id", &zErr);
  hashHex(pCtx->lastHash, zHash);
  check("source NOTFOUND reaches statement",
        (rc & 0xff)==SQLITE_NOTFOUND);
  check("NOTFOUND error names requested hash",
        zErr && strstr(zErr, zHash)!=0);

notfound_done:
  sqlite3_free(zErr);
  if( db ) sqlite3_close(db);
  pCtx->mode = SOURCE_NORMAL;
}

static void testCorruptNotPersisted(
  const char *zPath,
  SourceCtx *pCtx,
  doltlite_chunk_source *pApi,
  const unsigned char *pRefs,
  int nRefs
){
  sqlite3 *db = 0;
  ChunkStore victim;
  ProllyHash hash;
  char *zErr = 0;
  int has = 0;
  int rc;
  memset(&victim, 0, sizeof(victim));
  memset(&hash, 0, sizeof(hash));
  check("create corrupt-byte lazy store",
        createLazyFile(zPath, pRefs, nRefs)==SQLITE_OK);
  rc = openDb(zPath, SQLITE_OPEN_READWRITE, &db);
  check("open corrupt-byte lazy store", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto corrupt_done;
  sourceResetCounters(pCtx);
  pCtx->mode = SOURCE_NORMAL;
  rc = doltlite_set_chunk_source(db, "main", pApi);
  check("register corrupt-byte source", rc==SQLITE_OK);
  if( rc==SQLITE_OK ){
    rc = dlExecSql(db,
        "SELECT count(*) FROM sqlite_master WHERE name='items'");
    check("warm schema before corrupt-byte injection", rc==SQLITE_OK);
    sourceResetCounters(pCtx);
    pCtx->mode = SOURCE_CORRUPT;
    rc = runToError(db, "SELECT id FROM items ORDER BY id", &zErr);
    check("corrupt source bytes are rejected",
          (rc & 0xff)==SQLITE_CORRUPT);
    check("corrupt source injected a chunk", pCtx->faultIssued);
  }
  sqlite3_close(db);
  db = 0;
  if( pCtx->faultIssued ){
    memcpy(&hash, pCtx->faultHash, sizeof(hash));
    rc = chunkStoreOpen(&victim, sqlite3_vfs_find(0), zPath,
        SQLITE_OPEN_READONLY | SQLITE_OPEN_MAIN_DB);
    check("open corrupt victim chunk store", rc==SQLITE_OK);
    if( rc==SQLITE_OK ){
      rc = chunkStoreHas(&victim, &hash, &has);
      check("corrupt chunk was not persisted", rc==SQLITE_OK && !has);
      chunkStoreClose(&victim);
    }
  }

corrupt_done:
  sqlite3_free(zErr);
  if( db ) sqlite3_close(db);
  pCtx->mode = SOURCE_NORMAL;
}

static void testIoerrReusable(
  const char *zPath,
  sqlite3_int64 expectedRows,
  SourceCtx *pCtx,
  doltlite_chunk_source *pApi,
  const unsigned char *pRefs,
  int nRefs
){
  sqlite3 *db = 0;
  sqlite3_stmt *pStmt = 0;
  sqlite3_int64 nRows = 0;
  char *zErr = 0;
  char zHash[41];
  int rc;
  check("create IOERR lazy store",
        createLazyFile(zPath, pRefs, nRefs)==SQLITE_OK);
  rc = openDb(zPath, SQLITE_OPEN_READONLY, &db);
  check("open IOERR lazy store", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto ioerr_done;
  sourceResetCounters(pCtx);
  pCtx->mode = SOURCE_NORMAL;
  rc = doltlite_set_chunk_source(db, "main", pApi);
  check("register IOERR source", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto ioerr_done;
  rc = sqlite3_prepare_v2(db,
      "SELECT id,payload FROM items ORDER BY id", -1, &pStmt, 0);
  check("prepare IOERR scan", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto ioerr_done;
  sourceResetCounters(pCtx);
  pCtx->mode = SOURCE_IOERR;
  pCtx->failAfter = 40;
  while( (rc=sqlite3_step(pStmt))==SQLITE_ROW ) nRows++;
  if( rc==SQLITE_DONE ) rc = SQLITE_OK;
  if( rc!=SQLITE_OK ) zErr = sqlite3_mprintf("%s", sqlite3_errmsg(db));
  check("IOERR occurs after scan returned rows", rc!=SQLITE_OK && nRows>0);
  check("IOERR uses chunk-source subtype", rc==SQLITE_IOERR_CHUNK_SOURCE);
  hashHex(pCtx->faultHash, zHash);
  check("IOERR error names requested hash",
        pCtx->faultIssued && zErr && strstr(zErr, zHash)!=0);
  sqlite3_finalize(pStmt);
  pStmt = 0;
  pCtx->mode = SOURCE_NORMAL;
  {
    sqlite3_int64 n = 0;
    int retryRc = queryInt64(db, "SELECT count(*) FROM items", &n);
    check("connection is reusable after source IOERR",
          retryRc==SQLITE_OK && n==expectedRows);
  }

ioerr_done:
  sqlite3_free(zErr);
  if( pStmt ) sqlite3_finalize(pStmt);
  if( db ) sqlite3_close(db);
  pCtx->mode = SOURCE_NORMAL;
}

static void testScalarRefIoerr(
  const char *zPath,
  SourceCtx *pCtx,
  doltlite_chunk_source *pApi,
  const unsigned char *pRefs,
  int nRefs
){
  static const char zMissingHash[] =
      "1111111111111111111111111111111111111111";
  sqlite3 *db = 0;
  sqlite3_stmt *pStmt = 0;
  char *zErr = 0;
  char *zSql = 0;
  char zHash[41];
  int rc;
  check("create scalar IOERR lazy store",
        createLazyFile(zPath, pRefs, nRefs)==SQLITE_OK);
  rc = openDb(zPath, SQLITE_OPEN_READONLY, &db);
  check("open scalar IOERR lazy store", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto scalar_ioerr_done;
  sourceResetCounters(pCtx);
  pCtx->mode = SOURCE_NORMAL;
  rc = doltlite_set_chunk_source(db, "main", pApi);
  check("register scalar IOERR source", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto scalar_ioerr_done;
  zSql = sqlite3_mprintf("SELECT dolt_hashof('%s')", zMissingHash);
  rc = zSql ? sqlite3_prepare_v2(db, zSql, -1, &pStmt, 0) : SQLITE_NOMEM;
  check("prepare scalar ref IOERR query", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto scalar_ioerr_done;
  sourceResetCounters(pCtx);
  pCtx->mode = SOURCE_IOERR;
  pCtx->failAfter = 0;
  rc = sqlite3_step(pStmt);
  if( rc!=SQLITE_ROW && rc!=SQLITE_DONE ){
    zErr = sqlite3_mprintf("%s", sqlite3_errmsg(db));
  }
  check("scalar ref IOERR uses chunk-source subtype",
        rc==SQLITE_IOERR_CHUNK_SOURCE);
  hashHex(pCtx->faultHash, zHash);
  check("scalar ref IOERR names requested hash",
        pCtx->faultIssued && strcmp(zHash, zMissingHash)==0
        && zErr && strstr(zErr, zHash)!=0);

scalar_ioerr_done:
  if( pStmt ) sqlite3_finalize(pStmt);
  sqlite3_free(zSql);
  sqlite3_free(zErr);
  if( db ) sqlite3_close(db);
  pCtx->mode = SOURCE_NORMAL;
}

static void testPrepareIoerr(
  const char *zPath,
  SourceCtx *pCtx,
  doltlite_chunk_source *pApi,
  const unsigned char *pRefs,
  int nRefs
){
  sqlite3 *db = 0;
  sqlite3_stmt *pStmt = 0;
  char zHash[41];
  int rc;
  check("create prepare IOERR lazy store",
        createLazyFile(zPath, pRefs, nRefs)==SQLITE_OK);
  rc = openDb(zPath, SQLITE_OPEN_READONLY, &db);
  check("open prepare IOERR lazy store", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto prepare_ioerr_done;
  sourceResetCounters(pCtx);
  pCtx->mode = SOURCE_NORMAL;
  rc = doltlite_set_chunk_source(db, "main", pApi);
  check("register prepare IOERR source", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto prepare_ioerr_done;
  sourceResetCounters(pCtx);
  pCtx->mode = SOURCE_IOERR;
  pCtx->failAfter = 0;
  rc = sqlite3_prepare_v2(db,
      "SELECT id,payload FROM items ORDER BY id", -1, &pStmt, 0);
  check("prepare IOERR uses chunk-source subtype",
        rc==SQLITE_IOERR_CHUNK_SOURCE);
  hashHex(pCtx->faultHash, zHash);
  check("prepare IOERR names requested hash",
        pCtx->faultIssued && strstr(sqlite3_errmsg(db), zHash)!=0);

prepare_ioerr_done:
  if( pStmt ) sqlite3_finalize(pStmt);
  if( db ) sqlite3_close(db);
  pCtx->mode = SOURCE_NORMAL;
}

static void testIntegrityErrorConsumed(
  const char *zPath,
  SourceCtx *pCtx,
  doltlite_chunk_source *pApi,
  const unsigned char *pRefs,
  int nRefs
){
  sqlite3 *db = 0;
  sqlite3_stmt *pStmt = 0;
  char *zIntegrity = 0;
  char *zErr = 0;
  int rc;
  check("create integrity source-miss store",
        createLazyFile(zPath, pRefs, nRefs)==SQLITE_OK);
  rc = openDb(zPath, SQLITE_OPEN_READONLY, &db);
  check("open integrity source-miss store", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto integrity_done;
  pCtx->mode = SOURCE_NORMAL;
  rc = doltlite_set_chunk_source(db, "main", pApi);
  check("register integrity source", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto integrity_done;
  rc = sqlite3_prepare_v2(
      db, "PRAGMA integrity_check(1)", -1, &pStmt, 0);
  check("prepare integrity source-miss check", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto integrity_done;
  sourceResetCounters(pCtx);
  pCtx->mode = SOURCE_NOTFOUND;
  rc = sqlite3_step(pStmt);
  if( rc==SQLITE_ROW ){
    const unsigned char *z = sqlite3_column_text(pStmt, 0);
    zIntegrity = sqlite3_mprintf("%s", z ? (const char*)z : "");
    rc = zIntegrity ? SQLITE_OK : SQLITE_NOMEM;
  }else if( rc==SQLITE_DONE ){
    rc = SQLITE_NOTFOUND;
  }
  {
    int frc = sqlite3_finalize(pStmt);
    pStmt = 0;
    if( rc==SQLITE_OK && frc!=SQLITE_OK ) rc = frc;
  }
  check("integrity check handles source miss", rc==SQLITE_OK);
  check("integrity check requests a source chunk", pCtx->nGet>0);
  check("integrity check reports source-missing graph as a result",
        zIntegrity && strstr(zIntegrity, "integrity check failed")!=0);
  check("integrity check surfaces missing-chunk origin GC diagnostic",
        zIntegrity && strstr(zIntegrity, "chunk source did not contain")!=0
        && strstr(zIntegrity, "dolt_gc()")!=0);
  rc = runToError(db, "SELECT abs(-9223372036854775808)", &zErr);
  check("handled integrity miss does not poison a later VDBE error",
        rc==SQLITE_ERROR && zErr && strstr(zErr, "integer overflow")!=0);

integrity_done:
  if( pStmt ) sqlite3_finalize(pStmt);
  sqlite3_free(zIntegrity);
  sqlite3_free(zErr);
  if( db ) sqlite3_close(db);
  pCtx->mode = SOURCE_NORMAL;
}

static void testCommitAncestorsSourceMiss(
  const char *zPrefix,
  SourceCtx *pCtx,
  doltlite_chunk_source *pApi,
  const unsigned char *pRefs,
  int nRefs
){
  static const char zMissing[] =
      "0102030405060708090a0b0c0d0e0f1011121314";
  sqlite3 *db = 0;
  char zPath[192];
  char *zSql = 0;
  char *zErr = 0;
  int rc;

  snprintf(zPath, sizeof(zPath), "%s_commit_ancestors.db", zPrefix);
  check("create commit-ancestors source-miss store",
        createLazyFile(zPath, pRefs, nRefs)==SQLITE_OK);
  rc = openDb(zPath, SQLITE_OPEN_READONLY, &db);
  check("open commit-ancestors source-miss store", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto commit_ancestors_done;
  pCtx->mode = SOURCE_NORMAL;
  rc = doltlite_set_chunk_source(db, "main", pApi);
  check("register commit-ancestors source", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto commit_ancestors_done;
  sourceResetCounters(pCtx);
  zSql = sqlite3_mprintf(
      "SELECT count(*) FROM dolt_commit_ancestors "
      "WHERE commit_hash='%s'", zMissing);
  rc = zSql ? runToError(db, zSql, &zErr) : SQLITE_NOMEM;
  check("commit ancestors propagates sourced missing commit",
        rc==SQLITE_NOTFOUND && pCtx->nGet>0);
  check("commit ancestors source miss names hash",
        zErr && strstr(zErr, zMissing)!=0);

commit_ancestors_done:
  sqlite3_free(zSql);
  sqlite3_free(zErr);
  if( db ) sqlite3_close(db);
  dlTestRemoveDb(zPath);
  pCtx->mode = SOURCE_NORMAL;
}

static void testRegistrationRefreshesPeerAdvance(
  const char *zPath,
  sqlite3 *db,
  SourceCtx *pCtx,
  doltlite_chunk_source *pApi
){
  sqlite3 *peer = 0;
  sqlite3_int64 n = 0;
  int rc;

  pCtx->mode = SOURCE_NORMAL;
  rc = openDb(zPath, SQLITE_OPEN_READWRITE, &peer);
  check("open peer before source registration", rc==SQLITE_OK);
  if( rc==SQLITE_OK ){
    rc = dlExecSql(peer,
        "INSERT INTO items VALUES(700001,70,'peer-before-register');"
        "SELECT dolt_commit('-A','-m','peer before source registration')");
  }
  check("peer advances before source registration", rc==SQLITE_OK);
  if( peer ) sqlite3_close(peer);
  peer = 0;

  rc = doltlite_set_chunk_source(db, "main", pApi);
  check("register source after peer advance", rc==SQLITE_OK);
  if( rc==SQLITE_OK ){
    rc = queryInt64(db,
        "SELECT count(*) FROM items WHERE id=700001", &n);
  }
  check("registration preserves peer refresh signal",
        rc==SQLITE_OK && n==1);

  rc = openDb(zPath, SQLITE_OPEN_READWRITE, &peer);
  check("open peer before source clear", rc==SQLITE_OK);
  if( rc==SQLITE_OK ){
    rc = dlExecSql(peer,
        "INSERT INTO items VALUES(700002,70,'peer-before-clear');"
        "SELECT dolt_commit('-A','-m','peer before source clear')");
  }
  check("peer advances before source clear", rc==SQLITE_OK);
  if( peer ) sqlite3_close(peer);

  rc = doltlite_set_chunk_source(db, "main", 0);
  check("clear source after peer advance", rc==SQLITE_OK);
  if( rc==SQLITE_OK ){
    rc = queryInt64(db,
        "SELECT count(*) FROM items WHERE id=700002", &n);
  }
  check("source clear preserves peer refresh signal",
        rc==SQLITE_OK && n==1);
}

static void testDetachedInitLazyRejected(
  const char *zPath,
  sqlite3 *db,
  const unsigned char *pRefs,
  int nRefs
){
  sqlite3 *detached = 0;
  char *zHead = 0;
  char zOpen[512];
  int rc;

  rc = queryText(db, "SELECT dolt_hashof('HEAD')", &zHead);
  check("resolve detached bootstrap revision", rc==SQLITE_OK && zHead!=0);
  if( rc==SQLITE_OK ){
    snprintf(zOpen, sizeof(zOpen), "%s/%s", zPath, zHead);
    rc = openDb(zOpen, SQLITE_OPEN_READWRITE, &detached);
    check("open detached bootstrap session", rc==SQLITE_OK);
  }
  if( rc==SQLITE_OK ) rc = doltlite_init_lazy(detached, pRefs, nRefs);
  check("lazy refs reject detached session", rc==SQLITE_READONLY);
  if( detached ) sqlite3_close(detached);
  sqlite3_free(zHead);
}

static void testCatalogMissSurface(
  const char *zName,
  const char *zPath,
  const char *zSql,
  SourceCtx *pCtx,
  doltlite_chunk_source *pApi,
  const unsigned char *pRefs,
  int nRefs,
  const ProllyHash *pHeadCatalog
){
  sqlite3 *db = 0;
  sqlite3_int64 nPayload = 0;
  char *zErr = 0;
  char zHash[PROLLY_HASH_SIZE*2+1];
  char zLabel[160];
  int rc;

  check("create catalog-miss lazy store",
        createLazyFile(zPath, pRefs, nRefs)==SQLITE_OK);
  rc = openDb(zPath, SQLITE_OPEN_READONLY, &db);
  check("open catalog-miss lazy store", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto catalog_surface_done;
  pCtx->mode = SOURCE_NORMAL;
  rc = doltlite_set_chunk_source(db, "main", pApi);
  check("register catalog-miss source", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto catalog_surface_done;
  rc = queryInt64(db,
      "SELECT length(payload) FROM oversize_payload"
      " WHERE instr(payload, x'0102030405060708')>=0", &nPayload);
  check("evict warmed catalog from bounded source cache",
        rc==SQLITE_OK && nPayload==OVERSIZE_BYTES);
  if( rc!=SQLITE_OK ) goto catalog_surface_done;
  rc = resetTreeCache(db);
  check("reset catalog-miss tree cache", rc==SQLITE_OK);
  sourceResetCounters(pCtx);
  pCtx->mode = SOURCE_ONE_NOTFOUND;
  memcpy(pCtx->faultHash, pHeadCatalog->data, PROLLY_HASH_SIZE);
  rc = runToError(db, zSql, &zErr);
  snprintf(zLabel, sizeof(zLabel), "%s propagates sourced catalog miss", zName);
  check(zLabel, rc==SQLITE_NOTFOUND && pCtx->faultIssued);
  hashHex(pHeadCatalog->data, zHash);
  snprintf(zLabel, sizeof(zLabel), "%s catalog miss names hash", zName);
  check(zLabel, zErr && strstr(zErr, zHash)!=0);
  sqlite3_free(zErr);
  zErr = 0;
  pCtx->mode = SOURCE_NORMAL;
  rc = runToError(db, "SELECT abs(-9223372036854775808)", &zErr);
  snprintf(zLabel, sizeof(zLabel), "%s consumes source error state", zName);
  check(zLabel, rc==SQLITE_ERROR && zErr
        && strstr(zErr, "integer overflow")!=0);

catalog_surface_done:
  sqlite3_free(zErr);
  if( db ) sqlite3_close(db);
  dlTestRemoveDb(zPath);
  pCtx->mode = SOURCE_NORMAL;
}

static void testResetCatalogMiss(
  const char *zPrefix,
  const char *zSource,
  sqlite3 *sourceDb,
  SourceCtx *pCtx,
  doltlite_chunk_source *pApi,
  const ProllyHash *pHeadCatalog
){
  sqlite3 *db = 0;
  unsigned char *pRefs = 0;
  sqlite3_int64 nPayload = 0;
  char *zErr = 0;
  char zHash[PROLLY_HASH_SIZE*2+1];
  char zPath[192];
  int nRefs = 0;
  int rc;

  snprintf(zPath, sizeof(zPath), "%s_catalog_reset.db", zPrefix);
  rc = dlExecSql(sourceDb,
      "SELECT dolt_branch('meta'); DROP TABLE meta");
  check("create same-name reset ref with table absent from working", rc==SQLITE_OK);
  sourceClose(pCtx);
  if( rc==SQLITE_OK ) rc = sourceOpen(pCtx, zSource);
  check("refresh source for reset catalog miss", rc==SQLITE_OK);
  if( rc==SQLITE_OK ) rc = serializeRefs(pCtx, &pRefs, &nRefs);
  check("serialize reset catalog-miss refs",
        rc==SQLITE_OK && pRefs!=0 && nRefs>0);
  if( rc!=SQLITE_OK ) goto reset_miss_done;
  check("create reset catalog-miss lazy store",
        createLazyFile(zPath, pRefs, nRefs)==SQLITE_OK);
  rc = openDb(zPath, SQLITE_OPEN_READONLY, &db);
  check("open reset catalog-miss lazy store", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto reset_miss_done;
  pCtx->mode = SOURCE_NORMAL;
  rc = doltlite_set_chunk_source(db, "main", pApi);
  check("register reset catalog-miss source", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto reset_miss_done;
  rc = queryInt64(db,
      "SELECT length(payload) FROM oversize_payload"
      " WHERE instr(payload, x'0102030405060708')>=0", &nPayload);
  check("evict warmed reset catalog from bounded source cache",
        rc==SQLITE_OK && nPayload==OVERSIZE_BYTES);
  if( rc!=SQLITE_OK ) goto reset_miss_done;
  rc = resetTreeCache(db);
  check("reset catalog-miss reset tree cache", rc==SQLITE_OK);
  sourceResetCounters(pCtx);
  pCtx->mode = SOURCE_ONE_NOTFOUND;
  memcpy(pCtx->faultHash, pHeadCatalog->data, PROLLY_HASH_SIZE);
  rc = runToError(db, "SELECT dolt_reset('meta')", &zErr);
  check("dolt_reset disambiguation propagates sourced catalog miss",
        rc==SQLITE_NOTFOUND && pCtx->faultIssued);
  hashHex(pHeadCatalog->data, zHash);
  check("dolt_reset catalog miss names hash",
        zErr && strstr(zErr, zHash)!=0);
  sqlite3_free(zErr);
  zErr = 0;
  pCtx->mode = SOURCE_NORMAL;
  rc = runToError(db, "SELECT abs(-9223372036854775808)", &zErr);
  check("dolt_reset consumes source error state",
        rc==SQLITE_ERROR && zErr
        && strstr(zErr, "integer overflow")!=0);

reset_miss_done:
  sqlite3_free(zErr);
  sqlite3_free(pRefs);
  if( db ) sqlite3_close(db);
  dlTestRemoveDb(zPath);
  pCtx->mode = SOURCE_NORMAL;
}

static void testCatalogMissSurfaces(
  const char *zPrefix,
  const char *zSource,
  sqlite3 *sourceDb,
  SourceCtx *pCtx,
  doltlite_chunk_source *pApi
){
  unsigned char *pRefs = 0;
  ProllyHash head;
  ProllyHash headCatalog;
  char zDiff[192];
  char zDiffRange[192];
  char zWorkspace[192];
  char zDbpage[192];
  int nRefs = 0;
  int rc;

  memset(&head, 0, sizeof(head));
  memset(&headCatalog, 0, sizeof(headCatalog));
  rc = dlExecSql(sourceDb,
      "INSERT INTO items VALUES(800001,80,'dirty-working-catalog')");
  check("create distinct working catalog for miss surfaces", rc==SQLITE_OK);
  doltliteGetSessionHead(sourceDb, &head);
  if( rc==SQLITE_OK ){
    rc = doltliteCommitCatalogHash(sourceDb, &head, &headCatalog);
  }
  check("resolve head catalog for miss surfaces",
        rc==SQLITE_OK && !prollyHashIsEmpty(&headCatalog));
  sourceClose(pCtx);
  if( rc==SQLITE_OK ) rc = sourceOpen(pCtx, zSource);
  check("refresh source after dirty working catalog", rc==SQLITE_OK);
  if( rc==SQLITE_OK ) rc = serializeRefs(pCtx, &pRefs, &nRefs);
  check("serialize dirty working refs",
        rc==SQLITE_OK && pRefs!=0 && nRefs>0);
  if( rc!=SQLITE_OK ) goto catalog_miss_done;

  snprintf(zDiff, sizeof(zDiff), "%s_catalog_diff.db", zPrefix);
  snprintf(zDiffRange, sizeof(zDiffRange),
           "%s_catalog_diff_range.db", zPrefix);
  snprintf(zWorkspace, sizeof(zWorkspace), "%s_catalog_workspace.db", zPrefix);
  snprintf(zDbpage, sizeof(zDbpage), "%s_catalog_dbpage.db", zPrefix);
  testCatalogMissSurface("dolt_diff_items", zDiff,
      "SELECT count(*) FROM dolt_diff_items", pCtx, pApi,
      pRefs, nRefs, &headCatalog);
  testCatalogMissSurface("dolt_diff_items range", zDiffRange,
      "SELECT count(*) FROM dolt_diff_items('HEAD..HEAD')", pCtx, pApi,
      pRefs, nRefs, &headCatalog);
  testCatalogMissSurface("dolt_workspace_items", zWorkspace,
      "SELECT count(*) FROM dolt_workspace_items", pCtx, pApi,
      pRefs, nRefs, &headCatalog);
  testCatalogMissSurface("sqlite_dbpage", zDbpage,
      "SELECT length(data) FROM sqlite_dbpage WHERE pgno=1", pCtx, pApi,
      pRefs, nRefs, &headCatalog);
  testResetCatalogMiss(
      zPrefix, zSource, sourceDb, pCtx, pApi, &headCatalog);

catalog_miss_done:
  sqlite3_free(pRefs);
  pCtx->mode = SOURCE_NORMAL;
}

static void testDeferredAttach(
  const char *zMain,
  const char *zAux,
  sqlite3_int64 expectedRows,
  SourceCtx *pCtx,
  doltlite_chunk_source *pApi,
  const unsigned char *pRefs,
  int nRefs
){
  sqlite3 *db = 0;
  sqlite3_int64 nRow = 0;
  char *zSql = 0;
  Btree *pAux;
  int rc;
  check("create refs-only attached store",
        createLazyFile(zAux, pRefs, nRefs)==SQLITE_OK);
  dlTestRemoveDb(zMain);
  rc = openDb(zMain, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE, &db);
  check("open refs-only attach host", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto attach_done;
  zSql = sqlite3_mprintf("ATTACH %Q AS aux", zAux);
  rc = zSql ? dlExecSql(db, zSql) : SQLITE_NOMEM;
  sqlite3_free(zSql);
  zSql = 0;
  check("refs-only ATTACH finishes before source registration", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto attach_done;
  rc = queryInt64(db, "SELECT count(*) FROM aux.items", &nRow);
  check("refs-only attached access without source returns NOTFOUND",
        (rc & 0xff)==SQLITE_NOTFOUND);
  /* Issue #6342: sqlite_dbpage('aux') must propagate real errors from the
  ** target attached database rather than swallowing them as SQLITE_OK. */
  rc = queryInt64(db, "SELECT length(data) FROM sqlite_dbpage('aux') WHERE pgno=1",
                  &nRow);
  check("refs-only attached sqlite_dbpage without source returns error",
        rc!=SQLITE_OK);
  pAux = sqlite3DbNameToBtree(db, "aux");
  if( pAux ){
    char *zMissing = sqlite3_mprintf("main");
    if( zMissing ){
      sqlite3_free(pAux->zBranch);
      pAux->zBranch = zMissing;
    }
  }
  pCtx->mode = SOURCE_NORMAL;
  rc = doltlite_set_chunk_source(db, "aux", pApi);
  check("register source for refs-only attached database", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto attach_done;
  check("attached hydration adopts refs default branch",
        pAux && pAux->zBranch && strcmp(pAux->zBranch, "trunk")==0);
  rc = queryInt64(db, "SELECT count(*) FROM aux.items", &nRow);
  check("hydrated attached schema and rows are queryable",
        rc==SQLITE_OK && nRow==expectedRows);

attach_done:
  if( db ) sqlite3_close(db);
  dlTestRemoveDb(zMain);
  dlTestRemoveDb(zAux);
}

static void testDeferredRetry(
  const char *zPath,
  sqlite3_int64 expectedRows,
  SourceCtx *pCtx,
  doltlite_chunk_source *pApi,
  const unsigned char *pRefs,
  int nRefs
){
  sqlite3 *db = 0;
  sqlite3_int64 nRow = 0;
  Btree *pMain;
  int rc;
  dlTestRemoveDb(zPath);
  rc = openDb(zPath, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE, &db);
  check("open transient-hydration retry host", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto retry_done;
  pCtx->mode = SOURCE_NORMAL;
  rc = doltlite_set_chunk_source(db, "main", pApi);
  check("install source before lazy refs refresh", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto retry_done;
  pCtx->mode = SOURCE_NOTFOUND;
  rc = doltlite_init_lazy(db, pRefs, nRefs);
  check("lazy refs hydration miss remains retryable",
        (rc & 0xff)==SQLITE_NOTFOUND);
  pMain = sqlite3DbNameToBtree(db, "main");
  check("failed lazy refs hydration remains deferred",
        pMain && pMain->bDeferredOpen);
  if( pMain ){
    char *zMissing = sqlite3_mprintf("main");
    if( zMissing ){
      sqlite3_free(pMain->zBranch);
      pMain->zBranch = zMissing;
    }
  }
  pCtx->mode = SOURCE_NORMAL;
  rc = queryInt64(db, "SELECT count(*) FROM items", &nRow);
  check("prepare retries hydration and reloads schema",
        rc==SQLITE_OK && nRow==expectedRows);
  check("deferred module registration completes after retry",
        pMain && !pMain->bDeferredOpen && !pMain->bDeferredRegister);
  rc = queryInt64(db, "SELECT count(*) FROM dolt_at_items('HEAD')", &nRow);
  check("retry registers catalog-dependent historical module",
        rc==SQLITE_OK && nRow==expectedRows);
  check("retry hydration adopts refs default branch",
        pMain && pMain->zBranch && strcmp(pMain->zBranch, "trunk")==0);

retry_done:
  pCtx->mode = SOURCE_NORMAL;
  if( db ) sqlite3_close(db);
  dlTestRemoveDb(zPath);
}

static void testDeferredSchemaCookie(
  const char *zPath,
  SourceCtx *pCtx,
  doltlite_chunk_source *pApi,
  const unsigned char *pRefs,
  int nRefs
){
  sqlite3 *db = 0;
  Btree *pMain;
  ChunkStore *pStore;
  int schemaVersion = -1;
  int rc;
  check("create schema-cookie refs-only store",
        createLazyFile(zPath, pRefs, nRefs)==SQLITE_OK);
  rc = openDb(zPath, SQLITE_OPEN_READWRITE, &db);
  check("open schema-cookie refs-only store", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto cookie_done;
  pMain = sqlite3DbNameToBtree(db, "main");
  sqlite3_mutex_enter(db->mutex);
  sqlite3BtreeEnter(pMain);
  pStore = doltliteBtreeChunkStore(pMain);
  pCtx->mode = SOURCE_NORMAL;
  rc = chunkStoreSourceSet(pStore, db, pApi, 0);
  if( rc==SQLITE_OK ) rc = prollyBtreeBeginTrans(pMain, 1, &schemaVersion);
  check("write begin hydrates refs-only store", rc==SQLITE_OK);
  check("write begin returns post-hydration schema cookie",
        rc==SQLITE_OK
        && schemaVersion==(int)pMain->aMeta[BTREE_SCHEMA_VERSION]
        && schemaVersion!=0);
  if( rc==SQLITE_OK ) prollyBtreeRollback(pMain, SQLITE_OK, 0);
  chunkStoreSourceClose(pStore);
  sqlite3BtreeLeave(pMain);
  sqlite3_mutex_leave(db->mutex);

cookie_done:
  if( db ) sqlite3_close(db);
  dlTestRemoveDb(zPath);
}

static void testDeferredRefsCommitFailure(
  const char *zPath,
  sqlite3_int64 expectedRows,
  SourceCtx *pCtx,
  doltlite_chunk_source *pApi,
  const unsigned char *pRefs,
  int nRefs
){
  sqlite3 *db = 0;
  sqlite3_int64 nRow = 0;
  Btree *pMain;
  int rc;
  dlTestRemoveDb(zPath);
  rc = openDb(zPath, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE, &db);
  check("open post-commit fallback-failure store", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto refs_failure_done;
  pCtx->mode = SOURCE_NORMAL;
  rc = doltlite_set_chunk_source(db, "main", pApi);
  check("install source before fallback allocation failure", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto refs_failure_done;
  faultCode = 962;
  sqlite3_test_control(
      SQLITE_TESTCTRL_FAULT_INSTALL, chunkSourceFaultCallback);
  rc = doltlite_init_lazy(db, pRefs, nRefs);
  sqlite3_test_control(SQLITE_TESTCTRL_FAULT_INSTALL, 0);
  faultCode = 0;
  check("fallback allocation fails after refs commit", rc==SQLITE_NOMEM);
  pMain = sqlite3DbNameToBtree(db, "main");
  check("post-commit allocation failure leaves Btree deferred",
        pMain && pMain->bDeferredOpen);
  rc = queryInt64(db, "SELECT count(*) FROM items", &nRow);
  check("post-commit allocation failure retries new refs",
        rc==SQLITE_OK && nRow==expectedRows);

refs_failure_done:
  sqlite3_test_control(SQLITE_TESTCTRL_FAULT_INSTALL, 0);
  faultCode = 0;
  if( db ) sqlite3_close(db);
  dlTestRemoveDb(zPath);
}

static void testBareBeginApiGuards(
  const char *zPath,
  doltlite_chunk_source *pApi,
  const unsigned char *pRefs,
  int nRefs
){
  sqlite3 *db = 0;
  int rc;
  dlTestRemoveDb(zPath);
  rc = openDb(zPath, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE, &db);
  check("open bare-BEGIN API guard store", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto guard_done;
  rc = dlExecSql(db, "BEGIN");
  check("begin transaction before source registration", rc==SQLITE_OK);
  rc = doltlite_set_chunk_source(db, "main", pApi);
  check("bare BEGIN blocks chunk source registration", rc==SQLITE_BUSY);
  rc = dlExecSql(db, "ROLLBACK");
  check("rollback source-registration guard transaction", rc==SQLITE_OK);
  rc = dlExecSql(db, "BEGIN");
  check("begin transaction before lazy refs install", rc==SQLITE_OK);
  rc = doltlite_init_lazy(db, pRefs, nRefs);
  check("bare BEGIN blocks lazy refs install", rc==SQLITE_BUSY);
  rc = dlExecSql(db, "ROLLBACK");
  check("rollback lazy-refs guard transaction", rc==SQLITE_OK);

guard_done:
  if( db ) sqlite3_close(db);
  dlTestRemoveDb(zPath);
}

static void testDeferredHydrationInfrastructure(const char *zPrefix){
  sqlite3 *sourceDb = 0;
  SourceCtx source;
  doltlite_chunk_source api;
  unsigned char *pRefs = 0;
  int nRefs = 0;
  sqlite3_int64 expectedRows = 0;
  char zSource[192];
  char zAttachMain[192];
  char zAttachAux[192];
  char zRetry[192];
  char zCookie[192];
  char zRefsFailure[192];
  char zGuard[192];
  int rc;
  memset(&source, 0, sizeof(source));
  snprintf(zSource, sizeof(zSource), "%s_deferred_source.db", zPrefix);
  snprintf(zAttachMain, sizeof(zAttachMain), "%s_attach_main.db", zPrefix);
  snprintf(zAttachAux, sizeof(zAttachAux), "%s_attach_aux.db", zPrefix);
  snprintf(zRetry, sizeof(zRetry), "%s_deferred_retry.db", zPrefix);
  snprintf(zCookie, sizeof(zCookie), "%s_schema_cookie.db", zPrefix);
  snprintf(zRefsFailure, sizeof(zRefsFailure),
           "%s_refs_commit_failure.db", zPrefix);
  snprintf(zGuard, sizeof(zGuard), "%s_api_guard.db", zPrefix);
  rc = buildSource(zSource, &sourceDb);
  check("build renamed-default source repository", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto deferred_done;
  rc = dlExecSql(sourceDb, "SELECT dolt_branch('-m','main','trunk')");
  check("rename source default branch", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto deferred_done;
  rc = queryInt64(sourceDb, "SELECT count(*) FROM items", &expectedRows);
  if( rc==SQLITE_OK ) rc = sourceOpen(&source, zSource);
  check("open renamed-default source store", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto deferred_done;
  initSourceApi(&source, &api);
  rc = serializeRefs(&source, &pRefs, &nRefs);
  check("serialize renamed-default refs", rc==SQLITE_OK && pRefs && nRefs>0);
  if( rc!=SQLITE_OK ) goto deferred_done;
  testDeferredAttach(zAttachMain, zAttachAux, expectedRows,
      &source, &api, pRefs, nRefs);
  testDeferredRetry(zRetry, expectedRows, &source, &api, pRefs, nRefs);
  testDeferredSchemaCookie(zCookie, &source, &api, pRefs, nRefs);
  testDeferredRefsCommitFailure(
      zRefsFailure, expectedRows, &source, &api, pRefs, nRefs);
  testBareBeginApiGuards(zGuard, &api, pRefs, nRefs);

deferred_done:
  sourceClose(&source);
  if( sourceDb ) sqlite3_close(sourceDb);
  sqlite3_free(pRefs);
  dlTestRemoveDb(zSource);
  dlTestRemoveDb(zAttachMain);
  dlTestRemoveDb(zAttachAux);
  dlTestRemoveDb(zRetry);
  dlTestRemoveDb(zCookie);
  dlTestRemoveDb(zRefsFailure);
  dlTestRemoveDb(zGuard);
}

static void testDeferredRegistrationScope(const char *zPrefix){
  sqlite3 *sourceDb = 0;
  sqlite3 *lazyDb = 0;
  SourceCtx source;
  doltlite_chunk_source api;
  ProllyHash noiseHash;
  unsigned char *pRefs = 0;
  int nRefs = 0;
  sqlite3_int64 nRow = 0;
  char *zNoiseHash = 0;
  char zSource[192];
  char zLazy[192];
  char zSql[192];
  int nStartupRequest = 0;
  int rc;
  int i;

  memset(&source, 0, sizeof(source));
  memset(&noiseHash, 0, sizeof(noiseHash));
  snprintf(zSource, sizeof(zSource), "%s_registration_source.db", zPrefix);
  snprintf(zLazy, sizeof(zLazy), "%s_registration_lazy.db", zPrefix);
  dlTestRemoveDb(zSource);
  rc = openDb(zSource, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE, &sourceDb);
  if( rc==SQLITE_OK ){
    rc = dlExecSql(sourceDb,
      "CREATE TABLE main_only(id INTEGER PRIMARY KEY, v INTEGER);"
      "INSERT INTO main_only VALUES(1,1);"
      "SELECT dolt_commit('-A','-m','main');"
      "SELECT dolt_checkout('-b','noise');"
      "CREATE TABLE noise_only(id INTEGER PRIMARY KEY, v INTEGER);"
      "INSERT INTO noise_only VALUES(1,1);"
      "SELECT dolt_commit('-A','-m','noise');"
      "SELECT dolt_checkout('main');"
      "SELECT dolt_checkout('-b','deep');"
      "CREATE TABLE history_only(id INTEGER PRIMARY KEY, v INTEGER);"
      "INSERT INTO history_only VALUES(1,0);"
      "SELECT dolt_commit('-A','-m','deep 0')");
  }
  for(i=1; i<=12 && rc==SQLITE_OK; i++){
    snprintf(zSql, sizeof(zSql),
      "UPDATE history_only SET v=%d;"
      "SELECT dolt_commit('-am','deep %d')", i, i);
    rc = dlExecSql(sourceDb, zSql);
  }
  if( rc==SQLITE_OK ){
    rc = queryText(sourceDb, "SELECT dolt_hashof('noise')", &zNoiseHash);
  }
  if( rc==SQLITE_OK ) rc = doltliteHexToHash(zNoiseHash, &noiseHash);
  if( rc==SQLITE_OK ) rc = dlExecSql(sourceDb, "SELECT dolt_checkout('main')");
  check("build deep non-current registration history", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto registration_done;

  rc = sourceOpen(&source, zSource);
  if( rc==SQLITE_OK ) rc = serializeRefs(&source, &pRefs, &nRefs);
  check("serialize deep registration refs", rc==SQLITE_OK && pRefs && nRefs>0);
  if( rc!=SQLITE_OK ) goto registration_done;
  initSourceApi(&source, &api);
  rc = createLazyFile(zLazy, pRefs, nRefs);
  if( rc==SQLITE_OK ) rc = openDb(zLazy, SQLITE_OPEN_READWRITE, &lazyDb);
  check("open deep refs-only registration store", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto registration_done;

  sourceResetCounters(&source);
  rc = doltlite_set_chunk_source(lazyDb, "main", &api);
  nStartupRequest = source.nRequest;
  check("deferred registration loads only current branch state",
        rc==SQLITE_OK && nStartupRequest>0 && nStartupRequest<8);
  if( rc!=SQLITE_OK ) goto registration_done;
  rc = queryInt64(lazyDb, "SELECT 1", &nRow);
  check("trivial query does not fault non-current history",
        rc==SQLITE_OK && nRow==1 && source.nRequest<=nStartupRequest+1);

  sourceResetCounters(&source);
  source.mode = SOURCE_ONE_NOTFOUND;
  memcpy(source.faultHash, noiseHash.data, PROLLY_HASH_SIZE);
  rc = queryInt64(lazyDb,
      "SELECT count(*) FROM dolt_at_history_only('deep')", &nRow);
  check("literal dolt_at schema lookup stays on its ref",
        rc==SQLITE_OK && nRow==1 && !source.faultIssued);

  sourceResetCounters(&source);
  memcpy(source.faultHash, noiseHash.data, PROLLY_HASH_SIZE);
  rc = queryInt64(lazyDb,
      "SELECT count(*) FROM dolt_diff_history_only('main','deep')", &nRow);
  check("literal dolt_diff schema lookup stays on its refs",
        rc==SQLITE_OK && nRow==1 && !source.faultIssued);

  doltliteHistoricalModulesReset(lazyDb);
  sourceResetCounters(&source);
  memcpy(source.faultHash, noiseHash.data, PROLLY_HASH_SIZE);
  rc = queryInt64(lazyDb,
      "SELECT count(*) FROM dolt_diff_history_only('main..deep')", &nRow);
  check("literal dolt_diff range schema lookup stays on its refs",
        rc==SQLITE_OK && nRow==1 && !source.faultIssued);

  doltliteHistoricalModulesReset(lazyDb);
  sourceResetCounters(&source);
  memcpy(source.faultHash, noiseHash.data, PROLLY_HASH_SIZE);
  rc = queryInt64(lazyDb,
      "SELECT count(*) FROM dolt_diff_history_only('main...deep')", &nRow);
  check("literal dolt_diff merge-base schema lookup stays on its refs",
        rc==SQLITE_OK && nRow==1 && !source.faultIssued);

  sourceResetCounters(&source);
  memcpy(source.faultHash, noiseHash.data, PROLLY_HASH_SIZE);
  rc = queryInt64(lazyDb,
      "SELECT count(*) FROM dolt_history_history_only('deep')", &nRow);
  check("literal dolt_history schema lookup stays on its ref",
        rc==SQLITE_OK && nRow==13 && !source.faultIssued);

  source.mode = SOURCE_NORMAL;
  rc = queryInt64(lazyDb,
      "WITH ref(v) AS (VALUES('noise')) "
      "SELECT count(*) FROM ref, dolt_at_noise_only(ref.v)", &nRow);
  check("expression historical lookup keeps reachable-ref fallback",
        rc==SQLITE_OK && nRow==1);

registration_done:
  if( lazyDb ) sqlite3_close(lazyDb);
  sourceClose(&source);
  if( sourceDb ) sqlite3_close(sourceDb);
  sqlite3_free(zNoiseHash);
  sqlite3_free(pRefs);
  dlTestRemoveDb(zSource);
  dlTestRemoveDb(zLazy);
}

static void checkErrContains(
  const char *zName,
  sqlite3 *db,
  const char *zSql,
  const char *zWant1,
  const char *zWant2
){
  char *zErr = 0;
  int rc = runToError(db, zSql, &zErr);
  check(zName, rc!=SQLITE_OK && zErr
        && strstr(zErr, zWant1)!=0 && (!zWant2 || strstr(zErr, zWant2)!=0));
  if( rc==SQLITE_OK || !zErr || !strstr(zErr, zWant1) ){
    fprintf(stderr, "  %s: rc=%d err=%s\n", zName, rc, zErr ? zErr : "");
  }
  sqlite3_free(zErr);
}

static void checkDetachedRevision(
  const char *zName,
  sqlite3 *db,
  sqlite3_int64 nWantRows,
  const char *zWantHead
){
  char zLabel[256];
  char *zText = 0;
  sqlite3_int64 nRow = -1;
  int rc;
  rc = queryInt64(db, "SELECT count(*) FROM rev_t", &nRow);
  snprintf(zLabel, sizeof(zLabel), "%s reads the revision's rows", zName);
  check(zLabel, rc==SQLITE_OK && nRow==nWantRows);
  if( rc!=SQLITE_OK ){
    fprintf(stderr, "  %s: rc=%d err=%s\n", zName, rc, sqlite3_errmsg(db));
  }
  rc = queryText(db, "SELECT dolt_hashof('HEAD')", &zText);
  snprintf(zLabel, sizeof(zLabel), "%s pins HEAD to the commit", zName);
  check(zLabel, rc==SQLITE_OK && zText && strcmp(zText, zWantHead)==0);
  sqlite3_free(zText);
  zText = 0;
  rc = queryText(db, "SELECT IFNULL(active_branch(),'NULL')", &zText);
  snprintf(zLabel, sizeof(zLabel), "%s has no active branch", zName);
  check(zLabel, rc==SQLITE_OK && zText && strcmp(zText, "NULL")==0);
  sqlite3_free(zText);
  snprintf(zLabel, sizeof(zLabel), "%s is read-only", zName);
  checkErrContains(zLabel, db, "INSERT INTO rev_t VALUES(99,'w')",
                   "readonly", 0);
}

static int createLazyFileWithOrigin(
  const char *zPath,
  const unsigned char *pRefs,
  int nRefs,
  const char *zSource
){
  sqlite3 *db = 0;
  char *zOpen = 0;
  char *zSql = 0;
  int rc;
  dlTestRemoveDb(zPath);
  zOpen = sqlite3_mprintf("file:%s?lazy_origin=1", zPath);
  zSql = sqlite3_mprintf(
      "SELECT dolt_remote('add','origin','file://%q')", zSource);
  if( !zOpen || !zSql ){
    rc = SQLITE_NOMEM;
    goto origin_done;
  }
  rc = openDb(zOpen, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE
                     | SQLITE_OPEN_URI, &db);
  if( rc==SQLITE_OK ) rc = dlExecSql(db, zSql);
  if( rc==SQLITE_OK ) rc = doltlite_init_lazy(db, pRefs, nRefs);

origin_done:
  sqlite3_free(zOpen);
  sqlite3_free(zSql);
  if( db ) sqlite3_close(db);
  return rc;
}

static void checkOpenFails(
  const char *zName,
  const char *zOpen,
  int flags,
  const char *zWant1,
  const char *zWant2
){
  sqlite3 *db = 0;
  const char *zErr;
  int rc = openDb(zOpen, flags, &db);
  zErr = db ? sqlite3_errmsg(db) : "";
  check(zName, rc!=SQLITE_OK && strstr(zErr, zWant1)!=0
        && (!zWant2 || strstr(zErr, zWant2)!=0));
  if( rc==SQLITE_OK || !strstr(zErr, zWant1) ){
    fprintf(stderr, "  %s: rc=%d err=%s\n", zName, rc, zErr);
  }
  if( db ) sqlite3_close(db);
}

static void checkLazyOriginRevisions(
  const char *zLabel,
  const char *zPath,
  const char **azRev,
  const char **azName,
  const char *zHead1
){
  sqlite3 *db = 0;
  char zOpen[512];
  char zName[128];
  int rc;
  int i;
  for(i=0; i<3; i++){
    snprintf(zOpen, sizeof(zOpen), "file:%s@%s?lazy_origin=1",
             zPath, azRev[i]);
    rc = openDb(zOpen, SQLITE_OPEN_READWRITE | SQLITE_OPEN_URI, &db);
    snprintf(zName, sizeof(zName), "%s %s open", zLabel, azName[i]);
    check(zName, rc==SQLITE_OK);
    if( rc==SQLITE_OK ){
      checkDetachedRevision(zName, db, 1, zHead1);
    }else if( db ){
      fprintf(stderr, "  %s: %s\n", zName, sqlite3_errmsg(db));
    }
    if( db ) sqlite3_close(db);
    db = 0;
  }
}

static void checkFirstUseFails(
  const char *zName,
  const char *zOpen,
  int flags,
  const char *zWant1,
  const char *zWant2
){
  sqlite3 *db = 0;
  int rc = openDb(zOpen, flags, &db);
  char zLabel[256];
  snprintf(zLabel, sizeof(zLabel), "%s: open defers", zName);
  check(zLabel, rc==SQLITE_OK);
  if( rc!=SQLITE_OK ){
    fprintf(stderr, "  %s: rc=%d err=%s\n", zName, rc,
            db ? sqlite3_errmsg(db) : "");
  }else{
    checkErrContains(zName, db, "SELECT count(*) FROM rev_t", zWant1, zWant2);
  }
  if( db ) sqlite3_close(db);
}

static int setRevisionSource(
  sqlite3 *db,
  SourceCtx *pSource,
  doltlite_chunk_source *pApi
){
  initSourceApi(pSource, pApi);
  return doltlite_set_chunk_source(db, 0, pApi);
}

static void checkSourcedRevision(
  const char *zName,
  const char *zOpen,
  int flags,
  SourceCtx *pSource,
  const char *zHead1
){
  sqlite3 *db = 0;
  doltlite_chunk_source api;
  char zLabel[256];
  int rc = openDb(zOpen, flags, &db);
  snprintf(zLabel, sizeof(zLabel), "%s open", zName);
  check(zLabel, rc==SQLITE_OK);
  if( rc==SQLITE_OK ){
    rc = setRevisionSource(db, pSource, &api);
    snprintf(zLabel, sizeof(zLabel), "%s registers", zName);
    check(zLabel, rc==SQLITE_OK);
  }
  if( rc==SQLITE_OK ){
    checkDetachedRevision(zName, db, 1, zHead1);
  }else if( db ){
    fprintf(stderr, "  %s: %s\n", zName, sqlite3_errmsg(db));
  }
  if( db ) sqlite3_close(db);
}

static void checkSourcedBranch(
  const char *zName,
  const char *zOpen,
  int flags,
  SourceCtx *pSource
){
  sqlite3 *db = 0;
  doltlite_chunk_source api;
  sqlite3_int64 nRow = -1;
  char *zBranch = 0;
  int rc = openDb(zOpen, flags, &db);
  if( rc==SQLITE_OK ) rc = setRevisionSource(db, pSource, &api);
  if( rc==SQLITE_OK ) rc = queryInt64(db, "SELECT count(*) FROM rev_t", &nRow);
  if( rc==SQLITE_OK ) rc = queryText(db, "SELECT active_branch()", &zBranch);
  check(zName, rc==SQLITE_OK && nRow==2 && zBranch
        && strcmp(zBranch, "main")==0);
  if( rc!=SQLITE_OK && db ){
    fprintf(stderr, "  %s: %s\n", zName, sqlite3_errmsg(db));
  }
  sqlite3_free(zBranch);
  if( db ) sqlite3_close(db);
}

static void checkSourcedUnknown(
  const char *zName,
  const char *zOpen,
  int flags,
  SourceCtx *pSource
){
  sqlite3 *db = 0;
  doltlite_chunk_source api;
  char *zErr = 0;
  int rc = openDb(zOpen, flags, &db);
  int rcSet = rc==SQLITE_OK ? setRevisionSource(db, pSource, &api) : rc;
  if( rc==SQLITE_OK ){
    rc = runToError(db, "SELECT count(*) FROM rev_t", &zErr);
  }
  check(zName, rcSet!=SQLITE_OK && rc!=SQLITE_OK);
  if( rcSet==SQLITE_OK || rc==SQLITE_OK ){
    fprintf(stderr, "  %s: set=%d rc=%d err=%s\n", zName, rcSet, rc,
            zErr ? zErr : "");
  }
  sqlite3_free(zErr);
  if( db ) sqlite3_close(db);
}

static void testLazyRevisionOpens(const char *zPrefix){
  sqlite3 *sourceDb = 0;
  sqlite3 *memDb = 0;
  sqlite3 *db = 0;
  SourceCtx source;
  unsigned char *pRefs = 0;
  int nRefs = 0;
  char *zHead1 = 0;
  char *zHead2 = 0;
  char zSource[192];
  char zLazy[192];
  char zOrigin[192];
  char zOpen[512];
  char zWant[128];
  char zMem[256];
  char zName[128];
  const char *azRev[3];
  const char *azName[3] = { "ancestor", "hash", "tag" };
  int rc;
  int i;

  memset(&source, 0, sizeof(source));
  snprintf(zSource, sizeof(zSource), "%s_rev_source.db", zPrefix);
  snprintf(zLazy, sizeof(zLazy), "%s_rev_lazy.db", zPrefix);
  snprintf(zOrigin, sizeof(zOrigin), "%s_rev_origin.db", zPrefix);
  dlTestRemoveDb(zSource);
  rc = openDb(zSource, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE, &sourceDb);
  if( rc==SQLITE_OK ){
    rc = dlExecSql(sourceDb,
      "CREATE TABLE rev_t(id INTEGER PRIMARY KEY, v TEXT);"
      "INSERT INTO rev_t VALUES(1,'one');"
      "SELECT dolt_commit('-Am','first');"
      "SELECT dolt_tag('v1');"
      "INSERT INTO rev_t VALUES(2,'two');"
      "SELECT dolt_commit('-Am','second');");
  }
  if( rc==SQLITE_OK ) rc = queryText(sourceDb, "SELECT dolt_hashof('HEAD~1')",
                                     &zHead1);
  if( rc==SQLITE_OK ) rc = queryText(sourceDb, "SELECT dolt_hashof('HEAD')",
                                     &zHead2);
  if( rc==SQLITE_OK ) rc = sourceOpen(&source, zSource);
  if( rc==SQLITE_OK ) rc = serializeRefs(&source, &pRefs, &nRefs);
  check("build revision source", rc==SQLITE_OK && zHead1 && zHead2);
  if( rc!=SQLITE_OK ) goto rev_done;
  azRev[0] = "main~1";
  azRev[1] = zHead1;
  azRev[2] = "v1";

  rc = createLazyFile(zLazy, pRefs, nRefs);
  check("create refs-only revision store", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto rev_done;

  snprintf(zWant, sizeof(zWant), "missing chunk %s", zHead1);
  snprintf(zOpen, sizeof(zOpen), "%s@v1", zLazy);
  checkFirstUseFails("sourceless tag read names the missing chunk", zOpen,
                     SQLITE_OPEN_READWRITE, "no chunk source is available",
                     zWant);
  snprintf(zOpen, sizeof(zOpen), "%s@%s", zLazy, zHead1);
  checkFirstUseFails("sourceless hash read names the missing chunk", zOpen,
                     SQLITE_OPEN_READWRITE, "no chunk source is available",
                     zWant);
  snprintf(zOpen, sizeof(zOpen), "%s@main~1", zLazy);
  checkFirstUseFails("sourceless ancestor read names the missing chunk",
                     zOpen, SQLITE_OPEN_READWRITE,
                     "no chunk source is available", 0);
  snprintf(zOpen, sizeof(zOpen), "%s@nope", zLazy);
  checkOpenFails("unknown revision name still fails the open", zOpen,
                 SQLITE_OPEN_READWRITE,
                 "branch or revision \"nope\" not found", 0);
  rc = openDb(zLazy, SQLITE_OPEN_READWRITE, &db);
  if( db ){
    checkErrContains("sourceless branch read names the missing chunk",
        db, "SELECT count(*) FROM rev_t",
        "no chunk source is available for missing chunk", 0);
    sqlite3_close(db);
    db = 0;
  }

  for(i=0; i<3; i++){
    snprintf(zOpen, sizeof(zOpen), "%s@%s", zLazy, azRev[i]);
    snprintf(zName, sizeof(zName), "host source %s", azName[i]);
    checkSourcedRevision(zName, zOpen, SQLITE_OPEN_READWRITE, &source,
                         zHead1);
  }
  snprintf(zOpen, sizeof(zOpen), "%s@main", zLazy);
  checkSourcedBranch("host source branch", zOpen, SQLITE_OPEN_READWRITE,
                     &source);
  snprintf(zOpen, sizeof(zOpen), "%s@%s", zLazy,
           "0123456789abcdef0123456789abcdef01234567");
  checkSourcedUnknown("host source unknown hash", zOpen,
                      SQLITE_OPEN_READWRITE, &source);

  snprintf(zMem, sizeof(zMem), "file:/%s_rev_mem?vfs=memdb",
           strrchr(zPrefix, '/') + 1);
  rc = openDb(zMem, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE
                    | SQLITE_OPEN_URI, &memDb);
  if( rc==SQLITE_OK ) rc = doltlite_init_lazy(memDb, pRefs, nRefs);
  check("create refs-only shared memory store", rc==SQLITE_OK);
  if( rc==SQLITE_OK ){
    for(i=0; i<3; i++){
      snprintf(zOpen, sizeof(zOpen), "file:/%s_rev_mem@%s?vfs=memdb",
               strrchr(zPrefix, '/') + 1, azRev[i]);
      snprintf(zName, sizeof(zName), "shared memory host source %s",
               azName[i]);
      checkSourcedRevision(zName, zOpen,
                           SQLITE_OPEN_READWRITE | SQLITE_OPEN_URI,
                           &source, zHead1);
    }
    snprintf(zOpen, sizeof(zOpen), "file:/%s_rev_mem@main?vfs=memdb",
             strrchr(zPrefix, '/') + 1);
    checkSourcedBranch("shared memory host source branch", zOpen,
                       SQLITE_OPEN_READWRITE | SQLITE_OPEN_URI, &source);
    snprintf(zOpen, sizeof(zOpen), "file:/%s_rev_mem@%s?vfs=memdb",
             strrchr(zPrefix, '/') + 1,
             "0123456789abcdef0123456789abcdef01234567");
    checkSourcedUnknown("shared memory host source unknown hash", zOpen,
                        SQLITE_OPEN_READWRITE | SQLITE_OPEN_URI, &source);
  }
  if( memDb ) sqlite3_close(memDb);
  memDb = 0;

  rc = createLazyFileWithOrigin(zLazy, pRefs, nRefs, zSource);
  check("lazy refs install keeps a configured origin", rc==SQLITE_OK);
  if( rc==SQLITE_OK ){
    checkLazyOriginRevisions("init_lazy origin", zLazy, azRev, azName,
                             zHead1);
  }
  snprintf(zOpen, sizeof(zOpen), "%s@%s", zLazy, zHead1);
  rc = openDb(zOpen, SQLITE_OPEN_READWRITE, &db);
  check("fetched revision reopens without lazy_origin", rc==SQLITE_OK);
  if( rc==SQLITE_OK ) checkDetachedRevision("fetched hash", db, 1, zHead1);
  if( db ) sqlite3_close(db);
  db = 0;
  snprintf(zOpen, sizeof(zOpen), "file:%s@%s?lazy_origin=1", zLazy,
           "0123456789abcdef0123456789abcdef01234567");
  checkOpenFails("origin without the hash rejects the revision", zOpen,
                 SQLITE_OPEN_READWRITE | SQLITE_OPEN_URI,
                 "not found", 0);

  rc = createOriginLazyFile(zOrigin, zSource);
  check("create lazy clone revision store", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto rev_done;
  snprintf(zOpen, sizeof(zOpen), "%s@main~1", zOrigin);
  checkFirstUseFails(
      "lazy clone revision without lazy_origin explains itself",
      zOpen, SQLITE_OPEN_READWRITE, "lazy_origin=1", 0);
  checkLazyOriginRevisions("lazy clone", zOrigin, azRev, azName, zHead1);

rev_done:
  if( db ) sqlite3_close(db);
  if( memDb ) sqlite3_close(memDb);
  sourceClose(&source);
  if( sourceDb ) sqlite3_close(sourceDb);
  sqlite3_free(zHead1);
  sqlite3_free(zHead2);
  sqlite3_free(pRefs);
  dlTestRemoveDb(zSource);
  dlTestRemoveDb(zLazy);
  dlTestRemoveDb(zOrigin);
}

/* Issue #6137: csSourceOpenWriter must not call chunkStoreLockAndRefresh(cs)
** inside chunkStoreGet/PrefetchMany while callers hold pointers into
** cs->refs.aBranches or cs->refs.aTags. */
static void testLazyHydrationPeerRefreshNoUaf(const char *zPrefix){
  sqlite3 *orig = 0, *other = 0, *c1 = 0, *c2 = 0;
  char zOrig[192], zOther[192], zLazy[192], zUri[256];
  char *zSql = 0;
  char *zErr = 0;
  int rc;

  snprintf(zOrig, sizeof(zOrig), "%s_6137_orig.db", zPrefix);
  snprintf(zOther, sizeof(zOther), "%s_6137_other.db", zPrefix);
  snprintf(zLazy, sizeof(zLazy), "%s_6137_lazy.db", zPrefix);
  dlTestRemoveDb(zOrig);
  dlTestRemoveDb(zOther);
  dlTestRemoveDb(zLazy);

  /* Build a 1-commit origin with multiple tags and a push destination. */
  rc = openDb(zOrig, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE, &orig);
  if( rc==SQLITE_OK ){
    rc = dlExecSql(orig,
        "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);"
        "INSERT INTO t VALUES(1,'a'),(2,'b');"
        "SELECT dolt_commit('-Am','c1');"
        "SELECT dolt_tag('tag1');"
        "SELECT dolt_tag('tag2');"
        "SELECT dolt_tag('tag3');");
  }
  if( rc==SQLITE_OK ){
    rc = openDb(zOther, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE, &other);
  }
  if( rc==SQLITE_OK ){
    rc = dlExecSql(other,
        "CREATE TABLE seed(id INTEGER PRIMARY KEY);"
        "SELECT dolt_commit('-Am','seed');");
  }
  sqlite3_close(other);
  other = 0;
  check("6137 setup origin and push target", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto done_6137;

  /* 1) dolt_clone() on occupied 1-commit lazy DB after peer ref update. */
  snprintf(zUri, sizeof(zUri), "file:%s?lazy_origin=1", zLazy);
  rc = openDb(zUri, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_URI, &c1);
  if( rc==SQLITE_OK ){
    zSql = sqlite3_mprintf("SELECT dolt_clone('--lazy','file://%s');", zOrig);
    rc = zSql ? dlExecSql(c1, zSql) : SQLITE_NOMEM;
    sqlite3_free(zSql);
    zSql = 0;
  }
  sqlite3_close(c1);
  c1 = 0;
  check("6137 create lazy clone", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto done_6137;

  rc = openDb(zUri, SQLITE_OPEN_READWRITE | SQLITE_OPEN_URI, &c1);
  if( rc==SQLITE_OK ){
    rc = openDb(zUri, SQLITE_OPEN_READWRITE | SQLITE_OPEN_URI, &c2);
  }
  if( rc==SQLITE_OK ){
    /* Peer commits a ref update while c1 has writerOpen==0. */
    zSql = sqlite3_mprintf("SELECT dolt_remote('add','other','file://%s');", zOther);
    rc = zSql ? dlExecSql(c2, zSql) : SQLITE_NOMEM;
    sqlite3_free(zSql);
    zSql = 0;
  }
  check("6137 peer commits ref update before c1 first hydration", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto done_6137;

  /* Occupied clone target check passes &aBr[0].commitHash to chunkStoreGet. */
  zSql = sqlite3_mprintf("SELECT dolt_clone('file://%s');", zOrig);
  rc = zSql ? runToError(c1, zSql, &zErr) : SQLITE_NOMEM;
  sqlite3_free(zSql);
  zSql = 0;
  check("6137 dolt_clone on occupied lazy DB rejects cleanly without UAF",
        rc!=SQLITE_OK);
  sqlite3_free(zErr);
  zErr = 0;
  sqlite3_close(c1);
  c1 = 0;
  sqlite3_close(c2);
  c2 = 0;

  /* 2) dolt_push('other', '--tags') after peer ref update before first hydration. */
  dlTestRemoveDb(zLazy);
  rc = openDb(zUri, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_URI, &c1);
  if( rc==SQLITE_OK ){
    zSql = sqlite3_mprintf(
        "SELECT dolt_clone('--lazy','file://%s');"
        "SELECT dolt_remote('add','other','file://%s');", zOrig, zOther);
    rc = zSql ? dlExecSql(c1, zSql) : SQLITE_NOMEM;
    sqlite3_free(zSql);
    zSql = 0;
  }
  sqlite3_close(c1);
  c1 = 0;
  if( rc==SQLITE_OK ){
    rc = openDb(zUri, SQLITE_OPEN_READWRITE | SQLITE_OPEN_URI, &c1);
  }
  if( rc==SQLITE_OK ){
    rc = openDb(zUri, SQLITE_OPEN_READWRITE | SQLITE_OPEN_URI, &c2);
  }
  if( rc==SQLITE_OK ){
    rc = dlExecSql(c2, "SELECT dolt_remote('add','peer_r','file:///unused');");
  }
  if( rc==SQLITE_OK ){
    rc = dlExecSql(c1, "SELECT dolt_push('other','--tags');");
  }
  check("6137 dolt_push --tags after peer ref update succeeds without UAF",
        rc==SQLITE_OK);
  sqlite3_close(c1);
  c1 = 0;
  sqlite3_close(c2);
  c2 = 0;

  /* 3) dolt_fetch('origin') with multiple remote tags after peer ref update. */
  if( rc==SQLITE_OK ){
    rc = dlExecSql(orig,
        "INSERT INTO t VALUES(3,'c');"
        "SELECT dolt_commit('-Am','c2');"
        "SELECT dolt_tag('tag4');"
        "SELECT dolt_tag('tag5');");
  }
  dlTestRemoveDb(zLazy);
  if( rc==SQLITE_OK ){
    rc = openDb(zUri, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_URI, &c1);
  }
  if( rc==SQLITE_OK ){
    zSql = sqlite3_mprintf("SELECT dolt_clone('--lazy','file://%s');", zOrig);
    rc = zSql ? dlExecSql(c1, zSql) : SQLITE_NOMEM;
    sqlite3_free(zSql);
    zSql = 0;
  }
  sqlite3_close(c1);
  c1 = 0;
  if( rc==SQLITE_OK ){
    rc = openDb(zUri, SQLITE_OPEN_READWRITE | SQLITE_OPEN_URI, &c1);
  }
  if( rc==SQLITE_OK ){
    rc = openDb(zUri, SQLITE_OPEN_READWRITE | SQLITE_OPEN_URI, &c2);
  }
  if( rc==SQLITE_OK ){
    rc = dlExecSql(c2, "SELECT dolt_remote('add','peer_r2','file:///unused');");
  }
  if( rc==SQLITE_OK ){
    rc = dlExecSql(c1, "SELECT dolt_fetch('origin');");
  }
  check("6137 dolt_fetch with multiple tags after peer ref update succeeds without UAF",
        rc==SQLITE_OK);

done_6137:
  sqlite3_free(zSql);
  sqlite3_free(zErr);
  if( c1 ) sqlite3_close(c1);
  if( c2 ) sqlite3_close(c2);
  if( other ) sqlite3_close(other);
  if( orig ) sqlite3_close(orig);
  dlTestRemoveDb(zOrig);
  dlTestRemoveDb(zOther);
  dlTestRemoveDb(zLazy);
}

static int backupDbToFile(sqlite3 *pSrc, const char *zDestPath){
  sqlite3 *pDest = 0;
  sqlite3_backup *pBak = 0;
  int rc;
  dlTestRemoveDb(zDestPath);
  rc = openDb(zDestPath, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE, &pDest);
  if( rc!=SQLITE_OK ) return rc;
  pBak = sqlite3_backup_init(pDest, "main", pSrc, "main");
  if( !pBak ){
    rc = sqlite3_errcode(pDest);
    sqlite3_close(pDest);
    return rc ? rc : SQLITE_ERROR;
  }
  rc = sqlite3_backup_step(pBak, -1);
  if( rc==SQLITE_DONE ) rc = SQLITE_OK;
  {
    int rcFin = sqlite3_backup_finish(pBak);
    if( rc==SQLITE_OK ) rc = rcFin;
  }
  sqlite3_close(pDest);
  return rc;
}

static void checkStandaloneExport(
  const char *zLabel,
  const char *zPath,
  sqlite3_int64 expectT1,
  sqlite3_int64 expectT2
){
  sqlite3 *db = 0;
  char *zCheck = 0;
  sqlite3_int64 v1 = -1, v2 = -1, nLog = -1;
  char zMsg[192];
  int rc = openDb(zPath, SQLITE_OPEN_READWRITE, &db);
  snprintf(zMsg, sizeof(zMsg), "%s: open standalone", zLabel);
  check(zMsg, rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto done;
  rc = queryText(db, "PRAGMA integrity_check", &zCheck);
  snprintf(zMsg, sizeof(zMsg), "%s: integrity_check ok", zLabel);
  check(zMsg, rc==SQLITE_OK && zCheck && strcmp(zCheck, "ok")==0);
  rc = queryInt64(db, "SELECT count(*) FROM t1", &v1);
  snprintf(zMsg, sizeof(zMsg), "%s: t1 complete", zLabel);
  check(zMsg, rc==SQLITE_OK && v1==expectT1);
  rc = queryInt64(db, "SELECT count(*) FROM t2", &v2);
  snprintf(zMsg, sizeof(zMsg), "%s: t2 complete", zLabel);
  check(zMsg, rc==SQLITE_OK && v2==expectT2);
  rc = queryInt64(db, "SELECT count(*) FROM dolt_log", &nLog);
  snprintf(zMsg, sizeof(zMsg), "%s: dolt_log complete", zLabel);
  check(zMsg, rc==SQLITE_OK && nLog>=2);
done:
  sqlite3_free(zCheck);
  if( db ) sqlite3_close(db);
}

static void checkSerializedExport(
  const char *zLabel,
  unsigned char *pImg,
  sqlite3_int64 nImg,
  sqlite3_int64 expectT1,
  sqlite3_int64 expectT2
){
  sqlite3 *db = 0;
  char *zCheck = 0;
  sqlite3_int64 v1 = -1, v2 = -1;
  char zMsg[192];
  int rc;
  snprintf(zMsg, sizeof(zMsg), "%s: serialize returned bytes", zLabel);
  check(zMsg, pImg!=0 && nImg>0);
  if( !pImg || nImg<=0 ) return;
  rc = openDb(":memory:", SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE, &db);
  if( rc==SQLITE_OK ){
    rc = sqlite3_deserialize(db, "main", pImg, nImg, nImg,
                             SQLITE_DESERIALIZE_FREEONCLOSE
                           | SQLITE_DESERIALIZE_RESIZEABLE);
    if( rc==SQLITE_OK ) pImg = 0;
  }
  snprintf(zMsg, sizeof(zMsg), "%s: deserialize ok", zLabel);
  check(zMsg, rc==SQLITE_OK);
  if( rc==SQLITE_OK ){
    rc = queryText(db, "PRAGMA integrity_check", &zCheck);
    snprintf(zMsg, sizeof(zMsg), "%s: integrity_check ok", zLabel);
    check(zMsg, rc==SQLITE_OK && zCheck && strcmp(zCheck, "ok")==0);
    rc = queryInt64(db, "SELECT count(*) FROM t1", &v1);
    snprintf(zMsg, sizeof(zMsg), "%s: t1 complete", zLabel);
    check(zMsg, rc==SQLITE_OK && v1==expectT1);
    rc = queryInt64(db, "SELECT count(*) FROM t2", &v2);
    snprintf(zMsg, sizeof(zMsg), "%s: t2 complete", zLabel);
    check(zMsg, rc==SQLITE_OK && v2==expectT2);
  }
  sqlite3_free(pImg);
  sqlite3_free(zCheck);
  if( db ) sqlite3_close(db);
}

/* Issue #6145: sqlite3_backup, sqlite3_serialize, and VACUUM INTO on a lazy
** clone must materialize all reachable chunks (including memory-only cache
** and un-hydrated tables) or fail cleanly when hydration is unavailable. */
static void testLazyExportMaterialization(const char *zPrefix){
  sqlite3 *orig = 0, *lazy = 0;
  char zOrig[192], zOrigAway[208], zLazy[192], zLazyRo[192];
  char zBakOut[192], zVacOut[192], zRoBakOut[192], zRoVacOut[192];
  char zMemBakOut[192], zNoLazyBak[192], zNoLazyVac[192];
  char zOffBak[192], zOffVac[192];
  char zUri[256];
  char *zSql = 0;
  char *zErr = 0;
  unsigned char *pImg = 0;
  sqlite3_int64 nImg = 0, cnt = 0;
  struct stat stBefore, stAfter;
  int rc;

  snprintf(zOrig, sizeof(zOrig), "%s_6145_orig.db", zPrefix);
  snprintf(zOrigAway, sizeof(zOrigAway), "%s_6145_orig.db.away", zPrefix);
  snprintf(zLazy, sizeof(zLazy), "%s_6145_lazy.db", zPrefix);
  snprintf(zLazyRo, sizeof(zLazyRo), "%s_6145_lazy_ro.db", zPrefix);
  snprintf(zBakOut, sizeof(zBakOut), "%s_6145_bak.db", zPrefix);
  snprintf(zVacOut, sizeof(zVacOut), "%s_6145_vac.db", zPrefix);
  snprintf(zRoBakOut, sizeof(zRoBakOut), "%s_6145_ro_bak.db", zPrefix);
  snprintf(zRoVacOut, sizeof(zRoVacOut), "%s_6145_ro_vac.db", zPrefix);
  snprintf(zMemBakOut, sizeof(zMemBakOut), "%s_6145_mem_bak.db", zPrefix);
  snprintf(zNoLazyBak, sizeof(zNoLazyBak), "%s_6145_nolazy_bak.db", zPrefix);
  snprintf(zNoLazyVac, sizeof(zNoLazyVac), "%s_6145_nolazy_vac.db", zPrefix);
  snprintf(zOffBak, sizeof(zOffBak), "%s_6145_off_bak.db", zPrefix);
  snprintf(zOffVac, sizeof(zOffVac), "%s_6145_off_vac.db", zPrefix);
  dlTestRemoveDb(zOrig);
  dlTestRemoveDb(zOrigAway);
  dlTestRemoveDb(zLazy);
  dlTestRemoveDb(zLazyRo);
  dlTestRemoveDb(zBakOut);
  dlTestRemoveDb(zVacOut);
  dlTestRemoveDb(zRoBakOut);
  dlTestRemoveDb(zRoVacOut);
  dlTestRemoveDb(zMemBakOut);
  dlTestRemoveDb(zNoLazyBak);
  dlTestRemoveDb(zNoLazyVac);
  dlTestRemoveDb(zOffBak);
  dlTestRemoveDb(zOffVac);

  rc = openDb(zOrig, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE, &orig);
  if( rc==SQLITE_OK ){
    rc = dlExecSql(orig,
        "CREATE TABLE t1(id INTEGER PRIMARY KEY, v TEXT);"
        "CREATE TABLE t2(id INTEGER PRIMARY KEY, v TEXT);"
        "INSERT INTO t1 VALUES(1,'a'),(2,'b'),(3,'c');"
        "SELECT dolt_commit('-Am','c1');"
        "SELECT dolt_tag('v1');"
        "INSERT INTO t2 VALUES(10,'x'),(20,'y'),(30,'z'),(40,'w');"
        "SELECT dolt_commit('-Am','c2');");
  }
  sqlite3_close(orig);
  orig = 0;
  check("6145 setup origin with t1 and t2", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto done_6145;

  /* 1) RW lazy clone: read t1 only, then export via backup, serialize, VACUUM INTO. */
  snprintf(zUri, sizeof(zUri), "file:%s?lazy_origin=1", zLazy);
  rc = openDb(zUri, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_URI, &lazy);
  if( rc==SQLITE_OK ){
    zSql = sqlite3_mprintf("SELECT dolt_clone('--lazy','file://%s');", zOrig);
    rc = zSql ? dlExecSql(lazy, zSql) : SQLITE_NOMEM;
    sqlite3_free(zSql);
    zSql = 0;
  }
  if( rc==SQLITE_OK ) rc = queryInt64(lazy, "SELECT count(*) FROM t1", &cnt);
  check("6145 rw lazy read t1 only", rc==SQLITE_OK && cnt==3);
  if( rc!=SQLITE_OK ) goto done_6145;

  rc = backupDbToFile(lazy, zBakOut);
  check("6145 rw lazy sqlite3_backup succeeds", rc==SQLITE_OK);
  pImg = sqlite3_serialize(lazy, "main", &nImg, 0);
  checkSerializedExport("6145 rw lazy serialize", pImg, nImg, 3, 4);
  pImg = 0;
  zSql = sqlite3_mprintf("VACUUM INTO %Q", zVacOut);
  rc = zSql ? dlExecSql(lazy, zSql) : SQLITE_NOMEM;
  sqlite3_free(zSql);
  zSql = 0;
  check("6145 rw lazy VACUUM INTO succeeds", rc==SQLITE_OK);
  sqlite3_close(lazy);
  lazy = 0;

  /* 2) mode=ro lazy clone (memoryOnly): read t1 only, export via all three. */
  snprintf(zUri, sizeof(zUri), "file:%s?lazy_origin=1", zLazyRo);
  rc = openDb(zUri, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_URI, &lazy);
  if( rc==SQLITE_OK ){
    zSql = sqlite3_mprintf("SELECT dolt_clone('--lazy','file://%s');", zOrig);
    rc = zSql ? dlExecSql(lazy, zSql) : SQLITE_NOMEM;
    sqlite3_free(zSql);
    zSql = 0;
  }
  sqlite3_close(lazy);
  lazy = 0;
  check("6145 create lazy clone for mode=ro export", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto done_6145;
  rc = stat(zLazyRo, &stBefore);
  check("6145 stat lazy_ro before exports", rc==0);

  snprintf(zUri, sizeof(zUri), "file:%s?mode=ro&lazy_origin=1", zLazyRo);
  rc = openDb(zUri, SQLITE_OPEN_READONLY | SQLITE_OPEN_URI, &lazy);
  if( rc==SQLITE_OK ) rc = queryInt64(lazy, "SELECT count(*) FROM t1", &cnt);
  check("6145 mode=ro lazy read t1 only", rc==SQLITE_OK && cnt==3);
  if( rc==SQLITE_OK ){
    rc = backupDbToFile(lazy, zRoBakOut);
    check("6145 mode=ro lazy sqlite3_backup succeeds", rc==SQLITE_OK);
    pImg = sqlite3_serialize(lazy, "main", &nImg, 0);
    checkSerializedExport("6145 mode=ro lazy serialize", pImg, nImg, 3, 4);
    pImg = 0;
    zSql = sqlite3_mprintf("VACUUM INTO %Q", zRoVacOut);
    rc = zSql ? dlExecSql(lazy, zSql) : SQLITE_NOMEM;
    sqlite3_free(zSql);
    zSql = 0;
    check("6145 mode=ro lazy VACUUM INTO succeeds", rc==SQLITE_OK);
  }
  sqlite3_close(lazy);
  lazy = 0;
  rc = stat(zLazyRo, &stAfter);
  check("6145 mode=ro lazy file untouched by exports",
        rc==0 && stBefore.st_size==stAfter.st_size);

  /* 3) :memory: lazy clone: read t1 only, export via backup and serialize. */
  snprintf(zUri, sizeof(zUri), "file:mem6145_%ld?mode=memory&lazy_origin=1",
           (long)getpid());
  rc = openDb(zUri, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_URI, &lazy);
  if( rc==SQLITE_OK ){
    zSql = sqlite3_mprintf("SELECT dolt_clone('--lazy','file://%s');", zOrig);
    rc = zSql ? dlExecSql(lazy, zSql) : SQLITE_NOMEM;
    sqlite3_free(zSql);
    zSql = 0;
  }
  if( rc==SQLITE_OK ) rc = queryInt64(lazy, "SELECT count(*) FROM t1", &cnt);
  check("6145 :memory: lazy read t1 only", rc==SQLITE_OK && cnt==3);
  if( rc==SQLITE_OK ){
    rc = backupDbToFile(lazy, zMemBakOut);
    check("6145 :memory: lazy sqlite3_backup succeeds", rc==SQLITE_OK);
    pImg = sqlite3_serialize(lazy, "main", &nImg, 0);
    checkSerializedExport("6145 :memory: lazy serialize", pImg, nImg, 3, 4);
    pImg = 0;
  }
  sqlite3_close(lazy);
  lazy = 0;

  /* 4) Active write txn on lazy clone: serialize captures dirty t1 AND un-hydrated t2. */
  dlTestRemoveDb(zLazy);
  snprintf(zUri, sizeof(zUri), "file:%s?lazy_origin=1", zLazy);
  rc = openDb(zUri, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_URI, &lazy);
  if( rc==SQLITE_OK ){
    zSql = sqlite3_mprintf("SELECT dolt_clone('--lazy','file://%s');", zOrig);
    rc = zSql ? dlExecSql(lazy, zSql) : SQLITE_NOMEM;
    sqlite3_free(zSql);
    zSql = 0;
  }
  if( rc==SQLITE_OK ){
    rc = dlExecSql(lazy, "BEGIN; INSERT INTO t1 VALUES(999,'dirty');");
  }
  check("6145 open dirty write txn on un-hydrated lazy clone", rc==SQLITE_OK);
  if( rc==SQLITE_OK ){
    pImg = sqlite3_serialize(lazy, "main", &nImg, 0);
    checkSerializedExport("6145 dirty write txn lazy serialize", pImg, nImg, 4, 4);
    pImg = 0;
    (void)dlExecSql(lazy, "ROLLBACK;");
  }
  sqlite3_close(lazy);
  lazy = 0;

  /* Move origin offline so standalone verification proves zero origin dependency. */
  rc = rename(zOrig, zOrigAway);
  check("6145 move origin offline for standalone verification", rc==0);
  if( rc==0 ){
    checkStandaloneExport("6145 rw backup", zBakOut, 3, 4);
    checkStandaloneExport("6145 rw vacuum into", zVacOut, 3, 4);
    checkStandaloneExport("6145 mode=ro backup", zRoBakOut, 3, 4);
    checkStandaloneExport("6145 mode=ro vacuum into", zRoVacOut, 3, 4);
    checkStandaloneExport("6145 :memory: backup", zMemBakOut, 3, 4);

    /* 5) Offline origin with lazy_origin=1 must fail all three exports cleanly. */
    snprintf(zUri, sizeof(zUri), "file:%s?lazy_origin=1", zLazyRo);
    rc = openDb(zUri, SQLITE_OPEN_READWRITE | SQLITE_OPEN_URI, &lazy);
    if( rc==SQLITE_OK ){
      rc = backupDbToFile(lazy, zOffBak);
      check("6145 offline origin sqlite3_backup fails cleanly", rc!=SQLITE_OK);
      pImg = sqlite3_serialize(lazy, "main", &nImg, 0);
      check("6145 offline origin sqlite3_serialize fails cleanly", pImg==0);
      sqlite3_free(pImg);
      pImg = 0;
      zSql = sqlite3_mprintf("VACUUM INTO %Q", zOffVac);
      rc = zSql ? runToError(lazy, zSql, &zErr) : SQLITE_NOMEM;
      sqlite3_free(zSql);
      zSql = 0;
      check("6145 offline origin VACUUM INTO fails cleanly", rc!=SQLITE_OK);
      sqlite3_free(zErr);
      zErr = 0;
    }
    sqlite3_close(lazy);
    lazy = 0;
    (void)rename(zOrigAway, zOrig);
  }

  /* 6) Lazy clone opened WITHOUT lazy_origin=1 must fail all three exports cleanly. */
  rc = openDb(zLazyRo, SQLITE_OPEN_READWRITE, &lazy);
  if( rc==SQLITE_OK ){
    rc = backupDbToFile(lazy, zNoLazyBak);
    check("6145 no lazy_origin sqlite3_backup fails cleanly", rc!=SQLITE_OK);
    pImg = sqlite3_serialize(lazy, "main", &nImg, 0);
    check("6145 no lazy_origin sqlite3_serialize fails cleanly", pImg==0);
    sqlite3_free(pImg);
    pImg = 0;
    zSql = sqlite3_mprintf("VACUUM INTO %Q", zNoLazyVac);
    rc = zSql ? runToError(lazy, zSql, &zErr) : SQLITE_NOMEM;
    sqlite3_free(zSql);
    zSql = 0;
    check("6145 no lazy_origin VACUUM INTO fails cleanly", rc!=SQLITE_OK);
    check("6145 no lazy_origin VACUUM INTO error mentions lazy_origin=1",
          zErr && strstr(zErr, "lazy_origin=1")!=0);
    sqlite3_free(zErr);
    zErr = 0;
  }

done_6145:
  sqlite3_free(zSql);
  sqlite3_free(zErr);
  sqlite3_free(pImg);
  if( lazy ) sqlite3_close(lazy);
  if( orig ) sqlite3_close(orig);
  dlTestRemoveDb(zOrig);
  dlTestRemoveDb(zOrigAway);
  dlTestRemoveDb(zLazy);
  dlTestRemoveDb(zLazyRo);
  dlTestRemoveDb(zBakOut);
  dlTestRemoveDb(zVacOut);
  dlTestRemoveDb(zRoBakOut);
  dlTestRemoveDb(zRoVacOut);
  dlTestRemoveDb(zMemBakOut);
  dlTestRemoveDb(zNoLazyBak);
  dlTestRemoveDb(zNoLazyVac);
  dlTestRemoveDb(zOffBak);
  dlTestRemoveDb(zOffVac);
}

/* Issue #6159: concurrent dolt_gc() or VACUUM on an un-hydrated lazy clone
** must not wedge peer connections into permanent movedReadOnly=1. */
static void testLazyConcurrentGcPeerNotWedged(const char *zPrefix){
  sqlite3 *orig = 0, *cA = 0, *cB = 0;
  char zOrig[192], zLazy[192], zUri[256];
  char *zSql = 0;
  sqlite3_int64 cnt = 0;
  int rc;

  snprintf(zOrig, sizeof(zOrig), "%s_6159_orig.db", zPrefix);
  snprintf(zLazy, sizeof(zLazy), "%s_6159_lazy.db", zPrefix);
  dlTestRemoveDb(zOrig);
  dlTestRemoveDb(zLazy);

  rc = openDb(zOrig, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE, &orig);
  if( rc==SQLITE_OK ){
    rc = dlExecSql(orig,
        "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);"
        "INSERT INTO t VALUES(1,'one'),(2,'two');"
        "SELECT dolt_commit('-Am','c1');");
  }
  sqlite3_close(orig);
  orig = 0;
  check("6159 setup origin", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto done_6159;

  /* 1) Concurrent dolt_gc() by conn A; conn B has not hydrated C1. */
  snprintf(zUri, sizeof(zUri), "file:%s?lazy_origin=1", zLazy);
  rc = openDb(zUri, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_URI, &cA);
  if( rc==SQLITE_OK ){
    zSql = sqlite3_mprintf("SELECT dolt_clone('--lazy','file://%s');", zOrig);
    rc = zSql ? dlExecSql(cA, zSql) : SQLITE_NOMEM;
    sqlite3_free(zSql);
    zSql = 0;
  }
  if( rc==SQLITE_OK ){
    rc = openDb(zLazy, SQLITE_OPEN_READWRITE, &cB);
  }
  if( rc==SQLITE_OK ){
    ProllyHash tip;
    int has = 1;
    rc = chunkStoreFindBranch(doltliteGetChunkStore(cB), "main", &tip);
    if( rc==SQLITE_OK ){
      rc = chunkStoreHas(doltliteGetChunkStore(cB), &tip, &has);
    }
    check("6159 peer B opens un-hydrated lazy clone (branch tip absent)",
          rc==SQLITE_OK && !has);
  }
  if( rc==SQLITE_OK ) rc = dlExecSql(cA, "SELECT dolt_gc();");
  check("6159 conn A runs dolt_gc() on un-hydrated lazy clone", rc==SQLITE_OK);
  if( rc==SQLITE_OK ){
    /* Verify cB's store lock+refresh adopts the GC'd inode (not movedReadOnly). */
    ChunkStore *pCsB = doltliteGetChunkStore(cB);
    rc = chunkStoreLockAndRefresh(pCsB);
    check("6159 peer B lock+refresh after conn A dolt_gc() not movedReadOnly",
          rc==SQLITE_OK && !pCsB->movedReadOnly);
    if( rc==SQLITE_OK ) chunkStoreUnlock(pCsB);
  }
  sqlite3_close(cB);
  cB = 0;

  /* 2) Concurrent VACUUM by conn A; peer B (un-hydrated before VACUUM)
  ** adopts the vacuumed inode and can enable lazy_origin and write. */
  {
    char zLazy2[192], zUri2[256];
    sqlite3 *cA2 = 0, *cB2 = 0;
    snprintf(zLazy2, sizeof(zLazy2), "%s_6159_lazy2.db", zPrefix);
    snprintf(zUri2, sizeof(zUri2), "file:%s?lazy_origin=1", zLazy2);
    dlTestRemoveDb(zLazy2);
    rc = openDb(zUri2, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_URI, &cA2);
    if( rc==SQLITE_OK ){
      zSql = sqlite3_mprintf("SELECT dolt_clone('--lazy','file://%s');", zOrig);
      rc = zSql ? dlExecSql(cA2, zSql) : SQLITE_NOMEM;
      sqlite3_free(zSql);
      zSql = 0;
    }
    if( rc==SQLITE_OK ) rc = openDb(zLazy2, SQLITE_OPEN_READWRITE, &cB2);
    if( rc==SQLITE_OK ){
      ProllyHash tip;
      int has = 1;
      rc = chunkStoreFindBranch(doltliteGetChunkStore(cB2), "main", &tip);
      if( rc==SQLITE_OK ){
        rc = chunkStoreHas(doltliteGetChunkStore(cB2), &tip, &has);
      }
      check("6159 peer B2 has un-hydrated tip before VACUUM",
            rc==SQLITE_OK && !has);
    }
    if( rc==SQLITE_OK ) rc = dlExecSql(cA2, "VACUUM;");
    check("6159 conn A2 runs VACUUM on un-hydrated lazy clone", rc==SQLITE_OK);
    if( rc==SQLITE_OK ){
      ChunkStore *pCsB2 = doltliteGetChunkStore(cB2);
      rc = chunkStoreLockAndRefresh(pCsB2);
      check("6159 peer B2 lock+refresh after conn A2 VACUUM not movedReadOnly",
            rc==SQLITE_OK && !pCsB2->movedReadOnly);
      if( rc==SQLITE_OK ) chunkStoreUnlock(pCsB2);
    }
    if( rc==SQLITE_OK ){
      int changed = 0;
      rc = doltliteOriginSourceEnable(doltliteGetChunkStore(cB2), cB2, &changed);
    }
    if( rc==SQLITE_OK ){
      rc = dlExecSql(cB2, "SELECT dolt_remote('add','peer_r','file:///unused');");
    }
    check("6159 peer B2 dolt_remote write after conn A2 VACUUM succeeds",
          rc==SQLITE_OK);
    if( rc==SQLITE_OK ){
      rc = dlExecSql(cB2,
          "INSERT INTO t VALUES(3,'three');"
          "SELECT dolt_commit('-Am','peer write after vacuum');");
    }
    check("6159 peer B2 INSERT+commit after conn A2 VACUUM succeeds", rc==SQLITE_OK);
    if( rc==SQLITE_OK ) rc = queryInt64(cA2, "SELECT count(*) FROM t", &cnt);
    check("6159 conn A2 sees peer B2 commit after VACUUM", rc==SQLITE_OK && cnt==3);
    if( cB2 ) sqlite3_close(cB2);
    if( cA2 ) sqlite3_close(cA2);
    dlTestRemoveDb(zLazy2);
  }

done_6159:
  sqlite3_free(zSql);
  if( cB ) sqlite3_close(cB);
  if( cA ) sqlite3_close(cA);
  if( orig ) sqlite3_close(orig);
  dlTestRemoveDb(zOrig);
  dlTestRemoveDb(zLazy);
}

/* Issue #6160: csSourceOpenWriter must fall back to memoryOnly in a read-only
** directory and respect PRAGMA query_only=1. */
static void testLazyReadOnlyDirAndQueryOnly(const char *zPrefix){
  sqlite3 *orig = 0, *lazy = 0;
  char zOrig[192], zRoDir[192], zRoLazy[224], zQoLazy[192], zUri[280];
  char *zSql = 0;
  sqlite3_int64 cnt = 0;
  struct stat st1, st2, st3;
  int rc;

  snprintf(zOrig, sizeof(zOrig), "%s_6160_orig.db", zPrefix);
  snprintf(zRoDir, sizeof(zRoDir), "%s_6160_rodir", zPrefix);
  snprintf(zRoLazy, sizeof(zRoLazy), "%s/lazy.db", zRoDir);
  snprintf(zQoLazy, sizeof(zQoLazy), "%s_6160_qo.db", zPrefix);
  chmod(zRoDir, 0755);
  dlTestRemoveDb(zRoLazy);
  rmdir(zRoDir);
  dlTestRemoveDb(zOrig);
  dlTestRemoveDb(zQoLazy);

  rc = openDb(zOrig, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE, &orig);
  if( rc==SQLITE_OK ){
    rc = dlExecSql(orig,
        "CREATE TABLE t1(id INTEGER PRIMARY KEY, v TEXT);"
        "CREATE TABLE t2(id INTEGER PRIMARY KEY, v TEXT);"
        "CREATE TABLE t3(id INTEGER PRIMARY KEY, v TEXT);"
        "INSERT INTO t1 VALUES(1,'a'),(2,'b');"
        "INSERT INTO t2 VALUES(10,'x'),(20,'y'),(30,'z');"
        "INSERT INTO t3 VALUES(100,'p'),(200,'q'),(300,'r'),(400,'s');"
        "SELECT dolt_commit('-Am','init');");
  }
  sqlite3_close(orig);
  orig = 0;
  check("6160 setup origin", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto done_6160;

  /* 1) Writable lazy.db (0644) inside a 0555 read-only directory. */
  rc = mkdir(zRoDir, 0755);
  check("6160 mkdir rodir", rc==0);
  if( rc==0 ){
    snprintf(zUri, sizeof(zUri), "file:%s?lazy_origin=1", zRoLazy);
    rc = openDb(zUri, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_URI, &lazy);
    if( rc==SQLITE_OK ){
      zSql = sqlite3_mprintf("SELECT dolt_clone('--lazy','file://%s');", zOrig);
      rc = zSql ? dlExecSql(lazy, zSql) : SQLITE_NOMEM;
      sqlite3_free(zSql);
      zSql = 0;
    }
    sqlite3_close(lazy);
    lazy = 0;
    check("6160 create lazy.db inside rodir", rc==SQLITE_OK);
    if( rc==SQLITE_OK && geteuid()!=0 ){
      (void)chmod(zRoLazy, 0644);
      rc = chmod(zRoDir, 0555);
      check("6160 chmod rodir 0555", rc==0);
      if( rc==0 ){
        rc = openDb(zUri, SQLITE_OPEN_READWRITE | SQLITE_OPEN_URI, &lazy);
        if( rc==SQLITE_OK ) rc = queryInt64(lazy, "SELECT count(*) FROM t1", &cnt);
        check("6160 SELECT t1 succeeds in 0555 dir via memoryOnly fallback",
              rc==SQLITE_OK && cnt==2);
        if( rc==SQLITE_OK ) rc = queryInt64(lazy, "SELECT count(*) FROM t2", &cnt);
        check("6160 SELECT t2 succeeds in 0555 dir via memoryOnly fallback",
              rc==SQLITE_OK && cnt==3);
        sqlite3_close(lazy);
        lazy = 0;
        (void)chmod(zRoDir, 0755);
      }
    }
  }

  /* 2) PRAGMA query_only=1 before first hydration must not persist t1 to disk. */
  snprintf(zUri, sizeof(zUri), "file:%s?lazy_origin=1", zQoLazy);
  rc = openDb(zUri, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_URI, &lazy);
  if( rc==SQLITE_OK ){
    zSql = sqlite3_mprintf("SELECT dolt_clone('--lazy','file://%s');", zOrig);
    rc = zSql ? dlExecSql(lazy, zSql) : SQLITE_NOMEM;
    sqlite3_free(zSql);
    zSql = 0;
  }
  sqlite3_close(lazy);
  lazy = 0;
  check("6160 create lazy clone for query_only test", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto done_6160;

  rc = openDb(zUri, SQLITE_OPEN_READWRITE | SQLITE_OPEN_URI, &lazy);
  if( rc==SQLITE_OK ) rc = dlExecSql(lazy, "PRAGMA query_only = 1;");
  check("6160 set PRAGMA query_only=1 before SELECT", rc==SQLITE_OK);
  rc = stat(zQoLazy, &st1);
  check("6160 stat after PRAGMA query_only=1", rc==0);
  if( rc==0 ) rc = queryInt64(lazy, "SELECT count(*) FROM t1", &cnt);
  check("6160 SELECT t1 under PRAGMA query_only=1 succeeds",
        rc==SQLITE_OK && cnt==2);
  rc = stat(zQoLazy, &st2);
  check("6160 PRAGMA query_only=1 does not grow file during SELECT t1",
        rc==0 && st1.st_size==st2.st_size);
  sqlite3_close(lazy);
  lazy = 0;
  {
    sqlite3 *checkDb = 0;
    char *zQoErr = 0;
    rc = openDb(zQoLazy, SQLITE_OPEN_READWRITE, &checkDb);
    if( rc==SQLITE_OK ){
      rc = runToError(checkDb, "SELECT count(*) FROM t1", &zQoErr);
    }
    check("6160 t1 was NOT persisted to disk under PRAGMA query_only=1",
          rc!=SQLITE_OK && zQoErr && strstr(zQoErr, "lazy_origin=1")!=0);
    sqlite3_free(zQoErr);
    if( checkDb ) sqlite3_close(checkDb);
  }

  /* 3) PRAGMA query_only=1 AFTER writer is already open must also not persist
  ** t2 to disk, and turning PRAGMA query_only=0 resumes persisting t3. */
  rc = openDb(zUri, SQLITE_OPEN_READWRITE | SQLITE_OPEN_URI, &lazy);
  if( rc==SQLITE_OK ) rc = queryInt64(lazy, "SELECT count(*) FROM t1", &cnt);
  check("6160 hydrate t1 normally (opens writer)", rc==SQLITE_OK && cnt==2);
  if( rc==SQLITE_OK ) rc = dlExecSql(lazy, "PRAGMA query_only = 1;");
  if( rc==SQLITE_OK ) rc = queryInt64(lazy, "SELECT count(*) FROM t2", &cnt);
  check("6160 SELECT t2 under PRAGMA query_only=1 after writer open succeeds",
        rc==SQLITE_OK && cnt==3);
  if( rc==SQLITE_OK ) rc = dlExecSql(lazy, "PRAGMA query_only = 0;");
  if( rc==SQLITE_OK ) rc = queryInt64(lazy, "SELECT count(*) FROM t3", &cnt);
  check("6160 SELECT t3 after PRAGMA query_only=0 succeeds",
        rc==SQLITE_OK && cnt==4);
  sqlite3_close(lazy);
  lazy = 0;
  {
    sqlite3 *checkDb = 0;
    char *zQoErr = 0;
    rc = openDb(zQoLazy, SQLITE_OPEN_READWRITE, &checkDb);
    check("6160 reopen without lazy_origin=1 to verify disk persistence",
          rc==SQLITE_OK);
    if( rc==SQLITE_OK ){
      rc = queryInt64(checkDb, "SELECT count(*) FROM t1", &cnt);
      check("6160 t1 IS persisted to disk", rc==SQLITE_OK && cnt==2);
      rc = runToError(checkDb, "SELECT count(*) FROM t2", &zQoErr);
      check("6160 t2 was NOT persisted to disk while PRAGMA query_only=1",
            rc!=SQLITE_OK && zQoErr && strstr(zQoErr, "lazy_origin=1")!=0);
      sqlite3_free(zQoErr);
      zQoErr = 0;
      rc = queryInt64(checkDb, "SELECT count(*) FROM t3", &cnt);
      check("6160 t3 IS persisted to disk after PRAGMA query_only=0",
            rc==SQLITE_OK && cnt==4);
    }
    if( checkDb ) sqlite3_close(checkDb);
  }
  (void)st3;

done_6160:
  sqlite3_free(zSql);
  if( lazy ) sqlite3_close(lazy);
  if( orig ) sqlite3_close(orig);
  chmod(zRoDir, 0755);
  dlTestRemoveDb(zRoLazy);
  rmdir(zRoDir);
  dlTestRemoveDb(zOrig);
  dlTestRemoveDb(zQoLazy);
}

/* Regression test for #3673: when a lazy clone's origin rewrites history
** (reset + force-push or reset) and runs dolt_gc(), cold reopen, SELECT on
** uncached tables, and PRAGMA integrity_check(1) must all fail cleanly with
** the actionable chunk-source diagnostic while cached local tables survive. */
static void testLazyOriginForcePushGcDiagnostic(const char *zPrefix){
  char zOrig[256], zCold[256], zWarm[256], zUri[320];
  sqlite3 *orig = 0;
  sqlite3 *lazy = 0;
  char *zSql = 0;
  char *zErr = 0;
  char *zIntegrity = 0;
  sqlite3_int64 cnt = 0;
  int rc;

  snprintf(zOrig, sizeof(zOrig), "%s_3673_orig.db", zPrefix);
  snprintf(zCold, sizeof(zCold), "%s_3673_cold.db", zPrefix);
  snprintf(zWarm, sizeof(zWarm), "%s_3673_warm.db", zPrefix);
  dlTestRemoveDb(zOrig);
  dlTestRemoveDb(zCold);
  dlTestRemoveDb(zWarm);

  rc = openDb(zOrig, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE, &orig);
  if( rc==SQLITE_OK ){
    rc = dlExecSql(orig,
        "CREATE TABLE base(id INTEGER PRIMARY KEY, v TEXT);"
        "INSERT INTO base VALUES(1,'keep');"
        "SELECT dolt_commit('-Am','c1 base');"
        "CREATE TABLE big(id INTEGER PRIMARY KEY, payload BLOB);"
        "INSERT INTO big VALUES(1, zeroblob(4096)),(2, zeroblob(4096));"
        "SELECT dolt_commit('-Am','c2 add big');");
  }
  check("3673 build origin with base and big tables", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto done_3673;
  sqlite3_close(orig);
  orig = 0;

  zSql = sqlite3_mprintf("SELECT dolt_clone('--lazy','file://%s');", zOrig);
  check("3673 build clone SQL", zSql!=0);
  if( !zSql ) goto done_3673;

  snprintf(zUri, sizeof(zUri), "file:%s?lazy_origin=1", zCold);
  rc = openDb(zUri, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_URI,
              &lazy);
  if( rc==SQLITE_OK ) rc = dlExecSql(lazy, zSql);
  check("3673 create cold lazy clone", rc==SQLITE_OK);
  if( lazy ){ sqlite3_close(lazy); lazy = 0; }
  if( rc!=SQLITE_OK ) goto done_3673;

  snprintf(zUri, sizeof(zUri), "file:%s?lazy_origin=1", zWarm);
  rc = openDb(zUri, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_URI,
              &lazy);
  if( rc==SQLITE_OK ) rc = dlExecSql(lazy, zSql);
  if( rc==SQLITE_OK ) rc = queryInt64(lazy, "SELECT count(*) FROM base", &cnt);
  check("3673 create warm lazy clone caching base", rc==SQLITE_OK && cnt==1);
  if( lazy ){ sqlite3_close(lazy); lazy = 0; }
  if( rc!=SQLITE_OK ) goto done_3673;

  /* Origin rewrites history to drop commit 2 and garbage-collects. */
  rc = openDb(zOrig, SQLITE_OPEN_READWRITE, &orig);
  if( rc==SQLITE_OK ){
    rc = dlExecSql(orig,
        "SELECT dolt_reset('--hard','HEAD~1');"
        "SELECT dolt_gc();");
  }
  check("3673 origin reset --hard HEAD~1 + dolt_gc()", rc==SQLITE_OK);
  if( orig ){ sqlite3_close(orig); orig = 0; }
  if( rc!=SQLITE_OK ) goto done_3673;

  /* 1) Cold lazy clone fails at open with the actionable diagnostic. */
  snprintf(zUri, sizeof(zUri), "file:%s?lazy_origin=1", zCold);
  rc = sqlite3_open_v2(zUri, &lazy, SQLITE_OPEN_READWRITE | SQLITE_OPEN_URI, 0);
  {
    const char *zOpenErr = lazy ? sqlite3_errmsg(lazy) : 0;
    check("3673 cold reopen fails cleanly with SQLITE_CORRUPT",
          (rc & 0xff)==SQLITE_CORRUPT);
    check("3673 cold reopen surfaces chunk source + dolt_gc() diagnostic",
          zOpenErr && strstr(zOpenErr, "chunk source did not contain")!=0
          && strstr(zOpenErr, "--lazy")!=0
          && strstr(zOpenErr, "dolt_gc()")!=0);
  }
  if( lazy ){ sqlite3_close(lazy); lazy = 0; }

  /* 2) Warm lazy clone opens, SELECT on big fails with actionable diagnostic,
  ** PRAGMA integrity_check(1) reports it, and cached base still reads cleanly. */
  snprintf(zUri, sizeof(zUri), "file:%s?lazy_origin=1", zWarm);
  rc = openDb(zUri, SQLITE_OPEN_READWRITE | SQLITE_OPEN_URI, &lazy);
  check("3673 warm lazy clone reopens after origin GC", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto done_3673;

  rc = runToError(lazy, "SELECT count(*) FROM big", &zErr);
  check("3673 warm SELECT on uncached big fails with NOTFOUND",
        (rc & 0xff)==SQLITE_NOTFOUND);
  check("3673 warm SELECT surfaces chunk source + dolt_gc() diagnostic",
        zErr && strstr(zErr, "chunk source did not contain")!=0
        && strstr(zErr, "--lazy")!=0
        && strstr(zErr, "dolt_gc()")!=0);
  sqlite3_free(zErr);
  zErr = 0;

  rc = queryText(lazy, "PRAGMA integrity_check(1)", &zIntegrity);
  check("3673 warm PRAGMA integrity_check(1) returns diagnostic row",
        rc==SQLITE_OK && zIntegrity
        && strstr(zIntegrity, "integrity check failed")!=0
        && strstr(zIntegrity, "chunk source did not contain")!=0
        && strstr(zIntegrity, "dolt_gc()")!=0);
  sqlite3_free(zIntegrity);
  zIntegrity = 0;

  rc = queryInt64(lazy, "SELECT count(*) FROM base", &cnt);
  check("3673 cached base table remains readable without corruption",
        rc==SQLITE_OK && cnt==1);

done_3673:
  sqlite3_free(zSql);
  sqlite3_free(zErr);
  sqlite3_free(zIntegrity);
  if( lazy ) sqlite3_close(lazy);
  if( orig ) sqlite3_close(orig);
  dlTestRemoveDb(zOrig);
  dlTestRemoveDb(zCold);
  dlTestRemoveDb(zWarm);
}

int main(void){
  sqlite3 *sourceDb = 0;
  SourceCtx source;
  doltlite_chunk_source api;
  unsigned char *pRefs = 0;
  unsigned char *pNewRefs = 0;
  int nRefs = 0;
  int nNewRefs = 0;
  sqlite3_int64 expectedRows = 0;
  char zPrefix[160];
  char zSource[192];
  char zWrite[192];
  char zReadOnly[192];
  char zDiffBatch[192];
  char zDetach[192];
  char zWorkingSetMiss[192];
  char zOtherWorkingSetMiss[192];
  char zGraphLock[192];
  char zGraphAux[192];
  char zBusyRetry[192];
  char zBatchIoerr[192];
  char zMoved[192];
  char zMovedAway[208];
  char zNotFound[192];
  char zCorrupt[192];
  char zIoerr[192];
  char zScalarIoerr[192];
  char zPrepareIoerr[192];
  char zIntegrity[192];
  char zOriginLazy[192];
  char zOriginAway[208];
  int rc;

  sqlite3_initialize();
  memset(&source, 0, sizeof(source));
  snprintf(zPrefix, sizeof(zPrefix),
           DOLTLITE_TEST_TMPDIR "/doltlite_chunk_source_%ld", (long)getpid());
  snprintf(zSource, sizeof(zSource), "%s_source.db", zPrefix);
  snprintf(zWrite, sizeof(zWrite), "%s_write.db", zPrefix);
  snprintf(zReadOnly, sizeof(zReadOnly), "%s_readonly.db", zPrefix);
  snprintf(zDiffBatch, sizeof(zDiffBatch), "%s_diff_batch.db", zPrefix);
  snprintf(zDetach, sizeof(zDetach), "%s_detach.db", zPrefix);
  snprintf(zWorkingSetMiss, sizeof(zWorkingSetMiss),
           "%s_working_set_miss.db", zPrefix);
  snprintf(zOtherWorkingSetMiss, sizeof(zOtherWorkingSetMiss),
           "%s_other_working_set_miss.db", zPrefix);
  snprintf(zGraphLock, sizeof(zGraphLock), "%s_graph_lock.db", zPrefix);
  snprintf(zGraphAux, sizeof(zGraphAux), "%s_graph_aux.db", zPrefix);
  snprintf(zBusyRetry, sizeof(zBusyRetry), "%s_busy_retry.db", zPrefix);
  snprintf(zBatchIoerr, sizeof(zBatchIoerr), "%s_batch_ioerr.db", zPrefix);
  snprintf(zMoved, sizeof(zMoved), "%s_moved.db", zPrefix);
  snprintf(zMovedAway, sizeof(zMovedAway), "%s_moved.db.away", zPrefix);
  snprintf(zNotFound, sizeof(zNotFound), "%s_notfound.db", zPrefix);
  snprintf(zCorrupt, sizeof(zCorrupt), "%s_corrupt.db", zPrefix);
  snprintf(zIoerr, sizeof(zIoerr), "%s_ioerr.db", zPrefix);
  snprintf(zScalarIoerr, sizeof(zScalarIoerr),
           "%s_scalar_ioerr.db", zPrefix);
  snprintf(zPrepareIoerr, sizeof(zPrepareIoerr),
           "%s_prepare_ioerr.db", zPrefix);
  snprintf(zIntegrity, sizeof(zIntegrity), "%s_integrity.db", zPrefix);
  snprintf(zOriginLazy, sizeof(zOriginLazy), "%s_origin_lazy.db", zPrefix);
  snprintf(zOriginAway, sizeof(zOriginAway), "%s_source.db.offline", zPrefix);

  printf("DoltLite host chunk source test\n");
  printf("===============================\n");

  rc = buildSource(zSource, &sourceDb);
  check("build fully populated source repository", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto test_done;
  testNoSourceAncestorError(sourceDb);
  rc = sourceOpen(&source, zSource);
  check("open source ChunkStore", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto test_done;
  initSourceApi(&source, &api);
  rc = serializeRefs(&source, &pRefs, &nRefs);
  check("serialize initial refs", rc==SQLITE_OK && pRefs && nRefs>0);
  if( rc!=SQLITE_OK ) goto test_done;

  testLocalGc(zPrefix, sourceDb, &source, &api, pRefs, nRefs);
  testCompleteGcWithSource(zPrefix, &source, &api);
  testGcSkipsSourceCacheDiamond(zPrefix);

  testOracleWriteThroughAndRefresh(
      zSource, zWrite, sourceDb, &source, &api, pRefs, nRefs,
      &pNewRefs, &nNewRefs);
  if( !pNewRefs ) goto test_done;
  rc = queryInt64(sourceDb, "SELECT count(*) FROM items", &expectedRows);
  check("count advanced source rows", rc==SQLITE_OK && expectedRows>BASE_ROWS);

  testOriginPrecedenceAndReuse(
      zOriginLazy, zSource, zOriginAway, &source, &api);
  testOriginPeerWriter(zOriginLazy, zSource, sourceDb, &source);
  testOriginRemoval(zOriginLazy, zSource);

  sourceResetCounters(&source);
  source.mode = SOURCE_NORMAL;
  testReadOnlyCacheAndBatching(
      zReadOnly, sourceDb, &source, &api, pNewRefs, nNewRefs);
  testDiffFrontierBatching(
      zDiffBatch, &source, &api, pNewRefs, nNewRefs);
  testFailedRegistrationDetaches(
      zDetach, &source, &api, pNewRefs, nNewRefs);
  testWorkingSetNotFound(
      zWorkingSetMiss, &source, &api, pNewRefs, nNewRefs);
  testOtherBranchWorkingSetNotFound(
      zOtherWorkingSetMiss, &source, &api, pNewRefs, nNewRefs);
  testGraphLockFetch(
      zGraphLock, zGraphAux, &source, &api, pNewRefs, nNewRefs);
  testSourcePersistenceBusyFallback(
      zBusyRetry, sourceDb, &source, &api, pNewRefs, nNewRefs);
  testBatchPartialIoerr(
      zBatchIoerr, &source, &api, pNewRefs, nNewRefs);
  testMovedWriterFallsBack(
      zMoved, zMovedAway, &source, &api, pNewRefs, nNewRefs);
  testNotFound(zNotFound, &source, &api, pNewRefs, nNewRefs);
  testCorruptNotPersisted(zCorrupt, &source, &api, pNewRefs, nNewRefs);
  testIoerrReusable(
      zIoerr, expectedRows, &source, &api, pNewRefs, nNewRefs);
  testScalarRefIoerr(
      zScalarIoerr, &source, &api, pNewRefs, nNewRefs);
  testPrepareIoerr(
      zPrepareIoerr, &source, &api, pNewRefs, nNewRefs);
  testCommitAncestorsSourceMiss(
      zPrefix, &source, &api, pNewRefs, nNewRefs);
  testIntegrityErrorConsumed(
      zIntegrity, &source, &api, pNewRefs, nNewRefs);
  testDeferredHydrationInfrastructure(zPrefix);
  testDeferredRegistrationScope(zPrefix);
  testDetachedInitLazyRejected(zSource, sourceDb, pNewRefs, nNewRefs);
  testRegistrationRefreshesPeerAdvance(zSource, sourceDb, &source, &api);
  testCatalogMissSurfaces(zPrefix, zSource, sourceDb, &source, &api);
  testLazyRevisionOpens(zPrefix);
  testLazyHydrationPeerRefreshNoUaf(zPrefix);
  testLazyExportMaterialization(zPrefix);
  testLazyConcurrentGcPeerNotWedged(zPrefix);
  testLazyReadOnlyDirAndQueryOnly(zPrefix);
  testLazyOriginForcePushGcDiagnostic(zPrefix);

test_done:
  sourceClose(&source);
  if( sourceDb ) sqlite3_close(sourceDb);
  sqlite3_free(pRefs);
  sqlite3_free(pNewRefs);
  dlTestRemoveDb(zSource);
  dlTestRemoveDb(zWrite);
  dlTestRemoveDb(zReadOnly);
  dlTestRemoveDb(zDiffBatch);
  dlTestRemoveDb(zDetach);
  dlTestRemoveDb(zWorkingSetMiss);
  dlTestRemoveDb(zOtherWorkingSetMiss);
  dlTestRemoveDb(zGraphLock);
  dlTestRemoveDb(zGraphAux);
  dlTestRemoveDb(zBusyRetry);
  dlTestRemoveDb(zBatchIoerr);
  dlTestRemoveDb(zMoved);
  dlTestRemoveDb(zMovedAway);
  dlTestRemoveDb(zNotFound);
  dlTestRemoveDb(zCorrupt);
  dlTestRemoveDb(zIoerr);
  dlTestRemoveDb(zScalarIoerr);
  dlTestRemoveDb(zPrepareIoerr);
  dlTestRemoveDb(zIntegrity);
  dlTestRemoveDb(zOriginLazy);
  dlTestRemoveDb(zOriginAway);
  sqlite3_shutdown();
  return dlTestSummary();
}

#else
int main(void){ return 0; }
#endif
