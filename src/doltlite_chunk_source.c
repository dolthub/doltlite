#ifndef DOLTLITE_ENABLE_CHUNK_SOURCE
# define DOLTLITE_ENABLE_CHUNK_SOURCE 1
#endif
#ifndef DOLTLITE_ENABLE_REMOTES
# define DOLTLITE_ENABLE_REMOTES 1
#endif

#ifdef DOLTLITE_PROLLY

#include "prolly_btree_int.h"
#include "prolly_hashset.h"
#include "prolly_node.h"
#include "doltlite_commit.h"
#if DOLTLITE_ENABLE_REMOTES
#include "doltlite_remote.h"
#endif

static int csHasOrigin(ChunkStore *cs){
  const char *zUrl = 0;
  return chunkStoreFindRemote(cs, "origin", &zUrl)==SQLITE_OK
      && zUrl && zUrl[0];
}

#if DOLTLITE_ENABLE_REMOTES
static int remoteVfsIsMemdb(const sqlite3_vfs *pVfs){
  if( !pVfs || !pVfs->zName ) return 0;
  return strcmp(pVfs->zName, "memdb")==0
      || strcmp(pVfs->zName, "doltlite-memdb")==0
      || strcmp(pVfs->zName, "doltlite-shmem")==0;
}

/* Resolve an OS VFS for file:// remotes even when the local ChunkStore is
** backed by a shared-memory or sqlite3_deserialize in-memory VFS. */
sqlite3_vfs *doltliteRemoteFileVfs(sqlite3 *db, ChunkStore *cs){
  sqlite3_vfs *pVfs = cs ? chunkFileGetVfs(&cs->file) : 0;
  if( !pVfs || (cs && (cs->isBuffer || cs->isSharedMemory))
   || remoteVfsIsMemdb(pVfs) ){
    pVfs = db ? db->pVfs : 0;
    if( !pVfs || remoteVfsIsMemdb(pVfs) ){
      pVfs = sqlite3_vfs_find(0);
    }
  }
  return pVfs;
}
#endif

#if DOLTLITE_ENABLE_CHUNK_SOURCE

#define CS_SOURCE_CACHE_BUCKETS 256
#define CS_SOURCE_CACHE_MAX_ENTRIES 2048
#define CS_SOURCE_CACHE_MAX_BYTES (16*1024*1024)

typedef struct DoltliteChunkSourceEntry DoltliteChunkSourceEntry;
struct DoltliteChunkSourceEntry {
  ProllyHash hash;
  u8 *pData;
  int nData;
  DoltliteChunkSourceEntry *pHashNext;
  DoltliteChunkSourceEntry *pLruPrev;
  DoltliteChunkSourceEntry *pLruNext;
};

#endif

struct DoltliteChunkSourceState {
  u8 originEnabled;
  int errRc;
  char *zErr;
#if DOLTLITE_ENABLE_CHUNK_SOURCE
  doltlite_chunk_source *pHostSource;
  doltlite_chunk_source originSource;
  sqlite3 *db;
  DoltliteChunkSourceEntry *aHash[CS_SOURCE_CACHE_BUCKETS];
  DoltliteChunkSourceEntry *pLruHead;
  DoltliteChunkSourceEntry *pLruTail;
  i64 nCacheBytes;
  int nCacheEntry;
  ChunkStore writer;
  u8 writerOpen;
  u8 memoryOnly;
#if DOLTLITE_ENABLE_REMOTES
  DoltliteRemote *pOriginRemote;
  char *zOriginUrl;
#endif
#endif
};

static sqlite3 *csOwnerDb(ChunkStore *cs){
  if( !cs ) return 0;
#if DOLTLITE_ENABLE_CHUNK_SOURCE
  if( cs->pChunkSource && cs->pChunkSource->db ) return cs->pChunkSource->db;
#endif
  if( cs->pWriteGateArg ){
    BtShared *pBt = (BtShared*)cs->pWriteGateArg;
    return pBt->db;
  }
  return 0;
}

static int csNoteMissingChunk(ChunkStore *cs, const ProllyHash *pHash){
  sqlite3 *db = csOwnerDb(cs);
  cs->bMissingChunk = 1;
  memcpy(&cs->missingChunk, pHash, sizeof(*pHash));
  if( db ) db->mDoltlitePending |= DOLTLITE_PEND_MISSING_CHUNK_ERR;
  return SQLITE_NOTFOUND;
}

static int csSourceEnsureState(ChunkStore *cs){
  DoltliteChunkSourceState *p;
  if( cs->pChunkSource ) return SQLITE_OK;
  p = (DoltliteChunkSourceState*)sqlite3_malloc(sizeof(*p));
  if( !p ) return SQLITE_NOMEM;
  memset(p, 0, sizeof(*p));
  cs->pChunkSource = p;
  return SQLITE_OK;
}

static void csSourceClearError(DoltliteChunkSourceState *p){
  sqlite3_free(p->zErr);
  p->zErr = 0;
  p->errRc = SQLITE_OK;
}

static int csSourceSetHashError(
  ChunkStore *cs,
  DoltliteChunkSourceState *p,
  int rc,
  const char *zPrefix,
  const ProllyHash *pHash,
  const char *zSuffix
){
  char zHash[PROLLY_HASH_SIZE*2 + 1];
  sqlite3 *db = csOwnerDb(cs);
  csSourceClearError(p);
  p->errRc = rc;
  doltliteHashToHex(pHash, zHash);
  p->zErr = zSuffix
      ? sqlite3_mprintf("%s %s %s", zPrefix, zHash, zSuffix)
      : sqlite3_mprintf("%s %s", zPrefix, zHash);
  if( db ) db->mDoltlitePending |= DOLTLITE_PEND_CHUNK_SRC_ERR;
  return p->zErr ? SQLITE_OK : SQLITE_NOMEM;
}

static int csSourceSetModeError(
  ChunkStore *cs,
  const ProllyHash *pHash
){
  int rc = csSourceEnsureState(cs);
  if( rc!=SQLITE_OK ) return rc;
  /* Callers probing for absence still see NOTFOUND; a statement that fails
  ** on it reports the missing chunk as corruption. */
  csSourceSetHashError(cs, cs->pChunkSource, SQLITE_CORRUPT,
      "chunk is missing (a lazy clone needs lazy_origin=1):",
      pHash, 0);
  return SQLITE_NOTFOUND;
}

int doltliteOriginSourceIsEnabled(ChunkStore *cs){
  DoltliteChunkSourceState *p = cs ? cs->pChunkSource : 0;
  return p && p->originEnabled;
}

int chunkStoreOriginSourceEnabled(ChunkStore *cs){
  DoltliteChunkSourceState *p = cs->pChunkSource;
  return p && p->originEnabled && csHasOrigin(cs);
}

static char *csSourceTakeError(
  DoltliteChunkSourceState *p,
  int *pRc
){
  char *zErr = 0;
  int rc = SQLITE_OK;
  if( p ){
    zErr = p->zErr;
    rc = p->errRc;
    p->zErr = 0;
    p->errRc = SQLITE_OK;
  }
  if( pRc ) *pRc = rc;
  return zErr;
}

char *chunkStoreSourceTakeError(ChunkStore *cs, int *pRc){
  DoltliteChunkSourceState *p = cs->pChunkSource;
  return csSourceTakeError(p, pRc);
}

char *doltliteTakeChunkSourceError(sqlite3 *db, int *pRc){
  int i;
  if( pRc ) *pRc = SQLITE_OK;
  for(i=0; i<db->nDb; i++){
    ChunkStore *cs = doltliteBtreeChunkStore(db->aDb[i].pBt);
    char *zErr;
    int rc;
    if( !cs ) continue;
    zErr = csSourceTakeError(cs->pChunkSource, &rc);
    if( zErr || rc!=SQLITE_OK ){
      int j;
      int bMore = 0;
      for(j=i+1; j<db->nDb; j++){
        ChunkStore *cs2 = doltliteBtreeChunkStore(db->aDb[j].pBt);
        if( cs2 && cs2->pChunkSource
         && (cs2->pChunkSource->zErr || cs2->pChunkSource->errRc!=SQLITE_OK) ){
          bMore = 1;
          break;
        }
      }
      if( !bMore ) db->mDoltlitePending &= (u8)~DOLTLITE_PEND_CHUNK_SRC_ERR;
      if( pRc ) *pRc = rc;
      return zErr;
    }
  }
  db->mDoltlitePending &= (u8)~DOLTLITE_PEND_CHUNK_SRC_ERR;
  return 0;
}

#if DOLTLITE_ENABLE_CHUNK_SOURCE

static doltlite_chunk_source *csSourceActive(DoltliteChunkSourceState *p){
  if( p->pHostSource ) return p->pHostSource;
  if( p->originEnabled
   && csHasOrigin((ChunkStore*)p->originSource.pCtx) ){
    return &p->originSource;
  }
  return 0;
}

#if DOLTLITE_ENABLE_REMOTES
static void csOriginRemoteClose(DoltliteChunkSourceState *p){
  if( p->pOriginRemote ) p->pOriginRemote->xClose(p->pOriginRemote);
  p->pOriginRemote = 0;
  sqlite3_free(p->zOriginUrl);
  p->zOriginUrl = 0;
}

static int SQLITE_CALLBACK csOriginGetMany(
  void *pCtx,
  int nHash,
  const unsigned char *aHash,
  unsigned char **apBytes,
  int *anBytes
){
  ChunkStore *cs = (ChunkStore*)pCtx;
  DoltliteChunkSourceState *p = cs->pChunkSource;
  DoltliteRemote *pRemote;
  const char *zUrl = 0;
  int any = 0;
  int i;
  int offset;
  int rc;

  for(i=0; i<nHash; i++){
    apBytes[i] = 0;
    anBytes[i] = 0;
  }
  if( nHash<=0 ) return DOLTLITE_SOURCE_OK;
  rc = chunkStoreFindRemote(cs, "origin", &zUrl);
  if( rc!=SQLITE_OK || !zUrl || !p ) return DOLTLITE_SOURCE_IOERR;
  if( p->pOriginRemote
   && (!p->zOriginUrl || strcmp(p->zOriginUrl, zUrl)!=0) ){
    csOriginRemoteClose(p);
  }
  pRemote = p->pOriginRemote;
  if( !pRemote ){
    pRemote = doltliteRemoteOpenReadOnly(doltliteRemoteFileVfs(p->db, cs), zUrl);
    if( !pRemote ) return DOLTLITE_SOURCE_IOERR;
    if( pRemote->bCacheForChunkSource ){
      p->zOriginUrl = sqlite3_mprintf("%s", zUrl);
      if( !p->zOriginUrl ){
        pRemote->xClose(pRemote);
        return DOLTLITE_SOURCE_IOERR;
      }
      p->pOriginRemote = pRemote;
    }
  }

  doltliteHttpRemoteSetConnection(pRemote, p->db);

  for(offset=0; offset<nHash; offset += CHUNK_READ_BATCH_MAX){
    ProllyHash aBatch[CHUNK_READ_BATCH_MAX];
    int nBatch = nHash - offset;
    if( nBatch>CHUNK_READ_BATCH_MAX ){
      nBatch = CHUNK_READ_BATCH_MAX;
    }
    for(i=0; i<nBatch; i++){
      memcpy(aBatch[i].data,
             aHash + (offset+i)*PROLLY_HASH_SIZE, PROLLY_HASH_SIZE);
    }
    if( pRemote->xGetChunks ){
      rc = pRemote->xGetChunks(pRemote, aBatch, nBatch,
                               (u8**)&apBytes[offset], &anBytes[offset]);
      if( rc!=SQLITE_OK ){
        if( pRemote==p->pOriginRemote ) csOriginRemoteClose(p);
        else pRemote->xClose(pRemote);
        return DOLTLITE_SOURCE_IOERR;
      }
    }else{
      for(i=0; i<nBatch; i++){
        int iOut = offset + i;
        rc = pRemote->xGetChunk(
            pRemote, &aBatch[i], (u8**)&apBytes[iOut], &anBytes[iOut]);
        if( rc==SQLITE_NOTFOUND ){
          sqlite3_free(apBytes[iOut]);
          apBytes[iOut] = 0;
          anBytes[iOut] = 0;
          continue;
        }
        if( rc!=SQLITE_OK ){
          if( pRemote==p->pOriginRemote ) csOriginRemoteClose(p);
          else pRemote->xClose(pRemote);
          return DOLTLITE_SOURCE_IOERR;
        }
      }
    }
  }
  if( pRemote!=p->pOriginRemote ) pRemote->xClose(pRemote);
  for(i=0; i<nHash; i++){
    if( apBytes[i] ){
      any = 1;
      break;
    }
  }
  return any ? DOLTLITE_SOURCE_OK : DOLTLITE_SOURCE_NOTFOUND;
}
#else
static int SQLITE_CALLBACK csOriginGetMany(
  void *pCtx,
  int nHash,
  const unsigned char *aHash,
  unsigned char **apBytes,
  int *anBytes
){
  int i;
  UNUSED_PARAMETER(pCtx);
  UNUSED_PARAMETER(aHash);
  for(i=0; i<nHash; i++){
    apBytes[i] = 0;
    anBytes[i] = 0;
  }
  return DOLTLITE_SOURCE_IOERR;
}
#endif

static int SQLITE_CALLBACK csOriginGet(
  void *pCtx,
  const unsigned char aHash[PROLLY_HASH_SIZE],
  unsigned char **ppBytes,
  int *pnBytes
){
  int rc = csOriginGetMany(pCtx, 1, aHash, ppBytes, pnBytes);
  if( rc==DOLTLITE_SOURCE_OK && !*ppBytes ){
    rc = DOLTLITE_SOURCE_NOTFOUND;
  }
  return rc;
}

static unsigned int csSourceBucket(const ProllyHash *pHash){
  return ((unsigned int)pHash->data[0]
       | ((unsigned int)pHash->data[1] << 8))
       & (CS_SOURCE_CACHE_BUCKETS - 1);
}

static DoltliteChunkSourceEntry *csSourceCacheFind(
  DoltliteChunkSourceState *p,
  const ProllyHash *pHash
){
  DoltliteChunkSourceEntry *pEntry;
  unsigned int iBucket = csSourceBucket(pHash);
  for(pEntry=p->aHash[iBucket]; pEntry; pEntry=pEntry->pHashNext){
    if( memcmp(&pEntry->hash, pHash, sizeof(*pHash))==0 ) return pEntry;
  }
  return 0;
}

static void csSourceCacheUnlinkLru(
  DoltliteChunkSourceState *p,
  DoltliteChunkSourceEntry *pEntry
){
  if( pEntry->pLruPrev ){
    pEntry->pLruPrev->pLruNext = pEntry->pLruNext;
  }else{
    p->pLruHead = pEntry->pLruNext;
  }
  if( pEntry->pLruNext ){
    pEntry->pLruNext->pLruPrev = pEntry->pLruPrev;
  }else{
    p->pLruTail = pEntry->pLruPrev;
  }
}

static void csSourceCacheLinkHead(
  DoltliteChunkSourceState *p,
  DoltliteChunkSourceEntry *pEntry
){
  pEntry->pLruPrev = 0;
  pEntry->pLruNext = p->pLruHead;
  if( p->pLruHead ) p->pLruHead->pLruPrev = pEntry;
  else p->pLruTail = pEntry;
  p->pLruHead = pEntry;
}

static void csSourceCacheTouch(
  DoltliteChunkSourceState *p,
  DoltliteChunkSourceEntry *pEntry
){
  if( p->pLruHead==pEntry ) return;
  csSourceCacheUnlinkLru(p, pEntry);
  csSourceCacheLinkHead(p, pEntry);
}

static void csSourceCacheRemove(
  DoltliteChunkSourceState *p,
  DoltliteChunkSourceEntry *pEntry
){
  DoltliteChunkSourceEntry **pp;
  unsigned int iBucket = csSourceBucket(&pEntry->hash);
  for(pp=&p->aHash[iBucket]; *pp; pp=&(*pp)->pHashNext){
    if( *pp==pEntry ){
      *pp = pEntry->pHashNext;
      break;
    }
  }
  csSourceCacheUnlinkLru(p, pEntry);
  p->nCacheEntry--;
  p->nCacheBytes -= pEntry->nData;
  sqlite3_free(pEntry);
}

static int csSourceCachePut(
  DoltliteChunkSourceState *p,
  const ProllyHash *pHash,
  const u8 *pData,
  int nData
){
  DoltliteChunkSourceEntry *pEntry;
  sqlite3_uint64 nAlloc;
  unsigned int iBucket;
  if( nData<0 ) return SQLITE_IOERR_CHUNK_SOURCE;
  pEntry = csSourceCacheFind(p, pHash);
  if( pEntry ){
    csSourceCacheTouch(p, pEntry);
    return SQLITE_OK;
  }
  nAlloc = sizeof(*pEntry) + (sqlite3_uint64)(nData>0 ? nData : 1);
  pEntry = (DoltliteChunkSourceEntry*)sqlite3_malloc64(nAlloc);
  if( !pEntry ) return SQLITE_NOMEM;
  memset(pEntry, 0, sizeof(*pEntry));
  pEntry->hash = *pHash;
  pEntry->pData = (u8*)&pEntry[1];
  pEntry->nData = nData;
  if( nData>0 ) memcpy(pEntry->pData, pData, (size_t)nData);
  iBucket = csSourceBucket(pHash);
  pEntry->pHashNext = p->aHash[iBucket];
  p->aHash[iBucket] = pEntry;
  csSourceCacheLinkHead(p, pEntry);
  p->nCacheEntry++;
  p->nCacheBytes += nData;
  while( p->pLruTail
      && (p->nCacheEntry>CS_SOURCE_CACHE_MAX_ENTRIES
       || (p->nCacheBytes>CS_SOURCE_CACHE_MAX_BYTES
        && p->nCacheEntry>1)) ){
    csSourceCacheRemove(p, p->pLruTail);
  }
  return SQLITE_OK;
}

static int csSourceCacheGet(
  DoltliteChunkSourceState *p,
  const ProllyHash *pHash,
  u8 **ppData,
  int *pnData
){
  DoltliteChunkSourceEntry *pEntry = csSourceCacheFind(p, pHash);
  u8 *pCopy;
  if( !pEntry ) return SQLITE_NOTFOUND;
  pCopy = (u8*)sqlite3_malloc(pEntry->nData>0 ? pEntry->nData : 1);
  if( !pCopy ) return SQLITE_NOMEM;
  if( pEntry->nData>0 ){
    memcpy(pCopy, pEntry->pData, (size_t)pEntry->nData);
  }
  csSourceCacheTouch(p, pEntry);
  *ppData = pCopy;
  *pnData = pEntry->nData;
  return chunkStoreVerifyChunk(pHash, ppData, pnData, 0);
}

static int csSourceGraphLockHeld(
  ChunkStore *cs,
  DoltliteChunkSourceState *p
){
  int i;
  if( p->db ){
    for(i=0; i<p->db->nDb; i++){
      ChunkStore *pAttached = doltliteBtreeChunkStore(p->db->aDb[i].pBt);
      if( pAttached && pAttached->lockDepth>0 ) return 1;
    }
  }else if( cs->lockDepth>0 ){
    return 1;
  }
  return p->writerOpen && p->writer.lockDepth>0;
}

static int csSourceIsReadOnlyRc(int rc){
  int base = rc & 0xff;
  return base==SQLITE_READONLY || base==SQLITE_PERM;
}

static int csSourceOpenWriter(
  ChunkStore *cs,
  DoltliteChunkSourceState *p
){
  int bMoved = 0;
  int rc;
  if( p->writerOpen || p->memoryOnly ) return SQLITE_OK;
  if( cs->readOnly || cs->isMemory || cs->isBuffer || cs->movedReadOnly ){
    p->memoryOnly = 1;
    return SQLITE_OK;
  }
  if( chunkStoreWriteRefused(cs) ) return SQLITE_OK;
  if( cs->file.pFile==0 ) return SQLITE_OK;
  if( cs->lockDepth>0 ) return SQLITE_BUSY;
  rc = sqlite3OsFileControl(cs->file.pFile, SQLITE_FCNTL_HAS_MOVED, &bMoved);
  if( rc==SQLITE_OK && bMoved ) return SQLITE_OK;
  if( rc!=SQLITE_OK && rc!=SQLITE_NOTFOUND ) return rc;
  rc = chunkStoreOpen(&p->writer, chunkFileGetVfs(&cs->file),
                      chunkFileGetFilename(&cs->file),
                      SQLITE_OPEN_READWRITE | SQLITE_OPEN_MAIN_DB);
  if( csSourceIsReadOnlyRc(rc) ){
    p->memoryOnly = 1;
    return SQLITE_OK;
  }
  if( rc==SQLITE_OK && (p->writer.readOnly || p->writer.movedReadOnly) ){
    chunkStoreClose(&p->writer);
    p->memoryOnly = 1;
  }else if( rc==SQLITE_OK ){
    p->writerOpen = 1;
  }
  return rc;
}

static int csSourceFallbackMemoryOnly(
  ChunkStore *cs,
  DoltliteChunkSourceState *p,
  int bUnlock
){
  if( bUnlock ) chunkStoreUnlock(&p->writer);
  chunkStoreSourceCloseWriter(cs);
  p->memoryOnly = 1;
  return SQLITE_OK;
}

static int csSourcePersistMany(
  ChunkStore *cs,
  DoltliteChunkSourceState *p,
  const ProllyHash *aHash,
  u8 **apData,
  const int *anData,
  int nHash
){
  ProllyHash putHash;
  int nPut = 0;
  int rc;
  int i;
  if( p->memoryOnly || chunkStoreWriteRefused(cs) ) return SQLITE_OK;
  for(i=0; i<nHash && !apData[i]; i++){}
  if( i==nHash ) return SQLITE_OK;
  rc = csSourceOpenWriter(cs, p);
  if( (rc&0xff)==SQLITE_BUSY ) return SQLITE_OK;
  if( rc!=SQLITE_OK || !p->writerOpen ) return rc;
  rc = chunkStoreLockAndRefresh(&p->writer);
  if( (rc==SQLITE_OK && p->writer.movedReadOnly) || csSourceIsReadOnlyRc(rc) ){
    return csSourceFallbackMemoryOnly(cs, p, rc==SQLITE_OK);
  }
  if( rc!=SQLITE_OK ){
    return (rc&0xff)==SQLITE_BUSY ? SQLITE_OK : rc;
  }
  rc = chunkStoreForceRefresh(&p->writer);
  if( (rc==SQLITE_OK && p->writer.movedReadOnly) || csSourceIsReadOnlyRc(rc) ){
    return csSourceFallbackMemoryOnly(cs, p, 1);
  }
  for(i=0; rc==SQLITE_OK && i<nHash; i++){
    int has = 0;
    if( !apData[i] ) continue;
    rc = chunkStoreHas(&p->writer, &aHash[i], &has);
    if( rc==SQLITE_OK && !has ){
      rc = chunkStorePut(&p->writer, apData[i], anData[i], &putHash);
      if( rc==SQLITE_OK
       && memcmp(&putHash, &aHash[i], sizeof(aHash[i]))!=0 ){
        rc = SQLITE_CORRUPT;
      }
      if( rc==SQLITE_OK ) nPut++;
    }
  }
  if( rc==SQLITE_OK && nPut>0 ){
    rc = chunkStoreCommit(&p->writer);
  }
  if( rc!=SQLITE_OK ) chunkStoreRollback(&p->writer);
  chunkStoreUnlock(&p->writer);
  if( csSourceIsReadOnlyRc(rc) ){
    return csSourceFallbackMemoryOnly(cs, p, 0);
  }
  return (rc&0xff)==SQLITE_BUSY ? SQLITE_OK : rc;
}

int chunkStoreSourceHas(
  ChunkStore *cs,
  const ProllyHash *pHash,
  int *pHas
){
  DoltliteChunkSourceState *p = cs->pChunkSource;
  int rc;
  *pHas = 0;
  if( !p ) return SQLITE_OK;
  if( csSourceCacheFind(p, pHash) ){
    *pHas = 1;
    return SQLITE_OK;
  }
  if( !p->writerOpen ) return SQLITE_OK;
  rc = chunkStoreHas(&p->writer, pHash, pHas);
  return rc;
}

int chunkStoreSourceGet(
  ChunkStore *cs,
  const ProllyHash *pHash,
  u8 **ppData,
  int *pnData
){
  ProllyHash hash = *pHash;
  DoltliteChunkSourceState *p = cs->pChunkSource;
  doltlite_chunk_source *pSource;
  u8 *pData = 0;
  u8 *apData[1];
  int nData = 0;
  int anData[1];
  int sourceRc;
  int rc;
  if( !p ){
    if( csHasOrigin(cs) ) return csSourceSetModeError(cs, &hash);
    return csNoteMissingChunk(cs, &hash);
  }
  csSourceClearError(p);
  rc = csSourceCacheGet(p, &hash, ppData, pnData);
  if( rc!=SQLITE_NOTFOUND ) return rc;
  if( p->writerOpen ){
    rc = chunkStoreGet(&p->writer, &hash, ppData, pnData);
    if( rc==SQLITE_OK ){
      rc = csSourceCachePut(p, &hash, *ppData, *pnData);
      if( rc!=SQLITE_OK ){
        sqlite3_free(*ppData);
        *ppData = 0;
        *pnData = 0;
      }
      return rc;
    }
    if( rc!=SQLITE_NOTFOUND ) return rc;
  }
  pSource = csSourceActive(p);
  if( !pSource ){
    if( csHasOrigin(cs) && !p->originEnabled ){
      return csSourceSetModeError(cs, &hash);
    }
    return csNoteMissingChunk(cs, &hash);
  }
  sourceRc = pSource->xGet(pSource->pCtx, hash.data, &pData, &nData);
  if( sourceRc==DOLTLITE_SOURCE_NOTFOUND ){
    sqlite3_free(pData);
    csSourceSetHashError(
        cs, p, SQLITE_NOTFOUND, "chunk source did not contain", &hash,
        "(if this is a --lazy clone, the origin may have rewritten history "
        "and run dolt_gc(); re-clone or fetch from an origin that retains "
        "the commit)");
    return SQLITE_NOTFOUND;
  }
  if( sourceRc!=DOLTLITE_SOURCE_OK || !pData || nData<0 ){
    sqlite3_free(pData);
    csSourceSetHashError(
        cs, p, SQLITE_IOERR_CHUNK_SOURCE, "chunk source I/O error for", &hash, 0);
    return SQLITE_IOERR_CHUNK_SOURCE;
  }
  rc = chunkStoreVerifyChunk(&hash, &pData, &nData, 0);
  if( rc!=SQLITE_OK ){
    csSourceSetHashError(
        cs, p, rc, "chunk source returned corrupt bytes for", &hash, 0);
    return rc;
  }
  apData[0] = pData;
  anData[0] = nData;
  if( !csSourceGraphLockHeld(cs, p) ){
    rc = csSourcePersistMany(cs, p, &hash, apData, anData, 1);
  }
  if( rc==SQLITE_OK ) rc = csSourceCachePut(p, &hash, pData, nData);
  if( rc!=SQLITE_OK ){
    sqlite3_free(pData);
    return rc;
  }
  *ppData = pData;
  *pnData = nData;
  return SQLITE_OK;
}

int chunkStoreSourcePrefetchMany(
  ChunkStore *cs,
  const ProllyHash *aHash,
  int nHash
){
  DoltliteChunkSourceState *p = cs->pChunkSource;
  doltlite_chunk_source *pSource;
  u8 *aPresent = 0;
  ProllyHash *aMissing = 0;
  u8 **apData = 0;
  int *anData = 0;
  int nMissing = 0;
  int sourceRc;
  int rc = SQLITE_OK;
  int i;

  if( !p || nHash==0 ) return SQLITE_OK;
  if( nHash<0 ) return SQLITE_MISUSE;
  pSource = csSourceActive(p);
  if( !pSource ) return SQLITE_OK;
  csSourceClearError(p);

  aPresent = (u8*)sqlite3_malloc64((sqlite3_uint64)nHash);
  aMissing = (ProllyHash*)sqlite3_malloc64(
      (sqlite3_uint64)nHash * sizeof(ProllyHash));
  if( !aPresent || !aMissing ){
    rc = SQLITE_NOMEM;
    goto prefetch_done;
  }
  rc = chunkStoreHasMany(cs, aHash, nHash, aPresent);
  if( rc!=SQLITE_OK ) goto prefetch_done;
  for(i=0; i<nHash; i++){
    if( !aPresent[i] ) aMissing[nMissing++] = aHash[i];
  }
  if( nMissing==0 ) goto prefetch_done;
  apData = (u8**)sqlite3_malloc64(
      (sqlite3_uint64)nMissing * sizeof(u8*));
  anData = (int*)sqlite3_malloc64(
      (sqlite3_uint64)nMissing * sizeof(int));
  if( !apData || !anData ){
    rc = SQLITE_NOMEM;
    goto prefetch_done;
  }
  memset(apData, 0, (size_t)nMissing * sizeof(u8*));
  memset(anData, 0, (size_t)nMissing * sizeof(int));

  sourceRc = pSource->xGetMany(
      pSource->pCtx, nMissing, (const u8*)aMissing, apData, anData);
  if( sourceRc==DOLTLITE_SOURCE_NOTFOUND ) goto prefetch_done;
  if( sourceRc!=DOLTLITE_SOURCE_OK ){
    int iErr = 0;
    for(i=0; i<nMissing; i++){
      if( !apData[i] ){
        iErr = i;
        break;
      }
    }
    csSourceSetHashError(cs, p, SQLITE_IOERR_CHUNK_SOURCE,
                         "chunk source batch I/O error for",
                         &aMissing[iErr], 0);
    rc = SQLITE_IOERR_CHUNK_SOURCE;
    goto prefetch_done;
  }

  for(i=0; i<nMissing; i++){
    if( !apData[i] ) continue;
    if( anData[i]<0 ){
      csSourceSetHashError(cs, p, SQLITE_IOERR_CHUNK_SOURCE,
                           "chunk source I/O error for", &aMissing[i], 0);
      rc = SQLITE_IOERR_CHUNK_SOURCE;
      goto prefetch_done;
    }
    rc = chunkStoreVerifyChunk(&aMissing[i], &apData[i], &anData[i], 0);
    if( rc!=SQLITE_OK ){
      csSourceSetHashError(cs, p, rc, "chunk source returned corrupt bytes for",
                           &aMissing[i], 0);
      goto prefetch_done;
    }
  }

  if( !csSourceGraphLockHeld(cs, p) ){
    rc = csSourcePersistMany(cs, p, aMissing, apData, anData, nMissing);
  }
  if( rc!=SQLITE_OK ) goto prefetch_done;
  for(i=0; i<nMissing; i++){
    if( !apData[i] ) continue;
    rc = csSourceCachePut(p, &aMissing[i], apData[i], anData[i]);
    if( rc!=SQLITE_OK ) goto prefetch_done;
  }

prefetch_done:
  if( apData ){
    for(i=0; i<nMissing; i++) sqlite3_free(apData[i]);
  }
  sqlite3_free(anData);
  sqlite3_free(apData);
  sqlite3_free(aMissing);
  sqlite3_free(aPresent);
  return rc;
}

void chunkStoreSourceClose(ChunkStore *cs){
  DoltliteChunkSourceState *p = cs->pChunkSource;
  if( !p ) return;
  cs->pChunkSource = 0;
#if DOLTLITE_ENABLE_REMOTES
  csOriginRemoteClose(p);
#endif
  if( p->writerOpen ) chunkStoreClose(&p->writer);
  while( p->pLruTail ) csSourceCacheRemove(p, p->pLruTail);
  csSourceClearError(p);
  sqlite3_free(p);
}

static int csHashListAdd(
  ProllyHashSet *pSeen, ProllyHash **paList, int *pn, int *pnAlloc,
  const ProllyHash *pHash
){
  int rc = SQLITE_OK;
  if( prollyHashIsEmpty(pHash) ) return SQLITE_OK;
  if( pSeen ){
    if( prollyHashSetContains(pSeen, pHash) ) return SQLITE_OK;
    rc = prollyHashSetAdd(pSeen, pHash);
    if( rc!=SQLITE_OK ) return rc;
  }
  if( *pn==*pnAlloc ){
    int nNew = *pnAlloc ? *pnAlloc*2 : 64;
    ProllyHash *aNew = sqlite3_realloc64(*paList,
                                         (sqlite3_uint64)nNew*sizeof(ProllyHash));
    if( !aNew ) return SQLITE_NOMEM;
    *paList = aNew;
    *pnAlloc = nNew;
  }
  (*paList)[(*pn)++] = *pHash;
  return SQLITE_OK;
}

static int csSourceHydrateNode(
  ChunkStore *cs, DoltliteChunkSourceState *p, ProllyHashSet *pSettled,
  const ProllyHash *pHash, int depth
){
  ProllyNode node;
  u8 *pData = 0;
  int nData = 0;
  int rc, i;

  if( prollyHashSetContains(pSettled, pHash) ) return SQLITE_OK;
  if( depth>=PROLLY_CURSOR_MAX_DEPTH ) return SQLITE_CORRUPT;
  rc = chunkStoreGet(cs, pHash, &pData, &nData);
  if( rc==SQLITE_OK ) rc = prollyNodeParse(&node, pData, nData);
  if( rc==SQLITE_OK && node.level==1 ){
    ProllyHash *aChild = sqlite3_malloc64(
        (sqlite3_uint64)node.nItems * sizeof(ProllyHash));
    if( !aChild ){
      rc = SQLITE_NOMEM;
    }else{
      for(i=0; i<(int)node.nItems; i++){
        prollyNodeChildHash(&node, i, &aChild[i]);
      }
      rc = chunkStoreSourcePrefetchMany(cs, aChild, (int)node.nItems);
      sqlite3_free(aChild);
    }
  }else if( rc==SQLITE_OK && node.level>1 ){
    for(i=0; i<(int)node.nItems && rc==SQLITE_OK; i++){
      ProllyHash child;
      prollyNodeChildHash(&node, i, &child);
      rc = csSourceHydrateNode(cs, p, pSettled, &child, depth+1);
    }
  }
  sqlite3_free(pData);
  if( rc==SQLITE_OK ) rc = prollyHashSetAdd(pSettled, pHash);
  return rc;
}

/* A lazy clone fetches what it reads, and nothing reads all of a commit's
** closure, so the closures of the commits already here are fetched when
** the origin is about to be removed. Commits are read with no source, so
** one that was never fetched stays unfetched. A chunk that cannot be
** fetched is left for the removal's own check to report. */
int chunkStoreSourceHydrateClosures(ChunkStore *cs, sqlite3 *db){
  const BranchRef *aBranch;
  const TagRef *aTag;
  const TrackingBranch *aTracking;
  ProllyHashSet seen;
  ProllyHash *aQueue = 0, *aClosure = 0;
  int nQueue = 0, nQueueAlloc = 0, nClosure = 0, nClosureAlloc = 0;
  int nBranch, nTag, nTracking, i, iHead = 0, rc;

  if( !csHasOrigin(cs) || chunkStoreSourceEnabled(cs) ) return SQLITE_OK;
  rc = prollyHashSetInit(&seen, 256);
  if( rc!=SQLITE_OK ) return rc;
  refsTableGetBranches(&cs->refs, &nBranch, &aBranch);
  refsTableGetTags(&cs->refs, &nTag, &aTag);
  refsTableGetTracking(&cs->refs, &nTracking, &aTracking);
  for(i=0; rc==SQLITE_OK && i<nBranch+nTag+nTracking; i++){
    const ProllyHash *pTip = i<nBranch ? &aBranch[i].commitHash
        : i<nBranch+nTag ? &aTag[i-nBranch].commitHash
        : &aTracking[i-nBranch-nTag].commitHash;
    rc = csHashListAdd(&seen, &aQueue, &nQueue, &nQueueAlloc, pTip);
  }
  while( rc==SQLITE_OK && iHead<nQueue ){
    DoltliteCommit commit;
    u8 *pData = 0;
    int nData = 0;
    ProllyHash h = aQueue[iHead++];
    rc = chunkStoreGet(cs, &h, &pData, &nData);
    if( rc==SQLITE_NOTFOUND ){
      rc = SQLITE_OK;
      continue;
    }
    if( rc!=SQLITE_OK ) break;
    memset(&commit, 0, sizeof(commit));
    if( doltliteCommitDeserialize(pData, nData, &commit)==SQLITE_OK ){
      for(i=0; rc==SQLITE_OK && i<commit.nParents; i++){
        rc = csHashListAdd(&seen, &aQueue, &nQueue, &nQueueAlloc,
                           &commit.aParents[i]);
      }
      if( rc==SQLITE_OK && commit.bClosure ){
        rc = csHashListAdd(0, &aClosure, &nClosure, &nClosureAlloc,
                           &commit.closure);
      }
      doltliteCommitClear(&commit);
    }
    sqlite3_free(pData);
  }
  sqlite3_free(chunkStoreSourceTakeError(cs, 0));
  prollyHashSetFree(&seen);
  sqlite3_free(aQueue);
  if( rc==SQLITE_OK && nClosure>0 ){
    rc = doltliteOriginSourceEnable(cs, db, 0);
    if( rc==SQLITE_OK ){
      DoltliteChunkSourceState *p = cs->pChunkSource;
      rc = prollyHashSetInit(&seen, 256);
      for(i=0; rc==SQLITE_OK && i<nClosure; i++){
        rc = csSourceHydrateNode(cs, p, &seen, &aClosure[i], 0);
        if( rc!=SQLITE_NOMEM ) rc = SQLITE_OK;
      }
      prollyHashSetFree(&seen);
      csSourceClearError(p);
      doltliteOriginSourceDisable(cs);
    }
  }
  sqlite3_free(aClosure);
  return rc;
}

void chunkStoreSourceCloseWriter(ChunkStore *cs){
  DoltliteChunkSourceState *p = cs->pChunkSource;
  if( !p || !p->writerOpen ) return;
  chunkStoreClose(&p->writer);
  p->writerOpen = 0;
}

static int csSourceEnsureAndRefresh(
  ChunkStore *cs,
  sqlite3 *db,
  DoltliteChunkSourceState **ppState,
  int *pChanged
){
  DoltliteChunkSourceState *p = cs->pChunkSource;
  int rc;
  if( !p ){
    p = (DoltliteChunkSourceState*)sqlite3_malloc(sizeof(*p));
    if( !p ) return SQLITE_NOMEM;
    memset(p, 0, sizeof(*p));
    p->db = db;
    rc = chunkStoreRefreshIfChanged(cs, pChanged);
    if( rc!=SQLITE_OK ){
      sqlite3_free(p);
      return rc;
    }
    cs->pChunkSource = p;
  }else{
    rc = chunkStoreRefreshIfChanged(cs, pChanged);
    if( rc!=SQLITE_OK ) return rc;
    p->db = db;
  }
  *ppState = p;
  return SQLITE_OK;
}

int chunkStoreSourceSet(
  ChunkStore *cs,
  sqlite3 *db,
  doltlite_chunk_source *pSource,
  int *pChanged
){
  DoltliteChunkSourceState *p = cs->pChunkSource;
  int changed = 0;
  int rc = SQLITE_OK;
  if( !pChanged ) pChanged = &changed;
  *pChanged = 0;
  if( pSource ){
    rc = csSourceEnsureAndRefresh(cs, db, &p, pChanged);
    if( rc!=SQLITE_OK ) return rc;
    p->pHostSource = pSource;
    return SQLITE_OK;
  }
  if( p ){
    p->pHostSource = 0;
  }
  rc = chunkStoreRefreshIfChanged(cs, pChanged);
  if( rc==SQLITE_OK && p && !p->originEnabled ){
    chunkStoreSourceClose(cs);
  }
  return rc;
}

int doltliteOriginSourceEnable(
  ChunkStore *cs,
  sqlite3 *db,
  int *pChanged
){
  DoltliteChunkSourceState *p = 0;
  int changed = 0;
  int rc;
  if( !pChanged ) pChanged = &changed;
  *pChanged = 0;
  rc = csSourceEnsureAndRefresh(cs, db, &p, pChanged);
  if( rc!=SQLITE_OK ) return rc;
  p->originSource.iVersion = 1;
  p->originSource.pCtx = cs;
  p->originSource.xGet = csOriginGet;
  p->originSource.xGetMany = csOriginGetMany;
  p->originEnabled = 1;
  return SQLITE_OK;
}

void doltliteOriginSourceDisable(ChunkStore *cs){
  DoltliteChunkSourceState *p = cs ? cs->pChunkSource : 0;
  if( !p ) return;
  p->originEnabled = 0;
  memset(&p->originSource, 0, sizeof(p->originSource));
#if DOLTLITE_ENABLE_REMOTES
  csOriginRemoteClose(p);
#endif
  if( !p->pHostSource ) chunkStoreSourceClose(cs);
}

int chunkStoreSourceEnabled(ChunkStore *cs){
  return cs->pChunkSource && csSourceActive(cs->pChunkSource)!=0;
}

static void csSourceDropHost(ChunkStore *cs){
  DoltliteChunkSourceState *p = cs->pChunkSource;
  if( !p ) return;
  p->pHostSource = 0;
  if( !p->originEnabled ) chunkStoreSourceClose(cs);
}

static void csSourceSetApiError(sqlite3 *db, ChunkStore *cs, int rc){
  char *zErr = chunkStoreSourceTakeError(cs, 0);
  if( zErr ){
    sqlite3ErrorWithMsg(db, rc, "%s", zErr);
    sqlite3_free(zErr);
  }else{
    sqlite3ErrorWithMsg(db, rc, "%s", sqlite3ErrStr(rc));
  }
}

SQLITE_API int SQLITE_APICALL doltlite_set_chunk_source(
  sqlite3 *db,
  const char *zDbName,
  doltlite_chunk_source *pSource
){
  Btree *pBtree;
  ChunkStore *cs;
  char *zSourceErr = 0;
  int installed = 0;
  int storeChanged = 0;
  int rc = SQLITE_OK;
#ifdef SQLITE_ENABLE_API_ARMOR
  if( !sqlite3SafetyCheckOk(db) ) return SQLITE_MISUSE_BKPT;
#endif
  sqlite3_mutex_enter(db->mutex);
  pBtree = sqlite3DbNameToBtree(db, zDbName);
  if( !pBtree || !sqlite3BtreeIsDoltliteFormat(pBtree) ){
    rc = SQLITE_NOTFOUND;
    sqlite3ErrorWithMsg(db, rc, "database is not a DoltLite database");
  }else if( !db->autoCommit || pBtree->inTrans!=TRANS_NONE
         || pBtree->inTransaction!=TRANS_NONE ){
    rc = SQLITE_BUSY;
    sqlite3ErrorWithMsg(db, rc,
                        "cannot change chunk source during a transaction");
  }else if( pSource && (pSource->iVersion!=1
                      || !pSource->xGet || !pSource->xGetMany) ){
    rc = SQLITE_MISUSE;
    sqlite3ErrorWithMsg(db, rc, "invalid DoltLite chunk source version 1");
  }else{
    sqlite3BtreeEnter(pBtree);
    cs = doltliteBtreeChunkStore(pBtree);
    rc = chunkStoreSourceSet(cs, db, pSource, &storeChanged);
    if( storeChanged && !pBtree->isDetached ){
      pBtree->iLoadedWorkingStateVersion =
          pBtree->pBt->iWorkingStateVersion - 1;
    }
    if( rc==SQLITE_OK && cs->pChunkSource
     && csSourceActive(cs->pChunkSource) ){
      installed = pSource!=0;
      rc = doltliteBtreeHydrateDeferred(pBtree);
    }
    if( rc!=SQLITE_OK && installed ){
      zSourceErr = chunkStoreSourceTakeError(cs, 0);
      csSourceDropHost(cs);
    }
    sqlite3BtreeLeave(pBtree);
    if( rc==SQLITE_OK && cs->pChunkSource
     && csSourceActive(cs->pChunkSource)
     && pBtree==sqlite3DbNameToBtree(db, 0)
     && pBtree->bDeferredRegister ){
      rc = doltliteRegister(db);
      if( rc!=SQLITE_OK ){
        sqlite3BtreeEnter(pBtree);
        zSourceErr = chunkStoreSourceTakeError(cs, 0);
        if( installed ) csSourceDropHost(cs);
        sqlite3BtreeLeave(pBtree);
      }
    }
    if( rc==SQLITE_OK ) sqlite3Error(db, SQLITE_OK);
    else if( zSourceErr ) sqlite3ErrorWithMsg(db, rc, "%s", zSourceErr);
    else csSourceSetApiError(db, cs, rc);
  }
  sqlite3_free(zSourceErr);
  rc = sqlite3ApiExit(db, rc);
  sqlite3_mutex_leave(db->mutex);
  return rc;
}

/* Remotes are local configuration: the installed refs replace the graph's
** refs but keep any remote the blob does not name. */
static int csInstallRefsKeepingRemotes(
  ChunkStore *cs,
  const u8 *pRefs,
  int nRefs
){
  char **azKeep = 0;
  int nKeep = cs->refs.nRemotes;
  int bAdded = 0;
  int rc = SQLITE_OK;
  int i;
  if( nKeep>0 ){
    azKeep = (char**)sqlite3_malloc64(sizeof(char*) * 2 * (u64)nKeep);
    if( !azKeep ) return SQLITE_NOMEM;
    memset(azKeep, 0, sizeof(char*) * 2 * (size_t)nKeep);
    for(i=0; rc==SQLITE_OK && i<nKeep; i++){
      azKeep[i*2] = sqlite3_mprintf("%s", cs->refs.aRemotes[i].zName);
      azKeep[i*2+1] = sqlite3_mprintf("%s", cs->refs.aRemotes[i].zUrl);
      if( !azKeep[i*2] || !azKeep[i*2+1] ) rc = SQLITE_NOMEM;
    }
  }
  if( rc==SQLITE_OK ) rc = chunkStoreInstallRefsBlob(cs, pRefs, nRefs);
  for(i=0; rc==SQLITE_OK && i<nKeep; i++){
    if( chunkStoreFindRemote(cs, azKeep[i*2], 0)==SQLITE_OK ) continue;
    rc = chunkStoreAddRemote(cs, azKeep[i*2], azKeep[i*2+1]);
    bAdded = 1;
  }
  if( rc==SQLITE_OK && bAdded ) rc = chunkStoreSerializeRefs(cs);
  for(i=0; i<nKeep*2 && azKeep; i++) sqlite3_free(azKeep[i]);
  sqlite3_free(azKeep);
  return rc;
}

SQLITE_API int SQLITE_APICALL doltlite_init_lazy(
  sqlite3 *db,
  const void *pRefs,
  int nRefs
){
  Btree *pBtree;
  ChunkStore *cs = 0;
  char *zOldErr;
  char *zPreparedBranch = 0;
  int locked = 0;
  int rc = SQLITE_OK;
#ifdef SQLITE_ENABLE_API_ARMOR
  if( !sqlite3SafetyCheckOk(db) ) return SQLITE_MISUSE_BKPT;
#endif
  sqlite3_mutex_enter(db->mutex);
  pBtree = sqlite3DbNameToBtree(db, 0);
  if( !pBtree || !sqlite3BtreeIsDoltliteFormat(pBtree) ){
    rc = SQLITE_NOTFOUND;
    sqlite3ErrorWithMsg(db, rc, "main is not a DoltLite database");
  }else if( pBtree->isDetached ){
    rc = SQLITE_READONLY;
    sqlite3ErrorWithMsg(db, rc,
                        "cannot install DoltLite refs in a detached session");
  }else if( !pRefs || nRefs<=0 ){
    rc = SQLITE_MISUSE;
    sqlite3ErrorWithMsg(db, rc, "invalid DoltLite refs blob");
  }else if( !db->autoCommit || pBtree->inTrans!=TRANS_NONE
         || pBtree->inTransaction!=TRANS_NONE ){
    rc = SQLITE_BUSY;
    sqlite3ErrorWithMsg(db, rc,
                        "cannot install DoltLite refs during a transaction");
  }else{
    sqlite3BtreeEnter(pBtree);
    cs = doltliteBtreeChunkStore(pBtree);
    zOldErr = chunkStoreSourceTakeError(cs, 0);
    sqlite3_free(zOldErr);
    rc = chunkStoreLockAndRefresh(cs);
    if( rc==SQLITE_OK ){
      locked = 1;
      rc = chunkStoreForceRefresh(cs);
    }
    if( rc==SQLITE_OK ){
      rc = csInstallRefsKeepingRemotes(cs, (const u8*)pRefs, nRefs);
    }
    if( rc==SQLITE_OK ){
      rc = chunkStoreCommit(cs);
      if( rc==SQLITE_OK ){
        pBtree->bDeferredOpen = 1;
        db->mDoltlitePending |= DOLTLITE_PEND_DEFERRED_WORK;
      }
    }
    if( rc!=SQLITE_OK ) chunkStoreRollback(cs);
    if( locked ) chunkStoreUnlock(cs);
    if( rc==SQLITE_OK ){
      rc = doltliteBtreePrepareBackupBranch(
          pBtree, cs, &zPreparedBranch, 0);
    }
    if( rc==SQLITE_OK && zPreparedBranch ){
      doltliteBtreeInstallBackupBranch(pBtree, zPreparedBranch);
      zPreparedBranch = 0;
    }
    if( rc==SQLITE_OK && cs->pChunkSource
     && csSourceActive(cs->pChunkSource) ){
      rc = doltliteBtreeHydrateDeferred(pBtree);
    }
    sqlite3BtreeLeave(pBtree);
    if( rc==SQLITE_OK && cs->pChunkSource
     && csSourceActive(cs->pChunkSource)
     && pBtree->bDeferredRegister ){
      rc = doltliteRegister(db);
    }
    if( rc==SQLITE_OK ) sqlite3Error(db, SQLITE_OK);
    else csSourceSetApiError(db, cs, rc);
  }
  sqlite3_free(zPreparedBranch);
  rc = sqlite3ApiExit(db, rc);
  sqlite3_mutex_leave(db->mutex);
  return rc;
}

#else

static int csSourceSetDisabledError(ChunkStore *cs, const ProllyHash *pHash){
  int rc = csSourceEnsureState(cs);
  if( rc!=SQLITE_OK ) return rc;
  rc = csSourceSetHashError(
      cs, cs->pChunkSource, SQLITE_IOERR_CHUNK_SOURCE,
      "DoltLite chunk source support is disabled for", pHash, 0);
  return rc==SQLITE_OK ? SQLITE_IOERR_CHUNK_SOURCE : rc;
}

int chunkStoreSourceHas(ChunkStore *cs, const ProllyHash *pHash, int *pHas){
  UNUSED_PARAMETER(cs);
  UNUSED_PARAMETER(pHash);
  *pHas = 0;
  return SQLITE_OK;
}

int chunkStoreSourceGet(ChunkStore *cs, const ProllyHash *pHash,
                        u8 **ppData, int *pnData){
  *ppData = 0;
  *pnData = 0;
  if( !csHasOrigin(cs) ) return csNoteMissingChunk(cs, pHash);
  if( chunkStoreOriginSourceEnabled(cs) ){
    return csSourceSetDisabledError(cs, pHash);
  }
  return csSourceSetModeError(cs, pHash);
}

int chunkStoreSourceHydrateClosures(ChunkStore *cs, sqlite3 *db){
  UNUSED_PARAMETER(cs);
  UNUSED_PARAMETER(db);
  return SQLITE_OK;
}

int chunkStoreSourcePrefetchMany(ChunkStore *cs, const ProllyHash *aHash,
                                 int nHash){
  int i;
  int rc;
  if( nHash<0 ) return SQLITE_MISUSE;
  if( nHash==0 || !chunkStoreOriginSourceEnabled(cs) ) return SQLITE_OK;
  for(i=0; i<nHash; i++){
    int has = 0;
    rc = chunkStoreHas(cs, &aHash[i], &has);
    if( rc!=SQLITE_OK ) return rc;
    if( !has ) break;
  }
  if( i==nHash ) return SQLITE_OK;
  return csSourceSetDisabledError(cs, &aHash[i]);
}

int chunkStoreSourceSet(ChunkStore *cs, sqlite3 *db,
                        doltlite_chunk_source *pSource, int *pChanged){
  DoltliteChunkSourceState *p = cs->pChunkSource;
  UNUSED_PARAMETER(db);
  if( pChanged ) *pChanged = 0;
  if( !pSource && (!p || !p->originEnabled) ){
    chunkStoreSourceClose(cs);
  }
  return pSource ? SQLITE_NOTFOUND : SQLITE_OK;
}

int doltliteOriginSourceEnable(ChunkStore *cs, sqlite3 *db, int *pChanged){
  DoltliteChunkSourceState *p;
  int rc;
  UNUSED_PARAMETER(db);
  if( pChanged ) *pChanged = 0;
  rc = csSourceEnsureState(cs);
  if( rc!=SQLITE_OK ) return rc;
  p = cs->pChunkSource;
  p->originEnabled = 1;
  return SQLITE_OK;
}

void doltliteOriginSourceDisable(ChunkStore *cs){
  DoltliteChunkSourceState *p = cs ? cs->pChunkSource : 0;
  if( !p ) return;
  p->originEnabled = 0;
  chunkStoreSourceClose(cs);
}

int chunkStoreSourceEnabled(ChunkStore *cs){
  return chunkStoreOriginSourceEnabled(cs);
}

void chunkStoreSourceClose(ChunkStore *cs){
  DoltliteChunkSourceState *p = cs->pChunkSource;
  if( !p ) return;
  cs->pChunkSource = 0;
  sqlite3_free(p->zErr);
  sqlite3_free(p);
}
void chunkStoreSourceCloseWriter(ChunkStore *cs){
  UNUSED_PARAMETER(cs);
}

SQLITE_API int SQLITE_APICALL doltlite_set_chunk_source(
  sqlite3 *db,
  const char *zDbName,
  doltlite_chunk_source *pSource
){
  int rc;
#ifdef SQLITE_ENABLE_API_ARMOR
  if( !sqlite3SafetyCheckOk(db) ) return SQLITE_MISUSE_BKPT;
#endif
  UNUSED_PARAMETER(zDbName);
  sqlite3_mutex_enter(db->mutex);
  rc = pSource ? SQLITE_NOTFOUND : SQLITE_OK;
  if( rc==SQLITE_OK ) sqlite3Error(db, SQLITE_OK);
  else sqlite3ErrorWithMsg(db, rc, "DoltLite chunk source support is disabled");
  rc = sqlite3ApiExit(db, rc);
  sqlite3_mutex_leave(db->mutex);
  return rc;
}

SQLITE_API int SQLITE_APICALL doltlite_init_lazy(
  sqlite3 *db,
  const void *pRefs,
  int nRefs
){
  int rc = SQLITE_NOTFOUND;
#ifdef SQLITE_ENABLE_API_ARMOR
  if( !sqlite3SafetyCheckOk(db) ) return SQLITE_MISUSE_BKPT;
#endif
  UNUSED_PARAMETER(pRefs);
  UNUSED_PARAMETER(nRefs);
  sqlite3_mutex_enter(db->mutex);
  sqlite3ErrorWithMsg(db, rc, "DoltLite chunk source support is disabled");
  rc = sqlite3ApiExit(db, rc);
  sqlite3_mutex_leave(db->mutex);
  return rc;
}

#endif

char *chunkStoreTakeMissingChunkError(ChunkStore *cs){
  char zHex[PROLLY_HASH_SIZE*2 + 1];
  if( !cs->bMissingChunk ) return 0;
  cs->bMissingChunk = 0;
  doltliteHashToHex(&cs->missingChunk, zHex);
  return sqlite3_mprintf(
      "no chunk source is available for missing chunk %s", zHex);
}

/* A miss explains only a failure that is otherwise a bare corruption or
** not-found code; every call forgets the recorded misses. */
char *doltliteTakeMissingChunkError(sqlite3 *db, int rc){
  char *zErr = 0;
  int i;
  for(i=0; i<db->nDb; i++){
    ChunkStore *cs = doltliteBtreeChunkStore(db->aDb[i].pBt);
    if( !cs || !cs->bMissingChunk ) continue;
    if( !zErr && ((rc & 0xff)==SQLITE_CORRUPT || rc==SQLITE_NOTFOUND) ){
      zErr = chunkStoreTakeMissingChunkError(cs);
    }
    cs->bMissingChunk = 0;
  }
  db->mDoltlitePending &= (u8)~DOLTLITE_PEND_MISSING_CHUNK_ERR;
  return zErr;
}

int doltliteChunkSourceActive(sqlite3 *db){
  int i;
  for(i=0; i<db->nDb; i++){
    ChunkStore *cs = doltliteBtreeChunkStore(db->aDb[i].pBt);
    if( cs && chunkStoreSourceEnabled(cs) ) return 1;
  }
  return 0;
}
#endif
