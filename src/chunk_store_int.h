#ifndef CHUNK_STORE_INT_H
#define CHUNK_STORE_INT_H

#include "chunk_store.h"
#include "prolly_hash.h"
#include "prolly_encoding.h"

#include <string.h>
#include <stdio.h>
#include <stdlib.h>
#include <limits.h>

typedef struct CsFileLockState *CsFileLock;
struct CsFileLockState {
  sqlite3_file *pFile;
  sqlite3_file *pGuard;
  char *zGuard;
  char *zPath;
  sqlite3_vfs *pVfs;
  int readOnly;
#if SQLITE_OS_UNIX
  int bHaveCachedMode;
  unsigned int cachedMode;
  unsigned int cachedUid;
  unsigned int cachedGid;
  sqlite3_uint64 guardIno;
  int bHaveGuardIno;
#endif
};
typedef struct CsReadLock CsReadLock;
struct CsReadLock {
  sqlite3_file *pFile;
  char *zName;
};
# define CS_FILE_LOCK_INIT 0
# define CS_GRAPH_LOCK(cs) ((cs)->pGraphLockFile)

#define CS_RECENT_FAST_PATH_MAX 16384
#define CS_WRITEBUF_RETAIN_MAX (64*1024)
#define CS_PENDING_DRAIN_LIMIT (64*1024*1024)
#define CS_DENSE_WRITE_MAX (64*1024*1024)

/* Custom/WASM OPFS VFSes cap xWrite at 64 KiB (max SQLite page size / sabIO).
** Only use >64 KiB writes when the underlying native Unix handle opts in.
** Use FileControlHint so SQLITE_TEST DO_OS_MALLOC_TEST does not inject a
** swallowed OOM into this non-allocating capability query. */
static SQLITE_INLINE int csMaxWriteSlice(sqlite3_file *pFile){
#if defined(SQLITE_WASM) || defined(__EMSCRIPTEN__) || defined(SQLITE_WASI)
  (void)pFile;
  return 65536;
#else
  if( pFile ){
    DoltliteLargeWriteProbe probe;
    probe.pFile = pFile;
    probe.bAllowed = 0;
    sqlite3OsFileControlHint(pFile, SQLITE_FCNTL_DOLTLITE_LARGE_WRITE, &probe);
    if( probe.bAllowed ) return CS_DENSE_WRITE_MAX;
  }
  return 65536;
#endif
}


int csFileLock(sqlite3_vfs *pVfs, const char *path, int openFlags,
               CsFileLock *ppFile, char **pzName);
int csFileLockWithBusy(sqlite3_vfs *pVfs, const char *path, int openFlags,
                       int (*xBusy)(void*), void *pBusyArg,
                       CsFileLock *ppFile, char **pzName);
int csOsLockExclusive(sqlite3_file *pFile, int maxRetries);
int csAcquirePublishLock(ChunkStore *cs, int (*xBusy)(void*), void *pBusyArg);
int csReadLock(ChunkStore *cs, CsReadLock *pLock);
i64 csPendingDrainLimit(void);
void csNotePendingDrain(void);
#if defined(SQLITE_WASM) || defined(__EMSCRIPTEN__)
int csWasmReplaceLockedFile(ChunkStore *cs, const char *zTmp, int *pRetainTmp, int *pReplaced);
int csWasmReplacementPending(ChunkStore *cs, int *pPending);
int csWasmRecoverReplacement(ChunkStore *cs);
int csDiskManifestMatches(ChunkStore *cs, int *pMatches);
#endif
i64 csMinExpectedFileSize(const ChunkStore *cs);
int csReadUnlock(ChunkStore *cs, CsReadLock *pLock);
int csReclaimTail(ChunkStore *cs);
int csRollbackFailedAppend(ChunkStore *cs, i64 origFileSize,
                           sqlite3_file **ppRetired);
int csFileLockPromote(sqlite3_file *pFile);
int csFileLockOutput(sqlite3_file *pFile);
void csFileUnlock(CsFileLock pFile, char **pzName);
int csLockSidecarDelete(sqlite3_vfs *pVfs, const char *zPath);
int csLockSidecarExists(sqlite3_vfs *pVfs, const char *zPath, int *pExists);
const char *csLastPathSep(const char *zPath);
int csParentDirLen(const char *zPath, const char *zSep);
int csReloadFromDiskPreservingLocalRefs(ChunkStore *cs);
int csRestoreOrMergeLocalRefs(ChunkStore *cs, SavedRefsState *pSaved,
                              const ProllyHash *pSavedRefsHash,
                              const ProllyHash *pBaseRefsHash);
int csFileSizeByName(sqlite3_vfs *pVfs, const char *zPath, i64 *pSize);
int csDiskStateMatchesMemory(ChunkStore *cs);
int csOpenFile(sqlite3_vfs *pVfs, const char *zPath, sqlite3_file **ppFile,
               int flags, int *pOutFlags);
int csOpenWithOptions(ChunkStore *cs, sqlite3_vfs *pVfs,
                      const char *zFilename, int flags, int noReadLock);
int csSyncFile(ChunkStore *cs);
int csClampedSectorSize(sqlite3_file *pFile);
i64 csAlignUpSector(i64 off, int sectorSize);
int csTailHasRecord(ChunkStore *cs, i64 physSize, int *pHas);
int csTailHasRecordAt(ChunkStore *cs, i64 iOff, i64 physSize, int *pHas);
int csWalkWalTail(ChunkStore *cs, i64 iFrom, i64 iEnd, int sectorSize,
                  int bValidateManifest, int bStopAtFirstRoot,
                  int *pHasRoot, i64 *pLastRootEnd);
int csTailHasSealedRoot(ChunkStore *cs, i64 iFrom, i64 physSize,
                        int sectorSize, int *pHas);
int csTruncateUnsealedTail(ChunkStore *cs, i64 iLogicalEnd, i64 iPhysSize,
                           int bNeedLock);
int csTailIsZero(ChunkStore *cs, i64 iFrom, i64 iEnd, int *pZero);
#define CS_DAMAGE_TORN      0
#define CS_DAMAGE_MIDSTREAM 1
#define CS_DAMAGE_RESUME    2
int csWalClassifyDamage(ChunkStore *cs, i64 damageAbs, i64 iEnd,
                        int *pAction, i64 *pResumeAbs);
#define CS_NOLOCK_READ_RETRIES 5
int csContentFileSize(ChunkStore *cs, i64 *pSize);
void csAdoptPeerCloseMarker(ChunkStore *cs);
int csScrubFailedRoot(ChunkStore *cs);
int csScrubFailedRootWithBusy(ChunkStore *cs, int (*xBusy)(void*), void *pBusyArg);
int csReadSlicedFile(sqlite3_file *pFile, void *pBuf, i64 nByte, i64 iOff);
int csReadChunk(ChunkStore *cs, const ChunkIndexEntry *e,
                const ProllyHash *pHash, u8 **ppData, int *pnData);
int csVerifyStoredHits(ChunkStore *cs);
void csFillChunkHdr(u8 *p, const ProllyHash *pHash, u32 size);
int csWritePendingChunkData(ChunkStore *cs, sqlite3_file *pFile,
                            i64 *pWriteOff, int bForcePerChunk,
                            void (*xBeforeWrite)(void*), void *pBeforeCtx,
                            int *pbWrote);
void csResetPendingWriteBuf(ChunkStore *cs);
void csSerializeManifest(const ChunkStore *cs, u8 *aBuf);
int csManifestHashStateOffsetless(const u8 *aBuf);
int csValidateWalRootManifest(const ChunkStore *cs, const u8 *aBuf,
                              i64 iRootOffset);
int csWalRootRecordValid(const ChunkStore *cs, const u8 *aRoot, i64 iRootOff,
                         int bAllowOffsetless, int bValidateManifest);
void csWalFormatRootRecord(const ChunkStore *cs, u8 *aRoot, i64 iRootOff,
                           i64 iDurableTo, i64 iBatchStart, i64 iNextOff);
int csVerifyWalTailPrefixEx(const ChunkStore *cs, const ProllyHash *pRefsHash,
                            int bStrictHeader, int bValidateRoot);
int csLoadRefsViewByHash(ChunkStore *cs, const ProllyHash *pHash,
                         ChunkStore *pView);
void csFreeTagEntry(TagRef *t);
void csFreeRemoteEntry(RemoteRef *r);
void csFreeTrackingEntry(TrackingBranch *t);
static SQLITE_INLINE void csFreeRefArrays(ChunkStore *cs){
  csFreeBranches(cs);
  csFreeTags(cs);
  csFreeRemotes(cs);
  csFreeTracking(cs);
  csFreeSequences(cs);
}
int csReadDiskRefsHash(ChunkStore *cs, ProllyHash *pOut);
void csCaptureDamageFinger(ChunkStore *cs);
int csDamageFingerDiffers(ChunkStore *cs);
int csStoreHasAnyBranchTipOrAncestor(ChunkStore *pSrc,
                                     const ProllyHash *pSrcRefsHash,
                                     ChunkStore *pCand,
                                     const BranchRef *aBr, int nBr, int *pHas);
int csTailCacheLookupOffset(const ChunkStore *cs,
                            const DoltliteFileIdent *pIdent,
                            i64 *piTailOff, i64 *piTailEnd);
int csTailCacheAdopt(ChunkStore *cs, const DoltliteFileIdent *pIdent,
                     i64 iTailOff, const u8 *aTail,
                     const WalState *pStamp, int *pbAdopted);
void csTailCachePublish(const ChunkStore *cs, const DoltliteFileIdent *pIdent,
                        i64 iTailOff, const u8 *aTail);

#define CS_FILE_SEG_SIZE (1024*1024)
#define CS_FILE_SEG_RETAIN_MAX (2*1024*1024)
#define CS_FILE_SEG_POOL_MAX_COUNT 4
#define CS_FILE_SEG_POOL_MAX_BYTES (4*1024*1024)

/* Pooled already-faulted file staging segments live at the high end of
** st->aMemSeg[st->nMemSegAlloc - nPool .. st->nMemSegAlloc - 1], with NULLs
** filling [st->nMemSeg .. st->nMemSegAlloc - nPool - 1]. Readers only inspect
** [0 .. st->nMemSeg - 1], so the pool requires no ChunkStaging layout change. */
static SQLITE_INLINE int csStagingHeapLimitActive(void){
  return sqlite3_hard_heap_limit64(-1) > 0
      || sqlite3_soft_heap_limit64(-1) > 0;
}

static SQLITE_INLINE int csFileSegPoolCount(const ChunkStaging *st){
  int n = 0;
  int k = st->nMemSegAlloc - 1;
  while( k >= st->nMemSeg && st->aMemSeg[k] != 0 ){
    n++;
    k--;
  }
  return n;
}

static SQLITE_INLINE void csFileSegPoolDrain(ChunkStaging *st){
  int k;
  if( !st->aMemSeg ) return;
  k = st->nMemSegAlloc - 1;
  while( k >= st->nMemSeg && st->aMemSeg[k] != 0 ){
    csMemSegRelease(st->aMemSeg[k]);
    st->aMemSeg[k] = 0;
    k--;
  }
}

static SQLITE_INLINE ChunkMemSeg *csFileSegPoolPop(ChunkStaging *st, i64 nNeed){
  int nPool, idx;
  ChunkMemSeg *pSeg;
  if( nNeed != CS_FILE_SEG_SIZE || !st->aMemSeg ) return 0;
  nPool = csFileSegPoolCount(st);
  if( nPool == 0 ) return 0;
  idx = st->nMemSegAlloc - nPool;
  pSeg = st->aMemSeg[idx];
  st->aMemSeg[idx] = 0;
  return pSeg;
}

static SQLITE_INLINE int csFileSegPoolPush(
  ChunkStaging *st, ChunkMemSeg *pSeg, int *pnPool, i64 *pnPoolBytes
){
  sqlite3_uint64 sz;
  int idx;
  if( !pSeg || pSeg->nRef != 1 || !pSeg->a ) return 0;
  if( *pnPool >= CS_FILE_SEG_POOL_MAX_COUNT ) return 0;
  if( *pnPoolBytes + CS_FILE_SEG_SIZE > CS_FILE_SEG_POOL_MAX_BYTES ) return 0;
  sz = sqlite3_msize(pSeg->a);
  if( sz < (sqlite3_uint64)CS_FILE_SEG_SIZE
   || sz > (sqlite3_uint64)CS_FILE_SEG_SIZE + 4096 ){
    return 0;
  }
  idx = st->nMemSegAlloc - 1 - *pnPool;
  if( idx < st->nMemSeg ) return 0;
  assert( st->aMemSeg[idx] == 0 );
  pSeg->iBase = 0;
  pSeg->n = CS_FILE_SEG_SIZE;
  st->aMemSeg[idx] = pSeg;
  (*pnPool)++;
  *pnPoolBytes += CS_FILE_SEG_SIZE;
  return 1;
}

static SQLITE_INLINE void csFileSegPoolReset(ChunkStaging *st, int bAllowPool){
  int i;
  int nOld = st->nMemSeg;
  if( !bAllowPool ){
    for(i=0; i<nOld; i++){
      csMemSegRelease(st->aMemSeg[i]);
      st->aMemSeg[i] = 0;
    }
    st->nMemSeg = 0;
    csFileSegPoolDrain(st);
  }else if( nOld > 0 ){
    int nPool = st->aMemSeg ? csFileSegPoolCount(st) : 0;
    i64 nPoolBytes = (i64)nPool * CS_FILE_SEG_SIZE;
    st->nMemSeg = 0;
    for(i=nOld-1; i>=0; i--){
      ChunkMemSeg *pSeg = st->aMemSeg[i];
      st->aMemSeg[i] = 0;
      if( !csFileSegPoolPush(st, pSeg, &nPool, &nPoolBytes) ){
        csMemSegRelease(pSeg);
      }
    }
  }
}

static SQLITE_INLINE int csMemReserveSegSlotWithPool(ChunkStaging *st){
  int nPool = st->aMemSeg ? csFileSegPoolCount(st) : 0;
  if( st->nMemSeg + nPool >= st->nMemSegAlloc ){
    int oldAlloc = st->nMemSegAlloc;
    int nNew;
    ChunkMemSeg **aNew;
    if( nPool > 0 ){
      csFileSegPoolDrain(st);
      return SQLITE_OK;
    }
    nNew = oldAlloc ? oldAlloc * 2 : 16;
    aNew = sqlite3_realloc64(st->aMemSeg, (sqlite3_uint64)nNew * sizeof(*aNew));
    if( !aNew ) return SQLITE_NOMEM;
    memset(aNew + st->nMemSeg, 0,
           (size_t)(nNew - st->nMemSeg) * sizeof(*aNew));
    st->aMemSeg = aNew;
    st->nMemSegAlloc = nNew;
  }
  return SQLITE_OK;
}

static SQLITE_INLINE int csFileSegTakeOrAlloc(
  ChunkStaging *st, i64 nCap, ChunkMemSeg **ppSealed, u8 **ppNew
){
  ChunkMemSeg *pSealed = csFileSegPoolPop(st, nCap);
  u8 *pNew;
  if( pSealed ){
    assert( st->nMemSeg < st->nMemSegAlloc && st->aMemSeg[st->nMemSeg]==0 );
    *ppSealed = pSealed;
    *ppNew = pSealed->a;
    return SQLITE_OK;
  }
  if( csMemReserveSegSlotWithPool(st)!=SQLITE_OK ) return SQLITE_NOMEM;
  pSealed = (ChunkMemSeg *)sqlite3_malloc(sizeof(*pSealed));
  if( !pSealed ) return SQLITE_NOMEM;
  pNew = (u8 *)sqlite3_malloc64((sqlite3_uint64)nCap);
  if( !pNew ){ sqlite3_free(pSealed); return SQLITE_NOMEM; }
  *ppSealed = pSealed;
  *ppNew = pNew;
  return SQLITE_OK;
}

#endif /* CHUNK_STORE_INT_H */
