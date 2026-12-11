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
int csOsLockExclusive(sqlite3_file *pFile, int maxRetries);
int csReadLock(ChunkStore *cs, CsReadLock *pLock);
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
#define CS_NOLOCK_READ_RETRIES 5
int csContentFileSize(ChunkStore *cs, i64 *pSize);
void csAdoptPeerCloseMarker(ChunkStore *cs);
int csScrubFailedRoot(ChunkStore *cs);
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
#define CS_EOF_READAHEAD_MAX (32*1024)
void csIndexReplaceFlatEntries(ChunkIndex *idx, ChunkIndexEntry *aNew, int nNew);
int csEofWinRead(sqlite3_file *pFile, void *pBuf, i64 nByte, i64 iOff);
void csEofWinInvalidate(sqlite3_file *pFile);
#if SQLITE_OS_UNIX && !defined(SQLITE_WASI) && !defined(__EMSCRIPTEN__)
u8 *csEofWinAllocBuf(int nNeed, int *pnCap);
void csEofWinInstall(sqlite3_file *pFile, i64 iOff, u8 *pData, int nLen, int nCap);
#endif
int csTailCacheLookupOffset(const ChunkStore *cs,
                            const DoltliteFileIdent *pIdent,
                            i64 *piTailOff, i64 *piTailEnd);
int csTailCacheAdopt(ChunkStore *cs, const DoltliteFileIdent *pIdent,
                     i64 iTailOff, const u8 *aTail,
                     const WalState *pStamp, int *pbAdopted);
void csTailCachePublish(const ChunkStore *cs, const DoltliteFileIdent *pIdent,
                        i64 iTailOff, const u8 *aTail);

#endif /* CHUNK_STORE_INT_H */
