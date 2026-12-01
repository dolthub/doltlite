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


int csFileLock(sqlite3_vfs *pVfs, const char *path, int openFlags,
               CsFileLock *ppFile, char **pzName);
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
int csTailHasRecord(ChunkStore *cs, i64 physSize, int *pHas);
int csTailHasRecordAt(ChunkStore *cs, i64 iOff, i64 physSize, int *pHas);
int csTailHasSealedRoot(ChunkStore *cs, i64 iFrom, i64 physSize,
                        int sectorSize, int *pHas);
int csTailIsZero(ChunkStore *cs, i64 iFrom, i64 iEnd, int *pZero);
#define CS_NOLOCK_READ_RETRIES 5
int csContentFileSize(ChunkStore *cs, i64 *pSize);
void csAdoptPeerCloseMarker(ChunkStore *cs);
int csScrubFailedRoot(ChunkStore *cs);
int csVerifyStoredHits(ChunkStore *cs);
void csFillChunkHdr(u8 *p, const ProllyHash *pHash, u32 size);
void csSerializeManifest(const ChunkStore *cs, u8 *aBuf);
int csManifestHashStateOffsetless(const u8 *aBuf);
int csValidateWalRootManifest(const ChunkStore *cs, const u8 *aBuf,
                              i64 iRootOffset);
int csReadDiskRefsHash(ChunkStore *cs, ProllyHash *pOut);
void csCaptureDamageFinger(ChunkStore *cs);
int csDamageFingerDiffers(ChunkStore *cs);
int csStoreHasAnyBranchTipOrAncestor(ChunkStore *pSrc,
                                     const ProllyHash *pSrcRefsHash,
                                     ChunkStore *pCand,
                                     const BranchRef *aBr, int nBr, int *pHas);

#endif /* CHUNK_STORE_INT_H */
