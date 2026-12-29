#ifdef DOLTLITE_PROLLY

#include "chunk_store_int.h"
#include "prolly_hash.h"
#include <string.h>
#include <stdio.h>
#include <stdlib.h>
#if SQLITE_OS_UNIX && !defined(__EMSCRIPTEN__)
# include <sys/resource.h>
# include <errno.h>
#endif

void doltliteTestPause(const char *zEnv);
#ifdef SQLITE_TEST
#ifdef _WIN32
#include <process.h>
#else
#include <unistd.h>
#endif
#endif

static int csFileHasMovedNoFault(ChunkStore *cs){
  int bMoved = 0;
  if( cs->file.pFile==0 ) return 0;
  sqlite3OsFileControlHint(cs->file.pFile, SQLITE_FCNTL_HAS_MOVED, &bMoved);
  return bMoved;
}

static int csFileStateNoFault(ChunkStore *cs, i64 *pPhysSize){
  DoltliteFileState st;
  *pPhysSize = -1;
  if( cs->file.pFile==0 ) return 0;
  memset(&st, 0, sizeof(st));
  st.iFileSize = -1;
  st.bFastFstat = !cs->movedReadOnly;
  if( sqlite3OsDoltliteFileState(cs->file.pFile, &st)==SQLITE_OK ){
    if( !st.bMoved && st.iFileSize>=0 ) *pPhysSize = st.iFileSize;
    return st.bMoved;
  }
  return csFileHasMovedNoFault(cs);
}

static int csCrashWriteInjectionActive(void){
#ifdef SQLITE_TEST
  const char *zEnv = getenv("DOLTLITE_CRASH_WRITE");
  return zEnv && atoi(zEnv)>0;
#else
  return 0;
#endif
}

#ifdef SQLITE_TEST
static int csCrashWriteTarget = -2;
static int csCrashWriteCount = 0;

static void csCrashCheckWrite(void *pUnused){
  (void)pUnused;
  if( csCrashWriteTarget>0 && ++csCrashWriteCount>=csCrashWriteTarget ){
    _exit(99);
  }
}
#endif

#if defined(SQLITE_TEST) || defined(DOLTLITE_MECH_REPRO)
static int csReloadInjectionActive(void){
  const char *zEnv = getenv("DOLTLITE_RELOAD_INJECT");
  return zEnv && atoi(zEnv)>0;
}
#endif
int csRollbackFailedAppend(
  ChunkStore *cs, i64 origFileSize, sqlite3_file **ppRetired
){
  sqlite3_int64 sizeNow = -1;
  int rc = SQLITE_OK;
  sqlite3_file *pReopened = 0;

  if( !cs->file.pFile ) return SQLITE_IOERR;

  rc = sqlite3OsTruncate(cs->file.pFile, origFileSize);
  if( rc==SQLITE_OK ){
    rc = sqlite3OsFileSize(cs->file.pFile, &sizeNow);
  }
  if( rc==SQLITE_OK && sizeNow==origFileSize ){
    (void)csSyncFile(cs);
    return SQLITE_OK;
  }

  if( !cs->file.zFilename ){
    return rc==SQLITE_OK ? SQLITE_IOERR_TRUNCATE : rc;
  }
  rc = csOpenFile(cs->file.pVfs, cs->file.zFilename, &pReopened,
                  SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_MAIN_DB, 0);
  if( rc!=SQLITE_OK ) return rc;
  *ppRetired = cs->file.pFile;
  cs->file.pFile = pReopened;

  rc = sqlite3OsTruncate(cs->file.pFile, origFileSize);
  if( rc==SQLITE_OK ){
    rc = sqlite3OsFileSize(cs->file.pFile, &sizeNow);
  }
  if( rc==SQLITE_OK && sizeNow==origFileSize ){
    (void)csSyncFile(cs);
    return SQLITE_OK;
  }
  return rc==SQLITE_OK ? SQLITE_IOERR_TRUNCATE : rc;
}

/* Writing past the process's file-size limit raises SIGXFSZ, which kills a
** process that has not arranged otherwise before any error is returned. */
static int csZeroFillWithinLimit(i64 iEnd){
#if SQLITE_OS_UNIX && !defined(__EMSCRIPTEN__)
  struct rlimit lim;
  if( getrlimit(RLIMIT_FSIZE, &lim)==0 && lim.rlim_cur!=RLIM_INFINITY
   && (u64)lim.rlim_cur<(u64)iEnd ){
    return 0;
  }
#else
  (void)iEnd;
#endif
  return 1;
}

/* The file cannot grow that far, as opposed to the device failing. A quota
** or file-size limit reaches here as a write error, not SQLITE_FULL. */
static int csZeroFillHitLimit(ChunkStore *cs, int rc){
  if( rc==SQLITE_FULL ) return 1;
#if SQLITE_OS_UNIX && !defined(__EMSCRIPTEN__)
  if( (rc&0xff)==SQLITE_IOERR ){
    int e = sqlite3OsGetLastError(cs->file.pVfs);
    return e==EFBIG || e==EDQUOT;
  }
#else
  (void)cs;
#endif
  return 0;
}

/* Caller holds the commit lock. A record past the failed append's end is
** a peer's: it adopted the root, and zeroing it would damage that commit.
** The file may extend past that end with nothing but the zero tail. */
static int csScrubFailedRootLocked(ChunkStore *cs){
  u8 aZero[1 + CHUNK_MANIFEST_SIZE];
  i64 sz = -1;
  int bPeer = 0;
  int rc = sqlite3OsFileSize(cs->file.pFile, &sz);
  if( rc!=SQLITE_OK ) return rc;
  if( sz<cs->iFailedTailEnd ){
    bPeer = 1;
  }else if( sz>cs->iFailedTailEnd ){
    rc = csTailHasRecordAt(cs, cs->iFailedTailEnd, sz, &bPeer);
    if( rc!=SQLITE_OK ) return rc;
  }
  if( bPeer ){
    cs->iFailedRootOff = 0;
    cs->iFailedTailEnd = 0;
    return SQLITE_OK;
  }
  memset(aZero, 0, sizeof(aZero));
  rc = sqlite3OsWrite(cs->file.pFile, aZero, sizeof(aZero), cs->iFailedRootOff);
  if( rc!=SQLITE_OK ) return rc;
  (void)csSyncFile(cs);
  cs->iFailedRootOff = 0;
  return SQLITE_OK;
}

/* Only on the handle that wrote it: a reopen by path may be another file. */
int csScrubFailedRootWithBusy(
  ChunkStore *cs, int (*xBusy)(void*), void *pBusyArg
){
  CsFileLock pLock = 0;
  char *zLock = 0;
  int rc;
  if( !cs->iFailedRootOff ) return SQLITE_OK;
  if( !cs->file.pFile ){
    cs->iFailedRootOff = 0;
    cs->iFailedTailEnd = 0;
    return SQLITE_OK;
  }
  if( cs->lockDepth<=0 ){
    rc = csFileLockWithBusy(cs->file.pVfs, cs->file.zFilename, 0,
                            xBusy, pBusyArg, &pLock, &zLock);
    if( rc!=SQLITE_OK ) return rc;
  }
  rc = csScrubFailedRootLocked(cs);
  if( pLock ) csFileUnlock(pLock, &zLock);
  return rc;
}

int csScrubFailedRoot(ChunkStore *cs){
  return csScrubFailedRootWithBusy(cs, cs->xDefaultBusy, cs->pDefaultBusyArg);
}

static int csRestoreCommittedRefsStateInner(ChunkStore *cs){
  csRestoreCommittedRefsHash(cs);
  if( prollyHashIsEmpty(&cs->refs.committedRefsHash) ){
    csFreeRefArrays(cs);
    return csEnsureDefaultBranch(cs);
  }
  {
    int rc = chunkStoreReloadRefs(cs);
    if( rc!=SQLITE_OK ){
      /* Discard refs without allocating; rollback drops staged chunks. */
      csFreeRefArrays(cs);
      cs->bRefsStale = 1;
      return rc;
    }
    cs->bRefsStale = 0;
    return SQLITE_OK;
  }
}

static int csRestoreCommittedRefsState(ChunkStore *cs){
  int rc;
  chunkStoreClearWorkingSetReplacing(cs);
  cs->bPublishDeferred = 0;
  rc = csRestoreCommittedRefsStateInner(cs);
  chunkStoreReadoptWorkingSetBasis(cs);
  return rc;
}

#define CS_RECENT_FAST_PATH_CAP 131072

static int csRecentFastPathMax(const ChunkStore *cs){
  int nBase = cs->index.lazy.active ? cs->index.lazy.nEntries : cs->index.nIndex;
  int nLim = nBase / 2;
  if( nLim < CS_RECENT_FAST_PATH_MAX ) nLim = CS_RECENT_FAST_PATH_MAX;
  if( nLim > CS_RECENT_FAST_PATH_CAP ) nLim = CS_RECENT_FAST_PATH_CAP;
  return nLim;
}

static int csCommitToMemory(ChunkStore *cs){
  if( cs->staging.nPending > 0 ){
    int useRecent = cs->index.nIndex > 0
                 && cs->staging.nPending <= 32
                 && (i64)cs->staging.nRecent + (i64)cs->staging.nPending
                      <= csRecentFastPathMax(cs);
    int rc;
    if( useRecent ){
      rc = csGrowRecent(cs, cs->staging.nPending);
      if( rc!=SQLITE_OK ) return rc;
      memcpy(cs->staging.aRecent + cs->staging.nRecent, cs->staging.aPending,
             (size_t)cs->staging.nPending * sizeof(ChunkIndexEntry));
      memset(cs->staging.aRecentZeroTail + cs->staging.nRecent, 0,
             (size_t)cs->staging.nPending * sizeof(i64));
      cs->staging.nRecent += cs->staging.nPending;
      csRecentHTSync(cs);
      if( !cs->index.aBloom && cs->index.pBloomFor ){
        cs->index.pBloomFor = 0;
        cs->index.nBloomFor = 0;
      }
    }else{
      ChunkIndexEntry *aMem = 0;
      int nMem = 0;
      if( cs->staging.nRecent > 0 ){
        i64 nMerge = (i64)cs->staging.nRecent + (i64)cs->staging.nPending;
        ChunkIndexEntry *aMerge;
        ChunkStore mergeView;
        if( nMerge > (i64)(0x7fffffff / sizeof(ChunkIndexEntry)) ){
          return SQLITE_TOOBIG;
        }
        aMerge = (ChunkIndexEntry*)sqlite3_malloc64(
          (sqlite3_uint64)nMerge * sizeof(ChunkIndexEntry)
        );
        if( !aMerge ) return SQLITE_NOMEM;
        memcpy(aMerge, cs->staging.aRecent,
               (size_t)cs->staging.nRecent * sizeof(ChunkIndexEntry));
        memcpy(aMerge + cs->staging.nRecent, cs->staging.aPending,
               (size_t)cs->staging.nPending * sizeof(ChunkIndexEntry));
        mergeView = *cs;
        mergeView.staging.aPending = aMerge;
        mergeView.staging.nPending = (int)nMerge;
        rc = csMergeIndex(&mergeView, &aMem, &nMem);
        sqlite3_free(aMerge);
      }else{
        rc = csMergeIndex(cs, &aMem, &nMem);
      }
      if( rc!=SQLITE_OK ) return rc;
      chunkIndexReplaceEntries(&cs->index, aMem, nMem);
      cs->staging.nRecent = 0;
      csRecentHTClear(cs);
    }
    cs->staging.nPending = 0;
    csPendHTReset(cs);
    cs->staging.nCommittedWriteBuf = cs->staging.nWriteBuf;
    sqlite3BeginBenignMalloc();
    (void)csMemSeal(cs);
    sqlite3EndBenignMalloc();
  }
  csMarkRefsCommitted(cs);
  chunkStoreClearWorkingSetReplacing(cs);
  cs->bPublishDeferred = 0;
  return SQLITE_OK;
}

static int csCommitResolveAppendPoint(
  ChunkStore *cs,
  int (*xBusy)(void*),
  void *pBusyArg,
  int hadFile,
  int lockHeld,
  CsFileLock *pLockFd,
  char **pzLockName,
  i64 *pFileSize,
  i64 *pOrigFileSize,
  i64 *pDurableTo,
  i64 *pBatchStart,
  i64 *pPendingStart,
  int *pSectorSize
){
  int rc = SQLITE_OK;
  i64 fileSize = 0;
  int sectorSize = 1;

  if( cs->file.pFile == 0 ){
    int openFlags = SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE
                  | SQLITE_OPEN_MAIN_DB;
    rc = csOpenFile(cs->file.pVfs, cs->file.zFilename, &cs->file.pFile, openFlags, 0);
    if( rc != SQLITE_OK ){
      return (rc==SQLITE_NOMEM || rc==SQLITE_IOERR_NOMEM) ? rc : SQLITE_CANTOPEN;
    }
    if( sqlite3OsDoltliteHasMultipleLinks(cs->file.pFile) ){
      sqlite3OsCloseFree(cs->file.pFile);
      cs->file.pFile = 0;
      cs->readOnly = 1;
      return SQLITE_READONLY;
    }
    /* No journal sidecar syncs this directory for us; without it a new
    ** database can vanish after power loss despite acknowledged commits. */
    sqlite3OsDoltliteRequestDirSync(cs->file.pFile);
  }

  if( !lockHeld ){
    rc = csFileLockWithBusy(cs->file.pVfs, cs->file.zFilename, 0,
                            xBusy, pBusyArg, pLockFd, pzLockName);
    if( rc!=SQLITE_OK ) return rc;
  }

  if( lockHeld && hadFile ){
    fileSize = cs->file.iFileSize;
  }else{
    rc = cs->file.pFile->pMethods->xFileSize(cs->file.pFile, &fileSize);
    if( rc != SQLITE_OK ) return rc;
    if( hadFile && cs->wal.iWalOffset>0 && fileSize>cs->file.iFileSize
     && fileSize!=cs->iFailedTailEnd ){
      int bRecord = 0;
      rc = csTailHasRecord(cs, fileSize, &bRecord);
      if( rc!=SQLITE_OK ) return rc;
      if( !bRecord ) fileSize = cs->file.iFileSize;
    }
  }

  if( hadFile && !lockHeld ){
    int bReload = 0;
    int bMoved = 0;
    int rc2 = sqlite3OsFileControl(cs->file.pFile, SQLITE_FCNTL_HAS_MOVED,
                                   &bMoved);
    if( rc2==SQLITE_OK && bMoved ){
      bReload = 1;
    }else if( fileSize < csMinExpectedFileSize(cs) ){
      bReload = 1;
    }
#if defined(SQLITE_WASM) || defined(__EMSCRIPTEN__)
    if( !bReload ){
      int bMatch = 1;
      rc = csDiskManifestMatches(cs, &bMatch);
      if( rc != SQLITE_OK ) return rc;
      if( !bMatch ) bReload = 1;
    }
#endif
    if( bReload ){
      rc = csReloadFromDiskPreservingLocalRefs(cs);
      if( rc != SQLITE_OK ) return rc;
      fileSize = cs->file.iFileSize;
    }
  }

  if( fileSize > cs->file.iFileSize && hadFile
   && fileSize!=cs->iFailedTailEnd ){
    rc = csReloadFromDiskPreservingLocalRefs(cs);
    if( rc != SQLITE_OK ) return rc;
    fileSize = cs->file.iFileSize;
  }
#if defined(SQLITE_TEST) || defined(DOLTLITE_MECH_REPRO)
  if( hadFile && cs->staging.nRecentUncommitted>0 && csReloadInjectionActive() ){
    static int csReloadInjected = 0;
    if( !csReloadInjected ){
      csReloadInjected = 1;
      rc = csReloadFromDiskPreservingLocalRefs(cs);
      if( rc != SQLITE_OK ) return rc;
      fileSize = cs->file.iFileSize;
    }
  }
#endif
  if( hadFile && cs->file.iFileSize > fileSize ){
    fileSize = cs->file.iFileSize;
  }

  /* Without powersafe overwrite, start each batch on a fresh sector. */
  if( (sqlite3OsDeviceCharacteristics(cs->file.pFile)
       & (SQLITE_IOCAP_POWERSAFE_OVERWRITE|SQLITE_IOCAP_ATOMIC))==0 ){
    sectorSize = csClampedSectorSize(cs->file.pFile);
  }
  *pFileSize = fileSize;
  *pOrigFileSize = fileSize;
  if( cs->staging.nRecentUncommitted > 0 && cs->staging.iUncommittedStart > 0
   && !cs->staging.pSpillFile ){
    *pDurableTo = cs->staging.iUncommittedStart;
    *pBatchStart = cs->staging.iUncommittedBatchStart > 0
                 ? cs->staging.iUncommittedBatchStart
                 : cs->staging.iUncommittedStart;
    *pPendingStart = fileSize;
  }else{
    *pDurableTo = fileSize > 0 ? fileSize : (i64)CHUNK_MANIFEST_SIZE;
    *pBatchStart = fileSize > 0 ? csAlignUpSector(*pDurableTo, sectorSize)
                                : *pDurableTo;
    if( cs->staging.pSpillFile ){
      if( *pBatchStart > LARGEST_INT64 - cs->staging.nSpillSize ){
        return SQLITE_TOOBIG;
      }
      *pPendingStart = *pBatchStart + cs->staging.nSpillSize;
    }else{
      *pPendingStart = *pBatchStart;
    }
  }
  *pSectorSize = sectorSize;
  return SQLITE_OK;
}

static int csCommitPlanPendingIndex(
  ChunkStore *cs,
  i64 pendingStart,
  i64 spillOffsetDelta,
  int crashWriteActive,
  ChunkIndexEntry *aSmallCommittedPending,
  int nSmallCommittedPending,
  ChunkIndexEntry **paCommittedPending,
  ChunkIndexEntry **paMergePending,
  ChunkIndexEntry **paMerged,
  int *pnMerged,
  int *pUseRecent
){
  ChunkStore mergeView;
  i64 filePos = pendingStart;
  i64 appendBytes = 0;
  int i;

  *paCommittedPending = 0;
  *paMergePending = 0;
  *paMerged = 0;
  *pnMerged = 0;
  *pUseRecent = 0;
  if( cs->staging.nPending <= 0 ) return SQLITE_OK;

  for( i = 0; i < cs->staging.nPending; i++ ){
    i64 recBytes = (i64)CS_WAL_CHUNK_HDR_SIZE
                 + (i64)cs->staging.aPending[i].size;
    if( appendBytes > LARGEST_INT64 - recBytes ) return SQLITE_TOOBIG;
    appendBytes += recBytes;
  }
  if( cs->wal.nWalData > LARGEST_INT64 - appendBytes
   || pendingStart > LARGEST_INT64 - appendBytes ){
    return SQLITE_TOOBIG;
  }

  if( cs->staging.nPending <= nSmallCommittedPending ){
    *paCommittedPending = aSmallCommittedPending;
  }else{
    *paCommittedPending = (ChunkIndexEntry*)sqlite3_malloc(
      cs->staging.nPending * (int)sizeof(ChunkIndexEntry)
    );
    if( !*paCommittedPending ) return SQLITE_NOMEM;
  }

  for( i = 0; i < cs->staging.nPending; i++ ){
    ChunkIndexEntry *pSrc = &cs->staging.aPending[i];
    (*paCommittedPending)[i] = *pSrc;
    (*paCommittedPending)[i].offset = filePos + CS_WAL_CHUNK_LEN_OFF;
    filePos += (i64)CS_WAL_CHUNK_HDR_SIZE + (i64)pSrc->size;
  }

  *pUseRecent = !crashWriteActive
             && (cs->staging.nPending <= 32
                 || (cs->index.lazy.active
                     && cs->index.lazy.nEntries > CS_RECENT_FAST_PATH_MAX))
             && (i64)cs->staging.nRecent + (i64)cs->staging.nPending
                  <= csRecentFastPathMax(cs);
  if( *pUseRecent ){
    return csGrowRecent(cs, cs->staging.nPending);
  }

  {
    int rc = csMaterializeIndex(cs);
    if( rc!=SQLITE_OK ) return rc;
  }

  if( cs->staging.nRecent > 0 ){
    i64 nMerge = (i64)cs->staging.nRecent + (i64)cs->staging.nPending;
    if( nMerge > (i64)(0x7fffffff / sizeof(ChunkIndexEntry)) ){
      return SQLITE_TOOBIG;
    }
    *paMergePending = (ChunkIndexEntry*)sqlite3_malloc64(
      (sqlite3_uint64)nMerge * sizeof(ChunkIndexEntry)
    );
    if( !*paMergePending ) return SQLITE_NOMEM;
    memcpy(*paMergePending, cs->staging.aRecent,
           (size_t)cs->staging.nRecent * sizeof(ChunkIndexEntry));
    if( spillOffsetDelta > 0 ){
      for( i = 0; i < cs->staging.nRecent; i++ ){
        (*paMergePending)[i].offset += spillOffsetDelta;
      }
    }
    memcpy(*paMergePending + cs->staging.nRecent, *paCommittedPending,
           (size_t)cs->staging.nPending * sizeof(ChunkIndexEntry));
    mergeView = *cs;
    mergeView.staging.aPending = *paMergePending;
    mergeView.staging.nPending = (int)nMerge;
  }else{
    mergeView = *cs;
    mergeView.staging.aPending = *paCommittedPending;
    mergeView.staging.nPending = cs->staging.nPending;
  }
  return csMergeIndex(&mergeView, paMerged, pnMerged);
}

static void csCommitPublishStaging(
  ChunkStore *cs,
  int useRecent,
  i64 spillOffsetDelta,
  ChunkIndexEntry *aCommittedPending,
  ChunkIndexEntry *aMerged,
  int nMerged
){
  int i;

  if( spillOffsetDelta > 0
   && (cs->staging.nPending == 0 || useRecent) ){
    for( i = 0; i < cs->staging.nRecent; i++ ){
      cs->staging.aRecent[i].offset += spillOffsetDelta;
    }
  }

  if( cs->staging.nPending > 0 ){
    if( useRecent ){
      memcpy(cs->staging.aRecent + cs->staging.nRecent, aCommittedPending,
             (size_t)cs->staging.nPending * sizeof(ChunkIndexEntry));
      memcpy(cs->staging.aRecentZeroTail + cs->staging.nRecent,
             cs->staging.aPendingZeroTail,
             (size_t)cs->staging.nPending * sizeof(i64));
      cs->staging.nRecent += cs->staging.nPending;
      csRecentHTSync(cs);
      sqlite3_free(aMerged);
    }else{
      chunkIndexReplaceEntries(&cs->index, aMerged, nMerged);
      cs->staging.nRecent = 0;
      if( cs->staging.aRecentZeroTail ){
        memset(cs->staging.aRecentZeroTail, 0,
               cs->staging.nRecentAlloc * sizeof(i64));
      }
      csRecentHTClear(cs);
    }
  }else{
    sqlite3_free(aMerged);
  }

  cs->staging.nRecentUncommitted = 0;
  cs->staging.iUncommittedStart = 0;
  cs->staging.iUncommittedBatchStart = 0;
  chunkStagingCloseSpill(&cs->staging);
  csResetPendingWriteBuf(cs);
  csMarkRefsCommitted(cs);
}

int csAcquirePublishLock(
  ChunkStore *cs,
  int (*xBusy)(void*),
  void *pBusyArg
){
  int rc, publicationRetries = 0, haveShared = 0, haveReserved = 0;

  rc = sqlite3OsFileControl(cs->file.pFile,
                            SQLITE_FCNTL_DOLTLITE_FAST_LOCK, cs->file.pFile);
  if( rc==SQLITE_OK ) return SQLITE_OK;
  if( rc!=SQLITE_BUSY && rc!=SQLITE_NOTFOUND ) return rc;

  do {
    if( !haveShared ){
      rc = sqlite3OsLock(cs->file.pFile, SQLITE_LOCK_SHARED);
      if( rc==SQLITE_OK ) haveShared = 1;
      else if( rc!=SQLITE_BUSY ) break;
    }
    if( haveShared && !haveReserved ){
      rc = sqlite3OsLock(cs->file.pFile, SQLITE_LOCK_RESERVED);
      if( rc==SQLITE_OK ) haveReserved = 1;
      else if( rc!=SQLITE_BUSY ) break;
    }
    if( haveReserved ){
      rc = sqlite3OsLock(cs->file.pFile, SQLITE_LOCK_EXCLUSIVE);
      if( rc!=SQLITE_BUSY ) break;
    }
    publicationRetries++;
    /* Drop to SHARED during short waits so readers can use the pre-commit
    ** snapshot. Keep PENDING on long waits to prevent writer starvation. */
    if( publicationRetries<=8 && haveReserved ) continue;
    if( publicationRetries<=40 ){
      if( haveReserved ){
        rc = sqlite3OsUnlock(cs->file.pFile, SQLITE_LOCK_SHARED);
        if( rc!=SQLITE_OK ) break;
        haveReserved = 0;
      }
      doltliteTestPause("DOLTLITE_PAUSE_DURING_PUBLISH");
      sqlite3OsSleep(chunkFileGetVfs(&cs->file), 1);
    }else if( publicationRetries<=140 ){
      sqlite3_sleep(1);
    }else if( !xBusy || !xBusy(pBusyArg) ){
      rc = SQLITE_BUSY;
      break;
    }
    rc = SQLITE_BUSY;
  }while( rc==SQLITE_BUSY );

  if( rc!=SQLITE_OK ) sqlite3OsUnlock(cs->file.pFile, SQLITE_LOCK_NONE);
  return rc;
}

static int csCommitExtendZeroTail(
  ChunkStore *cs, i64 iStart, i64 iZeroEnd, i64 *pPhysSizeOut
){
#if CS_ZERO_TAIL_ENABLED
  static u8 aZeroTail[CS_ZERO_TAIL_BYTES];
#else
  static u8 aZeroTail[64];
#endif
  int maxSlice = csMaxWriteSlice(cs->file.pFile);
  i64 maxZero = MIN((i64)sizeof(aZeroTail), (i64)maxSlice);
  i64 iZero = iStart;
  int rc = SQLITE_OK;
  while( iZero<iZeroEnd && rc==SQLITE_OK ){
    int n = (int)MIN(iZeroEnd-iZero, maxZero);
    rc = sqlite3OsWrite(cs->file.pFile, aZeroTail, n, iZero);
    iZero += n;
  }
  if( csZeroFillHitLimit(cs, rc) ){
    cs->bTailFull = 1;
    rc = sqlite3OsTruncate(cs->file.pFile, iStart);
    if( rc==SQLITE_OK && pPhysSizeOut ) *pPhysSizeOut = iStart;
  }else if( rc==SQLITE_OK && pPhysSizeOut ){
    *pPhysSizeOut = iZero;
  }
  return rc;
}

static int csCommitPrepareTail(
  ChunkStore *cs, i64 fileSize, i64 pendingStart, int sectorSize,
  int crashWriteActive, i64 knownPhysSize,
  i64 *pPhysSizeOut, i64 *pZeroTailEndOut
){
  i64 physFileSize = 0;
  int rc = SQLITE_OK;

  if( pPhysSizeOut ) *pPhysSizeOut = -1;
  if( pZeroTailEndOut ) *pZeroTailEndOut = 0;
  if( knownPhysSize>=0 ){
    physFileSize = knownPhysSize;
  }else if( (rc = sqlite3OsFileSize(cs->file.pFile, &physFileSize))!=SQLITE_OK ){
    return rc;
  }
  if( physFileSize>fileSize ){
    /* Past the logical end is either a zero tail or the remains of a
    ** failed append. Among live writers those remains start at the
    ** logical end; a tail this handle has not seen before may hold
    ** anything a crash left, so it is read in full before it is kept. */
    int bRecord = 1;
    if( sectorSize==1 && !crashWriteActive && !cs->isBuffer
     && fileSize==cs->file.iFileSize ){
      if( cs->bTailTrusted ){
        if( cs->lockDepth>0 && cs->bTailVerifiedUnderLock
         && physFileSize==cs->iTailVerifiedSize ){
          bRecord = 0;
        }else{
          rc = csTailHasRecord(cs, physFileSize, &bRecord);
        }
      }else{
        int bZero = 0;
        rc = csTailIsZero(cs, fileSize, physFileSize, &bZero);
        bRecord = !bZero;
      }
      if( rc!=SQLITE_OK ) return rc;
    }
    if( bRecord ){
      rc = csTruncateUnsealedTail(cs, fileSize, physFileSize, 0);
      if( rc!=SQLITE_OK ) return rc;
      cs->iFailedTailEnd = 0;
      physFileSize = fileSize;
    }
  }
  if( !cs->isBuffer ) cs->bTailTrusted = 1;
  if( CS_ZERO_TAIL_ENABLED
   && sectorSize==1 && !crashWriteActive && !cs->isBuffer && !cs->noSync
   && !cs->bTailFull && fileSize>0 ){
    i64 nNeed = 1 + CHUNK_MANIFEST_SIZE;
    int i;
    for( i = 0; i < cs->staging.nPending; i++ ){
      nNeed += (i64)CS_WAL_CHUNK_HDR_SIZE + (i64)cs->staging.aPending[i].size;
    }
    if( nNeed>CS_ZERO_TAIL_MAX_COMMIT ){
      cs->nTailStreak = 0;
    }else if( physFileSize<pendingStart+nNeed ){
      if( cs->nTailStreak==0 ){
        cs->nTailStreak = 1;
      }else{
        i64 nTailBytes = nNeed>CS_ZERO_TAIL_SMALL_COMMIT
                       ? (i64)CS_ZERO_TAIL_MEDIUM_BYTES
                       : (i64)CS_ZERO_TAIL_BYTES;
        i64 iWriteEnd = pendingStart<=LARGEST_INT64-nNeed
                      ? pendingStart + nNeed : 0;
        i64 iZeroEnd = (iWriteEnd>0 && iWriteEnd<=LARGEST_INT64-nTailBytes)
                     ? iWriteEnd + nTailBytes : 0;
        if( iZeroEnd>0 && (iZeroEnd & ~(i64)4095) >= iWriteEnd + 512*1024 ){
          iZeroEnd &= ~(i64)4095;
        }
        if( iZeroEnd<=0 || !csZeroFillWithinLimit(iZeroEnd) ){
          cs->bTailFull = 1;
        }else if( pZeroTailEndOut ){
          *pZeroTailEndOut = iZeroEnd;
        }
      }
    }else if( cs->nTailStreak==0 ){
      /* Keep streak alive on in-place tail commits so exhaustion refills. */
      cs->nTailStreak = 1;
    }
  }
  if( pPhysSizeOut ) *pPhysSizeOut = physFileSize;
  return SQLITE_OK;
}

/* Coalesce dense pending chunks and the trailing root record into pWriteBuf
** so a small commit reaches disk in a single pwrite instead of two. */
static int csCommitWriteCoalesced(
  ChunkStore *cs,
  i64 pendingStart,
  i64 durableTo,
  i64 batchStart,
  int sectorSize,
  i64 *pWriteOff,
  i64 *pRootOff,
  i64 *pContentEnd,
  int *pbWrote
){
  const int nRoot = 1 + CHUNK_MANIFEST_SIZE;
  i64 totalBytes = 0;
  i64 rootOff;
  i64 rootEnd;
  i64 nextOff;
  i64 remaining;
  i64 writeOff;
  const u8 *pSrc;
  int i;
  int rc = SQLITE_OK;

  *pbWrote = 0;
  for(i=0; i<cs->staging.nPending; i++){
    ChunkIndexEntry *pe = &cs->staging.aPending[i];
    i64 recBytes = (i64)CS_WAL_CHUNK_HDR_SIZE + (i64)pe->size;
    if( totalBytes > LARGEST_INT64 - recBytes ) return SQLITE_TOOBIG;
    if( cs->staging.aPendingZeroTail[i]!=0
     || pe->offset != totalBytes + CS_WAL_CHUNK_LEN_OFF ){
      return SQLITE_OK;
    }
    totalBytes += recBytes;
  }
  if( totalBytes!=cs->staging.nWriteBuf ) return SQLITE_OK;
  if( totalBytes > LARGEST_INT64 - nRoot
   || pendingStart > LARGEST_INT64 - (totalBytes + nRoot) ){
    return SQLITE_TOOBIG;
  }
  if( cs->staging.nWriteBufAlloc - cs->staging.nWriteBuf < nRoot ){
    int growRc;
    sqlite3BeginBenignMalloc();
    growRc = csGrowWriteBuf(cs, nRoot);
    sqlite3EndBenignMalloc();
    if( growRc!=SQLITE_OK ) return SQLITE_OK;
  }

  rootOff = pendingStart + totalBytes;
  rootEnd = rootOff + nRoot;
  nextOff = csAlignUpSector(rootEnd, sectorSize);
  csWalFormatRootRecord(cs, cs->staging.pWriteBuf + totalBytes,
                        rootOff, durableTo, batchStart, nextOff);

  remaining = totalBytes + nRoot;
  pSrc = cs->staging.pWriteBuf;
  writeOff = pendingStart;
  {
    int maxWrite = csMaxWriteSlice(cs->file.pFile);
    while( remaining > 0 ){
      int toWrite = remaining > maxWrite ? maxWrite : (int)remaining;
      if( writeOff + toWrite > rootOff ) *pRootOff = rootOff;
      rc = sqlite3OsWrite(cs->file.pFile, pSrc, toWrite, writeOff);
      writeOff += toWrite;
      *pWriteOff = writeOff;
      if( rc!=SQLITE_OK ) return rc;
      pSrc += toWrite;
      remaining -= toWrite;
    }
  }
  *pContentEnd = rootEnd;
  *pWriteOff = nextOff;
  *pbWrote = 1;
  return SQLITE_OK;
}

static int csCommitWritePayload(
  ChunkStore *cs, i64 fileSize, i64 durableTo, i64 batchStart,
  i64 pendingStart, int sectorSize, int crashWriteActive,
  i64 zeroTailEnd, i64 *pPhysTailEnd,
  i64 *pWriteOff, i64 *pRootOff, i64 *pContentEnd
){
  int rc = SQLITE_OK;

#ifdef SQLITE_TEST
  if( csCrashWriteTarget == -2 ){
    const char *zEnv = getenv("DOLTLITE_CRASH_WRITE");
    csCrashWriteTarget = zEnv ? atoi(zEnv) : -1;
  }
  if( csCrashWriteTarget > 0 ) csCrashWriteCount = 0;
#define CRASH_CHECK_WRITE() csCrashCheckWrite(0)
#else
#define CRASH_CHECK_WRITE() ((void)0)
#endif

  if( fileSize == 0 ){
    u8 manifest[CHUNK_MANIFEST_SIZE];
    cs->wal.iWalOffset = CHUNK_MANIFEST_SIZE;
    csSerializeManifest(cs, manifest);
    csManifestSeal(manifest, 0);
    CRASH_CHECK_WRITE();
    *pWriteOff = CHUNK_MANIFEST_SIZE;
    rc = sqlite3OsWrite(cs->file.pFile, manifest, CHUNK_MANIFEST_SIZE, 0);
    if( rc != SQLITE_OK ) goto write_done;
  }

  if( cs->staging.pSpillFile && cs->staging.nSpillSize > 0 ){
    u8 *pCopyBuf = (u8*)sqlite3_malloc(65536);
    i64 spillOff = 0;
    if( !pCopyBuf ){
      rc = SQLITE_NOMEM;
      goto write_done;
    }
    *pWriteOff = batchStart;
    while( spillOff < cs->staging.nSpillSize ){
      int n = (cs->staging.nSpillSize - spillOff) > 65536
            ? 65536 : (int)(cs->staging.nSpillSize - spillOff);
      rc = sqlite3OsRead(cs->staging.pSpillFile, pCopyBuf, n, spillOff);
      if( rc != SQLITE_OK ) break;
      CRASH_CHECK_WRITE();
      rc = sqlite3OsWrite(cs->file.pFile, pCopyBuf, n, *pWriteOff);
      if( rc != SQLITE_OK ) break;
      spillOff += n;
      *pWriteOff += n;
    }
    sqlite3_free(pCopyBuf);
    if( rc != SQLITE_OK ) goto write_done;
  }

  *pWriteOff = pendingStart;

  /* When there are no drained chunks requiring a pre-root sync and crash
  ** write injection is off, coalesce dense pending chunks with the root
  ** record into a single write. */
  {
    int bCoalesced = 0;
    if( !crashWriteActive && cs->staging.nPending > 0
     && !(cs->staging.nRecentUncommitted > 0 && !cs->staging.pSpillFile) ){
      rc = csCommitWriteCoalesced(cs, pendingStart, durableTo, batchStart,
                                  sectorSize, pWriteOff, pRootOff,
                                  pContentEnd, &bCoalesced);
      if( rc != SQLITE_OK ) goto write_done;
    }
    if( !bCoalesced ){
      /* Chunks before the root; recovery ignores them until a later valid root. */
      if( cs->staging.nPending > 0 ){
#ifdef SQLITE_TEST
        rc = csWritePendingChunkData(cs, cs->file.pFile, pWriteOff,
                                     crashWriteActive, csCrashCheckWrite, 0, 0);
#else
        rc = csWritePendingChunkData(cs, cs->file.pFile, pWriteOff,
                                     crashWriteActive, 0, 0, 0);
#endif
        if( rc != SQLITE_OK ) goto write_done;
      }

      /* Drains append without a sync; the root below claims them durable, so
      ** they must hit disk first (damage below durableTo poisons the store). */
      if( cs->staging.nRecentUncommitted > 0 && !cs->staging.pSpillFile ){
        CRASH_CHECK_WRITE();
        rc = csSyncFile(cs);
        if( rc != SQLITE_OK ) goto write_done;
      }

      {
        u8 rootRec[1 + CHUNK_MANIFEST_SIZE];
        i64 rootEnd = *pWriteOff + (i64)sizeof(rootRec);
        i64 nextOff = csAlignUpSector(rootEnd, sectorSize);
        csWalFormatRootRecord(cs, rootRec, *pWriteOff,
                              durableTo, batchStart, nextOff);
        CRASH_CHECK_WRITE();
        *pRootOff = *pWriteOff;
        rc = sqlite3OsWrite(cs->file.pFile, rootRec, sizeof(rootRec), *pWriteOff);
        *pContentEnd = rootEnd;
        *pWriteOff = nextOff;
        if( rc != SQLITE_OK ) goto write_done;
      }
    }
  }

  /* Append any planned zero tail strictly past the commit payload so the
  ** payload range is never written twice, then sync both in one fdatasync. */
  if( zeroTailEnd > *pWriteOff ){
    rc = csCommitExtendZeroTail(cs, *pWriteOff, zeroTailEnd, pPhysTailEnd);
    if( rc != SQLITE_OK ) goto write_done;
  }

  CRASH_CHECK_WRITE();
  rc = csSyncFile(cs);

write_done:
#undef CRASH_CHECK_WRITE
  return rc;
}

static int csCommitToFile(
  ChunkStore *cs, int (*xBusy)(void*), void *pBusyArg,
  int retryBusy, i64 knownPhysSize, int bCoalesceUnlock
){
  int rc, sectorSize = 1, nMerged = 0, useRecent = 0, publicationLocked = 0;
  i64 fileSize = 0, origFileSize = 0, rootOff = -1, writeOff = 0;
  i64 durableTo = 0, batchStart = 0, pendingStart = 0, contentEnd = 0;
  i64 physTailEnd = -1, zeroTailEnd = 0;
  CsFileLock lockFd = CS_FILE_LOCK_INIT;
  char *lockName = 0;
  int hadFile = (cs->file.pFile != 0);
  int lockHeld = cs->lockDepth>0 || cs->isBuffer;
  u32 startReloadGen = cs->reloadGen;
  ChunkIndexEntry *aCommittedPending = 0;
  ChunkIndexEntry aSmallCommittedPending[32];
  ChunkIndexEntry *aMergePending = 0;
  ChunkIndexEntry *aMerged = 0;
  int crashWriteActive = csCrashWriteInjectionActive();
  sqlite3_file *pPublicationFile = 0;
  sqlite3_file *pRetiredFile = 0;

  rc = csCommitResolveAppendPoint(
      cs, xBusy, pBusyArg, hadFile, lockHeld, &lockFd, &lockName,
      &fileSize, &origFileSize, &durableTo, &batchStart, &pendingStart,
      &sectorSize);
  if( rc!=SQLITE_OK ){
    /* Open-before-lock never held the commit lock; unlock is a no-op. */
    if( !lockHeld ) csFileUnlock(lockFd, &lockName);
    return rc;
  }
  if( !lockHeld || !hadFile || cs->reloadGen!=startReloadGen ){
    knownPhysSize = -1;
  }

  rc = csCheckWorkingSetReplace(cs);
  if( rc!=SQLITE_OK ) goto commit_done;
  rc = csVerifyStoredHits(cs);
  if( rc!=SQLITE_OK ) goto commit_done;

  rc = csCommitPlanPendingIndex(
      cs, pendingStart, cs->staging.pSpillFile ? batchStart : 0,
      crashWriteActive,
      aSmallCommittedPending,
      (int)(sizeof(aSmallCommittedPending)/sizeof(aSmallCommittedPending[0])),
      &aCommittedPending, &aMergePending, &aMerged, &nMerged, &useRecent);
  if( rc!=SQLITE_OK ) goto commit_done;

  if( !cs->isBuffer ){
    rc = csAcquirePublishLock(cs, xBusy, pBusyArg);
    if( rc!=SQLITE_OK ) goto commit_done;
    publicationLocked = 1;
    pPublicationFile = cs->file.pFile;
  }

  rc = csCommitPrepareTail(cs, fileSize, pendingStart, sectorSize,
                           crashWriteActive, knownPhysSize,
                           &physTailEnd, &zeroTailEnd);
  if( rc!=SQLITE_OK ) goto commit_done;

  rc = csCommitWritePayload(cs, fileSize, durableTo, batchStart, pendingStart,
                            sectorSize, crashWriteActive,
                            zeroTailEnd, &physTailEnd,
                            &writeOff, &rootOff, &contentEnd);
  if( rc != SQLITE_OK ) goto commit_done;

  /* iFileSize is NEXT_OFF; nWalData is physically present WAL. */
  cs->file.iFileSize = writeOff;
  cs->wal.nWalData = contentEnd - cs->wal.iWalOffset;
  cs->wal.cleanCloseMarker = 0;
  if( cs->lockDepth>0 && !cs->isBuffer && cs->bTailTrusted
   && sectorSize==1 && !crashWriteActive && physTailEnd>=0 ){
    cs->bTailVerifiedUnderLock = 1;
    cs->iTailVerifiedSize = physTailEnd > writeOff ? physTailEnd : writeOff;
  }else{
    cs->bTailVerifiedUnderLock = 0;
  }

  csCommitPublishStaging(cs, useRecent,
                         cs->staging.pSpillFile ? batchStart : 0,
                         aCommittedPending, aMerged, nMerged);
  chunkStoreNoteSelfPublishedWorkingSet(cs);
  chunkStoreClearWorkingSetReplacing(cs);
  cs->bPublishDeferred = 0;
  if( aCommittedPending!=aSmallCommittedPending ){
    sqlite3_free(aCommittedPending);
  }
  sqlite3_free(aMergePending);
  if( csWalCheckpointDue(cs) ){
    int wroteCheckpoint = 0;
    int checkpointRc;
    sqlite3BeginBenignMalloc();
    checkpointRc = csWriteWalCheckpoint(cs, sectorSize, &wroteCheckpoint);
    sqlite3EndBenignMalloc();
    if( checkpointRc!=SQLITE_OK ){
      sqlite3_log(SQLITE_NOTICE,
        "doltlite: unable to checkpoint chunk WAL after commit: %d",
        checkpointRc);
    }
  }
  if( publicationLocked ){
    if( bCoalesceUnlock && !cs->bDeferPublish && cs->lockDepth==1
     && cs->pGraphLockFile && cs->pGraphLockFile->pGuard ){
      cs->pDeferredPubUnlock = pPublicationFile;
    }else{
      sqlite3OsUnlock(pPublicationFile, SQLITE_LOCK_NONE);
    }
  }
  csFileUnlock(lockFd, &lockName);
  return SQLITE_OK;

commit_done:
  cs->bTailVerifiedUnderLock = 0;
  /* Still under the commit lock, so no peer has appended past the failed
  ** root. Zero it first so it is never adopted if the truncate fails;
  ** until it is zeroed, retry before the tail is read again. */
  if( cs->file.pFile && writeOff > origFileSize ){
    int zeroRc = SQLITE_OK;
    if( rootOff>0 ){
      u8 aZero[1 + CHUNK_MANIFEST_SIZE];
      memset(aZero, 0, sizeof(aZero));
      zeroRc = sqlite3OsWrite(cs->file.pFile, aZero, sizeof(aZero), rootOff);
    }
    if( csRollbackFailedAppend(cs, origFileSize, &pRetiredFile)!=SQLITE_OK
     && rootOff>0 ){
      cs->iFailedTailEnd = rootOff + 1 + CHUNK_MANIFEST_SIZE;
      if( zeroRc!=SQLITE_OK ){
        cs->iFailedRootOff = rootOff;
        if( cs->file.pFile ) (void)csScrubFailedRootLocked(cs);
      }
    }
  }
  if( publicationLocked ) sqlite3OsUnlock(pPublicationFile, SQLITE_LOCK_NONE);
  csCloseFile(pRetiredFile);
  csFileUnlock(lockFd, &lockName);
  if( !retryBusy || rc!=SQLITE_BUSY ) (void)csRestoreCommittedRefsState(cs);
  if( aCommittedPending!=aSmallCommittedPending ){
    sqlite3_free(aCommittedPending);
  }
  sqlite3_free(aMergePending);
  sqlite3_free(aMerged);
  return rc;
}

int chunkStoreWriteRefused(ChunkStore *cs){
  return cs->readOnly || cs->movedReadOnly
      || (cs->xWriteGate && cs->xWriteGate(cs->pWriteGateArg));
}

static int csDeferCommit(ChunkStore *cs){
  int rc = csCheckWorkingSetReplace(cs);
  if( rc!=SQLITE_OK ) return rc;
  chunkStoreNoteSelfPublishedWorkingSet(cs);
  chunkStoreClearWorkingSetReplacing(cs);
  cs->bPublishDeferred = 1;
  cs->deferredRefsHash = cs->refs.refsHash;
  return SQLITE_OK;
}

static int csCommitWithBusyHandler(
  ChunkStore *cs,
  int (*xBusy)(void*),
  void *pBusyArg,
  int retryBusy
){
  int rc;
  int bCoalesce = cs->bCoalesceUnlock;
  int acquiredLock = 0;
  int preserveRefs = 0;
  i64 knownPhysSize = -1;
  ProllyHash savedRefsHash;
  SavedRefsState savedRefs;

  cs->bCoalesceUnlock = 0;
  memset(&savedRefs, 0, sizeof(savedRefs));
  if( cs->notADatabase ) return SQLITE_NOTADB;
  if( cs->iFailedRootOff ){
    rc = csScrubFailedRootWithBusy(cs, xBusy, pBusyArg);
    if( rc!=SQLITE_OK ) return rc;
  }
  if( cs->corruptMidStream ) return SQLITE_CORRUPT;
  if( chunkStoreWriteRefused(cs) ) return SQLITE_READONLY;
  if( cs->bDeferPublish ) return csDeferCommit(cs);
  if( cs->isMemory ) return csCommitToMemory(cs);
  if( !cs->isBuffer && cs->lockDepth<=0 && cs->file.zFilename ){
    ProllyHash baseRefsHash;
    preserveRefs = prollyHashCompare(&cs->refs.refsHash,
                                     &cs->refs.committedRefsHash)!=0;
    if( preserveRefs ){
      savedRefsHash = cs->refs.refsHash;
      baseRefsHash = cs->refs.committedRefsHash;
      csDetachSavedRefsState(cs, &savedRefs);
      cs->pDetachedRefs = &savedRefs;
    }
    cs->bLockWaitOnBusy = 0;
    do {
      rc = chunkStoreLockAndRefresh(cs);
      cs->bLockWaitOnBusy = 1;
    }while( rc==SQLITE_BUSY && xBusy && xBusy(pBusyArg) );
    cs->bLockWaitOnBusy = 0;
    cs->pDetachedRefs = 0;
    if( rc==SQLITE_OK ){
      if( cs->bTailVerifiedUnderLock && !cs->movedReadOnly && cs->file.pFile ){
        knownPhysSize = cs->iTailVerifiedSize;
      }else if( csFileStateNoFault(cs, &knownPhysSize) ){
        chunkStoreUnlock(cs);
        rc = cs->movedReadOnly ? SQLITE_READONLY : SQLITE_BUSY_SNAPSHOT;
      }
    }
    if( rc!=SQLITE_OK ){
      if( preserveRefs ){
        csFreeRefsState(cs);
        csRestoreSavedRefsState(cs, &savedRefs);
        cs->refs.refsHash = savedRefsHash;
        cs->refs.committedRefsHash = baseRefsHash;
      }
      return rc;
    }
    if( preserveRefs ){
      rc = csRestoreOrMergeLocalRefs(cs, &savedRefs,
                                     &savedRefsHash, &baseRefsHash);
      if( rc!=SQLITE_OK ){
        chunkStoreUnlock(cs);
        return rc;
      }
    }
    acquiredLock = 1;
  }
  if( cs->corruptMidStream || cs->movedReadOnly
   || (!cs->isBuffer && !acquiredLock && csFileStateNoFault(cs, &knownPhysSize)) ){
    if( acquiredLock ) chunkStoreUnlock(cs);
    return cs->corruptMidStream ? SQLITE_CORRUPT : SQLITE_READONLY;
  }
  if( cs->file.pFile
   && cs->staging.nPending==0 && cs->staging.nRecentUncommitted==0
   && !cs->bRefsStale
   && prollyHashCompare(&cs->refs.refsHash,
                        &cs->refs.committedRefsHash)==0 ){
    cs->bPublishDeferred = 0;
    rc = SQLITE_OK;
  }else{
    rc = csCommitToFile(cs, xBusy, pBusyArg, retryBusy, knownPhysSize,
                        bCoalesce || acquiredLock || retryBusy);
  }
  if( acquiredLock ) chunkStoreUnlock(cs);
  return rc;
}

/* Every attempt, refused or not, ends the batch its stored hits belong to. */
int chunkStoreCommitWithBusyHandler(
  ChunkStore *cs,
  int (*xBusy)(void*),
  void *pBusyArg
){
  int rc = csCommitWithBusyHandler(cs, xBusy, pBusyArg, 0);
  if( !cs->bDeferPublish ) chunkStoreClearStoredHits(cs);
  return rc;
}

int chunkStoreCommitRetryable(
  ChunkStore *cs,
  int (*xBusy)(void*),
  void *pBusyArg
){
  int rc;
  PROLLY_ASSERT_STORE_GRAPH_LOCKED(cs);
  rc = csCommitWithBusyHandler(cs, xBusy, pBusyArg, 1);
  if( rc!=SQLITE_BUSY && !cs->bDeferPublish ) chunkStoreClearStoredHits(cs);
  return rc;
}

int chunkStoreCommit(ChunkStore *cs){
  int rc = chunkStoreCommitWithBusyHandler(cs, cs->xDefaultBusy,
                                           cs->pDefaultBusyArg);
  /* Settled either way: a failed commit restored the committed refs. */
  if( !cs->bDeferPublish ) csDropTxnSequences(cs);
  return rc;
}

void chunkStoreRollback(ChunkStore *cs){
  cs->bTailVerifiedUnderLock = 0;
  csDropTxnSequences(cs);
  chunkStoreClearStoredHits(cs);
  cs->staging.nPending = 0;
  csPendHTReset(cs);
  if( cs->isMemory ){

    cs->staging.nWriteBuf = cs->staging.nCommittedWriteBuf;
  }else{
    if( cs->staging.nRecentUncommitted > 0 ){
      int hadSpill = (cs->staging.pSpillFile != 0);
      PROLLY_ASSERT_STORE_GRAPH_LOCKED(cs);
      assert( cs->staging.nRecent >= cs->staging.nRecentUncommitted );
      cs->staging.nRecent -= cs->staging.nRecentUncommitted;
      cs->staging.nRecentUncommitted = 0;
      csRecentHTClear(cs);
      if( hadSpill ){
        chunkStagingCloseSpill(&cs->staging);
      }else{
        cs->file.iFileSize = cs->staging.iUncommittedStart;
        if( cs->file.iFileSize >= cs->wal.iWalOffset ){
          cs->wal.nWalData = cs->file.iFileSize - cs->wal.iWalOffset;
        }else{
          cs->wal.nWalData = 0;
        }
        if( cs->file.pFile ){
          sqlite3BeginBenignMalloc();
          (void)csReclaimTail(cs);
          sqlite3EndBenignMalloc();
        }
      }
      cs->staging.iUncommittedStart = 0;
      cs->staging.iUncommittedBatchStart = 0;
    }
    chunkStagingCloseSpill(&cs->staging);
    cs->staging.nWriteBuf = 0;
  }
  (void)csRestoreCommittedRefsState(cs);
}

#endif
